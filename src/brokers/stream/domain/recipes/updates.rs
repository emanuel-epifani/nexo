use super::*;

// Batch updates
// ---------------------------------------------------------------------------

fn fatal_pos_overflow() -> CmdError {
    CmdError::Fatal(BrokerError::storage("Batch position overflow"))
}

/// `(seq, pos, origin)` of a lane's first unconfirmed event.
fn lane_head(lane: &LaneRow) -> R<(u64, u64, i64)> {
    match (lane.head_seq, lane.head_pos, lane.head_origin) {
        (Some(s), Some(p), Some(o)) => Ok((s, p, o)),
        _ => Err(CmdError::Fatal(BrokerError::storage(
            "Corrupt storage: lease without head",
        ))),
    }
}

/// Close a fully confirmed batch: drop the replay obligation or keep the
/// advanced original cursor, then rebuild the next head. Returns the
/// recompute result (true when a new head became READY).
fn close_lane_lease(
    conn: &Connection,
    epoch: &mut EpochRow,
    lane: &LaneRow,
    replay: bool,
    first_pos: u64,
) -> R<bool> {
    if replay {
        // Only the assigned intent is consumed; later intents stay pending.
        sql(
            exec(
                conn,
                "DELETE FROM replay_intents WHERE epoch_id=?1 AND key_id=?2 AND key_pos=?3",
                params![
                    epoch.id.as_slice(),
                    lane.key_id,
                    encode_u64(first_pos).as_slice()
                ],
            ),
            "Cannot consume replay intent",
        )?;
        return recompute_lane(conn, epoch, lane);
    }
    // If the scan has not passed this cursor, discovery will find the next
    // original. A cursor ahead of the scan still needs a sparse fence.
    if lane.has_replay == 0
        && (lane.cursor_seq >= epoch.scanned_seq
            || lane
                .key_last_pos
                .is_some_and(|tail| lane.cursor_pos >= tail))
        && (lane.cursor_pos == 0 || lane.cursor_seq > 0)
    {
        if lane.cursor_seq <= epoch.scanned_seq {
            sql(
                exec(
                    conn,
                    "DELETE FROM key_lanes WHERE epoch_id=?1 AND key_id=?2",
                    params![epoch.id.as_slice(), lane.key_id],
                ),
                "Cannot delete resolved lane",
            )?;
        } else {
            sql(
                exec(
                    conn,
                    &format!(
                        "UPDATE key_lanes SET state=0, normal_seq=NULL, head_seq=NULL,
                            head_pos=NULL, head_origin=NULL, attempts=0, ready_ticket=0,
                            deadline_ms=NULL, cursor_pos=?3, cursor_seq=?4, has_replay=0,
                            {CLEAR_LEASE}
                         WHERE epoch_id=?1 AND key_id=?2"
                    ),
                    params![
                        epoch.id.as_slice(),
                        lane.key_id,
                        encode_u64(lane.cursor_pos).as_slice(),
                        encode_u64(lane.cursor_seq).as_slice(),
                    ],
                ),
                "Cannot fence resolved lane",
            )?;
        }
        return Ok(false);
    }
    recompute_lane(conn, epoch, lane)
}

fn lease_valid(
    owner: Option<&str>,
    connection_id: Option<&str>,
    deadline_ms: Option<i64>,
    identity: &crate::brokers::stream::domain::message::ConsumerIdentity,
    ctx: &ExecCtx,
) -> bool {
    owner == Some(identity.consumer_id.as_str())
        && connection_id == Some(identity.connection_id.as_str())
        && deadline_ms.is_some_and(|d| d > ctx.now_ms as i64)
}

fn sum_logical_range(
    conn: &Connection,
    stream_id: &[u8; 16],
    key_id: i64,
    first_pos: u64,
    last_pos: u64,
) -> R<u64> {
    query_one(
        conn,
        "SELECT COALESCE(SUM(logical_bytes),0) FROM events
         WHERE stream_id=?1 AND key_id=?2 AND key_pos>=?3 AND key_pos<=?4",
        params![
            stream_id.as_slice(),
            key_id,
            encode_u64(first_pos).as_slice(),
            encode_u64(last_pos).as_slice()
        ],
        |r| r.get::<_, i64>(0),
    )
    .map(|v| v.max(0) as u64)
    .map_err(|e| fatal("Cannot sum batch bytes", e))
}

fn event_seq_at(
    conn: &Connection,
    stream_id: &[u8; 16],
    key_id: i64,
    pos: u64,
) -> R<u64> {
    query_one(
        conn,
        "SELECT seq FROM events WHERE stream_id=?1 AND key_id=?2 AND key_pos=?3",
        params![stream_id.as_slice(), key_id, encode_u64(pos).as_slice()],
        |r| blob8(r, 0, "seq"),
    )
    .optional()
    .map_err(|e| fatal("Cannot load batch head", e))?
    .ok_or_else(|| {
        CmdError::Fatal(BrokerError::storage(
            "Corrupt storage: unconfirmed batch position has no event",
        ))
    })
}

fn update_lane(
    conn: &Connection,
    epoch: &mut EpochRow,
    stream: &StreamRow,
    identity: &crate::brokers::stream::domain::message::ConsumerIdentity,
    lane: &LaneRow,
    update: &BatchUpdate,
    ctx: &ExecCtx,
) -> Result<Option<crate::brokers::BrokerErrorKind>, CmdError> {
    use crate::brokers::BrokerErrorKind;
    if !lease_valid(
        lane.owner.as_deref(),
        lane.connection_id.as_deref(),
        lane.deadline_ms,
        identity,
        ctx,
    ) {
        return Ok(Some(BrokerErrorKind::Fenced));
    }
    let first_pos = lane.lease_first_pos.ok_or_else(|| {
        CmdError::Fatal(BrokerError::storage(
            "Corrupt storage: lease without first_pos",
        ))
    })?;
    let count = lane.lease_count.max(0) as u64;
    let acked = lane.lease_acked.max(0) as u64;
    let completed = update.completed as u64;
    if completed > count || completed < acked {
        return Ok(Some(BrokerErrorKind::InvalidArgument));
    }
    if update.disposition == BatchDisposition::Retry && completed == count {
        return Ok(Some(BrokerErrorKind::InvalidArgument));
    }
    let replay = lane.head_origin == Some(Origin::Replay as i64);
    let mut lane = lane.clone();
    let mut lease_bytes = lane.lease_bytes.max(0) as u64;

    let delta = completed - acked;
    if delta > 0 {
        let confirmed_bytes = if completed < count {
            sum_logical_range(
                conn,
                &epoch.stream_id,
                lane.key_id,
                first_pos
                    .checked_add(acked)
                    .ok_or_else(|| fatal_pos_overflow())?,
                first_pos
                    .checked_add(completed - 1)
                    .ok_or_else(|| fatal_pos_overflow())?,
            )?
        } else {
            lease_bytes
        };
        epoch.pending -= delta as i64;
        epoch.pending_bytes -= confirmed_bytes as i64;
        lease_bytes -= confirmed_bytes;
        if !replay {
            lane.cursor_pos = first_pos
                .checked_add(completed - 1)
                .ok_or_else(|| fatal_pos_overflow())?;
        }
        if completed < count {
            let head_pos = first_pos
                .checked_add(completed)
                .ok_or_else(|| fatal_pos_overflow())?;
            lane.head_pos = Some(head_pos);
            lane.head_seq = Some(event_seq_at(conn, &epoch.stream_id, lane.key_id, head_pos)?);
            lane.head_origin = Some(Origin::Original as i64);
            lane.attempts = 1;
            lane.normal_seq = lane.head_seq;
        }
    }
    if !replay && completed == count {
        lane.cursor_seq = lane.lease_last_seq;
    }
    let remaining = count - completed;
    let renew_deadline = ctx.now_ms.saturating_add(stream.config.ack_wait_ms) as i64;

    match update.disposition {
        BatchDisposition::Checkpoint => {
            if remaining == 0 {
                close_lane_lease(conn, epoch, &lane, replay, first_pos)?;
                return Ok(None);
            }
            sql(
                exec(
                    conn,
                    "UPDATE key_lanes SET lease_acked=?3, lease_bytes=?4, head_seq=?5,
                        head_pos=?6, head_origin=?7, attempts=?8, deadline_ms=?9,
                        cursor_pos=?10, normal_seq=?11
                     WHERE epoch_id=?1 AND key_id=?2 AND state=2",
                    params![
                        epoch.id.as_slice(),
                        lane.key_id,
                        completed as i64,
                        lease_bytes as i64,
                        lane.head_seq.map(encode_u64).map(|b| b.to_vec()),
                        lane.head_pos.map(encode_u64).map(|b| b.to_vec()),
                        lane.head_origin,
                        lane.attempts,
                        renew_deadline,
                        encode_u64(lane.cursor_pos).as_slice(),
                        lane.normal_seq.map(encode_u64).map(|b| b.to_vec()),
                    ],
                ),
                "Cannot checkpoint lane",
            )?;
            Ok(None)
        }
        BatchDisposition::Retry => {
            epoch.pending -= remaining as i64;
            epoch.pending_bytes -= lease_bytes as i64;
            if lane.attempts >= stream.config.max_deliveries as i64 {
                park_lane(conn, epoch, &lane, DlsReason::MaxDeliveries)?;
            } else {
                let head = lane_head(&lane)?;
                set_lane_waiting(
                    conn,
                    epoch,
                    &lane,
                    head,
                    lane.attempts,
                    ctx.now_ms.saturating_add(stream.config.ack_wait_ms),
                )?;
            }
            Ok(None)
        }
        BatchDisposition::Release => {
            if remaining == 0 {
                close_lane_lease(conn, epoch, &lane, replay, first_pos)?;
                return Ok(None);
            }
            epoch.pending -= remaining as i64;
            epoch.pending_bytes -= lease_bytes as i64;
            lane.attempts = lane.attempts.saturating_sub(1);
            let ticket = take_ticket(epoch)?;
            let head = lane_head(&lane)?;
            sql(
                exec(
                    conn,
                    &format!(
                        "UPDATE key_lanes SET state=1, ready_ticket=?3, head_seq=?4,
                            head_pos=?5, head_origin=?6, attempts=?7, deadline_ms=NULL,
                            cursor_pos=?8, normal_seq=?9, {CLEAR_LEASE}
                         WHERE epoch_id=?1 AND key_id=?2"
                    ),
                    params![
                        epoch.id.as_slice(),
                        lane.key_id,
                        ticket,
                        encode_u64(head.0).as_slice(),
                        encode_u64(head.1).as_slice(),
                        head.2,
                        lane.attempts,
                        encode_u64(lane.cursor_pos).as_slice(),
                        lane.normal_seq.map(encode_u64).map(|b| b.to_vec()),
                    ],
                ),
                "Cannot release lane",
            )?;
            Ok(None)
        }
    }
}

struct KeylessRow {
    seq: u64,
    key_pos: u64,
    attempts: i64,
    receipt: Option<Vec<u8>>,
    owner: Option<String>,
    connection_id: Option<String>,
    deadline_ms: Option<i64>,
    lease_bytes: i64,
}

const KEYLESS_COLS: &str =
    "seq, key_pos, attempts, receipt, owner, connection_id, deadline_ms, lease_bytes";

fn keyless_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<KeylessRow> {
    Ok(KeylessRow {
        seq: blob8(r, 0, "seq")?,
        key_pos: blob8(r, 1, "key_pos")?,
        attempts: r.get(2)?,
        receipt: r.get(3)?,
        owner: r.get(4)?,
        connection_id: r.get(5)?,
        deadline_ms: r.get(6)?,
        lease_bytes: r.get(7)?,
    })
}

fn load_keyless_by_receipt(
    conn: &Connection,
    epoch_id: &[u8; 16],
    receipt: &[u8; 16],
) -> R<Option<KeylessRow>> {
    query_one(
        conn,
        &format!(
            "SELECT {KEYLESS_COLS} FROM keyless_deliveries
             WHERE epoch_id=?1 AND state=2 AND receipt=?2"
        ),
        params![epoch_id.as_slice(), receipt.as_slice()],
        keyless_row,
    )
    .optional()
    .map_err(|e| fatal("Cannot load keyless delivery by receipt", e))
}

fn update_keyless(
    conn: &Connection,
    epoch: &mut EpochRow,
    stream: &StreamRow,
    identity: &crate::brokers::stream::domain::message::ConsumerIdentity,
    kl: &KeylessRow,
    update: &BatchUpdate,
    ctx: &ExecCtx,
    delete_seqs: &mut Vec<u64>,
) -> Result<Option<crate::brokers::BrokerErrorKind>, CmdError> {
    use crate::brokers::BrokerErrorKind;
    if !lease_valid(
        kl.owner.as_deref(),
        kl.connection_id.as_deref(),
        kl.deadline_ms,
        identity,
        ctx,
    ) {
        return Ok(Some(BrokerErrorKind::Fenced));
    }
    if update.completed > 1 {
        return Ok(Some(BrokerErrorKind::InvalidArgument));
    }
    if update.disposition == BatchDisposition::Retry && update.completed == 1 {
        return Ok(Some(BrokerErrorKind::InvalidArgument));
    }
    let retry_at = ctx.now_ms.saturating_add(stream.config.ack_wait_ms) as i64;
    match (update.disposition, update.completed) {
        (BatchDisposition::Checkpoint, 0) => {
            sql(
                exec(
                    conn,
                    "UPDATE keyless_deliveries SET deadline_ms=?3
                     WHERE epoch_id=?1 AND seq=?2 AND state=2",
                    params![epoch.id.as_slice(), encode_u64(kl.seq).as_slice(), retry_at],
                ),
                "Cannot renew keyless lease",
            )?;
        }
        (BatchDisposition::Checkpoint, 1) | (BatchDisposition::Release, 1) => {
            delete_seqs.push(kl.seq);
            epoch.pending -= 1;
            epoch.pending_bytes -= kl.lease_bytes;
        }
        (BatchDisposition::Retry, 0) => {
            epoch.pending -= 1;
            epoch.pending_bytes -= kl.lease_bytes;
            if kl.attempts >= stream.config.max_deliveries as i64 {
                delete_seqs.push(kl.seq);
                insert_range(
                    conn,
                    epoch,
                    0,
                    kl.key_pos,
                    Some(kl.key_pos),
                    DlsReason::MaxDeliveries,
                    kl.attempts,
                )?;
            } else {
                sql(
                    exec(
                        conn,
                        "UPDATE keyless_deliveries SET state=4, receipt=NULL, owner=NULL,
                            connection_id=NULL, deadline_ms=?3, lease_bytes=0
                         WHERE epoch_id=?1 AND seq=?2",
                        params![epoch.id.as_slice(), encode_u64(kl.seq).as_slice(), retry_at],
                    ),
                    "Cannot wait keyless delivery",
                )?;
            }
        }
        (BatchDisposition::Release, 0) => {
            epoch.pending -= 1;
            epoch.pending_bytes -= kl.lease_bytes;
            let ticket = take_ticket(epoch)?;
            sql(
                exec(
                    conn,
                    "UPDATE keyless_deliveries SET state=1, ready_ticket=?3, receipt=NULL,
                        owner=NULL, connection_id=NULL, deadline_ms=NULL, lease_bytes=0,
                        attempts=?4
                     WHERE epoch_id=?1 AND seq=?2",
                    params![
                        epoch.id.as_slice(),
                        encode_u64(kl.seq).as_slice(),
                        ticket,
                        kl.attempts.saturating_sub(1),
                    ],
                ),
                "Cannot release keyless delivery",
            )?;
        }
        _ => unreachable!("keyless completed validated to 0..=1"),
    }
    Ok(None)
}

/// Receipt rows load through the partial unique receipt indexes in chunks
/// this size, keeping each IN-list statement bounded.
const RECEIPT_LOOKUP_CHUNK: usize = 512;

pub fn update_batches(
    conn: &Connection,
    name: &str,
    group_name: &str,
    identity: &crate::brokers::stream::domain::message::ConsumerIdentity,
    updates: &[BatchUpdate],
    ctx: &ExecCtx,
) -> Result<(Vec<Option<crate::brokers::BrokerErrorKind>>, Effects), CmdError> {
    use crate::brokers::BrokerErrorKind;
    let (stream, mut epoch) = resolve_member(conn, name, group_name, identity)?;
    let mut effects = Effects::default();
    if updates.is_empty() {
        return Ok((Vec::new(), effects));
    }
    if updates.len() > crate::brokers::stream::domain::types::STREAM_MAX_FETCH_BATCH_SIZE {
        return Err(expected(BrokerError::invalid_argument(format!(
            "Update batch too large: {} items (max: {})",
            updates.len(),
            crate::brokers::stream::domain::types::STREAM_MAX_FETCH_BATCH_SIZE
        ))));
    }

    let mut packed = if stream.last_key_id == 0 {
        Default::default()
    } else {
        page::take_updates(conn, &epoch, identity, updates, ctx.now_ms as i64)?
    };
    let mut marks = bits::Marks::default();
    if packed.len() == updates.len() {
        for update in updates {
            let entry = packed
                .remove(&update.receipt)
                .ok_or_else(|| fatal("Missing compact lease", "receipt"))?;
            page::confirm(conn, &mut epoch, entry, &mut marks)?;
        }
        marks.flush(conn, &epoch)?;
        save_epoch(conn, &epoch)?;
        effects.wake(name, group_name);
        return Ok((vec![None; updates.len()], effects));
    }
    // Bulk-load the leased rows behind the presented receipts. The partial
    // unique receipt indexes guarantee at most one live lease per receipt.
    let mut lane_of: std::collections::HashMap<[u8; 16], LaneRow> =
        std::collections::HashMap::new();
    let mut keyless_of: std::collections::HashMap<[u8; 16], KeylessRow> =
        std::collections::HashMap::new();
    for chunk in updates.chunks(RECEIPT_LOOKUP_CHUNK) {
        let receipts: Vec<rusqlite::types::Value> = chunk
            .iter()
            .map(|u| rusqlite::types::Value::Blob(u.receipt.to_vec()))
            .collect();
        if stream.last_key_id != 0 {
            let (lane_text, lane_values) = in_list(
                &format!(
                    "SELECT {LANE_COLS},
                    (SELECT last_pos FROM stream_keys k
                     WHERE k.stream_id=key_lanes.stream_id
                       AND k.key_id=key_lanes.key_id)
                 FROM key_lanes
                 WHERE epoch_id=?1 AND state=2 AND receipt IN ("
                ),
                &epoch.id,
                receipts.clone(),
            );
            for lane in query_vec(
                conn,
                &lane_text,
                rusqlite::params_from_iter(lane_values),
                |r| {
                    let mut lane = lane_row(r, 0)?;
                    lane.key_last_pos = Some(blob8(r, 19, "key_last_pos")?);
                    Ok(lane)
                },
                "Cannot locate lane leases",
            )? {
                if let Some(key) = lane
                    .receipt
                    .as_deref()
                    .and_then(|r| <[u8; 16]>::try_from(r).ok())
                {
                    lane_of.insert(key, lane);
                }
            }
            if chunk
                .iter()
                .all(|u| lane_of.contains_key(&u.receipt) || packed.contains_key(&u.receipt))
            {
                continue;
            }
        }
        let (kl_text, kl_values) = in_list(
            &format!(
                "SELECT {KEYLESS_COLS} FROM keyless_deliveries
                 WHERE epoch_id=?1 AND state=2 AND receipt IN ("
            ),
            &epoch.id,
            receipts,
        );
        for row in query_vec(
            conn,
            &kl_text,
            rusqlite::params_from_iter(kl_values),
            keyless_row,
            "Cannot locate keyless leases",
        )? {
            if let Some(key) = row
                .receipt
                .as_deref()
                .and_then(|r| <[u8; 16]>::try_from(r).ok())
            {
                keyless_of.insert(key, row);
            }
        }
    }

    let mut remaining: std::collections::HashMap<[u8; 16], usize> =
        std::collections::HashMap::new();
    for u in updates {
        *remaining.entry(u.receipt).or_default() += 1;
    }

    enum Post {
        Keep,
        Remove,
        Reload,
    }
    let mut outcomes: Vec<Option<BrokerErrorKind>> = Vec::with_capacity(updates.len());
    let mut any_applied = false;
    let mut keyless_done: Vec<u64> = Vec::new();
    for update in updates {
        if let Some(n) = remaining.get_mut(&update.receipt) {
            *n -= 1;
        }
        let again = remaining.get(&update.receipt).copied().unwrap_or(0) > 0;
        let (item, post) = if let Some(entry) = packed.remove(&update.receipt) {
            page::confirm(conn, &mut epoch, entry, &mut marks)?;
            (None, Post::Remove)
        } else if let Some(lane) = lane_of.get(&update.receipt) {
            let survives = update.disposition == BatchDisposition::Checkpoint
                && (update.completed as u64) < lane.lease_count.max(0) as u64;
            match update_lane(conn, &mut epoch, &stream, identity, lane, update, ctx)? {
                None if survives && again => (None, Post::Reload),
                None if survives => (None, Post::Keep),
                None => (None, Post::Remove),
                Some(kind) => (Some(kind), Post::Keep),
            }
        } else if let Some(kl) = keyless_of.get(&update.receipt) {
            let survives =
                update.disposition == BatchDisposition::Checkpoint && update.completed == 0;
            match update_keyless(
                conn,
                &mut epoch,
                &stream,
                identity,
                kl,
                update,
                ctx,
                &mut keyless_done,
            )? {
                None if survives && again => (None, Post::Reload),
                None if survives => (None, Post::Keep),
                None => (None, Post::Remove),
                Some(kind) => (Some(kind), Post::Keep),
            }
        } else {
            (Some(BrokerErrorKind::Fenced), Post::Keep)
        };
        if item.is_none() {
            any_applied = true;
        }
        match post {
            Post::Keep => {}
            Post::Remove => {
                lane_of.remove(&update.receipt);
                keyless_of.remove(&update.receipt);
            }
            Post::Reload => {
                if lane_of.contains_key(&update.receipt) {
                    match load_lane_by_receipt(conn, &epoch.id, &update.receipt)? {
                        Some(lane) => {
                            lane_of.insert(update.receipt, lane);
                        }
                        None => {
                            lane_of.remove(&update.receipt);
                        }
                    }
                } else if keyless_of.contains_key(&update.receipt) {
                    match load_keyless_by_receipt(conn, &epoch.id, &update.receipt)? {
                        Some(row) => {
                            keyless_of.insert(update.receipt, row);
                        }
                        None => {
                            keyless_of.remove(&update.receipt);
                        }
                    }
                }
            }
        }
        outcomes.push(item);
    }
    for chunk in keyless_done.chunks(400) {
        let (text, values) = seq_in_list(
            "DELETE FROM keyless_deliveries WHERE epoch_id=?1 AND seq IN (",
            &epoch.id,
            chunk,
        );
        sql(
            exec(conn, &text, rusqlite::params_from_iter(values)),
            "Cannot consume keyless deliveries",
        )?;
    }
    marks.flush(conn, &epoch)?;
    if any_applied {
        save_epoch(conn, &epoch)?;
        // Freed credit / re-armed lanes let pending fetches make progress.
        effects.wake(name, group_name);
    }
    Ok((outcomes, effects))
}
