use super::*;

// Lane transitions
// ---------------------------------------------------------------------------

/// Recompute `normal_seq` (first unresolved original seq) and the lane head
/// (min of next original and oldest replay intent, by position), then persist
/// the EMPTY/READY state. LEASED lanes keep their in-flight lease; PARKED
/// lanes must not call this. A WAITING caller whose head changed must drop
/// the head first (retention path).
/// Returns true when the lane transitioned into READY.
pub(super) fn recompute_lane(conn: &Connection, epoch: &mut EpochRow, lane: &LaneRow) -> R<bool> {
    // Normal work beyond the scan watermark is never enqueued eagerly:
    // discovery owns it. Without this bound a batch grown across arbitrary
    // future events leaves a sparse row per key forever.
    let next_original = next_event_pos(conn, &epoch.stream_id, lane.key_id, lane.cursor_pos)?
        .filter(|&(_, seq)| seq <= epoch.scanned_seq);
    let normal_seq = next_original.map(|(_, seq)| seq);

    let intent: Option<(u64, u64)> = if lane.has_replay != 0 {
        query_one(
            conn,
            "SELECT key_pos, seq FROM replay_intents WHERE epoch_id=?1 AND key_id=?2
             ORDER BY key_pos LIMIT 1",
            params![epoch.id.as_slice(), lane.key_id],
            |r| Ok((blob8(r, 0, "key_pos")?, blob8(r, 1, "seq")?)),
        )
        .optional()
        .map_err(|e| fatal("Cannot load replay intents", e))?
    } else {
        None
    };
    let has_replay = intent.is_some();

    let head = match (next_original, intent) {
        (Some((pos, seq)), Some((ipos, iseq))) => {
            if ipos <= pos {
                Some((iseq, ipos, Origin::Replay))
            } else {
                Some((seq, pos, Origin::Original))
            }
        }
        (Some((pos, seq)), None) => Some((seq, pos, Origin::Original)),
        (None, Some((ipos, iseq))) => Some((iseq, ipos, Origin::Replay)),
        (None, None) => None,
    };

    if head.is_none() {
        // Sparse lanes: a fully resolved lane only survives as a state=0
        // fence while its cursor resolves an event the discovery scan has
        // not reached yet (batch growth past the scan, DLS tail jumps).
        // Once the scan covers the cursor — or retention removed the event
        // — the row is redundant: absence already means resolved.
        let ahead: bool = query_one(
            conn,
            "SELECT EXISTS(SELECT 1 FROM events WHERE stream_id=?1 AND key_id=?2
                 AND key_pos=?3 AND seq>?4)",
            params![
                epoch.stream_id.as_slice(),
                lane.key_id,
                encode_u64(lane.cursor_pos).as_slice(),
                encode_u64(epoch.scanned_seq).as_slice()
            ],
            |r| r.get(0),
        )
        .map_err(|e| fatal("Cannot check lane coverage", e))?;
        if !ahead {
            sql(
                exec(
                    conn,
                    "DELETE FROM key_lanes WHERE epoch_id=?1 AND key_id=?2",
                    params![epoch.id.as_slice(), lane.key_id],
                ),
                "Cannot delete resolved lane",
            )?;
            return Ok(false);
        }
    }

    let (state, ticket, hseq, hpos, horigin, attempts) = match head {
        Some((seq, pos, origin)) => (
            LaneState::Ready as i64,
            take_ticket(epoch)?,
            Some(seq),
            Some(pos),
            Some(origin as i64),
            0i64,
        ),
        None => (LaneState::Empty as i64, 0, None, None, None, 0),
    };
    // cursor_pos is written from the in-memory row: callers that advance the
    // cursor (checkpoint) mutate the copy first, fusing the advance into this
    // write.
    sql(
        exec(
            conn,
            &format!(
                "UPDATE key_lanes SET cursor_pos=?3, normal_seq=?4, head_seq=?5, head_pos=?6,
                    head_origin=?7, state=?8, attempts=?9, ready_ticket=?10, deadline_ms=NULL,
                    has_replay=?11, {CLEAR_LEASE}
                 WHERE epoch_id=?1 AND key_id=?2"
            ),
            params![
                epoch.id.as_slice(),
                lane.key_id,
                encode_u64(lane.cursor_pos).as_slice(),
                normal_seq.map(encode_u64).map(|b| b.to_vec()),
                hseq.map(encode_u64).map(|b| b.to_vec()),
                hpos.map(encode_u64).map(|b| b.to_vec()),
                horigin,
                state,
                attempts,
                ticket,
                has_replay as i64,
            ],
        ),
        "Cannot update lane",
    )?;
    Ok(head.is_some())
}

/// Lane row mapping shared by every `key_lanes` select: the columns of
/// `LANE_COLS` in canonical order starting at `base`, so point lookups and
/// IN-scans map the same shape.
pub(super) fn lane_row(r: &rusqlite::Row<'_>, base: usize) -> rusqlite::Result<LaneRow> {
    Ok(LaneRow {
        key_id: r.get(base)?,
        cursor_pos: blob8(r, base + 1, "cursor_pos")?,
        normal_seq: opt_blob8(r, base + 2, "normal_seq")?,
        head_seq: opt_blob8(r, base + 3, "head_seq")?,
        head_pos: opt_blob8(r, base + 4, "head_pos")?,
        head_origin: r.get(base + 5)?,
        state: r.get(base + 6)?,
        attempts: r.get(base + 7)?,
        receipt: r.get(base + 8)?,
        owner: r.get(base + 9)?,
        connection_id: r.get(base + 10)?,
        deadline_ms: r.get(base + 11)?,
        lease_first_pos: opt_blob8(r, base + 12, "lease_first_pos")?,
        lease_count: r.get(base + 13)?,
        lease_acked: r.get(base + 14)?,
        lease_bytes: r.get(base + 15)?,
        cursor_seq: blob8(r, base + 16, "cursor_seq")?,
        has_replay: r.get(base + 17)?,
        lease_last_seq: blob8(r, base + 18, "lease_last_seq")?,
        key_last_pos: None,
    })
}

/// Lane columns in `lane_row` order — every `key_lanes` select uses this
/// exact list so the mapping stays single-sourced by convention.
pub(super) const LANE_COLS: &str =
    "key_id, cursor_pos, normal_seq, head_seq, head_pos, head_origin, state,
    attempts, receipt, owner, connection_id, deadline_ms, lease_first_pos, lease_count,
    lease_acked, lease_bytes, cursor_seq, has_replay, lease_last_seq";

pub(super) fn load_lane(conn: &Connection, epoch_id: &[u8; 16], key_id: i64) -> R<Option<LaneRow>> {
    query_one(
        conn,
        &format!("SELECT {LANE_COLS} FROM key_lanes WHERE epoch_id=?1 AND key_id=?2"),
        params![epoch_id.as_slice(), key_id],
        |r| lane_row(r, 0),
    )
    .optional()
    .map_err(|e| fatal("Cannot load lane", e))
}

pub(super) fn load_lane_by_receipt(
    conn: &Connection,
    epoch_id: &[u8; 16],
    receipt: &[u8; 16],
) -> R<Option<LaneRow>> {
    query_one(
        conn,
        &format!(
            "SELECT {LANE_COLS} FROM key_lanes
             WHERE epoch_id=?1 AND state=2 AND receipt=?2"
        ),
        params![epoch_id.as_slice(), receipt.as_slice()],
        |r| lane_row(r, 0),
    )
    .optional()
    .map_err(|e| fatal("Cannot load lane by receipt", e))
}

pub(super) const CLEAR_LEASE: &str = "receipt=NULL, owner=NULL, connection_id=NULL,
    lease_first_pos=NULL, lease_count=0, lease_acked=0, lease_bytes=0,
    lease_last_seq=X'0000000000000000'";

pub(super) fn set_lane_ready(
    conn: &Connection,
    epoch: &mut EpochRow,
    lane: &LaneRow,
    attempts: i64,
) -> R<()> {
    let ticket = take_ticket(epoch)?;
    sql(
        exec(
            conn,
            &format!(
                "UPDATE key_lanes SET state=1, attempts=?3, ready_ticket=?4, deadline_ms=NULL,
                    {CLEAR_LEASE}
                 WHERE epoch_id=?1 AND key_id=?2"
            ),
            params![epoch.id.as_slice(), lane.key_id, attempts, ticket],
        ),
        "Cannot ready lane",
    )?;
    Ok(())
}

pub(super) fn set_lane_waiting(
    conn: &Connection,
    epoch: &EpochRow,
    lane: &LaneRow,
    head: (u64, u64, i64),
    attempts: i64,
    retry_at_ms: u64,
) -> R<()> {
    sql(
        exec(
            conn,
            &format!(
                "UPDATE key_lanes SET state=4, attempts=?3, ready_ticket=0, head_seq=?4,
                    head_pos=?5, head_origin=?6, deadline_ms=?7, cursor_pos=?8,
                    normal_seq=?9, {CLEAR_LEASE}
                 WHERE epoch_id=?1 AND key_id=?2"
            ),
            params![
                epoch.id.as_slice(),
                lane.key_id,
                attempts,
                encode_u64(head.0).as_slice(),
                encode_u64(head.1).as_slice(),
                head.2,
                retry_at_ms as i64,
                encode_u64(lane.cursor_pos).as_slice(),
                lane.normal_seq.map(encode_u64).map(|b| b.to_vec()),
            ],
        ),
        "Cannot wait lane",
    )?;
    Ok(())
}

/// Park a lane: the failed head becomes the first member of (or extends) the
/// DLS range set, the lane loses its head/frontier, and `attempts` of the
/// failed head are preserved on the range.
pub(super) fn park_lane(
    conn: &Connection,
    epoch: &mut EpochRow,
    lane: &LaneRow,
    reason: DlsReason,
) -> R<()> {
    let head_pos = lane
        .head_pos
        .ok_or_else(|| CmdError::Fatal(BrokerError::storage("Cannot park lane without a head")))?;
    match lane.head_origin {
        Some(o) if o == Origin::Replay as i64 => {
            // A re-failed replay parks as a singleton interval.
            insert_range(
                conn,
                epoch,
                lane.key_id,
                head_pos,
                Some(head_pos),
                reason,
                lane.attempts,
            )?;
            // Re-failed replays park the whole key, not just the singleton:
            // the open tail range covers every later original, so a purge
            // can never skip silently over unconfirmed work. The cursor
            // already bounds every older replay intent, so ranges cannot
            // overlap them.
            if let Some(first) = lane.cursor_pos.checked_add(1) {
                insert_range(conn, epoch, lane.key_id, first, None, DlsReason::AutoParked, 0)?;
            }
            sql(
                exec(
                    conn,
                    "DELETE FROM replay_intents WHERE epoch_id=?1 AND key_id=?2 AND key_pos=?3",
                    params![
                        epoch.id.as_slice(),
                        lane.key_id,
                        encode_u64(head_pos).as_slice()
                    ],
                ),
                "Cannot consume replay intent",
            )?;
        }
        _ => {
            // Original head exhausted: the open interval covers this position
            // and every later original until the park is resolved.
            insert_range(
                conn,
                epoch,
                lane.key_id,
                head_pos,
                None,
                reason,
                lane.attempts,
            )?;
        }
    }
    sql(
        exec(
            conn,
            &format!(
                "UPDATE key_lanes SET state=3, normal_seq=NULL, head_seq=NULL, head_pos=NULL,
                    head_origin=NULL, attempts=0, ready_ticket=0, deadline_ms=NULL,
                    cursor_pos=?3, {CLEAR_LEASE}
                 WHERE epoch_id=?1 AND key_id=?2"
            ),
            params![
                epoch.id.as_slice(),
                lane.key_id,
                encode_u64(lane.cursor_pos).as_slice()
            ],
        ),
        "Cannot park lane",
    )?;
    Ok(())
}

/// Reclaim one leased keyed lane after its lease is invalidated (expiry,
/// member exit, recovery): refund the unconfirmed suffix, then READY the
/// first unconfirmed head while attempts remain or PARK it once
/// `max_deliveries` is exhausted. `charge_pending` decrements the epoch
/// credit (recovery sweeps reconcile counters wholesale instead).
pub(super) fn reclaim_lane_lease(
    conn: &Connection,
    epoch: &mut EpochRow,
    lane: &LaneRow,
    max_deliveries: u32,
    charge_pending: bool,
) -> R<()> {
    if charge_pending {
        epoch.pending -= lane.lease_count - lane.lease_acked;
        epoch.pending_bytes -= lane.lease_bytes;
    }
    if lane.attempts >= max_deliveries as i64 {
        park_lane(conn, epoch, lane, DlsReason::MaxDeliveries)?;
    } else {
        set_lane_ready(conn, epoch, lane, lane.attempts)?;
    }
    Ok(())
}

pub(super) fn reclaim_keyless_lease(
    conn: &Connection,
    epoch: &mut EpochRow,
    seq: u64,
    key_pos: u64,
    attempts: i64,
    lease_bytes: i64,
    max_deliveries: u32,
    charge_pending: bool,
) -> R<()> {
    if charge_pending {
        epoch.pending -= 1;
        epoch.pending_bytes -= lease_bytes;
    }
    if attempts >= max_deliveries as i64 {
        sql(
            exec(
                conn,
                "DELETE FROM keyless_deliveries WHERE epoch_id=?1 AND seq=?2",
                params![epoch.id.as_slice(), encode_u64(seq).as_slice()],
            ),
            "Cannot delete keyless delivery",
        )?;
        insert_range(
            conn,
            epoch,
            0,
            key_pos,
            Some(key_pos),
            DlsReason::MaxDeliveries,
            attempts,
        )?;
    } else {
        let ticket = take_ticket(epoch)?;
        sql(
            exec(
                conn,
                "UPDATE keyless_deliveries SET state=1, ready_ticket=?3, receipt=NULL, owner=NULL,
                    connection_id=NULL, deadline_ms=NULL, lease_bytes=0
                 WHERE epoch_id=?1 AND seq=?2",
                params![epoch.id.as_slice(), encode_u64(seq).as_slice(), ticket],
            ),
            "Cannot requeue keyless delivery",
        )?;
    }
    Ok(())
}
