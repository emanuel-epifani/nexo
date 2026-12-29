use super::*;

// Membership validation
// ---------------------------------------------------------------------------

/// Resolve stream/group/epoch and validate a durable membership in a single
/// statement. The member join is keyed on the ACTIVE epoch (`members` PK is
/// (epoch_id, consumer_id)), so a stale row on a dead epoch never matches —
/// those identities are already fenced by the epoch check above.
/// `g/e/m` columns are NULL-able: their presence encodes which level failed
/// (stream missing → no row; group missing → g NULL; epoch missing → e NULL;
/// member missing → m NULL).
pub(super) fn resolve_member(
    conn: &Connection,
    name: &str,
    group: &str,
    identity: &crate::brokers::stream::domain::message::ConsumerIdentity,
) -> R<(StreamRow, EpochRow)> {
    let row = query_one(
        conn,
        "SELECT s.id, s.config_json, s.last_seq, s.retained_after_seq, s.last_key_id,
                s.logical_bytes,
                g.id,
                e.id, e.group_id, e.stream_id, e.start_after_seq, e.scanned_seq,
                e.keyless_cursor_pos,
                e.keyless_ticket, e.next_ready_ticket, e.pending_count, e.pending_bytes,
                e.max_pending, e.max_pending_bytes,
                m.connection_id
         FROM streams s
         LEFT JOIN groups g ON g.stream_id = s.id AND g.name = ?2
         LEFT JOIN group_epochs e ON e.id = g.active_epoch
         LEFT JOIN members m ON m.epoch_id = e.id AND m.consumer_id = ?3
         WHERE s.name = ?1 AND s.deleted = 0",
        params![name, group, identity.consumer_id],
        |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, String>(1)?,
                blob8(r, 2, "last_seq")?,
                blob8(r, 3, "retained_after_seq")?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, Option<Vec<u8>>>(6)?,
                r.get::<_, Option<Vec<u8>>>(7)?,
                r.get::<_, Option<Vec<u8>>>(8)?,
                r.get::<_, Option<Vec<u8>>>(9)?,
                opt_blob8(r, 10, "start_after_seq")?,
                opt_blob8(r, 11, "scanned_seq")?,
                opt_blob8(r, 12, "keyless_cursor_pos")?,
                r.get::<_, Option<i64>>(13)?,
                r.get::<_, Option<i64>>(14)?,
                r.get::<_, Option<i64>>(15)?,
                r.get::<_, Option<i64>>(16)?,
                r.get::<_, Option<i64>>(17)?,
                r.get::<_, Option<i64>>(18)?,
                r.get::<_, Option<String>>(19)?,
            ))
        },
    )
    .optional()
    .map_err(|e| fatal("Cannot resolve member", e))?;
    let Some((
        stream_id,
        config_json,
        last_seq,
        retained_after,
        last_key_id,
        logical,
        group_id,
        epoch_id,
        epoch_group,
        epoch_stream,
        start_after,
        scanned_seq,
        keyless_cursor,
        keyless_ticket,
        next_ticket,
        pending,
        pending_bytes,
        max_pending,
        max_pending_bytes,
        member_conn,
    )) = row
    else {
        return Err(expected(BrokerError::not_found(format!(
            "Stream '{name}' not found"
        ))));
    };
    if logical < 0 {
        return Err(CmdError::Fatal(BrokerError::storage(
            "Corrupt storage: negative logical_bytes",
        )));
    }
    if group_id.is_none() {
        return Err(expected(BrokerError::not_found(format!(
            "Group '{group}' not found"
        ))));
    }
    let (Some(epoch_id), Some(epoch_group), Some(epoch_stream)) =
        (epoch_id, epoch_group, epoch_stream)
    else {
        return Err(CmdError::Fatal(BrokerError::storage(
            "Corrupt storage: group without active epoch",
        )));
    };
    let epoch_id = blob16(&epoch_id, "epoch id")?;
    if identity.epoch != epoch_id {
        return Err(expected(BrokerError::fenced()));
    }
    let epoch = EpochRow {
        id: epoch_id,
        group_id: blob16(&epoch_group, "group id")?,
        stream_id: blob16(&epoch_stream, "stream id")?,
        start_after: start_after
            .ok_or_else(|| CmdError::Fatal(BrokerError::storage("Corrupt storage: epoch row")))?,
        scanned_seq: scanned_seq
            .ok_or_else(|| CmdError::Fatal(BrokerError::storage("Corrupt storage: epoch row")))?,
        keyless_cursor: keyless_cursor
            .ok_or_else(|| CmdError::Fatal(BrokerError::storage("Corrupt storage: epoch row")))?,
        keyless_ticket: keyless_ticket.unwrap_or(0),
        next_ticket: next_ticket.unwrap_or(0),
        pending: pending.unwrap_or(0),
        pending_bytes: pending_bytes.unwrap_or(0),
        max_pending: max_pending.unwrap_or(0),
        max_pending_bytes: max_pending_bytes.unwrap_or(0),
    };
    if member_conn.as_deref() != Some(identity.connection_id.as_str()) {
        return Err(expected(BrokerError::not_member()));
    }
    Ok((
        StreamRow {
            id: blob16(&stream_id, "stream id")?,
            name: name.to_string(),
            config: parse_config(&config_json)?,
            last_seq,
            retained_after,
            last_key_id,
            logical_bytes: logical as u64,
        },
        epoch,
    ))
}

// ---------------------------------------------------------------------------

// Group lifecycle: join / fetch / ack / leave / seek / disconnect
// ---------------------------------------------------------------------------

/// Keyless cursor for a fresh epoch. Epochs only ever start at the
/// retention floor or the stream tail, so the boundary is the keyless row's
/// own watermarks rather than a seq lookup.
fn keyless_boundary(conn: &Connection, stream: &StreamRow, start_after: u64) -> R<u64> {
    query_one(
        conn,
        "SELECT CASE WHEN ?2 THEN last_pos ELSE retained_after_pos END
         FROM stream_keys WHERE stream_id=?1 AND key_id=0",
        params![stream.id.as_slice(), start_after == stream.last_seq],
        |r| blob8(r, 0, "keyless boundary"),
    )
    .optional()
    .map_err(|e| fatal("Cannot resolve keyless boundary", e))?
    .ok_or_else(|| fatal("Corrupt storage: keyless key row missing", ""))
}

pub(super) fn create_group_and_epoch(
    conn: &Connection,
    stream: &StreamRow,
    group_name: &str,
    start_after: u64,
) -> R<(GroupRow, EpochRow)> {
    let group_id = Uuid::new_v4().into_bytes();
    let epoch_id = Uuid::new_v4().into_bytes();
    let keyless_cursor = keyless_boundary(conn, stream, start_after)?;
    sql(
        exec(
            conn,
            "INSERT INTO groups(id, stream_id, name, active_epoch)
             VALUES (?1,?2,?3,?4)",
            params![
                group_id.as_slice(),
                stream.id.as_slice(),
                group_name,
                epoch_id.as_slice(),
            ],
        ),
        "Cannot create group",
    )?;
    sql(
        exec(
            conn,
            "INSERT INTO group_epochs(id, group_id, stream_id, start_after_seq, scanned_seq,
                keyless_cursor_pos, keyless_ticket, next_ready_ticket, pending_count,
                max_pending, max_pending_bytes)
             VALUES (?1,?2,?3,?4,?4,?5,1,2,0,?6,?7)",
            params![
                epoch_id.as_slice(),
                group_id.as_slice(),
                stream.id.as_slice(),
                encode_u64(start_after).as_slice(),
                encode_u64(keyless_cursor).as_slice(),
                stream.config.max_ack_pending as i64,
                stream.config.max_ack_pending_bytes as i64,
            ],
        ),
        "Cannot create epoch",
    )?;
    let group = GroupRow {
        id: group_id,
        active_epoch: Some(epoch_id),
    };
    let epoch = load_epoch(conn, &epoch_id)?.ok_or_else(|| {
        CmdError::Fatal(BrokerError::storage("Corrupt storage: new epoch missing"))
    })?;
    Ok((group, epoch))
}

/// ack_floor = the last seq every live group member has durably resolved:
/// min over per-key unresolved original frontiers, the keyless source and
/// the first keyed event the lazy scan has not examined yet.
pub(super) fn ack_floor(conn: &Connection, epoch: &EpochRow, stream: &StreamRow) -> R<u64> {
    let min_page = query_one(
        conn,
        "SELECT MIN(min_head) FROM lease_pages WHERE epoch_id=?",
        [epoch.id],
        |r| opt_blob8(r, 0, "min_head"),
    )?;
    let min_lane: Option<u64> = query_one(
        conn,
        "SELECT MIN(normal_seq) FROM key_lanes WHERE epoch_id=?1 AND normal_seq IS NOT NULL
         AND state<>3",
        [epoch.id.as_slice()],
        |r| r.get::<_, Option<Vec<u8>>>(0),
    )
    .map_err(|e| fatal("Cannot compute ack floor", e))?
    .map(|b| decode_u64(&b))
    .transpose()
    .map_err(CmdError::Fatal)?;
    let min_keyless_delivery: Option<u64> = query_one(
        conn,
        "SELECT MIN(seq) FROM keyless_deliveries WHERE epoch_id=?1 AND origin=0",
        [epoch.id.as_slice()],
        |r| r.get::<_, Option<Vec<u8>>>(0),
    )
    .map_err(|e| fatal("Cannot compute ack floor", e))?
    .map(|b| decode_u64(&b))
    .transpose()
    .map_err(CmdError::Fatal)?;
    let next_keyless_fresh: Option<u64> = query_one(
        conn,
        "SELECT seq FROM events WHERE stream_id=?1 AND key_id=0 AND key_pos>?2
         ORDER BY key_pos LIMIT 1",
        params![
            epoch.stream_id.as_slice(),
            encode_u64(epoch.keyless_cursor).as_slice()
        ],
        |r| blob8(r, 0, "seq"),
    )
    .optional()
    .map_err(|e| fatal("Cannot compute ack floor", e))?;

    let base = [min_page, min_lane, min_keyless_delivery, next_keyless_fresh]
        .into_iter()
        .flatten()
        .min();
    // Keyed events beyond the scan watermark may carry unresolved work no
    // lane row represents yet. The probe is pointless once the scan covers
    // the tail, or when a cheaper unresolved candidate already exists.
    let mut unexamined: Option<u64> = None;
    if epoch.scanned_seq < stream.last_seq && base.is_none_or(|m| m > epoch.scanned_seq) {
        let mut marks = bits::Marks::default();
        crate::brokers::stream::durable::bump_sql();
        let mut stmt = conn.prepare_cached(
            "SELECT e.seq FROM events e INDEXED BY events_keyed_scan
             LEFT JOIN key_lanes l ON l.epoch_id=?1 AND l.key_id=e.key_id
             WHERE e.stream_id=?2 AND e.seq>?3 AND e.key_id<>0
               AND (l.state IS NULL OR (l.state<>3 AND e.key_pos>l.cursor_pos))
             ORDER BY e.seq",
        )?;
        let mut rows = stmt.query(params![
            epoch.id,
            epoch.stream_id,
            encode_u64(epoch.scanned_seq.max(stream.retained_after))
        ])?;
        while let Some(row) = rows.next()? {
            let seq = blob8(row, 0, "seq")?;
            if !marks.has(conn, epoch, seq)? {
                unexamined = Some(seq);
                break;
            }
        }
    }

    let floor = [base, unexamined]
        .into_iter()
        .flatten()
        .min()
        .map(|first_unresolved| first_unresolved.saturating_sub(1))
        .unwrap_or(stream.last_seq);
    Ok(floor.max(epoch.start_after).max(stream.retained_after))
}

pub(super) fn join(
    conn: &Connection,
    name: &str,
    group_name: &str,
    connection_id: &str,
    _ctx: &ExecCtx,
) -> Result<(StreamReply, Effects), CmdError> {
    let stream = require_stream(conn, name)?;
    let effects = Effects::default();
    let (group, epoch) = match load_group(conn, &stream.id, group_name)? {
        Some(group) => {
            let epoch = require_epoch(conn, &group)?;
            (group, epoch)
        }
        None => create_group_and_epoch(conn, &stream, group_name, stream.retained_after)?,
    };
    let consumer_id = Uuid::new_v4().to_string();
    sql(
        exec(
            conn,
            "INSERT INTO members(epoch_id, stream_id, group_id, consumer_id, connection_id)
             VALUES (?1,?2,?3,?4,?5)",
            params![
                epoch.id.as_slice(),
                stream.id.as_slice(),
                group.id.as_slice(),
                consumer_id,
                connection_id,
            ],
        ),
        "Cannot add member",
    )?;
    let floor = ack_floor(conn, &epoch, &stream)?;
    Ok((
        StreamReply::Join {
            ack_floor: floor,
            consumer_id,
            epoch: epoch.id,
        },
        effects,
    ))
}

/// Member exit: drop the membership row and release every lease it holds so
/// deliveries return to the group (or park on exhausted attempts).
pub(super) fn leave(
    conn: &Connection,
    name: &str,
    group_name: &str,
    identity: &crate::brokers::stream::domain::message::ConsumerIdentity,
) -> Result<(StreamReply, Effects), CmdError> {
    let (stream, mut epoch) = resolve_member(conn, name, group_name, identity)?;
    let mut effects = Effects::default();
    release_member_leases(
        conn,
        &mut epoch,
        &stream,
        &identity.consumer_id,
        &identity.connection_id,
        &mut effects,
        name,
        group_name,
    )?;
    sql(
        exec(
            conn,
            "DELETE FROM members WHERE epoch_id=?1 AND consumer_id=?2",
            params![epoch.id.as_slice(), identity.consumer_id],
        ),
        "Cannot remove member",
    )?;
    save_epoch(conn, &epoch)?;
    Ok((StreamReply::Unit, effects))
}

/// Release every leased lane/delivery owned by `consumer_id` on `epoch`.
fn release_member_leases(
    conn: &Connection,
    epoch: &mut EpochRow,
    stream: &StreamRow,
    consumer_id: &str,
    connection_id: &str,
    effects: &mut Effects,
    stream_name: &str,
    group_name: &str,
) -> R<()> {
    page::release_member(conn, epoch, consumer_id, connection_id)?;
    let lane_keys: Vec<i64> = query_vec(
        conn,
        "SELECT key_id FROM key_lanes
         WHERE epoch_id=?1 AND owner=?2 AND connection_id=?3 AND state=2",
        params![epoch.id.as_slice(), consumer_id, connection_id],
        |r| r.get::<_, i64>(0),
        "Cannot scan member leases",
    )?;
    for key_id in lane_keys {
        let Some(lane) = load_lane(conn, &epoch.id, key_id)? else {
            continue;
        };
        reclaim_lane_lease(conn, epoch, &lane, stream.config.max_deliveries, true)?;
    }
    let keyless_rows: Vec<(u64, u64, i64, i64)> = query_vec(
        conn,
        "SELECT seq, key_pos, attempts, lease_bytes FROM keyless_deliveries
         WHERE epoch_id=?1 AND owner=?2 AND connection_id=?3 AND state=2",
        params![epoch.id.as_slice(), consumer_id, connection_id],
        |r| {
            Ok((
                blob8(r, 0, "seq")?,
                blob8(r, 1, "key_pos")?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ))
        },
        "Cannot scan member keyless leases",
    )?;
    for (seq, key_pos, attempts, lease_bytes) in keyless_rows {
        reclaim_keyless_lease(
            conn,
            epoch,
            seq,
            key_pos,
            attempts,
            lease_bytes,
            stream.config.max_deliveries,
            true,
        )?;
    }
    effects.wake(stream_name, group_name);
    Ok(())
}

/// Session teardown: release leases and memberships of the connection.
pub(super) fn disconnect(
    conn: &Connection,
    connection_id: &str,
) -> Result<(StreamReply, Effects), CmdError> {
    let mut effects = Effects::default();
    let memberships: Vec<(Vec<u8>, Vec<u8>, String)> = query_vec(
        conn,
        "SELECT epoch_id, stream_id, consumer_id FROM members WHERE connection_id=?1",
        [connection_id],
        |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, String>(2)?,
            ))
        },
        "Cannot scan members",
    )?;
    for (epoch_id, stream_id, consumer_id) in memberships {
        let epoch_id = blob16(&epoch_id, "epoch id")?;
        let stream_id = blob16(&stream_id, "stream id")?;
        let Some(mut epoch) = load_epoch(conn, &epoch_id)? else {
            continue;
        };
        let Some(stream) = load_stream_by_id(conn, &stream_id)? else {
            continue;
        };
        let names = group_stream_names(conn, &epoch)?;
        release_member_leases(
            conn,
            &mut epoch,
            &stream,
            &consumer_id,
            connection_id,
            &mut effects,
            &names.0,
            &names.1,
        )?;
        sql(
            exec(
                conn,
                "DELETE FROM members WHERE epoch_id=?1 AND consumer_id=?2",
                params![epoch.id.as_slice(), consumer_id],
            ),
            "Cannot remove member",
        )?;
        save_epoch(conn, &epoch)?;
    }
    Ok((StreamReply::Unit, effects))
}

pub(super) fn load_stream_by_id(conn: &Connection, id: &[u8; 16]) -> R<Option<StreamRow>> {
    let row = query_one(
        conn,
        "SELECT name, config_json, last_seq, retained_after_seq, last_key_id, logical_bytes
         FROM streams WHERE id=?1",
        [id.as_slice()],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                blob8(r, 2, "last_seq")?,
                blob8(r, 3, "retained_after_seq")?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
            ))
        },
    )
    .optional()
    .map_err(|e| fatal("Cannot load stream", e))?;
    match row {
        Some((name, config_json, last_seq, retained_after, last_key_id, logical)) => {
            if logical < 0 {
                return Err(CmdError::Fatal(BrokerError::storage(
                    "Corrupt storage: negative logical_bytes",
                )));
            }
            Ok(Some(StreamRow {
                id: *id,
                name,
                config: parse_config(&config_json)?,
                last_seq,
                retained_after,
                last_key_id,
                logical_bytes: logical as u64,
            }))
        }
        None => Ok(None),
    }
}

/// `(stream_name, group_name)` for wakeups; group may outlive its stream
/// row during GC only by FK ordering, so a missing row is corruption.
pub(super) fn group_stream_names(conn: &Connection, epoch: &EpochRow) -> R<(String, String)> {
    query_one(
        conn,
        "SELECT s.name, g.name FROM groups g JOIN streams s ON s.id=g.stream_id
         WHERE g.id=?1",
        [epoch.group_id.as_slice()],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
    )
    .optional()
    .map_err(|e| fatal("Cannot load names", e))?
    .ok_or_else(|| fatal("Corrupt storage: epoch without group", ""))
}

/// Seek: swap the group onto a fresh epoch. Members bound to the old epoch are
/// fenced on their next call; the old epoch is garbage-collected lazily.
pub(super) fn seek(
    conn: &Connection,
    name: &str,
    group_name: &str,
    target: &SeekTarget,
    _ctx: &ExecCtx,
) -> Result<(StreamReply, Effects), CmdError> {
    let stream = require_stream(conn, name)?;
    let start_after = match target {
        SeekTarget::Beginning => stream.retained_after,
        SeekTarget::End => stream.last_seq,
    };
    let mut effects: Effects = Effects::default();
    match load_group(conn, &stream.id, group_name)? {
        Some(group) => {
            let epoch_id = Uuid::new_v4().into_bytes();
            let keyless_cursor = keyless_boundary(conn, &stream, start_after)?;
            sql(
                exec(conn,
                    "INSERT INTO group_epochs(id, group_id, stream_id, start_after_seq, scanned_seq,
                        keyless_cursor_pos, keyless_ticket, next_ready_ticket, pending_count,
                        max_pending, max_pending_bytes)
                     VALUES (?1,?2,?3,?4,?4,?5,1,2,0,?6,?7)",
                    params![
                        epoch_id.as_slice(),
                        group.id.as_slice(),
                        stream.id.as_slice(),
                        encode_u64(start_after).as_slice(),
                        encode_u64(keyless_cursor).as_slice(),
                        stream.config.max_ack_pending as i64,
                        stream.config.max_ack_pending_bytes as i64,
                    ],
                ),
                "Cannot create epoch",
            )?;
            sql(
                exec(
                    conn,
                    "UPDATE groups SET active_epoch=?2 WHERE id=?1",
                    params![group.id.as_slice(), epoch_id.as_slice()],
                ),
                "Cannot swap epoch",
            )?;
            effects.followups.push(Continuation::Gc);
            effects.wake(name, group_name);
        }
        None => {
            create_group_and_epoch(conn, &stream, group_name, start_after)?;
        }
    }
    Ok((StreamReply::Unit, effects))
}
