use super::*;

// DLS
// ---------------------------------------------------------------------------

/// Flatten retained range members in seq order for `peek_dls`. The join
/// itself filters memberless ranges, so `first_seq` is only an index aid.
pub(super) fn peek_dls(
    conn: &Connection,
    name: &str,
    group_name: &str,
    limit: usize,
    offset: usize,
) -> Result<(StreamReply, Effects), CmdError> {
    let stream = require_stream(conn, name)?;
    let group = require_group(conn, &stream.id, group_name)?;
    let epoch = require_epoch(conn, &group)?;
    let rows = query_vec(
        conn,
        "SELECT e.seq, r.reason, r.attempts, k.key
         FROM dls_ranges r
         JOIN events e ON e.stream_id=r.stream_id AND e.key_id=r.key_id
             AND e.key_pos >= r.first_pos AND (r.last_pos IS NULL OR e.key_pos <= r.last_pos)
         JOIN stream_keys k ON k.stream_id=e.stream_id AND k.key_id=e.key_id
         WHERE r.epoch_id=?1
         ORDER BY e.seq LIMIT ?2 OFFSET ?3",
        params![epoch.id.as_slice(), limit as i64, offset as i64],
        |r| {
            let reason_kind = r.get::<_, i64>(1)?;
            Ok((
                blob8(r, 0, "seq")?,
                reason_kind,
                r.get::<_, i64>(2)?,
                r.get::<_, Vec<u8>>(3)?,
            ))
        },
        "Cannot peek DLS",
    )?;
    let entries = rows
        .into_iter()
        .map(|(seq, reason, attempts, key)| DlsEntry {
            seq,
            reason: DlsReason::from_i64(reason)
                .unwrap_or(DlsReason::MaxDeliveries)
                .describe(stream.config.max_deliveries),
            attempts: attempts.max(0) as u32,
            key: Bytes::from(key),
        })
        .collect();
    Ok((StreamReply::DlsEntries(entries), Effects::default()))
}

struct RangeRow {
    first_pos: u64,
    last_pos: Option<u64>,
    reason: i64,
    attempts: i64,
}

/// Locate the range containing `(key_id, pos)` for `epoch`.
fn find_range(
    conn: &Connection,
    epoch_id: &[u8; 16],
    key_id: i64,
    pos: u64,
) -> R<Option<RangeRow>> {
    let result = query_one(
        conn,
        "SELECT first_pos, last_pos, reason, attempts FROM dls_ranges
         WHERE epoch_id=?1 AND key_id=?2 AND first_pos<=?3
           AND (last_pos IS NULL OR ?3<=last_pos)
         ORDER BY first_pos DESC LIMIT 1",
        params![epoch_id.as_slice(), key_id, encode_u64(pos).as_slice()],
        |r| {
            Ok((
                blob8(r, 0, "first_pos")?,
                opt_blob8(r, 1, "last_pos")?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ))
        },
    )
    .optional()
    .map_err(|e| fatal("Cannot locate DLS range", e))?
    .map(|(first_pos, last_pos, reason, attempts)| RangeRow {
        first_pos,
        last_pos,
        reason,
        attempts,
    });
    Ok(result)
}

/// Remove `pos` from its containing range, splitting into left/right pieces.
/// Returns false when the position is not a member.
fn remove_dls_point(
    conn: &Connection,
    epoch: &EpochRow,
    key_id: i64,
    pos: u64,
) -> R<bool> {
    let Some(range) = find_range(conn, &epoch.id, key_id, pos)? else {
        return Ok(false);
    };
    let reason = DlsReason::from_i64(range.reason).unwrap_or(DlsReason::MaxDeliveries);
    sql(
        exec(
            conn,
            "DELETE FROM dls_ranges WHERE epoch_id=?1 AND key_id=?2 AND first_pos=?3",
            params![
                epoch.id.as_slice(),
                key_id,
                encode_u64(range.first_pos).as_slice()
            ],
        ),
        "Cannot remove DLS range",
    )?;
    if range.first_pos < pos {
        insert_range(
            conn,
            epoch,
            key_id,
            range.first_pos,
            Some(pos - 1),
            reason,
            range.attempts,
        )?;
    }
    let right_exists = match range.last_pos {
        None => true,
        Some(last) => pos < last,
    };
    if right_exists {
        insert_range(
            conn,
            epoch,
            key_id,
            pos + 1,
            range.last_pos,
            reason,
            range.attempts,
        )?;
    }
    Ok(true)
}

/// A parked lane resumes when no retained DLS member remains for the key:
/// the original cursor jumps to the key tail covered by parking and the head
/// is rebuilt from remaining replay intents. Returns true if it became READY.
pub(super) fn try_unpark_lane(conn: &Connection, epoch: &mut EpochRow, key_id: i64) -> R<bool> {
    let Some(lane) = load_lane(conn, &epoch.id, key_id)? else {
        return Ok(false);
    };
    if lane.state != LaneState::Parked as i64 {
        return Ok(false);
    }
    let has_members = query_one(
        conn,
        "SELECT 1 FROM dls_ranges r JOIN events e ON e.stream_id=r.stream_id
             AND e.key_id=r.key_id AND e.key_pos>=r.first_pos
             AND (r.last_pos IS NULL OR e.key_pos<=r.last_pos)
         WHERE r.epoch_id=?1 AND r.key_id=?2 LIMIT 1",
        params![epoch.id.as_slice(), key_id],
        |r| r.get::<_, i64>(0),
    )
    .optional()
    .map_err(|e| fatal("Cannot check DLS membership", e))?
    .is_some();
    if has_members {
        return Ok(false);
    }
    // All ranges of this key are memberless: drop them and resume originals.
    sql(
        exec(
            conn,
            "DELETE FROM dls_ranges WHERE epoch_id=?1 AND key_id=?2",
            params![epoch.id.as_slice(), key_id],
        ),
        "Cannot clear memberless ranges",
    )?;
    let tail = key_tail_pos(conn, &epoch.stream_id, key_id)?;
    let tail_seq: u64 = query_one(
        conn,
        "SELECT seq FROM events WHERE stream_id=?1 AND key_id=?2 AND key_pos=?3",
        params![
            epoch.stream_id.as_slice(),
            key_id,
            encode_u64(tail).as_slice()
        ],
        |r| blob8(r, 0, "seq"),
    )
    .optional()
    .map_err(|e| fatal("Cannot load key tail sequence", e))?
    .unwrap_or(0);
    // The cursor jump rides on the recompute write — no separate UPDATE + reload.
    let mut lane = lane;
    lane.cursor_pos = tail;
    lane.cursor_seq = tail_seq;
    recompute_lane(conn, epoch, &lane)
}

pub(super) fn dls_point_op(
    conn: &Connection,
    name: &str,
    group_name: &str,
    seq: u64,
    replay: bool,
) -> Result<(StreamReply, Effects), CmdError> {
    let stream = require_stream(conn, name)?;
    let group = require_group(conn, &stream.id, group_name)?;
    let mut epoch = require_epoch(conn, &group)?;
    let mut effects = Effects::default();

    // The target event must still be retained.
    let event = query_one(
        conn,
        "SELECT key_id, key_pos FROM events WHERE stream_id=?1 AND seq=?2",
        params![stream.id.as_slice(), encode_u64(seq).as_slice()],
        |r| Ok((r.get::<_, i64>(0)?, blob8(r, 1, "key_pos")?)),
    )
    .optional()
    .map_err(|e| fatal("Cannot load event for DLS operation", e))?;
    let Some((key_id, key_pos)) = event else {
        return Err(expected(BrokerError::not_found(format!(
            "Sequence {seq} is not in the dead-letter store"
        ))));
    };

    if !remove_dls_point(conn, &epoch, key_id, key_pos)? {
        return Err(expected(BrokerError::not_found(format!(
            "Sequence {seq} is not in the dead-letter store"
        ))));
    }

    if replay {
        if key_id == 0 {
            // Keyless replays materialize as READY delivery rows.
            let ticket = take_ticket(&mut epoch)?;
            sql(
                exec(
                    conn,
                    "INSERT INTO keyless_deliveries(epoch_id, stream_id, seq, key_pos, origin,
                        state, attempts, ready_ticket)
                     VALUES (?1,?2,?3,?4,1,1,0,?5)",
                    params![
                        epoch.id.as_slice(),
                        epoch.stream_id.as_slice(),
                        encode_u64(seq).as_slice(),
                        encode_u64(key_pos).as_slice(),
                        ticket,
                    ],
                ),
                "Cannot queue keyless replay",
            )?;
        } else {
            sql(
                exec(
                    conn,
                    "INSERT INTO replay_intents(epoch_id, stream_id, key_id, key_pos, seq)
                     VALUES (?1,?2,?3,?4,?5)",
                    params![
                        epoch.id.as_slice(),
                        epoch.stream_id.as_slice(),
                        key_id,
                        encode_u64(key_pos).as_slice(),
                        encode_u64(seq).as_slice(),
                    ],
                ),
                "Cannot record replay intent",
            )?;
            sql(
                exec(
                    conn,
                    "UPDATE key_lanes SET has_replay=1 WHERE epoch_id=?1 AND key_id=?2",
                    params![epoch.id.as_slice(), key_id],
                ),
                "Cannot mark replay intent",
            )?;
            // If the removal emptied the DLS membership, the lane resumes and
            // the intent becomes deliverable immediately.
            if try_unpark_lane(conn, &mut epoch, key_id)? {
                effects.wake(name, group_name);
            } else {
                // Still parked, or already live: the intent may already be the
                // head candidate on an EMPTY lane.
                if let Some(lane) = load_lane(conn, &epoch.id, key_id)? {
                    if lane.state == LaneState::Empty as i64
                        && recompute_lane(conn, &mut epoch, &lane)?
                    {
                        effects.wake(name, group_name);
                    }
                }
            }
        }
        effects.wake(name, group_name);
    } else if key_id != 0 && try_unpark_lane(conn, &mut epoch, key_id)? {
        effects.wake(name, group_name);
    }

    save_epoch(conn, &epoch)?;
    Ok((StreamReply::Unit, effects))
}

/// Purge resolves every parked membership of the group; parked lanes resume
/// at the key tail and keep outstanding replay intents.
pub(super) fn purge_dls(
    conn: &Connection,
    name: &str,
    group_name: &str,
) -> Result<(StreamReply, Effects), CmdError> {
    let stream = require_stream(conn, name)?;
    let group = require_group(conn, &stream.id, group_name)?;
    let mut epoch = require_epoch(conn, &group)?;
    let mut effects = Effects::default();

    let count: i64 = query_one(
        conn,
        "SELECT COUNT(*) FROM dls_ranges r
         JOIN events e ON e.stream_id=r.stream_id AND e.key_id=r.key_id
             AND e.key_pos >= r.first_pos AND (r.last_pos IS NULL OR e.key_pos <= r.last_pos)
         WHERE r.epoch_id=?1",
        [epoch.id.as_slice()],
        |r| r.get(0),
    )
    .map_err(|e| fatal("Cannot count DLS members", e))?;

    sql(
        exec(
            conn,
            "DELETE FROM dls_ranges WHERE epoch_id=?1",
            [epoch.id.as_slice()],
        ),
        "Cannot purge DLS",
    )?;

    let parked: Vec<LaneRow> = query_vec(
        conn,
        &format!("SELECT {LANE_COLS} FROM key_lanes WHERE epoch_id=?1 AND state=3"),
        [epoch.id.as_slice()],
        |r| lane_row(r, 0),
        "Cannot scan parked lanes",
    )?;
    // Key tails for all parked lanes in one IN-scan on stream_keys.
    let tails: std::collections::HashMap<i64, (u64, u64)> = if parked.is_empty() {
        std::collections::HashMap::new()
    } else {
        let mut text = String::from(
            "SELECT k.key_id, k.last_pos, e.seq FROM stream_keys k
             LEFT JOIN events e ON e.stream_id=k.stream_id AND e.key_id=k.key_id
                 AND e.key_pos=k.last_pos
             WHERE k.stream_id=?1 AND k.key_id IN (",
        );
        let mut values: Vec<rusqlite::types::Value> = Vec::with_capacity(parked.len() + 1);
        values.push(rusqlite::types::Value::Blob(epoch.stream_id.to_vec()));
        for (i, lane) in parked.iter().enumerate() {
            if i > 0 {
                text.push(',');
            }
            text.push_str(&format!("?{}", i + 2));
            values.push(rusqlite::types::Value::Integer(lane.key_id));
        }
        text.push(')');
        query_vec(
            conn,
            &text,
            rusqlite::params_from_iter(values),
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    (
                        blob8(r, 1, "last_pos")?,
                        opt_blob8(r, 2, "tail_seq")?.unwrap_or(0),
                    ),
                ))
            },
            "Cannot load key tails",
        )?
        .into_iter()
        .collect()
    };
    let mut resumed = false;
    for mut lane in parked {
        let (tail, tail_seq) = tails.get(&lane.key_id).copied().unwrap_or((0, 0));
        // The cursor jump rides on the recompute write — no UPDATE + reload.
        lane.cursor_pos = tail;
        lane.cursor_seq = tail_seq;
        if recompute_lane(conn, &mut epoch, &lane)? {
            resumed = true;
        }
    }
    if resumed || count > 0 {
        effects.wake(name, group_name);
    }
    save_epoch(conn, &epoch)?;
    Ok((StreamReply::Count(count.max(0) as usize), effects))
}
