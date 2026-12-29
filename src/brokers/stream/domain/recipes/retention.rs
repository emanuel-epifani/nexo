use super::*;

// Retention
// ---------------------------------------------------------------------------

/// Entry point for the runtime timer: first page of the retention sweep.
pub(super) fn retention_tick(
    conn: &Connection,
    ctx: &ExecCtx,
) -> Result<(StreamReply, Effects), CmdError> {
    retention_page(conn, ctx, None)
}

/// One bounded retention slice: at most 16 streams, one bounded prefix
/// deletion each. A stream whose own pass exhausts its budget reschedules
/// from the preceding id so the next slice resumes right before it; a full
/// page reschedules after the last processed stream. Re-enqueues itself via
/// `Continuation::Retention` while work remains, then hands off to key
/// pruning.
pub(super) fn retention_page(
    conn: &Connection,
    ctx: &ExecCtx,
    after: Option<[u8; 16]>,
) -> Result<(StreamReply, Effects), CmdError> {
    let stream_ids: Vec<Vec<u8>> = query_vec(
        conn,
        "SELECT id FROM streams WHERE deleted=0 AND id>?1 ORDER BY id LIMIT 17",
        [after.map(|v| v.to_vec()).unwrap_or_default()],
        |r| r.get::<_, Vec<u8>>(0),
        "Cannot list streams",
    )?;
    let mut effects = Effects::default();
    let mut previous: Option<[u8; 16]> = after;
    let mut processed = 0usize;
    for id in &stream_ids {
        if processed == 16 {
            // Row 17 exists only as a sentinel: the page is full, resume
            // after the last stream actually processed.
            effects.followups.push(Continuation::Retention { after: previous });
            return Ok((StreamReply::Unit, effects));
        }
        let id = blob16(id, "stream id")?;
        let Some(stream) = load_stream_by_id(conn, &id)? else {
            previous = Some(id);
            processed += 1;
            continue;
        };
        if retain_stream(conn, &stream, ctx.now_ms, &mut effects)? {
            effects.followups.push(Continuation::Retention { after: previous });
            return Ok((StreamReply::Unit, effects));
        }
        previous = Some(id);
        processed += 1;
    }
    effects
        .followups
        .push(Continuation::PruneKeys { after: None });
    Ok((StreamReply::Unit, effects))
}

/// Delete a bounded expired prefix of `stream`'s events. The walk stops at
/// the first non-expired event so `retained_after_seq` stays a contiguous
/// marker.
/// Returns true when the budget was exhausted (more work likely remains).
///
/// Ordering inside the transaction:
///   A) collect the expired prefix,
///   B) remove rows with FK references into it (deliveries, intents) and
///      refund pending credits for leases that lose their head,
///   C) delete the event prefix and charge the stream,
///   D) recompute derived state (lane cursors/heads/frontiers, range clips,
///      unpark checks) against the post-delete view.
fn retain_stream(
    conn: &Connection,
    stream: &StreamRow,
    now_ms: u64,
    effects: &mut Effects,
) -> R<bool> {
    let cfg = &stream.config.retention;
    let age_cutoff = cfg.max_age_ms.map(|a| now_ms.saturating_sub(a));
    let mut excess = stream
        .logical_bytes
        .saturating_sub(cfg.max_bytes.unwrap_or(u64::MAX));
    if age_cutoff.is_none() && excess == 0 {
        return Ok(false);
    }

    // Phase A: collect the expired prefix.
    let mut deleted: Vec<(u64, i64, u64, u64)> = Vec::new();
    let mut scanned_all = false;
    {
        let mut stmt = sql(
            conn.prepare_cached(
                "SELECT seq, key_id, key_pos, timestamp_ms, logical_bytes FROM events
                 WHERE stream_id=?1 ORDER BY seq LIMIT ?2",
            ),
            "Cannot scan events for retention",
        )?;
        let mut rows = sql(
            stmt.query(params![stream.id.as_slice(), (BATCH_LIMIT + 1) as i64]),
            "Cannot scan events for retention",
        )?;
        loop {
            let Some(row) = sql(rows.next(), "Cannot scan events for retention")? else {
                scanned_all = true;
                break;
            };
            let seq = blob8(row, 0, "seq")?;
            let key_id = row.get::<_, i64>(1)?;
            let key_pos = blob8(row, 2, "key_pos")?;
            let ts = row.get::<_, i64>(3)? as u64;
            let logical = row.get::<_, i64>(4)?.max(0) as u64;
            let expired = age_cutoff.is_some_and(|c| ts < c) || excess > 0;
            if !expired || deleted.len() == BATCH_LIMIT {
                break;
            }
            excess = excess.saturating_sub(logical);
            deleted.push((seq, key_id, key_pos, logical));
        }
    }
    if deleted.is_empty() {
        return Ok(false);
    }
    // If we stopped because of the budget and the scan had not ended, another
    // batch may remain. If we stopped on the first non-expired event, only a
    // byte-overflow tail could remain — but excess>0 implies the prefix walk
    // itself continued, so budget-exhaustion is the only "more" signal needed.
    let more = !scanned_all && deleted.len() == BATCH_LIMIT;
    let Some((boundary_seq, ..)) = deleted.last().copied() else {
        return Ok(false);
    };
    // A compact lease is affected iff its head expires. If a large fanout
    // needs another slice, leave the event prefix intact until all leases
    // referencing it are visible to the ordinary retention transitions.
    if page::retain(conn, stream, boundary_seq)? {
        return Ok(true);
    }
    exec(
        conn,
        "DELETE FROM ack_blocks WHERE stream_id=? AND last_seq<=?",
        params![stream.id, encode_u64(boundary_seq)],
    )?;
    let mut key_deleted_pos: std::collections::HashMap<i64, u64> = std::collections::HashMap::new();
    let mut deleted_bytes: u64 = 0;
    for (_, key_id, key_pos, logical) in &deleted {
        *key_deleted_pos.entry(*key_id).or_insert(0) =
            (*key_deleted_pos.get(key_id).unwrap_or(&0)).max(*key_pos);
        deleted_bytes += logical;
    }

    let mut dirty_epochs: std::collections::HashMap<[u8; 16], EpochRow> =
        std::collections::HashMap::new();
    let epoch_of = |conn: &Connection,
                    dirty: &mut std::collections::HashMap<[u8; 16], EpochRow>,
                    epoch_id: [u8; 16]| {
        if let std::collections::hash_map::Entry::Vacant(e) = dirty.entry(epoch_id) {
            if let Some(v) = load_epoch(conn, &epoch_id)? {
                e.insert(v);
            }
        }
        Ok::<bool, CmdError>(dirty.contains_key(&epoch_id))
    };

    // Phase B: drop FK references into the deleted prefix and refund credits.
    let expired_keyless: Vec<(Vec<u8>, Vec<u8>, i64, i64)> = query_vec(
        conn,
        "SELECT epoch_id, seq, state, lease_bytes FROM keyless_deliveries
         WHERE stream_id=?1 AND seq<=?2",
        params![stream.id.as_slice(), encode_u64(boundary_seq).as_slice()],
        |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
            ))
        },
        "Cannot scan keyless deliveries for retention",
    )?;
    for (epoch_blob, seq_blob, state, lease_bytes) in expired_keyless {
        let epoch_id = blob16(&epoch_blob, "epoch id")?;
        if epoch_of(conn, &mut dirty_epochs, epoch_id)? && state == LaneState::Leased as i64 {
            if let Some(e) = dirty_epochs.get_mut(&epoch_id) {
                e.pending -= 1;
                e.pending_bytes -= lease_bytes;
            }
        }
        sql(
            exec(
                conn,
                "DELETE FROM keyless_deliveries WHERE epoch_id=?1 AND seq=?2",
                params![epoch_id.as_slice(), seq_blob.as_slice()],
            ),
            "Cannot expire keyless delivery",
        )?;
    }
    sql(
        exec(
            conn,
            "DELETE FROM replay_intents WHERE stream_id=?1 AND seq<=?2",
            params![stream.id.as_slice(), encode_u64(boundary_seq).as_slice()],
        ),
        "Cannot expire replay intents",
    )?;

    // Phase C: delete the event prefix and charge the stream.
    sql(
        exec(
            conn,
            "DELETE FROM events WHERE stream_id=?1 AND seq<=?2",
            params![stream.id.as_slice(), encode_u64(boundary_seq).as_slice()],
        ),
        "Cannot delete expired events",
    )?;
    sql(
        exec(
            conn,
            "UPDATE streams SET retained_after_seq=?2, logical_bytes=logical_bytes-?3 WHERE id=?1",
            params![
                stream.id.as_slice(),
                encode_u64(boundary_seq).as_slice(),
                deleted_bytes as i64,
            ],
        ),
        "Cannot update stream retention state",
    )?;
    for (key_id, dpos) in &key_deleted_pos {
        sql(
            exec(
                conn,
                "UPDATE stream_keys SET retained_after_pos=?3
                 WHERE stream_id=?1 AND key_id=?2 AND retained_after_pos<?3",
                params![stream.id.as_slice(), key_id, encode_u64(*dpos).as_slice()],
            ),
            "Cannot advance retained position",
        )?;
    }

    // Phase D: derived state against the post-delete view. The keyless
    // source needs no cursor rewrite: its scan naturally seeks the first
    // retained position beyond the cursor, and new joins start from the
    // retained-position sentinel.
    retain_stream_ranges(conn, stream, &key_deleted_pos, boundary_seq)?;
    retain_stream_lanes(
        conn,
        stream,
        &key_deleted_pos,
        boundary_seq,
        &mut dirty_epochs,
    )?;

    // Credit refunds can unblock a fetch even if no lane became READY.
    for epoch in dirty_epochs.values() {
        save_epoch(conn, epoch)?;
        let (s, g) = group_stream_names(conn, epoch)?;
        effects.wake(&s, &g);
    }
    Ok(more)
}

/// Clip or drop `dls_ranges` members that expired for the deleted keys, then
/// refresh `first_seq` (first retained member) on the survivors.
fn retain_stream_ranges(
    conn: &Connection,
    stream: &StreamRow,
    key_deleted_pos: &std::collections::HashMap<i64, u64>,
    boundary_seq: u64,
) -> R<()> {
    for (key_id, dpos) in key_deleted_pos {
        let ranges: Vec<(Vec<u8>, u64, Option<u64>)> = query_vec(
            conn,
            "SELECT epoch_id, first_pos, last_pos FROM dls_ranges
             WHERE stream_id=?1 AND key_id=?2",
            params![stream.id.as_slice(), key_id],
            |r| {
                Ok((
                    r.get::<_, Vec<u8>>(0)?,
                    blob8(r, 1, "first_pos")?,
                    opt_blob8(r, 2, "last_pos")?,
                ))
            },
            "Cannot scan DLS ranges",
        )?;
        for (epoch_blob, first_pos, last_pos) in ranges {
            let epoch_id = blob16(&epoch_blob, "epoch id")?;
            let fully = last_pos.is_some_and(|l| l <= *dpos);
            let clipped_front = *dpos >= first_pos;
            if fully {
                sql(
                    exec(
                        conn,
                        "DELETE FROM dls_ranges WHERE epoch_id=?1 AND key_id=?2 AND first_pos=?3",
                        params![
                            epoch_id.as_slice(),
                            key_id,
                            encode_u64(first_pos).as_slice()
                        ],
                    ),
                    "Cannot drop expired range",
                )?;
                continue;
            }
            if clipped_front {
                // Reinsert shifted; first_seq is recomputed below.
                sql(
                    exec(
                        conn,
                        "UPDATE dls_ranges SET first_pos=?4, first_seq=NULL
                         WHERE epoch_id=?1 AND key_id=?2 AND first_pos=?3",
                        params![
                            epoch_id.as_slice(),
                            key_id,
                            encode_u64(first_pos).as_slice(),
                            encode_u64(dpos + 1).as_slice(),
                        ],
                    ),
                    "Cannot clip range front",
                )?;
                // PK changed → the row now sits under (epoch, key, dpos+1).
            }
            // Refresh first_seq where the former member seq was deleted.
            let needs_refresh: bool = query_one(
                conn,
                "SELECT first_seq FROM dls_ranges WHERE epoch_id=?1 AND key_id=?2 AND first_pos=?3",
                params![
                    epoch_id.as_slice(),
                    key_id,
                    encode_u64(if clipped_front { dpos + 1 } else { first_pos }).as_slice()
                ],
                |r| opt_blob8(r, 0, "first_seq"),
            )
            .optional()
            .map_err(|e| fatal("Cannot inspect range", e))?
            .flatten()
            .is_none_or(|s| s <= boundary_seq);
            if needs_refresh {
                let new_first = first_retained_seq_in_range(
                    conn,
                    &stream.id,
                    *key_id,
                    if clipped_front { dpos + 1 } else { first_pos },
                    last_pos,
                )?;
                sql(
                    exec(
                        conn,
                        "UPDATE dls_ranges SET first_seq=?4
                         WHERE epoch_id=?1 AND key_id=?2 AND first_pos=?3",
                        params![
                            epoch_id.as_slice(),
                            key_id,
                            encode_u64(if clipped_front { dpos + 1 } else { first_pos }).as_slice(),
                            new_first.map(encode_u64).map(|b| b.to_vec()),
                        ],
                    ),
                    "Cannot refresh range member",
                )?;
            }
        }
    }
    Ok(())
}

/// Recompute lanes of the deleted keys: cursor advance, expired-head lease
/// retirement, head/frontier rebuild, and unpark checks for parked lanes.
fn retain_stream_lanes(
    conn: &Connection,
    stream: &StreamRow,
    key_deleted_pos: &std::collections::HashMap<i64, u64>,
    boundary_seq: u64,
    dirty_epochs: &mut std::collections::HashMap<[u8; 16], EpochRow>,
) -> R<()> {
    for (key_id, dpos) in key_deleted_pos {
        let lane_epochs: Vec<Vec<u8>> = query_vec(
            conn,
            "SELECT epoch_id FROM key_lanes WHERE stream_id=?1 AND key_id=?2",
            params![stream.id.as_slice(), key_id],
            |r| r.get::<_, Vec<u8>>(0),
            "Cannot scan lanes for retention",
        )?;
        for epoch_blob in lane_epochs {
            let epoch_id = blob16(&epoch_blob, "epoch id")?;
            let epoch = match dirty_epochs.entry(epoch_id) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(v) => {
                    let Some(loaded) = load_epoch(conn, &epoch_id)? else {
                        continue;
                    };
                    v.insert(loaded)
                }
            };
            let Some(mut lane) = load_lane(conn, &epoch_id, *key_id)? else {
                continue;
            };
            // Empty scan fences whose cursor expired carry no information:
            // the events they guarded are gone, so absence already means
            // resolved.
            if lane.state == LaneState::Empty as i64 && lane.cursor_pos <= *dpos {
                sql(
                    exec(
                        conn,
                        "DELETE FROM key_lanes WHERE epoch_id=?1 AND key_id=?2",
                        params![epoch_id.as_slice(), key_id],
                    ),
                    "Cannot retire expired scan fence",
                )?;
                continue;
            }
            if lane.cursor_pos < *dpos {
                sql(
                    exec(
                        conn,
                        "UPDATE key_lanes SET cursor_pos=?3, cursor_seq=X'0000000000000000'
                         WHERE epoch_id=?1 AND key_id=?2",
                        params![epoch_id.as_slice(), key_id, encode_u64(*dpos).as_slice()],
                    ),
                    "Cannot advance lane cursor",
                )?;
                lane.cursor_pos = *dpos;
            }
            match LaneState::from_i64(lane.state) {
                Some(LaneState::Parked) => {
                    try_unpark_lane(conn, epoch, *key_id)?;
                }
                Some(LaneState::Leased) | Some(LaneState::Waiting) => {
                    if lane.head_seq.is_some_and(|s| s <= boundary_seq) {
                        if lane.state == LaneState::Leased as i64 {
                            epoch.pending -= lane.lease_count - lane.lease_acked;
                            epoch.pending_bytes -= lane.lease_bytes;
                        }
                        sql(
                            exec(
                                conn,
                                &format!(
                                    "UPDATE key_lanes SET state=0, head_seq=NULL, head_pos=NULL,
                                        head_origin=NULL, deadline_ms=NULL, {CLEAR_LEASE}
                                     WHERE epoch_id=?1 AND key_id=?2"
                                ),
                                params![epoch_id.as_slice(), key_id],
                            ),
                            "Cannot retire expired lease",
                        )?;
                        let Some(lane) = load_lane(conn, &epoch_id, *key_id)? else {
                            continue;
                        };
                        recompute_lane(conn, epoch, &lane)?;
                    }
                }
                Some(LaneState::Ready) | Some(LaneState::Empty) => {
                    let stale = lane.head_seq.is_some_and(|s| s <= boundary_seq)
                        || lane.normal_seq.is_some_and(|s| s <= boundary_seq);
                    if stale {
                        recompute_lane(conn, epoch, &lane)?;
                    }
                }
                None => {
                    return Err(CmdError::Fatal(BrokerError::storage(
                        "Corrupt storage: invalid lane state",
                    )))
                }
            }
        }
    }
    Ok(())
}
