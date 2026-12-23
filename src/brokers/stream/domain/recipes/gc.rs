use super::*;

// Continuations: epoch init, garbage collection
// ---------------------------------------------------------------------------

/// Page one slice of key lanes for a fresh epoch; re-enqueues until the
/// target key id is reached.
pub fn init_epoch(
    conn: &Connection,
    epoch_id: &[u8; 16],
) -> Result<(StreamReply, Effects), CmdError> {
    let mut effects = Effects::default();
    let Some(mut epoch) = load_epoch(conn, epoch_id)? else {
        return Ok((StreamReply::Unit, effects));
    };
    let active: bool = sql(
        query_one(
            conn,
            "SELECT EXISTS(SELECT 1 FROM groups g JOIN streams s ON s.id = g.stream_id
             WHERE g.id = ?1 AND g.active_epoch = ?2 AND s.deleted = 0)",
            params![epoch.group_id.as_slice(), epoch.id.as_slice()],
            |r| r.get(0),
        ),
        "Cannot check active epoch",
    )?;
    if !active {
        return Ok((StreamReply::Unit, effects));
    }
    if epoch.initialized {
        return Ok((StreamReply::Unit, effects));
    }
    let keys: Vec<(i64, u64)> = query_vec(
        conn,
        "SELECT key_id, last_pos FROM stream_keys
         WHERE stream_id=?1 AND key_id>?2 AND key_id<=?3
         ORDER BY key_id LIMIT ?4",
        params![
            epoch.stream_id.as_slice(),
            epoch.init_cursor,
            epoch.init_target,
            INIT_PAGE + 1
        ],
        |r| Ok((r.get::<_, i64>(0)?, blob8(r, 1, "last_pos")?)),
        "Cannot scan keys for epoch init",
    )?;
    let mut last_key = epoch.init_cursor;
    for (processed, (key_id, last_pos)) in keys.iter().enumerate() {
        if processed == INIT_PAGE as usize {
            break;
        }
        last_key = *key_id;
        let boundary = key_boundary_pos(conn, &epoch.stream_id, *key_id, epoch.start_after)?;
        // Materialize only lanes with pending originals; a key with nothing to
        // deliver lazily gets its lane on the next publish.
        if boundary < *last_pos
            && next_event_pos(conn, &epoch.stream_id, *key_id, boundary)?.is_some()
        {
            sql(
                exec(
                    conn,
                    "INSERT INTO key_lanes(epoch_id, stream_id, key_id, cursor_pos, state,
                                           attempts, ready_ticket)
                     VALUES (?1,?2,?3,?4,0,0,0)
                     ON CONFLICT(epoch_id, key_id) DO NOTHING",
                    params![
                        epoch.id.as_slice(),
                        epoch.stream_id.as_slice(),
                        key_id,
                        encode_u64(boundary).as_slice(),
                    ],
                ),
                "Cannot create lane",
            )?;
            if let Some(lane) = load_lane(conn, &epoch.id, *key_id)? {
                if lane.state == LaneState::Empty as i64 && recompute_lane(conn, &mut epoch, &lane)?
                {
                    let names = group_stream_names(conn, &epoch)?;
                    effects.wake(&names.0, &names.1);
                }
            }
        }
    }
    epoch.init_cursor = last_key;
    // The page is done either when it filled (more keys may follow) or when
    // the scan exhausted the target range (fewer rows than the page size).
    if keys.len() <= INIT_PAGE as usize {
        epoch.init_cursor = epoch.init_target;
        epoch.initialized = true;
    }
    if !epoch.initialized {
        effects
            .followups
            .push(Continuation::InitEpoch { epoch_id: epoch.id });
    }
    save_epoch(conn, &epoch)?;
    // Wake the group once per page so long-polling fetches observe progress.
    if let Ok(names) = group_stream_names(conn, &epoch) {
        effects.wake(&names.0, &names.1);
    }
    Ok((StreamReply::Unit, effects))
}

/// Bounded GC: deleted streams lose their child rows then their root row;
/// epochs superseded by seek lose child rows then the epoch row.
pub fn gc_slice(conn: &Connection) -> Result<(StreamReply, Effects), CmdError> {
    let mut effects = Effects::default();
    let mut progress = false;

    // One deleted stream per slice. Child tables drain fully before their
    // parents are touched (FK order); the cyclic groups↔group_epochs pair is
    // deleted per-group in one step so the deferred active_epoch check is
    // never violated at commit.
    let deleted_stream: Option<Vec<u8>> = query_one(
        conn,
        "SELECT id FROM streams WHERE deleted=1 LIMIT 1",
        [],
        |r| r.get(0),
    )
    .optional()
    .map_err(|e| fatal("Cannot scan deleted streams", e))?;
    if let Some(id_blob) = deleted_stream {
        let stream_id = blob16(&id_blob, "stream id")?;
        let mut budget = BATCH_LIMIT as i64;
        let mut children_done = true;
        for table in [
            "key_lanes",
            "keyless_deliveries",
            "replay_intents",
            "members",
            "dls_ranges",
            "events",
            "stream_keys",
        ] {
            while budget > 0 {
                let n = sql(
                    exec(
                        conn,
                        &format!(
                            "DELETE FROM {table} WHERE rowid IN
                             (SELECT rowid FROM {table} WHERE stream_id=?1 LIMIT ?2)"
                        ),
                        params![stream_id.as_slice(), budget],
                    ),
                    "Cannot GC stream children",
                )?;
                budget -= n as i64;
                if n == 0 {
                    break;
                }
            }
            if budget <= 0 {
                children_done = false;
                break;
            }
        }
        if children_done {
            // Children are empty: reclaim group epochs + group rows one group
            // at a time so `groups.active_epoch` (deferred) is consistent at
            // commit. Group count is user-facing and small; each group is one
            // slice iteration.
            let group_ids: Vec<Vec<u8>> = query_vec(
                conn,
                "SELECT id FROM groups WHERE stream_id=?1 LIMIT ?2",
                params![stream_id.as_slice(), GROUP_GC_BATCH as i64],
                |r| r.get(0),
                "Cannot scan deleted groups",
            )?;
            let remaining_groups = group_ids.len() == GROUP_GC_BATCH;
            for gid in &group_ids {
                sql(
                    exec(
                        conn,
                        "DELETE FROM group_epochs WHERE stream_id=?1 AND group_id=?2",
                        params![stream_id.as_slice(), gid.as_slice()],
                    ),
                    "Cannot GC group epochs",
                )?;
                sql(
                    exec(
                        conn,
                        "DELETE FROM groups WHERE stream_id=?1 AND id=?2",
                        params![stream_id.as_slice(), gid.as_slice()],
                    ),
                    "Cannot GC group row",
                )?;
            }
            if !remaining_groups {
                sql(
                    exec(
                        conn,
                        "DELETE FROM streams WHERE id=?1",
                        params![stream_id.as_slice()],
                    ),
                    "Cannot delete stream row",
                )?;
            }
        }
        progress = true;
    }

    // One orphan epoch per slice: children drain fully before the epoch row
    // is removed.
    let orphan: Option<Vec<u8>> = query_one(
        conn,
        "SELECT e.id FROM group_epochs e
         WHERE NOT EXISTS (
             SELECT 1 FROM groups g
             WHERE g.stream_id=e.stream_id AND g.active_epoch=e.id)
         AND NOT EXISTS (
             SELECT 1 FROM streams s
             WHERE s.id=e.stream_id AND s.deleted=1)
         LIMIT 1",
        [],
        |r| r.get(0),
    )
    .optional()
    .map_err(|e| fatal("Cannot scan orphan epochs", e))?;
    if let Some(id_blob) = orphan {
        let epoch_id = blob16(&id_blob, "epoch id")?;
        let mut budget = BATCH_LIMIT as i64;
        let mut drained = true;
        for table in [
            "key_lanes",
            "keyless_deliveries",
            "replay_intents",
            "members",
            "dls_ranges",
        ] {
            while budget > 0 {
                let n = sql(
                    exec(
                        conn,
                        &format!(
                            "DELETE FROM {table} WHERE rowid IN
                             (SELECT rowid FROM {table} WHERE epoch_id=?1 LIMIT ?2)"
                        ),
                        params![epoch_id.as_slice(), budget],
                    ),
                    "Cannot GC epoch children",
                )?;
                budget -= n as i64;
                if n == 0 {
                    break;
                }
            }
            if budget <= 0 {
                drained = false;
                break;
            }
        }
        if drained {
            sql(
                exec(
                    conn,
                    "DELETE FROM group_epochs WHERE id=?1",
                    params![epoch_id.as_slice()],
                ),
                "Cannot delete epoch row",
            )?;
        }
        progress = true;
    }

    let pending_deleted: i64 = query_one(
        conn,
        "SELECT COUNT(*) FROM streams WHERE deleted=1",
        [],
        |r| r.get(0),
    )
    .map_err(|e| fatal("Cannot count deleted streams", e))?;
    let pending_orphans: i64 = query_one(
        conn,
        "SELECT COUNT(*) FROM group_epochs e
         WHERE NOT EXISTS (
             SELECT 1 FROM groups g
             WHERE g.stream_id=e.stream_id AND g.active_epoch=e.id)",
        [],
        |r| r.get(0),
    )
    .map_err(|e| fatal("Cannot count orphan epochs", e))?;
    if progress && (pending_deleted > 0 || pending_orphans > 0) {
        effects.followups.push(Continuation::Gc);
    }
    Ok((StreamReply::Unit, effects))
}

pub fn prune_keys(
    conn: &Connection,
    after: Option<([u8; 16], i64)>,
) -> Result<(StreamReply, Effects), CmdError> {
    let mut effects = Effects::default();
    let mut budget = BATCH_LIMIT as i64;
    let page_limit = (KEY_GC_PAGE as i64).min(budget);

    let candidates: Vec<(Vec<u8>, i64)> = match after {
        Some((sid, kid)) => query_vec(
            conn,
            "SELECT stream_id, key_id FROM stream_keys
             WHERE key_id > 0 AND last_pos = retained_after_pos
               AND (stream_id, key_id) > (?1, ?2)
             ORDER BY stream_id, key_id LIMIT ?3",
            params![sid.as_slice(), kid, page_limit],
            |r| Ok((r.get(0)?, r.get(1)?)),
            "Cannot scan retired stream keys",
        )?,
        None => query_vec(
            conn,
            "SELECT stream_id, key_id FROM stream_keys
             WHERE key_id > 0 AND last_pos = retained_after_pos
             ORDER BY stream_id, key_id LIMIT ?1",
            params![page_limit],
            |r| Ok((r.get(0)?, r.get(1)?)),
            "Cannot scan retired stream keys",
        )?,
    };
    let page_full = candidates.len() as i64 == page_limit;

    let mut cursor: Option<([u8; 16], i64)> = after;

    for (sid_blob, key_id) in &candidates {
        budget -= 1;
        if budget <= 0 {
            effects
                .followups
                .push(Continuation::PruneKeys { after: cursor });
            return Ok((StreamReply::Unit, effects));
        }
        let stream_id = blob16(sid_blob, "stream id")?;
        let blocked: bool = query_one(
            conn,
            "SELECT EXISTS(SELECT 1 FROM events
                WHERE stream_id = ?1 AND key_id = ?2)
              OR EXISTS(SELECT 1 FROM key_lanes
                WHERE stream_id = ?1 AND key_id = ?2 AND state <> 0)
              OR EXISTS(SELECT 1 FROM replay_intents
                WHERE stream_id = ?1 AND key_id = ?2)
              OR EXISTS(SELECT 1 FROM dls_ranges
                WHERE stream_id = ?1 AND key_id = ?2)",
            params![stream_id.as_slice(), key_id],
            |r| r.get(0),
        )
        .map_err(|e| fatal("Cannot check key obligations", e))?;
        if blocked {
            cursor = Some((stream_id, *key_id));
            continue;
        }

        let deleted = sql(
            exec(
                conn,
                "DELETE FROM key_lanes WHERE rowid IN (
                   SELECT rowid FROM key_lanes
                   WHERE stream_id = ?1 AND key_id = ?2 AND state = 0
                   LIMIT ?3)",
                params![stream_id.as_slice(), key_id, budget],
            ),
            "Cannot prune empty key lanes",
        )? as i64;
        budget -= deleted;

        let lanes_left: bool = query_one(
            conn,
            "SELECT EXISTS(SELECT 1 FROM key_lanes
                WHERE stream_id = ?1 AND key_id = ?2)",
            params![stream_id.as_slice(), key_id],
            |r| r.get(0),
        )
        .map_err(|e| fatal("Cannot recount key lanes", e))?;
        if budget <= 0 || lanes_left {
            effects
                .followups
                .push(Continuation::PruneKeys { after: cursor });
            return Ok((StreamReply::Unit, effects));
        }

        sql(
            exec(
                conn,
                "DELETE FROM stream_keys
                 WHERE stream_id = ?1 AND key_id = ?2
                   AND last_pos = retained_after_pos",
                params![stream_id.as_slice(), key_id],
            ),
            "Cannot prune retired stream key",
        )?;
        budget -= 1;
        cursor = Some((stream_id, *key_id));
    }

    if page_full || budget <= 0 {
        effects
            .followups
            .push(Continuation::PruneKeys { after: cursor });
    }
    Ok((StreamReply::Unit, effects))
}
