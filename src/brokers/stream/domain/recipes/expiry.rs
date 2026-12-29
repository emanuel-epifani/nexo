use super::*;

// Lease expiry
// ---------------------------------------------------------------------------

/// Bounded sweep of due leases. Returns a continuation while more remain.
pub(super) fn expire_leases(
    conn: &Connection,
    now_ms: u64,
) -> Result<(StreamReply, Effects), CmdError> {
    let more_pages = page::sweep(conn, now_ms as i64)?;
    let mut effects = Effects::default();
    let mut epoch_cache: std::collections::HashMap<[u8; 16], EpochRow> =
        std::collections::HashMap::new();
    let mut config_cache: std::collections::HashMap<[u8; 16], StreamConfig> =
        std::collections::HashMap::new();
    let mut name_cache: std::collections::HashMap<[u8; 16], (String, String)> =
        std::collections::HashMap::new();

    macro_rules! epoch_for {
        ($id:expr_2021) => {{
            if !epoch_cache.contains_key($id) {
                if let Some(e) = load_epoch(conn, $id)? {
                    epoch_cache.insert(*$id, e);
                }
            }
            match epoch_cache.get_mut($id) {
                Some(e) => e,
                None => continue,
            }
        }};
    }

    // Full lane rows ride in the scan — same-tx state cannot drift between
    // the scan and the release, so no per-row reload is needed.
    let due_lanes: Vec<(Vec<u8>, LaneRow)> = query_vec(
        conn,
        &format!(
            "SELECT epoch_id, {LANE_COLS} FROM key_lanes
             WHERE state IN (2, 4) AND deadline_ms<=?1 ORDER BY deadline_ms LIMIT ?2"
        ),
        params![now_ms as i64, BATCH_LIMIT as i64],
        |r| Ok((r.get::<_, Vec<u8>>(0)?, lane_row(r, 1)?)),
        "Cannot scan due lanes",
    )?;
    let more_lanes = due_lanes.len() == BATCH_LIMIT;
    for (epoch_id, lane) in due_lanes {
        let Ok(epoch_id) = <[u8; 16]>::try_from(epoch_id.as_slice()) else {
            continue;
        };
        let stream_id = match epoch_cache.entry(epoch_id) {
            std::collections::hash_map::Entry::Occupied(e) => e.get().stream_id,
            std::collections::hash_map::Entry::Vacant(v) => {
                let Some(loaded) = load_epoch(conn, &epoch_id)? else {
                    continue;
                };
                let stream_id = loaded.stream_id;
                v.insert(loaded);
                stream_id
            }
        };
        let max_deliveries = match config_cache.entry(stream_id) {
            std::collections::hash_map::Entry::Occupied(e) => e.get().max_deliveries,
            std::collections::hash_map::Entry::Vacant(v) => {
                let Ok(cfg) = load_config_for_stream(conn, &stream_id) else {
                    continue;
                };
                let max_deliveries = cfg.max_deliveries;
                v.insert(cfg);
                max_deliveries
            }
        };
        if let std::collections::hash_map::Entry::Vacant(e) = name_cache.entry(epoch_id) {
            if let Ok(n) = group_stream_names(conn, &epoch_cache[&epoch_id]) {
                e.insert(n);
            }
        }
        let epoch = epoch_for!(&epoch_id);
        if LaneState::from_i64(lane.state) == Some(LaneState::Waiting) {
            set_lane_ready(conn, epoch, &lane, lane.attempts)?;
        } else {
            reclaim_lane_lease(conn, epoch, &lane, max_deliveries, true)?;
        }
        if let Some((sname, gname)) = name_cache.get(&epoch_id) {
            effects.wake(&sname.clone(), &gname.clone());
        }
    }

    let due_keyless: Vec<(Vec<u8>, u64, u64, i64, i64, i64)> = query_vec(
        conn,
        "SELECT epoch_id, seq, key_pos, attempts, state, lease_bytes FROM keyless_deliveries
         WHERE state IN (2, 4) AND deadline_ms<=?1 ORDER BY deadline_ms LIMIT ?2",
        params![now_ms as i64, BATCH_LIMIT as i64],
        |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                blob8(r, 1, "seq")?,
                blob8(r, 2, "key_pos")?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
            ))
        },
        "Cannot scan due keyless leases",
    )?;
    let more_keyless = due_keyless.len() == BATCH_LIMIT;
    for (epoch_id, seq, key_pos, attempts, state, lease_bytes) in due_keyless {
        let Ok(epoch_id) = <[u8; 16]>::try_from(epoch_id.as_slice()) else {
            continue;
        };
        let stream_id = match epoch_cache.entry(epoch_id) {
            std::collections::hash_map::Entry::Occupied(e) => e.get().stream_id,
            std::collections::hash_map::Entry::Vacant(v) => {
                let Some(loaded) = load_epoch(conn, &epoch_id)? else {
                    continue;
                };
                let stream_id = loaded.stream_id;
                v.insert(loaded);
                stream_id
            }
        };
        let max_deliveries = match config_cache.entry(stream_id) {
            std::collections::hash_map::Entry::Occupied(e) => e.get().max_deliveries,
            std::collections::hash_map::Entry::Vacant(v) => {
                let Ok(cfg) = load_config_for_stream(conn, &stream_id) else {
                    continue;
                };
                let max_deliveries = cfg.max_deliveries;
                v.insert(cfg);
                max_deliveries
            }
        };
        if let std::collections::hash_map::Entry::Vacant(e) = name_cache.entry(epoch_id) {
            if let Ok(n) = group_stream_names(conn, &epoch_cache[&epoch_id]) {
                e.insert(n);
            }
        }
        // The scan ran inside this same transaction and this loop is the
        // only mutator of these rows, so state/key_pos/attempts are current.
        let epoch = epoch_for!(&epoch_id);
        if state == LaneState::Waiting as i64 {
            let ticket = take_ticket(epoch)?;
            sql(
                exec(
                    conn,
                    "UPDATE keyless_deliveries SET state=1, ready_ticket=?3, deadline_ms=NULL,
                        lease_bytes=0
                     WHERE epoch_id=?1 AND seq=?2",
                    params![epoch_id.as_slice(), encode_u64(seq).as_slice(), ticket],
                ),
                "Cannot requeue keyless delivery",
            )?;
        } else {
            reclaim_keyless_lease(
                conn,
                epoch,
                seq,
                key_pos,
                attempts,
                lease_bytes,
                max_deliveries,
                true,
            )?;
        }
        if let Some((sname, gname)) = name_cache.get(&epoch_id) {
            effects.wake(&sname.clone(), &gname.clone());
        }
    }

    for epoch in epoch_cache.values() {
        save_epoch(conn, epoch)?;
    }
    if more_pages || more_lanes || more_keyless {
        effects.followups.push(Continuation::ExpireLeases);
    }
    Ok((StreamReply::Unit, effects))
}
