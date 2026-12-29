use super::*;

// Lazy keyed discovery
// ---------------------------------------------------------------------------

/// Outcome of one bounded discovery slice. `dirty` means the epoch row must
/// be persisted even when the fetch page stays empty; `more` means the
/// slice stopped on its row budget with unvisited keyed events ahead after
/// strictly advancing the watermark — never when caps stopped the scan.
pub(super) struct Scan {
    pub dirty: bool,
    pub more: bool,
    pub fresh: Vec<FreshLane>,
}

#[derive(Clone, Copy)]
pub(super) struct FreshLane {
    pub key_id: i64,
    pub seq: u64,
    pub pos: u64,
    pub ticket: i64,
}

/// Hard row budget of one discovery slice: scans are cheap covering-index
/// reads, but a slice shares its transaction with the fetch command.
const SCAN_ROWS: usize = 1024;

/// Examine keyed events beyond the epoch's scan watermark in seq order and
/// materialize lanes for keys with unresolved work, bounded by the ready
/// quota derived from the fetch's keyed-batch cap. Absent lanes are only
/// created for new work. Held keys, ACK bits and state=0 fences prevent
/// duplicate grants until the scan passes the corresponding positions. The watermark
/// advances over every examined row — including locked same-key repeats —
/// so a blocked prefix is paid for once, not on every fetch. Fresh heads
/// are collected in scan order (at most the ready quota of entries), so
/// ready tickets preserve first-appearance fairness without sorting.
pub(super) fn discover_keyed(
    conn: &Connection,
    epoch: &mut EpochRow,
    stream: &StreamRow,
    cap: usize,
    demand: usize,
    held: &std::collections::HashSet<i64>,
) -> R<Scan> {
    let watermark = if stream.last_key_id == 0 {
        stream.last_seq
    } else {
        epoch.scanned_seq.max(stream.retained_after)
    };
    if cap == 0 || watermark >= stream.last_seq {
        // Nothing to discover, but a lagging watermark still catches up to
        // the tail for free when no keyed events remain.
        if epoch.scanned_seq < stream.last_seq && watermark >= stream.last_seq {
            epoch.scanned_seq = stream.last_seq;
            return Ok(Scan {
                dirty: true,
                more: false,
                fresh: Vec::new(),
            });
        }
        return Ok(Scan {
            dirty: false,
            more: false,
            fresh: Vec::new(),
        });
    }

    // Ready quota: a saturated scheduler needs no new lanes, a full one gets
    // a single extra lane so a fresh key is never starved by incumbents.
    let ready: i64 = query_one(
        conn,
        "SELECT COUNT(*) FROM (SELECT 1 FROM key_lanes WHERE epoch_id=?1 AND state=1 LIMIT ?2)",
        params![epoch.id.as_slice(), cap as i64 + 1],
        |r| r.get(0),
    )
    .map_err(|e| fatal("Cannot count ready lanes", e))?;
    if ready as usize > cap {
        return Ok(Scan {
            dirty: false,
            more: false,
            fresh: Vec::new(),
        });
    }
    let quota = if ready as usize == cap {
        1usize
    } else {
        cap - ready as usize
    };

    let mut seen: std::collections::HashSet<i64> = std::collections::HashSet::new();
    let mut fresh: Vec<(i64, u64, u64)> = Vec::new();
    let mut retire_fences: Vec<i64> = Vec::new();
    let mut fill_normal: std::collections::HashMap<i64, u64> = std::collections::HashMap::new();

    let mut marks = bits::Marks::default();
    let mut scanned = watermark;
    let mut rows_examined = 0usize;
    let mut stopped_on_cap = false;
    let mut sliced = false;
    let mut previous_key = None;
    let mut consecutive = 0usize;
    // Low demand starts with a small window; a scan that finds no fresh
    // work extends to the full budget so locked prefixes are crossed in as
    // few slices as possible instead of creeping one event per fetch.
    let mut budget = if demand <= 2 { 64usize } else { SCAN_ROWS };

    {
        crate::brokers::stream::durable::bump_sql();
        let mut stmt = conn
            .prepare_cached(
                "SELECT e.seq, e.key_id, e.key_pos, l.state, l.cursor_pos, l.normal_seq
                 FROM events e INDEXED BY events_keyed_scan
                 LEFT JOIN key_lanes l ON l.epoch_id=?1 AND l.key_id=e.key_id
                 WHERE e.stream_id=?2 AND e.seq>?3 AND e.key_id<>0
                 ORDER BY e.seq",
            )
            .map_err(|e| fatal("Cannot prepare discovery scan", e))?;
        let mut rows = stmt
            .query(params![
                epoch.id.as_slice(),
                epoch.stream_id.as_slice(),
                encode_u64(watermark).as_slice()
            ])
            .map_err(|e| fatal("Cannot scan keyed events", e))?;
        loop {
            if rows_examined >= budget {
                if fresh.is_empty() && budget < SCAN_ROWS {
                    budget = SCAN_ROWS;
                } else {
                    // Claim `more` only when a row actually exists beyond
                    // the budget — otherwise the slice simply exhausted.
                    match rows.next() {
                        Ok(Some(_)) => sliced = true,
                        Ok(None) => {}
                        Err(e) => return Err(fatal("Cannot scan keyed events", e)),
                    }
                    break;
                }
            }
            let row = rows.next().map_err(|e| fatal("Cannot scan keyed events", e))?;
            let Some(row) = row else { break };
            let seq = blob8(row, 0, "seq")?;
            let key_id = row.get::<_, i64>(1)?;
            let pos = blob8(row, 2, "key_pos")?;
            let state = row.get::<_, Option<i64>>(3)?;
            let cursor = opt_blob8(row, 4, "cursor_pos")?;
            let normal = opt_blob8(row, 5, "normal_seq")?;

            rows_examined += 1;
            if marks.has(conn, epoch, seq)? {
                scanned = seq;
                previous_key = None;
                continue;
            }
            match state {
                // First-attempt leases have no key_lanes row until a retry or partial ACK.
                _ if held.contains(&key_id) => {}
                // Active lane: never duplicate. Replay-only lanes learn
                // their first unresolved original seq here (oldest wins).
                Some(s) if s != LaneState::Empty as i64 => {
                    if s != LaneState::Parked as i64
                        && normal.is_none()
                        && pos > cursor.unwrap_or(0)
                    {
                        fill_normal.entry(key_id).or_insert(seq);
                    }
                }
                // Resolved fence positions: skip; the scan passing the
                // fence cursor retires the row — absence means resolved.
                Some(_) if pos <= cursor.unwrap_or(0) => {
                    if Some(pos) == cursor {
                        retire_fences.push(key_id);
                    }
                }
                // First unresolved position of a key with no live lane:
                // represent it or stop before crossing it.
                _ if seen.insert(key_id) => {
                    if fresh.len() == quota {
                        stopped_on_cap = true;
                        break;
                    }
                    fresh.push((key_id, seq, pos));
                }
                _ => {}
            }
            scanned = seq;
            // Long same-key runs: seq and key_pos both step by 1 for
            // contiguous events of one key, so equal deltas at the
            // endpoints prove NO other key interleaves in the span — the
            // scan can jump straight to the key's tail instead of walking
            // every locked repeat. Probed once per run, never per row.
            if previous_key == Some(key_id) {
                consecutive += 1;
            } else {
                previous_key = Some(key_id);
                consecutive = 1;
            }
            if consecutive == 32
                && stream.last_seq - seq >= 256
                && state != Some(LaneState::Empty as i64)
                // A replay lane with an unknown frontier and no original at
                // this row may still meet its first unseen original inside
                // the span — never skip past it.
                && (state.is_none()
                    || normal.is_some()
                    || state == Some(LaneState::Parked as i64)
                    || pos > cursor.unwrap_or(0))
            {
                let (tail_pos, tail_seq): (u64, u64) = query_one(
                    conn,
                    "SELECT key_pos, seq FROM events
                     WHERE stream_id=?1 AND key_id=?2 ORDER BY key_pos DESC LIMIT 1",
                    params![stream.id.as_slice(), key_id],
                    |r| Ok((blob8(r, 0, "key_pos")?, blob8(r, 1, "seq")?)),
                )
                .map_err(|e| fatal("Cannot check contiguous key tail", e))?;
                if tail_seq > seq
                    && tail_seq - seq == tail_pos.saturating_sub(pos)
                    && (tail_seq == stream.last_seq || fresh.is_empty())
                {
                    scanned = tail_seq;
                    sliced = scanned < stream.last_seq;
                    break;
                }
            }
        }
    }

    // Apply scan decisions inside the same transaction. Retired fences go
    // first; fresh heads upsert over any surviving state=0 fence row.
    for chunk in retire_fences.chunks(900) {
        let mut text = String::from(
            "DELETE FROM key_lanes WHERE epoch_id=?1 AND state=0 AND key_id IN (",
        );
        let mut values: Vec<rusqlite::types::Value> =
            Vec::with_capacity(chunk.len() + 1);
        values.push(rusqlite::types::Value::Blob(epoch.id.to_vec()));
        for (i, key_id) in chunk.iter().enumerate() {
            if i > 0 {
                text.push(',');
            }
            text.push_str(&format!("?{}", i + 2));
            values.push(rusqlite::types::Value::Integer(*key_id));
        }
        text.push(')');
        sql(
            exec(conn, &text, rusqlite::params_from_iter(values)),
            "Cannot retire lane fence",
        )?;
    }
    let mut fresh_rows: Vec<FreshLane> = Vec::with_capacity(fresh.len());
    for (key_id, seq, pos) in fresh {
        fresh_rows.push(FreshLane {
            key_id,
            seq,
            pos,
            ticket: take_ticket(epoch)?,
        });
    }
    for (key_id, seq) in fill_normal {
        sql(
            exec(
                conn,
                "UPDATE key_lanes SET normal_seq=?3
                 WHERE epoch_id=?1 AND key_id=?2 AND normal_seq IS NULL",
                params![epoch.id.as_slice(), key_id, encode_u64(seq).as_slice()],
            ),
            "Cannot fill lane frontier",
        )?;
    }

    // Exhausted scan: the watermark jumps to the stream tail, covering
    // keyless-only tails as well.
    let exhausted = !sliced && !stopped_on_cap;
    if exhausted && stream.last_seq > scanned {
        scanned = stream.last_seq;
    }
    // The epoch row needs persisting exactly when the watermark moved —
    // lane creation always moves it, and ticket consumption rides along.
    let dirty = scanned != epoch.scanned_seq || !fresh_rows.is_empty();
    bits::retire(conn, epoch, scanned, stream.last_seq)?;
    epoch.scanned_seq = scanned;
    let more = sliced && scanned != watermark;
    Ok(Scan {
        dirty,
        more,
        fresh: fresh_rows,
    })
}

/// Insert fresh heads as READY rows. Used for candidates that discovery
/// found but this fetch did not select (budget/caps); selected fresh heads
/// are inserted directly as LEASED by the fetch.
pub(super) fn insert_ready_lanes(
    conn: &Connection,
    epoch: &EpochRow,
    fresh: &[FreshLane],
) -> R<()> {
    for chunk in fresh.chunks(100) {
        let mut text = String::from(
            "INSERT INTO key_lanes(epoch_id, stream_id, key_id, cursor_pos, normal_seq,
                head_seq, head_pos, head_origin, state, attempts, ready_ticket)
             VALUES ",
        );
        let mut values: Vec<rusqlite::types::Value> =
            Vec::with_capacity(chunk.len() * 8);
        for (i, lane) in chunk.iter().enumerate() {
            if i > 0 {
                text.push(',');
            }
            text.push_str("(?,?,?,?,?,?,?,0,1,0,?)");
            values.extend([
                rusqlite::types::Value::Blob(epoch.id.to_vec()),
                rusqlite::types::Value::Blob(epoch.stream_id.to_vec()),
                rusqlite::types::Value::Integer(lane.key_id),
                rusqlite::types::Value::Blob(encode_u64(lane.pos.saturating_sub(1)).to_vec()),
                rusqlite::types::Value::Blob(encode_u64(lane.seq).to_vec()),
                rusqlite::types::Value::Blob(encode_u64(lane.seq).to_vec()),
                rusqlite::types::Value::Blob(encode_u64(lane.pos).to_vec()),
                rusqlite::types::Value::Integer(lane.ticket),
            ]);
        }
        text.push_str(
            " ON CONFLICT(epoch_id, key_id) DO UPDATE SET
                cursor_pos=excluded.cursor_pos, cursor_seq=X'0000000000000000',
                normal_seq=excluded.normal_seq,
                head_seq=excluded.head_seq, head_pos=excluded.head_pos,
                head_origin=0, state=1, attempts=0,
                ready_ticket=excluded.ready_ticket
             WHERE key_lanes.state=0",
        );
        sql(
            exec(conn, &text, rusqlite::params_from_iter(values)),
            "Cannot create discovered lanes",
        )?;
    }
    Ok(())
}
