use super::discovery::{FreshLane, insert_ready_lanes};
use super::*;

struct EvMeta {
    inline: Option<Vec<u8>>,
    seq: u64,
    key_pos: u64,
    timestamp_ms: i64,
    payload_bytes: u64,
    logical: u64,
}

// SQL returns NULL for large values. Limit speculative copies across all
// candidates, then use the bulk payload/key queries only for missing values.
fn small(
    budget: &mut u64,
    row: &rusqlite::Row<'_>,
    col: usize,
) -> rusqlite::Result<Option<Vec<u8>>> {
    let rusqlite::types::ValueRef::Blob(bytes) = row.get_ref(col)? else {
        return Ok(None);
    };
    if bytes.len() as u64 > *budget {
        return Ok(None);
    }
    *budget -= bytes.len() as u64;
    Ok(Some(bytes.to_vec()))
}

fn keyed_meta(budget: &mut u64, row: &rusqlite::Row<'_>) -> rusqlite::Result<EvMeta> {
    Ok(EvMeta {
        seq: blob8(row, 0, "seq")?,
        key_pos: blob8(row, 1, "key_pos")?,
        timestamp_ms: row.get(2)?,
        payload_bytes: row.get::<_, i64>(3)? as u64,
        logical: row.get::<_, i64>(4)? as u64,
        inline: small(budget, row, 5)?,
    })
}

struct KeyedSel {
    key_id: i64,
    key: Option<Bytes>,
    fresh: bool,
    receipt: [u8; 16],
    first_pos: u64,
    upper_pos: u64,
    metas: Vec<EvMeta>,
    buf: std::collections::VecDeque<EvMeta>,
    exhausted: bool,
    logical: u64,
    encoded: u64,
}

/// A lane costs the same writes for one event or many, so a page serves
/// fewer keys with their backlog rather than every key with one event.
/// Ticket order still decides who goes first, so skipped keys lead the next page.
const MIN_KEY_DEPTH: usize = 8;

struct KeylessSel {
    seq: Option<u64>,
    receipt: [u8; 16],
    meta: EvMeta,
}

/// One fetch attempt: validate the lease identity, then claim READY lane
/// heads, ready keyless retries and the keyless fresh source in ticket order.
/// Each keyed claim is a leased batch covering the head plus a contiguous
/// original suffix grown under the per-key and response budgets.
pub(super) fn fetch(
    conn: &Connection,
    name: &str,
    group_name: &str,
    identity: &crate::brokers::stream::domain::message::ConsumerIdentity,
    limits: FetchLimits,
    ctx: &ExecCtx,
) -> Result<(StreamReply, Effects), CmdError> {
    let (stream, mut epoch) = resolve_member(conn, name, group_name, identity)?;
    let lease_ms = stream.config.ack_wait_ms;
    let empty_page = || -> (StreamReply, Effects) {
        (
            StreamReply::Fetch(FetchPage {
                lease_ms,
                batches: Vec::new(),
            }),
            Effects::default(),
        )
    };

    let max_events = limits
        .max_messages
        .min(crate::brokers::stream::domain::types::STREAM_MAX_FETCH_BATCH_SIZE);
    let response_cap = (limits.max_bytes as u64).min(ctx.fetch_response_bytes);
    let mut resp_left = response_cap.saturating_sub(FETCH_PAGE_HEADER_BYTES);
    let mut events_left = max_events.min((epoch.max_pending - epoch.pending).max(0) as usize);
    let mut pending_bytes_left = (epoch.max_pending_bytes - epoch.pending_bytes).max(0) as u64;
    if events_left == 0 || pending_bytes_left == 0 {
        return Ok(empty_page());
    }
    // Per-key caps keep one hot key from monopolizing the group budget; a
    // single oversized event may still go out alone inside the group/response
    // budgets so legal large events are never stranded.
    let key_grant = limits
        .max_key_messages
        .min(crate::brokers::stream::domain::types::STREAM_MAX_KEY_BATCH_SIZE)
        .min((epoch.max_pending.max(0) as usize / 2).max(1));
    let key_byte_cap = epoch.max_pending_bytes.max(0) as u64 / 2;
    // Only the reserved keyless row exists until the first key is interned.
    let keyed_cap = if stream.last_key_id == 0 {
        0
    } else {
        limits.max_key_batches.min(events_left)
    };

    // Lazy keyed discovery: examine the watermark slice before reading the
    // ready set, so freshly materialized lanes join the ticket order of
    // this very fetch. Runs after the credit check — a saturated group
    // never pays scan work it cannot use.
    let (held, n_pages) = if keyed_cap == 0 {
        Default::default()
    } else {
        page::held(conn, &epoch)?
    };
    let scan = discover_keyed(conn, &mut epoch, &stream, keyed_cap, events_left, &held)?;

    struct LaneCand {
        buf: std::collections::VecDeque<EvMeta>,
        ticket: i64,
        key_id: i64,
        key: Option<Bytes>,
        key_len: usize,
        head_pos: u64,
        head_origin: i64,
        last_pos: u64,
        ev: EvMeta,
        fresh: bool,
    }
    struct RetryCand {
        ticket: i64,
        seq: u64,
        ev: EvMeta,
    }
    let mut inline_budget = response_cap.min(2 << 20);
    let mut lanes: std::collections::VecDeque<LaneCand> = if keyed_cap == 0 {
        std::collections::VecDeque::new()
    } else {
        query_vec(
            conn,
            "SELECT l.ready_ticket, l.key_id, l.head_pos, l.head_origin,
                    e.seq, e.key_pos, e.timestamp_ms, e.payload_bytes, e.logical_bytes,
                    LENGTH(k.key), k.last_pos,
                    CASE WHEN e.payload_bytes<=4096 THEN e.payload END,
                    CASE WHEN length(k.key)<=4096 THEN k.key END
             FROM key_lanes l
             JOIN events e ON e.stream_id=l.stream_id AND e.key_id=l.key_id
                 AND e.key_pos=l.head_pos
             JOIN stream_keys k ON k.stream_id=l.stream_id AND k.key_id=l.key_id
             WHERE l.epoch_id=?1 AND l.state=1
             ORDER BY l.ready_ticket, l.key_id LIMIT ?2",
            params![epoch.id.as_slice(), keyed_cap as i64],
            |r| {
                Ok(LaneCand {
                    ticket: r.get(0)?,
                    key: small(&mut inline_budget, r, 12)?.map(Bytes::from),
                    key_id: r.get(1)?,
                    head_pos: blob8(r, 2, "head_pos")?,
                    head_origin: r.get(3)?,
                    last_pos: blob8(r, 10, "last_pos")?,
                    ev: EvMeta {
                        inline: small(&mut inline_budget, r, 11)?,
                        seq: blob8(r, 4, "seq")?,
                        key_pos: blob8(r, 5, "key_pos")?,
                        timestamp_ms: r.get(6)?,
                        payload_bytes: r.get::<_, i64>(7)?.max(0) as u64,
                        logical: r.get::<_, i64>(8)?.max(0) as u64,
                    },
                    key_len: r.get::<_, i64>(9)?.max(0) as usize,
                    fresh: false,
                    buf: Default::default(),
                })
            },
            "Cannot scan ready lanes",
        )?
        .into()
    };
    // The first seek loads a short contiguous prefix. Only selection and
    // round-robin growth may charge it to the response or pending budget.
    if !scan.fresh.is_empty() {
        let lookahead = events_left
            .div_ceil(scan.fresh.len())
            .clamp(1, MIN_KEY_DEPTH)
            .min(key_grant.max(1));
        let mut stmt = conn.prepare_cached(
            "SELECT e.seq,e.key_pos,e.timestamp_ms,e.payload_bytes,e.logical_bytes,
                    CASE WHEN e.payload_bytes<=4096 THEN e.payload END,
                    CASE WHEN e.key_pos=?3 THEN length(k.key) END,
                    CASE WHEN e.key_pos=?3 THEN k.last_pos END,
                    CASE WHEN e.key_pos=?3 AND length(k.key)<=4096 THEN k.key END
             FROM stream_keys k CROSS JOIN events e INDEXED BY events_key_pos
             WHERE k.stream_id=?1 AND k.key_id=?2 AND e.stream_id=?1 AND e.key_id=?2
                AND e.key_pos>=?3 ORDER BY e.key_pos LIMIT ?4",
        )?;
        for lane in &scan.fresh {
            crate::brokers::stream::durable::bump_sql();
            let mut rows = stmt.query(params![
                epoch.stream_id,
                lane.key_id,
                encode_u64(lane.pos),
                lookahead as i64
            ])?;
            let r = rows
                .next()?
                .ok_or_else(|| fatal("Missing head", lane.key_id))?;
            let ev = keyed_meta(&mut inline_budget, r)?;
            if ev.seq != lane.seq || ev.key_pos != lane.pos {
                return Err(fatal("Corrupt fresh head", lane.key_id));
            }
            let key_len = r.get::<_, i64>(6)? as usize;
            let last_pos = blob8(r, 7, "last_pos")?;
            let key = small(&mut inline_budget, r, 8)?.map(Bytes::from);
            let mut buf = std::collections::VecDeque::new();
            while let Some(r) = rows.next()? {
                buf.push_back(keyed_meta(&mut inline_budget, r)?);
            }
            lanes.push_back(LaneCand {
                ticket: lane.ticket,
                key,
                key_id: lane.key_id,
                key_len,
                head_pos: lane.pos,
                head_origin: Origin::Original as i64,
                last_pos,
                ev,
                fresh: true,
                buf,
            });
        }
    }
    let mut retries: std::collections::VecDeque<RetryCand> = query_vec(
        conn,
        "SELECT d.ready_ticket, d.seq, d.key_pos, e.timestamp_ms, e.payload_bytes,
                e.logical_bytes
         FROM keyless_deliveries d
         JOIN events e ON e.stream_id=d.stream_id AND e.seq=d.seq
         WHERE d.epoch_id=?1 AND d.state=1 ORDER BY d.ready_ticket, d.seq LIMIT ?2",
        params![epoch.id.as_slice(), (events_left + 1) as i64],
        |r| {
            let seq = blob8(r, 1, "seq")?;
            Ok(RetryCand {
                ticket: r.get(0)?,
                seq,
                ev: EvMeta {
                    inline: None,
                    seq,
                    key_pos: blob8(r, 2, "key_pos")?,
                    timestamp_ms: r.get(3)?,
                    payload_bytes: r.get::<_, i64>(4)?.max(0) as u64,
                    logical: r.get::<_, i64>(5)?.max(0) as u64,
                },
            })
        },
        "Cannot scan keyless retries",
    )?
    .into();

    enum Selected {
        Keyed(Box<KeyedSel>),
        Keyless(KeylessSel),
    }
    let mut selected: Vec<Selected> = Vec::new();
    let mut keyed_taken = 0usize;
    let mut sources: std::collections::VecDeque<EvMeta> = std::collections::VecDeque::new();
    let mut fresh_exhausted = false;
    // Sources consume ready tickets at selection time; the commit pass calls
    // take_ticket in the same order, so a virtual ticket keeps comparisons
    // honest before any row is written. The scan cursor likewise advances
    // only at commit — page queries use a local copy.
    let mut next_source_ticket = epoch.keyless_ticket;
    let mut scan_cursor = epoch.keyless_cursor;
    let depth = events_left
        .div_ceil(keyed_cap.max(1))
        .max(MIN_KEY_DEPTH)
        .min(key_grant.max(1));
    let mut reserved = 0usize;

    while events_left > reserved {
        if sources.is_empty() && !fresh_exhausted {
            let page = events_left.min(256) as i64;
            let found: Vec<EvMeta> = query_vec(
                conn,
                "SELECT key_pos, seq, timestamp_ms, payload_bytes, logical_bytes
                 FROM events
                 WHERE stream_id=?1 AND key_id=0 AND key_pos>?2
                 ORDER BY key_pos LIMIT ?3",
                params![
                    epoch.stream_id.as_slice(),
                    encode_u64(scan_cursor).as_slice(),
                    page
                ],
                |r| {
                    Ok(EvMeta {
                        inline: None,
                        key_pos: blob8(r, 0, "key_pos")?,
                        seq: blob8(r, 1, "seq")?,
                        timestamp_ms: r.get(2)?,
                        payload_bytes: r.get::<_, i64>(3)?.max(0) as u64,
                        logical: r.get::<_, i64>(4)?.max(0) as u64,
                    })
                },
                "Cannot scan fresh keyless events",
            )?;
            fresh_exhausted = (found.len() as i64) < page;
            sources = found.into();
        }
        let source_ticket = if sources.is_empty() {
            i64::MAX
        } else {
            next_source_ticket
        };
        let lane_ticket = lanes.front().map(|c| c.ticket).unwrap_or(i64::MAX);
        // Retries sit below the keyless cursor, so their seq always precedes
        // the next fresh event: the earlier of the two keyless tickets claims
        // the slot, and pending retries win over the source on ties.
        let retry_ticket = retries.front().map(|c| c.ticket).unwrap_or(i64::MAX);
        let keyless_ticket = retry_ticket.min(source_ticket);
        if lane_ticket == i64::MAX && keyless_ticket == i64::MAX {
            break;
        }

        if lane_ticket != i64::MAX && lane_ticket <= keyless_ticket {
            let Some(c) = lanes.pop_front() else { break };
            if keyed_taken >= limits.max_key_batches {
                continue;
            }
            let encoded = fetch_batch_header_bytes(c.key_len)
                + fetch_event_encoded_bytes(c.ev.payload_bytes as usize);
            if encoded > resp_left || c.ev.logical > pending_bytes_left {
                continue;
            }
            let mut upper_pos = c.head_pos;
            if c.head_origin == Origin::Original as i64 && key_grant > 1 && c.head_pos < c.last_pos
            {
                upper_pos = c.last_pos;
                let bound: Option<u64> = if c.fresh {
                    None
                } else {
                    query_one(
                        conn,
                        "SELECT MIN(key_pos) FROM replay_intents
                     WHERE epoch_id=?1 AND key_id=?2",
                        params![epoch.id.as_slice(), c.key_id],
                        |r| r.get::<_, Option<Vec<u8>>>(0),
                    )
                    .map_err(|e| fatal("Cannot bound batch suffix", e))?
                    .map(|b| decode_u64(&b))
                    .transpose()
                    .map_err(CmdError::Fatal)?
                };
                if let Some(p) = bound {
                    upper_pos = upper_pos.min(p.saturating_sub(1));
                }
            }
            if upper_pos < c.head_pos {
                continue;
            }
            resp_left -= encoded;
            pending_bytes_left -= c.ev.logical;
            events_left -= 1;
            keyed_taken += 1;
            reserved += (upper_pos - c.head_pos + 1).min(depth as u64) as usize - 1;
            selected.push(Selected::Keyed(Box::new(KeyedSel {
                key_id: c.key_id,
                key: c.key,
                fresh: c.fresh,
                receipt: Uuid::now_v7().into_bytes(),
                first_pos: c.head_pos,
                upper_pos,
                logical: c.ev.logical,
                encoded,
                buf: c.buf,
                exhausted: c.head_origin == Origin::Replay as i64
                    || upper_pos <= c.head_pos
                    || key_grant <= 1,
                metas: vec![c.ev],
            })));
        } else {
            let (seq, ev) = if let Some(c) = retries.pop_front() {
                (Some(c.seq), c.ev)
            } else {
                let Some(ev) = sources.front() else { break };
                let encoded = fetch_batch_header_bytes(0)
                    + fetch_event_encoded_bytes(ev.payload_bytes as usize);
                if encoded > resp_left || ev.logical > pending_bytes_left {
                    fresh_exhausted = true;
                    sources.clear();
                    continue;
                }
                let ev = sources.pop_front().expect("front checked");
                next_source_ticket += 1;
                scan_cursor = ev.key_pos;
                (None, ev)
            };
            let encoded =
                fetch_batch_header_bytes(0) + fetch_event_encoded_bytes(ev.payload_bytes as usize);
            if encoded > resp_left || ev.logical > pending_bytes_left {
                continue;
            }
            resp_left -= encoded;
            pending_bytes_left -= ev.logical;
            events_left -= 1;
            selected.push(Selected::Keyless(KeylessSel {
                seq,
                receipt: Uuid::now_v7().into_bytes(),
                meta: ev,
            }));
        }
    }

    // Growth pass: round-robin over growable keyed batches, appending one
    // contiguous original position at a time until per-key grants, group
    // budgets or the response cap stop them. Suffixes may run past the scan
    // watermark; the state=0 fence left on ACK prevents rediscovery and the
    // scan retires it.
    {
        let mut growable: std::collections::VecDeque<usize> = selected
            .iter()
            .enumerate()
            .filter_map(|(i, s)| match s {
                Selected::Keyed(b) if !b.exhausted && b.metas.len() < key_grant => Some(i),
                _ => None,
            })
            .collect();
        while events_left > 0 {
            let Some(i) = growable.pop_front() else {
                break;
            };
            let Selected::Keyed(batch) = &mut selected[i] else {
                continue;
            };
            if batch.buf.is_empty() {
                let Some(next_pos) = batch.first_pos.checked_add(batch.metas.len() as u64) else {
                    batch.exhausted = true;
                    continue;
                };
                if next_pos > batch.upper_pos {
                    batch.exhausted = true;
                    continue;
                }
                let share = events_left.div_ceil(growable.len() + 1);
                let want = (key_grant - batch.metas.len()).min(share).max(1) as i64;
                let found: Vec<EvMeta> = query_vec(
                    conn,
                    "SELECT seq, key_pos, timestamp_ms, payload_bytes, logical_bytes, CASE WHEN payload_bytes<=4096 THEN payload END
                     FROM events
                     WHERE stream_id=?1 AND key_id=?2 AND key_pos>=?3 AND key_pos<=?4
                     ORDER BY key_pos LIMIT ?5",
                    params![
                        epoch.stream_id.as_slice(),
                        batch.key_id,
                        encode_u64(next_pos).as_slice(),
                        encode_u64(batch.upper_pos).as_slice(),
                        want
                    ],
                    |r| keyed_meta(&mut inline_budget, r),
                    "Cannot load batch suffix",
                )?;
                if found.is_empty() {
                    batch.exhausted = true;
                    continue;
                }
                batch.buf = found.into();
            }
            let ev = batch.buf.front().expect("batch buffer non-empty");
            if batch.first_pos.checked_add(batch.metas.len() as u64) != Some(ev.key_pos)
                || ev.key_pos > batch.upper_pos
            {
                return Err(fatal("Corrupt keyed suffix", batch.key_id));
            }
            let enc = fetch_event_encoded_bytes(ev.payload_bytes as usize);
            let fits = enc <= resp_left
                && ev.logical <= pending_bytes_left
                && batch.logical + ev.logical <= key_byte_cap;
            if !fits {
                batch.exhausted = true;
                continue;
            }
            let ev = batch.buf.pop_front().expect("batch buffer non-empty");
            batch.logical += ev.logical;
            batch.encoded += enc;
            resp_left -= enc;
            pending_bytes_left -= ev.logical;
            events_left -= 1;
            batch.metas.push(ev);
            if batch.metas.len() < key_grant {
                growable.push_back(i);
            } else {
                batch.exhausted = true;
            }
        }
    }

    let selected_fresh: std::collections::HashSet<i64> = selected
        .iter()
        .filter_map(|s| match s {
            Selected::Keyed(batch) if batch.fresh => Some(batch.key_id),
            _ => None,
        })
        .collect();
    let unselected_fresh: Vec<FreshLane> = scan
        .fresh
        .into_iter()
        .filter(|lane| !selected_fresh.contains(&lane.key_id))
        .collect();
    if !unselected_fresh.is_empty() {
        insert_ready_lanes(conn, &epoch, &unselected_fresh)?;
    }
    if selected.is_empty() {
        if scan.dirty {
            save_epoch(conn, &epoch)?;
        }
        let mut out = empty_page();
        if scan.more {
            out.1.scan_more = Some((epoch.scanned_seq, stream.last_seq));
        }
        return Ok(out);
    }

    // The remaining bulk loads touch only claimed positions.
    let deadline = ctx.now_ms.saturating_add(lease_ms) as i64;
    let mut batches: Vec<DeliveryBatch> = Vec::with_capacity(selected.len());
    let mut fresh_claims: Vec<(u64, u64, [u8; 16], u64)> = Vec::new();
    let total_events = selected
        .iter()
        .map(|s| match s {
            Selected::Keyed(b) => b.metas.len(),
            Selected::Keyless(_) => 1,
        })
        .sum::<usize>();
    let mut payloads: std::collections::HashMap<u64, Vec<u8>> =
        std::collections::HashMap::with_capacity(total_events);
    {
        let mut seqs = Vec::with_capacity(total_events);
        for item in &selected {
            match item {
                Selected::Keyed(batch) => seqs.extend(
                    batch
                        .metas
                        .iter()
                        .filter(|m| m.inline.is_none())
                        .map(|m| m.seq),
                ),
                Selected::Keyless(batch) => seqs.push(batch.meta.seq),
            }
        }
        for chunk in seqs.chunks(400) {
            let (text, values) = seq_in_list(
                "SELECT seq, payload FROM events WHERE stream_id=?1 AND seq IN (",
                &epoch.stream_id,
                chunk,
            );
            for (seq, payload) in query_vec(
                conn,
                &text,
                rusqlite::params_from_iter(values),
                |r| Ok((blob8(r, 0, "seq")?, r.get::<_, Vec<u8>>(1)?)),
                "Cannot load fetch payloads",
            )? {
                payloads.insert(seq, payload);
            }
        }
    }
    let mut key_bytes: std::collections::HashMap<i64, Bytes> = std::collections::HashMap::new();
    {
        let ids: Vec<i64> = selected
            .iter()
            .filter_map(|s| match s {
                Selected::Keyed(b) if b.key.is_none() => Some(b.key_id),
                _ => None,
            })
            .collect();
        for chunk in ids.chunks(400) {
            let (text, values) = id_in_list(
                "SELECT key_id, key FROM stream_keys
                 WHERE stream_id=?1 AND key_id IN (",
                &epoch.stream_id,
                chunk,
            );
            for (key_id, key) in query_vec(
                conn,
                &text,
                rusqlite::params_from_iter(values),
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?)),
                "Cannot load batch keys",
            )? {
                key_bytes.insert(key_id, Bytes::from(key));
            }
        }
    }
    let fresh_selected: Vec<&KeyedSel> = selected
        .iter()
        .filter_map(|s| match s {
            Selected::Keyed(batch) if batch.fresh => Some(batch.as_ref()),
            _ => None,
        })
        .collect();
    let packed = total_events <= page::MAX_EVENTS
        && (1..=page::MAX_KEYS).contains(&fresh_selected.len())
        && n_pages < page::MAX_PAGES;
    if packed {
        let entries: Vec<_> = fresh_selected
            .iter()
            .map(|batch| page::Entry {
                key: batch.key_id,
                first: batch.first_pos,
                logical: batch.logical as i64,
                receipt: batch.receipt,
                seqs: batch.metas.iter().map(|m| m.seq).collect(),
            })
            .collect();
        page::insert(conn, &epoch, identity, deadline, &entries)?;
    }
    let fresh_updated: std::collections::HashSet<i64> = if packed || fresh_selected.is_empty() {
        std::collections::HashSet::new()
    } else {
        let mut updated = std::collections::HashSet::with_capacity(fresh_selected.len());
        for chunk in fresh_selected.chunks(50) {
            let mut text = String::from(
                "INSERT INTO key_lanes(epoch_id, stream_id, key_id, cursor_pos, normal_seq,
                    head_seq, head_pos, head_origin, state, attempts, ready_ticket, receipt,
                    owner, connection_id, deadline_ms, lease_first_pos, lease_count,
                    lease_acked, lease_bytes, cursor_seq, has_replay, lease_last_seq)
                 VALUES ",
            );
            let mut values: Vec<rusqlite::types::Value> = Vec::with_capacity(chunk.len() * 15);
            for (i, batch) in chunk.iter().enumerate() {
                if i > 0 {
                    text.push(',');
                }
                text.push_str("(?,?,?,?,?,?,?,0,2,1,0,?,?,?,?,?,?,0,?,X'0000000000000000',0,?)");
                let head_seq = batch.metas.first().map(|m| m.seq).unwrap_or(0);
                let lease_last_seq = batch.metas.last().map(|m| m.seq).unwrap_or(0);
                values.extend([
                    rusqlite::types::Value::Blob(epoch.id.to_vec()),
                    rusqlite::types::Value::Blob(epoch.stream_id.to_vec()),
                    rusqlite::types::Value::Integer(batch.key_id),
                    rusqlite::types::Value::Blob(
                        encode_u64(batch.first_pos.saturating_sub(1)).to_vec(),
                    ),
                    rusqlite::types::Value::Blob(encode_u64(head_seq).to_vec()),
                    rusqlite::types::Value::Blob(encode_u64(head_seq).to_vec()),
                    rusqlite::types::Value::Blob(encode_u64(batch.first_pos).to_vec()),
                    rusqlite::types::Value::Blob(batch.receipt.to_vec()),
                    rusqlite::types::Value::Text(identity.consumer_id.clone()),
                    rusqlite::types::Value::Text(identity.connection_id.clone()),
                    rusqlite::types::Value::Integer(deadline),
                    rusqlite::types::Value::Blob(encode_u64(batch.first_pos).to_vec()),
                    rusqlite::types::Value::Integer(batch.metas.len() as i64),
                    rusqlite::types::Value::Integer(batch.logical as i64),
                    rusqlite::types::Value::Blob(encode_u64(lease_last_seq).to_vec()),
                ]);
            }
            text.push_str(
                " ON CONFLICT(epoch_id, key_id) DO UPDATE SET
                    cursor_pos=excluded.cursor_pos, cursor_seq=X'0000000000000000',
                    normal_seq=excluded.normal_seq, head_seq=excluded.head_seq,
                    head_pos=excluded.head_pos, head_origin=0, state=2, attempts=1,
                    ready_ticket=0, receipt=excluded.receipt, owner=excluded.owner,
                    connection_id=excluded.connection_id, deadline_ms=excluded.deadline_ms,
                    lease_first_pos=excluded.lease_first_pos,
                    lease_count=excluded.lease_count, lease_acked=0,
                    lease_bytes=excluded.lease_bytes, lease_last_seq=excluded.lease_last_seq,
                    has_replay=key_lanes.has_replay
                 WHERE key_lanes.state=0
                 RETURNING key_id",
            );
            for key_id in query_vec(
                conn,
                &text,
                rusqlite::params_from_iter(values),
                |r| r.get::<_, i64>(0),
                "Cannot lease fresh lanes",
            )? {
                updated.insert(key_id);
            }
        }
        updated
    };
    for sel in selected {
        match sel {
            Selected::Keyed(batch) => {
                if batch.fresh {
                    if !packed && !fresh_updated.contains(&batch.key_id) {
                        continue;
                    }
                } else {
                    let lease_last_seq = batch.metas.last().map(|m| m.seq).unwrap_or(0);
                    let changed = sql(
                        exec(
                            conn,
                            "UPDATE key_lanes SET state=2, receipt=?3, owner=?4, connection_id=?5,
                                deadline_ms=?6, attempts=attempts+1, lease_first_pos=?7,
                                lease_count=?8, lease_acked=0, lease_bytes=?9, lease_last_seq=?10
                             WHERE epoch_id=?1 AND key_id=?2 AND state=1",
                            params![
                                epoch.id.as_slice(),
                                batch.key_id,
                                batch.receipt.as_slice(),
                                identity.consumer_id,
                                identity.connection_id,
                                deadline,
                                encode_u64(batch.first_pos).as_slice(),
                                batch.metas.len() as i64,
                                batch.logical as i64,
                                encode_u64(lease_last_seq).as_slice(),
                            ],
                        ),
                        "Cannot lease lane",
                    )?;
                    if changed == 0 {
                        continue;
                    }
                }
                epoch.pending += batch.metas.len() as i64;

                epoch.pending_bytes += batch.logical as i64;
                let key = batch
                    .key
                    .or_else(|| key_bytes.remove(&batch.key_id))
                    .ok_or_else(|| {
                        CmdError::Fatal(BrokerError::storage(
                            "Corrupt storage: claimed lane has no key row",
                        ))
                    })?;
                let messages = batch
                    .metas
                    .into_iter()
                    .map(|m| {
                        let payload =
                            m.inline
                                .or_else(|| payloads.remove(&m.seq))
                                .ok_or_else(|| {
                                    CmdError::Fatal(BrokerError::storage(
                                        "Corrupt storage: claimed batch position has no event",
                                    ))
                                })?;
                        Ok(Message {
                            seq: m.seq,
                            timestamp: m.timestamp_ms as u64,
                            key: key.clone(),
                            payload: Bytes::from(payload),
                        })
                    })
                    .collect::<Result<Vec<Message>, CmdError>>()?;
                batches.push(DeliveryBatch {
                    receipt: batch.receipt,
                    messages,
                });
            }
            Selected::Keyless(kl) => {
                let encoded_seq = encode_u64(kl.meta.seq);
                match kl.seq {
                    Some(_seq) => {
                        let changed = sql(
                            exec(
                                conn,
                                "UPDATE keyless_deliveries SET state=2, receipt=?3, owner=?4,
                                    connection_id=?5, deadline_ms=?6, attempts=attempts+1,
                                    lease_bytes=?7
                                 WHERE epoch_id=?1 AND seq=?2 AND state=1",
                                params![
                                    epoch.id.as_slice(),
                                    encoded_seq.as_slice(),
                                    kl.receipt.as_slice(),
                                    identity.consumer_id,
                                    identity.connection_id,
                                    deadline,
                                    kl.meta.logical as i64,
                                ],
                            ),
                            "Cannot lease keyless delivery",
                        )?;
                        if changed == 0 {
                            continue;
                        }
                    }
                    None => {
                        fresh_claims.push((
                            kl.meta.seq,
                            kl.meta.key_pos,
                            kl.receipt,
                            kl.meta.logical,
                        ));
                        epoch.keyless_cursor = kl.meta.key_pos;
                        epoch.keyless_ticket = take_ticket(&mut epoch)?;
                    }
                }
                epoch.pending += 1;
                epoch.pending_bytes += kl.meta.logical as i64;
                let payload = payloads.remove(&kl.meta.seq).ok_or_else(|| {
                    CmdError::Fatal(BrokerError::storage(
                        "Corrupt storage: claimed keyless event has no payload",
                    ))
                })?;
                batches.push(DeliveryBatch {
                    receipt: kl.receipt,
                    messages: vec![Message {
                        seq: kl.meta.seq,
                        timestamp: kl.meta.timestamp_ms as u64,
                        key: Bytes::new(),
                        payload: Bytes::from(payload),
                    }],
                });
            }
        }
    }

    admit_fresh_keyless(conn, &epoch, &fresh_claims, identity, deadline)?;
    save_epoch(conn, &epoch)?;
    Ok((
        StreamReply::Fetch(FetchPage { lease_ms, batches }),
        Effects::default(),
    ))
}

/// Admission rows for fresh keyless claims, written as chunked multi-row
/// VALUES inserts — identical rows to the per-message INSERT, at ~1/Nth the
/// statement count.
fn admit_fresh_keyless(
    conn: &Connection,
    epoch: &EpochRow,
    claims: &[(u64, u64, [u8; 16], u64)],
    identity: &crate::brokers::stream::domain::message::ConsumerIdentity,
    deadline: i64,
) -> R<()> {
    // 9 bound params per row; chunks stay under the 999-variable limit.
    for chunk in claims.chunks(110) {
        let mut text = String::from(
            "INSERT INTO keyless_deliveries(epoch_id, stream_id, seq, key_pos, origin,
                state, attempts, ready_ticket, receipt, owner, connection_id, deadline_ms,
                lease_bytes)
             VALUES ",
        );
        let mut values: Vec<rusqlite::types::Value> = Vec::with_capacity(chunk.len() * 9);
        for (row, (seq, key_pos, receipt, logical)) in chunk.iter().enumerate() {
            if row > 0 {
                text.push(',');
            }
            text.push_str("(?,?,?,?,0,2,1,0,?,?,?,?,?)");
            values.extend([
                rusqlite::types::Value::Blob(epoch.id.to_vec()),
                rusqlite::types::Value::Blob(epoch.stream_id.to_vec()),
                rusqlite::types::Value::Blob(encode_u64(*seq).to_vec()),
                rusqlite::types::Value::Blob(encode_u64(*key_pos).to_vec()),
                rusqlite::types::Value::Blob(receipt.to_vec()),
                rusqlite::types::Value::Text(identity.consumer_id.clone()),
                rusqlite::types::Value::Text(identity.connection_id.clone()),
                rusqlite::types::Value::Integer(deadline),
                rusqlite::types::Value::Integer(*logical as i64),
            ]);
        }
        sql(
            exec(conn, &text, rusqlite::params_from_iter(values)),
            "Cannot admit keyless deliveries",
        )?;
    }
    Ok(())
}
