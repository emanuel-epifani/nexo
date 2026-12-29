use super::*;

// Publish / read
// ---------------------------------------------------------------------------

/// Insert one event batch in a single transaction: seqs are assigned in input
/// order, each distinct key is interned once, key positions advance in memory
/// and flush once per key, and events land via chunked multi-row inserts.
/// Public for the worker's `PubRun` merging; `execute` dispatches single
/// publishes through the same path.
/// No per-group fan-out runs here: keyed lanes materialize lazily in the
/// fetching epoch's discovery scan and keyless work is a computed watermark,
/// so a publish is only event rows plus stream/key counters. The commit
/// stages one `published` signal per stream; waiting fetches re-poll and
/// discover on their own budget.
pub fn publish(
    conn: &Connection,
    name: &str,
    items: &[crate::brokers::stream::domain::message::PubItem],
    ctx: &ExecCtx,
) -> Result<(StreamReply, Effects), CmdError> {
    let mut stream = require_stream(conn, name)?;
    let mut effects = Effects::default();
    if items.is_empty() {
        return Ok((StreamReply::Published(Vec::new()), effects));
    }

    // Intern each distinct key once, in first-appearance order.
    let mut pos_map: std::collections::HashMap<i64, u64> = std::collections::HashMap::new();
    let mut key_ids: std::collections::HashMap<&[u8], i64> = std::collections::HashMap::new();
    for item in items {
        if item.key.is_empty() || key_ids.contains_key(item.key.as_ref()) {
            continue;
        }
        let (key_id, pos) = intern_key(conn, &mut stream, &item.key)?;
        key_ids.insert(item.key.as_ref(), key_id);
        pos_map.insert(key_id, pos);
    }

    // Assign seqs in input order and key positions in per-key order. Positions
    // advance in memory; `stream_keys.last_pos` flushes once per used key.
    let mut seqs = Vec::with_capacity(items.len());
    let mut rows: Vec<(
        u64,
        i64,
        u64,
        &crate::brokers::stream::domain::message::PubItem,
    )> = Vec::with_capacity(items.len());

    let mut logical_added: u64 = 0;
    for item in items {
        let seq = stream
            .last_seq
            .checked_add(1)
            .ok_or_else(|| CmdError::Fatal(BrokerError::storage("Stream sequence exhausted")))?;
        stream.last_seq = seq;
        seqs.push(seq);
        let key_id = if item.key.is_empty() {
            0
        } else {
            key_ids[item.key.as_ref()]
        };
        let pos = match pos_map.entry(key_id) {
            std::collections::hash_map::Entry::Occupied(mut e) => {
                *e.get_mut() += 1;
                *e.get()
            }
            std::collections::hash_map::Entry::Vacant(e) => {
                let last = key_tail_pos(conn, &stream.id, key_id)?;
                e.insert(last + 1);
                last + 1
            }
        };
        let logical = event_logical_bytes(item.key.len(), item.payload.len());
        if logical > stream.config.max_ack_pending_bytes {
            return Err(expected(BrokerError::invalid_argument(format!(
                "Stream event of {logical} logical bytes exceeds maxAckPendingBytes {}",
                stream.config.max_ack_pending_bytes
            ))));
        }
        logical_added += logical;
        rows.push((seq, key_id, pos, item));
    }

    insert_events(conn, &stream, ctx.now_ms, &rows)?;

    for (key_id, pos) in pos_map {
        sql(
            exec(
                conn,
                "UPDATE stream_keys SET last_pos=?3 WHERE stream_id=?1 AND key_id=?2",
                params![stream.id.as_slice(), key_id, encode_u64(pos).as_slice()],
            ),
            "Cannot flush key position",
        )?;
    }
    sql(
        exec(
            conn,
            "UPDATE streams SET last_seq=?2, last_key_id=?3, logical_bytes=logical_bytes+?4
             WHERE id=?1",
            params![
                stream.id.as_slice(),
                encode_u64(stream.last_seq).as_slice(),
                stream.last_key_id,
                logical_added as i64,
            ],
        ),
        "Cannot update stream counters",
    )?;
    effects.published.push(name.to_string());
    Ok((StreamReply::Published(seqs), effects))
}

/// Max events per INSERT statement: 8 bind params per row against the
/// 32766-parameter SQLite limit leaves generous headroom.
const EVENT_INSERT_CHUNK: usize = 200;

/// Insert pre-numbered events as chunked multi-row statements: one statement
/// per event dominated batch publish cost. Params borrow from the caller —
/// payloads are referenced, never copied.
fn insert_events(
    conn: &Connection,
    stream: &StreamRow,
    now_ms: u64,
    rows: &[(
        u64,
        i64,
        u64,
        &crate::brokers::stream::domain::message::PubItem,
    )],
) -> R<()> {
    for chunk in rows.chunks(EVENT_INSERT_CHUNK) {
        let mut text = String::with_capacity(160 + chunk.len() * 18);
        text.push_str(
            "INSERT INTO events(stream_id, seq, key_id, key_pos, timestamp_ms, payload,
                                payload_bytes, logical_bytes) VALUES ",
        );
        for i in 0..chunk.len() {
            if i > 0 {
                text.push(',');
            }
            text.push_str("(?,?,?,?,?,?,?,?)");
        }
        // Encoded seq/pos and scalar params need owned storage that outlives
        // the statement; buffers are flat so the param list is just indexes.
        let mut enc: Vec<Vec<u8>> = Vec::with_capacity(chunk.len() * 2);
        let mut ints: Vec<i64> = Vec::with_capacity(chunk.len() * 3);
        let mut payloads: Vec<&[u8]> = Vec::with_capacity(chunk.len());
        for (seq, key_id, pos, item) in chunk {
            enc.push(encode_u64(*seq).to_vec());
            enc.push(encode_u64(*pos).to_vec());
            ints.push(*key_id);
            ints.push(item.payload.len() as i64);
            ints.push(event_logical_bytes(item.key.len(), item.payload.len()) as i64);
            payloads.push(item.payload.as_ref());
        }
        let sid: &[u8] = stream.id.as_slice();
        let now = now_ms as i64;
        let mut params: Vec<&dyn rusqlite::types::ToSql> = Vec::with_capacity(chunk.len() * 8);
        for i in 0..chunk.len() {
            params.push(&sid);
            params.push(&enc[2 * i]);
            params.push(&ints[3 * i]);
            params.push(&enc[2 * i + 1]);
            params.push(&now);
            params.push(&payloads[i]);
            params.push(&ints[3 * i + 1]);
            params.push(&ints[3 * i + 2]);
        }
        sql(
            exec(conn, &text, rusqlite::params_from_iter(params)),
            "Cannot insert events",
        )?;
    }
    Ok(())
}

/// Read-or-insert the key row; the keyless row is never interned.
fn intern_key(conn: &Connection, stream: &mut StreamRow, key: &Bytes) -> R<(i64, u64)> {
    let found = query_one(
        conn,
        "SELECT key_id,last_pos FROM stream_keys WHERE stream_id=?1 AND key=?2",
        params![stream.id.as_slice(), key.as_ref()],
        |r| Ok((r.get::<_, i64>(0)?, blob8(r, 1, "last_pos")?)),
    )
    .optional()
    .map_err(|e| fatal("Cannot intern key", e))?;
    if let Some(id) = found {
        return Ok(id);
    }
    let id = stream
        .last_key_id
        .checked_add(1)
        .ok_or_else(|| fatal("Key id space exhausted", ""))?;
    stream.last_key_id = id;
    sql(
        exec(
            conn,
            "INSERT INTO stream_keys(stream_id, key_id, key, last_pos, retained_after_pos)
             VALUES (?1,?2,?3,?4,?5)",
            params![
                stream.id.as_slice(),
                id,
                key.as_ref(),
                encode_u64(0).as_slice(),
                encode_u64(0).as_slice(),
            ],
        ),
        "Cannot insert key",
    )?;
    Ok((id, 0))
}

pub(super) fn read(
    conn: &Connection,
    name: &str,
    from_seq: u64,
    limit: usize,
) -> Result<(StreamReply, Effects), CmdError> {
    let stream = require_stream(conn, name)?;
    let rows = query_vec(
        conn,
        "SELECT e.seq, e.timestamp_ms, k.key, e.payload
         FROM events e JOIN stream_keys k ON k.stream_id=e.stream_id AND k.key_id=e.key_id
         WHERE e.stream_id=?1 AND e.seq>=?2 ORDER BY e.seq LIMIT ?3",
        params![
            stream.id.as_slice(),
            encode_u64(from_seq).as_slice(),
            limit as i64
        ],
        |r| {
            Ok(Message {
                seq: blob8(r, 0, "seq")?,
                timestamp: r.get::<_, i64>(1)? as u64,
                key: Bytes::from(r.get::<_, Vec<u8>>(2)?),
                payload: Bytes::from(r.get::<_, Vec<u8>>(3)?),
            })
        },
        "Cannot read events",
    )?;
    Ok((StreamReply::Read(rows), Effects::default()))
}
