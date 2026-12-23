use super::*;

// Row types
// ---------------------------------------------------------------------------

pub struct StreamRow {
    pub id: [u8; 16],
    pub name: String,
    pub config: StreamConfig,
    pub last_seq: u64,
    pub retained_after: u64,
    pub last_key_id: i64,
    pub logical_bytes: u64,
}

#[derive(Clone)]
pub struct EpochRow {
    pub id: [u8; 16],
    pub group_id: [u8; 16],
    pub stream_id: [u8; 16],
    pub start_after: u64,
    pub initialized: bool,
    pub init_cursor: i64,
    pub init_target: i64,
    pub keyless_cursor: u64,
    pub keyless_ticket: i64,
    pub next_ticket: i64,
    pub pending: i64,
    pub pending_bytes: i64,
    pub max_pending: i64,
    pub max_pending_bytes: i64,
}

#[derive(Clone)]
pub struct LaneRow {
    pub key_id: i64,
    pub cursor_pos: u64,
    pub normal_seq: Option<u64>,
    pub head_seq: Option<u64>,
    pub head_pos: Option<u64>,
    pub head_origin: Option<i64>,
    pub state: i64,
    pub attempts: i64,
    pub receipt: Option<Vec<u8>>,
    pub owner: Option<String>,
    pub connection_id: Option<String>,
    pub deadline_ms: Option<i64>,
    pub lease_first_pos: Option<u64>,
    pub lease_count: i64,
    pub lease_acked: i64,
    pub lease_bytes: i64,
}

// ---------------------------------------------------------------------------
// Small decoders / lookups
// ---------------------------------------------------------------------------

pub(super) fn blob16(bytes: &[u8], what: &str) -> R<[u8; 16]> {
    bytes.try_into().map_err(|_| {
        CmdError::Fatal(BrokerError::storage(format!(
            "Corrupt storage: {what} is not 16 bytes"
        )))
    })
}

pub(super) fn blob8(row: &rusqlite::Row<'_>, idx: usize, what: &str) -> rusqlite::Result<u64> {
    let bytes = row.get::<_, Vec<u8>>(idx)?;
    decode_u64(&bytes).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            bytes.len(),
            rusqlite::types::Type::Blob,
            format!("{what} is not 8 bytes").into(),
        )
    })
}

pub(super) fn opt_blob8(
    row: &rusqlite::Row<'_>,
    idx: usize,
    what: &str,
) -> rusqlite::Result<Option<u64>> {
    match row.get::<_, Option<Vec<u8>>>(idx)? {
        Some(bytes) => decode_u64(&bytes).map(Some).map_err(|_| {
            rusqlite::Error::FromSqlConversionFailure(
                bytes.len(),
                rusqlite::types::Type::Blob,
                format!("{what} is not 8 bytes").into(),
            )
        }),
        None => Ok(None),
    }
}

pub(super) fn parse_config(json: &str) -> R<StreamConfig> {
    serde_json::from_str(json).map_err(|e| {
        CmdError::Fatal(BrokerError::storage(format!(
            "Corrupt storage: persisted stream config is invalid: {e}"
        )))
    })
}

pub fn config_json(config: &StreamConfig) -> serde_json::Value {
    serde_json::json!({
        "retention": {
            "maxAgeMs": config.retention.max_age_ms,
            "maxBytes": config.retention.max_bytes,
        },
        "maxAckPending": config.max_ack_pending,
        "maxAckPendingBytes": config.max_ack_pending_bytes,
        "ackWaitMs": config.ack_wait_ms,
        "maxDeliveries": config.max_deliveries,
    })
}

pub(super) fn load_stream(conn: &Connection, name: &str) -> R<Option<StreamRow>> {
    let row = query_one(
        conn,
        "SELECT id, config_json, last_seq, retained_after_seq, last_key_id, logical_bytes
         FROM streams WHERE name = ?1 AND deleted = 0",
        [name],
        |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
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
    let Some((id, config_json, last_seq, retained_after, last_key_id, logical)) = row else {
        return Ok(None);
    };
    if logical < 0 {
        return Err(CmdError::Fatal(BrokerError::storage(
            "Corrupt storage: negative logical_bytes",
        )));
    }
    Ok(Some(StreamRow {
        id: blob16(&id, "stream id")?,
        name: name.to_string(),
        config: parse_config(&config_json)?,
        last_seq,
        retained_after,
        last_key_id,
        logical_bytes: logical as u64,
    }))
}

pub(super) fn require_stream(conn: &Connection, name: &str) -> R<StreamRow> {
    load_stream(conn, name)?
        .ok_or_else(|| expected(BrokerError::not_found(format!("Stream '{name}' not found"))))
}

pub(super) struct GroupRow {
    pub(super) id: [u8; 16],
    pub(super) active_epoch: Option<[u8; 16]>,
}

pub(super) fn load_group(
    conn: &Connection,
    stream_id: &[u8; 16],
    name: &str,
) -> R<Option<GroupRow>> {
    query_one(
        conn,
        "SELECT id, active_epoch FROM groups WHERE stream_id = ?1 AND name = ?2",
        params![stream_id.as_slice(), name],
        |r| Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, Option<Vec<u8>>>(1)?)),
    )
    .optional()
    .map_err(|e| fatal("Cannot load group", e))?
    .map(|(id, epoch)| {
        Ok(GroupRow {
            id: blob16(&id, "group id")?,
            active_epoch: epoch.map(|e| blob16(&e, "active epoch")).transpose()?,
        })
    })
    .transpose()
}

pub(super) fn require_group(conn: &Connection, stream_id: &[u8; 16], name: &str) -> R<GroupRow> {
    load_group(conn, stream_id, name)?
        .ok_or_else(|| expected(BrokerError::not_found(format!("Group '{name}' not found"))))
}

pub(super) fn load_epoch(conn: &Connection, epoch_id: &[u8; 16]) -> R<Option<EpochRow>> {
    query_one(
        conn,
        "SELECT id, group_id, stream_id, start_after_seq, initialized, init_key_cursor,
                init_key_target, keyless_cursor_pos, keyless_ticket, next_ready_ticket,
                pending_count, pending_bytes, max_pending, max_pending_bytes
         FROM group_epochs WHERE id = ?1",
        [epoch_id.as_slice()],
        |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, Vec<u8>>(2)?,
                blob8(r, 3, "start_after_seq")?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
                blob8(r, 7, "keyless_cursor_pos")?,
                r.get::<_, i64>(8)?,
                r.get::<_, i64>(9)?,
                r.get::<_, i64>(10)?,
                r.get::<_, i64>(11)?,
                r.get::<_, i64>(12)?,
                r.get::<_, i64>(13)?,
            ))
        },
    )
    .optional()
    .map_err(|e| fatal("Cannot load epoch", e))?
    .map(
        |(
            id,
            group_id,
            stream_id,
            start_after,
            initialized,
            init_cursor,
            init_target,
            keyless_cursor,
            keyless_ticket,
            next_ticket,
            pending,
            pending_bytes,
            max_pending,
            max_pending_bytes,
        )| {
            Ok(EpochRow {
                id: blob16(&id, "epoch id")?,
                group_id: blob16(&group_id, "group id")?,
                stream_id: blob16(&stream_id, "stream id")?,
                start_after,
                initialized: initialized != 0,
                init_cursor,
                init_target,
                keyless_cursor,
                keyless_ticket,
                next_ticket,
                pending,
                pending_bytes,
                max_pending,
                max_pending_bytes,
            })
        },
    )
    .transpose()
}

pub(super) fn require_epoch(conn: &Connection, group: &GroupRow) -> R<EpochRow> {
    let epoch_id = group.active_epoch.ok_or_else(|| {
        CmdError::Fatal(BrokerError::storage(
            "Corrupt storage: group without active epoch",
        ))
    })?;
    load_epoch(conn, &epoch_id)?.ok_or_else(|| {
        CmdError::Fatal(BrokerError::storage(
            "Corrupt storage: active epoch row missing",
        ))
    })
}

pub(super) fn save_epoch(conn: &Connection, epoch: &EpochRow) -> R<()> {
    sql(
        exec(
            conn,
            "UPDATE group_epochs SET initialized=?2, init_key_cursor=?3, init_key_target=?4,
                keyless_cursor_pos=?5, keyless_ticket=?6, next_ready_ticket=?7,
                pending_count=?8, pending_bytes=?9
             WHERE id=?1",
            params![
                epoch.id.as_slice(),
                epoch.initialized as i64,
                epoch.init_cursor,
                epoch.init_target,
                encode_u64(epoch.keyless_cursor).as_slice(),
                epoch.keyless_ticket,
                epoch.next_ticket,
                epoch.pending,
                epoch.pending_bytes,
            ],
        ),
        "Cannot persist epoch",
    )?;
    Ok(())
}

pub(super) fn take_ticket(epoch: &mut EpochRow) -> R<i64> {
    let ticket = epoch.next_ticket;
    epoch.next_ticket = epoch
        .next_ticket
        .checked_add(1)
        .ok_or_else(|| fatal("Ready ticket counter exhausted", ""))?;
    Ok(ticket)
}

/// Greatest `key_pos` of `key_id` whose event seq is `<= seq_boundary`.
/// Position and seq are correlated within a key, so this is the last position
/// already "consumed" for a lane starting after `seq_boundary`.
pub(super) fn key_boundary_pos(
    conn: &Connection,
    stream_id: &[u8; 16],
    key_id: i64,
    seq_boundary: u64,
) -> R<u64> {
    query_one(
        conn,
        "SELECT key_pos FROM events WHERE stream_id=?1 AND key_id=?2 AND seq<=?3
         ORDER BY seq DESC LIMIT 1",
        params![
            stream_id.as_slice(),
            key_id,
            encode_u64(seq_boundary).as_slice()
        ],
        |r| blob8(r, 0, "key_pos"),
    )
    .optional()
    .map_err(|e| fatal("Cannot resolve key boundary", e))
    .map(|o| o.unwrap_or(0))
}

/// First retained event position strictly above `pos` for a key.
pub(super) fn next_event_pos(
    conn: &Connection,
    stream_id: &[u8; 16],
    key_id: i64,
    pos: u64,
) -> R<Option<(u64, u64)>> {
    query_one(
        conn,
        "SELECT key_pos, seq FROM events WHERE stream_id=?1 AND key_id=?2 AND key_pos>?3
         ORDER BY key_pos LIMIT 1",
        params![stream_id.as_slice(), key_id, encode_u64(pos).as_slice()],
        |r| Ok((blob8(r, 0, "key_pos")?, blob8(r, 1, "seq")?)),
    )
    .optional()
    .map_err(|e| fatal("Cannot load next event position", e))
}

/// Smallest retained event seq inside `[first_pos, last_pos]` for a key.
pub(super) fn first_retained_seq_in_range(
    conn: &Connection,
    stream_id: &[u8; 16],
    key_id: i64,
    first_pos: u64,
    last_pos: Option<u64>,
) -> R<Option<u64>> {
    query_one(
        conn,
        "SELECT seq FROM events WHERE stream_id=?1 AND key_id=?2 AND key_pos>=?3
           AND (?4 IS NULL OR key_pos<=?4) ORDER BY key_pos LIMIT 1",
        params![
            stream_id.as_slice(),
            key_id,
            encode_u64(first_pos).as_slice(),
            last_pos.map(|p| encode_u64(p).to_vec()),
        ],
        |r| blob8(r, 0, "seq"),
    )
    .optional()
    .map_err(|e| fatal("Cannot resolve DLS range member", e))
}

pub(super) fn key_tail_pos(conn: &Connection, stream_id: &[u8; 16], key_id: i64) -> R<u64> {
    query_one(
        conn,
        "SELECT last_pos FROM stream_keys WHERE stream_id=?1 AND key_id=?2",
        params![stream_id.as_slice(), key_id],
        |r| blob8(r, 0, "last_pos"),
    )
    .optional()
    .map_err(|e| fatal("Cannot load key tail", e))
    .map(|o| o.unwrap_or(0))
}

pub(super) fn insert_range(
    conn: &Connection,
    epoch: &EpochRow,
    key_id: i64,
    first_pos: u64,
    last_pos: Option<u64>,
    reason: DlsReason,
    attempts: i64,
) -> R<()> {
    let first_seq =
        first_retained_seq_in_range(conn, &epoch.stream_id, key_id, first_pos, last_pos)?;
    sql(
        exec(
            conn,
            "INSERT INTO dls_ranges(epoch_id, stream_id, key_id, first_pos, last_pos, first_seq,
                                    reason, attempts)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                epoch.id.as_slice(),
                epoch.stream_id.as_slice(),
                key_id,
                encode_u64(first_pos).as_slice(),
                last_pos.map(|p| encode_u64(p).to_vec()),
                first_seq.map(|s| encode_u64(s).to_vec()),
                reason as i64,
                attempts,
            ],
        ),
        "Cannot insert DLS range",
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------

/// `(text, params)` for `... WHERE <scope>=?1 AND <col> IN (?2..)`: values
/// bind as numbered placeholders past the scope blob. Bounded by the
/// caller's chunk size, well under the SQLite variable limit.
pub(super) fn in_list(
    base: &str,
    scope: &[u8; 16],
    mut values: Vec<rusqlite::types::Value>,
) -> (String, Vec<rusqlite::types::Value>) {
    let mut text = String::from(base);
    let mut bound = Vec::with_capacity(values.len() + 1);
    bound.push(rusqlite::types::Value::Blob(scope.to_vec()));
    for i in 0..values.len() {
        if i > 0 {
            text.push(',');
        }
        text.push_str(&format!("?{}", i + 2));
    }
    text.push(')');
    bound.append(&mut values);
    (text, bound)
}

pub(super) fn seq_in_list(
    base: &str,
    stream_id: &[u8; 16],
    seqs: &[u64],
) -> (String, Vec<rusqlite::types::Value>) {
    in_list(
        base,
        stream_id,
        seqs.iter()
            .map(|s| rusqlite::types::Value::Blob(encode_u64(*s).to_vec()))
            .collect(),
    )
}

pub(super) fn id_in_list(
    base: &str,
    epoch_id: &[u8; 16],
    ids: &[i64],
) -> (String, Vec<rusqlite::types::Value>) {
    in_list(
        base,
        epoch_id,
        ids.iter()
            .map(|i| rusqlite::types::Value::Integer(*i))
            .collect(),
    )
}
