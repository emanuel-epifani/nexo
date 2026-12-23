use super::*;

// Provisioning
// ---------------------------------------------------------------------------

/// Provisioning: the manager resolves system defaults and hands the concrete
/// config in, keeping recipes free of runtime-config dependencies.
pub fn create_stream_with_config(
    conn: &Connection,
    name: &str,
    requested: &StreamConfig,
) -> Result<(StreamReply, Effects), CmdError> {
    if requested.max_ack_pending_bytes == 0 || requested.max_ack_pending_bytes > i64::MAX as u64 {
        return Err(expected(BrokerError::invalid_argument(format!(
            "maxAckPendingBytes must be in 1..={}",
            i64::MAX
        ))));
    }
    if let Some(existing) = load_stream(conn, name)? {
        if existing.config != *requested {
            return Err(expected(config_conflict_error(
                "stream",
                name,
                config_json(requested),
                config_json(&existing.config),
            )));
        }
        return Ok((
            StreamReply::Provision(Box::new(ProvisionResult {
                outcome: ProvisionOutcome::Unchanged,
                definition: StreamDefinition {
                    name: name.to_string(),
                    config: existing.config,
                },
            })),
            Effects::default(),
        ));
    }
    let stream_id = Uuid::new_v4().into_bytes();
    let config_json =
        serde_json::to_string(requested).map_err(|e| fatal("Cannot serialize stream config", e))?;
    sql(
        exec(
            conn,
            "INSERT INTO streams(id, name, deleted, config_json, last_seq, retained_after_seq,
                                 last_key_id, logical_bytes)
             VALUES (?1,?2,0,?3,?4,?5,0,0)",
            params![
                stream_id.as_slice(),
                name,
                config_json,
                encode_u64(0).as_slice(),
                encode_u64(0).as_slice(),
            ],
        ),
        "Cannot create stream",
    )?;
    // Keyless events live under the reserved key_id 0.
    sql(
        exec(
            conn,
            "INSERT INTO stream_keys(stream_id, key_id, key, last_pos, retained_after_pos)
             VALUES (?1,0,?2,?3,?4)",
            params![
                stream_id.as_slice(),
                Vec::<u8>::new(),
                encode_u64(0).as_slice(),
                encode_u64(0).as_slice(),
            ],
        ),
        "Cannot create keyless key row",
    )?;
    Ok((
        StreamReply::Provision(Box::new(ProvisionResult {
            outcome: ProvisionOutcome::Created,
            definition: StreamDefinition {
                name: name.to_string(),
                config: requested.clone(),
            },
        })),
        Effects::default(),
    ))
}

pub(super) fn delete_stream(
    conn: &Connection,
    name: &str,
) -> Result<(StreamReply, Effects), CmdError> {
    let Some(stream) = load_stream(conn, name)? else {
        return Ok((StreamReply::Unit, Effects::default()));
    };
    sql(
        exec(
            conn,
            "UPDATE streams SET deleted=1 WHERE id=?1",
            [stream.id.as_slice()],
        ),
        "Cannot mark stream deleted",
    )?;
    let mut effects = Effects {
        deleted_streams: vec![stream.name.clone()],
        followups: vec![Continuation::Gc],
        ..Default::default()
    };
    // Wake every live group of the stream so pending fetches fail fast.
    let groups = query_vec(
        conn,
        "SELECT name FROM groups WHERE stream_id=?1",
        [stream.id.as_slice()],
        |r| r.get::<_, String>(0),
        "Cannot list groups",
    )?;
    for group in groups {
        effects.wake(&stream.name, &group);
    }
    Ok((StreamReply::Unit, effects))
}
