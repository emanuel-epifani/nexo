use super::*;

// Recovery entry points (called by Store::recover)
// ---------------------------------------------------------------------------

pub fn recover_lane_lease(
    conn: &Connection,
    epoch_id: &[u8],
    key_id: i64,
    _attempts: i64,
) -> Result<(), BrokerError> {
    let epoch_id: [u8; 16] = match epoch_id.try_into() {
        Ok(id) => id,
        Err(_) => {
            return Err(BrokerError::storage(
                "Corrupt storage: epoch id is not 16 bytes",
            ))
        }
    };
    let mut epoch = load_epoch(conn, &epoch_id)
        .map_err(|e| e.into_error())?
        .ok_or_else(|| BrokerError::storage("Corrupt storage: leased lane without epoch"))?;
    let lane = load_lane(conn, &epoch_id, key_id)
        .map_err(|e| e.into_error())?
        .ok_or_else(|| BrokerError::storage("Corrupt storage: leased lane missing"))?;
    let config = load_config_for_stream(conn, &epoch.stream_id)?;
    reclaim_lane_lease(conn, &mut epoch, &lane, config.max_deliveries, false)
        .map_err(|e| e.into_error())?;
    save_epoch(conn, &epoch).map_err(|e| e.into_error())
}

pub fn recover_keyless_lease(
    conn: &Connection,
    epoch_id: &[u8],
    seq: &[u8],
    attempts: i64,
) -> Result<(), BrokerError> {
    let epoch_id: [u8; 16] = epoch_id
        .try_into()
        .map_err(|_| BrokerError::storage("Corrupt storage: epoch id is not 16 bytes"))?;
    let seq = decode_u64(seq)?;
    let mut epoch = load_epoch(conn, &epoch_id)
        .map_err(|e| e.into_error())?
        .ok_or_else(|| BrokerError::storage("Corrupt storage: leased delivery without epoch"))?;
    let row = query_one(
        conn,
        "SELECT key_pos, lease_bytes FROM keyless_deliveries
         WHERE epoch_id=?1 AND seq=?2",
        params![epoch_id.as_slice(), encode_u64(seq).as_slice()],
        |r| Ok((blob8(r, 0, "key_pos")?, r.get::<_, i64>(1)?)),
    )
    .optional()
    .map_err(|e| BrokerError::storage(format!("Corrupt keyless delivery: {e}")))?
    .ok_or_else(|| BrokerError::storage("Corrupt storage: leased delivery missing"))?;
    let (key_pos, lease_bytes) = row;
    let config = load_config_for_stream(conn, &epoch.stream_id)?;
    reclaim_keyless_lease(
        conn,
        &mut epoch,
        seq,
        key_pos,
        attempts,
        lease_bytes,
        config.max_deliveries,
        false,
    )
    .map_err(|e| e.into_error())?;
    save_epoch(conn, &epoch).map_err(|e| e.into_error())
}

pub(super) fn load_config_for_stream(
    conn: &Connection,
    stream_id: &[u8; 16],
) -> Result<StreamConfig, BrokerError> {
    let json: Option<String> = conn
        .prepare_cached("SELECT config_json FROM streams WHERE id=?1")
        .and_then(|mut s| s.query_row([stream_id.as_slice()], |r| r.get(0)).optional())
        .map_err(|e| BrokerError::storage(format!("Cannot load stream config: {e}")))?;
    let json = json
        .ok_or_else(|| BrokerError::storage("Corrupt storage: epoch references missing stream"))?;
    serde_json::from_str(&json)
        .map_err(|e| BrokerError::storage(format!("Corrupt stream config: {e}")))
}
