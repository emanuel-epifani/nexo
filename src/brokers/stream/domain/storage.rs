//! Schema of the shared `streams.sqlite3` and the statements over its event
//! log. Consumer progress lives in `progress`.
//!
//! `synchronous = NORMAL` is deliberate: a successful commit promises
//! crash-consistency of the database file, not survival of a power loss, and
//! producer retries may duplicate events — exactly-once external effects are
//! not claimed.

use std::sync::Arc;

use rusqlite::{Connection, OptionalExtension, params};

use crate::brokers::BrokerError;
use crate::brokers::durable::{CmdError, R, Spec, exec, query_one, query_vec};
use crate::brokers::stream::domain::block::{Block, BlockBuilder, decode_events};
use crate::brokers::stream::domain::definition::StreamConfig;
use crate::brokers::stream::domain::log::LogPosition;

const SCHEMA_VERSION: i64 = 1;

const SCHEMA: &str = r#"
CREATE TABLE schema_meta (schema_version INTEGER NOT NULL);

CREATE TABLE streams (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    name           TEXT UNIQUE,  -- NULL once deleted, until its blocks are gone
    config_json    TEXT NOT NULL,
    retained_after INTEGER NOT NULL
);

CREATE TABLE blocks (
    stream       INTEGER NOT NULL,
    first_seq    INTEGER NOT NULL,
    last_seq     INTEGER NOT NULL,
    committed_ms INTEGER NOT NULL,
    bytes        INTEGER NOT NULL,
    events       BLOB NOT NULL,
    payloads     BLOB NOT NULL
);
-- Covering: startup and retention never read the blocks themselves.
CREATE UNIQUE INDEX blocks_by_seq
    ON blocks(stream, first_seq, last_seq, committed_ms, bytes);

CREATE TABLE groups (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    stream    INTEGER NOT NULL,
    name      TEXT NOT NULL,
    watermark INTEGER NOT NULL,
    heads     BLOB NOT NULL,
    UNIQUE (stream, name)
);

CREATE TABLE faults (
    group_id       INTEGER NOT NULL,
    id             INTEGER NOT NULL,
    failures       INTEGER NOT NULL,
    listed_through INTEGER NOT NULL,
    parked         BLOB NOT NULL,
    pending        BLOB NOT NULL,
    PRIMARY KEY (group_id, id)
) WITHOUT ROWID;
"#;

pub const SPEC: Spec = Spec {
    kind: "stream",
    db_file: "streams.sqlite3",
    lock_file: "streams.lock",
    schema: SCHEMA,
    schema_version: SCHEMA_VERSION,
    synchronous: "NORMAL",
    page_bytes: 16_384,
    writer_cache_bytes: 16 << 20,
    concurrent_reader: true,
    validate: validate_schema,
};

/// Fail closed when an existing database is missing tables or indexes.
fn validate_schema(conn: &Connection) -> Result<(), BrokerError> {
    for name in ["streams", "blocks", "blocks_by_seq", "groups", "faults"] {
        conn.query_row(
            "SELECT 1 FROM sqlite_master WHERE name = ?1",
            [name],
            |_| Ok(()),
        )
        .map_err(|e| {
            BrokerError::storage(format!("Stream database schema is missing '{name}': {e}"))
        })?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Streams
// ---------------------------------------------------------------------------

pub struct StoredStream {
    pub id: i64,
    pub name: String,
    pub config: StreamConfig,
    pub position: LogPosition,
    /// `(id, name)`
    pub groups: Vec<(i64, String)>,
}

pub fn load_streams(conn: &Connection) -> R<Vec<StoredStream>> {
    let rows = query_vec(
        conn,
        "SELECT id, name, config_json, retained_after FROM streams WHERE name IS NOT NULL",
        [],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
            ))
        },
        "Cannot load streams",
    )?;
    rows.into_iter()
        .map(|(id, name, config_json, retained_after)| {
            let config = serde_json::from_str(&config_json).map_err(|e| {
                CmdError::Fatal(BrokerError::storage(format!("Corrupt stream config: {e}")))
            })?;
            Ok(StoredStream {
                id,
                name,
                config,
                position: load_position(conn, id, retained_after as u64)?,
                groups: query_vec(
                    conn,
                    "SELECT id, name FROM groups WHERE stream = ?1",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                    "Cannot load groups",
                )?,
            })
        })
        .collect()
}

fn load_position(conn: &Connection, stream: i64, retained_after: u64) -> R<LogPosition> {
    let last_seq: Option<i64> = query_one(
        conn,
        "SELECT last_seq FROM blocks WHERE stream = ?1 ORDER BY first_seq DESC LIMIT 1",
        [stream],
        |r| r.get(0),
    )
    .optional()?;
    let stored_bytes: i64 = query_one(
        conn,
        "SELECT COALESCE(SUM(bytes), 0) FROM blocks WHERE stream = ?1 AND last_seq > ?2",
        params![stream, retained_after as i64],
        |r| r.get(0),
    )?;
    let mut logical_bytes = stored_bytes as u64;
    if let Some(oldest) = blocks_after(conn, stream, retained_after, 1)?.first() {
        logical_bytes -= oldest.bytes - retained_bytes(conn, stream, oldest, retained_after)?;
    }
    Ok(LogPosition {
        last_seq: last_seq.map_or(retained_after, |seq| retained_after.max(seq as u64)),
        retained_after,
        logical_bytes,
    })
}

pub fn insert_stream(conn: &Connection, name: &str, config: &StreamConfig) -> R<i64> {
    let config_json = serde_json::to_string(config).map_err(|e| {
        CmdError::Fatal(BrokerError::storage(format!(
            "Cannot serialize stream config: {e}"
        )))
    })?;
    exec(
        conn,
        "INSERT INTO streams(name, config_json, retained_after) VALUES (?1, ?2, 0)",
        params![name, config_json],
    )?;
    Ok(conn.last_insert_rowid())
}

/// Frees the name and the groups at once; the blocks go in later slices.
pub fn delete_stream(conn: &Connection, stream: i64) -> R<()> {
    exec(
        conn,
        "DELETE FROM faults WHERE group_id IN (SELECT id FROM groups WHERE stream = ?1)",
        [stream],
    )?;
    exec(conn, "DELETE FROM groups WHERE stream = ?1", [stream])?;
    exec(
        conn,
        "UPDATE streams SET name = NULL WHERE id = ?1",
        [stream],
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Blocks
// ---------------------------------------------------------------------------

pub fn insert_block(
    conn: &Connection,
    stream: i64,
    first_seq: u64,
    committed_ms: u64,
    block: &BlockBuilder,
) -> R<()> {
    exec(
        conn,
        "INSERT INTO blocks(stream, first_seq, last_seq, committed_ms, bytes, events, payloads)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            stream,
            first_seq as i64,
            (first_seq + block.events - 1) as i64,
            committed_ms as i64,
            block.logical_bytes as i64,
            block.keys,
            block.payloads,
        ],
    )?;
    Ok(())
}

/// The block holding `seq` and those that follow it, up to about `max_bytes`.
pub fn read_blocks(
    conn: &Connection,
    stream: i64,
    seq: u64,
    max_bytes: usize,
) -> R<Vec<Arc<Block>>> {
    const MAX_BLOCKS: usize = 1024;

    let mut statement = conn.prepare_cached(
        "SELECT first_seq, committed_ms, events, payloads FROM blocks
         WHERE stream = ?1 AND first_seq >=
             (SELECT MAX(first_seq) FROM blocks WHERE stream = ?1 AND first_seq <= ?2)
         ORDER BY first_seq",
    )?;
    let mut rows = statement.query(params![stream, seq as i64])?;
    let (mut blocks, mut bytes) = (Vec::new(), 0);
    while blocks.is_empty() || (bytes < max_bytes && blocks.len() < MAX_BLOCKS) {
        let Some(row) = rows.next()? else { break };
        let (events, payloads): (Vec<u8>, Vec<u8>) = (row.get(2)?, row.get(3)?);
        bytes += events.len() + payloads.len();
        let first_seq = row.get::<_, i64>(0)? as u64;
        let committed_ms = row.get::<_, i64>(1)? as u64;
        let block = Block::decode(first_seq, committed_ms, events.into(), payloads.into());
        blocks.push(Arc::new(block.map_err(CmdError::Fatal)?));
    }
    Ok(blocks)
}

struct BlockRow {
    first_seq: u64,
    last_seq: u64,
    committed_ms: u64,
    bytes: u64,
}

fn blocks_after(conn: &Connection, stream: i64, seq: u64, limit: usize) -> R<Vec<BlockRow>> {
    query_vec(
        conn,
        "SELECT first_seq, last_seq, committed_ms, bytes FROM blocks
         WHERE stream = ?1 AND last_seq > ?2 AND first_seq >= COALESCE(
             (SELECT MAX(first_seq) FROM blocks WHERE stream = ?1 AND first_seq <= ?2), 0)
         ORDER BY first_seq LIMIT ?3",
        params![stream, seq as i64, limit as i64],
        |r| {
            Ok(BlockRow {
                first_seq: r.get::<_, i64>(0)? as u64,
                last_seq: r.get::<_, i64>(1)? as u64,
                committed_ms: r.get::<_, i64>(2)? as u64,
                bytes: r.get::<_, i64>(3)? as u64,
            })
        },
        "Cannot list blocks",
    )
}

/// `(seq, logical bytes)` of the events of one block after `retained_after`.
fn retained_events(
    conn: &Connection,
    stream: i64,
    block: &BlockRow,
    retained_after: u64,
) -> R<Vec<(u64, u64)>> {
    let events: Vec<u8> = query_one(
        conn,
        "SELECT events FROM blocks WHERE stream = ?1 AND first_seq = ?2",
        params![stream, block.first_seq as i64],
        |r| r.get(0),
    )?;
    let events = decode_events(block.first_seq, &events).map_err(CmdError::Fatal)?;
    let retained = events.iter().filter(|event| event.seq > retained_after);
    Ok(retained
        .map(|event| (event.seq, event.logical_bytes()))
        .collect())
}

fn retained_bytes(conn: &Connection, stream: i64, block: &BlockRow, retained_after: u64) -> R<u64> {
    if block.first_seq > retained_after {
        return Ok(block.bytes);
    }
    let events = retained_events(conn, stream, block, retained_after)?;
    Ok(events.iter().map(|(_, bytes)| bytes).sum())
}

// ---------------------------------------------------------------------------
// Retention
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Expired {
    /// Last expired event.
    pub through: u64,
    pub bytes: u64,
}

/// The oldest events that exceed the stream's limits. Exact to the event,
/// even though disk space is only reclaimed by whole blocks.
pub fn find_expired(
    conn: &Connection,
    stream: i64,
    config: &StreamConfig,
    position: LogPosition,
    now_ms: u64,
) -> R<Option<Expired>> {
    const PAGE: usize = 256;

    let retention = &config.retention;
    let oldest_kept_ms = retention
        .max_age_ms
        .map_or(0, |age| now_ms.saturating_sub(age));
    let max_bytes = retention.max_bytes.unwrap_or(u64::MAX);
    let excess = position.logical_bytes.saturating_sub(max_bytes);

    let mut expired = Expired {
        through: position.retained_after,
        bytes: 0,
    };
    'pages: loop {
        let page = blocks_after(conn, stream, expired.through, PAGE)?;
        for block in &page {
            let too_old = block.committed_ms < oldest_kept_ms;
            if !too_old && expired.bytes >= excess {
                break 'pages;
            }
            let bytes = retained_bytes(conn, stream, block, expired.through)?;
            if too_old || expired.bytes + bytes <= excess {
                expired = Expired {
                    through: block.last_seq,
                    bytes: expired.bytes + bytes,
                };
                continue;
            }
            for (seq, bytes) in retained_events(conn, stream, block, expired.through)? {
                if expired.bytes >= excess {
                    break;
                }
                expired = Expired {
                    through: seq,
                    bytes: expired.bytes + bytes,
                };
            }
            break 'pages;
        }
        if page.len() < PAGE {
            break;
        }
    }
    Ok((expired.through > position.retained_after).then_some(expired))
}

pub fn set_retained_after(conn: &Connection, stream: i64, seq: u64) -> R<()> {
    exec(
        conn,
        "UPDATE streams SET retained_after = ?2 WHERE id = ?1",
        params![stream, seq as i64],
    )?;
    Ok(())
}

pub fn reclaimable_streams(conn: &Connection) -> R<Vec<i64>> {
    query_vec(
        conn,
        "SELECT id FROM streams s WHERE name IS NULL OR EXISTS
             (SELECT 1 FROM blocks WHERE stream = s.id AND last_seq <= s.retained_after)",
        [],
        |r| r.get(0),
        "Cannot list reclaimable streams",
    )
}

/// Delete one bounded slice of expired blocks, and the stream itself once a
/// deleted one is empty. Returns whether more remains.
pub fn reclaim(conn: &Connection, stream: i64) -> R<bool> {
    const MAX_BLOCKS: usize = 256;
    const MAX_BYTES: i64 = 4 << 20;

    let row = query_one(
        conn,
        "SELECT name IS NULL, retained_after FROM streams WHERE id = ?1",
        [stream],
        |r| Ok((r.get::<_, bool>(0)?, r.get::<_, i64>(1)?)),
    )
    .optional()?;
    let Some((deleted, retained_after)) = row else {
        return Ok(false);
    };
    let expired: Vec<(i64, i64)> = query_vec(
        conn,
        "SELECT rowid, bytes FROM blocks WHERE stream = ?1 AND first_seq <= ?2 AND last_seq <= ?2
         ORDER BY first_seq LIMIT ?3",
        params![
            stream,
            if deleted { i64::MAX } else { retained_after },
            MAX_BLOCKS as i64
        ],
        |r| Ok((r.get(0)?, r.get(1)?)),
        "Cannot list expired blocks",
    )?;
    let mut bytes = 0;
    for (index, (rowid, block_bytes)) in expired.iter().enumerate() {
        if index > 0 && bytes + block_bytes > MAX_BYTES {
            return Ok(true);
        }
        bytes += block_bytes;
        exec(conn, "DELETE FROM blocks WHERE rowid = ?1", [rowid])?;
    }
    if expired.len() == MAX_BLOCKS {
        return Ok(true);
    }
    if deleted {
        exec(conn, "DELETE FROM streams WHERE id = ?1", [stream])?;
    }
    Ok(false)
}
