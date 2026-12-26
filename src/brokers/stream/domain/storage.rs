//! Stream domain storage: schema, spec and crash recovery for the shared
//! `streams.sqlite3` (lifecycle machinery lives in `crate::brokers::stream::durable::storage`).
//!
//! `synchronous = NORMAL` is deliberate: a successful commit promises
//! crash-consistency of the database file, not survival of a power loss, and
//! producer retries may duplicate events — exactly-once external effects are
//! not claimed.

use rusqlite::Connection;

use crate::brokers::stream::domain::ops::Continuation;
use crate::brokers::stream::domain::types::{DB_FILE_NAME, LOCK_FILE_NAME, SCHEMA_VERSION};
use crate::brokers::BrokerError;
use crate::brokers::stream::durable::{Spec, Store};

/// Bound on a single recovery slice so startup stays responsive on stores
/// with many in-flight leases; the sweep loops until clean.
const RECOVERY_SLICE: usize = 1024;

pub(crate) const SCHEMA: &str = r#"
CREATE TABLE schema_meta (
    schema_version INTEGER NOT NULL
);

CREATE TABLE streams (
    id                 BLOB(16) PRIMARY KEY,
    name               TEXT NOT NULL,
    deleted            INTEGER NOT NULL DEFAULT 0,
    config_json        TEXT NOT NULL,
    last_seq           BLOB(8) NOT NULL,
    retained_after_seq BLOB(8) NOT NULL,
    last_key_id        INTEGER NOT NULL,
    logical_bytes      INTEGER NOT NULL CHECK (logical_bytes >= 0)
);
-- Deleted streams keep their row until GC finishes, but must not block reuse
-- of the name, so uniqueness applies only to live rows.
CREATE UNIQUE INDEX streams_name_live ON streams(name) WHERE deleted = 0;

CREATE TABLE stream_keys (
    stream_id           BLOB(16) NOT NULL REFERENCES streams(id),
    key_id              INTEGER NOT NULL CHECK (key_id >= 0),
    key                 BLOB NOT NULL,
    last_pos            BLOB(8) NOT NULL,
    retained_after_pos  BLOB(8) NOT NULL,
    PRIMARY KEY (stream_id, key_id),
    CHECK (key_id > 0 OR length(key) = 0)
);
CREATE UNIQUE INDEX stream_keys_key ON stream_keys(stream_id, key);

CREATE TABLE events (
    stream_id     BLOB(16) NOT NULL,
    seq           BLOB(8) NOT NULL,
    key_id        INTEGER NOT NULL,
    key_pos       BLOB(8) NOT NULL,
    timestamp_ms  INTEGER NOT NULL,
    payload       BLOB NOT NULL,
    payload_bytes INTEGER NOT NULL CHECK (payload_bytes >= 0),
    logical_bytes INTEGER NOT NULL CHECK (logical_bytes > 0),
    PRIMARY KEY (stream_id, seq),
    FOREIGN KEY (stream_id, key_id) REFERENCES stream_keys(stream_id, key_id)
);
CREATE UNIQUE INDEX events_key_pos ON events(stream_id, key_id, key_pos);
-- Covering keyed scan in seq order for lazy lane discovery and the
-- ack-floor probe; the partial index skips keyless payloads entirely.
CREATE INDEX events_keyed_scan ON events(stream_id, seq, key_id, key_pos) WHERE key_id<>0;

CREATE TABLE groups (
    id           BLOB(16) PRIMARY KEY,
    stream_id    BLOB(16) NOT NULL REFERENCES streams(id),
    name         TEXT NOT NULL,
    active_epoch BLOB(16),
    UNIQUE (stream_id, name),
    UNIQUE (id, stream_id),
    -- Group and epoch are inserted inside one transaction in either order.
    FOREIGN KEY (active_epoch, stream_id)
        REFERENCES group_epochs(id, stream_id) DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE group_epochs (
    id                 BLOB(16) NOT NULL,
    group_id           BLOB(16) NOT NULL,
    stream_id          BLOB(16) NOT NULL,
    start_after_seq    BLOB(8) NOT NULL,
    -- Lazy keyed discovery watermark: every keyed event at or below this
    -- seq has been examined — it either carries a lane row or is resolved.
    scanned_seq        BLOB(8) NOT NULL CHECK(length(scanned_seq)=8),
    -- Keyless source state lives on the epoch row: it is a computed
    -- admission watermark, not a deliverable row.
    keyless_cursor_pos BLOB(8) NOT NULL,
    keyless_ticket     INTEGER NOT NULL,
    next_ready_ticket  INTEGER NOT NULL,
    pending_count      INTEGER NOT NULL CHECK (pending_count >= 0),
    pending_bytes      INTEGER NOT NULL DEFAULT 0 CHECK (pending_bytes >= 0),
    max_pending        INTEGER NOT NULL CHECK (max_pending > 0),
    max_pending_bytes  INTEGER NOT NULL DEFAULT 67108864
        CHECK (max_pending_bytes > 0),
    PRIMARY KEY (id),
    UNIQUE (id, stream_id),
    FOREIGN KEY (group_id, stream_id) REFERENCES groups(id, stream_id)
);
CREATE INDEX epochs_of_stream ON group_epochs(stream_id);
CREATE INDEX group_active_epoch ON groups(stream_id, active_epoch);

CREATE TABLE key_lanes (
    epoch_id        BLOB(16) NOT NULL,
    stream_id       BLOB(16) NOT NULL,
    key_id          INTEGER NOT NULL CHECK (key_id > 0),
    cursor_pos      BLOB(8) NOT NULL,
    normal_seq      BLOB(8),
    head_seq        BLOB(8),
    head_pos        BLOB(8),
    head_origin     INTEGER,
    state           INTEGER NOT NULL CHECK (state BETWEEN 0 AND 4),
    attempts        INTEGER NOT NULL CHECK (attempts >= 0),
    ready_ticket    INTEGER NOT NULL,
    receipt         BLOB(16),
    owner           TEXT,
    connection_id   TEXT,
    deadline_ms     INTEGER,
    lease_first_pos BLOB(8),
    lease_count     INTEGER NOT NULL DEFAULT 0 CHECK (lease_count >= 0),
    lease_acked     INTEGER NOT NULL DEFAULT 0 CHECK (lease_acked >= 0
                                                    AND lease_acked <= lease_count),
    lease_bytes     INTEGER NOT NULL DEFAULT 0 CHECK (lease_bytes >= 0),
    PRIMARY KEY (epoch_id, key_id),
    -- LEASED iff the lease owner triple is set.
    CHECK ((state = 2) = (receipt IS NOT NULL AND owner IS NOT NULL
                          AND connection_id IS NOT NULL)),
    -- LEASED/WAITING iff a deadline is armed (lease or retry wait).
    CHECK ((state IN (2, 4)) = (deadline_ms IS NOT NULL)),
    -- READY/LEASED/WAITING iff a head exists.
    CHECK ((state IN (1, 2, 4)) =
           (head_seq IS NOT NULL AND head_pos IS NOT NULL AND head_origin IS NOT NULL)),
    -- PARKED lanes carry no frontier or head: every original is resolved or parked.
    CHECK (state != 3 OR (normal_seq IS NULL AND head_seq IS NULL AND receipt IS NULL)),
    -- Only LEASED carries an in-flight batch range.
    CHECK ((state = 2) = (lease_first_pos IS NOT NULL AND lease_count > 0)),
    CHECK (state = 2 OR (lease_first_pos IS NULL AND lease_count = 0
                         AND lease_acked = 0 AND lease_bytes = 0)),
    FOREIGN KEY (epoch_id, stream_id) REFERENCES group_epochs(id, stream_id),
    FOREIGN KEY (stream_id, key_id) REFERENCES stream_keys(stream_id, key_id)
);
CREATE INDEX ready_lanes ON key_lanes(epoch_id, ready_ticket, key_id) WHERE state = 1;
CREATE INDEX lane_deadlines ON key_lanes(deadline_ms, epoch_id, key_id) WHERE state IN (2, 4);
CREATE INDEX lane_owners ON key_lanes(connection_id, owner, epoch_id) WHERE state = 2;
CREATE UNIQUE INDEX lane_receipts ON key_lanes(epoch_id, receipt) WHERE state = 2;
CREATE INDEX lane_normal_frontier ON key_lanes(epoch_id, normal_seq)
    WHERE normal_seq IS NOT NULL AND state <> 3;
CREATE INDEX lane_head_expiry ON key_lanes(stream_id, head_seq) WHERE head_seq IS NOT NULL;
-- Per-key sweep used by retention (any state) and lane lookups by key.
CREATE INDEX lanes_by_key ON key_lanes(stream_id, key_id, epoch_id);

CREATE TABLE keyless_deliveries (
    epoch_id      BLOB(16) NOT NULL,
    stream_id     BLOB(16) NOT NULL,
    seq           BLOB(8) NOT NULL,
    key_pos       BLOB(8) NOT NULL,
    origin        INTEGER NOT NULL CHECK (origin IN (0, 1)),
    state         INTEGER NOT NULL CHECK (state IN (1, 2, 4)),
    attempts      INTEGER NOT NULL CHECK (attempts >= 0),
    ready_ticket  INTEGER NOT NULL,
    receipt       BLOB(16),
    owner         TEXT,
    connection_id TEXT,
    deadline_ms   INTEGER,
    lease_bytes   INTEGER NOT NULL DEFAULT 0 CHECK (lease_bytes >= 0),
    PRIMARY KEY (epoch_id, seq),
    CHECK ((state = 2) = (receipt IS NOT NULL AND owner IS NOT NULL
                          AND connection_id IS NOT NULL)),
    CHECK ((state IN (2, 4)) = (deadline_ms IS NOT NULL)),
    FOREIGN KEY (epoch_id, stream_id) REFERENCES group_epochs(id, stream_id),
    FOREIGN KEY (stream_id, seq) REFERENCES events(stream_id, seq)
);
CREATE INDEX keyless_ready ON keyless_deliveries(epoch_id, ready_ticket, seq) WHERE state = 1;
CREATE INDEX keyless_deadlines ON keyless_deliveries(deadline_ms, epoch_id, seq)
    WHERE state IN (2, 4);
CREATE INDEX keyless_owners ON keyless_deliveries(connection_id, owner, epoch_id) WHERE state = 2;
CREATE UNIQUE INDEX keyless_receipts ON keyless_deliveries(epoch_id, receipt) WHERE state = 2;
CREATE INDEX keyless_original_frontier ON keyless_deliveries(epoch_id, seq) WHERE origin = 0;
CREATE INDEX keyless_expiry ON keyless_deliveries(stream_id, seq);

CREATE TABLE replay_intents (
    epoch_id  BLOB(16) NOT NULL,
    stream_id BLOB(16) NOT NULL,
    key_id    INTEGER NOT NULL,
    key_pos   BLOB(8) NOT NULL,
    seq       BLOB(8) NOT NULL,
    PRIMARY KEY (epoch_id, key_id, key_pos),
    UNIQUE (epoch_id, seq),
    FOREIGN KEY (epoch_id, stream_id) REFERENCES group_epochs(id, stream_id),
    FOREIGN KEY (stream_id, seq) REFERENCES events(stream_id, seq)
);
CREATE INDEX replay_expiry ON replay_intents(stream_id, seq);

CREATE TABLE members (
    epoch_id      BLOB(16) NOT NULL,
    stream_id     BLOB(16) NOT NULL,
    group_id      BLOB(16) NOT NULL,
    consumer_id   TEXT NOT NULL,
    connection_id TEXT NOT NULL,
    PRIMARY KEY (epoch_id, consumer_id),
    FOREIGN KEY (epoch_id, stream_id) REFERENCES group_epochs(id, stream_id),
    FOREIGN KEY (group_id, stream_id) REFERENCES groups(id, stream_id)
);
CREATE INDEX members_connection ON members(connection_id);
CREATE INDEX members_stream ON members(stream_id);

CREATE TABLE dls_ranges (
    epoch_id   BLOB(16) NOT NULL,
    stream_id  BLOB(16) NOT NULL,
    key_id     INTEGER NOT NULL CHECK (key_id >= 0),
    first_pos  BLOB(8) NOT NULL,
    last_pos   BLOB(8),
    first_seq  BLOB(8),
    reason     INTEGER NOT NULL CHECK (reason IN (0, 1)),
    attempts   INTEGER NOT NULL CHECK (attempts >= 0),
    PRIMARY KEY (epoch_id, key_id, first_pos),
    CHECK (last_pos IS NULL OR last_pos >= first_pos),
    FOREIGN KEY (epoch_id, stream_id) REFERENCES group_epochs(id, stream_id),
    FOREIGN KEY (stream_id, key_id) REFERENCES stream_keys(stream_id, key_id)
);
CREATE INDEX dls_order ON dls_ranges(epoch_id, first_seq, key_id, first_pos)
    WHERE first_seq IS NOT NULL;
CREATE INDEX dls_by_key ON dls_ranges(stream_id, key_id, epoch_id, first_pos);
CREATE INDEX retired_stream_keys ON stream_keys(stream_id, key_id)
    WHERE key_id > 0 AND last_pos = retained_after_pos;
CREATE INDEX nonempty_lanes_by_key ON key_lanes(stream_id, key_id)
    WHERE state <> 0;
CREATE INDEX replay_by_key ON replay_intents(stream_id, key_id);
"#;

pub const SPEC: Spec = Spec {
    kind: "stream",
    db_file: DB_FILE_NAME,
    lock_file: LOCK_FILE_NAME,
    schema: SCHEMA,
    schema_version: SCHEMA_VERSION,
    synchronous: "NORMAL",
    validate: validate_schema,
    upgrade: upgrade_schema,
};

/// Crash recovery: rebuild the durable-obligation set without touching
/// payloads. Membership rows are runtime state and are wiped; every
/// leased delivery is either returned to READY or parked by
/// `max_deliveries`, then pending counters are reconciled.
pub fn recover(store: &mut Store) -> Result<Vec<Continuation>, BrokerError> {
    let tx = store.conn.transaction().map_err(|e| {
        BrokerError::storage(format!("Recovery transaction failed to start: {e}"))
    })?;
    tx.execute("DELETE FROM members", [])
        .map_err(|e| BrokerError::storage(format!("Recovery failed to clear members: {e}")))?;

    // Reclaim leased keyed lanes in slices until none remain. WAITING rows
    // keep their durable retry deadline across restart: the periodic expiry
    // sweep re-arms them when actually due.
    loop {
        let leased: Vec<(Vec<u8>, i64, i64)> = tx
            .prepare_cached(
                "SELECT epoch_id, key_id, attempts FROM key_lanes
                 WHERE state = 2 LIMIT ?1",
            )
            .and_then(|mut s| {
                s.query_map([RECOVERY_SLICE as i64], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?
                .collect()
            })
            .map_err(|e| BrokerError::storage(format!("Recovery lane scan failed: {e}")))?;
        if leased.is_empty() {
            break;
        }
        for (epoch_id, key_id, attempts) in leased {
            super::recipes::recover_lane_lease(&tx, &epoch_id, key_id, attempts)?;
        }
    }

    // Reclaim leased keyless deliveries; WAITING rows keep their deadline.
    loop {
        let leased: Vec<(Vec<u8>, Vec<u8>, i64)> = tx
            .prepare_cached(
                "SELECT epoch_id, seq, attempts FROM keyless_deliveries
                 WHERE state = 2 LIMIT ?1",
            )
            .and_then(|mut s| {
                s.query_map([RECOVERY_SLICE as i64], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?
                .collect()
            })
            .map_err(|e| {
                BrokerError::storage(format!("Recovery keyless scan failed: {e}"))
            })?;
        if leased.is_empty() {
            break;
        }
        for (epoch_id, seq, attempts) in leased {
            super::recipes::recover_keyless_lease(&tx, &epoch_id, &seq, attempts)?;
        }
    }

    // All leases are gone by construction: reconcile counters wholesale.
    tx.execute("UPDATE group_epochs SET pending_count = 0, pending_bytes = 0", [])
        .map_err(|e| {
            BrokerError::storage(format!("Recovery failed to reconcile counters: {e}"))
        })?;

    tx.commit()
        .map_err(|e| BrokerError::storage(format!("Recovery commit failed: {e}")))?;

    let mut continuations = Vec::new();
    let needs_gc: bool = store
        .conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM streams WHERE deleted = 1)
                OR EXISTS(SELECT 1 FROM group_epochs e
                   WHERE NOT EXISTS(SELECT 1 FROM groups g
                      WHERE g.stream_id = e.stream_id AND g.active_epoch = e.id))",
            [],
            |r| r.get(0),
        )
        .map_err(|e| BrokerError::storage(format!("Recovery GC scan failed: {e}")))?;
    if needs_gc {
        continuations.push(Continuation::Gc);
    }
    let needs_key_prune: bool = store
        .conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM stream_keys
                WHERE key_id > 0 AND last_pos = retained_after_pos)",
            [],
            |r| r.get(0),
        )
        .map_err(|e| {
            BrokerError::storage(format!("Recovery key-prune scan failed: {e}"))
        })?;
    if needs_key_prune {
        continuations.push(Continuation::PruneKeys { after: None });
    }
    Ok(continuations)
}


/// Fail closed when a version-stamped database is missing tables or indexes
/// (partial schema creation, manual tampering).
fn validate_schema(conn: &Connection) -> Result<(), BrokerError> {
    const OBJECTS: &[&str] = &[
        "streams",
        "stream_keys",
        "events",
        "groups",
        "group_epochs",
        "key_lanes",
        "keyless_deliveries",
        "replay_intents",
        "members",
        "dls_ranges",
        "ready_lanes",
        "lane_deadlines",
        "lane_owners",
        "lane_receipts",
        "lane_normal_frontier",
        "lane_head_expiry",
        "lanes_by_key",
        "keyless_ready",
        "keyless_deadlines",
        "keyless_owners",
        "keyless_receipts",
        "keyless_original_frontier",
        "keyless_expiry",
        "replay_expiry",
        "members_connection",
        "members_stream",
        "dls_order",
        "dls_by_key",
        "retired_stream_keys",
        "nonempty_lanes_by_key",
        "replay_by_key",
        "events_key_pos",
        "events_keyed_scan",
    ];
    for name in OBJECTS {
        let exists: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = ?1",
                [name],
                |r| r.get::<_, i64>(0),
            )
            .map(|count| count > 0)
            .map_err(|e| BrokerError::storage(format!("Cannot inspect stream schema: {e}")))?;
        if !exists {
            return Err(BrokerError::storage(format!(
                "Stream database schema is missing '{name}'"
            )));
        }
    }
    let has_scanned: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('group_epochs') WHERE name = 'scanned_seq'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .map(|count| count > 0)
        .map_err(|e| BrokerError::storage(format!("Cannot inspect stream schema: {e}")))?;
    if !has_scanned {
        return Err(BrokerError::storage(
            "Stream database schema is missing 'group_epochs.scanned_seq'",
        ));
    }
    Ok(())
}

/// One-way V2 → V3 migration: keyed lane discovery replaces eager epoch
/// initialization. Only a well-formed V2 database is migrated — anything
/// else fails closed. Fully initialized V2 epochs are covered up to the
/// stream tail, so their empty lanes carry no information and are dropped;
/// unfinished epochs keep every lane fence and rescan lazily from their
/// start boundary.
fn upgrade_schema(conn: &Connection, from_version: i64) -> Result<(), BrokerError> {
    if from_version != 2 {
        return Err(BrokerError::storage(format!(
            "Unsupported stream schema version {from_version} (expected 2 or 3)"
        )));
    }
    // Validate the V2 objects the migration reads before touching anything.
    for object in ["group_epochs", "streams", "key_lanes"] {
        let exists: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = ?1",
                [object],
                |r| r.get::<_, i64>(0),
            )
            .map(|count| count > 0)
            .map_err(|e| BrokerError::storage(format!("Cannot inspect stream schema: {e}")))?;
        if !exists {
            return Err(BrokerError::storage(format!(
                "Cannot upgrade stream database: missing '{object}'"
            )));
        }
    }
    for column in ["initialized", "init_key_cursor", "init_key_target"] {
        let exists: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('group_epochs') WHERE name = ?1",
                [column],
                |r| r.get::<_, i64>(0),
            )
            .map(|count| count > 0)
            .map_err(|e| BrokerError::storage(format!("Cannot inspect stream schema: {e}")))?;
        if !exists {
            return Err(BrokerError::storage(format!(
                "Cannot upgrade stream database: group_epochs.{column} missing"
            )));
        }
    }
    let tx = conn.unchecked_transaction().map_err(|e| {
        BrokerError::storage(format!("Stream schema upgrade failed to start: {e}"))
    })?;
    tx.execute_batch(
        "ALTER TABLE group_epochs ADD COLUMN scanned_seq BLOB(8) NOT NULL
             DEFAULT X'0000000000000000' CHECK(length(scanned_seq)=8);
         UPDATE group_epochs SET scanned_seq=CASE WHEN initialized=1
             THEN (SELECT last_seq FROM streams WHERE id=group_epochs.stream_id)
             ELSE start_after_seq END;
         DELETE FROM key_lanes WHERE state=0 AND epoch_id IN
             (SELECT id FROM group_epochs WHERE initialized=1);
         ALTER TABLE group_epochs DROP COLUMN initialized;
         ALTER TABLE group_epochs DROP COLUMN init_key_cursor;
         ALTER TABLE group_epochs DROP COLUMN init_key_target;
         DROP INDEX events_by_key_seq;
         CREATE INDEX events_keyed_scan ON events(stream_id, seq, key_id, key_pos)
             WHERE key_id<>0;
         UPDATE schema_meta SET schema_version=3;",
    )
    .map_err(|e| BrokerError::storage(format!("Stream schema upgrade failed: {e}")))?;
    // Validate inside the transaction so a broken migration never commits.
    validate_schema(&tx)?;
    tx.commit()
        .map_err(|e| BrokerError::storage(format!("Stream schema upgrade commit failed: {e}")))?;
    Ok(())
}
