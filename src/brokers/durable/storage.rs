//! Shared SQLite store: lifecycle, schema, process ownership.
//!
//! One database file (WAL) inside a directory holds every resource of the
//! domain (or of one of its shards), so a commit is the only unit of
//! durability. `Spec` carries the per-domain constants — file names, schema,
//! version stamp, validation — and the `synchronous` mode that defines the
//! commit's crash contract.
//!
//! Startup fails closed: an unrecognized directory layout, an incompatible
//! schema, an unsafe symlink, or another live process holding the lock are
//! all startup errors. Nothing is ever recreated over existing bytes.

use std::fs::{self, File, OpenOptions};
use std::path::Path;

use rusqlite::{Connection, OpenFlags};

use crate::brokers::BrokerError;

const WAL_CHECKPOINT_BYTES: u32 = 16 << 20;

/// Per-domain constants describing one durable store.
#[derive(Clone, Copy)]
pub struct Spec {
    /// Broker kind used in error messages and the writer thread name
    /// ("queue", "stream").
    pub kind: &'static str,
    pub db_file: &'static str,
    pub lock_file: &'static str,
    pub schema: &'static str,
    /// Stamped in `schema_meta` (which the domain schema must create) and
    /// checked on every open: a different version refuses to start.
    pub schema_version: i64,
    /// `synchronous` pragma: "NORMAL" promises crash-consistency of the
    /// database file, not survival of a power loss; "FULL" fsyncs every
    /// commit batch.
    pub synchronous: &'static str,
    /// Applies to new databases only. Large pages suit large rows; with small
    /// rows every commit would rewrite more bytes than it changes.
    pub page_bytes: u32,
    pub writer_cache_bytes: u32,
    /// Allow `Store::open_reader` next to the writer connection. Without it
    /// the writer locks the file exclusively and keeps the wal-index in heap.
    pub concurrent_reader: bool,
    /// Fail closed when an existing database misses required tables or
    /// indexes (partial schema creation, manual tampering).
    pub validate: fn(&Connection) -> Result<(), BrokerError>,
}

/// Owns the SQLite connection and the process lock file.
///
/// The connection lives on the dedicated writer thread: `Store` is `Send`
/// but must never be touched from async code.
pub struct Store {
    pub(crate) conn: Connection,
    _lock_file: File,
}

impl Store {
    /// Open (or create) the shared database under `root`, acquire the
    /// ownership lock and validate/create the schema. Domain recovery runs
    /// separately on the returned store.
    pub fn open(root: &Path, spec: Spec) -> Result<Self, BrokerError> {
        check_layout(root, spec)?;
        fs::create_dir_all(root).map_err(|e| {
            BrokerError::storage(format!(
                "Cannot create {} persistence dir: {e}",
                spec.kind
            ))
        })?;

        let db_path = root.join(spec.db_file);
        reject_symlink(&db_path, spec)?;
        let lock_path = root.join(spec.lock_file);
        reject_symlink(&lock_path, spec)?;

        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|e| {
                BrokerError::storage(format!("Cannot open {} lock file: {e}", spec.kind))
            })?;
        lock_file.try_lock().map_err(|_| {
            BrokerError::storage(format!(
                "Another process holds the {} storage lock at {}",
                spec.kind,
                lock_path.display()
            ))
        })?;

        let mut conn = Connection::open(&db_path).map_err(|e| {
            BrokerError::storage(format!("Cannot open {} database: {e}", spec.kind))
        })?;
        // The process lock above is the only access gate, so the lock mode is
        // a performance choice. mmap is off: the stress suite measured it
        // consistently faster than the previous 256MB mapping.
        let locking_mode = if spec.concurrent_reader { "NORMAL" } else { "EXCLUSIVE" };
        conn.execute_batch(&format!(
            "PRAGMA locking_mode = {locking_mode};
             PRAGMA page_size = {};
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = {};
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA cache_size = -{};
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = 0;
             PRAGMA wal_autocheckpoint = {};",
            spec.page_bytes,
            spec.synchronous,
            spec.writer_cache_bytes / 1024,
            WAL_CHECKPOINT_BYTES / spec.page_bytes
        ))
        .map_err(|e| {
            BrokerError::storage(format!("Cannot configure {} database: {e}", spec.kind))
        })?;
        // Recipes use dozens of distinct statements through `prepare_cached`;
        // the default cache of 16 would thrash on any mixed workload.
        conn.set_prepared_statement_cache_capacity(256);

        if has_tables(&conn, spec)? {
            check_schema_version(&conn, spec)?;
            (spec.validate)(&conn)?;
        } else {
            create_schema(&mut conn, spec).map_err(|e| {
                BrokerError::storage(format!("Cannot create {} schema: {e}", spec.kind))
            })?;
        }
        // Long-lived connection: let SQLite refresh planner statistics when
        // needed (bounded analysis); a no-op on fresh databases.
        conn.execute_batch("PRAGMA optimize=0x10002;").map_err(|e| {
            BrokerError::storage(format!("Cannot optimize {} database: {e}", spec.kind))
        })?;

        Ok(Store {
            conn,
            _lock_file: lock_file,
        })
    }

    /// Read-only connection for queries that must not wait for the writer.
    pub fn open_reader(root: &Path, spec: Spec) -> Result<Connection, BrokerError> {
        debug_assert!(spec.concurrent_reader);
        Connection::open_with_flags(
            root.join(spec.db_file),
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .and_then(|conn| {
            conn.execute_batch("PRAGMA busy_timeout = 5000; PRAGMA cache_size = -8000;")?;
            Ok(conn)
        })
        .map_err(|e| BrokerError::storage(format!("Cannot open {} reader: {e}", spec.kind)))
    }

    /// Passive checkpoint, run by the worker when idle or on shutdown.
    pub fn checkpoint(&self, truncate: bool) -> Result<(), BrokerError> {
        let sql = if truncate {
            "PRAGMA wal_checkpoint(TRUNCATE)"
        } else {
            "PRAGMA wal_checkpoint(PASSIVE)"
        };
        self.conn
            .query_row(sql, [], |r| r.get::<_, i64>(0))
            .map_err(|e| BrokerError::storage(format!("WAL checkpoint failed: {e}")))?;
        Ok(())
    }
}

/// Whitelisted files of the SQLite layout. Anything else in the root is a
/// legacy layout or foreign data and must stop startup instead of being
/// silently overwritten.
fn check_layout(root: &Path, spec: Spec) -> Result<(), BrokerError> {
    reject_unknown_entries(root, spec.kind, |name| {
        name == spec.lock_file
            || name
                .strip_prefix(spec.db_file)
                .is_some_and(|suffix| ["", "-wal", "-shm", "-journal"].contains(&suffix))
    })
}

pub(super) fn reject_unknown_entries(
    dir: &Path,
    kind: &str,
    is_known: impl Fn(&str) -> bool,
) -> Result<(), BrokerError> {
    if !dir.exists() {
        return Ok(());
    }
    if !dir.is_dir() {
        return Err(BrokerError::storage(format!(
            "{kind} persistence path {} is not a directory",
            dir.display()
        )));
    }
    for entry in fs::read_dir(dir).map_err(|e| {
        BrokerError::storage(format!("Cannot inspect {kind} persistence dir: {e}"))
    })? {
        let entry =
            entry.map_err(|e| BrokerError::storage(format!("Cannot list {kind} dir: {e}")))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !is_known(&name) {
            return Err(BrokerError::storage(format!(
                "Unrecognized entry '{name}' in {kind} persistence dir {} — \
                 refusing to start over a legacy or foreign layout",
                dir.display()
            )));
        }
    }
    Ok(())
}

fn reject_symlink(path: &Path, spec: Spec) -> Result<(), BrokerError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(BrokerError::storage(format!(
            "{} storage file {} is a symlink; refusing to use it",
            spec.kind,
            path.display()
        ))),
        Ok(_) | Err(_) => Ok(()),
    }
}

fn create_schema(conn: &mut Connection, spec: Spec) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(spec.schema)?;
    tx.execute(
        "INSERT INTO schema_meta(schema_version) VALUES (?1)",
        [spec.schema_version],
    )?;
    tx.commit()
}

fn check_schema_version(conn: &Connection, spec: Spec) -> Result<(), BrokerError> {
    let version: i64 = conn
        .query_row("SELECT schema_version FROM schema_meta", [], |r| r.get(0))
        .map_err(|e| {
            BrokerError::storage(format!("Cannot read {} schema version: {e}", spec.kind))
        })?;
    if version != spec.schema_version {
        return Err(BrokerError::storage(format!(
            "Unsupported {} schema version {version} (expected {})",
            spec.kind, spec.schema_version
        )));
    }
    Ok(())
}

fn has_tables(conn: &Connection, spec: Spec) -> Result<bool, BrokerError> {
    conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        [],
        |r| r.get::<_, i64>(0),
    )
    .map(|count| count > 0)
    .map_err(|e| BrokerError::storage(format!("Cannot inspect {} schema: {e}", spec.kind)))
}
