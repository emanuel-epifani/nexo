//! Shared SQLite store: lifecycle, schema, process ownership.
//!
//! One database file (WAL) inside the persistence root holds every resource
//! of the domain, so a commit is the only unit of durability. `Spec` carries
//! the per-domain constants — file names, schema, optional version stamp,
//! validation — and the `synchronous` mode that defines the commit's crash
//! contract.
//!
//! Startup fails closed: an unrecognized directory layout, an incompatible
//! schema, an unsafe symlink, or another live process holding the lock are
//! all startup errors. Nothing is ever recreated over existing bytes.

use std::fs::{self, File, OpenOptions};
use std::path::Path;

use rusqlite::Connection;

use crate::brokers::BrokerError;

/// Per-domain constants describing one durable store.
#[derive(Clone, Copy)]
pub struct Spec {
    /// Broker kind used in error messages and the writer thread name
    /// ("queue", "stream").
    pub kind: &'static str,
    pub db_file: &'static str,
    pub lock_file: &'static str,
    pub schema: &'static str,
    /// When `Some`, the version is stamped in `schema_meta` (which the
    /// domain schema must create) and checked on every open; when `None`,
    /// the domain validates its structure directly.
    pub schema_version: Option<i64>,
    /// `synchronous` pragma: "NORMAL" promises crash-consistency of the
    /// database file, not survival of a power loss; "FULL" fsyncs every
    /// commit batch.
    pub synchronous: &'static str,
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

        let conn = Connection::open(&db_path).map_err(|e| {
            BrokerError::storage(format!("Cannot open {} database: {e}", spec.kind))
        })?;
        // EXCLUSIVE locking is safe (the process lock above is the only
        // access gate) and, in WAL mode, keeps the wal-index in heap instead
        // of a shared-memory file. mmap is off: the stress suite measured it
        // consistently faster than the previous 256MB mapping.
        conn.execute_batch(&format!(
            "PRAGMA locking_mode = EXCLUSIVE;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = {};
             PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA cache_size = -64000;
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = 0;
             PRAGMA wal_autocheckpoint = 4000;",
            spec.synchronous
        ))
        .map_err(|e| {
            BrokerError::storage(format!("Cannot configure {} database: {e}", spec.kind))
        })?;
        // Recipes use dozens of distinct statements through `prepare_cached`;
        // the default cache of 16 would thrash on any mixed workload.
        conn.set_prepared_statement_cache_capacity(256);

        let fresh = if spec.schema_version.is_some() {
            !table_exists(&conn, spec)?
        } else {
            !has_tables(&conn, spec)?
        };
        if fresh {
            conn.execute_batch(spec.schema).map_err(|e| {
                BrokerError::storage(format!("Cannot create {} schema: {e}", spec.kind))
            })?;
            if let Some(schema_version) = spec.schema_version {
                conn.execute(
                    "INSERT INTO schema_meta(schema_version) VALUES (?1)",
                    [schema_version],
                )
                .map_err(|e| BrokerError::storage(format!("Cannot stamp schema version: {e}")))?;
            }
        } else {
            if let Some(expected) = spec.schema_version {
                let version: i64 = conn
                    .query_row(
                        "SELECT schema_version FROM schema_meta LIMIT 1",
                        [],
                        |r| r.get(0),
                    )
                    .map_err(|e| {
                        BrokerError::storage(format!(
                            "Cannot read {} schema version: {e}",
                            spec.kind
                        ))
                    })?;
                if version != expected {
                    return Err(BrokerError::storage(format!(
                        "Unsupported {} schema version {version} (expected {expected})",
                        spec.kind
                    )));
                }
            }
            (spec.validate)(&conn)?;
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
    if !root.exists() {
        return Ok(());
    }
    if !root.is_dir() {
        return Err(BrokerError::storage(format!(
            "{} persistence path {} is not a directory",
            spec.kind,
            root.display()
        )));
    }
    for entry in fs::read_dir(root).map_err(|e| {
        BrokerError::storage(format!("Cannot inspect {} persistence dir: {e}", spec.kind))
    })? {
        let entry = entry
            .map_err(|e| BrokerError::storage(format!("Cannot list {} dir: {e}", spec.kind)))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let known = name == spec.db_file
            || name == spec.lock_file
            || name == format!("{}-wal", spec.db_file)
            || name == format!("{}-shm", spec.db_file)
            || name == format!("{}-journal", spec.db_file);
        if !known {
            return Err(BrokerError::storage(format!(
                "Unrecognized entry '{}' in {} persistence dir {} — \
                 refusing to start over a legacy or foreign layout",
                name,
                spec.kind,
                root.display()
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

fn table_exists(conn: &Connection, spec: Spec) -> Result<bool, BrokerError> {
    conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'schema_meta'",
        [],
        |r| r.get::<_, i64>(0),
    )
    .map(|count| count > 0)
    .map_err(|e| BrokerError::storage(format!("Cannot inspect {} schema: {e}", spec.kind)))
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
