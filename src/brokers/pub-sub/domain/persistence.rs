//! redb persistence for retained messages: path -> [expiry u64 LE][payload].
//! Point writes only — each save covers the keys touched since the last one,
//! never a full dump.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use super::radix_tree::Node;
use super::retained::RetainedMessage;

const RETAINED: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("retained");
const NO_EXPIRY: u64 = 0;

type Update = (String, Option<(Bytes, Option<u64>)>);

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Writes retained values to disk. Dirty keys are taken only while holding
/// `db`, so a save waiting for its turn never hides keys from another one.
pub(crate) struct RetainedStore {
    path: String,
    tree: Arc<RwLock<Node>>,
    dirty: Mutex<HashSet<String>>,
    /// Opened by the first save and reopened after a failed one: a locked or
    /// corrupt file is retried instead of silently dropping writes.
    db: Mutex<Option<Database>>,
}

impl RetainedStore {
    pub(crate) fn new(path: String, tree: Arc<RwLock<Node>>) -> Self {
        Self {
            path,
            tree,
            dirty: Mutex::default(),
            db: Mutex::new(None),
        }
    }

    pub(crate) fn mark_dirty(&self, topics: impl IntoIterator<Item = String>) {
        self.dirty.lock().extend(topics);
    }

    pub(crate) fn is_dirty(&self) -> bool {
        !self.dirty.lock().is_empty()
    }

    /// Commits fsync synchronously: call it from a blocking thread.
    pub(crate) fn save(&self) {
        self.save_dirty(&mut self.db.lock());
    }

    /// Save what is left, after any save in progress, and release the file.
    pub(crate) fn close(&self) {
        let mut db = self.db.lock();
        self.save_dirty(&mut db);
        *db = None;
    }

    fn save_dirty(&self, db: &mut Option<Database>) {
        let topics = std::mem::take(&mut *self.dirty.lock());
        if topics.is_empty() {
            return;
        }
        let open = db.take().map_or_else(|| init_db(&self.path), Ok);
        let saved = open.and_then(|open| {
            flush(&open, &self.current_values(&topics))?;
            Ok(open)
        });
        match saved {
            Ok(open) => *db = Some(open),
            Err(e) => {
                tracing::error!("Failed to save retained messages: {}", e);
                self.mark_dirty(topics);
            }
        }
    }

    /// `None` means cleared or expired and becomes a delete in the store.
    fn current_values(&self, topics: &HashSet<String>) -> Vec<Update> {
        let root = self.tree.read();
        let value = |topic: &String| {
            let parts: Vec<&str> = topic.split('/').collect();
            (topic.clone(), root.get_retained(&parts))
        };
        topics.iter().map(value).collect()
    }
}

pub(crate) fn init_db(path: &str) -> Result<Database> {
    if let Some(parent) = std::path::Path::new(path).parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let db = Database::create(path)?;
    let tx = db.begin_write()?;
    {
        let _ = tx.open_table(RETAINED)?;
    }
    tx.commit()?;
    Ok(db)
}

pub(crate) fn load_all(db: &Database) -> Result<Vec<(String, RetainedMessage)>> {
    let tx = db.begin_read()?;
    let table = tx.open_table(RETAINED)?;
    let mut results = Vec::new();
    for entry in table.iter()? {
        let (path, value) = entry?;
        let (expires_at_unix, data) = decode(value.value())?;
        let msg = RetainedMessage::from_persisted(Bytes::copy_from_slice(data), expires_at_unix);
        if !msg.is_expired() {
            results.push((path.value().to_string(), msg));
        }
    }
    Ok(results)
}

fn flush(db: &Database, updates: &[Update]) -> Result<()> {
    let tx = db.begin_write()?;
    {
        let mut table = tx.open_table(RETAINED)?;
        for (path, value) in updates {
            match value {
                Some((data, expires_at)) => {
                    table.insert(path.as_str(), encode(data, *expires_at).as_slice())?;
                }
                None => {
                    table.remove(path.as_str())?;
                }
            }
        }
    }
    tx.commit()?;
    Ok(())
}

fn encode(data: &[u8], expires_at_unix: Option<u64>) -> Vec<u8> {
    let mut buf = Vec::with_capacity(8 + data.len());
    buf.extend_from_slice(&expires_at_unix.unwrap_or(NO_EXPIRY).to_le_bytes());
    buf.extend_from_slice(data);
    buf
}

fn decode(raw: &[u8]) -> Result<(Option<u64>, &[u8])> {
    let (head, data) = raw
        .split_first_chunk::<8>()
        .ok_or("malformed retained entry: shorter than expiry header")?;
    let exp = u64::from_le_bytes(*head);
    Ok((if exp == NO_EXPIRY { None } else { Some(exp) }, data))
}
