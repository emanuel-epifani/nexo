//! redb persistence for retained messages: path -> [expiry u64 LE][payload].
//! Point writes only — the flush task passes the dirty keys, never a full dump.

use bytes::Bytes;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

use super::retained::RetainedMessage;

const RETAINED: TableDefinition<'_, &str, &[u8]> = TableDefinition::new("retained");
const NO_EXPIRY: u64 = 0;

pub(crate) type FlushUpdate = (String, Option<(Bytes, Option<u64>)>);

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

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

pub(crate) fn flush(db: &Database, updates: &[FlushUpdate]) -> Result<()> {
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
