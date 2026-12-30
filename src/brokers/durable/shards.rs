//! Splits a broker over independent databases, because SQLite allows one
//! writer per file. Each resource lives in one shard, chosen by its name.

use std::path::{Path, PathBuf};

use crate::brokers::durable::storage::reject_unknown_entries;
use crate::brokers::BrokerError;

/// Changing `SHARDS` or `shard_of` moves resources to other files, so it
/// requires a new schema version.
pub const SHARDS: usize = 4;

/// FNV-1a: stable across builds, and numbered names spread evenly.
pub fn shard_of(name: &str) -> usize {
    let hash = name.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    (hash % SHARDS as u64) as usize
}

pub fn shard_dirs(root: &Path, kind: &str) -> Result<Vec<PathBuf>, BrokerError> {
    let names: Vec<String> = (0..SHARDS).map(|shard| format!("shard-{shard}")).collect();
    reject_unknown_entries(root, kind, |entry| names.iter().any(|name| name == entry))?;
    Ok(names.iter().map(|name| root.join(name)).collect())
}
