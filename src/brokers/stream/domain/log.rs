//! Read side of a stream's event log.
//!
//! The writer thread is the only one appending: it publishes a block here
//! after its commit. Readers find recent blocks in a cache shared by every
//! stream and group, and older ones through a read-only SQLite connection
//! that never waits for the writer.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use rusqlite::Connection;
use tokio::sync::{Mutex, watch};

use crate::brokers::BrokerError;
use crate::brokers::durable::{CmdError, R};
use crate::brokers::stream::domain::block::Block;
use crate::brokers::stream::domain::storage;

/// Recent blocks of all streams, evicted oldest-inserted first.
pub struct BlockCache {
    capacity_bytes: usize,
    logs: AtomicU64,
    inner: RwLock<CachedBlocks>,
}

#[derive(Default)]
struct CachedBlocks {
    /// By log and first event.
    blocks: BTreeMap<(u64, u64), Arc<Block>>,
    insertion_order: VecDeque<(u64, u64)>,
    bytes: usize,
}

impl BlockCache {
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            capacity_bytes,
            logs: AtomicU64::new(0),
            inner: RwLock::default(),
        }
    }

    /// Stream ids are unique within a shard only, so logs get their own.
    fn new_log_id(&self) -> u64 {
        self.logs.fetch_add(1, Ordering::Relaxed)
    }

    fn get(&self, log: u64, seq: u64) -> Option<Arc<Block>> {
        let inner = self.inner.read();
        let (_, block) = inner.blocks.range((log, 0)..=(log, seq)).next_back()?;
        block.contains(seq).then(|| Arc::clone(block))
    }

    fn insert(&self, log: u64, block: Arc<Block>) {
        let mut inner = self.inner.write();
        let key = (log, block.first_seq);
        let bytes = block.memory_bytes();
        if inner.blocks.insert(key, block).is_some() {
            return;
        }
        inner.bytes += bytes;
        inner.insertion_order.push_back(key);
        while inner.bytes > self.capacity_bytes {
            let Some(oldest) = inner.insertion_order.pop_front() else {
                break;
            };
            if let Some(evicted) = inner.blocks.remove(&oldest) {
                inner.bytes -= evicted.memory_bytes();
            }
        }
    }
}

/// The read-only connection of a shard. Jobs run one at a time on the blocking pool.
#[derive(Clone)]
pub struct Reader(Arc<Mutex<Connection>>);

impl Reader {
    pub fn new(conn: Connection) -> Self {
        Self(Arc::new(Mutex::new(conn)))
    }

    pub async fn run<T: Send + 'static>(
        &self,
        job: impl FnOnce(&Connection) -> R<T> + Send + 'static,
    ) -> Result<T, BrokerError> {
        let conn = Arc::clone(&self.0).lock_owned().await;
        tokio::task::spawn_blocking(move || job(&conn))
            .await
            .map_err(|e| BrokerError::storage(format!("Stream read failed: {e}")))?
            .map_err(CmdError::into_error)
    }

    /// For the writer thread, which is outside the async runtime.
    pub fn run_blocking<T>(&self, job: impl FnOnce(&Connection) -> T) -> T {
        job(&self.0.blocking_lock())
    }
}

/// Read from disk at once when following the log.
const READ_AHEAD_BYTES: usize = 1 << 20;

pub struct Log {
    pub stream_id: i64,
    /// Last event visible to readers: always committed.
    last_seq: AtomicU64,
    /// Events up to here are expired, even while their block still exists.
    retained_after: AtomicU64,
    logical_bytes: AtomicU64,
    published: watch::Sender<()>,
    cache: Arc<BlockCache>,
    cache_id: u64,
    pub reader: Reader,
}

/// Where a log stands.
#[derive(Debug, Clone, Copy, Default)]
pub struct LogPosition {
    pub last_seq: u64,
    pub retained_after: u64,
    pub logical_bytes: u64,
}

impl Log {
    pub fn new(stream_id: i64, at: LogPosition, cache: Arc<BlockCache>, reader: Reader) -> Self {
        Self {
            stream_id,
            last_seq: at.last_seq.into(),
            retained_after: at.retained_after.into(),
            logical_bytes: at.logical_bytes.into(),
            published: watch::channel(()).0,
            cache_id: cache.new_log_id(),
            cache,
            reader,
        }
    }

    pub fn last_seq(&self) -> u64 {
        self.last_seq.load(Ordering::Acquire)
    }

    pub fn retained_after(&self) -> u64 {
        self.retained_after.load(Ordering::Acquire)
    }

    pub fn position(&self) -> LogPosition {
        LogPosition {
            last_seq: self.last_seq(),
            retained_after: self.retained_after(),
            logical_bytes: self.logical_bytes.load(Ordering::Relaxed),
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<()> {
        self.published.subscribe()
    }

    /// Wake waiting fetches so they look at the stream again.
    pub fn notify(&self) {
        self.published.send_replace(());
    }

    /// Writer thread, after commit.
    pub fn publish(&self, blocks: Vec<Arc<Block>>, logical_bytes: u64) {
        let Some(last) = blocks.last().map(|block| block.last_seq()) else {
            return;
        };
        for block in blocks {
            self.cache.insert(self.cache_id, block);
        }
        self.logical_bytes
            .fetch_add(logical_bytes, Ordering::Relaxed);
        self.last_seq.store(last, Ordering::Release);
        self.notify();
    }

    /// Writer thread, after commit.
    pub fn expire(&self, retained_after: u64, logical_bytes: u64) {
        self.logical_bytes
            .fetch_sub(logical_bytes, Ordering::Relaxed);
        self.retained_after.store(retained_after, Ordering::Release);
    }

    pub fn cached(&self, seq: u64) -> Option<Arc<Block>> {
        self.cache.get(self.cache_id, seq)
    }

    /// The block holding `seq`, or `None` when that event is not retained.
    pub async fn block(self: &Arc<Self>, seq: u64) -> Result<Option<Arc<Block>>, BrokerError> {
        self.read(seq, 0).await
    }

    /// Like `block`, for a caller that wants the following ones next.
    pub async fn block_ahead(
        self: &Arc<Self>,
        seq: u64,
    ) -> Result<Option<Arc<Block>>, BrokerError> {
        self.read(seq, READ_AHEAD_BYTES).await
    }

    async fn read(
        self: &Arc<Self>,
        seq: u64,
        read_ahead: usize,
    ) -> Result<Option<Arc<Block>>, BrokerError> {
        if seq <= self.retained_after() || seq > self.last_seq() {
            return Ok(None);
        }
        if let Some(block) = self.cached(seq) {
            return Ok(Some(block));
        }
        let log = Arc::clone(self);
        self.reader
            .run(move |conn| log.load(conn, seq, read_ahead))
            .await
    }

    fn load(&self, conn: &Connection, seq: u64, read_ahead: usize) -> R<Option<Arc<Block>>> {
        // Another reader may have loaded it while this one was queueing.
        if let Some(block) = self.cached(seq) {
            return Ok(Some(block));
        }
        let blocks = storage::read_blocks(conn, self.stream_id, seq, read_ahead)?;
        let wanted = blocks.first().filter(|block| block.contains(seq)).cloned();
        for block in blocks {
            self.cache.insert(self.cache_id, block);
        }
        if wanted.is_none() && seq > self.retained_after() {
            return Err(CmdError::Fatal(BrokerError::storage(format!(
                "Corrupt storage: stream event {seq} is missing"
            ))));
        }
        Ok(wanted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::brokers::stream::domain::block::tests::block;

    #[test]
    fn cache_finds_blocks_by_log_and_evicts_the_oldest() {
        let one = Arc::new(block(1, &[("a", "x"), ("a", "y")]));
        let cache = BlockCache::new(one.memory_bytes() * 2);
        cache.insert(1, Arc::clone(&one));
        cache.insert(2, Arc::new(block(1, &[("b", "x"), ("b", "y")])));
        assert_eq!(cache.get(1, 2).unwrap().first_seq, 1);
        assert_eq!(cache.get(2, 1).unwrap().key(one.event(1)), "b");
        assert!(cache.get(1, 3).is_none());

        cache.insert(1, Arc::new(block(3, &[("a", "x"), ("a", "y")])));
        assert!(cache.get(1, 1).is_none(), "oldest block evicted");
        assert!(cache.get(2, 1).is_some() && cache.get(1, 4).is_some());

        cache.insert(1, Arc::new(block(3, &[("a", "x"), ("a", "y")])));
        assert!(
            cache.get(2, 1).is_some(),
            "reinserting must not grow the cache"
        );
    }
}
