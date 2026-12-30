use bytes::Bytes;
use nexo::brokers::stream::options::{RetentionOptions, StreamCreateOptions};
use nexo::brokers::stream::{
    BatchDisposition, BatchUpdate, ConsumerIdentity, FetchLimits, Message, PubItem,
};
use nexo::brokers::durable::{shard_of, SHARDS};
use nexo::brokers::{BrokerErrorKind, ProvisionOutcome};
use nexo::config::Config;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use nexo::brokers::stream::manager::JoinGroupResult;
use nexo::brokers::stream::StreamManager;
use std::sync::Arc;

fn get_test_config(path: Option<&str>) -> nexo::brokers::stream::config::SystemStreamConfig {
    let mut config = Config::global().stream.clone();
    if let Some(p) = path {
        config.persistence_path = p.to_string();
    }
    config
}

async fn build_manager(
    config: nexo::brokers::stream::config::SystemStreamConfig,
) -> Arc<StreamManager> {
    Arc::new(
        StreamManager::new(Arc::new(config))
            .await
            .expect("stream manager must open"),
    )
}

/// A joined consumer: the connection id is the transport session, the
/// consumer id and epoch come back from JOIN.
struct Session {
    connection_id: String,
    consumer_id: String,
    epoch: [u8; 16],
    ack_floor: u64,
}

impl Session {
    fn identity(&self) -> ConsumerIdentity {
        ConsumerIdentity {
            connection_id: self.connection_id.clone(),
            consumer_id: self.consumer_id.clone(),
            epoch: self.epoch,
        }
    }
}

async fn join_session(manager: &StreamManager, group: &str, name: &str, client: &str) -> Session {
    let JoinGroupResult {
        ack_floor,
        consumer_id,
        epoch,
    } = manager.join_group(name, group, client).await.unwrap();
    Session {
        connection_id: client.to_string(),
        consumer_id,
        epoch,
        ack_floor,
    }
}

#[derive(Clone)]
struct Delivery {
    receipt: [u8; 16],
    message: Message,
}

fn test_limits(limit: usize) -> FetchLimits {
    FetchLimits {
        max_messages: limit,
        max_key_messages: 1,
        max_key_batches: limit,
        max_bytes: 10 * 1024 * 1024,
    }
}

async fn fetch_deliveries(
    manager: &StreamManager,
    group: &str,
    name: &str,
    consumer: &Session,
    limit: usize,
    wait_ms: u64,
) -> Vec<Delivery> {
    manager
        .fetch(
            name,
            group,
            &consumer.identity(),
            test_limits(limit),
            wait_ms,
        )
        .await
        .unwrap()
        .batches
        .into_iter()
        .flat_map(|batch| {
            batch
                .messages
                .into_iter()
                .map(|message| Delivery {
                    receipt: batch.receipt,
                    message,
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

async fn fetch_messages(
    manager: &StreamManager,
    group: &str,
    name: &str,
    consumer: &Session,
    limit: usize,
    wait_ms: u64,
) -> Vec<Message> {
    fetch_deliveries(manager, group, name, consumer, limit, wait_ms)
        .await
        .into_iter()
        .map(|d| d.message)
        .collect()
}

/// A completed singleton update consumes the lease fence carried by the
/// delivery.
async fn ack_delivery(
    manager: &StreamManager,
    group: &str,
    name: &str,
    consumer: &Session,
    delivery: &Delivery,
) {
    manager
        .update_batch(
            name,
            group,
            &consumer.identity(),
            BatchUpdate {
                receipt: delivery.receipt,
                completed: 1,
                disposition: BatchDisposition::Checkpoint,
            },
        )
        .await
        .unwrap();
}

fn item(key: Bytes, payload: Bytes) -> PubItem {
    PubItem { key, payload }
}

fn shard_database(dir: &tempfile::TempDir, shard: usize) -> PathBuf {
    dir.path().join(format!("shard-{shard}")).join("streams.sqlite3")
}

/// The database holding `stream`.
fn database(dir: &tempfile::TempDir, stream: &str) -> rusqlite::Connection {
    rusqlite::Connection::open(shard_database(dir, shard_of(stream))).unwrap()
}

/// Streams that are the first of their shard, so their database ids are equal.
fn one_stream_per_shard() -> Vec<String> {
    let mut names = vec![String::new(); SHARDS];
    for name in (0..100).map(|i| format!("orders-{i}")) {
        let shard = shard_of(&name);
        names[shard] = name;
    }
    names
}

use nexo::brokers::stream::options::SeekTarget;

mod delivery;
mod dls;
mod long_poll;
mod membership;
mod ordering;
mod persistence;
mod provisioning;
mod publishing;
mod retention;
mod seek;
mod shutdown;
