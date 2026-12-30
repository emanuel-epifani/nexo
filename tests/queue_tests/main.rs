use bytes::Bytes;
use nexo::brokers::queue::options::QueueCreateOptions;
use nexo::brokers::queue::{DlqMessage, Message, QueueManager};
use nexo::brokers::durable::{shard_of, SHARDS};
use nexo::brokers::{BrokerErrorKind, ProvisionOutcome};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;
use uuid::Uuid;

#[path = "../common/mod.rs"]
mod common;
use common::{open_queue_manager, setup_queue_manager};

const SHORT_LEASE_MS: u64 = 50;

/// The next message, waiting for a lease to expire when none is ready.
async fn next_delivery(manager: &QueueManager, queue: &str) -> Message {
    let batch = manager
        .consume_batch(queue.to_string(), Some(1), Some(10_000))
        .await
        .unwrap();
    batch.into_iter().next().expect("no delivery in 10 s")
}

/// Lease a new message for `SHORT_LEASE_MS`, on a queue of its own.
async fn short_lease(manager: &QueueManager) -> (String, Message) {
    short_lease_on(manager, format!("short_lease_{}", Uuid::new_v4())).await
}

async fn short_lease_on(manager: &QueueManager, queue: String) -> (String, Message) {
    let config = QueueCreateOptions {
        visibility_timeout_ms: Some(SHORT_LEASE_MS),
        max_deliveries: Some(5),
        ..Default::default()
    };
    manager.create_queue(queue.clone(), config).await.unwrap();
    manager
        .push(queue.clone(), Bytes::from("msg"), 0)
        .await
        .unwrap();
    let message = manager.pop(&queue).await.unwrap().unwrap();
    (queue, message)
}

/// Wait until the sweep has requeued the short lease held on `queue`. Each shard
/// works in order of expiry: once a later lease of that shard is back, so is this.
async fn wait_for_requeue(manager: &QueueManager, queue: &str) {
    let neighbour = std::iter::repeat_with(|| format!("neighbour_{}", Uuid::new_v4()))
        .find(|name| shard_of(name) == shard_of(queue))
        .unwrap();
    let (neighbour, _) = short_lease_on(manager, neighbour).await;
    next_delivery(manager, &neighbour).await;
}

/// Wait until the lease is over, whether or not the sweep has noticed.
async fn wait_for_expiry(message: &Message) {
    let expiry = UNIX_EPOCH + Duration::from_millis(message.visible_at);
    while let Ok(left) = expiry.duration_since(SystemTime::now()) {
        tokio::time::sleep(left).await;
    }
}

/// The dead letters, once expired leases have moved `count` of them there.
async fn wait_for_dlq(manager: &QueueManager, queue: &str, count: usize) -> Vec<DlqMessage> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (total, messages) = manager.peek_dlq(queue, 10, 0).await.unwrap();
        if total == count {
            return messages;
        }
        assert!(Instant::now() < deadline, "{total} dead letters, not {count}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

mod batch;
mod delivery;
mod delivery_token;
mod dlq;
mod long_poll;
mod ordering;
mod persistence;
mod provisioning;
mod validation;
