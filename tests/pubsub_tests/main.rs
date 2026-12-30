use bytes::Bytes;
use nexo::brokers::pub_sub::{PubSubManager, PushQueue};
use std::sync::Arc;
use std::time::Duration;

#[path = "../common/mod.rs"]
mod common;
use common::setup_pubsub_manager;

use nexo::config::Config;
use tempfile::TempDir;
use tokio::time::timeout;

fn push_queue(capacity: usize) -> Arc<PushQueue> {
    Arc::new(PushQueue::new("test".into(), capacity))
}

fn manager_config(temp: &TempDir) -> nexo::brokers::pub_sub::config::PubSubConfig {
    let mut config = Config::global().pubsub.clone();
    config.persistence_path = temp.path().to_string_lossy().into_owned();
    config.cleanup_interval_seconds = 3_600;
    config.retained_flush_ms = 50;
    config
}

mod persistence;
mod retained;
mod routing;
mod slow_consumer;
mod subscriptions;
mod validation;
