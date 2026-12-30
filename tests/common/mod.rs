#![allow(dead_code)]

use nexo::brokers::pub_sub::PubSubManager;
use nexo::brokers::queue::QueueManager;
use nexo::brokers::store::StoreManager;
use nexo::brokers::BrokerError;
use nexo::config::Config;
use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;

// ==========================================
// SETUP HELPERS
// ==========================================

pub(crate) async fn setup_queue_manager() -> (Arc<QueueManager>, TempDir) {
    let temp_dir = tempfile::tempdir().expect("create tempdir");
    let manager = open_queue_manager(temp_dir.path()).await.expect("queue manager");
    (Arc::new(manager), temp_dir)
}

pub(crate) async fn open_queue_manager(root: &Path) -> Result<QueueManager, BrokerError> {
    let mut config = Config::global().queue.clone();
    config.persistence_path = root.to_str().expect("path is utf8").to_string();
    QueueManager::new(Arc::new(config)).await
}

pub(crate) async fn setup_pubsub_manager() -> (Arc<PubSubManager>, TempDir) {
    let temp_dir = tempfile::tempdir().expect("create tempdir");
    let path = temp_dir.path().to_str().expect("tempdir path is utf8").to_string();

    let mut config = Config::global().pubsub.clone();
    config.persistence_path = path;

    let manager = Arc::new(PubSubManager::new(Arc::new(config)).expect("pubsub manager"));
    (manager, temp_dir)
}

pub(crate) async fn setup_store_manager() -> (StoreManager, TempDir) {
    let temp_dir = tempfile::tempdir().expect("create tempdir");
    let config = Config::global().store.clone();
    let manager = StoreManager::new(Arc::new(config));
    (manager, temp_dir)
}
