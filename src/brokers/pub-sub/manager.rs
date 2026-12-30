use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::brokers::pub_sub::config::PubSubConfig;
use crate::brokers::pub_sub::domain::persistence::{self, RetainedStore};
use crate::brokers::pub_sub::domain::radix_tree::Node;
use crate::brokers::pub_sub::domain::retained::RetainedMessage;
use crate::brokers::pub_sub::domain::types::{ClientInfo, ClientRegistry, PubSubMessage};
use crate::brokers::{BrokerError, BrokerErrorKind};

const RETAINED_FILE: &str = "retained.redb";

pub struct PubSubManager {
    tree: Arc<RwLock<Node>>,
    clients: ClientRegistry,
    retained_store: Arc<RetainedStore>,
    config: Arc<PubSubConfig>,
    flush_task: Mutex<Option<JoinHandle<()>>>,
    cleanup_task: Mutex<Option<JoinHandle<()>>>,
}

impl PubSubManager {
    /// Startup is fail-closed: a corrupt or locked retained store must stop
    /// the engine instead of silently opening empty state — the same contract
    /// `StreamManager` already enforces on its store.
    pub fn new(config: Arc<PubSubConfig>) -> Result<Self, BrokerError> {
        let tree = Arc::new(RwLock::new(Node::new()));
        let clients = Arc::new(DashMap::new());
        let persistence_path = format!("{}/{RETAINED_FILE}", config.persistence_path);

        let db = persistence::init_db(&persistence_path).map_err(|e| {
            BrokerError::storage(format!(
                "Failed to initialize retained store at {persistence_path}: {e}"
            ))
        })?;
        let loaded = persistence::load_all(&db).map_err(|e| {
            BrokerError::storage(format!(
                "Failed to load retained messages from {persistence_path}: {e}"
            ))
        })?;
        drop(db);

        {
            let mut root = tree.write();
            for (path, msg) in loaded {
                let parts: Vec<String> = path.split('/').map(|s| s.to_string()).collect();
                root.set_retained(&parts, Some(msg));
            }
        }

        let retained_store = Arc::new(RetainedStore::new(persistence_path, tree.clone()));

        // Background Flush Task
        let flush_store = retained_store.clone();
        let flush_ms = config.retained_flush_ms;

        let flush_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(flush_ms));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                if !flush_store.is_dirty() {
                    continue;
                }
                let store = flush_store.clone();
                if let Err(e) = tokio::task::spawn_blocking(move || store.save()).await {
                    tracing::error!("Retained flush worker failed: {}", e);
                }
            }
        });

        // Background Cleanup Task
        let cleanup_tree = tree.clone();
        let cleanup_store = retained_store.clone();
        let cleanup_secs = config.cleanup_interval_seconds;

        let cleanup_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(cleanup_secs));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await; // skip first
            loop {
                interval.tick().await;
                let removed = {
                    let mut root = cleanup_tree.write();
                    root.cleanup_expired_retained()
                };
                cleanup_store.mark_dirty(removed);
            }
        });

        Ok(Self {
            tree,
            clients,
            retained_store,
            config,
            flush_task: Mutex::new(Some(flush_task)),
            cleanup_task: Mutex::new(Some(cleanup_task)),
        })
    }

    pub fn shutdown(&self) {
        // Stop the background tasks first: they write to the same store file
        // and would overwrite the state of any manager started after this one.
        if let Some(task) = self.flush_task.lock().take() {
            task.abort();
        }
        if let Some(task) = self.cleanup_task.lock().take() {
            task.abort();
        }

        self.retained_store.close();
    }

    pub fn connect(&self, client_id: &str, sender: mpsc::Sender<Arc<PubSubMessage>>) {
        self.clients.insert(
            Arc::from(client_id),
            ClientInfo {
                sender,
                subscriptions: HashSet::new(),
            },
        );
    }

    pub fn push_channel_capacity(&self) -> usize {
        self.config.push_channel_capacity
    }

    pub fn exists(&self, client_id: &str) -> bool {
        self.clients.contains_key(client_id)
    }

    pub fn disconnect(&self, client_id: &str) {
        if let Some((_, info)) = self.clients.remove(client_id) {
            let mut root = self.tree.write();
            for sub in info.subscriptions {
                let parts: Vec<String> = sub.split('/').map(|s| s.to_string()).collect();
                root.remove_subscriber(&parts, client_id);
            }
        }
    }

    fn validate_subscribe_pattern(pattern: &str) -> Result<(), BrokerError> {
        if pattern.is_empty() {
            return Err(BrokerError::invalid_argument(
                "Subscribe pattern cannot be empty",
            ));
        }
        let parts: Vec<&str> = pattern.split('/').collect();
        for (i, part) in parts.iter().enumerate() {
            if part.is_empty() {
                return Err(BrokerError::invalid_argument(
                    "Subscribe pattern contains empty segments",
                ));
            }
            if part.contains('+') && *part != "+" {
                return Err(BrokerError::invalid_argument(
                    "+ wildcard must occupy an entire segment",
                ));
            }
            if part.contains('#') && *part != "#" {
                return Err(BrokerError::invalid_argument(
                    "# wildcard must occupy an entire segment",
                ));
            }
            if *part == "#" && i != parts.len() - 1 {
                return Err(BrokerError::invalid_argument(
                    "# wildcard must be the last segment",
                ));
            }
        }
        Ok(())
    }

    fn validate_publish_topic(topic: &str) -> Result<(), BrokerError> {
        if topic.is_empty() {
            return Err(BrokerError::invalid_argument(
                "Publish topic cannot be empty",
            ));
        }
        for part in topic.split('/') {
            if part.is_empty() {
                return Err(BrokerError::invalid_argument(
                    "Publish topic contains empty segments",
                ));
            }
            if part.contains('+') || part.contains('#') {
                return Err(BrokerError::invalid_argument(
                    "Publish topic cannot contain wildcards (+ or #)",
                ));
            }
        }
        Ok(())
    }

    pub fn subscribe(&self, client_id: &str, pattern: &str) -> Result<(), BrokerError> {
        Self::validate_subscribe_pattern(pattern)?;
        let Some(mut info) = self.clients.get_mut(client_id) else {
            return Ok(());
        };
        // Idempotent: a repeated SUB for the same pattern must not replay the
        // retained messages a second time.
        if !info.subscriptions.insert(pattern.to_string()) {
            return Ok(());
        }
        let sender = info.sender.clone();
        drop(info);

        let parts: Vec<String> = pattern.split('/').map(|s| s.to_string()).collect();
        let mut root = self.tree.write();
        root.insert_subscriber(&parts, client_id);

        let mut retained = Vec::new();
        root.collect_retained_for_pattern(&parts, "", &mut retained);

        let mut zombie = false;
        for (p, b) in retained {
            let msg = Arc::new(PubSubMessage::replay(p, b, pattern));
            if sender.try_send(msg).is_err() {
                zombie = true;
                break;
            }
        }
        drop(root);

        if zombie {
            self.disconnect(client_id);
            return Err(BrokerError::new(
                BrokerErrorKind::SlowConsumer,
                "Subscriber buffer full, disconnected",
            ));
        }
        Ok(())
    }

    pub fn unsubscribe(&self, client_id: &str, pattern: &str) {
        let Some(mut info) = self.clients.get_mut(client_id) else {
            return;
        };
        let was_subscribed = info.subscriptions.remove(pattern);
        drop(info);

        // Only touch the routing tree for a pattern this client actually held.
        // Without this guard, an unsubscribe for a never-subscribed (or invalid)
        // pattern could silently remove a *different* subscription: e.g.
        // unsubscribing "a/#/b" strips the client from the "a/#" hash node because
        // remove_subscriber stops descending after "#".
        if !was_subscribed {
            return;
        }

        let parts: Vec<String> = pattern.split('/').map(|s| s.to_string()).collect();
        let mut root = self.tree.write();
        root.remove_subscriber(&parts, client_id);
    }

    pub fn publish(
        &self,
        topic: &str,
        data: Bytes,
        retain: bool,
        clear: bool,
        ttl_seconds: Option<u32>,
    ) -> Result<usize, BrokerError> {
        Self::validate_publish_topic(topic)?;

        let parts: Vec<String> = topic.split('/').map(|s| s.to_string()).collect();

        if clear || retain {
            let retained = if clear {
                None
            } else {
                Some(RetainedMessage::new(
                    data.clone(),
                    Some(ttl_seconds.unwrap_or(self.config.default_retained_ttl_seconds)),
                ))
            };
            let mut root = self.tree.write();
            root.set_retained(&parts, retained);
            self.retained_store.mark_dirty([topic.to_string()]);
        }

        // `clear` is a retained-metadata operation, not a message: it must not
        // deliver a (empty) payload to current subscribers.
        if clear {
            return Ok(0);
        }

        let mut matched = Vec::new();
        {
            let root = self.tree.read();
            root.match_subscribers(&parts, &mut matched);
        }

        let mut seen = HashSet::new();
        matched.retain(|id| seen.insert(id.clone()));

        let msg = Arc::new(PubSubMessage::live(topic.to_string(), data));
        let mut sent_count = 0;
        let mut zombies = Vec::new();

        for client_id in matched {
            match self.clients.get(client_id.as_ref()) { Some(info) => {
                match info.sender.try_send(msg.clone()) {
                    Ok(()) => sent_count += 1,
                    Err(mpsc::error::TrySendError::Full(_)) => zombies.push(client_id),
                    Err(mpsc::error::TrySendError::Closed(_)) => zombies.push(client_id),
                }
            } _ => {
                zombies.push(client_id);
            }}
        }

        for client_id in zombies {
            self.disconnect(&client_id);
        }

        Ok(sent_count)
    }
}

impl Drop for PubSubManager {
    fn drop(&mut self) {
        self.shutdown();
    }
}
