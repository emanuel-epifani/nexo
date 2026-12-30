//! PubSub Types: Public types used across PubSub modules

use bytes::Bytes;
use dashmap::DashMap;
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::mpsc;

pub(crate) struct ClientInfo {
    pub sender: mpsc::Sender<Arc<PubSubMessage>>,
    pub subscriptions: HashSet<String>,
}

pub(crate) type ClientRegistry = Arc<DashMap<Arc<str>, ClientInfo>>;

#[derive(Debug)]
pub struct PubSubMessage {
    pub topic: String,
    pub payload: Bytes,
    /// Set only on a retained replay: the subscription that triggered it.
    pub replay_pattern: Option<String>,
}

impl PubSubMessage {
    pub fn live(topic: String, payload: Bytes) -> Self {
        Self {
            topic,
            payload,
            replay_pattern: None,
        }
    }

    pub fn replay(topic: String, payload: Bytes, pattern: &str) -> Self {
        Self {
            topic,
            payload,
            replay_pattern: Some(pattern.to_string()),
        }
    }
}
