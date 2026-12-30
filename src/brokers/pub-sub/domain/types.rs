//! PubSub Types: Public types used across PubSub modules

use bytes::Bytes;
use dashmap::DashMap;
use std::collections::HashSet;
use std::sync::Arc;

use crate::brokers::pub_sub::domain::push_queue::PushQueue;

pub(crate) struct ClientInfo {
    pub push_queue: Arc<PushQueue>,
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
