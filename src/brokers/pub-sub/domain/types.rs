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
}

impl PubSubMessage {
    pub fn new(topic: String, payload: Bytes) -> Self {
        Self { topic, payload }
    }
}
