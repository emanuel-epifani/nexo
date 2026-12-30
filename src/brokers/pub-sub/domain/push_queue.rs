//! Messages waiting to be written to one client. A client that reads too
//! slowly loses the oldest ones and stays subscribed, so it finds the most
//! recent messages when it catches up.

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::Notify;

use crate::brokers::pub_sub::domain::types::PubSubMessage;

pub struct PushQueue {
    /// Identifies the client in the logs.
    client: String,
    capacity: usize,
    waiting: Mutex<Waiting>,
    pushed: Notify,
}

#[derive(Default)]
struct Waiting {
    messages: VecDeque<Arc<PubSubMessage>>,
    /// Since the queue was last empty: one log when it starts, one when it ends.
    dropped: u64,
}

impl PushQueue {
    pub fn new(client: String, capacity: usize) -> Self {
        Self {
            client,
            capacity,
            waiting: Mutex::default(),
            pushed: Notify::new(),
        }
    }

    pub fn push(&self, message: Arc<PubSubMessage>) {
        let mut waiting = self.waiting.lock();
        if waiting.messages.len() >= self.capacity {
            waiting.messages.pop_front();
            waiting.dropped += 1;
            if waiting.dropped == 1 {
                tracing::error!("Client {} reads too slowly: dropping its oldest pubsub messages", self.client);
            }
        }
        waiting.messages.push_back(message);
        drop(waiting);
        self.pushed.notify_one();
    }

    /// For a single receiver: a push wakes only one.
    pub async fn recv(&self) -> Arc<PubSubMessage> {
        loop {
            if let Some(message) = self.try_recv() {
                return message;
            }
            self.pushed.notified().await;
        }
    }

    pub fn try_recv(&self) -> Option<Arc<PubSubMessage>> {
        let mut waiting = self.waiting.lock();
        let message = waiting.messages.pop_front();
        if message.is_none() && waiting.dropped > 0 {
            tracing::error!("Client {} caught up: {} pubsub messages were dropped", self.client, waiting.dropped);
            waiting.dropped = 0;
        }
        message
    }
}
