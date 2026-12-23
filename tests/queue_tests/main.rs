use bytes::Bytes;
use nexo::brokers::queue::options::QueueCreateOptions;
use nexo::brokers::queue::QueueManager;
use nexo::brokers::{BrokerErrorKind, ProvisionOutcome};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[path = "../common/mod.rs"]
mod common;
use common::setup_queue_manager;

mod batch;
mod delivery;
mod delivery_token;
mod dlq;
mod long_poll;
mod ordering;
mod persistence;
mod provisioning;
mod validation;
