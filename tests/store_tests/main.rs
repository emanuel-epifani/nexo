#[path = "../common/mod.rs"]
mod common;
use bytes::Bytes;
use common::setup_store_manager;
use std::time::Duration;
use uuid::Uuid;

fn encode_int(val: i64) -> Bytes {
    let mut buf = vec![0x03u8];
    buf.extend_from_slice(&val.to_be_bytes());
    Bytes::from(buf)
}

mod clear;
mod crud;
mod incr;
mod ttl;
