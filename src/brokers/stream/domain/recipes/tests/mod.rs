use super::*;
use rusqlite::OptionalExtension;
use crate::brokers::stream::domain::storage::SCHEMA;
use rusqlite::Connection;
use crate::brokers::stream::domain::message::{ConsumerIdentity, PubItem};
use crate::brokers::BrokerErrorKind;

mod delivery;
mod gc;
mod pruning;
mod recovery;
mod retention;
mod updates;

fn test_conn() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(SCHEMA).unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    conn
}

fn test_config() -> StreamConfig {
    StreamConfig {
        retention: crate::brokers::stream::options::RetentionOptions {
            max_age_ms: None,
            max_bytes: None,
        },
        max_ack_pending: 1000,
        max_ack_pending_bytes: 64 * 1024 * 1024,
        ack_wait_ms: 30_000,
        max_deliveries: 3,
    }
}


fn keyed(key: &[u8], payload: &[u8]) -> PubItem {
    PubItem {
        key: Bytes::copy_from_slice(key),
        payload: Bytes::copy_from_slice(payload),
    }
}

fn keyless(payload: &[u8]) -> PubItem {
    PubItem {
        key: Bytes::new(),
        payload: Bytes::copy_from_slice(payload),
    }
}

fn new_member(
    conn: &mut Connection,
    name: &str,
    group: &str,
    connection_id: &str,
    ctx: &ExecCtx,
) -> ConsumerIdentity {
    let (reply, effects) = {
        let tx = conn.transaction().unwrap();
        let out = join(&tx, name, group, connection_id, ctx).unwrap();
        tx.commit().unwrap();
        out
    };
    let mut queue: std::collections::VecDeque<Continuation> = effects.followups.into();
    while let Some(c) = queue.pop_front() {
        let (_r, more) = run_continuation(conn, &c, ctx).unwrap();
        queue.extend(more.followups);
    }
    let StreamReply::Join {
        consumer_id, epoch, ..
    } = reply
    else {
        panic!("expected a join reply")
    };
    ConsumerIdentity {
        connection_id: connection_id.to_string(),
        consumer_id,
        epoch,
    }
}

fn fetch_page(
    conn: &Connection,
    name: &str,
    identity: &ConsumerIdentity,
    max_messages: usize,
    max_key_messages: usize,
    max_key_batches: usize,
    max_bytes: usize,
    ctx: &ExecCtx,
) -> FetchPage {
    let (reply, _) = fetch(
        conn,
        name,
        "g",
        identity,
        FetchLimits {
            max_messages,
            max_key_messages,
            max_key_batches,
            max_bytes,
        },
        ctx,
    )
    .unwrap();
    let StreamReply::Fetch(page) = reply else {
        panic!("expected a fetch page")
    };
    page
}

fn upd(
    conn: &Connection,
    name: &str,
    identity: &ConsumerIdentity,
    receipt: [u8; 16],
    completed: u32,
    disposition: BatchDisposition,
    ctx: &ExecCtx,
) -> Option<BrokerErrorKind> {
    let (outcomes, _) = update_batches(
        conn,
        name,
        "g",
        identity,
        &[BatchUpdate {
            receipt,
            completed,
            disposition,
        }],
        ctx,
    )
    .unwrap();
    outcomes.into_iter().next().flatten()
}

fn pending(conn: &Connection, epoch: &[u8; 16]) -> (i64, i64) {
    conn.query_row(
        "SELECT pending_count, pending_bytes FROM group_epochs WHERE id=?1",
        [epoch.as_slice()],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}

fn lane_opt(conn: &Connection, epoch: &[u8; 16], key: &[u8]) -> Option<LaneRow> {
    conn.query_row(
        &format!(
            "SELECT {} FROM key_lanes l
                 JOIN stream_keys k ON k.stream_id=l.stream_id AND k.key_id=l.key_id
                 WHERE l.epoch_id=?1 AND k.key=?2",
            LANE_COLS
                .split(',')
                .map(|c| format!("l.{}", c.trim()))
                .collect::<Vec<_>>()
                .join(",")
        ),
        params![epoch.as_slice(), key],
        |r| lane_row(r, 0),
    )
    .optional()
    .unwrap()
}

fn lane_of(conn: &Connection, epoch: &[u8; 16], key: &[u8]) -> LaneRow {
    lane_opt(conn, epoch, key).unwrap()
}

fn seqs(batch: &DeliveryBatch) -> Vec<u64> {
    batch.messages.iter().map(|m| m.seq).collect()
}
