//! Transaction recipes: every stream command is a deterministic function over
//! `&Connection` executed inside the writer's transaction. Recipes never touch
//! async, channels or timers — they stage `Effects` that the worker applies
//! after commit.
//!
//! Conventions:
//! - `Expected` errors roll back only this command's savepoint and become the
//!   command reply; `Fatal` errors abort the whole batch transaction.
//! - u64 orderable columns are `BLOB(8)` big-endian (`types::encode_u64`).
//! - A lane's `cursor_pos` is the last resolved ORIGINAL position; intents
//!   (replays) live strictly below it once the lane is unparked, because the
//!   unpark jump sets the cursor to the key tail covered by parking.

use rusqlite::{Connection, OptionalExtension, params};

use crate::brokers::stream::domain::definition::{StreamConfig, StreamDefinition};
use crate::brokers::stream::domain::message::{
    BatchDisposition, BatchUpdate, DeliveryBatch, DlsEntry, FetchLimits, FetchPage, Message,
};
use crate::brokers::stream::domain::ops::{Continuation, Effects, StreamReply, StreamRequest};
use crate::brokers::stream::domain::types::{
    DlsReason, FETCH_PAGE_HEADER_BYTES, LaneState, Origin, decode_u64, encode_u64,
    event_logical_bytes, fetch_batch_header_bytes, fetch_event_encoded_bytes,
};
use crate::brokers::stream::durable::{
    CmdError, R, exec, expected, fatal, query_one, query_vec, sql,
};
use crate::brokers::stream::options::SeekTarget;
use crate::brokers::{BrokerError, ProvisionOutcome, ProvisionResult, config_conflict_error};
use bytes::Bytes;
use uuid::Uuid;

/// Rows processed per continuation slice / maintenance batch.
pub const BATCH_LIMIT: usize = 1024;

const KEY_GC_PAGE: usize = 64;
/// Groups reclaimed per GC slice; each group deletes its epoch rows + group
/// row atomically (deferred `active_epoch` FK).
const GROUP_GC_BATCH: usize = 64;
/// Keys initialized per `InitEpoch` slice.
pub const INIT_PAGE: i64 = 512;

/// Batch context carrying the fetch response byte budget — the one knob
/// recipes need that `durable::ExecCtx` does not model.
#[derive(Clone, Copy)]
pub struct ExecCtx {
    pub now_ms: u64,
    /// Max encoded size of one FETCH response including the 4-byte count.
    pub fetch_response_bytes: u64,
}

// ---------------------------------------------------------------------------

mod dls;
mod expiry;
mod fetch;
mod gc;
mod lanes;
mod membership;
mod provisioning;
mod publish;
mod recovery;
mod retention;
mod rows;
mod updates;

use dls::{dls_point_op, peek_dls, purge_dls, try_unpark_lane};
use expiry::expire_leases;
use fetch::fetch;
use gc::{gc_slice, init_epoch, prune_keys};
use lanes::{
    CLEAR_LEASE, LANE_COLS, ensure_lane, lane_row, load_lane, load_lane_by_receipt, park_lane,
    reclaim_keyless_lease, reclaim_lane_lease, recompute_lane, set_lane_ready, set_lane_waiting,
};
#[cfg(test)]
use membership::{ack_floor, create_group_and_epoch};
use membership::{
    disconnect, group_stream_names, join, leave, load_stream_by_id, resolve_member, seek,
};
use provisioning::{create_stream_with_config, delete_stream};
use publish::read;
use recovery::load_config_for_stream;
use retention::retention_tick;
use rows::{
    EpochRow, GroupRow, LaneRow, StreamRow, blob8, blob16, config_json,
    first_retained_seq_in_range, id_in_list, in_list, insert_range, key_boundary_pos, key_tail_pos,
    load_epoch, load_group, load_stream, next_event_pos, opt_blob8, parse_config, require_epoch,
    require_group, require_stream, save_epoch, seq_in_list, take_ticket,
};

pub use publish::publish;
pub use recovery::{recover_keyless_lease, recover_lane_lease};
pub use updates::update_batches;

#[cfg(test)]
mod tests;

// Command execution
// ---------------------------------------------------------------------------

pub fn execute(
    conn: &Connection,
    op: &StreamRequest,
    ctx: &ExecCtx,
) -> Result<(StreamReply, Effects), CmdError> {
    match op {
        StreamRequest::CreateStream { name, requested } => {
            create_stream_with_config(conn, name, requested)
        }
        StreamRequest::DeleteStream { name } => delete_stream(conn, name),
        StreamRequest::StreamExists { name } => {
            let exists = load_stream(conn, name)?.is_some();
            Ok((StreamReply::Bool(exists), Effects::default()))
        }
        StreamRequest::DescribeStream { name } => {
            let stream = require_stream(conn, name)?;
            Ok((
                StreamReply::Definition(Box::new(StreamDefinition {
                    name: stream.name.clone(),
                    config: stream.config,
                })),
                Effects::default(),
            ))
        }
        StreamRequest::Publish { name, items } => publish(conn, name, items, ctx),
        StreamRequest::Read {
            name,
            from_seq,
            limit,
        } => read(conn, name, *from_seq, *limit),
        StreamRequest::Join {
            name,
            group,
            connection_id,
        } => join(conn, name, group, connection_id, ctx),
        StreamRequest::Fetch {
            name,
            group,
            identity,
            limits,
        } => fetch(conn, name, group, identity, *limits, ctx),
        StreamRequest::UpdateBatch {
            name,
            group,
            identity,
            update,
        } => {
            let (mut outcomes, effects) =
                update_batches(conn, name, group, identity, &[*update], ctx)?;
            match outcomes.pop() {
                Some(Some(kind)) => Err(expected(BrokerError::new(kind, "Batch update rejected"))),
                _ => Ok((StreamReply::Unit, effects)),
            }
        }
        StreamRequest::UpdateBatches {
            name,
            group,
            identity,
            updates,
        } => {
            let (outcomes, effects) = update_batches(conn, name, group, identity, updates, ctx)?;
            let failures = updates
                .iter()
                .zip(outcomes)
                .filter_map(|(u, o)| o.map(|k| (u.receipt, k)))
                .collect();
            Ok((StreamReply::BatchOutcome(failures), effects))
        }
        StreamRequest::Leave {
            name,
            group,
            identity,
        } => leave(conn, name, group, identity),
        StreamRequest::Disconnect { connection_id } => disconnect(conn, connection_id),
        StreamRequest::Seek {
            name,
            group,
            target,
        } => seek(conn, name, group, target, ctx),
        StreamRequest::PeekDls {
            name,
            group,
            limit,
            offset,
        } => peek_dls(conn, name, group, *limit, *offset),
        StreamRequest::ReplayDls { name, group, seq } => {
            dls_point_op(conn, name, group, *seq, true)
        }
        StreamRequest::DeleteDls { name, group, seq } => {
            dls_point_op(conn, name, group, *seq, false)
        }
        StreamRequest::PurgeDls { name, group } => purge_dls(conn, name, group),
        StreamRequest::ExpireLeases { now_ms } => expire_leases(conn, *now_ms),
        StreamRequest::RetentionTick => retention_tick(conn, ctx),
        StreamRequest::Shutdown => Ok((StreamReply::Unit, Effects::default())),
    }
}

// ---------------------------------------------------------------------------

/// Dispatch a continuation item inside the shared writer transaction.
pub fn run_continuation(
    conn: &Connection,
    cont: &Continuation,
    ctx: &ExecCtx,
) -> Result<(StreamReply, Effects), CmdError> {
    match cont {
        Continuation::InitEpoch { epoch_id } => init_epoch(conn, epoch_id),
        Continuation::ExpireLeases => expire_leases(conn, ctx.now_ms),
        Continuation::Retention => retention_tick(conn, ctx),
        Continuation::Gc => gc_slice(conn),
        Continuation::PruneKeys { after } => prune_keys(conn, *after),
    }
}
