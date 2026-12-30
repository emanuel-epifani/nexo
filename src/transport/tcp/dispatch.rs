//! Op dispatcher: the header meta byte IS the opcode. Each arm calls the
//! broker manager (same logic as the old per-opcode handlers) and builds
//! the matching response payload.

use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::brokers::pub_sub::PubSubMessage;
use crate::brokers::queue::{self as q, QUEUE_MAX_PUSH_ITEMS};
use crate::brokers::stream::{self as s, FETCH_PAGE_HEADER_BYTES};
use crate::brokers::stream::{
    STREAM_MAX_FETCH_BATCH_SIZE, STREAM_MAX_KEY_BATCH_SIZE, STREAM_MAX_PUBLISH_BATCH,
};
use crate::brokers::{BrokerError, BrokerErrorKind, ProvisionOutcome as DomainOutcome};
use crate::wire::wire_codec::ResPayload as Payload;
use crate::wire::wire_codec::*;
use crate::transport::tcp::session::{require, ConnSession, SessionErr, SessionRegistry};
use crate::NexoEngine;

/// Cloneable dispatch context: shared with spawned ops after SessionHello.
#[derive(Clone)]
pub struct ConnState {
    pub session: ConnSession,
    pub push_tx: tokio::sync::mpsc::Sender<Arc<PubSubMessage>>,
    /// Ends the waits of the consumes read so far: each spawned op holds the
    /// token that was current when its frame arrived.
    pub stop_waiting: CancellationToken,
}

// --- errors ---------------------------------------------------------------

fn detail(error: BrokerError) -> ErrorDetail {
    let code = match error.kind {
        BrokerErrorKind::Internal => NexoErrorCode::Internal,
        BrokerErrorKind::InvalidArgument => NexoErrorCode::InvalidArgument,
        BrokerErrorKind::ResourceNotFound => NexoErrorCode::ResourceNotFound,
        BrokerErrorKind::ResourceConfigConflict => NexoErrorCode::ResourceConfigConflict,
        BrokerErrorKind::NotAuthorized => NexoErrorCode::NotAuthorized,
        BrokerErrorKind::Fenced => NexoErrorCode::Fenced,
        BrokerErrorKind::NotMember => NexoErrorCode::NotMember,
        BrokerErrorKind::SlowConsumer => NexoErrorCode::SlowConsumer,
        BrokerErrorKind::Storage => NexoErrorCode::StorageError,
    };
    ErrorDetail {
        code,
        message: error.message,
        details: error
            .details
            .and_then(|d| serde_json::to_vec(&d).ok())
            .unwrap_or_default()
            .into(),
    }
}

fn invalid(message: impl Into<String>) -> ErrorDetail {
    ErrorDetail {
        code: NexoErrorCode::InvalidArgument,
        message: message.into(),
        details: Vec::new().into(),
    }
}

fn session_err(err: SessionErr) -> ErrorDetail {
    let (code, msg) = match err {
        SessionErr::NoSession => (NexoErrorCode::NoSession, "no open session on this connection"),
        SessionErr::Duplicate => (NexoErrorCode::InvalidArgument, "session_id already in use"),
        SessionErr::AlreadyBound => (NexoErrorCode::InvalidArgument, "session already bound"),
    };
    ErrorDetail {
        code,
        message: msg.to_string(),
        details: Vec::new().into(),
    }
}

fn uuid16(raw: &[u8], field: &str) -> Result<[u8; 16], ErrorDetail> {
    <[u8; 16]>::try_from(raw)
        .map_err(|_| invalid(format!("{field} must be exactly 16 bytes (got {})", raw.len())))
}

// --- dispatch -------------------------------------------------------------

/// Cheap ops that run on the reader loop in arrival order. Pubsub ops MUST
/// stay inline: a spawned PUB could overtake a SUB/UNSUB written in the
/// same TCP batch and cause spurious deliveries or lost messages.
fn is_inline(op: &Op) -> bool {
    matches!(
        op,
        Op::SessionHello(_)
            | Op::MapSet(_)
            | Op::MapGet(_)
            | Op::MapDelete(_)
            | Op::MapIncrement(_)
            | Op::MapClearAll(_)
            | Op::MapClearPrefix(_)
            | Op::QueueExists(_)
            | Op::StopWaiting(_)
            | Op::Publish(_)
            | Op::Subscribe(_)
            | Op::Unsubscribe(_)
    )
}

pub fn is_inline_op(op: &Op) -> bool {
    is_inline(op)
}

/// Returns (meta, body): meta 0 = ok with the encoded response payload,
/// meta 1 = error with an encoded ErrorDetail.
pub async fn dispatch(
    engine: &NexoEngine,
    sessions: &SessionRegistry,
    conn: &mut ConnState,
    op: Op,
) -> (u8, bytes::Bytes) {
    match run(engine, sessions, conn, op).await {
        Ok(payload) => (META_OK, encode_res(&payload)),
        Err(error) => (META_ERROR, encode_error(error)),
    }
}

fn encode_error(error: ErrorDetail) -> bytes::Bytes {
    let mut w = PayloadWriter::new();
    encode_error_detail(&mut w, &error);
    w.into_bytes()
}

fn require_session<'a>(conn: &'a ConnSession, raw: &str) -> Result<&'a str, ErrorDetail> {
    require(conn, raw).map_err(session_err)
}

fn identity(
    conn: &ConnSession,
    raw: &ConsumerIdentity,
) -> Result<s::ConsumerIdentity, ErrorDetail> {
    let session_id = require_session(conn, &raw.session_id)?;
    Ok(s::ConsumerIdentity {
        connection_id: session_id.to_string(),
        consumer_id: raw.consumer_id.clone(),
        epoch: uuid16(&raw.epoch, "epoch")?,
    })
}

async fn run(
    engine: &NexoEngine,
    sessions: &SessionRegistry,
    conn: &mut ConnState,
    op: Op,
) -> Result<Payload, ErrorDetail> {
    match op {
        Op::SessionHello(hello) => {
            if conn.session.bound().is_some() {
                return Err(session_err(SessionErr::AlreadyBound));
            }
            if hello.session_id.is_empty() {
                return Err(invalid("session_id must not be empty"));
            }
            if !sessions.register(&hello.session_id) {
                return Err(session_err(SessionErr::Duplicate));
            }
            let id: Arc<str> = Arc::from(hello.session_id);
            engine.pubsub.connect(&id, conn.push_tx.clone());
            let _ = conn.session.bind(id);
            Ok(Payload::SessionHello(SessionReady {}))
        }

        // -------------------- store --------------------
        Op::MapSet(req) => {
            engine
                .store
                .map
                .set(req.key, req.value, req.ttl_seconds)
                .map_err(|m| detail(BrokerError::invalid_argument(m)))?;
            Ok(Payload::MapSet(MapSetResponse {}))
        }
        Op::MapGet(req) => Ok(Payload::MapGet(MapGetResponse {
            value: engine.store.map.get(&req.key),
        })),
        Op::MapDelete(req) => {
            engine.store.map.del(&req.key);
            Ok(Payload::MapDelete(MapDeleteResponse {}))
        }
        Op::MapIncrement(req) => {
            let value = engine
                .store
                .map
                .incr(&req.key, req.delta)
                .map_err(|m| detail(BrokerError::invalid_argument(m)))?;
            Ok(Payload::MapIncrement(MapIncrementResponse { value }))
        }
        Op::MapClearAll(_) => Ok(Payload::MapClearAll(MapClearAllResponse {
            deleted: engine.store.map.clear_all() as u64,
        })),
        Op::MapClearPrefix(req) => Ok(Payload::MapClearPrefix(MapClearPrefixResponse {
            deleted: engine.store.map.clear_with_prefix(&req.prefix) as u64,
        })),

        // -------------------- queue --------------------
        Op::CreateQueue(req) => {
            let result = engine
                .queue
                .create_queue(
                    req.queue,
                    q::options::QueueCreateOptions {
                        visibility_timeout_ms: req.visibility_timeout_ms,
                        max_deliveries: req.max_deliveries,
                    },
                )
                .await
                .map_err(detail)?;
            let outcome = match result.outcome {
                DomainOutcome::Created => ProvisionOutcome::Created,
                DomainOutcome::Unchanged => ProvisionOutcome::Unchanged,
            };
            Ok(Payload::CreateQueue(CreateQueueResponse {
                outcome,
                definition: queue_def(&result.definition),
            }))
        }
        Op::Push(req) => {
            if req.items.len() > QUEUE_MAX_PUSH_ITEMS {
                return Err(invalid(format!(
                    "push batch too large: {} items (max {QUEUE_MAX_PUSH_ITEMS})",
                    req.items.len()
                )));
            }
            let mut items = Vec::with_capacity(req.items.len());
            for item in req.items {
                let priority = match item.priority {
                    Some(p) => {
                        u8::try_from(p).map_err(|_| invalid(format!("priority {p} exceeds 255")))?
                    }
                    None => 0,
                };
                items.push((item.payload, priority));
            }
            engine.queue.push_batch(req.queue, items).await.map_err(detail)?;
            Ok(Payload::Push(PushResponse {}))
        }
        Op::Consume(req) => {
            let messages = engine
                .queue
                .consume_batch_until(
                    req.queue,
                    Some(req.batch_size as usize),
                    Some(req.wait_ms as u64),
                    &conn.stop_waiting,
                )
                .await
                .map_err(detail)?;
            let messages = messages
                .into_iter()
                .map(|m| QueueMessage {
                    id: bytes::Bytes::copy_from_slice(m.id.as_bytes()),
                    delivery_token: m.delivery_token,
                    payload: m.payload,
                })
                .collect();
            Ok(Payload::Consume(ConsumeResponse { messages }))
        }
        Op::Ack(req) => {
            let found = engine
                .queue
                .ack(
                    &req.queue,
                    Uuid::from_bytes(uuid16(&req.id, "id")?),
                    req.delivery_token,
                )
                .await
                .map_err(detail)?;
            Ok(Payload::Ack(AckResponse { found }))
        }
        Op::Nack(req) => {
            let found = engine
                .queue
                .nack(
                    &req.queue,
                    Uuid::from_bytes(uuid16(&req.id, "id")?),
                    req.delivery_token,
                    req.reason,
                )
                .await
                .map_err(detail)?;
            Ok(Payload::Nack(NackResponse { found }))
        }
        Op::StopWaiting(_) => {
            std::mem::take(&mut conn.stop_waiting).cancel();
            Ok(Payload::StopWaiting(StopWaitingResponse {}))
        }
        Op::RenewLeases(req) => {
            let leases = req
                .leases
                .into_iter()
                .map(|lease| Ok((Uuid::from_bytes(uuid16(&lease.id, "id")?), lease.delivery_token)))
                .collect::<Result<Vec<_>, ErrorDetail>>()?;
            let renewed = engine
                .queue
                .renew_leases(req.queue, leases)
                .await
                .map_err(detail)?;
            Ok(Payload::RenewLeases(RenewLeasesResponse {
                renewed: renewed as u32,
            }))
        }
        Op::QueueExists(req) => Ok(Payload::QueueExists(QueueExistsResponse {
            exists: engine.queue.exists(&req.queue).await.map_err(detail)?,
        })),
        Op::DescribeQueue(req) => {
            let definition = engine.queue.describe(&req.queue).await.map_err(detail)?;
            Ok(Payload::DescribeQueue(DescribeQueueResponse {
                definition: queue_def(&definition),
            }))
        }
        Op::DeleteQueue(req) => {
            engine.queue.delete_queue(req.queue).await.map_err(detail)?;
            Ok(Payload::DeleteQueue(DeleteQueueResponse {}))
        }
        Op::PeekDlq(req) => {
            let (total, messages) = engine
                .queue
                .peek_dlq(&req.queue, req.limit as usize, req.offset as usize)
                .await
                .map_err(detail)?;
            let messages = messages
                .into_iter()
                .map(|m| DlqMessage {
                    id: bytes::Bytes::copy_from_slice(m.id.as_bytes()),
                    payload: m.payload,
                    attempts: m.attempts,
                    failure_reason: m.failure_reason,
                })
                .collect();
            Ok(Payload::PeekDlq(PeekDlqResponse {
                total: total as u32,
                messages,
            }))
        }
        Op::MoveToQueue(req) => {
            let found = engine
                .queue
                .move_to_queue(
                    &req.queue,
                    Uuid::from_bytes(uuid16(&req.message_id, "message_id")?),
                )
                .await
                .map_err(detail)?;
            Ok(Payload::MoveToQueue(MoveToQueueResponse { found }))
        }
        Op::DeleteDlq(req) => {
            let found = engine
                .queue
                .delete_dlq(
                    &req.queue,
                    Uuid::from_bytes(uuid16(&req.message_id, "message_id")?),
                )
                .await
                .map_err(detail)?;
            Ok(Payload::DeleteDlq(DeleteDlqResponse { found }))
        }
        Op::PurgeDlq(req) => {
            let purged = engine.queue.purge_dlq(&req.queue).await.map_err(detail)?;
            Ok(Payload::PurgeDlq(PurgeDlqResponse {
                purged: purged as u32,
            }))
        }

        // -------------------- pubsub --------------------
        Op::Publish(req) => {
            let recipients = engine
                .pubsub
                .publish(&req.topic, req.payload, req.retain, req.clear, req.ttl_seconds)
                .map_err(detail)?;
            Ok(Payload::Publish(PublishResponse {
                recipients: recipients as u32,
            }))
        }
        Op::Subscribe(req) => {
            let session_id = require_session(&conn.session, &req.session_id)?;
            engine
                .pubsub
                .subscribe(session_id, &req.topic)
                .map_err(detail)?;
            Ok(Payload::Subscribe(SubscribeResponse {}))
        }
        Op::Unsubscribe(req) => {
            let session_id = require_session(&conn.session, &req.session_id)?;
            engine.pubsub.unsubscribe(session_id, &req.topic);
            Ok(Payload::Unsubscribe(UnsubscribeResponse {}))
        }

        // -------------------- stream --------------------
        Op::CreateStream(req) => {
            let retention = if req.retention_max_age_ms.is_some()
                || req.retention_max_bytes.is_some()
            {
                Some(s::options::RetentionOptions {
                    max_age_ms: req.retention_max_age_ms,
                    max_bytes: req.retention_max_bytes,
                })
            } else {
                None
            };
            let result = engine
                .stream
                .create_stream(req.stream, s::options::StreamCreateOptions { retention })
                .await
                .map_err(detail)?;
            let outcome = match result.outcome {
                DomainOutcome::Created => ProvisionOutcome::Created,
                DomainOutcome::Unchanged => ProvisionOutcome::Unchanged,
            };
            Ok(Payload::CreateStream(CreateStreamResponse {
                outcome,
                definition: stream_def(&result.definition),
            }))
        }
        Op::StreamPublish(req) => {
            if req.items.len() > STREAM_MAX_PUBLISH_BATCH {
                return Err(invalid(format!(
                    "publish batch too large: {} items (max {STREAM_MAX_PUBLISH_BATCH})",
                    req.items.len()
                )));
            }
            let items = req
                .items
                .into_iter()
                .map(|item| s::PubItem {
                    key: item.key,
                    payload: item.payload,
                })
                .collect();
            let seqs = engine
                .stream
                .publish_batch(&req.stream, items)
                .await
                .map_err(detail)?;
            Ok(Payload::StreamPublish(StreamServicePublishResponse { seqs }))
        }
        Op::Fetch(req) => {
            let raw_limits = req.limits;
            let identity = identity(&conn.session, &req.identity)?;
            if raw_limits.max_messages as usize > STREAM_MAX_FETCH_BATCH_SIZE {
                return Err(invalid(format!(
                    "fetch max_messages {} exceeds {STREAM_MAX_FETCH_BATCH_SIZE}",
                    raw_limits.max_messages
                )));
            }
            if raw_limits.max_key_messages == 0
                || raw_limits.max_key_messages as usize > STREAM_MAX_KEY_BATCH_SIZE
            {
                return Err(invalid(format!(
                    "fetch max_key_messages must be 1..={STREAM_MAX_KEY_BATCH_SIZE}"
                )));
            }
            if raw_limits.max_key_batches > raw_limits.max_messages {
                return Err(invalid(
                    "fetch max_key_batches exceeds max_messages".to_string(),
                ));
            }
            if u64::from(raw_limits.max_bytes) < FETCH_PAGE_HEADER_BYTES {
                return Err(invalid(format!(
                    "fetch max_bytes must be at least {FETCH_PAGE_HEADER_BYTES}"
                )));
            }
            let limits = s::FetchLimits {
                max_messages: raw_limits.max_messages as usize,
                max_key_messages: raw_limits.max_key_messages as usize,
                max_key_batches: raw_limits.max_key_batches as usize,
                max_bytes: raw_limits.max_bytes as usize,
            };
            let page = engine
                .stream
                .fetch(&req.stream, &req.group, &identity, limits, u64::from(req.wait_ms))
                .await
                .map_err(detail)?;
            let batches = page
                .batches
                .into_iter()
                .map(|batch| {
                    let key = batch
                        .messages
                        .first()
                        .map(|m| m.key.clone())
                        .unwrap_or_default();
                    let messages = batch
                        .messages
                        .into_iter()
                        .map(|m| StreamMessage {
                            seq: m.seq,
                            timestamp: m.timestamp,
                            payload: m.payload,
                        })
                        .collect();
                    FetchBatch {
                        receipt: bytes::Bytes::copy_from_slice(&batch.receipt),
                        key,
                        messages,
                    }
                })
                .collect();
            Ok(Payload::Fetch(FetchResponse {
                lease_ms: page.lease_ms,
                batches,
            }))
        }
        Op::JoinGroup(req) => {
            let session_id = require_session(&conn.session, &req.session_id)?;
            let joined = engine
                .stream
                .join_group(&req.stream, &req.group, session_id)
                .await
                .map_err(detail)?;
            Ok(Payload::JoinGroup(JoinGroupResponse {
                ack_floor: joined.ack_floor,
                epoch: bytes::Bytes::copy_from_slice(&joined.epoch),
                consumer_id: joined.consumer_id,
            }))
        }
        Op::UpdateBatch(req) => {
            let identity = identity(&conn.session, &req.identity)?;
            let update = s::BatchUpdate {
                receipt: uuid16(&req.receipt, "receipt")?,
                completed: req.completed,
                disposition: disposition(req.disposition)?,
            };
            engine
                .stream
                .update_batch(&req.stream, &req.group, &identity, update)
                .await
                .map_err(detail)?;
            Ok(Payload::UpdateBatch(UpdateBatchResponse {}))
        }
        Op::UpdateBatches(req) => {
            let identity = identity(&conn.session, &req.identity)?;
            if req.updates.len() > STREAM_MAX_FETCH_BATCH_SIZE {
                return Err(invalid(format!(
                    "update batch count {} exceeds {STREAM_MAX_FETCH_BATCH_SIZE}",
                    req.updates.len()
                )));
            }
            let mut updates = Vec::with_capacity(req.updates.len());
            for raw in req.updates {
                updates.push(batch_update(raw)?);
            }
            let failures = engine
                .stream
                .update_batches(&req.stream, &req.group, &identity, updates)
                .await
                .map_err(detail)?;
            let failures = failures
                .into_iter()
                .map(|(receipt, kind)| UpdateFailure {
                    receipt: bytes::Bytes::copy_from_slice(&receipt),
                    code: match kind {
                        BrokerErrorKind::InvalidArgument => UpdateFailureCode::InvalidArgument,
                        _ => UpdateFailureCode::Fenced,
                    },
                })
                .collect();
            Ok(Payload::UpdateBatches(UpdateBatchesResponse { failures }))
        }
        Op::Seek(req) => {
            let target = match req.target {
                SeekTarget::Beginning => s::options::SeekTarget::Beginning,
                SeekTarget::End => s::options::SeekTarget::End,
                _ => return Err(invalid("invalid seek target")),
            };
            engine
                .stream
                .seek(&req.stream, &req.group, target)
                .await
                .map_err(detail)?;
            Ok(Payload::Seek(SeekResponse {}))
        }
        Op::StreamExists(req) => Ok(Payload::StreamExists(StreamExistsResponse {
            exists: engine.stream.exists(&req.stream).await.map_err(detail)?,
        })),
        Op::DescribeStream(req) => {
            let definition = engine.stream.describe(&req.stream).await.map_err(detail)?;
            Ok(Payload::DescribeStream(DescribeStreamResponse {
                definition: stream_def(&definition),
            }))
        }
        Op::DeleteStream(req) => {
            engine.stream.delete_stream(req.stream).await.map_err(detail)?;
            Ok(Payload::DeleteStream(DeleteStreamResponse {}))
        }
        Op::LeaveGroup(req) => {
            let identity = identity(&conn.session, &req.identity)?;
            engine
                .stream
                .leave_group(&req.stream, &req.group, &identity)
                .await
                .map_err(detail)?;
            Ok(Payload::LeaveGroup(LeaveGroupResponse {}))
        }
        Op::PeekDls(req) => {
            let entries = engine
                .stream
                .peek_dls(&req.stream, &req.group, req.limit as usize, req.offset as usize)
                .await
                .map_err(detail)?;
            let entries = entries
                .into_iter()
                .map(|entry| DlsEntry {
                    seq: entry.seq,
                    reason: entry.reason,
                    attempts: entry.attempts,
                    key: entry.key,
                })
                .collect();
            Ok(Payload::PeekDls(PeekDlsResponse { entries }))
        }
        Op::MoveToStream(req) => {
            engine
                .stream
                .move_to_stream(&req.stream, &req.group, req.seq)
                .await
                .map_err(detail)?;
            Ok(Payload::MoveToStream(MoveToStreamResponse {}))
        }
        Op::DeleteDls(req) => {
            engine
                .stream
                .delete_dls(&req.stream, &req.group, req.seq)
                .await
                .map_err(detail)?;
            Ok(Payload::DeleteDls(DeleteDlsResponse {}))
        }
        Op::PurgeDls(req) => {
            let purged = engine
                .stream
                .purge_dls(&req.stream, &req.group)
                .await
                .map_err(detail)?;
            Ok(Payload::PurgeDls(PurgeDlsResponse {
                purged: purged as u32,
            }))
        }
    }
}

// --- helpers ---------------------------------------------------------------

fn queue_def(definition: &q::QueueDefinition) -> QueueDefinition {
    QueueDefinition {
        name: definition.name.clone(),
        visibility_timeout_ms: definition.config.visibility_timeout_ms,
        max_deliveries: definition.config.max_deliveries,
    }
}

fn stream_def(definition: &s::StreamDefinition) -> StreamDefinition {
    StreamDefinition {
        name: definition.name.clone(),
        retention_max_age_ms: definition.config.retention.max_age_ms,
        retention_max_bytes: definition.config.retention.max_bytes,
        max_ack_pending: definition.config.max_ack_pending as u64,
        max_ack_pending_bytes: definition.config.max_ack_pending_bytes as u64,
        ack_wait_ms: definition.config.ack_wait_ms as u64,
        max_deliveries: definition.config.max_deliveries,
    }
}

fn disposition(raw: BatchDisposition) -> Result<s::BatchDisposition, ErrorDetail> {
    match raw {
        BatchDisposition::Checkpoint => Ok(s::BatchDisposition::Checkpoint),
        BatchDisposition::Retry => Ok(s::BatchDisposition::Retry),
        BatchDisposition::Release => Ok(s::BatchDisposition::Release),
        _ => Err(invalid("invalid batch disposition")),
    }
}

fn batch_update(raw: BatchUpdate) -> Result<s::BatchUpdate, ErrorDetail> {
    Ok(s::BatchUpdate {
        receipt: uuid16(&raw.receipt, "receipt")?,
        completed: raw.completed,
        disposition: disposition(raw.disposition)?,
    })
}
