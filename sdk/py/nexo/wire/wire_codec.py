"""AUTO-GENERATED from protocol.json by scripts/gen-wire.mjs — DO NOT EDIT."""
from __future__ import annotations

import struct

from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, Callable, Optional

from ..errors import ProtocolError

class Cursor:
    __slots__ = ("buf", "offset")

    def __init__(self, buf: bytes, offset: int = 0) -> None:
        self.buf = buf
        self.offset = offset

    def _need(self, length: int) -> None:
        if self.offset + length > len(self.buf):
            raise ProtocolError(
                f"Payload too short: need {length} bytes at offset {self.offset}"
            )

    def read_u8(self) -> int:
        self._need(1)
        v = self.buf[self.offset]
        self.offset += 1
        return v

    def read_bool(self) -> bool:
        return self.read_u8() != 0

    def read_u16(self) -> int:
        self._need(2)
        v = struct.unpack_from(">H", self.buf, self.offset)[0]
        self.offset += 2
        return v

    def read_u32(self) -> int:
        self._need(4)
        v = struct.unpack_from(">I", self.buf, self.offset)[0]
        self.offset += 4
        return v

    def read_u64(self) -> int:
        self._need(8)
        v = struct.unpack_from(">Q", self.buf, self.offset)[0]
        self.offset += 8
        return v

    def read_i32(self) -> int:
        self._need(4)
        v = struct.unpack_from(">i", self.buf, self.offset)[0]
        self.offset += 4
        return v

    def read_i64(self) -> int:
        self._need(8)
        v = struct.unpack_from(">q", self.buf, self.offset)[0]
        self.offset += 8
        return v

    def read_bytes(self, length: int) -> bytes:
        self._need(length)
        v = self.buf[self.offset : self.offset + length]
        self.offset += length
        return v

    def read_block(self) -> bytes:
        """Length-prefixed (u32 BE) byte block."""
        return self.read_bytes(self.read_u32())

    def read_string(self) -> str:
        """Length-prefixed (u32 BE) UTF-8 string."""
        length = self.read_u32()
        self._need(length)
        s = self.buf[self.offset : self.offset + length].decode("utf-8")
        self.offset += length
        return s

    def read_remaining(self) -> bytes:
        v = self.buf[self.offset :]
        self.offset = len(self.buf)
        return v


class Writer:
    __slots__ = ("buf",)

    def __init__(self) -> None:
        self.buf = bytearray()

    def put_u8(self, v: int) -> "Writer":
        self.buf.append(v & 0xFF)
        return self

    def put_bool(self, v: bool) -> "Writer":
        return self.put_u8(1 if v else 0)

    def put_u16(self, v: int) -> "Writer":
        self.buf += struct.pack(">H", v)
        return self

    def put_u32(self, v: int) -> "Writer":
        self.buf += struct.pack(">I", v)
        return self

    def put_u64(self, v: int) -> "Writer":
        self.buf += struct.pack(">Q", v)
        return self

    def put_i32(self, v: int) -> "Writer":
        self.buf += struct.pack(">i", v)
        return self

    def put_i64(self, v: int) -> "Writer":
        self.buf += struct.pack(">q", v)
        return self

    def put_raw(self, v: bytes) -> "Writer":
        self.buf += v
        return self

    def put_bytes(self, v: bytes) -> "Writer":
        """Length-prefixed (u32 BE) byte block."""
        return self.put_u32(len(v)).put_raw(v)

    def put_string(self, s: str) -> "Writer":
        """Length-prefixed (u32 BE) UTF-8 string."""
        return self.put_bytes(s.encode("utf-8"))

    def finish(self) -> bytes:
        return bytes(self.buf)

PROTOCOL_VERSION = 14
FRAME_HEADER_SIZE = 11
META_OK = 0
META_ERROR = 1

class FrameType(IntEnum):
    REQUEST = 1
    RESPONSE = 2
    PUSH_PUBSUB = 3

FRAME_TYPE_REQUEST = FrameType.REQUEST
FRAME_TYPE_RESPONSE = FrameType.RESPONSE
FRAME_TYPE_PUSH_PUBSUB = FrameType.PUSH_PUBSUB

class ProvisionOutcome(IntEnum):
    UNSPECIFIED = 0
    CREATED = 1
    UNCHANGED = 2

PROVISION_OUTCOME_UNSPECIFIED = ProvisionOutcome.UNSPECIFIED
PROVISION_OUTCOME_CREATED = ProvisionOutcome.CREATED
PROVISION_OUTCOME_UNCHANGED = ProvisionOutcome.UNCHANGED

class NexoErrorCode(IntEnum):
    UNSPECIFIED = 0
    INTERNAL = 1
    INVALID_ARGUMENT = 2
    RESOURCE_NOT_FOUND = 3
    RESOURCE_CONFIG_CONFLICT = 4
    NOT_AUTHORIZED = 5
    FENCED = 6
    NOT_MEMBER = 7
    SLOW_CONSUMER = 8
    STORAGE_ERROR = 9
    NO_SESSION = 10

NEXO_ERROR_CODE_UNSPECIFIED = NexoErrorCode.UNSPECIFIED
NEXO_ERROR_CODE_INTERNAL = NexoErrorCode.INTERNAL
NEXO_ERROR_CODE_INVALID_ARGUMENT = NexoErrorCode.INVALID_ARGUMENT
NEXO_ERROR_CODE_RESOURCE_NOT_FOUND = NexoErrorCode.RESOURCE_NOT_FOUND
NEXO_ERROR_CODE_RESOURCE_CONFIG_CONFLICT = NexoErrorCode.RESOURCE_CONFIG_CONFLICT
NEXO_ERROR_CODE_NOT_AUTHORIZED = NexoErrorCode.NOT_AUTHORIZED
NEXO_ERROR_CODE_FENCED = NexoErrorCode.FENCED
NEXO_ERROR_CODE_NOT_MEMBER = NexoErrorCode.NOT_MEMBER
NEXO_ERROR_CODE_SLOW_CONSUMER = NexoErrorCode.SLOW_CONSUMER
NEXO_ERROR_CODE_STORAGE_ERROR = NexoErrorCode.STORAGE_ERROR
NEXO_ERROR_CODE_NO_SESSION = NexoErrorCode.NO_SESSION

class BatchDisposition(IntEnum):
    UNSPECIFIED = 0
    CHECKPOINT = 1
    RETRY = 2
    RELEASE = 3

BATCH_DISPOSITION_UNSPECIFIED = BatchDisposition.UNSPECIFIED
BATCH_DISPOSITION_CHECKPOINT = BatchDisposition.CHECKPOINT
BATCH_DISPOSITION_RETRY = BatchDisposition.RETRY
BATCH_DISPOSITION_RELEASE = BatchDisposition.RELEASE

class UpdateFailureCode(IntEnum):
    UNSPECIFIED = 0
    INVALID_ARGUMENT = 1
    FENCED = 2

UPDATE_FAILURE_CODE_UNSPECIFIED = UpdateFailureCode.UNSPECIFIED
UPDATE_FAILURE_CODE_INVALID_ARGUMENT = UpdateFailureCode.INVALID_ARGUMENT
UPDATE_FAILURE_CODE_FENCED = UpdateFailureCode.FENCED

class SeekTarget(IntEnum):
    UNSPECIFIED = 0
    BEGINNING = 1
    END = 2

SEEK_TARGET_UNSPECIFIED = SeekTarget.UNSPECIFIED
SEEK_TARGET_BEGINNING = SeekTarget.BEGINNING
SEEK_TARGET_END = SeekTarget.END

@dataclass
class FrameHeader:
    version: int = 0
    frame_type: "FrameType" = FrameType.REQUEST
    meta: int = 0
    correlation_id: int = 0
    payload_len: int = 0

@dataclass
class ErrorDetail:
    code: "NexoErrorCode" = NexoErrorCode.UNSPECIFIED
    details: bytes = b""
    message: str = ""

@dataclass
class SessionHello:
    session_id: str = ""

@dataclass
class SessionReady:
    pass

@dataclass
class MapSetRequest:
    key: str = ""
    value: bytes = b""
    ttl_seconds: Optional[int] = None

@dataclass
class MapSetResponse:
    pass

@dataclass
class MapGetRequest:
    key: str = ""

@dataclass
class MapGetResponse:
    value: Optional[bytes] = None

@dataclass
class MapDeleteRequest:
    key: str = ""

@dataclass
class MapDeleteResponse:
    pass

@dataclass
class MapIncrementRequest:
    key: str = ""
    delta: int = 0

@dataclass
class MapIncrementResponse:
    value: int = 0

@dataclass
class MapClearAllRequest:
    pass

@dataclass
class MapClearAllResponse:
    deleted: int = 0

@dataclass
class MapClearPrefixRequest:
    prefix: str = ""

@dataclass
class MapClearPrefixResponse:
    deleted: int = 0

@dataclass
class QueueDefinition:
    name: str = ""
    visibility_timeout_ms: int = 0
    max_deliveries: int = 0

@dataclass
class CreateQueueRequest:
    queue: str = ""
    visibility_timeout_ms: Optional[int] = None
    max_deliveries: Optional[int] = None

@dataclass
class CreateQueueResponse:
    outcome: "ProvisionOutcome" = ProvisionOutcome.UNSPECIFIED
    definition: "QueueDefinition" = field(default_factory=QueueDefinition)

@dataclass
class PushItem:
    payload: bytes = b""
    priority: Optional[int] = None

@dataclass
class PushRequest:
    queue: str = ""
    items: list["PushItem"] = field(default_factory=list)

@dataclass
class PushResponse:
    pass

@dataclass
class QueueMessage:
    id: bytes = b""
    delivery_token: int = 0
    payload: bytes = b""

@dataclass
class ConsumeRequest:
    queue: str = ""
    batch_size: int = 0
    wait_ms: int = 0

@dataclass
class ConsumeResponse:
    messages: list["QueueMessage"] = field(default_factory=list)

@dataclass
class AckRequest:
    queue: str = ""
    id: bytes = b""
    delivery_token: int = 0

@dataclass
class AckResponse:
    found: bool = False

@dataclass
class NackRequest:
    queue: str = ""
    id: bytes = b""
    delivery_token: int = 0
    reason: str = ""

@dataclass
class NackResponse:
    found: bool = False

@dataclass
class QueueLease:
    id: bytes = b""
    delivery_token: int = 0

@dataclass
class RenewLeasesRequest:
    queue: str = ""
    leases: list["QueueLease"] = field(default_factory=list)

@dataclass
class RenewLeasesResponse:
    renewed: int = 0

@dataclass
class StopWaitingRequest:
    pass

@dataclass
class StopWaitingResponse:
    pass

@dataclass
class QueueExistsRequest:
    queue: str = ""

@dataclass
class QueueExistsResponse:
    exists: bool = False

@dataclass
class DescribeQueueRequest:
    queue: str = ""

@dataclass
class DescribeQueueResponse:
    definition: "QueueDefinition" = field(default_factory=QueueDefinition)

@dataclass
class DeleteQueueRequest:
    queue: str = ""

@dataclass
class DeleteQueueResponse:
    pass

@dataclass
class DlqMessage:
    id: bytes = b""
    payload: bytes = b""
    attempts: int = 0
    failure_reason: str = ""

@dataclass
class PeekDlqRequest:
    queue: str = ""
    limit: int = 0
    offset: int = 0

@dataclass
class PeekDlqResponse:
    total: int = 0
    messages: list["DlqMessage"] = field(default_factory=list)

@dataclass
class MoveToQueueRequest:
    queue: str = ""
    message_id: bytes = b""

@dataclass
class MoveToQueueResponse:
    found: bool = False

@dataclass
class DeleteDlqRequest:
    queue: str = ""
    message_id: bytes = b""

@dataclass
class DeleteDlqResponse:
    found: bool = False

@dataclass
class PurgeDlqRequest:
    queue: str = ""

@dataclass
class PurgeDlqResponse:
    purged: int = 0

@dataclass
class PublishRequest:
    topic: str = ""
    payload: bytes = b""
    retain: bool = False
    clear: bool = False
    ttl_seconds: Optional[int] = None

@dataclass
class PublishResponse:
    recipients: int = 0

@dataclass
class SubscribeRequest:
    session_id: str = ""
    topic: str = ""

@dataclass
class SubscribeResponse:
    pass

@dataclass
class UnsubscribeRequest:
    session_id: str = ""
    topic: str = ""

@dataclass
class UnsubscribeResponse:
    pass

@dataclass
class PubSubMessage:
    topic: str = ""
    payload: bytes = b""
    replay_pattern: Optional[str] = None

@dataclass
class ConsumerIdentity:
    session_id: str = ""
    consumer_id: str = ""
    epoch: bytes = b""

@dataclass
class StreamDefinition:
    name: str = ""
    retention_max_age_ms: Optional[int] = None
    retention_max_bytes: Optional[int] = None
    max_ack_pending: int = 0
    max_ack_pending_bytes: int = 0
    ack_wait_ms: int = 0
    max_deliveries: int = 0

@dataclass
class CreateStreamRequest:
    stream: str = ""
    retention_max_age_ms: Optional[int] = None
    retention_max_bytes: Optional[int] = None

@dataclass
class CreateStreamResponse:
    outcome: "ProvisionOutcome" = ProvisionOutcome.UNSPECIFIED
    definition: "StreamDefinition" = field(default_factory=StreamDefinition)

@dataclass
class StreamPubItem:
    key: bytes = b""
    payload: bytes = b""

@dataclass
class StreamServicePublishRequest:
    stream: str = ""
    items: list["StreamPubItem"] = field(default_factory=list)

@dataclass
class StreamServicePublishResponse:
    seqs: list[int] = field(default_factory=list)

@dataclass
class FetchLimits:
    max_messages: int = 0
    max_key_messages: int = 0
    max_key_batches: int = 0
    max_bytes: int = 0

@dataclass
class FetchRequest:
    stream: str = ""
    group: str = ""
    identity: "ConsumerIdentity" = field(default_factory=ConsumerIdentity)
    limits: "FetchLimits" = field(default_factory=FetchLimits)
    wait_ms: int = 0

@dataclass
class StreamMessage:
    seq: int = 0
    timestamp: int = 0
    payload: bytes = b""

@dataclass
class FetchBatch:
    receipt: bytes = b""
    key: bytes = b""
    messages: list["StreamMessage"] = field(default_factory=list)

@dataclass
class FetchResponse:
    lease_ms: int = 0
    batches: list["FetchBatch"] = field(default_factory=list)

@dataclass
class JoinGroupRequest:
    stream: str = ""
    group: str = ""
    session_id: str = ""

@dataclass
class JoinGroupResponse:
    ack_floor: int = 0
    epoch: bytes = b""
    consumer_id: str = ""

@dataclass
class LeaveGroupRequest:
    stream: str = ""
    group: str = ""
    identity: "ConsumerIdentity" = field(default_factory=ConsumerIdentity)

@dataclass
class LeaveGroupResponse:
    pass

@dataclass
class BatchUpdate:
    receipt: bytes = b""
    completed: int = 0
    disposition: "BatchDisposition" = BatchDisposition.UNSPECIFIED

@dataclass
class UpdateBatchRequest:
    stream: str = ""
    group: str = ""
    identity: "ConsumerIdentity" = field(default_factory=ConsumerIdentity)
    receipt: bytes = b""
    completed: int = 0
    disposition: "BatchDisposition" = BatchDisposition.UNSPECIFIED

@dataclass
class UpdateBatchResponse:
    pass

@dataclass
class UpdateBatchesRequest:
    stream: str = ""
    group: str = ""
    identity: "ConsumerIdentity" = field(default_factory=ConsumerIdentity)
    updates: list["BatchUpdate"] = field(default_factory=list)

@dataclass
class UpdateFailure:
    receipt: bytes = b""
    code: "UpdateFailureCode" = UpdateFailureCode.UNSPECIFIED

@dataclass
class UpdateBatchesResponse:
    failures: list["UpdateFailure"] = field(default_factory=list)

@dataclass
class SeekRequest:
    stream: str = ""
    group: str = ""
    target: "SeekTarget" = SeekTarget.UNSPECIFIED

@dataclass
class SeekResponse:
    pass

@dataclass
class StreamExistsRequest:
    stream: str = ""

@dataclass
class StreamExistsResponse:
    exists: bool = False

@dataclass
class DescribeStreamRequest:
    stream: str = ""

@dataclass
class DescribeStreamResponse:
    definition: "StreamDefinition" = field(default_factory=StreamDefinition)

@dataclass
class DeleteStreamRequest:
    stream: str = ""

@dataclass
class DeleteStreamResponse:
    pass

@dataclass
class DlsEntry:
    seq: int = 0
    reason: str = ""
    attempts: int = 0
    key: bytes = b""

@dataclass
class PeekDlsRequest:
    stream: str = ""
    group: str = ""
    limit: int = 0
    offset: int = 0

@dataclass
class PeekDlsResponse:
    entries: list["DlsEntry"] = field(default_factory=list)

@dataclass
class MoveToStreamRequest:
    stream: str = ""
    group: str = ""
    seq: int = 0

@dataclass
class MoveToStreamResponse:
    pass

@dataclass
class DeleteDlsRequest:
    stream: str = ""
    group: str = ""
    seq: int = 0

@dataclass
class DeleteDlsResponse:
    pass

@dataclass
class PurgeDlsRequest:
    stream: str = ""
    group: str = ""

@dataclass
class PurgeDlsResponse:
    purged: int = 0

def encode_frame_header(w: Writer, v: FrameHeader) -> None:
    w.put_u8(v.version)
    w.put_u8(int(v.frame_type))
    w.put_u8(v.meta)
    w.put_u32(v.correlation_id)
    w.put_u32(v.payload_len)

def decode_frame_header(c: Cursor) -> FrameHeader:
    return FrameHeader(
        version=c.read_u8(),
        frame_type=FrameType(c.read_u8()),
        meta=c.read_u8(),
        correlation_id=c.read_u32(),
        payload_len=c.read_u32(),
    )

def encode_error_detail(w: Writer, v: ErrorDetail) -> None:
    w.put_u8(int(v.code))
    w.put_bytes(v.details)
    w.put_string(v.message)

def decode_error_detail(c: Cursor) -> ErrorDetail:
    return ErrorDetail(
        code=NexoErrorCode(c.read_u8()),
        details=c.read_block(),
        message=c.read_string(),
    )

def encode_session_hello(w: Writer, v: SessionHello) -> None:
    w.put_string(v.session_id)

def decode_session_hello(c: Cursor) -> SessionHello:
    return SessionHello(
        session_id=c.read_string(),
    )

def encode_session_ready(w: Writer, v: SessionReady) -> None:
    return

def decode_session_ready(c: Cursor) -> SessionReady:
    return SessionReady()

def encode_map_set_request(w: Writer, v: MapSetRequest) -> None:
    w.put_string(v.key)
    w.put_bytes(v.value)
    if v.ttl_seconds is not None:
        w.put_u8(1)
        w.put_u64(v.ttl_seconds)
    else:
        w.put_u8(0)

def decode_map_set_request(c: Cursor) -> MapSetRequest:
    return MapSetRequest(
        key=c.read_string(),
        value=c.read_block(),
        ttl_seconds=c.read_u64() if c.read_u8() != 0 else None,
    )

def encode_map_set_response(w: Writer, v: MapSetResponse) -> None:
    return

def decode_map_set_response(c: Cursor) -> MapSetResponse:
    return MapSetResponse()

def encode_map_get_request(w: Writer, v: MapGetRequest) -> None:
    w.put_string(v.key)

def decode_map_get_request(c: Cursor) -> MapGetRequest:
    return MapGetRequest(
        key=c.read_string(),
    )

def encode_map_get_response(w: Writer, v: MapGetResponse) -> None:
    if v.value is not None:
        w.put_u8(1)
        w.put_bytes(v.value)
    else:
        w.put_u8(0)

def decode_map_get_response(c: Cursor) -> MapGetResponse:
    return MapGetResponse(
        value=c.read_block() if c.read_u8() != 0 else None,
    )

def encode_map_delete_request(w: Writer, v: MapDeleteRequest) -> None:
    w.put_string(v.key)

def decode_map_delete_request(c: Cursor) -> MapDeleteRequest:
    return MapDeleteRequest(
        key=c.read_string(),
    )

def encode_map_delete_response(w: Writer, v: MapDeleteResponse) -> None:
    return

def decode_map_delete_response(c: Cursor) -> MapDeleteResponse:
    return MapDeleteResponse()

def encode_map_increment_request(w: Writer, v: MapIncrementRequest) -> None:
    w.put_string(v.key)
    w.put_i64(v.delta)

def decode_map_increment_request(c: Cursor) -> MapIncrementRequest:
    return MapIncrementRequest(
        key=c.read_string(),
        delta=c.read_i64(),
    )

def encode_map_increment_response(w: Writer, v: MapIncrementResponse) -> None:
    w.put_i64(v.value)

def decode_map_increment_response(c: Cursor) -> MapIncrementResponse:
    return MapIncrementResponse(
        value=c.read_i64(),
    )

def encode_map_clear_all_request(w: Writer, v: MapClearAllRequest) -> None:
    return

def decode_map_clear_all_request(c: Cursor) -> MapClearAllRequest:
    return MapClearAllRequest()

def encode_map_clear_all_response(w: Writer, v: MapClearAllResponse) -> None:
    w.put_u64(v.deleted)

def decode_map_clear_all_response(c: Cursor) -> MapClearAllResponse:
    return MapClearAllResponse(
        deleted=c.read_u64(),
    )

def encode_map_clear_prefix_request(w: Writer, v: MapClearPrefixRequest) -> None:
    w.put_string(v.prefix)

def decode_map_clear_prefix_request(c: Cursor) -> MapClearPrefixRequest:
    return MapClearPrefixRequest(
        prefix=c.read_string(),
    )

def encode_map_clear_prefix_response(w: Writer, v: MapClearPrefixResponse) -> None:
    w.put_u64(v.deleted)

def decode_map_clear_prefix_response(c: Cursor) -> MapClearPrefixResponse:
    return MapClearPrefixResponse(
        deleted=c.read_u64(),
    )

def encode_queue_definition(w: Writer, v: QueueDefinition) -> None:
    w.put_string(v.name)
    w.put_u64(v.visibility_timeout_ms)
    w.put_u32(v.max_deliveries)

def decode_queue_definition(c: Cursor) -> QueueDefinition:
    return QueueDefinition(
        name=c.read_string(),
        visibility_timeout_ms=c.read_u64(),
        max_deliveries=c.read_u32(),
    )

def encode_create_queue_request(w: Writer, v: CreateQueueRequest) -> None:
    w.put_string(v.queue)
    if v.visibility_timeout_ms is not None:
        w.put_u8(1)
        w.put_u64(v.visibility_timeout_ms)
    else:
        w.put_u8(0)
    if v.max_deliveries is not None:
        w.put_u8(1)
        w.put_u32(v.max_deliveries)
    else:
        w.put_u8(0)

def decode_create_queue_request(c: Cursor) -> CreateQueueRequest:
    return CreateQueueRequest(
        queue=c.read_string(),
        visibility_timeout_ms=c.read_u64() if c.read_u8() != 0 else None,
        max_deliveries=c.read_u32() if c.read_u8() != 0 else None,
    )

def encode_create_queue_response(w: Writer, v: CreateQueueResponse) -> None:
    w.put_u8(int(v.outcome))
    encode_queue_definition(w, v.definition)

def decode_create_queue_response(c: Cursor) -> CreateQueueResponse:
    return CreateQueueResponse(
        outcome=ProvisionOutcome(c.read_u8()),
        definition=decode_queue_definition(c),
    )

def encode_push_item(w: Writer, v: PushItem) -> None:
    w.put_bytes(v.payload)
    if v.priority is not None:
        w.put_u8(1)
        w.put_u32(v.priority)
    else:
        w.put_u8(0)

def decode_push_item(c: Cursor) -> PushItem:
    return PushItem(
        payload=c.read_block(),
        priority=c.read_u32() if c.read_u8() != 0 else None,
    )

def encode_push_request(w: Writer, v: PushRequest) -> None:
    w.put_string(v.queue)
    w.put_u32(len(v.items))
    for x in v.items:
        encode_push_item(w, x)

def decode_push_request(c: Cursor) -> PushRequest:
    return PushRequest(
        queue=c.read_string(),
        items=[decode_push_item(c) for _ in range(c.read_u32())],
    )

def encode_push_response(w: Writer, v: PushResponse) -> None:
    return

def decode_push_response(c: Cursor) -> PushResponse:
    return PushResponse()

def encode_queue_message(w: Writer, v: QueueMessage) -> None:
    w.put_bytes(v.id)
    w.put_u64(v.delivery_token)
    w.put_bytes(v.payload)

def decode_queue_message(c: Cursor) -> QueueMessage:
    return QueueMessage(
        id=c.read_block(),
        delivery_token=c.read_u64(),
        payload=c.read_block(),
    )

def encode_consume_request(w: Writer, v: ConsumeRequest) -> None:
    w.put_string(v.queue)
    w.put_u32(v.batch_size)
    w.put_u32(v.wait_ms)

def decode_consume_request(c: Cursor) -> ConsumeRequest:
    return ConsumeRequest(
        queue=c.read_string(),
        batch_size=c.read_u32(),
        wait_ms=c.read_u32(),
    )

def encode_consume_response(w: Writer, v: ConsumeResponse) -> None:
    w.put_u32(len(v.messages))
    for x in v.messages:
        encode_queue_message(w, x)

def decode_consume_response(c: Cursor) -> ConsumeResponse:
    return ConsumeResponse(
        messages=[decode_queue_message(c) for _ in range(c.read_u32())],
    )

def encode_ack_request(w: Writer, v: AckRequest) -> None:
    w.put_string(v.queue)
    w.put_bytes(v.id)
    w.put_u64(v.delivery_token)

def decode_ack_request(c: Cursor) -> AckRequest:
    return AckRequest(
        queue=c.read_string(),
        id=c.read_block(),
        delivery_token=c.read_u64(),
    )

def encode_ack_response(w: Writer, v: AckResponse) -> None:
    w.put_bool(v.found)

def decode_ack_response(c: Cursor) -> AckResponse:
    return AckResponse(
        found=c.read_bool(),
    )

def encode_nack_request(w: Writer, v: NackRequest) -> None:
    w.put_string(v.queue)
    w.put_bytes(v.id)
    w.put_u64(v.delivery_token)
    w.put_string(v.reason)

def decode_nack_request(c: Cursor) -> NackRequest:
    return NackRequest(
        queue=c.read_string(),
        id=c.read_block(),
        delivery_token=c.read_u64(),
        reason=c.read_string(),
    )

def encode_nack_response(w: Writer, v: NackResponse) -> None:
    w.put_bool(v.found)

def decode_nack_response(c: Cursor) -> NackResponse:
    return NackResponse(
        found=c.read_bool(),
    )

def encode_queue_lease(w: Writer, v: QueueLease) -> None:
    w.put_bytes(v.id)
    w.put_u64(v.delivery_token)

def decode_queue_lease(c: Cursor) -> QueueLease:
    return QueueLease(
        id=c.read_block(),
        delivery_token=c.read_u64(),
    )

def encode_renew_leases_request(w: Writer, v: RenewLeasesRequest) -> None:
    w.put_string(v.queue)
    w.put_u32(len(v.leases))
    for x in v.leases:
        encode_queue_lease(w, x)

def decode_renew_leases_request(c: Cursor) -> RenewLeasesRequest:
    return RenewLeasesRequest(
        queue=c.read_string(),
        leases=[decode_queue_lease(c) for _ in range(c.read_u32())],
    )

def encode_renew_leases_response(w: Writer, v: RenewLeasesResponse) -> None:
    w.put_u32(v.renewed)

def decode_renew_leases_response(c: Cursor) -> RenewLeasesResponse:
    return RenewLeasesResponse(
        renewed=c.read_u32(),
    )

def encode_stop_waiting_request(w: Writer, v: StopWaitingRequest) -> None:
    return

def decode_stop_waiting_request(c: Cursor) -> StopWaitingRequest:
    return StopWaitingRequest()

def encode_stop_waiting_response(w: Writer, v: StopWaitingResponse) -> None:
    return

def decode_stop_waiting_response(c: Cursor) -> StopWaitingResponse:
    return StopWaitingResponse()

def encode_queue_exists_request(w: Writer, v: QueueExistsRequest) -> None:
    w.put_string(v.queue)

def decode_queue_exists_request(c: Cursor) -> QueueExistsRequest:
    return QueueExistsRequest(
        queue=c.read_string(),
    )

def encode_queue_exists_response(w: Writer, v: QueueExistsResponse) -> None:
    w.put_bool(v.exists)

def decode_queue_exists_response(c: Cursor) -> QueueExistsResponse:
    return QueueExistsResponse(
        exists=c.read_bool(),
    )

def encode_describe_queue_request(w: Writer, v: DescribeQueueRequest) -> None:
    w.put_string(v.queue)

def decode_describe_queue_request(c: Cursor) -> DescribeQueueRequest:
    return DescribeQueueRequest(
        queue=c.read_string(),
    )

def encode_describe_queue_response(w: Writer, v: DescribeQueueResponse) -> None:
    encode_queue_definition(w, v.definition)

def decode_describe_queue_response(c: Cursor) -> DescribeQueueResponse:
    return DescribeQueueResponse(
        definition=decode_queue_definition(c),
    )

def encode_delete_queue_request(w: Writer, v: DeleteQueueRequest) -> None:
    w.put_string(v.queue)

def decode_delete_queue_request(c: Cursor) -> DeleteQueueRequest:
    return DeleteQueueRequest(
        queue=c.read_string(),
    )

def encode_delete_queue_response(w: Writer, v: DeleteQueueResponse) -> None:
    return

def decode_delete_queue_response(c: Cursor) -> DeleteQueueResponse:
    return DeleteQueueResponse()

def encode_dlq_message(w: Writer, v: DlqMessage) -> None:
    w.put_bytes(v.id)
    w.put_bytes(v.payload)
    w.put_u32(v.attempts)
    w.put_string(v.failure_reason)

def decode_dlq_message(c: Cursor) -> DlqMessage:
    return DlqMessage(
        id=c.read_block(),
        payload=c.read_block(),
        attempts=c.read_u32(),
        failure_reason=c.read_string(),
    )

def encode_peek_dlq_request(w: Writer, v: PeekDlqRequest) -> None:
    w.put_string(v.queue)
    w.put_u32(v.limit)
    w.put_u32(v.offset)

def decode_peek_dlq_request(c: Cursor) -> PeekDlqRequest:
    return PeekDlqRequest(
        queue=c.read_string(),
        limit=c.read_u32(),
        offset=c.read_u32(),
    )

def encode_peek_dlq_response(w: Writer, v: PeekDlqResponse) -> None:
    w.put_u32(v.total)
    w.put_u32(len(v.messages))
    for x in v.messages:
        encode_dlq_message(w, x)

def decode_peek_dlq_response(c: Cursor) -> PeekDlqResponse:
    return PeekDlqResponse(
        total=c.read_u32(),
        messages=[decode_dlq_message(c) for _ in range(c.read_u32())],
    )

def encode_move_to_queue_request(w: Writer, v: MoveToQueueRequest) -> None:
    w.put_string(v.queue)
    w.put_bytes(v.message_id)

def decode_move_to_queue_request(c: Cursor) -> MoveToQueueRequest:
    return MoveToQueueRequest(
        queue=c.read_string(),
        message_id=c.read_block(),
    )

def encode_move_to_queue_response(w: Writer, v: MoveToQueueResponse) -> None:
    w.put_bool(v.found)

def decode_move_to_queue_response(c: Cursor) -> MoveToQueueResponse:
    return MoveToQueueResponse(
        found=c.read_bool(),
    )

def encode_delete_dlq_request(w: Writer, v: DeleteDlqRequest) -> None:
    w.put_string(v.queue)
    w.put_bytes(v.message_id)

def decode_delete_dlq_request(c: Cursor) -> DeleteDlqRequest:
    return DeleteDlqRequest(
        queue=c.read_string(),
        message_id=c.read_block(),
    )

def encode_delete_dlq_response(w: Writer, v: DeleteDlqResponse) -> None:
    w.put_bool(v.found)

def decode_delete_dlq_response(c: Cursor) -> DeleteDlqResponse:
    return DeleteDlqResponse(
        found=c.read_bool(),
    )

def encode_purge_dlq_request(w: Writer, v: PurgeDlqRequest) -> None:
    w.put_string(v.queue)

def decode_purge_dlq_request(c: Cursor) -> PurgeDlqRequest:
    return PurgeDlqRequest(
        queue=c.read_string(),
    )

def encode_purge_dlq_response(w: Writer, v: PurgeDlqResponse) -> None:
    w.put_u32(v.purged)

def decode_purge_dlq_response(c: Cursor) -> PurgeDlqResponse:
    return PurgeDlqResponse(
        purged=c.read_u32(),
    )

def encode_publish_request(w: Writer, v: PublishRequest) -> None:
    w.put_string(v.topic)
    w.put_bytes(v.payload)
    w.put_bool(v.retain)
    w.put_bool(v.clear)
    if v.ttl_seconds is not None:
        w.put_u8(1)
        w.put_u32(v.ttl_seconds)
    else:
        w.put_u8(0)

def decode_publish_request(c: Cursor) -> PublishRequest:
    return PublishRequest(
        topic=c.read_string(),
        payload=c.read_block(),
        retain=c.read_bool(),
        clear=c.read_bool(),
        ttl_seconds=c.read_u32() if c.read_u8() != 0 else None,
    )

def encode_publish_response(w: Writer, v: PublishResponse) -> None:
    w.put_u32(v.recipients)

def decode_publish_response(c: Cursor) -> PublishResponse:
    return PublishResponse(
        recipients=c.read_u32(),
    )

def encode_subscribe_request(w: Writer, v: SubscribeRequest) -> None:
    w.put_string(v.session_id)
    w.put_string(v.topic)

def decode_subscribe_request(c: Cursor) -> SubscribeRequest:
    return SubscribeRequest(
        session_id=c.read_string(),
        topic=c.read_string(),
    )

def encode_subscribe_response(w: Writer, v: SubscribeResponse) -> None:
    return

def decode_subscribe_response(c: Cursor) -> SubscribeResponse:
    return SubscribeResponse()

def encode_unsubscribe_request(w: Writer, v: UnsubscribeRequest) -> None:
    w.put_string(v.session_id)
    w.put_string(v.topic)

def decode_unsubscribe_request(c: Cursor) -> UnsubscribeRequest:
    return UnsubscribeRequest(
        session_id=c.read_string(),
        topic=c.read_string(),
    )

def encode_unsubscribe_response(w: Writer, v: UnsubscribeResponse) -> None:
    return

def decode_unsubscribe_response(c: Cursor) -> UnsubscribeResponse:
    return UnsubscribeResponse()

def encode_pub_sub_message(w: Writer, v: PubSubMessage) -> None:
    w.put_string(v.topic)
    w.put_bytes(v.payload)
    if v.replay_pattern is not None:
        w.put_u8(1)
        w.put_string(v.replay_pattern)
    else:
        w.put_u8(0)

def decode_pub_sub_message(c: Cursor) -> PubSubMessage:
    return PubSubMessage(
        topic=c.read_string(),
        payload=c.read_block(),
        replay_pattern=c.read_string() if c.read_u8() != 0 else None,
    )

def encode_consumer_identity(w: Writer, v: ConsumerIdentity) -> None:
    w.put_string(v.session_id)
    w.put_string(v.consumer_id)
    w.put_bytes(v.epoch)

def decode_consumer_identity(c: Cursor) -> ConsumerIdentity:
    return ConsumerIdentity(
        session_id=c.read_string(),
        consumer_id=c.read_string(),
        epoch=c.read_block(),
    )

def encode_stream_definition(w: Writer, v: StreamDefinition) -> None:
    w.put_string(v.name)
    if v.retention_max_age_ms is not None:
        w.put_u8(1)
        w.put_u64(v.retention_max_age_ms)
    else:
        w.put_u8(0)
    if v.retention_max_bytes is not None:
        w.put_u8(1)
        w.put_u64(v.retention_max_bytes)
    else:
        w.put_u8(0)
    w.put_u64(v.max_ack_pending)
    w.put_u64(v.max_ack_pending_bytes)
    w.put_u64(v.ack_wait_ms)
    w.put_u32(v.max_deliveries)

def decode_stream_definition(c: Cursor) -> StreamDefinition:
    return StreamDefinition(
        name=c.read_string(),
        retention_max_age_ms=c.read_u64() if c.read_u8() != 0 else None,
        retention_max_bytes=c.read_u64() if c.read_u8() != 0 else None,
        max_ack_pending=c.read_u64(),
        max_ack_pending_bytes=c.read_u64(),
        ack_wait_ms=c.read_u64(),
        max_deliveries=c.read_u32(),
    )

def encode_create_stream_request(w: Writer, v: CreateStreamRequest) -> None:
    w.put_string(v.stream)
    if v.retention_max_age_ms is not None:
        w.put_u8(1)
        w.put_u64(v.retention_max_age_ms)
    else:
        w.put_u8(0)
    if v.retention_max_bytes is not None:
        w.put_u8(1)
        w.put_u64(v.retention_max_bytes)
    else:
        w.put_u8(0)

def decode_create_stream_request(c: Cursor) -> CreateStreamRequest:
    return CreateStreamRequest(
        stream=c.read_string(),
        retention_max_age_ms=c.read_u64() if c.read_u8() != 0 else None,
        retention_max_bytes=c.read_u64() if c.read_u8() != 0 else None,
    )

def encode_create_stream_response(w: Writer, v: CreateStreamResponse) -> None:
    w.put_u8(int(v.outcome))
    encode_stream_definition(w, v.definition)

def decode_create_stream_response(c: Cursor) -> CreateStreamResponse:
    return CreateStreamResponse(
        outcome=ProvisionOutcome(c.read_u8()),
        definition=decode_stream_definition(c),
    )

def encode_stream_pub_item(w: Writer, v: StreamPubItem) -> None:
    w.put_bytes(v.key)
    w.put_bytes(v.payload)

def decode_stream_pub_item(c: Cursor) -> StreamPubItem:
    return StreamPubItem(
        key=c.read_block(),
        payload=c.read_block(),
    )

def encode_stream_service_publish_request(w: Writer, v: StreamServicePublishRequest) -> None:
    w.put_string(v.stream)
    w.put_u32(len(v.items))
    for x in v.items:
        encode_stream_pub_item(w, x)

def decode_stream_service_publish_request(c: Cursor) -> StreamServicePublishRequest:
    return StreamServicePublishRequest(
        stream=c.read_string(),
        items=[decode_stream_pub_item(c) for _ in range(c.read_u32())],
    )

def encode_stream_service_publish_response(w: Writer, v: StreamServicePublishResponse) -> None:
    w.put_u32(len(v.seqs))
    for x in v.seqs:
        w.put_u64(x)

def decode_stream_service_publish_response(c: Cursor) -> StreamServicePublishResponse:
    return StreamServicePublishResponse(
        seqs=[c.read_u64() for _ in range(c.read_u32())],
    )

def encode_fetch_limits(w: Writer, v: FetchLimits) -> None:
    w.put_u32(v.max_messages)
    w.put_u32(v.max_key_messages)
    w.put_u32(v.max_key_batches)
    w.put_u32(v.max_bytes)

def decode_fetch_limits(c: Cursor) -> FetchLimits:
    return FetchLimits(
        max_messages=c.read_u32(),
        max_key_messages=c.read_u32(),
        max_key_batches=c.read_u32(),
        max_bytes=c.read_u32(),
    )

def encode_fetch_request(w: Writer, v: FetchRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    encode_consumer_identity(w, v.identity)
    encode_fetch_limits(w, v.limits)
    w.put_u32(v.wait_ms)

def decode_fetch_request(c: Cursor) -> FetchRequest:
    return FetchRequest(
        stream=c.read_string(),
        group=c.read_string(),
        identity=decode_consumer_identity(c),
        limits=decode_fetch_limits(c),
        wait_ms=c.read_u32(),
    )

def encode_stream_message(w: Writer, v: StreamMessage) -> None:
    w.put_u64(v.seq)
    w.put_u64(v.timestamp)
    w.put_bytes(v.payload)

def decode_stream_message(c: Cursor) -> StreamMessage:
    return StreamMessage(
        seq=c.read_u64(),
        timestamp=c.read_u64(),
        payload=c.read_block(),
    )

def encode_fetch_batch(w: Writer, v: FetchBatch) -> None:
    w.put_bytes(v.receipt)
    w.put_bytes(v.key)
    w.put_u32(len(v.messages))
    for x in v.messages:
        encode_stream_message(w, x)

def decode_fetch_batch(c: Cursor) -> FetchBatch:
    return FetchBatch(
        receipt=c.read_block(),
        key=c.read_block(),
        messages=[decode_stream_message(c) for _ in range(c.read_u32())],
    )

def encode_fetch_response(w: Writer, v: FetchResponse) -> None:
    w.put_u64(v.lease_ms)
    w.put_u32(len(v.batches))
    for x in v.batches:
        encode_fetch_batch(w, x)

def decode_fetch_response(c: Cursor) -> FetchResponse:
    return FetchResponse(
        lease_ms=c.read_u64(),
        batches=[decode_fetch_batch(c) for _ in range(c.read_u32())],
    )

def encode_join_group_request(w: Writer, v: JoinGroupRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    w.put_string(v.session_id)

def decode_join_group_request(c: Cursor) -> JoinGroupRequest:
    return JoinGroupRequest(
        stream=c.read_string(),
        group=c.read_string(),
        session_id=c.read_string(),
    )

def encode_join_group_response(w: Writer, v: JoinGroupResponse) -> None:
    w.put_u64(v.ack_floor)
    w.put_bytes(v.epoch)
    w.put_string(v.consumer_id)

def decode_join_group_response(c: Cursor) -> JoinGroupResponse:
    return JoinGroupResponse(
        ack_floor=c.read_u64(),
        epoch=c.read_block(),
        consumer_id=c.read_string(),
    )

def encode_leave_group_request(w: Writer, v: LeaveGroupRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    encode_consumer_identity(w, v.identity)

def decode_leave_group_request(c: Cursor) -> LeaveGroupRequest:
    return LeaveGroupRequest(
        stream=c.read_string(),
        group=c.read_string(),
        identity=decode_consumer_identity(c),
    )

def encode_leave_group_response(w: Writer, v: LeaveGroupResponse) -> None:
    return

def decode_leave_group_response(c: Cursor) -> LeaveGroupResponse:
    return LeaveGroupResponse()

def encode_batch_update(w: Writer, v: BatchUpdate) -> None:
    w.put_bytes(v.receipt)
    w.put_u32(v.completed)
    w.put_u8(int(v.disposition))

def decode_batch_update(c: Cursor) -> BatchUpdate:
    return BatchUpdate(
        receipt=c.read_block(),
        completed=c.read_u32(),
        disposition=BatchDisposition(c.read_u8()),
    )

def encode_update_batch_request(w: Writer, v: UpdateBatchRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    encode_consumer_identity(w, v.identity)
    w.put_bytes(v.receipt)
    w.put_u32(v.completed)
    w.put_u8(int(v.disposition))

def decode_update_batch_request(c: Cursor) -> UpdateBatchRequest:
    return UpdateBatchRequest(
        stream=c.read_string(),
        group=c.read_string(),
        identity=decode_consumer_identity(c),
        receipt=c.read_block(),
        completed=c.read_u32(),
        disposition=BatchDisposition(c.read_u8()),
    )

def encode_update_batch_response(w: Writer, v: UpdateBatchResponse) -> None:
    return

def decode_update_batch_response(c: Cursor) -> UpdateBatchResponse:
    return UpdateBatchResponse()

def encode_update_batches_request(w: Writer, v: UpdateBatchesRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    encode_consumer_identity(w, v.identity)
    w.put_u32(len(v.updates))
    for x in v.updates:
        encode_batch_update(w, x)

def decode_update_batches_request(c: Cursor) -> UpdateBatchesRequest:
    return UpdateBatchesRequest(
        stream=c.read_string(),
        group=c.read_string(),
        identity=decode_consumer_identity(c),
        updates=[decode_batch_update(c) for _ in range(c.read_u32())],
    )

def encode_update_failure(w: Writer, v: UpdateFailure) -> None:
    w.put_bytes(v.receipt)
    w.put_u8(int(v.code))

def decode_update_failure(c: Cursor) -> UpdateFailure:
    return UpdateFailure(
        receipt=c.read_block(),
        code=UpdateFailureCode(c.read_u8()),
    )

def encode_update_batches_response(w: Writer, v: UpdateBatchesResponse) -> None:
    w.put_u32(len(v.failures))
    for x in v.failures:
        encode_update_failure(w, x)

def decode_update_batches_response(c: Cursor) -> UpdateBatchesResponse:
    return UpdateBatchesResponse(
        failures=[decode_update_failure(c) for _ in range(c.read_u32())],
    )

def encode_seek_request(w: Writer, v: SeekRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    w.put_u8(int(v.target))

def decode_seek_request(c: Cursor) -> SeekRequest:
    return SeekRequest(
        stream=c.read_string(),
        group=c.read_string(),
        target=SeekTarget(c.read_u8()),
    )

def encode_seek_response(w: Writer, v: SeekResponse) -> None:
    return

def decode_seek_response(c: Cursor) -> SeekResponse:
    return SeekResponse()

def encode_stream_exists_request(w: Writer, v: StreamExistsRequest) -> None:
    w.put_string(v.stream)

def decode_stream_exists_request(c: Cursor) -> StreamExistsRequest:
    return StreamExistsRequest(
        stream=c.read_string(),
    )

def encode_stream_exists_response(w: Writer, v: StreamExistsResponse) -> None:
    w.put_bool(v.exists)

def decode_stream_exists_response(c: Cursor) -> StreamExistsResponse:
    return StreamExistsResponse(
        exists=c.read_bool(),
    )

def encode_describe_stream_request(w: Writer, v: DescribeStreamRequest) -> None:
    w.put_string(v.stream)

def decode_describe_stream_request(c: Cursor) -> DescribeStreamRequest:
    return DescribeStreamRequest(
        stream=c.read_string(),
    )

def encode_describe_stream_response(w: Writer, v: DescribeStreamResponse) -> None:
    encode_stream_definition(w, v.definition)

def decode_describe_stream_response(c: Cursor) -> DescribeStreamResponse:
    return DescribeStreamResponse(
        definition=decode_stream_definition(c),
    )

def encode_delete_stream_request(w: Writer, v: DeleteStreamRequest) -> None:
    w.put_string(v.stream)

def decode_delete_stream_request(c: Cursor) -> DeleteStreamRequest:
    return DeleteStreamRequest(
        stream=c.read_string(),
    )

def encode_delete_stream_response(w: Writer, v: DeleteStreamResponse) -> None:
    return

def decode_delete_stream_response(c: Cursor) -> DeleteStreamResponse:
    return DeleteStreamResponse()

def encode_dls_entry(w: Writer, v: DlsEntry) -> None:
    w.put_u64(v.seq)
    w.put_string(v.reason)
    w.put_u32(v.attempts)
    w.put_bytes(v.key)

def decode_dls_entry(c: Cursor) -> DlsEntry:
    return DlsEntry(
        seq=c.read_u64(),
        reason=c.read_string(),
        attempts=c.read_u32(),
        key=c.read_block(),
    )

def encode_peek_dls_request(w: Writer, v: PeekDlsRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    w.put_u32(v.limit)
    w.put_u32(v.offset)

def decode_peek_dls_request(c: Cursor) -> PeekDlsRequest:
    return PeekDlsRequest(
        stream=c.read_string(),
        group=c.read_string(),
        limit=c.read_u32(),
        offset=c.read_u32(),
    )

def encode_peek_dls_response(w: Writer, v: PeekDlsResponse) -> None:
    w.put_u32(len(v.entries))
    for x in v.entries:
        encode_dls_entry(w, x)

def decode_peek_dls_response(c: Cursor) -> PeekDlsResponse:
    return PeekDlsResponse(
        entries=[decode_dls_entry(c) for _ in range(c.read_u32())],
    )

def encode_move_to_stream_request(w: Writer, v: MoveToStreamRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    w.put_u64(v.seq)

def decode_move_to_stream_request(c: Cursor) -> MoveToStreamRequest:
    return MoveToStreamRequest(
        stream=c.read_string(),
        group=c.read_string(),
        seq=c.read_u64(),
    )

def encode_move_to_stream_response(w: Writer, v: MoveToStreamResponse) -> None:
    return

def decode_move_to_stream_response(c: Cursor) -> MoveToStreamResponse:
    return MoveToStreamResponse()

def encode_delete_dls_request(w: Writer, v: DeleteDlsRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)
    w.put_u64(v.seq)

def decode_delete_dls_request(c: Cursor) -> DeleteDlsRequest:
    return DeleteDlsRequest(
        stream=c.read_string(),
        group=c.read_string(),
        seq=c.read_u64(),
    )

def encode_delete_dls_response(w: Writer, v: DeleteDlsResponse) -> None:
    return

def decode_delete_dls_response(c: Cursor) -> DeleteDlsResponse:
    return DeleteDlsResponse()

def encode_purge_dls_request(w: Writer, v: PurgeDlsRequest) -> None:
    w.put_string(v.stream)
    w.put_string(v.group)

def decode_purge_dls_request(c: Cursor) -> PurgeDlsRequest:
    return PurgeDlsRequest(
        stream=c.read_string(),
        group=c.read_string(),
    )

def encode_purge_dls_response(w: Writer, v: PurgeDlsResponse) -> None:
    w.put_u32(v.purged)

def decode_purge_dls_response(c: Cursor) -> PurgeDlsResponse:
    return PurgeDlsResponse(
        purged=c.read_u32(),
    )

OP_IDS = {
    "session_hello": 1,
    "map_set": 10,
    "map_get": 11,
    "map_delete": 12,
    "map_increment": 13,
    "map_clear_all": 14,
    "map_clear_prefix": 15,
    "create_queue": 20,
    "push": 21,
    "consume": 22,
    "ack": 23,
    "nack": 24,
    "queue_exists": 25,
    "describe_queue": 26,
    "delete_queue": 27,
    "peek_dlq": 28,
    "move_to_queue": 29,
    "delete_dlq": 30,
    "purge_dlq": 31,
    "renew_leases": 32,
    "stop_waiting": 33,
    "publish": 40,
    "subscribe": 41,
    "unsubscribe": 42,
    "create_stream": 50,
    "stream_publish": 51,
    "fetch": 52,
    "join_group": 53,
    "update_batch": 54,
    "update_batches": 55,
    "seek": 56,
    "stream_exists": 57,
    "describe_stream": 58,
    "delete_stream": 59,
    "leave_group": 60,
    "peek_dls": 61,
    "move_to_stream": 62,
    "delete_dls": 63,
    "purge_dls": 64,
}

RES_DECODERS = {
    "session_hello": decode_session_ready,
    "map_set": decode_map_set_response,
    "map_get": decode_map_get_response,
    "map_delete": decode_map_delete_response,
    "map_increment": decode_map_increment_response,
    "map_clear_all": decode_map_clear_all_response,
    "map_clear_prefix": decode_map_clear_prefix_response,
    "create_queue": decode_create_queue_response,
    "push": decode_push_response,
    "consume": decode_consume_response,
    "ack": decode_ack_response,
    "nack": decode_nack_response,
    "queue_exists": decode_queue_exists_response,
    "describe_queue": decode_describe_queue_response,
    "delete_queue": decode_delete_queue_response,
    "peek_dlq": decode_peek_dlq_response,
    "move_to_queue": decode_move_to_queue_response,
    "delete_dlq": decode_delete_dlq_response,
    "purge_dlq": decode_purge_dlq_response,
    "renew_leases": decode_renew_leases_response,
    "stop_waiting": decode_stop_waiting_response,
    "publish": decode_publish_response,
    "subscribe": decode_subscribe_response,
    "unsubscribe": decode_unsubscribe_response,
    "create_stream": decode_create_stream_response,
    "stream_publish": decode_stream_service_publish_response,
    "fetch": decode_fetch_response,
    "join_group": decode_join_group_response,
    "update_batch": decode_update_batch_response,
    "update_batches": decode_update_batches_response,
    "seek": decode_seek_response,
    "stream_exists": decode_stream_exists_response,
    "describe_stream": decode_describe_stream_response,
    "delete_stream": decode_delete_stream_response,
    "leave_group": decode_leave_group_response,
    "peek_dls": decode_peek_dls_response,
    "move_to_stream": decode_move_to_stream_response,
    "delete_dls": decode_delete_dls_response,
    "purge_dls": decode_purge_dls_response,
}

TYPE_DECODERS: dict[str, Callable[[Cursor], Any]] = {
    "FrameHeader": decode_frame_header,
    "ErrorDetail": decode_error_detail,
    "SessionHello": decode_session_hello,
    "SessionReady": decode_session_ready,
    "MapSetRequest": decode_map_set_request,
    "MapSetResponse": decode_map_set_response,
    "MapGetRequest": decode_map_get_request,
    "MapGetResponse": decode_map_get_response,
    "MapDeleteRequest": decode_map_delete_request,
    "MapDeleteResponse": decode_map_delete_response,
    "MapIncrementRequest": decode_map_increment_request,
    "MapIncrementResponse": decode_map_increment_response,
    "MapClearAllRequest": decode_map_clear_all_request,
    "MapClearAllResponse": decode_map_clear_all_response,
    "MapClearPrefixRequest": decode_map_clear_prefix_request,
    "MapClearPrefixResponse": decode_map_clear_prefix_response,
    "QueueDefinition": decode_queue_definition,
    "CreateQueueRequest": decode_create_queue_request,
    "CreateQueueResponse": decode_create_queue_response,
    "PushItem": decode_push_item,
    "PushRequest": decode_push_request,
    "PushResponse": decode_push_response,
    "QueueMessage": decode_queue_message,
    "ConsumeRequest": decode_consume_request,
    "ConsumeResponse": decode_consume_response,
    "AckRequest": decode_ack_request,
    "AckResponse": decode_ack_response,
    "NackRequest": decode_nack_request,
    "NackResponse": decode_nack_response,
    "QueueLease": decode_queue_lease,
    "RenewLeasesRequest": decode_renew_leases_request,
    "RenewLeasesResponse": decode_renew_leases_response,
    "StopWaitingRequest": decode_stop_waiting_request,
    "StopWaitingResponse": decode_stop_waiting_response,
    "QueueExistsRequest": decode_queue_exists_request,
    "QueueExistsResponse": decode_queue_exists_response,
    "DescribeQueueRequest": decode_describe_queue_request,
    "DescribeQueueResponse": decode_describe_queue_response,
    "DeleteQueueRequest": decode_delete_queue_request,
    "DeleteQueueResponse": decode_delete_queue_response,
    "DlqMessage": decode_dlq_message,
    "PeekDlqRequest": decode_peek_dlq_request,
    "PeekDlqResponse": decode_peek_dlq_response,
    "MoveToQueueRequest": decode_move_to_queue_request,
    "MoveToQueueResponse": decode_move_to_queue_response,
    "DeleteDlqRequest": decode_delete_dlq_request,
    "DeleteDlqResponse": decode_delete_dlq_response,
    "PurgeDlqRequest": decode_purge_dlq_request,
    "PurgeDlqResponse": decode_purge_dlq_response,
    "PublishRequest": decode_publish_request,
    "PublishResponse": decode_publish_response,
    "SubscribeRequest": decode_subscribe_request,
    "SubscribeResponse": decode_subscribe_response,
    "UnsubscribeRequest": decode_unsubscribe_request,
    "UnsubscribeResponse": decode_unsubscribe_response,
    "PubSubMessage": decode_pub_sub_message,
    "ConsumerIdentity": decode_consumer_identity,
    "StreamDefinition": decode_stream_definition,
    "CreateStreamRequest": decode_create_stream_request,
    "CreateStreamResponse": decode_create_stream_response,
    "StreamPubItem": decode_stream_pub_item,
    "StreamServicePublishRequest": decode_stream_service_publish_request,
    "StreamServicePublishResponse": decode_stream_service_publish_response,
    "FetchLimits": decode_fetch_limits,
    "FetchRequest": decode_fetch_request,
    "StreamMessage": decode_stream_message,
    "FetchBatch": decode_fetch_batch,
    "FetchResponse": decode_fetch_response,
    "JoinGroupRequest": decode_join_group_request,
    "JoinGroupResponse": decode_join_group_response,
    "LeaveGroupRequest": decode_leave_group_request,
    "LeaveGroupResponse": decode_leave_group_response,
    "BatchUpdate": decode_batch_update,
    "UpdateBatchRequest": decode_update_batch_request,
    "UpdateBatchResponse": decode_update_batch_response,
    "UpdateBatchesRequest": decode_update_batches_request,
    "UpdateFailure": decode_update_failure,
    "UpdateBatchesResponse": decode_update_batches_response,
    "SeekRequest": decode_seek_request,
    "SeekResponse": decode_seek_response,
    "StreamExistsRequest": decode_stream_exists_request,
    "StreamExistsResponse": decode_stream_exists_response,
    "DescribeStreamRequest": decode_describe_stream_request,
    "DescribeStreamResponse": decode_describe_stream_response,
    "DeleteStreamRequest": decode_delete_stream_request,
    "DeleteStreamResponse": decode_delete_stream_response,
    "DlsEntry": decode_dls_entry,
    "PeekDlsRequest": decode_peek_dls_request,
    "PeekDlsResponse": decode_peek_dls_response,
    "MoveToStreamRequest": decode_move_to_stream_request,
    "MoveToStreamResponse": decode_move_to_stream_response,
    "DeleteDlsRequest": decode_delete_dls_request,
    "DeleteDlsResponse": decode_delete_dls_response,
    "PurgeDlsRequest": decode_purge_dls_request,
    "PurgeDlsResponse": decode_purge_dls_response,
}

TYPE_ENCODERS: dict[str, Callable[[Writer, Any], None]] = {
    "FrameHeader": encode_frame_header,
    "ErrorDetail": encode_error_detail,
    "SessionHello": encode_session_hello,
    "SessionReady": encode_session_ready,
    "MapSetRequest": encode_map_set_request,
    "MapSetResponse": encode_map_set_response,
    "MapGetRequest": encode_map_get_request,
    "MapGetResponse": encode_map_get_response,
    "MapDeleteRequest": encode_map_delete_request,
    "MapDeleteResponse": encode_map_delete_response,
    "MapIncrementRequest": encode_map_increment_request,
    "MapIncrementResponse": encode_map_increment_response,
    "MapClearAllRequest": encode_map_clear_all_request,
    "MapClearAllResponse": encode_map_clear_all_response,
    "MapClearPrefixRequest": encode_map_clear_prefix_request,
    "MapClearPrefixResponse": encode_map_clear_prefix_response,
    "QueueDefinition": encode_queue_definition,
    "CreateQueueRequest": encode_create_queue_request,
    "CreateQueueResponse": encode_create_queue_response,
    "PushItem": encode_push_item,
    "PushRequest": encode_push_request,
    "PushResponse": encode_push_response,
    "QueueMessage": encode_queue_message,
    "ConsumeRequest": encode_consume_request,
    "ConsumeResponse": encode_consume_response,
    "AckRequest": encode_ack_request,
    "AckResponse": encode_ack_response,
    "NackRequest": encode_nack_request,
    "NackResponse": encode_nack_response,
    "QueueLease": encode_queue_lease,
    "RenewLeasesRequest": encode_renew_leases_request,
    "RenewLeasesResponse": encode_renew_leases_response,
    "StopWaitingRequest": encode_stop_waiting_request,
    "StopWaitingResponse": encode_stop_waiting_response,
    "QueueExistsRequest": encode_queue_exists_request,
    "QueueExistsResponse": encode_queue_exists_response,
    "DescribeQueueRequest": encode_describe_queue_request,
    "DescribeQueueResponse": encode_describe_queue_response,
    "DeleteQueueRequest": encode_delete_queue_request,
    "DeleteQueueResponse": encode_delete_queue_response,
    "DlqMessage": encode_dlq_message,
    "PeekDlqRequest": encode_peek_dlq_request,
    "PeekDlqResponse": encode_peek_dlq_response,
    "MoveToQueueRequest": encode_move_to_queue_request,
    "MoveToQueueResponse": encode_move_to_queue_response,
    "DeleteDlqRequest": encode_delete_dlq_request,
    "DeleteDlqResponse": encode_delete_dlq_response,
    "PurgeDlqRequest": encode_purge_dlq_request,
    "PurgeDlqResponse": encode_purge_dlq_response,
    "PublishRequest": encode_publish_request,
    "PublishResponse": encode_publish_response,
    "SubscribeRequest": encode_subscribe_request,
    "SubscribeResponse": encode_subscribe_response,
    "UnsubscribeRequest": encode_unsubscribe_request,
    "UnsubscribeResponse": encode_unsubscribe_response,
    "PubSubMessage": encode_pub_sub_message,
    "ConsumerIdentity": encode_consumer_identity,
    "StreamDefinition": encode_stream_definition,
    "CreateStreamRequest": encode_create_stream_request,
    "CreateStreamResponse": encode_create_stream_response,
    "StreamPubItem": encode_stream_pub_item,
    "StreamServicePublishRequest": encode_stream_service_publish_request,
    "StreamServicePublishResponse": encode_stream_service_publish_response,
    "FetchLimits": encode_fetch_limits,
    "FetchRequest": encode_fetch_request,
    "StreamMessage": encode_stream_message,
    "FetchBatch": encode_fetch_batch,
    "FetchResponse": encode_fetch_response,
    "JoinGroupRequest": encode_join_group_request,
    "JoinGroupResponse": encode_join_group_response,
    "LeaveGroupRequest": encode_leave_group_request,
    "LeaveGroupResponse": encode_leave_group_response,
    "BatchUpdate": encode_batch_update,
    "UpdateBatchRequest": encode_update_batch_request,
    "UpdateBatchResponse": encode_update_batch_response,
    "UpdateBatchesRequest": encode_update_batches_request,
    "UpdateFailure": encode_update_failure,
    "UpdateBatchesResponse": encode_update_batches_response,
    "SeekRequest": encode_seek_request,
    "SeekResponse": encode_seek_response,
    "StreamExistsRequest": encode_stream_exists_request,
    "StreamExistsResponse": encode_stream_exists_response,
    "DescribeStreamRequest": encode_describe_stream_request,
    "DescribeStreamResponse": encode_describe_stream_response,
    "DeleteStreamRequest": encode_delete_stream_request,
    "DeleteStreamResponse": encode_delete_stream_response,
    "DlsEntry": encode_dls_entry,
    "PeekDlsRequest": encode_peek_dls_request,
    "PeekDlsResponse": encode_peek_dls_response,
    "MoveToStreamRequest": encode_move_to_stream_request,
    "MoveToStreamResponse": encode_move_to_stream_response,
    "DeleteDlsRequest": encode_delete_dls_request,
    "DeleteDlsResponse": encode_delete_dls_response,
    "PurgeDlsRequest": encode_purge_dls_request,
    "PurgeDlsResponse": encode_purge_dls_response,
}

def decode_value(name: str, data: bytes) -> Any:
    return TYPE_DECODERS[name](Cursor(data))

def encode_value(name: str, v: Any) -> bytes:
    w = Writer()
    TYPE_ENCODERS[name](w, v)
    return w.finish()
