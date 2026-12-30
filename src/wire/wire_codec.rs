// AUTO-GENERATED from protocol.json by scripts/gen-wire.mjs — DO NOT EDIT.
//! Positional wire codec primitives: the single place defining the binary
//! layout of every payload field, in both directions.
//!
//! Conventions (writer and cursor MUST stay in sync):
//!   - integers: big-endian (u8 / u16 / u32 / u64 / i64)
//!   - bool: 1 byte (0 / 1)
//!   - string / bytes: u32 BE length prefix + raw bytes (UTF-8 for str)
//!   - optional T: u8 presence flag, then T when set
//!   - repeated T: u32 BE count, then items
//!   - enum: u8 discriminant
//!
//! `PayloadWriter` serializes, `PayloadCursor` parses. The generated
//! `wire_codec` module builds message codecs on top of these.

use bytes::{Buf, BufMut, Bytes, BytesMut};

#[derive(Debug)]
pub enum ParseError {
    Invalid(String),
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for ParseError {}

fn short(what: &str) -> ParseError {
    ParseError::Invalid(format!("Payload too short for {what}"))
}

// ==========================================
// WRITE SIDE
// ==========================================

#[derive(Default)]
pub struct PayloadWriter {
    buf: BytesMut,
}

impl PayloadWriter {
    pub fn new() -> Self {
        Self {
            buf: BytesMut::new(),
        }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(cap),
        }
    }

    pub fn put_u8(&mut self, v: u8) -> &mut Self {
        self.buf.put_u8(v);
        self
    }

    pub fn put_bool(&mut self, v: bool) -> &mut Self {
        self.buf.put_u8(v as u8);
        self
    }

    pub fn put_u32(&mut self, v: u32) -> &mut Self {
        self.buf.put_u32(v);
        self
    }

    pub fn put_u64(&mut self, v: u64) -> &mut Self {
        self.buf.put_u64(v);
        self
    }

    pub fn put_i64(&mut self, v: i64) -> &mut Self {
        self.buf.put_i64(v);
        self
    }

    /// Length-prefixed (u32 BE) byte block.
    pub fn put_bytes(&mut self, bytes: &[u8]) -> &mut Self {
        self.buf.put_u32(bytes.len() as u32);
        self.buf.put_slice(bytes);
        self
    }

    /// Length-prefixed (u32 BE) UTF-8 string.
    pub fn put_str(&mut self, s: &str) -> &mut Self {
        self.put_bytes(s.as_bytes())
    }

    pub fn into_bytes(self) -> Bytes {
        self.buf.freeze()
    }
}

// ==========================================
// READ SIDE
// ==========================================

pub struct PayloadCursor {
    data: Bytes,
}

impl PayloadCursor {
    pub fn new(data: Bytes) -> Self {
        Self { data }
    }

    pub fn has_remaining(&self, len: usize) -> bool {
        self.data.remaining() >= len
    }

    pub fn len(&self) -> usize {
        self.data.remaining()
    }

    pub fn read_u8(&mut self) -> Result<u8, ParseError> {
        if !self.has_remaining(1) {
            return Err(short("u8"));
        }
        Ok(self.data.get_u8())
    }

    pub fn read_bool(&mut self) -> Result<bool, ParseError> {
        Ok(self.read_u8()? != 0)
    }

    pub fn read_u32(&mut self) -> Result<u32, ParseError> {
        if !self.has_remaining(4) {
            return Err(short("u32"));
        }
        Ok(self.data.get_u32())
    }

    pub fn read_u64(&mut self) -> Result<u64, ParseError> {
        if !self.has_remaining(8) {
            return Err(short("u64"));
        }
        Ok(self.data.get_u64())
    }

    pub fn read_i64(&mut self) -> Result<i64, ParseError> {
        if !self.has_remaining(8) {
            return Err(short("i64"));
        }
        Ok(self.data.get_i64())
    }

    pub fn read_bytes(&mut self, len: usize) -> Result<Bytes, ParseError> {
        if !self.has_remaining(len) {
            return Err(ParseError::Invalid(format!(
                "Payload too short: expected {len} bytes"
            )));
        }
        Ok(self.data.copy_to_bytes(len))
    }

    /// Length-prefixed (u32 BE) byte block.
    pub fn read_block(&mut self) -> Result<Bytes, ParseError> {
        let len = self.read_u32()? as usize;
        self.read_bytes(len)
    }

    /// Length-prefixed (u32 BE) UTF-8 string.
    pub fn read_string(&mut self) -> Result<String, ParseError> {
        let chunk = self.read_block()?;
        let s = std::str::from_utf8(&chunk)
            .map_err(|e| ParseError::Invalid(format!("Invalid UTF-8 in string: {e}")))?;
        Ok(s.to_string())
    }

    pub fn read_remaining(&mut self) -> Bytes {
        let len = self.data.remaining();
        self.data.copy_to_bytes(len)
    }
}

pub const PROTOCOL_VERSION: u8 = 14;
pub const FRAME_HEADER_SIZE: usize = 11;
pub const META_OK: u8 = 0;
pub const META_ERROR: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameType {
    Request = 1,
    Response = 2,
    PushPubsub = 3,
}

impl FrameType {
    pub fn from_u8(v: u8) -> Result<Self, ParseError> {
        match v {
            1 => Ok(Self::Request),
            2 => Ok(Self::Response),
            3 => Ok(Self::PushPubsub),
            _ => Err(ParseError::Invalid(format!("unknown FrameType discriminant {v}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProvisionOutcome {
    Unspecified = 0,
    Created = 1,
    Unchanged = 2,
}

impl ProvisionOutcome {
    pub fn from_u8(v: u8) -> Result<Self, ParseError> {
        match v {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::Created),
            2 => Ok(Self::Unchanged),
            _ => Err(ParseError::Invalid(format!("unknown ProvisionOutcome discriminant {v}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NexoErrorCode {
    Unspecified = 0,
    Internal = 1,
    InvalidArgument = 2,
    ResourceNotFound = 3,
    ResourceConfigConflict = 4,
    NotAuthorized = 5,
    Fenced = 6,
    NotMember = 7,
    SlowConsumer = 8,
    StorageError = 9,
    NoSession = 10,
}

impl NexoErrorCode {
    pub fn from_u8(v: u8) -> Result<Self, ParseError> {
        match v {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::Internal),
            2 => Ok(Self::InvalidArgument),
            3 => Ok(Self::ResourceNotFound),
            4 => Ok(Self::ResourceConfigConflict),
            5 => Ok(Self::NotAuthorized),
            6 => Ok(Self::Fenced),
            7 => Ok(Self::NotMember),
            8 => Ok(Self::SlowConsumer),
            9 => Ok(Self::StorageError),
            10 => Ok(Self::NoSession),
            _ => Err(ParseError::Invalid(format!("unknown NexoErrorCode discriminant {v}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchDisposition {
    Unspecified = 0,
    Checkpoint = 1,
    Retry = 2,
    Release = 3,
}

impl BatchDisposition {
    pub fn from_u8(v: u8) -> Result<Self, ParseError> {
        match v {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::Checkpoint),
            2 => Ok(Self::Retry),
            3 => Ok(Self::Release),
            _ => Err(ParseError::Invalid(format!("unknown BatchDisposition discriminant {v}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateFailureCode {
    Unspecified = 0,
    InvalidArgument = 1,
    Fenced = 2,
}

impl UpdateFailureCode {
    pub fn from_u8(v: u8) -> Result<Self, ParseError> {
        match v {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::InvalidArgument),
            2 => Ok(Self::Fenced),
            _ => Err(ParseError::Invalid(format!("unknown UpdateFailureCode discriminant {v}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeekTarget {
    Unspecified = 0,
    Beginning = 1,
    End = 2,
}

impl SeekTarget {
    pub fn from_u8(v: u8) -> Result<Self, ParseError> {
        match v {
            0 => Ok(Self::Unspecified),
            1 => Ok(Self::Beginning),
            2 => Ok(Self::End),
            _ => Err(ParseError::Invalid(format!("unknown SeekTarget discriminant {v}"))),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FrameHeader {
    pub version: u8,
    pub frame_type: FrameType,
    pub meta: u8,
    pub correlation_id: u32,
    pub payload_len: u32,
}

pub fn encode_frame_header(w: &mut PayloadWriter, v: &FrameHeader) {
    w.put_u8(v.version);
    w.put_u8(v.frame_type as u8);
    w.put_u8(v.meta);
    w.put_u32(v.correlation_id);
    w.put_u32(v.payload_len);
}

pub fn decode_frame_header(c: &mut PayloadCursor) -> Result<FrameHeader, ParseError> {
    Ok(FrameHeader {
        version: c.read_u8()?,
        frame_type: FrameType::from_u8(c.read_u8()?)?,
        meta: c.read_u8()?,
        correlation_id: c.read_u32()?,
        payload_len: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct ErrorDetail {
    pub code: NexoErrorCode,
    pub details: Bytes,
    pub message: String,
}

pub fn encode_error_detail(w: &mut PayloadWriter, v: &ErrorDetail) {
    w.put_u8(v.code as u8);
    w.put_bytes(&v.details);
    w.put_str(&v.message);
}

pub fn decode_error_detail(c: &mut PayloadCursor) -> Result<ErrorDetail, ParseError> {
    Ok(ErrorDetail {
        code: NexoErrorCode::from_u8(c.read_u8()?)?,
        details: c.read_block()?,
        message: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct SessionHello {
    pub session_id: String,
}

pub fn encode_session_hello(w: &mut PayloadWriter, v: &SessionHello) {
    w.put_str(&v.session_id);
}

pub fn decode_session_hello(c: &mut PayloadCursor) -> Result<SessionHello, ParseError> {
    Ok(SessionHello {
        session_id: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct SessionReady {
}

pub fn encode_session_ready(w: &mut PayloadWriter, v: &SessionReady) {
    let _ = (w, v);
}

pub fn decode_session_ready(c: &mut PayloadCursor) -> Result<SessionReady, ParseError> {
    let _ = c;
    Ok(SessionReady {})
}

#[derive(Debug, Clone)]
pub struct MapSetRequest {
    pub key: String,
    pub value: Bytes,
    pub ttl_seconds: Option<u64>,
}

pub fn encode_map_set_request(w: &mut PayloadWriter, v: &MapSetRequest) {
    w.put_str(&v.key);
    w.put_bytes(&v.value);
    if let Some(x) = &v.ttl_seconds {
        w.put_u8(1);
        w.put_u64(*x);
    } else {
        w.put_u8(0);
    }
}

pub fn decode_map_set_request(c: &mut PayloadCursor) -> Result<MapSetRequest, ParseError> {
    Ok(MapSetRequest {
        key: c.read_string()?,
        value: c.read_block()?,
        ttl_seconds: if c.read_u8()? != 0 { Some(c.read_u64()?) } else { None }
    })
}

#[derive(Debug, Clone)]
pub struct MapSetResponse {
}

pub fn encode_map_set_response(w: &mut PayloadWriter, v: &MapSetResponse) {
    let _ = (w, v);
}

pub fn decode_map_set_response(c: &mut PayloadCursor) -> Result<MapSetResponse, ParseError> {
    let _ = c;
    Ok(MapSetResponse {})
}

#[derive(Debug, Clone)]
pub struct MapGetRequest {
    pub key: String,
}

pub fn encode_map_get_request(w: &mut PayloadWriter, v: &MapGetRequest) {
    w.put_str(&v.key);
}

pub fn decode_map_get_request(c: &mut PayloadCursor) -> Result<MapGetRequest, ParseError> {
    Ok(MapGetRequest {
        key: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct MapGetResponse {
    pub value: Option<Bytes>,
}

pub fn encode_map_get_response(w: &mut PayloadWriter, v: &MapGetResponse) {
    if let Some(x) = &v.value {
        w.put_u8(1);
        w.put_bytes(&x);
    } else {
        w.put_u8(0);
    }
}

pub fn decode_map_get_response(c: &mut PayloadCursor) -> Result<MapGetResponse, ParseError> {
    Ok(MapGetResponse {
        value: if c.read_u8()? != 0 { Some(c.read_block()?) } else { None }
    })
}

#[derive(Debug, Clone)]
pub struct MapDeleteRequest {
    pub key: String,
}

pub fn encode_map_delete_request(w: &mut PayloadWriter, v: &MapDeleteRequest) {
    w.put_str(&v.key);
}

pub fn decode_map_delete_request(c: &mut PayloadCursor) -> Result<MapDeleteRequest, ParseError> {
    Ok(MapDeleteRequest {
        key: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct MapDeleteResponse {
}

pub fn encode_map_delete_response(w: &mut PayloadWriter, v: &MapDeleteResponse) {
    let _ = (w, v);
}

pub fn decode_map_delete_response(c: &mut PayloadCursor) -> Result<MapDeleteResponse, ParseError> {
    let _ = c;
    Ok(MapDeleteResponse {})
}

#[derive(Debug, Clone)]
pub struct MapIncrementRequest {
    pub key: String,
    pub delta: i64,
}

pub fn encode_map_increment_request(w: &mut PayloadWriter, v: &MapIncrementRequest) {
    w.put_str(&v.key);
    w.put_i64(v.delta);
}

pub fn decode_map_increment_request(c: &mut PayloadCursor) -> Result<MapIncrementRequest, ParseError> {
    Ok(MapIncrementRequest {
        key: c.read_string()?,
        delta: c.read_i64()?
    })
}

#[derive(Debug, Clone)]
pub struct MapIncrementResponse {
    pub value: i64,
}

pub fn encode_map_increment_response(w: &mut PayloadWriter, v: &MapIncrementResponse) {
    w.put_i64(v.value);
}

pub fn decode_map_increment_response(c: &mut PayloadCursor) -> Result<MapIncrementResponse, ParseError> {
    Ok(MapIncrementResponse {
        value: c.read_i64()?
    })
}

#[derive(Debug, Clone)]
pub struct MapClearAllRequest {
}

pub fn encode_map_clear_all_request(w: &mut PayloadWriter, v: &MapClearAllRequest) {
    let _ = (w, v);
}

pub fn decode_map_clear_all_request(c: &mut PayloadCursor) -> Result<MapClearAllRequest, ParseError> {
    let _ = c;
    Ok(MapClearAllRequest {})
}

#[derive(Debug, Clone)]
pub struct MapClearAllResponse {
    pub deleted: u64,
}

pub fn encode_map_clear_all_response(w: &mut PayloadWriter, v: &MapClearAllResponse) {
    w.put_u64(v.deleted);
}

pub fn decode_map_clear_all_response(c: &mut PayloadCursor) -> Result<MapClearAllResponse, ParseError> {
    Ok(MapClearAllResponse {
        deleted: c.read_u64()?
    })
}

#[derive(Debug, Clone)]
pub struct MapClearPrefixRequest {
    pub prefix: String,
}

pub fn encode_map_clear_prefix_request(w: &mut PayloadWriter, v: &MapClearPrefixRequest) {
    w.put_str(&v.prefix);
}

pub fn decode_map_clear_prefix_request(c: &mut PayloadCursor) -> Result<MapClearPrefixRequest, ParseError> {
    Ok(MapClearPrefixRequest {
        prefix: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct MapClearPrefixResponse {
    pub deleted: u64,
}

pub fn encode_map_clear_prefix_response(w: &mut PayloadWriter, v: &MapClearPrefixResponse) {
    w.put_u64(v.deleted);
}

pub fn decode_map_clear_prefix_response(c: &mut PayloadCursor) -> Result<MapClearPrefixResponse, ParseError> {
    Ok(MapClearPrefixResponse {
        deleted: c.read_u64()?
    })
}

#[derive(Debug, Clone)]
pub struct QueueDefinition {
    pub name: String,
    pub visibility_timeout_ms: u64,
    pub max_deliveries: u32,
}

pub fn encode_queue_definition(w: &mut PayloadWriter, v: &QueueDefinition) {
    w.put_str(&v.name);
    w.put_u64(v.visibility_timeout_ms);
    w.put_u32(v.max_deliveries);
}

pub fn decode_queue_definition(c: &mut PayloadCursor) -> Result<QueueDefinition, ParseError> {
    Ok(QueueDefinition {
        name: c.read_string()?,
        visibility_timeout_ms: c.read_u64()?,
        max_deliveries: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct CreateQueueRequest {
    pub queue: String,
    pub visibility_timeout_ms: Option<u64>,
    pub max_deliveries: Option<u32>,
}

pub fn encode_create_queue_request(w: &mut PayloadWriter, v: &CreateQueueRequest) {
    w.put_str(&v.queue);
    if let Some(x) = &v.visibility_timeout_ms {
        w.put_u8(1);
        w.put_u64(*x);
    } else {
        w.put_u8(0);
    }
    if let Some(x) = &v.max_deliveries {
        w.put_u8(1);
        w.put_u32(*x);
    } else {
        w.put_u8(0);
    }
}

pub fn decode_create_queue_request(c: &mut PayloadCursor) -> Result<CreateQueueRequest, ParseError> {
    Ok(CreateQueueRequest {
        queue: c.read_string()?,
        visibility_timeout_ms: if c.read_u8()? != 0 { Some(c.read_u64()?) } else { None },
        max_deliveries: if c.read_u8()? != 0 { Some(c.read_u32()?) } else { None }
    })
}

#[derive(Debug, Clone)]
pub struct CreateQueueResponse {
    pub outcome: ProvisionOutcome,
    pub definition: QueueDefinition,
}

pub fn encode_create_queue_response(w: &mut PayloadWriter, v: &CreateQueueResponse) {
    w.put_u8(v.outcome as u8);
    encode_queue_definition(w, &v.definition);
}

pub fn decode_create_queue_response(c: &mut PayloadCursor) -> Result<CreateQueueResponse, ParseError> {
    Ok(CreateQueueResponse {
        outcome: ProvisionOutcome::from_u8(c.read_u8()?)?,
        definition: decode_queue_definition(c)?
    })
}

#[derive(Debug, Clone)]
pub struct PushItem {
    pub payload: Bytes,
    pub priority: Option<u32>,
}

pub fn encode_push_item(w: &mut PayloadWriter, v: &PushItem) {
    w.put_bytes(&v.payload);
    if let Some(x) = &v.priority {
        w.put_u8(1);
        w.put_u32(*x);
    } else {
        w.put_u8(0);
    }
}

pub fn decode_push_item(c: &mut PayloadCursor) -> Result<PushItem, ParseError> {
    Ok(PushItem {
        payload: c.read_block()?,
        priority: if c.read_u8()? != 0 { Some(c.read_u32()?) } else { None }
    })
}

#[derive(Debug, Clone)]
pub struct PushRequest {
    pub queue: String,
    pub items: Vec<PushItem>,
}

pub fn encode_push_request(w: &mut PayloadWriter, v: &PushRequest) {
    w.put_str(&v.queue);
    w.put_u32(v.items.len() as u32);
    for x in &v.items {
        encode_push_item(w, &x);
    }
}

pub fn decode_push_request(c: &mut PayloadCursor) -> Result<PushRequest, ParseError> {
    Ok(PushRequest {
        queue: c.read_string()?,
        items: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_push_item(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct PushResponse {
}

pub fn encode_push_response(w: &mut PayloadWriter, v: &PushResponse) {
    let _ = (w, v);
}

pub fn decode_push_response(c: &mut PayloadCursor) -> Result<PushResponse, ParseError> {
    let _ = c;
    Ok(PushResponse {})
}

#[derive(Debug, Clone)]
pub struct QueueMessage {
    pub id: Bytes,
    pub delivery_token: u64,
    pub payload: Bytes,
}

pub fn encode_queue_message(w: &mut PayloadWriter, v: &QueueMessage) {
    w.put_bytes(&v.id);
    w.put_u64(v.delivery_token);
    w.put_bytes(&v.payload);
}

pub fn decode_queue_message(c: &mut PayloadCursor) -> Result<QueueMessage, ParseError> {
    Ok(QueueMessage {
        id: c.read_block()?,
        delivery_token: c.read_u64()?,
        payload: c.read_block()?
    })
}

#[derive(Debug, Clone)]
pub struct ConsumeRequest {
    pub queue: String,
    pub batch_size: u32,
    pub wait_ms: u32,
}

pub fn encode_consume_request(w: &mut PayloadWriter, v: &ConsumeRequest) {
    w.put_str(&v.queue);
    w.put_u32(v.batch_size);
    w.put_u32(v.wait_ms);
}

pub fn decode_consume_request(c: &mut PayloadCursor) -> Result<ConsumeRequest, ParseError> {
    Ok(ConsumeRequest {
        queue: c.read_string()?,
        batch_size: c.read_u32()?,
        wait_ms: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct ConsumeResponse {
    pub messages: Vec<QueueMessage>,
}

pub fn encode_consume_response(w: &mut PayloadWriter, v: &ConsumeResponse) {
    w.put_u32(v.messages.len() as u32);
    for x in &v.messages {
        encode_queue_message(w, &x);
    }
}

pub fn decode_consume_response(c: &mut PayloadCursor) -> Result<ConsumeResponse, ParseError> {
    Ok(ConsumeResponse {
        messages: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_queue_message(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct AckRequest {
    pub queue: String,
    pub id: Bytes,
    pub delivery_token: u64,
}

pub fn encode_ack_request(w: &mut PayloadWriter, v: &AckRequest) {
    w.put_str(&v.queue);
    w.put_bytes(&v.id);
    w.put_u64(v.delivery_token);
}

pub fn decode_ack_request(c: &mut PayloadCursor) -> Result<AckRequest, ParseError> {
    Ok(AckRequest {
        queue: c.read_string()?,
        id: c.read_block()?,
        delivery_token: c.read_u64()?
    })
}

#[derive(Debug, Clone)]
pub struct AckResponse {
    pub found: bool,
}

pub fn encode_ack_response(w: &mut PayloadWriter, v: &AckResponse) {
    w.put_bool(v.found);
}

pub fn decode_ack_response(c: &mut PayloadCursor) -> Result<AckResponse, ParseError> {
    Ok(AckResponse {
        found: c.read_bool()?
    })
}

#[derive(Debug, Clone)]
pub struct NackRequest {
    pub queue: String,
    pub id: Bytes,
    pub delivery_token: u64,
    pub reason: String,
}

pub fn encode_nack_request(w: &mut PayloadWriter, v: &NackRequest) {
    w.put_str(&v.queue);
    w.put_bytes(&v.id);
    w.put_u64(v.delivery_token);
    w.put_str(&v.reason);
}

pub fn decode_nack_request(c: &mut PayloadCursor) -> Result<NackRequest, ParseError> {
    Ok(NackRequest {
        queue: c.read_string()?,
        id: c.read_block()?,
        delivery_token: c.read_u64()?,
        reason: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct NackResponse {
    pub found: bool,
}

pub fn encode_nack_response(w: &mut PayloadWriter, v: &NackResponse) {
    w.put_bool(v.found);
}

pub fn decode_nack_response(c: &mut PayloadCursor) -> Result<NackResponse, ParseError> {
    Ok(NackResponse {
        found: c.read_bool()?
    })
}

#[derive(Debug, Clone)]
pub struct QueueLease {
    pub id: Bytes,
    pub delivery_token: u64,
}

pub fn encode_queue_lease(w: &mut PayloadWriter, v: &QueueLease) {
    w.put_bytes(&v.id);
    w.put_u64(v.delivery_token);
}

pub fn decode_queue_lease(c: &mut PayloadCursor) -> Result<QueueLease, ParseError> {
    Ok(QueueLease {
        id: c.read_block()?,
        delivery_token: c.read_u64()?
    })
}

#[derive(Debug, Clone)]
pub struct RenewLeasesRequest {
    pub queue: String,
    pub leases: Vec<QueueLease>,
}

pub fn encode_renew_leases_request(w: &mut PayloadWriter, v: &RenewLeasesRequest) {
    w.put_str(&v.queue);
    w.put_u32(v.leases.len() as u32);
    for x in &v.leases {
        encode_queue_lease(w, &x);
    }
}

pub fn decode_renew_leases_request(c: &mut PayloadCursor) -> Result<RenewLeasesRequest, ParseError> {
    Ok(RenewLeasesRequest {
        queue: c.read_string()?,
        leases: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_queue_lease(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct RenewLeasesResponse {
    pub renewed: u32,
}

pub fn encode_renew_leases_response(w: &mut PayloadWriter, v: &RenewLeasesResponse) {
    w.put_u32(v.renewed);
}

pub fn decode_renew_leases_response(c: &mut PayloadCursor) -> Result<RenewLeasesResponse, ParseError> {
    Ok(RenewLeasesResponse {
        renewed: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct StopWaitingRequest {
}

pub fn encode_stop_waiting_request(w: &mut PayloadWriter, v: &StopWaitingRequest) {
    let _ = (w, v);
}

pub fn decode_stop_waiting_request(c: &mut PayloadCursor) -> Result<StopWaitingRequest, ParseError> {
    let _ = c;
    Ok(StopWaitingRequest {})
}

#[derive(Debug, Clone)]
pub struct StopWaitingResponse {
}

pub fn encode_stop_waiting_response(w: &mut PayloadWriter, v: &StopWaitingResponse) {
    let _ = (w, v);
}

pub fn decode_stop_waiting_response(c: &mut PayloadCursor) -> Result<StopWaitingResponse, ParseError> {
    let _ = c;
    Ok(StopWaitingResponse {})
}

#[derive(Debug, Clone)]
pub struct QueueExistsRequest {
    pub queue: String,
}

pub fn encode_queue_exists_request(w: &mut PayloadWriter, v: &QueueExistsRequest) {
    w.put_str(&v.queue);
}

pub fn decode_queue_exists_request(c: &mut PayloadCursor) -> Result<QueueExistsRequest, ParseError> {
    Ok(QueueExistsRequest {
        queue: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct QueueExistsResponse {
    pub exists: bool,
}

pub fn encode_queue_exists_response(w: &mut PayloadWriter, v: &QueueExistsResponse) {
    w.put_bool(v.exists);
}

pub fn decode_queue_exists_response(c: &mut PayloadCursor) -> Result<QueueExistsResponse, ParseError> {
    Ok(QueueExistsResponse {
        exists: c.read_bool()?
    })
}

#[derive(Debug, Clone)]
pub struct DescribeQueueRequest {
    pub queue: String,
}

pub fn encode_describe_queue_request(w: &mut PayloadWriter, v: &DescribeQueueRequest) {
    w.put_str(&v.queue);
}

pub fn decode_describe_queue_request(c: &mut PayloadCursor) -> Result<DescribeQueueRequest, ParseError> {
    Ok(DescribeQueueRequest {
        queue: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct DescribeQueueResponse {
    pub definition: QueueDefinition,
}

pub fn encode_describe_queue_response(w: &mut PayloadWriter, v: &DescribeQueueResponse) {
    encode_queue_definition(w, &v.definition);
}

pub fn decode_describe_queue_response(c: &mut PayloadCursor) -> Result<DescribeQueueResponse, ParseError> {
    Ok(DescribeQueueResponse {
        definition: decode_queue_definition(c)?
    })
}

#[derive(Debug, Clone)]
pub struct DeleteQueueRequest {
    pub queue: String,
}

pub fn encode_delete_queue_request(w: &mut PayloadWriter, v: &DeleteQueueRequest) {
    w.put_str(&v.queue);
}

pub fn decode_delete_queue_request(c: &mut PayloadCursor) -> Result<DeleteQueueRequest, ParseError> {
    Ok(DeleteQueueRequest {
        queue: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct DeleteQueueResponse {
}

pub fn encode_delete_queue_response(w: &mut PayloadWriter, v: &DeleteQueueResponse) {
    let _ = (w, v);
}

pub fn decode_delete_queue_response(c: &mut PayloadCursor) -> Result<DeleteQueueResponse, ParseError> {
    let _ = c;
    Ok(DeleteQueueResponse {})
}

#[derive(Debug, Clone)]
pub struct DlqMessage {
    pub id: Bytes,
    pub payload: Bytes,
    pub attempts: u32,
    pub failure_reason: String,
}

pub fn encode_dlq_message(w: &mut PayloadWriter, v: &DlqMessage) {
    w.put_bytes(&v.id);
    w.put_bytes(&v.payload);
    w.put_u32(v.attempts);
    w.put_str(&v.failure_reason);
}

pub fn decode_dlq_message(c: &mut PayloadCursor) -> Result<DlqMessage, ParseError> {
    Ok(DlqMessage {
        id: c.read_block()?,
        payload: c.read_block()?,
        attempts: c.read_u32()?,
        failure_reason: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct PeekDlqRequest {
    pub queue: String,
    pub limit: u32,
    pub offset: u32,
}

pub fn encode_peek_dlq_request(w: &mut PayloadWriter, v: &PeekDlqRequest) {
    w.put_str(&v.queue);
    w.put_u32(v.limit);
    w.put_u32(v.offset);
}

pub fn decode_peek_dlq_request(c: &mut PayloadCursor) -> Result<PeekDlqRequest, ParseError> {
    Ok(PeekDlqRequest {
        queue: c.read_string()?,
        limit: c.read_u32()?,
        offset: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct PeekDlqResponse {
    pub total: u32,
    pub messages: Vec<DlqMessage>,
}

pub fn encode_peek_dlq_response(w: &mut PayloadWriter, v: &PeekDlqResponse) {
    w.put_u32(v.total);
    w.put_u32(v.messages.len() as u32);
    for x in &v.messages {
        encode_dlq_message(w, &x);
    }
}

pub fn decode_peek_dlq_response(c: &mut PayloadCursor) -> Result<PeekDlqResponse, ParseError> {
    Ok(PeekDlqResponse {
        total: c.read_u32()?,
        messages: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_dlq_message(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct MoveToQueueRequest {
    pub queue: String,
    pub message_id: Bytes,
}

pub fn encode_move_to_queue_request(w: &mut PayloadWriter, v: &MoveToQueueRequest) {
    w.put_str(&v.queue);
    w.put_bytes(&v.message_id);
}

pub fn decode_move_to_queue_request(c: &mut PayloadCursor) -> Result<MoveToQueueRequest, ParseError> {
    Ok(MoveToQueueRequest {
        queue: c.read_string()?,
        message_id: c.read_block()?
    })
}

#[derive(Debug, Clone)]
pub struct MoveToQueueResponse {
    pub found: bool,
}

pub fn encode_move_to_queue_response(w: &mut PayloadWriter, v: &MoveToQueueResponse) {
    w.put_bool(v.found);
}

pub fn decode_move_to_queue_response(c: &mut PayloadCursor) -> Result<MoveToQueueResponse, ParseError> {
    Ok(MoveToQueueResponse {
        found: c.read_bool()?
    })
}

#[derive(Debug, Clone)]
pub struct DeleteDlqRequest {
    pub queue: String,
    pub message_id: Bytes,
}

pub fn encode_delete_dlq_request(w: &mut PayloadWriter, v: &DeleteDlqRequest) {
    w.put_str(&v.queue);
    w.put_bytes(&v.message_id);
}

pub fn decode_delete_dlq_request(c: &mut PayloadCursor) -> Result<DeleteDlqRequest, ParseError> {
    Ok(DeleteDlqRequest {
        queue: c.read_string()?,
        message_id: c.read_block()?
    })
}

#[derive(Debug, Clone)]
pub struct DeleteDlqResponse {
    pub found: bool,
}

pub fn encode_delete_dlq_response(w: &mut PayloadWriter, v: &DeleteDlqResponse) {
    w.put_bool(v.found);
}

pub fn decode_delete_dlq_response(c: &mut PayloadCursor) -> Result<DeleteDlqResponse, ParseError> {
    Ok(DeleteDlqResponse {
        found: c.read_bool()?
    })
}

#[derive(Debug, Clone)]
pub struct PurgeDlqRequest {
    pub queue: String,
}

pub fn encode_purge_dlq_request(w: &mut PayloadWriter, v: &PurgeDlqRequest) {
    w.put_str(&v.queue);
}

pub fn decode_purge_dlq_request(c: &mut PayloadCursor) -> Result<PurgeDlqRequest, ParseError> {
    Ok(PurgeDlqRequest {
        queue: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct PurgeDlqResponse {
    pub purged: u32,
}

pub fn encode_purge_dlq_response(w: &mut PayloadWriter, v: &PurgeDlqResponse) {
    w.put_u32(v.purged);
}

pub fn decode_purge_dlq_response(c: &mut PayloadCursor) -> Result<PurgeDlqResponse, ParseError> {
    Ok(PurgeDlqResponse {
        purged: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct PublishRequest {
    pub topic: String,
    pub payload: Bytes,
    pub retain: bool,
    pub clear: bool,
    pub ttl_seconds: Option<u32>,
}

pub fn encode_publish_request(w: &mut PayloadWriter, v: &PublishRequest) {
    w.put_str(&v.topic);
    w.put_bytes(&v.payload);
    w.put_bool(v.retain);
    w.put_bool(v.clear);
    if let Some(x) = &v.ttl_seconds {
        w.put_u8(1);
        w.put_u32(*x);
    } else {
        w.put_u8(0);
    }
}

pub fn decode_publish_request(c: &mut PayloadCursor) -> Result<PublishRequest, ParseError> {
    Ok(PublishRequest {
        topic: c.read_string()?,
        payload: c.read_block()?,
        retain: c.read_bool()?,
        clear: c.read_bool()?,
        ttl_seconds: if c.read_u8()? != 0 { Some(c.read_u32()?) } else { None }
    })
}

#[derive(Debug, Clone)]
pub struct PublishResponse {
    pub recipients: u32,
}

pub fn encode_publish_response(w: &mut PayloadWriter, v: &PublishResponse) {
    w.put_u32(v.recipients);
}

pub fn decode_publish_response(c: &mut PayloadCursor) -> Result<PublishResponse, ParseError> {
    Ok(PublishResponse {
        recipients: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct SubscribeRequest {
    pub session_id: String,
    pub topic: String,
}

pub fn encode_subscribe_request(w: &mut PayloadWriter, v: &SubscribeRequest) {
    w.put_str(&v.session_id);
    w.put_str(&v.topic);
}

pub fn decode_subscribe_request(c: &mut PayloadCursor) -> Result<SubscribeRequest, ParseError> {
    Ok(SubscribeRequest {
        session_id: c.read_string()?,
        topic: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct SubscribeResponse {
}

pub fn encode_subscribe_response(w: &mut PayloadWriter, v: &SubscribeResponse) {
    let _ = (w, v);
}

pub fn decode_subscribe_response(c: &mut PayloadCursor) -> Result<SubscribeResponse, ParseError> {
    let _ = c;
    Ok(SubscribeResponse {})
}

#[derive(Debug, Clone)]
pub struct UnsubscribeRequest {
    pub session_id: String,
    pub topic: String,
}

pub fn encode_unsubscribe_request(w: &mut PayloadWriter, v: &UnsubscribeRequest) {
    w.put_str(&v.session_id);
    w.put_str(&v.topic);
}

pub fn decode_unsubscribe_request(c: &mut PayloadCursor) -> Result<UnsubscribeRequest, ParseError> {
    Ok(UnsubscribeRequest {
        session_id: c.read_string()?,
        topic: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct UnsubscribeResponse {
}

pub fn encode_unsubscribe_response(w: &mut PayloadWriter, v: &UnsubscribeResponse) {
    let _ = (w, v);
}

pub fn decode_unsubscribe_response(c: &mut PayloadCursor) -> Result<UnsubscribeResponse, ParseError> {
    let _ = c;
    Ok(UnsubscribeResponse {})
}

#[derive(Debug, Clone)]
pub struct PubSubMessage {
    pub topic: String,
    pub payload: Bytes,
    pub replay_pattern: Option<String>,
}

pub fn encode_pub_sub_message(w: &mut PayloadWriter, v: &PubSubMessage) {
    w.put_str(&v.topic);
    w.put_bytes(&v.payload);
    if let Some(x) = &v.replay_pattern {
        w.put_u8(1);
        w.put_str(&x);
    } else {
        w.put_u8(0);
    }
}

pub fn decode_pub_sub_message(c: &mut PayloadCursor) -> Result<PubSubMessage, ParseError> {
    Ok(PubSubMessage {
        topic: c.read_string()?,
        payload: c.read_block()?,
        replay_pattern: if c.read_u8()? != 0 { Some(c.read_string()?) } else { None }
    })
}

#[derive(Debug, Clone)]
pub struct ConsumerIdentity {
    pub session_id: String,
    pub consumer_id: String,
    pub epoch: Bytes,
}

pub fn encode_consumer_identity(w: &mut PayloadWriter, v: &ConsumerIdentity) {
    w.put_str(&v.session_id);
    w.put_str(&v.consumer_id);
    w.put_bytes(&v.epoch);
}

pub fn decode_consumer_identity(c: &mut PayloadCursor) -> Result<ConsumerIdentity, ParseError> {
    Ok(ConsumerIdentity {
        session_id: c.read_string()?,
        consumer_id: c.read_string()?,
        epoch: c.read_block()?
    })
}

#[derive(Debug, Clone)]
pub struct StreamDefinition {
    pub name: String,
    pub retention_max_age_ms: Option<u64>,
    pub retention_max_bytes: Option<u64>,
    pub max_ack_pending: u64,
    pub max_ack_pending_bytes: u64,
    pub ack_wait_ms: u64,
    pub max_deliveries: u32,
}

pub fn encode_stream_definition(w: &mut PayloadWriter, v: &StreamDefinition) {
    w.put_str(&v.name);
    if let Some(x) = &v.retention_max_age_ms {
        w.put_u8(1);
        w.put_u64(*x);
    } else {
        w.put_u8(0);
    }
    if let Some(x) = &v.retention_max_bytes {
        w.put_u8(1);
        w.put_u64(*x);
    } else {
        w.put_u8(0);
    }
    w.put_u64(v.max_ack_pending);
    w.put_u64(v.max_ack_pending_bytes);
    w.put_u64(v.ack_wait_ms);
    w.put_u32(v.max_deliveries);
}

pub fn decode_stream_definition(c: &mut PayloadCursor) -> Result<StreamDefinition, ParseError> {
    Ok(StreamDefinition {
        name: c.read_string()?,
        retention_max_age_ms: if c.read_u8()? != 0 { Some(c.read_u64()?) } else { None },
        retention_max_bytes: if c.read_u8()? != 0 { Some(c.read_u64()?) } else { None },
        max_ack_pending: c.read_u64()?,
        max_ack_pending_bytes: c.read_u64()?,
        ack_wait_ms: c.read_u64()?,
        max_deliveries: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct CreateStreamRequest {
    pub stream: String,
    pub retention_max_age_ms: Option<u64>,
    pub retention_max_bytes: Option<u64>,
}

pub fn encode_create_stream_request(w: &mut PayloadWriter, v: &CreateStreamRequest) {
    w.put_str(&v.stream);
    if let Some(x) = &v.retention_max_age_ms {
        w.put_u8(1);
        w.put_u64(*x);
    } else {
        w.put_u8(0);
    }
    if let Some(x) = &v.retention_max_bytes {
        w.put_u8(1);
        w.put_u64(*x);
    } else {
        w.put_u8(0);
    }
}

pub fn decode_create_stream_request(c: &mut PayloadCursor) -> Result<CreateStreamRequest, ParseError> {
    Ok(CreateStreamRequest {
        stream: c.read_string()?,
        retention_max_age_ms: if c.read_u8()? != 0 { Some(c.read_u64()?) } else { None },
        retention_max_bytes: if c.read_u8()? != 0 { Some(c.read_u64()?) } else { None }
    })
}

#[derive(Debug, Clone)]
pub struct CreateStreamResponse {
    pub outcome: ProvisionOutcome,
    pub definition: StreamDefinition,
}

pub fn encode_create_stream_response(w: &mut PayloadWriter, v: &CreateStreamResponse) {
    w.put_u8(v.outcome as u8);
    encode_stream_definition(w, &v.definition);
}

pub fn decode_create_stream_response(c: &mut PayloadCursor) -> Result<CreateStreamResponse, ParseError> {
    Ok(CreateStreamResponse {
        outcome: ProvisionOutcome::from_u8(c.read_u8()?)?,
        definition: decode_stream_definition(c)?
    })
}

#[derive(Debug, Clone)]
pub struct StreamPubItem {
    pub key: Bytes,
    pub payload: Bytes,
}

pub fn encode_stream_pub_item(w: &mut PayloadWriter, v: &StreamPubItem) {
    w.put_bytes(&v.key);
    w.put_bytes(&v.payload);
}

pub fn decode_stream_pub_item(c: &mut PayloadCursor) -> Result<StreamPubItem, ParseError> {
    Ok(StreamPubItem {
        key: c.read_block()?,
        payload: c.read_block()?
    })
}

#[derive(Debug, Clone)]
pub struct StreamServicePublishRequest {
    pub stream: String,
    pub items: Vec<StreamPubItem>,
}

pub fn encode_stream_service_publish_request(w: &mut PayloadWriter, v: &StreamServicePublishRequest) {
    w.put_str(&v.stream);
    w.put_u32(v.items.len() as u32);
    for x in &v.items {
        encode_stream_pub_item(w, &x);
    }
}

pub fn decode_stream_service_publish_request(c: &mut PayloadCursor) -> Result<StreamServicePublishRequest, ParseError> {
    Ok(StreamServicePublishRequest {
        stream: c.read_string()?,
        items: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_stream_pub_item(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct StreamServicePublishResponse {
    pub seqs: Vec<u64>,
}

pub fn encode_stream_service_publish_response(w: &mut PayloadWriter, v: &StreamServicePublishResponse) {
    w.put_u32(v.seqs.len() as u32);
    for x in &v.seqs {
        w.put_u64(*x);
    }
}

pub fn decode_stream_service_publish_response(c: &mut PayloadCursor) -> Result<StreamServicePublishResponse, ParseError> {
    Ok(StreamServicePublishResponse {
        seqs: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(c.read_u64()?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct FetchLimits {
    pub max_messages: u32,
    pub max_key_messages: u32,
    pub max_key_batches: u32,
    pub max_bytes: u32,
}

pub fn encode_fetch_limits(w: &mut PayloadWriter, v: &FetchLimits) {
    w.put_u32(v.max_messages);
    w.put_u32(v.max_key_messages);
    w.put_u32(v.max_key_batches);
    w.put_u32(v.max_bytes);
}

pub fn decode_fetch_limits(c: &mut PayloadCursor) -> Result<FetchLimits, ParseError> {
    Ok(FetchLimits {
        max_messages: c.read_u32()?,
        max_key_messages: c.read_u32()?,
        max_key_batches: c.read_u32()?,
        max_bytes: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct FetchRequest {
    pub stream: String,
    pub group: String,
    pub identity: ConsumerIdentity,
    pub limits: FetchLimits,
    pub wait_ms: u32,
}

pub fn encode_fetch_request(w: &mut PayloadWriter, v: &FetchRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    encode_consumer_identity(w, &v.identity);
    encode_fetch_limits(w, &v.limits);
    w.put_u32(v.wait_ms);
}

pub fn decode_fetch_request(c: &mut PayloadCursor) -> Result<FetchRequest, ParseError> {
    Ok(FetchRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        identity: decode_consumer_identity(c)?,
        limits: decode_fetch_limits(c)?,
        wait_ms: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct StreamMessage {
    pub seq: u64,
    pub timestamp: u64,
    pub payload: Bytes,
}

pub fn encode_stream_message(w: &mut PayloadWriter, v: &StreamMessage) {
    w.put_u64(v.seq);
    w.put_u64(v.timestamp);
    w.put_bytes(&v.payload);
}

pub fn decode_stream_message(c: &mut PayloadCursor) -> Result<StreamMessage, ParseError> {
    Ok(StreamMessage {
        seq: c.read_u64()?,
        timestamp: c.read_u64()?,
        payload: c.read_block()?
    })
}

#[derive(Debug, Clone)]
pub struct FetchBatch {
    pub receipt: Bytes,
    pub key: Bytes,
    pub messages: Vec<StreamMessage>,
}

pub fn encode_fetch_batch(w: &mut PayloadWriter, v: &FetchBatch) {
    w.put_bytes(&v.receipt);
    w.put_bytes(&v.key);
    w.put_u32(v.messages.len() as u32);
    for x in &v.messages {
        encode_stream_message(w, &x);
    }
}

pub fn decode_fetch_batch(c: &mut PayloadCursor) -> Result<FetchBatch, ParseError> {
    Ok(FetchBatch {
        receipt: c.read_block()?,
        key: c.read_block()?,
        messages: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_stream_message(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct FetchResponse {
    pub lease_ms: u64,
    pub batches: Vec<FetchBatch>,
}

pub fn encode_fetch_response(w: &mut PayloadWriter, v: &FetchResponse) {
    w.put_u64(v.lease_ms);
    w.put_u32(v.batches.len() as u32);
    for x in &v.batches {
        encode_fetch_batch(w, &x);
    }
}

pub fn decode_fetch_response(c: &mut PayloadCursor) -> Result<FetchResponse, ParseError> {
    Ok(FetchResponse {
        lease_ms: c.read_u64()?,
        batches: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_fetch_batch(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct JoinGroupRequest {
    pub stream: String,
    pub group: String,
    pub session_id: String,
}

pub fn encode_join_group_request(w: &mut PayloadWriter, v: &JoinGroupRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    w.put_str(&v.session_id);
}

pub fn decode_join_group_request(c: &mut PayloadCursor) -> Result<JoinGroupRequest, ParseError> {
    Ok(JoinGroupRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        session_id: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct JoinGroupResponse {
    pub ack_floor: u64,
    pub epoch: Bytes,
    pub consumer_id: String,
}

pub fn encode_join_group_response(w: &mut PayloadWriter, v: &JoinGroupResponse) {
    w.put_u64(v.ack_floor);
    w.put_bytes(&v.epoch);
    w.put_str(&v.consumer_id);
}

pub fn decode_join_group_response(c: &mut PayloadCursor) -> Result<JoinGroupResponse, ParseError> {
    Ok(JoinGroupResponse {
        ack_floor: c.read_u64()?,
        epoch: c.read_block()?,
        consumer_id: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct LeaveGroupRequest {
    pub stream: String,
    pub group: String,
    pub identity: ConsumerIdentity,
}

pub fn encode_leave_group_request(w: &mut PayloadWriter, v: &LeaveGroupRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    encode_consumer_identity(w, &v.identity);
}

pub fn decode_leave_group_request(c: &mut PayloadCursor) -> Result<LeaveGroupRequest, ParseError> {
    Ok(LeaveGroupRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        identity: decode_consumer_identity(c)?
    })
}

#[derive(Debug, Clone)]
pub struct LeaveGroupResponse {
}

pub fn encode_leave_group_response(w: &mut PayloadWriter, v: &LeaveGroupResponse) {
    let _ = (w, v);
}

pub fn decode_leave_group_response(c: &mut PayloadCursor) -> Result<LeaveGroupResponse, ParseError> {
    let _ = c;
    Ok(LeaveGroupResponse {})
}

#[derive(Debug, Clone)]
pub struct BatchUpdate {
    pub receipt: Bytes,
    pub completed: u32,
    pub disposition: BatchDisposition,
}

pub fn encode_batch_update(w: &mut PayloadWriter, v: &BatchUpdate) {
    w.put_bytes(&v.receipt);
    w.put_u32(v.completed);
    w.put_u8(v.disposition as u8);
}

pub fn decode_batch_update(c: &mut PayloadCursor) -> Result<BatchUpdate, ParseError> {
    Ok(BatchUpdate {
        receipt: c.read_block()?,
        completed: c.read_u32()?,
        disposition: BatchDisposition::from_u8(c.read_u8()?)?
    })
}

#[derive(Debug, Clone)]
pub struct UpdateBatchRequest {
    pub stream: String,
    pub group: String,
    pub identity: ConsumerIdentity,
    pub receipt: Bytes,
    pub completed: u32,
    pub disposition: BatchDisposition,
}

pub fn encode_update_batch_request(w: &mut PayloadWriter, v: &UpdateBatchRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    encode_consumer_identity(w, &v.identity);
    w.put_bytes(&v.receipt);
    w.put_u32(v.completed);
    w.put_u8(v.disposition as u8);
}

pub fn decode_update_batch_request(c: &mut PayloadCursor) -> Result<UpdateBatchRequest, ParseError> {
    Ok(UpdateBatchRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        identity: decode_consumer_identity(c)?,
        receipt: c.read_block()?,
        completed: c.read_u32()?,
        disposition: BatchDisposition::from_u8(c.read_u8()?)?
    })
}

#[derive(Debug, Clone)]
pub struct UpdateBatchResponse {
}

pub fn encode_update_batch_response(w: &mut PayloadWriter, v: &UpdateBatchResponse) {
    let _ = (w, v);
}

pub fn decode_update_batch_response(c: &mut PayloadCursor) -> Result<UpdateBatchResponse, ParseError> {
    let _ = c;
    Ok(UpdateBatchResponse {})
}

#[derive(Debug, Clone)]
pub struct UpdateBatchesRequest {
    pub stream: String,
    pub group: String,
    pub identity: ConsumerIdentity,
    pub updates: Vec<BatchUpdate>,
}

pub fn encode_update_batches_request(w: &mut PayloadWriter, v: &UpdateBatchesRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    encode_consumer_identity(w, &v.identity);
    w.put_u32(v.updates.len() as u32);
    for x in &v.updates {
        encode_batch_update(w, &x);
    }
}

pub fn decode_update_batches_request(c: &mut PayloadCursor) -> Result<UpdateBatchesRequest, ParseError> {
    Ok(UpdateBatchesRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        identity: decode_consumer_identity(c)?,
        updates: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_batch_update(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct UpdateFailure {
    pub receipt: Bytes,
    pub code: UpdateFailureCode,
}

pub fn encode_update_failure(w: &mut PayloadWriter, v: &UpdateFailure) {
    w.put_bytes(&v.receipt);
    w.put_u8(v.code as u8);
}

pub fn decode_update_failure(c: &mut PayloadCursor) -> Result<UpdateFailure, ParseError> {
    Ok(UpdateFailure {
        receipt: c.read_block()?,
        code: UpdateFailureCode::from_u8(c.read_u8()?)?
    })
}

#[derive(Debug, Clone)]
pub struct UpdateBatchesResponse {
    pub failures: Vec<UpdateFailure>,
}

pub fn encode_update_batches_response(w: &mut PayloadWriter, v: &UpdateBatchesResponse) {
    w.put_u32(v.failures.len() as u32);
    for x in &v.failures {
        encode_update_failure(w, &x);
    }
}

pub fn decode_update_batches_response(c: &mut PayloadCursor) -> Result<UpdateBatchesResponse, ParseError> {
    Ok(UpdateBatchesResponse {
        failures: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_update_failure(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct SeekRequest {
    pub stream: String,
    pub group: String,
    pub target: SeekTarget,
}

pub fn encode_seek_request(w: &mut PayloadWriter, v: &SeekRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    w.put_u8(v.target as u8);
}

pub fn decode_seek_request(c: &mut PayloadCursor) -> Result<SeekRequest, ParseError> {
    Ok(SeekRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        target: SeekTarget::from_u8(c.read_u8()?)?
    })
}

#[derive(Debug, Clone)]
pub struct SeekResponse {
}

pub fn encode_seek_response(w: &mut PayloadWriter, v: &SeekResponse) {
    let _ = (w, v);
}

pub fn decode_seek_response(c: &mut PayloadCursor) -> Result<SeekResponse, ParseError> {
    let _ = c;
    Ok(SeekResponse {})
}

#[derive(Debug, Clone)]
pub struct StreamExistsRequest {
    pub stream: String,
}

pub fn encode_stream_exists_request(w: &mut PayloadWriter, v: &StreamExistsRequest) {
    w.put_str(&v.stream);
}

pub fn decode_stream_exists_request(c: &mut PayloadCursor) -> Result<StreamExistsRequest, ParseError> {
    Ok(StreamExistsRequest {
        stream: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct StreamExistsResponse {
    pub exists: bool,
}

pub fn encode_stream_exists_response(w: &mut PayloadWriter, v: &StreamExistsResponse) {
    w.put_bool(v.exists);
}

pub fn decode_stream_exists_response(c: &mut PayloadCursor) -> Result<StreamExistsResponse, ParseError> {
    Ok(StreamExistsResponse {
        exists: c.read_bool()?
    })
}

#[derive(Debug, Clone)]
pub struct DescribeStreamRequest {
    pub stream: String,
}

pub fn encode_describe_stream_request(w: &mut PayloadWriter, v: &DescribeStreamRequest) {
    w.put_str(&v.stream);
}

pub fn decode_describe_stream_request(c: &mut PayloadCursor) -> Result<DescribeStreamRequest, ParseError> {
    Ok(DescribeStreamRequest {
        stream: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct DescribeStreamResponse {
    pub definition: StreamDefinition,
}

pub fn encode_describe_stream_response(w: &mut PayloadWriter, v: &DescribeStreamResponse) {
    encode_stream_definition(w, &v.definition);
}

pub fn decode_describe_stream_response(c: &mut PayloadCursor) -> Result<DescribeStreamResponse, ParseError> {
    Ok(DescribeStreamResponse {
        definition: decode_stream_definition(c)?
    })
}

#[derive(Debug, Clone)]
pub struct DeleteStreamRequest {
    pub stream: String,
}

pub fn encode_delete_stream_request(w: &mut PayloadWriter, v: &DeleteStreamRequest) {
    w.put_str(&v.stream);
}

pub fn decode_delete_stream_request(c: &mut PayloadCursor) -> Result<DeleteStreamRequest, ParseError> {
    Ok(DeleteStreamRequest {
        stream: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct DeleteStreamResponse {
}

pub fn encode_delete_stream_response(w: &mut PayloadWriter, v: &DeleteStreamResponse) {
    let _ = (w, v);
}

pub fn decode_delete_stream_response(c: &mut PayloadCursor) -> Result<DeleteStreamResponse, ParseError> {
    let _ = c;
    Ok(DeleteStreamResponse {})
}

#[derive(Debug, Clone)]
pub struct DlsEntry {
    pub seq: u64,
    pub reason: String,
    pub attempts: u32,
    pub key: Bytes,
}

pub fn encode_dls_entry(w: &mut PayloadWriter, v: &DlsEntry) {
    w.put_u64(v.seq);
    w.put_str(&v.reason);
    w.put_u32(v.attempts);
    w.put_bytes(&v.key);
}

pub fn decode_dls_entry(c: &mut PayloadCursor) -> Result<DlsEntry, ParseError> {
    Ok(DlsEntry {
        seq: c.read_u64()?,
        reason: c.read_string()?,
        attempts: c.read_u32()?,
        key: c.read_block()?
    })
}

#[derive(Debug, Clone)]
pub struct PeekDlsRequest {
    pub stream: String,
    pub group: String,
    pub limit: u32,
    pub offset: u32,
}

pub fn encode_peek_dls_request(w: &mut PayloadWriter, v: &PeekDlsRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    w.put_u32(v.limit);
    w.put_u32(v.offset);
}

pub fn decode_peek_dls_request(c: &mut PayloadCursor) -> Result<PeekDlsRequest, ParseError> {
    Ok(PeekDlsRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        limit: c.read_u32()?,
        offset: c.read_u32()?
    })
}

#[derive(Debug, Clone)]
pub struct PeekDlsResponse {
    pub entries: Vec<DlsEntry>,
}

pub fn encode_peek_dls_response(w: &mut PayloadWriter, v: &PeekDlsResponse) {
    w.put_u32(v.entries.len() as u32);
    for x in &v.entries {
        encode_dls_entry(w, &x);
    }
}

pub fn decode_peek_dls_response(c: &mut PayloadCursor) -> Result<PeekDlsResponse, ParseError> {
    Ok(PeekDlsResponse {
        entries: {
            let n = c.read_u32()? as usize;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n { out.push(decode_dls_entry(c)?); }
            out
        }
    })
}

#[derive(Debug, Clone)]
pub struct MoveToStreamRequest {
    pub stream: String,
    pub group: String,
    pub seq: u64,
}

pub fn encode_move_to_stream_request(w: &mut PayloadWriter, v: &MoveToStreamRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    w.put_u64(v.seq);
}

pub fn decode_move_to_stream_request(c: &mut PayloadCursor) -> Result<MoveToStreamRequest, ParseError> {
    Ok(MoveToStreamRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        seq: c.read_u64()?
    })
}

#[derive(Debug, Clone)]
pub struct MoveToStreamResponse {
}

pub fn encode_move_to_stream_response(w: &mut PayloadWriter, v: &MoveToStreamResponse) {
    let _ = (w, v);
}

pub fn decode_move_to_stream_response(c: &mut PayloadCursor) -> Result<MoveToStreamResponse, ParseError> {
    let _ = c;
    Ok(MoveToStreamResponse {})
}

#[derive(Debug, Clone)]
pub struct DeleteDlsRequest {
    pub stream: String,
    pub group: String,
    pub seq: u64,
}

pub fn encode_delete_dls_request(w: &mut PayloadWriter, v: &DeleteDlsRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
    w.put_u64(v.seq);
}

pub fn decode_delete_dls_request(c: &mut PayloadCursor) -> Result<DeleteDlsRequest, ParseError> {
    Ok(DeleteDlsRequest {
        stream: c.read_string()?,
        group: c.read_string()?,
        seq: c.read_u64()?
    })
}

#[derive(Debug, Clone)]
pub struct DeleteDlsResponse {
}

pub fn encode_delete_dls_response(w: &mut PayloadWriter, v: &DeleteDlsResponse) {
    let _ = (w, v);
}

pub fn decode_delete_dls_response(c: &mut PayloadCursor) -> Result<DeleteDlsResponse, ParseError> {
    let _ = c;
    Ok(DeleteDlsResponse {})
}

#[derive(Debug, Clone)]
pub struct PurgeDlsRequest {
    pub stream: String,
    pub group: String,
}

pub fn encode_purge_dls_request(w: &mut PayloadWriter, v: &PurgeDlsRequest) {
    w.put_str(&v.stream);
    w.put_str(&v.group);
}

pub fn decode_purge_dls_request(c: &mut PayloadCursor) -> Result<PurgeDlsRequest, ParseError> {
    Ok(PurgeDlsRequest {
        stream: c.read_string()?,
        group: c.read_string()?
    })
}

#[derive(Debug, Clone)]
pub struct PurgeDlsResponse {
    pub purged: u32,
}

pub fn encode_purge_dls_response(w: &mut PayloadWriter, v: &PurgeDlsResponse) {
    w.put_u32(v.purged);
}

pub fn decode_purge_dls_response(c: &mut PayloadCursor) -> Result<PurgeDlsResponse, ParseError> {
    Ok(PurgeDlsResponse {
        purged: c.read_u32()?
    })
}

pub enum Op {
    SessionHello(SessionHello),
    MapSet(MapSetRequest),
    MapGet(MapGetRequest),
    MapDelete(MapDeleteRequest),
    MapIncrement(MapIncrementRequest),
    MapClearAll(MapClearAllRequest),
    MapClearPrefix(MapClearPrefixRequest),
    CreateQueue(CreateQueueRequest),
    Push(PushRequest),
    Consume(ConsumeRequest),
    Ack(AckRequest),
    Nack(NackRequest),
    QueueExists(QueueExistsRequest),
    DescribeQueue(DescribeQueueRequest),
    DeleteQueue(DeleteQueueRequest),
    PeekDlq(PeekDlqRequest),
    MoveToQueue(MoveToQueueRequest),
    DeleteDlq(DeleteDlqRequest),
    PurgeDlq(PurgeDlqRequest),
    RenewLeases(RenewLeasesRequest),
    StopWaiting(StopWaitingRequest),
    Publish(PublishRequest),
    Subscribe(SubscribeRequest),
    Unsubscribe(UnsubscribeRequest),
    CreateStream(CreateStreamRequest),
    StreamPublish(StreamServicePublishRequest),
    Fetch(FetchRequest),
    JoinGroup(JoinGroupRequest),
    UpdateBatch(UpdateBatchRequest),
    UpdateBatches(UpdateBatchesRequest),
    Seek(SeekRequest),
    StreamExists(StreamExistsRequest),
    DescribeStream(DescribeStreamRequest),
    DeleteStream(DeleteStreamRequest),
    LeaveGroup(LeaveGroupRequest),
    PeekDls(PeekDlsRequest),
    MoveToStream(MoveToStreamRequest),
    DeleteDls(DeleteDlsRequest),
    PurgeDls(PurgeDlsRequest),
}

pub enum ResPayload {
    SessionHello(SessionReady),
    MapSet(MapSetResponse),
    MapGet(MapGetResponse),
    MapDelete(MapDeleteResponse),
    MapIncrement(MapIncrementResponse),
    MapClearAll(MapClearAllResponse),
    MapClearPrefix(MapClearPrefixResponse),
    CreateQueue(CreateQueueResponse),
    Push(PushResponse),
    Consume(ConsumeResponse),
    Ack(AckResponse),
    Nack(NackResponse),
    QueueExists(QueueExistsResponse),
    DescribeQueue(DescribeQueueResponse),
    DeleteQueue(DeleteQueueResponse),
    PeekDlq(PeekDlqResponse),
    MoveToQueue(MoveToQueueResponse),
    DeleteDlq(DeleteDlqResponse),
    PurgeDlq(PurgeDlqResponse),
    RenewLeases(RenewLeasesResponse),
    StopWaiting(StopWaitingResponse),
    Publish(PublishResponse),
    Subscribe(SubscribeResponse),
    Unsubscribe(UnsubscribeResponse),
    CreateStream(CreateStreamResponse),
    StreamPublish(StreamServicePublishResponse),
    Fetch(FetchResponse),
    JoinGroup(JoinGroupResponse),
    UpdateBatch(UpdateBatchResponse),
    UpdateBatches(UpdateBatchesResponse),
    Seek(SeekResponse),
    StreamExists(StreamExistsResponse),
    DescribeStream(DescribeStreamResponse),
    DeleteStream(DeleteStreamResponse),
    LeaveGroup(LeaveGroupResponse),
    PeekDls(PeekDlsResponse),
    MoveToStream(MoveToStreamResponse),
    DeleteDls(DeleteDlsResponse),
    PurgeDls(PurgeDlsResponse),
}

pub fn decode_op(opcode: u8, payload: Bytes) -> Result<Op, ParseError> {
    let mut c = PayloadCursor::new(payload);
    match opcode {
        1 => Ok(Op::SessionHello(decode_session_hello(&mut c)?)),
        10 => Ok(Op::MapSet(decode_map_set_request(&mut c)?)),
        11 => Ok(Op::MapGet(decode_map_get_request(&mut c)?)),
        12 => Ok(Op::MapDelete(decode_map_delete_request(&mut c)?)),
        13 => Ok(Op::MapIncrement(decode_map_increment_request(&mut c)?)),
        14 => Ok(Op::MapClearAll(decode_map_clear_all_request(&mut c)?)),
        15 => Ok(Op::MapClearPrefix(decode_map_clear_prefix_request(&mut c)?)),
        20 => Ok(Op::CreateQueue(decode_create_queue_request(&mut c)?)),
        21 => Ok(Op::Push(decode_push_request(&mut c)?)),
        22 => Ok(Op::Consume(decode_consume_request(&mut c)?)),
        23 => Ok(Op::Ack(decode_ack_request(&mut c)?)),
        24 => Ok(Op::Nack(decode_nack_request(&mut c)?)),
        25 => Ok(Op::QueueExists(decode_queue_exists_request(&mut c)?)),
        26 => Ok(Op::DescribeQueue(decode_describe_queue_request(&mut c)?)),
        27 => Ok(Op::DeleteQueue(decode_delete_queue_request(&mut c)?)),
        28 => Ok(Op::PeekDlq(decode_peek_dlq_request(&mut c)?)),
        29 => Ok(Op::MoveToQueue(decode_move_to_queue_request(&mut c)?)),
        30 => Ok(Op::DeleteDlq(decode_delete_dlq_request(&mut c)?)),
        31 => Ok(Op::PurgeDlq(decode_purge_dlq_request(&mut c)?)),
        32 => Ok(Op::RenewLeases(decode_renew_leases_request(&mut c)?)),
        33 => Ok(Op::StopWaiting(decode_stop_waiting_request(&mut c)?)),
        40 => Ok(Op::Publish(decode_publish_request(&mut c)?)),
        41 => Ok(Op::Subscribe(decode_subscribe_request(&mut c)?)),
        42 => Ok(Op::Unsubscribe(decode_unsubscribe_request(&mut c)?)),
        50 => Ok(Op::CreateStream(decode_create_stream_request(&mut c)?)),
        51 => Ok(Op::StreamPublish(decode_stream_service_publish_request(&mut c)?)),
        52 => Ok(Op::Fetch(decode_fetch_request(&mut c)?)),
        53 => Ok(Op::JoinGroup(decode_join_group_request(&mut c)?)),
        54 => Ok(Op::UpdateBatch(decode_update_batch_request(&mut c)?)),
        55 => Ok(Op::UpdateBatches(decode_update_batches_request(&mut c)?)),
        56 => Ok(Op::Seek(decode_seek_request(&mut c)?)),
        57 => Ok(Op::StreamExists(decode_stream_exists_request(&mut c)?)),
        58 => Ok(Op::DescribeStream(decode_describe_stream_request(&mut c)?)),
        59 => Ok(Op::DeleteStream(decode_delete_stream_request(&mut c)?)),
        60 => Ok(Op::LeaveGroup(decode_leave_group_request(&mut c)?)),
        61 => Ok(Op::PeekDls(decode_peek_dls_request(&mut c)?)),
        62 => Ok(Op::MoveToStream(decode_move_to_stream_request(&mut c)?)),
        63 => Ok(Op::DeleteDls(decode_delete_dls_request(&mut c)?)),
        64 => Ok(Op::PurgeDls(decode_purge_dls_request(&mut c)?)),
        _ => Err(ParseError::Invalid(format!("unknown opcode {opcode}"))),
    }
}

/// Serializes a successful response body (empty message → empty body).
pub fn encode_res(p: &ResPayload) -> Bytes {
    let mut w = PayloadWriter::new();
    match p {
        ResPayload::SessionHello(v) => encode_session_ready(&mut w, v),
        ResPayload::MapSet(v) => encode_map_set_response(&mut w, v),
        ResPayload::MapGet(v) => encode_map_get_response(&mut w, v),
        ResPayload::MapDelete(v) => encode_map_delete_response(&mut w, v),
        ResPayload::MapIncrement(v) => encode_map_increment_response(&mut w, v),
        ResPayload::MapClearAll(v) => encode_map_clear_all_response(&mut w, v),
        ResPayload::MapClearPrefix(v) => encode_map_clear_prefix_response(&mut w, v),
        ResPayload::CreateQueue(v) => encode_create_queue_response(&mut w, v),
        ResPayload::Push(v) => encode_push_response(&mut w, v),
        ResPayload::Consume(v) => encode_consume_response(&mut w, v),
        ResPayload::Ack(v) => encode_ack_response(&mut w, v),
        ResPayload::Nack(v) => encode_nack_response(&mut w, v),
        ResPayload::QueueExists(v) => encode_queue_exists_response(&mut w, v),
        ResPayload::DescribeQueue(v) => encode_describe_queue_response(&mut w, v),
        ResPayload::DeleteQueue(v) => encode_delete_queue_response(&mut w, v),
        ResPayload::PeekDlq(v) => encode_peek_dlq_response(&mut w, v),
        ResPayload::MoveToQueue(v) => encode_move_to_queue_response(&mut w, v),
        ResPayload::DeleteDlq(v) => encode_delete_dlq_response(&mut w, v),
        ResPayload::PurgeDlq(v) => encode_purge_dlq_response(&mut w, v),
        ResPayload::RenewLeases(v) => encode_renew_leases_response(&mut w, v),
        ResPayload::StopWaiting(v) => encode_stop_waiting_response(&mut w, v),
        ResPayload::Publish(v) => encode_publish_response(&mut w, v),
        ResPayload::Subscribe(v) => encode_subscribe_response(&mut w, v),
        ResPayload::Unsubscribe(v) => encode_unsubscribe_response(&mut w, v),
        ResPayload::CreateStream(v) => encode_create_stream_response(&mut w, v),
        ResPayload::StreamPublish(v) => encode_stream_service_publish_response(&mut w, v),
        ResPayload::Fetch(v) => encode_fetch_response(&mut w, v),
        ResPayload::JoinGroup(v) => encode_join_group_response(&mut w, v),
        ResPayload::UpdateBatch(v) => encode_update_batch_response(&mut w, v),
        ResPayload::UpdateBatches(v) => encode_update_batches_response(&mut w, v),
        ResPayload::Seek(v) => encode_seek_response(&mut w, v),
        ResPayload::StreamExists(v) => encode_stream_exists_response(&mut w, v),
        ResPayload::DescribeStream(v) => encode_describe_stream_response(&mut w, v),
        ResPayload::DeleteStream(v) => encode_delete_stream_response(&mut w, v),
        ResPayload::LeaveGroup(v) => encode_leave_group_response(&mut w, v),
        ResPayload::PeekDls(v) => encode_peek_dls_response(&mut w, v),
        ResPayload::MoveToStream(v) => encode_move_to_stream_response(&mut w, v),
        ResPayload::DeleteDls(v) => encode_delete_dls_response(&mut w, v),
        ResPayload::PurgeDls(v) => encode_purge_dls_response(&mut w, v),
    }
    w.into_bytes()
}

/// Round-trips a wire body for the codec-fixture suites.
#[doc(hidden)]
pub fn fixture_roundtrip(name: &str, data: &[u8]) -> Option<Vec<u8>> {
    let mut c = PayloadCursor::new(Bytes::copy_from_slice(data));
    let mut w = PayloadWriter::new();
    match name {
        "FrameHeader" => encode_frame_header(&mut w, &decode_frame_header(&mut c).ok()?),
        "ErrorDetail" => encode_error_detail(&mut w, &decode_error_detail(&mut c).ok()?),
        "SessionHello" => encode_session_hello(&mut w, &decode_session_hello(&mut c).ok()?),
        "SessionReady" => encode_session_ready(&mut w, &decode_session_ready(&mut c).ok()?),
        "MapSetRequest" => encode_map_set_request(&mut w, &decode_map_set_request(&mut c).ok()?),
        "MapSetResponse" => encode_map_set_response(&mut w, &decode_map_set_response(&mut c).ok()?),
        "MapGetRequest" => encode_map_get_request(&mut w, &decode_map_get_request(&mut c).ok()?),
        "MapGetResponse" => encode_map_get_response(&mut w, &decode_map_get_response(&mut c).ok()?),
        "MapDeleteRequest" => encode_map_delete_request(&mut w, &decode_map_delete_request(&mut c).ok()?),
        "MapDeleteResponse" => encode_map_delete_response(&mut w, &decode_map_delete_response(&mut c).ok()?),
        "MapIncrementRequest" => encode_map_increment_request(&mut w, &decode_map_increment_request(&mut c).ok()?),
        "MapIncrementResponse" => encode_map_increment_response(&mut w, &decode_map_increment_response(&mut c).ok()?),
        "MapClearAllRequest" => encode_map_clear_all_request(&mut w, &decode_map_clear_all_request(&mut c).ok()?),
        "MapClearAllResponse" => encode_map_clear_all_response(&mut w, &decode_map_clear_all_response(&mut c).ok()?),
        "MapClearPrefixRequest" => encode_map_clear_prefix_request(&mut w, &decode_map_clear_prefix_request(&mut c).ok()?),
        "MapClearPrefixResponse" => encode_map_clear_prefix_response(&mut w, &decode_map_clear_prefix_response(&mut c).ok()?),
        "QueueDefinition" => encode_queue_definition(&mut w, &decode_queue_definition(&mut c).ok()?),
        "CreateQueueRequest" => encode_create_queue_request(&mut w, &decode_create_queue_request(&mut c).ok()?),
        "CreateQueueResponse" => encode_create_queue_response(&mut w, &decode_create_queue_response(&mut c).ok()?),
        "PushItem" => encode_push_item(&mut w, &decode_push_item(&mut c).ok()?),
        "PushRequest" => encode_push_request(&mut w, &decode_push_request(&mut c).ok()?),
        "PushResponse" => encode_push_response(&mut w, &decode_push_response(&mut c).ok()?),
        "QueueMessage" => encode_queue_message(&mut w, &decode_queue_message(&mut c).ok()?),
        "ConsumeRequest" => encode_consume_request(&mut w, &decode_consume_request(&mut c).ok()?),
        "ConsumeResponse" => encode_consume_response(&mut w, &decode_consume_response(&mut c).ok()?),
        "AckRequest" => encode_ack_request(&mut w, &decode_ack_request(&mut c).ok()?),
        "AckResponse" => encode_ack_response(&mut w, &decode_ack_response(&mut c).ok()?),
        "NackRequest" => encode_nack_request(&mut w, &decode_nack_request(&mut c).ok()?),
        "NackResponse" => encode_nack_response(&mut w, &decode_nack_response(&mut c).ok()?),
        "QueueLease" => encode_queue_lease(&mut w, &decode_queue_lease(&mut c).ok()?),
        "RenewLeasesRequest" => encode_renew_leases_request(&mut w, &decode_renew_leases_request(&mut c).ok()?),
        "RenewLeasesResponse" => encode_renew_leases_response(&mut w, &decode_renew_leases_response(&mut c).ok()?),
        "StopWaitingRequest" => encode_stop_waiting_request(&mut w, &decode_stop_waiting_request(&mut c).ok()?),
        "StopWaitingResponse" => encode_stop_waiting_response(&mut w, &decode_stop_waiting_response(&mut c).ok()?),
        "QueueExistsRequest" => encode_queue_exists_request(&mut w, &decode_queue_exists_request(&mut c).ok()?),
        "QueueExistsResponse" => encode_queue_exists_response(&mut w, &decode_queue_exists_response(&mut c).ok()?),
        "DescribeQueueRequest" => encode_describe_queue_request(&mut w, &decode_describe_queue_request(&mut c).ok()?),
        "DescribeQueueResponse" => encode_describe_queue_response(&mut w, &decode_describe_queue_response(&mut c).ok()?),
        "DeleteQueueRequest" => encode_delete_queue_request(&mut w, &decode_delete_queue_request(&mut c).ok()?),
        "DeleteQueueResponse" => encode_delete_queue_response(&mut w, &decode_delete_queue_response(&mut c).ok()?),
        "DlqMessage" => encode_dlq_message(&mut w, &decode_dlq_message(&mut c).ok()?),
        "PeekDlqRequest" => encode_peek_dlq_request(&mut w, &decode_peek_dlq_request(&mut c).ok()?),
        "PeekDlqResponse" => encode_peek_dlq_response(&mut w, &decode_peek_dlq_response(&mut c).ok()?),
        "MoveToQueueRequest" => encode_move_to_queue_request(&mut w, &decode_move_to_queue_request(&mut c).ok()?),
        "MoveToQueueResponse" => encode_move_to_queue_response(&mut w, &decode_move_to_queue_response(&mut c).ok()?),
        "DeleteDlqRequest" => encode_delete_dlq_request(&mut w, &decode_delete_dlq_request(&mut c).ok()?),
        "DeleteDlqResponse" => encode_delete_dlq_response(&mut w, &decode_delete_dlq_response(&mut c).ok()?),
        "PurgeDlqRequest" => encode_purge_dlq_request(&mut w, &decode_purge_dlq_request(&mut c).ok()?),
        "PurgeDlqResponse" => encode_purge_dlq_response(&mut w, &decode_purge_dlq_response(&mut c).ok()?),
        "PublishRequest" => encode_publish_request(&mut w, &decode_publish_request(&mut c).ok()?),
        "PublishResponse" => encode_publish_response(&mut w, &decode_publish_response(&mut c).ok()?),
        "SubscribeRequest" => encode_subscribe_request(&mut w, &decode_subscribe_request(&mut c).ok()?),
        "SubscribeResponse" => encode_subscribe_response(&mut w, &decode_subscribe_response(&mut c).ok()?),
        "UnsubscribeRequest" => encode_unsubscribe_request(&mut w, &decode_unsubscribe_request(&mut c).ok()?),
        "UnsubscribeResponse" => encode_unsubscribe_response(&mut w, &decode_unsubscribe_response(&mut c).ok()?),
        "PubSubMessage" => encode_pub_sub_message(&mut w, &decode_pub_sub_message(&mut c).ok()?),
        "ConsumerIdentity" => encode_consumer_identity(&mut w, &decode_consumer_identity(&mut c).ok()?),
        "StreamDefinition" => encode_stream_definition(&mut w, &decode_stream_definition(&mut c).ok()?),
        "CreateStreamRequest" => encode_create_stream_request(&mut w, &decode_create_stream_request(&mut c).ok()?),
        "CreateStreamResponse" => encode_create_stream_response(&mut w, &decode_create_stream_response(&mut c).ok()?),
        "StreamPubItem" => encode_stream_pub_item(&mut w, &decode_stream_pub_item(&mut c).ok()?),
        "StreamServicePublishRequest" => encode_stream_service_publish_request(&mut w, &decode_stream_service_publish_request(&mut c).ok()?),
        "StreamServicePublishResponse" => encode_stream_service_publish_response(&mut w, &decode_stream_service_publish_response(&mut c).ok()?),
        "FetchLimits" => encode_fetch_limits(&mut w, &decode_fetch_limits(&mut c).ok()?),
        "FetchRequest" => encode_fetch_request(&mut w, &decode_fetch_request(&mut c).ok()?),
        "StreamMessage" => encode_stream_message(&mut w, &decode_stream_message(&mut c).ok()?),
        "FetchBatch" => encode_fetch_batch(&mut w, &decode_fetch_batch(&mut c).ok()?),
        "FetchResponse" => encode_fetch_response(&mut w, &decode_fetch_response(&mut c).ok()?),
        "JoinGroupRequest" => encode_join_group_request(&mut w, &decode_join_group_request(&mut c).ok()?),
        "JoinGroupResponse" => encode_join_group_response(&mut w, &decode_join_group_response(&mut c).ok()?),
        "LeaveGroupRequest" => encode_leave_group_request(&mut w, &decode_leave_group_request(&mut c).ok()?),
        "LeaveGroupResponse" => encode_leave_group_response(&mut w, &decode_leave_group_response(&mut c).ok()?),
        "BatchUpdate" => encode_batch_update(&mut w, &decode_batch_update(&mut c).ok()?),
        "UpdateBatchRequest" => encode_update_batch_request(&mut w, &decode_update_batch_request(&mut c).ok()?),
        "UpdateBatchResponse" => encode_update_batch_response(&mut w, &decode_update_batch_response(&mut c).ok()?),
        "UpdateBatchesRequest" => encode_update_batches_request(&mut w, &decode_update_batches_request(&mut c).ok()?),
        "UpdateFailure" => encode_update_failure(&mut w, &decode_update_failure(&mut c).ok()?),
        "UpdateBatchesResponse" => encode_update_batches_response(&mut w, &decode_update_batches_response(&mut c).ok()?),
        "SeekRequest" => encode_seek_request(&mut w, &decode_seek_request(&mut c).ok()?),
        "SeekResponse" => encode_seek_response(&mut w, &decode_seek_response(&mut c).ok()?),
        "StreamExistsRequest" => encode_stream_exists_request(&mut w, &decode_stream_exists_request(&mut c).ok()?),
        "StreamExistsResponse" => encode_stream_exists_response(&mut w, &decode_stream_exists_response(&mut c).ok()?),
        "DescribeStreamRequest" => encode_describe_stream_request(&mut w, &decode_describe_stream_request(&mut c).ok()?),
        "DescribeStreamResponse" => encode_describe_stream_response(&mut w, &decode_describe_stream_response(&mut c).ok()?),
        "DeleteStreamRequest" => encode_delete_stream_request(&mut w, &decode_delete_stream_request(&mut c).ok()?),
        "DeleteStreamResponse" => encode_delete_stream_response(&mut w, &decode_delete_stream_response(&mut c).ok()?),
        "DlsEntry" => encode_dls_entry(&mut w, &decode_dls_entry(&mut c).ok()?),
        "PeekDlsRequest" => encode_peek_dls_request(&mut w, &decode_peek_dls_request(&mut c).ok()?),
        "PeekDlsResponse" => encode_peek_dls_response(&mut w, &decode_peek_dls_response(&mut c).ok()?),
        "MoveToStreamRequest" => encode_move_to_stream_request(&mut w, &decode_move_to_stream_request(&mut c).ok()?),
        "MoveToStreamResponse" => encode_move_to_stream_response(&mut w, &decode_move_to_stream_response(&mut c).ok()?),
        "DeleteDlsRequest" => encode_delete_dls_request(&mut w, &decode_delete_dls_request(&mut c).ok()?),
        "DeleteDlsResponse" => encode_delete_dls_response(&mut w, &decode_delete_dls_response(&mut c).ok()?),
        "PurgeDlsRequest" => encode_purge_dls_request(&mut w, &decode_purge_dls_request(&mut c).ok()?),
        "PurgeDlsResponse" => encode_purge_dls_response(&mut w, &decode_purge_dls_response(&mut c).ok()?),
        _ => return None,
    }
    Some(w.into_bytes().to_vec())
}
