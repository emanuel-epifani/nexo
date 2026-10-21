//! Wire framing: fixed 11-byte header + positional-encoded body.
//!
//! Header: [Version: 1] [FrameType: 1] [Meta: 1] [CorrelationID: 4 BE] [PayloadLen: 4 BE]
//!   - Version : mismatched frames are rejected (stateless check).
//!   - Meta    : REQUEST → opcode (spec op id); RESPONSE → 0 ok / 1 error.
//!   - FrameType REQUEST carries op request bodies, RESPONSE carries op
//!     response bodies (ErrorDetail when meta=1), PUSH_PUBSUB carries a
//!     PubSubMessage body (CorrelationID unused -> 0).

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::wire::wire_codec::{decode_frame_header, encode_frame_header};
use crate::wire::wire_codec::{FrameHeader, FrameType, PayloadCursor, PayloadWriter};
use crate::wire::wire_codec::{FRAME_HEADER_SIZE, META_OK, PROTOCOL_VERSION};

#[derive(Debug)]
pub struct InboundFrame {
    pub id: u32,
    /// Opcode (the spec op id carried in the header meta byte).
    pub meta: u8,
    pub payload: Bytes,
}

pub enum OutboundFrame {
    Response { id: u32, meta: u8, body: Bytes },
    PushPubSub { body: Bytes },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseError {
    BadVersion(u8),
    UnknownFrameType(u8),
    PayloadTooLarge { len: usize, max: usize },
    Io,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadVersion(v) => write!(f, "unsupported protocol version 0x{v:02X}"),
            Self::UnknownFrameType(t) => write!(f, "unknown frame type 0x{t:02X}"),
            Self::PayloadTooLarge { len, max } => write!(f, "payload {len} exceeds max {max}"),
            Self::Io => write!(f, "io error"),
        }
    }
}

impl std::error::Error for ParseError {}

impl From<std::io::Error> for ParseError {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}

#[derive(Debug)]
pub struct NexoCodec {
    max_payload_size: usize,
}

impl NexoCodec {
    pub fn new(max_payload_size: usize) -> Self {
        Self { max_payload_size }
    }
}

impl Decoder for NexoCodec {
    type Item = InboundFrame;
    type Error = ParseError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < FRAME_HEADER_SIZE {
            return Ok(None);
        }

        let version = src[0];
        if version != PROTOCOL_VERSION {
            return Err(ParseError::BadVersion(version));
        }
        let mut c = PayloadCursor::new(Bytes::copy_from_slice(&src[..FRAME_HEADER_SIZE]));
        let h = decode_frame_header(&mut c).map_err(|_| ParseError::UnknownFrameType(src[1]))?;
        if h.frame_type != FrameType::Request {
            return Err(ParseError::UnknownFrameType(h.frame_type as u8));
        }
        let payload_len = h.payload_len as usize;
        if payload_len > self.max_payload_size {
            return Err(ParseError::PayloadTooLarge {
                len: payload_len,
                max: self.max_payload_size,
            });
        }
        if src.len() < FRAME_HEADER_SIZE + payload_len {
            src.reserve(FRAME_HEADER_SIZE + payload_len - src.len());
            return Ok(None);
        }

        src.advance(FRAME_HEADER_SIZE);
        let payload = src.split_to(payload_len).freeze();
        Ok(Some(InboundFrame {
            id: h.correlation_id,
            meta: h.meta,
            payload,
        }))
    }
}

impl Encoder<OutboundFrame> for NexoCodec {
    type Error = ParseError;

    fn encode(&mut self, frame: OutboundFrame, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let (frame_type, meta, id, body) = match frame {
            OutboundFrame::Response { id, meta, body } => (FrameType::Response, meta, id, body),
            OutboundFrame::PushPubSub { body } => (FrameType::PushPubsub, META_OK, 0, body),
        };
        let mut w = PayloadWriter::with_capacity(FRAME_HEADER_SIZE);
        encode_frame_header(
            &mut w,
            &FrameHeader {
                version: PROTOCOL_VERSION,
                frame_type,
                meta,
                correlation_id: id,
                payload_len: body.len() as u32,
            },
        );
        dst.reserve(FRAME_HEADER_SIZE + body.len());
        dst.extend_from_slice(&w.into_bytes());
        dst.put_slice(&body);
        Ok(())
    }
}
