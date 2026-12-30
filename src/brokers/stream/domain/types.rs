//! Size accounting and request limits of the stream broker.

/// Canonical per-event storage charge: fixed record overhead (framing,
/// sequence, timestamp and length fields) plus key and payload bytes.
/// Charged at insert and subtracted verbatim at retention, so the same
/// function must price both sides.
pub const EVENT_LOGICAL_OVERHEAD_BYTES: u64 = 26;

/// Fixed per-event logical size used by retention accounting.
#[inline]
pub fn event_logical_bytes(key_len: usize, payload_len: usize) -> u64 {
    EVENT_LOGICAL_OVERHEAD_BYTES + key_len as u64 + payload_len as u64
}

/// Encoded size of one event inside a FETCH page batch:
/// seq u64 + timestamp u64 + payload_len u32 + payload.
#[inline]
pub fn fetch_event_encoded_bytes(payload_len: usize) -> u64 {
    20 + payload_len as u64
}

#[inline]
pub fn fetch_batch_header_bytes(key_len: usize) -> u64 {
    28 + key_len as u64
}

pub const FETCH_PAGE_HEADER_BYTES: u64 = 12;

// ---------------------------------------------------------------------------
// Wire limits (server-side admission caps on request sizes)
// ---------------------------------------------------------------------------

pub const STREAM_MAX_PUBLISH_BATCH: usize = 65_536;
pub const STREAM_MAX_FETCH_BATCH_SIZE: usize = 65_536;
pub const STREAM_MAX_KEY_BATCH_SIZE: usize = 1_024;
pub const STREAM_MAX_KEY_BYTES: usize = 65_535;
