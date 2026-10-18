//! Custom framed TCP transport: 11-byte header + positional bodies.
//! `codec` does framing, `dispatch` routes the RpcRequest oneof to the
//! broker managers, `connection` owns the per-socket session lifecycle.

pub mod codec;
pub mod connection;
pub mod dispatch;
pub mod session;
