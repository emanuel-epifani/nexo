//! Connection layer: one task per socket. Reads framed RpcRequests,
//! dispatches cheap ops inline in arrival order and the rest on spawned
//! tasks, forwards PubSub pushes as PUSH frames, and tears down all
//! session state when the socket closes.

use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};
use tokio_util::sync::CancellationToken;

use crate::brokers::pub_sub::PushQueue;
use crate::config::ServerConfig;
use crate::wire::wire_codec::{decode_op, encode_error_detail, encode_pub_sub_message};
use crate::wire::wire_codec::{ErrorDetail as WireErrorDetail, NexoErrorCode, PubSubMessage as PushProto};
use crate::wire::wire_codec::{PayloadWriter, META_ERROR};
use crate::transport::tcp::codec::{NexoCodec, OutboundFrame};
use crate::transport::tcp::dispatch::{dispatch, is_inline_op, ConnState};
use crate::transport::tcp::session::{ConnSession, SessionRegistry};
use crate::NexoEngine;

/// Frames already waiting share one flush, so one syscall.
const MAX_FRAMES_PER_FLUSH: usize = 256;

fn configure_socket(socket: &TcpStream) -> Result<(), String> {
    socket
        .set_nodelay(true)
        .map_err(|error| format!("Failed to set TCP_NODELAY: {error}"))
}

pub async fn handle_connection(
    socket: TcpStream,
    engine: NexoEngine,
    sessions: Arc<SessionRegistry>,
    server_config: ServerConfig,
) -> Result<(), String> {
    configure_socket(&socket)?;
    let peer = socket.peer_addr().map_or_else(|_| "unknown".into(), |address| address.to_string());
    let engine = Arc::new(engine);

    // The write half runs in a dedicated task fed by the outbound channel.
    // Reading remains independent until that bounded channel fills, at which
    // point backpressure intentionally stops the session from buffering more.
    let (outbound_tx, outbound_rx) = mpsc::channel(server_config.channel_capacity_socket_write);
    let (reader, writer) = socket.into_split();
    let mut framed_reader = FramedRead::new(reader, NexoCodec::new(server_config.max_payload_size));
    let mut writer_task = tokio::spawn(run_writer(
        writer,
        outbound_rx,
        server_config.max_payload_size,
    ));

    // Pubsub pushes for this session wait in a dedicated queue and are
    // bridged onto the socket as PUSH frames.
    let push_queue = Arc::new(PushQueue::new(peer, engine.pubsub.push_channel_capacity()));
    let pushes = Arc::clone(&push_queue);
    let outbound_bridge = outbound_tx.clone();
    let mut bridge_handle = tokio::spawn(async move {
        loop {
            let message = pushes.recv().await;
            let mut w = PayloadWriter::new();
            encode_pub_sub_message(&mut w, &PushProto {
                topic: message.topic.clone(),
                payload: message.payload.clone(),
                replay_pattern: message.replay_pattern.clone(),
            });
            let frame = OutboundFrame::PushPubSub { body: w.into_bytes() };
            if outbound_bridge.send(frame).await.is_err() {
                break;
            }
        }
    });

    let mut conn = ConnState {
        session: ConnSession::default(),
        push_queue,
        stop_waiting: CancellationToken::new(),
    };
    let mut request_set = tokio::task::JoinSet::new();
    let mut result = Ok(());

    loop {
        tokio::select! {
            frame = framed_reader.next() => {
                let frame = match frame {
                    Some(Ok(frame)) => frame,
                    Some(Err(err)) => {
                        result = Err(format!("Protocol error: {err}"));
                        break;
                    }
                    None => break,
                };

                let op = match decode_op(frame.meta, frame.payload) {
                    Ok(op) => op,
                    Err(error) => {
                        let mut w = PayloadWriter::new();
                        encode_error_detail(&mut w, &WireErrorDetail {
                            code: NexoErrorCode::InvalidArgument,
                            message: format!("malformed request: {error}"),
                            details: bytes::Bytes::new(),
                        });
                        if outbound_tx
                            .send(OutboundFrame::Response {
                                id: frame.id,
                                meta: META_ERROR,
                                body: w.into_bytes(),
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                        continue;
                    }
                };
                let id = frame.id;
                let inline = is_inline_op(&op);

                if inline {
                    let (meta, body) =
                        dispatch(&engine, &sessions, &mut conn, op).await;
                    if outbound_tx
                        .send(OutboundFrame::Response { id, meta, body })
                        .await
                        .is_err()
                    {
                        break;
                    }
                } else {
                    let outbound_tx = outbound_tx.clone();
                    let engine = Arc::clone(&engine);
                    let sessions = Arc::clone(&sessions);
                    let mut conn = conn.clone();
                    // A finished task keeps its memory until it is joined.
                    while request_set.try_join_next().is_some() {}
                    request_set.spawn(async move {
                        let (meta, body) = dispatch(&engine, &sessions, &mut conn, op).await;
                        let _ = outbound_tx
                            .send(OutboundFrame::Response { id, meta, body })
                            .await;
                    });
                }
            }
            _ = &mut writer_task => break,
            _ = &mut bridge_handle => break,
        }
    }

    // Session teardown: whatever ops are still flying keep their sender, but
    // the session is gone — pubsub and stream state is dropped now.
    if let Some(id) = conn.session.bound() {
        engine.pubsub.disconnect(id);
        engine.stream.disconnect(id).await;
        sessions.unregister(id);
    }
    writer_task.abort();
    bridge_handle.abort();
    request_set.shutdown().await;
    result
}

async fn run_writer(
    writer: OwnedWriteHalf,
    mut outbound_rx: mpsc::Receiver<OutboundFrame>,
    max_payload_size: usize,
) {
    let mut framed = FramedWrite::new(writer, NexoCodec::new(max_payload_size));
    let mut frames = Vec::with_capacity(MAX_FRAMES_PER_FLUSH);
    while outbound_rx.recv_many(&mut frames, MAX_FRAMES_PER_FLUSH).await > 0 {
        for frame in frames.drain(..) {
            if framed.feed(frame).await.is_err() {
                return;
            }
        }
        if framed.flush().await.is_err() {
            return;
        }
    }
}
