use nexo::config::Config;
use nexo::transport::tcp::connection::handle_connection;
use nexo::transport::tcp::session::SessionRegistry;
use nexo::wire::wire_codec::{
    encode_frame_header, encode_session_hello, FrameHeader, FrameType, PayloadWriter, SessionHello,
    FRAME_HEADER_SIZE, META_OK, PROTOCOL_VERSION,
};
use nexo::NexoEngine;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SESSION_HELLO: u8 = 1;

/// Raw client of a server running in this process.
struct TestConnection {
    socket: TcpStream,
}

impl TestConnection {
    async fn open() -> (Self, TempDir) {
        let temp_dir = tempfile::tempdir().expect("create tempdir");
        let path = |name: &str| temp_dir.path().join(name).to_str().expect("tempdir path is utf8").to_string();
        let mut config = Config::global().clone();
        config.queue.persistence_path = path("queues");
        config.stream.persistence_path = path("streams");
        config.pubsub.persistence_path = path("pubsub");

        let engine = NexoEngine::new(&config).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("local address");
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("accept");
            handle_connection(socket, engine, Arc::new(SessionRegistry::default()), config.server).await
        });

        let mut connection = Self { socket: TcpStream::connect(address).await.expect("connect") };
        let mut hello = PayloadWriter::new();
        encode_session_hello(&mut hello, &SessionHello { session_id: "test".into() });
        connection.request_many(SESSION_HELLO, &hello.into_bytes(), 1).await;
        (connection, temp_dir)
    }

    /// Send `count` copies of a request at once and wait for every response.
    async fn request_many(&mut self, op: u8, body: &[u8], count: usize) -> Vec<Vec<u8>> {
        self.send_many(op, body, count).await;
        self.receive_many(count).await
    }

    async fn send_many(&mut self, op: u8, body: &[u8], count: usize) {
        let mut frames = Vec::new();
        for id in 0..count {
            let mut header = PayloadWriter::with_capacity(FRAME_HEADER_SIZE);
            encode_frame_header(&mut header, &FrameHeader {
                version: PROTOCOL_VERSION,
                frame_type: FrameType::Request,
                meta: op,
                correlation_id: id as u32,
                payload_len: body.len() as u32,
            });
            frames.extend_from_slice(&header.into_bytes());
            frames.extend_from_slice(body);
        }
        self.socket.write_all(&frames).await.expect("send requests");
    }

    async fn receive_many(&mut self, count: usize) -> Vec<Vec<u8>> {
        let mut bodies = Vec::with_capacity(count);
        for _ in 0..count {
            let mut header = [0; FRAME_HEADER_SIZE];
            self.socket.read_exact(&mut header).await.expect("response header");
            assert_eq!(header[2], META_OK, "request rejected");
            let len = u32::from_be_bytes([header[7], header[8], header[9], header[10]]);
            let mut body = vec![0; len as usize];
            self.socket.read_exact(&mut body).await.expect("response body");
            bodies.push(body);
        }
        bodies
    }
}

mod memory;
mod stop_waiting;
