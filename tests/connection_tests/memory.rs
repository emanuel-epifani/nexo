use super::TestConnection;
use nexo::wire::wire_codec::{encode_stream_exists_request, PayloadWriter, StreamExistsRequest};
use std::process::Command;

const STREAM_EXISTS: u8 = 57;
const BATCH: usize = 500;
const MAX_GROWTH_KB: usize = 20 * 1024;

fn resident_kb() -> usize {
    let pid = std::process::id().to_string();
    let output = Command::new("ps").args(["-o", "rss=", "-p", &pid]).output().expect("run ps");
    String::from_utf8_lossy(&output.stdout).trim().parse().expect("resident size")
}

#[tokio::test]
async fn conn_answered_requests_free_memory() {
    let (mut connection, _tmp) = TestConnection::open().await;
    let mut body = PayloadWriter::new();
    encode_stream_exists_request(&mut body, &StreamExistsRequest { stream: "missing".into() });
    let body = body.into_bytes();

    connection.request_many(STREAM_EXISTS, &body, BATCH).await;
    let before = resident_kb();
    for _ in 0..200 {
        connection.request_many(STREAM_EXISTS, &body, BATCH).await;
    }
    let growth = resident_kb().saturating_sub(before);

    assert!(growth < MAX_GROWTH_KB, "100k answered requests still hold {growth} KB");
}
