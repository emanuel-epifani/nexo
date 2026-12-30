use super::TestConnection;
use nexo::wire::wire_codec::{
    decode_consume_response, encode_consume_request, encode_create_queue_request, encode_push_request,
    ConsumeRequest, CreateQueueRequest, PayloadCursor, PayloadWriter, PushItem, PushRequest,
};
use std::time::Duration;
use tokio::time::timeout;

const CREATE_QUEUE: u8 = 20;
const PUSH: u8 = 21;
const CONSUME: u8 = 22;
const STOP_WAITING: u8 = 33;
const WAITING: usize = 2;

fn body<T>(encode: fn(&mut PayloadWriter, &T), request: &T) -> Vec<u8> {
    let mut writer = PayloadWriter::new();
    encode(&mut writer, request);
    writer.into_bytes().to_vec()
}

/// Messages in the consume responses: the other responses have no body.
fn consumed(responses: Vec<Vec<u8>>) -> usize {
    responses
        .into_iter()
        .filter(|response| !response.is_empty())
        .map(|response| {
            let mut cursor = PayloadCursor::new(response.into());
            decode_consume_response(&mut cursor).expect("consume response").messages.len()
        })
        .sum()
}

#[tokio::test]
async fn conn_stop_waiting_ends_long_polls() {
    let (mut connection, _tmp) = TestConnection::open().await;
    let queue = "waited".to_string();
    let create = CreateQueueRequest { queue: queue.clone(), visibility_timeout_ms: None, max_deliveries: None };
    let consume = body(encode_consume_request, &ConsumeRequest { queue: queue.clone(), batch_size: 1, wait_ms: 20_000 });
    let push = PushRequest { queue, items: vec![PushItem { payload: "msg".into(), priority: None }] };
    connection.request_many(CREATE_QUEUE, &body(encode_create_queue_request, &create), 1).await;

    connection.send_many(CONSUME, &consume, WAITING).await;
    connection.send_many(STOP_WAITING, &[], 1).await;
    let answers = timeout(Duration::from_secs(5), connection.receive_many(WAITING + 1)).await.expect("still waiting");
    assert_eq!(consumed(answers), 0);

    connection.send_many(CONSUME, &consume, 1).await;
    connection.send_many(PUSH, &body(encode_push_request, &push), 1).await;
    let answers = connection.receive_many(2).await;
    assert_eq!(consumed(answers), 1, "a consume sent after StopWaiting waits as usual");
}
