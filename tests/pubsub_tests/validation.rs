use super::*;

// @scenario rust_pubsub_subscribe_hash_in_middle_rejected
#[tokio::test]
async fn test_subscribe_hash_in_middle_rejected() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "bad1".to_string();
    let (tx, _rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    assert!(manager.subscribe(&client_id, "sensors/#/temp").is_err());
    assert!(manager.subscribe(&client_id, "#/temp").is_err());
    assert!(manager.subscribe(&client_id, "a/#/b").is_err());
}

// @scenario rust_pubsub_subscribe_hash_at_end_ok
#[tokio::test]
async fn test_subscribe_hash_at_end_ok() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "ok1".to_string();
    let (tx, _rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    assert!(manager.subscribe(&client_id, "sensors/#").is_ok());
    assert!(manager.subscribe(&client_id, "#").is_ok());
    assert!(manager.subscribe(&client_id, "a/b/#").is_ok());
}

// @scenario rust_pubsub_subscribe_empty_pattern_rejected
#[tokio::test]
async fn test_subscribe_empty_pattern_rejected() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "bad2".to_string();
    let (tx, _rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    assert!(manager.subscribe(&client_id, "").is_err());
}

// @scenario rust_pubsub_subscribe_empty_segment_rejected
#[tokio::test]
async fn test_subscribe_empty_segment_rejected() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "bad3".to_string();
    let (tx, _rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    assert!(manager.subscribe(&client_id, "sensors//temp").is_err());
    assert!(manager.subscribe(&client_id, "/temp").is_err());
    assert!(manager.subscribe(&client_id, "temp/").is_err());
}

// @scenario rust_pubsub_subscribe_plus_anywhere_ok
#[tokio::test]
async fn test_subscribe_plus_anywhere_ok() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "ok2".to_string();
    let (tx, _rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    assert!(manager.subscribe(&client_id, "sensors/+/temp").is_ok());
    assert!(manager.subscribe(&client_id, "+").is_ok());
    assert!(manager.subscribe(&client_id, "a/+/b/+/c").is_ok());
    assert!(manager.subscribe(&client_id, "sensors/temp+").is_err());
    assert!(manager.subscribe(&client_id, "sensors/#suffix").is_err());
}

// @scenario rust_pubsub_publish_with_plus_rejected
#[tokio::test]
async fn test_publish_with_plus_rejected() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    assert!(manager
        .publish("sensors/+/temp", Bytes::from("x"), false, false, None)
        .is_err());
    assert!(manager
        .publish("+", Bytes::from("x"), false, false, None)
        .is_err());
    assert!(manager
        .publish("sensors/temp+", Bytes::from("x"), false, false, None)
        .is_err());
    assert!(manager
        .publish("a/+/b", Bytes::from("x"), false, false, None)
        .is_err());
}

// @scenario rust_pubsub_publish_with_hash_rejected
#[tokio::test]
async fn test_publish_with_hash_rejected() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    assert!(manager
        .publish("sensors/#", Bytes::from("x"), false, false, None)
        .is_err());
    assert!(manager
        .publish("#", Bytes::from("x"), false, false, None)
        .is_err());
    assert!(manager
        .publish("a/b/#", Bytes::from("x"), false, false, None)
        .is_err());
}

// @scenario rust_pubsub_publish_empty_topic_rejected
#[tokio::test]
async fn test_publish_empty_topic_rejected() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    assert!(manager
        .publish("", Bytes::from("x"), false, false, None)
        .is_err());
}

// @scenario rust_pubsub_publish_empty_segment_rejected
#[tokio::test]
async fn test_publish_empty_segment_rejected() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    assert!(manager
        .publish("sensors//temp", Bytes::from("x"), false, false, None)
        .is_err());
    assert!(manager
        .publish("/temp", Bytes::from("x"), false, false, None)
        .is_err());
    assert!(manager
        .publish("temp/", Bytes::from("x"), false, false, None)
        .is_err());
}

// @scenario rust_pubsub_publish_concrete_topic_ok
#[tokio::test]
async fn test_publish_concrete_topic_ok() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    assert!(manager
        .publish("sensors/temp", Bytes::from("x"), false, false, None)
        .is_ok());
    assert!(manager
        .publish("a", Bytes::from("x"), false, false, None)
        .is_ok());
    assert!(manager
        .publish("a/b/c/d", Bytes::from("x"), false, false, None)
        .is_ok());
}

// @scenario rust_pubsub_subscribe_invalid_pattern_no_delivery
#[tokio::test]
async fn test_subscribe_invalid_pattern_no_delivery() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "bad_sub".to_string();
    let (tx, mut rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    assert!(manager.subscribe(&client_id, "sensors/#/temp").is_err());
    let count = manager.publish("sensors/real/temp", Bytes::from("data"), false, false, None);
    assert_eq!(
        count,
        Ok(0),
        "Invalid subscription should not receive messages"
    );

    let result = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
    assert!(result.is_err(), "Should not receive any message");
}

// @scenario rust_pubsub_publish_with_wildcard_no_delivery
#[tokio::test]
async fn test_publish_with_wildcard_no_delivery() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "sub1".to_string();
    let (tx, mut rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);
    manager.subscribe(&client_id, "sensors/+/temp").unwrap();

    assert!(manager
        .publish("sensors/+/temp", Bytes::from("data"), false, false, None)
        .is_err());

    let result = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
    assert!(result.is_err(), "Should not receive any message");
}
