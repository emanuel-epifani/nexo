use super::*;

// @scenario rust_pubsub_basic_pub_sub
#[tokio::test]
async fn test_basic_pub_sub() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "sub1".to_string();
    let (tx, mut rx) = mpsc::channel(8192);

    // 1. Connect
    manager.connect(&client_id, tx);

    // 2. Subscribe
    let topic = "sensors/temp";
    manager.subscribe(&client_id, topic).unwrap();

    // 3. Publish
    let payload = Bytes::from("24.5");
    let count = manager.publish(topic, payload.clone(), false, false, None);
    assert_eq!(count, Ok(1), "Should deliver to 1 subscriber");

    // 4. Verify Receipt
    let msg = rx.recv().await.expect("Should receive message");
    assert_eq!(msg.topic, topic);
    assert_eq!(msg.payload, payload);
}

// @scenario rust_pubsub_wildcard_plus_single_level
#[tokio::test]
async fn test_wildcard_plus_single_level() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "wild_plus".to_string();
    let (tx, mut rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    // Subscribe to "home/+/status"
    manager.subscribe(&client_id, "home/+/status").unwrap();

    // MATCH: "home/kitchen/status"
    manager
        .publish("home/kitchen/status", Bytes::from("on"), false, false, None)
        .unwrap();
    let msg = rx.recv().await.expect("Should match + wildcard");
    assert_eq!(msg.topic, "home/kitchen/status");

    // NO MATCH: "home/kitchen/fridge/status" (too deep)
    let count = manager.publish(
        "home/kitchen/fridge/status",
        Bytes::from("off"),
        false,
        false,
        None,
    );
    assert_eq!(count, Ok(0), "Should not match nested levels");

    // NO MATCH: "home/status" (too shallow)
    let count = manager.publish("home/status", Bytes::from("err"), false, false, None);
    assert_eq!(count, Ok(0));
}

// @scenario rust_pubsub_wildcard_hash_multi_level
#[tokio::test]
async fn test_wildcard_hash_multi_level() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "wild_hash".to_string();
    let (tx, mut rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    // Subscribe to "logs/#"
    manager.subscribe(&client_id, "logs/#").unwrap();

    // MATCH: "logs/error"
    manager
        .publish("logs/error", Bytes::from("e1"), false, false, None)
        .unwrap();
    assert_eq!(rx.recv().await.unwrap().topic, "logs/error");

    // MATCH: "logs/app/backend/error" (deep)
    manager
        .publish(
            "logs/app/backend/error",
            Bytes::from("e2"),
            false,
            false,
            None,
        )
        .unwrap();
    assert_eq!(rx.recv().await.unwrap().topic, "logs/app/backend/error");
}

// @scenario rust_pubsub_global_hash_subscriber
#[tokio::test]
async fn test_global_hash_subscriber() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "global".to_string();
    let (tx, mut rx) = mpsc::channel(8192);

    manager.connect(&client_id, tx);
    manager.subscribe(&client_id, "#").unwrap();

    // Should receive ALL messages from any topic
    manager
        .publish("sensors/temp", Bytes::from("1"), false, false, None)
        .unwrap();
    manager
        .publish("logs/error", Bytes::from("2"), false, false, None)
        .unwrap();
    manager
        .publish("any/random/topic", Bytes::from("3"), false, false, None)
        .unwrap();

    let msg1 = rx.recv().await.expect("Should receive message 1");
    let msg2 = rx.recv().await.expect("Should receive message 2");
    let msg3 = rx.recv().await.expect("Should receive message 3");

    // Verify all topics received
    let topics: Vec<String> = vec![msg1.topic.clone(), msg2.topic.clone(), msg3.topic.clone()];
    assert!(topics.contains(&"sensors/temp".to_string()));
    assert!(topics.contains(&"logs/error".to_string()));
    assert!(topics.contains(&"any/random/topic".to_string()));
}

// @scenario rust_pubsub_multiple_clients_same_topic
#[tokio::test]
async fn test_multiple_clients_same_topic() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let topic = "broadcast/news";

    // Create 3 clients subscribing to same topic
    let mut receivers = Vec::new();
    for i in 0..3 {
        let client_id = format!("client_{}", i);
        let (tx, rx) = mpsc::channel(8192);
        manager.connect(&client_id, tx);
        manager.subscribe(&client_id, topic).unwrap();
        receivers.push(rx);
    }

    // Publish one message
    let count = manager.publish(topic, Bytes::from("breaking_news"), false, false, None);
    assert_eq!(count, Ok(3), "Should deliver to all 3 subscribers");

    // All 3 clients should receive the message
    for mut rx in receivers {
        let msg = rx.recv().await.expect("Should receive message");
        assert_eq!(msg.topic, topic);
        assert_eq!(msg.payload, Bytes::from("breaking_news"));
    }
}

// @scenario rust_pubsub_multiple_wildcards_same_message
#[tokio::test]
async fn test_multiple_wildcards_same_message() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    // Client subscribes to multiple overlapping patterns
    let client_id = "multi_pattern".to_string();
    let (tx, mut rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    manager.subscribe(&client_id, "sensors/+/temp").unwrap();
    manager.subscribe(&client_id, "sensors/kitchen/+").unwrap();

    // Publish to topic that matches BOTH patterns
    manager
        .publish(
            "sensors/kitchen/temp",
            Bytes::from("data"),
            false,
            false,
            None,
        )
        .unwrap();

    // Should receive message only once (deduplicated by client_id)
    let msg1 = rx.recv().await.expect("Should receive message");
    assert_eq!(msg1.topic, "sensors/kitchen/temp");

    // Should not receive duplicate
    let result = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
    assert!(
        result.is_err(),
        "Should not receive duplicate from overlapping patterns"
    );
}
