use super::*;

#[tokio::test]
async fn pubsub_retained_messages() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let topic = "config/settings";

    // 1. Publish Retained (No subscribers yet)
    manager
        .publish(topic, Bytes::from("dark_mode"), true, false, None)
        .unwrap();

    // 2. New Client Connects & Subscribes
    let client_id = "late_joiner".to_string();
    let queue = push_queue(8192);
    manager.connect(&client_id, queue.clone());

    manager.subscribe(&client_id, topic).unwrap();

    // 3. Should receive retained message immediately
    let msg = queue.recv().await;
    assert_eq!(msg.topic, topic);
    assert_eq!(msg.payload, Bytes::from("dark_mode"));
}

#[tokio::test]
async fn pubsub_retained_with_custom_ttl() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let topic = "sensors/temp";

    // Publish retained with custom TTL (2 seconds)
    manager
        .publish(topic, Bytes::from("23.5"), true, false, Some(2))
        .unwrap();

    // Subscribe immediately - should receive retained
    let client_id = "sub1".to_string();
    let queue = push_queue(8192);
    manager.connect(&client_id, queue.clone());
    manager.subscribe(&client_id, topic).unwrap();

    let msg = queue.recv().await;
    assert_eq!(msg.payload, Bytes::from("23.5"));

    // Wait for TTL to expire (2s + buffer)
    tokio::time::sleep(Duration::from_secs(3)).await;

    // New subscriber should NOT receive expired retained
    let client_id2 = "sub2".to_string();
    let queue2 = push_queue(8192);
    manager.connect(&client_id2, queue2.clone());
    manager.subscribe(&client_id2, topic).unwrap();

    // Should timeout (no retained message)
    let result = tokio::time::timeout(Duration::from_millis(100), queue2.recv()).await;
    assert!(
        result.is_err(),
        "Should not receive expired retained message"
    );
}

#[tokio::test]
async fn pubsub_clear_retained_with_empty_payload() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let topic = "config/theme";

    // 1. Publish retained
    manager
        .publish(topic, Bytes::from("dark"), true, false, None)
        .unwrap();

    // 2. Verify retained exists
    let client_id = "sub1".to_string();
    let queue = push_queue(8192);
    manager.connect(&client_id, queue.clone());
    manager.subscribe(&client_id, topic).unwrap();

    let msg = queue.recv().await;
    assert_eq!(msg.payload, Bytes::from("dark"));

    // 3. Clear retained with empty payload (MQTT standard)
    manager
        .publish(topic, Bytes::from(""), true, true, None)
        .unwrap();

    // 4. New subscriber should NOT receive retained
    let client_id2 = "sub2".to_string();
    let queue2 = push_queue(8192);
    manager.connect(&client_id2, queue2.clone());
    manager.subscribe(&client_id2, topic).unwrap();

    let result = tokio::time::timeout(Duration::from_millis(100), queue2.recv()).await;
    assert!(
        result.is_err(),
        "Should not receive cleared retained message"
    );
}

#[tokio::test]
async fn pubsub_retained_with_wildcard_subscribe() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    // Publish retained on specific topics
    manager
        .publish("sensors/temp", Bytes::from("20"), true, false, None)
        .unwrap();
    manager
        .publish("sensors/humidity", Bytes::from("60"), true, false, None)
        .unwrap();
    manager
        .publish("sensors/pressure", Bytes::from("1013"), true, false, None)
        .unwrap();

    // Subscribe with wildcard AFTER retained messages exist
    let client_id = "wildcard_late".to_string();
    let queue = push_queue(8192);
    manager.connect(&client_id, queue.clone());
    manager.subscribe(&client_id, "sensors/+").unwrap();

    // Should receive ALL 3 retained messages
    let mut received = [
        queue.recv().await,
        queue.recv().await,
        queue.recv().await,
    ];

    // Sort by topic for deterministic comparison
    received.sort_by(|a, b| a.topic.cmp(&b.topic));

    assert!(
        received
            .iter()
            .all(|m| m.replay_pattern.as_deref() == Some("sensors/+"))
    );
    assert_eq!(received[0].topic, "sensors/humidity");
    assert_eq!(received[0].payload, Bytes::from("60"));
    assert_eq!(received[1].topic, "sensors/pressure");
    assert_eq!(received[1].payload, Bytes::from("1013"));
    assert_eq!(received[2].topic, "sensors/temp");
    assert_eq!(received[2].payload, Bytes::from("20"));
}

#[tokio::test]
async fn pubsub_retained_overwrite_same_topic() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let topic = "config/setting";

    // Publish retained 3 times on same topic
    manager
        .publish(topic, Bytes::from("v1"), true, false, None)
        .unwrap();
    manager
        .publish(topic, Bytes::from("v2"), true, false, None)
        .unwrap();
    manager
        .publish(topic, Bytes::from("v3"), true, false, None)
        .unwrap();

    // New subscriber should receive only latest (v3)
    let client_id = "late".to_string();
    let queue = push_queue(8192);
    manager.connect(&client_id, queue.clone());
    manager.subscribe(&client_id, topic).unwrap();

    let msg = queue.recv().await;
    assert_eq!(
        msg.payload,
        Bytes::from("v3"),
        "Should receive only latest retained"
    );

    // Should not receive v1 or v2
    let result = tokio::time::timeout(Duration::from_millis(100), queue.recv()).await;
    assert!(result.is_err(), "Should not receive old retained messages");
}

#[tokio::test]
async fn pubsub_concurrent_subscribe_and_publish_retained() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let manager = Arc::new(manager);

    const TOPICS: usize = 10;
    const CLIENTS: usize = 50;

    for t in 0..TOPICS {
        let topic = format!("stress/retained/{}", t);
        manager
            .publish(&topic, Bytes::from(format!("v-{}", t)), true, false, None)
            .unwrap();
    }

    let mut handles = Vec::new();

    for t in 0..TOPICS {
        let m = manager.clone();
        let topic = format!("stress/retained/{}", t);
        handles.push(tokio::spawn(async move {
            for _ in 0..10 {
                m.publish(&topic, Bytes::from("burst"), true, false, None)
                    .unwrap();
                tokio::task::yield_now().await;
            }
        }));
    }

    for c in 0..CLIENTS {
        let m = manager.clone();
        let client_id = format!("concurrent-client-{}", c);
        let topic_idx = c % TOPICS;
        let topic = format!("stress/retained/{}", topic_idx);
        handles.push(tokio::spawn(async move {
            let queue = push_queue(8192);
            m.connect(&client_id, queue.clone());
            m.subscribe(&client_id, &topic).unwrap();
            let _ = tokio::time::timeout(Duration::from_secs(1), queue.recv()).await;
        }));
    }

    for h in handles {
        h.await.unwrap();
    }
}

#[tokio::test]
async fn pubsub_clear_retained_does_not_deliver_to_current_subscribers() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let topic = "clear/spurious";

    manager
        .publish(topic, Bytes::from("dark"), true, false, None)
        .unwrap();

    let client_id = "sub1".to_string();
    let queue = push_queue(8192);
    manager.connect(&client_id, queue.clone());
    manager.subscribe(&client_id, topic).unwrap();

    // Drain the retained delivery.
    let retained = queue.recv().await;
    assert_eq!(retained.payload, Bytes::from("dark"));

    // Clear retained while the subscriber is still active.
    manager
        .publish(topic, Bytes::from(""), false, true, None)
        .unwrap();

    // The active subscriber must NOT receive a spurious empty message.
    let received = tokio::time::timeout(Duration::from_millis(200), queue.recv()).await;
    assert!(
        received.is_err(),
        "clearRetained must not deliver to current subscribers"
    );

    // A later subscriber must not receive the cleared retained.
    let client_id2 = "sub2".to_string();
    let queue2 = push_queue(8192);
    manager.connect(&client_id2, queue2.clone());
    manager.subscribe(&client_id2, topic).unwrap();
    let later = tokio::time::timeout(Duration::from_millis(100), queue2.recv()).await;
    assert!(later.is_err(), "Cleared retained must not be redelivered");
}

#[tokio::test]
async fn pubsub_duplicate_sub_must_not_replay_retained_twice() {
    let temp = tempfile::tempdir().unwrap();
    let manager = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    manager
        .publish("dup/topic", Bytes::from_static(b"value"), true, false, None)
        .unwrap();
    let receiver = push_queue(8);
    manager.connect("client", receiver.clone());

    manager.subscribe("client", "dup/topic").unwrap();
    receiver.recv().await;
    manager.subscribe("client", "dup/topic").unwrap();

    assert!(timeout(Duration::from_millis(100), receiver.recv())
        .await
        .is_err());
}
