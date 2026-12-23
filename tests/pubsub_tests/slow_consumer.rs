use super::*;

// @scenario rust_pubsub_concurrent_publish_disconnect
#[tokio::test]
async fn test_concurrent_publish_disconnect() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "concurrent".to_string();
    let (tx, mut rx) = mpsc::channel(8192);

    manager.connect(&client_id, tx);
    manager.subscribe(&client_id, "test/topic").unwrap();

    // Spawn consumer to drain channel
    tokio::spawn(async move { while let Some(_) = rx.recv().await {} });

    // Concurrent operations: publish while disconnecting
    let manager_clone = manager.clone();
    let client_clone = client_id.clone();
    let disconnect_task = tokio::spawn(async move {
        manager_clone.disconnect(&client_clone);
    });

    // Publish 100 messages while disconnect is happening
    for _ in 0..100 {
        let _ = manager.publish("test/topic", Bytes::from("data"), false, false, None);
    }

    // Should complete without deadlock
    disconnect_task.await.unwrap();
}

// @scenario rust_pubsub_concurrent_disconnect_and_publish
#[tokio::test]
async fn concurrent_disconnect_and_publish() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let manager = Arc::new(manager);

    let topic = "disconnect/stress";
    for i in 0..100 {
        let client_id = format!("client-{}", i);
        let (tx, _rx) = mpsc::channel(8192);
        manager.connect(&client_id, tx);
        manager.subscribe(&client_id, topic).unwrap();
    }

    let m1 = manager.clone();
    let disconnect_handle = tokio::spawn(async move {
        for i in 0..100 {
            m1.disconnect(&format!("client-{}", i));
        }
    });

    let m2 = manager.clone();
    let publish_handle = tokio::spawn(async move {
        for i in 0..100 {
            m2.publish(topic, Bytes::from(format!("msg-{}", i)), false, false, None)
                .unwrap();
        }
    });

    let (d, p) = tokio::join!(disconnect_handle, publish_handle);
    d.unwrap();
    p.unwrap();
}

// @scenario rust_pubsub_slow_subscriber_gets_disconnected
#[tokio::test]
async fn slow_subscriber_gets_disconnected() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    let (tx, _rx) = mpsc::channel(2);
    manager.connect("slow", tx);
    manager.subscribe("slow", "topic").unwrap();

    for i in 0..4 {
        manager
            .publish("topic", Bytes::from(format!("{}", i)), false, false, None)
            .unwrap();
    }

    assert!(
        !manager.exists("slow"),
        "Slow subscriber should be disconnected"
    );
}

// @scenario rust_pubsub_slow_subscriber_subscription_removed_from_tree
#[tokio::test]
async fn slow_subscriber_subscription_removed_from_tree() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    let (tx, _rx) = mpsc::channel(2);
    manager.connect("slow", tx);
    manager.subscribe("slow", "topic").unwrap();

    for i in 0..4 {
        manager
            .publish("topic", Bytes::from(format!("{}", i)), false, false, None)
            .unwrap();
    }

    assert!(!manager.exists("slow"));

    let count = manager.publish("topic", Bytes::from("after"), false, false, None);
    assert_eq!(
        count,
        Ok(0),
        "Disconnected subscriber should not match in tree"
    );
}

// @scenario rust_pubsub_slow_subscriber_does_not_block_others
#[tokio::test]
async fn slow_subscriber_does_not_block_others() {
    let (manager, _tmp) = setup_pubsub_manager().await;

    let (slow_tx, _slow_rx) = mpsc::channel(2);
    manager.connect("slow", slow_tx);
    manager.subscribe("slow", "topic").unwrap();

    let (fast_tx, mut fast_rx) = mpsc::channel(8192);
    manager.connect("fast", fast_tx);
    manager.subscribe("fast", "topic").unwrap();

    for i in 0..4 {
        manager
            .publish("topic", Bytes::from(format!("{}", i)), false, false, None)
            .unwrap();
    }

    assert!(!manager.exists("slow"), "Slow subscriber disconnected");
    assert!(manager.exists("fast"), "Fast subscriber still connected");

    let mut received = 0;
    while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_millis(100), fast_rx.recv()).await
    {
        assert_eq!(msg.topic, "topic");
        received += 1;
    }
    assert!(
        received > 0,
        "Fast subscriber should have received messages"
    );
}
