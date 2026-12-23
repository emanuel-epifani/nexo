use super::*;

// @scenario rust_pubsub_cleanup_on_disconnect
#[tokio::test]
async fn test_cleanup_on_disconnect() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();

    let mut config = nexo::config::Config::global().pubsub.clone();
    config.persistence_path = path;
    let manager = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

    let client_id = "leaver".to_string();
    let (tx, _rx) = mpsc::channel(8192);

    manager.connect(&client_id, tx);
    manager.subscribe(&client_id, "chat/room1").unwrap();

    // Verify subscription exists (indirectly via publish count)
    let count = manager.publish("chat/room1", Bytes::from("hi"), false, false, None);
    assert_eq!(count, Ok(1));

    // Explicit disconnect (simulates socket close)
    manager.disconnect(&client_id);

    // Publish again -> Should be 0 subscribers
    let count = manager.publish("chat/room1", Bytes::from("anyone?"), false, false, None);
    assert_eq!(
        count,
        Ok(0),
        "Client should be unsubscribed after disconnect"
    );
}

// @scenario rust_pubsub_same_client_multiple_subscriptions
#[tokio::test]
async fn test_same_client_multiple_subscriptions() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "multi_sub".to_string();
    let (tx, mut rx) = mpsc::channel(8192);

    manager.connect(&client_id, tx);

    // Subscribe to same topic twice (should deduplicate)
    manager.subscribe(&client_id, "sensors/temp").unwrap();
    manager.subscribe(&client_id, "sensors/temp").unwrap();

    // Publish
    manager
        .publish("sensors/temp", Bytes::from("data"), false, false, None)
        .unwrap();

    // Should receive only 1 message (not 2)
    let msg1 = rx.recv().await.expect("Should receive message");
    assert_eq!(msg1.payload, Bytes::from("data"));

    // Timeout - should not receive duplicate
    let result = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
    assert!(result.is_err(), "Should not receive duplicate message");
}

// @scenario rust_pubsub_unsubscribe_without_subscribe
#[tokio::test]
async fn test_unsubscribe_without_subscribe() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "never_subbed".to_string();
    let (tx, _rx) = mpsc::channel(8192);

    manager.connect(&client_id, tx);

    // Unsubscribe from topic never subscribed to (should not panic)
    manager.unsubscribe(&client_id, "sensors/temp");

    // Publish should work normally
    let count = manager.publish("sensors/temp", Bytes::from("data"), false, false, None);
    assert_eq!(count, Ok(0), "Should have no subscribers");
}

// @scenario rust_pubsub_disconnect_during_subscribe
#[tokio::test]
async fn test_disconnect_during_subscribe() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "race".to_string();
    let (tx, _rx) = mpsc::channel(8192);

    manager.connect(&client_id, tx);

    // Subscribe and disconnect in parallel (race condition test)
    let manager_clone = manager.clone();
    let client_clone = client_id.clone();
    let subscribe_task = tokio::spawn(async move {
        for _ in 0..10 {
            let _ = manager_clone.subscribe(&client_clone, "test/topic");
        }
    });

    let manager_clone2 = manager.clone();
    let client_clone2 = client_id.clone();
    let disconnect_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(5)).await;
        manager_clone2.disconnect(&client_clone2);
    });

    // Should complete without deadlock or panic
    let _ = subscribe_task.await;
    disconnect_task.await.unwrap();
}

// @scenario rust_pubsub_unsubscribe_invalid_pattern_does_not_remove_valid_subscription
#[tokio::test]
async fn test_unsubscribe_invalid_pattern_does_not_remove_valid_subscription() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "sub1".to_string();
    let (tx, mut rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    // Subscribe to a valid multi-level wildcard.
    manager.subscribe(&client_id, "unsub/bug/#").unwrap();

    // Unsubscribe with an invalid pattern that shares the '#' prefix.
    // The server must not let this corrupt the valid subscription.
    manager.unsubscribe(&client_id, "unsub/bug/#/b");

    // The valid "unsub/bug/#" subscription must still match.
    let count = manager.publish("unsub/bug/x", Bytes::from("data"), false, false, None);
    assert_eq!(
        count,
        Ok(1),
        "Valid subscription must survive bogus unsubscribe"
    );

    let msg = rx.recv().await.expect("Should still receive messages");
    assert_eq!(msg.topic, "unsub/bug/x");
    assert_eq!(msg.payload, Bytes::from("data"));
}

// @scenario rust_pubsub_unsubscribe_never_subscribed_is_noop
#[tokio::test]
async fn test_unsubscribe_never_subscribed_is_noop() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "sub1".to_string();
    let (tx, mut rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);

    manager.subscribe(&client_id, "noop/a").unwrap();

    // Unsubscribe from a pattern never subscribed to.
    manager.unsubscribe(&client_id, "noop/b");

    // The "noop/a" subscription must still work.
    let count = manager.publish("noop/a", Bytes::from("data"), false, false, None);
    assert_eq!(
        count,
        Ok(1),
        "Unrelated unsubscribe must not break subscriptions"
    );

    let msg = rx.recv().await.expect("Should receive message");
    assert_eq!(msg.payload, Bytes::from("data"));
}
