use super::*;

// @scenario rust_queue_ack_with_valid_token_succeeds
#[tokio::test]
async fn test_ack_with_valid_token_succeeds() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_ack_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();
    let msg = manager.pop(&q).await.unwrap().unwrap();

    assert!(
        manager.ack(&q, msg.id, msg.delivery_token).await.unwrap(),
        "Valid token ACK should succeed"
    );
    assert!(
        manager.pop(&q).await.unwrap().is_none(),
        "Queue should be empty after ACK"
    );
}

// @scenario rust_queue_ack_with_stale_token_returns_false
#[tokio::test]
async fn test_ack_with_stale_token_returns_false() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_stale_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();
    let msg = manager.pop(&q).await.unwrap().unwrap();

    // ACK with wrong token should fail and NOT delete the message
    let stale_token = msg.delivery_token + 999;
    assert!(
        !manager.ack(&q, msg.id, stale_token).await.unwrap(),
        "Stale token ACK should return false"
    );

    // Message should still be in-flight (not deleted)
    // Pop should return None (message is in-flight, not ready)
    assert!(
        manager.pop(&q).await.unwrap().is_none(),
        "Message should still be in-flight"
    );
}

// @scenario rust_queue_nack_with_stale_token_returns_false
#[tokio::test]
async fn test_nack_with_stale_token_returns_false() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_nack_stale_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();
    let msg = manager.pop(&q).await.unwrap().unwrap();

    // NACK with wrong token should fail and NOT requeue
    let stale_token = msg.delivery_token + 999;
    let result = manager
        .nack(&q, msg.id, stale_token, "reason".to_string())
        .await
        .unwrap();
    assert!(!result, "Stale token NACK should return false");

    // Message should still be in-flight (not requeued to ready)
    assert!(
        manager.pop(&q).await.unwrap().is_none(),
        "Message should still be in-flight after stale NACK"
    );
}

// @scenario rust_queue_token_changes_on_requeue
#[tokio::test]
async fn test_token_changes_on_requeue() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_change_{}", Uuid::new_v4());
    let config = QueueCreateOptions {
        visibility_timeout_ms: Some(50),
        max_deliveries: Some(5),
        ..Default::default()
    };
    manager.create_queue(q.clone(), config).await.unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();

    // First pop: token = 1
    let msg1 = manager.pop(&q).await.unwrap().unwrap();
    let token1 = msg1.delivery_token;
    assert_eq!(token1, 1, "First delivery token should be 1");

    // Wait for visibility timeout → message gets requeued
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Second pop: token should be different (2)
    let msg2 = manager.pop(&q).await.unwrap().unwrap();
    let token2 = msg2.delivery_token;
    assert_eq!(token2, 2, "Second delivery token should be 2");
    assert_ne!(token1, token2, "Tokens must differ across deliveries");

    // ACK with old token should fail
    assert!(
        !manager.ack(&q, msg1.id, token1).await.unwrap(),
        "ACK with old token should fail"
    );

    // ACK with current token should succeed
    assert!(
        manager.ack(&q, msg2.id, token2).await.unwrap(),
        "ACK with current token should succeed"
    );
}

// @scenario rust_queue_ack_with_zero_token_on_inflight_is_stale
#[tokio::test]
async fn test_ack_with_zero_token_on_inflight_is_stale() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_zero_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();
    let msg = manager.pop(&q).await.unwrap().unwrap();

    // Token 0 means "never delivered" — should be stale for an in-flight message
    assert!(
        !manager.ack(&q, msg.id, 0).await.unwrap(),
        "ACK with token=0 on in-flight message should be stale"
    );
}

// @scenario rust_queue_ack_with_old_token_after_timeout_fails_before_repop
#[tokio::test]
async fn test_ack_with_old_token_after_timeout_fails_before_repop() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_stale_ack_{}", Uuid::new_v4());
    let config = QueueCreateOptions {
        visibility_timeout_ms: Some(50),
        max_deliveries: Some(5),
        ..Default::default()
    };
    manager.create_queue(q.clone(), config).await.unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();

    let msg1 = manager.pop(&q).await.unwrap().unwrap();
    let token1 = msg1.delivery_token;

    // Wait for timeout → process_expired requeues the message
    tokio::time::sleep(Duration::from_millis(150)).await;

    // ACK with the old token must fail before the message is repopped
    assert!(
        !manager.ack(&q, msg1.id, token1).await.unwrap(),
        "ACK with old token after requeue should fail"
    );

    // A new pop assigns a new token; ACK with that token must succeed
    let msg2 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(msg2.delivery_token, 2, "Second delivery token should be 2");
    assert!(
        manager.ack(&q, msg2.id, msg2.delivery_token).await.unwrap(),
        "ACK with current token should succeed"
    );
}

// @scenario rust_queue_nack_with_old_token_after_timeout_fails_before_repop
#[tokio::test]
async fn test_nack_with_old_token_after_timeout_fails_before_repop() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_stale_nack_{}", Uuid::new_v4());
    let config = QueueCreateOptions {
        visibility_timeout_ms: Some(50),
        max_deliveries: Some(5),
        ..Default::default()
    };
    manager.create_queue(q.clone(), config).await.unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();

    let msg1 = manager.pop(&q).await.unwrap().unwrap();
    let token1 = msg1.delivery_token;

    // Wait for timeout → process_expired requeues the message
    tokio::time::sleep(Duration::from_millis(150)).await;

    // NACK with the old token must fail before the message is repopped
    assert!(
        !manager
            .nack(&q, msg1.id, token1, "stale".to_string())
            .await
            .unwrap(),
        "NACK with old token after requeue should fail"
    );

    // A new pop assigns a new token; NACK with that token must succeed
    let msg2 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(msg2.delivery_token, 2, "Second delivery token should be 2");
    assert!(
        manager
            .nack(&q, msg2.id, msg2.delivery_token, "valid".to_string())
            .await
            .unwrap(),
        "NACK with current token should succeed"
    );
}

// @scenario rust_queue_ack_after_expired_lease_fails
#[tokio::test]
async fn test_ack_after_expired_lease_fails() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_expired_ack_{}", Uuid::new_v4());
    let config = QueueCreateOptions {
        visibility_timeout_ms: Some(50),
        max_deliveries: Some(5),
        ..Default::default()
    };
    manager.create_queue(q.clone(), config).await.unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();

    let msg1 = manager.pop(&q).await.unwrap().unwrap();
    let token1 = msg1.delivery_token;

    // Wait just enough for the lease to expire but before the timeout task requeues it
    tokio::time::sleep(Duration::from_millis(80)).await;

    assert!(
        !manager.ack(&q, msg1.id, token1).await.unwrap(),
        "ACK after lease expiration should fail"
    );

    // Give the timeout task time to requeue and redeliver
    tokio::time::sleep(Duration::from_millis(120)).await;

    let msg2 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(msg2.delivery_token, 2, "Redelivery should have a new token");
    assert!(
        manager.ack(&q, msg2.id, msg2.delivery_token).await.unwrap(),
        "ACK with new token should succeed"
    );
}
