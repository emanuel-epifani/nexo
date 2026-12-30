use super::*;

#[tokio::test]
async fn queue_ack_with_valid_token_succeeds() {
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

#[tokio::test]
async fn queue_ack_with_stale_token_returns_false() {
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

#[tokio::test]
async fn queue_nack_with_stale_token_returns_false() {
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

#[tokio::test]
async fn queue_token_changes_on_requeue() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("token_change_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();

    let first = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(first.delivery_token, 1);
    assert!(manager
        .nack(&q, first.id, first.delivery_token, "again".to_string())
        .await
        .unwrap());

    let second = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(second.delivery_token, 2);
    assert!(
        !manager
            .ack(&q, first.id, first.delivery_token)
            .await
            .unwrap(),
        "ACK with the old token should fail"
    );
    assert!(
        manager
            .ack(&q, second.id, second.delivery_token)
            .await
            .unwrap(),
        "ACK with the current token should succeed"
    );
}

#[tokio::test]
async fn queue_ack_with_zero_token_on_inflight_is_stale() {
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

#[tokio::test]
async fn queue_ack_with_old_token_after_timeout_fails_before_repop() {
    let (manager, _tmp) = setup_queue_manager().await;
    let (q, old) = short_lease(&manager).await;
    wait_for_requeue(&manager, &q).await;
    assert!(!manager.ack(&q, old.id, old.delivery_token).await.unwrap());

    let again = next_delivery(&manager, &q).await;
    assert_eq!((again.id, again.delivery_token), (old.id, 2));
}

#[tokio::test]
async fn queue_nack_with_old_token_after_timeout_fails_before_repop() {
    let (manager, _tmp) = setup_queue_manager().await;
    let (q, old) = short_lease(&manager).await;
    wait_for_requeue(&manager, &q).await;
    assert!(!manager
        .nack(&q, old.id, old.delivery_token, "stale".to_string())
        .await
        .unwrap());

    let again = next_delivery(&manager, &q).await;
    assert_eq!((again.id, again.delivery_token), (old.id, 2));
    assert_eq!(again.failure_reason, None, "the stale NACK left no trace");
}

#[tokio::test]
async fn queue_ack_after_expired_lease_fails() {
    let (manager, _tmp) = setup_queue_manager().await;
    let (q, old) = short_lease(&manager).await;
    wait_for_expiry(&old).await;
    assert!(!manager.ack(&q, old.id, old.delivery_token).await.unwrap());

    let again = next_delivery(&manager, &q).await;
    assert_eq!((again.id, again.delivery_token), (old.id, 2));
}
