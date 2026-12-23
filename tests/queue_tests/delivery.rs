use super::*;

// @scenario rust_queue_basic_push_pop_ack
#[tokio::test]
async fn test_basic_push_pop_ack() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("feature_basic_{}", Uuid::new_v4());

    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    // Push
    manager
        .push(q.clone(), Bytes::from("payload"), 0)
        .await
        .unwrap();

    // Pop
    let msg = manager.pop(&q).await.unwrap().expect("Should pop message");
    assert_eq!(msg.payload, Bytes::from("payload"));
    assert_eq!(msg.id.get_version_num(), 7);

    // Ack
    assert!(
        manager.ack(&q, msg.id, msg.delivery_token).await.unwrap(),
        "Ack should succeed"
    );

    // Check Empty
    assert!(
        manager.pop(&q).await.unwrap().is_none(),
        "Queue should be empty"
    );
}

// @scenario rust_queue_consume_batch_rejects_zero
#[tokio::test]
async fn test_consume_batch_rejects_zero() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("adv_batch_zero_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push(q.clone(), Bytes::from("msg"), 0)
        .await
        .unwrap();

    let result = manager.consume_batch(q.clone(), Some(0), Some(100)).await;
    assert!(result.is_err(), "batch_size=0 should return error");
    assert_eq!(result.unwrap_err().message, "batch_size must be >= 1");
}
