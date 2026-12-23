use super::*;

// @scenario rust_queue_long_polling
#[tokio::test]
async fn test_long_polling() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("adv_poll_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    // Spawn consumer in background
    let manager_clone = manager.clone();
    let q_clone = q.clone();

    let handle = tokio::spawn(async move {
        // Poll with 1000ms wait
        let batch = manager_clone
            .consume_batch(q_clone, Some(1), Some(1000))
            .await
            .unwrap();
        batch
    });

    let start = Instant::now();

    // Wait a bit to ensure consumer is parked
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Push message
    manager
        .push(q.clone(), Bytes::from("wake_up"), 0)
        .await
        .unwrap();

    // Join consumer
    let batch = handle.await.unwrap();
    let elapsed = start.elapsed();

    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].payload, Bytes::from("wake_up"));
    // Total time in main thread should be roughly 200ms (the sleep) + small overhead
    assert!(
        elapsed < Duration::from_millis(800),
        "Should wake up immediately on push"
    );
    assert!(
        elapsed >= Duration::from_millis(150),
        "Should have waited for our sleep"
    );
}

// @scenario rust_queue_long_polling_timeout
#[tokio::test]
async fn test_long_polling_timeout() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("adv_poll_to_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    let start = Instant::now();
    // Wait 300ms, expect empty
    let batch = manager
        .consume_batch(q.clone(), Some(1), Some(300))
        .await
        .unwrap();
    let elapsed = start.elapsed();

    assert!(batch.is_empty());
    assert!(
        elapsed >= Duration::from_millis(300),
        "Should wait at least 300ms"
    );
    // Allow some scheduling jitter
    assert!(
        elapsed < Duration::from_millis(450),
        "Should timeout reasonably fast"
    );
}

// @scenario rust_queue_long_polling_uses_earliest_waiter_expiration
#[tokio::test]
async fn test_long_polling_uses_earliest_waiter_expiration() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("adv_poll_order_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    let manager_long = manager.clone();
    let q_long = q.clone();
    let long_handle = tokio::spawn(async move {
        let started = Instant::now();
        let batch = manager_long
            .consume_batch(q_long, Some(1), Some(900))
            .await
            .unwrap();
        (started.elapsed(), batch)
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    let manager_short = manager.clone();
    let q_short = q.clone();
    let short_handle = tokio::spawn(async move {
        let started = Instant::now();
        let batch = manager_short
            .consume_batch(q_short, Some(1), Some(150))
            .await
            .unwrap();
        (started.elapsed(), batch)
    });

    let (short_elapsed, short_batch) =
        tokio::time::timeout(Duration::from_millis(400), short_handle)
            .await
            .expect("Short waiter should time out before the long waiter")
            .unwrap();

    assert!(short_batch.is_empty());
    assert!(
        short_elapsed >= Duration::from_millis(150),
        "Short waiter should wait for its own timeout"
    );
    assert!(
        short_elapsed < Duration::from_millis(350),
        "Short waiter should not be delayed by an earlier long waiter"
    );
    assert!(
        !long_handle.is_finished(),
        "Long waiter should still be pending after the short timeout"
    );

    let (long_elapsed, long_batch) = long_handle.await.unwrap();
    assert!(long_batch.is_empty());
    assert!(
        long_elapsed >= Duration::from_millis(850),
        "Long waiter should remain parked until its own timeout"
    );
}

// @scenario rust_queue_long_polling_dispatch_both_waiters_get_messages
#[tokio::test]
async fn test_long_polling_dispatch_both_waiters_get_messages() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("adv_poll_fifo_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    // Two concurrent waiters
    let manager_a = manager.clone();
    let q_a = q.clone();
    let handle_a = tokio::spawn(async move {
        manager_a
            .consume_batch(q_a, Some(1), Some(2000))
            .await
            .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    let manager_b = manager.clone();
    let q_b = q.clone();
    let handle_b = tokio::spawn(async move {
        manager_b
            .consume_batch(q_b, Some(1), Some(2000))
            .await
            .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    // Push two messages — both waiters should each get one
    manager
        .push(q.clone(), Bytes::from("msg_x"), 0)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("msg_y"), 0)
        .await
        .unwrap();

    let batch_a = tokio::time::timeout(Duration::from_millis(500), handle_a)
        .await
        .expect("Waiter A should receive a message")
        .unwrap();
    let batch_b = tokio::time::timeout(Duration::from_millis(500), handle_b)
        .await
        .expect("Waiter B should receive a message")
        .unwrap();

    assert_eq!(batch_a.len(), 1);
    assert_eq!(batch_b.len(), 1);

    // Both messages delivered, each to a different waiter (order is best-effort)
    let mut payloads: Vec<Bytes> = vec![batch_a[0].payload.clone(), batch_b[0].payload.clone()];
    payloads.sort();
    assert_eq!(payloads, vec![Bytes::from("msg_x"), Bytes::from("msg_y")]);

    assert!(manager
        .ack(&q, batch_a[0].id, batch_a[0].delivery_token)
        .await
        .unwrap());
    assert!(manager
        .ack(&q, batch_b[0].id, batch_b[0].delivery_token)
        .await
        .unwrap());
}
