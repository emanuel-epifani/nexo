use super::*;

// @scenario rust_queue_retry_and_dlq
#[tokio::test]
async fn test_retry_and_dlq() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("feature_dlq_{}", Uuid::new_v4());

    let visibility_timeout = 100;
    let config = QueueCreateOptions {
        visibility_timeout_ms: Some(visibility_timeout),
        max_deliveries: Some(3), // 3 deliveries: pop→timeout→requeue, pop→timeout→requeue, pop→timeout→DLQ
                                 // Logic: attempts >= max_deliveries -> DLQ.
                                 // If max_deliveries = 3:
                                 // Pop 1 (att=1). Timeout. 1 < 3 -> Requeue.
                                 // Pop 2 (att=2). Timeout. 2 < 3 -> Requeue.
                                 // Pop 3 (att=3). Timeout. 3 >= 3 -> DLQ.
    };
    manager.create_queue(q.clone(), config).await.unwrap();

    manager
        .push(q.clone(), Bytes::from("fail_me"), 0)
        .await
        .unwrap();

    // Attempt 1
    let m1 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m1.attempts, 1);

    // Wait for visibility timeout + buffer
    tokio::time::sleep(Duration::from_millis(visibility_timeout + 50)).await;

    // Attempt 2
    let m2 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m2.attempts, 2);
    tokio::time::sleep(Duration::from_millis(visibility_timeout + 50)).await;

    // Attempt 3 (Last)
    let m3 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m3.attempts, 3);
    let msg_id = m3.id;
    assert_eq!(m1.id, msg_id);
    assert_eq!(m2.id, msg_id);

    // Wait for visibility timeout + buffer for actor to wake up and process
    tokio::time::sleep(Duration::from_millis(visibility_timeout + 150)).await;

    // Attempt 4 -> Should be gone from Main Queue (moved to internal DLQ)
    // The actor loop should have woken up automatically and moved to DLQ
    assert!(
        manager.pop(&q).await.unwrap().is_none(),
        "Should be moved to DLQ"
    );

    // Verify message is in DLQ using new DLQ methods
    let (total, dlq_msgs) = manager.peek_dlq(&q, 10, 0).await.unwrap();
    assert_eq!(total, 1, "Total should be 1");
    assert_eq!(dlq_msgs.len(), 1, "Should have 1 message in DLQ");
    assert_eq!(dlq_msgs[0].payload, Bytes::from("fail_me"));
    assert_eq!(dlq_msgs[0].id, msg_id);

    // Test move_to_queue (replay)
    let moved = manager.move_to_queue(&q, msg_id).await.unwrap();
    assert!(moved, "Should successfully move message back to main queue");

    // Verify it's back in main queue
    let replayed = manager
        .pop(&q)
        .await
        .unwrap()
        .expect("Message should be back in main queue");
    assert_eq!(replayed.payload, Bytes::from("fail_me"));
    assert_eq!(replayed.id, msg_id);
    // After move_to_queue (attempts=0) + pop (attempts++), should be 1
    assert_eq!(
        replayed.attempts, 1,
        "Attempts should be 1 after replay and pop"
    );

    // Ack it to clean up
    manager
        .ack(&q, replayed.id, replayed.delivery_token)
        .await
        .unwrap();
}

// @scenario rust_queue_dlq_delete_and_purge
#[tokio::test]
async fn test_dlq_delete_and_purge() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("dlq_ops_{}", Uuid::new_v4());

    let config = QueueCreateOptions {
        visibility_timeout_ms: Some(100),
        max_deliveries: Some(0), // Immediate DLQ
        ..Default::default()
    };
    manager.create_queue(q.clone(), config).await.unwrap();

    // Push 3 messages that will fail
    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("msg2"), 0)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("msg3"), 0)
        .await
        .unwrap();

    // Pop all 3 and let them timeout
    let m1 = manager.pop(&q).await.unwrap().unwrap();
    let _m2 = manager.pop(&q).await.unwrap().unwrap();
    let _m3 = manager.pop(&q).await.unwrap().unwrap();

    // Wait for visibility timeout + buffer for actor to wake up and process
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Verify all 3 in DLQ (actor should have moved them automatically)
    let (total, dlq_msgs) = manager.peek_dlq(&q, 10, 0).await.unwrap();
    assert_eq!(total, 3, "Total should be 3");
    assert_eq!(dlq_msgs.len(), 3, "Should have 3 messages in DLQ");

    // Test delete_dlq (remove one specific message)
    let deleted = manager.delete_dlq(&q, m1.id).await.unwrap();
    assert!(deleted, "Should successfully delete message from DLQ");

    // Verify only 2 left
    let (total, dlq_msgs) = manager.peek_dlq(&q, 10, 0).await.unwrap();
    assert_eq!(total, 2, "Total should be 2");
    assert_eq!(dlq_msgs.len(), 2, "Should have 2 messages left in DLQ");

    // Test purge_dlq (remove all)
    let purged_count = manager.purge_dlq(&q).await.unwrap();
    assert_eq!(purged_count, 2, "Should purge 2 messages");

    // Verify DLQ is empty
    let (total, dlq_msgs) = manager.peek_dlq(&q, 10, 0).await.unwrap();
    assert_eq!(total, 0, "Total should be 0");
    assert_eq!(dlq_msgs.len(), 0, "DLQ should be empty after purge");
}

// @scenario rust_queue_dlq_persistence_after_restart
#[tokio::test]
async fn test_dlq_persistence_after_restart() {
    // Test that ensures DLQ (now internal to queue actor) survives a restart
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q = format!("dlq_test_{}", Uuid::new_v4());

    // Phase 1: Trigger DLQ move
    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        // Create with max_deliveries = 0 (1st timeout -> DLQ immediately)
        let config = QueueCreateOptions {
            visibility_timeout_ms: Some(100),
            max_deliveries: Some(0),
            ..Default::default()
        };
        manager.create_queue(q.clone(), config).await.unwrap();

        // Push message destined to fail
        manager
            .push(q.clone(), Bytes::from("stay_in_dlq"), 0)
            .await
            .unwrap();

        // Attempt 1 (and only attempt allowed)
        let _ = manager.pop(&q).await.unwrap().unwrap();

        // Wait for visibility timeout + buffer for actor to wake up and process
        tokio::time::sleep(Duration::from_millis(250)).await;

        // Verify main queue is empty (message moved to internal DLQ by actor)
        assert!(
            manager.pop(&q).await.unwrap().is_none(),
            "Main queue should be empty"
        );

        // Verify message is in DLQ
        let (total, dlq_msgs) = manager.peek_dlq(&q, 10, 0).await.unwrap();
        assert_eq!(total, 1);
        assert_eq!(dlq_msgs.len(), 1, "Should have 1 message in DLQ");
        assert_eq!(dlq_msgs[0].payload, Bytes::from("stay_in_dlq"));
        manager.shutdown().await;
    }

    // Phase 2: Restart
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Queue should be auto-restored with DLQ messages
        assert!(
            manager2.exists(&q).await.unwrap(),
            "Queue should survive restart"
        );

        // Main queue should still be empty (DLQ message persisted internally)
        assert!(
            manager2.pop(&q).await.unwrap().is_none(),
            "Main queue should still be empty after restart"
        );

        // Verify DLQ message survived restart
        let (total, dlq_msgs) = manager2.peek_dlq(&q, 10, 0).await.unwrap();
        assert_eq!(total, 1);
        assert_eq!(dlq_msgs.len(), 1, "DLQ message should survive restart");
        assert_eq!(dlq_msgs[0].payload, Bytes::from("stay_in_dlq"));
    }
}

// @scenario rust_queue_failure_reason_survives_restart
#[tokio::test]
async fn test_failure_reason_survives_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q = format!("persist_reason_{}", Uuid::new_v4());

    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        let config = QueueCreateOptions {
            max_deliveries: Some(5),
            ..Default::default()
        };
        manager.create_queue(q.clone(), config).await.unwrap();

        manager
            .push(q.clone(), Bytes::from("failer"), 0)
            .await
            .unwrap();

        // Pop → InFlight
        let msg = manager.pop(&q).await.unwrap().unwrap();

        // Nack with a reason (requeue, not DLQ since attempts < max_deliveries)
        manager
            .nack(&q, msg.id, msg.delivery_token, "bad_payload".to_string())
            .await
            .unwrap();

        manager.shutdown().await;
    }

    // Restart
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(
            manager2.exists(&q).await.unwrap(),
            "Queue should survive restart"
        );

        let msg = manager2
            .pop(&q)
            .await
            .unwrap()
            .expect("Requeued message should survive restart");
        assert_eq!(msg.payload, Bytes::from("failer"));
        assert_eq!(
            msg.failure_reason.as_deref(),
            Some("bad_payload"),
            "failure_reason should survive restart for requeued messages"
        );
    }
}

// @scenario rust_queue_dlq_seq_persists_and_peek_order
#[tokio::test]
async fn test_dlq_seq_persists_and_peek_order() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q = format!("persist_dlq_seq_{}", Uuid::new_v4());

    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        let config = QueueCreateOptions {
            visibility_timeout_ms: Some(50),
            max_deliveries: Some(1),
            ..Default::default()
        };
        manager.create_queue(q.clone(), config).await.unwrap();

        manager
            .push(q.clone(), Bytes::from("first"), 0)
            .await
            .unwrap();
        manager
            .push(q.clone(), Bytes::from("second"), 0)
            .await
            .unwrap();

        // Pop both: each has attempts=1 >= max_deliveries=1, so timeout moves them to DLQ
        let _ = manager.pop(&q).await.unwrap().unwrap();
        let _ = manager.pop(&q).await.unwrap().unwrap();

        tokio::time::sleep(Duration::from_millis(150)).await;

        // Verify peek order before restart (most recent first)
        let (total, dlq_msgs) = manager.peek_dlq(&q, 10, 0).await.unwrap();
        assert_eq!(total, 2);
        assert_eq!(dlq_msgs[0].payload, Bytes::from("second"));
        assert_eq!(dlq_msgs[1].payload, Bytes::from("first"));

        tokio::time::sleep(Duration::from_millis(150)).await;
        manager.shutdown().await;
    }

    // Restart - DLQ ordering and dlq_seq must survive
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(
            manager2.describe(&q).await.unwrap().config.max_deliveries,
            1
        );

        let (total, dlq_msgs) = manager2.peek_dlq(&q, 10, 0).await.unwrap();
        assert_eq!(total, 2);
        assert!(dlq_msgs[0].dlq_seq > 0, "dlq_seq must be persisted");
        assert!(dlq_msgs[1].dlq_seq > 0, "dlq_seq must be persisted");
        assert!(
            dlq_msgs[0].dlq_seq > dlq_msgs[1].dlq_seq,
            "DLQ peek must remain most-recent first"
        );
        assert_eq!(dlq_msgs[0].payload, Bytes::from("second"));
        assert_eq!(dlq_msgs[1].payload, Bytes::from("first"));
    }
}
