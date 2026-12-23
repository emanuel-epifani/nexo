use super::*;

// @scenario rust_queue_crash_recovery_messages
#[tokio::test]
async fn test_crash_recovery_messages() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q = format!("persist_crash_{}", Uuid::new_v4());

    {
        let manager1 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        let config = QueueCreateOptions {
            ..Default::default()
        };
        manager1.create_queue(q.clone(), config).await.unwrap();

        manager1
            .push(q.clone(), Bytes::from("survivor"), 0)
            .await
            .unwrap();

        manager1.shutdown().await;
    }

    // Simulating Restart
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        // We must "redeclare" the queue to spawn the actor again,
        // but the actor should find the DB and recover.
        let config = QueueCreateOptions {
            ..Default::default()
        };
        manager2.create_queue(q.clone(), config).await.unwrap();

        let msg = manager2
            .pop(&q)
            .await
            .unwrap()
            .expect("Message should survive crash");
        assert_eq!(msg.payload, Bytes::from("survivor"));
    }
}

// @scenario rust_queue_fifo_order_survives_restart
#[tokio::test]
async fn test_fifo_order_survives_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q = format!("persist_fifo_{}", Uuid::new_v4());

    {
        let manager1 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        manager1
            .create_queue(q.clone(), QueueCreateOptions::default())
            .await
            .unwrap();

        // Push 5 messages in order
        for i in 0..5 {
            manager1
                .push(q.clone(), Bytes::from(format!("msg{}", i)), 0)
                .await
                .unwrap();
        }

        manager1.shutdown().await;
    }

    // Restart - messages should come out in the same FIFO order
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        manager2
            .create_queue(q.clone(), QueueCreateOptions::default())
            .await
            .unwrap();

        for i in 0..5 {
            let msg = manager2
                .pop(&q)
                .await
                .unwrap()
                .expect("Should have message");
            assert_eq!(
                msg.payload,
                Bytes::from(format!("msg{}", i)),
                "FIFO order must survive restart: expected msg{}, got {:?}",
                i,
                msg.payload
            );
            manager2.ack(&q, msg.id, msg.delivery_token).await.unwrap();
        }
    }
}

// @scenario rust_queue_acked_persistence
#[tokio::test]
async fn test_acked_persistence() {
    let q = format!("persist_acked_{}", Uuid::new_v4());
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        let config = QueueCreateOptions {
            ..Default::default()
        };
        manager.create_queue(q.clone(), config).await.unwrap();

        manager
            .push(q.clone(), Bytes::from("job_done"), 0)
            .await
            .unwrap();

        let msg = manager.pop(&q).await.unwrap().unwrap();

        // Ack it (Should delete from DB)
        manager.ack(&q, msg.id, msg.delivery_token).await.unwrap();

        manager.shutdown().await;
    }

    // Restart
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        let config = QueueCreateOptions {
            ..Default::default()
        };
        manager2.create_queue(q.clone(), config).await.unwrap();

        // Should be empty (Ack was persisted)
        assert!(
            manager2.pop(&q).await.unwrap().is_none(),
            "Acked message should not reappear"
        );
    }
}

// @scenario rust_queue_inflight_recovery_timeout
#[tokio::test]
async fn test_inflight_recovery_timeout() {
    let q = format!("persist_inflight_{}", Uuid::new_v4());
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        let config = QueueCreateOptions {
            visibility_timeout_ms: Some(500), // Short timeout
            ..Default::default()
        };
        manager.create_queue(q.clone(), config).await.unwrap();

        manager
            .push(q.clone(), Bytes::from("job"), 0)
            .await
            .unwrap();

        // Take it (make it InFlight)
        let _ = manager.pop(&q).await.unwrap().unwrap();

        // Drop manager while message is InFlight (and not Acked)
        manager.shutdown().await;
    }

    tokio::time::sleep(Duration::from_millis(600)).await; // Wait for timeout to theoretically pass

    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        let config = QueueCreateOptions {
            visibility_timeout_ms: Some(500),
            ..Default::default()
        };
        manager2.create_queue(q.clone(), config).await.unwrap();

        // Should be visible again! (Recovery put it in waiting_for_ack, then expired)
        // Note: Recovery runs, then process_expired runs.
        // Depending on timing, we might need to wait a tick for process_expired.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let msg = manager2
            .pop(&q)
            .await
            .unwrap()
            .expect("InFlight message should expire and reappear");
        assert_eq!(msg.payload, Bytes::from("job"));
    }
}

// @scenario rust_queue_warm_start_auto_restore
#[tokio::test]
async fn test_warm_start_auto_restore() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q1 = format!("warm_q1_{}", Uuid::new_v4());
    let q2 = format!("warm_q2_{}", Uuid::new_v4());

    // Phase 1: Create queues and add messages
    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );

        let config = QueueCreateOptions {
            ..Default::default()
        };

        manager
            .create_queue(q1.clone(), config.clone())
            .await
            .unwrap();
        manager
            .create_queue(q2.clone(), config.clone())
            .await
            .unwrap();

        manager
            .push(q1.clone(), Bytes::from("msg1_q1"), 0)
            .await
            .unwrap();
        manager
            .push(q1.clone(), Bytes::from("msg2_q1"), 0)
            .await
            .unwrap();
        manager
            .push(q2.clone(), Bytes::from("msg1_q2"), 0)
            .await
            .unwrap();

        manager.shutdown().await;
    }

    // Phase 2: Restart manager WITHOUT calling create_queue
    // Warm start should automatically discover and restore queues
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );

        // Wait a bit for warm start to complete
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Verify queues exist (warm start should have restored them)
        assert!(
            manager2.exists(&q1).await.unwrap(),
            "Queue 1 should be auto-restored"
        );
        assert!(
            manager2.exists(&q2).await.unwrap(),
            "Queue 2 should be auto-restored"
        );

        // Verify messages are recovered
        let msg1 = manager2
            .pop(&q1)
            .await
            .unwrap()
            .expect("Should recover msg1_q1");
        assert_eq!(msg1.payload, Bytes::from("msg1_q1"));

        let msg2 = manager2
            .pop(&q1)
            .await
            .unwrap()
            .expect("Should recover msg2_q1");
        assert_eq!(msg2.payload, Bytes::from("msg2_q1"));

        let msg3 = manager2
            .pop(&q2)
            .await
            .unwrap()
            .expect("Should recover msg1_q2");
        assert_eq!(msg3.payload, Bytes::from("msg1_q2"));

        // Verify queues restored after recovery
        assert!(
            manager2.exists(&q1).await.unwrap(),
            "Queue q1 should be restored"
        );
        assert!(
            manager2.exists(&q2).await.unwrap(),
            "Queue q2 should be restored"
        );
    }
}

// @scenario rust_queue_corrupted_db_prevents_queue_registration
#[tokio::test]
async fn test_corrupted_db_prevents_queue_registration() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q = format!("corrupt_{}", Uuid::new_v4());

    // Phase 1: Create queue and push a message
    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        manager
            .create_queue(q.clone(), QueueCreateOptions::default())
            .await
            .unwrap();
        manager
            .push(q.clone(), Bytes::from("survivor"), 0)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        manager.shutdown().await;
    }

    // Corrupt the shared DB file
    let db_path = std::path::PathBuf::from(&path).join("queues.sqlite3");
    std::fs::write(&db_path, b"corrupted garbage data").unwrap();

    // Phase 2: Restart must fail closed — the engine refuses to boot
    // over a damaged store rather than dropping the queue silently.
    assert!(
        QueueManager::new(std::sync::Arc::new(sys_config))
            .await
            .is_err(),
        "QueueManager::new must fail on corrupted storage"
    );
}

// @scenario rust_queue_ready_seq_persists_for_new_pushes
#[tokio::test]
async fn test_ready_seq_persists_for_new_pushes() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q = format!("persist_ready_seq_{}", Uuid::new_v4());

    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        manager
            .create_queue(q.clone(), QueueCreateOptions::default())
            .await
            .unwrap();

        for i in 1..=3 {
            manager
                .push(q.clone(), Bytes::from(format!("msg{}", i)), 0)
                .await
                .unwrap();
        }

        tokio::time::sleep(Duration::from_millis(150)).await;
        manager.shutdown().await;
    }

    // Restart - new pushes must come out in original FIFO order
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        manager2
            .create_queue(q.clone(), QueueCreateOptions::default())
            .await
            .unwrap();

        for i in 1..=3 {
            let msg = manager2
                .pop(&q)
                .await
                .unwrap()
                .expect("Message should be recovered");
            assert_eq!(
                msg.payload,
                Bytes::from(format!("msg{}", i)),
                "FIFO order must survive restart for new pushes"
            );
            assert!(msg.ready_seq > 0, "ready_seq must be persisted");
            manager2.ack(&q, msg.id, msg.delivery_token).await.unwrap();
        }
    }
}

// @scenario rust_queue_ready_seq_order_with_timeout_requeue_after_restart
#[tokio::test]
async fn test_ready_seq_order_with_timeout_requeue_after_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path.clone();

    let q = format!("persist_ready_seq_requeue_{}", Uuid::new_v4());

    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        let config = QueueCreateOptions {
            visibility_timeout_ms: Some(50),
            max_deliveries: Some(5),
            ..Default::default()
        };
        manager.create_queue(q.clone(), config).await.unwrap();

        manager
            .push(q.clone(), Bytes::from("first"), 0)
            .await
            .unwrap();
        let msg = manager.pop(&q).await.unwrap().unwrap();
        assert_eq!(msg.payload, Bytes::from("first"));

        // Wait for timeout so the message is requeued with a new ready_seq
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Push a second message after the requeue
        manager
            .push(q.clone(), Bytes::from("second"), 0)
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(150)).await;
        manager.shutdown().await;
    }

    // Restart - requeued message must still come before the newer push
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(
            manager2
                .describe(&q)
                .await
                .unwrap()
                .config
                .visibility_timeout_ms,
            50
        );

        let first = manager2
            .pop(&q)
            .await
            .unwrap()
            .expect("First message should be first after restart");
        assert_eq!(
            first.payload,
            Bytes::from("first"),
            "Requeued message must come before newer push after restart"
        );
        manager2
            .ack(&q, first.id, first.delivery_token)
            .await
            .unwrap();

        let second = manager2
            .pop(&q)
            .await
            .unwrap()
            .expect("Second message should follow");
        assert_eq!(second.payload, Bytes::from("second"));
    }
}

// @scenario rust_queue_shutdown_flushes_pending_messages
#[tokio::test]
async fn test_shutdown_flushes_pending_messages() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path;

    let q = format!("shutdown_flush_{}", Uuid::new_v4());

    {
        let manager = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        manager
            .create_queue(q.clone(), QueueCreateOptions::default())
            .await
            .unwrap();
        manager
            .push(q.clone(), Bytes::from("survivor"), 0)
            .await
            .unwrap();

        // Shutdown immediately — no sleep, no waiting for flush timer
        manager.shutdown().await;
    }

    // Recover with a new manager
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config))
                .await
                .unwrap(),
        );
        manager2
            .create_queue(q.clone(), QueueCreateOptions::default())
            .await
            .unwrap();
        let msg = manager2
            .pop(&q)
            .await
            .unwrap()
            .expect("Message should survive shutdown flush");
        assert_eq!(msg.payload, Bytes::from("survivor"));
    }
}
