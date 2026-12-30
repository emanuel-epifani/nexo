use super::*;

#[tokio::test]
async fn queue_crash_recovery_messages() {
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

#[tokio::test]
async fn queue_fifo_order_survives_restart() {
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

#[tokio::test]
async fn queue_acked_persistence() {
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

#[tokio::test]
async fn queue_inflight_recovery_timeout() {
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
            visibility_timeout_ms: Some(500),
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

        // A lease dies with the process: no need to wait for it to expire.
        let msg = manager2
            .pop(&q)
            .await
            .unwrap()
            .expect("InFlight message should reappear");
        assert_eq!(msg.payload, Bytes::from("job"));
    }
}

#[tokio::test]
async fn queue_warm_start_auto_restore() {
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

#[tokio::test]
async fn queue_corrupted_db_prevents_queue_registration() {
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
        manager.shutdown().await;
    }

    std::fs::write(shard_database(&temp_dir, shard_of(&q)), b"corrupted garbage data").unwrap();

    // Phase 2: Restart must fail closed — the engine refuses to boot
    // over a damaged store rather than dropping the queue silently.
    assert!(
        QueueManager::new(std::sync::Arc::new(sys_config))
            .await
            .is_err(),
        "QueueManager::new must fail on corrupted storage"
    );
}

#[tokio::test]
async fn queue_ready_seq_persists_for_new_pushes() {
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

        manager.shutdown().await;
    }

    // Restart - new pushes must come out in original FIFO order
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

#[tokio::test]
async fn queue_ready_seq_order_with_timeout_requeue_after_restart() {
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
            visibility_timeout_ms: Some(SHORT_LEASE_MS),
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

        wait_for_requeue(&manager, &q).await;
        manager
            .push(q.clone(), Bytes::from("second"), 0)
            .await
            .unwrap();

        manager.shutdown().await;
    }

    // Restart - requeued message must still come before the newer push
    {
        let manager2 = std::sync::Arc::new(
            QueueManager::new(std::sync::Arc::new(sys_config.clone()))
                .await
                .unwrap(),
        );
        assert_eq!(
            manager2
                .describe(&q)
                .await
                .unwrap()
                .config
                .visibility_timeout_ms,
            SHORT_LEASE_MS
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

#[tokio::test]
async fn queue_shutdown_flushes_pending_messages() {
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

fn shard_database(root: &TempDir, shard: usize) -> PathBuf {
    root.path().join(format!("shard-{shard}")).join("queues.sqlite3")
}

#[tokio::test]
async fn queue_shards_survive_restart() {
    let (manager, temp_dir) = setup_queue_manager().await;
    let queues: Vec<String> = (0..16).map(|i| format!("orders-{i}")).collect();
    for queue in &queues {
        manager.create_queue(queue.clone(), QueueCreateOptions::default()).await.unwrap();
        manager.push(queue.clone(), Bytes::from(queue.clone()), 0).await.unwrap();
    }
    manager.shutdown().await;

    for shard in 0..SHARDS {
        let stored: i64 = rusqlite::Connection::open(shard_database(&temp_dir, shard))
            .unwrap()
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .unwrap();
        assert!(stored > 0, "shard {shard} holds nothing");
    }

    let restarted = open_queue_manager(temp_dir.path()).await.unwrap();
    for queue in &queues {
        let message = restarted.pop(queue).await.unwrap().expect("message lost");
        assert_eq!(message.payload, Bytes::from(queue.clone()));
    }
}

#[tokio::test]
async fn queue_database_without_shards_is_refused() {
    let temp_dir = tempfile::tempdir().unwrap();
    std::fs::write(temp_dir.path().join("queues.sqlite3"), b"").unwrap();

    let error = open_queue_manager(temp_dir.path()).await.err().expect("startup refused");
    assert!(error.message.contains("queues.sqlite3"), "{}", error.message);
}
