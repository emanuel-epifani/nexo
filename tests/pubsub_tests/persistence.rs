use super::*;

// @scenario rust_pubsub_retained_persistence_across_restart
#[tokio::test]
async fn test_retained_persistence_across_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();

    let topic = "persistent/data";
    let payload = Bytes::from("important_value");

    // Create manager and publish retained
    {
        let mut config = nexo::config::Config::global().pubsub.clone();
        config.persistence_path = path.clone();
        let manager = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

        manager
            .publish(topic, payload.clone(), true, false, None)
            .unwrap();

        // Wait for async save to disk
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Drop manager (simulates restart)
        drop(manager);
    }

    // Wait for cleanup
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Create new manager (simulates restart) with SAME path - should load from disk
    {
        let mut config = nexo::config::Config::global().pubsub.clone();
        config.persistence_path = path.clone();
        let manager2 = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

        // Subscribe - should receive retained from disk
        let client_id = "after_restart".to_string();
        let (tx, mut rx) = mpsc::channel(8192);
        manager2.connect(&client_id, tx);
        manager2.subscribe(&client_id, topic).unwrap();

        let msg = rx
            .recv()
            .await
            .expect("Should receive retained after restart");
        assert_eq!(msg.payload, payload);
    }

    // temp_dir gets dropped here at end of test
}

// @scenario rust_pubsub_retained_update_and_clear_persist_across_restart
#[tokio::test]
async fn test_retained_update_and_clear_persist_across_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();

    {
        let mut config = nexo::config::Config::global().pubsub.clone();
        config.persistence_path = path.clone();
        config.retained_flush_ms = 50;
        let manager = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

        manager
            .publish("persist/keep", Bytes::from("v1"), true, false, Some(60))
            .unwrap();
        manager
            .publish("persist/drop", Bytes::from("gone"), true, false, Some(60))
            .unwrap();
        // First flush commits both keys to the store.
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Upsert an already-persisted key and clear another one: the
        // incremental flush must turn them into insert + remove.
        manager
            .publish("persist/keep", Bytes::from("v2"), true, false, Some(60))
            .unwrap();
        manager
            .publish("persist/drop", Bytes::new(), false, true, None)
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        manager.shutdown();
        drop(manager);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    {
        let mut config = nexo::config::Config::global().pubsub.clone();
        config.persistence_path = path.clone();
        let recovered = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

        let (tx, mut rx) = mpsc::channel(8);
        recovered.connect("reader", tx);
        recovered.subscribe("reader", "persist/#").unwrap();

        let msg = rx.recv().await.expect("updated retained must reload");
        assert_eq!(msg.topic, "persist/keep");
        assert_eq!(msg.payload, Bytes::from("v2"));

        let result = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
        assert!(
            result.is_err(),
            "cleared retained must be deleted from the store"
        );
    }
}

// @scenario rust_pubsub_expired_retained_not_loaded_after_restart
#[tokio::test]
async fn test_expired_retained_not_loaded_after_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();

    let topic = "persistent/expired";
    let payload = Bytes::from("old_value");

    {
        let mut config = nexo::config::Config::global().pubsub.clone();
        config.persistence_path = path.clone();
        let manager = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

        // Publish retained with 1 second TTL
        manager
            .publish(topic, payload.clone(), true, false, Some(1))
            .unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(manager);
    }

    // Wait for retained to expire
    tokio::time::sleep(Duration::from_secs(2)).await;

    {
        let mut config = nexo::config::Config::global().pubsub.clone();
        config.persistence_path = path.clone();
        let manager2 = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

        let client_id = "after_restart".to_string();
        let (tx, mut rx) = mpsc::channel(8192);
        manager2.connect(&client_id, tx);
        manager2.subscribe(&client_id, topic).unwrap();

        let result = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
        assert!(
            result.is_err(),
            "Expired retained should not be loaded after restart"
        );
    }
}

// @scenario rust_pubsub_cleanup_expired_retained_background
#[tokio::test]
async fn test_cleanup_expired_retained_background() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let topic = "temp/sensor";

    // Publish retained with 1 second TTL
    manager
        .publish(topic, Bytes::from("old_value"), true, false, Some(1))
        .unwrap();

    // Verify retained exists
    let client_id = "sub1".to_string();
    let (tx, mut rx) = mpsc::channel(8192);
    manager.connect(&client_id, tx);
    manager.subscribe(&client_id, topic).unwrap();

    let msg = rx.recv().await.expect("Should receive retained");
    assert_eq!(msg.payload, Bytes::from("old_value"));

    // Wait for TTL expiration + background cleanup cycle (60s is too long for test)
    // Note: Background cleanup runs every 60s, but expired check happens on subscribe
    tokio::time::sleep(Duration::from_secs(2)).await;

    // New subscriber should NOT receive expired retained
    let client_id2 = "sub2".to_string();
    let (tx2, mut rx2) = mpsc::channel(8192);
    manager.connect(&client_id2, tx2);
    manager.subscribe(&client_id2, topic).unwrap();

    let result = tokio::time::timeout(Duration::from_millis(100), rx2.recv()).await;
    assert!(result.is_err(), "Should not receive expired retained");
}

// @scenario rust_pubsub_shutdown_flushes_retained_messages
#[tokio::test]
async fn test_shutdown_flushes_retained_messages() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap().to_string();

    let topic = "shutdown/retained";
    let payload = Bytes::from("survivor");

    {
        let mut config = nexo::config::Config::global().pubsub.clone();
        config.persistence_path = path.clone();
        let manager = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

        manager
            .publish(topic, payload.clone(), true, false, None)
            .unwrap();

        // Shutdown immediately — no sleep, no waiting for flush timer
        manager.shutdown();
    }

    // Recover with a new manager
    {
        let mut config = nexo::config::Config::global().pubsub.clone();
        config.persistence_path = path.clone();
        let manager2 = Arc::new(PubSubManager::new(Arc::new(config)).unwrap());

        let client_id = "after_shutdown".to_string();
        let (tx, mut rx) = mpsc::channel(8192);
        manager2.connect(&client_id, tx);
        manager2.subscribe(&client_id, topic).unwrap();

        let msg = rx
            .recv()
            .await
            .expect("Should receive retained after shutdown flush");
        assert_eq!(msg.payload, payload);
    }
}

// @scenario rust_pubsub_shutdown_must_stop_old_tasks_from_overwriting_a_new_manager
#[tokio::test]
async fn shutdown_must_stop_old_tasks_from_overwriting_a_new_manager() {
    let temp = tempfile::tempdir().unwrap();
    let mut old_config = manager_config(&temp);
    old_config.retained_flush_ms = 5_000;
    old_config.cleanup_interval_seconds = 1;
    let old = PubSubManager::new(Arc::new(old_config)).unwrap();
    old.publish(
        "old/topic",
        Bytes::from_static(b"old"),
        true,
        false,
        Some(1),
    )
    .unwrap();
    old.shutdown();
    drop(old);

    let current = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    current
        .publish("old/topic", Bytes::new(), false, true, None)
        .unwrap();
    current
        .publish(
            "current/topic",
            Bytes::from_static(b"current"),
            true,
            false,
            Some(60),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    tokio::time::sleep(Duration::from_millis(5_100)).await;

    // redb holds an exclusive lock on the store for the handle's
    // lifetime: the current manager must be shut down before a new one
    // can open the same file.
    current.shutdown();
    drop(current);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    let (sender, mut receiver) = mpsc::channel(8);
    recovered.connect("reader", sender);
    recovered.subscribe("reader", "current/topic").unwrap();
    let message = timeout(Duration::from_millis(250), receiver.recv())
        .await
        .expect("current retained value must still be persisted")
        .expect("channel must stay open");
    assert_eq!(message.payload, Bytes::from_static(b"current"));
}

// @scenario rust_pubsub_failed_flush_must_be_retried_without_another_publish
#[tokio::test]
async fn failed_flush_must_be_retried_without_another_publish() {
    let temp = tempfile::tempdir().unwrap();
    let database_path = temp.path().join("retained.redb");

    let mut config = manager_config(&temp);
    config.retained_flush_ms = 200;
    let manager = PubSubManager::new(Arc::new(config)).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // redb takes an exclusive file lock: holding an external Database
    // open makes the flush task's lazy init fail, so the dirty keys
    // must be re-marked and retried on the next tick.
    let blocker = redb::Database::create(&database_path).unwrap();
    manager
        .publish(
            "retry/topic",
            Bytes::from_static(b"new"),
            true,
            false,
            Some(60),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(blocker);
    tokio::time::sleep(Duration::from_millis(300)).await;

    manager.shutdown();
    drop(manager);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    let (sender, mut receiver) = mpsc::channel(8);
    recovered.connect("reader", sender);
    recovered.subscribe("reader", "retry/topic").unwrap();
    let message = receiver.recv().await.unwrap();
    assert_eq!(message.payload, Bytes::from_static(b"new"));
}

// @scenario rust_pubsub_malformed_retained_store_must_fail_startup_not_start_empty
#[tokio::test]
async fn malformed_retained_store_must_fail_startup_not_start_empty() {
    let temp = tempfile::tempdir().unwrap();
    let database_path = temp.path().join("retained.redb");
    std::fs::write(&database_path, b"not a redb file").unwrap();

    // Fail-closed: an unreadable retained store must stop the manager
    // instead of silently starting empty (same contract as stream).
    let result = PubSubManager::new(Arc::new(manager_config(&temp)));
    assert!(result.is_err());
}
