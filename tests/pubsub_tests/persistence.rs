use super::*;

/// Payloads a new subscriber finds waiting: they are queued by `subscribe`.
fn retained(manager: &PubSubManager, pattern: &str) -> Vec<Bytes> {
    let (sender, mut receiver) = mpsc::channel(8);
    manager.connect("reader", sender);
    manager.subscribe("reader", pattern).unwrap();
    std::iter::from_fn(|| receiver.try_recv().ok())
        .map(|message| message.payload.clone())
        .collect()
}

#[tokio::test]
async fn pubsub_retained_persistence_across_restart() {
    let temp = tempfile::tempdir().unwrap();
    let manager = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    manager
        .publish("persistent/data", Bytes::from("kept"), true, false, None)
        .unwrap();
    drop(manager);

    let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    assert_eq!(retained(&recovered, "persistent/data"), ["kept"]);
}

#[tokio::test]
async fn pubsub_retained_update_and_clear_persist_across_restart() {
    let temp = tempfile::tempdir().unwrap();
    let manager = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    for (topic, value) in [("persist/keep", "v1"), ("persist/drop", "gone")] {
        manager
            .publish(topic, Bytes::from(value), true, false, Some(60))
            .unwrap();
    }
    // Let a first flush store both, so what follows is an update and a delete.
    tokio::time::sleep(Duration::from_millis(150)).await;
    manager
        .publish("persist/keep", Bytes::from("v2"), true, false, Some(60))
        .unwrap();
    manager
        .publish("persist/drop", Bytes::new(), false, true, None)
        .unwrap();
    manager.shutdown();

    let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    assert_eq!(retained(&recovered, "persist/#"), ["v2"]);
}

#[tokio::test]
async fn pubsub_expired_retained_not_loaded_after_restart() {
    let temp = tempfile::tempdir().unwrap();
    let manager = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    manager
        .publish("persistent/expired", Bytes::from("old"), true, false, Some(1))
        .unwrap();
    drop(manager);
    tokio::time::sleep(Duration::from_secs(2)).await;

    let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    assert!(retained(&recovered, "persistent/expired").is_empty());
}

#[tokio::test]
async fn pubsub_cleanup_expired_retained_background() {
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

#[tokio::test]
async fn pubsub_shutdown_flushes_retained_messages() {
    let temp = tempfile::tempdir().unwrap();
    let manager = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    manager
        .publish("shutdown/retained", Bytes::from("kept"), true, false, None)
        .unwrap();
    manager.shutdown();

    let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    assert_eq!(retained(&recovered, "shutdown/retained"), ["kept"]);
}

/// One blocking thread, kept busy: the periodic flush has started but cannot
/// write until the test ends.
#[test]
fn pubsub_shutdown_saves_what_a_running_flush_has_not_written() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (release, busy) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || busy.recv());

        let temp = tempfile::tempdir().unwrap();
        let manager = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
        manager
            .publish("flush/topic", Bytes::from("kept"), true, false, None)
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        manager.shutdown();

        let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
        assert_eq!(retained(&recovered, "flush/topic"), ["kept"]);
        drop(release);
    });
}

#[tokio::test]
async fn pubsub_shutdown_must_stop_old_tasks_from_overwriting_a_new_manager() {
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

    let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    assert_eq!(retained(&recovered, "current/topic"), ["current"]);
}

#[tokio::test]
async fn pubsub_failed_flush_must_be_retried_without_another_publish() {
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
    // The file is locked again once the manager has retried, before shutdown.
    timeout(Duration::from_secs(10), async {
        while redb::Database::open(&database_path).is_ok() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the failed flush must be retried");
    manager.shutdown();

    let recovered = PubSubManager::new(Arc::new(manager_config(&temp))).unwrap();
    assert_eq!(retained(&recovered, "retry/topic"), ["new"]);
}

#[tokio::test]
async fn pubsub_malformed_retained_store_must_fail_startup_not_start_empty() {
    let temp = tempfile::tempdir().unwrap();
    let database_path = temp.path().join("retained.redb");
    std::fs::write(&database_path, b"not a redb file").unwrap();

    // Fail-closed: an unreadable retained store must stop the manager
    // instead of silently starting empty (same contract as stream).
    let result = PubSubManager::new(Arc::new(manager_config(&temp)));
    assert!(result.is_err());
}
