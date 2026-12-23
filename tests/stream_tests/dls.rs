use super::*;

// @scenario rust_stream_dls_peek_after_park
#[tokio::test]
async fn test_dls_peek_after_park() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "dls-peek";
    let group = "g-dls-peek";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("poison"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;
    let batch = fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(batch.len(), 1);

    tokio::time::sleep(Duration::from_millis(120)).await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(dls.len(), 1);
    assert_eq!(dls[0].seq, 1, "seq 1 should be in DLS");
    assert!(
        dls[0].reason.contains("max_deliveries"),
        "reason should mention max_deliveries"
    );
    assert_eq!(dls[0].attempts, 2, "attempts should be 2");
}

// @scenario rust_stream_dls_move_to_stream_redelivers
#[tokio::test]
async fn test_dls_move_to_stream_redelivers() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "dls-move";
    let group = "g-dls-move";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("poison"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(dls.len(), 1);

    manager.move_to_stream(name, group, 1).await.unwrap();

    let dls_after = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(dls_after.len(), 0, "DLS should be empty after moveToStream");

    let batch = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch.len(), 1);
    assert_eq!(
        batch[0].seq, 1,
        "msg should be redelivered after moveToStream"
    );
}

// @scenario rust_stream_dls_move_to_stream_preserves_order
#[tokio::test]
async fn test_dls_move_to_stream_preserves_order() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "dls-order";
    let group = "g-dls-order";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    let key = Bytes::from("order-key");
    for i in 1..=3 {
        manager
            .publish(name, key.clone(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let consumer = join_session(&manager, group, name, "client-A").await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    fetch_messages(&manager, group, name, &consumer, 10, 0).await;

    let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(dls.len(), 3);

    manager.move_to_stream(name, group, 3).await.unwrap();
    manager.move_to_stream(name, group, 2).await.unwrap();
    manager.move_to_stream(name, group, 1).await.unwrap();

    let batch1 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch1.len(), 1);
    assert_eq!(
        batch1[0].message.seq, 1,
        "seq-1 must be first despite moveToStream(3) called first"
    );
    ack_delivery(&manager, group, name, &consumer, &batch1[0]).await;

    let batch2 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch2.len(), 1);
    assert_eq!(batch2[0].message.seq, 2, "seq-2 must be second");
    ack_delivery(&manager, group, name, &consumer, &batch2[0]).await;

    let batch3 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch3.len(), 1);
    assert_eq!(batch3[0].seq, 3, "seq-3 must be third");
}

// @scenario rust_stream_dls_delete_removes_entry
#[tokio::test]
async fn test_dls_delete_removes_entry() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "dls-delete";
    let group = "g-dls-delete";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("poison"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    manager.delete_dls(name, group, 1).await.unwrap();

    let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(dls.len(), 0, "DLS should be empty after delete");

    let batch = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch.len(), 0, "Deleted message should not be redelivered");
}

// @scenario rust_stream_dls_purge_clears_all
#[tokio::test]
async fn test_dls_purge_clears_all() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "dls-purge";
    let group = "g-dls-purge";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    for i in 1..=3 {
        manager
            .publish(name, Bytes::new(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let consumer = join_session(&manager, group, name, "client-A").await;
    fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert!(!dls.is_empty(), "Should have entries in DLS");

    let count = manager.purge_dls(name, group).await.unwrap();
    assert!(count >= 1, "Purge should return count of removed entries");

    let dls_after = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(dls_after.len(), 0, "DLS should be empty after purge");
}

/// Deleting every parked point for a key resumes the lane at the key
/// tail: later publishes flow again, deleted positions never resurface.
// @scenario rust_stream_dls_auto_unblock_on_last_entry
#[tokio::test]
async fn test_dls_auto_unblock_on_last_entry() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "dls-autounblock";
    let group = "g-dls-autounblock";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let key = Bytes::from("block-key");
    for i in 1..=3 {
        manager
            .publish(name, key.clone(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let consumer = join_session(&manager, group, name, "client-A").await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let batch_park = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch_park.len(),
        0,
        "All same-key messages should be auto-parked"
    );

    let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(dls.len(), 3, "All 3 same-key messages should be in DLS");

    // Delete one — the open range still covers the key tail.
    manager.delete_dls(name, group, 1).await.unwrap();
    // Publish while parked: the open range covers the new position too.
    manager
        .publish(name, key.clone(), Bytes::from("msg-4"))
        .await
        .unwrap();
    let batch = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch.len(),
        0,
        "Key should still be parked with remaining DLS entries"
    );

    manager.delete_dls(name, group, 2).await.unwrap();
    manager.delete_dls(name, group, 3).await.unwrap();
    let batch_still = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch_still.len(),
        0,
        "Key still parked because msg-4 is in DLS"
    );

    manager.delete_dls(name, group, 4).await.unwrap();

    manager
        .publish(name, key.clone(), Bytes::from("msg-5"))
        .await
        .unwrap();
    let batch_final = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch_final.len(), 1);
    assert_eq!(
        batch_final[0].seq, 5,
        "msg-5 should be delivered after all DLS entries cleared"
    );
}

// @scenario rust_stream_dls_persistence_across_restart
#[tokio::test]
async fn test_dls_persistence_across_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;

    let name = "dls-persist";
    let group = "g-dls-persist";
    let key = Bytes::from("persist-key");

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream(name.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();

        for i in 1..=2 {
            manager
                .publish(name, key.clone(), Bytes::from(format!("msg-{}", i)))
                .await
                .unwrap();
        }

        let consumer = join_session(&manager, group, name, "client-A").await;
        fetch_messages(&manager, group, name, &consumer, 1, 0).await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        fetch_messages(&manager, group, name, &consumer, 1, 0).await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
        assert!(!dls.is_empty(), "Should have DLS entries before restart");
        manager.shutdown().await;
    }

    {
        let manager2 = build_manager(config.clone()).await;

        let dls = manager2.peek_dls(name, group, 10, 0).await.unwrap();
        assert!(!dls.is_empty(), "DLS entries should persist across restart");

        manager2
            .publish(name, key.clone(), Bytes::from("msg-3"))
            .await
            .unwrap();
        let consumer = join_session(&manager2, group, name, "client-A").await;
        let batch = fetch_messages(&manager2, group, name, &consumer, 10, 0).await;
        assert_eq!(
            batch.len(),
            0,
            "Parked key should survive restart — msg-3 auto-parked"
        );
    }
}

// Keyless DLS messages must not be redelivered after restart.
// @scenario rust_stream_keyless_dls_not_redelivered_after_restart
#[tokio::test]
async fn keyless_dls_not_redelivered_after_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap();
    let mut config = get_test_config(Some(path));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;

    let name = "reg-keyless-dls";
    let group = "g-reg-keyless-dls";

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream(name.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();
        manager
            .publish(name, Bytes::new(), Bytes::from("poison"))
            .await
            .unwrap();

        let consumer = join_session(&manager, group, name, "client-A").await;
        fetch_messages(&manager, group, name, &consumer, 1, 0).await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        fetch_messages(&manager, group, name, &consumer, 1, 0).await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
        assert_eq!(dls.len(), 1, "Message should be in DLS before restart");
        manager.shutdown().await;
    }

    {
        let manager2 = build_manager(config.clone()).await;
        let consumer = join_session(&manager2, group, name, "client-A").await;
        let batch = fetch_messages(&manager2, group, name, &consumer, 10, 0).await;
        assert!(
            batch.is_empty(),
            "Keyless DLS message must NOT be redelivered after restart"
        );

        let dls = manager2.peek_dls(name, group, 10, 0).await.unwrap();
        assert_eq!(dls.len(), 1, "DLS entry should survive restart");
    }
}

// @scenario rust_stream_dls_move_to_stream_survives_restart
#[tokio::test]
async fn dls_move_to_stream_survives_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap();
    let mut config = get_test_config(Some(path));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let name = "reg-dls-redrive-restart";
    let group = "g-reg-dls-redrive-restart";

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream(name.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();
        manager
            .publish(name, Bytes::new(), Bytes::from("poison"))
            .await
            .unwrap();

        let consumer = join_session(&manager, group, name, "client-A").await;
        fetch_messages(&manager, group, name, &consumer, 1, 0).await;
        tokio::time::sleep(Duration::from_millis(120)).await;
        fetch_messages(&manager, group, name, &consumer, 1, 0).await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        assert_eq!(manager.peek_dls(name, group, 10, 0).await.unwrap().len(), 1);
        manager.move_to_stream(name, group, 1).await.unwrap();
        manager.shutdown().await;
    }

    let recovered = build_manager(config).await;
    let consumer = join_session(&recovered, group, name, "client-B").await;
    let messages = fetch_messages(&recovered, group, name, &consumer, 1, 0).await;

    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].seq, 1);
    assert_eq!(messages[0].payload, Bytes::from("poison"));
}

// @scenario rust_stream_dls_under_load_with_max_deliveries
#[tokio::test]
async fn test_dls_under_load_with_max_deliveries() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 100;
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "stress-dls";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=50)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    manager.publish_batch(name, batch).await.unwrap();

    let consumer = join_session(&manager, "grp1", name, "conn1").await;

    for _round in 0..3 {
        let msgs = fetch_messages(&manager, "grp1", name, &consumer, 50, 200).await;
        if msgs.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    let dls_entries = manager.peek_dls(name, "grp1", 100, 0).await.unwrap();
    assert!(
        !dls_entries.is_empty(),
        "DLS should have entries after max_deliveries exceeded"
    );
}
