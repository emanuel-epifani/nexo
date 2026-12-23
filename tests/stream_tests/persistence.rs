use super::*;

// @scenario rust_stream_write_and_recover
#[tokio::test]
async fn test_write_and_recover() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();

    let name = "persist-recover";

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream(name.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();

        manager
            .publish(name, Bytes::new(), Bytes::from("msg1"))
            .await
            .unwrap();
        manager
            .publish(name, Bytes::new(), Bytes::from("msg2"))
            .await
            .unwrap();
        manager.shutdown().await;
    }

    {
        let manager = build_manager(config.clone()).await;

        let msgs = manager.read(name, 1, 10).await.unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].payload, Bytes::from("msg1"));
        assert_eq!(msgs[1].payload, Bytes::from("msg2"));
        assert_eq!(msgs[0].seq, 1);
        assert_eq!(msgs[1].seq, 2);
    }
}

// @scenario rust_stream_ack_floor_persistence
#[tokio::test]
async fn test_ack_floor_persistence() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();

    let name = "persist-ack";
    let group = "g-persist";

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream(name.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();

        manager
            .publish(name, Bytes::new(), Bytes::from("msg1"))
            .await
            .unwrap();
        manager
            .publish(name, Bytes::new(), Bytes::from("msg2"))
            .await
            .unwrap();
        let consumer = join_session(&manager, group, name, "client-A").await;
        let msgs = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
        for msg in &msgs {
            ack_delivery(&manager, group, name, &consumer, msg).await;
        }

        manager
            .publish(name, Bytes::new(), Bytes::from("msg3"))
            .await
            .unwrap();
        manager.shutdown().await;
    }

    {
        let manager = build_manager(config.clone()).await;

        let probe = join_session(&manager, group, name, "client-A").await;
        assert_eq!(probe.ack_floor, 2, "Ack floor should be recovered");
    }
}

/// A corrupted database file must fail closed at open — the engine
/// must never silently rebuild or serve over a damaged store.
// @scenario rust_stream_corrupt_db_fails_closed
#[tokio::test]
async fn corrupt_db_fails_closed() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream("s".to_string(), StreamCreateOptions::default())
            .await
            .unwrap();
        manager
            .publish("s", Bytes::new(), Bytes::from("msg"))
            .await
            .unwrap();
        manager.shutdown().await;
    }

    // Corrupt the database header (the WAL is checkpointed away on
    // shutdown, so the main file must parse).
    let db = temp_dir.path().join("streams.sqlite3");
    let mut data = std::fs::read(&db).unwrap();
    for (i, b) in data.iter_mut().take(64).enumerate() {
        *b = (i as u8).wrapping_add(0xA5);
    }
    std::fs::write(&db, &data).unwrap();

    let result = StreamManager::new(Arc::new(config)).await;
    assert!(result.is_err(), "corrupt database must fail closed");
}

/// Anything in the storage root that is not part of the SQLite layout
/// (legacy segment dirs/files, foreign files) must fail closed.
// @scenario rust_stream_legacy_layout_fails_closed
#[tokio::test]
async fn legacy_layout_fails_closed() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    // Seed a legacy-looking artefact before first open.
    std::fs::create_dir_all(temp_dir.path().join("old-stream")).unwrap();
    std::fs::write(temp_dir.path().join("old-stream/1.log"), b"legacy").unwrap();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str;

    let result = StreamManager::new(Arc::new(config)).await;
    assert!(result.is_err(), "legacy layout must fail closed");
}

/// Restart mid-flight: deliveries leased but not acked are re-offered
/// to whoever joins next (leases are durable, membership is not).
// @scenario rust_stream_restart_preserves_events_and_group_progress
#[tokio::test]
async fn test_restart_preserves_events_and_group_progress() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();

    let name = "restart-progress";
    let group = "g-restart";

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream(name.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();

        for i in 1..=4 {
            manager
                .publish(name, Bytes::new(), Bytes::from(format!("msg-{i}")))
                .await
                .unwrap();
        }

        let consumer = join_session(&manager, group, name, "client-A").await;
        let msgs = fetch_deliveries(&manager, group, name, &consumer, 2, 0).await;
        assert_eq!(msgs.len(), 2);
        ack_delivery(&manager, group, name, &consumer, &msgs[0]).await;
        manager.shutdown().await;
    }

    {
        let manager = build_manager(config.clone()).await;
        // A fresh member resumes at the unresolved frontier: seq 2 was
        // leased (never acked) → redelivered; seq 1 stays resolved.
        let consumer = join_session(&manager, group, name, "client-B").await;
        assert_eq!(consumer.ack_floor, 1);
        let msgs = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
        let seqs: Vec<u64> = msgs.iter().map(|m| m.seq).collect();
        assert_eq!(seqs, vec![2, 3, 4]);
    }
}

// @scenario rust_stream_warm_start_auto_restore
#[tokio::test]
async fn test_warm_start_auto_restore() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();

    let stream1 = "warm_stream1";
    let stream2 = "warm_stream2";
    let group = "warm_group";

    {
        let manager = build_manager(config.clone()).await;

        manager
            .create_stream(stream1.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();
        manager
            .create_stream(stream2.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();

        manager
            .publish(stream1, Bytes::new(), Bytes::from("msg1_t1"))
            .await
            .unwrap();
        manager
            .publish(stream1, Bytes::new(), Bytes::from("msg2_t1"))
            .await
            .unwrap();
        manager
            .publish(stream2, Bytes::new(), Bytes::from("msg1_t2"))
            .await
            .unwrap();

        let consumer = join_session(&manager, group, stream1, "client-A").await;
        let msgs = fetch_deliveries(&manager, group, stream1, &consumer, 1, 0).await;
        if !msgs.is_empty() {
            ack_delivery(&manager, group, stream1, &consumer, &msgs[0]).await;
        }

        manager
            .publish(stream1, Bytes::new(), Bytes::from("msg3_t1"))
            .await
            .unwrap();
        manager.shutdown().await;
    }

    {
        let manager2 = build_manager(config.clone()).await;

        assert!(
            manager2.exists(stream1).await.unwrap(),
            "Stream 1 should be auto-restored"
        );
        assert!(
            manager2.exists(stream2).await.unwrap(),
            "Stream 2 should be auto-restored"
        );

        let msgs2 = manager2.read(stream2, 1, 10).await.unwrap();
        assert_eq!(msgs2.len(), 1, "Should recover 1 message from stream2");
        assert_eq!(msgs2[0].payload, Bytes::from("msg1_t2"));
    }
}

/// Volume beyond any cache: reads must be correct for both ends of
/// the retained log.
// @scenario rust_stream_large_volume_read_back
#[tokio::test]
async fn test_large_volume_read_back() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();

    let manager = build_manager(config).await;
    let name = "volume_test";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    for i in 0..500 {
        let payload = Bytes::from(format!("msg_{:04}", i));
        manager.publish(name, Bytes::new(), payload).await.unwrap();
    }

    let old_msgs = manager.read(name, 1, 10).await.unwrap();
    assert_eq!(old_msgs.len(), 10);
    assert_eq!(old_msgs[0].payload, Bytes::from("msg_0000"));
    assert_eq!(old_msgs[9].payload, Bytes::from("msg_0009"));

    let recent_msgs = manager.read(name, 491, 10).await.unwrap();
    assert_eq!(recent_msgs.len(), 10);
    assert_eq!(recent_msgs[0].payload, Bytes::from("msg_0490"));
    assert_eq!(recent_msgs[9].payload, Bytes::from("msg_0499"));
}

/// Fetch after restart reads from the committed store.
// @scenario rust_stream_fetch_after_restart
#[tokio::test]
async fn test_fetch_after_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();
    let name = "fetch-after-restart";
    let group = "g-cold";

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream(name.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();

        for i in 1..=5 {
            manager
                .publish(name, Bytes::new(), Bytes::from(format!("msg-{}", i)))
                .await
                .unwrap();
        }
        manager.shutdown().await;
    }

    let manager = build_manager(config).await;
    let consumer = join_session(&manager, group, name, "client-A").await;
    let msgs = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;

    assert_eq!(msgs.len(), 5);
    assert_eq!(msgs[0].message.seq, 1);
    assert_eq!(msgs[0].message.payload, Bytes::from("msg-1"));
    assert_eq!(msgs[4].message.seq, 5);
    assert_eq!(msgs[4].message.payload, Bytes::from("msg-5"));

    for d in &msgs {
        ack_delivery(&manager, group, name, &consumer, d).await;
    }
}

// @scenario rust_stream_persistent_state_after_mass_ack
#[tokio::test]
async fn test_persistent_state_after_mass_ack() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().to_str().unwrap();
    let mut config = get_test_config(Some(path));
    config.max_ack_pending = 2000;
    let name = "stress-persist";

    {
        let manager = build_manager(config.clone()).await;
        manager
            .create_stream(name.to_string(), StreamCreateOptions::default())
            .await
            .unwrap();

        let batch: Vec<PubItem> = (1..=1000)
            .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
            .collect();
        manager.publish_batch(name, batch).await.unwrap();

        let consumer = join_session(&manager, "grp1", name, "conn1").await;
        let msgs = fetch_deliveries(&manager, "grp1", name, &consumer, 1000, 100).await;
        assert_eq!(msgs.len(), 1000);

        for d in &msgs {
            ack_delivery(&manager, "grp1", name, &consumer, d).await;
        }
        manager.shutdown().await;
    }

    let manager2 = build_manager(config).await;
    assert!(manager2.exists(name).await.unwrap());

    let consumer2 = join_session(&manager2, "grp1", name, "conn1").await;
    let msgs2 = fetch_messages(&manager2, "grp1", name, &consumer2, 10, 50).await;
    assert!(
        msgs2.is_empty(),
        "Should not re-deliver acked messages after restart"
    );
}
