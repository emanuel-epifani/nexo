use super::*;

#[tokio::test]
async fn stream_write_and_recover() {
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

#[tokio::test]
async fn stream_ack_floor_persistence() {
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
#[tokio::test]
async fn stream_corrupt_db_fails_closed() {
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
    let db = shard_database(&temp_dir, shard_of("s"));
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
#[tokio::test]
async fn stream_legacy_layout_fails_closed() {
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
#[tokio::test]
async fn stream_restart_preserves_events_and_group_progress() {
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

#[tokio::test]
async fn stream_warm_start_auto_restore() {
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
#[tokio::test]
async fn stream_large_volume_read_back() {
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
#[tokio::test]
async fn stream_fetch_after_restart() {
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

#[tokio::test]
async fn stream_persistent_state_after_mass_ack() {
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

#[tokio::test]
async fn stream_schema_version_mismatch_fails_closed() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(temp_dir.path().to_str());
    build_manager(config.clone()).await.shutdown().await;

    let changed = rusqlite::Connection::open(shard_database(&temp_dir, 0))
        .unwrap()
        .execute("UPDATE schema_meta SET schema_version = schema_version + 1", [])
        .unwrap();
    assert_eq!(changed, 1);

    let error = StreamManager::new(Arc::new(config)).await.err().unwrap();
    assert!(error.message.contains("schema version"), "{error}");
}

#[tokio::test]
async fn stream_failed_publish_commit_exposes_nothing() {
    let temp_dir = tempfile::tempdir().unwrap();
    let manager = build_manager(get_test_config(temp_dir.path().to_str())).await;
    let name = "failed-publish";
    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("first"))
        .await
        .unwrap();

    let db = database(&temp_dir, name);
    db.execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON blocks BEGIN SELECT RAISE(ABORT, 'injected'); END",
    )
    .unwrap();
    let error = manager
        .publish(name, Bytes::new(), Bytes::from("lost"))
        .await
        .unwrap_err();
    assert_eq!(error.kind, BrokerErrorKind::Storage);
    assert_eq!(manager.read(name, 1, 10).await.unwrap().len(), 1);

    db.execute_batch("DROP TRIGGER fail").unwrap();
    let seq = manager
        .publish(name, Bytes::new(), Bytes::from("second"))
        .await
        .unwrap();
    assert_eq!(seq, 2);
    let stored = manager.read(name, 1, 10).await.unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[1].payload, Bytes::from("second"));
}

#[tokio::test]
async fn stream_failed_ack_commit_redelivers() {
    let temp_dir = tempfile::tempdir().unwrap();
    let manager = build_manager(get_test_config(temp_dir.path().to_str())).await;
    let (name, group) = ("failed-ack", "g");
    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    for payload in ["a1", "a2"] {
        manager
            .publish(name, Bytes::from("A"), Bytes::from(payload))
            .await
            .unwrap();
    }
    let consumer = join_session(&manager, group, name, "client").await;
    let first = fetch_deliveries(&manager, group, name, &consumer, 1, 0).await;

    let db = database(&temp_dir, name);
    db.execute_batch(
        "CREATE TRIGGER fail BEFORE UPDATE ON groups BEGIN SELECT RAISE(ABORT, 'injected'); END",
    )
    .unwrap();
    let update = BatchUpdate {
        receipt: first[0].receipt,
        completed: 1,
        disposition: BatchDisposition::Checkpoint,
    };
    let error = manager
        .update_batch(name, group, &consumer.identity(), update)
        .await
        .unwrap_err();
    assert_eq!(error.kind, BrokerErrorKind::Storage);
    db.execute_batch("DROP TRIGGER fail").unwrap();

    let stale = manager
        .fetch(name, group, &consumer.identity(), test_limits(10), 0)
        .await
        .unwrap_err();
    assert_eq!(stale.kind, BrokerErrorKind::Fenced);
    let consumer = join_session(&manager, group, name, "client").await;
    assert_eq!(consumer.ack_floor, 0);
    for seq in 1..=2 {
        let next = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].message.seq, seq);
        ack_delivery(&manager, group, name, &consumer, &next[0]).await;
    }
}

#[tokio::test]
async fn stream_restart_does_not_consume_attempts() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(temp_dir.path().to_str());
    config.max_deliveries = 1;
    let (name, group) = ("restart-attempts", "g");

    let manager = build_manager(config.clone()).await;
    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish(name, Bytes::from("A"), Bytes::from("a1"))
        .await
        .unwrap();
    let consumer = join_session(&manager, group, name, "client").await;
    assert_eq!(fetch_messages(&manager, group, name, &consumer, 1, 0).await.len(), 1);
    manager.shutdown().await;
    drop(manager);

    let manager = build_manager(config).await;
    let consumer = join_session(&manager, group, name, "client").await;
    let again = fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(again.len(), 1, "the broker stopped, the consumer never failed");
    assert!(manager.peek_dls(name, group, 10, 0).await.unwrap().is_empty());
}

#[tokio::test]
async fn stream_failed_attempts_survive_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(temp_dir.path().to_str());
    config.max_deliveries = 2;
    let (name, group) = ("failed-attempts", "g");

    let manager = build_manager(config.clone()).await;
    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish(name, Bytes::from("A"), Bytes::from("a1"))
        .await
        .unwrap();
    let consumer = join_session(&manager, group, name, "client").await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    manager.disconnect("client").await;
    manager.shutdown().await;
    drop(manager);

    let manager = build_manager(config).await;
    let consumer = join_session(&manager, group, name, "client").await;
    assert_eq!(fetch_messages(&manager, group, name, &consumer, 1, 0).await.len(), 1);
    manager.disconnect("client").await;
    let parked = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].attempts, 2);
}

/// Two groups at different positions share a cache far smaller than the log.
#[tokio::test]
async fn stream_lagging_group_reads_beyond_cache() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(temp_dir.path().to_str());
    config.block_cache_bytes = 64 * 1024;
    let manager = build_manager(config).await;
    let name = "beyond-cache";
    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    for batch in 0..40u64 {
        let items = (0..50)
            .map(|i| item(Bytes::from(format!("k{}", i % 7)), Bytes::from(vec![batch as u8; 512])))
            .collect();
        manager.publish_batch(name, items).await.unwrap();
    }

    for group in ["one", "two"] {
        let consumer = join_session(&manager, group, name, group).await;
        let mut last_by_key = std::collections::HashMap::new();
        let mut received = 0;
        while received < 2000 {
            let limits = FetchLimits { max_key_messages: 32, ..test_limits(100) };
            let page = manager
                .fetch(name, group, &consumer.identity(), limits, 0)
                .await
                .unwrap();
            assert!(!page.batches.is_empty(), "stalled at {received}");
            let mut updates = Vec::new();
            for batch in page.batches {
                for message in &batch.messages {
                    let previous = last_by_key.insert(message.key.clone(), message.seq);
                    assert!(previous < Some(message.seq), "per-key order regressed");
                    assert_eq!(message.payload[0] as u64, (message.seq - 1) / 50);
                }
                received += batch.messages.len();
                updates.push(BatchUpdate {
                    receipt: batch.receipt,
                    completed: batch.messages.len() as u32,
                    disposition: BatchDisposition::Checkpoint,
                });
            }
            manager
                .update_batches(name, group, &consumer.identity(), updates)
                .await
                .unwrap();
        }
        assert_eq!(received, 2000);
    }
}

#[tokio::test]
async fn stream_database_without_shards_is_refused() {
    let temp_dir = tempfile::tempdir().unwrap();
    std::fs::write(temp_dir.path().join("streams.sqlite3"), b"").unwrap();

    let config = Arc::new(get_test_config(temp_dir.path().to_str()));
    let error = StreamManager::new(config).await.err().expect("startup refused");
    assert!(error.message.contains("streams.sqlite3"), "{error}");
}

#[tokio::test]
async fn stream_shards_keep_streams_apart() {
    async fn assert_own_events(manager: &StreamManager, streams: &[String]) {
        for name in streams {
            let events = manager.read(name, 1, 10).await.unwrap();
            let payloads: Vec<Bytes> = events.into_iter().map(|event| event.payload).collect();
            assert_eq!(payloads, [Bytes::from(name.clone())]);
        }
    }
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(temp_dir.path().to_str());
    let streams = one_stream_per_shard();

    let manager = build_manager(config.clone()).await;
    for name in &streams {
        manager.create_stream(name.clone(), StreamCreateOptions::default()).await.unwrap();
        manager.publish(name, Bytes::new(), Bytes::from(name.clone())).await.unwrap();
    }
    assert_own_events(&manager, &streams).await;
    manager.shutdown().await;

    assert_own_events(&*build_manager(config).await, &streams).await;
}
