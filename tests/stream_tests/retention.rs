use super::*;

#[tokio::test]
async fn stream_log_retention() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();
    config.retention_check_interval_ms = 100;
    config.default_retention_bytes = 250;

    let manager = build_manager(config).await;
    let name = "stream_retention";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    for i in 1..=7 {
        manager
            .publish(
                name,
                Bytes::new(),
                Bytes::from(format!(
                    "msg{}-50bytes-payload-0000000000000000000000000000",
                    i
                )),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    tokio::time::sleep(Duration::from_millis(500)).await;

    let retained = manager.read(name, 1, 20).await.unwrap();
    assert!(!retained.is_empty());
    assert!(retained[0].seq > 1);

    let consumer = join_session(&manager, "g-retained", name, "client-retained").await;
    let fetched = fetch_messages(&manager, "g-retained", name, &consumer, 10, 0).await;
    assert_eq!(
        fetched.first().map(|msg| msg.seq),
        retained.first().map(|msg| msg.seq)
    );
}

#[tokio::test]
async fn stream_clamp_head_with_high_pending() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 5000;
    let manager = build_manager(config).await;
    let name = "stress-clamp-head";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=3000)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    manager.publish_batch(name, batch).await.unwrap();

    let consumer = join_session(&manager, "grp1", name, "conn1").await;
    let msgs = fetch_deliveries(&manager, "grp1", name, &consumer, 3000, 100).await;
    assert_eq!(msgs.len(), 3000);

    for d in msgs.iter().take(1000) {
        ack_delivery(&manager, "grp1", name, &consumer, d).await;
    }

    let read_msgs = manager.read(name, 1, 100).await.unwrap();
    assert!(!read_msgs.is_empty());
}

/// Retention options set via StreamCreateOptions must override
/// system defaults.
#[tokio::test]
async fn stream_retention_override_via_create_options_enforces_max_bytes() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = get_test_config(Some(&path_str));
    config.retention_check_interval_ms = 100;
    config.default_retention_bytes = 10_000_000;

    let manager = build_manager(config).await;
    let name = "retention-override";

    let options = StreamCreateOptions {
        retention: Some(RetentionOptions {
            max_age_ms: None,
            max_bytes: Some(250),
        }),
    };
    manager
        .create_stream(name.to_string(), options)
        .await
        .unwrap();

    for i in 1..=7 {
        manager
            .publish(
                name,
                Bytes::new(),
                Bytes::from(format!(
                    "msg{}-50bytes-payload-0000000000000000000000000000",
                    i
                )),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    tokio::time::sleep(Duration::from_millis(500)).await;

    let retained = manager.read(name, 1, 20).await.unwrap();
    assert!(!retained.is_empty(), "Should have retained messages");
    assert!(
        retained[0].seq > 1,
        "First message should be deleted by retention"
    );
}

async fn wait_until_first_retained(manager: &StreamManager, name: &str, seq: u64) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while manager.read(name, 1, 1).await.unwrap()[0].seq < seq {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("retention did not run");
}

fn keep_last_events(count: u64, payload: usize) -> StreamCreateOptions {
    StreamCreateOptions {
        retention: Some(RetentionOptions {
            max_age_ms: None,
            max_bytes: Some(count * (26 + 1 + payload as u64)),
        }),
    }
}

#[tokio::test]
async fn stream_retention_skips_expired_blocked_events() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(temp_dir.path().to_str());
    config.retention_check_interval_ms = 100;
    let (name, group) = ("retention-blocked", "g");

    let manager = build_manager(config.clone()).await;
    manager
        .create_stream(name.to_string(), keep_last_events(5, 100))
        .await
        .unwrap();
    let event = |key: &str| item(Bytes::from(key.to_string()), Bytes::from(vec![0; 100]));
    // A is blocked on seq 1; B is confirmed around it.
    manager
        .publish_batch(name, vec![event("A"), event("B"), event("A"), event("B")])
        .await
        .unwrap();
    let consumer = join_session(&manager, group, name, "client").await;
    let page = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(page.len(), 2);
    ack_delivery(&manager, group, name, &consumer, &page[1]).await;

    // Seven events, five retained: seq 1 and 2 expire, A3 must survive.
    manager
        .publish_batch(name, vec![event("A"), event("B"), event("A")])
        .await
        .unwrap();
    wait_until_first_retained(&manager, name, 3).await;
    manager.shutdown().await;
    drop(manager);

    let manager = build_manager(config).await;
    let consumer = join_session(&manager, group, name, "client").await;
    let mut received = Vec::new();
    loop {
        let page = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
        if page.is_empty() {
            break;
        }
        for delivery in &page {
            received.push(delivery.message.seq);
            ack_delivery(&manager, group, name, &consumer, delivery).await;
        }
    }
    let of = |seqs: &[u64]| -> Vec<u64> {
        received.iter().copied().filter(|seq| seqs.contains(seq)).collect()
    };
    assert_eq!(of(&[1, 3, 5, 7]), vec![3, 5, 7]);
    assert_eq!(of(&[2, 4, 6]), vec![4, 6]);
}

#[tokio::test]
async fn stream_retention_expires_parked_events() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(temp_dir.path().to_str());
    config.retention_check_interval_ms = 100;
    config.max_deliveries = 1;
    let manager = build_manager(config).await;
    let (name, group) = ("retention-parked", "g");
    manager
        .create_stream(name.to_string(), keep_last_events(3, 100))
        .await
        .unwrap();
    let event = |key: &str| item(Bytes::from(key.to_string()), Bytes::from(vec![0; 100]));
    manager
        .publish_batch(name, vec![event("A"), event("A")])
        .await
        .unwrap();
    join_session(&manager, group, name, "poisoned").await;
    let consumer = join_session(&manager, group, name, "poisoned").await;
    fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    manager.disconnect("poisoned").await;
    assert_eq!(manager.peek_dls(name, group, 10, 0).await.unwrap().len(), 2);

    manager
        .publish_batch(name, vec![event("B"), event("B"), event("B")])
        .await
        .unwrap();
    wait_until_first_retained(&manager, name, 3).await;
    assert!(manager.peek_dls(name, group, 10, 0).await.unwrap().is_empty());

    let seq = manager
        .publish(name, Bytes::from("A"), Bytes::from(vec![0; 100]))
        .await
        .unwrap();
    let consumer = join_session(&manager, group, name, "healthy").await;
    let delivered = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert!(delivered.iter().any(|message| message.seq == seq), "A must flow again");
}

#[tokio::test]
async fn stream_partial_block_retention_survives_restart() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(temp_dir.path().to_str());
    config.retention_check_interval_ms = 100;
    let name = "retention-partial";
    let events = |count: usize| vec![item(Bytes::from("A"), Bytes::from(vec![0; 100])); count];

    let manager = build_manager(config.clone()).await;
    manager
        .create_stream(name.to_string(), keep_last_events(4, 100))
        .await
        .unwrap();
    manager.publish_batch(name, events(10)).await.unwrap();
    wait_until_first_retained(&manager, name, 7).await;
    manager.shutdown().await;
    drop(manager);

    let manager = build_manager(config).await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(manager.read(name, 1, 1).await.unwrap()[0].seq, 7);
    manager.publish_batch(name, events(1)).await.unwrap();
    wait_until_first_retained(&manager, name, 8).await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let retained = manager.read(name, 1, 100).await.unwrap();
    let seqs: Vec<u64> = retained.iter().map(|message| message.seq).collect();
    assert_eq!(seqs, vec![8, 9, 10, 11]);
}

async fn wait_until_rows(dir: &tempfile::TempDir, table: &str, expected: i64) {
    let count = || -> i64 {
        let rows_in = |shard| -> i64 {
            rusqlite::Connection::open(shard_database(dir, shard))
                .unwrap()
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row.get(0))
                .unwrap()
        };
        (0..SHARDS).map(rows_in).sum()
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while count() != expected {
        assert!(Instant::now() < deadline, "{table} still has {} rows", count());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn stream_expired_blocks_are_reclaimed() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(temp_dir.path().to_str());
    config.retention_check_interval_ms = 100;
    let manager = build_manager(config.clone()).await;
    for name in ["kept", "deleted", "crashed"] {
        manager
            .create_stream(name.to_string(), keep_last_events(3, 100))
            .await
            .unwrap();
        for _ in 0..10 {
            manager
                .publish(name, Bytes::from("A"), Bytes::from(vec![0; 100]))
                .await
                .unwrap();
        }
    }
    wait_until_rows(&temp_dir, "blocks", 9).await;
    manager.delete_stream("deleted".to_string()).await.unwrap();
    wait_until_rows(&temp_dir, "blocks", 6).await;
    wait_until_rows(&temp_dir, "streams", 2).await;
    manager.shutdown().await;
    drop(manager);

    // As left by a crash right after a delete committed.
    database(&temp_dir, "crashed")
        .execute("UPDATE streams SET name = NULL WHERE name = 'crashed'", [])
        .unwrap();
    let manager = build_manager(config).await;
    assert!(!manager.exists("crashed").await.unwrap());
    wait_until_rows(&temp_dir, "blocks", 3).await;
    wait_until_rows(&temp_dir, "streams", 1).await;
    assert_eq!(manager.read("kept", 1, 10).await.unwrap().len(), 3);
}
