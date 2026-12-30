use super::*;

#[tokio::test]
async fn stream_ordering() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "ordering-stream";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    for i in 1..=3 {
        let payload = Bytes::from(format!("msg-{}", i));
        manager.publish(name, Bytes::new(), payload).await.unwrap();
    }

    let msgs = manager.read(name, 1, 10).await.unwrap();
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[0].payload, Bytes::from("msg-1"));
    assert_eq!(msgs[1].payload, Bytes::from("msg-2"));
    assert_eq!(msgs[2].payload, Bytes::from("msg-3"));
    assert_eq!(msgs[0].seq, 1);
    assert_eq!(msgs[1].seq, 2);
    assert_eq!(msgs[2].seq, 3);
}

#[tokio::test]
async fn stream_per_key_ordering_same_key_serial() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "per-key-serial";
    let group = "g-pk-serial";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let key = Bytes::from("order-A");
    for i in 1..=3 {
        manager
            .publish(name, key.clone(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let consumer = join_session(&manager, group, name, "client-A").await;

    let batch1 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch1.len(), 1);
    assert_eq!(batch1[0].message.seq, 1);

    let batch2 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch2.len(), 0, "Same-key messages must wait for ack");

    ack_delivery(&manager, group, name, &consumer, &batch1[0]).await;
    let batch3 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch3.len(), 1);
    assert_eq!(batch3[0].seq, 2);
}

#[tokio::test]
async fn stream_per_key_ordering_different_keys_parallel() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "per-key-parallel";
    let group = "g-pk-parallel";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let key_a = Bytes::from("key-A");
    let key_b = Bytes::from("key-B");
    manager
        .publish(name, key_a.clone(), Bytes::from("msg-1"))
        .await
        .unwrap();
    manager
        .publish(name, key_b.clone(), Bytes::from("msg-2"))
        .await
        .unwrap();
    manager
        .publish(name, key_a.clone(), Bytes::from("msg-3"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;

    let batch = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch.len(),
        2,
        "Different keys should be delivered in parallel"
    );
    assert_eq!(batch[0].seq, 1);
    assert_eq!(batch[1].seq, 2);

    let batch2 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch2.len(), 0, "Same-key msg-3 must wait for msg-1 ack");
}

#[tokio::test]
async fn stream_interleaved_key_confirmations() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 30_000;
    let manager = build_manager(config).await;
    let name = "interleaved-keys";
    let group = "g-interleaved-keys";
    let key_count = 8;

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    let items = || (0..key_count).map(|key| item(Bytes::from(format!("key-{key}")), Bytes::new()));
    manager
        .publish_batch(name, items().chain(items()).collect())
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;
    let mut first = fetch_deliveries(&manager, group, name, &consumer, 16, 0).await;
    first.sort_unstable_by_key(|delivery| delivery.message.seq);
    assert_eq!(
        first
            .iter()
            .map(|delivery| delivery.message.seq)
            .collect::<Vec<_>>(),
        (1..=key_count).collect::<Vec<_>>()
    );
    for delivery in &first[1..] {
        ack_delivery(&manager, group, name, &consumer, delivery).await;
    }

    for round in 1..=2 {
        if round == 2 {
            manager
                .publish_batch(name, items().collect())
                .await
                .unwrap();
        }
        let batch = fetch_deliveries(&manager, group, name, &consumer, 16, 0).await;
        let mut seqs: Vec<_> = batch.iter().map(|delivery| delivery.message.seq).collect();
        seqs.sort_unstable();
        assert_eq!(
            seqs,
            (round * key_count + 2..=(round + 1) * key_count).collect::<Vec<_>>()
        );
        for delivery in &batch {
            ack_delivery(&manager, group, name, &consumer, delivery).await;
        }
    }
    assert!(
        fetch_messages(&manager, group, name, &consumer, 16, 0)
            .await
            .is_empty()
    );

    ack_delivery(&manager, group, name, &consumer, &first[0]).await;
    for seq in [key_count + 1, 2 * key_count + 1] {
        let batch = fetch_deliveries(&manager, group, name, &consumer, 16, 0).await;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message.seq, seq);
        ack_delivery(&manager, group, name, &consumer, &batch[0]).await;
    }
    assert!(
        fetch_messages(&manager, group, name, &consumer, 16, 0)
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn stream_per_key_ordering_ack_unblocks_blocked() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "per-key-unblock";
    let group = "g-pk-unblock";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let key = Bytes::from("key-X");
    for i in 1..=3 {
        manager
            .publish(name, key.clone(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let consumer = join_session(&manager, group, name, "client-A").await;

    let batch1 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch1.len(), 1);
    assert_eq!(batch1[0].message.seq, 1);

    let batch2 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch2.len(), 0);

    ack_delivery(&manager, group, name, &consumer, &batch1[0]).await;
    let batch3 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch3.len(), 1);
    assert_eq!(batch3[0].message.seq, 2);

    ack_delivery(&manager, group, name, &consumer, &batch3[0]).await;
    let batch4 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch4.len(), 1);
    assert_eq!(batch4[0].seq, 3);
}

#[tokio::test]
async fn stream_per_key_ordering_no_key_unaffected() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "per-key-none";
    let group = "g-pk-none";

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

    let consumer = join_session(&manager, group, name, "client-A").await;
    let batch = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch.len(),
        5,
        "No-key messages should all be delivered without ordering constraints"
    );
}

#[tokio::test]
async fn stream_per_key_ordering_park_all_same_key() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "per-key-park";
    let group = "g-pk-park";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let key = Bytes::from("poison-key");
    for i in 1..=3 {
        manager
            .publish(name, key.clone(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let consumer = join_session(&manager, group, name, "client-A").await;

    let batch1 = fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(batch1.len(), 1);
    assert_eq!(batch1[0].seq, 1);

    tokio::time::sleep(Duration::from_millis(120)).await;
    let batch2 = fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(batch2.len(), 1);
    assert_eq!(batch2[0].seq, 1);

    tokio::time::sleep(Duration::from_millis(300)).await;
    let batch3 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch3.len(),
        0,
        "All same-key messages should be parked when one is parked"
    );

    let dls_entries = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(
        dls_entries.len(),
        3,
        "all 3 same-key messages should be in DLS"
    );
}

#[tokio::test]
async fn stream_per_key_ordering_timeout_does_not_break_ordering() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 10;
    let manager = build_manager(config).await;
    let name = "per-key-timeout-order";
    let group = "g-pk-timeout-order";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let key = Bytes::from("key-K");
    manager
        .publish(name, key.clone(), Bytes::from("msg-1"))
        .await
        .unwrap();
    manager
        .publish(name, key.clone(), Bytes::from("msg-2"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;

    // Fetch msg-1 only (limit=1). msg-2 stays fresh, not yet delivered.
    let batch1 = fetch_deliveries(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(batch1.len(), 1);
    assert_eq!(batch1[0].message.seq, 1);

    // Wait for msg-1 to timeout (ack_wait=50ms). It goes back to
    // redeliver; the lane stays leased-locked so msg-2 must NOT come.
    tokio::time::sleep(Duration::from_millis(120)).await;

    let batch2 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch2.len(),
        1,
        "only msg-1 should be available (key K still locked)"
    );
    assert_eq!(
        batch2[0].message.seq, 1,
        "msg-1 must be redelivered before msg-2"
    );

    // The redelivery carries a fresh receipt — ack that one.
    ack_delivery(&manager, group, name, &consumer, &batch2[0]).await;

    let batch3 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch3.len(), 1);
    assert_eq!(batch3[0].seq, 2, "msg-2 delivered after msg-1 acked");
}

#[tokio::test]
async fn stream_per_key_ordering_mixed_key_and_no_key() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "per-key-mixed";
    let group = "g-pk-mixed";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let key_a = Bytes::from("key-A");
    manager
        .publish(name, key_a.clone(), Bytes::from("msg-1"))
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("msg-2"))
        .await
        .unwrap();
    manager
        .publish(name, key_a.clone(), Bytes::from("msg-3"))
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("msg-4"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;

    let batch = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch.len(), 3, "Should get 1 key-A + 2 no-key messages");
    let seqs: Vec<u64> = batch.iter().map(|m| m.seq).collect();
    assert!(seqs.contains(&1));
    assert!(seqs.contains(&2));
    assert!(seqs.contains(&4));
    assert!(!seqs.contains(&3), "msg-3 (same key-A) must be blocked");
}

#[tokio::test]
async fn stream_keyless_flows_when_key_slots_are_full() {
    let temp_dir = tempfile::tempdir().unwrap();
    let manager = build_manager(get_test_config(temp_dir.path().to_str())).await;
    let (name, group) = ("key-slots-full", "g");
    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    let keys = ["A", "B", "C", "", ""];
    let items = keys.map(|key| item(Bytes::from(key), Bytes::new())).to_vec();
    manager.publish_batch(name, items).await.unwrap();

    let consumer = join_session(&manager, group, name, "client").await;
    let limits = FetchLimits { max_key_batches: 1, ..test_limits(10) };
    let page = manager
        .fetch(name, group, &consumer.identity(), limits, 0)
        .await
        .unwrap();
    let mut seqs: Vec<u64> = page.batches.iter().map(|batch| batch.messages[0].seq).collect();
    seqs.sort_unstable();
    assert_eq!(seqs, vec![1, 4, 5]);
}

#[tokio::test]
async fn stream_per_key_ordering_stress() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 5000;
    let manager = build_manager(config).await;
    let name = "stress-per-key";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=100)
        .map(|i| {
            let key = Bytes::from(format!("key-{}", i % 10));
            item(key, Bytes::from(format!("msg-{}", i)))
        })
        .collect();
    manager.publish_batch(name, batch).await.unwrap();

    let consumer = join_session(&manager, "grp1", name, "conn1").await;

    let msgs = fetch_deliveries(&manager, "grp1", name, &consumer, 100, 100).await;
    assert_eq!(msgs.len(), 10);

    let keys: std::collections::HashSet<&Bytes> = msgs.iter().map(|d| &d.message.key).collect();
    assert_eq!(keys.len(), 10);

    for d in &msgs {
        ack_delivery(&manager, "grp1", name, &consumer, d).await;
    }

    let msgs2 = fetch_deliveries(&manager, "grp1", name, &consumer, 100, 100).await;
    assert_eq!(msgs2.len(), 10);

    for d in &msgs2 {
        ack_delivery(&manager, "grp1", name, &consumer, d).await;
    }

    for _round in 0..8 {
        let msgs_n = fetch_deliveries(&manager, "grp1", name, &consumer, 100, 100).await;
        assert_eq!(msgs_n.len(), 10, "Each round should deliver 10 messages");
        for d in &msgs_n {
            ack_delivery(&manager, "grp1", name, &consumer, d).await;
        }
    }

    let final_msgs = fetch_messages(&manager, "grp1", name, &consumer, 10, 50).await;
    assert!(final_msgs.is_empty());
}

/// Per-key ordering from the consumer's perspective: same-key
/// messages are delivered one at a time in publication order while
/// keyless messages flow in parallel.
#[tokio::test]
async fn stream_per_key_ordering_consumer_receives_same_key_in_publication_order() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "per-key-e2e";
    let group = "g-per-key-e2e";
    let key_a = Bytes::from("user-A");
    let key_b = Bytes::from("user-B");

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    manager
        .publish(name, key_a.clone(), Bytes::from("A1"))
        .await
        .unwrap();
    manager
        .publish(name, key_b.clone(), Bytes::from("B1"))
        .await
        .unwrap();
    manager
        .publish(name, key_a.clone(), Bytes::from("A2"))
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("no-key-1"))
        .await
        .unwrap();
    manager
        .publish(name, key_b.clone(), Bytes::from("B2"))
        .await
        .unwrap();
    manager
        .publish(name, key_a.clone(), Bytes::from("A3"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;

    let batch1 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch1.len(), 3, "Should get 1 per key + 1 keyless");

    let payloads1: Vec<&str> = batch1
        .iter()
        .map(|d| std::str::from_utf8(&d.message.payload).unwrap())
        .collect();
    assert!(payloads1.contains(&"A1"), "A1 should be delivered");
    assert!(payloads1.contains(&"B1"), "B1 should be delivered");
    assert!(
        payloads1.contains(&"no-key-1"),
        "Keyless message should be delivered"
    );

    let a1 = batch1.iter().find(|d| d.message.payload == "A1").unwrap();
    ack_delivery(&manager, group, name, &consumer, a1).await;

    let batch2 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch2.len(), 1, "Only A2 should be unblocked after A1 ack");
    assert_eq!(
        batch2[0].message.payload,
        Bytes::from("A2"),
        "A2 must be delivered after A1 is acked"
    );

    ack_delivery(&manager, group, name, &consumer, &batch2[0]).await;

    let batch3 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch3.len(), 1, "Only A3 should be unblocked after A2 ack");
    assert_eq!(
        batch3[0].message.payload,
        Bytes::from("A3"),
        "A3 must be delivered after A2 is acked"
    );

    let b1 = batch1.iter().find(|d| d.message.payload == "B1").unwrap();
    ack_delivery(&manager, group, name, &consumer, b1).await;

    let batch4 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch4.len(), 1, "Only B2 should be unblocked after B1 ack");
    assert_eq!(
        batch4[0].payload,
        Bytes::from("B2"),
        "B2 must be delivered after B1 is acked"
    );
}

#[tokio::test]
async fn stream_blocked_prefix_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = get_test_config(dir.path().to_str());
    let m = build_manager(cfg.clone()).await;
    let name = "blocked-restart";
    m.create_stream(name.into(), StreamCreateOptions::default())
        .await
        .unwrap();
    let slow = join_session(&m, "g", name, "slow").await;
    let fast = join_session(&m, "g", name, "fast").await;
    let _lag = join_session(&m, "lag", name, "lag").await;
    m.publish(name, Bytes::from_static(b"A"), Bytes::from_static(b"first"))
        .await
        .unwrap();
    let first = fetch_deliveries(&m, "g", name, &slow, 1, 0).await;
    assert_eq!(first[0].message.seq, 1);
    for _ in 0..12 {
        m.publish_batch(
            name,
            vec![
                PubItem {
                    key: Bytes::from_static(b"A"),
                    payload: Bytes::from_static(b"later"),
                };
                100
            ],
        )
        .await
        .unwrap();
    }
    m.publish(
        name,
        Bytes::from_static(b"B"),
        Bytes::from_static(b"independent"),
    )
    .await
    .unwrap();
    m.publish(name, Bytes::from_static(b"A"), Bytes::from_static(b"last"))
        .await
        .unwrap();
    // The scan must cross more blocked A events than one slice examines.
    let page = m
        .fetch(name, "g", &fast.identity(), test_limits(1), 0)
        .await
        .unwrap();
    assert_eq!(page.batches.len(), 1);
    let b = &page.batches[0];
    assert_eq!(b.messages.len(), 1);
    assert_eq!(b.messages[0].seq, 1202);
    m.update_batch(
        name,
        "g",
        &fast.identity(),
        BatchUpdate {
            receipt: b.receipt,
            completed: 1,
            disposition: BatchDisposition::Checkpoint,
        },
    )
    .await
    .unwrap();
    m.shutdown().await;
    drop(m);
    let m = build_manager(cfg).await;
    for (group, end) in [("g", 1202u64), ("lag", 1203)] {
        let member = join_session(&m, group, name, group).await;
        assert_eq!(member.ack_floor, 0);
        let mut seqs = Vec::new();
        let mut last_a = 0;
        while seqs.len() < end as usize {
            let page = m
                .fetch(
                    name,
                    group,
                    &member.identity(),
                    FetchLimits {
                        max_key_messages: 32,
                        ..test_limits(128)
                    },
                    0,
                )
                .await
                .unwrap();
            assert!(!page.batches.is_empty());
            for batch in page.batches {
                for msg in &batch.messages {
                    if msg.key.as_ref() == b"A" {
                        assert!(msg.seq > last_a);
                        last_a = msg.seq;
                    }
                    seqs.push(msg.seq);
                }
                m.update_batch(
                    name,
                    group,
                    &member.identity(),
                    BatchUpdate {
                        receipt: batch.receipt,
                        completed: batch.messages.len() as u32,
                        disposition: BatchDisposition::Checkpoint,
                    },
                )
                .await
                .unwrap();
            }
        }
        seqs.sort_unstable();
        let expected: Vec<u64> = (1..=1203)
            .filter(|s| group == "lag" || *s != 1202)
            .collect();
        assert_eq!(seqs, expected);
        assert!(fetch_messages(&m, group, name, &member, 1, 0)
            .await
            .is_empty());
        assert_eq!(join_session(&m, group, name, "check").await.ack_floor, 1203);
    }
    m.shutdown().await;
}

async fn publish_sparse_backlog(m: &StreamManager, name: &str) {
    m.publish(name, Bytes::from_static(b"A"), Bytes::from_static(b"A1"))
        .await
        .unwrap();
    for chunk in (0..3000).collect::<Vec<i32>>().chunks(100) {
        m.publish_batch(
            name,
            chunk
                .iter()
                .map(|i| item(Bytes::from(format!("k{i}")), Bytes::from_static(b"x")))
                .collect(),
        )
        .await
        .unwrap();
    }
    m.publish(name, Bytes::from_static(b"A"), Bytes::from_static(b"A2"))
        .await
        .unwrap();
    m.publish(name, Bytes::from_static(b"A"), Bytes::from_static(b"A3"))
        .await
        .unwrap();
}

async fn confirm_sparse_a_batch(m: &StreamManager, group: &str, name: &str, member: &Session) {
    let page = m
        .fetch(
            name,
            group,
            &member.identity(),
            FetchLimits {
                max_messages: 3,
                max_key_messages: 3,
                max_key_batches: 1,
                max_bytes: 10 * 1024 * 1024,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(page.batches.len(), 1);
    let batch = &page.batches[0];
    let seqs: Vec<u64> = batch.messages.iter().map(|msg| msg.seq).collect();
    assert_eq!(seqs, vec![1, 3002, 3003]);
    m.update_batch(
        name,
        group,
        &member.identity(),
        BatchUpdate {
            receipt: batch.receipt,
            completed: batch.messages.len() as u32,
            disposition: BatchDisposition::Checkpoint,
        },
    )
    .await
    .unwrap();
}

async fn drain_sparse_tail(m: &StreamManager, group: &str, name: &str, member: &Session) -> Vec<u64> {
    let mut seqs = Vec::new();
    while seqs.len() < 3000 {
        let page = m
            .fetch(
                name,
                group,
                &member.identity(),
                FetchLimits {
                    max_messages: 100,
                    max_key_messages: 32,
                    max_key_batches: 16,
                    max_bytes: 10 * 1024 * 1024,
                },
                0,
            )
            .await
            .unwrap();
        assert!(!page.batches.is_empty(), "fetch stalled at {}", seqs.len());
        for batch in page.batches {
            seqs.extend(batch.messages.iter().map(|msg| msg.seq));
            m.update_batch(
                name,
                group,
                &member.identity(),
                BatchUpdate {
                    receipt: batch.receipt,
                    completed: batch.messages.len() as u32,
                    disposition: BatchDisposition::Checkpoint,
                },
            )
            .await
            .unwrap();
        }
    }
    seqs.sort_unstable();
    seqs
}

#[tokio::test]
async fn stream_sparse_backlog_batches_per_key() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = get_test_config(dir.path().to_str());
    let m = build_manager(cfg).await;
    let name = "sparse-backlog-batch";
    m.create_stream(name.into(), StreamCreateOptions::default())
        .await
        .unwrap();
    publish_sparse_backlog(&m, name).await;
    let member = join_session(&m, "g", name, "one").await;

    confirm_sparse_a_batch(&m, "g", name, &member).await;
    let seqs = drain_sparse_tail(&m, "g", name, &member).await;
    assert_eq!(seqs, (2..=3001).collect::<Vec<u64>>());
    assert_eq!(join_session(&m, "g", name, "check").await.ack_floor, 3003);
    m.shutdown().await;
}

#[tokio::test]
async fn stream_sparse_backlog_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = get_test_config(dir.path().to_str());
    let m = build_manager(cfg.clone()).await;
    let name = "sparse-backlog-restart";
    m.create_stream(name.into(), StreamCreateOptions::default())
        .await
        .unwrap();
    publish_sparse_backlog(&m, name).await;
    let member = join_session(&m, "g", name, "one").await;
    confirm_sparse_a_batch(&m, "g", name, &member).await;

    m.shutdown().await;
    drop(m);
    let m = build_manager(cfg).await;
    let member = join_session(&m, "g", name, "after").await;
    let seqs = drain_sparse_tail(&m, "g", name, &member).await;
    assert_eq!(seqs, (2..=3001).collect::<Vec<u64>>());
    assert!(fetch_messages(&m, "g", name, &member, 1, 0).await.is_empty());
    m.shutdown().await;
}

#[tokio::test]
async fn stream_pages_favor_key_backlog() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = get_test_config(dir.path().to_str());
    let m = build_manager(cfg).await;
    let name = "pages-favor-backlog";
    m.create_stream(name.into(), StreamCreateOptions::default())
        .await
        .unwrap();

    let mut items = Vec::new();
    for round in 0..8 {
        for key in 0..32 {
            items.push(item(
                Bytes::from(format!("k{key}")),
                Bytes::from(format!("r{round}")),
            ));
        }
    }
    m.publish_batch(name, items).await.unwrap();
    let member = join_session(&m, "g", name, "one").await;
    let limits = FetchLimits {
        max_messages: 32,
        max_key_messages: 32,
        max_key_batches: 32,
        max_bytes: 10 * 1024 * 1024,
    };

    let first = m
        .fetch(name, "g", &member.identity(), limits, 0)
        .await
        .unwrap();
    assert_eq!(first.batches.len(), 4);
    for (batch, key) in first.batches.iter().zip(0..4) {
        assert_eq!(batch.messages.len(), 8);
        assert!(batch
            .messages
            .iter()
            .all(|msg| msg.key.as_ref() == format!("k{key}").as_bytes()));
    }

    let second = m
        .fetch(name, "g", &member.identity(), limits, 0)
        .await
        .unwrap();
    assert_eq!(second.batches.len(), 4);
    for (batch, key) in second.batches.iter().zip(4..8) {
        assert_eq!(batch.messages.len(), 8);
        assert!(batch
            .messages
            .iter()
            .all(|msg| msg.key.as_ref() == format!("k{key}").as_bytes()));
    }

    fn confirm_page(
        page: nexo::brokers::stream::FetchPage,
        seen: &mut std::collections::BTreeSet<u64>,
        last_by_key: &mut std::collections::HashMap<Bytes, u64>,
    ) -> Vec<BatchUpdate> {
        let mut updates = Vec::new();
        for batch in page.batches {
            for msg in &batch.messages {
                assert!(seen.insert(msg.seq), "seq {} redelivered", msg.seq);
                if let Some(last) = last_by_key.insert(msg.key.clone(), msg.seq) {
                    assert!(last < msg.seq, "per-key order regressed");
                }
            }
            updates.push(BatchUpdate {
                receipt: batch.receipt,
                completed: batch.messages.len() as u32,
                disposition: BatchDisposition::Checkpoint,
            });
        }
        updates
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut last_by_key = std::collections::HashMap::new();
    let mut updates = confirm_page(first, &mut seen, &mut last_by_key);
    updates.extend(confirm_page(second, &mut seen, &mut last_by_key));
    m.update_batches(name, "g", &member.identity(), updates)
        .await
        .unwrap();

    while seen.len() < 256 {
        let page = m
            .fetch(name, "g", &member.identity(), limits, 0)
            .await
            .unwrap();
        assert!(!page.batches.is_empty(), "fetch stalled at {}", seen.len());
        let updates = confirm_page(page, &mut seen, &mut last_by_key);
        m.update_batches(name, "g", &member.identity(), updates)
            .await
            .unwrap();
    }
    assert_eq!(seen.into_iter().collect::<Vec<_>>(), (1..=256).collect::<Vec<_>>());
    assert_eq!(join_session(&m, "g", name, "check").await.ack_floor, 256);
    m.shutdown().await;
}
