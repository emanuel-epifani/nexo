use super::*;

// @scenario rust_stream_basic_flow
#[tokio::test]
async fn test_stream_basic_flow() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "test-basic-flow";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    assert!(manager.exists(name).await.unwrap());

    let payload = Bytes::from("hello world");
    let seq = manager
        .publish(name, Bytes::new(), payload.clone())
        .await
        .unwrap();
    assert_eq!(seq, 1);

    let msgs = manager.read(name, 1, 100).await.unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].payload, payload);
    assert_eq!(msgs[0].seq, 1);
}

// @scenario rust_stream_timeout_redelivery_and_max_deliveries_park
#[tokio::test]
async fn test_timeout_redelivery_and_max_deliveries_park() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "timeout-park-flow";
    let group = "g-timeout-park";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    manager
        .publish(name, Bytes::new(), Bytes::from("msg-1"))
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("msg-2"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;

    let first = fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].seq, 1);

    tokio::time::sleep(Duration::from_millis(120)).await;

    let second = fetch_messages(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].seq, 1);

    tokio::time::sleep(Duration::from_millis(120)).await;

    let third = fetch_deliveries(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].message.seq, 2);
    ack_delivery(&manager, group, name, &consumer, &third[0]).await;

    let probe = join_session(&manager, group, name, "client-B").await;
    assert_eq!(
        probe.ack_floor, 2,
        "ack_floor must advance over DLS entries (msg-1 parked, msg-2 acked)"
    );

    // Verify msg-1 is in DLS
    let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(dls.len(), 1);
    assert_eq!(dls[0].seq, 1, "msg-1 should be in DLS");
}

// @scenario rust_stream_ack_floor_advancement
#[tokio::test]
async fn test_ack_floor_advancement() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "ack-floor";
    let group = "g-floor";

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
    let msgs = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(msgs.len(), 5);

    ack_delivery(&manager, group, name, &consumer, &msgs[0]).await;
    ack_delivery(&manager, group, name, &consumer, &msgs[2]).await;

    let probe = join_session(&manager, group, name, "client-B").await;
    assert_eq!(probe.ack_floor, 1);

    ack_delivery(&manager, group, name, &consumer, &msgs[1]).await;
    let probe = join_session(&manager, group, name, "client-C").await;
    assert_eq!(probe.ack_floor, 3);
}

// @scenario rust_stream_max_ack_pending_backpressure
#[tokio::test]
async fn test_max_ack_pending_backpressure() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 3;
    let manager = build_manager(config).await;
    let name = "backpressure-test";
    let group = "g-backpressure";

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

    let batch1 = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch1.len(),
        3,
        "Should only get 3 messages (max_ack_pending=3)"
    );

    let batch2 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch2.len(), 0, "Should be backpressured (no new messages)");

    ack_delivery(&manager, group, name, &consumer, &batch1[0]).await;

    let batch3 = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(batch3.len(), 1, "Should get 1 more after acking 1");
    assert_eq!(batch3[0].seq, 4);
}

// @scenario rust_stream_read_beyond_high_watermark
#[tokio::test]
async fn test_read_beyond_high_watermark() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = Config::global().stream.clone();
    config.persistence_path = temp_dir.path().to_str().unwrap().to_string();

    let manager = build_manager(config).await;
    manager
        .create_stream("test_stream".to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    for i in 0..10 {
        manager
            .publish(
                "test_stream",
                Bytes::new(),
                Bytes::from(format!("msg{}", i)),
            )
            .await
            .unwrap();
    }

    let msgs = manager.read("test_stream", 1000, 10).await.unwrap();
    assert!(
        msgs.is_empty(),
        "Reading beyond high watermark should return empty"
    );

    let msgs = manager.read("test_stream", 1, 100).await.unwrap();
    assert!(!msgs.is_empty(), "Should read messages");
    assert_eq!(msgs[0].seq, 1, "First message should have seq 1");

    for i in 1..msgs.len() {
        assert_eq!(
            msgs[i].seq,
            msgs[i - 1].seq + 1,
            "Messages should be sequential"
        );
    }
}

// @scenario rust_stream_batched_delivery_integrity_across_concurrent_groups
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_batched_delivery_integrity_across_concurrent_groups() {
    const COUNT: usize = 256;
    const KEYS: usize = 16;
    const PRODUCERS: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "batch-delivery-integrity";
    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    let items: Arc<Vec<PubItem>> = Arc::new(
        (0..COUNT)
            .map(|id| {
                let mut payload = vec![b'x'; 128];
                payload[..8].copy_from_slice(&(id as u64).to_be_bytes());
                item(
                    if id % 5 == 0 {
                        Bytes::new()
                    } else {
                        Bytes::copy_from_slice(&((id % KEYS) as u64).to_be_bytes())
                    },
                    Bytes::from(payload),
                )
            })
            .collect(),
    );
    let mut members = Vec::new();
    for g in 0..4 {
        let group = format!("g{g}");
        let session = join_session(&manager, &group, name, &format!("c{g}")).await;
        members.push((group, session.identity()));
    }
    let expected = tokio::time::timeout(Duration::from_secs(10), async {
        let mut readers = tokio::task::JoinSet::new();
        for (g, (group, identity)) in members.iter().enumerate() {
            let manager = Arc::clone(&manager);
            let items = Arc::clone(&items);
            let group = group.clone();
            let identity = identity.clone();
            readers.spawn(async move {
                let limits = FetchLimits {
                    max_messages: 17,
                    max_key_messages: 4,
                    max_key_batches: 3,
                    max_bytes: 1024 * 1024,
                };
                let mut received = vec![0u64; COUNT];
                let mut seen_sequences = vec![false; COUNT];
                let mut last_by_key = std::collections::HashMap::<Bytes, usize>::new();
                let mut completed = 0;
                while completed < COUNT {
                    let page = manager
                        .fetch(name, &group, &identity, limits, 100)
                        .await
                        .unwrap();
                    let n: usize = page.batches.iter().map(|b| b.messages.len()).sum();
                    assert!(n <= limits.max_messages);
                    let mut page_keys = std::collections::HashSet::new();
                    let mut updates = Vec::new();
                    for batch in page.batches {
                        assert!(!batch.messages.is_empty());
                        let key = &batch.messages[0].key;
                        if key.is_empty() {
                            assert_eq!(batch.messages.len(), 1);
                        } else {
                            assert!(batch.messages.len() <= limits.max_key_messages);
                            assert!(page_keys.insert(key.clone()), "two assignments for one key");
                        }
                        for message in &batch.messages {
                            assert_eq!(&message.key, key);
                            assert_eq!(message.payload.len(), 128);
                            let id = u64::from_be_bytes(message.payload[..8].try_into().unwrap());
                            assert!(id < COUNT as u64);
                            let id = id as usize;
                            assert_eq!(message.payload, items[id].payload);
                            assert_eq!(message.key, items[id].key);
                            assert_eq!(received[id], 0, "duplicate event");
                            assert!(message.seq > 0 && message.seq <= COUNT as u64);
                            assert!(
                                !seen_sequences[message.seq as usize - 1],
                                "duplicate sequence"
                            );
                            seen_sequences[message.seq as usize - 1] = true;
                            received[id] = message.seq;
                            if !key.is_empty() {
                                if let Some(previous) = last_by_key.insert(key.clone(), id) {
                                    assert!(id > previous, "same-key publication order changed");
                                }
                            }
                            completed += 1;
                        }
                        let update = BatchUpdate {
                            receipt: batch.receipt,
                            completed: batch.messages.len() as u32,
                            disposition: BatchDisposition::Checkpoint,
                        };
                        if g % 2 == 0 {
                            updates.push(update);
                        } else {
                            manager
                                .update_batch(name, &group, &identity, update)
                                .await
                                .unwrap();
                        }
                    }
                    assert!(page_keys.len() <= limits.max_key_batches);
                    if !updates.is_empty() {
                        assert!(manager
                            .update_batches(name, &group, &identity, updates)
                            .await
                            .unwrap()
                            .is_empty());
                    }
                }
                assert_eq!(completed, COUNT);
                assert!(received.iter().all(|seq| *seq > 0));
                assert!(seen_sequences.into_iter().all(|seen| seen));
                received
            });
        }
        let mut publishers = tokio::task::JoinSet::new();
        for p in 0..PRODUCERS {
            let manager = Arc::clone(&manager);
            let items = Arc::clone(&items);
            publishers.spawn(async move {
                let mut published = Vec::new();
                for id in (p..COUNT).step_by(PRODUCERS) {
                    let event = items[id].clone();
                    let seq = manager
                        .publish(name, event.key, event.payload)
                        .await
                        .unwrap();
                    published.push((id, seq));
                }
                published
            });
        }
        let mut expected = vec![0; COUNT];
        while let Some(result) = publishers.join_next().await {
            for (id, seq) in result.unwrap() {
                assert_eq!(expected[id], 0);
                expected[id] = seq;
            }
        }
        let mut groups = 0;
        while let Some(result) = readers.join_next().await {
            assert_eq!(result.unwrap(), expected, "group lost or changed events");
            groups += 1;
        }
        assert_eq!(groups, 4);
        expected
    })
    .await
    .expect("concurrent functional test did not finish");
    let stored = manager.read(name, 1, COUNT).await.unwrap();
    assert_eq!(stored.len(), COUNT);
    for message in stored {
        let id = u64::from_be_bytes(message.payload[..8].try_into().unwrap()) as usize;
        assert_eq!(message.seq, expected[id]);
        assert_eq!(message.payload, items[id].payload);
        assert_eq!(message.key, items[id].key);
    }
    for (group, identity) in &members {
        let checked = join_session(&manager, group, name, "verifier").await;
        assert_eq!(checked.ack_floor, COUNT as u64);
        assert!(manager
            .peek_dls(name, group, 1, 0)
            .await
            .unwrap()
            .is_empty());
        manager
            .leave_group(name, group, &checked.identity())
            .await
            .unwrap();
        manager.leave_group(name, group, identity).await.unwrap();
    }
    manager.shutdown().await;
}

// @scenario rust_stream_concurrent_reads_different_streams
#[tokio::test]
async fn concurrent_reads_different_streams() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;

    const NUM_STREAMS: usize = 5;
    const MSGS_PER_STREAM: usize = 20;

    for t in 0..NUM_STREAMS {
        let name = format!("stream-{}", t);
        manager
            .create_stream(name.clone(), StreamCreateOptions::default())
            .await
            .unwrap();
        for i in 0..MSGS_PER_STREAM {
            manager
                .publish(&name, Bytes::new(), Bytes::from(format!("t{}-m{}", t, i)))
                .await
                .unwrap();
        }
    }

    let mut handles = Vec::new();
    for t in 0..NUM_STREAMS {
        let m = manager.clone();
        let name = format!("stream-{}", t);
        handles.push(tokio::spawn(async move {
            let msgs = m.read(&name, 1, MSGS_PER_STREAM * 2).await.unwrap();
            assert_eq!(
                msgs.len(),
                MSGS_PER_STREAM,
                "Stream {} should have {} messages",
                t,
                MSGS_PER_STREAM
            );
            for (i, msg) in msgs.iter().enumerate() {
                assert_eq!(msg.seq, (i + 1) as u64);
                assert_eq!(msg.payload, Bytes::from(format!("t{}-m{}", t, i)));
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }
}

// @scenario rust_stream_high_pending_fetch_and_mass_ack
#[tokio::test]
async fn test_high_pending_fetch_and_mass_ack() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 5000;
    let manager = build_manager(config).await;
    let name = "stress-high-pending";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=5000)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    let seqs = manager.publish_batch(name, batch).await.unwrap();
    assert_eq!(seqs.len(), 5000);

    let consumer = join_session(&manager, "grp1", name, "conn1").await;
    let msgs = fetch_deliveries(&manager, "grp1", name, &consumer, 5000, 100).await;
    assert_eq!(msgs.len(), 5000);

    for d in &msgs {
        ack_delivery(&manager, "grp1", name, &consumer, d).await;
    }

    let msgs2 = fetch_messages(&manager, "grp1", name, &consumer, 10, 50).await;
    assert!(msgs2.is_empty());
}

// @scenario rust_stream_high_pending_out_of_order_ack
#[tokio::test]
async fn test_high_pending_out_of_order_ack() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 1000;
    let manager = build_manager(config).await;
    let name = "stress-ooo-ack";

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

    for d in msgs.iter().rev() {
        ack_delivery(&manager, "grp1", name, &consumer, d).await;
    }

    let msgs2 = fetch_messages(&manager, "grp1", name, &consumer, 10, 50).await;
    assert!(msgs2.is_empty());
}

// @scenario rust_stream_mass_redelivery_after_timeout
#[tokio::test]
async fn test_mass_redelivery_after_timeout() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 500;
    config.ack_wait_ms = 100;
    let manager = build_manager(config).await;
    let name = "stress-redelivery";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=200)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    manager.publish_batch(name, batch).await.unwrap();

    let consumer = join_session(&manager, "grp1", name, "conn1").await;
    let msgs = fetch_messages(&manager, "grp1", name, &consumer, 200, 100).await;
    assert_eq!(msgs.len(), 200);

    tokio::time::sleep(Duration::from_millis(150)).await;

    let msgs2 = fetch_messages(&manager, "grp1", name, &consumer, 200, 200).await;
    assert_eq!(msgs2.len(), 200);
    let seqs: Vec<u64> = msgs2.iter().map(|m| m.seq).collect();
    assert_eq!(seqs[0], 1);
    assert_eq!(seqs[199], 200);
}

// @scenario rust_stream_fetch_partial_batch_does_not_block_next_deliver
#[tokio::test]
async fn test_fetch_partial_batch_does_not_block_next_deliver() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "partial-batch";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=10)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    manager.publish_batch(name, batch).await.unwrap();

    let consumer = join_session(&manager, "grp1", name, "conn1").await;

    let msgs = fetch_deliveries(&manager, "grp1", name, &consumer, 20, 50).await;
    assert_eq!(
        msgs.len(),
        10,
        "should get all available messages, not block on missing seqs"
    );

    let seqs: Vec<u64> = msgs.iter().map(|d| d.message.seq).collect();
    assert_eq!(seqs, (1..=10).collect::<Vec<_>>());

    for d in &msgs {
        ack_delivery(&manager, "grp1", name, &consumer, d).await;
    }

    let batch2: Vec<PubItem> = (11..=15)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    manager.publish_batch(name, batch2).await.unwrap();

    let msgs2 = fetch_messages(&manager, "grp1", name, &consumer, 20, 50).await;
    assert_eq!(
        msgs2.len(),
        5,
        "should get only new messages, not retry old ones"
    );
    let seqs2: Vec<u64> = msgs2.iter().map(|m| m.seq).collect();
    assert_eq!(seqs2, (11..=15).collect::<Vec<_>>());
}
