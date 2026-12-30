use super::*;

#[tokio::test]
async fn stream_leave_cancels_inflight_fetch() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "leave-cancel-fetch";
    let group = "g-leave-cancel";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    let consumer = join_session(&manager, group, name, "client-A").await;

    let fetch_manager = manager.clone();
    let identity = consumer.identity();
    let fetch_handle = tokio::spawn(async move {
        let start = Instant::now();
        let result = fetch_manager
            .fetch(name, group, &identity, test_limits(10), 5_000)
            .await;
        (start.elapsed(), result)
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    manager
        .leave_group(name, group, &consumer.identity())
        .await
        .unwrap();

    let (elapsed, result) = fetch_handle.await.unwrap();

    assert!(
        elapsed < Duration::from_millis(1_000),
        "Fetch should have been cancelled by leave, took {:?}",
        elapsed
    );
    // The woken resubmit finds the member gone → NOT_MEMBER.
    assert!(
        matches!(result, Err(ref e) if e.kind == BrokerErrorKind::NotMember),
        "fetch after leave must fail NOT_MEMBER"
    );
}

#[tokio::test]
async fn stream_multi_consumer_parallel_fetch() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "multi-consumer";
    let group = "g-multi";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    for i in 1..=6 {
        manager
            .publish(name, Bytes::new(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let consumer_a = join_session(&manager, group, name, "client-A").await;
    let consumer_b = join_session(&manager, group, name, "client-B").await;

    let msgs_a = fetch_messages(&manager, group, name, &consumer_a, 3, 0).await;
    let msgs_b = fetch_messages(&manager, group, name, &consumer_b, 3, 0).await;

    assert_eq!(msgs_a.len(), 3);
    assert_eq!(msgs_b.len(), 3);

    let seqs_a: Vec<u64> = msgs_a.iter().map(|m| m.seq).collect();
    let seqs_b: Vec<u64> = msgs_b.iter().map(|m| m.seq).collect();
    for seq in &seqs_a {
        assert!(
            !seqs_b.contains(seq),
            "Messages should not overlap between consumers"
        );
    }
}

#[tokio::test]
async fn stream_disconnect_redelivers_inflight_to_another_consumer() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "disconnect-redeliver";
    let group = "g-disconnect-redeliver";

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

    let consumer_a = join_session(&manager, group, name, "client-A").await;
    let msgs_a = fetch_messages(&manager, group, name, &consumer_a, 10, 0).await;
    assert_eq!(msgs_a.len(), 3, "Consumer A should receive all 3 messages");

    // Simulate transport teardown.
    manager.disconnect(&consumer_a.connection_id).await;

    let consumer_b = join_session(&manager, group, name, "client-B").await;
    let msgs_b = fetch_messages(&manager, group, name, &consumer_b, 10, 0).await;
    assert_eq!(
        msgs_b.len(),
        3,
        "Consumer B should receive redelivered messages"
    );

    let seqs_b: Vec<u64> = msgs_b.iter().map(|m| m.seq).collect();
    assert!(seqs_b.contains(&1), "seq 1 should be redelivered");
    assert!(seqs_b.contains(&2), "seq 2 should be redelivered");
    assert!(seqs_b.contains(&3), "seq 3 should be redelivered");
}

/// A stale receipt must never consume a lease: after a timeout
/// redelivery issues a fresh receipt, the old one is fenced.
#[tokio::test]
async fn stream_stale_receipt_ack_is_fenced() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 10;
    let manager = build_manager(config).await;
    let name = "receipt-fence";
    let group = "g-receipt-fence";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("msg-1"))
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;
    let first = fetch_deliveries(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(first.len(), 1);
    let stale_receipt = first[0].receipt;

    // Let the lease expire, then redelivery issues a new receipt.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let second = fetch_deliveries(&manager, group, name, &consumer, 1, 0).await;
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].message.seq, 1);
    assert_ne!(second[0].receipt, stale_receipt);

    // The stale receipt is fenced.
    let err = manager
        .update_batch(
            name,
            group,
            &consumer.identity(),
            BatchUpdate {
                receipt: stale_receipt,
                completed: 1,
                disposition: BatchDisposition::Checkpoint,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, BrokerErrorKind::Fenced);

    // A foreign receipt is fenced too.
    let err = manager
        .update_batch(
            name,
            group,
            &consumer.identity(),
            BatchUpdate {
                receipt: [0xEE; 16],
                completed: 1,
                disposition: BatchDisposition::Checkpoint,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.kind, BrokerErrorKind::Fenced);

    // The live receipt works.
    ack_delivery(&manager, group, name, &consumer, &second[0]).await;
}

#[tokio::test]
async fn stream_fetch_without_join() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = Config::global().stream.clone();
    config.persistence_path = temp_dir.path().to_str().unwrap().to_string();

    let manager = build_manager(config).await;
    manager
        .create_stream("test_stream".to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish("test_stream", Bytes::new(), Bytes::from("msg"))
        .await
        .unwrap();

    let identity = ConsumerIdentity {
        connection_id: "client-A".to_string(),
        consumer_id: "ghost".to_string(),
        epoch: [9u8; 16],
    };
    let result = manager
        .fetch("test_stream", "test_group", &identity, test_limits(10), 0)
        .await;
    assert!(result.is_err(), "Fetch without join should fail");
}

#[tokio::test]
async fn stream_epoch_fencing_old_epoch_rejected() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "fencing-test";
    let group = "g-fencing";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    manager
        .publish(name, Bytes::new(), Bytes::from("msg-1"))
        .await
        .unwrap();

    let consumer_a = join_session(&manager, group, name, "client-A").await;
    let old_epoch = consumer_a.epoch;

    let msgs = fetch_deliveries(&manager, group, name, &consumer_a, 10, 0).await;
    assert_eq!(msgs.len(), 1);

    manager
        .seek(
            name,
            group,
            nexo::brokers::stream::options::SeekTarget::Beginning,
        )
        .await
        .unwrap();

    let consumer_b = join_session(&manager, group, name, "client-B").await;
    assert_ne!(
        consumer_b.epoch, old_epoch,
        "Seek must swap the group's epoch identity"
    );

    let stale = ConsumerIdentity {
        connection_id: consumer_a.connection_id.clone(),
        consumer_id: consumer_a.consumer_id.clone(),
        epoch: old_epoch,
    };
    let result = manager.fetch(name, group, &stale, test_limits(10), 0).await;
    assert!(
        matches!(result, Err(ref error) if error.kind == nexo::brokers::BrokerErrorKind::Fenced),
        "Old epoch fetch should be FENCED"
    );

    let ack_result = manager
        .update_batch(
            name,
            group,
            &stale,
            BatchUpdate {
                receipt: msgs[0].receipt,
                completed: 1,
                disposition: BatchDisposition::Checkpoint,
            },
        )
        .await;
    assert!(
        matches!(ack_result, Err(ref error) if error.kind == nexo::brokers::BrokerErrorKind::Fenced),
        "Old epoch ack should be FENCED"
    );

    let msgs_b = fetch_deliveries(&manager, group, name, &consumer_b, 10, 0).await;
    assert_eq!(
        msgs_b.len(),
        1,
        "New consumer should receive redelivered msg"
    );
    assert_eq!(msgs_b[0].message.seq, 1);
    ack_delivery(&manager, group, name, &consumer_b, &msgs_b[0]).await;
}

#[tokio::test]
async fn stream_multi_consumer_stress() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 5000;
    let manager = build_manager(config).await;
    let name = "stress-multi-consumer";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=1000)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    manager.publish_batch(name, batch).await.unwrap();

    let c1 = join_session(&manager, "grp1", name, "conn1").await;
    let c2 = join_session(&manager, "grp1", name, "conn2").await;

    let msgs1 = fetch_deliveries(&manager, "grp1", name, &c1, 500, 100).await;
    let msgs2 = fetch_deliveries(&manager, "grp1", name, &c2, 500, 100).await;

    let total = msgs1.len() + msgs2.len();
    assert_eq!(total, 1000);

    let seqs1: std::collections::HashSet<u64> = msgs1.iter().map(|d| d.message.seq).collect();
    let seqs2: std::collections::HashSet<u64> = msgs2.iter().map(|d| d.message.seq).collect();
    assert!(seqs1.is_disjoint(&seqs2));

    for d in &msgs1 {
        ack_delivery(&manager, "grp1", name, &c1, d).await;
    }
    for d in &msgs2 {
        ack_delivery(&manager, "grp1", name, &c2, d).await;
    }

    let msgs3 = fetch_messages(&manager, "grp1", name, &c1, 10, 50).await;
    assert!(msgs3.is_empty());
}

#[tokio::test]
async fn stream_disconnect_redelivery_stress() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 1000;
    let manager = build_manager(config).await;
    let name = "stress-disconnect";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=500)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    manager.publish_batch(name, batch).await.unwrap();

    let c1 = join_session(&manager, "grp1", name, "conn1").await;
    let msgs1 = fetch_messages(&manager, "grp1", name, &c1, 500, 100).await;
    assert_eq!(msgs1.len(), 500);

    manager.disconnect(&c1.connection_id).await;

    let c2 = join_session(&manager, "grp1", name, "conn2").await;
    let msgs2 = fetch_messages(&manager, "grp1", name, &c2, 500, 200).await;
    assert_eq!(msgs2.len(), 500);

    let seqs1: Vec<u64> = msgs1.iter().map(|m| m.seq).collect();
    let seqs2: Vec<u64> = msgs2.iter().map(|m| m.seq).collect();
    assert_eq!(seqs1, seqs2);
}

#[tokio::test]
async fn stream_disconnect_releases_every_shard() {
    let temp_dir = tempfile::tempdir().unwrap();
    let manager = build_manager(get_test_config(temp_dir.path().to_str())).await;
    let streams = one_stream_per_shard();
    for name in &streams {
        manager.create_stream(name.clone(), StreamCreateOptions::default()).await.unwrap();
        manager.publish(name, Bytes::from("key"), Bytes::from("event")).await.unwrap();
        let leaving = join_session(&manager, "g", name, "leaving").await;
        assert_eq!(fetch_messages(&manager, "g", name, &leaving, 1, 0).await.len(), 1);
    }

    manager.disconnect("leaving").await;

    for name in &streams {
        let staying = join_session(&manager, "g", name, "staying").await;
        let released = fetch_messages(&manager, "g", name, &staying, 1, 0).await;
        assert_eq!(released.len(), 1, "{name} is still leased to the lost connection");
    }
}
