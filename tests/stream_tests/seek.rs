use super::*;

// @scenario rust_stream_seek_beginning_end
#[tokio::test]
async fn test_seek_beginning_end() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "seek-stream";
    let group = "g-seek";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    for i in 1..=10 {
        manager
            .publish(name, Bytes::new(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let consumer = join_session(&manager, group, name, "client-A").await;
    let msgs = fetch_deliveries(&manager, group, name, &consumer, 10, 0).await;
    for msg in &msgs {
        ack_delivery(&manager, group, name, &consumer, msg).await;
    }

    let probe = join_session(&manager, group, name, "client-B").await;
    assert_eq!(probe.ack_floor, 10);

    let empty = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert!(empty.is_empty());

    use nexo::brokers::stream::options::SeekTarget;
    manager
        .seek(name, group, SeekTarget::Beginning)
        .await
        .unwrap();

    let fenced = manager
        .fetch(name, group, &consumer.identity(), test_limits(10), 0)
        .await;
    assert!(
        matches!(fenced, Err(ref error) if error.kind == nexo::brokers::BrokerErrorKind::Fenced)
    );

    let replay = join_session(&manager, group, name, "client-A").await;
    let from_start = fetch_deliveries(&manager, group, name, &replay, 10, 0).await;
    assert_eq!(from_start.len(), 10);
    assert_eq!(from_start[0].message.seq, 1);

    for d in &from_start {
        ack_delivery(&manager, group, name, &replay, d).await;
    }
    manager.seek(name, group, SeekTarget::End).await.unwrap();

    let tail = join_session(&manager, group, name, "client-A").await;
    let after_end = fetch_messages(&manager, group, name, &tail, 10, 0).await;
    assert!(after_end.is_empty());
}

// @scenario rust_stream_seek_cancels_inflight_fetch
#[tokio::test]
async fn test_seek_cancels_inflight_fetch() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "seek-cancel-fetch";
    let group = "g-seek-cancel";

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
    for msg in &msgs {
        ack_delivery(&manager, group, name, &consumer, msg).await;
    }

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

    use nexo::brokers::stream::options::SeekTarget;
    manager
        .seek(name, group, SeekTarget::Beginning)
        .await
        .unwrap();

    let (elapsed, result) = fetch_handle.await.unwrap();

    assert!(
        elapsed < Duration::from_millis(1_000),
        "Fetch should have been cancelled by seek, took {:?}",
        elapsed
    );
    // The woken resubmit hits the swapped epoch → FENCED.
    assert!(
        matches!(result, Err(ref e) if e.kind == BrokerErrorKind::Fenced),
        "stale-epoch fetch must be fenced after seek"
    );

    let from_start_consumer = join_session(&manager, group, name, "client-A").await;
    let from_start = fetch_messages(&manager, group, name, &from_start_consumer, 10, 0).await;
    assert!(
        !from_start.is_empty(),
        "Should have messages from beginning after seek"
    );
    assert_eq!(from_start[0].seq, 1);
}

/// After SEEK to beginning, a consumer that re-joins the group must
/// see all messages from seq 1 again.
// @scenario rust_stream_seek_to_beginning_then_refetch_returns_all_messages
#[tokio::test]
async fn test_seek_to_beginning_then_refetch_returns_all_messages() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "seek-refetch";
    let group = "g-seek-refetch";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    for i in 1..=5 {
        manager
            .publish(name, Bytes::new(), Bytes::from(format!("msg-{i}")))
            .await
            .unwrap();
    }

    let consumer = join_session(&manager, group, name, "client-A").await;

    let msgs = fetch_deliveries(&manager, group, name, &consumer, 3, 0).await;
    assert_eq!(msgs.len(), 3);
    for m in &msgs {
        ack_delivery(&manager, group, name, &consumer, m).await;
    }

    use nexo::brokers::stream::options::SeekTarget;
    manager
        .seek(name, group, SeekTarget::Beginning)
        .await
        .unwrap();

    let consumer2 = join_session(&manager, group, name, "client-A").await;
    let msgs2 = fetch_messages(&manager, group, name, &consumer2, 10, 0).await;
    assert_eq!(
        msgs2.len(),
        5,
        "SEEK to beginning should make all messages available"
    );
    assert_eq!(msgs2[0].seq, 1);
}

/// SEEK must clear all DLS entries and parked keys — it is a full
/// reset. After seek, a previously-poisoned key accepts messages.
// @scenario rust_stream_seek_clears_dls_and_unblocks_parked_keys
#[tokio::test]
async fn seek_clears_dls_and_unblocks_parked_keys() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.ack_wait_ms = 50;
    config.max_deliveries = 2;
    let manager = build_manager(config).await;
    let name = "seek-clears-dls";
    let group = "g-seek-clears-dls";
    let key = Bytes::from("poison-key");

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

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

    let batch_parked = fetch_messages(&manager, group, name, &consumer, 10, 0).await;
    assert_eq!(
        batch_parked.len(),
        0,
        "All same-key messages should be auto-parked"
    );

    let dls = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(
        dls.len(),
        3,
        "All 3 same-key messages should be in DLS before seek"
    );

    manager
        .seek(name, group, SeekTarget::Beginning)
        .await
        .unwrap();

    let dls_after = manager.peek_dls(name, group, 10, 0).await.unwrap();
    assert_eq!(
        dls_after.len(),
        0,
        "DLS should be empty after seek (full reset)"
    );

    let consumer2 = join_session(&manager, group, name, "client-A").await;
    manager
        .publish(name, key.clone(), Bytes::from("msg-4"))
        .await
        .unwrap();

    let batch = fetch_deliveries(&manager, group, name, &consumer2, 10, 0).await;
    assert!(
        !batch.is_empty(),
        "Previously-parked key should be unblocked after seek"
    );
    assert_eq!(
        batch[0].message.seq, 1,
        "First message should be deliverable (key unblocked by seek)"
    );

    let mut current = batch[0].clone();
    for _ in 0..3 {
        ack_delivery(&manager, group, name, &consumer2, &current).await;
        let next = fetch_deliveries(&manager, group, name, &consumer2, 10, 0).await;
        assert_eq!(next.len(), 1, "Next message should be unblocked after ack");
        current = next.into_iter().next().unwrap();
    }
    assert_eq!(
        current.message.seq, 4,
        "Should reach msg-4 after acking predecessors"
    );
    assert_eq!(
        fetch_messages(&manager, group, name, &consumer2, 10, 0)
            .await
            .len(),
        0,
        "No more messages after msg-4 is fetched"
    );
}
