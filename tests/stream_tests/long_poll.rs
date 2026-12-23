use super::*;

// @scenario rust_stream_long_poll_fetch_wakes_on_publish
#[tokio::test]
async fn test_long_poll_fetch_wakes_on_publish() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "long-poll-wakeup";
    let group = "g-long-poll";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    let consumer = join_session(&manager, group, name, "client-A").await;

    let publisher = manager.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        publisher
            .publish(name, Bytes::new(), Bytes::from("wake-me"))
            .await
            .unwrap();
    });

    let start = Instant::now();
    let msgs = fetch_messages(&manager, group, name, &consumer, 10, 2_000).await;

    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].payload, Bytes::from("wake-me"));
    assert!(start.elapsed() < Duration::from_millis(1_000));
}

// @scenario rust_stream_long_poll_fetch_times_out
#[tokio::test]
async fn test_long_poll_fetch_times_out() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "long-poll-timeout";
    let group = "g-timeout";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();
    let consumer = join_session(&manager, group, name, "client-A").await;

    let start = Instant::now();
    let msgs = fetch_messages(&manager, group, name, &consumer, 10, 250).await;
    let elapsed = start.elapsed();

    assert!(msgs.is_empty());
    assert!(elapsed >= Duration::from_millis(200));
    assert!(elapsed < Duration::from_millis(1_000));
}

// Ack must wake backpressured long-polling consumers.
// @scenario rust_stream_ack_wakes_backpressured_long_poll
#[tokio::test]
async fn ack_wakes_backpressured_long_poll() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.max_ack_pending = 2;
    let manager = build_manager(config).await;
    let name = "reg-ack-wake";
    let group = "g-reg-ack-wake";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let batch: Vec<PubItem> = (1..=4)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    manager.publish_batch(name, batch).await.unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;

    let msgs = fetch_deliveries(&manager, group, name, &consumer, 2, 0).await;
    assert_eq!(msgs.len(), 2);

    let m = manager.clone();
    let name_clone = name.to_string();
    let group_clone = group.to_string();
    let identity = consumer.identity();
    let fetch_handle = tokio::spawn(async move {
        m.fetch(&name_clone, &group_clone, &identity, test_limits(10), 5000)
            .await
            .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let start = Instant::now();
    manager
        .update_batch(
            name,
            group,
            &consumer.identity(),
            BatchUpdate {
                receipt: msgs[0].receipt,
                completed: 1,
                disposition: BatchDisposition::Checkpoint,
            },
        )
        .await
        .unwrap();

    let result = fetch_handle.await.unwrap();
    let elapsed = start.elapsed();

    assert!(
        !result.batches.is_empty(),
        "Long-poll should deliver messages after ack frees a slot"
    );
    assert!(
        elapsed < Duration::from_millis(2000),
        "Long-poll should wake quickly after ack, took {:?}",
        elapsed
    );
}

// Publish during active long-poll must deliver to waiting consumer.
// @scenario rust_stream_publish_during_fetch_interleaving
#[tokio::test]
async fn publish_during_fetch_interleaving() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "reg-interleave";
    let group = "g-reg-interleave";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let consumer = join_session(&manager, group, name, "client-A").await;

    let m = manager.clone();
    let name_clone = name.to_string();
    let group_clone = group.to_string();
    let identity = consumer.identity();
    let fetch_handle = tokio::spawn(async move {
        m.fetch(&name_clone, &group_clone, &identity, test_limits(10), 5000)
            .await
            .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let start = Instant::now();
    manager
        .publish(name, Bytes::new(), Bytes::from("interleaved-msg"))
        .await
        .unwrap();

    let result = fetch_handle.await.unwrap();
    let elapsed = start.elapsed();

    assert_eq!(
        result.batches.len(),
        1,
        "Long-poll should receive the published message"
    );
    assert_eq!(
        result.batches[0].messages[0].payload,
        Bytes::from("interleaved-msg")
    );
    assert!(
        elapsed < Duration::from_millis(2000),
        "Long-poll should wake quickly after publish, took {:?}",
        elapsed
    );
}
