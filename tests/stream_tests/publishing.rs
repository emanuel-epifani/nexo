use super::*;

// @scenario rust_stream_publish_nonexistent_stream
#[tokio::test]
async fn test_publish_nonexistent_stream() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = Config::global().stream.clone();
    config.persistence_path = temp_dir.path().to_str().unwrap().to_string();

    let manager = build_manager(config).await;

    let result = manager
        .publish("nonexistent_stream", Bytes::new(), Bytes::from("msg"))
        .await;

    assert!(
        result.is_err(),
        "Publishing to nonexistent stream should fail"
    );
    assert_eq!(
        result.err().unwrap().kind,
        nexo::brokers::BrokerErrorKind::ResourceNotFound
    );
}

// @scenario rust_stream_batch_publish_single_item
#[tokio::test]
async fn test_batch_publish_single_item() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "batch-single";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let seqs = manager
        .publish_batch(name, vec![item(Bytes::new(), Bytes::from("hello"))])
        .await
        .unwrap();
    assert_eq!(seqs.len(), 1);
    assert_eq!(seqs[0], 1);

    let msgs = manager.read(name, 1, 100).await.unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].payload, Bytes::from("hello"));
}

// @scenario rust_stream_batch_publish_multiple_items
#[tokio::test]
async fn test_batch_publish_multiple_items() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "batch-multi";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let items: Vec<PubItem> = (1..=5)
        .map(|i| item(Bytes::new(), Bytes::from(format!("msg-{}", i))))
        .collect();
    let seqs = manager.publish_batch(name, items).await.unwrap();
    assert_eq!(seqs.len(), 5);
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);

    let msgs = manager.read(name, 1, 100).await.unwrap();
    assert_eq!(msgs.len(), 5);
    for (i, msg) in msgs.iter().enumerate() {
        assert_eq!(msg.payload, Bytes::from(format!("msg-{}", i + 1)));
    }
}

// @scenario rust_stream_batch_publish_with_keys
#[tokio::test]
async fn test_batch_publish_with_keys() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "batch-keys";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let items = vec![
        item(Bytes::from("key-A"), Bytes::from("msg-1")),
        item(Bytes::from("key-B"), Bytes::from("msg-2")),
        item(Bytes::new(), Bytes::from("msg-3")),
    ];
    let seqs = manager.publish_batch(name, items).await.unwrap();
    assert_eq!(seqs.len(), 3);

    let msgs = manager.read(name, 1, 100).await.unwrap();
    assert_eq!(msgs[0].key, Bytes::from("key-A"));
    assert_eq!(msgs[1].key, Bytes::from("key-B"));
    assert!(msgs[2].key.is_empty());
}

// @scenario rust_stream_batch_publish_empty
#[tokio::test]
async fn test_batch_publish_empty() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "batch-empty";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    let seqs = manager.publish_batch(name, vec![]).await.unwrap();
    assert!(seqs.is_empty());

    let msgs = manager.read(name, 1, 100).await.unwrap();
    assert!(msgs.is_empty());
}

// @scenario rust_stream_batch_publish_nonexistent_stream
#[tokio::test]
async fn test_batch_publish_nonexistent_stream() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;

    let result = manager
        .publish_batch("nonexistent", vec![item(Bytes::new(), Bytes::from("data"))])
        .await;
    assert!(result.is_err());
}

// Concurrent publish must preserve contiguous seqs.
// @scenario rust_stream_concurrent_publish_preserves_contiguous_seqs
#[tokio::test]
async fn concurrent_publish_preserves_contiguous_seqs() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "reg-concurrent-pub";
    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    const PUBLISHERS: usize = 4;
    const MSGS_PER: usize = 50;
    const TOTAL: usize = PUBLISHERS * MSGS_PER;

    let mut handles = Vec::new();
    for _ in 0..PUBLISHERS {
        let m = manager.clone();
        let t = name.to_string();
        handles.push(tokio::spawn(async move {
            let items: Vec<PubItem> = (0..MSGS_PER)
                .map(|i| item(Bytes::new(), Bytes::from(format!("p-{}", i))))
                .collect();
            m.publish_batch(&t, items).await.unwrap()
        }));
    }

    let mut all_seqs = Vec::new();
    for h in handles {
        all_seqs.extend(h.await.unwrap());
    }

    all_seqs.sort();
    assert_eq!(all_seqs.len(), TOTAL);
    assert_eq!(all_seqs[0], 1);
    assert_eq!(all_seqs[TOTAL - 1], TOTAL as u64);
    let unique: std::collections::HashSet<u64> = all_seqs.iter().copied().collect();
    assert_eq!(
        unique.len(),
        TOTAL,
        "No duplicate seqs across concurrent publishers"
    );
    for i in 0..TOTAL {
        assert_eq!(all_seqs[i], (i + 1) as u64, "Seq gap at index {}", i);
    }

    let msgs = manager.read(name, 1, TOTAL * 2).await.unwrap();
    assert_eq!(
        msgs.len(),
        TOTAL,
        "All messages must be readable after concurrent publish"
    );
}

/// A publish rejected at admission must not consume a sequence: the
/// next valid publish still gets seq 1.
// @scenario rust_stream_rejected_publish_does_not_commit_sequence
#[tokio::test]
async fn rejected_publish_does_not_commit_sequence() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "reg-append-failure";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    // Oversized key → rejected before reaching storage.
    let oversized_key = Bytes::from(vec![b'k'; nexo::brokers::stream::STREAM_MAX_KEY_BYTES + 1]);
    let error = manager
        .publish(name, oversized_key, Bytes::from("failed"))
        .await
        .unwrap_err();
    assert_eq!(error.kind, BrokerErrorKind::InvalidArgument);

    let seq = manager
        .publish(name, Bytes::new(), Bytes::from("committed"))
        .await
        .unwrap();
    assert_eq!(seq, 1, "a rejected publish must not consume a sequence");
    let messages = manager.read(name, 1, 10).await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].payload, Bytes::from("committed"));
}

// @scenario rust_stream_bounded_storage_queue_waits_without_dropping_publishes
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_storage_queue_waits_without_dropping_publishes() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    config.storage_queue_capacity = 1;
    let manager = build_manager(config).await;

    const STREAMS: usize = 32;
    let start = Arc::new(tokio::sync::Barrier::new(STREAMS));
    for name in 0..STREAMS {
        manager
            .create_stream(format!("bounded-{}", name), StreamCreateOptions::default())
            .await
            .unwrap();
    }

    let mut handles = Vec::with_capacity(STREAMS);
    for name in 0..STREAMS {
        let manager = manager.clone();
        let start = start.clone();
        handles.push(tokio::spawn(async move {
            start.wait().await;
            let stream_name = format!("bounded-{}", name);
            manager
                .publish(
                    &stream_name,
                    Bytes::new(),
                    Bytes::from(format!("message-{}", name)),
                )
                .await
        }));
    }

    for handle in handles {
        assert_eq!(handle.await.unwrap().unwrap(), 1);
    }

    for name in 0..STREAMS {
        let messages = manager
            .read(&format!("bounded-{}", name), 1, 10)
            .await
            .unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(
            messages[0].payload,
            Bytes::from(format!("message-{}", name))
        );
    }
}

/// Read-after-write consistency through the store: every committed
/// publish is immediately readable, ranges included.
// @scenario rust_stream_read_after_write_consistent
#[tokio::test]
async fn read_after_write_consistent() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "read-consistency";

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

    let msgs1 = manager.read(name, 1, 100).await.unwrap();
    assert_eq!(msgs1.len(), 3, "first read should see all 3 messages");
    assert_eq!(msgs1[0].payload, Bytes::from("msg-1"));
    assert_eq!(msgs1[2].payload, Bytes::from("msg-3"));

    for i in 4..=6 {
        manager
            .publish(name, Bytes::new(), Bytes::from(format!("msg-{}", i)))
            .await
            .unwrap();
    }

    let msgs2 = manager.read(name, 1, 100).await.unwrap();
    assert_eq!(msgs2.len(), 6, "second read should see all 6 messages");
    for (i, msg) in msgs2.iter().enumerate() {
        assert_eq!(msg.payload, Bytes::from(format!("msg-{}", i + 1)));
        assert_eq!(msg.seq, (i + 1) as u64);
    }

    let msgs3 = manager.read(name, 4, 2).await.unwrap();
    assert_eq!(msgs3.len(), 2, "partial read should see 2 messages");
    assert_eq!(msgs3[0].seq, 4);
    assert_eq!(msgs3[1].seq, 5);
}
