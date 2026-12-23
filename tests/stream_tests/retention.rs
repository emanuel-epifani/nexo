use super::*;

// @scenario rust_stream_log_retention
#[tokio::test]
async fn test_stream_log_retention() {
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

// @scenario rust_stream_clamp_head_with_high_pending
#[tokio::test]
async fn test_clamp_head_with_high_pending() {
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
// @scenario rust_stream_retention_override_via_create_options_enforces_max_bytes
#[tokio::test]
async fn retention_override_via_create_options_enforces_max_bytes() {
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
