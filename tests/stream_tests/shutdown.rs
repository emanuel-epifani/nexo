use super::*;

// @scenario rust_stream_shutdown_flushes_messages_and_group_state
#[tokio::test]
async fn test_shutdown_flushes_messages_and_group_state() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));

    let name = "shutdown-flush";
    let group = "g-shutdown";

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
        let msgs = fetch_deliveries(&manager, group, name, &consumer, 2, 0).await;
        assert_eq!(msgs.len(), 2);
        ack_delivery(&manager, group, name, &consumer, &msgs[0]).await;
        ack_delivery(&manager, group, name, &consumer, &msgs[1]).await;

        manager.shutdown().await;
    }

    {
        let manager = build_manager(config).await;

        let msgs = manager.read(name, 1, 10).await.unwrap();
        assert_eq!(msgs.len(), 2, "Messages should survive shutdown flush");

        let consumer = join_session(&manager, group, name, "client-A").await;
        assert_eq!(
            consumer.ack_floor, 2,
            "Ack floor should survive shutdown flush"
        );
    }
}

/// An ACK committed before LEAVE must not be redelivered to the
/// next member of the group.
// @scenario rust_stream_ack_before_leave_does_not_redeliver_acked
#[tokio::test]
async fn test_ack_before_leave_does_not_redeliver_acked() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "ack-before-leave";
    let group = "g-ack-leave";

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
    let msgs = fetch_deliveries(&manager, group, name, &consumer, 2, 0).await;
    assert_eq!(msgs.len(), 2);

    ack_delivery(&manager, group, name, &consumer, &msgs[0]).await;
    manager
        .leave_group(name, group, &consumer.identity())
        .await
        .unwrap();

    let consumer2 = join_session(&manager, group, name, "client-B").await;
    let msgs2 = fetch_messages(&manager, group, name, &consumer2, 10, 0).await;
    assert_eq!(
        msgs2.len(),
        1,
        "seq 1 was acked before LEAVE — must not be redelivered"
    );
    assert_eq!(msgs2[0].seq, 2);
}
