use super::*;

#[tokio::test]
async fn pubsub_concurrent_publish_disconnect() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let client_id = "concurrent".to_string();
    let queue = push_queue(8192);

    manager.connect(&client_id, queue.clone());
    manager.subscribe(&client_id, "test/topic").unwrap();

    // Spawn consumer to drain channel
    tokio::spawn(async move { loop { queue.recv().await; } });

    // Concurrent operations: publish while disconnecting
    let manager_clone = manager.clone();
    let client_clone = client_id.clone();
    let disconnect_task = tokio::spawn(async move {
        manager_clone.disconnect(&client_clone);
    });

    // Publish 100 messages while disconnect is happening
    for _ in 0..100 {
        let _ = manager.publish("test/topic", Bytes::from("data"), false, false, None);
    }

    // Should complete without deadlock
    disconnect_task.await.unwrap();
}

#[tokio::test]
async fn pubsub_concurrent_disconnect_and_publish() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let manager = Arc::new(manager);

    let topic = "disconnect/stress";
    for i in 0..100 {
        let client_id = format!("client-{}", i);
        let queue = push_queue(8192);
        manager.connect(&client_id, queue);
        manager.subscribe(&client_id, topic).unwrap();
    }

    let m1 = manager.clone();
    let disconnect_handle = tokio::spawn(async move {
        for i in 0..100 {
            m1.disconnect(&format!("client-{}", i));
        }
    });

    let m2 = manager.clone();
    let publish_handle = tokio::spawn(async move {
        for i in 0..100 {
            m2.publish(topic, Bytes::from(format!("msg-{}", i)), false, false, None)
                .unwrap();
        }
    });

    let (d, p) = tokio::join!(disconnect_handle, publish_handle);
    d.unwrap();
    p.unwrap();
}

#[tokio::test]
async fn pubsub_slow_subscriber_loses_oldest_messages() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let queue = push_queue(2);
    manager.connect("slow", queue.clone());
    manager.subscribe("slow", "topic").unwrap();
    let publish = |payload: &'static str| {
        manager.publish("topic", Bytes::from(payload), false, false, None).unwrap()
    };

    for payload in ["0", "1", "2", "3"] {
        assert_eq!(publish(payload), 1);
    }
    assert_eq!(queue.recv().await.payload, "2");
    assert_eq!(queue.recv().await.payload, "3");

    assert_eq!(publish("after"), 1, "still subscribed");
    assert_eq!(queue.recv().await.payload, "after");
}

#[tokio::test]
async fn pubsub_slow_subscriber_does_not_block_others() {
    let (manager, _tmp) = setup_pubsub_manager().await;
    let (slow, fast) = (push_queue(2), push_queue(8192));
    for (client, queue) in [("slow", slow), ("fast", fast.clone())] {
        manager.connect(client, queue);
        manager.subscribe(client, "topic").unwrap();
    }

    for i in 0..4 {
        manager
            .publish("topic", Bytes::from(format!("{i}")), false, false, None)
            .unwrap();
    }

    for i in 0..4 {
        assert_eq!(fast.recv().await.payload, format!("{i}"));
    }
}
