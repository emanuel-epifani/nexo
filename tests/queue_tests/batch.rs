use super::*;

// @scenario rust_queue_batch_consume
#[tokio::test]
async fn test_batch_consume() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("adv_batch_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    // Push 10 messages
    for i in 0..10 {
        manager
            .push(q.clone(), Bytes::from(format!("msg_{}", i)), 0)
            .await
            .unwrap();
    }

    // Consume 4
    let batch1 = manager
        .consume_batch(q.clone(), Some(4), None)
        .await
        .unwrap();
    assert_eq!(batch1.len(), 4);
    // Queue is FIFO for same priority
    assert_eq!(batch1[0].payload, Bytes::from("msg_0"));

    // Consume 6 (Remaining)
    let batch2 = manager
        .consume_batch(q.clone(), Some(10), None)
        .await
        .unwrap();
    assert_eq!(batch2.len(), 6);

    // Consume (Empty)
    let batch3 = manager
        .consume_batch(q.clone(), Some(10), None)
        .await
        .unwrap();
    assert!(batch3.is_empty());
}

// @scenario rust_queue_batch_push_single_item
#[tokio::test]
async fn test_batch_push_single_item() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("batch_single_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push_batch(q.clone(), vec![(Bytes::from("hello"), 0)])
        .await
        .unwrap();

    let msg = manager.pop(&q).await.unwrap().expect("Should pop message");
    assert_eq!(msg.payload, Bytes::from("hello"));
}

// @scenario rust_queue_batch_push_multiple_items
#[tokio::test]
async fn test_batch_push_multiple_items() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("batch_multi_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    // Cross a SQL insert chunk boundary in a single request.
    const COUNT: usize = 201;
    let items: Vec<(Bytes, u8)> = (0..COUNT)
        .map(|i| (Bytes::from(format!("msg_{}", i)), 0))
        .collect();
    manager.push_batch(q.clone(), items).await.unwrap();

    let messages = manager
        .consume_batch(q.clone(), Some(COUNT), Some(0))
        .await
        .unwrap();
    assert_eq!(messages.len(), COUNT);
    let mut ids = std::collections::HashSet::new();
    for (i, msg) in messages.iter().enumerate() {
        assert_eq!(msg.payload, Bytes::from(format!("msg_{}", i)));
        assert_eq!(msg.id.get_version_num(), 7);
        assert!(ids.insert(msg.id));
    }
    assert!(
        manager.pop(&q).await.unwrap().is_none(),
        "Queue should be empty"
    );
}

// @scenario rust_queue_batch_push_mixed_priorities
#[tokio::test]
async fn test_batch_push_mixed_priorities() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("batch_prio_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    let items = vec![
        (Bytes::from("low"), 0u8),
        (Bytes::from("high"), 10u8),
        (Bytes::from("mid"), 5u8),
    ];
    manager.push_batch(q.clone(), items).await.unwrap();

    assert_eq!(
        manager.pop(&q).await.unwrap().unwrap().payload,
        Bytes::from("high")
    );
    assert_eq!(
        manager.pop(&q).await.unwrap().unwrap().payload,
        Bytes::from("mid")
    );
    assert_eq!(
        manager.pop(&q).await.unwrap().unwrap().payload,
        Bytes::from("low")
    );
}

// @scenario rust_queue_batch_push_empty
#[tokio::test]
async fn test_batch_push_empty() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("batch_empty_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager.push_batch(q.clone(), vec![]).await.unwrap();
    assert!(
        manager.pop(&q).await.unwrap().is_none(),
        "Queue should be empty"
    );
}

// @scenario rust_queue_batch_push_nonexistent_queue
#[tokio::test]
async fn test_batch_push_nonexistent_queue() {
    let (manager, _tmp) = setup_queue_manager().await;
    let result = manager
        .push_batch("nonexistent".to_string(), vec![(Bytes::from("data"), 0)])
        .await;
    assert!(result.is_err());
}
