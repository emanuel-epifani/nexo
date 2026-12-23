use super::*;

// @scenario rust_queue_fifo_ordering
#[tokio::test]
async fn test_fifo_ordering() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("feature_fifo_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push(q.clone(), Bytes::from("msg1"), 0)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("msg2"), 0)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("msg3"), 0)
        .await
        .unwrap();

    let m1 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m1.payload, Bytes::from("msg1"));

    let m2 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m2.payload, Bytes::from("msg2"));

    let m3 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m3.payload, Bytes::from("msg3"));
}

// @scenario rust_queue_priority_ordering
#[tokio::test]
async fn test_priority_ordering() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("feature_priority_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push(q.clone(), Bytes::from("low"), 0)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("high"), 10)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("mid"), 5)
        .await
        .unwrap();

    let m1 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m1.payload, Bytes::from("high"));

    let m2 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m2.payload, Bytes::from("mid"));

    let m3 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m3.payload, Bytes::from("low"));
}

// @scenario rust_queue_priority_than_fifo_ordering
#[tokio::test]
async fn test_priority_than_fifo_ordering() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("feature_priority_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    //test PRIORITY
    manager
        .push(q.clone(), Bytes::from("low"), 0)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("high"), 10)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("mid"), 7)
        .await
        .unwrap();
    //normal, test FIFO
    manager
        .push(q.clone(), Bytes::from("msg1"), 4)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("msg2"), 4)
        .await
        .unwrap();
    manager
        .push(q.clone(), Bytes::from("msg3"), 4)
        .await
        .unwrap();

    let m1 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m1.payload, Bytes::from("high"));
    let m2 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m2.payload, Bytes::from("mid"));

    let m3 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m3.payload, Bytes::from("msg1"));
    let m4 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m4.payload, Bytes::from("msg2"));
    let m5 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m5.payload, Bytes::from("msg3"));

    let m6 = manager.pop(&q).await.unwrap().unwrap();
    assert_eq!(m6.payload, Bytes::from("low"));
}
