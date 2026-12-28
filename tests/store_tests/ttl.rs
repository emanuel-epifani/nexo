use super::*;

#[tokio::test]
async fn store_no_ttl_is_persistent() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("key_persist_{}", Uuid::new_v4());

    manager
        .map
        .set(key.clone(), Bytes::from("forever"), None)
        .unwrap();

    // Should still exist after a short wait
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        manager.map.get(&key).is_some(),
        "Key without TTL should persist"
    );
}

#[tokio::test]
async fn store_ttl_expiration() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("key_ttl_{}", Uuid::new_v4());

    let ttl_sec = 1;
    manager
        .map
        .set(key.clone(), Bytes::from("temp"), Some(ttl_sec))
        .unwrap();

    let retrieved = manager.map.get(&key);
    assert!(retrieved.is_some());

    // Wait > TTL
    tokio::time::sleep(Duration::from_millis((ttl_sec * 1000) + 100)).await;

    let after_ttl = manager.map.get(&key);
    assert!(after_ttl.is_none(), "Key should have expired");
}

#[tokio::test]
async fn store_ttl_zero_is_error() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("key_zero_{}", Uuid::new_v4());

    let result = manager.map.set(key.clone(), Bytes::from("val"), Some(0));
    assert!(result.is_err(), "ttl=0 should return an error");
    assert!(
        manager.map.get(&key).is_none(),
        "Key should not exist after failed set"
    );
}

#[tokio::test]
async fn store_invalid_ttl_preserves_value() {
    let (manager, _tmp) = setup_store_manager().await;
    manager
        .map
        .set("key".into(), Bytes::from_static(b"original"), None)
        .unwrap();
    assert!(manager
        .map
        .set("key".into(), Bytes::from_static(b"replacement"), Some(0))
        .is_err());
    assert_eq!(
        manager.map.get("key"),
        Some(Bytes::from_static(b"original"))
    );
}
