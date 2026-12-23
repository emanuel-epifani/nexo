use super::*;

// @scenario rust_store_basic_crud
#[tokio::test]
async fn test_basic_crud() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("key_{}", Uuid::new_v4());
    let val = Bytes::from("value");

    // PUT (no TTL = persistent)
    manager.map.set(key.clone(), val.clone(), None).unwrap();

    // GET
    let retrieved = manager.map.get(&key).expect("Key should exist");
    assert_eq!(retrieved, val);

    // DEL
    let deleted = manager.map.del(&key);
    assert!(deleted, "Should return true for deleted key");

    // GET -> None
    let after_del = manager.map.get(&key);
    assert!(after_del.is_none(), "Key should be gone");
}

// @scenario rust_store_overwrite_value
#[tokio::test]
async fn test_overwrite_value() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("key_ovr_{}", Uuid::new_v4());

    manager
        .map
        .set(key.clone(), Bytes::from("v1"), None)
        .unwrap();
    manager
        .map
        .set(key.clone(), Bytes::from("v2"), None)
        .unwrap();

    let val = manager.map.get(&key).unwrap();
    assert_eq!(val, Bytes::from("v2"));
}
