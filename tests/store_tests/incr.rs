use super::*;

// @scenario rust_store_incr_new_key_starts_from_zero
#[tokio::test]
async fn test_incr_new_key_starts_from_zero() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("incr_new_{}", Uuid::new_v4());

    let result = manager.map.incr(&key, 1).unwrap();
    assert_eq!(result, 1);
}

// @scenario rust_store_incr_existing_integer
#[tokio::test]
async fn test_incr_existing_integer() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("incr_existing_{}", Uuid::new_v4());

    manager.map.set(key.clone(), encode_int(10), None).unwrap();
    let result = manager.map.incr(&key, 5).unwrap();
    assert_eq!(result, 15);

    // Verify the value was actually written
    let stored = manager.map.get(&key).unwrap();
    assert_eq!(stored, encode_int(15));
}

// @scenario rust_store_incr_negative_delta
#[tokio::test]
async fn test_incr_negative_delta() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("incr_neg_{}", Uuid::new_v4());

    manager.map.set(key.clone(), encode_int(10), None).unwrap();
    let result = manager.map.incr(&key, -3).unwrap();
    assert_eq!(result, 7);
}

// @scenario rust_store_incr_non_integer_value_errors
#[tokio::test]
async fn test_incr_non_integer_value_errors() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("incr_str_{}", Uuid::new_v4());

    manager
        .map
        .set(key.clone(), Bytes::from("hello"), None)
        .unwrap();
    let result = manager.map.incr(&key, 1);
    assert!(result.is_err());
    assert_eq!(
        result.unwrap_err(),
        "value is not an integer or out of range"
    );
}

// @scenario rust_store_incr_overflow_errors
#[tokio::test]
async fn test_incr_overflow_errors() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("incr_overflow_{}", Uuid::new_v4());

    manager
        .map
        .set(key.clone(), encode_int(i64::MAX), None)
        .unwrap();
    let result = manager.map.incr(&key, 1);
    assert!(result.is_err());
    assert_eq!(result.unwrap_err(), "increment would overflow");
}

// @scenario rust_store_incr_preserves_ttl
#[tokio::test]
async fn test_incr_preserves_ttl() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("incr_ttl_{}", Uuid::new_v4());

    manager
        .map
        .set(key.clone(), encode_int(5), Some(60))
        .unwrap();
    manager.map.incr(&key, 1).unwrap();

    // Verify value updated
    let stored = manager.map.get(&key).unwrap();
    assert_eq!(stored, encode_int(6));

    // Verify TTL preserved: wait 200ms, should still exist (TTL=60)
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        manager.map.get(&key).is_some(),
        "Key should still exist with TTL=60"
    );
}

// @scenario rust_store_incr_on_expired_key_starts_from_zero
#[tokio::test]
async fn test_incr_on_expired_key_starts_from_zero() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("incr_expired_{}", Uuid::new_v4());

    manager
        .map
        .set(key.clone(), encode_int(99), Some(1))
        .unwrap();

    // Wait for expiry
    tokio::time::sleep(Duration::from_millis(1100)).await;

    // INCR on expired key should start from 0
    let result = manager.map.incr(&key, 1).unwrap();
    assert_eq!(result, 1);
}

// @scenario rust_store_incr_negative_on_new_key
#[tokio::test]
async fn test_incr_negative_on_new_key() {
    let (manager, _tmp) = setup_store_manager().await;
    let key = format!("incr_neg_new_{}", Uuid::new_v4());

    let result = manager.map.incr(&key, -5).unwrap();
    assert_eq!(result, -5);
}
