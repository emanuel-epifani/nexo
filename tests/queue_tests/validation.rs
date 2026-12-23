use super::*;

// @scenario rust_queue_create_rejects_path_traversal_names
#[tokio::test]
async fn test_create_rejects_path_traversal_names() {
    let (manager, _tmp) = setup_queue_manager().await;

    for invalid in [
        "../outside",
        "nested/queue",
        "nested\\queue",
        "/tmp/queue",
        "..",
        ".",
    ] {
        let result = manager
            .create_queue(invalid.to_string(), QueueCreateOptions::default())
            .await;
        assert!(result.is_err(), "create_queue({invalid:?}) should fail");
    }
}

// @scenario rust_queue_delete_rejects_path_traversal_names
#[tokio::test]
async fn test_delete_rejects_path_traversal_names() {
    let (manager, _tmp) = setup_queue_manager().await;

    let result = manager.delete_queue("../outside".to_string()).await;
    assert!(
        result.is_err(),
        "delete_queue with traversal name should fail"
    );
}

// @scenario rust_queue_exists_returns_false_for_invalid_names
#[tokio::test]
async fn test_exists_returns_false_for_invalid_names() {
    let (manager, _tmp) = setup_queue_manager().await;

    assert!(!manager.exists("../outside").await.unwrap());
    assert!(!manager.exists("nested/queue").await.unwrap());
    assert!(!manager.exists("").await.unwrap());
}

// @scenario rust_queue_create_rejects_empty_name
#[tokio::test]
async fn test_create_rejects_empty_name() {
    let (manager, _tmp) = setup_queue_manager().await;

    let result = manager
        .create_queue("".to_string(), QueueCreateOptions::default())
        .await;
    assert!(result.is_err());
}

// @scenario rust_queue_create_rejects_name_with_spaces
#[tokio::test]
async fn test_create_rejects_name_with_spaces() {
    let (manager, _tmp) = setup_queue_manager().await;

    let result = manager
        .create_queue("queue name".to_string(), QueueCreateOptions::default())
        .await;
    assert!(result.is_err());
}
