use super::*;

// @scenario rust_queue_provisioning_result_describe_and_conflict
#[tokio::test]
async fn test_provisioning_result_describe_and_conflict() {
    let (manager, _tmp) = setup_queue_manager().await;
    let name = format!("feature_definition_{}", Uuid::new_v4());
    let options = QueueCreateOptions {
        visibility_timeout_ms: Some(12_345),
        max_deliveries: Some(7),
    };

    let created = manager
        .create_queue(name.clone(), options.clone())
        .await
        .unwrap();
    assert_eq!(created.outcome, ProvisionOutcome::Created);
    assert_eq!(created.definition.name, name);
    assert_eq!(created.definition.config.visibility_timeout_ms, 12_345);
    assert_eq!(created.definition.config.max_deliveries, 7);
    assert_eq!(manager.describe(&name).await.unwrap(), created.definition);

    let unchanged = manager.create_queue(name.clone(), options).await.unwrap();
    assert_eq!(unchanged.outcome, ProvisionOutcome::Unchanged);
    assert_eq!(unchanged.definition, created.definition);

    let error = manager
        .create_queue(
            name,
            QueueCreateOptions {
                visibility_timeout_ms: Some(12_345),
                max_deliveries: Some(8),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind, BrokerErrorKind::ResourceConfigConflict);
    assert_eq!(
        error.details.unwrap()["differences"][0]["path"],
        "config.maxDeliveries"
    );
}

// @scenario rust_queue_delete_queue
#[tokio::test]
async fn test_delete_queue() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("adv_del_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    manager
        .push(q.clone(), Bytes::from("msg"), 0)
        .await
        .unwrap();
    assert!(manager.exists(&q).await.unwrap());

    manager.delete_queue(q.clone()).await.unwrap();

    assert!(
        !manager.exists(&q).await.unwrap(),
        "Queue should not exist in RAM"
    );

    // Try to pop -> None
    assert!(manager.pop(&q).await.unwrap().is_none());

    // Restart to check disk cleanup
    let path = _tmp.path().to_str().unwrap().to_string();
    let mut sys_config = nexo::config::Config::global().queue.clone();
    sys_config.persistence_path = path;
    manager.shutdown().await;
    let manager2 = std::sync::Arc::new(
        QueueManager::new(std::sync::Arc::new(sys_config))
            .await
            .unwrap(),
    );

    // Since we can't easily check if file exists without knowing path logic,
    // we check if declaring it again results in an empty queue (no recovery)
    manager2
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();
    assert!(
        manager2.pop(&q).await.unwrap().is_none(),
        "Queue should be empty after delete and recreation"
    );
}
