use super::*;

// @scenario rust_stream_provisioning_result_describe_and_conflict
#[tokio::test]
async fn test_provisioning_result_describe_and_conflict() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;
    let name = "definition-stream";
    let options = StreamCreateOptions {
        retention: Some(RetentionOptions {
            max_age_ms: Some(12_345),
            max_bytes: Some(67_890),
        }),
    };

    let created = manager
        .create_stream(name.to_string(), options.clone())
        .await
        .unwrap();
    assert_eq!(created.outcome, ProvisionOutcome::Created);
    assert_eq!(created.definition.name, name);
    assert_eq!(created.definition.config.retention.max_age_ms, Some(12_345));
    assert_eq!(created.definition.config.retention.max_bytes, Some(67_890));
    assert_eq!(manager.describe(name).await.unwrap(), created.definition);

    let unchanged = manager
        .create_stream(name.to_string(), options)
        .await
        .unwrap();
    assert_eq!(unchanged.outcome, ProvisionOutcome::Unchanged);
    assert_eq!(unchanged.definition, created.definition);

    let error = manager
        .create_stream(
            name.to_string(),
            StreamCreateOptions {
                retention: Some(RetentionOptions {
                    max_age_ms: Some(12_346),
                    max_bytes: Some(67_890),
                }),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind, BrokerErrorKind::ResourceConfigConflict);
    assert_eq!(
        error.details.unwrap()["differences"][0]["path"],
        "config.retention.maxAgeMs"
    );
}

// @scenario rust_stream_delete_stream
#[tokio::test]
async fn test_delete_stream() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path_str = temp_dir.path().to_str().unwrap().to_string();

    let mut config = Config::global().stream.clone();
    config.persistence_path = path_str.clone();

    let manager = build_manager(config).await;
    let name = "delete-stream-test";

    manager
        .create_stream(name.to_string(), StreamCreateOptions::default())
        .await
        .unwrap();

    manager
        .publish(name, Bytes::new(), Bytes::from("msg1"))
        .await
        .unwrap();

    assert!(manager.exists(name).await.unwrap());

    manager.delete_stream(name.to_string()).await.unwrap();

    assert!(!manager.exists(name).await.unwrap());
    let err = manager.read(name, 1, 10).await.unwrap_err();
    assert_eq!(err.kind, BrokerErrorKind::ResourceNotFound);
}

// @scenario rust_stream_concurrent_delete_and_publish_cannot_resurrect_stream
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_delete_and_publish_cannot_resurrect_stream() {
    let temp_dir = tempfile::tempdir().unwrap();
    let config = get_test_config(Some(temp_dir.path().to_str().unwrap()));
    let manager = build_manager(config).await;

    for round in 0..20 {
        let name = format!("delete-race-{}", round);
        manager
            .create_stream(name.clone(), StreamCreateOptions::default())
            .await
            .unwrap();

        let deleting_manager = manager.clone();
        let deleting_name = name.clone();
        let delete =
            tokio::spawn(async move { deleting_manager.delete_stream(deleting_name).await });

        let mut publishers = Vec::new();
        for publisher in 0..16 {
            let publishing_manager = manager.clone();
            let publishing_name = name.clone();
            publishers.push(tokio::spawn(async move {
                publishing_manager
                    .publish(
                        &publishing_name,
                        Bytes::new(),
                        Bytes::from(format!("publisher-{}", publisher)),
                    )
                    .await
            }));
        }

        delete
            .await
            .unwrap_or_else(|error| panic!("delete task failed in round {round}: {error}"))
            .unwrap_or_else(|error| panic!("delete failed in round {round}: {error}"));
        for publisher in publishers {
            let _ = publisher.await.unwrap();
        }

        assert!(!manager.exists(&name).await.unwrap());
    }
}
