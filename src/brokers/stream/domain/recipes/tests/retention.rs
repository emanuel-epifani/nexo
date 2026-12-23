use super::*;

#[test]
fn retention_refunds_unconfirmed_suffix_and_stales_receipt() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.retention.max_age_ms = Some(500);
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(
        &conn,
        "s",
        &(1..=5u8).map(|i| keyed(b"a", &[i])).collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx);
    let receipt = page.batches[0].receipt;
    assert_eq!(pending(&conn, &c1.epoch).0, 5);

    let old = ExecCtx {
        now_ms: 1_000,
        ..ctx
    };
    retention_tick(&conn, &old).unwrap();
    assert_eq!(pending(&conn, &c1.epoch), (0, 0));
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            5,
            BatchDisposition::Checkpoint,
            &old
        ),
        Some(BrokerErrorKind::Fenced),
        "retention-invalidated receipt stays fenced"
    );

    publish(&conn, "s", &[keyed(b"a", b"6")], &old).unwrap();
    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &old);
    assert_eq!(seqs(&page.batches[0]), vec![6]);
}

#[test]
fn retention_below_unconfirmed_head_keeps_lease() {
    let mut conn = test_conn();
    let mut config = test_config();
    config.retention.max_age_ms = Some(500);
    let ctx0 = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(&conn, "s", &[keyed(b"a", b"1"), keyed(b"a", b"2")], &ctx0).unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx0);
    let ctx600 = ExecCtx {
        now_ms: 600,
        ..ctx0
    };
    publish(
        &conn,
        "s",
        &[keyed(b"a", b"3"), keyed(b"a", b"4"), keyed(b"a", b"5")],
        &ctx600,
    )
    .unwrap();

    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx600);
    let receipt = page.batches[0].receipt;
    assert_eq!(page.batches[0].messages.len(), 5);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx600
        ),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 3);

    let ctx1000 = ExecCtx {
        now_ms: 1_000,
        ..ctx0
    };
    retention_tick(&conn, &ctx1000).unwrap();
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.state, LaneState::Leased as i64);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            5,
            BatchDisposition::Checkpoint,
            &ctx1000
        ),
        None,
        "only confirmed positions expired — the lease survives"
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
}
