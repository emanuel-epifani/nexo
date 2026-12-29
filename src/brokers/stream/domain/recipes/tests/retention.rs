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

/// An expired keyless lease refunds its pending credits and wakes the
/// group even though no lane transitions into READY; the next fetch sees
/// only the retained fresh event. The keyless source cursor needs no
/// rewrite: its scan seeks the first retained position naturally.
#[test]
fn retention_expired_keyless_lease_refunds_and_wakes() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.retention.max_age_ms = Some(500);
    config.max_ack_pending = 2;
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(&conn, "s", &[keyless(b"z1"), keyless(b"z2")], &ctx).unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);
    let page = fetch_page(&conn, "s", &c, 2, 2, 2, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 2);
    assert_eq!(pending(&conn, &c.epoch).0, 2, "pending is full");

    let late = ExecCtx {
        now_ms: 1_000,
        ..ctx
    };
    publish(&conn, "s", &[keyless(b"z3")], &late).unwrap();
    let (_reply, effects) = retention_tick(&conn, &late).unwrap();
    assert_eq!(pending(&conn, &c.epoch), (0, 0), "expired leases refund credits");
    assert!(
        effects
            .wakes
            .iter()
            .any(|(s, g)| s == "s" && g == "g"),
        "credit refunds must wake waiting fetches"
    );

    let page = fetch_page(&conn, "s", &c, 2, 2, 2, 1 << 20, &late);
    let seqs: Vec<u64> = page.batches.iter().flat_map(seqs).collect();
    assert_eq!(seqs, vec![3], "only the retained fresh event is delivered");
}

/// Retention pages over streams: one slice processes at most 16 and
/// reschedules itself by id until the sweep completes.
#[test]
fn retention_pages_over_streams() {
    let conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.retention.max_age_ms = Some(500);
    for i in 0..20 {
        create_stream_with_config(&conn, &format!("s{i:02}"), &config).unwrap();
        publish(&conn, &format!("s{i:02}"), &[keyless(b"z")], &ctx).unwrap();
    }

    let late = ExecCtx {
        now_ms: 1_000,
        ..ctx
    };
    let (_reply, effects) = retention_tick(&conn, &late).unwrap();
    let remaining: i64 = conn
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(remaining, 4, "one slice expires at most 16 streams");
    assert!(
        effects
            .followups
            .iter()
            .any(|c| matches!(c, Continuation::Retention { .. })),
        "a full page reschedules itself"
    );

    let mut queue: std::collections::VecDeque<Continuation> = effects.followups.into();
    for _ in 0..64 {
        let Some(cont) = queue.pop_front() else { break };
        let (_r, more) = run_continuation(&conn, &cont, &late).unwrap();
        queue.extend(more.followups);
    }
    let remaining: i64 = conn
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(remaining, 0, "followups finish the sweep");
}

#[test]
fn retention_resumes_before_deleting_a_prefix_with_many_packed_leases() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.retention.max_age_ms = Some(500);
    create_stream_with_config(&conn, "s", &config).unwrap();
    let events = [
        keyed(b"a", b"1"),
        keyed(b"b", b"1"),
        keyed(b"c", b"1"),
        keyed(b"a", b"2"),
    ];
    publish(&conn, "s", &events, &ctx).unwrap();
    let mut members = Vec::new();
    for i in 0..=page::MAX_PAGES {
        let group = format!("g{i}");
        let member = new_member(&mut conn, "s", &group, "c", &ctx);
        let limits = FetchLimits {
            max_messages: 4,
            max_key_messages: 2,
            max_key_batches: 2,
            max_bytes: 1 << 20,
        };
        let (reply, _) = fetch(&conn, "s", &group, &member, limits, &ctx).unwrap();
        let StreamReply::Fetch(fetched) = reply else {
            panic!("expected a fetch reply");
        };
        assert_eq!(seqs(&fetched.batches[0]), vec![1, 4]);
        let ack = BatchUpdate {
            receipt: fetched.batches[0].receipt,
            completed: 2,
            disposition: BatchDisposition::Checkpoint,
        };
        let (results, _) = update_batches(&conn, "s", &group, &member, &[ack], &ctx).unwrap();
        assert_eq!(results, vec![None]);
        members.push(member);
    }
    let count = |table: &str| {
        conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let old = ExecCtx { now_ms: 1000, ..ctx };
    let (_, effects) = retention_tick(&conn, &old).unwrap();
    assert_eq!(count("events"), 4);
    assert_eq!(count("lease_pages"), 1);
    assert_eq!(count("ack_blocks"), members.len() as i64);
    assert!(matches!(effects.followups.as_slice(), [Continuation::Retention { after: None }]));
    run_continuation(&conn, &effects.followups[0], &old).unwrap();
    for table in ["events", "lease_pages", "ack_blocks"] {
        assert_eq!(count(table), 0);
    }
    for member in members {
        assert_eq!(pending(&conn, &member.epoch), (0, 0));
    }
}
