use super::*;

/// A merged update run consumes keyless leases in bulk while keeping
/// per-item outcomes: duplicate and stale receipts are FENCED alone;
/// valid completions drop `pending` and delete the rows.
#[test]
fn update_batches_consumes_keyless_run_with_per_item_outcomes() {
    let conn = test_conn();
    let stream_id = [7u8; 16];
    let group_id = [8u8; 16];
    let epoch_id = [9u8; 16];
    let identity = crate::brokers::stream::domain::message::ConsumerIdentity {
        connection_id: "conn1".to_string(),
        consumer_id: "c1".to_string(),
        epoch: epoch_id,
    };

    exec(
            &conn,
            "INSERT INTO streams VALUES (?1,'s',0,?3,?2,?2,0,0)",
            params![
                stream_id.as_slice(),
                encode_u64(0).as_slice(),
                r#"{"retention":{"max_age_ms":null,"max_bytes":null},"max_ack_pending":1000,"max_ack_pending_bytes":67108864,"ack_wait_ms":30000,"max_deliveries":3}"#
            ],
        )
        .unwrap();
    exec(
        &conn,
        "INSERT INTO stream_keys(stream_id,key_id,key,last_pos,retained_after_pos)
             VALUES (?1,0,'',?2,?2)",
        params![stream_id.as_slice(), encode_u64(0).as_slice()],
    )
    .unwrap();
    conn.execute_batch("BEGIN").unwrap();
    exec(
        &conn,
        "INSERT INTO groups(id,stream_id,name,active_epoch)
             VALUES (?1,?2,'g',?3)",
        params![
            group_id.as_slice(),
            stream_id.as_slice(),
            epoch_id.as_slice()
        ],
    )
    .unwrap();
    exec(
        &conn,
        "INSERT INTO group_epochs(id,group_id,stream_id,start_after_seq,scanned_seq,
                keyless_cursor_pos,keyless_ticket,next_ready_ticket,pending_count,
                max_pending)
             VALUES (?1,?2,?3,?4,?4,?4,0,1,0,100)",
        params![
            epoch_id.as_slice(),
            group_id.as_slice(),
            stream_id.as_slice(),
            encode_u64(0).as_slice()
        ],
    )
    .unwrap();
    conn.execute_batch("COMMIT").unwrap();
    exec(
        &conn,
        "INSERT INTO members(epoch_id,stream_id,group_id,consumer_id,connection_id)
             VALUES (?1,?2,?3,'c1','conn1')",
        params![
            epoch_id.as_slice(),
            stream_id.as_slice(),
            group_id.as_slice()
        ],
    )
    .unwrap();
    for seq in 1..=5u64 {
        exec(
            &conn,
            "INSERT INTO events(stream_id,seq,key_id,key_pos,timestamp_ms,payload,
                    payload_bytes,logical_bytes)
                 VALUES (?1,?2,0,?3,1,X'78',1,1)",
            params![
                stream_id.as_slice(),
                encode_u64(seq).as_slice(),
                encode_u64(seq).as_slice()
            ],
        )
        .unwrap();
    }

    let ctx = ExecCtx {
        now_ms: 1_000,
        fetch_response_bytes: 1 << 20,
    };
    let (reply, _) = match fetch(
        &conn,
        "s",
        "g",
        &identity,
        FetchLimits {
            max_messages: 10,
            max_key_messages: 1,
            max_key_batches: 10,
            max_bytes: 1 << 20,
        },
        &ctx,
    ) {
        Ok(out) => out,
        Err(e) => panic!("fetch failed: {}", e.into_error()),
    };
    let StreamReply::Fetch(page) = reply else {
        panic!("expected a fetch reply")
    };
    assert_eq!(page.batches.len(), 5);
    // The deferred bulk admit actually wrote the lease rows.
    let leased: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM keyless_deliveries WHERE epoch_id=?1 AND state=2",
            [epoch_id.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(leased, 5);

    // Run: [ok 1, dup 1, stale receipt, unknown receipt, ok 3, ok 4, ok 5]
    let done = |receipt: [u8; 16]| BatchUpdate {
        receipt,
        completed: 1,
        disposition: BatchDisposition::Checkpoint,
    };
    let mut run: Vec<BatchUpdate> = vec![
        done(page.batches[0].receipt),
        done(page.batches[0].receipt),
        done([0xAA; 16]),
        done([0xBB; 16]),
    ];
    for b in &page.batches[2..] {
        run.push(done(b.receipt));
    }

    let (outcomes, _) = match update_batches(&conn, "s", "g", &identity, &run, &ctx) {
        Ok(out) => out,
        Err(e) => panic!("update_batches failed: {}", e.into_error()),
    };
    assert_eq!(outcomes.len(), run.len());
    assert!(outcomes[0].is_none());
    assert!(
        outcomes[1].is_some(),
        "second update of a consumed receipt is fenced"
    );
    assert!(outcomes[2].is_some(), "stale receipt is fenced");
    assert!(outcomes[3].is_some(), "unknown receipt is fenced");
    for o in &outcomes[4..] {
        assert!(o.is_none());
    }

    let leased: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM keyless_deliveries WHERE epoch_id=?1 AND state=2",
            [epoch_id.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(leased, 1, "only the stale-receipt lease survives");
    let pending: i64 = conn
        .query_row(
            "SELECT pending_count FROM group_epochs WHERE id=?1",
            [epoch_id.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(pending, 1);
}

#[test]
fn keyed_prefix_checkpoint_is_cumulative_and_idempotent() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &(1..=5u8).map(|i| keyed(b"a", &[i])).collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let c2 = new_member(&mut conn, "s", "g", "connB", &ctx);

    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    let receipt = page.batches[0].receipt;
    assert_eq!(seqs(&page.batches[0]), vec![1, 2, 3, 4, 5]);
    assert_eq!(pending(&conn, &c1.epoch).0, 5);

    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 3);
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.state, LaneState::Leased as i64);
    assert_eq!(lane.lease_acked, 2);
    assert_eq!(lane.cursor_pos, 2);
    assert_eq!(lane.normal_seq, Some(3));
    let stream = require_stream(&conn, "s").unwrap();
    let epoch = load_epoch(&conn, &c1.epoch).unwrap().unwrap();
    assert_eq!(ack_floor(&conn, &epoch, &stream).unwrap(), 2);

    assert!(fetch_page(&conn, "s", &c2, 5, 5, 1, 1 << 20, &ctx)
        .batches
        .is_empty());

    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 3);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            6,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        Some(BrokerErrorKind::InvalidArgument)
    );
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        Some(BrokerErrorKind::InvalidArgument)
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 3);

    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            5,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
    assert!(
        lane_opt(&conn, &c1.epoch, b"a").is_none(),
        "fully drained lane is deleted once the scan covers it"
    );
    let epoch = load_epoch(&conn, &c1.epoch).unwrap().unwrap();
    assert_eq!(ack_floor(&conn, &epoch, &stream).unwrap(), 5);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            5,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        Some(BrokerErrorKind::Fenced)
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
}

#[test]
fn keyed_checkpoint_at_position_max() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    let stream = require_stream(&conn, "s").unwrap();
    conn.execute(
        "INSERT INTO stream_keys(stream_id, key_id, key, last_pos, retained_after_pos)
             VALUES (?1,1,?2,?3,?3)",
        params![
            stream.id.as_slice(),
            b"a".as_slice(),
            encode_u64(u64::MAX - 2).as_slice()
        ],
    )
    .unwrap();
    conn.execute(
        "UPDATE streams SET last_key_id=1 WHERE id=?1",
        params![stream.id.as_slice()],
    )
    .unwrap();
    publish(&conn, "s", &[keyed(b"a", b"1"), keyed(b"a", b"2")], &ctx).unwrap();
    let c = new_member(&mut conn, "s", "g", "conn", &ctx);

    let page = fetch_page(&conn, "s", &c, 4, 4, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![1, 2]);
    let receipt = page.batches[0].receipt;

    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(lane_of(&conn, &c.epoch, b"a").cursor_pos, u64::MAX - 1);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(pending(&conn, &c.epoch).0, 0);
    assert!(
        lane_opt(&conn, &c.epoch, b"a").is_none(),
        "fully drained lane is deleted once the scan covers it"
    );
    let epoch = load_epoch(&conn, &c.epoch).unwrap().unwrap();
    let stream = require_stream(&conn, "s").unwrap();
    assert_eq!(ack_floor(&conn, &epoch, &stream).unwrap(), 2);
}

#[test]
fn keyed_retry_preserves_prefix_and_parks_head() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.max_deliveries = 5;
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(
        &conn,
        "s",
        &(1..=5u8)
            .map(|i| keyed(b"a", &[i]))
            .chain(std::iter::once(keyed(b"b", b"x")))
            .collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);

    let page = fetch_page(&conn, "s", &c1, 6, 5, 2, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 2);
    let a_receipt = page.batches[0].receipt;
    let b_receipt = page.batches[1].receipt;
    assert_eq!(seqs(&page.batches[0]), vec![1, 2, 3, 4, 5]);
    assert_eq!(seqs(&page.batches[1]), vec![6]);
    assert_eq!(pending(&conn, &c1.epoch).0, 6);

    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            b_receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(
        upd(&conn, "s", &c1, a_receipt, 2, BatchDisposition::Retry, &ctx),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.state, LaneState::Waiting as i64);
    assert_eq!(lane.head_pos, Some(3));
    assert_eq!(lane.attempts, 1);
    assert_eq!(lane.cursor_pos, 2);

    assert!(fetch_page(&conn, "s", &c1, 6, 5, 2, 1 << 20, &ctx)
        .batches
        .is_empty());
    expire_leases(&conn, config.ack_wait_ms + 1).unwrap();

    let mut last_receipt = [0u8; 16];
    for _ in 0..4 {
        let retry = fetch_page(&conn, "s", &c1, 6, 5, 2, 1 << 20, &ctx);
        assert_eq!(retry.batches.len(), 1);
        assert_eq!(seqs(&retry.batches[0]), vec![3, 4, 5]);
        last_receipt = retry.batches[0].receipt;
        assert_eq!(
            upd(
                &conn,
                "s",
                &c1,
                last_receipt,
                0,
                BatchDisposition::Retry,
                &ctx
            ),
            None
        );
        let lane = lane_of(&conn, &c1.epoch, b"a");
        if lane.state == LaneState::Waiting as i64 {
            expire_leases(&conn, 2 * (config.ack_wait_ms + 1)).unwrap();
        }
    }
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.state, LaneState::Parked as i64);
    let (first, last): (Vec<u8>, Option<Vec<u8>>) = conn
        .query_row(
            "SELECT first_pos, last_pos FROM dls_ranges WHERE epoch_id=?1",
            [c1.epoch.as_slice()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(decode_u64(&first).unwrap(), 3);
    assert!(last.is_none(), "parked suffix is the open tail range");
    assert!(fetch_page(&conn, "s", &c1, 6, 5, 2, 1 << 20, &ctx)
        .batches
        .is_empty());
    let _ = last_receipt;
}

#[test]
fn keyed_release_redelivers_tail_immediately() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &(1..=5u8).map(|i| keyed(b"a", &[i])).collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let c2 = new_member(&mut conn, "s", "g", "connB", &ctx);

    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx);
    let receipt = page.batches[0].receipt;
    assert_eq!(
        upd(&conn, "s", &c1, receipt, 2, BatchDisposition::Release, &ctx),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.state, LaneState::Ready as i64);
    assert_eq!(lane.attempts, 0, "unstarted head's charge is rolled back");
    assert_eq!(lane.cursor_pos, 2);

    let page = fetch_page(&conn, "s", &c2, 5, 5, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_ne!(page.batches[0].receipt, receipt);
    assert_eq!(seqs(&page.batches[0]), vec![3, 4, 5]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c2,
            page.batches[0].receipt,
            3,
            BatchDisposition::Release,
            &ctx
        ),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
    assert!(
        lane_opt(&conn, &c1.epoch, b"a").is_none(),
        "fully drained lane is deleted once the scan covers it"
    );
}

#[test]
fn keyed_cursor_survives_retry_release_cycles() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let config = test_config();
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
    assert_eq!(
        upd(&conn, "s", &c1, receipt, 2, BatchDisposition::Retry, &ctx),
        None
    );
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.state, LaneState::Waiting as i64);
    assert_eq!(lane.cursor_pos, 2);

    expire_leases(&conn, config.ack_wait_ms + 1).unwrap();
    let page = fetch_page(
        &conn,
        "s",
        &c1,
        5,
        5,
        1,
        1 << 20,
        &ExecCtx {
            now_ms: config.ack_wait_ms + 1,
            ..ctx
        },
    );
    assert_eq!(seqs(&page.batches[0]), vec![3, 4, 5]);
    let receipt = page.batches[0].receipt;

    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            0,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(
        upd(&conn, "s", &c1, receipt, 0, BatchDisposition::Release, &ctx),
        None
    );
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.cursor_pos, 2);

    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![3, 4, 5]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            page.batches[0].receipt,
            3,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
    assert!(
        lane_opt(&conn, &c1.epoch, b"a").is_none(),
        "fully drained lane is deleted once the scan covers it"
    );
    assert!(fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx)
        .batches
        .is_empty());
}

#[test]
fn keyed_lease_expiry_fences_stale_receipt() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 1_000,
        fetch_response_bytes: 1 << 20,
    };
    let config = test_config();
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(
        &conn,
        "s",
        &(1..=3u8).map(|i| keyed(b"a", &[i])).collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let c2 = new_member(&mut conn, "s", "g", "connB", &ctx);

    let page = fetch_page(&conn, "s", &c1, 3, 3, 1, 1 << 20, &ctx);
    let receipt = page.batches[0].receipt;
    assert_eq!(page.lease_ms, config.ack_wait_ms);

    let ctx2 = ExecCtx {
        now_ms: 2_000,
        ..ctx
    };
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            0,
            BatchDisposition::Checkpoint,
            &ctx2
        ),
        None
    );
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.state, LaneState::Leased as i64);
    assert_eq!(
        lane.deadline_ms,
        Some((2_000 + config.ack_wait_ms) as i64),
        "heartbeat renews the deadline"
    );

    let late = ExecCtx {
        now_ms: 2_000 + config.ack_wait_ms + 1,
        ..ctx
    };
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            0,
            BatchDisposition::Checkpoint,
            &late
        ),
        Some(BrokerErrorKind::Fenced)
    );
    expire_leases(&conn, late.now_ms).unwrap();
    let lane = lane_of(&conn, &c1.epoch, b"a");
    assert_eq!(lane.state, LaneState::Ready as i64);
    assert_eq!(pending(&conn, &c1.epoch).0, 0, "expiry refunds the suffix");

    let page = fetch_page(&conn, "s", &c2, 3, 3, 1, 1 << 20, &late);
    assert_eq!(page.batches.len(), 1);
    assert_ne!(page.batches[0].receipt, receipt);
    assert_eq!(seqs(&page.batches[0]), vec![1, 2, 3]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            3,
            BatchDisposition::Checkpoint,
            &late
        ),
        Some(BrokerErrorKind::Fenced),
        "reassigned work cannot be settled by the old receipt"
    );
    let active: Vec<u8> = conn
        .query_row(
            "SELECT g.active_epoch FROM groups g JOIN streams s ON s.id=g.stream_id
                 WHERE s.name='s' AND g.name='g'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(active.as_slice(), c1.epoch.as_slice());
}

#[test]
fn keyed_lease_update_requires_owner() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(&conn, "s", &[keyed(b"a", b"1"), keyed(b"a", b"2")], &ctx).unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let c2 = new_member(&mut conn, "s", "g", "connB", &ctx);

    let page = fetch_page(&conn, "s", &c1, 2, 2, 1, 1 << 20, &ctx);
    let receipt = page.batches[0].receipt;
    assert_eq!(
        upd(
            &conn,
            "s",
            &c2,
            receipt,
            0,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        Some(BrokerErrorKind::Fenced),
        "another member cannot renew the lease"
    );
    assert_eq!(
        upd(
            &conn,
            "s",
            &c2,
            receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        Some(BrokerErrorKind::Fenced),
        "another member cannot confirm the lease"
    );
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
}

#[test]
fn bulk_update_isolates_keyed_failures() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &[
            keyed(b"a", b"1"),
            keyed(b"a", b"2"),
            keyed(b"a", b"3"),
            keyed(b"b", b"4"),
        ],
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let page = fetch_page(&conn, "s", &c1, 4, 3, 2, 1 << 20, &ctx);
    let (a, b) = (page.batches[0].receipt, page.batches[1].receipt);

    let run = vec![
        BatchUpdate {
            receipt: a,
            completed: 3,
            disposition: BatchDisposition::Checkpoint,
        },
        BatchUpdate {
            receipt: [0xAA; 16],
            completed: 1,
            disposition: BatchDisposition::Checkpoint,
        },
        BatchUpdate {
            receipt: b,
            completed: 9,
            disposition: BatchDisposition::Checkpoint,
        },
    ];
    let (outcomes, _) = update_batches(&conn, "s", "g", &c1, &run, &ctx).unwrap();
    assert_eq!(outcomes[0], None);
    assert_eq!(outcomes[1], Some(BrokerErrorKind::Fenced));
    assert_eq!(outcomes[2], Some(BrokerErrorKind::InvalidArgument));
    assert_eq!(
        pending(&conn, &c1.epoch).0,
        1,
        "only A's completion applied"
    );

    assert_eq!(
        upd(&conn, "s", &c1, b, 1, BatchDisposition::Checkpoint, &ctx),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
}

#[test]
fn bulk_update_revisits_same_receipt() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &(1..=5u8)
            .map(|i| keyed(b"a", &[i]))
            .chain(std::iter::once(keyless(b"z")))
            .collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let page = fetch_page(&conn, "s", &c1, 6, 5, 1, 1 << 20, &ctx);
    let keyless_receipt = page
        .batches
        .iter()
        .find(|b| b.messages[0].key.is_empty())
        .unwrap()
        .receipt;
    let a_receipt = page
        .batches
        .iter()
        .find(|b| b.messages[0].key.as_ref() == b"a")
        .unwrap()
        .receipt;

    let run = [2, 2, 5].map(|completed| BatchUpdate {
        receipt: a_receipt,
        completed,
        disposition: BatchDisposition::Checkpoint,
    });
    let (outcomes, _) = update_batches(&conn, "s", "g", &c1, &run, &ctx).unwrap();
    assert_eq!(outcomes, vec![None, None, None]);
    assert!(
        lane_opt(&conn, &c1.epoch, b"a").is_none(),
        "fully drained lane is deleted once the scan covers it"
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 1, "only keyless z remains");

    let run = [
        BatchUpdate {
            receipt: keyless_receipt,
            completed: 0,
            disposition: BatchDisposition::Checkpoint,
        },
        BatchUpdate {
            receipt: keyless_receipt,
            completed: 1,
            disposition: BatchDisposition::Checkpoint,
        },
        BatchUpdate {
            receipt: keyless_receipt,
            completed: 1,
            disposition: BatchDisposition::Checkpoint,
        },
    ];
    let (outcomes, _) = update_batches(&conn, "s", "g", &c1, &run, &ctx).unwrap();
    assert_eq!(
        outcomes,
        vec![None, None, Some(BrokerErrorKind::Fenced)],
        "heartbeat renews, first completion consumes, the duplicate fences"
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 0);

    publish(&conn, "s", &[keyed(b"a", b"6"), keyed(b"a", b"7")], &ctx).unwrap();
    let page = fetch_page(&conn, "s", &c1, 2, 2, 1, 1 << 20, &ctx);
    let a_receipt = page.batches[0].receipt;
    let run = [
        BatchUpdate {
            receipt: a_receipt,
            completed: 9,
            disposition: BatchDisposition::Checkpoint,
        },
        BatchUpdate {
            receipt: a_receipt,
            completed: 2,
            disposition: BatchDisposition::Checkpoint,
        },
    ];
    let (outcomes, _) = update_batches(&conn, "s", "g", &c1, &run, &ctx).unwrap();
    assert_eq!(outcomes, vec![Some(BrokerErrorKind::InvalidArgument), None]);
    assert!(
        lane_opt(&conn, &c1.epoch, b"a").is_none(),
        "revived lane drains and is deleted again"
    );
}

#[test]
fn bulk_update_unknown_receipts_fence_per_item() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);

    let updates: Vec<BatchUpdate> = (0u32..5000)
        .map(|i| {
            let mut receipt = [0u8; 16];
            receipt[..4].copy_from_slice(&i.to_be_bytes());
            BatchUpdate {
                receipt,
                completed: 1,
                disposition: BatchDisposition::Checkpoint,
            }
        })
        .collect();
    let (outcomes, _) = update_batches(&conn, "s", "g", &c1, &updates, &ctx).unwrap();
    assert_eq!(outcomes.len(), 5000);
    assert!(outcomes.iter().all(|o| *o == Some(BrokerErrorKind::Fenced)));
}
