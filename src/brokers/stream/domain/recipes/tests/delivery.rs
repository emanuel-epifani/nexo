use super::*;

#[test]
fn keyed_batches_interleave_keys_and_isolate_leases() {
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
            keyed(b"b", b"2"),
            keyed(b"a", b"3"),
            keyed(b"b", b"4"),
            keyed(b"a", b"5"),
        ],
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let c2 = new_member(&mut conn, "s", "g", "connB", &ctx);

    let page = fetch_page(&conn, "s", &c1, 5, 3, 2, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 2);
    assert!(page.batches[0]
        .messages
        .iter()
        .all(|m| m.key.as_ref() == b"a"));
    assert_eq!(seqs(&page.batches[0]), vec![1, 3, 5]);
    assert!(page.batches[1]
        .messages
        .iter()
        .all(|m| m.key.as_ref() == b"b"));
    assert_eq!(seqs(&page.batches[1]), vec![2, 4]);

    let other = fetch_page(&conn, "s", &c2, 5, 3, 2, 1 << 20, &ctx);
    assert!(other.batches.is_empty());

    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            page.batches[1].receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(pending(&conn, &c1.epoch).0, 3);
    let other = fetch_page(&conn, "s", &c2, 5, 3, 2, 1 << 20, &ctx);
    assert!(other.batches.is_empty());
}

#[test]
fn seek_supersedes_active_batch_epoch() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(&conn, "s", &[keyed(b"a", b"1"), keyed(b"a", b"2")], &ctx).unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let page = fetch_page(&conn, "s", &c1, 2, 2, 1, 1 << 20, &ctx);
    let receipt = page.batches[0].receipt;
    assert_eq!(pending(&conn, &c1.epoch).0, 2);

    let seek_effects = {
        let tx = conn.transaction().unwrap();
        let (_r, effects) = seek(&tx, "s", "g", &SeekTarget::Beginning, &ctx).unwrap();
        tx.commit().unwrap();
        effects
    };
    let mut queue: std::collections::VecDeque<Continuation> = seek_effects.followups.into();
    while let Some(c) = queue.pop_front() {
        let (_r, more) = run_continuation(&conn, &c, &ctx).unwrap();
        queue.extend(more.followups);
    }

    let err = update_batches(
        &conn,
        "s",
        "g",
        &c1,
        &[BatchUpdate {
            receipt,
            completed: 2,
            disposition: BatchDisposition::Checkpoint,
        }],
        &ctx,
    )
    .unwrap_err();
    match err {
        CmdError::Expected(e) => assert_eq!(e.kind, BrokerErrorKind::Fenced),
        other => panic!("expected a fenced epoch error, got {other:?}"),
    }
    let c1b = new_member(&mut conn, "s", "g", "connA2", &ctx);
    assert_ne!(c1b.epoch, c1.epoch);
    assert_eq!(pending(&conn, &c1b.epoch).0, 0);
    let page = fetch_page(&conn, "s", &c1b, 2, 2, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![1, 2]);
}

#[test]
fn replay_intents_are_singleton_and_preserve_cursor() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.max_deliveries = 1;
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
    assert_eq!(
        lane_of(&conn, &c1.epoch, b"a").state,
        LaneState::Parked as i64
    );

    dls_point_op(&conn, "s", "g", 3, true).unwrap();
    dls_point_op(&conn, "s", "g", 4, true).unwrap();
    purge_dls(&conn, "s", "g").unwrap();

    let intents = |conn: &Connection| -> Vec<u64> {
        query_vec(
            conn,
            "SELECT key_pos FROM replay_intents WHERE epoch_id=?1 ORDER BY key_pos",
            [c1.epoch.as_slice()],
            |r| blob8(r, 0, "key_pos"),
            "Cannot list replay intents",
        )
        .unwrap()
    };
    assert_eq!(intents(&conn), vec![3, 4]);
    let tail: u64 = conn
        .query_row(
            "SELECT last_pos FROM stream_keys k JOIN streams s ON s.id=k.stream_id
                 WHERE s.name='s' AND k.key=?1",
            [b"a".as_slice()],
            |r| r.get::<_, Vec<u8>>(0),
        )
        .map(|b| decode_u64(&b).unwrap())
        .unwrap();
    assert_eq!(
        lane_of(&conn, &c1.epoch, b"a").cursor_pos,
        tail,
        "unpark anchors the cursor at the parked tail"
    );
    assert_eq!(lane_of(&conn, &c1.epoch, b"a").has_replay, 1);

    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![3]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(
        intents(&conn),
        vec![4],
        "consuming one intent must not delete the other"
    );
    assert_eq!(
        lane_of(&conn, &c1.epoch, b"a").cursor_pos,
        tail,
        "replays never rewind the original cursor"
    );
    assert_eq!(lane_of(&conn, &c1.epoch, b"a").has_replay, 1);

    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![4]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );

    publish(&conn, "s", &[keyed(b"a", b"6")], &ctx).unwrap();
    let page = fetch_page(&conn, "s", &c1, 5, 5, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![6]);
}

#[test]
fn keyed_fairness_caps_and_mixed_keyless() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.max_ack_pending = 4;
    create_stream_with_config(&conn, "s", &config).unwrap();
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

    let page = fetch_page(&conn, "s", &c1, 10, 100, 3, 1 << 20, &ctx);
    assert_eq!(pending(&conn, &c1.epoch).0, 3);
    let per_key: Vec<(Bytes, usize)> = page
        .batches
        .iter()
        .map(|b| (b.messages[0].key.clone(), b.messages.len()))
        .collect();
    assert_eq!(per_key[0], (Bytes::new(), 1));
    assert!(per_key.contains(&(Bytes::from_static(b"a"), 2)));
    let a_receipt = page
        .batches
        .iter()
        .find(|b| b.messages[0].key.as_ref() == b"a")
        .unwrap()
        .receipt;

    publish(
        &conn,
        "s",
        &(1..=3u8)
            .map(|i| keyed(b"b", &[0x80 + i]))
            .collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let page = fetch_page(&conn, "s", &c1, 10, 100, 3, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1, "B must be served while A is held");
    assert!(page.batches[0]
        .messages
        .iter()
        .all(|m| m.key.as_ref() == b"b"));
    assert_eq!(seqs(&page.batches[0]), vec![7]);
    assert_eq!(pending(&conn, &c1.epoch).0, 4);
    assert!(fetch_page(&conn, "s", &c1, 10, 100, 3, 1 << 20, &ctx)
        .batches
        .is_empty());

    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            a_receipt,
            2,
            BatchDisposition::Release,
            &ctx
        ),
        None
    );
    let page = fetch_page(&conn, "s", &c1, 10, 100, 3, 1 << 20, &ctx);
    let sizes: Vec<usize> = page.batches.iter().map(|b| b.messages.len()).collect();
    assert!(
        sizes.iter().all(|&n| n <= 2),
        "per-key grant holds: {sizes:?}"
    );

    let g2 = new_member(&mut conn, "s", "g2", "connC", &ctx);
    let one_batch =
        FETCH_PAGE_HEADER_BYTES + fetch_batch_header_bytes(1) + fetch_event_encoded_bytes(1);
    let (reply, _) = fetch(
        &conn,
        "s",
        "g2",
        &g2,
        FetchLimits {
            max_messages: 10,
            max_key_messages: 100,
            max_key_batches: 3,
            max_bytes: one_batch as usize,
        },
        &ctx,
    )
    .unwrap();
    let StreamReply::Fetch(page) = reply else {
        panic!("expected a fetch page")
    };
    let total: u64 = FETCH_PAGE_HEADER_BYTES
        + page
            .batches
            .iter()
            .map(|b| {
                fetch_batch_header_bytes(b.messages[0].key.len())
                    + b.messages
                        .iter()
                        .map(|m| fetch_event_encoded_bytes(m.payload.len()))
                        .sum::<u64>()
            })
            .sum::<u64>();
    assert!(total <= one_batch, "response never exceeds the budget");
    assert_eq!(page.batches.len(), 1);
    assert_eq!(page.batches[0].messages.len(), 1);
    assert_eq!(page.batches[0].messages[0].payload.as_ref(), b"z");
}

#[test]
fn keyless_byte_budget_never_skips_unassigned_event() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &[keyless(b"a"), keyless(&[b'b'; 100]), keyless(b"c")],
        &ctx,
    )
    .unwrap();
    let c = new_member(&mut conn, "s", "g", "conn", &ctx);

    let first = fetch_page(&conn, "s", &c, 3, 1, 0, 100, &ctx);
    let first_seqs: Vec<u64> = first.batches.iter().flat_map(seqs).collect();
    assert_eq!(first_seqs, vec![1]);
    let second = fetch_page(&conn, "s", &c, 3, 1, 0, 512, &ctx);
    let second_seqs: Vec<u64> = second.batches.iter().flat_map(seqs).collect();
    assert_eq!(second_seqs, vec![2, 3]);
}

#[test]
fn fetch_bulk_payloads_preserve_many_keys_and_keyless() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    let keys: Vec<Vec<u8>> = (0..32u8).map(|i| vec![0xC0, i, 0x5A, 0x7F]).collect();
    let mut items: Vec<PubItem> = keys
        .iter()
        .enumerate()
        .map(|(i, k)| keyed(k, format!("payload-{i}").as_bytes()))
        .collect();
    items.push(keyless(b"free-a"));
    items.push(keyless(b"free-b"));
    publish(&conn, "s", &items, &ctx).unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);

    let page = fetch_page(&conn, "s", &c1, 64, 32, 32, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 34);
    let mut seen: std::collections::HashMap<u64, (Vec<u8>, Vec<u8>)> =
        std::collections::HashMap::new();
    for batch in &page.batches {
        assert_eq!(batch.messages.len(), 1);
        let m = &batch.messages[0];
        assert!(seen
            .insert(m.seq, (m.key.to_vec(), m.payload.to_vec()))
            .is_none());
    }
    for (i, key) in keys.iter().enumerate() {
        let (k, p) = seen.get(&(i as u64 + 1)).expect("keyed event");
        assert_eq!(k, key);
        assert_eq!(p, format!("payload-{i}").as_bytes());
    }
    let (k, p) = seen.get(&33).expect("keyless event");
    assert!(k.is_empty());
    assert_eq!(p, b"free-a");
    let (k, p) = seen.get(&34).expect("keyless event");
    assert!(k.is_empty());
    assert_eq!(p, b"free-b");

    let updates: Vec<BatchUpdate> = page
        .batches
        .iter()
        .map(|b| BatchUpdate {
            receipt: b.receipt,
            completed: 1,
            disposition: BatchDisposition::Checkpoint,
        })
        .collect();
    let (outcomes, _) = update_batches(&conn, "s", "g", &c1, &updates, &ctx).unwrap();
    assert!(outcomes.iter().all(|o| o.is_none()));
    assert_eq!(pending(&conn, &c1.epoch).0, 0);
    let stream = require_stream(&conn, "s").unwrap();
    let epoch = load_epoch(&conn, &c1.epoch).unwrap().unwrap();
    assert_eq!(ack_floor(&conn, &epoch, &stream).unwrap(), 34);
}

#[test]
fn bulk_keyless_completions_delete_in_one_run() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &(0u8..100).map(|i| keyless(&[i])).collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let page = fetch_page(&conn, "s", &c1, 100, 1, 0, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 100);
    let updates: Vec<BatchUpdate> = page
        .batches
        .iter()
        .map(|b| BatchUpdate {
            receipt: b.receipt,
            completed: 1,
            disposition: BatchDisposition::Checkpoint,
        })
        .collect();
    let (outcomes, _) = update_batches(&conn, "s", "g", &c1, &updates, &ctx).unwrap();
    assert_eq!(outcomes.len(), 100);
    assert!(outcomes.iter().all(|o| o.is_none()));
    assert_eq!(pending(&conn, &c1.epoch), (0, 0));
    let left: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM keyless_deliveries WHERE epoch_id=?1",
            [c1.epoch.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(left, 0);
}

#[test]
fn dormant_members_materialize_nothing_on_publish() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    // Two dormant members: one plain join, one seeked — neither ever fetches
    // before the publish.
    let dormant = new_member(&mut conn, "s", "g", "connDormant", &ctx);
    {
        let tx = conn.transaction().unwrap();
        join(&tx, "s", "g2", "connS", &ctx).unwrap();
        seek(&tx, "s", "g2", &SeekTarget::Beginning, &ctx).unwrap();
        tx.commit().unwrap();
    }
    publish(&conn, "s", &[keyed(b"a", b"1"), keyless(b"z")], &ctx).unwrap();
    let lanes: i64 = conn
        .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(lanes, 0, "publish alone must not materialize lanes");

    let page = fetch_page(&conn, "s", &dormant, 2, 1, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 2);
    for batch in &page.batches {
        assert_eq!(
            upd(
                &conn,
                "s",
                &dormant,
                batch.receipt,
                1,
                BatchDisposition::Checkpoint,
                &ctx
            ),
            None
        );
    }
    let lanes: i64 = conn
        .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(lanes, 0, "drained lanes leave no rows behind");
}

#[test]
fn confirmation_ahead_of_scan_marks_only_confirmed_sequences() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    // A1 B1 A2: with one keyed batch per fetch the scan cannot represent B
    // on the first pass, but batch growth still pulls A2 into A's lease.
    publish(
        &conn,
        "s",
        &[keyed(b"a", b"1"), keyed(b"b", b"1"), keyed(b"a", b"2")],
        &ctx,
    )
    .unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    let page = fetch_page(&conn, "s", &c, 2, 2, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![1, 3], "A1 and A2 batch together");
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            page.batches[0].receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    let epoch = load_epoch(&conn, &c.epoch).unwrap().unwrap();
    let mut marks = bits::Marks::default();
    assert!(marks.has(&conn, &epoch, 3).unwrap());
    assert!(!marks.has(&conn, &epoch, 2).unwrap());
    assert!(lane_opt(&conn, &c.epoch, b"a").is_none());
    assert_eq!(
        ack_floor(&conn, &epoch, &require_stream(&conn, "s").unwrap()).unwrap(),
        1
    );

    publish(&conn, "s", &[keyed(b"a", b"3")], &ctx).unwrap();

    // Next fetch discovers B before the marked A2; A3 is still beyond the scan.
    let page = fetch_page(&conn, "s", &c, 2, 2, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![2], "only B1 is due");
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );

    let page = fetch_page(&conn, "s", &c, 2, 2, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![4], "A3 exactly once");
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );

    assert!(fetch_page(&conn, "s", &c, 2, 2, 1, 1 << 20, &ctx)
        .batches
        .is_empty());
    let rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM key_lanes WHERE epoch_id=?1",
            [c.epoch.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 0, "no lane rows survive the full drain");
    let epoch = load_epoch(&conn, &c.epoch).unwrap().unwrap();
    let stream = require_stream(&conn, "s").unwrap();
    assert_eq!(ack_floor(&conn, &epoch, &stream).unwrap(), 4);
}

#[test]
fn parked_lane_covers_unseen_publish_and_purge_releases_only_new_work() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.max_deliveries = 1;
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(&conn, "s", &[keyed(b"a", b"1")], &ctx).unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    let page = fetch_page(&conn, "s", &c, 1, 1, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![1]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            page.batches[0].receipt,
            0,
            BatchDisposition::Retry,
            &ctx
        ),
        None
    );
    assert_eq!(
        lane_of(&conn, &c.epoch, b"a").state,
        LaneState::Parked as i64
    );

    // A2 is published after the scan watermark passed: it joins the parked
    // open tail range without creating any lane row or redelivery.
    publish(&conn, "s", &[keyed(b"a", b"2")], &ctx).unwrap();
    let (reply, _) = peek_dls(&conn, "s", "g", 10, 0).unwrap();
    let StreamReply::DlsEntries(entries) = reply else {
        panic!("expected dls entries")
    };
    assert_eq!(
        entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![1, 2],
        "peek covers the unseen publish inside the open tail range"
    );
    purge_dls(&conn, "s", "g").unwrap();
    publish(&conn, "s", &[keyed(b"a", b"3")], &ctx).unwrap();
    let page = fetch_page(&conn, "s", &c, 2, 2, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![3], "only post-purge work is due");
}

/// Regression for the sparse-lane leak: two full cycles of 1,100 distinct
/// keys must drain completely — after the final ACK no state=0 fence rows
/// may survive, without any extra poll. Batch growth across scan slices
/// used to re-enqueue work beyond the watermark, pinning one row per key.
#[test]
fn sparse_keys_leave_no_lane_rows_after_full_drain() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    let keys: Vec<Vec<u8>> = (0..1100u32).map(|i| i.to_be_bytes().to_vec()).collect();
    for cycle in 0..2u8 {
        for chunk in keys.chunks(256) {
            publish(
                &conn,
                "s",
                &chunk
                    .iter()
                    .map(|k| PubItem {
                        key: Bytes::copy_from_slice(k),
                        payload: Bytes::copy_from_slice(&[cycle]),
                    })
                    .collect::<Vec<_>>(),
                &ctx,
            )
            .unwrap();
        }
    }
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    let mut seen: Vec<u64> = Vec::new();
    while seen.len() < 2200 {
        let page = fetch_page(&conn, "s", &c, 128, 32, 128, 1 << 20, &ctx);
        assert!(!page.batches.is_empty(), "fetch stalled at {}", seen.len());
        let run: Vec<BatchUpdate> = page
            .batches
            .iter()
            .map(|b| {
                seen.extend(b.messages.iter().map(|m| m.seq));
                BatchUpdate {
                    receipt: b.receipt,
                    completed: b.messages.len() as u32,
                    disposition: BatchDisposition::Checkpoint,
                }
            })
            .collect();
        let (outcomes, _) = update_batches(&conn, "s", "g", &c, &run, &ctx).unwrap();
        assert!(outcomes.iter().all(|o| o.is_none()));
    }
    let mut sorted = seen.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=2200).collect::<Vec<_>>(), "every event exactly once");
    let rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0, "no lane rows survive the final ACK");
}

/// A sparse fence whose guarded events expired is retired by retention, and
/// post-expiry publishes are discovered exactly once.
#[test]
fn retention_retires_empty_scan_fences() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.retention.max_age_ms = Some(100);
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(
        &conn,
        "s",
        &[keyed(b"a", b"1"), keyed(b"b", b"1"), keyed(b"a", b"2")],
        &ctx,
    )
    .unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    // Fetch A1+A2 in one batch (limit 1 keyed batch), ack both: the cursor
    // resolves A2 ahead of the scan watermark, leaving a state=0 fence.
    let page = fetch_page(&conn, "s", &c, 2, 2, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![1, 3]);
    // A partial checkpoint materializes this lease in the ordinary lane path.
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            page.batches[0].receipt,
            2,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(
        lane_of(&conn, &c.epoch, b"a").state,
        LaneState::Empty as i64,
        "ahead-of-scan resolution leaves a sparse fence"
    );

    // A3 lands much later, so the age cutoff expires only the original
    // prefix and keeps it.
    let late = ExecCtx {
        now_ms: 1_000,
        ..ctx
    };
    publish(&conn, "s", &[keyed(b"a", b"3")], &late).unwrap();
    retention_tick(&conn, &late).unwrap();

    assert!(
        lane_opt(&conn, &c.epoch, b"a").is_none(),
        "retention retires the expired empty fence"
    );
    let page = fetch_page(&conn, "s", &c, 2, 2, 1, 1 << 20, &ctx);
    let a3: Vec<u64> = page
        .batches
        .iter()
        .flat_map(seqs)
        .filter(|s| *s == 4)
        .collect();
    assert_eq!(a3.len(), 1, "A3 delivered exactly once");
}

/// Span-skip: a long contiguous run of one locked key is crossed in a
/// single slice once 32 consecutive rows prove the key — equal seq/pos
/// deltas at the endpoints rule out interleaving — instead of being walked
/// row by row. An interleaved foreign key breaks the proof and the scan
/// falls back to normal slicing.
#[test]
fn discovery_skips_proven_contiguous_locked_spans() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(&conn, "s", &[keyed(b"a", b"1")], &ctx).unwrap();
    let slow = new_member(&mut conn, "s", "g", "connSlow", &ctx);
    let fast = new_member(&mut conn, "s", "g", "connFast", &ctx);
    // Hold A1: the lane stays leased for the whole scan.
    let page = fetch_page(&conn, "s", &slow, 1, 1, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![1]);
    let held = page.batches[0].receipt;

    publish(
        &conn,
        "s",
        &(0..1400).map(|_| keyed(b"a", b"x")).collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    publish(&conn, "s", &[keyed(b"b", b"1")], &ctx).unwrap();
    // Layout: A at seqs 1..=1401, B at 1402.

    let fetch_direct = |conn: &Connection, id: &ConsumerIdentity| {
        fetch(
            conn,
            "s",
            "g",
            id,
            FetchLimits {
                max_messages: 10,
                max_key_messages: 1,
                max_key_batches: 1,
                max_bytes: 1 << 20,
            },
            &ctx,
        )
        .unwrap()
    };
    let (reply, fx) = fetch_direct(&conn, &fast);
    let StreamReply::Fetch(page) = reply else {
        panic!("expected a fetch page")
    };
    assert!(page.batches.is_empty(), "B is not yet represented");
    assert_eq!(
        fx.scan_more,
        Some((1401, 1402)),
        "the contiguous locked span is crossed in one slice"
    );

    let (reply, _fx) = fetch_direct(&conn, &fast);
    let StreamReply::Fetch(page) = reply else {
        panic!("expected a fetch page")
    };
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![1402], "B delivered after the jump");
    assert_eq!(
        upd(
            &conn,
            "s",
            &fast,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    // Release the held prefix: A resumes in order from position 2.
    assert_eq!(
        upd(&conn, "s", &slow, held, 1, BatchDisposition::Checkpoint, &ctx),
        None
    );
    let page = fetch_page(&conn, "s", &slow, 1, 1, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![2], "A2 follows the confirmed prefix");
}

#[test]
fn discovery_does_not_jump_interleaved_spans() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(&conn, "s", &[keyed(b"a", b"1")], &ctx).unwrap();
    let slow = new_member(&mut conn, "s", "g", "connSlow", &ctx);
    let fast = new_member(&mut conn, "s", "g", "connFast", &ctx);
    let page = fetch_page(&conn, "s", &slow, 1, 1, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![1]);

    // A at seqs 2..=100, B at 101, then 1,400 more A: the foreign row inside
    // the span breaks the delta proof, so no jump may occur.
    publish(
        &conn,
        "s",
        &(0..99).map(|_| keyed(b"a", b"x")).collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    publish(&conn, "s", &[keyed(b"b", b"1")], &ctx).unwrap();
    publish(
        &conn,
        "s",
        &(0..1400).map(|_| keyed(b"a", b"y")).collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();

    let (reply, fx) = fetch(
        &conn,
        "s",
        "g",
        &fast,
        FetchLimits {
            max_messages: 10,
            max_key_messages: 1,
            max_key_batches: 1,
            max_bytes: 1 << 20,
        },
        &ctx,
    )
    .unwrap();
    let StreamReply::Fetch(page) = reply else {
        panic!("expected a fetch page")
    };
    assert_eq!(page.batches.len(), 1);
    assert_eq!(
        seqs(&page.batches[0]),
        vec![101],
        "B is discovered by the normal walk, never skipped"
    );
    assert!(
        fx.scan_more.is_none(),
        "the scan stops cleanly after representing work"
    );
}

/// A re-failed replay parks the whole key: the singleton covers the failed
/// position and the open tail range every later original, so nothing
/// unconfirmed can be skipped silently. Replays and deletes then resolve
/// pointwise without duplicating originals.
#[test]
fn replay_park_covers_later_originals() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.max_deliveries = 1;
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(&conn, "s", &[keyed(b"a", b"1")], &ctx).unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    let peek_seqs = |conn: &Connection| -> Vec<u64> {
        let (reply, _) = peek_dls(conn, "s", "g", 20, 0).unwrap();
        let StreamReply::DlsEntries(entries) = reply else {
            panic!("expected dls entries")
        };
        entries.iter().map(|e| e.seq).collect()
    };

    // A1 fails once: parked with the open tail range.
    let page = fetch_page(&conn, "s", &c, 1, 1, 1, 1 << 20, &ctx);
    assert_eq!(
        upd(&conn, "s", &c, page.batches[0].receipt, 0, BatchDisposition::Retry, &ctx),
        None
    );
    assert_eq!(lane_of(&conn, &c.epoch, b"a").state, LaneState::Parked as i64);

    // Replay it, lease the replay, publish A2, fail the replay again.
    dls_point_op(&conn, "s", "g", 1, true).unwrap();
    let page = fetch_page(&conn, "s", &c, 1, 1, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![1], "replay redelivers the singleton");
    publish(&conn, "s", &[keyed(b"a", b"2")], &ctx).unwrap();
    assert_eq!(
        upd(&conn, "s", &c, page.batches[0].receipt, 0, BatchDisposition::Retry, &ctx),
        None
    );
    assert_eq!(lane_of(&conn, &c.epoch, b"a").state, LaneState::Parked as i64);

    publish(&conn, "s", &[keyed(b"a", b"3")], &ctx).unwrap();
    assert_eq!(
        peek_seqs(&conn),
        vec![1, 2, 3],
        "the open tail range covers every later original"
    );
    assert!(fetch_page(&conn, "s", &c, 3, 3, 1, 1 << 20, &ctx)
        .batches
        .is_empty());

    // Deleting the singleton leaves the key parked on the open range.
    dls_point_op(&conn, "s", "g", 1, false).unwrap();
    assert_eq!(lane_of(&conn, &c.epoch, b"a").state, LaneState::Parked as i64);
    assert_eq!(peek_seqs(&conn), vec![2, 3]);

    // Replay 2, delete 3: the replay resumes alone — no original duplicate.
    dls_point_op(&conn, "s", "g", 2, true).unwrap();
    dls_point_op(&conn, "s", "g", 3, false).unwrap();
    let page = fetch_page(&conn, "s", &c, 3, 3, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![2], "only the replay is due");
    assert_eq!(
        upd(&conn, "s", &c, page.batches[0].receipt, 1, BatchDisposition::Checkpoint, &ctx),
        None
    );
    assert!(fetch_page(&conn, "s", &c, 3, 3, 1, 1 << 20, &ctx)
        .batches
        .is_empty());

    // New originals flow again once the park is fully resolved.
    publish(&conn, "s", &[keyed(b"a", b"4")], &ctx).unwrap();
    let page = fetch_page(&conn, "s", &c, 1, 1, 1, 1 << 20, &ctx);
    assert_eq!(seqs(&page.batches[0]), vec![4], "A4 deliverable after resolution");
}

fn sparse_backlog_items(others: u32) -> Vec<PubItem> {
    let mut items = vec![keyed(b"a", b"a1")];
    items.extend((0..others).map(|i| PubItem {
        key: Bytes::copy_from_slice(&i.to_be_bytes()),
        payload: Bytes::from_static(b"x"),
    }));
    items.push(keyed(b"a", b"a2"));
    items.push(keyed(b"a", b"a3"));
    items
}

fn drain_exactly(
    conn: &Connection,
    name: &str,
    identity: &ConsumerIdentity,
    expected: Vec<u64>,
    ctx: &ExecCtx,
) -> Vec<u64> {
    let mut seen = Vec::new();
    while seen.len() < expected.len() {
        let page = fetch_page(conn, name, identity, 128, 32, 128, 1 << 20, ctx);
        assert!(!page.batches.is_empty(), "fetch stalled at {}", seen.len());
        let updates: Vec<BatchUpdate> = page
            .batches
            .iter()
            .map(|batch| {
                seen.extend(batch.messages.iter().map(|message| message.seq));
                BatchUpdate {
                    receipt: batch.receipt,
                    completed: batch.messages.len() as u32,
                    disposition: BatchDisposition::Checkpoint,
                }
            })
            .collect();
        let (outcomes, _) = update_batches(conn, name, "g", identity, &updates, ctx).unwrap();
        assert!(outcomes.iter().all(|outcome| outcome.is_none()));
    }
    let mut sorted = seen.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, expected, "every event exactly once");
    seen
}

#[test]
fn partial_retry_ahead_of_scan_resumes_once() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let config = test_config();
    create_stream_with_config(&conn, "s", &config).unwrap();
    publish(&conn, "s", &sparse_backlog_items(2100), &ctx).unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    let page = fetch_page(&conn, "s", &c, 3, 3, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![1, 2102, 2103]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            page.batches[0].receipt,
            1,
            BatchDisposition::Retry,
            &ctx
        ),
        None
    );
    let lane = lane_of(&conn, &c.epoch, b"a");
    assert_eq!(lane.state, LaneState::Waiting as i64);
    assert_eq!(lane.head_seq, Some(2102));
    assert_eq!(lane.head_pos, Some(2));
    let epoch = load_epoch(&conn, &c.epoch).unwrap().unwrap();
    assert!(epoch.scanned_seq < 2102);

    let seen = drain_exactly(&conn, "s", &c, (2..=2101).collect(), &ctx);
    assert!(seen.iter().all(|seq| ![1, 2102, 2103].contains(seq)));

    let late = ExecCtx {
        now_ms: config.ack_wait_ms + 1,
        ..ctx
    };
    expire_leases(&conn, late.now_ms).unwrap();
    let page = fetch_page(&conn, "s", &c, 2, 2, 1, 1 << 20, &late);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![2102, 2103]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c,
            page.batches[0].receipt,
            2,
            BatchDisposition::Checkpoint,
            &late
        ),
        None
    );
    let rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0);
    let epoch = load_epoch(&conn, &c.epoch).unwrap().unwrap();
    let stream = require_stream(&conn, "s").unwrap();
    assert_eq!(ack_floor(&conn, &epoch, &stream).unwrap(), 2103);
}

#[test]
fn disconnect_ahead_of_scan_releases_suffix_once() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(&conn, "s", &sparse_backlog_items(2100), &ctx).unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);

    let page = fetch_page(&conn, "s", &c1, 3, 3, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![1, 2102, 2103]);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    let (reply, _) = disconnect(&conn, "connA").unwrap();
    assert!(matches!(reply, StreamReply::Unit));

    let c2 = new_member(&mut conn, "s", "g", "connB", &ctx);
    let seen = drain_exactly(&conn, "s", &c2, (2..=2103).collect(), &ctx);
    let a2 = seen.iter().position(|seq| *seq == 2102).unwrap();
    let a3 = seen.iter().position(|seq| *seq == 2103).unwrap();
    assert!(a2 < a3, "A2 must be delivered before A3");
    let rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0);
}

#[test]
fn singleton_keys_still_fill_the_page() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &(0..100u32)
            .map(|i| PubItem {
                key: Bytes::copy_from_slice(&i.to_be_bytes()),
                payload: Bytes::from_static(b"x"),
            })
            .collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    let page = fetch_page(&conn, "s", &c, 32, 32, 32, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 32);
    assert!(page.batches.iter().all(|batch| batch.messages.len() == 1));
}

#[test]
fn keyless_work_is_not_starved_by_deep_keys() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    let mut items = Vec::new();
    for round in 0..50u8 {
        for key in 0..8u8 {
            items.push(keyed(&[key], &[round]));
        }
        items.push(keyless(&[round]));
    }
    publish(&conn, "s", &items, &ctx).unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    let mut seen = Vec::new();
    let mut keyless_in_first_two_pages = false;
    for page_index in 0..100 {
        let page = fetch_page(&conn, "s", &c, 32, 32, 16, 1 << 20, &ctx);
        assert!(!page.batches.is_empty(), "fetch stalled at {}", seen.len());
        if page_index < 2
            && page
                .batches
                .iter()
                .any(|batch| batch.messages.iter().any(|message| message.key.is_empty()))
        {
            keyless_in_first_two_pages = true;
        }
        let updates: Vec<BatchUpdate> = page
            .batches
            .iter()
            .map(|batch| {
                seen.extend(batch.messages.iter().map(|message| message.seq));
                BatchUpdate {
                    receipt: batch.receipt,
                    completed: batch.messages.len() as u32,
                    disposition: BatchDisposition::Checkpoint,
                }
            })
            .collect();
        let (outcomes, _) = update_batches(&conn, "s", "g", &c, &updates, &ctx).unwrap();
        assert!(outcomes.iter().all(|outcome| outcome.is_none()));
        if seen.len() == 450 {
            break;
        }
    }
    let mut sorted = seen.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=450).collect::<Vec<u64>>(), "every event exactly once");
    assert!(
        keyless_in_first_two_pages,
        "no keyless event appeared within the first two pages"
    );
}

#[test]
fn idle_polls_retire_confirmed_markers() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    let mut items = Vec::new();
    for key in 0..3000u32 {
        items.push(PubItem {
            key: Bytes::copy_from_slice(&key.to_be_bytes()),
            payload: Bytes::from_static(b"first"),
        });
    }
    for key in 0..3000u32 {
        items.push(PubItem {
            key: Bytes::copy_from_slice(&key.to_be_bytes()),
            payload: Bytes::from_static(b"second"),
        });
    }
    publish(&conn, "s", &items, &ctx).unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);

    let mut seen = Vec::new();
    while seen.len() < 6000 {
        let page = fetch_page(&conn, "s", &c, 512, 512, 512, 1 << 20, &ctx);
        assert!(!page.batches.is_empty(), "fetch stalled at {}", seen.len());
        let updates: Vec<BatchUpdate> = page
            .batches
            .iter()
            .map(|batch| {
                seen.extend(batch.messages.iter().map(|message| message.seq));
                BatchUpdate {
                    receipt: batch.receipt,
                    completed: batch.messages.len() as u32,
                    disposition: BatchDisposition::Checkpoint,
                }
            })
            .collect();
        let (outcomes, _) = update_batches(&conn, "s", "g", &c, &updates, &ctx).unwrap();
        assert!(outcomes.iter().all(|outcome| outcome.is_none()));
    }
    let mut sorted = seen.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=6000).collect::<Vec<u64>>(), "every event exactly once");

    let lane_count = |conn: &Connection| -> i64 {
        conn.query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
            .unwrap()
    };
    for _ in 0..20 {
        if lane_count(&conn) == 0 {
            break;
        }
        let page = fetch_page(&conn, "s", &c, 512, 512, 512, 1 << 20, &ctx);
        assert!(page.batches.is_empty(), "confirmed event redelivered");
    }
    assert_eq!(lane_count(&conn), 0);
    let epoch = load_epoch(&conn, &c.epoch).unwrap().unwrap();
    let stream = require_stream(&conn, "s").unwrap();
    assert_eq!(ack_floor(&conn, &epoch, &stream).unwrap(), 6000);
}


/// A fresh head not selected by the current fetch (reserved backlog)
/// must be materialized as READY and delivered exactly once later.
#[test]
fn direct_claim_unselected_fresh_is_ready_later() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &[keyed(b"a", b"1"), keyed(b"a", b"2"), keyed(b"b", b"1"), keyed(b"b", b"2")],
        &ctx,
    )
    .unwrap();
    let c = new_member(&mut conn, "s", "g", "connA", &ctx);
    let page = fetch_page(&conn, "s", &c, 2, 2, 2, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![1, 2]);
    assert_eq!(
        upd(&conn, "s", &c, page.batches[0].receipt, 2, BatchDisposition::Checkpoint, &ctx),
        None
    );
    let page = fetch_page(&conn, "s", &c, 2, 2, 2, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![3, 4]);
    assert_eq!(
        upd(&conn, "s", &c, page.batches[0].receipt, 2, BatchDisposition::Checkpoint, &ctx),
        None
    );
    let lanes: i64 = conn
        .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(lanes, 0);
}

#[test]
fn packed_slow_key_does_not_block_others() {
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut c = test_conn();
    create_stream_with_config(&c, "s", &test_config()).unwrap();
    let a = new_member(&mut c, "s", "g", "a", &ctx);
    let b = new_member(&mut c, "s", "g", "b", &ctx);
    let data: Vec<_> = (0..5)
        .flat_map(|_| (0..40u32).map(|k| keyed(&k.to_be_bytes(), b"x")))
        .collect();
    publish(&c, "s", &data, &ctx).unwrap();
    let pg = fetch_page(&c, "s", &a, 32, 2, 16, 1 << 20, &ctx);
    let slow = pg.batches[0].receipt;
    for x in &pg.batches[1..] {
        assert_eq!(
            upd(
                &c,
                "s",
                &a,
                x.receipt,
                2,
                BatchDisposition::Checkpoint,
                &ctx
            ),
            None
        );
    }
    let mut got = 0;
    for _ in 0..30 {
        let pg = fetch_page(&c, "s", &b, 32, 3, 16, 1 << 20, &ctx);
        if pg.batches.is_empty() {
            break;
        }
        for x in pg.batches {
            assert_ne!(x.messages[0].key.as_ref(), 0u32.to_be_bytes().as_slice());
            assert_eq!(
                upd(
                    &c,
                    "s",
                    &b,
                    x.receipt,
                    x.messages.len() as u32,
                    BatchDisposition::Checkpoint,
                    &ctx
                ),
                None
            );
            got += x.messages.len();
        }
    }
    assert_eq!(got, 165);
    assert_eq!(
        upd(&c, "s", &a, slow, 1, BatchDisposition::Release, &ctx),
        None
    );
    let pg = fetch_page(&c, "s", &b, 32, 5, 16, 1 << 20, &ctx);
    assert_eq!(seqs(&pg.batches[0]), vec![41, 81, 121, 161]);
}

#[test]
fn sparse_ack_window_falls_back_to_a_fence_without_losing_the_next_head() {
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    for tail in [16_383, 16_384, 1 + bits::WINDOW, 2 + bits::WINDOW] {
        let mut conn = test_conn();
        create_stream_with_config(&conn, "s", &test_config()).unwrap();
        publish(
            &conn,
            "s",
            &[keyed(b"a", b"1"), keyed(b"b", b"1"), keyed(b"a", b"2")],
            &ctx,
        )
        .unwrap();
        // Leave a gap equivalent to intervening keyless events for discovery.
        conn.execute(
            "UPDATE events SET seq=? WHERE seq=?",
            params![encode_u64(tail), encode_u64(3)],
        )
        .unwrap();
        conn.execute("UPDATE streams SET last_seq=?", [encode_u64(tail)])
            .unwrap();
        let member = new_member(&mut conn, "s", "g", "c", &ctx);
        let first = fetch_page(&conn, "s", &member, 2, 2, 1, 1 << 20, &ctx);
        assert_eq!(seqs(&first.batches[0]), vec![1, tail]);
        assert_eq!(
            upd(
                &conn,
                "s",
                &member,
                first.batches[0].receipt,
                2,
                BatchDisposition::Checkpoint,
                &ctx
            ),
            None
        );
        let epoch = load_epoch(&conn, &member.epoch).unwrap().unwrap();
        assert_eq!(epoch.scanned_seq, 1);
        let in_window = tail - 1 <= bits::WINDOW;
        assert_eq!(
            bits::Marks::default().has(&conn, &epoch, tail).unwrap(),
            in_window
        );
        assert_eq!(lane_opt(&conn, &member.epoch, b"a").is_none(), in_window);
        publish(&conn, "s", &[keyed(b"a", b"3")], &ctx).unwrap();
        for seq in [2, tail + 1] {
            let next = fetch_page(&conn, "s", &member, 2, 2, 1, 1 << 20, &ctx);
            assert_eq!(seqs(&next.batches[0]), vec![seq]);
            assert_eq!(
                upd(
                    &conn,
                    "s",
                    &member,
                    next.batches[0].receipt,
                    1,
                    BatchDisposition::Checkpoint,
                    &ctx
                ),
                None
            );
        }
        let epoch = load_epoch(&conn, &member.epoch).unwrap().unwrap();
        assert_eq!(
            ack_floor(&conn, &epoch, &require_stream(&conn, "s").unwrap()).unwrap(),
            tail + 1
        );
        assert!(lane_opt(&conn, &member.epoch, b"a").is_none());
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM ack_blocks", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}

#[test]
fn first_key_after_keyless_fetch_combines_inline_and_bulk_payloads() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(&conn, "s", &[keyless(b"free")], &ctx).unwrap();
    let member = new_member(&mut conn, "s", "g", "c", &ctx);
    let initial = fetch_page(&conn, "s", &member, 4, 4, 4, 1 << 20, &ctx);
    assert_eq!(seqs(&initial.batches[0]), vec![1]);

    let small = vec![1; 4096];
    let large = vec![2; 4097];
    let items = [keyed(b"k", &small), keyed(b"k", &large), keyed(b"k", b"tail")];
    publish(&conn, "s", &items, &ctx).unwrap();
    let next = fetch_page(&conn, "s", &member, 4, 4, 4, 1 << 20, &ctx);
    let batch = &next.batches[0];
    assert_eq!(seqs(batch), vec![2, 3, 4]);
    for (msg, item) in batch.messages.iter().zip(items) {
        assert_eq!(msg.payload, item.payload);
        assert_eq!(msg.key, item.key);
    }
    let updates = [&initial.batches[0], batch].map(|b| BatchUpdate {
        receipt: b.receipt,
        completed: b.messages.len() as u32,
        disposition: BatchDisposition::Checkpoint,
    });
    let (results, _) = update_batches(&conn, "s", "g", &member, &updates, &ctx).unwrap();
    assert_eq!(results, vec![None, None]);
    assert_eq!(pending(&conn, &member.epoch), (0, 0));
}

#[test]
fn page_limit_keeps_other_keys_available_and_allows_a_mixed_ack() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    let items: Vec<_> = (0..=page::MAX_PAGES)
        .map(|key| keyed(&key.to_be_bytes(), b"x"))
        .collect();
    publish(&conn, "s", &items, &ctx).unwrap();
    let member = new_member(&mut conn, "s", "g", "c", &ctx);
    let mut updates = Vec::new();
    for index in 0..items.len() {
        let fetched = fetch_page(&conn, "s", &member, 1, 1, 1, 1 << 20, &ctx);
        let batch = &fetched.batches[0];
        assert_eq!(seqs(batch), vec![index as u64 + 1]);
        updates.push(BatchUpdate {
            receipt: batch.receipt,
            completed: 1,
            disposition: BatchDisposition::Checkpoint,
        });
    }
    let epoch = load_epoch(&conn, &member.epoch).unwrap().unwrap();
    let (keys, pages) = page::held(&conn, &epoch).unwrap();
    assert_eq!(pages, page::MAX_PAGES);
    assert_eq!(keys.len(), page::MAX_PAGES);
    let last = items.last().unwrap();
    assert_eq!(lane_of(&conn, &member.epoch, &last.key).state, LaneState::Leased as i64);

    updates.reverse();
    let (results, _) = update_batches(&conn, "s", "g", &member, &updates, &ctx).unwrap();
    assert_eq!(results, vec![None; items.len()]);
    assert_eq!(pending(&conn, &member.epoch), (0, 0));
    assert_eq!(page::held(&conn, &epoch).unwrap().1, 0);
    assert!(lane_opt(&conn, &member.epoch, &last.key).is_none());
}
