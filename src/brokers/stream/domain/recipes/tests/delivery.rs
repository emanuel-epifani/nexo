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
