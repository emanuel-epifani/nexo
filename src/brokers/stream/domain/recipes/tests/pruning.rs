use super::*;

#[test]
fn prune_keys_reclaims_retained_out_metadata() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.retention.max_age_ms = Some(500);
    create_stream_with_config(&conn, "s", &config).unwrap();
    let keys: Vec<Vec<u8>> = (0u8..8).map(|i| format!("k{i}").into_bytes()).collect();
    publish(
        &conn,
        "s",
        &keys
            .iter()
            .enumerate()
            .map(|(i, k)| keyed(k, &[i as u8]))
            .collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let c2 = new_member(&mut conn, "s", "g2", "connB", &ctx);
    let page = fetch_page(&conn, "s", &c1, 10, 10, 8, 1 << 20, &ctx);
    let stale_receipt = page.batches[0].receipt;

    let old = ExecCtx {
        now_ms: 1_000,
        ..ctx
    };
    let mut queue: std::collections::VecDeque<Continuation> = {
        let tx = conn.transaction().unwrap();
        let (_r, fx) = retention_tick(&tx, &old).unwrap();
        tx.commit().unwrap();
        fx.followups.into()
    };
    let mut slices = 0;
    while let Some(c) = queue.pop_front() {
        slices += 1;
        assert!(slices < 64, "prune queue must terminate");
        let tx = conn.transaction().unwrap();
        let (_r, more) = run_continuation(&tx, &c, &old).unwrap();
        tx.commit().unwrap();
        queue.extend(more.followups);
    }

    let count = |sql_text: &str| -> i64 { conn.query_row(sql_text, [], |r| r.get(0)).unwrap() };
    assert_eq!(count("SELECT COUNT(*) FROM events"), 0);
    assert_eq!(count("SELECT COUNT(*) FROM key_lanes"), 0);
    assert_eq!(
        count("SELECT COUNT(*) FROM stream_keys WHERE key_id > 0"),
        0,
        "retired key metadata must be reclaimed"
    );
    assert_eq!(
        count("SELECT COUNT(*) FROM stream_keys WHERE key_id = 0"),
        1,
        "keyless sentinel is never reclaimed"
    );
    assert_eq!(count("SELECT COUNT(*) FROM groups"), 2);
    assert_eq!(count("SELECT COUNT(*) FROM group_epochs"), 2);
    assert_eq!(
        upd(
            &conn,
            "s",
            &c1,
            stale_receipt,
            1,
            BatchDisposition::Checkpoint,
            &old
        ),
        Some(BrokerErrorKind::Fenced),
        "old receipt stays fenced after reclamation"
    );

    publish(
        &conn,
        "s",
        &[keyed(b"k0", b"9"), keyed(b"new", b"10")],
        &old,
    )
    .unwrap();
    let new_key_id: i64 = conn
        .query_row(
            "SELECT key_id FROM stream_keys WHERE key = ?1",
            [b"k0".as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(new_key_id > 8, "republished key gets a fresh key_id");
    let new_seq: Vec<u8> = conn
        .query_row(
            "SELECT seq FROM events WHERE key_id = ?1",
            [new_key_id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        new_seq.as_slice() > encode_u64(8).as_slice(),
        "global sequence stays monotonic"
    );

    let page1 = fetch_page(&conn, "s", &c1, 10, 10, 8, 1 << 20, &old);
    assert_eq!(page1.batches.len(), 2);
    let (reply2, _) = fetch(
        &conn,
        "s",
        "g2",
        &c2,
        FetchLimits {
            max_messages: 10,
            max_key_messages: 10,
            max_key_batches: 8,
            max_bytes: 1 << 20,
        },
        &old,
    )
    .unwrap();
    let StreamReply::Fetch(page2) = reply2 else {
        panic!("expected a fetch page")
    };
    assert_eq!(page2.batches.len(), 2);
}

#[test]
fn prune_keys_is_bounded_and_resumes_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    {
        let mut store = crate::brokers::stream::durable::Store::open(
            dir.path(),
            crate::brokers::stream::domain::storage::SPEC,
        )
        .unwrap();
        {
            let tx = store.conn.transaction().unwrap();
            create_stream_with_config(&tx, "s", &test_config()).unwrap();
            let stream_id = require_stream(&tx, "s").unwrap().id;
            exec(
                &tx,
                "INSERT INTO stream_keys(stream_id,key_id,key,last_pos,retained_after_pos)
                     VALUES (?1,1,'k',?2,?2)",
                params![stream_id.as_slice(), encode_u64(1).as_slice()],
            )
            .unwrap();
            for i in 0..(BATCH_LIMIT + 76) as i64 {
                let mut group_id = [0u8; 16];
                group_id[8..].copy_from_slice(&i.to_be_bytes());
                let mut epoch_id = [1u8; 16];
                epoch_id[8..].copy_from_slice(&i.to_be_bytes());
                exec(
                    &tx,
                    "INSERT INTO groups(id,stream_id,name,active_epoch)
                         VALUES (?1,?2,?3,?4)",
                    params![
                        group_id.as_slice(),
                        stream_id.as_slice(),
                        format!("g{i}"),
                        epoch_id.as_slice()
                    ],
                )
                .unwrap();
                exec(
                    &tx,
                    "INSERT INTO group_epochs(id,group_id,stream_id,start_after_seq,
                            initialized,init_key_cursor,init_key_target,
                            keyless_cursor_pos,keyless_ticket,next_ready_ticket,
                            pending_count,max_pending)
                         VALUES (?1,?2,?3,?4,1,0,0,?4,0,1,0,100)",
                    params![
                        epoch_id.as_slice(),
                        group_id.as_slice(),
                        stream_id.as_slice(),
                        encode_u64(0).as_slice()
                    ],
                )
                .unwrap();
                exec(
                    &tx,
                    "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,
                            state,attempts,ready_ticket)
                         VALUES (?1,?2,1,?3,0,0,0)",
                    params![
                        epoch_id.as_slice(),
                        stream_id.as_slice(),
                        encode_u64(1).as_slice()
                    ],
                )
                .unwrap();
            }
            tx.commit().unwrap();
        }

        let tx = store.conn.transaction().unwrap();
        let (_r, fx) = prune_keys(&tx, None).unwrap();
        tx.commit().unwrap();
        let lanes_left: i64 = store
            .conn
            .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
            .unwrap();
        assert!(lanes_left > 0, "slice must leave lanes beyond the budget");
        assert_eq!(
            lanes_left,
            (BATCH_LIMIT + 76 - (BATCH_LIMIT - 1)) as i64,
            "one candidate check plus 1023 lane deletions exhausts the 1024 budget"
        );
        let key_row: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM stream_keys WHERE key_id = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(key_row, 1, "partial lane cleanup keeps the key row");
        assert!(
            fx.followups
                .iter()
                .any(|c| matches!(c, Continuation::PruneKeys { .. })),
            "budget exhaustion must reschedule the prune"
        );
    }

    let mut store = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    )
    .unwrap();
    let continuations = crate::brokers::stream::domain::storage::recover(&mut store).unwrap();
    assert!(
        continuations
            .iter()
            .any(|c| matches!(c, Continuation::PruneKeys { after: None })),
        "recovery must schedule key pruning for retired metadata"
    );

    let mut queue: std::collections::VecDeque<Continuation> = continuations.into();
    let mut slices = 0;
    while let Some(c) = queue.pop_front() {
        slices += 1;
        assert!(slices < 64, "prune queue must terminate");
        let tx = store.conn.transaction().unwrap();
        let (_r, more) = run_continuation(&tx, &c, &ctx).unwrap();
        tx.commit().unwrap();
        queue.extend(more.followups);
    }
    let lanes: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
        .unwrap();
    assert_eq!(lanes, 0);
    let retired: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM stream_keys
                 WHERE key_id > 0 AND last_pos = retained_after_pos",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(retired, 0);
    let keyless: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM stream_keys WHERE key_id = 0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(keyless, 1, "keyless sentinel is never reclaimed");
}

#[test]
fn prune_keys_revived_after_partial_lane_cleanup() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut queue: std::collections::VecDeque<Continuation>;
    {
        let tx = conn.transaction().unwrap();
        create_stream_with_config(&tx, "s", &test_config()).unwrap();
        let stream_id = require_stream(&tx, "s").unwrap().id;
        exec(
            &tx,
            "UPDATE streams SET last_key_id=1, last_seq=?2, retained_after_seq=?2
                 WHERE id=?1",
            params![stream_id.as_slice(), encode_u64(1).as_slice()],
        )
        .unwrap();
        exec(
            &tx,
            "INSERT INTO stream_keys(stream_id,key_id,key,last_pos,retained_after_pos)
                 VALUES (?1,1,?2,?3,?3)",
            params![
                stream_id.as_slice(),
                b"k".as_slice(),
                encode_u64(1).as_slice()
            ],
        )
        .unwrap();
        for i in 0..(BATCH_LIMIT + 76) as i64 {
            let mut group_id = [0u8; 16];
            group_id[8..].copy_from_slice(&i.to_be_bytes());
            let mut epoch_id = [1u8; 16];
            epoch_id[8..].copy_from_slice(&i.to_be_bytes());
            exec(
                &tx,
                "INSERT INTO groups(id,stream_id,name,active_epoch)
                     VALUES (?1,?2,?3,?4)",
                params![
                    group_id.as_slice(),
                    stream_id.as_slice(),
                    format!("g{i}"),
                    epoch_id.as_slice()
                ],
            )
            .unwrap();
            exec(
                &tx,
                "INSERT INTO group_epochs(id,group_id,stream_id,start_after_seq,
                        initialized,init_key_cursor,init_key_target,
                        keyless_cursor_pos,keyless_ticket,next_ready_ticket,
                        pending_count,max_pending)
                     VALUES (?1,?2,?3,?4,1,0,0,?4,0,1,0,100)",
                params![
                    epoch_id.as_slice(),
                    group_id.as_slice(),
                    stream_id.as_slice(),
                    encode_u64(0).as_slice()
                ],
            )
            .unwrap();
            exec(
                &tx,
                "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,
                        state,attempts,ready_ticket)
                     VALUES (?1,?2,1,?3,0,0,0)",
                params![
                    epoch_id.as_slice(),
                    stream_id.as_slice(),
                    encode_u64(1).as_slice()
                ],
            )
            .unwrap();
        }
        let (_r, fx) = prune_keys(&tx, None).unwrap();
        tx.commit().unwrap();
        queue = fx.followups.into();
    }
    let stream_id = require_stream(&conn, "s").unwrap().id;
    let lanes_left: i64 = conn
        .query_row("SELECT COUNT(*) FROM key_lanes", [], |r| r.get(0))
        .unwrap();
    assert!(
        lanes_left > 0,
        "first slice must leave some empty lanes behind"
    );
    let laneless: String = conn
        .query_row(
            "SELECT g.name FROM groups g
                 JOIN group_epochs e ON e.group_id=g.id AND e.stream_id=g.stream_id
                 WHERE g.stream_id=?1
                   AND NOT EXISTS(SELECT 1 FROM key_lanes l WHERE l.epoch_id=e.id)
                 ORDER BY g.name LIMIT 1",
            [stream_id.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    let kept: String = conn
        .query_row(
            "SELECT g.name FROM groups g
                 JOIN group_epochs e ON e.group_id=g.id AND e.stream_id=g.stream_id
                 WHERE g.stream_id=?1
                   AND EXISTS(SELECT 1 FROM key_lanes l WHERE l.epoch_id=e.id)
                 ORDER BY g.name LIMIT 1",
            [stream_id.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    {
        let tx = conn.transaction().unwrap();
        publish(&tx, "s", &[keyed(b"k", b"revived")], &ctx).unwrap();
        tx.commit().unwrap();
    }
    for group in [&laneless, &kept] {
        let identity = new_member(&mut conn, "s", group, "connX", &ctx);
        let (reply, _) = fetch(
            &conn,
            "s",
            group,
            &identity,
            FetchLimits {
                max_messages: 10,
                max_key_messages: 10,
                max_key_batches: 4,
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
            page.batches[0]
                .messages
                .iter()
                .map(|m| m.seq)
                .collect::<Vec<_>>(),
            vec![2]
        );
        let (outcomes, _) = update_batches(
            &conn,
            "s",
            group,
            &identity,
            &[BatchUpdate {
                receipt: page.batches[0].receipt,
                completed: 1,
                disposition: BatchDisposition::Checkpoint,
            }],
            &ctx,
        )
        .unwrap();
        assert_eq!(outcomes, vec![None], "new receipt must ack the lease");
        let (outcomes, _) = update_batches(
            &conn,
            "s",
            group,
            &identity,
            &[BatchUpdate {
                receipt: [0xAA; 16],
                completed: 1,
                disposition: BatchDisposition::Checkpoint,
            }],
            &ctx,
        )
        .unwrap();
        assert_eq!(
            outcomes,
            vec![Some(crate::brokers::BrokerErrorKind::Fenced)],
            "no old receipt validates the new lease"
        );
    }
    let mut slices = 0;
    while let Some(c) = queue.pop_front() {
        slices += 1;
        assert!(slices < 64, "prune queue must terminate");
        let tx = conn.transaction().unwrap();
        let (_r, more) = run_continuation(&tx, &c, &ctx).unwrap();
        tx.commit().unwrap();
        queue.extend(more.followups);
    }
    let key_row: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM stream_keys WHERE stream_id=?1 AND key_id=1",
            [stream_id.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(key_row, 1, "revived key must not be pruned");
    let events_left: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE stream_id=?1 AND seq=?2",
            params![stream_id.as_slice(), encode_u64(2).as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(events_left, 1, "revived event must survive pruning");
}

#[test]
fn prune_keys_skips_parked_keys_without_starvation() {
    let mut conn = test_conn();
    let stream_id = [7u8; 16];
    let group_id = [8u8; 16];
    let epoch_id = [9u8; 16];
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
    {
        let tx = conn.transaction().unwrap();
        exec(
            &tx,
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
            &tx,
            "INSERT INTO group_epochs(id,group_id,stream_id,start_after_seq,
                    initialized,init_key_cursor,init_key_target,
                    keyless_cursor_pos,keyless_ticket,next_ready_ticket,
                    pending_count,max_pending)
                 VALUES (?1,?2,?3,?4,1,0,0,?4,0,1,0,100)",
            params![
                epoch_id.as_slice(),
                group_id.as_slice(),
                stream_id.as_slice(),
                encode_u64(0).as_slice()
            ],
        )
        .unwrap();
        exec(
            &tx,
            "INSERT INTO events(stream_id,seq,key_id,key_pos,timestamp_ms,
                    payload,payload_bytes,logical_bytes)
                 VALUES (?1,?2,0,?2,1,X'78',1,1)",
            params![stream_id.as_slice(), encode_u64(1).as_slice()],
        )
        .unwrap();
        for key_id in 1..=70i64 {
            exec(
                &tx,
                "INSERT INTO stream_keys(stream_id,key_id,key,last_pos,retained_after_pos)
                     VALUES (?1,?2,?3,?4,?4)",
                params![
                    stream_id.as_slice(),
                    key_id,
                    format!("k{key_id}").as_bytes(),
                    encode_u64(1).as_slice()
                ],
            )
            .unwrap();
            match key_id {
                1 => exec(
                    &tx,
                    "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,
                            state,attempts,ready_ticket)
                         VALUES (?1,?2,?3,?4,3,0,0)",
                    params![
                        epoch_id.as_slice(),
                        stream_id.as_slice(),
                        key_id,
                        encode_u64(1).as_slice()
                    ],
                ),
                3 => exec(
                    &tx,
                    "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,
                            state,normal_seq,head_seq,head_pos,head_origin,receipt,
                            owner,connection_id,deadline_ms,lease_first_pos,
                            lease_count,lease_acked,lease_bytes,attempts,ready_ticket)
                         VALUES (?1,?2,?3,?4,2,?5,?5,?5,1,?6,'owner','conn1',
                            1000,?5,2,0,100,0,0)",
                    params![
                        epoch_id.as_slice(),
                        stream_id.as_slice(),
                        key_id,
                        encode_u64(1).as_slice(),
                        encode_u64(1).as_slice(),
                        [9u8; 16].as_slice()
                    ],
                ),
                _ => exec(
                    &tx,
                    "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,
                            state,attempts,ready_ticket)
                         VALUES (?1,?2,?3,?4,0,0,0)",
                    params![
                        epoch_id.as_slice(),
                        stream_id.as_slice(),
                        key_id,
                        encode_u64(1).as_slice()
                    ],
                ),
            }
            .unwrap();
        }
        exec(
            &tx,
            "INSERT INTO dls_ranges(epoch_id,stream_id,key_id,first_pos,
                    reason,attempts)
                 VALUES (?1,?2,1,?3,0,0)",
            params![
                epoch_id.as_slice(),
                stream_id.as_slice(),
                encode_u64(1).as_slice()
            ],
        )
        .unwrap();
        exec(
            &tx,
            "INSERT INTO replay_intents(epoch_id,stream_id,key_id,key_pos,seq)
                 VALUES (?1,?2,2,?3,?3)",
            params![
                epoch_id.as_slice(),
                stream_id.as_slice(),
                encode_u64(1).as_slice()
            ],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut queue: std::collections::VecDeque<Continuation> =
        [Continuation::PruneKeys { after: None }].into();
    let mut slices = 0;
    while let Some(c) = queue.pop_front() {
        slices += 1;
        assert!(slices < 64, "prune queue must terminate");
        let tx = conn.transaction().unwrap();
        let (_r, more) = run_continuation(&tx, &c, &ctx).unwrap();
        tx.commit().unwrap();
        queue.extend(more.followups);
    }

    let keys_left: Vec<i64> = conn
        .prepare("SELECT key_id FROM stream_keys WHERE key_id > 0 ORDER BY key_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(keys_left, vec![1, 2, 3]);
    let lanes: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM key_lanes WHERE key_id IN (1, 3)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(lanes, 2, "parked and leased lanes must remain");
    let dls: i64 = conn
        .query_row("SELECT COUNT(*) FROM dls_ranges", [], |r| r.get(0))
        .unwrap();
    assert_eq!(dls, 1);
    let intents: i64 = conn
        .query_row("SELECT COUNT(*) FROM replay_intents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(intents, 1);
}

#[test]
fn publish_between_prune_slices_preserves_live_key() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let mut config = test_config();
    config.retention.max_age_ms = Some(500);
    create_stream_with_config(&conn, "s", &config).unwrap();
    let keys: Vec<Vec<u8>> = (0u8..70).map(|i| format!("k{i}").into_bytes()).collect();
    publish(
        &conn,
        "s",
        &keys
            .iter()
            .enumerate()
            .map(|(i, k)| keyed(k, &[i as u8]))
            .collect::<Vec<_>>(),
        &ctx,
    )
    .unwrap();
    let c1 = new_member(&mut conn, "s", "g", "connA", &ctx);
    let c2 = new_member(&mut conn, "s", "g2", "connB", &ctx);

    let old = ExecCtx {
        now_ms: 1_000,
        ..ctx
    };
    let mut queue: std::collections::VecDeque<Continuation> = {
        let tx = conn.transaction().unwrap();
        let (_r, fx) = retention_tick(&tx, &old).unwrap();
        tx.commit().unwrap();
        fx.followups.into()
    };

    let c = queue.pop_front().unwrap();
    {
        let tx = conn.transaction().unwrap();
        let (_r, more) = run_continuation(&tx, &c, &old).unwrap();
        tx.commit().unwrap();
        queue.extend(more.followups);
    }
    {
        let tx = conn.transaction().unwrap();
        publish(
            &tx,
            "s",
            &[keyed(b"k69", b"late"), keyed(b"fresh", b"new")],
            &old,
        )
        .unwrap();
        tx.commit().unwrap();
    }

    let mut slices = 0;
    while let Some(c) = queue.pop_front() {
        slices += 1;
        assert!(slices < 64, "prune queue must terminate");
        let tx = conn.transaction().unwrap();
        let (_r, more) = run_continuation(&tx, &c, &old).unwrap();
        tx.commit().unwrap();
        queue.extend(more.followups);
    }

    let keys_left: Vec<i64> = conn
        .prepare("SELECT key_id FROM stream_keys WHERE key_id > 0 ORDER BY key_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(keys_left.len(), 2, "live keys keep their metadata");
    let k69: i64 = conn
        .query_row(
            "SELECT key_id FROM stream_keys WHERE key = ?1",
            [b"k69".as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(k69, 70, "republished before pruning keeps its key_id");
    let fresh: i64 = conn
        .query_row(
            "SELECT key_id FROM stream_keys WHERE key = ?1",
            [b"fresh".as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fresh, 71);

    let page1 = fetch_page(&conn, "s", &c1, 10, 10, 8, 1 << 20, &old);
    assert_eq!(page1.batches.len(), 2);
    let (reply2, _) = fetch(
        &conn,
        "s",
        "g2",
        &c2,
        FetchLimits {
            max_messages: 10,
            max_key_messages: 10,
            max_key_batches: 8,
            max_bytes: 1 << 20,
        },
        &old,
    )
    .unwrap();
    let StreamReply::Fetch(page2) = reply2 else {
        panic!("expected a fetch page")
    };
    assert_eq!(page2.batches.len(), 2);
}
