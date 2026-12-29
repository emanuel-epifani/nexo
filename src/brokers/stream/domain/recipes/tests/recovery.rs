use super::*;

#[test]
fn recover_resumes_delivery_and_schedules_orphan_gc() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let orphan_epoch;
    let active_epoch;
    {
        let mut store = crate::brokers::stream::durable::Store::open(
            dir.path(),
            crate::brokers::stream::domain::storage::SPEC,
        )
        .unwrap();
        {
            let tx = store.conn.transaction().unwrap();
            create_stream_with_config(&tx, "s", &test_config()).unwrap();
            tx.commit().unwrap();
        }
        publish(
            &store.conn,
            "s",
            &[crate::brokers::stream::domain::message::PubItem {
                key: Bytes::from_static(b"k"),
                payload: Bytes::from_static(b"p"),
            }],
            &ctx,
        )
        .unwrap();
        {
            let tx = store.conn.transaction().unwrap();
            let stream = require_stream(&tx, "s").unwrap();
            let (_group, epoch) = create_group_and_epoch(&tx, &stream, "g", 0).unwrap();
            orphan_epoch = epoch.id;
            seek(&tx, "s", "g", &SeekTarget::Beginning, &ctx).unwrap();
            active_epoch = load_group(&tx, &stream.id, "g")
                .unwrap()
                .unwrap()
                .active_epoch
                .unwrap();
            tx.commit().unwrap();
        }
    }
    let mut store = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    )
    .unwrap();

    let deleted: i64 = store
        .conn
        .query_row("SELECT COUNT(*) FROM streams WHERE deleted=1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(deleted, 0);
    let continuations = crate::brokers::stream::domain::storage::recover(&mut store).unwrap();
    assert!(
        continuations.iter().any(|c| matches!(c, Continuation::Gc)),
        "recovery must schedule GC for the orphan epoch alone"
    );

    // No lanes materialize before the first fetch — neither for the active
    // nor the orphan epoch.
    for id in [orphan_epoch, active_epoch] {
        let lanes: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM key_lanes WHERE epoch_id=?1",
                [id.as_slice()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(lanes, 0, "recovery must not materialize lanes");
    }

    let mut queue = continuations;
    for _ in 0..128 {
        let Some(cont) = queue.pop() else { break };
        let followups = {
            let tx = store.conn.transaction().unwrap();
            let (_reply, effects) = run_continuation(&tx, &cont, &ctx).unwrap();
            tx.commit().unwrap();
            effects.followups
        };
        queue.extend(followups);
    }

    let orphan_rows: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM group_epochs WHERE id=?1",
            [orphan_epoch.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(orphan_rows, 0, "orphan epoch reclaimed by GC");

    let (reply, _) = join(&store.conn, "s", "g", "conn1", &ctx).unwrap();
    let StreamReply::Join {
        consumer_id, epoch, ..
    } = reply
    else {
        panic!("expected a join reply")
    };
    assert_eq!(epoch, active_epoch);
    let identity = crate::brokers::stream::domain::message::ConsumerIdentity {
        connection_id: "conn1".to_string(),
        consumer_id,
        epoch,
    };
    let (reply, _) = fetch(
        &store.conn,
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
    )
    .unwrap();
    let StreamReply::Fetch(page) = reply else {
        panic!("expected a fetch reply")
    };
    assert_eq!(page.batches.len(), 1);
    assert_eq!(page.batches[0].messages[0].payload.as_ref(), b"p");

    // Drain the lane: it must disappear entirely once resolved.
    assert_eq!(
        upd(
            &store.conn,
            "s",
            &identity,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    let lanes: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM key_lanes WHERE epoch_id=?1",
            [epoch.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(lanes, 0, "drained lanes must be deleted");

    let dead_epoch = [14u8; 16];
    {
        let tx = store.conn.transaction().unwrap();
        create_stream_with_config(&tx, "dead", &test_config()).unwrap();
        let dead_stream_id: Vec<u8> = tx
            .query_row("SELECT id FROM streams WHERE name='dead'", [], |r| r.get(0))
            .unwrap();
        exec(&tx, "UPDATE streams SET deleted=1 WHERE name='dead'", []).unwrap();
        let dead_group = [13u8; 16];
        exec(
            &tx,
            "INSERT INTO groups(id,stream_id,name,active_epoch)
                 VALUES (?1,?2,'g',?3)",
            params![
                dead_group.as_slice(),
                dead_stream_id.as_slice(),
                dead_epoch.as_slice()
            ],
        )
        .unwrap();
        exec(
            &tx,
            "INSERT INTO group_epochs(id,group_id,stream_id,start_after_seq,scanned_seq,
                    keyless_cursor_pos,keyless_ticket,next_ready_ticket,pending_count,
                    max_pending)
                 VALUES (?1,?2,?3,?4,?4,?4,0,1,0,100)",
            params![
                dead_epoch.as_slice(),
                dead_group.as_slice(),
                dead_stream_id.as_slice(),
                encode_u64(0).as_slice()
            ],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    let continuations = crate::brokers::stream::domain::storage::recover(&mut store).unwrap();
    assert!(
        continuations.iter().any(|c| matches!(c, Continuation::Gc)),
        "deleted stream must schedule GC"
    );
}

#[test]
fn recovery_recovers_committed_prefix_progress() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let identity;
    let epoch_id;
    {
        let mut store = crate::brokers::stream::durable::Store::open(
            dir.path(),
            crate::brokers::stream::domain::storage::SPEC,
        )
        .unwrap();
        create_stream_with_config(&store.conn, "s", &test_config()).unwrap();
        publish(
            &store.conn,
            "s",
            &(1..=5u8).map(|i| keyed(b"a", &[i])).collect::<Vec<_>>(),
            &ctx,
        )
        .unwrap();
        identity = {
            let (reply, effects) = {
                let tx = store.conn.transaction().unwrap();
                let out = join(&tx, "s", "g", "connA", &ctx).unwrap();
                tx.commit().unwrap();
                out
            };
            let mut queue: std::collections::VecDeque<Continuation> = effects.followups.into();
            while let Some(c) = queue.pop_front() {
                let (_r, more) = run_continuation(&store.conn, &c, &ctx).unwrap();
                queue.extend(more.followups);
            }
            let StreamReply::Join {
                consumer_id, epoch, ..
            } = reply
            else {
                panic!("expected a join reply")
            };
            epoch_id = epoch;
            ConsumerIdentity {
                connection_id: "connA".to_string(),
                consumer_id,
                epoch,
            }
        };
        let page = fetch_page(&store.conn, "s", &identity, 5, 5, 1, 1 << 20, &ctx);
        let receipt = page.batches[0].receipt;

        {
            let tx = store.conn.transaction().unwrap();
            assert_eq!(
                upd(
                    &tx,
                    "s",
                    &identity,
                    receipt,
                    3,
                    BatchDisposition::Checkpoint,
                    &ctx
                ),
                None
            );
            tx.rollback().unwrap();
        }
        assert!(lane_opt(&store.conn, &epoch_id, b"a").is_none());
        let epoch = load_epoch(&store.conn, &epoch_id).unwrap().unwrap();
        assert_eq!(epoch.pending, 5);
        assert_eq!(page::held(&store.conn, &epoch).unwrap().1, 1);

        assert_eq!(
            upd(
                &store.conn,
                "s",
                &identity,
                receipt,
                2,
                BatchDisposition::Checkpoint,
                &ctx
            ),
            None
        );
    }

    let mut store = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    )
    .unwrap();
    let continuations = crate::brokers::stream::domain::storage::recover(&mut store).unwrap();
    {
        let tx = store.conn.transaction().unwrap();
        for c in &continuations {
            run_continuation(&tx, c, &ctx).unwrap();
        }
        tx.commit().unwrap();
    }

    let identity = new_member(&mut store.conn, "s", "g", "connA", &ctx);
    assert_eq!(identity.epoch, epoch_id);

    let page = fetch_page(&store.conn, "s", &identity, 5, 5, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![3, 4, 5]);

    let receipt = page.batches[0].receipt;
    assert_eq!(
        upd(
            &store.conn,
            "s",
            &identity,
            receipt,
            3,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    assert_eq!(pending(&store.conn, &epoch_id).0, 0);
    assert_eq!(
        upd(
            &store.conn,
            "s",
            &identity,
            receipt,
            3,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        Some(BrokerErrorKind::Fenced)
    );
    assert_eq!(pending(&store.conn, &epoch_id).0, 0);
}

#[test]
fn recover_keeps_waiting_leases_until_their_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let config = test_config();
    {
        let mut store = crate::brokers::stream::durable::Store::open(
            dir.path(),
            crate::brokers::stream::domain::storage::SPEC,
        )
        .unwrap();
        create_stream_with_config(&store.conn, "s", &config).unwrap();
        publish(
            &store.conn,
            "s",
            &[keyed(b"a", b"1"), keyed(b"a", b"2"), keyless(b"z")],
            &ctx,
        )
        .unwrap();
        let c = new_member(&mut store.conn, "s", "g", "connA", &ctx);
        let page = fetch_page(&store.conn, "s", &c, 3, 3, 2, 1 << 20, &ctx);
        assert_eq!(page.batches.len(), 2);
        for batch in &page.batches {
            assert_eq!(
                upd(
                    &store.conn,
                    "s",
                    &c,
                    batch.receipt,
                    0,
                    BatchDisposition::Retry,
                    &ctx
                ),
                None
            );
        }
        let lane = lane_of(&store.conn, &c.epoch, b"a");
        assert_eq!(lane.state, LaneState::Waiting as i64);
        assert_eq!(lane.attempts, 1);
    }

    let mut store = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    )
    .unwrap();
    let continuations = crate::brokers::stream::domain::storage::recover(&mut store).unwrap();
    {
        let tx = store.conn.transaction().unwrap();
        for c in &continuations {
            run_continuation(&tx, c, &ctx).unwrap();
        }
        tx.commit().unwrap();
    }
    let c = new_member(&mut store.conn, "s", "g", "connA", &ctx);

    let early = ExecCtx {
        now_ms: config.ack_wait_ms - 1,
        ..ctx
    };
    expire_leases(&store.conn, config.ack_wait_ms - 1).unwrap();
    assert!(fetch_page(&store.conn, "s", &c, 3, 3, 2, 1 << 20, &early)
        .batches
        .is_empty());
    let lane = lane_of(&store.conn, &c.epoch, b"a");
    assert_eq!(lane.state, LaneState::Waiting as i64);
    assert_eq!(lane.attempts, 1);

    let late = ExecCtx {
        now_ms: config.ack_wait_ms,
        ..ctx
    };
    expire_leases(&store.conn, config.ack_wait_ms).unwrap();
    let page = fetch_page(&store.conn, "s", &c, 3, 3, 2, 1 << 20, &late);
    assert_eq!(page.batches.len(), 2);
    let mut keyed_seqs: Vec<u64> = Vec::new();
    let mut keyless_seqs: Vec<u64> = Vec::new();
    for b in &page.batches {
        if b.messages[0].key.is_empty() {
            keyless_seqs.extend(seqs(b));
        } else {
            keyed_seqs.extend(seqs(b));
        }
    }
    assert_eq!(keyed_seqs, vec![1, 2]);
    assert_eq!(keyless_seqs, vec![3]);
    assert_eq!(lane_of(&store.conn, &c.epoch, b"a").attempts, 2);
}

/// An existing database with an incomplete/foreign schema must fail closed:
/// open validates it and never creates missing tables over existing bytes.
#[test]
fn incompatible_schema_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    {
        let conn = rusqlite::Connection::open(dir.path().join("streams.sqlite3")).unwrap();
        conn.execute_batch("CREATE TABLE streams (id BLOB(16) PRIMARY KEY)")
            .unwrap();
    }
    let result = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    );
    assert!(result.is_err(), "incomplete schema must fail closed");

    let conn = rusqlite::Connection::open(dir.path().join("streams.sqlite3")).unwrap();
    let events: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='events'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(events, 0, "failed open must not create missing schema objects");
}


/// Existing databases missing one of the lane summary fields must be
/// rejected without mutation; there is no implicit migration.
#[test]
fn missing_lane_summary_column_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    {
        let conn = rusqlite::Connection::open(dir.path().join("streams.sqlite3")).unwrap();
        conn.execute_batch(crate::brokers::stream::domain::storage::SCHEMA)
            .unwrap();
        conn.execute("ALTER TABLE key_lanes DROP COLUMN cursor_seq", [])
            .unwrap();
    }
    let result = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    );
    assert!(result.is_err(), "schema missing cursor_seq must fail closed");
    let conn = rusqlite::Connection::open(dir.path().join("streams.sqlite3")).unwrap();
    let cols: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('key_lanes') WHERE name='cursor_seq'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cols, 0, "failed open must not add schema columns");
}

#[test]
fn packed_pages_resume_across_restart_and_partial_progress() {
    use crate::brokers::stream::domain::storage::{SPEC, recover};
    use crate::brokers::stream::durable::Store;
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(dir.path(), SPEC).unwrap();
    let c = &mut store.conn;
    create_stream_with_config(c, "s", &test_config()).unwrap();
    let data: Vec<_> = (0..4)
        .flat_map(|_| (0..200u32).map(|k| keyed(&k.to_be_bytes(), b"x")))
        .collect();
    publish(c, "s", &data, &ctx).unwrap();
    let m = new_member(c, "s", "g", "m", &ctx);
    let mut seen = std::collections::BTreeSet::new();
    let pg = fetch_page(c, "s", &m, 64, 4, 16, 1 << 20, &ctx);
    assert_eq!(pg.batches.len(), 16);
    for b in pg.batches.iter().take(15) {
        assert_eq!(
            upd(c, "s", &m, b.receipt, 4, BatchDisposition::Checkpoint, &ctx),
            None
        );
        for n in seqs(b) {
            assert!(seen.insert(n));
        }
    }
    let p2 = fetch_page(c, "s", &m, 64, 4, 16, 1 << 20, &ctx);
    assert_eq!(p2.batches.len(), 16);
    assert_eq!(
        c.query_row("SELECT count(*) FROM lease_pages", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert!(
        c.query_row("SELECT count(*) FROM ack_blocks", [], |r| r
            .get::<_, i64>(0))
            .unwrap()
            > 0
    );
    drop(store);
    let mut store = Store::open(dir.path(), SPEC).unwrap();
    recover(&mut store).unwrap();
    let c = &mut store.conn;
    let m = new_member(c, "s", "g", "m2", &ctx);
    assert_eq!(
        upd(
            c,
            "s",
            &m,
            p2.batches[0].receipt,
            4,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        Some(BrokerErrorKind::Fenced)
    );
    for _ in 0..100 {
        let pg = fetch_page(c, "s", &m, 64, 4, 16, 1 << 20, &ctx);
        if pg.batches.is_empty() {
            break;
        }
        for b in &pg.batches {
            assert_eq!(
                upd(
                    c,
                    "s",
                    &m,
                    b.receipt,
                    b.messages.len() as u32,
                    BatchDisposition::Checkpoint,
                    &ctx
                ),
                None
            );
            for n in seqs(b) {
                assert!(seen.insert(n));
            }
        }
    }
    assert_eq!(seen, (1..=800).collect());
    assert_eq!(pending(c, &m.epoch), (0, 0));
}

#[test]
fn malformed_page_aborts_recovery_without_releasing_members() {
    use crate::brokers::stream::domain::storage::{SPEC, recover};
    use crate::brokers::stream::durable::Store;
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(dir.path(), SPEC).unwrap();
    let conn = &mut store.conn;
    create_stream_with_config(conn, "s", &test_config()).unwrap();
    publish(conn, "s", &[keyed(b"a", b"1")], &ctx).unwrap();
    let member = new_member(conn, "s", "g", "m", &ctx);
    let page = fetch_page(conn, "s", &member, 1, 1, 1, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(
        conn.execute("UPDATE lease_pages SET entries=zeroblob(56)", [])
            .unwrap(),
        1
    );
    assert!(recover(&mut store).is_err());
    let conn = &store.conn;
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM members", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(pending(conn, &member.epoch).0, 1);
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM lease_pages", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
}
