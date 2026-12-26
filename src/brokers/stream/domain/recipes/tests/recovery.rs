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
        assert_eq!(lane_of(&store.conn, &epoch_id, b"a").lease_acked, 0);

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

/// Reconstructed V2 schema: line-based so it never depends on comment
/// text — the watermark column reverts to the eager-init triple and the
/// covering partial index reverts to the old key/seq index.
fn v2_schema() -> String {
    crate::brokers::stream::domain::storage::SCHEMA
        .lines()
        .map(|line| {
            if line.trim_start().starts_with("scanned_seq ") {
                "initialized INTEGER NOT NULL, init_key_cursor INTEGER NOT NULL, init_key_target INTEGER NOT NULL,"
            } else if line.starts_with("CREATE INDEX events_keyed_scan ") {
                "CREATE INDEX events_by_key_seq ON events(stream_id,key_id,seq);"
            } else {
                line
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Build a V2 database carrying one initialized and one uninitialized
/// epoch. Returns (initialized epoch, partial epoch).
fn build_v2_fixture(dir: &std::path::Path) -> ([u8; 16], [u8; 16]) {
    let epoch_init = [21u8; 16];
    let epoch_partial = [22u8; 16];
    let stream_id = [7u8; 16];
    let schema = v2_schema();
    assert!(
        schema.contains("initialized") && schema.contains("events_by_key_seq"),
        "v2 schema reconstruction must apply"
    );
    let conn = rusqlite::Connection::open(dir.join("streams.sqlite3")).unwrap();
    conn.execute_batch(&schema).unwrap();
    conn.execute_batch("PRAGMA foreign_keys = ON").unwrap();
    conn.execute("INSERT INTO schema_meta(schema_version) VALUES (2)", [])
        .unwrap();

    let config_json = serde_json::to_string(&test_config()).unwrap();
    exec(
        &conn,
        "INSERT INTO streams VALUES (?1,'s',0,?2,?3,?4,1,0)",
        params![
            stream_id.as_slice(),
            config_json,
            encode_u64(2).as_slice(),
            encode_u64(0).as_slice()
        ],
    )
    .unwrap();
    exec(
        &conn,
        "INSERT INTO stream_keys(stream_id,key_id,key,last_pos,retained_after_pos)
             VALUES (?1,0,?2,?3,?4)",
        params![
            stream_id.as_slice(),
            b"".as_slice(),
            encode_u64(0).as_slice(),
            encode_u64(0).as_slice()
        ],
    )
    .unwrap();
    exec(
        &conn,
        "INSERT INTO stream_keys(stream_id,key_id,key,last_pos,retained_after_pos)
             VALUES (?1,1,?2,?3,?4)",
        params![
            stream_id.as_slice(),
            b"a".as_slice(),
            encode_u64(2).as_slice(),
            encode_u64(0).as_slice()
        ],
    )
    .unwrap();
    for seq in 1..=2u64 {
        exec(
            &conn,
            "INSERT INTO events(stream_id,seq,key_id,key_pos,timestamp_ms,payload,
                    payload_bytes,logical_bytes)
                 VALUES (?1,?2,1,?3,0,X'78',1,1)",
            params![
                stream_id.as_slice(),
                encode_u64(seq).as_slice(),
                encode_u64(seq).as_slice()
            ],
        )
        .unwrap();
    }
    let add_epoch = |conn: &rusqlite::Connection,
                     epoch: [u8; 16],
                     group: [u8; 16],
                     name: &str,
                     initialized: i64| {
        let tx = conn.unchecked_transaction().unwrap();
        exec(
            &tx,
            "INSERT INTO groups(id,stream_id,name,active_epoch) VALUES (?1,?2,?3,?4)",
            params![group.as_slice(), stream_id.as_slice(), name, epoch.as_slice()],
        )
        .unwrap();
        exec(
            &tx,
            "INSERT INTO group_epochs(id,group_id,stream_id,start_after_seq,initialized,
                    init_key_cursor,init_key_target,keyless_cursor_pos,keyless_ticket,
                    next_ready_ticket,pending_count,max_pending)
                 VALUES (?1,?2,?3,?4,?5,0,0,?4,0,1,0,100)",
            params![
                epoch.as_slice(),
                group.as_slice(),
                stream_id.as_slice(),
                encode_u64(0).as_slice(),
                initialized
            ],
        )
        .unwrap();
        tx.commit().unwrap();
    };
    add_epoch(&conn, epoch_init, [31u8; 16], "gi", 1);
    add_epoch(&conn, epoch_partial, [32u8; 16], "gp", 0);
    // Initialized epoch: a resolved empty lane — redundant after the
    // migration because the watermark jumps to the tail.
    exec(
        &conn,
        "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,state,
                attempts,ready_ticket)
             VALUES (?1,?2,1,?3,0,0,0)",
        params![
            epoch_init.as_slice(),
            stream_id.as_slice(),
            encode_u64(2).as_slice()
        ],
    )
    .unwrap();
    // Partial epoch: a live lane fence that must survive.
    exec(
        &conn,
        "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,normal_seq,
                head_seq,head_pos,head_origin,state,attempts,ready_ticket)
             VALUES (?1,?2,1,?3,?4,?4,?5,0,1,0,1)",
        params![
            epoch_partial.as_slice(),
            stream_id.as_slice(),
            encode_u64(0).as_slice(),
            encode_u64(1).as_slice(),
            encode_u64(1).as_slice()
        ],
    )
    .unwrap();
    (epoch_init, epoch_partial)
}

/// V2 → V3 migration: initialized epochs scan from the stream tail and drop
/// their redundant empty lanes; unfinished epochs rescan lazily from their
/// start boundary and keep every lane fence. Anything not V2 fails closed.
#[test]
fn upgrade_v2_initialized_and_uninitialized_epochs() {
    let dir = tempfile::tempdir().unwrap();
    let (epoch_init, epoch_partial) = build_v2_fixture(dir.path());

    let store = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    )
    .unwrap();

    let scanned = |epoch: [u8; 16]| -> u64 {
        let blob: Vec<u8> = store
            .conn
            .query_row(
                "SELECT scanned_seq FROM group_epochs WHERE id=?1",
                [epoch.as_slice()],
                |r| r.get(0),
            )
            .unwrap();
        decode_u64(&blob).unwrap()
    };
    assert_eq!(scanned(epoch_init), 2, "initialized epoch scans from the tail");
    assert_eq!(
        scanned(epoch_partial),
        0,
        "unfinished epoch rescans from its start boundary"
    );
    let init_lanes: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM key_lanes WHERE epoch_id=?1",
            [epoch_init.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(init_lanes, 0, "redundant empty lanes of initialized epochs drop");
    let partial_lanes: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM key_lanes WHERE epoch_id=?1",
            [epoch_partial.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(partial_lanes, 1, "unfinished epochs keep their lane fences");
    let old_index: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name='events_by_key_seq'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(old_index, 0);
    let new_index: i64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name='events_keyed_scan'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(new_index, 1);
    let version: i64 = store
        .conn
        .query_row("SELECT schema_version FROM schema_meta", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 3);
    drop(store);

    // Reopening the migrated database is a clean no-op, recovery runs, and
    // both groups behave according to their watermark: the initialized one
    // has nothing to deliver, the partial one rediscovers its backlog.
    let mut store = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    )
    .unwrap();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    let continuations = crate::brokers::stream::domain::storage::recover(&mut store).unwrap();
    {
        let tx = store.conn.transaction().unwrap();
        for c in &continuations {
            run_continuation(&tx, c, &ctx).unwrap();
        }
        tx.commit().unwrap();
    }

    let fetch_in = |conn: &rusqlite::Connection, group: &str, id: &ConsumerIdentity| {
        let (reply, _) = fetch(
            conn,
            "s",
            group,
            id,
            FetchLimits {
                max_messages: 10,
                max_key_messages: 10,
                max_key_batches: 1,
                max_bytes: 1 << 20,
            },
            &ctx,
        )
        .unwrap();
        let StreamReply::Fetch(page) = reply else {
            panic!("expected a fetch page")
        };
        page
    };
    let gi = new_member(&mut store.conn, "s", "gi", "connI", &ctx);
    assert!(
        fetch_in(&store.conn, "gi", &gi).batches.is_empty(),
        "initialized epoch covers everything already"
    );
    let gp = new_member(&mut store.conn, "s", "gp", "connP", &ctx);
    let page = fetch_in(&store.conn, "gp", &gp);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(seqs(&page.batches[0]), vec![1, 2], "partial epoch rediscovers its backlog");
}

/// A V2 database missing objects the migration validates must fail closed:
/// the upgrade transaction rolls back, leaving the version and the original
/// index untouched.
#[test]
fn upgrade_v2_invalid_schema_rolls_back() {
    let dir = tempfile::tempdir().unwrap();
    let broken = v2_schema()
        .lines()
        .filter(|s| !s.starts_with("CREATE INDEX ready_lanes "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!broken.contains("ready_lanes"));
    {
        let conn = rusqlite::Connection::open(dir.path().join("streams.sqlite3")).unwrap();
        conn.execute_batch(&broken).unwrap();
        conn.execute("INSERT INTO schema_meta(schema_version) VALUES (2)", [])
            .unwrap();
    }

    let result = crate::brokers::stream::durable::Store::open(
        dir.path(),
        crate::brokers::stream::domain::storage::SPEC,
    );
    assert!(result.is_err(), "invalid V2 schema must fail closed");

    let conn = rusqlite::Connection::open(dir.path().join("streams.sqlite3")).unwrap();
    let version: i64 = conn
        .query_row("SELECT schema_version FROM schema_meta", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 2, "rollback leaves the version untouched");
    let old_index: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name='events_by_key_seq'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(old_index, 1, "rollback keeps the original index");
}
