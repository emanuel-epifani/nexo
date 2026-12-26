use super::*;

/// A deleted stream with more child rows than `BATCH_LIMIT` must still be
/// fully reclaimed: children drain before parents across slices, so the
/// deferred `groups.active_epoch` and lane/delivery FKs never break.
#[test]
fn gc_reclaims_deleted_stream_beyond_batch_limit() {
    let mut conn = test_conn();
    let stream_id = [7u8; 16];
    let group_id = [8u8; 16];
    let epoch_id = [9u8; 16];

    exec(
        &conn,
        "INSERT INTO streams VALUES (?1,'s',1,'{}',?2,?2,0,0)",
        params![stream_id.as_slice(), encode_u64(0).as_slice()],
    )
    .unwrap();
    // The keyless key row (key_id=0, empty key) required by the schema.
    exec(
        &conn,
        "INSERT INTO stream_keys(stream_id,key_id,key,last_pos,retained_after_pos)
             VALUES (?1,0,'',?2,?2)",
        params![stream_id.as_slice(), encode_u64(0).as_slice()],
    )
    .unwrap();
    {
        // groups.active_epoch → group_epochs is DEFERRED: the pair must
        // be inserted inside one transaction.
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
        tx.commit().unwrap();
    }

    // More keyed lanes than one slice can hold.
    let total_keys = BATCH_LIMIT + 37;
    for key_id in 1..=total_keys as i64 {
        exec(
            &conn,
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
        exec(
            &conn,
            "INSERT INTO events(stream_id,seq,key_id,key_pos,timestamp_ms,payload,
                    payload_bytes,logical_bytes)
                 VALUES (?1,?2,?3,?4,0,'x',1,1)",
            params![
                stream_id.as_slice(),
                encode_u64(key_id as u64).as_slice(),
                key_id,
                encode_u64(1).as_slice()
            ],
        )
        .unwrap();
        exec(
            &conn,
            "INSERT INTO key_lanes(epoch_id,stream_id,key_id,cursor_pos,state,
                    attempts,ready_ticket)
                 VALUES (?1,?2,?3,?4,3,0,0)",
            params![
                epoch_id.as_slice(),
                stream_id.as_slice(),
                key_id,
                encode_u64(1).as_slice()
            ],
        )
        .unwrap();
    }

    // Drive slices until the stream row is gone. Each slice runs inside
    // an explicit transaction, mirroring the worker's batch commit.
    for _ in 0..64 {
        conn.execute_batch("BEGIN").unwrap();
        match gc_slice(&conn) {
            Ok(_) => {}
            Err(e) => panic!("gc_slice failed: {}", e.into_error()),
        }
        conn.execute_batch("COMMIT").unwrap();
        let left: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM streams WHERE id=?1",
                [stream_id.as_slice()],
                |r| r.get(0),
            )
            .unwrap();
        if left == 0 {
            break;
        }
    }

    for (table, col) in [
        ("streams", "id"),
        ("groups", "stream_id"),
        ("group_epochs", "stream_id"),
        ("stream_keys", "stream_id"),
        ("events", "stream_id"),
        ("key_lanes", "stream_id"),
    ] {
        let left: i64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM {table} WHERE {col}=?1"),
                [stream_id.as_slice()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(left, 0, "{table} must be fully reclaimed");
    }
}

#[test]
fn fresh_epochs_materialize_no_lanes() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &[crate::brokers::stream::domain::message::PubItem {
            key: Bytes::from_static(b"k"),
            payload: Bytes::from_static(b"p"),
        }],
        &ctx,
    )
    .unwrap();

    let stream = require_stream(&conn, "s").unwrap();
    {
        let tx = conn.transaction().unwrap();
        let (_group, epoch) = create_group_and_epoch(&tx, &stream, "g", 0).unwrap();
        tx.commit().unwrap();
        // No eager lane materialization: the epoch starts with no lane rows
        // and its scan watermark at the start boundary.
        let lanes: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM key_lanes WHERE epoch_id=?1",
                [epoch.id.as_slice()],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(lanes, 0, "fresh epoch must not materialize lanes");
    }

    // Discovery is lazy: the lane appears on the first fetch, delivers, and
    // disappears again once fully resolved.
    let identity = new_member(&mut conn, "s", "g", "conn1", &ctx);
    let page = fetch_page(&conn, "s", &identity, 10, 1, 10, 1 << 20, &ctx);
    assert_eq!(page.batches.len(), 1);
    assert_eq!(page.batches[0].messages[0].payload.as_ref(), b"p");
    assert_eq!(
        upd(
            &conn,
            "s",
            &identity,
            page.batches[0].receipt,
            1,
            BatchDisposition::Checkpoint,
            &ctx
        ),
        None
    );
    let epoch = identity.epoch;
    assert!(
        load_lane(&conn, &epoch, 1).unwrap().is_none(),
        "fully resolved lane must be deleted, not parked as state=0"
    );
}

#[test]
fn superseded_epochs_are_reclaimed_without_materialization() {
    let mut conn = test_conn();
    let ctx = ExecCtx {
        now_ms: 0,
        fetch_response_bytes: 1 << 20,
    };
    create_stream_with_config(&conn, "s", &test_config()).unwrap();
    publish(
        &conn,
        "s",
        &[crate::brokers::stream::domain::message::PubItem {
            key: Bytes::from_static(b"k"),
            payload: Bytes::from_static(b"p"),
        }],
        &ctx,
    )
    .unwrap();

    let stream = require_stream(&conn, "s").unwrap();
    let epoch0;
    let epoch1;
    {
        let tx = conn.transaction().unwrap();
        let (_group, epoch) = create_group_and_epoch(&tx, &stream, "g", 0).unwrap();
        epoch0 = epoch.id;
        seek(&tx, "s", "g", &SeekTarget::Beginning, &ctx).unwrap();
        epoch1 = load_group(&tx, &stream.id, "g")
            .unwrap()
            .unwrap()
            .active_epoch
            .unwrap();
        tx.commit().unwrap();
    }
    assert_ne!(epoch0, epoch1);
    let lanes: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM key_lanes WHERE epoch_id=?1",
            [epoch0.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(lanes, 0, "superseded epoch must carry no lanes");

    // GC slices reclaim the orphan epoch and every child row.
    for _ in 0..64 {
        conn.execute_batch("BEGIN").unwrap();
        match gc_slice(&conn) {
            Ok(_) => {}
            Err(e) => panic!("gc_slice failed: {}", e.into_error()),
        }
        conn.execute_batch("COMMIT").unwrap();
        let left: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM group_epochs WHERE id=?1",
                [epoch0.as_slice()],
                |r| r.get(0),
            )
            .unwrap();
        if left == 0 {
            break;
        }
    }
    let orphans: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM group_epochs WHERE id=?1",
            [epoch0.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(orphans, 0, "orphan epoch must be reclaimed");
    let active: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM group_epochs WHERE id=?1",
            [epoch1.as_slice()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(active, 1, "active epoch must survive GC");
}
