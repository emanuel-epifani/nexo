use super::*;

const COUNT: usize = 500_000;

/// Depth is the initial backlog for push and mixed. Pop and ack drain
/// N FIFO messages after push. Mixed counts confirmed deliveries,
/// with latency measured from the consume request through ack.
#[tokio::test]
#[ignore = "release benchmark with up to one million pending messages"]
async fn bench_queue_depth() {
    const BATCH: usize = 100;
    const N: usize = 20_000;
    let payload = Bytes::from_static(&[42; 64]);
    let batch = vec![(payload.clone(), 0); BATCH];
    for depth in [0, 100_000, 1_000_000] {
        let (manager, _tmp) = setup_queue_manager().await;
        let q = format!("depth_{depth}");
        manager
            .create_queue(q.clone(), QueueCreateOptions::default())
            .await
            .unwrap();
        for _ in 0..depth / BATCH {
            manager.push_batch(q.clone(), batch.clone()).await.unwrap();
        }

        let mut push = Benchmark::start(&format!("QUEUE depth={depth} PUSH x100"), N);
        for _ in 0..N / BATCH {
            let start = Instant::now();
            manager.push_batch(q.clone(), batch.clone()).await.unwrap();
            push.record(start.elapsed());
        }
        push.stop();

        let mut deliveries = Vec::with_capacity(N);
        let mut pop = Benchmark::start(&format!("QUEUE depth={depth} POP"), N);
        for _ in 0..N {
            let start = Instant::now();
            let msg = manager.pop(&q).await.unwrap().expect("prefilled queue");
            pop.record(start.elapsed());
            deliveries.push((msg.id, msg.delivery_token));
        }
        pop.stop();
        let mut ack = Benchmark::start(&format!("QUEUE depth={depth} ACK"), N);
        for (id, token) in deliveries {
            let start = Instant::now();
            assert!(manager.ack(&q, id, token).await.unwrap());
            ack.record(start.elapsed());
        }
        ack.stop();

        let mut mixed = Benchmark::start(&format!("QUEUE depth={depth} PUSH + POP + ACK"), N);
        let producer = async {
            for _ in 0..N {
                manager.push(q.clone(), payload.clone(), 0).await.unwrap();
            }
        };
        let consumer = async {
            for _ in 0..N {
                let start = Instant::now();
                let mut page = manager
                    .consume_batch(q.clone(), Some(1), Some(5000))
                    .await
                    .unwrap();
                let msg = page.pop().expect("producer stalled");
                assert!(manager.ack(&q, msg.id, msg.delivery_token).await.unwrap());
                mixed.record(start.elapsed());
            }
        };
        tokio::join!(producer, consumer);
        mixed.stop();
        manager.shutdown().await;
    }
}

#[tokio::test]
async fn bench_queue_throughput() {
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("bench_async_{}", Uuid::new_v4());
    let config = QueueCreateOptions {
        ..Default::default()
    };
    manager.create_queue(q.clone(), config).await.unwrap();

    let stats = manager.sql_stats();
    let mut bench = Benchmark::start("PUSH - Queue Throughput (Sequential)", COUNT);
    for _ in 0..COUNT {
        let start = Instant::now();
        manager
            .push(q.clone(), Bytes::from("data"), 0)
            .await
            .unwrap();
        bench.record(start.elapsed());
    }
    // Wait for flush to happen in background (optional, just to be fair to disk)
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (s, f, e, c) = manager.sql_stats();
    println!(
        "   SQL stmts:   {} ({:.2}/op) | flushes {} | exec {:.1}ms | commit {:.1}ms",
        s - stats.0,
        (s - stats.0) as f64 / COUNT as f64,
        f - stats.1,
        (e - stats.2) as f64 / 1e6,
        (c - stats.3) as f64 / 1e6,
    );
    bench.stop();
}

/// Concurrent single pushes: the drain merges what concurrent
/// submitters leave in the channel — organic commit batching.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn bench_queue_throughput_concurrent() {
    const TASKS: usize = 16;
    const PER_TASK: usize = 5_000;
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("bench_concurrent_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    let stats = manager.sql_stats();
    let mut bench = Benchmark::start("QUEUE PUSH concurrent x16", TASKS * PER_TASK);
    let mut handles = Vec::with_capacity(TASKS);
    for _ in 0..TASKS {
        let m = Arc::clone(&manager);
        let queue = q.clone();
        handles.push(tokio::spawn(async move {
            let mut latencies = Vec::with_capacity(PER_TASK);
            for _ in 0..PER_TASK {
                let t0 = Instant::now();
                m.push(queue.clone(), Bytes::from("data"), 0).await.unwrap();
                latencies.push(t0.elapsed());
            }
            latencies
        }));
    }
    for h in handles {
        for d in h.await.unwrap() {
            bench.record(d);
        }
    }
    bench.stop();
    let (s, f, e, c) = manager.sql_stats();
    println!(
        "   SQL stmts:   {} ({:.2}/op) | flushes {} | exec {:.1}ms | commit {:.1}ms",
        s - stats.0,
        (s - stats.0) as f64 / (TASKS * PER_TASK) as f64,
        f - stats.1,
        (e - stats.2) as f64 / 1e6,
        (c - stats.3) as f64 / 1e6,
    );
}

/// Batched pushes: one request = one transaction slice carrying N rows —
/// the fast path the API is shaped around.
#[tokio::test]
async fn bench_queue_push_batch() {
    const BATCH: usize = 100;
    const BATCHES: usize = 5_000;
    let (manager, _tmp) = setup_queue_manager().await;
    let q = format!("bench_batch_{}", Uuid::new_v4());
    manager
        .create_queue(q.clone(), QueueCreateOptions::default())
        .await
        .unwrap();

    let stats = manager.sql_stats();
    let mut bench = Benchmark::start("QUEUE PUSH BATCH 100", BATCH * BATCHES);
    let items: Vec<(Bytes, u8)> = (0..BATCH).map(|_| (Bytes::from("data"), 0u8)).collect();
    for _ in 0..BATCHES {
        let start = Instant::now();
        manager.push_batch(q.clone(), items.clone()).await.unwrap();
        for _ in 0..BATCH {
            bench.record(start.elapsed());
        }
    }
    bench.stop();
    let (s, f, e, c) = manager.sql_stats();
    println!(
        "   SQL stmts:   {} ({:.2}/op) | flushes {} | exec {:.1}ms | commit {:.1}ms",
        s - stats.0,
        (s - stats.0) as f64 / (BATCH * BATCHES) as f64,
        f - stats.1,
        (e - stats.2) as f64 / 1e6,
        (c - stats.3) as f64 / 1e6,
    );
}
