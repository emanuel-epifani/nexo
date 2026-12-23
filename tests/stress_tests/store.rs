use super::*;

const COUNT: usize = 200_000;

#[tokio::test]
async fn bench_write_throughput() {
    let (manager, _tmp) = setup_store_manager().await;

    let mut bench = Benchmark::start("STORE - Write (PUT)", COUNT);

    for i in 0..COUNT {
        let start = Instant::now();
        let key = i.to_string();
        let _ = manager.map.set(key, Bytes::from("data"), None);
        bench.record(start.elapsed());
    }
    bench.stop();
}

#[tokio::test]
async fn bench_read_throughput() {
    let (manager, _tmp) = setup_store_manager().await;

    // Pre-fill
    for i in 0..COUNT {
        let key = i.to_string();
        let _ = manager.map.set(key, Bytes::from("data"), None);
    }

    let mut bench = Benchmark::start("STORE - Read (GET)", COUNT);
    for i in 0..COUNT {
        let start = Instant::now();
        let key = i.to_string();
        let _ = manager.map.get(&key).unwrap();
        bench.record(start.elapsed());
    }
    bench.stop();
}
