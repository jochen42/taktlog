//! Measurements, not tests of a behaviour. They need an optimized build:
//!
//! `cargo test --profile measure -p taktlog_node --test measure -- --ignored --nocapture`

mod common;
mod ports;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::Cluster;
use influxdb3_write::ChunkFilter;
use object_store::memory::InMemory;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use openraft::async_runtime::WatchReceiver;
use taktlog_node::engine::batches;
use taktlog_node::settings::{Settings, Times};

const SERIES: usize = 1000;
const BATCH: usize = 10_000;

fn lines(batch: usize) -> String {
    let mut lines = String::new();
    for i in 0..BATCH {
        let row = batch * BATCH + i;
        let (series, time) = (row % SERIES, (row / SERIES) as u64 * 1_000_000_000);
        let value = row as f64 * 0.37;
        lines += &format!(
            "cpu,host=host-{series},region=r{} a={value},b={},c={},d={row}i,e={}i {time}\n",
            series % 10,
            value * 2.0,
            value / 3.0,
            row * 7
        );
    }
    lines
}

fn report(name: &str, mut times: Vec<Duration>) {
    times.sort();
    let at = |part: f64| times[((times.len() - 1) as f64 * part) as usize];
    println!(
        "{name}: {} times, median {:?}, 99% {:?}, longest {:?}",
        times.len(),
        at(0.5),
        at(0.99),
        at(1.0)
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn the_copy_under_the_lock() {
    let cluster = Cluster::start_with(|settings: &mut Settings| {
        settings.times = Times::default();
    })
    .await;
    let cluster = Arc::new(cluster);
    let leader = cluster.leader().await.core.id;
    let term = |cluster: &Cluster| {
        let metrics = cluster.node(leader).core.raft.metrics();
        metrics.borrow_watched().current_term
    };
    let first_term = term(&cluster);
    let mut written = 0;
    for rows in [100_000, 1_000_000, 2_000_000] {
        let start = Instant::now();
        let mut times = Vec::new();
        let before = written;
        while written * BATCH < rows {
            let lines = lines(written);
            let start = Instant::now();
            cluster.node(leader).write("db", &lines).await.unwrap();
            times.push(start.elapsed());
            written += 1;
        }
        let speed = ((written - before) * BATCH) as f64 / start.elapsed().as_secs_f64();
        println!("--- {rows} rows, one writer: {speed:.0} rows in a second");
        report("write of 10000 rows", times);
        let node = cluster.node(leader);
        let mebibytes = node.core.shared.buffer_bytes() >> 20;
        println!("the buffer has {mebibytes} MiB");

        let mut copies = Vec::new();
        let table = node.catalog.db_schema("db").unwrap();
        let table = table.table_definition("cpu").unwrap();
        for _ in 0..5 {
            let state = node.core.shared.state.read();
            let start = Instant::now();
            for generation in state.generations.values() {
                for tables in generation.buffer.db_to_table.values() {
                    let buffer = &tables[&table.table_id];
                    let copied = batches(buffer, &table, &ChunkFilter::default()).unwrap();
                    assert!(!copied.is_empty());
                }
            }
            copies.push(start.elapsed());
        }
        report("copy of the table under the lock", copies);
    }

    // Entries near the limit. The other writes and the heartbeats wait behind them.
    let mut times = Vec::new();
    for i in 0..10 {
        let mut lines = String::new();
        for k in 0..240 {
            let text = format!("{i}-{k}-").repeat(60_000 / 4);
            lines += &format!("large,k={k} s=\"{}\" {i}\n", &text[..60_000]);
        }
        let start = Instant::now();
        cluster.node(leader).write("db", &lines).await.unwrap();
        times.push(start.elapsed());
    }
    println!("--- large entries");
    report("write of 14 MB", times);
    assert_eq!(term(&cluster), first_term, "the writes caused an election");

    // Queries of the complete table on the leader, and writes at the same time.
    let done = Arc::new(AtomicBool::new(false));
    let queries: Vec<_> = (0..4)
        .map(|_| {
            let (cluster, done) = (Arc::clone(&cluster), Arc::clone(&done));
            tokio::spawn(async move {
                let mut times = Vec::new();
                while !done.load(Ordering::SeqCst) {
                    let start = Instant::now();
                    let query = "SELECT region, avg(a), max(d) FROM cpu GROUP BY region";
                    cluster.node(leader).sql("db", query).await.unwrap();
                    times.push(start.elapsed());
                }
                times
            })
        })
        .collect();
    let (start, mut writes) = (Instant::now(), Vec::new());
    while start.elapsed() < Duration::from_secs(15) {
        let start = Instant::now();
        let line = format!("small,k=0 v={}i 0", writes.len());
        cluster.node(leader).write("db", &line).await.unwrap();
        writes.push(start.elapsed());
    }
    done.store(true, Ordering::SeqCst);
    println!("--- 4 clients with queries of the complete table");
    report("write of 1 row", writes);
    let mut times = Vec::new();
    for query in queries {
        times.extend(query.await.unwrap());
    }
    report("query", times);
    assert_eq!(term(&cluster), first_term, "the queries caused an election");
}

/// Queries with many files, and a bucket that needs 40 ms for each request.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn queries_with_many_files() {
    const FILES: i64 = 5000;
    const MINUTE: i64 = 60_000_000_000;
    let slow = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let cluster = Cluster::start_on(Arc::clone(&slow) as _, |settings: &mut Settings| {
        settings.times = Times::default();
    })
    .await;
    for first in (0..FILES).step_by(500) {
        let mut lines = String::new();
        for i in first..first + 500 {
            for host in 0..20 {
                let time = i * MINUTE + host * 1_000_000_000;
                lines += &format!("cpu,host=h{host} a={i}i,b={}.5 {time}\n", i * host);
            }
        }
        cluster.nodes[0].write("db", &lines).await.unwrap();
    }
    let leader = cluster.leader().await;
    leader.flusher.check().await.unwrap();
    let generation = leader.seal().await.unwrap();
    let start = Instant::now();
    let files = leader.export(generation).await.unwrap();
    assert_eq!(files.len() as i64, FILES);
    leader.commit(generation, files).await.unwrap();
    println!(
        "flush of {FILES} files without a delay: {:?}",
        start.elapsed()
    );
    slow.config_mut(|config| config.wait_get_per_call = Duration::from_millis(40));
    let node = cluster.follower().await;
    let end = 60 * MINUTE;
    let hour = format!("time < arrow_cast({end}, 'Timestamp(Nanosecond, None)')");
    for (name, filter) in [("one hour", hour.as_str()), ("all files", "true")] {
        let sql = format!("SELECT host, sum(a), max(b) FROM cpu WHERE {filter} GROUP BY host");
        for attempt in ["first", "second"] {
            let start = Instant::now();
            node.sql("db", &sql).await.unwrap();
            println!("{name}, {attempt} query: {:?}", start.elapsed());
        }
    }
}

/// A backfill gives a flush with many small files. The bucket needs some time for each one.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn a_flush_with_many_files() {
    const FILES: i64 = 10_000;
    const MINUTE: i64 = 60_000_000_000;
    let slow = Arc::new(ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig::default(),
    ));
    let cluster = Cluster::start_on(Arc::clone(&slow) as _, |settings: &mut Settings| {
        settings.times = Times::default();
    })
    .await;
    cluster.leader().await.flusher.check().await.unwrap();
    for wait in [0, 50, 100] {
        for first in (0..FILES).step_by(100) {
            let mut lines = String::new();
            for i in first..first + 100 {
                for second in 0..60 {
                    let fields: Vec<_> = (0..30).map(|f| format!("f{f}={}.5", i * f)).collect();
                    let time = i * MINUTE + second * 1_000_000_000;
                    lines += &format!("cpu,host=h {} {time}\n", fields.join(","));
                }
            }
            cluster.nodes[0].write("db", &lines).await.unwrap();
        }
        let leader = cluster.leader().await;
        let generation = leader.seal().await.unwrap();
        slow.config_mut(|config| config.wait_put_per_call = Duration::from_millis(wait));
        let start = Instant::now();
        let files = leader.export(generation).await.unwrap();
        let export = start.elapsed();
        assert_eq!(files.len() as i64, FILES);
        leader.commit(generation, files).await.unwrap();
        let commit = start.elapsed() - export;
        println!("{FILES} files, {wait} ms for a write: export {export:?}, commit {commit:?}");
        slow.config_mut(|config| config.wait_put_per_call = Duration::ZERO);
    }
}
