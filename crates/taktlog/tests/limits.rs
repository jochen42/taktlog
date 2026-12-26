//! Measurements of the limits, with the real binary and its default values. They need an
//! optimized build, a computer with 32 GiB, and no other load:
//!
//! `cargo test --profile measure -p taktlog --test limits -- --ignored --nocapture --test-threads=1`

mod cluster;

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use cluster::{Cluster, text, until};
use reqwest::Method;
use tokio::time::sleep;

const MIB: f64 = 1_048_576.0;
const CLIENTS: usize = 8;

/// The shape of the rows decides how much memory a row needs.
#[derive(Clone, Copy, Debug)]
enum Shape {
    /// 500 series with one tag, and 30 numbers in a row.
    Numbers,
    /// 5,000 series with six tags, and two numbers in a row.
    Tags,
    /// One text of 200 bytes in a row, and each one is different.
    Texts,
}

fn lines(shape: Shape, first: i64, rows: i64) -> String {
    let mut lines = String::new();
    for i in first..first + rows {
        let _ = match shape {
            Shape::Numbers => {
                let _ = write!(lines, "m,host=host-{} f0={i}i", i % 500);
                for field in 1..30 {
                    let _ = write!(lines, ",f{field}={}", (i * field) as f64 * 0.37);
                }
                writeln!(lines, " {}", i / 500)
            }
            Shape::Tags => {
                let k = i % 5000;
                writeln!(
                    lines,
                    "m,host=host-{k},region=region-{},zone=zone-{},service=service-{},\
                     version=1.{}.0,instance=instance-{k} f0={i}i,v={} {}",
                    k % 7,
                    k % 21,
                    k % 40,
                    k % 13,
                    i as f64 * 0.37,
                    i / 5000
                )
            }
            Shape::Texts => {
                let text = format!("{:016x}", (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15));
                writeln!(
                    lines,
                    "m,host=host-{} f0={i}i,s=\"{}\" {}",
                    i % 50,
                    text.repeat(12),
                    i / 50
                )
            }
        };
    }
    lines
}

fn report(name: &str, times: &mut [Duration]) {
    times.sort();
    let at = |part: f64| times[((times.len() - 1) as f64 * part) as usize];
    println!(
        "{name}: {} times, p50 {:?}, p99 {:?}, max {:?}",
        times.len(),
        at(0.5),
        at(0.99),
        at(1.0)
    );
}

async fn bucket_size(cluster: &Cluster) -> f64 {
    let objects = cluster.objects().await;
    objects.iter().map(|(_, size)| *size as f64).sum()
}

async fn metric(cluster: &Cluster, node: usize, name: &str) -> Option<f64> {
    let url = format!("{}/metrics", cluster.url(node));
    let all = text(cluster.client.get(url)).await.ok()?;
    let line = all
        .lines()
        .find(|line| line.starts_with(&format!("{name} ")))?;
    line.rsplit(' ').next()?.parse().ok()
}

/// The highest value of the memory of each node, until the drop.
struct Peak {
    values: Arc<[AtomicU64; 3]>,
    task: tokio::task::JoinHandle<()>,
}

impl Peak {
    fn start(cluster: &Arc<Cluster>) -> Self {
        let values: Arc<[AtomicU64; 3]> = Arc::default();
        let (cluster, to) = (Arc::clone(cluster), Arc::clone(&values));
        let task = tokio::spawn(async move {
            loop {
                for node in 0..3 {
                    let memory = metric(&cluster, node, "taktlog_process_memory_bytes").await;
                    to[node].fetch_max(memory.unwrap_or(0.0) as u64, SeqCst);
                }
                sleep(Duration::from_millis(100)).await;
            }
        });
        Self { values, task }
    }

    async fn end(self, name: &str) {
        self.task.abort();
        let _ = self.task.await;
        let values = self
            .values
            .each_ref()
            .map(|v| (v.load(SeqCst) as f64 / MIB) as u64);
        println!("memory of the nodes, highest, {name}: {values:?} MiB");
    }
}

async fn write(cluster: &Cluster, node: usize, db: usize, lines: String) -> Result<(), String> {
    let path = format!("/api/v3/write_lp?db=db{db}&precision=second");
    let request = cluster.request(node, Method::POST, &path, &cluster.token);
    text(request.body(lines)).await.map(drop)
}

async fn count(cluster: &Cluster, node: usize) -> i64 {
    let mut rows = 0;
    for db in 0..CLIENTS {
        let request = cluster.request(node, Method::GET, "/api/v3/query_sql", &cluster.token);
        let db = format!("db{db}");
        let query = [
            ("db", db.as_str()),
            ("q", "SELECT count(*) AS n, count(DISTINCT f0) AS d FROM m"),
            ("format", "json"),
        ];
        let answer = until(async || text(request.try_clone().unwrap().query(&query)).await).await;
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer[0]["n"], answer[0]["d"], "a row is there two times");
        rows += answer[0]["n"].as_i64().unwrap();
    }
    rows
}

/// The bucket does not answer, thus the buffer becomes full. Then all processes end, and start
/// again. Then the bucket answers.
async fn full_buffer(shape: Shape, rows_per_request: i64) {
    println!("--- {shape:?}, {rows_per_request} rows in a request");
    let mut cluster = Cluster::start(&[]).await;
    // The first write makes the cluster the owner of the bucket.
    write(&cluster, 0, 0, lines(shape, 0, 1)).await.unwrap();
    sleep(Duration::from_secs(1)).await;
    let term = metric(&cluster, 0, "taktlog_raft_term").await;
    cluster.permit_bucket(false);
    let cluster = Arc::new(cluster);
    let peak = Peak::start(&cluster);
    let (start, full) = (Instant::now(), Arc::new(AtomicBool::new(false)));
    let (rows, bytes) = (Arc::new(AtomicI64::new(0)), Arc::new(AtomicU64::new(0)));
    let clients = (0..CLIENTS).map(|db| {
        let (cluster, full) = (Arc::clone(&cluster), Arc::clone(&full));
        let (rows, bytes) = (Arc::clone(&rows), Arc::clone(&bytes));
        tokio::spawn(async move {
            let (mut times, mut row) = (Vec::new(), 0);
            while !full.load(SeqCst) {
                let lines = lines(shape, row, rows_per_request);
                let (size, begin) = (lines.len() as u64, Instant::now());
                match write(&cluster, db % 3, db, lines).await {
                    Ok(()) => {
                        times.push(begin.elapsed());
                        bytes.fetch_add(size, SeqCst);
                        rows.fetch_add(rows_per_request, SeqCst);
                        row += rows_per_request;
                    }
                    Err(error) => {
                        assert!(error.contains("the buffer is full"), "{error}");
                        full.store(true, SeqCst);
                    }
                }
                assert!(
                    begin.duration_since(start) < Duration::from_secs(300),
                    "never full"
                );
            }
            times
        })
    });
    let mut times = Vec::new();
    for client in clients.collect::<Vec<_>>() {
        times.extend(client.await.unwrap());
    }
    let (seconds, rows) = (start.elapsed().as_secs_f64(), rows.load(SeqCst));
    let mebibytes = bytes.load(SeqCst) as f64 / MIB;
    println!(
        "the buffer is full after {seconds:.1} s: {rows} rows, {mebibytes:.0} MiB of text, \
         {:.0} rows and {:.1} MiB in a second",
        rows as f64 / seconds,
        mebibytes / seconds
    );
    report("write", &mut times);
    assert_eq!(
        metric(&cluster, 0, "taktlog_raft_term").await,
        term,
        "an election"
    );
    peak.end("while the buffer fills").await;
    sleep(Duration::from_secs(3)).await;
    for node in 0..3 {
        let buffer = metric(&cluster, node, "taktlog_buffer_bytes")
            .await
            .unwrap();
        let memory = metric(&cluster, node, "taktlog_process_memory_bytes").await;
        let disk = cluster.log_size(node);
        println!(
            "node {node}: buffer {:.0} MiB, process {:.0} MiB, log and snapshots {:.0} MiB",
            buffer / MIB,
            memory.unwrap() / MIB,
            disk as f64 / MIB
        );
    }
    let written = count(&cluster, 0).await;
    // A refused request has no effect. The first row of the test is in the first client too.
    assert_eq!(written, rows);

    // All nodes crash with a full buffer.
    let mut cluster = Arc::into_inner(cluster).expect("a task has the cluster");
    for node in 0..3 {
        cluster.end(node, "-KILL");
    }
    let start = Instant::now();
    for node in 0..3 {
        cluster.start_node(node);
    }
    let mut ready = [None; 3];
    while ready.contains(&None) {
        for (node, ready) in ready.iter_mut().enumerate() {
            if ready.is_none() && cluster.status(node, "/ready").await.is_ok_and(|s| s == 200) {
                *ready = Some(start.elapsed());
            }
        }
        assert!(
            start.elapsed() < Duration::from_secs(600),
            "a node is not ready"
        );
        sleep(Duration::from_millis(50)).await;
    }
    println!(
        "ready after a crash of all nodes: {:?}",
        ready.map(Option::unwrap)
    );
    assert_eq!(count(&cluster, 1).await, rows);

    // The bucket answers. The writes continue, and the buffer becomes empty.
    cluster.permit_bucket(true);
    let start = Instant::now();
    let cluster = Arc::new(cluster);
    let peak = Peak::start(&cluster);
    until(async || write(&cluster, 0, 0, lines(shape, 0, 1)).await).await;
    println!("the first write after {:?}", start.elapsed());
    loop {
        // Only the leader measures an empty buffer first. Each node applies the same entries.
        let buffer = metric(&cluster, 0, "taktlog_buffer_bytes")
            .await
            .unwrap_or(f64::MAX);
        if buffer < 64.0 * MIB {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(600), "{buffer} bytes");
        sleep(Duration::from_millis(100)).await;
    }
    println!("the buffer is in files after {:?}", start.elapsed());
    peak.end("while the buffer goes into files").await;
    let files = metric(&cluster, 0, "taktlog_files").await;
    println!(
        "files: {files:?}, bucket {:.0} MiB",
        bucket_size(&cluster).await / MIB
    );
    assert_eq!(count(&cluster, 2).await, rows);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn a_full_buffer_of_numbers() {
    full_buffer(Shape::Numbers, 2000).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn a_full_buffer_of_tags() {
    full_buffer(Shape::Tags, 5000).await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn a_full_buffer_of_texts() {
    full_buffer(Shape::Texts, 5000).await;
}

/// The writes of many clients at the same time, with small and with large requests.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn the_writes_of_many_clients() {
    let cluster = Arc::new(Cluster::start(&[]).await);
    let term = metric(&cluster, 0, "taktlog_raft_term").await;
    let mut first = 0;
    let steps = [
        (1, 1),
        (64, 1),
        (256, 1),
        (8, 5000),
        (64, 5000),
        (64, 20_000),
    ];
    // For example `TAKTLOG_STEP=5` for the last one alone.
    let only = std::env::var("TAKTLOG_STEP");
    let only = only.ok().map(|step| step.parse::<usize>().unwrap());
    let steps = steps.into_iter().enumerate();
    for (_, (clients, rows)) in steps.filter(|(i, _)| only.is_none_or(|only| only == *i)) {
        let peak = Peak::start(&cluster);
        let (start, time) = (Instant::now(), Duration::from_secs(10));
        first += 100_000_000;
        let tasks: Vec<_> = (0..clients)
            .map(|client| {
                let cluster = Arc::clone(&cluster);
                tokio::spawn(async move {
                    let (mut times, mut errors) = (Vec::new(), Vec::new());
                    let mut row = first + client as i64 * 1_000_000;
                    while start.elapsed() < time {
                        let lines = lines(Shape::Tags, row, rows);
                        let begin = Instant::now();
                        match write(&cluster, client % 3, client % CLIENTS, lines).await {
                            Ok(()) => {
                                let time = begin.elapsed();
                                times.push(time);
                                if time > Duration::from_secs(3) {
                                    let at = begin.duration_since(start);
                                    println!("a write of {time:?} that began at {at:?}");
                                }
                            }
                            Err(error) => {
                                errors.push(error);
                                sleep(Duration::from_millis(100)).await;
                            }
                        }
                        row += rows;
                    }
                    (times, errors)
                })
            })
            .collect();
        let (mut times, mut errors) = (Vec::new(), Vec::new());
        for task in tasks {
            let (t, e) = task.await.unwrap();
            times.extend(t);
            errors.extend(e);
        }
        let seconds = start.elapsed().as_secs_f64();
        println!(
            "--- {clients} clients, {rows} rows in a request: {:.0} requests and {:.0} rows in a \
             second, {} refused",
            times.len() as f64 / seconds,
            (times.len() as i64 * rows) as f64 / seconds,
            errors.len()
        );
        errors.sort();
        errors.dedup();
        errors.truncate(3);
        println!("{errors:?}");
        report("write", &mut times);
        peak.end("in this step").await;
    }
    assert_eq!(
        metric(&cluster, 0, "taktlog_raft_term").await,
        term,
        "an election"
    );
}
