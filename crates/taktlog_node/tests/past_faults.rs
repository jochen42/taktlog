//! Faults that older systems of this kind had. Each test is one fault that could also occur in
//! taktlog. Section 15 of the design has the list, also with the faults of later phases.

mod common;
mod ports;

use std::collections::BTreeSet;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use async_trait::async_trait;
use bytes::Bytes;
use common::{Cluster, eventually, here, number};
use futures::stream::BoxStream;
use influxdb3_wal::{Field, FieldData, Row, TableChunks, WriteBatch};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parquet::file::metadata::ParquetMetaDataReader;
use taktlog_node::entry::{Content, FileEntry, LogEntry};
use taktlog_node::node::Node;
use taktlog_node::queries::Query;

const MINUTE: i64 = 60_000_000_000;

/// A bucket that can fail.
#[derive(Debug, Default)]
struct Bucket {
    objects: InMemory,
    down: AtomicBool,
    /// The object is in the bucket, and the client gets an error.
    loses_answers: AtomicBool,
    /// The number of reads that still succeed.
    reads: AtomicI64,
    /// The time of a write in milliseconds.
    write_time: AtomicU64,
    limits_reads: AtomicBool,
    read_bytes: AtomicU64,
}

impl fmt::Display for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bucket")
    }
}

fn failure() -> object_store::Error {
    object_store::Error::Generic {
        store: "test",
        source: "the bucket does not answer".into(),
    }
}

impl Bucket {
    fn check(&self) -> Result<()> {
        match self.down.load(Ordering::SeqCst) {
            true => Err(failure()),
            false => Ok(()),
        }
    }

    fn check_read(&self) -> Result<()> {
        self.check()?;
        let limited = self.limits_reads.load(Ordering::SeqCst);
        match limited && self.reads.fetch_sub(1, Ordering::SeqCst) <= 0 {
            true => Err(failure()),
            false => Ok(()),
        }
    }

    fn permit_reads(&self, count: Option<i64>) {
        self.reads.store(count.unwrap_or(0), Ordering::SeqCst);
        self.limits_reads.store(count.is_some(), Ordering::SeqCst);
    }
}

#[async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        to: &Path,
        data: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.check()?;
        let time = self.write_time.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(time)).await;
        let result = self.objects.put_opts(to, data, options).await?;
        match self.loses_answers.load(Ordering::SeqCst) {
            true => Err(failure()),
            false => Ok(result),
        }
    }

    async fn put_multipart_opts(
        &self,
        to: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.check()?;
        self.objects.put_multipart_opts(to, options).await
    }

    async fn get_opts(&self, from: &Path, options: GetOptions) -> Result<GetResult> {
        self.check_read()?;
        let result = self.objects.get_opts(from, options).await?;
        let bytes = result.range.end - result.range.start;
        self.read_bytes.fetch_add(bytes, Ordering::SeqCst);
        Ok(result)
    }

    async fn get_ranges(&self, from: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.check_read()?;
        self.objects.get_ranges(from, ranges).await
    }

    async fn delete(&self, path: &Path) -> Result<()> {
        self.check()?;
        self.objects.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.objects.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.check()?;
        self.objects.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.check()?;
        self.objects.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.check()?;
        self.objects.copy_if_not_exists(from, to).await
    }
}

async fn cluster_with_bucket() -> (Cluster, Arc<Bucket>) {
    let bucket = Arc::new(Bucket::default());
    let cluster = Cluster::start_on(Arc::clone(&bucket) as _, |_| {}).await;
    (cluster, bucket)
}

/// Moves all rows of the buffer into files. A follower exports, and the leader commits.
async fn flush(cluster: &Cluster) -> Vec<FileEntry> {
    let leader = cluster.leader().await;
    let generation = leader.seal().await.unwrap();
    let files = cluster.follower().await.export(generation).await.unwrap();
    leader.commit(generation, files.clone()).await.unwrap();
    files
}

/// The result on each node, also when it is an error.
async fn on_each_node(cluster: &Cluster, query: &str) -> Vec<anyhow::Result<String>> {
    let mut results = Vec::new();
    for node in &cluster.nodes {
        results.push(here(node, query).await);
    }
    results
}

/// The sort of the planner is not stable. Two rows with one key in one chunk could thus return
/// the old value, without an error, and only with many rows.
#[tokio::test(flavor = "multi_thread")]
async fn the_newest_of_many_writes_of_each_row_wins() {
    const ROWS: i64 = 6000;
    let cluster = Cluster::start().await;
    let write = async |round: i64| {
        for part in 0..4 {
            let lines: String = (part * ROWS / 4..(part + 1) * ROWS / 4)
                .map(|i| {
                    format!(
                        "n,k={} v={}i {}\n",
                        i % 7,
                        round * 10 + i % 10,
                        i * 1_000_000
                    )
                })
                .collect();
            let node = &cluster.nodes[(round + part) as usize % 3];
            node.write("db", &lines).await.unwrap();
        }
    };
    let check = async |round: i64| {
        let rows = cluster
            .sql("SELECT count(*), min(v - v % 10), max(v - v % 10), sum(v) FROM n")
            .await;
        let sum = ROWS * round * 10 + ROWS / 10 * 45;
        let values = [ROWS, round * 10, round * 10, sum].map(|v| v.to_string());
        let found: Vec<_> = (rows.lines().nth(3).unwrap().split('|'))
            .map(str::trim)
            .filter(|cell| !cell.is_empty())
            .collect();
        assert_eq!(found, values, "round {round}");
    };
    for round in 1..=3 {
        write(round).await;
    }
    check(3).await;
    // Two generations in the buffer, then a file and the buffer, then two files.
    let leader = cluster.leader().await;
    let first = leader.seal().await.unwrap();
    write(4).await;
    write(5).await;
    check(5).await;
    let files = leader.export(first).await.unwrap();
    leader.commit(first, files).await.unwrap();
    check(5).await;
    flush(&cluster).await;
    check(5).await;
}

/// The fields of a row arrive in more than one write, and a flush cuts between them. The parts
/// had different partition IDs, thus a query returned two rows.
#[tokio::test(flavor = "multi_thread")]
async fn fields_that_arrive_in_parts_are_one_row() {
    let cluster = Cluster::start().await;
    let query = "SELECT count(*) AS n, count(a) AS a, count(b) AS b, count(c) AS c, \
                 sum(a + b + c) AS s FROM n";
    let write = async |field: &str| {
        // The rows are in different gen1 times, and the first row is not the oldest one.
        let lines: String = (0..200)
            .rev()
            .map(|i| format!("n,k={} {field}={i}i {}\n", i % 3, i * MINUTE / 2))
            .collect();
        cluster.nodes[1].write("db", &lines).await.unwrap();
    };
    write("a").await;
    flush(&cluster).await;
    write("b").await;
    let leader = cluster.leader().await;
    leader.seal().await.unwrap();
    write("c").await;
    let expected = cluster.sql(query).await;
    let cells = format!("| 200 | 200 | 200 | 200 | {} |", 3 * 199 * 200 / 2);
    assert!(expected.contains(&cells), "{expected}");
    // The sealed generation, and then the open one.
    for generation in [2, 3] {
        if generation == 3 {
            leader.seal().await.unwrap();
        }
        let files = leader.export(generation).await.unwrap();
        leader.commit(generation, files).await.unwrap();
        assert_eq!(cluster.sql(query).await, expected);
    }
}

/// The time range of a file came from its first and its last row. The rows have the order of
/// their series, thus the range was too small, and a query did not read the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_small_time_range_finds_each_row_of_a_file() {
    let cluster = Cluster::start().await;
    // The series in the middle has the oldest and the newest row.
    let mut lines = String::new();
    for (series, times) in [("a", 20..30), ("b", 0..60), ("c", 25..35)] {
        for second in times {
            lines += &format!("n,k={series} v=1i {}\n", second * 1_000_000_000_i64);
        }
    }
    cluster.nodes[0].write("db", &lines).await.unwrap();
    let query = |from: usize| {
        format!(
            "SELECT count(*) FROM n WHERE time >= '1970-01-01T00:00:{from:02}Z' \
             AND time < '1970-01-01T00:00:{:02}Z'",
            from + 5
        )
    };
    let mut before = Vec::new();
    for from in (0..55).step_by(5) {
        before.push(number(&cluster.nodes[0], &query(from)).await.unwrap());
    }
    assert_eq!(before.iter().sum::<i64>(), 75);
    let files = flush(&cluster).await;
    let ranges: Vec<_> = files.iter().map(|f| (f.min_time, f.max_time)).collect();
    assert_eq!(ranges, [(0, 59_000_000_000)]);
    for (i, from) in (0..55).step_by(5).enumerate() {
        for node in &cluster.nodes {
            let rows = number(node, &query(from)).await.unwrap();
            assert_eq!(rows, before[i], "from second {from}");
        }
    }
}

/// The names were a part of the paths in the bucket, and one part of the code encoded them two
/// times.
/// The choice of the chunks converted a day back to midnight: only the first chunk of the day was
/// in the result.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_on_a_part_of_the_time_finds_all_rows() {
    let (cluster, _) = cluster_with_bucket().await;
    // One row for each minute of two days. Each minute is a different chunk.
    let lines: Vec<_> = (0..2880)
        .map(|i| format!("m v={i}i {}", i * MINUTE))
        .collect();
    for lines in lines.chunks(500) {
        cluster.nodes[0]
            .write("db", &lines.join("\n"))
            .await
            .unwrap();
    }
    let cases = [
        ("time::date = '1970-01-01'", 1440),
        ("time::date <= '1970-01-01'", 1440),
        ("time::date BETWEEN '1970-01-01' AND '1970-01-01'", 1440),
        ("time::date > '1970-01-01'", 1440),
        ("time::date IN ('1970-01-02')", 1440),
        ("NOT (time::date = '1970-01-02')", 1440),
        (
            "time::date = '1970-01-01' AND time >= '1970-01-01T23:00:00Z'",
            60,
        ),
        ("date_trunc('day', time) = '1970-01-02T00:00:00Z'", 1440),
        ("date_trunc('hour', time) = '1970-01-02T01:00:00Z'", 60),
        ("time + INTERVAL '1 day' < '1970-01-02T01:00:00Z'", 60),
        ("time + INTERVAL '1 month' < '1970-02-01T01:00:00Z'", 60),
        ("time < '1970-01-01T01:00:00Z'", 60),
        ("time::timestamp < '1970-01-01T01:00:00'", 60),
    ];
    for place in ["buffer", "files"] {
        for (filter, rows) in cases {
            let query = format!("SELECT count(*) FROM m WHERE {filter}");
            for node in &cluster.nodes {
                let found = number(node, &query).await;
                assert_eq!(found.ok(), Some(rows), "{place}: {filter}");
            }
        }
        if place == "buffer" {
            flush(&cluster).await;
        }
    }
}

/// Faults of DataFusion 52.5: a wrong result without an error.
#[tokio::test(flavor = "multi_thread")]
async fn the_corrections_of_the_query_engine_are_in_the_build() {
    let (cluster, _) = cluster_with_bucket().await;
    const ROWS: i64 = 30_000;
    // `x` has no value in one row.
    let line = |i: i64| {
        let x = if i == 7 {
            String::new()
        } else {
            format!(",x={i}i")
        };
        format!(
            "m,h=h{} v={i}i,k={}i{x} {}",
            i % 5,
            i * 7 % 120,
            i * 100_000_000
        )
    };
    let lines: Vec<_> = (0..ROWS).map(line).collect();
    for lines in lines.chunks(10_000) {
        cluster.nodes[0]
            .write("db", &lines.join("\n"))
            .await
            .unwrap();
    }
    let second = "arrow_cast(time, 'Timestamp(Second, None)')";
    let seven = "arrow_cast(7, 'Timestamp(Second, None)')";
    let cases = [
        ("h ~* '^H1$'".to_string(), ROWS / 5),
        ("h ~* '^(H1|H2)$'".to_string(), ROWS / 5 * 2),
        ("h !~* '^H1$'".to_string(), ROWS / 5 * 4),
        (format!("{second} = {seven}"), 10),
        (format!("{second} <= {seven}"), 80),
        ("v NOT IN (SELECT x FROM m)".to_string(), 0),
        ("v > 9 AND v NOT IN (SELECT x FROM m)".to_string(), 0),
        ("v NOT IN (SELECT x FROM m WHERE x >= 10)".to_string(), 10),
        ("x NOT IN (SELECT v FROM m WHERE v >= 10)".to_string(), 9),
        ("x NOT IN (SELECT v FROM m WHERE v < 0)".to_string(), ROWS),
        ("-1 NOT IN (SELECT x FROM m)".to_string(), 0),
    ];
    for place in ["buffer", "files"] {
        for (filter, rows) in &cases {
            let query = format!("SELECT count(*) FROM m WHERE {filter}");
            let found = number(&cluster.nodes[0], &query).await;
            assert_eq!(found.unwrap(), *rows, "{place}: {filter}");
        }
        let query = "SELECT k FROM m WHERE k / 10 = 5 GROUP BY k ORDER BY k";
        let batches = cluster.nodes[0].sql("db", query).await.unwrap();
        let keys: Vec<i64> = (batches.iter())
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(keys, Vec::from_iter(50..60), "{place}");
        if place == "buffer" {
            flush(&cluster).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn names_with_special_characters_work_in_files_and_after_a_restart() {
    let mut cluster = Cluster::start().await;
    let names = ["a b", "a%20b", "a/b", "../a", "ä€😀", "A", "a", "a.parquet"];
    for (i, name) in names.iter().enumerate() {
        let escaped = name.replace(' ', "\\ ");
        let line = format!("{escaped},{escaped}t=x\\ %2F/ä {escaped}f={i}i 0");
        cluster.nodes[i % 3].write("db", &line).await.unwrap();
    }
    let check = async |cluster: &Cluster| {
        for (i, name) in names.iter().enumerate() {
            let query = format!("SELECT \"{name}t\" || '=' || \"{name}f\" AS x FROM \"{name}\"");
            let rows = cluster.sql(&query).await;
            assert!(rows.contains(&format!("| x %2F/ä={i} ")), "{name}: {rows}");
        }
    };
    check(&cluster).await;
    let files = flush(&cluster).await;
    let paths: BTreeSet<_> = files.iter().map(|file| &file.path).collect();
    assert_eq!(paths.len(), names.len());
    check(&cluster).await;
    let ids = cluster.stop_all().await;
    cluster.start_nodes(&ids).await;
    check(&cluster).await;
}

/// A file that was not there gave an empty result, and no error.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_or_damaged_file_is_an_error_and_not_an_empty_result() {
    let (cluster, bucket) = cluster_with_bucket().await;
    let node = &cluster.nodes[0];
    let lines: String = (0..500).map(|i| format!("n,k={i} v={i}i 0\n")).collect();
    node.write("db", &lines).await.unwrap();
    let files = flush(&cluster).await;
    node.write("db", "n,k=new v=1i 0\nother v=1i 0")
        .await
        .unwrap();
    let path = Path::from(files[0].path.as_str());
    let good = (bucket.objects.get(&path).await.unwrap().bytes().await).unwrap();

    let queries = [
        "SELECT count(*) FROM n",
        "SELECT * FROM n",
        "SELECT max(v) FROM n",
    ];
    let mut damaged = good.to_vec();
    let middle = damaged.len() / 3;
    damaged[middle..middle + 64].fill(0xa5);
    let states = [
        ("missing", None),
        ("empty", Some(Bytes::new())),
        ("short", Some(good.slice(..good.len() / 2))),
        ("damaged", Some(damaged.into())),
    ];
    for (state, content) in states {
        match content {
            Some(content) => drop(bucket.objects.put(&path, content.into()).await.unwrap()),
            None => bucket.objects.delete(&path).await.unwrap(),
        }
        for query in queries {
            // The number of the rows comes from the end of the file. It is correct.
            if state == "damaged" && query.contains("count") {
                continue;
            }
            for result in on_each_node(&cluster, query).await {
                assert!(result.is_err(), "{state}, {query}: {}", result.unwrap());
            }
            assert!(node.sql("db", query).await.is_err(), "{state}, {query}");
        }
        // A different table continues.
        assert_eq!(number(node, "SELECT count(*) FROM other").await.unwrap(), 1);
    }
    bucket.objects.put(&path, good.into()).await.unwrap();
    let rows = cluster.sql("SELECT count(*), sum(v) FROM n").await;
    assert!(
        rows.contains(&format!("| 501      | {}", 499 * 250 + 1)),
        "{rows}"
    );
}

/// A read error after the first rows looked like the end of the result.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_error_in_a_result_is_an_error_at_the_client() {
    let (cluster, bucket) = cluster_with_bucket().await;
    for part in 0..6 {
        let lines: String = (0..3000)
            .map(|i| format!("n,k={i} v={i}i,s=\"{i:0>40}\" {}\n", part * 10 * MINUTE))
            .collect();
        cluster.nodes[0].write("db", &lines).await.unwrap();
    }
    flush(&cluster).await;
    let query = "SELECT * FROM n ORDER BY k, time";
    let leader = cluster.leader().await;
    bucket.permit_reads(Some(i64::MAX));
    let rows = |batches: Vec<arrow::array::RecordBatch>| -> usize {
        batches.iter().map(|batch| batch.num_rows()).sum()
    };
    assert_eq!(rows(leader.sql("db", query).await.unwrap()), 18_000);
    let needed = i64::MAX - bucket.reads.load(Ordering::SeqCst);
    assert!(needed >= 6, "{needed} reads");
    let mut errors = 0;
    for reads in 0..needed {
        // The leader sends the query to a follower: the error must also go over that connection.
        for node in &cluster.nodes {
            bucket.permit_reads(Some(reads));
            match node.sql("db", query).await {
                Ok(batches) => assert_eq!(rows(batches), 18_000, "after {reads} reads"),
                Err(_) => errors += 1,
            }
        }
    }
    println!("{needed} reads, {errors} errors");
    assert!(errors >= needed);
    bucket.permit_reads(None);
    assert_eq!(
        number(leader, "SELECT count(*) FROM n").await.unwrap(),
        18_000
    );
}

/// The writes depend only on the cluster. A failed export leaves nothing that a query sees, also
/// when the object is in the bucket and only the answer is lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_does_not_answer_stops_no_write_and_loses_no_row() {
    let (cluster, bucket) = cluster_with_bucket().await;
    let node = &cluster.nodes[0];
    node.write("db", "n,k=0 v=1i 0\nm,k=0 v=1i 0")
        .await
        .unwrap();
    bucket.down.store(true, Ordering::SeqCst);
    node.write("db", "n,k=1 v=1i 0").await.unwrap();
    let query = "SELECT count(*), sum(v) FROM n";
    let expected = cluster.sql(query).await;
    assert!(expected.contains("| 2        | 2 "), "{expected}");
    let generation = node.seal().await.unwrap();
    assert!(node.export(generation).await.is_err());

    bucket.down.store(false, Ordering::SeqCst);
    bucket.loses_answers.store(true, Ordering::SeqCst);
    assert!(node.export(generation).await.is_err());
    assert_eq!(cluster.sql(query).await, expected);
    bucket.loses_answers.store(false, Ordering::SeqCst);
    let files = node.export(generation).await.unwrap();
    node.commit(generation, files).await.unwrap();
    assert_eq!(cluster.sql(query).await, expected);

    // The rows are in files, and the bucket is away: an error, and no short result.
    bucket.down.store(true, Ordering::SeqCst);
    node.write("db", "n,k=2 v=1i 0").await.unwrap();
    for result in on_each_node(&cluster, query).await {
        assert!(result.is_err(), "{}", result.unwrap());
    }
    bucket.down.store(false, Ordering::SeqCst);
    let rows = cluster.sql(query).await;
    assert!(rows.contains("| 3        | 3 "), "{rows}");
}

/// Two nodes did the same work, and both results became live.
#[tokio::test(flavor = "multi_thread")]
async fn only_one_of_three_flushes_at_the_same_time_has_an_effect() {
    let cluster = Cluster::start().await;
    for round in 1..=5_i64 {
        let lines: String = (0..50)
            .map(|i| format!("n,k={i} v={round}i {}\n", (round * 50 + i) * MINUTE / 10))
            .collect();
        cluster.nodes[0].write("db", &lines).await.unwrap();
        let generation = cluster.nodes[0].seal().await.unwrap();
        let flush = |i: usize| {
            let node = &cluster.nodes[i];
            async move {
                let files = node.export(generation).await?;
                node.commit(generation, files).await
            }
        };
        let results = futures::join!(flush(0), flush(1), flush(2));
        let done = [results.0.is_ok(), results.1.is_ok(), results.2.is_ok()];
        assert_eq!(done.iter().filter(|done| **done).count(), 1, "{done:?}");
        let rows = cluster.sql("SELECT count(*), sum(v) FROM n").await;
        let sum = 50 * round * (round + 1) / 2;
        assert!(
            rows.contains(&format!("| {:<8} | {sum}", 50 * round)),
            "{rows}"
        );
        let files = |node: &Node| -> Vec<FileEntry> {
            let state = node.core.shared.state.read();
            state.files.values().flatten().cloned().collect()
        };
        let first = files(&cluster.nodes[0]);
        assert_eq!(files(&cluster.nodes[1]), first);
        assert_eq!(files(&cluster.nodes[2]), first);
        let paths: BTreeSet<_> = first.iter().map(|file| &file.path).collect();
        assert_eq!(paths.len(), first.len(), "a file is there two times");
    }
}

async fn restart(cluster: &mut Cluster, snapshot: bool) {
    if snapshot {
        for node in &cluster.nodes {
            node.snapshot().await.unwrap();
        }
    }
    let ids = cluster.stop_all().await;
    cluster.start_nodes(&ids).await;
}

/// A start counted rows two times, or not at all: once from the log, and once from the files.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_between_the_steps_of_a_flush_counts_each_row_one_time() {
    let mut cluster = Cluster::start().await;
    let query = "SELECT count(*), sum(v), count(DISTINCT k) FROM n";
    let mut expected = String::new();
    for round in 0..3 {
        // With a snapshot, the start does not apply the log from its first entry.
        for step in 0..4 {
            let lines: String = (0..20)
                .map(|i| format!("n,k={} v={round}i 0\n", round * 100 + step * 10 + i))
                .collect();
            cluster.nodes[0].write("db", &lines).await.unwrap();
            let number = cluster.nodes[0].seal().await.unwrap();
            expected = cluster.sql(query).await;
            let files = cluster.nodes[1].export(number).await.unwrap();
            if step == 1 {
                restart(&mut cluster, round == 1).await;
                assert_eq!(cluster.sql(query).await, expected, "{round} {step}");
            }
            // The files of an export before the restart are still correct.
            (cluster.leader().await.commit(number, files).await).unwrap();
            assert_eq!(cluster.sql(query).await, expected, "{round} {step}");
            if step == 2 {
                restart(&mut cluster, round != 0).await;
                assert_eq!(cluster.sql(query).await, expected, "{round} {step}");
            }
        }
    }
    cluster.assert_same_buffers().await;
    // Each step has 20 keys, and 10 of them are also in the next one.
    assert!(
        expected.contains("| 150      | 150      | 150 "),
        "{expected}"
    );
}

/// A query keeps the rows and the files that it had at its start.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_in_progress_keeps_its_rows_during_flushes() {
    let cluster = Cluster::start().await;
    const ROWS: usize = 40_000;
    for part in 0..4 {
        let lines: String = (0..ROWS / 4)
            .map(|i| format!("n,k={part} v=1i,s=\"{i:0>60}\" {}\n", i * 1_000_000))
            .collect();
        cluster.nodes[0].write("db", &lines).await.unwrap();
        if part == 1 {
            flush(&cluster).await;
        }
    }
    for node in &cluster.nodes {
        node.sql("db", "SELECT 1").await.unwrap();
    }
    let query = Query::sql("db", "SELECT * FROM n");
    let mut results = Vec::new();
    for node in &cluster.nodes {
        let mut result = node.queries.here(query.clone()).await.unwrap();
        let first = result.next().await.unwrap().unwrap().num_rows();
        assert!(first < ROWS);
        results.push((result, first));
    }
    flush(&cluster).await;
    cluster.nodes[0].write("db", "n,k=9 v=1i 0").await.unwrap();
    flush(&cluster).await;
    for (mut result, mut rows) in results {
        while let Some(batch) = result.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, ROWS);
    }
    let rows = number(&cluster.nodes[0], "SELECT count(*) FROM n").await;
    assert_eq!(rows.unwrap(), ROWS as i64 + 1);
}

/// A node had the rows of a new column, and not the column. Its queries did not have the column.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_table_and_a_new_column_are_in_the_next_query_on_each_node() {
    let cluster = Cluster::start().await;
    for round in 0..30 {
        let writer = &cluster.nodes[round % 3];
        let lines = format!("n,k=0 f{round}={round}i 0\nt{round} v={round}i 0");
        writer.write("db", &lines).await.unwrap();
        if round % 10 == 5 {
            flush(&cluster).await;
        }
        let column = format!("SELECT f{round} AS x, f0 AS y FROM n");
        let table = format!("SELECT v AS x FROM t{round}");
        // No repetition: the first query after the confirmation must have the change.
        for result in on_each_node(&cluster, &column).await {
            let rows = result.unwrap();
            assert!(rows.contains(&format!("| {round:<2}")), "{rows}");
        }
        for result in on_each_node(&cluster, &table).await {
            let rows = result.unwrap();
            assert!(rows.contains(&format!("| {round} ")), "{rows}");
        }
    }
}

/// The merge of more than 40 files lost its order in one system, and used all memory in another.
#[tokio::test(flavor = "multi_thread")]
async fn many_files_with_the_same_rows_give_each_row_one_time() {
    const FILES: i64 = 60;
    let cluster = Cluster::start().await;
    for round in 1..=FILES {
        let lines: String = (0..100)
            // Each file has all keys, and one key of its own.
            .map(|k| format!("n,k={k} v={round}i,f{}={round}i 0\n", round % 5))
            .chain([format!("n,k=own{round} v={round}i 0\n")])
            .collect();
        cluster.nodes[0].write("db", &lines).await.unwrap();
        flush(&cluster).await;
    }
    let rows = cluster
        .sql("SELECT count(*) AS n, sum(v) AS v, min(f1) AS a, max(f0) AS b FROM n")
        .await;
    let sum = 100 * FILES + FILES * (FILES + 1) / 2;
    assert!(
        rows.contains(&format!("| 160 | {sum} | 56 | 60 |")),
        "{rows}"
    );
}

/// The release of the memory of a flush kept the lock that each query and each write needs.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn the_release_of_a_large_generation_holds_no_query() {
    let cluster = Cluster::start().await;
    let mut shortest = Duration::MAX;
    // A computer with other work can delay each round. The fault delays all of them.
    for _ in 0..3 {
        shortest = shortest.min(longest_wait_during_a_flush(&cluster).await);
    }
    println!("the longest wait for the state: {shortest:?}");
    assert!(shortest < Duration::from_millis(20), "{shortest:?}");
}

async fn longest_wait_during_a_flush(cluster: &Cluster) -> Duration {
    let node = &cluster.nodes[0];
    // Many tables: the time of the release depends on the number of the parts, not of the bytes.
    for part in 0..10 {
        let lines: String = (0..1200)
            .map(|i| {
                let fields: Vec<_> = (0..30).map(|f| format!("f{f}={f}i")).collect();
                let (table, minute) = (part * 300 + i / 4, i % 4);
                format!("t{table},k=0 {} {}\n", fields.join(","), minute * MINUTE)
            })
            .collect();
        node.write("db", &lines).await.unwrap();
    }
    let generation = node.seal().await.unwrap();
    node.sql("db", "SELECT 1").await.unwrap();
    let shared = Arc::clone(&node.core.shared);
    let done = Arc::new(AtomicBool::new(false));
    let watch = {
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            let mut longest = Duration::ZERO;
            while !done.load(Ordering::SeqCst) {
                let start = Instant::now();
                drop(shared.state.read());
                longest = longest.max(start.elapsed());
            }
            longest
        })
    };
    // Without files: only the effect of the entry is a part of this test.
    let files = Vec::new();
    let entry = LogEntry::flushed(generation, files);
    node.core.propose(entry).await.unwrap();
    node.sql("db", "SELECT 1").await.unwrap();
    done.store(true, Ordering::SeqCst);
    watch.join().unwrap()
}

/// A start read the list of the files again for each part of it, and needed 42 minutes.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_with_many_files_is_fast() {
    const FILES: i64 = 200_000;
    let mut cluster = Cluster::start().await;
    let node = &cluster.nodes[0];
    let file = |file_id: u64, i: i64| FileEntry {
        path: format!("data/1/{}/{i}/{file_id}-{}.parquet", i % 500, uuid(i)),
        db_id: 1,
        table_id: 1000 + (i % 500) as u32,
        file_id,
        level: 1,
        chunk_time: i * MINUTE,
        min_time: i * MINUTE,
        max_time: (i + 1) * MINUTE - 1,
        size_bytes: 100_000,
        content: Content::default(),
    };
    for part in 0..FILES / 20_000 {
        node.write("db", "n v=1i 0").await.unwrap();
        let generation = node.seal().await.unwrap();
        let files = (part * 20_000..(part + 1) * 20_000).map(|i| file(generation, i));
        let files = files.collect();
        let entry = LogEntry::flushed(generation, files);
        node.core.propose(entry).await.unwrap();
    }
    node.write("db", "n v=2i 0").await.unwrap();
    for snapshot in [false, true] {
        if snapshot {
            for node in &cluster.nodes {
                node.sql("db", "SELECT 1").await.unwrap();
                node.snapshot().await.unwrap();
            }
        }
        let ids = cluster.stop_all().await;
        let start = Instant::now();
        cluster.start_nodes(&ids).await;
        let rows = cluster.sql("SELECT sum(v) FROM n").await;
        println!("snapshot: {snapshot}, start: {:?}", start.elapsed());
        assert!(rows.contains("| 2 "), "{rows}");
        assert!(start.elapsed() < Duration::from_secs(15));
        for node in &cluster.nodes {
            let state = node.core.shared.state.read();
            let files: usize = state.files.values().map(Vec::len).sum();
            assert_eq!(files as i64, FILES);
        }
    }
}

/// A text with the length of a UUID.
fn uuid(i: i64) -> String {
    format!("{i:0>36}")
}

/// Changes one byte of a row in the snapshot of a node. Returns the content before.
fn damage(path: &std::path::Path) -> Vec<u8> {
    let good = std::fs::read(path).unwrap();
    let mut bytes = good.clone();
    let text = b"the text of a row";
    let at = bytes.windows(text.len()).rposition(|part| part == text);
    bytes[at.expect("the snapshot has the row")] = b'T';
    std::fs::write(path, bytes).unwrap();
    good
}

/// A node that could not read a part of its state started without this part.
#[tokio::test(flavor = "multi_thread")]
async fn no_node_starts_with_a_damaged_snapshot() {
    let mut cluster = Cluster::start().await;
    let line = "n s=\"the text of a row\" 0";
    cluster.nodes[0].write("db", line).await.unwrap();
    let id = cluster.follower().await.core.id;
    let node = cluster.node(id);
    node.sql("db", "SELECT 1").await.unwrap();
    node.snapshot().await.unwrap();
    cluster.take(id).stop().await.unwrap();
    let path = cluster.settings[&id].dir.join("snapshot");
    let good = damage(&path);
    let error = cluster.try_start(id).await.err().expect("it started");
    println!("{error:#}");
    let short = &good[..good.len() - 20];
    std::fs::write(&path, short).unwrap();
    // The start before gave the lock of the log back: this error comes from the snapshot too.
    let error = cluster.try_start(id).await.err().expect("it started");
    println!("{error:#}");
    assert!(!format!("{error:#}").contains("lock"), "{error:#}");
    std::fs::write(&path, good).unwrap();
    cluster.start_nodes(&[id]).await;
    let rows = cluster.sql("SELECT s FROM n").await;
    assert!(rows.contains("the text of a row"), "{rows}");
}

/// A new snapshot has the rows of the one before. It must not give a damaged row a correct hash.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_snapshot_takes_no_damaged_row_from_the_old_one() {
    let mut cluster = Cluster::start().await;
    let line = "n,k=0 s=\"the text of a row\" 0";
    cluster.nodes[0].write("db", line).await.unwrap();
    let id = cluster.follower().await.core.id;
    let node = cluster.node(id);
    node.sql("db", "SELECT 1").await.unwrap();
    node.snapshot().await.unwrap();
    let path = cluster.settings[&id].dir.join("snapshot");
    let good = damage(&path);
    // Not a new row: the new snapshot then needs only the rows of the old one.
    cluster.nodes[0].seal().await.unwrap();
    let node = cluster.node(id);
    let _ = node.sql("db", "SELECT 1").await;
    let result = tokio::time::timeout(Duration::from_secs(6), node.snapshot()).await;
    println!("{result:?}");
    assert!(
        !matches!(result, Ok(Ok(()))),
        "the snapshot has the damaged row"
    );
    // The rest of the cluster continues, and the node with a correct file too.
    let _ = cluster.take(id).stop().await;
    let other = &cluster.nodes[0];
    eventually(|| other.write("db", "n,k=2 s=\"x\" 0")).await;
    std::fs::write(&path, good).unwrap();
    cluster.start_nodes(&[id]).await;
    let rows = cluster.sql("SELECT k, s FROM n ORDER BY k").await;
    assert!(
        rows.contains("the text of a row") && rows.contains("| 2 | x"),
        "{rows}"
    );
}

/// One node could not write a change, and continued without it. The nodes were then different.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_cannot_write_its_snapshot_loses_no_row() {
    use std::os::unix::fs::PermissionsExt;
    let mut cluster = Cluster::start().await;
    cluster.nodes[0].write("db", "n,k=0 v=0i 0").await.unwrap();
    let id = cluster.follower().await.core.id;
    let dir = cluster.settings[&id].dir.clone();
    let permit = |mode| {
        let permissions = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(&dir, permissions).unwrap();
    };
    permit(0o555);
    let node = cluster.node(id);
    let result = tokio::time::timeout(Duration::from_secs(6), node.snapshot()).await;
    assert!(!matches!(result, Ok(Ok(()))));
    let other = cluster
        .nodes
        .iter()
        .find(|node| node.core.id != id)
        .unwrap();
    for i in 1..20 {
        let line = format!("n,k={i} v={i}i 0");
        eventually(|| other.write("db", &line)).await;
    }
    // This node gives the complete result, or an error.
    match here(cluster.node(id), "SELECT sum(v) FROM n").await {
        Ok(rows) => assert!(rows.contains("| 190 "), "{rows}"),
        Err(error) => println!("the node stopped: {error:#}"),
    }
    permit(0o755);
    let _ = cluster.take(id).stop().await;
    cluster.start_nodes(&[id]).await;
    let rows = cluster.sql("SELECT sum(v) FROM n").await;
    assert!(rows.contains("| 190 "), "{rows}");
    cluster.assert_same_buffers().await;
}

/// An entry of an older build, or of a different one, can have other windows of time. Two rows with
/// one key were then in two chunks of one generation, and the older one won.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_value_wins_also_when_its_entry_has_a_different_window() {
    let (cluster, _bucket) = cluster_with_bucket().await;
    let node = &cluster.nodes[0];
    let time = 5 * MINUTE;
    let line = format!("n v=1i {time}");
    node.write("db", &line).await.unwrap();
    let db = node.catalog.db_schema("db").unwrap();
    let table = db.table_definition("n").unwrap();
    let id = |name: &str| table.column_definition(name).unwrap().ord_id().unwrap();
    for (v, window) in [(2, time), (3, 0), (4, time)] {
        let fields = vec![
            Field::new(id("v"), FieldData::Integer(v)),
            Field::new(id("time"), FieldData::Timestamp(time)),
        ];
        let mut chunks = TableChunks::default();
        chunks.push_row(window, Row { time, fields });
        let rows = WriteBatch::new(
            node.catalog.sequence_number().get(),
            db.id,
            Arc::clone(&db.name),
            [(table.table_id, chunks)].into_iter().collect(),
        );
        let entry = LogEntry::Write(rows);
        let id = uuid::Uuid::new_v4().as_u128();
        node.core.propose_as(id, entry).await.unwrap();
        let found = cluster.sql("SELECT v FROM n").await;
        assert!(found.contains(&format!("| {v} |")), "{found}");
    }
    assert_eq!(flush(&cluster).await.len(), 1);
    let found = cluster.sql("SELECT v FROM n").await;
    assert!(found.contains("| 4 |"), "{found}");
}

/// A backfill has rows for many gen1 times, thus one flush makes many files. One after the other,
/// they needed 7 minutes in a bucket with 40 ms for each write.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_of_a_backfill_does_not_write_one_file_after_the_other() {
    const WINDOWS: i64 = 1000;
    let (cluster, bucket) = cluster_with_bucket().await;
    let lines: String = (0..WINDOWS)
        .map(|i| format!("n,k=0 v={i}i {}\n", i * 10 * MINUTE))
        .collect();
    cluster.nodes[0].write("db", &lines).await.unwrap();
    let query = "SELECT count(*), sum(v) FROM n";
    let expected = cluster.sql(query).await;
    bucket.write_time.store(40, Ordering::SeqCst);
    let start = Instant::now();
    let files = flush(&cluster).await;
    let time = start.elapsed();
    println!("{} files in {time:?}", files.len());
    assert_eq!(files.len() as i64, WINDOWS);
    assert_eq!(cluster.sql(query).await, expected);
    assert!(time < Duration::from_millis(40) * WINDOWS as u32 / 2);
}

/// Changes the bytes of a file, one after the other. Returns the positions where a query gives a
/// wrong result and no error, the end of the pages, and the size of the file.
async fn silent_damage(step: usize) -> (Vec<(usize, String)>, usize, usize) {
    let bucket = Arc::new(Bucket::default());
    // Without the cache, each query reads the index and the footer again.
    let cluster = Cluster::start_on(Arc::clone(&bucket) as _, |settings| {
        settings.limits.tail_bytes = 0;
    })
    .await;
    let node = &cluster.nodes[0];
    let line = |i: i64| {
        let time = i * 1_000_000;
        format!(
            "n,k={} v={i}i,f={}.5,s=\"text {i}\",b=true {time}\n",
            i % 5,
            i * 7
        )
    };
    let lines: String = (0..200).map(line).collect();
    node.write("db", &lines).await.unwrap();
    let files = flush(&cluster).await;
    let path = Path::from(files[0].path.as_str());
    let good = (bucket.objects.get(&path).await.unwrap().bytes().await).unwrap();
    let queries = [
        "SELECT * FROM n ORDER BY time",
        "SELECT count(*) FROM n",
        "SELECT count(*), max(v) FROM n WHERE v > 150 AND k = '3'",
        "SELECT count(*) FROM n WHERE time < '1970-01-01T00:00:00.1Z'",
    ];
    let mut expected = Vec::new();
    for query in queries {
        expected.push(here(node, query).await.unwrap());
    }
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&good)
        .unwrap();
    let columns = metadata
        .row_groups()
        .iter()
        .flat_map(|group| group.columns());
    let ends = columns
        .map(|column| column.byte_range())
        .map(|(start, size)| start + size);
    let pages = ends.max().unwrap() as usize;
    let mut wrong = Vec::new();
    for position in (0..good.len()).step_by(step) {
        let mut damaged = good.to_vec();
        damaged[position] ^= 1 << (position % 8);
        bucket.objects.put(&path, damaged.into()).await.unwrap();
        for (query, expected) in queries.iter().zip(&expected) {
            if let Ok(result) = here(node, query).await
                && result != *expected
            {
                wrong.push((position, query.to_string()));
            }
        }
    }
    (wrong, pages, good.len())
}

/// The writer of upstream makes no checksum for a page, and the format has none for the index and
/// the footer. Then a query gave wrong values, or not all rows.
#[tokio::test(flavor = "multi_thread")]
async fn damage_in_a_file_never_gives_a_wrong_result() {
    // All positions need 100 seconds: `TAKTLOG_DAMAGE_STEP=1`.
    let step = std::env::var("TAKTLOG_DAMAGE_STEP").map_or(7, |step| step.parse().unwrap());
    let (wrong, pages, size) = silent_damage(step).await;
    let (in_pages, after): (Vec<_>, Vec<_>) = wrong.into_iter().partition(|(at, _)| *at < pages);
    println!(
        "{size} bytes, {pages} in pages. Wrong results: {} in pages, {} in the index and the footer",
        in_pages.len(),
        after.len()
    );
    assert!(in_pages.is_empty(), "{in_pages:#?}");
    assert!(after.is_empty(), "{after:#?}");
}

/// One thread got almost all rows of a long query, and each part of a file loaded all of the file,
/// also for one column.
#[tokio::test(flavor = "multi_thread")]
async fn the_threads_of_a_query_share_a_large_file_and_load_only_its_columns() {
    const ROWS: i64 = 30_000;
    // Each row has a text of 512 random bytes, as 1,024 digits.
    const SIZE: u64 = ROWS as u64 * 512;
    let (cluster, bucket) = cluster_with_bucket().await;
    // The planner divides only files with more than 10 MB. This text does not get smaller.
    let mut random = 1_u64;
    let mut text = || {
        let mut word = || {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            format!("{:016x}", random ^ (random >> 29))
        };
        (0..64).map(|_| word()).collect::<String>()
    };
    let mut lines = Vec::new();
    for i in 0..ROWS {
        lines.push(format!("n v={i}i,s=\"{}\" {}", text(), i * 10_000_000));
    }
    for part in lines.chunks(5_000) {
        cluster
            .leader()
            .await
            .write("db", &part.join("\n"))
            .await
            .unwrap();
    }
    let files = flush(&cluster).await;
    assert_eq!(files.len(), 1);

    let node = cluster.follower().await;
    let query = "SELECT date_bin(INTERVAL '30 seconds', time) t, count(*) n, sum(v) s, min(v) a, \
                 max(v) b FROM n GROUP BY t ORDER BY t";
    let explain = format!("EXPLAIN {query}");
    let plan = eventually(|| here(node, &explain)).await;
    assert!(
        plan.contains("AheadExec") && plan.contains(".parquet:0.."),
        "{plan}"
    );
    let result = here(node, query).await.unwrap();
    let rows: Vec<Vec<&str>> = (result.lines().skip(3))
        .filter(|line| line.starts_with('|'))
        .map(|line| line.split('|').map(str::trim).skip(2).take(4).collect())
        .collect();
    let expected = |i: i64| {
        let (first, last) = (i * 3_000, (i + 1) * 3_000 - 1);
        [3_000, (first + last) * 1_500, first, last].map(|value| value.to_string())
    };
    assert_eq!(rows, (0..10).map(expected).collect::<Vec<_>>());
    let whole = here(node, "SELECT count(*), sum(v) FROM n").await.unwrap();
    assert!(whole.contains(&format!("| {ROWS} ")), "{whole}");

    // The cache has the end of the file now. A query loads the columns that it needs, and nothing
    // two times.
    let text = "SELECT count(DISTINCT s) FROM n";
    for (query, least, most) in [(query, 1, SIZE / 50), (text, SIZE / 2, SIZE + SIZE / 5)] {
        bucket.read_bytes.store(0, Ordering::SeqCst);
        here(node, query).await.unwrap();
        let bytes = bucket.read_bytes.load(Ordering::SeqCst);
        assert!((least..most).contains(&bytes), "{query}: {bytes} bytes");
    }
    bucket.permit_reads(Some(0));
    assert!(here(node, query).await.is_err());
    bucket.permit_reads(None);

    // An error in one part is an error of the query.
    let failure = "SELECT date_bin(INTERVAL '30 seconds', time) t, sum(1 / (v - 29000)) FROM n \
                   GROUP BY t";
    let error = here(node, failure).await.unwrap_err();
    assert!(format!("{error:#}").contains("ivide by zero"), "{error:#}");
}

/// Each gen1 time of the buffer was a chunk of the plan. A year of rows with large distances then
/// needed 40 GiB for one query, before the flush.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_of_thin_rows_in_the_buffer_has_a_small_plan() {
    let cluster = Cluster::start().await;
    let node = cluster.leader().await;
    let write = async |rows: std::ops::Range<i64>, add: i64| {
        let line = |i| format!("n,k={} v={}i {}\n", i % 3, i + add, i * 600_000_000_000);
        let lines: String = rows.map(line).collect();
        node.write("db", &lines).await.unwrap();
    };
    write(0..20_000, 0).await;
    node.seal().await.unwrap();
    // The newer generation has other values for a part of the rows.
    write(5_000..6_000, 1_000_000).await;
    // A row with a wrong time must not hide or delay the others.
    node.write(
        "db",
        "far v=1i 9000000000000000000\nfar v=2i -9000000000000000000\nfar v=4i 5",
    )
    .await
    .unwrap();
    let far = "SELECT CAST(sum(v) AS BIGINT) FROM far";
    assert_eq!(number(node, far).await.unwrap(), 7);
    let query = "SELECT CAST(sum(v) AS BIGINT) FROM n";
    let sum = 20_000 * 19_999 / 2 + 1_000 * 1_000_000;
    assert_eq!(number(node, query).await.unwrap(), sum);
    assert_eq!(
        number(node, "SELECT count(*) FROM n").await.unwrap(),
        20_000
    );
    let part = "SELECT count(*) FROM n WHERE time >= to_timestamp_seconds(600) \
                AND time < to_timestamp_seconds(6000600)";
    assert_eq!(number(node, part).await.unwrap(), 10_000);
    let plan = here(node, &format!("EXPLAIN {query}")).await.unwrap();
    let sources = plan.matches("RecordBatchesExec").count();
    assert!(
        (1..=20).contains(&sources),
        "{sources} sources: {plan:.3000}"
    );
}
