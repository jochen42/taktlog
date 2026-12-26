//! The import of a bucket of reflux.
//!
//! reflux 3.12.4 wrote the samples: `reflux-one.tar.gz` with one node (`--mode all`), and
//! `reflux-separate.tar.gz` with a writer, a compactor, and a querier. Each one has the answers of
//! reflux to some queries (`results.json`). The buckets have:
//!
//! - a table with random new values for old rows, in all files. Only the correct order of the
//!   files gives the answers of reflux
//! - compacted files that overlap in time, and files of the writer that are newer and older
//! - a checkpoint, and snapshots and compactions from before and after it
//! - a tag and a field that a table got later, a deleted table, and each type of a field
//! - rows and a table that are only in the WAL

mod common;
mod ports;

use std::collections::BTreeMap;
use std::fmt;
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arrow::array::TimestampNanosecondArray;
use arrow::array::{ArrayRef, DictionaryArray, Float64Array, Int64Array, RecordBatch};
use arrow::datatypes::Int32Type;
use async_trait::async_trait;
use bytes::Bytes;
use common::Cluster;
use flate2::read::GzDecoder;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use taktlog_node::bucket::Bucket;
use taktlog_node::import::{self, Options, Report};

const ONE: &[u8] = include_bytes!("samples/reflux-one.tar.gz");
const SEPARATE: &[u8] = include_bytes!("samples/reflux-separate.tar.gz");
const LAYOUTS: [(&[u8], &str); 2] = [(ONE, "node-a"), (SEPARATE, "writer-a")];
const MINUTE: i64 = 60_000_000_000;

type Store = Arc<dyn ObjectStore>;

struct Sample {
    bucket: Store,
    /// The queries, and the answers of reflux.
    results: Vec<(String, String)>,
}

fn memory() -> Store {
    Arc::new(InMemory::new())
}

async fn unpacked(sample: &[u8]) -> Sample {
    let (bucket, files) = unpack(sample).await;
    Sample {
        bucket,
        results: results(&files),
    }
}

/// The bucket of one node.
async fn sample() -> Sample {
    unpacked(ONE).await
}

fn results(files: &BTreeMap<String, Value>) -> Vec<(String, String)> {
    let text = |value: &Value| value.as_str().unwrap().to_string();
    let results = files["results.json"].as_array().unwrap().iter();
    results
        .map(|r| (text(&r["sql"]), text(&r["result"])))
        .collect()
}

/// The bucket of a sample, and the JSON files next to it.
async fn unpack(sample: &[u8]) -> (Store, BTreeMap<String, Value>) {
    let bucket = memory();
    let mut files = BTreeMap::new();
    let mut archive = tar::Archive::new(GzDecoder::new(sample));
    for entry in archive.entries().unwrap() {
        let mut entry = entry.unwrap();
        let path = entry.path().unwrap().to_str().unwrap().to_string();
        let mut data = Vec::new();
        entry.read_to_end(&mut data).unwrap();
        if entry.header().entry_type().is_dir() {
            continue;
        }
        match path.strip_prefix("bucket/") {
            Some(path) => put(&bucket, path, data).await,
            None => drop(files.insert(path, serde_json::from_slice::<Value>(&data).unwrap())),
        }
    }
    (bucket, files)
}

async fn put(store: &Store, path: &str, data: impl Into<PutPayload>) {
    store.put(&path.into(), data.into()).await.unwrap();
}

async fn get(store: &Store, path: &str) -> Bytes {
    let object = store.get(&path.into()).await.unwrap();
    object.bytes().await.unwrap()
}

async fn paths(store: &Store, prefix: &str) -> Vec<String> {
    let objects = store.list(Some(&prefix.into()));
    let paths = objects.map_ok(|object| object.location.to_string());
    let mut paths: Vec<_> = paths.try_collect().await.unwrap();
    paths.sort();
    paths
}

async fn objects(store: &Store) -> BTreeMap<String, Bytes> {
    let mut objects = BTreeMap::new();
    for path in paths(store, "").await {
        let data = get(store, &path).await;
        objects.insert(path, data);
    }
    objects
}

async fn import(from: &Store, to: &Store, options: Options) -> anyhow::Result<Report> {
    import::run(Arc::clone(from), Arc::clone(to), options).await
}

/// The error of an import. After it, no cluster can use the data.
async fn refused(from: &Store, to: &Store, options: Options) -> String {
    let error = import(from, to, options).await.unwrap_err();
    assert!(paths(to, "backup").await.is_empty(), "{error:#}");
    format!("{error:#}")
}

async fn cluster_of(to: &Store, report: &Report) -> Cluster {
    let source = report.cluster.unwrap();
    Cluster::start_on(Arc::clone(to), |settings| settings.restore = Some(source)).await
}

async fn assert_results(cluster: &Cluster, sample: &Sample) {
    for (sql, expected) in &sample.results {
        assert_eq!(cluster.sql(sql).await, *expected, "{sql}");
    }
}

async fn flush(cluster: &Cluster) {
    let leader = cluster.leader().await;
    leader.flusher.check().await.unwrap();
    let generation = leader.seal().await.unwrap();
    let files = leader.export(generation).await.unwrap();
    leader.commit(generation, files).await.unwrap();
}

/// The limit is for new columns only. The import and the restore take each table.
#[tokio::test(flavor = "multi_thread")]
async fn an_imported_table_can_have_more_columns_than_the_limit() {
    let sample = sample().await;
    let to = memory();
    let report = import(&sample.bucket, &to, Options::default()).await;
    let source = report.unwrap().cluster;
    let cluster = Cluster::start_on(to, |settings| {
        settings.restore = source;
        settings.limits.columns = 1;
    });
    assert_results(&cluster.await, &sample).await;
}

/// The day after all rows of the samples.
const DAY: i64 = 1_767_398_400_000_000_000;

/// Rows of the host `a` in the table `seq`: the minute of [`DAY`], `v`, and `w`.
type Row = (i64, Option<i64>, Option<f64>);

fn seq_file(rows: &[Row]) -> Vec<u8> {
    let hosts = rows.iter().map(|_| Some("a"));
    let times = rows.iter().map(|row| DAY + row.0 * MINUTE);
    let columns: [(&str, ArrayRef); 4] = [
        (
            "host",
            Arc::new(hosts.collect::<DictionaryArray<Int32Type>>()),
        ),
        (
            "time",
            Arc::new(TimestampNanosecondArray::from_iter_values(times)),
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.1))),
        ),
        (
            "w",
            Arc::new(Float64Array::from_iter(rows.iter().map(|row| row.2))),
        ),
    ];
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

/// Puts a file into the bucket, and into the newest list with the number `count` of its rows.
async fn add_file(sample: &Sample, rows: &[Row], count: usize) -> String {
    let path = "node-a/dbs/1/3/2026-01-03/00-00/0000000053.parquet".to_string();
    let data = seq_file(rows);
    let newest = &paths(&sample.bucket, "node-a/snapshots").await[0];
    let mut list: Value = serde_json::from_slice(&get(&sample.bucket, newest).await).unwrap();
    // The database 1, and the table 3.
    let table = &mut list["databases"][0][1]["tables"][0];
    assert_eq!(table[0], 3);
    table[1].as_array_mut().unwrap().push(json!({
        "id": 58, "path": path, "size_bytes": data.len(), "row_count": count, "chunk_time": DAY,
        "min_time": DAY + rows[0].0 * MINUTE, "max_time": DAY + rows[rows.len() - 1].0 * MINUTE,
    }));
    put(&sample.bucket, newest, list.to_string()).await;
    put(&sample.bucket, &path, data).await;
    path
}

#[tokio::test(flavor = "multi_thread")]
async fn two_rows_with_one_key_in_one_file_become_one_row() {
    let sample = sample().await;
    let rows = [
        (600, Some(1), Some(0.5)),
        (600, Some(2), None),
        (601, Some(3), None),
        (602, Some(4), None),
        (602, None, None),
        (602, Some(5), None),
    ];
    let path = add_file(&sample, &rows, rows.len()).await;
    let to = memory();
    let report = import(&sample.bucket, &to, Options::default())
        .await
        .unwrap();
    assert_eq!(report.files_with_duplicates, [path]);
    assert_eq!(report.duplicates, 3);
    let cluster = cluster_of(&to, &report).await;
    // The later row wins, for each field.
    let sql = "SELECT time, v, w FROM seq WHERE time >= '2026-01-03T00:00:00' ORDER BY time";
    let expected = "\
+---------------------+---+-----+
| time                | v | w   |
+---------------------+---+-----+
| 2026-01-03T10:00:00 | 2 | 0.5 |
| 2026-01-03T10:01:00 | 3 |     |
| 2026-01-03T10:02:00 | 5 |     |
+---------------------+---+-----+";
    assert_eq!(cluster.sql(sql).await, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_with_a_wrong_order_stops_the_import() {
    let sample = sample().await;
    let rows = [600, 602, 601, 603].map(|minute| (minute, Some(1), None));
    let path = add_file(&sample, &rows, 4).await;
    let error = refused(&sample.bucket, &memory(), Options::default()).await;
    assert!(error.contains(&path), "{error}");
    assert!(error.contains("not in the order of the key"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_does_not_agree_with_its_list_stops_the_import() {
    let sample = sample().await;
    let rows = [600, 601].map(|minute| (minute, Some(1), None));
    let path = add_file(&sample, &rows, 3).await;
    let error = refused(&sample.bucket, &memory(), Options::default()).await;
    assert!(error.contains(&path), "{error}");
    assert!(error.contains("does not agree with the list"), "{error}");
}

/// The bucket of a cluster, and a bucket that is not from reflux.
#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_bucket_is_refused() {
    let sample = sample().await;
    let owned = memory();
    let bucket = Bucket(Arc::clone(&owned));
    bucket.set_owner(5, PutMode::Create).await.unwrap();
    let error = refused(&sample.bucket, &owned, Options::default()).await;
    assert!(error.contains("belongs to the cluster"), "{error}");
    let error = refused(&memory(), &memory(), Options::default()).await;
    assert!(error.contains("reflux did not write"), "{error}");
}

/// What happens at a call of a [`Probe`].
enum Event {
    /// A node of reflux writes this object.
    Write(&'static str),
    Fail,
}

/// A bucket with an event at one of its calls. The calls are the reads of Parquet files, or the
/// writes.
struct Probe {
    inner: Store,
    reads: bool,
    /// The calls before the event.
    left: AtomicI64,
    event: Event,
}

impl Probe {
    fn store(inner: &Store, reads: bool, calls: i64, event: Event) -> Store {
        Arc::new(Self {
            inner: Arc::clone(inner),
            reads,
            left: AtomicI64::new(calls),
            event,
        })
    }

    async fn call(&self) -> Result<()> {
        let left = self.left.fetch_sub(1, Ordering::SeqCst);
        match self.event {
            Event::Write(path) if left == 0 => {
                put(&self.inner, path, "x").await;
                Ok(())
            }
            Event::Fail if left <= 0 => Err(object_store::Error::Generic {
                store: "probe",
                source: "the import stops here".into(),
            }),
            _ => Ok(()),
        }
    }
}

impl fmt::Debug for Probe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Probe")
    }
}

impl fmt::Display for Probe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Probe")
    }
}

#[async_trait]
impl ObjectStore for Probe {
    async fn put_opts(&self, path: &Path, data: PutPayload, o: PutOptions) -> Result<PutResult> {
        if !self.reads {
            self.call().await?;
        }
        self.inner.put_opts(path, data, o).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, o).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let file = path.extension() == Some("parquet") && options.range.is_none();
        if self.reads && file && !options.head {
            self.call().await?;
        }
        self.inner.get_opts(path, options).await
    }

    async fn delete(&self, path: &Path) -> Result<()> {
        self.inner.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_import_that_stopped_continues() {
    let sample = sample().await;
    let to = memory();
    let one = || Options {
        jobs: 1,
        ..Default::default()
    };
    let mut kept = 0;
    // The mark, the owner, the files, the files of the WAL, and the backup are writes.
    let stops = [0, 1, 2, 3, 6, 10, 11];
    for calls in stops.into_iter().chain([i64::MAX]) {
        let probe = Probe::store(&to, false, calls, Event::Fail);
        match import(&sample.bucket, &probe, one()).await {
            Err(error) => {
                assert!(
                    format!("{error:#}").contains("the import stops here"),
                    "{error:#}"
                );
                assert!(paths(&to, "backup").await.is_empty());
            }
            Ok(report) => {
                assert_eq!(calls, i64::MAX);
                kept = report.kept_files;
                assert_eq!(kept, report.files);
                break;
            }
        }
    }
    assert!(kept > 5);
    // The files of the runs before are gone: the bucket has only the ones of the backup.
    let id = Bucket(Arc::clone(&to)).owner().await.unwrap().unwrap();
    let backup = Bucket(Arc::clone(&to)).load(id).await.unwrap();
    assert_eq!(paths(&to, "data").await.len(), backup.files.len());

    // One more run changes nothing.
    let before = objects(&to).await;
    let report = import(&sample.bucket, &to, one()).await.unwrap();
    assert!(report.already_complete);
    assert_eq!(objects(&to).await, before);
    let cluster = cluster_of(&to, &report).await;
    assert_results(&cluster, &sample).await;
    // Now the bucket belongs to the cluster.
    let error = import(&sample.bucket, &to, one()).await.unwrap_err();
    assert!(
        error.to_string().contains("belongs to the cluster"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_file_of_an_earlier_run_is_written_again() {
    let sample = sample().await;
    let to = memory();
    let report = import(&sample.bucket, &to, Options::default())
        .await
        .unwrap();
    // Back to the state before the last step.
    for path in paths(&to, "backup").await {
        to.delete(&path.into()).await.unwrap();
    }
    let files = paths(&to, "data").await;
    let good = get(&to, &files[1]).await;
    let mut bad = good.to_vec();
    bad[20] ^= 1;
    put(&to, &files[1], bad).await;
    put(&to, &files[2], "").await;
    let again = import(&sample.bucket, &to, Options::default())
        .await
        .unwrap();
    assert_eq!(again.kept_files, report.files - 2);
    assert_eq!(get(&to, &files[1]).await, good);
    assert_results(&cluster_of(&to, &again).await, &sample).await;
}

/// The rows of the WAL can need more memory than the import has.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_wal_goes_into_more_than_one_set_of_files() {
    let sample = sample().await;
    let to = memory();
    let options = Options {
        flush_bytes: 1,
        ..Default::default()
    };
    let report = import(&sample.bucket, &to, options).await.unwrap();
    let backup = Bucket(Arc::clone(&to)).load(report.cluster.unwrap()).await;
    let newest = backup.unwrap().files.iter().map(|file| file.file_id).max();
    assert_eq!(newest, Some((report.files + report.wal_files) as u64));
    assert_results(&cluster_of(&to, &report).await, &sample).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dry_run_writes_nothing() {
    let sample = sample().await;
    let to = memory();
    let options = Options {
        dry_run: true,
        ..Default::default()
    };
    let report = import(&sample.bucket, &to, options).await.unwrap();
    assert!(report.files > 5 && report.rows > 60 && report.wal_files == 5);
    assert_eq!(report.cluster, None);
    assert!(objects(&to).await.is_empty());
}

async fn assert_same(to: &Store, report: &Report, sample: &Sample) -> Cluster {
    let cluster = cluster_of(to, report).await;
    assert_results(&cluster, sample).await;
    cluster
}

/// Imports a changed bucket. It must give the results of the original one.
async fn same_results(sample: &Sample) -> Report {
    let to = memory();
    let report = import(&sample.bucket, &to, Options::default());
    let report = report.await.unwrap();
    assert_same(&to, &report, sample).await;
    report
}

async fn delete(store: &Store, path: &str) {
    store.delete(&path.into()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reflux_bucket_gives_the_same_results() {
    for (sample, _) in LAYOUTS {
        let sample = unpacked(sample).await;
        let before = objects(&sample.bucket).await;
        let to = memory();
        let report = import(&sample.bucket, &to, Options::default());
        let report = report.await.unwrap();
        assert_eq!(report.unlisted, [""; 0]);
        assert_eq!(report.missing, [""; 0]);
        assert_eq!(report.unclear_order, [""; 0]);
        assert_eq!((report.unknown_inputs, report.duplicates), (0, 0));
        assert!(report.wal_files > 0 && report.files > 10, "{report:?}");
        let now = objects(&sample.bucket).await;
        assert_eq!(now, before, "the import changed the bucket of reflux");

        // A new row wins against each imported one, before and after a flush.
        let cluster = assert_same(&to, &report, &sample).await;
        let line = "seq,host=wal v=7i 1767232800000000000";
        cluster.nodes[0].write("db", line).await.unwrap();
        let one = "SELECT v FROM seq WHERE host = 'wal'";
        let result = cluster.sql(one).await;
        assert!(result.contains("| 7 |"), "{result}");
        flush(&cluster).await;
        assert_eq!(cluster.sql(one).await, result);
        // The backup of the new cluster has the imported files too.
        let backup = Bucket(Arc::clone(&to)).load(report.cluster.unwrap()).await;
        assert!(backup.unwrap().files.len() > report.files);
        let deleted = "SELECT count(*) FROM information_schema.tables WHERE table_name = 'gone'";
        assert!(cluster.sql(deleted).await.contains("| 0 "));
    }
}

/// The checkpoints are only a shorter way to the same list.
#[tokio::test(flavor = "multi_thread")]
async fn a_reflux_bucket_without_a_checkpoint_gives_the_same_results() {
    for (sample, prefix) in [
        (ONE, "node-a/snapshot-checkpoints"),
        (SEPARATE, "_inventory/checkpoint"),
    ] {
        let sample = unpacked(sample).await;
        let checkpoints = paths(&sample.bucket, prefix).await;
        assert!(!checkpoints.is_empty());
        for path in checkpoints {
            delete(&sample.bucket, &path).await;
        }
        same_results(&sample).await;
    }
}

/// reflux deletes old lists after the checkpoint has their files.
#[tokio::test(flavor = "multi_thread")]
async fn the_checkpoint_replaces_the_older_lists_of_reflux() {
    // One node. The names count down, thus the oldest snapshot is the last one.
    let sample = unpacked(ONE).await;
    let checkpoint = &paths(&sample.bucket, "node-a/snapshot-checkpoints").await[0];
    let list: Value = serde_json::from_slice(&get(&sample.bucket, checkpoint).await).unwrap();
    let covered = list["last_snapshot_sequence_number"].as_u64().unwrap();
    let path = |number: u64| format!("node-a/snapshots/{:020}.info.json", u64::MAX - number);
    for number in 1..=covered {
        delete(&sample.bucket, &path(number)).await;
    }
    same_results(&sample).await;
    // The newest one is gone too, and the WAL does not have all of its rows any more.
    let newest = paths(&sample.bucket, "node-a/snapshots").await;
    assert_eq!(newest, [path(covered + 1)]);
    let before = get(&sample.bucket, &newest[0]).await;
    delete(&sample.bucket, &newest[0]).await;
    let error = refused(&sample.bucket, &memory(), Options::default()).await;
    assert!(error.contains("the WAL has a gap"), "{error}");
    // Without the checkpoints, the files of the older ones are not known.
    put(&sample.bucket, &newest[0], before).await;
    for path in paths(&sample.bucket, "node-a/snapshot-checkpoints").await {
        delete(&sample.bucket, &path).await;
    }
    let error = refused(&sample.bucket, &memory(), Options::default()).await;
    assert!(error.contains("no checkpoint has its files"), "{error}");

    // Separate nodes.
    let sample = unpacked(SEPARATE).await;
    let checkpoint = &paths(&sample.bucket, "_inventory/checkpoint").await[0];
    let list: Value = serde_json::from_slice(&get(&sample.bucket, checkpoint).await).unwrap();
    let covered = list["wal_high_water"]["writer-a"].as_u64().unwrap();
    for prefix in ["_inventory/wal/writer-a", "writer-a/snapshots"] {
        for number in 1..=covered {
            let path = format!("{prefix}/{:020}.info.json", u64::MAX - number);
            let _ = sample.bucket.delete(&path.into()).await;
        }
    }
    same_results(&sample).await;
}

/// Without the lists of the inputs, the order of overlapping files is not known. The import must
/// say it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_order_of_the_reflux_files_is_reported() {
    let sample = unpacked(SEPARATE).await;
    let checkpoint = &paths(&sample.bucket, "_inventory/checkpoint").await[0];
    let list: Value = serde_json::from_slice(&get(&sample.bucket, checkpoint).await).unwrap();
    let last = list["compactions_high_water"].as_str().unwrap();
    for path in paths(&sample.bucket, "_inventory/compactions").await {
        if path.rsplit('/').next().unwrap() <= format!("{last}.compaction.json").as_str() {
            delete(&sample.bucket, &path).await;
        }
    }
    let to = memory();
    let report = import(&sample.bucket, &to, Options::default());
    let report = report.await.unwrap();
    assert!(report.unknown_inputs > 0, "{report:?}");
    assert!(!report.unclear_order.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_file_of_reflux_needs_a_decision() {
    for (sample, writer) in LAYOUTS {
        let sample = unpacked(sample).await;
        // The table `kinds` has only one file.
        let lost = &paths(&sample.bucket, &format!("{writer}/dbs/1/0")).await[0];
        delete(&sample.bucket, lost).await;
        let error = refused(&sample.bucket, &memory(), Options::default()).await;
        assert!(error.contains(lost) && error.contains("--skip-missing-files"));
        let options = Options {
            dry_run: true,
            ..Default::default()
        };
        let report = import(&sample.bucket, &memory(), options).await.unwrap();
        assert_eq!(report.missing, std::slice::from_ref(lost));

        let options = Options {
            skip_missing_files: true,
            ..Default::default()
        };
        let to = memory();
        let report = import(&sample.bucket, &to, options).await.unwrap();
        assert_eq!(report.missing, std::slice::from_ref(lost));
        let cluster = cluster_of(&to, &report).await;
        // The rows of the WAL are there, and the other tables are complete.
        assert!(
            cluster
                .sql("SELECT count(*) FROM kinds")
                .await
                .contains("| 4 ")
        );
        let (sql, expected) = &sample.results[1];
        assert_eq!(cluster.sql(sql).await, *expected);
    }
}

/// reflux did not list this file, for example because it stopped before the snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_reflux_does_not_list_is_reported() {
    for (sample, writer) in LAYOUTS {
        let sample = unpacked(sample).await;
        let one = &paths(&sample.bucket, &format!("{writer}/dbs/1/0")).await[0];
        let lost = format!("{writer}/dbs/1/0/2026-01-01/09-00/0000009999.parquet");
        put(&sample.bucket, &lost, get(&sample.bucket, one).await).await;
        assert_eq!(same_results(&sample).await.unlisted, [lost]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_or_damaged_lists_of_reflux_stop_the_import() {
    for (sample, writer) in LAYOUTS {
        for (what, reason) in [
            ("gap", "the WAL has a gap"),
            ("damage", "is damaged"),
            ("catalog", "The import needs a bucket of reflux 3.12.4"),
        ] {
            let sample = unpacked(sample).await;
            let wal = paths(&sample.bucket, &format!("{writer}/wal")).await;
            let path = match what {
                "gap" => wal[wal.len() - 2].clone(),
                "damage" => wal[wal.len() - 1].clone(),
                _ => {
                    let all = objects(&sample.bucket).await.into_keys();
                    let mut all = all.filter(|path| path.ends_with("catalog/v3/snapshot"));
                    all.next().unwrap()
                }
            };
            if what == "damage" {
                let mut data = get(&sample.bucket, &path).await.to_vec();
                let last = data.len() - 1;
                data[last] ^= 1;
                put(&sample.bucket, &path, data).await;
            } else {
                delete(&sample.bucket, &path).await;
            }
            let error = refused(&sample.bucket, &memory(), Options::default()).await;
            assert!(error.contains(reason), "{writer}, {what}: {error}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_reflux_node_stops_the_import() {
    // The lease of a node that runs, and the one after a crash.
    for role in ["writer", "compactor"] {
        let sample = unpacked(SEPARATE).await;
        let lease = |seconds: i64| {
            let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64;
            json!({ "owner": "node-x", "expires_at_unix_ms": now + seconds * 1000 }).to_string()
        };
        let path = format!("_locks/{role}.lease");
        put(&sample.bucket, &path, lease(60)).await;
        let error = refused(&sample.bucket, &memory(), Options::default()).await;
        assert!(error.contains("node-x holds"), "{error}");
        // A dry run is possible while reflux runs.
        let options = Options {
            dry_run: true,
            ..Default::default()
        };
        let report = import(&sample.bucket, &memory(), options).await.unwrap();
        assert!(report.running.unwrap().contains("node-x"));
        put(&sample.bucket, &path, lease(-1)).await;
        same_results(&sample).await;
    }
    // One node has no lease. Its writes show it.
    for (sample, written) in [
        (ONE, "node-a/wal/00000009999.wal"),
        (ONE, "node-a/snapshots/00000000000000000009.info.json"),
        (ONE, "node-a/catalog/v3/logs/00000000000000000099.catalog"),
        (ONE, "node-a/compactions/x.compaction.json"),
        (SEPARATE, "writer-a/wal/00000009999.wal"),
        (SEPARATE, "_inventory/compactions/x.compaction.json"),
        (
            SEPARATE,
            "_catalog/catalog/v3/logs/00000000000000000099.catalog",
        ),
    ] {
        let sample = unpacked(sample).await;
        let from = Probe::store(&sample.bucket, true, 5, Event::Write(written));
        let error = refused(&from, &memory(), Options::default()).await;
        assert!(error.contains("a reflux node changed"), "{error}");
        assert!(error.contains(written), "{error}");
    }
}

/// Two nodes of reflux with `--mode all` can share a bucket. Each one has its own data.
#[tokio::test(flavor = "multi_thread")]
async fn one_import_takes_one_node_of_reflux() {
    let sample = unpacked(ONE).await;
    for (path, data) in objects(&sample.bucket).await {
        if path.contains("/catalog/") {
            put(&sample.bucket, &path.replace("node-a", "node-b"), data).await;
        }
    }
    let error = refused(&sample.bucket, &memory(), Options::default()).await;
    assert!(error.contains("--from-node"), "{error}");
    assert!(error.contains("node-a, node-b"), "{error}");
    let options = |node: &str| Options {
        node: Some(node.into()),
        ..Default::default()
    };
    let error = refused(&sample.bucket, &memory(), options("node-c")).await;
    assert!(error.contains("--from-node"), "{error}");
    let to = memory();
    let report = import(&sample.bucket, &to, options("node-a")).await;
    assert_same(&to, &report.unwrap(), &sample).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bucket_of_reflux_is_not_the_bucket_of_taktlog() {
    for (sample, _) in LAYOUTS {
        let sample = unpacked(sample).await;
        let before = objects(&sample.bucket).await;
        let error = import(&sample.bucket, &sample.bucket, Options::default()).await;
        let error = error.unwrap_err().to_string();
        assert!(error.contains("a bucket of reflux"), "{error}");
        assert_eq!(objects(&sample.bucket).await, before);
        // A prefix in it is permitted.
        let prefix: Store = Arc::new(PrefixStore::new(Arc::clone(&sample.bucket), "taktlog"));
        let report = import(&sample.bucket, &prefix, Options::default()).await;
        assert_same(&prefix, &report.unwrap(), &sample).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_import_of_reflux_that_stopped_continues() {
    let sample = unpacked(SEPARATE).await;
    let to = memory();
    for calls in [2, 8, 15] {
        let probe = Probe::store(&to, false, calls, Event::Fail);
        refused(&sample.bucket, &probe, Options::default()).await;
    }
    // A bucket of a different reflux cannot continue it.
    let other = unpacked(ONE).await;
    let error = refused(&other.bucket, &to, Options::default()).await;
    assert!(error.contains("a different"), "{error}");
    let report = import(&sample.bucket, &to, Options::default());
    let report = report.await.unwrap();
    assert!(report.kept_files > 0);
    assert_same(&to, &report, &sample).await;
}
