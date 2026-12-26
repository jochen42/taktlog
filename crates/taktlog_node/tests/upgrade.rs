//! This build reads the data of the builds before.
//!
//! `tests/samples/format-<n>.tar.gz` has the disks and the bucket of a cluster that a build with
//! the format `n` wrote. A sample never changes after a release. A build with a new format gets
//! its own sample: `cargo test -p taktlog_node --test upgrade make -- --ignored`.

mod common;
mod ports;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use common::{Cluster, eventually};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use taktlog_node::entry::NEWEST_FORMAT;
use taktlog_node::settings::Settings;
use tempfile::TempDir;

/// The addresses are in the log of the sample.
const ADDRESSES: [&str; 3] = ["127.0.0.1:28471", "127.0.0.1:28472", "127.0.0.1:28473"];
const ALL: &str = "SELECT * FROM cpu ORDER BY host, time";
/// The time between two rows. One file has the rows of one minute.
const STEP: i64 = 20_000_000_000;

fn archive(format: u8) -> std::path::PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples");
    dir.join(format!("format-{format}.tar.gz"))
}

/// `value` is in the new column.
fn lines(rows: std::ops::Range<i64>, value: &str) -> String {
    let line = |i: i64| format!("cpu,host=h{} n={i}i{value} {}", i % 3, i * STEP);
    rows.map(line).collect::<Vec<_>>().join("\n")
}

/// The rows that each cluster of a sample has. The rows from 20 are only in the buffer.
fn expected(rows: i64) -> Vec<i64> {
    (0..rows).map(|i| if i < 3 { i + 100 } else { i }).collect()
}

async fn cluster_in(dir: &Path, change: impl Fn(&mut Settings)) -> Cluster {
    let bucket = dir.join("bucket");
    std::fs::create_dir_all(&bucket).unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(bucket).unwrap());
    let mut cluster = Cluster::prepared(store, change).await;
    for (id, settings) in &mut cluster.settings {
        settings.dir = dir.join(id.to_string());
        settings.listen = ADDRESSES[*id as usize - 1].into();
        settings.first_members = (1..).zip(ADDRESSES.map(ToString::to_string)).collect();
    }
    cluster
}

async fn flush(cluster: &Cluster) {
    let leader = cluster.leader().await;
    leader.flusher.check().await.unwrap();
    let last = leader.seal().await.unwrap();
    // A sample has a sealed generation too.
    let oldest = *leader
        .core
        .shared
        .state
        .read()
        .generations
        .keys()
        .next()
        .unwrap();
    for generation in oldest..=last {
        let files = leader.export(generation).await.unwrap();
        leader.commit(generation, files).await.unwrap();
    }
}

async fn check(cluster: &Cluster, rows: i64) {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;
    let sql = "SELECT n FROM cpu ORDER BY time";
    for node in &cluster.nodes {
        let batches = eventually(|| node.sql("db", sql)).await;
        let values = batches.iter().flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        });
        assert_eq!(values.collect::<Vec<_>>(), expected(rows));
    }
    let text = cluster.sql("SELECT count(v) AS v FROM cpu").await;
    assert!(text.contains(&format!("| {} ", rows - 10)), "{text}");
}

fn unpack(format: u8) -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let file = std::fs::File::open(archive(format)).unwrap();
    let unzipped = flate2::read::GzDecoder::new(file);
    tar::Archive::new(unzipped).unpack(dir.path()).unwrap();
    dir
}

#[test]
fn each_format_has_a_sample() {
    for format in 1..=NEWEST_FORMAT {
        assert!(archive(format).exists(), "no sample of the format {format}");
    }
}

/// The disks, with a snapshot and a log after it, and then a restore from the bucket alone. Both
/// in one test, because the addresses are the same.
#[tokio::test(flavor = "multi_thread")]
async fn this_build_continues_a_cluster_of_each_older_build() {
    for format in 1..=NEWEST_FORMAT {
        let dir = unpack(format);
        let mut cluster = cluster_in(dir.path(), |_| {}).await;
        cluster.start_nodes(&[1, 2, 3]).await;
        check(&cluster, 30).await;
        cluster.assert_same_buffers().await;
        // The work continues: the schema, the old and the new rows, a flush, and merges.
        cluster.nodes[0]
            .write("db", &lines(30..40, ",v=1.5"))
            .await
            .unwrap();
        flush(&cluster).await;
        let before = cluster.sql(ALL).await;
        eventually(|| async {
            let cycle = cluster.leader().await.keeper.cycle().await?;
            anyhow::ensure!(cycle.failed == 0, "a merge failed");
            Ok(())
        })
        .await;
        assert_eq!(cluster.sql(ALL).await, before);
        check(&cluster, 40).await;
        cluster.stop_all().await;

        let dir = unpack(format);
        let id = std::fs::read_to_string(dir.path().join("bucket/cluster")).unwrap();
        let id = u128::from_str_radix(id.trim(), 16).unwrap();
        for node in 1..=3 {
            std::fs::remove_dir_all(dir.path().join(node.to_string())).unwrap();
        }
        let mut cluster = cluster_in(dir.path(), |settings| settings.restore = Some(id)).await;
        cluster.start_nodes(&[1, 2, 3]).await;
        check(&cluster, 20).await;
        cluster.stop_all().await;
    }
}

/// Writes the sample of the format of this build.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes a file into the repository"]
async fn make_the_sample_of_this_format() {
    let path = archive(NEWEST_FORMAT);
    assert!(
        !path.exists(),
        "remove {path:?} first, but never after a release"
    );
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = cluster_in(dir.path(), |_| {}).await;
    cluster.start_nodes(&[1, 2, 3]).await;
    let node = &cluster.nodes[0];
    node.write("db", &lines(0..10, "")).await.unwrap();
    flush(&cluster).await;
    // New values for old rows, and a new column.
    let new = lines(0..3, "").replace("n=", "n=10");
    node.write("db", &new).await.unwrap();
    node.write("db", &lines(10..20, ",v=0.5")).await.unwrap();
    flush(&cluster).await;
    node.write("db", &lines(20..25, ",v=0.5")).await.unwrap();
    for node in &cluster.nodes {
        node.core.raft.trigger().snapshot().await.unwrap();
        let file = dir.path().join(format!("{}/snapshot", node.core.id));
        eventually(|| async {
            anyhow::ensure!(file.exists(), "no snapshot");
            Ok(())
        })
        .await;
    }
    cluster.leader().await.seal().await.unwrap();
    cluster.nodes[0]
        .write("db", &lines(25..30, ",v=0.5"))
        .await
        .unwrap();
    check(&cluster, 30).await;
    cluster.stop_all().await;
    let names: BTreeSet<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    let zipped = flate2::write::GzEncoder::new(
        std::fs::File::create(&path).unwrap(),
        flate2::Compression::best(),
    );
    // No name of a user, and no time.
    let mut archive = tar::Builder::new(zipped);
    archive.mode(tar::HeaderMode::Deterministic);
    for name in names {
        archive
            .append_dir_all(&name, dir.path().join(&name))
            .unwrap();
    }
    archive.into_inner().unwrap().finish().unwrap();
}
