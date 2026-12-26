//! The flush loop, the backup, the restore, and the protection of the bucket.

mod common;
mod ports;

use std::collections::BTreeMap;
use std::path::Path as Dir;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{Cluster, eventually, here, log_error, number};
use futures::{StreamExt, TryStreamExt};
use influxdb3_catalog::catalog::{CatalogLimits, DeletionScope, HardDeletionTime};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};
use taktlog_node::bucket::Bucket;
use taktlog_node::core::Error;
use taktlog_node::entry::{Content, FileEntry, LogEntry, Proposal};
use taktlog_node::node::{Node, Surroundings, load_catalog};
use taktlog_node::settings::Settings;
use taktlog_node::state::State;
use tokio::time::{sleep, timeout};

const COUNT: &str = "SELECT count(*) FROM n";
const ALL: &str = "SELECT * FROM n ORDER BY k, time";
const MINUTE: i64 = 60_000_000_000;

fn automatic(settings: &mut Settings) {
    settings.flush = true;
    settings.times.flush_age = Duration::from_millis(300);
    // These tests count the files of the flushes. The merges have their own tests.
    // No two files fit into this limit of a job.
    settings.compaction.max_bytes = 0;
}

fn files(node: &Node) -> usize {
    let state = node.core.shared.state.read();
    state.files.values().map(Vec::len).sum()
}

fn cluster_id(node: &Node) -> u128 {
    node.core.shared.state.read().cluster_id.unwrap()
}

/// Waits until a condition is true, for at most 20 seconds.
async fn until(what: &str, mut is_true: impl FnMut() -> bool) {
    let start = Instant::now();
    while !is_true() {
        assert!(start.elapsed() < Duration::from_secs(20), "{what}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until all rows are in files on all nodes.
async fn until_flushed(cluster: &Cluster) {
    let empty = |node: &Node| {
        let state = node.core.shared.state.read();
        state.generations.values().all(|g| g.entries.is_empty())
    };
    until("not flushed", || cluster.nodes.iter().all(empty)).await;
}

/// Moves all rows into files, in a cluster without the loop.
async fn flush(cluster: &Cluster) -> Vec<FileEntry> {
    let leader = cluster.leader().await;
    let generation = leader.seal().await.unwrap();
    let files = leader.export(generation).await.unwrap();
    leader.commit(generation, files.clone()).await.unwrap();
    files
}

async fn objects(store: &Arc<dyn ObjectStore>) -> BTreeMap<String, Bytes> {
    let list: Vec<_> = store.list(None).try_collect().await.unwrap();
    let mut objects = BTreeMap::new();
    for object in list {
        let data = store.get(&object.location).await.unwrap();
        objects.insert(object.location.to_string(), data.bytes().await.unwrap());
    }
    objects
}

async fn copy_of(store: &Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    let copy = InMemory::new();
    for (path, data) in objects(store).await {
        copy.put(&path.into(), data.into()).await.unwrap();
    }
    Arc::new(copy)
}

/// The error that the loop of the leader reports.
async fn reported(cluster: &Cluster) -> String {
    let start = Instant::now();
    loop {
        if let Some(error) = cluster.leader().await.flusher.error() {
            return error;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "no report");
        sleep(Duration::from_millis(20)).await;
    }
}

fn copy_dir(from: &Dir, to: &Dir) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        match entry.file_type().unwrap().is_dir() {
            true => copy_dir(&entry.path(), &to),
            false => drop(std::fs::copy(entry.path(), to).unwrap()),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_loop_flushes_and_changes_no_result() {
    let cluster = Cluster::start_with(automatic).await;
    for i in 0..60_i64 {
        let line = format!("n,k={} v={i}i {}", i % 7, i % 20 * MINUTE);
        cluster.nodes[i as usize % 3]
            .write("db", &line)
            .await
            .unwrap();
        sleep(Duration::from_millis(30)).await;
    }
    let before = cluster.sql(ALL).await;
    until_flushed(&cluster).await;
    assert_eq!(cluster.sql(ALL).await, before);
    let leader = cluster.leader().await;
    assert!(leader.core.shared.state.read().open > 3, "one flush only");
    assert_eq!(leader.flusher.error(), None);
    cluster.assert_same_buffers().await;
    // Not more backups than necessary.
    let backups = objects(&cluster.store).await;
    let backups = backups.keys().filter(|path| path.starts_with("backup/"));
    assert!((1..=10).contains(&backups.count()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_generation_with_more_files_than_fit_into_one_entry_is_flushed() {
    let mut cluster = Cluster::start_with(|settings| {
        settings.limits.entry_bytes = 64 << 10;
    })
    .await;
    let rows: Vec<_> = (0..500)
        .map(|i| format!("n,k=0 v={i}i {}", i * 10 * MINUTE))
        .collect();
    cluster.nodes[0]
        .write("db", &rows.join("\n"))
        .await
        .unwrap();
    // An older export that stopped after its first part.
    let leader = cluster.leader().await;
    let generation = leader.seal().await.unwrap();
    let old = leader.export(generation).await.unwrap();
    let part = LogEntry::Exported {
        generation,
        export: 1,
        part: 0,
        files: old[..100].to_vec(),
    };
    leader.core.propose(part).await.unwrap();
    assert_eq!(files(leader), 0, "a part is not live");
    assert_eq!(number(leader, COUNT).await.unwrap(), 500);
    // The parts are also in a snapshot.
    for node in &cluster.nodes {
        node.snapshot().await.unwrap();
    }
    cluster.stop_all().await;
    cluster.start_nodes(&[1, 2, 3]).await;

    let leader = cluster.leader().await;
    let next = LogEntry::Exported {
        generation,
        export: 1,
        part: 1,
        files: old[100..200].to_vec(),
    };
    leader.core.propose(next).await.unwrap();
    // The parts of one export never go live with the end of a different one.
    let part = LogEntry::Exported {
        generation,
        export: 2,
        part: 0,
        files: old[..100].to_vec(),
    };
    leader.core.propose(part).await.unwrap();
    for (export, parts) in [(1, 1), (1, 2), (2, 2)] {
        let end = LogEntry::Flushed {
            generation,
            export,
            parts,
            files: old[200..].to_vec(),
        };
        let end = leader.core.propose(end).await;
        assert!(matches!(end, Err(Error::Refused(_))), "{end:?}");
    }
    let new = leader.export(generation).await.unwrap();
    assert_eq!(new.len(), 500);
    assert!(bitcode::serialize(&new).unwrap().len() > 64 << 10);
    leader.commit(generation, new).await.unwrap();
    // The old export cannot end now.
    let late = LogEntry::Flushed {
        generation,
        export: 1,
        parts: 2,
        files: old[200..].to_vec(),
    };
    let late = leader.core.propose(late).await;
    assert!(matches!(late, Err(Error::Refused(_))), "{late:?}");
    let count = cluster.sql(COUNT).await;
    assert!(count.contains("| 500 "), "{count}");
    assert!(cluster.nodes.iter().all(|node| files(node) == 500));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_buffer_starts_a_flush_and_the_writes_continue() {
    let cluster = Cluster::start_with(|settings| {
        automatic(settings);
        // Only the size starts a flush.
        settings.times.flush_age = Duration::from_secs(3600);
        settings.limits.buffer_bytes = 4 << 20;
    })
    .await;
    let node = cluster.follower().await;
    let fields = |f| format!(",s{f}=\"{}\"", "x".repeat(20 << 10));
    let fields: String = (0..5).map(fields).collect();
    // Five times the size of the buffer.
    for i in 0..200_i64 {
        let line = format!("n,k=0 v={i}i{fields} {i}");
        eventually(|| node.write("db", &line)).await;
    }
    assert!(cluster.sql(COUNT).await.contains("| 200 "));
    assert!(files(node) > 2, "{} files", files(node));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_leader_does_not_start_the_age_again() {
    let age = Duration::from_secs(8);
    let mut cluster = Cluster::start_with(|settings| {
        automatic(settings);
        settings.times.flush_age = age;
    })
    .await;
    let leader = cluster.leader().await.core.id;
    let written = Instant::now();
    cluster.nodes[0].write("db", "n,k=0 v=1i 0").await.unwrap();
    sleep(Duration::from_secs(6)).await;
    assert_eq!(files(&cluster.nodes[0]), 0, "too early");
    cluster.take(leader).stop().await.unwrap();
    until_flushed(&cluster).await;
    let time = written.elapsed();
    assert!(time >= age, "{time:?}");
    assert!(time < age + Duration::from_secs(4), "{time:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_from_before_a_start_are_flushed_at_once() {
    let mut cluster = Cluster::start_with(|settings| {
        automatic(settings);
        settings.times.flush_age = Duration::from_secs(3600);
    })
    .await;
    cluster.nodes[0].write("db", "n,k=0 v=1i 0").await.unwrap();
    cluster.stop_all().await;
    cluster.start_nodes(&[1, 2, 3]).await;
    until_flushed(&cluster).await;
    assert!(cluster.sql(COUNT).await.contains("| 1 "));
    // The rows after the start are not old.
    cluster.nodes[0].write("db", "n,k=0 v=1i 1").await.unwrap();
    sleep(Duration::from_secs(2)).await;
    assert_eq!(files(&cluster.nodes[0]), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_database_can_write_during_a_large_backfill() {
    let cluster = Cluster::start_with(|settings| {
        settings.limits.buffer_bytes = 4 << 20;
    })
    .await;
    let node = cluster.follower().await;
    let text = "x".repeat(50 << 10);
    let line = |i: i64| format!("n,k=0 v=\"{text}\" {i}");
    let mut full = None;
    for i in 0..200 {
        if let Err(error) = node.write("large", &line(i)).await {
            full = Some(error);
            break;
        }
    }
    let full = full.expect("no limit");
    assert!(matches!(log_error(&full), Error::Busy(_)), "{full}");
    for i in 0..5 {
        node.write("small", &line(i)).await.unwrap();
    }
    // The new measurement of the buffer gives the same result.
    sleep(Duration::from_secs(1)).await;
    assert!(node.write("large", &line(1000)).await.is_err());
    node.write("small", &line(5)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_was_wiped_is_not_used() {
    let cluster = Cluster::start_with(automatic).await;
    cluster.nodes[0].write("db", "n,k=0 v=1i 0").await.unwrap();
    until_flushed(&cluster).await;
    let before = objects(&cluster.store).await;
    for path in before.keys() {
        let path = Path::from(path.as_str());
        cluster.store.delete(&path).await.unwrap();
    }
    cluster.nodes[0].write("db", "n,k=0 v=2i 1").await.unwrap();
    let error = reported(&cluster).await;
    assert!(error.contains("the bucket is empty"), "{error}");
    let refused = cluster.nodes[0].write("db", "n,k=0 v=3i 2").await;
    assert!(matches!(log_error(&refused.unwrap_err()), Error::Busy(_)));
    assert!(objects(&cluster.store).await.is_empty());

    // The operator brings the objects back.
    for (path, data) in before {
        let data = PutPayload::from(data);
        cluster.store.put(&path.into(), data).await.unwrap();
    }
    let node = &cluster.nodes[0];
    eventually(|| node.write("db", "n,k=0 v=3i 2")).await;
    until_flushed(&cluster).await;
    assert!(cluster.sql(COUNT).await.contains("| 3 "));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bucket_of_a_different_cluster_is_not_used() {
    let first = Cluster::start_with(automatic).await;
    first.nodes[0].write("db", "n,k=0 v=1i 0").await.unwrap();
    until_flushed(&first).await;
    let before = objects(&first.store).await;
    let second = Cluster::start_on(Arc::clone(&first.store), automatic).await;
    let error = reported(&second).await;
    assert!(error.contains("belongs to the cluster"), "{error}");
    let refused = second.nodes[0].write("db", "n,k=0 v=2i 0").await;
    assert!(matches!(log_error(&refused.unwrap_err()), Error::Busy(_)));
    assert_eq!(objects(&first.store).await, before);
}

#[tokio::test(flavor = "multi_thread")]
async fn old_copies_of_all_disks_change_nothing_in_the_bucket() {
    let mut cluster = Cluster::start_with(automatic).await;
    cluster.nodes[0].write("db", "n,k=0 v=1i 0").await.unwrap();
    until_flushed(&cluster).await;
    cluster.stop_all().await;
    let (dir, copy) = (
        cluster.dir.path().to_path_buf(),
        tempfile::tempdir().unwrap(),
    );
    copy_dir(&dir, copy.path());
    cluster.start_nodes(&[1, 2, 3]).await;
    cluster.nodes[0].write("db", "n,k=0 v=2i 1").await.unwrap();
    until_flushed(&cluster).await;
    cluster.stop_all().await;
    let before = objects(&cluster.store).await;

    for id in ["1", "2", "3"] {
        std::fs::remove_dir_all(dir.join(id)).unwrap();
        copy_dir(&copy.path().join(id), &dir.join(id));
    }
    cluster.start_nodes(&[1, 2, 3]).await;
    let error = reported(&cluster).await;
    assert!(error.contains("the disks of the nodes are old"), "{error}");
    let refused = cluster.nodes[0].write("db", "n,k=0 v=3i 2").await;
    assert!(matches!(log_error(&refused.unwrap_err()), Error::Busy(_)));
    assert_eq!(objects(&cluster.store).await, before);
}

/// Starts a new cluster with the data of the cluster `source`.
async fn restored(store: &Arc<dyn ObjectStore>, source: u128) -> Cluster {
    Cluster::start_on(Arc::clone(store), |settings| {
        automatic(settings);
        settings.restore = Some(source);
        // Many parts.
        settings.limits.entry_bytes = 32 << 10;
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_gives_all_flushed_rows() {
    // A directory: its lists and its errors are different from the ones of the memory.
    let bucket = tempfile::tempdir().unwrap();
    let store = LocalFileSystem::new_with_prefix(bucket.path()).unwrap();
    let old = Cluster::start_on(Arc::new(store), |_| {}).await;
    let rows: Vec<_> = (0..150)
        .map(|i| format!("n,k=0 v={i}i {}", i * 10 * MINUTE))
        .collect();
    old.nodes[0].write("db", &rows.join("\n")).await.unwrap();
    flush(&old).await;
    // An old key again, a new column, and a new table.
    old.nodes[1]
        .write("db", "n,k=0 v=1000i,w=1 0\nm v=1i 0")
        .await
        .unwrap();
    flush(&old).await;
    let expected = old.sql(ALL).await;
    old.nodes[0].write("db", "n,k=0 v=5i 7").await.unwrap(); // only in the buffer
    let source = cluster_id(&old.nodes[0]);
    drop(old.nodes);

    let mut new = restored(&old.store, source).await;
    assert_eq!(new.sql(ALL).await, expected);
    assert!(new.sql("SELECT * FROM m").await.contains("| 1 "));
    assert!(new.nodes.iter().all(|node| files(node) == 152));
    // A new row wins over a row in an old file, also after a flush and a start.
    new.nodes[2].write("db", "n,k=0 v=2000i 0").await.unwrap();
    until_flushed(&new).await;
    let expected = new.sql(ALL).await;
    assert!(expected.contains("| 2000 "), "{expected}");
    new.stop_all().await;
    new.start_nodes(&[1, 2, 3]).await;
    assert_eq!(new.sql(ALL).await, expected);

    // The older cluster is not the owner now. The new one can be the source of a restore too.
    let second = cluster_id(&new.nodes[0]);
    assert_ne!(second, source);
    new.stop_all().await;
    let third = restored(&old.store, second).await;
    assert_eq!(third.sql(ALL).await, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_without_the_newest_backup_uses_the_files() {
    let old = Cluster::start().await;
    for i in 0..3 {
        let line = format!("n,k=0 v={i}i {i}");
        old.nodes[0].write("db", &line).await.unwrap();
        flush(&old).await;
    }
    let expected = old.sql(ALL).await;
    let source = cluster_id(&old.nodes[0]);
    let newest = async |store: &Arc<dyn ObjectStore>| {
        let all = objects(store).await;
        let mut backups = all.into_keys().filter(|path| path.starts_with("backup/"));
        Path::from(backups.next_back().unwrap())
    };
    let store = copy_of(&old.store).await;
    let path = newest(&store).await;
    store.put(&path, "damaged".into()).await.unwrap();
    let new = restored(&store, source).await;
    assert_eq!(new.sql(ALL).await, expected);
    drop(new);

    // A file has a table that the older backup does not know: an error, and not a short result.
    old.nodes[0].write("db", "m v=1i 0").await.unwrap();
    flush(&old).await;
    let store = copy_of(&old.store).await;
    let path = newest(&store).await;
    store.put(&path, "damaged".into()).await.unwrap();
    let error = Bucket(Arc::clone(&store)).load(source).await.err().unwrap();
    assert!(format!("{error:#}").contains("no backup has"), "{error:#}");
    // A file is missing.
    let store = copy_of(&old.store).await;
    let file = store.list(Some(&"data".into())).next().await.unwrap();
    store.delete(&file.unwrap().location).await.unwrap();
    let error = Bucket(store).load(source).await.err().unwrap();
    assert!(
        format!("{error:#}").contains("not in the bucket"),
        "{error:#}"
    );
}

/// The procedure "Move databases to a second cluster" of `docs/operations.md`: the first cluster
/// continues to write while an operator copies its bucket, and after that both are independent.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_of_the_bucket_gives_a_second_cluster() {
    let first = Cluster::start().await;
    // The loop of the leader does this before its first flush.
    first.leader().await.flusher.check().await.unwrap();
    let write = async |cluster: &Cluster, db: &str, line: &str| {
        cluster.nodes[0].write(db, line).await.unwrap();
    };
    write(&first, "db", "n,k=0 v=1i 1").await;
    write(&first, "other", "n,k=0 v=10i 1").await;
    flush(&first).await;
    let source = cluster_id(&first.nodes[0]);

    // First the backups and the owner. Then the first cluster continues, and then the files.
    let copy: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let part = async |is_data: bool| {
        for (path, data) in objects(&first.store).await {
            if path.starts_with("data/") == is_data {
                copy.put(&path.into(), data.into()).await.unwrap();
            }
        }
    };
    part(false).await;
    write(&first, "db", "n,k=0 v=2i 2").await;
    write(&first, "other", "n,k=0 v=20i 2").await;
    flush(&first).await;
    part(true).await;

    // The second cluster has the rows of the backup. The later ones are only in the first one.
    let second = restored(&copy, source).await;
    let rows = async |cluster: &Cluster, db: &str| {
        let query = "SELECT count(*) AS c, sum(v) AS s FROM n";
        let mut results = Vec::new();
        for node in &cluster.nodes {
            results.push(eventually(|| node.sql(db, query)).await);
        }
        assert!(results.iter().all(|result| *result == results[0]));
        format!("{:?}", results.remove(0))
    };
    let expected = async |db: &str, lines: &str| {
        let cluster = Cluster::start().await;
        write(&cluster, db, lines).await;
        rows(&cluster, db).await
    };
    assert_eq!(
        rows(&second, "db").await,
        expected("db", "n,k=0 v=1i 1").await
    );

    // The operator writes the missing rows again. A row that is there already changes nothing.
    write(&second, "db", "n,k=0 v=1i 1\nn,k=0 v=2i 2").await;
    let both = expected("db", "n,k=0 v=1i 1\nn,k=0 v=2i 2").await;
    assert_eq!(rows(&second, "db").await, both);

    // Each cluster loses the database that the other one keeps, and continues to flush.
    for (cluster, db) in [(&first, "db"), (&second, "other")] {
        let (now, scope) = (HardDeletionTime::Now, DeletionScope::default());
        let catalog = &cluster.nodes[0].catalog;
        catalog.soft_delete_database(db, now, scope).await.unwrap();
    }
    write(&first, "other", "n,k=0 v=30i 3").await;
    flush(&first).await;
    write(&second, "db", "n,k=0 v=3i 3").await;
    until_flushed(&second).await;
    let other = "n,k=0 v=10i 1\nn,k=0 v=20i 2\nn,k=0 v=30i 3";
    let db = "n,k=0 v=1i 1\nn,k=0 v=2i 2\nn,k=0 v=3i 3";
    assert_eq!(rows(&first, "other").await, expected("other", other).await);
    assert_eq!(rows(&second, "db").await, expected("db", db).await);
    assert_eq!(
        Bucket(Arc::clone(&first.store)).owner().await.unwrap(),
        Some(source)
    );
}

/// While the backup is damaged, the restore cannot continue. No node starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_stopped_starts_again() {
    let old = Cluster::start().await;
    old.nodes[0].write("db", "n,k=0 v=1i 0").await.unwrap();
    flush(&old).await;
    let source = cluster_id(&old.nodes[0]);
    let store = Arc::clone(&old.store);
    drop(old);
    let all = objects(&store).await;
    let backup = all.keys().find(|path| path.starts_with("backup/")).unwrap();
    let backup = Path::from(backup.as_str());
    store.put(&backup, "damaged".into()).await.unwrap();

    let mut new = Cluster::prepared(Arc::clone(&store), |settings| {
        automatic(settings);
        settings.restore = Some(source);
    })
    .await;
    let start = timeout(Duration::from_secs(5), new.start_nodes(&[1, 2, 3])).await;
    assert!(start.is_err(), "a node started without the data");
    let owner = Bucket(Arc::clone(&store)).owner().await.unwrap();
    assert_ne!(owner, Some(source), "the restore did not start");

    // The same disks. The other settings stay in the state: the setting is not necessary now.
    let data = all[backup.as_ref()].clone();
    store.put(&backup, data.into()).await.unwrap();
    for settings in new.settings.values_mut() {
        settings.restore = None;
    }
    // The files of the first attempt can be locked for a short time.
    sleep(Duration::from_secs(1)).await;
    new.start_nodes(&[1, 2, 3]).await;
    assert!(new.sql(COUNT).await.contains("| 1 "));
    new.nodes[0].write("db", "n,k=0 v=1i 1").await.unwrap();
    until_flushed(&new).await;
    assert!(new.sql(COUNT).await.contains("| 2 "));
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_disks_can_repeat_a_restore_that_nobody_completed() {
    let old = Cluster::start().await;
    old.nodes[0].write("db", "n,k=0 v=1i 0").await.unwrap();
    flush(&old).await;
    let source = cluster_id(&old.nodes[0]);
    // The owner is a cluster that has no data.
    let bucket = Bucket(Arc::clone(&old.store));
    bucket.take_over(source, 77).await.unwrap();
    let new = restored(&old.store, source).await;
    assert!(new.sql(COUNT).await.contains("| 1 "));
    // The new owner has a backup. Thus a second restore of the first cluster is an error.
    let id = cluster_id(&new.nodes[0]);
    let start = Instant::now();
    while !bucket.has_backup(id).await.unwrap() {
        assert!(start.elapsed() < Duration::from_secs(20), "no backup");
        sleep(Duration::from_millis(20)).await;
    }
    assert!(bucket.take_over(source, 78).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_a_restore_is_never_live() {
    let catalog = load_catalog(
        0,
        Arc::new(InMemory::new()),
        &Surroundings::default(),
        CatalogLimits::none(),
    )
    .await
    .unwrap();
    let mut state = State::new(catalog, 1);
    let file = |i: u64| FileEntry {
        path: i.to_string(),
        db_id: 1,
        table_id: 1,
        file_id: i,
        level: 1,
        chunk_time: 0,
        min_time: 0,
        max_time: 0,
        size_bytes: 1,
        content: Content::default(),
    };
    let part = |attempt, part, i| LogEntry::RestorePart {
        attempt,
        part,
        files: vec![file(i)],
        catalog: vec![(format!("c/logs/{i}.catalog"), Bytes::new())],
    };
    let mut index = 0;
    let mut apply = |state: &mut State, entry| {
        index += 1;
        let command = Proposal {
            id: index.into(),
            entry,
        }
        .encode(1)
        .unwrap();
        let response = state.apply(index, 1, &command).unwrap();
        response == taktlog_node::entry::Response::Done
    };
    let restore = LogEntry::SetCluster {
        id: 1,
        restore: Some(9),
    };
    assert!(apply(&mut state, restore));
    let other = LogEntry::CatalogPut {
        path: "c/logs/1.catalog".into(),
        create: true,
        data: Bytes::new(),
    };
    assert!(
        !apply(&mut state, other.clone()),
        "a catalog before the restore"
    );
    assert!(apply(&mut state, part(1, 0, 3)));
    assert!(apply(&mut state, part(1, 1, 4)));
    // A new leader starts again. The old one cannot continue.
    assert!(apply(&mut state, part(2, 0, 5)));
    assert!(!apply(&mut state, part(1, 2, 6)));
    assert!(!apply(
        &mut state,
        LogEntry::Restored {
            attempt: 1,
            parts: 3
        }
    ));
    assert!(!apply(
        &mut state,
        LogEntry::Restored {
            attempt: 2,
            parts: 2
        }
    ));
    assert!(state.files.is_empty() && state.catalog.is_empty());
    assert_eq!(state.restores(), Some(9));
    assert!(apply(&mut state, part(2, 1, 7)));
    assert!(apply(
        &mut state,
        LogEntry::Restored {
            attempt: 2,
            parts: 2
        }
    ));
    assert_eq!((state.restores(), state.restored_from), (None, Some(9)));
    let ids: Vec<_> = state.files[&(1, 1)].iter().map(|f| f.file_id).collect();
    assert_eq!(
        (ids, state.open, state.catalog_sequence),
        (vec![5, 7], 8, 7)
    );
    assert!(apply(&mut state, other));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follower_that_does_not_answer_does_not_stop_the_flush() {
    let cluster = Cluster::start_with(automatic).await;
    let leader = cluster.leader().await;
    let follower = cluster.follower().await.core.id;
    for (i, fault) in [common::Fault::Hold, common::Fault::Cut]
        .into_iter()
        .enumerate()
    {
        cluster.network.isolate(follower, Some(fault));
        leader
            .write("db", &format!("n,k=0 v=1i {i}"))
            .await
            .unwrap();
        until("no flush", || files(leader) == i + 1).await;
        cluster.network.heal();
    }
    let count = eventually(|| here(leader, COUNT)).await;
    assert!(count.contains("| 2 "), "{count}");
}

/// The rows of a deleted table must not stop the flushes.
#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_table_does_not_stop_the_flush() {
    let cluster = Cluster::start().await;
    let lines = "n v=1i 0\nsoft v=1i 0\nhard v=1i 0";
    cluster.nodes[0].write("db", lines).await.unwrap();
    let leader = cluster.leader().await;
    let generation = leader.seal().await.unwrap();
    let follower = cluster.follower().await;
    assert_eq!(number(follower, COUNT).await.unwrap(), 1); // It has the catalog now.
    let catalog = &follower.catalog;
    let never = HardDeletionTime::Never;
    catalog
        .soft_delete_table("db", "soft", never, DeletionScope::default())
        .await
        .unwrap();
    let db = catalog.db_schema("db").unwrap();
    let hard = db.table_definition("hard").unwrap().table_id;
    catalog.hard_delete_table(&db.id, &hard).await.unwrap();
    // The other nodes did not load the change of the catalog yet.
    let files = leader.export(generation).await.unwrap();
    assert!(files.iter().all(|file| file.table_id != hard.get()));
    leader.commit(generation, files).await.unwrap();
    assert!(cluster.sql(COUNT).await.contains("| 1 "));
}

/// One client with a large backfill must not stop the writes of all other databases.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_database_leaves_a_part_of_the_buffer_for_the_others() {
    let cluster = Cluster::start_with(|settings| {
        settings.limits.buffer_bytes = 4 << 20;
        settings.limits.database_percent = 50;
    })
    .await;
    let node = cluster.leader().await;
    let mut rows = 0;
    let error = loop {
        let text = "x".repeat(50_000);
        match node.write("db", &format!("n s=\"{text}\" {rows}")).await {
            Ok(()) => rows += 1,
            Err(error) => break error,
        }
        assert!(rows < 200, "no limit");
    };
    let busy = matches!(log_error(&error), Error::Busy(reason) if reason.contains("its part"));
    assert!(busy, "{error:?}");
    // The other database can write, and the queries of the large one continue.
    node.write("other", "n v=1i 0").await.unwrap();
    let full = number(node, COUNT).await.unwrap();
    assert_eq!(full, rows);
    // A flush gives the space back.
    node.flusher.check().await.unwrap();
    flush(&cluster).await;
    let leader = cluster.leader().await;
    eventually(|| leader.write("db", "n s=\"new\" 1000")).await;
    assert_eq!(number(leader, COUNT).await.unwrap(), rows + 1);
}
