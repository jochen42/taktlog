//! Compaction, retention, and the deletion of files.

mod common;
mod ports;

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::{Cluster, Fault, eventually, here, text};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use influxdb3_catalog::catalog::{DeletionScope, HardDeletionTime};
use iox_time::{MockProvider, SystemProvider, TimeProvider};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use taktlog_node::bucket::{Backup, Bucket};
use taktlog_node::entry::{Content, FileEntry, LogEntry};
use taktlog_node::flush::{inspect, verify_merge};
use taktlog_node::node::{Node, Surroundings};
use taktlog_node::plan::Job;
use taktlog_node::queries::Query;
use taktlog_node::settings::Settings;
use tokio::time::sleep;

const ALL: &str = "SELECT * FROM n ORDER BY k, time";
const COUNT: &str = "SELECT count(*) AS n FROM n";
const MINUTE: i64 = 60_000_000_000;
const HOUR: i64 = 60 * MINUTE;

/// No loop: the test makes each step. A window is complete at once.
fn steps(settings: &mut Settings) {
    settings.limits.query_time = Duration::from_secs(1);
    settings.times.grace = Duration::from_millis(1500);
    settings.times.orphan_age = Duration::ZERO;
    settings.compaction.settle = Duration::ZERO;
    settings.compaction.quiet = Duration::ZERO;
}

fn files(node: &Node) -> Vec<FileEntry> {
    let state = node.core.shared.state.read();
    let mut files: Vec<_> = state.files.values().flatten().cloned().collect();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    files
}

fn trash(node: &Node) -> usize {
    node.core.shared.state.read().trash.len()
}

async fn flush(cluster: &Cluster) {
    let leader = cluster.leader().await;
    // The first check makes this cluster the owner of the bucket.
    leader.flusher.check().await.unwrap();
    let generation = leader.seal().await.unwrap();
    let files = leader.export(generation).await.unwrap();
    leader.commit(generation, files).await.unwrap();
}

async fn write(cluster: &Cluster, line: &str) {
    cluster.nodes[0].write("db", line).await.unwrap();
}

/// The Parquet files in the bucket.
async fn data(store: &Arc<dyn ObjectStore>) -> BTreeSet<String> {
    let list: Vec<_> = (store.list(Some(&"data".into())).try_collect().await).unwrap();
    let paths = list.into_iter().map(|object| object.location.to_string());
    paths.collect()
}

/// Merges until no job is left. Returns the number of the merges.
async fn compact(cluster: &Cluster) -> usize {
    let mut merges = 0;
    loop {
        let cycle = cluster.leader().await.keeper.cycle().await.unwrap();
        assert_eq!(cycle.failed, 0);
        if cycle.merged == 0 {
            return merges;
        }
        merges += cycle.merged;
    }
}

/// Deletes until the trash is empty.
async fn purge(cluster: &Cluster) {
    let start = Instant::now();
    while trash(cluster.leader().await) > 0 {
        assert!(start.elapsed() < Duration::from_secs(20), "the trash stays");
        cluster.leader().await.keeper.purge().await.unwrap();
        sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_only_live_files(cluster: &Cluster) {
    let live = files(cluster.leader().await);
    let live: BTreeSet<_> = live.into_iter().map(|file| file.path).collect();
    assert_eq!(data(&cluster.store).await, live);
}

/// Overwrites, new columns, late rows, and different numbers of merges between the flushes.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_changes_no_result() {
    let cluster = Cluster::start_with(|settings| {
        steps(settings);
        settings.compaction.min_files = 3;
        settings.compaction.max_files = 7;
    })
    .await;
    let mut random = 11_u64;
    let mut next = |limit: i64| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random % limit as u64) as i64
    };
    for flush_number in 0..25_i64 {
        let mut lines = Vec::new();
        for _ in 0..1 + next(30) {
            let (key, minute) = (next(3), next(20) * next(60));
            let field = ["v", "w", "x"][next(3) as usize];
            lines.push(format!(
                "n,k={key} {field}={flush_number}i {}",
                minute * MINUTE
            ));
        }
        write(&cluster, &lines.join("\n")).await;
        flush(&cluster).await;
        let before = cluster.sql(ALL).await;
        if next(3) == 0 {
            compact(&cluster).await;
            assert_eq!(cluster.sql(ALL).await, before, "after flush {flush_number}");
        }
    }
    let before = cluster.sql(ALL).await;
    compact(&cluster).await;
    assert_eq!(files(cluster.leader().await).len(), 1);
    assert_eq!(cluster.sql(ALL).await, before);
    purge(&cluster).await;
    assert_only_live_files(&cluster).await;
    assert_eq!(cluster.sql(ALL).await, before);
}

/// A time before 1970 is negative: in the names of the files, and in the windows of a merge.
#[tokio::test(flavor = "multi_thread")]
async fn times_before_1970_stay_correct_in_files_and_after_a_merge() {
    let mut cluster = Cluster::start_with(steps).await;
    for value in 0..4 {
        // Both sides of 1970, of a window, and of a day.
        let times = [
            -49 * HOUR,
            -24 * HOUR - 1,
            -24 * HOUR,
            -MINUTE,
            -1,
            0,
            1,
            HOUR,
        ];
        let lines = times.map(|time| format!("n,k=0 v={value}i {time}"));
        write(&cluster, &lines.join("\n")).await;
        write(&cluster, &format!("n,k=0 v={value}i {}", -value - 2)).await;
        flush(&cluster).await;
    }
    let before = cluster.sql(ALL).await;
    // Eight times with four values each, and four times with one value.
    let newest = "SELECT count(*) AS n, count(*) FILTER (WHERE v = 3) AS newest FROM n";
    let newest = cluster.sql(newest).await;
    assert!(newest.contains("| 12 | 9 "), "{newest}");
    let old = "SELECT count(*) AS n FROM n WHERE time < '1969-12-31'";
    let count = cluster.sql(old).await;
    assert!(count.contains("| 2 |"), "{count}");
    assert!(compact(&cluster).await > 0);
    assert_eq!(cluster.sql(ALL).await, before);
    assert_eq!(cluster.sql(old).await, count);
    let ids = cluster.stop_all().await;
    cluster.start_nodes(&ids).await;
    assert_eq!(cluster.sql(ALL).await, before);
}

/// A backfill makes more files than one query can read.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_backfill_is_readable_after_limited_jobs() {
    const ROWS: i64 = 3000;
    let cluster = Cluster::start_with(|settings| {
        steps(settings);
        settings.limits.query_files = 200;
    })
    .await;
    let lines: Vec<_> = (0..ROWS)
        .map(|i| format!("n v={i}i {}", i * 10 * MINUTE))
        .collect();
    write(&cluster, &lines.join("\n")).await;
    flush(&cluster).await;
    let node = &cluster.nodes[0];
    assert_eq!(files(node).len() as i64, ROWS);
    let error = here(node, COUNT).await.unwrap_err();
    assert!(format!("{error:?}").contains("200"), "{error:?}");

    let mut counts = vec![ROWS as usize];
    while cluster.leader().await.keeper.cycle().await.unwrap().merged > 0 {
        counts.push(files(cluster.leader().await).len());
    }
    println!("the files after each cycle: {counts:?}");
    assert!(counts.is_sorted_by(|a, b| a > b));
    assert_eq!(*counts.last().unwrap(), 1);
    let rows = cluster
        .sql("SELECT count(*) AS n, sum(v) AS s FROM n")
        .await;
    assert!(
        rows.contains(&(ROWS * (ROWS - 1) / 2).to_string()),
        "{rows}"
    );
    purge(&cluster).await;
    assert_only_live_files(&cluster).await;
}

/// A complete window gets a merge after a quiet time, and not for each late row.
#[tokio::test(flavor = "multi_thread")]
async fn late_rows_are_merged_after_a_quiet_time() {
    let cluster = Cluster::start_with(|settings| {
        steps(settings);
        settings.compaction.quiet = Duration::from_millis(1200);
    })
    .await;
    let mut late = 0;
    let mut late_row = async || {
        late += 1;
        write(&cluster, &format!("n,k={late} v=1i {late}")).await;
        flush(&cluster).await;
        cluster.leader().await.keeper.cycle().await.unwrap().merged
    };
    // Six files are all files of an old window of one hour, and they do not wait.
    for _ in 0..5 {
        assert_eq!(late_row().await, 0);
        sleep(Duration::from_millis(200)).await;
    }
    sleep(Duration::from_millis(1300)).await;
    assert!(compact(&cluster).await > 0);
    assert_eq!(files(cluster.leader().await).len(), 1);
    // Later rows go into a file of the next level, and into the highest level again and again.
    for level in [3, 4, 5, 6, 6, 6] {
        assert_eq!(late_row().await, 0);
        sleep(Duration::from_millis(1300)).await;
        assert_eq!(compact(&cluster).await, 1);
        let live = files(cluster.leader().await);
        assert_eq!((live.len(), live[0].level), (1, level));
    }
    assert!(cluster.sql(COUNT).await.contains("| 11 "));
}

/// A query that started before the merge reads its files until its end. The deletion waits for the
/// grace time, also with a node that does not answer.
#[tokio::test(flavor = "multi_thread")]
async fn no_query_reads_a_deleted_file() {
    let cluster = Cluster::start_with(steps).await;
    for i in 0..12 {
        write(&cluster, &format!("n,k=0 v={i}i {}", i * MINUTE)).await;
        flush(&cluster).await;
    }
    let old = data(&cluster.store).await;
    let hangs = cluster.follower().await.core.id;
    // It has its plan, and did not read a file.
    let node = cluster.node(hangs);
    let mut slow = node.queries.here(Query::sql("db", ALL)).await.unwrap();
    cluster.network.isolate(hangs, Some(Fault::Hold));
    compact(&cluster).await;
    let merged = Instant::now();
    // No backup names the old files. Only the grace time protects them.
    let leader = cluster.leader().await;
    let bucket = &leader.flusher.bucket;
    let source = leader.core.shared.state.read().cluster_id.unwrap();
    for _ in 0..10 {
        let backup = Backup::of(&leader.core.shared, &[]).unwrap();
        bucket.write_backup(&backup).await.unwrap();
    }
    bucket.remove_old_backups(source).await.unwrap();
    for _ in 0..3 {
        assert_eq!(leader.keeper.purge().await.unwrap(), 0);
    }
    assert!(data(&cluster.store).await.is_superset(&old));
    let mut rows = 0;
    while let Some(batch) = slow.next().await {
        rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 12);
    drop(slow);
    purge(&cluster).await;
    assert!(merged.elapsed() >= Duration::from_millis(1500));
    assert!(data(&cluster.store).await.is_disjoint(&old));
    // This node still has the old list. It must not use it.
    assert_eq!(files(node).len(), 12);
    assert!(here(node, COUNT).await.is_err());
    cluster.network.heal();
    let rows = eventually(|| here(node, COUNT)).await;
    assert!(rows.contains("| 12 "), "{rows}");
}

/// A long query cannot start with a grace time that is too short for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_with_a_short_grace_time_does_not_start() {
    let mut settings = Settings::new(1, "test", "127.0.0.1:0", "/nowhere".into());
    settings.times.grace = settings.limits.query_time;
    let store = Arc::new(object_store::memory::InMemory::new());
    let error = Node::start(settings, store).await.err().unwrap();
    assert!(error.to_string().contains("longest query"), "{error}");
}

/// Old entries, a snapshot, and a restore do not bring a removed file back.
#[tokio::test(flavor = "multi_thread")]
async fn a_removed_file_does_not_come_back() {
    let mut cluster = Cluster::start_with(steps).await;
    for i in 0..5 {
        write(&cluster, &format!("n,k=0 v={i}i {}", i % 2 * MINUTE)).await;
        flush(&cluster).await;
    }
    let old = files(cluster.leader().await);
    let expected = cluster.sql(ALL).await;
    let term = cluster.leader().await.core.leader_term().unwrap();
    let replace = |term: u64, inputs: &[FileEntry], output: Option<FileEntry>| LogEntry::Replace {
        term,
        db_id: old[0].db_id,
        table_id: old[0].table_id,
        inputs: inputs.iter().map(|file| file.path.clone()).collect(),
        output,
    };
    let refused = async |cluster: &Cluster, entry: LogEntry| {
        let leader = cluster.leader().await;
        let before = files(leader);
        let error = leader.core.propose(entry).await.unwrap_err();
        assert_eq!(files(leader), before);
        error.to_string()
    };
    // The job of an old leader, a wrong order, and an entry without files.
    let error = refused(&cluster, replace(term + 1, &old[..2], None)).await;
    assert!(error.contains("leader changed"), "{error}");
    let mut output = old[0].clone();
    output.file_id = 1;
    refused(&cluster, replace(term, &old[1..3], Some(output))).await;
    refused(&cluster, replace(term, &[], None)).await;

    // A backup from before the merge.
    let source = cluster.nodes[0]
        .core
        .shared
        .state
        .read()
        .cluster_id
        .unwrap();
    compact(&cluster).await;
    let term = cluster.leader().await.core.leader_term().unwrap();
    for inputs in [&old[..], &old[..1]] {
        let error = refused(&cluster, replace(term, inputs, Some(old[4].clone()))).await;
        assert!(error.contains("not live"), "{error}");
    }
    // All kept backups are complete, before and after the deletion.
    let bucket = Bucket(Arc::clone(&cluster.store));
    bucket.load(source).await.unwrap();
    purge(&cluster).await;
    bucket.load(source).await.unwrap();
    for snapshot in [false, true] {
        if snapshot {
            for node in &cluster.nodes {
                node.sql("db", "SELECT 1").await.unwrap();
                node.snapshot().await.unwrap();
            }
        }
        let ids = cluster.stop_all().await;
        cluster.start_nodes(&ids).await;
        assert_eq!(cluster.sql(ALL).await, expected);
        for node in &cluster.nodes {
            assert_eq!((files(node).len(), trash(node)), (1, 0));
        }
    }
    cluster.stop_all().await;
    // The newest backup is damaged. The search for later files must not add old ones.
    let backups: Vec<_> = (cluster.store.list(Some(&"backup".into())))
        .map_ok(|object| object.location)
        .try_collect()
        .await
        .unwrap();
    let newest = backups.iter().max().unwrap();
    let damaged = PutPayload::from_static(b"damaged");
    cluster.store.put(newest, damaged).await.unwrap();
    let restored = Cluster::start_on(Arc::clone(&cluster.store), |settings| {
        steps(settings);
        settings.restore = Some(source);
    })
    .await;
    assert_eq!(restored.sql(ALL).await, expected);
    assert_eq!(files(&restored.nodes[0]).len(), 1);
}

/// While a backup from before a merge is the only one, its files stay.
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_from_each_backup_has_its_files() {
    let cluster = Cluster::start_with(steps).await;
    let source = cluster.nodes[0]
        .core
        .shared
        .state
        .read()
        .cluster_id
        .unwrap();
    let bucket = Bucket(Arc::clone(&cluster.store));
    for round in 0..15 {
        for i in 0..2 {
            write(&cluster, &format!("n,k={round} v={i}i {i}")).await;
            flush(&cluster).await;
        }
        compact(&cluster).await;
        cluster.leader().await.keeper.purge().await.unwrap();
        // Each backup, and not only the newest one.
        let there = data(&cluster.store).await;
        for backup in bucket.all_backups(source).await.unwrap() {
            for file in &backup.files {
                assert!(there.contains(&file.path), "round {round}: {}", file.path);
            }
        }
        sleep(Duration::from_millis(150)).await;
    }
    let deleted: u64 = cluster.nodes.iter().map(|node| node.keeper.deleted()).sum();
    assert!(deleted > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_tables_and_expired_rows_leave_the_bucket() {
    let cluster = Cluster::start_with(steps).await;
    let catalog = &cluster.nodes[1].catalog;
    let now = std::time::SystemTime::now();
    let now = now
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let name = r"a\ b/ü%2F..\,=ß";
    for lines in [
        format!("{name},k=1 v=1i 0\nstays v=1i 0"),
        format!("n v=1i {}\nn v=2i {}", now - 5 * HOUR, now),
    ] {
        write(&cluster, &lines).await;
        flush(&cluster).await;
    }
    (cluster.nodes[1].write("other", "m v=1i 0").await).unwrap();
    flush(&cluster).await;
    assert_eq!(files(&cluster.nodes[0]).len(), 5);
    let cycle = async || cluster.leader().await.keeper.cycle().await.unwrap();
    assert_eq!(cycle().await.removed, 0);

    // A deleted table stays until the time of its hard deletion.
    for (name, time) in [
        ("stays", HardDeletionTime::Default),
        ("a b/ü%2F..,=ß", HardDeletionTime::Now),
    ] {
        let scope = DeletionScope::default();
        (catalog.soft_delete_table("db", name, time, scope).await).unwrap();
    }
    let now = HardDeletionTime::Now;
    (catalog
        .soft_delete_database("other", now, DeletionScope::default())
        .await)
        .unwrap();
    let hours = Duration::from_secs(4 * 3600);
    (catalog.set_retention_period_for_database("db", hours).await).unwrap();
    // The nodes get the changes of the catalog at their next query.
    for node in &cluster.nodes {
        eventually(|| node.sql("db", "SELECT 1")).await;
    }
    assert_eq!(cycle().await.removed, 3);
    assert_eq!(files(&cluster.nodes[0]).len(), 2);
    let rows = text(&cluster.nodes[2], "SELECT v FROM n").await.unwrap();
    assert!(rows.contains("| 2 ") && !rows.contains("| 1 "), "{rows}");
    purge(&cluster).await;
    assert_only_live_files(&cluster).await;
}

/// A clock that is wrong would remove rows that are not expired. The bucket has a second clock.
#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_clock_removes_no_row() {
    let cluster = Cluster::prepared(Arc::new(InMemory::new()), steps).await;
    let mut settings = cluster.settings[&1].clone();
    settings.first_members.retain(|id, _| *id == 1);
    let clock = Arc::new(MockProvider::new(SystemProvider::new().now()));
    let surroundings = Surroundings {
        clock: Arc::clone(&clock) as _,
        ..Default::default()
    };
    let store = Arc::clone(&cluster.store);
    let node = Node::start_with(settings, store, surroundings)
        .await
        .unwrap();
    let now = clock.now().timestamp_nanos();
    node.write("db", &format!("n v=1i {now}")).await.unwrap();
    node.flusher.check().await.unwrap();
    let generation = node.seal().await.unwrap();
    let new = node.export(generation).await.unwrap();
    node.commit(generation, new).await.unwrap();
    let day = Duration::from_secs(24 * 3600);
    (node
        .catalog
        .set_retention_period_for_database("db", day)
        .await)
        .unwrap();
    clock.inc(10 * day);
    let error = node.keeper.cycle().await.unwrap_err().to_string();
    assert!(error.contains("clock"), "{error}");
    assert!(node.keeper.remove_orphans().await.is_err());
    assert_eq!(files(&node).len(), 1);
    node.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_files_are_deleted_and_no_other_object() {
    let cluster = Cluster::start_with(steps).await;
    for i in 0..3 {
        write(&cluster, &format!("n,k={i} v={i}i {i}")).await;
        flush(&cluster).await;
    }
    let leader = cluster.leader().await;
    let live = files(leader);
    let (dir, _) = live[0].path.rsplit_once('/').unwrap();
    // The export of a flush that is not in the log can become live.
    write(&cluster, "n v=9i 9").await;
    let generation = leader.seal().await.unwrap();
    let waiting = leader.export(generation).await.unwrap();
    let other = format!("data/{:032x}/000000000001/1-1-0-1.parquet", 5);
    for path in [format!("{dir}/1-1-0-unknown.parquet"), other.clone()] {
        let path = Path::from(path);
        (cluster.store.put(&path, "old".into()).await).unwrap();
    }
    compact(&cluster).await;
    assert_eq!(trash(leader), 3);
    assert_eq!(leader.keeper.remove_orphans().await.unwrap(), 1);
    let there = data(&cluster.store).await;
    assert!(live.iter().all(|file| there.contains(&file.path)));
    assert!(there.contains(&other) && there.contains(&waiting[0].path));
    leader.commit(generation, waiting).await.unwrap();
    assert!(cluster.sql(COUNT).await.contains("| 4 "));
}

/// A wrong output does not replace correct files. The other tables continue.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_merge_stops_no_other_merge() {
    let cluster = Cluster::start_with(steps).await;
    for i in 0..3 {
        write(&cluster, &format!("n v={i}i {i}\nm v={i}i {i}")).await;
        flush(&cluster).await;
    }
    let leader = cluster.leader().await;
    let live = files(leader);
    // An input of one table is damaged.
    let path = Path::from(live[0].path.as_str());
    let good = cluster
        .store
        .get(&path)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    cluster.store.put(&path, "damaged".into()).await.unwrap();
    let cycle = leader.keeper.cycle().await.unwrap();
    assert_eq!((cycle.merged, cycle.failed), (1, 1));
    assert!(leader.keeper.error().is_some());
    // The next attempt waits. The error stays until then.
    let cycle = leader.keeper.cycle().await.unwrap();
    assert_eq!(cycle.failed, 0);
    assert!(leader.keeper.error().is_some());
    cluster.store.put(&path, good.clone().into()).await.unwrap();
    let rows = cluster.sql("SELECT sum(v) AS s FROM m").await;
    assert!(rows.contains("| 3 "), "{rows}");

    // The checks of the output.
    let table = live[0].table_id;
    let inputs: Vec<_> = live
        .into_iter()
        .filter(|file| file.table_id == table)
        .collect();
    let inside = inspect(&good).unwrap();
    let mut content = Content::default();
    inputs.iter().for_each(|file| content.add(file.content));
    let job = Job {
        db_id: inputs[0].db_id,
        table_id: table,
        level: 2,
        window_start: 0,
        inputs,
    };
    let output = FileEntry {
        level: 2,
        file_id: job.file_id(),
        db_id: job.db_id,
        table_id: table,
        min_time: 0,
        max_time: 2,
        content,
        ..inside
    };
    verify_merge(&job, &output).unwrap();
    type Change = fn(&mut FileEntry);
    let wrong: [Change; 5] = [
        |file| file.content.rows -= 3,
        |file| file.content.rows += 1,
        |file| file.content.digest[0] ^= 1,
        |file| file.max_time = 1,
        |file| file.file_id -= 1,
    ];
    for change in wrong {
        let mut output = output.clone();
        change(&mut output);
        assert!(verify_merge(&job, &output).is_err());
    }
}

/// A slow deletion does not stop the merges, and a slow merge does not stop the deletion.
#[tokio::test(flavor = "multi_thread")]
async fn the_loops_merge_and_delete_at_the_same_time() {
    let cluster = Cluster::start_with(|settings| {
        steps(settings);
        settings.flush = true;
        settings.times.flush_age = Duration::from_millis(100);
        settings.times.orphan_age = Duration::from_secs(3600);
        settings.compaction.interval = Duration::from_millis(100);
        settings.compaction.min_files = 3;
    })
    .await;
    let start = Instant::now();
    let (mut rows, mut both) = (0_i64, 0);
    let work = |of: fn(&Node) -> u64| cluster.nodes.iter().map(of).sum::<u64>();
    let mut before = (0, 0);
    while start.elapsed() < Duration::from_secs(10) {
        write(&cluster, &format!("n v={rows}i {}", rows * MINUTE)).await;
        rows += 1;
        let node = &cluster.nodes[rows as usize % 3];
        if let Ok(text) = here(node, COUNT).await {
            assert!(text.contains(&format!("| {rows} ")), "{rows}: {text}");
        }
        if rows % 20 == 0 {
            let now = (work(|n| n.keeper.merges()), work(|n| n.keeper.deleted()));
            both += usize::from(now.0 > before.0 && now.1 > before.1);
            before = now;
        }
        sleep(Duration::from_millis(20)).await;
    }
    println!("{rows} rows, {before:?} merges and deleted files");
    assert!(both >= 2, "{both}");
    // Without writes, only live files stay.
    let start = Instant::now();
    loop {
        let leader = cluster.leader().await;
        let live = files(leader);
        if live.len() == 1 && trash(leader) == 0 && data(&cluster.store).await.len() == 1 {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "{}", live.len());
        sleep(Duration::from_millis(100)).await;
    }
    assert!(cluster.sql(COUNT).await.contains(&format!("| {rows} ")));
}

/// A bucket that does not delete objects with `stuck` in their name while `refuses` is true.
#[derive(Debug, Default)]
struct Sticky {
    store: InMemory,
    refuses: AtomicBool,
    attempts: AtomicUsize,
}

impl fmt::Display for Sticky {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sticky")
    }
}

#[async_trait]
impl ObjectStore for Sticky {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.store.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.store.get_opts(path, options).await
    }

    async fn delete(&self, path: &Path) -> object_store::Result<()> {
        if path.as_ref().contains("stuck") {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            if self.refuses.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "Sticky",
                    source: "the object is locked".into(),
                });
            }
        }
        self.store.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.store.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.store.copy_if_not_exists(from, to).await
    }
}

/// The deletion of the trash succeeds all the time. It removed the error of the unknown files, and
/// their next attempt came after 6 hours.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_file_that_stays_is_an_error_until_it_is_deleted() {
    const INTERVAL: Duration = Duration::from_secs(12);
    let store = Arc::new(Sticky::default());
    store.refuses.store(true, Ordering::SeqCst);
    let cluster = Cluster::start_on(Arc::clone(&store) as _, |settings| {
        steps(settings);
        settings.flush = true;
        settings.times.flush_age = Duration::from_millis(100);
        settings.times.orphan_interval = INTERVAL;
    })
    .await;
    write(&cluster, "n v=1i 0").await;
    let live = eventually(|| async {
        let live = files(cluster.leader().await);
        anyhow::ensure!(live.len() == 1, "no file");
        Ok(live)
    })
    .await;
    let (dir, _) = live[0].path.rsplit_once('/').unwrap();
    // More than one step of the deletion, and the first step has the file that stays.
    for i in 0..1500 {
        let name = if i == 0 { "stuck" } else { "unknown" };
        let path = Path::from(format!("{dir}/0-0-0-{i:04}{name}.parquet"));
        store.put(&path, "old".into()).await.unwrap();
    }
    let leader = cluster.leader().await;
    let error = leader.keeper.remove_orphans().await.unwrap_err();
    assert!(format!("{error:#}").contains("locked"), "{error:#}");
    assert_eq!(data(&cluster.store).await.len(), 2);

    // The loop: the error is there after each deletion of the trash, and more attempts come.
    let error = async || cluster.leader().await.keeper.delete_error();
    let start = Instant::now();
    while error().await.is_none() {
        assert!(start.elapsed() < INTERVAL * 2, "no attempt");
        sleep(Duration::from_millis(50)).await;
    }
    let first = store.attempts.load(Ordering::SeqCst);
    let start = Instant::now();
    while store.attempts.load(Ordering::SeqCst) < first + 2 {
        assert!(
            error().await.is_some(),
            "the error is gone, and the file is there"
        );
        assert!(
            start.elapsed() < INTERVAL / 2,
            "the next attempt is too late"
        );
        sleep(Duration::from_millis(20)).await;
    }
    store.refuses.store(false, Ordering::SeqCst);
    while error().await.is_some() {
        assert!(start.elapsed() < INTERVAL / 2, "the error stays");
        sleep(Duration::from_millis(20)).await;
    }
    let there = data(&cluster.store).await;
    assert_eq!(there, BTreeSet::from([live[0].path.clone()]));
}
