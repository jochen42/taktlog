//! The basic behaviour of three nodes, with a sync for each confirmed entry.

mod common;
mod ports;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::{Cluster, Fault, number};
use futures::future::try_join_all;
use openraft::async_runtime::WatchReceiver;
use taktlog_node::core::Error;
use taktlog_node::entry::{Command, LogEntry};

const ALL: &str = "SELECT * FROM cpu ORDER BY host, time";

#[tokio::test(flavor = "multi_thread")]
async fn a_flush_changes_no_result_and_the_new_value_wins() {
    let cluster = Cluster::start().await;
    let [a, b, c] = &cluster.nodes[..] else {
        panic!()
    };
    a.write(
        "db",
        "cpu,host=a v=1,w=1 60000000001\ncpu,host=b v=1 60000000001",
    )
    .await
    .unwrap();
    b.write("db", "cpu,host=a v=2 60000000001").await.unwrap();
    let first = c.seal().await.unwrap();
    // The new value of a key in a sealed generation, and a new column.
    c.write("db", "cpu,host=a v=3,x=7i 60000000001\ncpu,host=c v=1 1")
        .await
        .unwrap();

    let expected = cluster.sql(ALL).await;
    // v from the third write, w from the first one, x from the third one.
    assert!(
        expected.contains("| a    | 1970-01-01T00:01:00.000000001 | 3.0 | 1.0 | 7 |"),
        "{expected}"
    );
    cluster.assert_same_buffers().await;

    let follower = cluster.follower().await;
    let files = follower.export(first).await.unwrap();
    assert_eq!(cluster.sql(ALL).await, expected, "files, not live");
    let leader = cluster.leader().await;
    leader.commit(first, files).await.unwrap();
    assert_eq!(cluster.sql(ALL).await, expected, "one generation in files");

    // An old key again, after its rows are in a file.
    a.write("db", "cpu,host=a w=9 60000000001").await.unwrap();
    let expected = cluster.sql(ALL).await;
    assert!(expected.contains("| 3.0 | 9.0 | 7 |"), "{expected}");
    let second = a.seal().await.unwrap();
    let files = a.export(second).await.unwrap();
    b.commit(second, files).await.unwrap();
    assert_eq!(cluster.sql(ALL).await, expected, "all rows in files");
    assert_eq!(a.core.shared.state.read().generations.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_confirmed_row_is_there_one_time_during_flushes() {
    let cluster = Arc::new(Cluster::start().await);
    cluster.nodes[0].write("db", "n,k=0 v=0i 0").await.unwrap();
    // Row i has the time 10 * i seconds. Thus the rows are in many gen1 times.
    let (started, confirmed) = (Arc::new(AtomicU64::new(1)), Arc::new(AtomicU64::new(1)));
    let done = Arc::new(AtomicBool::new(false));

    let writer = {
        let (cluster, started) = (Arc::clone(&cluster), Arc::clone(&started));
        let (confirmed, done) = (Arc::clone(&confirmed), Arc::clone(&done));
        tokio::spawn(async move {
            for i in 1..400_u64 {
                started.store(i + 1, Ordering::SeqCst);
                let node = &cluster.nodes[i as usize % 3];
                // The second line overwrites a row that can be in a different generation.
                let lines = format!(
                    "n,k=0 v={i}i {}\nn,k=0 v={}i {}",
                    i * 10_000_000_000,
                    i / 2,
                    i / 2 * 10_000_000_000
                );
                node.write("db", &lines).await.unwrap();
                confirmed.store(i + 1, Ordering::SeqCst);
            }
            done.store(true, Ordering::SeqCst);
        })
    };
    let readers = (0..3).map(|n| {
        let (cluster, started) = (Arc::clone(&cluster), Arc::clone(&started));
        let (confirmed, done) = (Arc::clone(&confirmed), Arc::clone(&done));
        tokio::spawn(async move {
            let mut queries = 0;
            while !done.load(Ordering::SeqCst) {
                let least = confirmed.load(Ordering::SeqCst) as i64;
                let node = &cluster.nodes[n];
                let rows = number(node, "SELECT count(*) FROM n").await.unwrap();
                let most = started.load(Ordering::SeqCst) as i64;
                assert!(
                    (least..=most).contains(&rows),
                    "{least} <= {rows} <= {most}"
                );
                let keys = "SELECT count(*) - count(DISTINCT time) FROM n";
                assert_eq!(number(node, keys).await.unwrap(), 0);
                queries += 1;
            }
            queries
        })
    });
    let readers: Vec<_> = readers.collect();

    let mut flushes = 0;
    while !done.load(Ordering::SeqCst) {
        if let Ok(generation) = cluster.nodes[flushes % 3].seal().await {
            let files = cluster.follower().await.export(generation).await.unwrap();
            let leader = cluster.leader().await;
            leader.commit(generation, files).await.unwrap();
            flushes += 1;
        }
    }
    writer.await.unwrap();
    let mut queries = 0;
    for reader in readers {
        queries += reader.await.unwrap();
    }
    println!("{flushes} flushes, {queries} queries");
    assert!(flushes >= 3 && queries >= 10, "{flushes} {queries}");
    let result = cluster.sql("SELECT count(*), sum(v) FROM n").await;
    assert!(
        result.contains(&format!("| 400      | {}", 399 * 400 / 2)),
        "{result}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_of_the_leader_loses_no_confirmed_row() {
    let mut cluster = Cluster::start().await;
    cluster.nodes[0].write("db", "n,k=0 v=0i 0").await.unwrap();
    let id = cluster.leader().await.core.id;
    let old = cluster.take(id);

    let mut confirmed = 1_i64;
    let mut unknown = 0;
    let mut old = Some(old);
    let mut stopped = Instant::now();
    let mut pause = Duration::ZERO;
    for i in 1..200_i64 {
        let line = format!("n,k=0 v={i}i {}", i * 10_000_000_000);
        if i == 100 {
            // Seal just before the stop. The new leader must continue the flush.
            cluster.nodes[0].seal().await.unwrap();
            stopped = Instant::now();
            tokio::spawn(old.take().unwrap().stop());
        }
        match cluster.nodes[i as usize % 2].write("db", &line).await {
            Ok(()) => {
                confirmed += 1;
                if i >= 100 && pause.is_zero() {
                    pause = stopped.elapsed();
                }
            }
            // The row can be there or not.
            Err(_) => unknown += 1,
        }
    }
    println!("{confirmed} confirmed, {unknown} not known, {pause:?} pause");
    let count = "SELECT count(*) FROM n";
    let rows = number(&cluster.nodes[0], count).await.unwrap();
    assert!((confirmed..=confirmed + unknown).contains(&rows), "{rows}");
    assert_eq!(number(&cluster.nodes[1], count).await.unwrap(), rows);

    let files = cluster.nodes[0].export(1).await.unwrap();
    cluster.nodes[1].commit(1, files).await.unwrap();
    // The old leader starts again from its disk, and gets what it missed.
    cluster.start_nodes(&[id]).await;
    cluster.sql("SELECT k, time, v FROM n ORDER BY time").await;
    assert_eq!(number(&cluster.nodes[2], count).await.unwrap(), rows);
    cluster.assert_same_buffers().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leader_without_a_majority_answers_no_query_and_confirms_no_write() {
    let cluster = Cluster::start().await;
    cluster.nodes[0].write("db", "n,k=0 v=0i 0").await.unwrap();
    let old = cluster.leader().await;
    let other = cluster.follower().await;
    let count = "SELECT count(*) FROM n";
    assert_eq!(number(old, count).await.unwrap(), 1);

    cluster.network.isolate(old.core.id, Some(Fault::Cut));
    assert!(old.is_leader(), "it does not know yet that it is alone");
    // A read directly after the cut, thus inside a possible lease.
    let error = number(old, count).await.unwrap_err();
    assert!(
        format!("{error:?}").contains("cannot read the newest rows"),
        "{error:?}"
    );
    assert!(old.write("db", "n,k=0 v=5i 0").await.is_err());

    // The other two nodes continue.
    let start = Instant::now();
    while other.write("db", "n,k=0 v=1i 1000000000").await.is_err() {
        assert!(start.elapsed() < Duration::from_secs(20));
    }
    assert_eq!(number(other, count).await.unwrap(), 2);
    assert!(number(old, count).await.is_err());

    cluster.network.isolate(old.core.id, None);
    let start = Instant::now();
    while number(old, count).await.is_err() {
        assert!(start.elapsed() < Duration::from_secs(20));
    }
    // The write that the old leader did not confirm is not there, on any node.
    let rows = cluster.sql("SELECT time, v FROM n ORDER BY time").await;
    assert!(rows.contains("| 1970-01-01T00:00:00 | 0 |"), "{rows}");
    cluster.assert_same_buffers().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_export_is_refused() {
    let cluster = Cluster::start().await;
    let node = &cluster.nodes[0];
    // Two rows with one key: the number of rows in the log is not the number in the file.
    node.write("db", "n,k=0 v=1i 0\nn,k=1 v=1i 0")
        .await
        .unwrap();
    node.write("db", "n,k=0 v=2i 0\nm,k=0 v=1i 0")
        .await
        .unwrap();
    let generation = node.seal().await.unwrap();
    let files = node.export(generation).await.unwrap();
    assert_eq!(files.len(), 2);

    let mut missing_table = files.clone();
    missing_table.pop();
    assert!(node.commit(generation, missing_table).await.is_err());
    let mut lost_row = files.clone();
    lost_row[0].content.rows -= 1;
    assert!(node.commit(generation, lost_row).await.is_err());
    let mut changed_row = files.clone();
    changed_row[0].content.digest[1] ^= 1;
    assert!(node.commit(generation, changed_row).await.is_err());

    // The state machine refuses the same flush the second time, and a flush of an open one.
    node.commit(generation, files.clone()).await.unwrap();
    for generation in [generation, generation + 1] {
        let files = files.clone();
        let entry = LogEntry::flushed(generation, files);
        let result = node.core.propose(entry).await;
        assert!(matches!(result, Err(Error::Refused(_))), "{result:?}");
    }
    assert!(node.seal().await.is_err(), "an empty generation");
    assert_eq!(number(node, "SELECT count(*) FROM n").await.unwrap(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_gets_the_state_from_a_snapshot() {
    let mut cluster = Cluster::start().await;
    let node = &cluster.nodes[0];
    node.write("db", "cpu,host=a v=1 0\ncpu,host=b v=1 0")
        .await
        .unwrap();
    let first = node.seal().await.unwrap();
    let files = node.export(first).await.unwrap();
    node.commit(first, files).await.unwrap();
    node.write("db", "cpu,host=a v=2 0").await.unwrap();
    node.seal().await.unwrap();

    // One follower stops. The others change the rows and the schema, and remove their log.
    let id = cluster.follower().await.core.id;
    let away = cluster.take(id);
    away.stop().await.unwrap();
    cluster.nodes[0]
        .write("db", "cpu,host=b v=3,new=1i 0")
        .await
        .unwrap();
    for node in &cluster.nodes {
        node.sql("db", "SELECT 1").await.unwrap();
        node.snapshot().await.unwrap();
        // The normal purge keeps a part of the log.
        let last = node.core.shared.applied();
        node.core.raft.trigger().purge_log(last).await.unwrap();
        let wait = node.core.raft.wait(Some(Duration::from_secs(5)));
        let purged = |m: &openraft::RaftMetrics<_>| m.purged.is_some_and(|id| id.index >= last);
        wait.metrics(purged, "the purge").await.unwrap();
    }
    let expected = cluster.sql(ALL).await;
    cluster.start_nodes(&[id]).await;
    assert_eq!(cluster.sql(ALL).await, expected);
    cluster.assert_same_buffers().await;

    // All nodes stop, and start from the snapshot and the log on disk.
    cluster.nodes[0]
        .write("db", "cpu,host=c v=4 0")
        .await
        .unwrap();
    let expected = cluster.sql(ALL).await;
    let ids = cluster.stop_all().await;
    cluster.start_nodes(&ids).await;
    assert_eq!(cluster.sql(ALL).await, expected);
    cluster.assert_same_buffers().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_schema_changes_on_all_nodes_give_one_catalog() {
    let cluster = Cluster::start().await;
    // More than 100 changes: the catalog then also writes a checkpoint, which overwrites.
    let writes = (0..150).map(|i| {
        let node = &cluster.nodes[i % 3];
        async move {
            let line = format!("wide,k=0 f{}={i}i {i}", i % 60);
            node.write("db", &line).await?;
            node.write("db", &format!("t{i} v=1i 0")).await
        }
    });
    try_join_all(writes).await.unwrap();
    assert!(
        cluster
            .sql("SELECT count(*) FROM wide")
            .await
            .contains("| 150 ")
    );
    let tables = "SELECT table_name, column_name, data_type FROM information_schema.columns \
                  WHERE table_schema = 'iox' ORDER BY table_name, column_name";
    let columns = cluster.sql(tables).await;
    assert!(columns.contains("f59") && columns.contains("t149"));

    let state = cluster.nodes[0].core.shared.state.read();
    let snapshot = (state.catalog.iter()).find(|(path, _)| path.ends_with("/snapshot"));
    let (first, last) = (snapshot.unwrap().1.1, state.applied.unwrap().index);
    println!(
        "catalog sequence {}, snapshot at entry {first} of {last}",
        state.catalog_sequence
    );
    assert!(
        first > 100,
        "the checkpoint did not overwrite the first snapshot"
    );
}

/// The names of the tags and fields of a table.
async fn columns(cluster: &Cluster, table: &str) -> usize {
    let query = format!(
        "SELECT column_name FROM information_schema.columns \
         WHERE table_name = '{table}' AND column_name <> 'time'"
    );
    let answer = cluster.sql(&query).await;
    // Three lines of the frame, and the line of the title.
    answer.trim().lines().count().saturating_sub(4)
}

async fn too_many_columns(cluster: &Cluster, line: &str) {
    for node in &cluster.nodes {
        let error = node.write("db", line).await.unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains("would exceed the column limit"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_gets_no_more_columns_than_the_limit() {
    let mut cluster = Cluster::start_with(|settings| settings.limits.columns = 4).await;
    // The time is not a part of the number.
    let full = "t,k=0 a=1i,b=2i,c=3i";
    cluster.nodes[0]
        .write("db", &format!("{full} 1"))
        .await
        .unwrap();
    too_many_columns(&cluster, "t,k=0 d=4i 2").await;
    too_many_columns(&cluster, "t,k=0,l=0 a=4i 2").await;
    // A refused line changes nothing, also if a part of its columns has space.
    too_many_columns(&cluster, "new a=1i,b=1i,c=1i,d=1i,e=1i 2").await;
    cluster.nodes[1].write("db", "u a=1i 1").await.unwrap();
    too_many_columns(&cluster, "u b=1i,c=1i,d=1i,e=1i 2").await;
    assert_eq!(columns(&cluster, "t").await, 4);
    assert_eq!(columns(&cluster, "u").await, 1);
    assert_eq!(columns(&cluster, "new").await, 0);

    // With a smaller limit, the table keeps its columns and accepts new rows for them.
    let ids = cluster.stop_all().await;
    for settings in cluster.settings.values_mut() {
        settings.limits.columns = 2;
    }
    cluster.start_nodes(&ids).await;
    for (i, node) in cluster.nodes.iter().enumerate() {
        node.write("db", &format!("{full} {}", i + 2))
            .await
            .unwrap();
        node.write("db", &format!("t c=9i {}", i + 2))
            .await
            .unwrap();
    }
    too_many_columns(&cluster, "t d=4i 9").await;
    let sum = cluster.sql("SELECT count(*) n, sum(a + b) s FROM t").await;
    assert!(sum.contains("| 7 | 12 |"), "{sum}");
    assert_eq!(columns(&cluster, "t").await, 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writes_on_all_nodes_do_not_pass_the_limit_of_the_columns() {
    let cluster = Cluster::start_with(|settings| settings.limits.columns = 10).await;
    let writes = (0..30).map(|i| {
        let node = &cluster.nodes[i % 3];
        async move { node.write("db", &format!("t f{i}=1i {i}")).await.is_ok() }
    });
    let written = futures::future::join_all(writes).await;
    assert_eq!(written.iter().filter(|written| **written).count(), 10);
    assert_eq!(columns(&cluster, "t").await, 10);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_node_continues_after_an_entry_that_it_cannot_read() {
    let cluster = Cluster::start().await;
    let leader = cluster.leader().await;
    let bad = Command(vec![0xff; 40].into());
    assert!(leader.core.raft.client_write(bad).await.is_err());
    let bad = leader
        .core
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap();

    // Two nodes stop. The third one can stay up: without a majority, it does not learn that the
    // entry is committed.
    let stopped = |node: &&taktlog_node::node::Node| {
        let metrics = node.core.raft.metrics();
        metrics.borrow_watched().running_state.is_err()
    };
    let start = Instant::now();
    while cluster.nodes.iter().filter(stopped).count() < 2 {
        assert!(start.elapsed() < Duration::from_secs(10));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for node in &cluster.nodes {
        assert!(node.core.shared.applied() < bad);
    }
    let queries = cluster.nodes.iter().map(|node| node.sql("db", "SELECT 1"));
    let results = futures::future::join_all(queries).await;
    assert!(results.iter().all(Result::is_err));
}
