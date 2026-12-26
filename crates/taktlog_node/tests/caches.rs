//! The caches for the last values and the distinct values: each node has each row, also the ones
//! that a flush moved into files before the node had them.

mod common;
mod ports;

use std::time::Duration;

use common::{Cluster, Fault, eventually, here};
use influxdb3_catalog::catalog::{ApiNodeSpec, LastCacheSize};
use taktlog_node::node::Node;

const LAST: &str = "SELECT k, v, time FROM last_cache('t', 'last') ORDER BY k, time";
/// The same rows without the cache.
const LAST_ROWS: &str = "SELECT k, v, time FROM (SELECT k, v, time, row_number() OVER \
    (PARTITION BY k ORDER BY time DESC) AS n FROM t) WHERE n <= 2 ORDER BY k, time";
const DISTINCT: &str = "SELECT k FROM distinct_cache('t', 'distinct') ORDER BY k";
const DISTINCT_ROWS: &str = "SELECT DISTINCT k FROM t ORDER BY k";

fn now() -> i64 {
    chrono::Utc::now().timestamp_nanos_opt().unwrap()
}

async fn write(cluster: &Cluster, id: u64, key: usize, value: usize) {
    // The time of all rows of one round is different, and it grows.
    let line = format!("t,k=k{key} v={value}i {}", now());
    let write = || cluster.node(id).write("db", &line);
    eventually(write).await;
}

async fn create_caches(node: &Node) {
    let none = None::<&[&str]>;
    let count = LastCacheSize::new(2).unwrap();
    node.catalog
        .create_last_cache(
            "db",
            "t",
            ApiNodeSpec::All,
            Some("last"),
            none,
            none,
            count,
            Default::default(),
        )
        .await
        .unwrap();
    node.catalog
        .create_distinct_cache(
            "db",
            "t",
            ApiNodeSpec::All,
            Some("distinct"),
            &["k"],
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
}

async fn flush(cluster: &Cluster) {
    let leader = cluster.leader().await;
    let generation = leader.seal().await.unwrap();
    let files = leader.export(generation).await.unwrap();
    leader.commit(generation, files).await.unwrap();
}

/// Compares the caches of a node with the rows. There is no wait: a query on a cache sees each
/// write that was confirmed before it.
async fn check(node: &Node, keys: usize) {
    for (cache, rows) in [(LAST, LAST_ROWS), (DISTINCT, DISTINCT_ROWS)] {
        let (cached, rows) = (here(node, cache).await, here(node, rows).await);
        let (cached, rows) = (cached.unwrap(), rows.unwrap());
        assert_eq!(cached, rows, "node {}", node.core.id);
        assert!(rows.matches("| k").count() > keys, "{rows}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_node_has_each_row_in_its_caches() {
    let mut cluster = Cluster::start().await;
    for value in 0..12 {
        write(&cluster, 1, value % 4, value).await;
    }
    // These rows are in a file before the caches exist.
    flush(&cluster).await;
    write(&cluster, 2, 4, 12).await;
    create_caches(cluster.node(1)).await;
    for id in [1, 2, 3] {
        check(cluster.node(id), 5).await;
    }

    // A write through one node, and a query on a different one immediately after it.
    for value in 13..60 {
        let id = value as u64 % 3 + 1;
        write(&cluster, id, value % 7, value).await;
        check(cluster.node(id % 3 + 1), 5).await;
        if value % 20 == 0 {
            flush(&cluster).await;
        }
    }
    // The queue of a node was full.
    cluster.node(2).core.shared.feed.lose();
    for value in 60..70 {
        write(&cluster, 1, value % 7, value).await;
        check(cluster.node(2), 7).await;
    }

    // A node is isolated while the others move its rows into files and remove the log. It then
    // gets a snapshot while it runs.
    let off = cluster.follower().await.core.id;
    cluster.network.isolate(off, Some(Fault::Cut));
    let leader = cluster.leader().await.core.id;
    for value in 70..80 {
        write(&cluster, leader, value % 9, value).await;
    }
    flush(&cluster).await;
    for id in (1..=3).filter(|id| *id != off) {
        let node = cluster.node(id);
        node.snapshot().await.unwrap();
        // The normal purge keeps a part of the log.
        let last = node.core.shared.applied();
        node.core.raft.trigger().purge_log(last).await.unwrap();
        let wait = node.core.raft.wait(Some(Duration::from_secs(5)));
        let purged = |m: &openraft::RaftMetrics<_>| m.purged.is_some_and(|id| id.index >= last);
        wait.metrics(purged, "the purge").await.unwrap();
    }
    write(&cluster, leader, 9, 80).await;
    cluster.network.heal();
    eventually(|| here(cluster.node(off), "SELECT 1")).await;
    check(cluster.node(off), 10).await;

    cluster.stop_all().await;
    cluster.start_nodes(&[1, 2, 3]).await;
    for id in [1, 2, 3] {
        check(cluster.node(id), 10).await;
    }
    write(&cluster, 3, 10, 81).await;
    check(cluster.node(1), 11).await;
}
