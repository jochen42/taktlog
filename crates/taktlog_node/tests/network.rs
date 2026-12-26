//! Writes, queries, and flushes while the network has random faults.

mod common;
mod ports;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use common::{Cluster, Fault, number};
use taktlog_node::net::Request;

const KEYS: usize = 3;
const TIME: Duration = Duration::from_secs(25);

/// One writer for each key writes 1, 2, 3, and so on. A value is there after its confirmation,
/// and before its start it is not. Thus each query has a lowest and a highest correct result.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn no_fault_of_the_network_gives_a_wrong_result() {
    let cluster = Arc::new(Cluster::start().await);
    for key in 0..KEYS {
        let line = format!("n,k={key} v=0i 0");
        cluster.nodes[0].write("db", &line).await.unwrap();
    }
    let started: Arc<[AtomicI64; KEYS]> = Arc::default();
    let confirmed: Arc<[AtomicI64; KEYS]> = Arc::default();
    let done = Arc::new(AtomicBool::new(false));
    let (queries, refused, unknown) = (
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
        Arc::new(AtomicU64::new(0)),
    );
    let mut tasks = Vec::new();

    for key in 0..KEYS {
        let (cluster, done) = (Arc::clone(&cluster), Arc::clone(&done));
        let (started, confirmed) = (Arc::clone(&started), Arc::clone(&confirmed));
        let unknown = Arc::clone(&unknown);
        tasks.push(tokio::spawn(async move {
            let mut value = 0;
            while !done.load(Ordering::SeqCst) {
                value += 1;
                started[key].store(value, Ordering::SeqCst);
                let line = format!("n,k={key} v={value}i 0");
                // The client repeats a write with the same ID on the next node.
                let id = (key as u128) << 64 | value as u128;
                for node in (key + value as usize).. {
                    match cluster.nodes[node % 3].write_as(id, "db", &line).await {
                        Ok(()) => break,
                        Err(_) => unknown.fetch_add(1, Ordering::SeqCst),
                    };
                }
                confirmed[key].store(value, Ordering::SeqCst);
            }
        }));
    }
    for reader in 0..6 {
        let (cluster, done) = (Arc::clone(&cluster), Arc::clone(&done));
        let (started, confirmed) = (Arc::clone(&started), Arc::clone(&confirmed));
        let (queries, refused) = (Arc::clone(&queries), Arc::clone(&refused));
        tasks.push(tokio::spawn(async move {
            let key = reader % KEYS;
            let node = &cluster.nodes[reader % 3];
            let query = format!("SELECT v FROM n WHERE k = '{key}'");
            while !done.load(Ordering::SeqCst) {
                let least = confirmed[key].load(Ordering::SeqCst);
                match number(node, &query).await {
                    Ok(value) => {
                        let most = started[key].load(Ordering::SeqCst);
                        assert!(
                            (least..=most).contains(&value),
                            "{least} <= {value} <= {most}"
                        );
                        queries.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(_) => {
                        refused.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
        }));
    }
    let flushes = Arc::new(AtomicU64::new(0));
    tasks.push({
        let (cluster, done) = (Arc::clone(&cluster), Arc::clone(&done));
        let flushes = Arc::clone(&flushes);
        tokio::spawn(async move {
            while !done.load(Ordering::SeqCst) {
                for node in &cluster.nodes {
                    let oldest = {
                        let state = node.core.shared.state.read();
                        let (number, generation) = state.generations.first_key_value().unwrap();
                        generation.sealed_at.map(|_| *number)
                    };
                    let flush = async {
                        let generation = match oldest {
                            Some(oldest) => oldest,
                            None => node.seal().await?,
                        };
                        let files = node.export(generation).await?;
                        node.commit(generation, files).await
                    };
                    if flush.await.is_ok() {
                        flushes.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
        })
    });

    // The faults: one node, or one direction of one link.
    let mut random = 0x1234_5678_9abc_def1_u64;
    println!("seed {random:x}");
    let mut next = |below: u64| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        random % below
    };
    let start = Instant::now();
    let (mut faults, mut isolations) = (0, 0);
    while start.elapsed() < TIME {
        let leader = cluster.nodes.iter().find(|node| node.is_leader());
        let leader = leader.map(|node| node.core.id);
        // Each third fault isolates the leader for longer than an election. Random faults alone
        // can miss this in all rounds, and then the leader never changes.
        let isolated = leader.filter(|_| faults % 3 == 0);
        let node = isolated.unwrap_or_else(|| 1 + next(3));
        let fault = match next(if isolated.is_some() { 2 } else { 3 }) {
            0 => Fault::Cut,
            1 => Fault::Hold,
            _ => Fault::Delay(Duration::from_millis(10 + next(100))),
        };
        if isolated.is_some() {
            cluster.network.heal();
            isolations += 1;
        }
        if isolated.is_some() || next(2) == 0 {
            cluster.network.isolate(node, Some(fault));
        } else {
            let other = 1 + (node + next(2)) % 3;
            cluster.network.set(node, other, Some(fault));
        }
        faults += 1;
        // Some faults are longer than the patience of a node.
        let time = match next(5) {
            0 => 4500,
            _ if isolated.is_some() => 1500 + next(500),
            _ => 100 + next(1500),
        };
        tokio::time::sleep(Duration::from_millis(time)).await;
        if next(4) > 0 {
            cluster.network.heal();
            tokio::time::sleep(Duration::from_millis(next(600))).await;
        }
    }
    cluster.network.heal();
    done.store(true, Ordering::SeqCst);
    for task in tasks {
        task.await.unwrap();
    }

    for (key, last) in confirmed.iter().enumerate() {
        let last = last.load(Ordering::SeqCst);
        let rows = cluster
            .sql(&format!("SELECT v FROM n WHERE k = '{key}'"))
            .await;
        assert!(
            rows.contains(&format!("| {last} ")),
            "key {key}, {last}\n{rows}"
        );
    }
    cluster.assert_same_buffers().await;
    let writes: i64 = confirmed.iter().map(|c| c.load(Ordering::SeqCst)).sum();
    let count = |counter: &AtomicU64| counter.load(Ordering::SeqCst);
    let term = {
        use openraft::async_runtime::WatchReceiver;
        let metrics = cluster.nodes[0].core.raft.metrics();
        metrics.borrow_watched().current_term
    };
    println!("term {term}, {isolations} isolations of the leader");
    // The faults must have an effect, otherwise the test proves nothing.
    assert!(term > 3, "the leader did not change");
    println!(
        "{faults} faults, {writes} writes and {} repetitions, {} queries and {} refused, {} flushes",
        count(&unknown),
        count(&queries),
        count(&refused),
        count(&flushes)
    );
    assert!(writes > 100 && count(&queries) > 100 && count(&flushes) > 3);
}

/// The transfer of the entry needs much more time than a heartbeat.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_entry_arrives_over_a_slow_network() {
    let cluster = Cluster::start().await;
    let leader = cluster.leader().await;
    let id = leader.core.id;
    for other in (1..=3).filter(|other| *other != id) {
        // The proxy sends parts of at most 64 KiB, thus 4 MB need at least 0.6 seconds.
        let delay = Fault::Delay(Duration::from_millis(10));
        cluster.network.set(id, other, Some(delay));
    }
    let mut lines = String::new();
    for k in 0..70 {
        lines += &format!("large,k={k} s=\"{}\" 0\n", "x".repeat(60_000));
    }
    let start = Instant::now();
    leader.write("db", &lines).await.unwrap();
    println!("4 MB in {:?}", start.elapsed());
    assert!(start.elapsed() > Duration::from_millis(500));
    assert!(leader.is_leader());
    let rows = number(leader, "SELECT count(*) FROM large").await.unwrap();
    assert_eq!(rows, 70);
}

/// Each write of a follower needs a connection to the leader. The nodes kept only a few of them.
/// With many clients, they opened and closed thousands of connections in a second, until the
/// system had no free port.
#[tokio::test(flavor = "multi_thread")]
async fn many_requests_at_the_same_time_use_the_connections_again() {
    const REQUESTS: u64 = 200;
    let cluster = Cluster::start().await;
    let (net, address) = (&cluster.node(1).core.net, &cluster.addresses[&2]);
    let before = cluster.network.opened();
    for _ in 0..10 {
        let calls = (0..REQUESTS).map(|_| net.call(2, address, &Request::Probe));
        futures::future::try_join_all(calls).await.unwrap();
    }
    let opened = cluster.network.opened() - before;
    // The nodes open some for their other work.
    assert!(opened < REQUESTS + 100, "{opened} connections");
}
