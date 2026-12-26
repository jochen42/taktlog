//! Queries above the limits, on the followers and on the leader, while writes continue.
//!
//! The nodes run on this computer, or on other machines (see `provider/mod.rs`).

mod common;
mod machines;
mod ports;
mod processes;
mod provider;

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use processes::{Call, Status, call, leader};

const TIME: Duration = Duration::from_secs(25);
/// The load continues until it reaches the limits, but not longer than this.
const LONGEST: Duration = Duration::from_secs(150);
const MIB: u64 = 1 << 20;
/// The default values of a node.
const DEFAULT: &str = "1024,6144,7168";

fn queries() -> Vec<String> {
    vec![
        // Operators that reserve their memory.
        "SELECT value, repeat('x', 200) s FROM generate_series(1, 100000000) ORDER BY s, value DESC"
            .into(),
        "SELECT value, count(*) c FROM generate_series(1, 100000000) GROUP BY value ORDER BY c LIMIT 1"
            .into(),
        "SELECT count(DISTINCT s) FROM big".into(),
        "SELECT * FROM big ORDER BY s".into(),
        // Memory that no operator reserves.
        "SELECT max(length(repeat('x', 5000 + value % 10))) FROM generate_series(1, 100000000)".into(),
        "SELECT length(string_agg(repeat('x', 1000 + value % 10), ',')) FROM generate_series(1, 100000000)"
            .into(),
        // One step makes gigabytes.
        "SELECT max(length(repeat('x', 1000000 + value % 10))) FROM generate_series(1, 100000000)"
            .into(),
        "SELECT count(array_repeat(s, 10000)) FROM big".into(),
        // Below the limit of one step, but many results at the same time.
        format!(
            "SELECT {} FROM generate_series(1, 100000000)",
            (0..50)
                .map(|i| format!("repeat('x', 5000 + value % 10) x{i}"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        // Only time.
        "SELECT count(*) FROM generate_series(1, 10000) a, generate_series(1, 1000000000) b \
         WHERE a.value + b.value = 7"
            .into(),
        // Only depth.
        format!("SELECT {} FROM big", vec!["k"; 20_000].join(" || ")),
        format!("SELECT {}1{}", "(".repeat(20_000), ")".repeat(20_000)),
    ]
}

/// The kind of an error.
fn kind(error: &str) -> String {
    let known = [
        "for one batch of rows",
        "for the result of a function",
        "too little memory",
        "needs more than",
        "the result has",
        "Resources exhausted",
        "nested expressions",
        "the memory is full",
        "too many queries",
        "not ready",
    ];
    let found = known.iter().find(|kind| error.contains(**kind));
    found.map_or_else(|| error.into(), ToString::to_string)
}

/// A limit that the load did not reach.
fn missing(
    results: &BTreeMap<String, usize>,
    on_leader: bool,
    limits: &str,
) -> Option<&'static str> {
    // On the leader, the functions often get an error before a query must be cancelled.
    let cancelled = results.contains_key("too little memory")
        || (on_leader && results.contains_key("for the result of a function"));
    let exhausted = results.contains_key("Resources exhausted");
    // With the default values, 24 clients do not reach the limit of the process. Neither does
    // each run reach the memory of one query with them: 0 to 3 times in 10 seconds.
    let default = limits == DEFAULT;
    if !default && !cancelled {
        Some("too little memory")
    } else if !default && !exhausted {
        Some("Resources exhausted")
    } else if !results.contains_key("nested expressions") {
        Some("nested expressions")
    } else {
        None
    }
}

/// The limits of the memory are in MiB: for one query, to refuse a query, and to cancel one.
fn overload(on_leader: bool, limits: &str) {
    let provider = provider::direct(limits);
    let addresses = provider.addresses();
    let leader = leader(&addresses);
    for i in 0..20 {
        let lines: String = (0..500)
            .map(|k| format!("big,k={k} s=\"{}\" {i}\n", format!("{i}-{k}-").repeat(150)))
            .collect();
        let written: Result<(), String> = call(addresses[leader], &Call::Write(lines)).unwrap();
        written.unwrap();
    }
    let status = |node: usize| call::<Status>(addresses[node], &Call::Status).unwrap();
    let term = status(leader).term;
    let done = AtomicBool::new(false);
    let confirmed: [AtomicI64; 3] = Default::default();
    let writes = Mutex::new(Vec::new());
    let results: Mutex<BTreeMap<String, usize>> = Mutex::default();
    let peak = AtomicU64::new(0);
    let queries = queries();

    thread::scope(|scope| {
        for (node, confirmed) in confirmed.iter().enumerate() {
            let (addresses, done, writes) = (&addresses, &done, &writes);
            scope.spawn(move || {
                for value in 1.. {
                    if done.load(Ordering::SeqCst) {
                        return;
                    }
                    let start = Instant::now();
                    let write = Call::Write(format!("w,k={node} v={value}i {value}"));
                    let result: Result<(), String> = call(addresses[node], &write).unwrap();
                    result.expect("a write failed");
                    writes.lock().unwrap().push(start.elapsed());
                    confirmed.store(value, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(2));
                }
            });
        }
        for client in 0..24 {
            let (addresses, done, results, queries) = (&addresses, &done, &results, &queries);
            scope.spawn(move || {
                for i in client.. {
                    if done.load(Ordering::SeqCst) {
                        return;
                    }
                    let query = queries[i % queries.len()].clone();
                    let call_ = if on_leader {
                        Call::Here(query)
                    } else {
                        Call::Sql(query)
                    };
                    let result = call::<Result<String, String>>(addresses[leader], &call_);
                    let kind = match result.expect("the node does not answer") {
                        Ok(_) => "ok".into(),
                        Err(error) => kind(&error),
                    };
                    // As a client that waits after "too much work".
                    if ["the memory is full", "too many queries"].contains(&kind.as_str()) {
                        thread::sleep(Duration::from_millis(50));
                    }
                    *results.lock().unwrap().entry(kind).or_default() += 1;
                }
            });
        }
        scope.spawn(|| {
            while !done.load(Ordering::SeqCst) {
                for node in 0..3 {
                    let memory = status(node).memory.expect("the node uses jemalloc");
                    peak.fetch_max(memory, Ordering::SeqCst);
                }
                thread::sleep(Duration::from_millis(10));
            }
        });
        let start = Instant::now();
        thread::sleep(TIME);
        while missing(&results.lock().unwrap(), on_leader, limits).is_some()
            && start.elapsed() < LONGEST
        {
            thread::sleep(Duration::from_millis(100));
        }
        done.store(true, Ordering::SeqCst);
    });

    let mut writes = writes.into_inner().unwrap();
    writes.sort();
    let results = results.into_inner().unwrap();
    println!(
        "queries on the {}: {} writes, median {:?}, 99% {:?}, longest {:?}, peak {} MiB",
        if on_leader { "leader" } else { "followers" },
        writes.len(),
        writes[writes.len() / 2],
        writes[writes.len() * 99 / 100],
        writes[writes.len() - 1],
        peak.load(Ordering::SeqCst) / MIB,
    );
    println!("{results:#?}");
    let started = [0, 1, 2].map(|node| status(node).started);
    println!("the leader is node {leader}, started: {started:?}");

    let longest = writes[writes.len() - 1];
    assert!(
        longest < Duration::from_secs(2),
        "a write waited for {longest:?}"
    );
    // No election, no end of a process, and all confirmed rows on each node.
    assert_eq!(status(leader).term, term, "an election started");
    let start = Instant::now();
    while (0..3).any(|node| status(node).running > 0) {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "a query does not end"
        );
        thread::sleep(Duration::from_millis(20));
    }
    for address in &addresses {
        for (key, confirmed) in confirmed.iter().enumerate() {
            let query = Call::Here(format!("SELECT count(*) FROM w WHERE k = '{key}'"));
            let count = call::<Result<String, String>>(*address, &query);
            let count = count.unwrap().unwrap();
            let least = confirmed.load(Ordering::SeqCst);
            assert!(count.contains(&format!("| {least} ")), "{least}: {count}");
        }
    }
    // The load must reach the limits, otherwise the test proves nothing.
    assert_eq!(missing(&results, on_leader, limits), None);
}

#[test]
fn a_query_load_on_the_followers_does_not_stop_the_cluster() {
    overload(false, "256,500,650");
}

#[test]
fn a_query_load_on_the_leader_does_not_stop_the_cluster() {
    overload(true, "256,170,180");
}

/// The default limits. The nodes need up to 20 GiB together.
#[test]
#[ignore = "a measurement, and it needs a computer with 32 GiB"]
fn a_query_load_with_the_default_limits() {
    overload(false, DEFAULT);
}
