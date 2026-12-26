//! The limits of the queries, and the way of a query from the leader to a follower.

mod common;
mod ports;

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use common::{Cluster, Fault, eventually, number};
use taktlog_node::node::Node;
use taktlog_node::queries::{Query, QueryError};
use taktlog_node::settings::{Limits, Settings};
use taktlog_query::guard::{self, Language};

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// A query that needs hours, and no memory.
const SLOW: &str = "SELECT count(*) FROM generate_series(1, 100) a, \
                    generate_series(1, 1000000000000) b WHERE a.value + b.value = 7";

fn sql(text: &str) -> Query {
    Query::sql("db", text)
}

async fn here(node: &Node, text: &str) -> Result<usize, QueryError> {
    let batches = node.queries.here(sql(text)).await?.collect().await?;
    Ok(batches.iter().map(|batch| batch.num_rows()).sum())
}

async fn cluster(change: impl Fn(&mut Settings)) -> Cluster {
    let cluster = Cluster::start_with(change).await;
    let lines = "n,k=0,c=x v=1i,w=2i 0\nn,k=1,c=x v=2i,w=2i 1";
    cluster.nodes[0].write("db", lines).await.unwrap();
    cluster
}

/// A name, and a function that makes a query of any size.
type Shape = (&'static str, Box<dyn Fn(usize) -> String>);

/// The largest query of a shape that the check permits.
fn largest(language: Language, shape: &dyn Fn(usize) -> String) -> (usize, String) {
    let limits = Limits::default().query_text;
    let permitted = |n: &usize| guard::check(language, &shape(*n), &limits).is_ok();
    let (mut low, mut high) = (1, 4096);
    while low + 1 < high {
        let middle = (low + high) / 2;
        if permitted(&middle) {
            low = middle;
        } else {
            high = middle;
        }
    }
    (low, shape(low))
}

/// An overflow of the stack ends the process of this test.
#[tokio::test(flavor = "multi_thread")]
async fn the_largest_permitted_query_does_not_overflow_the_stack() {
    let cluster = cluster(|_| {}).await;
    let select = |e: String| format!("SELECT {e} AS x FROM n");
    let nested = move |n: usize, start: &str, end: &str| {
        select(format!("{}v{}", start.repeat(n), end.repeat(n)))
    };
    let shapes: Vec<Shape> = vec![
        (
            "or",
            Box::new(|n| {
                let terms = (0..n).map(|i| format!("v = {i}")).collect::<Vec<_>>();
                format!("SELECT v FROM n WHERE {}", terms.join(" OR "))
            }),
        ),
        (
            "or of different columns",
            Box::new(|n| {
                let terms = (0..n)
                    .map(|i| format!("(v = {i} AND w > {i})"))
                    .collect::<Vec<_>>();
                format!("SELECT v FROM n WHERE {}", terms.join(" OR "))
            }),
        ),
        (
            "and",
            Box::new(|n| {
                let terms = (0..n).map(|i| format!("v <> {i}")).collect::<Vec<_>>();
                format!("SELECT v FROM n WHERE {}", terms.join(" AND "))
            }),
        ),
        (
            "plus",
            Box::new(move |n| select(vec!["v"; n + 1].join(" + "))),
        ),
        (
            "concat",
            Box::new(move |n| select(vec!["c"; n + 1].join(" || "))),
        ),
        (
            "cast",
            Box::new(move |n| select(format!("v{}", "::text::bigint".repeat(n)))),
        ),
        ("not", Box::new(move |n| nested(n, "NOT ", " = 1"))),
        ("minus", Box::new(move |n| nested(n, "- ", ""))),
        ("function", Box::new(move |n| nested(n, "abs(", ")"))),
        ("parentheses", Box::new(move |n| nested(n, "(", ")"))),
        (
            "case",
            Box::new(move |n| nested(n, "CASE WHEN w = 1 THEN 1 ELSE ", " END")),
        ),
        (
            "subquery",
            Box::new(|n| {
                (0..n).fold("SELECT v FROM n".into(), |query: String, i| {
                    format!("SELECT v + {i} AS v FROM ({query}) t{i}")
                })
            }),
        ),
        (
            "with",
            Box::new(|n| {
                let parts = (1..=n)
                    .map(|i| format!(", c{i} AS (SELECT v + 1 + 1 + 1 + 1 AS v FROM c{})", i - 1));
                let parts = parts.collect::<String>();
                format!("WITH c0 AS (SELECT v FROM n){parts} SELECT v FROM c{n}")
            }),
        ),
        (
            "with, two times",
            Box::new(|n| {
                let parts = (1..=n).map(|i| {
                    let from = format!("SELECT v FROM c{}", i - 1);
                    format!(", c{i} AS ({from} UNION ALL {from})")
                });
                let parts = parts.collect::<String>();
                format!("WITH c0 AS (SELECT v FROM n){parts} SELECT v FROM c{n}")
            }),
        ),
        (
            "union",
            Box::new(|n| vec!["SELECT v FROM n"; n].join(" UNION ALL ")),
        ),
        (
            "join",
            Box::new(|n| {
                let joins = (0..n).map(|i| format!(" JOIN n t{i} ON t{i}.time = t.time"));
                format!("SELECT count(*) FROM n t{}", joins.collect::<String>())
            }),
        ),
        (
            "columns",
            Box::new(|n| {
                let columns = (0..n)
                    .map(|i| format!("v + {i} AS c{i}"))
                    .collect::<Vec<_>>();
                format!("SELECT {} FROM n", columns.join(", "))
            }),
        ),
    ];
    let node = cluster.leader().await;
    let mut slowest = (Duration::ZERO, "");
    for (name, shape) in &shapes {
        let (n, query) = largest(Language::Sql, shape);
        let start = Instant::now();
        let result = here(node, &query).await;
        let time = start.elapsed();
        let text = format!("{result:?}");
        println!("SQL, {name}: {n}, {time:?}, {text:.90}");
        slowest = slowest.max((time, name));
        assert!(!matches!(result, Err(QueryError::Failed(_))), "{result:?}");
    }
    println!("slowest: {slowest:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_largest_permitted_influxql_query_does_not_overflow_the_stack() {
    let cluster = cluster(|_| {}).await;
    let node = cluster.leader().await;
    let influxql: Vec<Shape> = vec![
        (
            "or",
            Box::new(|n| {
                let terms = (0..n).map(|i| format!("k = '{i}'")).collect::<Vec<_>>();
                format!("SELECT v FROM n WHERE {}", terms.join(" OR "))
            }),
        ),
        (
            "plus",
            Box::new(|n| format!("SELECT {} FROM n", vec!["v"; n + 1].join(" + "))),
        ),
        (
            "parentheses",
            Box::new(|n| format!("SELECT {}v{} + 1 FROM n", "(".repeat(n), ")".repeat(n))),
        ),
        (
            "function",
            Box::new(|n| format!("SELECT {}v{} FROM n", "abs(".repeat(n), ")".repeat(n))),
        ),
        (
            "subquery",
            Box::new(|n| {
                (0..n).fold("SELECT v FROM n".into(), |query: String, _| {
                    format!("SELECT v FROM ({query})")
                })
            }),
        ),
    ];
    for (name, shape) in &influxql {
        let (n, text) = largest(Language::InfluxQl, shape);
        let query = Query::influxql("db", &text);
        let start = Instant::now();
        let result = match node.queries.here(query).await {
            Ok(rows) => rows.collect().await.map(|rows| rows.len()),
            Err(error) => Err(error),
        };
        println!(
            "InfluxQL, {name}: {n}, {:?}, {:.90}",
            start.elapsed(),
            format!("{result:?}")
        );
        assert!(!matches!(result, Err(QueryError::Failed(_))), "{result:?}");
    }

    let deep = format!("SELECT {} FROM n", vec!["v"; 100_000].join("+"));
    for node in &cluster.nodes {
        let result = node.queries.query(sql(&deep)).await;
        assert!(matches!(result, Err(QueryError::Invalid(_))), "{result:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_leader_sends_its_queries_to_the_followers() {
    let cluster = cluster(|_| {}).await;
    let leader = cluster.leader().await;
    let followers: Vec<_> = cluster.nodes.iter().filter(|n| !n.is_leader()).collect();
    let started = || {
        cluster
            .nodes
            .iter()
            .map(|n| n.queries.started())
            .collect::<Vec<_>>()
    };
    assert!(!leader.prefers_queries().await);
    assert!(followers[0].prefers_queries().await);

    // Each query sees the write before it. The transfer keeps all rows and types.
    let before = leader.queries.started();
    for i in 0..30 {
        let line = format!("n,k=0,c=x v={i}i 0");
        leader.write("db", &line).await.unwrap();
        let query = "SELECT v FROM n WHERE k = '0'";
        assert_eq!(number(leader, query).await.unwrap(), i);
    }
    assert_eq!(leader.queries.started(), before);
    let many = "SELECT value, repeat('x', 300) s FROM generate_series(1, 50000)";
    let rows = leader.queries.query(sql(many)).await.unwrap();
    let remote = rows.collect().await.unwrap();
    let rows = leader.queries.here(sql(many)).await.unwrap();
    let local = rows.collect().await.unwrap();
    assert!(
        remote.len() > local.len(),
        "the result did not travel in parts"
    );
    let schema = local[0].schema();
    let one = |batches| arrow::compute::concat_batches(&schema, batches).unwrap();
    assert_eq!(one(&remote), one(&local));
    // Rows without a column.
    let rows = leader.queries.query(sql("SELECT FROM n")).await.unwrap();
    let rows = rows.collect().await.unwrap();
    assert_eq!(rows.iter().map(|r| r.num_rows()).sum::<usize>(), 2);
    let empty = leader.queries.query(sql("SELECT v FROM n WHERE v < 0"));
    let empty = empty.await.unwrap();
    assert_eq!(empty.schema.fields().len(), 1);
    assert!(empty.collect().await.unwrap().is_empty());

    // Queries at the same time go to both.
    let before = started();
    let slow: Vec<_> = (0..4).map(|_| leader.queries.query(sql(SLOW))).collect();
    let slow = futures::future::try_join_all(slow).await.unwrap();
    // The leader knows the load only from its last probe, thus the parts are not always equal.
    let running: Vec<_> = followers.iter().map(|n| n.queries.running()).collect();
    assert!(running.iter().all(|n| *n > 0), "{running:?}");
    assert_eq!(running.iter().sum::<usize>(), 4);
    // The client leaves.
    drop(slow);
    eventually(|| async {
        let running: usize = followers.iter().map(|n| n.queries.running()).sum();
        anyhow::ensure!(running == 0, "{running}");
        Ok(())
    })
    .await;
    assert_eq!(
        started().iter().sum::<u64>(),
        before.iter().sum::<u64>() + 4
    );

    // A wrong query, and the error of the follower.
    for text in ["SELECT x FROM n", "SELEC"] {
        let error = leader.queries.query(sql(text)).await.unwrap_err();
        assert!(matches!(error, QueryError::Invalid(_)), "{error:?}");
    }
    let other = Query::sql("other", "SELECT 1");
    let error = leader.queries.query(other).await.unwrap_err();
    assert!(matches!(error, QueryError::NotFound(_)), "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_leader_answers_only_when_no_follower_can() {
    let cluster = cluster(|settings| settings.limits.queries = 1).await;
    let leader = cluster.leader().await;
    let id = leader.core.id;
    let [a, b] = [1, 2, 3]
        .map(|n| n)
        .into_iter()
        .filter(|n| *n != id)
        .collect::<Vec<_>>()[..]
    else {
        panic!()
    };
    let query = "SELECT count(*) FROM n";

    // One follower hangs: the other one gets the queries.
    cluster.network.isolate(a, Some(Fault::Hold));
    let before = leader.queries.started();
    // A node permits one query, and its place is free only a moment after the client has the result.
    for _ in 0..5 {
        assert_eq!(eventually(|| number(leader, query)).await, 2);
    }
    assert_eq!(leader.queries.started(), before);
    assert!(cluster.node(b).queries.started() >= 5);

    // The one follower is busy: the leader does not take the query.
    let slow = eventually(|| async { Ok(leader.queries.query(sql(SLOW)).await?) }).await;
    let error = leader.queries.query(sql(query)).await.unwrap_err();
    assert!(matches!(error, QueryError::Busy(_)), "{error:?}");
    assert_eq!(leader.queries.started(), before);

    // The connection closes during the query: an error, and no second attempt.
    cluster.network.heal();
    eventually(|| async {
        let ready = cluster.node(a).prefers_queries().await;
        anyhow::ensure!(ready, "not ready");
        Ok(())
    })
    .await;
    let started = cluster.node(a).queries.started();
    cluster.network.set(id, b, Some(Fault::Cut));
    let error = slow.collect().await.unwrap_err();
    assert!(matches!(error, QueryError::Failed(_)), "{error:?}");
    assert_eq!(cluster.node(a).queries.started(), started);
    assert_eq!(leader.queries.started(), before);
    cluster.network.heal();

    // The followers do not reach the leader, but they get its entries. They are not ready.
    cluster.network.set(a, id, Some(Fault::Cut));
    cluster.network.set(b, id, Some(Fault::Cut));
    leader.write("db", "n,k=2,c=x v=1i 0").await.unwrap();
    let count = eventually(|| number(leader, query)).await;
    assert_eq!(count, 3);
    assert!(leader.queries.started() > before);
    assert!(leader.is_leader());
}

#[tokio::test(flavor = "multi_thread")]
async fn each_limit_ends_the_query_and_frees_the_node() {
    let cluster = cluster(|settings| {
        settings.limits.query_time = Duration::from_secs(1);
        settings.limits.query_bytes = 64 << 20;
        settings.limits.result_bytes = 10 << 20;
        settings.limits.query_files = 2;
        settings.limits.queries = 8;
    })
    .await;
    let node = cluster.follower().await;
    let sort = "SELECT value, repeat('x', 100) s FROM generate_series(1, 5000000) \
                ORDER BY s, value DESC";
    let result = "SELECT value, repeat('x', 100) s FROM generate_series(1, 5000000)";
    // This one keeps all threads for a long time.
    let greedy = "SELECT count(*) FROM generate_series(1, 30000) a, \
                  generate_series(1, 1000000000) b WHERE a.value + b.value = 7";
    for (name, query) in [
        ("time", SLOW),
        ("memory", sort),
        ("result", result),
        ("greedy", greedy),
    ] {
        let start = Instant::now();
        let error = here(node, query).await.unwrap_err();
        println!("{name}: {:?}, {error}", start.elapsed());
        assert!(matches!(error, QueryError::Limit(_)), "{name}: {error:?}");
        assert!(start.elapsed() < Duration::from_secs(4), "{name}");
        // An operator that never waits gives its thread back only after many steps.
        while node.queries.running() > 0 {
            assert!(start.elapsed() < Duration::from_secs(60), "{name}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        println!("{name}: free after {:?}", start.elapsed());
    }

    let slow: Vec<_> = (0..8).map(|_| node.queries.here(sql(SLOW))).collect();
    let slow = futures::future::try_join_all(slow).await.unwrap();
    let error = here(node, "SELECT 1").await.unwrap_err();
    assert!(matches!(error, QueryError::Busy(_)), "{error:?}");
    drop(slow);
    eventually(|| async { Ok(here(node, "SELECT 1").await?) }).await;

    for i in 0..3 {
        let line = format!("n,k={i},c=x v=5i 9");
        node.write("db", &line).await.unwrap();
        let generation = node.seal().await.unwrap();
        let files = node.export(generation).await.unwrap();
        node.commit(generation, files).await.unwrap();
    }
    let error = here(node, "SELECT * FROM n").await.unwrap_err();
    assert!(matches!(error, QueryError::Limit(_)), "{error:?}");
    // The export has no such limit, and the files are not damaged.
    // A busy machine can need more than the time limit of this test.
    let one = eventually(|| async { Ok(here(node, "SELECT 1").await?) }).await;
    assert_eq!(one, 1);
}

/// The rows of the buffer count for the query that reads them.
#[tokio::test(flavor = "multi_thread")]
async fn the_rows_of_the_buffer_count_for_the_query() {
    let cluster = cluster(|settings| settings.limits.query_bytes = 8 << 20).await;
    let node = cluster.follower().await;
    for i in 0..4 {
        let lines: String = (0..200)
            .map(|k| format!("big,k={k} s=\"{}\" {i}\n", "x".repeat(20_000)))
            .collect();
        node.write("db", &lines).await.unwrap();
    }
    let error = here(node, "SELECT count(s) FROM big").await.unwrap_err();
    assert!(matches!(error, QueryError::Limit(_)), "{error:?}");
    assert_eq!(here(node, "SELECT v FROM n").await.unwrap(), 2);
}

/// A function with a result that is too large gives an error on each way to run a query.
#[tokio::test(flavor = "multi_thread")]
async fn a_function_cannot_make_a_large_result() {
    let cluster = cluster(|_| ()).await;
    let leader = cluster.leader().await;
    for text in [
        "SELECT repeat(k, 1000000000 + v::bigint) FROM n",
        "SELECT repeat('x', 100000) FROM n",
        "SELECT count(range(1, 9000000000000000000 - v::bigint)) FROM n",
    ] {
        for remote in [false, true] {
            let result = match remote {
                true => leader.queries.query(sql(text)).await,
                false => leader.queries.here(sql(text)).await,
            };
            let error = match result {
                Ok(rows) => rows.collect().await.unwrap_err(),
                Err(error) => error,
            };
            assert!(matches!(error, QueryError::Limit(_)), "{text}: {error:?}");
        }
    }
    let long = format!("SELECT v FROM n WHERE k = '{}'", "x".repeat(20_000));
    let error = here(leader, &long).await.unwrap_err();
    assert!(matches!(error, QueryError::Invalid(_)), "{error:?}");
    let usual = "SELECT count(DISTINCT repeat(k, 1000) || lpad(k, 9, '-')) FROM n";
    assert_eq!(number(leader, usual).await.unwrap(), 2);
}

/// The optimizer removed one of two nested SELECTs with the same expressions. The result was wrong,
/// and there was no error. The fix is in the DataFusion source in `Cargo.toml`.
#[tokio::test(flavor = "multi_thread")]
async fn nested_selects_with_the_same_expressions_all_count() {
    let cluster = cluster(|_| ()).await;
    let node = cluster.follower().await;
    node.write("db", "t v=1i,w=10i 1\nt v=3i,w=30i 2")
        .await
        .unwrap();
    for (query, expected) in [
        (
            "SELECT x + x AS x FROM (SELECT x + x AS x FROM \
             (SELECT value AS x FROM generate_series(1, 1)))",
            vec![4],
        ),
        (
            "SELECT v * 2 AS v FROM (SELECT v * 2 AS v FROM (SELECT v * 2 AS v FROM t)) \
             ORDER BY v",
            vec![8, 24],
        ),
        (
            "SELECT v + 1 AS v FROM (SELECT v + 1 AS v FROM (SELECT v + 1 AS v FROM \
             (SELECT w AS v FROM t))) ORDER BY v",
            vec![13, 33],
        ),
        // Two exchanges give the first order again.
        (
            "SELECT v FROM (SELECT w AS v, v AS w FROM (SELECT w AS v, v AS w FROM \
             (SELECT v AS v, w AS w FROM t))) ORDER BY v",
            vec![1, 3],
        ),
        (
            "SELECT s * 2 AS s FROM (SELECT s * 2 AS s FROM (SELECT sum(v) AS s FROM t))",
            vec![16],
        ),
    ] {
        let rows = node.queries.here(sql(query)).await.unwrap();
        let rows = rows.collect().await.unwrap();
        let values: Vec<i64> = (rows.iter())
            .flat_map(|rows| {
                let column = rows.column(0).as_primitive::<Int64Type>();
                column.values().to_vec()
            })
            .collect();
        assert_eq!(values, expected, "{query}");
    }
}

/// The cost of the limits, and how far one step of an operator goes above the memory limit.
///
/// `cargo test --profile measure -p taktlog_node --test queries -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn the_cost_of_the_limits() {
    let cluster = cluster(|settings| {
        settings.limits.memory_refuse = 900 << 20;
        settings.limits.memory_cancel = 1 << 30;
    })
    .await;
    let leader = cluster.leader().await;
    let start = Instant::now();
    for _ in 0..1000 {
        taktlog_node::memory::used().unwrap();
    }
    println!("read the memory: {:?}", start.elapsed() / 1000);

    for (name, remote) in [("on the leader", false), ("on a follower", true)] {
        let mut times = Vec::new();
        for _ in 0..500 {
            let query = sql("SELECT v FROM n WHERE k = '1'");
            let start = Instant::now();
            let rows = if remote {
                leader.queries.query(query).await
            } else {
                leader.queries.here(query).await
            };
            rows.unwrap().collect().await.unwrap();
            times.push(start.elapsed());
        }
        times.sort();
        println!(
            "a small query {name}: median {:?}, 99% {:?}",
            times[250], times[495]
        );
    }

    let deep = (0..498)
        .map(|i| format!("abs({i} + v)"))
        .collect::<Vec<_>>();
    let deep = format!("SELECT {} FROM n", deep.join(" + "));
    let start = Instant::now();
    here(leader, &deep).await.unwrap();
    println!("the largest sum: {:?}", start.elapsed());
    let text = format!("SELECT {}v{} FROM n", "abs(".repeat(498), ")".repeat(498));
    let function = Query::influxql("db", text);
    let start = Instant::now();
    let rows = leader.queries.here(function).await.unwrap();
    rows.collect().await.unwrap();
    println!("the deepest InfluxQL function: {:?}", start.elapsed());

    for length in [1000, 5000, 20_000] {
        let query = format!(
            "SELECT max(length(repeat('x', {length} + value % 10))) \
             FROM generate_series(1, 20000000)"
        );
        let queries: Vec<_> = (0..2).map(|_| leader.queries.here(sql(&query))).collect();
        let work = futures::future::join_all(queries.into_iter().map(|query| async {
            match query.await {
                Ok(rows) => rows.collect().await.map(|_| ()),
                Err(error) => Err(error),
            }
        }));
        let peak = AtomicU64::new(0);
        let watch = async {
            loop {
                peak.fetch_max(leader.queries.memory().unwrap(), Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let start = Instant::now();
        let results = tokio::select! {
            results = work => results,
            () = watch => unreachable!(),
        };
        let failed = results.iter().filter(|result| result.is_err()).count();
        println!(
            "texts of {length}: {failed} of 2 cancelled, {:?}, peak {} MiB, the limit is 1024",
            start.elapsed(),
            peak.load(Ordering::SeqCst) >> 20
        );
    }
}
