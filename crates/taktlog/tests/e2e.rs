//! The sequences of an operator, with three processes of the real binary.

mod cluster;

use std::process::Command;
use std::time::{Duration, Instant};

use arrow_flight::sql::client::FlightSqlServiceClient;
use cluster::{Cluster, DB, SECRET, run, taktlog, text, until};
use futures::TryStreamExt;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tokio::time::sleep;
use tonic::transport::Channel;

#[tokio::test]
async fn the_rows_are_complete_after_a_clean_stop_and_after_a_crash() {
    let mut cluster = Cluster::start(&["--flush-age", "300ms"]).await;
    let mut rows = 0;
    for signal in ["-TERM", "-KILL", "-TERM"] {
        for _ in 0..60 {
            until(async || cluster.row(rows as usize % 3, rows).await).await;
            rows += 1;
            sleep(Duration::from_millis(10)).await;
        }
        cluster.check(rows).await;
        for node in 0..3 {
            cluster.end(node, signal);
        }
        for node in 0..3 {
            cluster.start_node(node);
        }
        cluster.check(rows).await;
    }
    let files = cluster.cluster(0).await.unwrap()["files"].as_u64();
    assert!(files.unwrap() > 0, "the leader flushed no rows");
}

/// The way to other machines, with three agents on this computer.
#[tokio::test]
async fn the_agents_of_other_machines_run_the_binary() {
    let mut cluster = Cluster::with_agents(&["--flush-age", "300ms"]);
    cluster.start_all().await;
    for row in 0..30 {
        until(async || cluster.row(row as usize % 3, row).await).await;
        sleep(Duration::from_millis(30)).await;
    }
    for signal in ["-TERM", "-KILL"] {
        for node in 0..3 {
            cluster.end(node, signal);
        }
        cluster.start_all().await;
        cluster.check(30).await;
    }
    assert!(cluster.log_size(0) > 0);
    let objects = cluster.objects().await;
    assert!(objects.iter().any(|(name, _)| name.ends_with(".parquet")));
    for node in 0..3 {
        assert!(!cluster.log(node).is_empty());
    }
}

/// An upgrade stops one node after the other. The clients must see no lost row, and only a short
/// time without a leader.
///
/// `TAKTLOG_OLD_PROGRAM` is the path of an older build. Then the cluster starts with it, and the
/// first round is a real upgrade. Do this before each release.
#[tokio::test]
async fn writes_continue_while_each_node_stops_and_starts() {
    let mut cluster = Cluster::new(&["--flush-age", "500ms"]);
    let new = cluster.program.clone();
    if let Ok(old) = std::env::var("TAKTLOG_OLD_PROGRAM") {
        cluster.program = old.into();
    }
    for node in 0..3 {
        cluster.start_node(node);
    }
    for node in 0..3 {
        cluster.ready(node).await;
    }
    cluster.program = new;
    let mut rows = 0;
    let mut longest = Duration::ZERO;
    // The leader is the last one, as in a careful upgrade. Then the leader at once.
    for round in 0..2 {
        let leader = cluster.leader().await;
        let mut order = vec![(leader + 1) % 3, (leader + 2) % 3, leader];
        if round == 1 {
            order.reverse();
        }
        for node in order {
            cluster.end(node, "-TERM");
            let start = Instant::now();
            while start.elapsed() < Duration::from_millis(1200) {
                let begin = Instant::now();
                let mut to = rows as usize;
                until(async || {
                    to += 1;
                    let to = Some(to % 3).filter(|to| *to != node).ok_or("away")?;
                    cluster.row(to, rows).await
                })
                .await;
                longest = longest.max(begin.elapsed());
                rows += 1;
            }
            cluster.start_node(node);
            cluster.ready(node).await;
            cluster.check(rows).await;
        }
        // Each node has the new build now, and the cluster uses its format.
        for node in 0..3 {
            let formats = until(async || {
                let status = cluster.cluster(node).await?;
                let (now, newest) = (&status["format"], &status["newest_format"]);
                (now == newest)
                    .then(|| now.clone())
                    .ok_or("the old format")
                    .map_err(ToString::to_string)
            });
            println!("node {node}: format {}", formats.await);
        }
    }
    println!("{rows} rows, the longest write {longest:?}");
    assert!(longest < Duration::from_secs(5), "{longest:?}");
}

/// An orchestrator stopped a node again and again during its start, because the port did not
/// answer. The port must answer before the node is ready, with a separate signal.
#[tokio::test]
async fn the_port_answers_before_the_node_is_ready() {
    let mut cluster = Cluster::new(&[]);
    cluster.start_node(1);
    until(async || cluster.status(1, "/health").await).await;
    // More than the patience of a node: it must not end when it finds no other node.
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(8) {
        assert_eq!(cluster.status(1, "/health").await, Ok(StatusCode::OK));
        for path in ["/ready", "/ready/queries"] {
            let status = cluster.status(1, path).await;
            assert_eq!(status, Ok(StatusCode::SERVICE_UNAVAILABLE), "{path}");
        }
        assert!(cluster.sql(1, "SELECT 1").await.is_err());
        sleep(Duration::from_millis(100)).await;
    }
    cluster.start_node(0);
    cluster.start_node(2);
    for node in 0..3 {
        cluster.ready(node).await;
    }
    // A load balancer sends the queries to the followers.
    let leader = cluster.leader().await;
    until(async || {
        for node in 0..3 {
            let wanted = match node == leader {
                true => StatusCode::SERVICE_UNAVAILABLE,
                false => StatusCode::OK,
            };
            let status = cluster.status(node, "/ready/queries").await?;
            if status != wanted {
                return Err(format!("node {node}: {status}"));
            }
        }
        Ok(())
    })
    .await;
    // A node without a majority is not ready, and it is alive.
    cluster.end(0, "-KILL");
    cluster.end(2, "-KILL");
    until(async || match cluster.status(1, "/ready").await? {
        StatusCode::SERVICE_UNAVAILABLE => Ok(()),
        status => Err(status.to_string()),
    })
    .await;
    assert_eq!(cluster.status(1, "/health").await, Ok(StatusCode::OK));
    cluster.end(1, "-TERM");
}

/// A token is in the catalog, thus each node must know it when the client has it.
#[tokio::test]
async fn a_token_is_valid_on_each_node_at_once() {
    let cluster = Cluster::start(&[]).await;
    cluster.write(0, "rows v=1i 1".into()).await.unwrap();
    let create = "/api/v3/configure/database";
    let other = cluster.request(1, Method::POST, create, &cluster.token);
    text(other.json(&json!({"db": "other"}))).await.unwrap();
    for round in 0..10 {
        let path = "/api/v3/configure/token";
        let name = format!("reader{round}");
        let request = cluster.request(round % 3, Method::POST, path, &cluster.token);
        let answer = text(request.json(&json!({
            "token_name": name,
            "permissions": [{
                "resource_type": "db",
                "resource_names": [DB],
                "actions": ["read"],
            }],
        })))
        .await
        .unwrap();
        let answer: Value = serde_json::from_str(&answer).unwrap();
        let token = answer["token"].as_str().unwrap();
        for node in [(round + 1) % 3, (round + 2) % 3] {
            let rows = cluster.sql_as(node, "SELECT v FROM rows", token).await;
            assert_eq!(rows, Ok(json!([{"v": 1}])), "node {node}");
            // The token can only read, and only its database.
            let write = "/api/v3/write_lp?db=db";
            let write = cluster.request(node, Method::POST, write, token);
            let error = text(write.body("rows v=2i 1")).await.unwrap_err();
            assert!(error.starts_with("403"), "{error}");
            let query = cluster.request(node, Method::GET, "/api/v3/query_sql", token);
            let error = text(query.query(&[("db", "other"), ("q", "SELECT 1")])).await;
            assert!(error.is_err(), "{error:?}");
            let error = text(cluster.request(node, Method::GET, "/api/v3/cluster", token)).await;
            assert!(error.unwrap_err().starts_with("403"));
        }
        // A deleted token must end on each node after a short time.
        let delete = cluster.request(round % 3, Method::DELETE, path, &cluster.token);
        text(delete.query(&[("token_name", &name)])).await.unwrap();
        let start = Instant::now();
        for node in 0..3 {
            until(
                async || match cluster.sql_as(node, "SELECT 1", token).await {
                    Err(error) if error.starts_with("401") => Ok(()),
                    answer => Err(format!("{answer:?}")),
                },
            )
            .await;
        }
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "{:?}",
            start.elapsed()
        );
    }
    let error = cluster.sql_as(0, "SELECT 1", "apiv3_wrong").await;
    assert!(error.unwrap_err().starts_with("401"));
}

/// An internal request had no token, and the node used a slower path without a message.
#[tokio::test]
async fn a_node_with_a_wrong_secret_does_not_join_and_says_why() {
    let mut cluster = Cluster::start(&[]).await;
    std::fs::write(cluster.dir.path().join("wrong"), SECRET.to_uppercase()).unwrap();
    cluster.end(2, "-KILL");
    cluster.start_node_with(2, "wrong");
    cluster.write(0, "rows v=1i 1".into()).await.unwrap();
    until(async || {
        // The leader sends to the node, and the node asks the others.
        for node in [cluster.leader().await, 2] {
            let log = cluster.log(node);
            if !log.contains("a different secret of the cluster") {
                return Err(format!("node {node}: {log}"));
            }
        }
        Ok(())
    })
    .await;
    let status = cluster.status(2, "/ready").await;
    assert_eq!(status, Ok(StatusCode::SERVICE_UNAVAILABLE));
    // The error is visible, and it does not fill the log.
    assert!(
        cluster
            .log(0)
            .matches("a node refused the connection")
            .count()
            < 5
    );
    for node in 0..3 {
        assert!(!cluster.log(node).contains(SECRET));
        assert!(!cluster.log(node).contains(&cluster.token));
    }

    cluster.end(2, "-KILL");
    cluster.start_node(2);
    cluster.ready(2).await;
    let rows = cluster.sql(2, "SELECT v FROM rows").await;
    assert_eq!(rows, Ok(json!([{"v": 1}])));
}

/// A client that disconnects is normal. It must not look like a fault of the node.
#[tokio::test]
async fn a_client_that_disconnects_gives_no_error_in_the_log() {
    let cluster = Cluster::start(&[]).await;
    let lines: Vec<_> = (1..5000).map(|i| format!("rows v={i}i {i}")).collect();
    cluster.write(0, lines.join("\n")).await.unwrap();
    // The result is larger than the buffers of the connection.
    let sql = "SELECT a.v, b.v AS w FROM rows a CROSS JOIN rows b";
    for node in 0..3 {
        let request = cluster.request(node, Method::GET, "/api/v3/query_sql", &cluster.token);
        let request = request.query(&[("db", DB), ("q", sql), ("format", "csv")]);
        let mut response = request.send().await.unwrap();
        assert!(response.chunk().await.unwrap().is_some());
        drop(response);

        let channel = Channel::from_shared(cluster.url(node)).unwrap();
        let mut client = FlightSqlServiceClient::new(channel.connect().await.unwrap());
        client.set_header("database", DB);
        client.set_token(cluster.token.clone());
        let info = client.execute(sql.into(), None).await.unwrap();
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let mut stream = client.do_get(ticket).await.unwrap();
        assert!(stream.try_next().await.unwrap().is_some());
    }
    // Each query ends soon.
    until(async || {
        for node in 0..3 {
            let metrics = text(cluster.client.get(cluster.url(node) + "/metrics")).await?;
            let running = metrics
                .lines()
                .find(|l| l.starts_with("taktlog_queries_running "));
            if running != Some("taktlog_queries_running 0") {
                return Err(format!("node {node}: {running:?}"));
            }
        }
        Ok(())
    })
    .await;
    for node in 0..3 {
        let log = cluster.log(node);
        let errors: Vec<_> = log.lines().filter(|l| l.contains("ERROR")).collect();
        assert!(errors.is_empty(), "node {node}: {errors:#?}");
    }
}

/// The command line has the same functions as the API.
#[tokio::test(flavor = "multi_thread")]
async fn the_command_line_writes_reads_and_changes_the_members() {
    let mut cluster = Cluster::start(&[]).await;
    let (url, token) = (cluster.url(1), cluster.token.clone());
    let access = ["--host", &url, "--token", &token];
    let with = |args: &[&str]| run(&[args, &access[..]].concat());
    with(&["create", "database", "cli"]);
    with(&["write", "--database", "cli", "rows,k=a v=1i 1"]);
    let table = with(&["query", "--database", "cli", "SELECT k, v FROM rows"]);
    assert!(table.contains("| a | 1 |"), "{table}");
    let last = [
        "create",
        "last_cache",
        "--database",
        "cli",
        "--table",
        "rows",
    ];
    with(&last);
    let caches = with(&["show", "databases"]);
    assert!(caches.contains("cli"), "{caches}");

    // Replace a node: a new ID, and an empty disk.
    with(&["cluster", "remove-node", "3"]);
    cluster.end(2, "-KILL");
    let address = cluster.nodes[2].to_string();
    cluster.start_new_node(2, 4);
    until(async || cluster.status(2, "/health").await).await;
    with(&["cluster", "add-node", "4", &address]);
    cluster.ready(2).await;
    let status: Value = serde_json::from_str(&with(&["cluster", "status"])).unwrap();
    let members = status["members"].as_array().unwrap();
    let ids: Vec<_> = members.iter().map(|m| m["id"].as_u64().unwrap()).collect();
    assert_eq!(ids, [1, 2, 4]);
    let request = cluster.request(2, Method::GET, "/api/v3/query_sql", &token);
    let rows = text(request.query(&[("db", "cli"), ("q", "SELECT v FROM rows")])).await;
    assert_eq!(rows, Ok(r#"[{"v":1}]"#.into()));

    // A node that only answers queries.
    with(&["cluster", "remove-node", "4"]);
    cluster.end(2, "-KILL");
    cluster.start_new_node(2, 5);
    until(async || cluster.status(2, "/health").await).await;
    with(&["cluster", "add-node", "--query-only", "5", &address]);
    cluster.ready(2).await;
    let status: Value = serde_json::from_str(&with(&["cluster", "status"])).unwrap();
    let node = &status["members"].as_array().unwrap()[2];
    assert_eq!((&node["id"], &node["voter"]), (&json!(5), &json!(false)));
    let signal = async |node, status| {
        until(async || {
            let found = cluster.status(node, "/ready/queries").await?;
            (found == status).then_some(()).ok_or(format!("{found}"))
        })
        .await;
    };
    signal(2, 200).await;
    signal(0, 503).await;
    signal(1, 503).await;

    // An error has the exit code 1 and a text.
    let output = taktlog(&[
        "cluster",
        "status",
        "--host",
        &url,
        "--token",
        "apiv3_wrong",
    ]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("401"));
}

/// The sample is a bucket of reflux with its answers (see the tests of `taktlog_node`).
#[tokio::test]
async fn the_command_line_imports_a_reflux_bucket_and_a_new_cluster_has_its_data() {
    let name = "reflux-separate";
    let mut cluster = Cluster::new(&[]);
    let sample = cluster.dir.path().join("sample");
    std::fs::create_dir(&sample).unwrap();
    let samples = concat!(env!("CARGO_MANIFEST_DIR"), "/../taktlog_node/tests/samples");
    let archive = format!("{samples}/{name}.tar.gz");
    let mut unpack = Command::new("tar");
    unpack.args(["-xzf", &archive, "-C"]).arg(&sample);
    assert!(unpack.status().unwrap().success());
    let from = sample.join("bucket");
    cluster.prefix = Some("metrics/taktlog".into());
    let to = cluster.bucket_flags();
    let import = |more: &[&str]| {
        let mut args = vec!["import", "--from-object-store", "file", "--from-bucket-dir"];
        args.push(from.to_str().unwrap());
        args.extend(to.iter().map(String::as_str));
        args.extend(more);
        run(&args)
    };
    let output = import(&["--dry-run"]);
    assert!(output.contains("nothing was written"), "{output}");
    assert_eq!(cluster.objects().await, []);
    let output = import(&[]);
    let (_, id) = output.split_once("--restore-cluster ").expect(&output);
    // The import is complete. A second one gives the same ID.
    assert!(import(&[]).contains(id));

    cluster.flags = vec!["--restore-cluster".into(), id.trim().into()];
    for node in 0..3 {
        cluster.start_node(node);
    }
    let results = std::fs::read(sample.join("results.json")).unwrap();
    let results: Value = serde_json::from_slice(&results).unwrap();
    for node in 0..3 {
        cluster.ready(node).await;
        for query in results.as_array().unwrap() {
            let sql = query["sql"].as_str().unwrap();
            let result = until(async || cluster.flight_sql(node, sql).await).await;
            assert_eq!(result, query["result"], "node {node}: {sql}");
        }
    }
    until(async || cluster.row(0, 0).await).await;
    cluster.check(1).await;
    // All objects of taktlog are below the prefix.
    let objects = cluster.objects().await;
    assert!(!objects.is_empty());
    for (name, _) in objects {
        assert!(name.starts_with("metrics/taktlog/"), "{name}");
    }
}

/// The port of the API speaks only TLS, also for the probes, and the command line can use it.
#[tokio::test]
async fn with_a_certificate_the_api_answers_only_with_tls() {
    let mut cluster = Cluster::new(&[]);
    let made = rcgen::generate_simple_self_signed(vec![cluster.api[0].ip().to_string()]).unwrap();
    let pem = made.cert.pem();
    let files = ["cert.pem", "key.pem"].map(|name| cluster.dir.path().join(name));
    std::fs::write(&files[0], &pem).unwrap();
    std::fs::write(&files[1], made.signing_key.serialize_pem()).unwrap();
    let cert = files[0].to_str().unwrap();
    cluster.flags = vec!["--tls-cert".into(), cluster.path("cert.pem")];
    let key = ["--tls-key".into(), cluster.path("key.pem")];
    cluster.flags.extend(key);
    for node in 0..3 {
        cluster.start_node(node);
    }
    let client = Client::builder()
        .tls_certs_only([reqwest::Certificate::from_pem(pem.as_bytes()).unwrap()])
        .build()
        .unwrap();
    let host = format!("https://{}", cluster.api[0]);
    until(async || text(client.get(format!("{host}/ready"))).await).await;
    // Without TLS, there is no answer.
    assert!(cluster.status(0, "/health").await.is_err());

    let access = ["--host", &host, "--token", &cluster.token, "--tls-ca", cert];
    let with = |args: &[&'static str]| [args, &access[..]].concat();
    run(&with(&["write", "-d", "db", "-q", "cpu n=7i"]));
    let query = ["query", "-d", "db", "--format", "json", "SELECT n FROM cpu"];
    let rows: Value = serde_json::from_str(&run(&with(&query))).unwrap();
    assert_eq!(rows, json!([{"n": 7}]));
    // The command line has two HTTP clients. This command uses the other one.
    run(&with(&["cluster", "status"]));
    // The command line does not trust an unknown certificate.
    let unknown = &access[..4];
    for command in [["show", "databases"], ["cluster", "status"]] {
        assert!(!taktlog(&[&command, unknown].concat()).status.success());
        run(&[&command, unknown, &["--tls-no-verify"]].concat());
    }
}

/// A small container has no certificates. A connection without TLS does not need them.
#[tokio::test]
async fn without_tls_the_command_line_needs_no_certificates_of_the_system() {
    let cluster = Cluster::start(&[]).await;
    let host = format!("http://{}", cluster.api[0]);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_taktlog"))
        .args(["cluster", "status", "--host", &host])
        .args(["--token", &cluster.token])
        .env("SSL_CERT_FILE", cluster.path("no-file"))
        .env("SSL_CERT_DIR", cluster.path("no-directory"))
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_line_with_a_column_above_the_limit_gets_the_status_422() {
    let cluster = Cluster::start(&["--max-columns-per-table", "3"]).await;
    until(async || cluster.write(0, "t a=1,b=1,c=1 1".into()).await).await;
    let answer = async |node: usize, path: &str, body: String| {
        let request = cluster.request(node, Method::POST, path, &cluster.token);
        let request = request.header("content-type", "application/json");
        let answer = request.body(body).send().await.unwrap();
        (answer.status(), answer.text().await.unwrap())
    };
    let write = "/api/v3/write_lp?db=db&precision=second";
    for (node, path) in [
        (0, write.to_string()),
        (1, format!("{write}&accept_partial=false")),
    ] {
        let time = 10 + path.len();
        let lines = format!("t a=2 {time}\nt d=2 {time}\nt b=2 {time}");
        let (status, text) = answer(node, &path, lines).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{path}: {text}");
        assert!(text.contains("the limit is 3"), "{path}: {text}");
        // The other lines are in the table, if the client did not refuse a part of the request.
        let query = format!("SELECT a, b FROM t WHERE time = to_timestamp_seconds({time})");
        let rows = until(async || cluster.sql(node, &query).await).await;
        let expected = match path.contains("accept_partial=false") {
            true => json!([]),
            false => json!([{"a": 2.0, "b": 2.0}]),
        };
        assert_eq!(rows, expected, "{path}");
    }
    let fields: Vec<_> = (0..4)
        .map(|i| json!({"name": format!("f{i}"), "type": "int64"}))
        .collect();
    let table = json!({"db": "db", "table": "u", "tags": [], "fields": fields});
    let (status, text) = answer(1, "/api/v3/configure/table", table.to_string()).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{text}");
}
