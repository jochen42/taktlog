// New in taktlog. This file has no upstream source.
//! The routes of the server.

use std::sync::{Arc, Mutex};

use taktlog_server::http::ReadinessCheck;
use arrow_array::RecordBatch;
use datafusion::assert_batches_eq;
use futures::TryStreamExt;
use reqwest::StatusCode;
use serde_json::{Value, json};

use super::write_one_cpu_row;
use crate::common::{ServerOptions, TestServer, flight_ticket, http_client};

const SQL: &str = "select host, time, val from cpu order by time";

const EXPECTED_TABLE: [&str; 6] = [
    "+------+-------------------------------+-----+",
    "| host | time                          | val |",
    "+------+-------------------------------+-----+",
    "| a    | 1970-01-01T00:00:00.000000123 | 1   |",
    "| b    | 1970-01-01T00:00:00.000000124 | 2   |",
    "+------+-------------------------------+-----+",
];

async fn write_two_rows(server: &TestServer) {
    let response = server
        .write_lp("foo", "cpu,host=a val=1i 123\ncpu,host=b val=2i 124", None)
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn write_over_http_and_read_with_sql_over_http() {
    let server = TestServer::start().await;
    write_two_rows(&server).await;

    let response = server.query_sql("foo", SQL, "json", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(response.headers()["access-control-allow-origin"], "*");
    assert!(response.headers().contains_key("cluster-uuid"));
    assert_eq!(
        response.text().await.unwrap(),
        r#"[{"host":"a","time":"1970-01-01T00:00:00.000000123","val":1},{"host":"b","time":"1970-01-01T00:00:00.000000124","val":2}]"#
    );

    let response = server.query_sql("foo", SQL, "csv", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/csv");
    assert_eq!(
        response.text().await.unwrap(),
        "host,time,val\n\
         a,1970-01-01T00:00:00.000000123,1\n\
         b,1970-01-01T00:00:00.000000124,2\n"
    );

    let response = server.query_sql("foo", SQL, "jsonl", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.text().await.unwrap(),
        "{\"host\":\"a\",\"time\":\"1970-01-01T00:00:00.000000123\",\"val\":1}\n\
         {\"host\":\"b\",\"time\":\"1970-01-01T00:00:00.000000124\",\"val\":2}\n"
    );

    let response = server.query_sql("foo", SQL, "pretty", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), EXPECTED_TABLE.join("\n"));

    let response = server.query_sql("foo", SQL, "parquet", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "application/vnd.apache.parquet"
    );
    let body = response.bytes().await.unwrap();
    let batches: Vec<RecordBatch> =
        datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(body)
            .unwrap()
            .build()
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
}

/// The query routes accept GET with a query string and POST with a JSON body. The `Accept`
/// header selects the format if the request has no `format` parameter.
#[tokio::test]
async fn query_request_forms() {
    let server = TestServer::start().await;
    write_two_rows(&server).await;

    // POST with query parameters in the JSON body.
    let response = http_client()
        .post(server.path("/api/v3/query_sql"))
        .json(&json!({
            "db": "foo",
            "q": "select host, val from cpu where host = $host",
            "params": {"host": "b"},
            "format": "json",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), r#"[{"host":"b","val":2}]"#);

    // GET with the format in the `Accept` header.
    let response = http_client()
        .get(server.path("/api/v3/query_sql"))
        .query(&[("db", "foo"), ("q", "select val from cpu order by val")])
        .header("accept", "text/csv")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), "val\n1\n2\n");

    // A request without the parameters is a client error.
    let (status, _) = server.get("/api/v3/query_sql").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // A write without the `db` parameter is a client error.
    let response = http_client()
        .post(server.path("/api/v3/write_lp"))
        .body("cpu val=1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn write_over_http_and_read_with_influxql_over_http() {
    let server = TestServer::start().await;
    write_two_rows(&server).await;

    let response = server
        .query_influxql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let rows: Vec<Value> = response.json().await.unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["iox::measurement"], "cpu");
    assert_eq!(rows[0]["val"], 1);
    assert_eq!(rows[1]["val"], 2);

    // The statement can name the database.
    let response = http_client()
        .get(server.path("/api/v3/query_influxql"))
        .query(&[("q", "select val from foo.autogen.cpu"), ("format", "csv")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert_eq!(body.lines().count(), 3, "{body}");

    let response = server
        .query_influxql("", "show databases", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert!(body.contains("\"foo\""), "{body}");

    // Two statements in one request are a client error.
    let response = server
        .query_influxql(
            "foo",
            "select val from cpu; select val from cpu",
            "json",
            None,
        )
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.text().await.unwrap(),
        "must provide only one InfluxQl statement per query"
    );
}

#[tokio::test]
async fn write_over_http_and_read_over_flight() {
    let server = TestServer::start().await;
    write_two_rows(&server).await;

    // The Flight ticket with SQL.
    let mut client = server.flight_client(None).await;
    let batches: Vec<RecordBatch> = client
        .do_get(flight_ticket("foo", SQL, "sql"))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_batches_eq!(EXPECTED_TABLE, &batches);

    // The Flight ticket with InfluxQL.
    let batches: Vec<RecordBatch> = client
        .do_get(flight_ticket("foo", "select val from cpu", "influxql"))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);

    // FlightSQL: `GetFlightInfo` plans the statement, `DoGet` runs it.
    let mut client = server.flight_sql_client("foo", None).await;
    let info = client.execute(SQL.to_string(), None).await.unwrap();
    let ticket = info.endpoint[0].ticket.clone().expect("a ticket");
    let stream = client.do_get(ticket).await.unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_batches_eq!(EXPECTED_TABLE, &batches);

    // FlightSQL with a prepared statement.
    let mut statement = client.prepare(SQL.to_string(), None).await.unwrap();
    let info = statement.execute().await.unwrap();
    let ticket = info.endpoint[0].ticket.clone().expect("a ticket");
    let stream = client.do_get(ticket).await.unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_batches_eq!(EXPECTED_TABLE, &batches);
    statement.close().await.unwrap();
}

#[tokio::test]
async fn health_and_ready() {
    let reason: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let readiness: ReadinessCheck = {
        let reason = Arc::clone(&reason);
        Arc::new(move || reason.lock().unwrap().clone())
    };
    let server = TestServer::start_with(ServerOptions {
        readiness,
        ..Default::default()
    })
    .await;

    assert_eq!(server.get("/health").await, (StatusCode::OK, "OK".into()));
    assert_eq!(server.get("/ready").await, (StatusCode::OK, "OK".into()));

    // The node says that it is not ready. `/health` does not change.
    *reason.lock().unwrap() = Some("the WAL replay is not complete".to_string());
    assert_eq!(
        server.get("/ready").await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "the WAL replay is not complete".into()
        )
    );
    assert_eq!(server.get("/health").await, (StatusCode::OK, "OK".into()));

    *reason.lock().unwrap() = None;
    assert_eq!(server.get("/ready").await, (StatusCode::OK, "OK".into()));
}

#[tokio::test]
async fn ping() {
    let server = TestServer::start().await;

    for method in [reqwest::Method::GET, reqwest::Method::POST] {
        let response = http_client()
            .request(method, server.path("/ping"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let headers = response.headers().clone();
        assert_eq!(headers["x-taktlog-build"], "taktlog");
        assert_eq!(headers["x-taktlog-version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(headers["request-id"], headers["x-request-id"]);

        let body: Value = response.json().await.unwrap();
        assert_eq!(body["product_name"], "taktlog");
        assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(body["revision"], "unknown");
        assert!(body["process_id"].is_string(), "{body}");
    }
}

#[tokio::test]
async fn metrics_have_the_registry_of_the_node() {
    let server = TestServer::start().await;
    write_one_cpu_row(&server, "foo", None).await;
    let response = server
        .query_sql("foo", "select * from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    response.bytes().await.unwrap();

    let response = http_client()
        .get(server.path("/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let text = response.text().await.unwrap();
    assert!(
        text.ends_with("# EOF\n"),
        "the output ends with the EOF marker"
    );
    for name in [
        // The metrics of the node.
        "taktlog_raft_leader 1",
        "taktlog_queries_started_total 1",
        "taktlog_query_memory_bytes 0",
        // The counter of this crate. The exporter adds `_total`.
        "taktlog_query_timeouts_total{protocol=\"http\"} 0",
        "taktlog_query_timeouts_total{protocol=\"flight\"} 0",
        // The request metrics of the HTTP layer, with the route as the path.
        "path=\"/api/v3/query_sql\"",
    ] {
        assert!(text.contains(name), "/metrics has no {name}:\n{text}");
    }
}

/// The routes that the port removed are unknown routes.
#[tokio::test]
async fn removed_routes_answer_404() {
    let server = TestServer::start().await;

    for (method, path) in [
        (reqwest::Method::POST, "/write?db=foo"),
        (reqwest::Method::POST, "/api/v2/write?bucket=foo"),
        (reqwest::Method::GET, "/query?db=foo&q=select%201"),
        (reqwest::Method::POST, "/query?db=foo&q=select%201"),
        (reqwest::Method::GET, "/api/v1/health"),
        (reqwest::Method::GET, "/debug/pprof/heap"),
        (
            reqwest::Method::POST,
            "/api/v3/configure/processing_engine_trigger",
        ),
        (
            reqwest::Method::POST,
            "/api/v3/configure/plugin_environment/install_packages",
        ),
        (reqwest::Method::POST, "/api/v3/plugin_test/wal"),
        (reqwest::Method::GET, "/api/v3/engine/some_plugin"),
        (reqwest::Method::GET, "/api/v3/plugins/files"),
        (reqwest::Method::GET, "/api/v3/no_such_route"),
    ] {
        let response = http_client()
            .request(method.clone(), server.path(path))
            .body("cpu val=1")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {path}");
    }

    // A known path with a method that it does not have is also not found.
    let response = http_client()
        .delete(server.path("/api/v3/write_lp"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

/// The configuration routes that the port kept.
#[tokio::test]
async fn configure_routes() {
    let server = TestServer::start().await;
    let client = http_client();

    // Database: create, list, set and clear the retention period.
    let response = client
        .post(server.path("/api/v3/configure/database"))
        .json(&json!({"db": "foo"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let (status, body) = server.get("/api/v3/configure/database?format=json").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("\"foo\""), "{body}");

    let response = client
        .post(server.path("/api/v3/configure/database/retention_period"))
        .query(&[("db", "foo"), ("duration", "7d")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = client
        .delete(server.path("/api/v3/configure/database/retention_period"))
        .query(&[("db", "foo")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    // The explicit schema mode is not in this server.
    let response = client
        .post(server.path("/api/v3/configure/database"))
        .json(&json!({"db": "strict", "schema_mode": "explicit"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.text().await.unwrap(),
        "explicit schema mode is not supported"
    );

    // Table: create, then use it.
    let response = client
        .post(server.path("/api/v3/configure/table"))
        .json(&json!({
            "db": "foo",
            "table": "cpu",
            "tags": ["host"],
            "fields": [{"name": "val", "type": "int64"}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    write_one_cpu_row(&server, "foo", None).await;

    // Last cache and distinct cache: create and delete.
    let response = client
        .post(server.path("/api/v3/configure/last_cache"))
        .json(&json!({"db": "foo", "table": "cpu", "name": "cpu_last"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = client
        .delete(server.path("/api/v3/configure/last_cache"))
        .query(&[("db", "foo"), ("table", "cpu"), ("name", "cpu_last")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let response = client
        .post(server.path("/api/v3/configure/distinct_cache"))
        .json(&json!({"db": "foo", "table": "cpu", "name": "cpu_hosts", "columns": ["host"]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let response = client
        .delete(server.path("/api/v3/configure/distinct_cache"))
        .query(&[("db", "foo"), ("table", "cpu"), ("name", "cpu_hosts")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // Table and database: delete.
    let response = client
        .delete(server.path("/api/v3/configure/table"))
        .query(&[("db", "foo"), ("table", "cpu")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .delete(server.path("/api/v3/configure/database"))
        .query(&[("db", "foo")])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // The token routes are off when the server does not check tokens.
    let response = client
        .post(server.path("/api/v3/configure/token/admin"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        response.text().await.unwrap(),
        "endpoint disabled, started without auth"
    );

    // The answer to a CORS preflight request.
    let response = client
        .request(reqwest::Method::OPTIONS, server.path("/api/v3/query_sql"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(response.headers()["access-control-allow-origin"], "*");
}
