// New in taktlog. This file has no upstream source.
//! The maximum duration of a query.

use std::time::{Duration, Instant};

use taktlog_server::QueryTimeout;
use arrow_flight::error::FlightError;
use futures::StreamExt;
use reqwest::StatusCode;

use super::{LARGE_RESULT_SQL, write_one_cpu_row};
use crate::common::{
    SQL_BATCH_THEN_PENDING, SQL_PENDING, ServerOptions, TestServer, flight_ticket, read_rest,
    wait_until,
};

fn options_with_timeout(limit: Duration) -> ServerOptions {
    ServerOptions {
        query_timeout: QueryTimeout::new(limit),
        ..Default::default()
    }
}

async fn wait_for_dropped_test_streams(server: &TestServer) {
    wait_until("the server drops the result stream", || {
        server.node.queries.live() == 0
    })
    .await;
}

/// The query has no result at the limit. The server did not send the status yet. Thus the
/// client gets the status 504.
#[tokio::test]
async fn http_query_without_a_result_at_the_limit_gets_504() {
    let server = TestServer::start_with(options_with_timeout(Duration::from_millis(200))).await;
    assert_eq!(server.query_timeouts("http").await, 0);

    let started = Instant::now();
    let response = server.query_sql("foo", SQL_PENDING, "json", None).await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        response.text().await.unwrap(),
        "the query reached the maximum duration of 200ms"
    );
    assert!(started.elapsed() >= Duration::from_millis(200));
    assert!(started.elapsed() < Duration::from_secs(5));

    wait_for_dropped_test_streams(&server).await;
    assert_eq!(server.query_timeouts("http").await, 1);
    assert_eq!(server.query_timeouts("flight").await, 0);

    // The formats that the server collects in memory have the same limit.
    let response = server
        .query_sql("foo", SQL_BATCH_THEN_PENDING, "pretty", None)
        .await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    wait_for_dropped_test_streams(&server).await;
    assert_eq!(server.query_timeouts("http").await, 2);
}

/// The query sent a part of its result. Then it reaches the limit. The server stops the
/// response. The client sees an error and not the end of the body.
#[tokio::test]
async fn http_query_that_stops_in_the_result_is_aborted_at_the_limit() {
    let server = TestServer::start_with(options_with_timeout(Duration::from_millis(300))).await;

    for (format, first_chunk) in [
        ("csv", "a\n1\n"),
        ("json", "[{\"a\":1}"),
        ("jsonl", "{\"a\":1}\n"),
    ] {
        let started = Instant::now();
        let mut response = server
            .query_sql("foo", SQL_BATCH_THEN_PENDING, format, None)
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let chunk = response.chunk().await.unwrap().expect("the first chunk");
        assert_eq!(chunk, first_chunk, "{format}");

        let rest = read_rest(&mut response).await;
        assert!(
            rest.is_err(),
            "{format}: the body ended without an error: {rest:?}"
        );
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert!(started.elapsed() < Duration::from_secs(5));
        wait_for_dropped_test_streams(&server).await;
    }

    assert_eq!(server.query_timeouts("http").await, 3);
}

/// The duration of a query includes the time in which the client reads the result.
#[tokio::test]
async fn http_client_that_reads_slowly_reaches_the_limit() {
    let server = TestServer::start_with(options_with_timeout(Duration::from_millis(1500))).await;
    write_one_cpu_row(&server, "foo", None).await;

    let mut response = server.query_sql("foo", LARGE_RESULT_SQL, "csv", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let chunk = response.chunk().await.unwrap().expect("the first chunk");
    assert!(chunk.starts_with(b"host,value\n"), "{chunk:?}");

    // The client does not read. The server cannot send the full result.
    tokio::time::sleep(Duration::from_millis(2000)).await;

    let rest = read_rest(&mut response).await;
    assert!(rest.is_err(), "the body ended without an error");
    assert_eq!(server.query_timeouts("http").await, 1);
    assert_eq!(server.query_timeouts("flight").await, 0);
}

#[tokio::test]
async fn influxql_query_has_the_limit() {
    let server = TestServer::start_with(options_with_timeout(Duration::from_millis(150))).await;
    write_one_cpu_row(&server, "foo", None).await;

    // Without a delay the query is faster than the limit.
    let response = server
        .query_influxql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(server.query_timeouts("http").await, 0);

    server
        .node
        .queries
        .set_planning_delay(Duration::from_secs(5));
    let started = Instant::now();
    let response = server
        .query_influxql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        response.text().await.unwrap(),
        "the query reached the maximum duration of 150ms"
    );
    // The server did not wait for the end of the slow planning.
    assert!(started.elapsed() < Duration::from_secs(4));
    assert_eq!(server.query_timeouts("http").await, 1);

    // The same applies to the SQL route.
    let response = server
        .query_sql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(server.query_timeouts("http").await, 2);
}

/// The caller of the server can change the limit while the server runs.
#[tokio::test]
async fn limit_can_change_at_run_time() {
    let timeout = QueryTimeout::disabled();
    let server = TestServer::start_with(ServerOptions {
        query_timeout: timeout.clone(),
        ..Default::default()
    })
    .await;
    write_one_cpu_row(&server, "foo", None).await;

    // No limit: a normal query has a result.
    let response = server
        .query_sql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);

    timeout.set(Duration::from_millis(150));
    let response = server.query_sql("foo", SQL_PENDING, "json", None).await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(
        response.text().await.unwrap(),
        "the query reached the maximum duration of 150ms"
    );

    // A normal query is faster than a long limit.
    timeout.set(Duration::from_secs(60));
    let response = server
        .query_sql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), r#"[{"val":1}]"#);
    assert_eq!(server.query_timeouts("http").await, 1);
}

#[tokio::test]
async fn flight_client_that_reads_slowly_reaches_the_limit() {
    let server = TestServer::start_with(options_with_timeout(Duration::from_millis(1500))).await;
    write_one_cpu_row(&server, "foo", None).await;

    let mut client = server.flight_client(None).await;
    let mut stream = client
        .do_get(flight_ticket("foo", LARGE_RESULT_SQL, "sql"))
        .await
        .unwrap();
    let first = stream.next().await.expect("the first batch").unwrap();
    assert!(first.num_rows() > 0);

    // The client does not read. The server cannot send the full result.
    tokio::time::sleep(Duration::from_millis(2000)).await;

    let mut rows = first.num_rows();
    let error = loop {
        match stream.next().await {
            Some(Ok(batch)) => rows += batch.num_rows(),
            Some(Err(error)) => break error,
            None => panic!("the stream ended without an error after {rows} rows"),
        }
    };
    assert!(rows < 3_000_000);
    match error {
        FlightError::Tonic(status) => {
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}");
            assert_eq!(
                status.message(),
                "the query reached the maximum duration of 1s 500ms"
            );
        }
        other => panic!("not a gRPC status: {other}"),
    }

    assert_eq!(server.query_timeouts("flight").await, 1);
    assert_eq!(server.query_timeouts("http").await, 0);
}

/// The limit also applies to the planning of a query in the Flight calls.
#[tokio::test]
async fn flight_planning_has_the_limit() {
    let server = TestServer::start_with(options_with_timeout(Duration::from_millis(150))).await;
    write_one_cpu_row(&server, "foo", None).await;
    server
        .node
        .queries
        .set_planning_delay(Duration::from_secs(5));

    // `DoGet` with a ticket.
    let started = Instant::now();
    let mut client = server.flight_client(None).await;
    let Err(error) = client
        .do_get(flight_ticket("foo", "select * from cpu", "sql"))
        .await
    else {
        panic!("the call reaches the limit");
    };
    match error {
        FlightError::Tonic(status) => {
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}");
            assert_eq!(
                status.message(),
                "the query reached the maximum duration of 150ms"
            );
        }
        other => panic!("not a gRPC status: {other}"),
    }
    // The server did not wait for the end of the slow planning.
    assert!(started.elapsed() < Duration::from_secs(4));
    assert_eq!(server.query_timeouts("flight").await, 1);

    // `GetFlightInfo` of FlightSQL.
    let mut client = server.flight_sql_client("foo", None).await;
    let error = client
        .execute("select * from cpu".to_string(), None)
        .await
        .expect_err("the call reaches the limit");
    assert!(
        error.to_string().contains("maximum duration of 150ms"),
        "unexpected error: {error}"
    );
    assert_eq!(server.query_timeouts("flight").await, 2);
    assert_eq!(server.query_timeouts("http").await, 0);
}
