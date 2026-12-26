// New in taktlog. This file has no upstream source.
//! The place of a query: the server keeps the result of a query until its end, and not longer.
//! Then the node stops the query, and the place is free.

use std::time::Duration;

use taktlog_server::QueryTimeout;
use futures::{StreamExt, TryStreamExt};
use reqwest::StatusCode;

use super::{LARGE_RESULT_SQL, write_one_cpu_row};
use crate::common::{
    SQL_BATCH_THEN_ERROR, SQL_BATCH_THEN_PENDING, SQL_PENDING, ServerOptions, TestServer,
    flight_ticket, read_rest,
};

async fn start() -> TestServer {
    let server = TestServer::start().await;
    write_one_cpu_row(&server, "foo", None).await;
    // A write is not a query.
    assert_eq!(server.node.queries.calls(), 0);
    server
}

#[tokio::test]
async fn http_sql_query_holds_its_place_until_the_client_drops_the_response() {
    let server = start().await;
    let queries = &server.node.queries;

    let mut response = server.query_sql("foo", LARGE_RESULT_SQL, "csv", None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let chunk = response.chunk().await.unwrap().expect("the first chunk");
    assert!(!chunk.is_empty());

    // The client has a part of the result. The query is not complete.
    assert_eq!(queries.calls(), 1);
    assert_eq!(queries.live(), 1);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(queries.live(), 1);

    drop(response);
    queries.wait_for_live(0).await;
    assert_eq!(queries.calls(), 1);
}

#[tokio::test]
async fn http_sql_query_holds_its_place_until_the_last_byte() {
    let server = start().await;
    let queries = &server.node.queries;

    for format in ["jsonl", "json", "csv"] {
        let calls = queries.calls();
        let mut response = server
            .query_sql("foo", LARGE_RESULT_SQL, format, None)
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let chunk = response.chunk().await.unwrap().expect("the first chunk");
        assert_eq!(queries.calls(), calls + 1);
        assert_eq!(queries.live(), 1, "{format}");

        let rest = read_rest(&mut response).await.expect("a complete body");
        // Each of the three million rows has more than eight bytes in each format.
        assert!(chunk.len() + rest.len() > 24_000_000, "{format}");
        queries.wait_for_live(0).await;
        assert_eq!(queries.calls(), calls + 1);
    }
}

/// The formats that the server collects in memory: the server reads the full result
/// before it answers. The guard is free when the client has the response.
#[tokio::test]
async fn http_sql_query_in_a_collected_format_holds_its_place_while_it_reads() {
    let server = start().await;
    let queries = &server.node.queries;

    let response = server
        .query_sql("foo", "select val from cpu", "pretty", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    queries.wait_for_live(0).await;
    assert_eq!(queries.calls(), 1);

    let response = server
        .query_sql("foo", "select val from cpu", "parquet", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    queries.wait_for_live(0).await;
    assert_eq!(queries.calls(), 2);

    // The server holds the guard while it collects the result.
    let request = tokio::spawn({
        let url = server.path("/api/v3/query_sql");
        async move {
            crate::common::http_client()
                .get(url)
                .query(&[
                    ("db", "foo"),
                    ("q", SQL_BATCH_THEN_PENDING),
                    ("format", "pretty"),
                ])
                .send()
                .await
        }
    });
    queries.wait_for_live(1).await;
    assert_eq!(queries.calls(), 3);
    // The client goes away. The server stops the query.
    request.abort();
    queries.wait_for_live(0).await;
}

#[tokio::test]
async fn http_influxql_query_takes_and_drops_its_place() {
    let server = start().await;
    let queries = &server.node.queries;

    let response = server
        .query_influxql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(queries.calls(), 1);
    response.bytes().await.unwrap();
    queries.wait_for_live(0).await;

    let response = server
        .query_influxql("", "show databases", "csv", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(queries.calls(), 2);
    response.bytes().await.unwrap();
    queries.wait_for_live(0).await;

    // The server holds the guard while the planning of the statement runs.
    server
        .node
        .queries
        .set_planning_delay(Duration::from_millis(500));
    let request = tokio::spawn({
        let url = server.path("/api/v3/query_influxql");
        async move {
            crate::common::http_client()
                .get(url)
                .query(&[
                    ("db", "foo"),
                    ("q", "select val from cpu"),
                    ("format", "json"),
                ])
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap()
        }
    });
    queries.wait_for_live(1).await;
    assert_eq!(queries.calls(), 3);
    let body = request.await.unwrap();
    assert!(body.contains("\"val\":1"), "{body}");
    queries.wait_for_live(0).await;
    server.node.queries.set_planning_delay(Duration::ZERO);

    // A statement that the parser refuses is not a query. The server takes no guard.
    let response = server
        .query_influxql("foo", "select from", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(queries.calls(), 3);
}

#[tokio::test]
async fn http_query_that_fails_drops_its_place() {
    let timeout = QueryTimeout::disabled();
    let server = TestServer::start_with(ServerOptions {
        query_timeout: timeout.clone(),
        ..Default::default()
    })
    .await;
    write_one_cpu_row(&server, "foo", None).await;
    let queries = &server.node.queries;

    // The failure is in planning.
    let response = server
        .query_sql("foo", "select * from no_such_table", "json", None)
        .await;
    assert!(response.status().is_client_error());
    assert_eq!(queries.calls(), 1);
    queries.wait_for_live(0).await;

    // The failure is in the result stream.
    let _ = server
        .query_sql("foo", SQL_BATCH_THEN_ERROR, "csv", None)
        .await
        .bytes()
        .await;
    assert_eq!(queries.calls(), 2);
    queries.wait_for_live(0).await;

    // The query reaches the limit before the first byte.
    timeout.set(Duration::from_millis(150));
    let response = server.query_sql("foo", SQL_PENDING, "csv", None).await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(queries.calls(), 3);
    queries.wait_for_live(0).await;

    // The query reaches the limit after the first byte.
    let mut response = server
        .query_sql("foo", SQL_BATCH_THEN_PENDING, "csv", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    response.chunk().await.unwrap().expect("the first chunk");
    assert_eq!(queries.live(), 1);
    assert!(read_rest(&mut response).await.is_err());
    assert_eq!(queries.calls(), 4);
    queries.wait_for_live(0).await;

    // A request that the server refuses before the query starts takes no guard.
    let (status, _) = server.get("/api/v3/query_sql").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(queries.calls(), 4);
}

#[tokio::test]
async fn flight_query_holds_its_place_until_the_client_drops_the_stream() {
    let server = start().await;
    let queries = &server.node.queries;

    let mut client = server.flight_client(None).await;
    let mut stream = client
        .do_get(flight_ticket("foo", LARGE_RESULT_SQL, "sql"))
        .await
        .unwrap();
    let first = stream.next().await.expect("the first batch").unwrap();
    assert!(first.num_rows() > 0);

    // The client has a part of the result. The query is not complete.
    assert_eq!(queries.calls(), 1);
    assert_eq!(queries.live(), 1);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(queries.live(), 1);

    drop(stream);
    queries.wait_for_live(0).await;
    assert_eq!(queries.calls(), 1);
}

#[tokio::test]
async fn flight_query_holds_its_place_until_the_end_of_the_stream() {
    let server = start().await;
    let queries = &server.node.queries;

    let mut client = server.flight_client(None).await;
    let mut stream = client
        .do_get(flight_ticket("foo", LARGE_RESULT_SQL, "sql"))
        .await
        .unwrap();
    let first = stream.next().await.expect("the first batch").unwrap();
    assert_eq!(queries.calls(), 1);
    assert_eq!(queries.live(), 1);

    let mut rows = first.num_rows();
    while let Some(batch) = stream.next().await {
        rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 3_000_000);
    queries.wait_for_live(0).await;
    assert_eq!(queries.calls(), 1);

    // A query that fails in planning.
    let result = client
        .do_get(flight_ticket("foo", "select * from no_such_table", "sql"))
        .await;
    assert!(result.is_err());
    assert_eq!(queries.calls(), 2);
    queries.wait_for_live(0).await;
}

/// Each FlightSQL call that plans or runs a query takes its own guard.
#[tokio::test]
async fn flight_sql_calls_take_one_place_each() {
    let server = start().await;
    let queries = &server.node.queries;
    let mut client = server.flight_sql_client("foo", None).await;

    // `GetFlightInfo` plans the statement. The guard is free when the call returns.
    let info = client
        .execute(LARGE_RESULT_SQL.to_string(), None)
        .await
        .unwrap();
    assert_eq!(queries.calls(), 1);
    queries.wait_for_live(0).await;

    // `DoGet` plans the statement again and runs it.
    let ticket = info.endpoint[0].ticket.clone().expect("a ticket");
    let mut stream = client.do_get(ticket).await.unwrap();
    let first = stream.next().await.expect("the first batch").unwrap();
    assert!(first.num_rows() > 0);
    assert_eq!(queries.calls(), 2);
    assert_eq!(queries.live(), 1);
    drop(stream);
    queries.wait_for_live(0).await;

    // A prepared statement: `DoAction` plans it.
    let mut statement = client
        .prepare("select val from cpu".to_string(), None)
        .await
        .unwrap();
    assert_eq!(queries.calls(), 3);
    queries.wait_for_live(0).await;
    let info = statement.execute().await.unwrap();
    assert_eq!(queries.calls(), 4);
    let ticket = info.endpoint[0].ticket.clone().expect("a ticket");
    let stream = client.do_get(ticket).await.unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(queries.calls(), 5);
    queries.wait_for_live(0).await;
}
