// New in taktlog. This file has no upstream source.
//! The WARN line for a failed query.
//!
//! These tests use the current-thread runtime. The tasks of the server then run on the
//! thread of the test, and the test can capture their log lines.

use std::time::Duration;

use taktlog_server::QueryTimeout;
use futures::TryStreamExt;
use reqwest::StatusCode;

use super::write_one_cpu_row;
use crate::common::{
    LogCapture, SQL_BATCH_THEN_ERROR, SQL_PENDING, SYNTHETIC_FAILURE, ServerOptions, TestServer,
    flight_ticket, wait_until,
};

/// A literal that is only in the text of the test queries.
const MARKER: &str = "secret_marker_42";

fn failing_sql() -> String {
    format!("select '{MARKER}' from no_such_table")
}

/// Returns the lines of this crate that contain the marker of the query text.
///
/// The crate `taktlog_query` writes the query text at the INFO level, as upstream does. Those
/// lines are not a subject of these tests.
fn server_lines_with_query_text(capture: &LogCapture) -> Vec<String> {
    capture
        .lines_with(MARKER)
        .into_iter()
        .filter(|line| line.contains(" taktlog_server::"))
        .collect()
}

/// Returns the WARN lines for failed queries.
fn failed_query_lines(capture: &LogCapture) -> Vec<String> {
    capture
        .lines_with("query failed")
        .into_iter()
        .filter(|line| line.contains(" WARN "))
        .collect()
}

#[tokio::test]
async fn http_query_that_fails_in_planning_logs_one_warn_line() {
    let (capture, _guard) = LogCapture::start();
    let server = TestServer::start().await;
    write_one_cpu_row(&server, "foo", None).await;

    let response = server.query_sql("foo", &failing_sql(), "json", None).await;
    assert!(response.status().is_client_error(), "{}", response.status());
    let body = response.text().await.unwrap();
    assert!(body.contains("no_such_table"), "{body}");

    let lines = failed_query_lines(&capture);
    assert_eq!(lines.len(), 1, "{:#?}", capture.lines());
    let line = &lines[0];
    assert!(line.contains("database=\"foo\""), "{line}");
    assert!(line.contains("protocol=\"http\""), "{line}");
    assert!(
        line.contains("no_such_table"),
        "the line has the error: {line}"
    );
    assert!(
        !line.contains(MARKER),
        "the line has the query text: {line}"
    );

    // The query text is only at the DEBUG level.
    let with_text = server_lines_with_query_text(&capture);
    assert!(!with_text.is_empty());
    for line in &with_text {
        assert!(line.contains(" DEBUG "), "{line}");
    }
    assert!(
        with_text
            .iter()
            .any(|line| line.contains("text of the failed query"))
    );

    // The route layer does not write a second line for the same failure.
    assert!(
        capture
            .lines_with("Error while handling request")
            .is_empty(),
        "{:#?}",
        capture.lines()
    );

    // A query that does not fail writes no such line.
    let response = server
        .query_sql("foo", "select * from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    response.bytes().await.unwrap();
    assert_eq!(failed_query_lines(&capture).len(), 1);
}

#[tokio::test]
async fn influxql_query_that_fails_logs_one_warn_line() {
    let (capture, _guard) = LogCapture::start();
    let server = TestServer::start().await;
    write_one_cpu_row(&server, "foo", None).await;

    // A statement that the parser refuses.
    let response = server
        .query_influxql("foo", &format!("select '{MARKER}' from"), "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let lines = failed_query_lines(&capture);
    assert_eq!(lines.len(), 1, "{:#?}", capture.lines());
    assert!(lines[0].contains("database=\"foo\""), "{}", lines[0]);
    assert!(lines[0].contains("protocol=\"http\""), "{}", lines[0]);
    assert!(!lines[0].contains(MARKER), "{}", lines[0]);

    // A statement that the planner refuses.
    let response = server
        .query_influxql(
            "foo",
            &format!("select no_such_function(val) from cpu where host = '{MARKER}'"),
            "json",
            None,
        )
        .await;
    assert!(!response.status().is_success(), "{}", response.status());
    let lines = failed_query_lines(&capture);
    assert_eq!(lines.len(), 2, "{:#?}", capture.lines());
    assert!(lines[1].contains("database=\"foo\""), "{}", lines[1]);
    assert!(!lines[1].contains(MARKER), "{}", lines[1]);

    for line in server_lines_with_query_text(&capture) {
        assert!(line.contains(" DEBUG "), "{line}");
    }
}

#[tokio::test]
async fn http_query_that_fails_in_execution_logs_one_warn_line() {
    let (capture, _guard) = LogCapture::start();
    let server = TestServer::start().await;

    // The failure is in the result stream, after the first batch.
    let _ = server
        .query_sql("metrics_db", SQL_BATCH_THEN_ERROR, "csv", None)
        .await
        .bytes()
        .await;

    wait_until("the WARN line", || !failed_query_lines(&capture).is_empty()).await;
    let lines = failed_query_lines(&capture);
    assert_eq!(lines.len(), 1, "{:#?}", capture.lines());
    assert!(lines[0].contains("database=\"metrics_db\""), "{}", lines[0]);
    assert!(lines[0].contains("protocol=\"http\""), "{}", lines[0]);
    assert!(lines[0].contains(SYNTHETIC_FAILURE), "{}", lines[0]);
}

#[tokio::test]
async fn query_that_reaches_the_limit_logs_one_warn_line() {
    let (capture, _guard) = LogCapture::start();
    let server = TestServer::start_with(ServerOptions {
        query_timeout: QueryTimeout::new(Duration::from_millis(100)),
        ..Default::default()
    })
    .await;

    let response = server.query_sql("foo", SQL_PENDING, "csv", None).await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);

    let lines = failed_query_lines(&capture);
    assert_eq!(lines.len(), 1, "{:#?}", capture.lines());
    assert!(lines[0].contains("database=\"foo\""), "{}", lines[0]);
    assert!(lines[0].contains("protocol=\"http\""), "{}", lines[0]);
    assert!(
        lines[0].contains("the query reached the maximum duration of 100ms"),
        "{}",
        lines[0]
    );
}

#[tokio::test]
async fn flight_query_that_fails_logs_one_warn_line() {
    let (capture, _guard) = LogCapture::start();
    let server = TestServer::start().await;
    write_one_cpu_row(&server, "foo", None).await;

    let mut client = server.flight_client(None).await;
    let result = match client
        .do_get(flight_ticket("foo", &failing_sql(), "sql"))
        .await
    {
        Ok(stream) => stream.try_collect::<Vec<_>>().await.map(|_| ()),
        Err(error) => Err(error),
    };
    let error = result.expect_err("the query fails");
    assert!(error.to_string().contains("no_such_table"), "{error}");

    wait_until("the WARN line", || !failed_query_lines(&capture).is_empty()).await;
    let lines = failed_query_lines(&capture);
    assert_eq!(lines.len(), 1, "{:#?}", capture.lines());
    let line = &lines[0];
    assert!(line.contains("database=\"foo\""), "{line}");
    assert!(line.contains("protocol=\"flight\""), "{line}");
    assert!(
        line.contains("no_such_table"),
        "the line has the error: {line}"
    );
    assert!(
        !line.contains(MARKER),
        "the line has the query text: {line}"
    );
    assert!(
        capture
            .lines_with("text of the failed query")
            .iter()
            .any(|line| line.contains(MARKER) && line.contains(" DEBUG "))
    );

    // A query that does not fail writes no such line.
    let batches: Vec<_> = client
        .do_get(flight_ticket("foo", "select * from cpu", "sql"))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(failed_query_lines(&capture).len(), 1);

    // FlightSQL: the failure is in `GetFlightInfo`. The database comes from the header.
    let mut client = server.flight_sql_client("foo", None).await;
    client
        .execute(failing_sql(), None)
        .await
        .expect_err("the statement fails");
    let lines = failed_query_lines(&capture);
    assert_eq!(lines.len(), 2, "{:#?}", capture.lines());
    assert!(lines[1].contains("database=\"foo\""), "{}", lines[1]);
    assert!(lines[1].contains("protocol=\"flight\""), "{}", lines[1]);
}
