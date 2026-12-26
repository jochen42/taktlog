// New in taktlog. This file has no upstream source.
//! An error after the first byte of a response stops the response.
//!
//! The server sent the status 200 before the error. It cannot change the status. Thus it
//! stops the response in a way that the client sees as an error of the transport.

use std::time::Duration;

use reqwest::StatusCode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::common::{
    SQL_BATCH_PAUSE_ERROR, SQL_BATCH_THEN_ERROR, SYNTHETIC_FAILURE, TestServer, read_rest,
    wait_until,
};

/// The client got the status 200 and the first part of the body. Then the query fails.
#[tokio::test]
async fn error_after_the_first_chunk_is_a_transport_error_for_the_client() {
    let server = TestServer::start().await;

    for (format, first_chunk) in [
        ("csv", "a\n1\n"),
        ("json", "[{\"a\":1}"),
        ("jsonl", "{\"a\":1}\n"),
    ] {
        let mut response = server
            .query_sql("foo", SQL_BATCH_PAUSE_ERROR, format, None)
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let chunk = response.chunk().await.unwrap().expect("the first chunk");
        assert_eq!(chunk, first_chunk, "{format}");

        let rest = read_rest(&mut response).await;
        let error = rest.expect_err("the body must not end as a complete body");
        assert!(error.is_body() || error.is_decode(), "{format}: {error:?}");
    }

    wait_until("the server drops the result streams", || {
        server.node.queries.live() == 0
    })
    .await;
}

/// The error comes immediately after the first batch. The client must not get a complete
/// response, in whatever order the server sends the parts.
#[tokio::test]
async fn error_immediately_after_the_first_batch_gives_no_complete_response() {
    let server = TestServer::start().await;

    for format in ["csv", "json", "jsonl"] {
        let request = crate::common::http_client()
            .get(server.path("/api/v3/query_sql"))
            .query(&[
                ("db", "foo"),
                ("q", SQL_BATCH_THEN_ERROR),
                ("format", format),
            ]);
        match request.send().await {
            // The server closed the connection before the client read the status.
            Err(_) => {}
            Ok(response) => {
                assert_eq!(response.status(), StatusCode::OK);
                let body = response.bytes().await;
                assert!(body.is_err(), "{format}: complete body: {body:?}");
            }
        }
    }
}

/// The formats that the server collects in memory have no first byte before the error.
/// There the error sets the status.
#[tokio::test]
async fn error_in_a_collected_format_sets_the_status() {
    let server = TestServer::start().await;

    for format in ["pretty", "parquet"] {
        let response = server
            .query_sql("foo", SQL_BATCH_THEN_ERROR, format, None)
            .await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = response.text().await.unwrap();
        assert!(body.contains(SYNTHETIC_FAILURE), "{format}: {body}");
    }
}

/// Shows the bytes on the connection: the chunked body has no last chunk, and the server
/// closes the connection.
#[tokio::test]
async fn aborted_http1_response_has_no_last_chunk() {
    let server = TestServer::start().await;

    let query = serde_urlencoded::to_string([
        ("db", "foo"),
        ("q", SQL_BATCH_PAUSE_ERROR),
        ("format", "csv"),
    ])
    .unwrap();
    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    stream
        .write_all(
            format!(
                "GET /api/v3/query_sql?{query} HTTP/1.1\r\nhost: {}\r\n\r\n",
                server.addr
            )
            .as_bytes(),
        )
        .await
        .unwrap();

    // The request permits more requests on the connection. The server closes it anyway.
    let mut raw = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw))
        .await
        .expect("the server closes the connection");
    // A reset of the connection is also a correct signal. Then `read` is an error.
    let _ = read;

    let text = String::from_utf8_lossy(&raw);
    assert!(text.starts_with("HTTP/1.1 200 OK\r\n"), "{text}");
    assert!(text.contains("transfer-encoding: chunked\r\n"), "{text}");
    // The first chunk has the four bytes `a\n1\n`.
    assert!(text.contains("\r\n4\r\na\n1\n\r\n"), "{text}");
    // A complete chunked body ends with a chunk of the size zero.
    assert!(!text.ends_with("0\r\n\r\n"), "{text}");
    assert!(!text.contains(SYNTHETIC_FAILURE), "{text}");
}

/// Sends one request with HTTP/1.0 and returns all bytes of the answer.
async fn http_1_0_query(server: &TestServer, sql: &str) -> String {
    let query =
        serde_urlencoded::to_string([("db", "foo"), ("q", sql), ("format", "csv")]).unwrap();
    let mut stream = TcpStream::connect(server.addr).await.unwrap();
    stream
        .write_all(format!("GET /api/v3/query_sql?{query} HTTP/1.0\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut raw = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw))
        .await
        .expect("the server closes the connection");
    let _ = read;
    String::from_utf8_lossy(&raw).into_owned()
}

/// HTTP/1.0 has no chunked body: the end of the connection is the normal end of a body
/// without a length. Thus the server must not stream to such a client. A proxy can be such
/// a client.
#[tokio::test]
async fn http_1_0_client_gets_an_error_status_and_not_a_short_body() {
    let server = TestServer::start().await;

    for sql in [SQL_BATCH_PAUSE_ERROR, SQL_BATCH_THEN_ERROR] {
        let text = http_1_0_query(&server, sql).await;
        let status_line = text.lines().next().unwrap_or_default();
        assert!(
            status_line.contains(" 500 ") || status_line.contains(" 400 "),
            "{sql}: {text}"
        );
        // The first batch is not in the answer.
        assert!(!text.contains("a\n1\n"), "{sql}: {text}");
    }
}

/// A complete answer to an HTTP/1.0 client has a length. Thus the client can detect an
/// answer that is not complete.
#[tokio::test]
async fn http_1_0_client_gets_a_complete_result_with_a_length() {
    let server = TestServer::start().await;
    let response = server.write_lp("foo", "cpu,host=a val=1i 123", None).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let text = http_1_0_query(&server, "select val from cpu").await;
    assert!(text.contains(" 200 OK\r\n"), "{text}");
    assert!(
        text.to_lowercase().contains("content-length: 6\r\n"),
        "{text}"
    );
    assert!(!text.to_lowercase().contains("transfer-encoding"), "{text}");
    assert!(text.ends_with("\r\n\r\nval\n1\n"), "{text}");
}
