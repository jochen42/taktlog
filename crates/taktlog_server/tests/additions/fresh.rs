// New in taktlog. This file has no upstream source.
//! A node that cannot know the newest data refuses each query with a status that tells the
//! client to send the query again.

use arrow_flight::error::FlightError;
use reqwest::StatusCode;

use super::write_one_cpu_row;
use crate::common::{TestServer, flight_ticket};

const REASON: &str = "the node finds no leader";

#[tokio::test]
async fn an_http_query_on_a_node_that_is_not_ready_gets_503_and_no_rows() {
    let server = TestServer::start().await;
    write_one_cpu_row(&server, "foo", None).await;
    server.node.queries.set_not_ready(Some(REASON));

    let response = server
        .query_sql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = response.text().await.unwrap();
    assert!(body.contains(REASON), "{body}");

    let response = server
        .query_influxql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = response.text().await.unwrap();
    assert!(body.contains(REASON), "{body}");

    // The node found the leader. The same query has the row.
    server.node.queries.set_not_ready(None);
    let response = server
        .query_sql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), r#"[{"val":1}]"#);
}

#[tokio::test]
async fn a_flight_query_on_a_node_that_is_not_ready_gets_the_status_unavailable() {
    let server = TestServer::start().await;
    write_one_cpu_row(&server, "foo", None).await;
    server.node.queries.set_not_ready(Some(REASON));

    // `DoGet` with a ticket.
    let mut client = server.flight_client(None).await;
    let Err(error) = client
        .do_get(flight_ticket("foo", "select val from cpu", "sql"))
        .await
    else {
        panic!("the node refuses the query");
    };
    match error {
        FlightError::Tonic(status) => {
            assert_eq!(status.code(), tonic::Code::Unavailable, "{status}");
            assert!(status.message().contains(REASON), "{status}");
        }
        other => panic!("not a gRPC status: {other}"),
    }

    // `GetFlightInfo` of FlightSQL.
    let mut client = server.flight_sql_client("foo", None).await;
    let error = client
        .execute("select val from cpu".to_string(), None)
        .await
        .expect_err("the node refuses the query");
    assert!(error.to_string().contains(REASON), "{error}");
    assert!(error.to_string().contains("Unavailable"), "{error}");

    server.node.queries.set_not_ready(None);
    let mut client = server.flight_client(None).await;
    let batches: Vec<_> = futures::TryStreamExt::try_collect(
        client
            .do_get(flight_ticket("foo", "select val from cpu", "sql"))
            .await
            .expect("the node answers the query"),
    )
    .await
    .unwrap();
    let rows: usize = batches
        .iter()
        .map(|batch: &arrow::record_batch::RecordBatch| batch.num_rows())
        .sum();
    assert_eq!(rows, 1);
}
