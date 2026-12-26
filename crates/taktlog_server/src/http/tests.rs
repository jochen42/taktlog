// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_server/src/http/tests.rs. Licence: MIT OR Apache-2.0.
// The port removed: the tests of the v2 write errors and of the plugin triggers. The port added: the tests of the taktlog error variants, of `route_requires_admin`, and of the metric names.
// Parts from a fork of upstream (same licence).
use http::{HeaderMap, HeaderValue, StatusCode, header::ACCEPT};
use http::{Request, Uri};

use super::{
    MAXIMUM_DATABASE_NAME_LENGTH, extract_client_ip, extract_db_from_query_param,
    truncate_for_logging,
};
use crate::http::{AuthenticationError, Error};

use super::IntoResponse;
use super::QueryFormat;
use super::ValidateDbNameError;
use super::datafusion_error_status_code;
use super::record_batch_stream_to_body;
use super::token_part_as_bytes;
use super::validate_db_name;
use super::{LogError, QueryError, WriteBufferError};
use arrow_array::{Int32Array, RecordBatch, record_batch};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use http_body_util::BodyExt;
use iox_http_util::read_body_bytes_for_tests;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str;
use std::sync::Arc;

macro_rules! assert_validate_db_name {
    ($name:expr, $expected:pat) => {
        let actual = validate_db_name($name);
        assert!(matches!(&actual, $expected), "got: {actual:?}",);
    };
}

#[test]
fn test_try_from_headers_default_browser_accept_headers_to_json() {
    let mut map = HeaderMap::new();
    map.append(
        ACCEPT,
        HeaderValue::from_static("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
    );
    let format = QueryFormat::try_from_headers(&map).unwrap();
    assert!(matches!(format, QueryFormat::Json));
}

#[test]
fn test_validate_db_name() {
    assert!(validate_db_name("foo/bar").is_ok());
    assert!(validate_db_name("foo-bar").is_ok());
    assert!(validate_db_name("foo_bar").is_ok());
    assert!(validate_db_name("f").is_ok());
    assert!(validate_db_name("1").is_ok());
    assert!(validate_db_name("1/2").is_ok());
    assert!(validate_db_name("1/-").is_ok());
    assert!(validate_db_name("1/_").is_ok());
    assert!(validate_db_name(&"1".repeat(MAXIMUM_DATABASE_NAME_LENGTH)).is_ok());
    assert_validate_db_name!(
        &"1".repeat(MAXIMUM_DATABASE_NAME_LENGTH + 1),
        Err(ValidateDbNameError::NameTooLong)
    );
    assert_validate_db_name!(
        "foo/bar/baz",
        Err(ValidateDbNameError::InvalidRetentionPolicy)
    );
    assert_validate_db_name!("foo/", Err(ValidateDbNameError::InvalidRetentionPolicy));
    assert_validate_db_name!("foo///", Err(ValidateDbNameError::InvalidRetentionPolicy));
    assert_validate_db_name!("foo?bar", Err(ValidateDbNameError::InvalidChar));
    assert_validate_db_name!("foo#bar", Err(ValidateDbNameError::InvalidChar));
    assert_validate_db_name!("foo@bar/baz", Err(ValidateDbNameError::InvalidChar));
    assert_validate_db_name!("_foo", Err(ValidateDbNameError::InvalidStartChar));
    assert_validate_db_name!("-foo", Err(ValidateDbNameError::InvalidStartChar));
    assert_validate_db_name!("/", Err(ValidateDbNameError::InvalidStartChar));
    assert_validate_db_name!("", Err(ValidateDbNameError::Empty));
}

#[tokio::test]
async fn test_json_output_empty() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(None), QueryFormat::Json)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), "[]");
}

#[tokio::test]
async fn test_json_output_one_record() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(1)), QueryFormat::Json)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), "[{\"a\":1}]");
}

#[tokio::test]
async fn test_json_output_all_empties() {
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(
            make_record_stream_with_sizes(vec![0, 0, 0]),
            QueryFormat::Json,
        )
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), "[]");
}

#[tokio::test]
async fn test_empty_present_mixture() {
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(
            make_record_stream_with_sizes(vec![0, 0, 1, 1, 0, 1, 0]),
            QueryFormat::Json,
        )
        .await
        .unwrap(),
    )
    .await;
    assert_eq!(
        str::from_utf8(bytes.as_ref()).unwrap(),
        "[{\"a\":1},{\"a\":1},{\"a\":1}]"
    );
}
#[tokio::test]
async fn test_json_output_three_records() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(3)), QueryFormat::Json)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        str::from_utf8(bytes.as_ref()).unwrap(),
        "[{\"a\":1},{\"a\":1},{\"a\":1}]"
    );
}
#[tokio::test]
async fn test_json_output_five_records() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(5)), QueryFormat::Json)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        str::from_utf8(bytes.as_ref()).unwrap(),
        "[{\"a\":1},{\"a\":1},{\"a\":1},{\"a\":1},{\"a\":1}]"
    );
}

#[tokio::test]
async fn test_jsonl_output_empty() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(None), QueryFormat::JsonLines)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), "");
}

#[tokio::test]
async fn test_jsonl_output_one_record() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(1)), QueryFormat::JsonLines)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), "{\"a\":1}\n");
}
#[tokio::test]
async fn test_jsonl_output_three_records() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(3)), QueryFormat::JsonLines)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        str::from_utf8(bytes.as_ref()).unwrap(),
        "{\"a\":1}\n{\"a\":1}\n{\"a\":1}\n"
    );
}
#[tokio::test]
async fn test_jsonl_output_five_records() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(5)), QueryFormat::JsonLines)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        str::from_utf8(bytes.as_ref()).unwrap(),
        "{\"a\":1}\n{\"a\":1}\n{\"a\":1}\n{\"a\":1}\n{\"a\":1}\n"
    );
}
#[tokio::test]
async fn test_csv_output_empty() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(None), QueryFormat::Csv)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), "");
}

#[tokio::test]
async fn test_csv_output_one_record() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(1)), QueryFormat::Csv)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), "a\n1\n");
}
#[tokio::test]
async fn test_csv_output_three_records() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(3)), QueryFormat::Csv)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), "a\n1\n1\n1\n");
}
#[tokio::test]
async fn test_csv_output_five_records() {
    // Turn RecordBatches into a Body and then collect into Bytes to assert
    // their validity
    let bytes = read_body_bytes_for_tests(
        record_batch_stream_to_body(make_record_stream(Some(5)), QueryFormat::Csv)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        str::from_utf8(bytes.as_ref()).unwrap(),
        "a\n1\n1\n1\n1\n1\n"
    );
}

#[test]
fn test_basic_auth_token_valid() {
    let token_bytes =
        token_part_as_bytes(
            "PHVzZXJuYW1lPjphcGl2M19Ka2Fsdi1JUEtxSlIyUDdRVDBuMjhnRnBmMWlFd0stZVo3cTZoWHF5enJKdTBrRVBCLVZFODhlR1hUVHo5R0tod0ttMzgtNnFreWtLUGRoTmVkdVM5Zw==")
        .expect("base64 encoded string to be valid");
    let token_string = String::from_utf8_lossy(&token_bytes);
    assert_eq!(
        token_string,
        "apiv3_Jkalv-IPKqJR2P7QT0n28gFpf1iEwK-eZ7q6hXqyzrJu0kEPB-VE88eGXTTz9GKhwKm38-6qkykKPdhNeduS9g"
    );
}

#[test]
fn test_basic_auth_token_invalid() {
    let invalid_token = token_part_as_bytes(
        "YXBpdjNfSmthbHYtSVBLcUpSMlA3UVQwbjI4Z0ZwZjFpRXdLLWVaN3E2aFhxeXpySnUwa0VQQi1WRTg4ZUdYVFR6OUdLaHdLbTM4LTZxa3lrS1BkaE5lZHVTOWc=",
    );
    assert!(matches!(
        invalid_token,
        Err(AuthenticationError::MalformedRequest)
    ));
}

#[test]
fn test_basic_auth_token_should_not_allow_colon_in_username() {
    //  echo -n "foo:bar:$TOKEN" | base64 -w 0
    let invalid_token = token_part_as_bytes(
        "Zm9vOmJhcjphcGl2M19Ka2Fsdi1JUEtxSlIyUDdRVDBuMjhnRnBmMWlFd0stZVo3cTZoWHF5enJKdTBrRVBCLVZFODhlR1hUVHo5R0tod0ttMzgtNnFreWtLUGRoTmVkdVM5Zw==",
    );
    assert!(matches!(
        invalid_token,
        Err(AuthenticationError::MalformedRequest)
    ));
}

fn make_record_stream(records: Option<usize>) -> SendableRecordBatchStream {
    match records {
        None => make_record_stream_with_sizes(vec![]),
        Some(num) => make_record_stream_with_sizes(vec![1; num]),
    }
}

fn make_record_stream_with_sizes(batch_sizes: Vec<usize>) -> SendableRecordBatchStream {
    let batch = record_batch!(("a", Int32, [1])).unwrap();
    let schema = batch.schema();

    // If there are no sizes, return empty stream
    if batch_sizes.is_empty() {
        let stream = futures::stream::iter(Vec::new());
        let adapter = RecordBatchStreamAdapter::new(schema, stream);
        return Box::pin(adapter);
    }

    let batches = batch_sizes
        .into_iter()
        .map(|size| {
            if size == 0 {
                // Create an empty batch
                Ok(RecordBatch::new_empty(Arc::clone(&schema)))
            } else {
                // Create a batch with 'size' rows, all with value 1
                Ok(RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int32Array::from_iter_values(vec![1; size]))],
                )?)
            }
        })
        .collect::<Vec<_>>();

    let stream = futures::stream::iter(batches);
    let adapter = RecordBatchStreamAdapter::new(schema, stream);
    Box::pin(adapter)
}

/// The CSV header comes from the first batch written, even an empty one, so
/// leading empty batches must still produce it.
#[tokio::test]
async fn test_csv_output_leading_empties() {
    for (sizes, expected) in [(vec![0, 0], "a\n"), (vec![0, 0, 1], "a\n1\n")] {
        let resp =
            record_batch_stream_to_body(make_record_stream_with_sizes(sizes), QueryFormat::Csv)
                .await
                .unwrap();
        let bytes = read_body_bytes_for_tests(resp).await;
        assert_eq!(str::from_utf8(bytes.as_ref()).unwrap(), expected);
    }
}

/// Stream of `batch_sizes` batches followed by a `ResourcesExhausted` error.
fn failing_record_stream(batch_sizes: Vec<usize>) -> SendableRecordBatchStream {
    let stream = make_record_stream_with_sizes(batch_sizes);
    let schema = stream.schema();
    let err = DataFusionError::ResourcesExhausted("test".into());
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        stream.chain(futures::stream::iter([Err(err)])),
    ))
}

/// A streaming body commits a 200, so an error that comes before the first rows
/// must be returned before the body exists, where it can still set the status.
#[tokio::test]
async fn test_streaming_error_before_first_rows_sets_status() {
    for format in [QueryFormat::Csv, QueryFormat::Json, QueryFormat::JsonLines] {
        for sizes in [vec![], vec![0, 0]] {
            let Err(err) =
                record_batch_stream_to_body(failing_record_stream(sizes.clone()), format).await
            else {
                panic!("{format:?} {sizes:?}: expected an error before the body");
            };
            assert_eq!(err.into_response().status(), StatusCode::TOO_MANY_REQUESTS);
        }
    }
}

/// After the first rows the status is committed; the error must still abort
/// the body rather than end it cleanly.
#[tokio::test]
async fn test_streaming_error_after_first_rows_aborts_body() {
    for format in [QueryFormat::Csv, QueryFormat::Json, QueryFormat::JsonLines] {
        let Ok(resp) = record_batch_stream_to_body(failing_record_stream(vec![0, 1]), format).await
        else {
            panic!("{format:?}: rows came first, so the error belongs in the body");
        };
        assert!(resp.collect().await.is_err(), "{format:?}");
    }
}

#[test]
fn test_client_ip_extraction_from_socket_address() {
    use hyper::Request;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    // Create a request with socket address in extensions
    let mut req = Request::builder()
        .uri("http://example.com/api/v3/write_lp?db=test")
        .body(())
        .unwrap();

    let socket_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 100)), 8080);
    req.extensions_mut().insert(Some(socket_addr));

    // Extract client IP - should get socket address since no headers
    let client_ip = extract_client_ip(&req);

    assert_eq!(client_ip, Some("192.168.1.100".to_string()));
}

#[test]
fn test_client_ip_extraction_prefers_headers_over_socket() {
    use hyper::Request;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    // Create a request with both headers and socket address
    let mut req = Request::builder()
        .uri("http://example.com/api/v3/write_lp?db=test")
        .header("x-forwarded-for", "10.0.0.1")
        .body(())
        .unwrap();

    let socket_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 100)), 8080);
    req.extensions_mut().insert(Some(socket_addr));

    // Extract client IP - should prefer header over socket
    let client_ip = extract_client_ip(&req);

    assert_eq!(client_ip, Some("10.0.0.1".to_string()));
}

#[test]
fn test_extract_db_from_query_param() {
    // Test with valid db parameter
    let uri = Uri::try_from("http://example.com/api/v3/write?db=mydb").unwrap();
    assert_eq!(extract_db_from_query_param(&uri), Some("mydb".to_string()));

    // Test with db parameter among other parameters
    let uri = Uri::try_from("http://example.com/api/v3/write?foo=bar&db=testdb&baz=qux").unwrap();
    assert_eq!(
        extract_db_from_query_param(&uri),
        Some("testdb".to_string())
    );

    // Test with empty db parameter
    let uri = Uri::try_from("http://example.com/api/v3/write?db=").unwrap();
    assert_eq!(extract_db_from_query_param(&uri), Some("".to_string()));

    // Test without db parameter
    let uri = Uri::try_from("http://example.com/api/v3/write?foo=bar").unwrap();
    assert_eq!(extract_db_from_query_param(&uri), None);

    // Test with no query parameters
    let uri = Uri::try_from("http://example.com/api/v3/write").unwrap();
    assert_eq!(extract_db_from_query_param(&uri), None);

    // Test with URL encoded db name
    let uri = Uri::try_from("http://example.com/api/v3/write?db=my%20database").unwrap();
    assert_eq!(
        extract_db_from_query_param(&uri),
        Some("my database".to_string())
    );

    // Test with special characters in db name
    let uri = Uri::try_from("http://example.com/api/v3/write?db=db-name_123").unwrap();
    assert_eq!(
        extract_db_from_query_param(&uri),
        Some("db-name_123".to_string())
    );

    // Test with multiple db parameters (should return first one)
    let uri = Uri::try_from("http://example.com/api/v3/write?db=first&db=second").unwrap();
    assert_eq!(extract_db_from_query_param(&uri), Some("first".to_string()));
}

#[test]
fn test_extract_client_ip() {
    // Test with x-forwarded-for header (single IP)
    let req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .header("x-forwarded-for", "192.168.1.100")
        .body("")
        .unwrap();
    assert_eq!(extract_client_ip(&req), Some("192.168.1.100".to_string()));

    // Test with x-forwarded-for header (multiple IPs, should take first)
    let req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .header("x-forwarded-for", "10.0.0.1, 172.16.0.1, 192.168.1.1")
        .body("")
        .unwrap();
    assert_eq!(extract_client_ip(&req), Some("10.0.0.1".to_string()));

    // Test with x-forwarded-for header with spaces
    let req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .header("x-forwarded-for", "  10.0.0.1  ,  172.16.0.1  ")
        .body("")
        .unwrap();
    assert_eq!(extract_client_ip(&req), Some("10.0.0.1".to_string()));

    // Test with x-real-ip header
    let req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .header("x-real-ip", "192.168.1.50")
        .body("")
        .unwrap();
    assert_eq!(extract_client_ip(&req), Some("192.168.1.50".to_string()));

    // Test with both headers (x-forwarded-for takes precedence)
    let req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .header("x-forwarded-for", "10.0.0.1")
        .header("x-real-ip", "192.168.1.50")
        .body("")
        .unwrap();
    assert_eq!(extract_client_ip(&req), Some("10.0.0.1".to_string()));

    // Test with socket address in extensions (IPv4)
    let mut req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .body("")
        .unwrap();
    let socket_addr = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
        8080,
    ));
    req.extensions_mut().insert(socket_addr);
    assert_eq!(extract_client_ip(&req), Some("127.0.0.1".to_string()));

    // Test with socket address in extensions (IPv6)
    let mut req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .body("")
        .unwrap();
    let socket_addr = Some(SocketAddr::new(
        IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0, 1)),
        8080,
    ));
    req.extensions_mut().insert(socket_addr);
    assert_eq!(extract_client_ip(&req), Some("::1".to_string()));

    // Test with None socket address in extensions
    let mut req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .body("")
        .unwrap();
    let socket_addr: Option<SocketAddr> = None;
    req.extensions_mut().insert(socket_addr);
    assert_eq!(extract_client_ip(&req), Some("unknown".to_string()));

    // Test with no headers and no socket address
    let req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .body("")
        .unwrap();
    assert_eq!(extract_client_ip(&req), None);

    // Test header precedence: x-forwarded-for > x-real-ip > socket
    let mut req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .header("x-forwarded-for", "10.0.0.1")
        .header("x-real-ip", "192.168.1.50")
        .body("")
        .unwrap();
    let socket_addr = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
        8080,
    ));
    req.extensions_mut().insert(socket_addr);
    assert_eq!(extract_client_ip(&req), Some("10.0.0.1".to_string()));

    // Test with empty x-forwarded-for header
    let req = Request::builder()
        .uri("http://example.com/api/v3/write")
        .header("x-forwarded-for", "")
        .body("")
        .unwrap();
    // Should return empty string since the header exists but is empty
    assert_eq!(extract_client_ip(&req), Some("".to_string()));
}

#[test]
fn test_truncate_for_logging_utf8() {
    // "中国" is 6 bytes (each Chinese character is 3 bytes in UTF-8)
    let s = "中国";
    assert_eq!(s.len(), 6);

    // max_len = 1 falls in the middle of first character, should return empty string
    assert_eq!(truncate_for_logging(s, 1), "");
}

#[test]
fn catalog_error_status_codes_for_an_unreachable_query_group_member() {
    use influxdb3_catalog::CatalogError;
    use influxdb3_id::QueryGroupId;

    // A member that advertises no address is bad input on the request.
    assert_eq!(
        super::IntoResponse::into_response(CatalogError::QueryGroupMemberNotConnectable {
            node_id: "query-node-0".into(),
        })
        .status(),
        StatusCode::BAD_REQUEST,
    );
    // Clearing the address conflicts with the node's current membership, so it
    // answers 409 beside the other node-state conflicts.
    assert_eq!(
        super::IntoResponse::into_response(CatalogError::NodeConnInfoRequiredInQueryGroup {
            node_id: "query-node-0".into(),
            query_group_name: "analytics".into(),
            query_group_id: QueryGroupId::new(1),
        })
        .status(),
        StatusCode::CONFLICT,
    );
}

#[tokio::test]
async fn the_errors_of_a_query_have_their_status() {
    for (error, expected) in [
        (QueryError::Invalid("no".into()), StatusCode::BAD_REQUEST),
        (QueryError::NotFound("no".into()), StatusCode::NOT_FOUND),
        (
            QueryError::Busy("no".into()),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            QueryError::Unavailable("no".into()),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            QueryError::Limit("no".into()),
            StatusCode::TOO_MANY_REQUESTS,
        ),
        (
            QueryError::Failed("no".into()),
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ] {
        // The same error in the stream of a query has the same status.
        let in_stream = DataFusionError::External(Box::new(error.clone()));
        assert_eq!(datafusion_error_status_code(&in_stream), expected);
        assert_eq!(Error::Query(error).into_response().status(), expected);
    }
}

#[tokio::test]
async fn the_errors_of_the_log_have_their_status() {
    use influxdb3_catalog::CatalogError;
    use influxdb3_catalog::object_store::ObjectStoreCatalogError;

    for (error, expected) in [
        (LogError::NoLeader, StatusCode::SERVICE_UNAVAILABLE),
        (
            LogError::Unknown("no".into()),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (LogError::Invalid("no".into()), StatusCode::BAD_REQUEST),
    ] {
        let write = Error::WriteBuffer(WriteBufferError::AnyhowError(anyhow::Error::new(error)));
        let response = write.into_response();
        assert_eq!(response.status(), expected);
        assert_eq!(
            response.headers().contains_key(hyper::header::RETRY_AFTER),
            expected == StatusCode::SERVICE_UNAVAILABLE
        );
    }
    // The catalog keeps its changes in the log, and it wraps the error of the log.
    let error = object_store::Error::Generic {
        store: "log",
        source: Box::new(LogError::NoLeader),
    };
    let error = CatalogError::ObjectStore(ObjectStoreCatalogError::ObjectStore(error));
    let response = Error::Catalog(error).into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

// A full WAL buffer is saturation. The status 429 tells the client to wait and to try again.
#[tokio::test]
async fn test_write_api_error_wal_buffer_full_maps_to_429() {
    let err = Error::WriteBuffer(influxdb3_write::write_buffer::Error::WalError(
        influxdb3_wal::Error::BufferFull(100_000),
    ));
    let response = super::IntoResponse::into_response(err);

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[test]
fn resources_exhausted_is_too_many_requests() {
    let exhausted = || DataFusionError::ResourcesExhausted("no budget".into());
    assert_eq!(
        datafusion_error_status_code(&exhausted()),
        StatusCode::TOO_MANY_REQUESTS
    );
    // Errors raised inside a scan reach the handler wrapped in context.
    let wrapped = DataFusionError::Context("scan".into(), Box::new(exhausted()));
    assert_eq!(
        datafusion_error_status_code(&wrapped),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        Error::Datafusion(exhausted()).into_response().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn query_timeout_maps_to_gateway_timeout() {
    let timed_out = crate::query_control::TimedOut(std::time::Duration::from_millis(1500));
    let err = Error::QueryFailed(Box::new(Error::QueryTimeout(timed_out)));
    let response = err.into_response();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);

    let body = read_body_bytes_for_tests(response.into_body()).await;
    assert_eq!(
        str::from_utf8(body.as_ref()).unwrap(),
        "the query reached the maximum duration of 1s 500ms"
    );
}

/// The wrapper for a failed query does not change the response of the inner error.
#[tokio::test]
async fn query_failed_keeps_the_response_of_the_inner_error() {
    let err = Error::QueryFailed(Box::new(Error::Datafusion(DataFusionError::Plan(
        "bad plan".into(),
    ))));
    assert_eq!(
        err.to_string(),
        "datafusion error: Error during planning: bad plan"
    );
    let response = err.into_response();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = read_body_bytes_for_tests(response.into_body()).await;
    assert_eq!(
        str::from_utf8(body.as_ref()).unwrap(),
        "Error during planning: bad plan"
    );
}

#[test]
fn not_supported_maps_to_bad_request() {
    let err = Error::NotSupported("explicit schema mode");
    assert_eq!(err.to_string(), "explicit schema mode is not supported");
    assert_eq!(err.into_response().status(), StatusCode::BAD_REQUEST);
}

/// From the fork. The data-plane routes do not need an admin token. All other routes,
/// also unknown routes, need one.
#[test]
fn test_route_requires_admin() {
    use super::route_requires_admin;
    use hyper::Method;

    for (method, path) in [
        (Method::POST, "/api/v3/write_lp"),
        (Method::GET, "/api/v3/query_sql"),
        (Method::POST, "/api/v3/query_sql"),
        (Method::GET, "/api/v3/query_influxql"),
        (Method::POST, "/api/v3/query_influxql"),
        (Method::GET, "/health"),
        (Method::GET, "/ready"),
        (Method::GET, "/ping"),
        (Method::GET, "/metrics"),
        (Method::GET, "/api/v3/configure/database"),
    ] {
        assert!(!route_requires_admin(&method, path), "{method} {path}");
    }

    for (method, path) in [
        (Method::POST, "/api/v3/configure/database"),
        (Method::PUT, "/api/v3/configure/database"),
        (Method::DELETE, "/api/v3/configure/database"),
        (Method::POST, "/api/v3/configure/database/retention_period"),
        (Method::POST, "/api/v3/configure/table"),
        (Method::DELETE, "/api/v3/configure/table"),
        (Method::POST, "/api/v3/configure/last_cache"),
        (Method::POST, "/api/v3/configure/distinct_cache"),
        (Method::POST, "/api/v3/configure/token"),
        (Method::DELETE, "/api/v3/configure/token"),
        (Method::POST, "/api/v3/configure/token/named_admin"),
        (Method::POST, "/api/v3/configure/token/admin/regenerate"),
        (Method::GET, "/api/v3/something_new"),
        (Method::POST, "/write"),
        (Method::GET, "/query"),
    ] {
        assert!(route_requires_admin(&method, path), "{method} {path}");
    }
}

#[test]
fn test_validate_auth_header() {
    use super::validate_auth_header;

    for value in ["Bearer abc", "Token abc"] {
        assert_eq!(
            validate_auth_header(HeaderValue::from_static(value)).unwrap(),
            b"abc"
        );
    }
    for value in ["abc", "Bearer", "Bearer a b", "Digest abc"] {
        assert!(matches!(
            validate_auth_header(HeaderValue::from_static(value)),
            Err(AuthenticationError::MalformedRequest)
        ));
    }
}

#[test]
fn the_metrics_have_no_product_name_of_upstream_and_keep_their_labels_and_values() {
    let registry = metric::Registry::new();
    for (name, value) in [
        ("influxdb3_cache_hits", 1),
        ("influxdb_iox_queries", 2),
        ("taktlog_rows", 3),
    ] {
        registry
            .register_metric::<metric::U64Counter>(name, "text about influxdb3_cache_hits")
            .recorder(&[("source", "influxdb_iox_queries")])
            .inc(value);
    }
    let text = String::from_utf8(super::encode_metrics(&registry)).unwrap();
    for line in [
        "# HELP upstream_cache_hits_total text about influxdb3_cache_hits",
        "# TYPE upstream_iox_queries_total counter",
        "upstream_cache_hits_total{source=\"influxdb_iox_queries\"} 1",
        "upstream_iox_queries_total{source=\"influxdb_iox_queries\"} 2",
        "taktlog_rows_total{source=\"influxdb_iox_queries\"} 3",
        "# EOF",
    ] {
        assert!(text.lines().any(|found| found == line), "{line}\n{text}");
    }
    assert!(!text.lines().any(|line| line.starts_with("influx")));
}
