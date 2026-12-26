// New in taktlog. This file has no upstream source.
//! Authentication and the permissions of a token for one database.

use taktlog_server::serve_admin_token_recovery_endpoint;
use arrow_array::RecordBatch;
use arrow_flight::error::FlightError;
use futures::TryStreamExt;
use reqwest::StatusCode;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::write_one_cpu_row;
use crate::common::{
    PROBE_PATHS, ServerOptions, TestServer, bind_listener, build_server, flight_ticket, http_client,
};

pub(super) fn auth_options() -> ServerOptions {
    ServerOptions {
        auth: true,
        paths_without_authz: PROBE_PATHS,
        ..Default::default()
    }
}

/// Makes the first admin token. This route needs no token.
pub(super) async fn create_admin_token(server: &TestServer) -> String {
    let response = http_client()
        .post(server.path("/api/v3/configure/token/admin"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let body: Value = response.json().await.unwrap();
    body["token"].as_str().expect("a token").to_string()
}

/// Makes a token with `actions` on the database `db`.
pub(super) async fn create_database_token(
    server: &TestServer,
    admin_token: &str,
    name: &str,
    db: &str,
    actions: &[&str],
) -> String {
    let response = http_client()
        .post(server.path("/api/v3/configure/token"))
        .bearer_auth(admin_token)
        .json(&json!({
            "token_name": name,
            "permissions": [{
                "resource_type": "db",
                "resource_names": [db],
                "actions": actions,
            }],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let body: Value = response.json().await.unwrap();
    body["token"].as_str().expect("a token").to_string()
}

fn flight_code(error: FlightError) -> tonic::Code {
    match error {
        FlightError::Tonic(status) => status.code(),
        other => panic!("not a gRPC status: {other}"),
    }
}

/// Runs a query over Flight. Returns the number of rows or the gRPC code of the error.
async fn flight_rows(
    server: &TestServer,
    token: Option<&str>,
    db: &str,
) -> Result<usize, tonic::Code> {
    let mut client = server.flight_client(token).await;
    let stream = client
        .do_get(flight_ticket(db, "select * from cpu", "sql"))
        .await
        .map_err(flight_code)?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(flight_code)?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
}

#[tokio::test]
async fn requests_without_a_valid_token_are_refused() {
    let server = TestServer::start_with(auth_options()).await;
    let admin_token = create_admin_token(&server).await;
    write_one_cpu_row(&server, "foo", Some(&admin_token)).await;

    // No token.
    let response = server.write_lp("foo", "cpu,host=a val=1i 124", None).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.text().await.unwrap(),
        r#"{"error": "the request was not authenticated"}"#
    );
    let response = server
        .query_sql("foo", "select * from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = server
        .query_influxql("foo", "select * from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        server.get("/api/v3/configure/database?format=json").await.0,
        StatusCode::UNAUTHORIZED
    );
    // An unknown route does not show that it is unknown.
    assert_eq!(
        server.get("/api/v3/no_such_route").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        flight_rows(&server, None, "foo").await,
        Err(tonic::Code::Unauthenticated)
    );

    // A token that the server does not know.
    let wrong_token = "apiv3_this_token_does_not_exist";
    let response = server
        .write_lp("foo", "cpu,host=a val=1i 124", Some(wrong_token))
        .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = server
        .query_sql("foo", "select * from cpu", "json", Some(wrong_token))
        .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        flight_rows(&server, Some(wrong_token), "foo").await,
        Err(tonic::Code::Unauthenticated)
    );

    // A header that has not the form `<scheme> <token>`.
    let response = http_client()
        .get(server.path("/api/v3/query_sql"))
        .query(&[("db", "foo"), ("q", "select * from cpu")])
        .header("authorization", admin_token.as_str())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    // The probe paths are in the list of the paths without a token.
    for path in PROBE_PATHS {
        assert_eq!(server.get(path).await.0, StatusCode::OK, "{path}");
    }
}

/// A path is open without a token only if the caller of `serve` lists it.
#[tokio::test]
async fn probe_paths_need_a_token_if_they_are_not_listed() {
    let server = TestServer::start_with(ServerOptions {
        auth: true,
        paths_without_authz: &["/health"],
        ..Default::default()
    })
    .await;
    let admin_token = create_admin_token(&server).await;

    assert_eq!(server.get("/health").await.0, StatusCode::OK);
    assert_eq!(server.get("/ready").await.0, StatusCode::UNAUTHORIZED);
    assert_eq!(server.get("/metrics").await.0, StatusCode::UNAUTHORIZED);

    let response = http_client()
        .get(server.path("/ready"))
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn admin_token_can_use_all_routes() {
    let server = TestServer::start_with(auth_options()).await;
    let admin_token = create_admin_token(&server).await;
    let token = Some(admin_token.as_str());

    write_one_cpu_row(&server, "foo", token).await;

    let response = server
        .query_sql("foo", "select val from cpu", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), r#"[{"val":1}]"#);

    let response = server
        .query_influxql("foo", "select val from cpu", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = server
        .query_influxql("", "show databases", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::OK);

    // The three forms of the header.
    use base64::Engine as _;
    let basic = base64::engine::general_purpose::STANDARD.encode(format!("user:{admin_token}"));
    for header in [
        format!("Bearer {admin_token}"),
        format!("Token {admin_token}"),
        format!("Basic {basic}"),
    ] {
        let response = http_client()
            .get(server.path("/api/v3/configure/database"))
            .query(&[("format", "json")])
            .header("authorization", header)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    let response = http_client()
        .post(server.path("/api/v3/configure/database"))
        .bearer_auth(&admin_token)
        .json(&json!({"db": "bar"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    assert_eq!(flight_rows(&server, token, "foo").await, Ok(1));

    // A removed route is unknown, also for an admin.
    let response = http_client()
        .post(server.path("/api/v2/write?bucket=foo"))
        .bearer_auth(&admin_token)
        .body("cpu val=1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // A second admin token cannot come from the route without a token.
    let response = http_client()
        .post(server.path("/api/v3/configure/token/admin"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);

    // A named admin token works as an admin token.
    let response = http_client()
        .post(server.path("/api/v3/configure/token/named_admin"))
        .bearer_auth(&admin_token)
        .json(&json!({"token_name": "second_admin"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let body: Value = response.json().await.unwrap();
    let second_admin = body["token"].as_str().unwrap().to_string();
    write_one_cpu_row(&server, "bar", Some(&second_admin)).await;

    // After its deletion the token is unknown.
    let response = http_client()
        .delete(server.path("/api/v3/configure/token"))
        .query(&[("token_name", "second_admin")])
        .bearer_auth(&admin_token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = server
        .write_lp("bar", "cpu,host=a val=1i 125", Some(&second_admin))
        .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn read_token_for_one_database() {
    let server = TestServer::start_with(auth_options()).await;
    let admin_token = create_admin_token(&server).await;
    write_one_cpu_row(&server, "foo", Some(&admin_token)).await;
    write_one_cpu_row(&server, "bar", Some(&admin_token)).await;

    let reader = create_database_token(&server, &admin_token, "foo_reader", "foo", &["read"]).await;
    let token = Some(reader.as_str());

    // The token can query its database.
    let response = server
        .query_sql("foo", "select val from cpu", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), r#"[{"val":1}]"#);
    let response = server
        .query_influxql("foo", "select val from cpu", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(flight_rows(&server, token, "foo").await, Ok(1));

    // The token cannot list all databases, with or without the name of its database.
    for db in ["foo", ""] {
        let response = server
            .query_influxql(db, "show databases", "json", token)
            .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "db={db:?}");
        let body = response.text().await.unwrap();
        assert!(!body.contains("bar"), "{body}");
    }
    let response = server
        .query_influxql("foo", "show databases", "json", Some(&admin_token))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert!(body.contains("foo") && body.contains("bar"), "{body}");

    // The token cannot write, also not to its database.
    let response = server.write_lp("foo", "cpu,host=a val=2i 124", token).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = server
        .write_lp("new_db", "cpu,host=a val=2i 124", token)
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(server.node.catalog.db_schema("new_db").is_none());

    // The token cannot query a different database.
    let response = server
        .query_sql("bar", "select val from cpu", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = server
        .query_influxql("bar", "select val from cpu", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    // The database in the statement counts, not only the parameter.
    let response = server
        .query_influxql("", "select val from bar.autogen.cpu", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        flight_rows(&server, token, "bar").await,
        Err(tonic::Code::PermissionDenied)
    );
    // A database that does not exist gives the same answer as a database without a grant.
    let response = server
        .query_sql("no_such_db", "select 1", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // Statements and routes for all databases need a grant for all databases.
    let response = server
        .query_influxql("", "show databases", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = http_client()
        .get(server.path("/api/v3/configure/database"))
        .query(&[("format", "json")])
        .bearer_auth(&reader)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // The token cannot call a configuration route.
    let response = http_client()
        .post(server.path("/api/v3/configure/database"))
        .bearer_auth(&reader)
        .json(&json!({"db": "baz"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(server.node.catalog.db_schema("baz").is_none());
    let response = http_client()
        .post(server.path("/api/v3/configure/token"))
        .bearer_auth(&reader)
        .json(&json!({
            "token_name": "more",
            "permissions": [{"resource_type": "db", "resource_names": ["bar"], "actions": ["read"]}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = http_client()
        .delete(server.path("/api/v3/configure/table"))
        .query(&[("db", "foo"), ("table", "cpu")])
        .bearer_auth(&reader)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // An unknown route is for admins only. The token does not learn that it is unknown.
    let response = http_client()
        .get(server.path("/api/v3/no_such_route"))
        .bearer_auth(&reader)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn write_token_for_one_database() {
    let server = TestServer::start_with(auth_options()).await;
    let admin_token = create_admin_token(&server).await;
    write_one_cpu_row(&server, "foo", Some(&admin_token)).await;
    write_one_cpu_row(&server, "bar", Some(&admin_token)).await;

    let writer =
        create_database_token(&server, &admin_token, "foo_writer", "foo", &["write"]).await;
    let token = Some(writer.as_str());

    let response = server.write_lp("foo", "cpu,host=a val=2i 124", token).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = server.write_lp("bar", "cpu,host=a val=2i 124", token).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = server
        .query_sql("foo", "select val from cpu", "json", token)
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // Token requests that the catalog refuses.
    for body in [
        // The database does not exist.
        json!({"token_name": "t1", "permissions": [{"resource_type": "db", "resource_names": ["no_such_db"], "actions": ["read"]}]}),
        // The resource type `*` is only for admin tokens.
        json!({"token_name": "t2", "permissions": [{"resource_type": "*", "resource_names": ["*"], "actions": ["read"]}]}),
        // The action is unknown.
        json!({"token_name": "t3", "permissions": [{"resource_type": "db", "resource_names": ["foo"], "actions": ["fly"]}]}),
    ] {
        let response = http_client()
            .post(server.path("/api/v3/configure/token"))
            .bearer_auth(&admin_token)
            .json(&body)
            .send()
            .await
            .unwrap();
        assert!(
            !response.status().is_success(),
            "{body} got {}",
            response.status()
        );
    }

    // A second token with the same name is a conflict.
    let response = http_client()
        .post(server.path("/api/v3/configure/token"))
        .bearer_auth(&admin_token)
        .json(&json!({
            "token_name": "foo_writer",
            "permissions": [{"resource_type": "db", "resource_names": ["foo"], "actions": ["read"]}],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

/// The recovery endpoint makes a new admin token without a token. Then it stops.
#[tokio::test]
async fn admin_token_recovery_endpoint() {
    let server = TestServer::start_with(auth_options()).await;
    let old_admin_token = create_admin_token(&server).await;

    let recovery_listener = bind_listener().await;
    let recovery_url = format!("http://{}", recovery_listener.local_addr().unwrap());
    let recovery_server = build_server(&server.node, &auth_options(), recovery_listener);
    let recovery_task = tokio::spawn(serve_admin_token_recovery_endpoint(
        recovery_server,
        CancellationToken::new(),
    ));

    // The endpoint has only the one route.
    let response = http_client()
        .get(format!(
            "{recovery_url}/api/v3/configure/database?format=json"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let response = http_client()
        .post(format!(
            "{recovery_url}/api/v3/configure/token/admin/regenerate"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let body: Value = response.json().await.unwrap();
    let new_admin_token = body["token"].as_str().unwrap().to_string();
    assert_ne!(new_admin_token, old_admin_token);

    // The endpoint stops after the first new token.
    tokio::time::timeout(std::time::Duration::from_secs(5), recovery_task)
        .await
        .expect("the recovery endpoint stops")
        .unwrap()
        .unwrap();

    // The main server knows the new token and not the old token.
    let response = server
        .write_lp("foo", "cpu,host=a val=1i 123", Some(&old_admin_token))
        .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    write_one_cpu_row(&server, "foo", Some(&new_admin_token)).await;
}

/// The server must not keep a large body of a client without a token in memory.
#[tokio::test]
async fn a_body_above_the_limit_is_refused_before_the_token_check() {
    let server = TestServer::start_with(ServerOptions {
        max_request_bytes: 1_000,
        ..auth_options()
    })
    .await;

    // No token: a small body gets 401, a large body gets 413.
    let response = server.write_lp("foo", "cpu,host=a val=1i 123", None).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let large = "cpu,host=a val=1i 123\n".repeat(100);
    assert!(large.len() > 1_000);
    let response = server.write_lp("foo", &large, None).await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // The limit is the same with a token, and nothing of the body is in the database.
    let admin_token = create_admin_token(&server).await;
    let response = server.write_lp("foo", &large, Some(&admin_token)).await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(server.node.catalog.db_schema("foo").is_none());
    let response = server
        .write_lp("foo", "cpu,host=a val=1i 123", Some(&admin_token))
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}
