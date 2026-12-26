// New in taktlog. This file has no upstream source.
//! The FlightSQL metadata calls (`GetCatalogs`, `GetDbSchemas`, `GetTables`, and the others).
//!
//! A client tool uses these calls to show the schemas and the tables of a database. Each call
//! has two steps: `GetFlightInfo` gives a ticket, and `DoGet` gives the rows for the ticket.

use arrow_array::{RecordBatch, StringArray};
use arrow_flight::error::FlightError;
use arrow_flight::sql::{
    Any, CommandGetCatalogs, CommandGetCrossReference, CommandGetDbSchemas, CommandGetExportedKeys,
    CommandGetImportedKeys, CommandGetPrimaryKeys, CommandGetSqlInfo, CommandGetTableTypes,
    CommandGetTables, CommandGetXdbcTypeInfo, ProstMessageExt,
};
use arrow_flight::{FlightClient, FlightDescriptor};
use futures::TryStreamExt;
use prost::Message;

use super::auth::{auth_options, create_admin_token, create_database_token};
use super::write_one_cpu_row;
use crate::common::TestServer;

/// One metadata call: its name and its command.
type MetadataCall = (&'static str, Any);

/// All metadata calls of FlightSQL that the server has.
fn metadata_calls() -> Vec<MetadataCall> {
    let key_target = |table: &str| (None::<String>, None::<String>, table.to_string());
    let (catalog, db_schema, table) = key_target("cpu");
    vec![
        ("GetCatalogs", CommandGetCatalogs {}.as_any()),
        (
            "GetDbSchemas",
            CommandGetDbSchemas {
                catalog: None,
                db_schema_filter_pattern: None,
            }
            .as_any(),
        ),
        (
            "GetTables",
            CommandGetTables {
                catalog: None,
                db_schema_filter_pattern: None,
                table_name_filter_pattern: None,
                table_types: vec![],
                include_schema: true,
            }
            .as_any(),
        ),
        ("GetTableTypes", CommandGetTableTypes {}.as_any()),
        ("GetSqlInfo", CommandGetSqlInfo { info: vec![] }.as_any()),
        (
            "GetXdbcTypeInfo",
            CommandGetXdbcTypeInfo { data_type: None }.as_any(),
        ),
        (
            "GetPrimaryKeys",
            CommandGetPrimaryKeys {
                catalog: catalog.clone(),
                db_schema: db_schema.clone(),
                table: table.clone(),
            }
            .as_any(),
        ),
        (
            "GetExportedKeys",
            CommandGetExportedKeys {
                catalog: catalog.clone(),
                db_schema: db_schema.clone(),
                table: table.clone(),
            }
            .as_any(),
        ),
        (
            "GetImportedKeys",
            CommandGetImportedKeys {
                catalog: catalog.clone(),
                db_schema: db_schema.clone(),
                table: table.clone(),
            }
            .as_any(),
        ),
        (
            "GetCrossReference",
            CommandGetCrossReference {
                pk_catalog: catalog.clone(),
                pk_db_schema: db_schema.clone(),
                pk_table: table.clone(),
                fk_catalog: catalog,
                fk_db_schema: db_schema,
                fk_table: table,
            }
            .as_any(),
        ),
    ]
}

fn flight_code(error: FlightError) -> tonic::Code {
    match error {
        FlightError::Tonic(status) => status.code(),
        other => panic!("not a gRPC status: {other}"),
    }
}

/// Makes a Flight client that sends the database and the token with each request.
async fn client_for(server: &TestServer, db: &str, token: Option<&str>) -> FlightClient {
    let mut client = server.flight_client(token).await;
    client.add_header("database", db).unwrap();
    client
}

/// Runs the two steps of a metadata call. Returns the rows or the gRPC code of the error.
async fn run_call(
    client: &mut FlightClient,
    command: &Any,
) -> Result<Vec<RecordBatch>, tonic::Code> {
    let descriptor = FlightDescriptor::new_cmd(command.encode_to_vec());
    let info = client
        .get_flight_info(descriptor)
        .await
        .map_err(flight_code)?;
    let mut batches = Vec::new();
    for endpoint in info.endpoint {
        let ticket = endpoint.ticket.expect("a ticket");
        let stream = client.do_get(ticket).await.map_err(flight_code)?;
        let mut part: Vec<RecordBatch> = stream.try_collect().await.map_err(flight_code)?;
        batches.append(&mut part);
    }
    Ok(batches)
}

/// Returns the values of a text column of a metadata result.
fn text_column(batches: &[RecordBatch], name: &str) -> Vec<String> {
    let mut values = Vec::new();
    for batch in batches {
        let column = batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("the result has no column {name}"));
        let column = arrow::compute::cast(column, &arrow_schema::DataType::Utf8).unwrap();
        let column = column.as_any().downcast_ref::<StringArray>().unwrap();
        values.extend(column.iter().flatten().map(str::to_string));
    }
    values
}

/// Checks the content of the results that name the objects of the database `foo`.
async fn assert_metadata_of_foo(client: &mut FlightClient) {
    let calls = metadata_calls();
    let command = |name: &str| {
        let (_, command) = calls.iter().find(|(call, _)| *call == name).unwrap();
        command.clone()
    };

    let catalogs = run_call(client, &command("GetCatalogs")).await.unwrap();
    assert_eq!(text_column(&catalogs, "catalog_name"), ["public"]);

    let schemas = run_call(client, &command("GetDbSchemas")).await.unwrap();
    let schema_names = text_column(&schemas, "db_schema_name");
    for expected in ["iox", "information_schema"] {
        assert!(
            schema_names.iter().any(|name| name == expected),
            "{schema_names:?}"
        );
    }

    let tables = run_call(client, &command("GetTables")).await.unwrap();
    let table_names = text_column(&tables, "table_name");
    assert!(
        table_names.iter().any(|name| name == "cpu"),
        "{table_names:?}"
    );
    // The table of the other database is not in the result.
    assert!(
        !table_names.iter().any(|name| name == "only_in_bar"),
        "{table_names:?}"
    );

    let table_types = run_call(client, &command("GetTableTypes")).await.unwrap();
    assert!(
        text_column(&table_types, "table_type")
            .iter()
            .any(|table_type| table_type == "BASE TABLE")
    );
}

#[tokio::test]
async fn flight_sql_metadata_calls_answer_without_auth() {
    let server = TestServer::start().await;
    write_one_cpu_row(&server, "foo", None).await;

    let mut client = client_for(&server, "foo", None).await;
    for (name, command) in metadata_calls() {
        let result = run_call(&mut client, &command).await;
        assert!(result.is_ok(), "{name}: {result:?}");
    }
    assert_metadata_of_foo(&mut client).await;
}

#[tokio::test]
async fn flight_sql_metadata_calls_answer_for_a_token_that_can_read_the_database() {
    let server = TestServer::start_with(auth_options()).await;
    let admin_token = create_admin_token(&server).await;
    write_one_cpu_row(&server, "foo", Some(&admin_token)).await;
    let response = server
        .write_lp("bar", "only_in_bar,host=a val=1i 123", Some(&admin_token))
        .await;
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);

    let reader = create_database_token(&server, &admin_token, "foo_reader", "foo", &["read"]).await;
    let writer =
        create_database_token(&server, &admin_token, "foo_writer", "foo", &["write"]).await;

    // The admin token and the token with the read right get each result.
    for token in [admin_token.as_str(), reader.as_str()] {
        let mut client = client_for(&server, "foo", Some(token)).await;
        for (name, command) in metadata_calls() {
            let result = run_call(&mut client, &command).await;
            assert!(result.is_ok(), "{name}: {result:?}");
        }
        assert_metadata_of_foo(&mut client).await;
    }

    for (name, command) in metadata_calls() {
        // The token of `foo` gets no metadata of a different database.
        let mut client = client_for(&server, "bar", Some(&reader)).await;
        assert_eq!(
            run_call(&mut client, &command).await.err(),
            Some(tonic::Code::PermissionDenied),
            "{name}: a different database"
        );
        // A database that does not exist gives the same answer as a database without a grant.
        let mut client = client_for(&server, "no_such_db", Some(&reader)).await;
        assert_eq!(
            run_call(&mut client, &command).await.err(),
            Some(tonic::Code::PermissionDenied),
            "{name}: a database that does not exist"
        );
        // The write right does not include the read of the schema.
        let mut client = client_for(&server, "foo", Some(&writer)).await;
        assert_eq!(
            run_call(&mut client, &command).await.err(),
            Some(tonic::Code::PermissionDenied),
            "{name}: a token with the write right only"
        );
        // An unknown token gives the same answer as for a query.
        let mut client = client_for(&server, "foo", Some("apiv3_not_a_token")).await;
        assert_eq!(
            run_call(&mut client, &command).await.err(),
            Some(tonic::Code::Unauthenticated),
            "{name}: an unknown token"
        );
        // No token.
        let mut client = client_for(&server, "foo", None).await;
        assert_eq!(
            run_call(&mut client, &command).await.err(),
            Some(tonic::Code::Unauthenticated),
            "{name}: no token"
        );
    }

    // The internal database needs an admin token, as for a query.
    let (_, get_tables) = &metadata_calls()[2];
    let mut client = client_for(&server, "_internal", Some(&reader)).await;
    assert_eq!(
        run_call(&mut client, get_tables).await.err(),
        Some(tonic::Code::PermissionDenied)
    );
}

#[tokio::test]
async fn a_ticket_of_a_metadata_call_gives_no_rows_to_a_token_without_the_read_right() {
    let server = TestServer::start_with(auth_options()).await;
    let admin_token = create_admin_token(&server).await;
    write_one_cpu_row(&server, "foo", Some(&admin_token)).await;
    let writer =
        create_database_token(&server, &admin_token, "foo_writer", "foo", &["write"]).await;

    // The admin gets the ticket. A different token uses it.
    let (_, get_tables) = &metadata_calls()[2];
    let mut admin = client_for(&server, "foo", Some(&admin_token)).await;
    let info = admin
        .get_flight_info(FlightDescriptor::new_cmd(get_tables.encode_to_vec()))
        .await
        .unwrap();
    let ticket = info.endpoint[0].ticket.clone().expect("a ticket");

    let mut client = client_for(&server, "foo", Some(&writer)).await;
    let result = client.do_get(ticket).await.map_err(flight_code);
    assert_eq!(result.err(), Some(tonic::Code::PermissionDenied));
}
