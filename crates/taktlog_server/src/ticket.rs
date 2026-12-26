// Ported from influxdata/influxdb, tag v3.12.3, core/service_grpc_flight/src/request.rs. Licence: MIT OR Apache-2.0.
// The port removed: the debug flag, and one error type for each format. The port added: the change into a query of the node.
//! The tickets of the Flight service.
//!
//! A ticket is a Protobuf message `ReadInfo`, with or without the wrapper `Any`, or JSON. The
//! clients in Go send JSON.

use taktlog_node::queries::{Query, Statement, params};
use arrow_flight::Ticket;
use generated_types::google::protobuf::Any;
use generated_types::influxdata::iox::querier::v1::ReadInfo;
use generated_types::influxdata::iox::querier::v1::read_info::QueryType;
use iox_query_params::StatementParams;
use prost::Message;
use serde::Deserialize;

const READ_INFO: &str = "type.googleapis.com/influxdata.iox.querier.v1.ReadInfo";

#[derive(Debug, Deserialize)]
struct JsonTicket {
    #[serde(alias = "namespace_name", alias = "bucket", alias = "bucket-name")]
    database: String,
    sql_query: String,
    query_type: Option<String>,
    #[serde(default)]
    params: StatementParams,
}

/// Reads a ticket. `None`: it is not valid.
pub(crate) fn decode(ticket: &Ticket) -> Option<Query> {
    let bytes = &ticket.ticket;
    match Any::decode(bytes.clone()) {
        // Do not try the other formats: they can read this message with wrong values.
        Ok(any) if any.type_url == READ_INFO => return from_message(&any.value),
        _ => {}
    }
    from_message(bytes).or_else(|| {
        let ticket: JsonTicket = serde_json::from_slice(bytes).ok()?;
        let params = params(ticket.params);
        let statement = match ticket.query_type.as_deref() {
            None | Some("sql") => Statement::Sql(ticket.sql_query, params),
            Some("influxql") => Statement::InfluxQl(ticket.sql_query, params),
            Some(_) => return None,
        };
        Some(Query::new(ticket.database, statement))
    })
}

fn from_message(bytes: &[u8]) -> Option<Query> {
    let message = ReadInfo::decode(bytes).ok()?;
    let (text, command) = (message.sql_query.clone(), &message.flightsql_command);
    let query_type = message.query_type();
    let params = params(message.params.try_into().ok()?);
    let statement = match query_type {
        QueryType::FlightSqlMessage if text.is_empty() => {
            Statement::FlightSql(command.clone(), false)
        }
        QueryType::Unspecified | QueryType::Sql if command.is_empty() => {
            Statement::Sql(text, params)
        }
        QueryType::InfluxQl if command.is_empty() => Statement::InfluxQl(text, params),
        _ => return None,
    };
    Some(Query::new(message.database, statement))
}

/// Makes the ticket for a command of FlightSQL.
pub(crate) fn for_command(database: &str, command: Vec<u8>) -> Ticket {
    encode(ReadInfo {
        database: database.into(),
        query_type: QueryType::FlightSqlMessage.into(),
        flightsql_command: command,
        ..Default::default()
    })
}

/// Makes the ticket for an InfluxQL statement.
pub(crate) fn for_influxql(database: &str, text: String) -> Ticket {
    encode(ReadInfo {
        database: database.into(),
        query_type: QueryType::InfluxQl.into(),
        sql_query: text,
        ..Default::default()
    })
}

fn encode(message: ReadInfo) -> Ticket {
    let any = Any {
        type_url: READ_INFO.into(),
        value: message.encode_to_vec().into(),
    };
    Ticket::new(any.encode_to_vec())
}

#[cfg(test)]
mod tests {
    use taktlog_node::queries::Param;

    use super::*;

    #[test]
    fn json_tickets() {
        let decode = |text: &str| decode(&Ticket::new(text.to_string()));
        for database in ["database", "namespace_name", "bucket", "bucket-name"] {
            let ticket = format!(r#"{{"{database}": "d", "sql_query": "SELECT 1"}}"#);
            assert_eq!(decode(&ticket), Some(Query::sql("d", "SELECT 1")));
        }
        assert_eq!(
            decode(r#"{"database": "d", "sql_query": "SHOW DATABASES", "query_type": "influxql"}"#),
            Some(Query::influxql("d", "SHOW DATABASES"))
        );
        assert_eq!(
            decode(r#"{"database": "d", "sql_query": "SELECT $a", "params": {"a": -1}}"#),
            Some(Query::new(
                "d",
                Statement::Sql("SELECT $a".into(), vec![("a".into(), Param::Int64(-1))])
            ))
        );
        assert_eq!(
            decode(r#"{"database": "d", "sql_query": "x", "query_type": "flux"}"#),
            None
        );
        assert_eq!(decode("no ticket"), None);
    }

    #[test]
    fn protobuf_tickets() {
        let ticket = for_command("d", vec![1, 2]);
        let expected = Query::new("d", Statement::FlightSql(vec![1, 2], false));
        assert_eq!(decode(&ticket), Some(expected.clone()));
        // Without the wrapper.
        let any = Any::decode(ticket.ticket).unwrap();
        assert_eq!(decode(&Ticket::new(any.value)), Some(expected));
        assert_eq!(
            decode(&for_influxql("d", "SELECT 1".into())),
            Some(Query::influxql("d", "SELECT 1"))
        );
        // A text and a command.
        let both = ReadInfo {
            sql_query: "SELECT 1".into(),
            flightsql_command: vec![1],
            ..Default::default()
        };
        assert_eq!(decode(&encode(both)), None);
    }
}
