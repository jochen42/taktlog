// The behaviour follows core/service_grpc_flight/src/lib.rs and keep_alive.rs of influxdata/influxdb, tag v3.12.3 (MIT OR Apache-2.0).
//! The Flight and FlightSQL service.
//!
//! The service of upstream plans and runs the queries itself. Here, each call that plans or runs
//! a query is a query of the node, thus it has the limits of the node, and the leader sends it to
//! a follower.

use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use taktlog_node::queries::{Query, QueryError, QueryService, Statement};
use arrow::array::{Array, BinaryArray, RecordBatch};
use arrow::datatypes::Schema;
use arrow::error::ArrowError;
use arrow::ipc::writer::StreamWriter;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::{
    FlightService as Flight, FlightServiceServer as FlightServer,
};
use arrow_flight::sql::DoPutPreparedStatementResult;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use authz::{Action as Right, Authorizer, Permission, Resource, Target, extract_token};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use flightsql::{BaseTableType, FlightSQLCommand, PreparedStatementHandle};
use futures::stream::{self, BoxStream};
use futures::{Stream, StreamExt, TryStreamExt};
use generated_types::google::protobuf::Any;
use generated_types::influxdata::iox::querier::v1::FlightSqlPreparedStatementHandle;
use prost::Message;
use tonic::metadata::{AsciiMetadataValue, MetadataMap};
use tonic::{Request, Response, Status, Streaming};

use crate::query_control::{Protocol, QueryContext, QueryControl, StreamAbort, TimedOut};
use crate::ticket;

/// The metadata keys that can name the database of a FlightSQL request.
const DATABASE_KEYS: [&str; 4] = ["database", "bucket", "bucket-name", "iox-namespace-name"];
const HANDLE: &str =
    "type.googleapis.com/influxdata.iox.querier.v1.FlightSqlPreparedStatementHandle";
const TABLE_TYPE_KEY: &str = "x-influxdata-base-table-type";
const LANGUAGE_KEY: &str = "x-influxdata-query-language";
/// A proxy can close a stream without messages. After this time without a row, the server sends a
/// batch without rows.
const KEEP_ALIVE: Duration = Duration::from_secs(5);
/// A longer text does not fit into the headers of some clients.
const LONGEST_MESSAGE: usize = 2000;

type TonicStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

pub(crate) fn make_flight_server(
    queries: Arc<dyn QueryService>,
    authorizer: Arc<dyn Authorizer>,
    control: QueryControl,
) -> FlightServer<impl Flight> {
    FlightServer::new(Service {
        queries,
        authorizer,
        control,
    })
}

#[derive(Debug)]
struct Service {
    queries: Arc<dyn QueryService>,
    authorizer: Arc<dyn Authorizer>,
    control: QueryControl,
}

fn status(error: &QueryError) -> Status {
    let mut text = error.to_string();
    if text.len() > LONGEST_MESSAGE {
        text.truncate(text.floor_char_boundary(LONGEST_MESSAGE));
        text.push_str("...");
    }
    match error {
        QueryError::Invalid(_) => Status::invalid_argument(text),
        QueryError::NotFound(_) => Status::not_found(text),
        QueryError::Busy(_) | QueryError::Unavailable(_) => Status::unavailable(text),
        QueryError::Limit(_) => Status::resource_exhausted(text),
        QueryError::Failed(_) => Status::internal(text),
    }
}

fn stream_status(error: DataFusionError) -> Status {
    match QueryError::find(&error) {
        Some(error) => status(error),
        None => Status::internal(error.to_string()),
    }
}

fn abort_status(abort: StreamAbort) -> Status {
    match abort {
        StreamAbort::Timeout(timed_out) => timeout_status(timed_out),
        StreamAbort::Lost => Status::internal(abort.to_string()),
    }
}

fn timeout_status(timed_out: TimedOut) -> Status {
    Status::deadline_exceeded(timed_out.to_string())
}

fn invalid(error: impl std::fmt::Display) -> Status {
    Status::invalid_argument(error.to_string())
}

fn header<'a>(metadata: &'a MetadataMap, key: &str) -> Result<Option<&'a str>, Status> {
    let value = metadata.get(key).map(|value| value.to_str());
    value.transpose().map_err(invalid)
}

/// The database of a FlightSQL request.
fn database(metadata: &MetadataMap) -> Result<String, Status> {
    let mut database = None;
    for key in DATABASE_KEYS {
        let Some(value) = header(metadata, key)? else {
            continue;
        };
        if database.is_some_and(|database| database != value) {
            return Err(invalid("the headers name more than one database"));
        }
        database = Some(value);
    }
    let missing = || invalid("no 'database' header in the request");
    database.map(str::to_string).ok_or_else(missing)
}

fn read_command(command: bytes::Bytes) -> Result<FlightSQLCommand, Status> {
    FlightSQLCommand::try_decode(command).map_err(invalid)
}

impl Service {
    /// Each call reads data or the schema. A query with the right `Read` can read the schema from
    /// `information_schema`, thus that right is sufficient for both.
    async fn authorize(&self, metadata: &MetadataMap, database: &str) -> Result<(), Status> {
        let token = extract_token(metadata.get("authorization"));
        let database = Resource::Database(Target::ResourceName(database.to_string()));
        let read = Permission::ResourceAction(database, Right::Read);
        match self.authorizer.authorize(token, &[read]).await {
            Ok(_) => Ok(()),
            Err(authz::Error::Forbidden { .. }) => {
                Err(Status::permission_denied("Permission denied"))
            }
            Err(authz::Error::InvalidToken | authz::Error::NoToken) => {
                Err(Status::unauthenticated("Unauthenticated"))
            }
            Err(error) => Err(Status::unavailable(error.to_string())),
        }
    }

    fn start(&self, database: &str, text: &str) -> QueryContext {
        let mut ctx = self.control.start(Protocol::Flight);
        ctx.set_database(database);
        ctx.set_query_text(text);
        ctx
    }

    /// Starts a query, and writes the line in the log if it fails.
    async fn query(
        &self,
        ctx: &QueryContext,
        query: Query,
    ) -> Result<SendableRecordBatchStream, Status> {
        let started = ctx.with_deadline(self.queries.query(query)).await;
        started.map_err(timeout_status)?.map_err(|error| {
            ctx.failed(&error);
            status(&error)
        })
    }
}

/// The bytes of a handle for a prepared statement. The type of upstream has no public function that
/// adds the parameters.
fn with_params(
    handle: &PreparedStatementHandle,
    params: &RecordBatch,
) -> Result<bytes::Bytes, ArrowError> {
    let mut writer = StreamWriter::try_new(Vec::new(), &params.schema())?;
    writer.write(params)?;
    let handle = FlightSqlPreparedStatementHandle {
        query: handle.query().into(),
        params: Some(writer.into_inner()?),
    };
    let any = Any {
        type_url: HANDLE.into(),
        value: handle.encode_to_vec().into(),
    };
    Ok(any.encode_to_vec().into())
}

/// Sends a batch without rows if the query has no new row for some time.
fn keep_alive(
    rows: BoxStream<'static, Result<FlightData, FlightError>>,
) -> impl Stream<Item = Result<FlightData, FlightError>> + Send + 'static {
    stream::unfold((rows, None), |(mut rows, mut empty)| async move {
        loop {
            match tokio::time::timeout(KEEP_ALIVE, rows.next()).await {
                Ok(None) => return None,
                Ok(Some(item)) => {
                    if let (Ok(data), None) = (&item, &empty) {
                        // The first message is the schema.
                        empty = empty_batch(data);
                    }
                    return Some((item, (rows, empty)));
                }
                Err(_) => {
                    if let Some(data) = empty.clone() {
                        return Some((Ok(data), (rows, empty)));
                    }
                }
            }
        }
    })
}

/// The message for a batch without rows. Clients refuse a message without a batch.
fn empty_batch(schema: &FlightData) -> Option<FlightData> {
    let schema = Schema::try_from(schema).ok()?;
    let batch = RecordBatch::new_empty(Arc::new(schema.clone()));
    let messages = arrow_flight::utils::batches_to_flight_data(&schema, vec![batch]);
    messages.ok()?.pop()
}

#[async_trait::async_trait]
impl Flight for Service {
    type HandshakeStream = TonicStream<HandshakeResponse>;
    type ListFlightsStream = TonicStream<FlightInfo>;
    type DoGetStream = TonicStream<FlightData>;
    type DoPutStream = TonicStream<PutResult>;
    type DoActionStream = TonicStream<arrow_flight::Result>;
    type ListActionsStream = TonicStream<ActionType>;
    type DoExchangeStream = TonicStream<FlightData>;

    /// The answer has the token of the request. The JDBC driver sends no database here, thus
    /// there is nothing to check.
    async fn handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        let token = extract_token(request.metadata().get("authorization"));
        let message = request.into_inner().message().await?;
        let message = message.ok_or_else(|| invalid("no handshake message"))?;
        let answer = HandshakeResponse {
            protocol_version: message.protocol_version,
            payload: message.payload,
        };
        let answer: Self::HandshakeStream = Box::pin(stream::iter([Ok(answer)]));
        let mut response = Response::new(answer);
        if let Some(token) = token {
            let value = [b"Bearer ", &token[..]].concat();
            let value = AsciiMetadataValue::try_from(value).map_err(invalid)?;
            response.metadata_mut().insert("authorization", value);
        }
        Ok(response)
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let metadata = request.metadata();
        let db = database(metadata)?;
        self.authorize(metadata, &db).await?;
        let influxql = header(metadata, LANGUAGE_KEY)?
            .is_some_and(|language| language.eq_ignore_ascii_case("influxql"));
        let descriptor = request.into_inner();
        if descriptor.r#type() != DescriptorType::Cmd {
            return Err(Status::unimplemented("FlightInfo without a command"));
        }
        let command = read_command(descriptor.cmd.clone())?;
        let ctx = self.start(&db, &command.to_string());
        let (statement, ticket) = match command {
            FlightSQLCommand::CommandStatementQuery(command) if influxql => {
                let ticket = ticket::for_influxql(&db, command.query.clone());
                (Statement::InfluxQl(command.query, vec![]), ticket)
            }
            _ => {
                let command = descriptor.cmd.to_vec();
                let ticket = ticket::for_command(&db, command.clone());
                (Statement::FlightSql(command, false), ticket)
            }
        };
        let query = Query {
            only_schema: true,
            ..Query::new(db, statement)
        };
        let rows = self.query(&ctx, query).await?;
        let info = FlightInfo::new()
            .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
            .with_descriptor(descriptor)
            .try_with_schema(rows.schema().as_ref())
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok(Response::new(info))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let query = ticket::decode(request.get_ref()).ok_or_else(|| invalid("Invalid ticket"))?;
        let metadata = request.metadata();
        self.authorize(metadata, &query.db).await?;
        let text = match &query.statement {
            Statement::Sql(text, _) | Statement::InfluxQl(text, _) => text.clone(),
            _ => "a command of FlightSQL".into(),
        };
        let query = match query.statement {
            Statement::FlightSql(command, _) => {
                let tables = header(metadata, TABLE_TYPE_KEY)?.map(BaseTableType::from_str);
                let tables = tables.transpose().map_err(invalid)?;
                let tables = tables == Some(BaseTableType::Table);
                Query::new(query.db, Statement::FlightSql(command, tables))
            }
            _ => query,
        };
        let ctx = self.start(&query.db, &text);
        let rows = self.query(&ctx, query).await?;
        let encoder = FlightDataEncoderBuilder::new().with_schema(rows.schema());
        let rows = rows.map_err(|error| FlightError::Tonic(Box::new(stream_status(error))));
        let messages = keep_alive(encoder.build(rows).boxed()).map_err(Status::from);
        let messages = ctx.guard_stream(messages, abort_status);
        Ok(Response::new(Box::pin(messages)))
    }

    /// Puts parameters into the handle of a prepared statement. The handle is the full state, and
    /// the client has it. Thus each node can run the statement.
    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let db = database(request.metadata())?;
        self.authorize(request.metadata(), &db).await?;
        let mut messages = request.into_inner().peekable();
        let first = Pin::new(&mut messages).peek().await;
        let descriptor = match first {
            Some(Ok(first)) => first.flight_descriptor.clone(),
            Some(Err(status)) => return Err(status.clone()),
            None => None,
        };
        let descriptor = descriptor.ok_or_else(|| invalid("no FlightDescriptor"))?;
        let FlightSQLCommand::CommandPreparedStatementQuery(handle) = read_command(descriptor.cmd)?
        else {
            return Err(invalid("DoPut needs a prepared statement"));
        };
        let mut batches =
            FlightRecordBatchStream::new_from_flight_data(messages.map_err(FlightError::from));
        let params = batches.try_next().await.map_err(Status::from)?;
        let params = params.ok_or_else(|| invalid("no parameters"))?;
        let handle = with_params(&handle, &params);
        let handle = handle.map_err(invalid)?;
        let answer = DoPutPreparedStatementResult {
            prepared_statement_handle: Some(handle),
        };
        let answer = PutResult {
            app_metadata: answer.encode_to_vec().into(),
        };
        Ok(Response::new(Box::pin(stream::iter([Ok(answer)]))))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let db = database(request.metadata())?;
        self.authorize(request.metadata(), &db).await?;
        let body = request.into_inner().body;
        let command = read_command(body.clone())?;
        let ctx = self.start(&db, &command.to_string());
        let query = Query::new(db, Statement::FlightSqlAction(body.to_vec()));
        let rows = self.query(&ctx, query).await?;
        let batches: Vec<RecordBatch> = rows.try_collect().await.map_err(|error| {
            let status = stream_status(error);
            ctx.failed(&status);
            status
        })?;
        let answer = batches.iter().find_map(|batch| {
            let column = batch.columns().first()?;
            let column = column.as_any().downcast_ref::<BinaryArray>()?;
            (!column.is_empty()).then(|| column.value(0).to_vec())
        });
        let answer = answer.ok_or_else(|| Status::internal("the action has no answer"))?;
        let answer = arrow_flight::Result {
            body: answer.into(),
        };
        Ok(Response::new(Box::pin(stream::iter([Ok(answer)]))))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("ListFlights"))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("PollFlightInfo"))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("GetSchema"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("ListActions"))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("DoExchange"))
    }
}
