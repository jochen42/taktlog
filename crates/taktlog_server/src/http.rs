// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_server/src/http.rs. Licence: MIT OR Apache-2.0.
// The port removed: the v1 and v2 routes with their error types, the processing engine and plugin routes, telemetry, the heap profile route, the operator socket. The port added: the token permissions with the route `POST /api/v3/configure/token`, `/ready`, the query timeout, the status 503 for an error of the log or of a node that is not ready, the WARN line for a failed query. The port changed: the node runs all queries, and it parses the text of InfluxQL, after its check. The text of a query is in the log at DEBUG, not at INFO. A token request with a permission that is not valid gets the status 400, not 500. `/ping` reports the name and the version of taktlog, and its headers have the name of taktlog. The metrics of the upstream crates have the prefix `upstream_`. A route that is not known answers 403 to a token that is not an admin token. SHOW DATABASES needs a token for all databases, also when the request names a database. A client older than HTTP/1.1 gets a query result as one body with a length, not as a stream. A write without `accept_partial` that is above a limit of the catalog gets the status 422, not 400.
// Parts from a fork of upstream (same licence).
//! HTTP API service implementations for `server`

use crate::query_control::{
    Protocol, QueryContext, QueryControl, QueryTimeout, StreamAbort, TimedOut,
};
use crate::{CommonServerState, all_paths};
use taktlog_node::core::Error as LogError;
use taktlog_node::queries::{
    Params, Query, QueryError, QueryService, Reads, Statement, params as encode_params,
};
use arrow::record_batch::RecordBatch;
use arrow::util::pretty;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64_STANDARD;
use bytes::{Bytes, BytesMut};
use chrono::DateTime;
use datafusion::error::DataFusionError;
use datafusion::execution::RecordBatchStream;
use datafusion::execution::memory_pool::UnboundedMemoryPool;
use datafusion_util::first_error::check_for_first_error;
use futures::FutureExt;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use http::Version;
use http::header::{ACCESS_CONTROL_ALLOW_ORIGIN, CONTENT_LENGTH};
use http_body_util::BodyExt;
use hyper::HeaderMap;
use hyper::header::AUTHORIZATION;
use hyper::header::CONTENT_ENCODING;
use hyper::header::CONTENT_TYPE;
use hyper::http::HeaderValue;
use hyper::{Method, StatusCode};
use influxdb3_authz::{
    AccessRequest, AuthProvider, AuthenticatorError, DatabaseActions, ResourceAuthorizationError,
    Subject,
};
use influxdb3_cache::distinct_cache;
use influxdb3_cache::last_cache;
use influxdb3_catalog::CatalogError;
use influxdb3_catalog::catalog::{
    ApiNodeSpec, CatalogSequenceNumber, DeletionScope, FieldDataType, HardDeletionTime, SchemaMode,
};
use influxdb3_catalog::log::{CatalogBatch, DatabaseBatch, DatabaseCatalogOp, OrderedCatalogBatch};
use influxdb3_id::TokenId;
use influxdb3_process::ProcessUuidWrapper;
use influxdb3_types::http::*;
use influxdb3_types::{DatabaseName, DatabaseNameError};
use influxdb3_write::BufferedWriteRequest;
use influxdb3_write::Precision;
use influxdb3_write::WriteBuffer;
use influxdb3_write::persister::TrackedMemoryArrowWriter;
use influxdb3_write::write_buffer::Error as WriteBufferError;
use iox_http_util::{
    Request, Response, ResponseBody, ResponseBuilder, bytes_to_response_body, empty_response_body,
    stream_results_to_response_body,
};
use iox_query_params::StatementParams;
use iox_time::{Time, TimeProvider};
use observability_deps::tracing::{debug, error, info, trace, warn};
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::str::Utf8Error;
use std::string::FromUtf8Error;
use std::sync::Arc;
use std::task::Poll;
use std::{convert::Infallible, time::Duration};
use thiserror::Error;
use unicode_segmentation::UnicodeSegmentation;
use uuid::Uuid;

pub(crate) const UNKNOWN_VAL: &str = "unknown";

/// Maximum length for untrusted input when logging to prevent log flooding
const MAX_PATH_LENGTH_FOR_LOGGING: usize = 256;
const MAX_CONTENT_LENGTH_HEADER_FOR_LOGGING: usize = 128;
const MAX_CLIENT_IP_FOR_LOGGING: usize = 128;

/// The separator between the database name and the retention policy name.
const NAMESPACE_RP_SEPARATOR: char = '/';

/// Truncate a string for logging untrusted input to prevent log flooding
fn truncate_for_logging(s: &str, max_len: usize) -> &str {
    &s[..s.floor_char_boundary(max_len)]
}

/// Error type for routing
#[derive(Debug)]
enum RoutingError {
    Standard(Error),
    Authentication(AuthenticationError),
    Authorization(ResourceAuthorizationError),
    NotFound,
    MethodNotAllowed(&'static str),
}

impl std::fmt::Display for RoutingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Standard(e) => write!(f, "{}", e),
            Self::Authentication(e) => write!(f, "{}", e),
            Self::Authorization(e) => write!(f, "{}", e),
            Self::NotFound => write!(f, "not found"),
            Self::MethodNotAllowed(msg) => write!(f, "{}", msg),
        }
    }
}

impl std::error::Error for RoutingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Standard(e) => Some(e),
            Self::Authentication(e) => Some(e),
            Self::Authorization(e) => Some(e),
            Self::NotFound => None,
            Self::MethodNotAllowed(_) => None,
        }
    }
}

impl IntoResponse for RoutingError {
    fn into_response(self) -> Response {
        match self {
            Self::Standard(e) => e.into_response(),
            Self::Authentication(e) => e.into_response(),
            Self::Authorization(e) => e.into_response(),
            Self::NotFound => ResponseBuilder::new()
                .status(StatusCode::NOT_FOUND)
                .body(bytes_to_response_body(Bytes::from("Not found")))
                .unwrap(),
            Self::MethodNotAllowed(msg) => ResponseBuilder::new()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .body(bytes_to_response_body(Bytes::from(msg)))
                .unwrap(),
        }
    }
}

impl From<Error> for RoutingError {
    fn from(e: Error) -> Self {
        Self::Standard(e)
    }
}

impl From<AuthenticationError> for RoutingError {
    fn from(e: AuthenticationError) -> Self {
        Self::Authentication(e)
    }
}

impl From<ResourceAuthorizationError> for RoutingError {
    fn from(e: ResourceAuthorizationError) -> Self {
        Self::Authorization(e)
    }
}

#[derive(Debug, Error)]
pub enum Error {
    /// The requested path has no registered handler.
    #[error("not found")]
    NoHandler,

    /// The request body content is not valid utf8.
    #[error("body content is not valid utf8: {0}")]
    NonUtf8Body(Utf8Error),

    /// The `Content-Encoding` header is invalid and cannot be read.
    #[error("invalid content-encoding header: {0}")]
    NonUtf8ContentEncodingHeader(hyper::header::ToStrError),

    /// The `Content-Type` header is invalid and cannot be read.
    #[error("invalid content-type header: {0}")]
    NonUtf8ContentTypeHeader(hyper::header::ToStrError),

    /// The specified `Content-Encoding` is not acceptable.
    #[error("unacceptable content-encoding: {0}")]
    InvalidContentEncoding(String),

    /// The specified `Content-Type` is not acceptable.
    #[error("unacceptable content-type, expected: {expected}")]
    InvalidContentType { expected: mime::Mime },

    /// The client disconnected.
    #[error("client disconnected")]
    ClientHangup(Box<dyn std::error::Error + Send + Sync>),

    /// The client sent a request body that exceeds the configured maximum.
    #[error("max request size ({0} bytes) exceeded")]
    RequestSizeExceeded(usize),

    /// Decoding a gzip-compressed stream of data failed.
    #[error("error decoding gzip stream: {0}")]
    InvalidGzip(std::io::Error),

    #[error("invalid mime type ({0})")]
    InvalidMimeType(String),

    /// DatabaseName validation error.
    #[error("error validating database name: {0}")]
    InvalidDatabaseName(#[from] DatabaseNameError),

    /// The router is currently servicing the maximum permitted number of
    /// simultaneous requests.
    #[error("this service is overloaded, please try again later")]
    RequestLimit,

    /// The request has no authentication, but authorization is configured.
    #[error("authentication required")]
    Unauthenticated,

    /// The provided authorization is not sufficient to perform the request.
    #[error("access denied")]
    Forbidden,

    /// The HTTP request method is not supported for this resource
    #[error("unsupported method")]
    UnsupportedMethod,

    /// Hyper serving error
    #[error("error serving http: {0}")]
    ServingHttp(#[from] hyper::Error),

    /// Missing parameters for query
    #[error("missing query parameters 'db'")]
    MissingDeleteDatabaseParams,

    /// Missing parameters for query
    #[error("missing query parameters 'db' and 'q'")]
    MissingQueryParams,

    /// MIssing parameters for write
    #[error("missing query parameter 'db'")]
    MissingWriteParams,

    #[error("the mime type specified was not valid UTF8: {0}")]
    NonUtf8MimeType(#[from] FromUtf8Error),

    /// Serde decode error
    #[error("serde error: {0}")]
    SerdeUrlDecoding(#[from] serde_urlencoded::de::Error),

    /// Arrow error
    #[error("arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    /// Hyper error
    #[error("hyper http error: {0}")]
    Hyper(#[from] hyper::http::Error),

    /// WriteBuffer error
    #[error("write buffer error: {0}")]
    WriteBuffer(#[from] influxdb3_write::write_buffer::Error),

    /// Persister error
    #[error("persister error: {0}")]
    Persister(#[from] influxdb3_write::persister::PersisterError),

    // ToStrError
    #[error("to str error: {0}")]
    ToStr(#[from] hyper::header::ToStrError),

    // SerdeJsonError
    #[error("serde json error: {0}")]
    SerdeJson(#[from] serde_json::Error),

    #[error("datafusion error: {0}")]
    Datafusion(#[from] DataFusionError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("query error: {0}")]
    Query(#[from] QueryError),

    #[error(transparent)]
    DbName(#[from] ValidateDbNameError),

    #[error("partial write of line protocol occurred")]
    PartialLpWrite(BufferedWriteRequest),

    #[error("must specify a 'db' parameter, or provide the database in the InfluxQL query")]
    InfluxqlNoDatabase,

    #[error(
        "provided a database in both the parameters ({param_db}) and \
        query string ({query_db}) that do not match, if providing a query \
        that specifies the database, you can omit the 'database' parameter \
        from your request"
    )]
    InfluxqlDatabaseMismatch { param_db: String, query_db: String },

    #[error(transparent)]
    Catalog(#[from] CatalogError),

    #[error(transparent)]
    Influxdb3TypesHttp(#[from] influxdb3_types::http::Error),

    #[error("Authorization error: {0}")]
    ResourceAuthorization(#[from] ResourceAuthorizationError),

    #[error("Authentication error: {0}")]
    Authentication(#[from] AuthenticatorError),

    #[error("The following Database does not exist: {0}")]
    MissingDb(String),

    #[error("The following Database Table does not exist: {0}")]
    MissingTable(String),

    #[error("Cannot parse the given human time: {0}")]
    ParsingHumanTime(#[source] humantime::DurationError),

    #[error("Cannot parse the timestamp: {0}")]
    ParsingTimestamp(#[from] chrono::ParseError),

    #[error("Timestamp is out of range")]
    TimestampOutOfRange,

    #[error("invalid request: {0}")]
    InvalidRequest(String),

    /// The request asks for a function that this server does not have.
    #[error("{0} is not supported")]
    NotSupported(&'static str),

    /// taktlog addition. The query reached the maximum duration before the server sent the
    /// status of the response.
    #[error("{0}")]
    QueryTimeout(TimedOut),

    /// taktlog addition. A query failed in planning or in execution, and the handler wrote the
    /// WARN line for it. The response is the response of the inner error.
    #[error(transparent)]
    QueryFailed(Box<Self>),
}

#[derive(Debug, Error)]
pub(crate) enum AuthenticationError {
    #[error("the request was not authenticated")]
    Unauthenticated,
    #[error(
        "Authorization header was malformed, the request was not in the form of 'Authorization: <auth-scheme> <token>', supported auth-schemes are Bearer, Token and Basic"
    )]
    MalformedRequest,
    #[error("to str error: {0}")]
    ToStr(#[from] hyper::header::ToStrError),
}

impl IntoResponse for AuthenticationError {
    fn into_response(self) -> Response {
        let code = match self {
            Self::Unauthenticated => StatusCode::UNAUTHORIZED,
            Self::MalformedRequest => StatusCode::BAD_REQUEST,
            Self::ToStr(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };

        ResponseBuilder::new()
            .status(code)
            .body(bytes_to_response_body(format!(r#"{{"error": "{self}"}}"#)))
            .unwrap()
    }
}

impl IntoResponse for ResourceAuthorizationError {
    fn into_response(self) -> Response {
        let code = match &self {
            Self::Unauthorized => StatusCode::FORBIDDEN,
            Self::ResourceNotSupported(e) => {
                error!(?e, "Resource type not supported");
                StatusCode::FORBIDDEN
            }
        };
        ResponseBuilder::new()
            .status(code)
            .body(bytes_to_response_body(format!(r#"{{"error": "{self}"}}"#)))
            .unwrap()
    }
}

#[derive(Debug, Serialize)]
struct ErrorMessage<T: Serialize> {
    error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<T>,
}

trait IntoResponse {
    fn into_response(self) -> Response;
}

enum Either<L, R> {
    Left(L),
    Right(R),
}

/// Classify DataFusion errors into HTTP status codes.
///
/// Keep this as the single mapping point so new DataFusion variants can be
/// added in one place.
fn query_status(error: &QueryError) -> StatusCode {
    match error {
        QueryError::Invalid(_) => StatusCode::BAD_REQUEST,
        QueryError::NotFound(_) => StatusCode::NOT_FOUND,
        QueryError::Busy(_) | QueryError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        // The status that upstream gives when a query needs too much of a resource.
        QueryError::Limit(_) => StatusCode::TOO_MANY_REQUESTS,
        QueryError::Failed(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// The answer for a change that did not get into the log, or whose result is not known.
fn log_response(error: &LogError) -> Response {
    let status = match error {
        LogError::NoLeader | LogError::Busy(_) | LogError::Unknown(_) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        LogError::TooLarge(..) => StatusCode::PAYLOAD_TOO_LARGE,
        LogError::Invalid(_) => StatusCode::BAD_REQUEST,
        LogError::Refused(_) => StatusCode::CONFLICT,
    };
    let mut response = ResponseBuilder::new().status(status);
    if status == StatusCode::SERVICE_UNAVAILABLE {
        response = response.header(hyper::header::RETRY_AFTER, "1");
    }
    let body = bytes_to_response_body(error.to_string());
    response.body(body).unwrap()
}

/// The error of the log in an error of a write or of the catalog.
fn log_error(error: &Error) -> Option<&LogError> {
    match error {
        Error::WriteBuffer(WriteBufferError::AnyhowError(error)) => LogError::find(error.as_ref()),
        Error::WriteBuffer(error) => LogError::find(error),
        Error::Catalog(error) => LogError::find(error),
        _ => None,
    }
}

fn datafusion_error_status_code(err: &DataFusionError) -> StatusCode {
    // The stream of a query has the error of the node.
    if let Some(error) = QueryError::find(err) {
        return query_status(error);
    }
    match err {
        DataFusionError::Plan(_) | DataFusionError::SQL(_, _) => StatusCode::BAD_REQUEST,
        DataFusionError::NotImplemented(_) => StatusCode::METHOD_NOT_ALLOWED,
        DataFusionError::Context(_, source) | DataFusionError::Diagnostic(_, source) => {
            datafusion_error_status_code(source.as_ref())
        }
        DataFusionError::Shared(source) => datafusion_error_status_code(source.as_ref()),
        DataFusionError::Collection(errors) => {
            if errors
                .iter()
                .all(|error| datafusion_error_status_code(error) == StatusCode::BAD_REQUEST)
            {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        }
        // A request exceeding a resource budget (e.g. memory, io, files) is
        // the server operating properly, not a server failure. Some
        // over-budget requests might succeed on retry.
        DataFusionError::ResourcesExhausted(_) => StatusCode::TOO_MANY_REQUESTS,
        DataFusionError::ArrowError(_, _)
        | DataFusionError::ParquetError(_)
        | DataFusionError::ObjectStore(_)
        | DataFusionError::IoError(_)
        | DataFusionError::Internal(_)
        | DataFusionError::Configuration(_)
        | DataFusionError::SchemaError(_, _)
        | DataFusionError::Execution(_)
        | DataFusionError::ExecutionJoin(_)
        | DataFusionError::External(_)
        | DataFusionError::Ffi(_)
        | DataFusionError::Substrait(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// 422 if the catalog refused a line because of a limit. Otherwise the text of a line is wrong.
fn status_of_lines(lines: &[influxdb3_write::WriteLineError]) -> StatusCode {
    let limit = lines.iter().any(|line| {
        let text = &line.error_message;
        text.starts_with("Update to schema would exceed number of")
            || text.starts_with("Adding a new database would exceed limit of")
            || text.contains("would exceed the column limit")
            || text.contains("would exceed the tag column limit")
    });
    if limit {
        StatusCode::UNPROCESSABLE_ENTITY
    } else {
        StatusCode::BAD_REQUEST
    }
}

impl IntoResponse for CatalogError {
    fn into_response(self) -> Response {
        let resp_or_code: Either<Response, StatusCode> = match self {
            Self::NotFound(_) | Self::DatabaseNotFound { .. } | Self::TableNotFound { .. } => {
                Either::Right(StatusCode::NOT_FOUND)
            }
            Self::AlreadyExists
            | Self::AlreadyDeleted(_)
            | Self::TokenHashAlreadyExists
            | Self::NodeNotFullyStopped { .. }
            | Self::NodeModeNotRemovable { .. }
            | Self::NodeInQueryGroup { .. }
            | Self::NodeAlreadyInQueryGroup { .. }
            | Self::NodeConnInfoRequiredInQueryGroup { .. } => Either::Right(StatusCode::CONFLICT),
            Self::QueryGroupMemberNotConnectable { .. }
            | Self::InvalidConfiguration { .. }
            | Self::InvalidDistinctCacheColumnType
            | Self::InvalidLastCacheKeyColumnType
            | Self::ReservedColumn(_)
            | Self::DuplicateColumn { .. }
            | Self::InvalidColumnType { .. }
            | Self::UndeclaredTable { .. }
            | Self::UndeclaredColumn { .. }
            | Self::CannotParsePermissionForToken(_)
            | Self::NodeAlreadyStopped { .. } => Either::Right(StatusCode::BAD_REQUEST),
            Self::TooManyColumns { .. }
            | Self::TooManyTables { .. }
            | Self::TooManyDbs(_)
            | Self::TooManyTagColumns { .. }
            | Self::TooManyFields { .. } => {
                let err: ErrorMessage<()> = ErrorMessage {
                    error: self.to_string(),
                    data: None,
                };
                let serialized = serde_json::to_string(&err).unwrap();
                let body = bytes_to_response_body(serialized);
                Either::Left(
                    ResponseBuilder::new()
                        .status(StatusCode::UNPROCESSABLE_ENTITY)
                        .body(body)
                        .unwrap(),
                )
            }
            _ => Either::Right(StatusCode::INTERNAL_SERVER_ERROR),
        };

        match resp_or_code {
            Either::Left(resp) => resp,
            Either::Right(code) => ResponseBuilder::new()
                .status(code)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
        }
    }
}

impl IntoResponse for Error {
    /// Convert this error into an HTTP [`Response`]
    fn into_response(self) -> Response {
        debug!(error = ?self, "API error");
        if let Some(error) = log_error(&self) {
            return log_response(error);
        }
        match self {
            Self::QueryFailed(err) => err.into_response(),
            // The server stopped the query. It did not fail because of the request. 504 says
            // that the server did not get the result in time.
            Self::QueryTimeout(_) => ResponseBuilder::new()
                .status(StatusCode::GATEWAY_TIMEOUT)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::Catalog(err @ CatalogError::CannotDeleteOperatorToken) => ResponseBuilder::new()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .body(bytes_to_response_body(err.to_string()))
                .unwrap(),
            Self::Catalog(err @ CatalogError::TokenNameAlreadyExists { .. }) => {
                ResponseBuilder::new()
                    .status(StatusCode::CONFLICT)
                    .body(bytes_to_response_body(err.to_string()))
                    .unwrap()
            }
            Self::Catalog(err) | Self::WriteBuffer(WriteBufferError::CatalogUpdateError(err)) => {
                err.into_response()
            }
            Self::Query(err) => {
                let mut response = ResponseBuilder::new().status(query_status(&err));
                if matches!(err, QueryError::Busy(_) | QueryError::Unavailable(_)) {
                    response = response.header(hyper::header::RETRY_AFTER, "1");
                }
                let body = bytes_to_response_body(err.to_string());
                response.body(body).unwrap()
            }
            Self::Datafusion(err) => ResponseBuilder::new()
                .status(datafusion_error_status_code(&err))
                .body(bytes_to_response_body(err.to_string()))
                .unwrap(),
            Self::WriteBuffer(err @ WriteBufferError::DatabaseNotFound { db_name: _ }) => {
                ResponseBuilder::new()
                    .status(StatusCode::NOT_FOUND)
                    .body(bytes_to_response_body(err.to_string()))
                    .unwrap()
            }
            Self::WriteBuffer(
                err @ WriteBufferError::TableNotFound {
                    db_name: _,
                    table_name: _,
                },
            ) => ResponseBuilder::new()
                .status(StatusCode::NOT_FOUND)
                .body(bytes_to_response_body(err.to_string()))
                .unwrap(),
            Self::WriteBuffer(err @ WriteBufferError::DatabaseExists(_)) => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(err.to_string()))
                .unwrap(),
            Self::WriteBuffer(WriteBufferError::ParseError(err)) => {
                let status = status_of_lines(std::slice::from_ref(&err));
                let err = ErrorMessage {
                    error: "line protocol parsing error".into(),
                    data: Some(err),
                };
                let serialized = serde_json::to_string(&err).unwrap();
                let body = bytes_to_response_body(serialized);
                ResponseBuilder::new()
                    .status(status)
                    .body(body)
                    .unwrap()
            }
            Self::WriteBuffer(err @ WriteBufferError::EmptyWrite) => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(err.to_string()))
                .unwrap(),
            Self::WriteBuffer(err @ WriteBufferError::ColumnDoesNotExist(_)) => {
                let err: ErrorMessage<()> = ErrorMessage {
                    error: err.to_string(),
                    data: None,
                };
                let serialized = serde_json::to_string(&err).unwrap();
                let body = bytes_to_response_body(serialized);
                ResponseBuilder::new()
                    .status(StatusCode::BAD_REQUEST)
                    .body(body)
                    .unwrap()
            }
            // A full WAL buffer is saturation: 429 tells clients to back off
            // and retry once the buffer flushes.
            Self::WriteBuffer(WriteBufferError::WalError(influxdb3_wal::Error::BufferFull(_))) => {
                ResponseBuilder::new()
                    .status(StatusCode::TOO_MANY_REQUESTS)
                    .body(bytes_to_response_body(
                        "wal buffer is full; writes are temporarily rejected, retry shortly",
                    ))
                    .unwrap()
            }
            Self::WriteBuffer(err @ WriteBufferError::DatabaseDeleted(_)) => {
                let err: ErrorMessage<()> = ErrorMessage {
                    error: err.to_string(),
                    data: None,
                };
                let serialized = serde_json::to_string(&err).unwrap();
                let body = bytes_to_response_body(serialized);
                ResponseBuilder::new()
                    .status(StatusCode::BAD_REQUEST)
                    .body(body)
                    .unwrap()
            }
            Self::WriteBuffer(WriteBufferError::LastCacheError(ref lc_err)) => match lc_err {
                last_cache::Error::InvalidCacheSize
                | last_cache::Error::CacheAlreadyExists { .. }
                | last_cache::Error::ColumnDoesNotExistByName { .. }
                | last_cache::Error::ColumnDoesNotExistById { .. }
                | last_cache::Error::KeyColumnDoesNotExist { .. }
                | last_cache::Error::KeyColumnDoesNotExistByName { .. }
                | last_cache::Error::InvalidKeyColumn { .. }
                | last_cache::Error::ValueColumnDoesNotExist { .. } => ResponseBuilder::new()
                    .status(StatusCode::BAD_REQUEST)
                    .body(bytes_to_response_body(lc_err.to_string()))
                    .unwrap(),
                last_cache::Error::CacheDoesNotExist => ResponseBuilder::new()
                    .status(StatusCode::NOT_FOUND)
                    .body(bytes_to_response_body(self.to_string()))
                    .unwrap(),
            },
            Self::WriteBuffer(WriteBufferError::DistinctCacheError(ref mc_err)) => match mc_err {
                distinct_cache::ProviderError::Cache(cache_err) => match cache_err {
                    distinct_cache::CacheError::EmptyColumnSet
                    | distinct_cache::CacheError::NonTagOrStringColumn { .. }
                    | distinct_cache::CacheError::ConfigurationMismatch { .. } => {
                        ResponseBuilder::new()
                            .status(StatusCode::BAD_REQUEST)
                            .body(bytes_to_response_body(mc_err.to_string()))
                            .unwrap()
                    }
                    distinct_cache::CacheError::Unexpected(_) => ResponseBuilder::new()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .body(bytes_to_response_body(mc_err.to_string()))
                        .unwrap(),
                },
                distinct_cache::ProviderError::CacheNotFound => ResponseBuilder::new()
                    .status(StatusCode::NOT_FOUND)
                    .body(bytes_to_response_body(mc_err.to_string()))
                    .unwrap(),
                distinct_cache::ProviderError::Unexpected(_) => ResponseBuilder::new()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body(bytes_to_response_body(mc_err.to_string()))
                    .unwrap(),
            },
            Self::DbName(e) => {
                let err: ErrorMessage<()> = ErrorMessage {
                    error: e.to_string(),
                    data: None,
                };
                let serialized = serde_json::to_string(&err).unwrap();
                let body = bytes_to_response_body(serialized);
                ResponseBuilder::new()
                    .status(StatusCode::BAD_REQUEST)
                    .body(body)
                    .unwrap()
            }
            Self::PartialLpWrite(data) => {
                let status = status_of_lines(&data.invalid_lines);
                let err = ErrorMessage {
                    error: "partial write of line protocol occurred".into(),
                    data: Some(data.invalid_lines),
                };
                let serialized = serde_json::to_string(&err).unwrap();
                let body = bytes_to_response_body(serialized);
                ResponseBuilder::new()
                    .status(status)
                    .body(body)
                    .unwrap()
            }
            Self::UnsupportedMethod => {
                let err: ErrorMessage<()> = ErrorMessage {
                    error: self.to_string(),
                    data: None,
                };
                let serialized = serde_json::to_string(&err).unwrap();
                let body = bytes_to_response_body(serialized);
                ResponseBuilder::new()
                    .status(StatusCode::METHOD_NOT_ALLOWED)
                    .body(body)
                    .unwrap()
            }
            Self::SerdeJson(_) => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::InvalidContentEncoding(_) => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::InvalidContentType { .. } => ResponseBuilder::new()
                .status(StatusCode::UNSUPPORTED_MEDIA_TYPE)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::SerdeUrlDecoding(_) => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::ParsingHumanTime(_) => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::MissingQueryParams
            | Self::MissingWriteParams
            | Self::MissingDeleteDatabaseParams => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::InfluxqlNoDatabase | Self::InfluxqlDatabaseMismatch { .. } => {
                ResponseBuilder::new()
                    .status(StatusCode::BAD_REQUEST)
                    .body(bytes_to_response_body(self.to_string()))
                    .unwrap()
            }
            Self::Authentication(_) | Self::Unauthenticated => ResponseBuilder::new()
                .status(StatusCode::UNAUTHORIZED)
                .body(bytes_to_response_body("".to_string()))
                .unwrap(),
            Self::ResourceAuthorization(_) | Self::Forbidden => ResponseBuilder::new()
                .status(StatusCode::FORBIDDEN)
                .body(bytes_to_response_body("".to_string()))
                .unwrap(),
            Self::ParsingTimestamp(_) | Self::TimestampOutOfRange => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::InvalidRequest(_) | Self::NotSupported(_) => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::MissingDb(_) | Self::MissingTable(_) | Self::NoHandler => ResponseBuilder::new()
                .status(StatusCode::NOT_FOUND)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::NonUtf8Body(_)
            | Self::NonUtf8ContentEncodingHeader(_)
            | Self::NonUtf8ContentTypeHeader(_)
            | Self::InvalidGzip(_)
            | Self::InvalidMimeType(_)
            | Self::InvalidDatabaseName(_)
            | Self::NonUtf8MimeType(_) => ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::RequestSizeExceeded(_) => ResponseBuilder::new()
                .status(StatusCode::PAYLOAD_TOO_LARGE)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::RequestLimit => ResponseBuilder::new()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
            Self::Influxdb3TypesHttp(err) => ResponseBuilder::new()
                .status(StatusCode::from(&err))
                .body(bytes_to_response_body(err.to_string()))
                .unwrap(),
            Self::ClientHangup(_)
            | Self::ServingHttp(_)
            | Self::Arrow(_)
            | Self::Hyper(_)
            | Self::WriteBuffer(_)
            | Self::Persister(_)
            | Self::ToStr(_)
            | Self::Io(_) => ResponseBuilder::new()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(bytes_to_response_body(self.to_string()))
                .unwrap(),
        }
    }
}

pub(crate) type Result<T, E = Error> = std::result::Result<T, E>;

/// The function that `/ready` asks.
///
/// `None` means that the node is ready. `/ready` then answers 200. `Some(reason)` means that
/// the node is not ready. `/ready` then answers 503 with the reason in the body.
pub type ReadinessCheck = Arc<dyn Fn() -> Option<String> + Send + Sync>;

/// Returns a [`ReadinessCheck`] that always says "ready".
pub fn always_ready() -> ReadinessCheck {
    Arc::new(|| None)
}

/// A member of the cluster.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Member {
    pub id: u64,
    pub address: String,
    /// False: the node only answers queries, or it does not have all data yet.
    pub voter: bool,
}

/// The cluster, as this node sees it.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ClusterStatus {
    pub node: u64,
    pub cluster_id: Option<String>,
    pub leader: Option<u64>,
    pub term: u64,
    /// The format that the cluster uses, and the newest one that this node can read.
    pub format: u8,
    pub newest_format: u8,
    pub members: Vec<Member>,
    pub applied: u64,
    pub generations: usize,
    pub files: usize,
    /// The files that are no longer live and still in the bucket.
    pub trash: usize,
    /// The errors of the last flush, merge, and deletion on this node.
    pub flush_error: Option<String>,
    pub compaction_error: Option<String>,
    pub deletion_error: Option<String>,
}

/// Shows and changes the members of the cluster. The paths need an admin token.
#[async_trait::async_trait]
pub trait ClusterControl: std::fmt::Debug + Send + Sync {
    fn status(&self) -> ClusterStatus;
    async fn add_node(&self, id: u64, address: String, votes: bool) -> Result<(), String>;
    async fn remove_node(&self, id: u64) -> Result<(), String>;
}

#[derive(Debug, Deserialize)]
struct AddNodeRequest {
    id: u64,
    address: String,
    /// The node only answers queries. It has no vote.
    #[serde(default)]
    query_only: bool,
}

#[derive(Debug, Deserialize)]
struct RemoveNodeRequest {
    id: u64,
}

/// The names that `/ping` reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerIdentity {
    /// The value of the field `product_name`.
    pub product_name: String,
    /// The value of the field `version` and of the version header.
    pub version: String,
    /// The value of the field `revision`. This is usually the short hash of the source commit.
    pub revision: String,
    /// The value of the build header.
    pub build: String,
}

impl Default for ServerIdentity {
    fn default() -> Self {
        Self {
            product_name: crate::PRODUCT_NAME.to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            revision: UNKNOWN_VAL.to_string(),
            build: crate::PRODUCT_NAME.to_string(),
        }
    }
}

pub struct HttpApi {
    common_state: CommonServerState,
    write_buffer: Arc<dyn WriteBuffer>,
    time_provider: Arc<dyn TimeProvider>,
    pub(crate) queries: Arc<dyn QueryService>,
    max_request_bytes: usize,
    authorizer: Arc<dyn AuthProvider>,
    readiness: ReadinessCheck,
    query_preference: ReadinessCheck,
    cluster: Option<Arc<dyn ClusterControl>>,
    query_control: QueryControl,
    identity: ServerIdentity,
}

impl Debug for HttpApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpApi")
            .field("max_request_bytes", &self.max_request_bytes)
            .field("query_control", &self.query_control)
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}

impl HttpApi {
    /// Makes the API with the defaults: all endpoints are allowed, `/ready` always answers
    /// 200, there is no query timeout and no query guard.
    pub fn new(
        common_state: CommonServerState,
        time_provider: Arc<dyn TimeProvider>,
        write_buffer: Arc<dyn WriteBuffer>,
        queries: Arc<dyn QueryService>,
        max_request_bytes: usize,
        authorizer: Arc<dyn AuthProvider>,
    ) -> Self {
        let query_control = QueryControl::new(&common_state.metrics, QueryTimeout::disabled());
        Self {
            common_state,
            time_provider,
            write_buffer,
            queries,
            max_request_bytes,
            authorizer,
            readiness: always_ready(),
            query_preference: always_ready(),
            cluster: None,
            query_control,
            identity: ServerIdentity::default(),
        }
    }

    /// Sets the function that `/ready` asks.
    pub fn with_readiness(mut self, readiness: ReadinessCheck) -> Self {
        self.readiness = readiness;
        self
    }

    /// Sets the function that `/ready/queries` asks.
    pub fn with_query_preference(mut self, preference: ReadinessCheck) -> Self {
        self.query_preference = preference;
        self
    }

    /// Adds the paths that show and change the members of the cluster.
    pub fn with_cluster(mut self, cluster: Arc<dyn ClusterControl>) -> Self {
        self.cluster = Some(cluster);
        self
    }

    /// Sets the maximum duration of a query, for HTTP and for Flight.
    ///
    /// The caller can keep a clone of `timeout` and change the value while the server runs.
    pub fn with_query_timeout(mut self, timeout: QueryTimeout) -> Self {
        self.query_control = self.query_control.with_timeout(timeout);
        self
    }

    /// Sets the names that `/ping` reports.
    pub fn with_identity(mut self, identity: ServerIdentity) -> Self {
        self.identity = identity;
        self
    }

    pub(crate) fn query_control(&self) -> QueryControl {
        self.query_control.clone()
    }
}

impl HttpApi {
    async fn write_lp(&self, req: Request) -> Result<Response> {
        let query = req.uri().query().ok_or(Error::MissingWriteParams)?;
        let params: WriteParams = serde_urlencoded::from_str(query)?;
        validate_db_name(&params.db)?;
        self.authorize_database(
            request_token_id(&req),
            &params.db,
            DatabaseActions::from(DatabaseActions::WRITE),
        )
        .await?;
        // DatabaseName contains additional validation; do it early
        let database = DatabaseName::new(params.db)?;
        let body = self.read_body(req).await?;
        let body = std::str::from_utf8(&body).map_err(Error::NonUtf8Body)?;

        let default_time = self.time_provider.now();

        let result = self
            .write_buffer
            .write_lp(
                database,
                body,
                default_time,
                params.accept_partial.unwrap_or(true),
                params.precision.unwrap_or(Precision::Auto),
                params.no_sync.unwrap_or(false),
            )
            .await?;

        if result.invalid_lines.is_empty() {
            ResponseBuilder::new()
                .status(StatusCode::NO_CONTENT)
                .body(empty_response_body())
                .map_err(Into::into)
        } else {
            Err(Error::PartialLpWrite(result))
        }
    }

    pub(crate) async fn create_admin_token(&self, _req: Request) -> Result<Response, Error> {
        let catalog = self.write_buffer.catalog();
        let (token_info, token) = catalog.create_admin_token(false).await?;

        let response = CreateTokenWithPermissionsResponse::from_token_info(token_info, token);
        let body = serde_json::to_vec(&response)?;

        let body = ResponseBuilder::new()
            .status(StatusCode::CREATED)
            .header(CONTENT_TYPE, "json")
            .body(bytes_to_response_body(body));

        Ok(body?)
    }

    pub(crate) async fn create_named_admin_token(&self, req: Request) -> Result<Response, Error> {
        let token_request: CreateNamedAdminTokenRequest = self.read_body_json(req).await?;
        let catalog = self.write_buffer.catalog();
        let (token_info, token) = catalog
            .create_named_admin_token(token_request.token_name, token_request.expiry_secs)
            .await?;

        let response = CreateTokenWithPermissionsResponse::from_token_info(token_info, token);
        let body = serde_json::to_vec(&response)?;

        let body = ResponseBuilder::new()
            .status(StatusCode::CREATED)
            .header(CONTENT_TYPE, "json")
            .body(bytes_to_response_body(body));

        Ok(body?)
    }

    /// Creates a token with permissions for named resources. From the fork.
    pub(crate) async fn create_scoped_token(&self, req: Request) -> Result<Response, Error> {
        let request: CreateScopedTokenRequest = self.read_body_json(req).await?;
        let catalog = self.write_buffer.catalog();

        // The catalog validates the resource types, the names (or `*`) and the action names.
        // It resolves the names to ids.
        let permissions = request
            .permissions
            .into_iter()
            .map(|perm| influxdb3_authz::permissions::PermissionDetailsSpec {
                resource_type: perm.resource_type,
                resource_identifier: perm.resource_names,
                actions: perm.actions,
            })
            .collect();
        let (token_info, token) = catalog
            .create_token_with_permission(permissions, request.token_name, request.expiry_secs)
            .await?;

        let response = CreateTokenWithPermissionsResponse::from_token_info(token_info, token);
        let body = serde_json::to_vec(&response)?;

        let body = ResponseBuilder::new()
            .status(StatusCode::CREATED)
            .header(CONTENT_TYPE, "json")
            .body(bytes_to_response_body(body));

        Ok(body?)
    }

    pub(crate) async fn regenerate_admin_token(&self, _req: Request) -> Result<Response, Error> {
        let catalog = self.write_buffer.catalog();
        let (token_info, token) = catalog.create_admin_token(true).await?;

        let response = CreateTokenWithPermissionsResponse::from_token_info(token_info, token);
        let body = serde_json::to_vec(&response)?;

        let body = ResponseBuilder::new()
            .status(StatusCode::CREATED)
            .header(CONTENT_TYPE, "json")
            .body(bytes_to_response_body(body));

        Ok(body?)
    }

    /// The maximum size of a request body in bytes.
    pub(crate) fn max_request_bytes(&self) -> usize {
        self.max_request_bytes
    }

    async fn query_sql(&self, req: Request) -> Result<Response> {
        let token_id = request_token_id(&req);
        let version = req.version();
        let (database, query_str, format, params) =
            self.extract_query_request::<String>(req).await?;
        self.authorize_database(
            token_id,
            &database,
            DatabaseActions::from(DatabaseActions::READ),
        )
        .await?;

        // Upstream writes the query text at the INFO level. The text can contain data of the
        // user. Thus it is at the DEBUG level here.
        info!(%database, ?format, "handling query_sql");
        debug!(%database, %query_str, "text of the query");

        // The query starts here. This call takes the query guard, before planning.
        let mut ctx = self.query_control.start(Protocol::Http);
        ctx.set_database(&database);
        ctx.set_query_text(&query_str);

        let query = Query::new(database, Statement::Sql(query_str, params));
        let run = self.run_query(query, format, version);
        let result = ctx.with_deadline(run).await;

        query_response(ctx, format, result)
    }

    async fn run_query(
        &self,
        query: Query,
        format: QueryFormat,
        version: Version,
    ) -> Result<QueryOutput> {
        let stream = self.queries.query(query).await?;
        let output = encode_record_batch_stream(stream, format).await?;
        complete_for_old_client(output, version).await
    }

    async fn query_influxql(&self, req: Request) -> Result<Response> {
        let token_id = request_token_id(&req);
        let version = req.version();
        let (database, query_str, format, params) =
            self.extract_query_request::<Option<String>>(req).await?;

        info!(?database, ?format, "handling query_influxql");
        debug!(?database, %query_str, "text of the query");

        let read = self.queries.reads(query_str.clone()).await;
        let resolved = read
            .map_err(Error::from)
            .and_then(|reads| resolve_database(database.clone(), reads));
        let (database, all_databases) = match resolved {
            Ok(resolved) => resolved,
            Err(error) => {
                // The statement is not valid. This is a failure in planning.
                QueryContext::log_failed(
                    Protocol::Http,
                    database.as_deref().unwrap_or(""),
                    Some(&query_str),
                    &error,
                );
                return Err(Error::QueryFailed(Box::new(error)));
            }
        };

        // Authorize against the resolved database. Statements without one (SHOW DATABASES,
        // SHOW RETENTION POLICIES without ON) span every database, so they need a wildcard
        // read grant.
        // SHOW DATABASES returns all databases, also when the request names one database.
        let one_database = database.as_deref().filter(|_| !all_databases);
        match one_database {
            Some(db) => {
                self.authorize_database(token_id, db, DatabaseActions::from(DatabaseActions::READ))
                    .await?
            }
            None => {
                self.authorize_access(
                    token_id,
                    AccessRequest::MaybeDatabase(
                        None,
                        DatabaseActions::from(DatabaseActions::READ),
                    ),
                )
                .await?
            }
        }

        // The query starts here. This call takes the query guard, before planning.
        let mut ctx = self.query_control.start(Protocol::Http);
        if let Some(database) = &database {
            ctx.set_database(database);
        }
        ctx.set_query_text(&query_str);

        let query = Query::new(
            database.unwrap_or_default(),
            Statement::InfluxQl(query_str, params),
        );
        let run = self.run_query(query, format, version);
        let result = ctx.with_deadline(run).await;

        query_response(ctx, format, result)
    }

    /// Says that the process is alive. The answer does not depend on the state of the node.
    fn health(&self) -> Result<Response> {
        let response_body = "OK";
        Ok(ResponseBuilder::new()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(bytes_to_response_body(response_body.to_string()))?)
    }

    /// Says if the node can serve requests. The answer comes from the [`ReadinessCheck`].
    fn ready(&self) -> Result<Response> {
        Self::answer_check(&self.readiness)
    }

    /// Says if a load balancer must prefer this node for queries. A node that does not prefer
    /// them answers them too.
    fn ready_for_queries(&self) -> Result<Response> {
        Self::answer_check(&self.query_preference)
    }

    fn cluster(&self) -> Result<&Arc<dyn ClusterControl>> {
        let missing = Error::NotSupported("the members of the cluster");
        self.cluster.as_ref().ok_or(missing)
    }

    fn cluster_status(&self) -> Result<Response> {
        let body = serde_json::to_string(&self.cluster()?.status())?;
        Ok(ResponseBuilder::new()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/json")
            .body(bytes_to_response_body(body))?)
    }

    async fn add_node(&self, req: Request) -> Result<Response> {
        let AddNodeRequest {
            id,
            address,
            query_only,
        } = self.read_body_json(req).await?;
        Self::answer_change(self.cluster()?.add_node(id, address, !query_only).await)
    }

    async fn remove_node(&self, req: Request) -> Result<Response> {
        let query = req.uri().query().unwrap_or("");
        let RemoveNodeRequest { id } = serde_urlencoded::from_str(query)?;
        Self::answer_change(self.cluster()?.remove_node(id).await)
    }

    fn answer_change(result: std::result::Result<(), String>) -> Result<Response> {
        let (status, text) = match result {
            Ok(()) => (StatusCode::OK, String::new()),
            Err(error) => (StatusCode::CONFLICT, error),
        };
        Ok(ResponseBuilder::new()
            .status(status)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(bytes_to_response_body(text))?)
    }

    fn answer_check(check: &ReadinessCheck) -> Result<Response> {
        match check() {
            None => Ok(ResponseBuilder::new()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(bytes_to_response_body("OK".to_string()))?),
            Some(reason) => Ok(ResponseBuilder::new()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header(CONTENT_TYPE, "text/plain; charset=utf-8")
                .header("retry-after", "5")
                .body(bytes_to_response_body(reason))?),
        }
    }

    fn ping(&self) -> Result<Response> {
        let process_uuid = ProcessUuidWrapper::new();
        let body = serde_json::to_string(&PingResponse {
            product_name: self.identity.product_name.clone(),
            version: self.identity.version.clone(),
            revision: self.identity.revision.clone(),
            process_id: *process_uuid.get(),
        })?;

        // Clients of the v1 API expect a time-based UUID.
        let request_id = Uuid::now_v7().as_hyphenated().to_string();

        ResponseBuilder::new()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/json")
            .header("Request-Id", request_id.clone())
            .header("X-Taktlog-Build", self.identity.build.clone())
            .header("X-Taktlog-Version", self.identity.version.clone())
            .header("X-Request-Id", request_id)
            .body(bytes_to_response_body(body))
            .map_err(Into::into)
    }

    fn handle_metrics(&self) -> Result<Response> {
        let body = encode_metrics(&self.common_state.metrics);

        Ok(ResponseBuilder::new()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")
            .body(bytes_to_response_body(body))?)
    }

    /// Parse the request's body into raw bytes, applying the configured size
    /// limits and decoding any content encoding.
    async fn read_body(&self, req: Request) -> Result<Bytes> {
        let encoding = req
            .headers()
            .get(&CONTENT_ENCODING)
            .map(|v| v.to_str().map_err(Error::NonUtf8ContentEncodingHeader))
            .transpose()?;
        let content_length = req.headers().get(&CONTENT_LENGTH).cloned();
        let ungzip = match encoding {
            None | Some("identity") => false,
            Some("gzip") => true,
            Some(v) => return Err(Error::InvalidContentEncoding(v.to_string())),
        };

        let mut payload = req.into_body();

        // we can't trust the content-length header, but if it's present and seems reasonable,
        // defined here as a quarter of the max or less, we will preallocate that amount
        // This may allocate unnecessarily if actual content is smaller, if the first frame
        // is bigger than the max or if the client has already hung up. All the more reason to
        // allocate less than the max.
        let quarter_of_max: usize = self.max_request_bytes / 4;
        let mut body = match content_length
            .as_ref()
            .and_then(|len| len.to_str().ok())
            .and_then(|len_str| len_str.parse().ok())
        {
            Some(len) if len < quarter_of_max => BytesMut::with_capacity(len),
            _ => BytesMut::new(),
        };
        while let Some(frame) = payload.frame().await {
            let frame = frame.map_err(Error::ClientHangup)?;
            if let Some(chunk) = frame.data_ref() {
                // limit max size of in-memory payload
                if (body.len() + chunk.len()) > self.max_request_bytes {
                    return Err(Error::RequestSizeExceeded(self.max_request_bytes));
                }
                body.extend_from_slice(chunk);
            }
        }
        let body = body.freeze();

        // If the body is not compressed, return early.
        if !ungzip {
            return Ok(body);
        }

        // Unzip the gzip-encoded content
        use std::io::Read;
        let decoder = flate2::read::MultiGzDecoder::new(&body[..]);

        // Read at most max_request_bytes bytes to prevent a decompression bomb
        // based DoS.
        //
        // In order to detect if the entire stream ahs been read, or truncated,
        // read an extra byte beyond the limit and check the resulting data
        // length - see the max_request_size_truncation test.
        let mut decoder = decoder.take((self.max_request_bytes as u64).saturating_add(1));
        let mut decoded_data = Vec::new();
        decoder
            .read_to_end(&mut decoded_data)
            .map_err(Error::InvalidGzip)?;

        // If the length is max_size+1, the decoded data is at least max_size+1 bytes in
        // length, and possibly longer, but truncated.
        if decoded_data.len() > self.max_request_bytes {
            return Err(Error::RequestSizeExceeded(self.max_request_bytes));
        }

        Ok(decoded_data.into())
    }

    async fn authenticate_request(&self, req: &mut Request) -> Result<(), AuthenticationError> {
        // We won't need the authorization header anymore and we don't want to accidentally log it.
        // Take it out so we can use it and not log it later by accident.
        let auth_token = req
            .headers_mut()
            .remove(AUTHORIZATION)
            .map(validate_auth_header)
            .transpose()?;

        let token_id = self
            .authorizer
            .authenticate(auth_token.clone())
            .await
            .map_err(|e| {
                error!(
                    ?e,
                    path = req.uri().path_and_query().map(|pq| pq.path()),
                    "cannot authenticate token"
                );
                AuthenticationError::Unauthenticated
            })?;

        // Extend the request with the token, which can be looked up later in authorization
        req.extensions_mut().insert(token_id);

        Ok(())
    }

    async fn extract_query_request<D: DeserializeOwned>(
        &self,
        req: Request,
    ) -> Result<(D, String, QueryFormat, Params)> {
        let header_format = QueryFormat::try_from_headers(req.headers())?;
        let request = match *req.method() {
            Method::GET => {
                let query = req.uri().query().ok_or(Error::MissingQueryParams)?;
                let r = serde_urlencoded::from_str::<QueryRequest<D, Option<QueryFormat>, String>>(
                    query,
                )?;
                QueryRequest {
                    database: r.database,
                    query_str: r.query_str,
                    format: r.format,
                    params: r.params.map(|s| serde_json::from_str(&s)).transpose()?,
                }
            }
            Method::POST => {
                let body = self.read_body(req).await?;
                serde_json::from_slice(body.as_ref())?
            }
            _ => return Err(Error::UnsupportedMethod),
        };

        let format = request.format.unwrap_or(header_format);
        let params: StatementParams = request.params.unwrap_or_default();
        Ok((
            request.database,
            request.query_str,
            format,
            encode_params(params),
        ))
    }

    /// Runs one InfluxQL statement of the `/api/v3/query_influxql` endpoint.
    /// Create a new distinct value cache given the [`DistinctCacheCreateRequest`] arguments in the request
    /// body.
    ///
    /// If the result is to create a cache that already exists, with the same configuration, this
    /// will respond with a 204 NOT CREATED. If an existing cache would be overwritten with a
    /// different configuration, that is a 400 BAD REQUEST
    async fn configure_distinct_cache_create(&self, req: Request) -> Result<Response> {
        let args = self.read_body_json(req).await?;
        info!(?args, "create distinct value cache request");
        let DistinctCacheCreateRequest {
            db,
            table,
            name,
            columns,
            max_cardinality,
            max_age,
        } = args;
        match self
            .write_buffer
            .catalog()
            .create_distinct_cache_committed(
                &db,
                &table,
                ApiNodeSpec::All,
                name.as_deref(),
                &columns.iter().map(String::as_str).collect::<Vec<_>>(),
                max_cardinality.into(),
                max_age.into(),
            )
            .await
        {
            Ok(committed) => {
                let op = DatabaseCatalogOp::CreateDistinctCache(
                    influxdb3_catalog::log::DistinctCacheDefinition::from(
                        committed.output.as_ref(),
                    ),
                );
                let body = self.legacy_cache_create_response(
                    &db,
                    op,
                    committed.sequence,
                    committed.time_ns,
                )?;
                ResponseBuilder::new()
                    .status(StatusCode::CREATED)
                    .header(CONTENT_TYPE, "application/json")
                    .body(bytes_to_response_body(body))
                    .map_err(Into::into)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Build a v2-shaped (`OrderedCatalogBatch`) JSON response for a cache-create
    /// operation, preserving the wire contract clients deserialize.
    fn legacy_cache_create_response(
        &self,
        db_name: &str,
        op: DatabaseCatalogOp,
        sequence: CatalogSequenceNumber,
        time_ns: i64,
    ) -> Result<Vec<u8>> {
        let catalog = self.write_buffer.catalog();
        let db = catalog
            .db_schema(db_name)
            .ok_or_else(|| CatalogError::NotFound(db_name.to_string()))?;
        let batch = OrderedCatalogBatch::new(
            CatalogBatch::Database(DatabaseBatch {
                time_ns,
                database_id: db.id,
                database_name: Arc::clone(&db.name),
                ops: vec![op],
            }),
            sequence,
        );
        Ok(serde_json::to_vec(&batch)?)
    }

    /// Delete a distinct value cache entry with the given [`DistinctCacheDeleteRequest`] parameters
    ///
    /// The parameters must be passed in either the query string or the body of the request as JSON.
    async fn configure_distinct_cache_delete(&self, req: Request) -> Result<Response> {
        let DistinctCacheDeleteRequest { db, table, name } = if let Some(query) = req.uri().query()
        {
            serde_urlencoded::from_str(query)?
        } else {
            self.read_body_json(req).await?
        };

        self.write_buffer
            .catalog()
            .delete_distinct_cache(&db, &table, &name)
            .await?;

        ResponseBuilder::new()
            .status(StatusCode::OK)
            .body(empty_response_body())
            .map_err(Into::into)
    }

    /// Create a new last value cache given the [`LastCacheCreateRequest`] arguments in the request body.
    async fn configure_last_cache_create(&self, req: Request) -> Result<Response> {
        let LastCacheCreateRequest {
            db,
            table,
            name,
            key_columns,
            value_columns,
            count,
            ttl,
        } = self.read_body_json(req).await?;
        match self
            .write_buffer
            .catalog()
            .create_last_cache_committed(
                &db,
                &table,
                ApiNodeSpec::All,
                name.as_deref(),
                key_columns.as_deref(),
                value_columns.as_deref(),
                count.into(),
                ttl.into(),
            )
            .await
        {
            Ok(committed) => {
                let op = DatabaseCatalogOp::CreateLastCache(
                    influxdb3_catalog::log::LastCacheDefinition::from(committed.output.as_ref()),
                );
                let body = self.legacy_cache_create_response(
                    &db,
                    op,
                    committed.sequence,
                    committed.time_ns,
                )?;
                ResponseBuilder::new()
                    .status(StatusCode::CREATED)
                    .header(CONTENT_TYPE, "application/json")
                    .body(bytes_to_response_body(body))
                    .map_err(Into::into)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Delete a last cache entry with the given [`LastCacheDeleteRequest`] parameters
    ///
    /// This will first attempt to parse the parameters from the URI query string, if a query string
    /// is provided, but if not, will attempt to parse them from the request body as JSON.
    async fn configure_last_cache_delete(&self, req: Request) -> Result<Response> {
        let LastCacheDeleteRequest { db, table, name } = if let Some(query) = req.uri().query() {
            serde_urlencoded::from_str(query)?
        } else {
            self.read_body_json(req).await?
        };

        self.write_buffer
            .catalog()
            .delete_last_cache(&db, &table, &name)
            .await?;

        ResponseBuilder::new()
            .status(StatusCode::OK)
            .body(empty_response_body())
            .map_err(Into::into)
    }

    async fn show_databases(&self, req: Request) -> Result<Response> {
        // Lists every database, so it needs a wildcard read grant.
        self.authorize_access(
            request_token_id(&req),
            AccessRequest::MaybeDatabase(None, DatabaseActions::from(DatabaseActions::READ)),
        )
        .await?;
        let query = req.uri().query().unwrap_or("");
        let ShowDatabasesRequest {
            format,
            show_deleted,
        } = serde_urlencoded::from_str(query)?;
        let query = Query::new("", Statement::Databases(show_deleted));
        let stream = self.queries.query(query).await?;
        ResponseBuilder::new()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, format.as_content_type())
            .body(record_batch_stream_to_body(stream, format).await?)
            .map_err(Into::into)
    }

    async fn create_database(&self, req: Request) -> Result<Response> {
        let CreateDatabaseRequest {
            db,
            retention_period,
            schema_mode,
        } = self.read_body_json(req).await?;
        validate_db_name(&db)?;
        if matches!(schema_mode, SchemaMode::Explicit) {
            return Err(Error::NotSupported("explicit schema mode"));
        }
        self.write_buffer
            .catalog()
            .create_database_opts(
                &db,
                influxdb3_catalog::catalog::CreateDatabaseOptions {
                    retention_period,
                    schema_mode,
                },
            )
            .await?;
        Ok(Response::new(empty_response_body()))
    }

    async fn update_database(&self, req: Request) -> Result<Response> {
        let update_req = self.read_body_json::<UpdateDatabaseRequest>(req).await?;

        match update_req.retention_period {
            Some(duration) => {
                info!(
                    database = %update_req.db,
                    retention_period_secs = duration.as_secs(),
                    "setting retention period for database"
                );

                self.write_buffer
                    .catalog()
                    .set_retention_period_for_database(&update_req.db, duration)
                    .await?;
            }
            None => {
                info!(
                    database = %update_req.db,
                    "clearing retention period for database"
                );

                self.write_buffer
                    .catalog()
                    .clear_retention_period_for_database(&update_req.db)
                    .await?;
            }
        }

        Ok(Response::new(empty_response_body()))
    }

    async fn delete_database(&self, req: Request) -> Result<Response> {
        let query = req.uri().query().unwrap_or("");
        let delete_req = serde_urlencoded::from_str::<DeleteDatabaseRequest>(query)?;

        let hard_delete_time = match delete_req.hard_delete_at.unwrap_or_default() {
            influxdb3_types::http::HardDeletionTime::Never => HardDeletionTime::Never,
            influxdb3_types::http::HardDeletionTime::Now => HardDeletionTime::Now,
            influxdb3_types::http::HardDeletionTime::Default => HardDeletionTime::Default,
            influxdb3_types::http::HardDeletionTime::Timestamp(ts) => {
                let time = Time::from_datetime(DateTime::parse_from_rfc3339(&ts)?.to_utc());
                if time < self.time_provider.now() {
                    HardDeletionTime::Now
                } else {
                    HardDeletionTime::Timestamp(time)
                }
            }
        };

        self.write_buffer
            .catalog()
            .soft_delete_database(&delete_req.db, hard_delete_time, DeletionScope::default())
            .await?;
        Ok(Response::new(empty_response_body()))
    }

    async fn create_table(&self, req: Request) -> Result<Response> {
        let CreateTableRequest {
            db,
            table,
            tags,
            fields,
        } = self.read_body_json(req).await?;
        validate_db_name(&db)?;
        self.write_buffer
            .catalog()
            .create_table(
                &db,
                &table,
                &tags,
                &fields
                    .into_iter()
                    .map(|field| (field.name, field.r#type.into()))
                    .collect::<Vec<(String, FieldDataType)>>(),
            )
            .await?;
        Ok(Response::new(empty_response_body()))
    }

    async fn patch_table(&self, req: Request) -> Result<Response> {
        let PatchTableRequest {
            db,
            table,
            tags,
            fields,
        } = self.read_body_json(req).await?;
        validate_db_name(&db)?;
        // A request that names no columns would commit nothing; report that
        // rather than returning 200 for a no-op.
        if tags.is_empty() && fields.is_empty() {
            return Err(Error::InvalidRequest(
                "at least one of tags or fields is required".to_string(),
            ));
        }
        self.write_buffer
            .catalog()
            .add_table_columns(
                &db,
                &table,
                &tags,
                &fields
                    .into_iter()
                    .map(|field| (field.name, field.r#type.into()))
                    .collect::<Vec<(String, FieldDataType)>>(),
            )
            .await?;
        Ok(Response::new(empty_response_body()))
    }

    async fn delete_table(&self, req: Request) -> Result<Response> {
        let query = req.uri().query().unwrap_or("");
        let delete_req = serde_urlencoded::from_str::<DeleteTableRequest>(query)?;

        let hard_delete_time = match delete_req.hard_delete_at.unwrap_or_default() {
            influxdb3_types::http::HardDeletionTime::Never => HardDeletionTime::Never,
            influxdb3_types::http::HardDeletionTime::Now => HardDeletionTime::Now,
            influxdb3_types::http::HardDeletionTime::Default => HardDeletionTime::Default,
            influxdb3_types::http::HardDeletionTime::Timestamp(ts) => {
                let time = Time::from_datetime(DateTime::parse_from_rfc3339(&ts)?.to_utc());
                if time < self.time_provider.now() {
                    HardDeletionTime::Now
                } else {
                    HardDeletionTime::Timestamp(time)
                }
            }
        };

        self.write_buffer
            .catalog()
            .soft_delete_table(
                &delete_req.db,
                &delete_req.table,
                hard_delete_time,
                DeletionScope::default(),
            )
            .await?;
        Ok(ResponseBuilder::new()
            .status(StatusCode::OK)
            .body(empty_response_body())?)
    }

    async fn delete_token(&self, req: Request) -> Result<Response> {
        let query = req.uri().query().unwrap_or("");
        let delete_req = serde_urlencoded::from_str::<TokenDeleteRequest>(query)?;
        self.write_buffer
            .catalog()
            .delete_token(&delete_req.token_name)
            .await?;
        Ok(ResponseBuilder::new()
            .status(StatusCode::OK)
            .body(empty_response_body())?)
    }

    async fn read_body_json<ReqBody: DeserializeOwned>(&self, req: Request) -> Result<ReqBody> {
        if !json_content_type(req.headers()) {
            return Err(Error::InvalidContentType {
                expected: mime::APPLICATION_JSON,
            });
        }
        let bytes = self.read_body(req).await?;
        serde_json::from_slice(&bytes).map_err(Into::into)
    }

    pub(crate) async fn set_retention_period_for_database(
        &self,
        req: Request,
    ) -> Result<Response, Error> {
        #[derive(Deserialize)]
        struct SetRetentionPeriod {
            db: String,
            duration: String,
        }

        let query = req.uri().query().unwrap_or("");
        let create_req = serde_urlencoded::from_str::<SetRetentionPeriod>(query)?;
        let catalog = self.write_buffer.catalog();

        let duration: Duration = create_req
            .duration
            .parse::<humantime::Duration>()
            .map_err(Error::ParsingHumanTime)?
            .into();

        info!(
            database = %create_req.db,
            retention_period_secs = duration.as_secs(),
            "setting retention period for database"
        );

        catalog
            .set_retention_period_for_database(create_req.db.as_str(), duration)
            .await?;

        let body = ResponseBuilder::new()
            .status(StatusCode::NO_CONTENT)
            .body(empty_response_body());

        Ok(body?)
    }

    pub(crate) async fn clear_retention_period_for_database(
        &self,
        req: Request,
    ) -> Result<Response, Error> {
        #[derive(Deserialize)]
        struct ClearRetentionPeriod {
            db: String,
        }

        let query = req.uri().query().unwrap_or("");
        let catalog = self.write_buffer.catalog();
        let delete_req = serde_urlencoded::from_str::<ClearRetentionPeriod>(query)?;

        info!(
            database = %delete_req.db,
            "clearing retention period for database"
        );

        catalog
            .clear_retention_period_for_database(delete_req.db.as_str())
            .await?;

        let body = ResponseBuilder::new()
            .status(StatusCode::NO_CONTENT)
            .body(empty_response_body());

        Ok(body?)
    }

    /// Authorizes `actions` on the database with the name `db`. From the fork.
    ///
    /// A database that is not in the catalog (for example a database that this write creates)
    /// only matches a grant for all databases.
    async fn authorize_database(
        &self,
        token_id: Option<TokenId>,
        db: &str,
        actions: DatabaseActions,
    ) -> Result<()> {
        let catalog = self.write_buffer.catalog();
        let mut db_id = catalog.db_name_to_id(db);
        if db_id.is_none() && self.authorizer.should_check_token() {
            // A different node can have made it.
            self.queries.refresh().await?;
            db_id = catalog.db_name_to_id(db);
        }
        self.authorize_access(token_id, AccessRequest::MaybeDatabase(db_id, actions))
            .await
    }

    async fn authorize_access(
        &self,
        token_id: Option<TokenId>,
        request: AccessRequest,
    ) -> Result<()> {
        let token_id = token_id.ok_or(Error::Unauthenticated)?;
        self.authorizer
            .authorize_action(Some(&Subject::Token(token_id)), request)
            .await
            .map_err(|_| Error::ResourceAuthorization(ResourceAuthorizationError::Unauthorized))
    }

    async fn authorize_admin(&self, req: &Request) -> Result<TokenId> {
        let token_id = req
            .extensions()
            .get::<TokenId>()
            .copied()
            .ok_or(Error::Unauthenticated)?;

        self.authorizer
            .authorize_action(Some(&Subject::Token(token_id)), AccessRequest::Admin)
            .await
            .map_err(|_| Error::ResourceAuthorization(ResourceAuthorizationError::Unauthorized))?;

        Ok(token_id)
    }
}

/// Request definition for the `POST /api/v3/configure/token` API. From the fork.
#[derive(Debug, Deserialize, Serialize)]
pub struct CreateScopedTokenRequest {
    pub token_name: String,
    pub permissions: Vec<PermissionRequest>,
    pub expiry_secs: Option<u64>,
}

/// One permission of a [`CreateScopedTokenRequest`]. From the fork.
///
/// An example is `{"resource_type": "db", "resource_names": ["mydb"], "actions": ["read"]}`.
/// The resource name `*` means all resources of the type.
#[derive(Debug, Deserialize, Serialize)]
pub struct PermissionRequest {
    pub resource_type: String,
    pub resource_names: Vec<String>,
    pub actions: Vec<String>,
}

/// Gives the metrics of the upstream crates a name without the product name of upstream: the
/// prefix `influxdb_` or `influxdb3_` becomes `upstream_`. Labels and help texts stay.
fn rename_upstream_metrics(text: &[u8]) -> Vec<u8> {
    let mut result = Vec::with_capacity(text.len());
    for line in text.split_inclusive(|byte| *byte == b'\n') {
        let start = [&b"# HELP "[..], b"# TYPE "]
            .iter()
            .find(|comment| line.starts_with(comment))
            .map_or(0, |comment| comment.len());
        let (comment, name) = line.split_at(start);
        result.extend_from_slice(comment);
        let rest = [&b"influxdb_"[..], b"influxdb3_"]
            .iter()
            .find_map(|prefix| name.strip_prefix(*prefix));
        match rest {
            Some(rest) => {
                result.extend_from_slice(b"upstream_");
                result.extend_from_slice(rest);
            }
            None => result.extend_from_slice(name),
        }
    }
    result
}

/// Writes the metric registry in the Prometheus text format.
pub(crate) fn encode_metrics(registry: &metric::Registry) -> Vec<u8> {
    let mut text: Vec<u8> = Default::default();
    let mut reporter = metric_exporters::PrometheusTextEncoder::new(&mut text);
    registry.report(&mut reporter);
    let mut body = rename_upstream_metrics(&text);

    // Add required OpenMetrics EOF marker
    body.extend_from_slice(b"# EOF\n");
    body
}

/// Parses the one InfluxQL statement of a request and finds its database.
///
/// The database can be in the request parameter, in the statement, or in both.
fn resolve_database(database: Option<String>, reads: Reads) -> Result<(Option<String>, bool)> {
    let database = match (database, reads.db) {
        (Some(param_db), Some(query_db)) if param_db != query_db => {
            return Err(Error::InfluxqlDatabaseMismatch { param_db, query_db });
        }
        (database, named) => database.or(named),
    };
    if database.is_none() && !reads.needs_no_db {
        return Err(Error::InfluxqlNoDatabase);
    }
    Ok((database, reads.all_databases))
}

/// Check that the content type is application/json
fn json_content_type(headers: &HeaderMap) -> bool {
    let content_type = if let Some(content_type) = headers.get(CONTENT_TYPE) {
        content_type
    } else {
        return false;
    };

    let content_type = if let Ok(content_type) = content_type.to_str() {
        content_type
    } else {
        return false;
    };

    let mime = if let Ok(mime) = content_type.parse::<mime::Mime>() {
        mime
    } else {
        return false;
    };

    mime.type_() == "application"
        && (mime.subtype() == "json" || mime.suffix().is_some_and(|name| name == "json"))
}

fn validate_auth_header(header: HeaderValue) -> Result<Vec<u8>, AuthenticationError> {
    // Split the header value into two parts
    let mut header = header.to_str()?.split(' ');

    // Check that the header is the 'Bearer' or 'Token' auth scheme
    let auth_scheme = header.next().ok_or(AuthenticationError::MalformedRequest)?;
    if auth_scheme != "Bearer" && auth_scheme != "Token" && auth_scheme != "Basic" {
        return Err(AuthenticationError::MalformedRequest);
    }

    // Get the token that we want to hash to check the request is valid
    let token = header.next().ok_or(AuthenticationError::MalformedRequest)?;

    // There should only be two parts the 'Bearer' scheme and the actual
    // token, error otherwise
    if header.next().is_some() {
        return Err(AuthenticationError::MalformedRequest);
    }

    let token = if auth_scheme == "Basic" {
        token_part_as_bytes(token)?
    } else {
        token.as_bytes().to_vec()
    };

    Ok(token)
}

fn token_part_as_bytes(token: &str) -> Result<Vec<u8>, AuthenticationError> {
    let decoded = B64_STANDARD.decode(token).map_err(|err| {
        error!(?err, "cannot decode basic auth token");
        AuthenticationError::MalformedRequest
    })?;

    let token_parts_string = String::from_utf8(decoded).map_err(|err| {
        error!(?err, "cannot decode basic auth token to string");
        AuthenticationError::MalformedRequest
    })?;

    let token_parts = token_parts_string.rsplit_once(":");
    let (username, token_part) = token_parts.ok_or_else(|| {
        error!("cannot find token part in decoded basic auth token");
        AuthenticationError::MalformedRequest
    })?;

    if username.contains(":") {
        error!("token username/password contains ':' which is not allowed");
        return Err(AuthenticationError::MalformedRequest);
    }

    Ok(token_part.as_bytes().to_vec())
}

/// Validate a database name
///
/// A valid name:
/// - Starts with a letter or a number
/// - Is ASCII, not UTF-8
/// - Contains only letters, numbers, underscores, or hyphens, or a single forward slash
/// - If a single slash ('/') is used, it separates the database name
///   from the retention policy name, e.g., '<db_name>/<rp_name>' to comply
///   with v1 database naming schemes.
/// - is not too long
fn validate_db_name(name: &str) -> Result<(), ValidateDbNameError> {
    if name.is_empty() {
        return Err(ValidateDbNameError::Empty);
    }
    if name.len() > MAXIMUM_DATABASE_NAME_LENGTH {
        return Err(ValidateDbNameError::NameTooLong);
    }
    let mut is_first_char = true;
    let mut rp_separator_found_already = false;
    let mut last_char = None;
    for grapheme in name.graphemes(true) {
        if grapheme.len() > 1 {
            // We don't support multibyte unicode chars
            return Err(ValidateDbNameError::InvalidChar);
        }
        let char = grapheme.as_bytes()[0] as char;
        if !is_first_char {
            match (rp_separator_found_already, char) {
                (true, NAMESPACE_RP_SEPARATOR) => {
                    return Err(ValidateDbNameError::InvalidRetentionPolicy);
                }
                (false, NAMESPACE_RP_SEPARATOR) => {
                    rp_separator_found_already = true;
                }
                (_, char)
                    // note: NAMESPACE_RP_SEPARATOR doesn't need to be in the allow list here as
                    // it is caught in the matches above
                    if !(char.is_ascii_alphanumeric() || char == '_' || char == '-') =>
                {
                    return Err(ValidateDbNameError::InvalidChar);
                }
                _ => (),
            }
        } else {
            if !char.is_ascii_alphanumeric() {
                return Err(ValidateDbNameError::InvalidStartChar);
            }
            is_first_char = false;
        }
        last_char.replace(char);
    }

    if last_char.is_some_and(|c| c == '/') {
        return Err(ValidateDbNameError::InvalidRetentionPolicy);
    }

    Ok(())
}

// v1 supports 255 chars for the database name and 255 chars for the
// retention policy name; we support those combined with a forward slash so
// 255*2+1.
const MAXIMUM_DATABASE_NAME_LENGTH: usize = 511;

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum ValidateDbNameError {
    #[error(
        "invalid character in database or rp name: must be ASCII, \
        containing only letters, numbers, underscores, or hyphens"
    )]
    InvalidChar,
    #[error("db name did not start with a number or letter")]
    InvalidStartChar,
    #[error(
        "db name with invalid retention policy, if providing a \
        retention policy name, must be of form '<db_name>/<rp_name>'"
    )]
    InvalidRetentionPolicy,
    #[error("db name cannot be empty")]
    Empty,
    #[error("db name too long: max {}", MAXIMUM_DATABASE_NAME_LENGTH)]
    NameTooLong,
}

/// The encoded result of a query.
enum QueryOutput {
    /// The full result. The server read the full record batch stream to make it.
    Complete(Bytes),
    /// The result in parts. The record batch stream is not at its end.
    Stream(BoxStream<'static, Result<Bytes, DataFusionError>>),
}

/// The error that ends the body of a streamed query response before the end of the result.
///
/// The server already sent the status 200 and a part of the body when this error occurs.
/// Thus the error cannot change the status. The body ends with this error instead of a normal
/// end. The HTTP implementation then aborts the response: an HTTP/1.1 connection closes
/// without the last chunk, an HTTP/2 stream gets a reset. The client sees a transport error
/// and not a complete response.
#[derive(Debug, Error)]
enum BodyError {
    #[error("{0}")]
    Query(DataFusionError),
    #[error("{0}")]
    Aborted(StreamAbort),
}

/// Makes the response of a query from the result of its planning and encoding.
///
/// `ctx` holds the query guard. For a streamed result, `ctx` goes to the task that owns the
/// record batch stream. For a complete result or an error, the record batch stream is already
/// dropped, and this function drops `ctx`.
fn query_response(
    ctx: QueryContext,
    format: QueryFormat,
    result: Result<Result<QueryOutput>, TimedOut>,
) -> Result<Response> {
    let output = match result {
        // `with_deadline` wrote the WARN line.
        Err(timed_out) => {
            return Err(Error::QueryFailed(Box::new(Error::QueryTimeout(timed_out))));
        }
        Ok(Err(error)) => {
            ctx.failed(&error);
            return Err(Error::QueryFailed(Box::new(error)));
        }
        Ok(Ok(output)) => output,
    };

    let body = match output {
        QueryOutput::Complete(bytes) => bytes_to_response_body(bytes),
        QueryOutput::Stream(chunks) => {
            let chunks = chunks
                // An empty chunk has no data for the client.
                .try_filter(|chunk| std::future::ready(!chunk.is_empty()))
                .map_err(BodyError::Query);
            stream_results_to_response_body(ctx.guard_stream(chunks, BodyError::Aborted))
        }
    };

    ResponseBuilder::new()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, format.as_content_type())
        .body(body)
        .map_err(Into::into)
}

/// Reads a streamed result to its end for a client that uses a protocol older than HTTP/1.1.
///
/// HTTP/1.0 has no chunked body. There the end of the connection is the normal end of a body
/// without a length. Thus such a client cannot see that the server stopped a streamed response
/// after an error, and a short result looks complete. With the full result in memory, an error
/// sets the status, and a complete response has a `content-length` header.
async fn complete_for_old_client(output: QueryOutput, version: Version) -> Result<QueryOutput> {
    match output {
        QueryOutput::Stream(chunks) if version < Version::HTTP_11 => {
            let parts: Vec<Bytes> = chunks.try_collect().await?;
            Ok(QueryOutput::Complete(Bytes::from(parts.concat())))
        }
        output => Ok(output),
    }
}

/// Encodes a record batch stream without the control of a query.
///
/// The record batch stream of a query goes through [`query_response`] instead.
async fn record_batch_stream_to_body(
    stream: Pin<Box<dyn RecordBatchStream + Send>>,
    format: QueryFormat,
) -> Result<ResponseBody, Error> {
    Ok(match encode_record_batch_stream(stream, format).await? {
        QueryOutput::Complete(bytes) => bytes_to_response_body(bytes),
        QueryOutput::Stream(chunks) => stream_results_to_response_body(chunks),
    })
}

async fn encode_record_batch_stream(
    mut stream: Pin<Box<dyn RecordBatchStream + Send>>,
    format: QueryFormat,
) -> Result<QueryOutput, Error> {
    // Check for an early error before building the body, so a streaming format
    // does not commit a 200 first. The materialized formats see the same batches.
    stream = check_for_first_error(stream).await?;
    match format {
        QueryFormat::Pretty => {
            let batches = stream.try_collect::<Vec<RecordBatch>>().await?;
            Ok(QueryOutput::Complete(Bytes::from(format!(
                "{}",
                pretty::pretty_format_batches(&batches)?
            ))))
        }
        QueryFormat::Parquet => {
            // Grab the first batch so that we can get the schema
            let Some(batch) = stream.next().await.transpose()? else {
                return Ok(QueryOutput::Complete(Bytes::new()));
            };
            let schema = batch.schema();

            let mut bytes = Vec::new();
            let mem_pool = Arc::new(UnboundedMemoryPool::default());
            let mut writer = TrackedMemoryArrowWriter::try_new(&mut bytes, schema, mem_pool)?;

            // Write the first batch we got and then continue writing batches
            writer.write(batch)?;
            while let Some(batch) = stream.next().await.transpose()? {
                writer.write(batch)?;
            }
            writer.close()?;
            Ok(QueryOutput::Complete(Bytes::from(bytes)))
        }
        QueryFormat::Csv => {
            struct CsvFuture {
                first_poll: bool,
                stream: Pin<Box<dyn RecordBatchStream + Send>>,
            }

            impl Future for CsvFuture {
                type Output = Option<Result<Bytes, DataFusionError>>;

                fn poll(
                    mut self: Pin<&mut Self>,
                    ctx: &mut std::task::Context<'_>,
                ) -> Poll<Self::Output> {
                    match self.stream.poll_next_unpin(ctx) {
                        Poll::Ready(Some(batch)) => {
                            let batch = match batch {
                                Ok(batch) => batch,
                                Err(e) => return Poll::Ready(Some(Err(e))),
                            };
                            let mut writer = if self.first_poll {
                                self.first_poll = false;
                                arrow_csv::Writer::new(Vec::new())
                            } else {
                                arrow_csv::WriterBuilder::new()
                                    .with_header(false)
                                    .build(Vec::new())
                            };
                            if let Err(err) = writer.write(&batch) {
                                Poll::Ready(Some(Err(err.into())))
                            } else {
                                Poll::Ready(Some(Ok(Bytes::from(writer.into_inner()))))
                            }
                        }
                        Poll::Ready(None) => Poll::Ready(None),
                        Poll::Pending => Poll::Pending,
                    }
                }
            }

            let mut future = CsvFuture {
                first_poll: true,
                stream,
            };
            Ok(QueryOutput::Stream(
                futures::stream::poll_fn(move |ctx| future.poll_unpin(ctx)).boxed(),
            ))
        }
        QueryFormat::Json => {
            struct JsonFuture {
                state: State,
                stream: Pin<Box<dyn RecordBatchStream + Send>>,
            }

            enum State {
                FirstPoll,
                Body,
                Done,
            }

            #[derive(Default, Debug)]
            struct JsonMiddle;

            impl arrow_json::writer::JsonFormat for JsonMiddle {
                fn start_row<W: std::io::Write>(
                    &self,
                    writer: &mut W,
                    _is_first_row: bool,
                ) -> std::result::Result<(), arrow_schema::ArrowError> {
                    writer.write_all(b",")?;

                    Ok(())
                }
            }

            impl Future for JsonFuture {
                type Output = Option<Result<Bytes, DataFusionError>>;

                fn poll(
                    mut self: Pin<&mut Self>,
                    ctx: &mut std::task::Context<'_>,
                ) -> Poll<Self::Output> {
                    match self.stream.poll_next_unpin(ctx) {
                        Poll::Ready(Some(batch)) => {
                            let batch = match batch {
                                Ok(batch) => batch,
                                Err(e) => return Poll::Ready(Some(Err(e))),
                            };
                            match self.state {
                                State::FirstPoll => {
                                    let mut writer = arrow_json::ArrayWriter::new(Vec::new());

                                    // If we have nothing in this batch just skip it.
                                    // The initial '[' will be added either on the first non-empty batch or as '[]' at the end.
                                    if batch.num_rows() == 0 {
                                        Poll::Ready(Some(Ok(Bytes::new())))
                                    } else if let Err(err) = writer.write(&batch) {
                                        Poll::Ready(Some(Err(err.into())))
                                    } else {
                                        self.state = State::Body;
                                        Poll::Ready(Some(Ok(Bytes::from(writer.into_inner()))))
                                    }
                                }
                                State::Body => {
                                    let mut writer = arrow_json::WriterBuilder::new()
                                        .build::<Vec<_>, JsonMiddle>(Vec::new());
                                    if let Err(err) = writer.write(&batch) {
                                        Poll::Ready(Some(Err(err.into())))
                                    } else {
                                        Poll::Ready(Some(Ok(Bytes::from(writer.into_inner()))))
                                    }
                                }
                                _ => unreachable!(),
                            }
                        }
                        Poll::Ready(None) => {
                            match self.state {
                                // We've never written anything so just close the
                                // stream with an empty array
                                State::FirstPoll => {
                                    self.state = State::Done;
                                    Poll::Ready(Some(Ok(Bytes::from("[]"))))
                                }
                                // We have written to this before so we should
                                // write the final bytes to close the object
                                State::Body => {
                                    self.state = State::Done;
                                    Poll::Ready(Some(Ok(Bytes::from("]"))))
                                }
                                State::Done => Poll::Ready(None),
                            }
                        }
                        Poll::Pending => Poll::Pending,
                    }
                }
            }

            let mut future = JsonFuture {
                state: State::FirstPoll,
                stream,
            };
            Ok(QueryOutput::Stream(
                futures::stream::poll_fn(move |ctx| future.poll_unpin(ctx)).boxed(),
            ))
        }
        QueryFormat::JsonLines => {
            let stream = futures::stream::poll_fn(move |ctx| match stream.poll_next_unpin(ctx) {
                Poll::Ready(Some(batch)) => {
                    let batch = match batch {
                        Ok(batch) => batch,
                        Err(e) => return Poll::Ready(Some(Err(e))),
                    };
                    let mut writer = arrow_json::LineDelimitedWriter::new(Vec::new());
                    if let Err(err) = writer.write(&batch) {
                        return Poll::Ready(Some(Err(err.into())));
                    }
                    if let Err(err) = writer.finish() {
                        Poll::Ready(Some(Err(err.into())))
                    } else {
                        Poll::Ready(Some(Ok(Bytes::from(writer.into_inner()))))
                    }
                }
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            });
            Ok(QueryOutput::Stream(stream.boxed()))
        }
    }
}

fn extract_client_ip<T>(req: &http::Request<T>) -> Option<String> {
    req.headers()
        .get("x-forwarded-for")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split(',').next()) // Take first IP if multiple
        .map(|s| s.trim().to_string())
        .or_else(|| {
            req.headers()
                .get("x-real-ip")
                .and_then(|h| h.to_str().ok())
                .map(|s| s.to_string())
        })
        .or_else(|| {
            // Fall back to socket address from request extensions
            req.extensions()
                .get::<Option<std::net::SocketAddr>>()
                .map(|socket_addr| {
                    socket_addr
                        .map(|addr| addr.ip().to_string())
                        .unwrap_or_else(|| UNKNOWN_VAL.to_string())
                })
        })
}

fn extract_db_from_query_param(uri: &http::Uri) -> Option<String> {
    uri.query()
        .and_then(|query| serde_urlencoded::from_str::<Vec<(String, String)>>(query).ok())
        .and_then(|params| params.into_iter().find(|(k, _)| k == "db"))
        .map(|(_, v)| v)
}

pub(crate) async fn route_request(
    http_server: Arc<HttpApi>,
    req: Request,
    started_without_auth: bool,
    paths_without_authz: &'static [&'static str],
) -> Result<Response, Infallible> {
    // extract from the request for logging before we pass it to perform_routing, which consumes it
    let method = req.method().clone();
    let uri = req.uri().clone();
    let content_length = req
        .headers()
        .get(&CONTENT_LENGTH)
        .and_then(|h| h.to_str().ok())
        .map(|s| truncate_for_logging(s, MAX_CONTENT_LENGTH_HEADER_FOR_LOGGING).to_string());
    let db = extract_db_from_query_param(&uri);
    let client_ip = extract_client_ip(&req);

    let response = perform_routing(
        Arc::clone(&http_server),
        req,
        started_without_auth,
        paths_without_authz,
    )
    .await;

    let mut response = match response {
        Ok(mut response) => {
            response
                .headers_mut()
                .insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
            debug!(?response, "Successfully processed request");
            response
        }
        // The query handler wrote the one WARN line for this failure.
        Err(RoutingError::Standard(error @ Error::QueryFailed(_))) => error.into_response(),
        Err(error) => {
            let path = truncate_for_logging(uri.path(), MAX_PATH_LENGTH_FOR_LOGGING);
            let ip = client_ip
                .as_deref()
                .map(|s| truncate_for_logging(s, MAX_CLIENT_IP_FOR_LOGGING))
                .unwrap_or(UNKNOWN_VAL);
            match db.as_ref() {
                Some(db) => {
                    let db = truncate_for_logging(db, MAXIMUM_DATABASE_NAME_LENGTH);
                    error!(%error, %method, %path, ?content_length, database = %db, client_ip = %ip, "Error while handling request")
                }
                None => {
                    error!(%error, %method, %path, ?content_length, client_ip = %ip, "Error while handling request")
                }
            }
            error.into_response()
        }
    };

    // Add cluster-uuid header to all responses
    let uuid_string = http_server
        .write_buffer
        .catalog()
        .catalog_uuid()
        .to_string();
    if let Ok(header) = HeaderValue::from_str(&uuid_string) {
        response
            .headers_mut()
            .insert(all_paths::API_HEADER_CLUSTER_UUID, header);
    } else {
        // uuid to a header should always be successful but don't panic if lightning strikes
        warn!("failed to convert cluster uuid to a header value")
    }

    Ok(response)
}

fn request_token_id(req: &Request) -> Option<TokenId> {
    req.extensions().get::<TokenId>().copied()
}

/// Returns true if a route is for operators. From the fork.
///
/// The data-plane routes return false. Their handlers check the grants for the database of the
/// request. An unknown route returns true. Thus a new endpoint needs an admin token until
/// someone adds it here.
fn route_requires_admin(method: &Method, path: &str) -> bool {
    let data_plane = matches!(
        path,
        all_paths::API_V3_WRITE
            | all_paths::API_V3_QUERY_SQL
            | all_paths::API_V3_QUERY_INFLUXQL
            | all_paths::API_V3_HEALTH
            | all_paths::API_V3_READY
            | all_paths::API_READY_FOR_QUERIES
            | all_paths::API_PING
            | all_paths::API_METRICS
    ) || (method == Method::GET && path == all_paths::API_V3_CONFIGURE_DATABASE);
    !data_plane
}

async fn perform_routing(
    http_server: Arc<HttpApi>,
    mut req: Request,
    started_without_auth: bool,
    paths_without_authz: &'static [&'static str],
) -> Result<Response, RoutingError> {
    let method = req.method().clone();
    let uri = req.uri().clone();

    // Handle CORS Preflight Checks by allowing everything by default
    // and allowing the check to be cached by the browser. This is useful
    // for people wanting to query the DB directly from a browser rather
    // than from a server. We're permissive about what works with CORS
    // so we don't need to check the incoming request, just respond with
    // the following headers. We do this before the API token checks as
    // the browser will not send a request with an auth header for CORS.
    if let Method::OPTIONS = method {
        info!(?uri, "preflight request");
        return Ok(ResponseBuilder::new()
            .header("Access-Control-Allow-Origin", "*")
            .header("Access-Control-Allow-Methods", "*")
            .header("Access-Control-Allow-Headers", "*")
            .header("Access-Control-Max-Age", "86400")
            .status(204)
            .body(empty_response_body())
            .expect("Able to always create a valid response type for CORS"));
    }

    let path = uri.path();

    if started_without_auth && path.starts_with(all_paths::API_V3_CONFIGURE_TOKEN) {
        return Err(RoutingError::MethodNotAllowed(
            "endpoint disabled, started without auth",
        ));
    }

    // admin token creation should be allowed without authentication
    // and any endpoints that are disabled.
    let skip_authentication =
        path == all_paths::API_V3_CONFIGURE_ADMIN_TOKEN || paths_without_authz.contains(&path);
    if skip_authentication {
        trace!(?uri, "not authenticating request");
    } else {
        trace!(?uri, "authenticating request");
        http_server.authenticate_request(&mut req).await?;
    }

    trace!(request = ?req,"Processing request");

    // All routes except the data-plane routes (writes, queries, health, ready, ping, metrics)
    // are for operators and need an admin token. From the fork. The data-plane handlers check
    // the grants for the database themselves, because they know the database only after they
    // parsed the request. The first admin token is made without a token, thus that route is
    // exempt.
    if !skip_authentication && route_requires_admin(&method, path) {
        http_server.authorize_admin(&req).await?;
    }

    match (method.clone(), path) {
        (Method::DELETE, all_paths::API_V3_CONFIGURE_TOKEN) => http_server.delete_token(req).await,
        (Method::POST, all_paths::API_V3_CONFIGURE_ADMIN_TOKEN) => {
            http_server.create_admin_token(req).await
        }
        (Method::POST, all_paths::API_V3_CONFIGURE_ADMIN_TOKEN_REGENERATE) => {
            http_server.regenerate_admin_token(req).await
        }
        (Method::POST, all_paths::API_V3_CONFIGURE_NAMED_ADMIN_TOKEN) => {
            http_server.create_named_admin_token(req).await
        }
        (Method::POST, all_paths::API_V3_CONFIGURE_TOKEN) => {
            http_server.create_scoped_token(req).await
        }
        (Method::POST, all_paths::API_V3_WRITE) => http_server.write_lp(req).await,
        (Method::GET | Method::POST, all_paths::API_V3_QUERY_SQL) => {
            http_server.query_sql(req).await
        }
        (Method::GET | Method::POST, all_paths::API_V3_QUERY_INFLUXQL) => {
            http_server.query_influxql(req).await
        }
        (Method::GET, all_paths::API_V3_HEALTH) => http_server.health(),
        (Method::GET, all_paths::API_READY_FOR_QUERIES) => http_server.ready_for_queries(),
        (Method::GET, all_paths::API_V3_CLUSTER) => http_server.cluster_status(),
        (Method::POST, all_paths::API_V3_CLUSTER_NODE) => http_server.add_node(req).await,
        (Method::DELETE, all_paths::API_V3_CLUSTER_NODE) => http_server.remove_node(req).await,
        (Method::GET, all_paths::API_V3_READY) => http_server.ready(),
        (Method::GET | Method::POST, all_paths::API_PING) => http_server.ping(),
        (Method::GET, all_paths::API_METRICS) => http_server.handle_metrics(),
        (Method::POST, all_paths::API_V3_CONFIGURE_DISTINCT_CACHE) => {
            http_server.configure_distinct_cache_create(req).await
        }
        (Method::DELETE, all_paths::API_V3_CONFIGURE_DISTINCT_CACHE) => {
            http_server.configure_distinct_cache_delete(req).await
        }
        (Method::POST, all_paths::API_V3_CONFIGURE_LAST_CACHE) => {
            http_server.configure_last_cache_create(req).await
        }
        (Method::DELETE, all_paths::API_V3_CONFIGURE_LAST_CACHE) => {
            http_server.configure_last_cache_delete(req).await
        }
        (Method::GET, all_paths::API_V3_CONFIGURE_DATABASE) => {
            http_server.show_databases(req).await
        }
        (Method::POST, all_paths::API_V3_CONFIGURE_DATABASE) => {
            http_server.create_database(req).await
        }
        (Method::PUT, all_paths::API_V3_CONFIGURE_DATABASE) => {
            http_server.update_database(req).await
        }
        (Method::DELETE, all_paths::API_V3_CONFIGURE_DATABASE) => {
            http_server.delete_database(req).await
        }
        (Method::POST, all_paths::API_V3_CONFIGURE_TABLE) => http_server.create_table(req).await,
        (Method::PATCH, all_paths::API_V3_CONFIGURE_TABLE) => http_server.patch_table(req).await,
        (Method::DELETE, all_paths::API_V3_CONFIGURE_TABLE) => http_server.delete_table(req).await,
        (Method::POST, all_paths::API_V3_CONFIGURE_DATABASE_RETENTION_PERIOD) => {
            http_server.set_retention_period_for_database(req).await
        }

        (Method::DELETE, all_paths::API_V3_CONFIGURE_DATABASE_RETENTION_PERIOD) => {
            http_server.clear_retention_period_for_database(req).await
        }
        _ => return Err(RoutingError::NotFound),
    }
    .map_err(Into::into)
}

/// Wrapper for HttpApi used by the recovery endpoint that includes a shutdown token
pub(crate) struct RecoveryHttpApi {
    http_api: Arc<HttpApi>,
    cancellation_token: tokio_util::sync::CancellationToken,
}

impl RecoveryHttpApi {
    pub(crate) fn new(
        http_api: Arc<HttpApi>,
        cancellation_token: tokio_util::sync::CancellationToken,
    ) -> Self {
        Self {
            http_api,
            cancellation_token,
        }
    }
}

/// This is used to trigger a shutdown when it's dropped.
#[derive(Clone)]
struct ShutdownTrigger {
    token: tokio_util::sync::CancellationToken,
}

impl ShutdownTrigger {
    fn new(token: tokio_util::sync::CancellationToken) -> Self {
        Self { token }
    }
}

impl Drop for ShutdownTrigger {
    fn drop(&mut self) {
        self.token.cancel();
    }
}

pub(crate) async fn route_admin_token_recovery_request(
    recovery_api: Arc<RecoveryHttpApi>,
    req: hyper::Request<hyper::body::Incoming>,
) -> Result<Response, Infallible> {
    let method = req.method().clone();
    let uri = req.uri().clone();
    trace!(request = ?req,"Processing request");
    let content_length = req.headers().get("content-length").cloned();

    // Convert incoming request to iox_http_util request
    let (parts, body) = req.into_parts();
    let collected = match http_body_util::BodyExt::collect(body).await {
        Ok(collected) => collected,
        Err(e) => {
            error!("Failed to collect request body: {}", e);
            return Ok(ResponseBuilder::new()
                .status(StatusCode::BAD_REQUEST)
                .body(bytes_to_response_body(Bytes::from(
                    "Failed to read request body",
                )))
                .unwrap());
        }
    };
    let bytes = collected.to_bytes();
    let iox_body = iox_http_util::bytes_to_request_body(bytes);
    let req = iox_http_util::Request::from_parts(parts, iox_body);

    let response = match (method.clone(), uri.path()) {
        (Method::POST, all_paths::API_V3_CONFIGURE_ADMIN_TOKEN_REGENERATE) => {
            info!("Regenerating admin token without password through token recovery API request");
            let result = recovery_api.http_api.regenerate_admin_token(req).await;

            // If token regeneration was successful, trigger shutdown of the recovery endpoint
            if let Ok(response) = result {
                info!("Admin token regenerated successfully, shutting down recovery endpoint");
                let cancellation_token = recovery_api.cancellation_token.clone();
                let mut res_builder = ResponseBuilder::new();
                let extensions = res_builder.extensions_mut().unwrap();
                let shutdown_trigger = ShutdownTrigger::new(cancellation_token);
                extensions.insert(shutdown_trigger);

                Ok(res_builder
                    .status(response.status())
                    .body(response.into_body())
                    .unwrap())
            } else {
                result
            }
        }
        _ => {
            let body = bytes_to_response_body("not found");
            Ok(ResponseBuilder::new()
                .status(StatusCode::NOT_FOUND)
                .body(body)
                .unwrap())
        }
    };

    let error = response
        .as_ref()
        .err()
        .map(|e| e.to_string())
        .unwrap_or_else(|| "none".to_string());

    info!(
        ?method,
        path = ?uri.path(),
        ?content_length,
        error,
        "token recovery server handled request"
    );

    let mut response = match response {
        Ok(response) => response,
        Err(err) => err.into_response(),
    };

    // Always set CORS headers on all requests
    response
        .headers_mut()
        .insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));

    Ok(response)
}

#[cfg(test)]
mod tests;
