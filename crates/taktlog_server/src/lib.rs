// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_server/src/lib.rs. Licence: MIT OR Apache-2.0.
// The port removed: telemetry, the trace exporter type, the listener address file, the version string. The port added: `is_client_disconnect`, the retry after an accept error, the modules `query_control` and `startup_probe`. TLS is in the module `tls`.
// Parts from a fork of upstream (same licence).
#![recursion_limit = "256"]
//! The server of taktlog.
//!
//! The server has the HTTP API and the Flight and FlightSQL API (gRPC) on one port.
//!
//! # How a caller starts the server
//!
//! 1. Bind a [`tokio::net::TcpListener`].
//! 2. Optional: give the listener to [`startup_probe::StartupProbe::spawn`], do the slow start
//!    work, and take the listener back with `into_listener`.
//! 3. Make a [`CommonServerState`], an [`http::HttpApi`] and a [`Server`].
//! 4. Call [`serve`].
#![deny(rustdoc::broken_intra_doc_links, rustdoc::bare_urls, rust_2018_idioms)]
#![warn(
    missing_debug_implementations,
    clippy::explicit_iter_loop,
    clippy::use_self,
    clippy::clone_on_ref_ptr,
    clippy::future_not_send
)]

pub mod all_paths;
pub mod fresh_auth;
mod grpc;
pub mod http;
mod query_control;
mod route_template;
pub mod startup_probe;
mod ticket;
pub mod tls;
mod unified_service;

pub use query_control::{QUERY_TIMEOUTS_METRIC, QueryTimeout, TimedOut};

use crate::grpc::make_flight_server;
use crate::http::HttpApi;
use crate::http::RecoveryHttpApi;
use authz::Authorizer;
use http::route_admin_token_recovery_request;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ConnectionBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use influxdb3_authz::AuthProvider;
use influxdb3_catalog::catalog::Catalog;
use observability_deps::tracing::{debug, error, info, warn};
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use trace::TraceCollector;
use trace_http::ctx::TraceHeaderParser;
use trace_http::metrics::{MetricFamily, RequestMetrics};
use trace_http::tower::{ServiceProtocol, TraceLayer};
use unified_service::{RemoteAddrLayer, UnifiedService};

/// The default product name in the answer of `/ping`.
pub const PRODUCT_NAME: &str = "taktlog";

/// The time that the accept loop waits after an accept error.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

#[derive(Debug, Error)]
pub enum Error {
    #[error("cannot use the TLS certificate or the TLS key: {0}")]
    TlsConfig(String),

    #[error("hyper error: {0}")]
    Hyper(#[from] hyper::Error),

    #[error("http error: {0}")]
    Http(#[from] Box<http::Error>),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Clone)]
pub struct CommonServerState {
    catalog: Arc<Catalog>,
    metrics: Arc<metric::Registry>,
    trace_collector: Option<Arc<dyn TraceCollector>>,
    trace_header_parser: TraceHeaderParser,
}

impl CommonServerState {
    pub fn new(
        catalog: Arc<Catalog>,
        metrics: Arc<metric::Registry>,
        trace_collector: Option<Arc<dyn TraceCollector>>,
        trace_header_parser: TraceHeaderParser,
    ) -> Self {
        Self {
            catalog,
            metrics,
            trace_collector,
            trace_header_parser,
        }
    }

    pub fn catalog(&self) -> Arc<Catalog> {
        Arc::clone(&self.catalog)
    }

    pub fn trace_collector(&self) -> Option<Arc<dyn TraceCollector>> {
        self.trace_collector.clone()
    }

    pub fn trace_header_parser(&self) -> TraceHeaderParser {
        self.trace_header_parser.clone()
    }

    pub fn metric_registry(&self) -> Arc<metric::Registry> {
        Arc::<metric::Registry>::clone(&self.metrics)
    }
}

#[derive(Debug)]
pub struct CreateServerArgs {
    pub common_state: CommonServerState,
    pub http: Arc<HttpApi>,
    pub authorizer: Arc<dyn AuthProvider>,
    /// A listener that is already bound.
    pub listener: TcpListener,
    /// `None`: the server speaks HTTP without TLS.
    pub tls: Option<tls::Tls>,
    /// The maximum time that [`serve`] waits for open connections after the shutdown signal.
    pub shutdown_timeout: Duration,
}

#[derive(Debug)]
pub struct Server {
    common_state: CommonServerState,
    http: Arc<HttpApi>,
    authorizer: Arc<dyn AuthProvider>,
    listener: TcpListener,
    tls: Option<tls::Tls>,
    shutdown_timeout: Duration,
}

impl Server {
    pub fn new(
        CreateServerArgs {
            common_state,
            http,
            authorizer,
            listener,
            tls,
            shutdown_timeout,
        }: CreateServerArgs,
    ) -> Self {
        Self {
            common_state,
            http,
            authorizer,
            listener,
            tls,
            shutdown_timeout,
        }
    }

    pub fn authorizer(&self) -> Arc<dyn Authorizer> {
        Arc::clone(&self.authorizer.upcast())
    }

    /// Create an HTTP trace layer for request monitoring and metrics
    pub fn create_http_trace_layer(&self) -> TraceLayer {
        TraceLayer::new(
            self.common_state.trace_header_parser(),
            Arc::new(
                RequestMetrics::new(
                    self.common_state.metric_registry(),
                    MetricFamily::HttpServer,
                )
                .with_path_normalizer(route_template::route_template),
            ),
            self.common_state.trace_collector(),
            "taktlog_server_http",
            ServiceProtocol::Http,
        )
    }

    /// Create a gRPC trace layer for request monitoring and metrics
    fn create_grpc_trace_layer(&self) -> TraceLayer {
        TraceLayer::new(
            self.common_state.trace_header_parser(),
            Arc::new(RequestMetrics::new(
                self.common_state.metric_registry(),
                MetricFamily::GrpcServer,
            )),
            self.common_state.trace_collector(),
            "taktlog_server_grpc",
            ServiceProtocol::Grpc,
        )
    }
}

/// Returns true if the error of a connection only says that the peer went away.
///
/// The health probe of a load balancer closes its socket with a reset. A client can stop a
/// request. The server also aborts a response itself when a result stream fails after the
/// first byte. These events are normal operation. They are not a fault of the server.
fn is_client_disconnect(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut e = Some(err);
    while let Some(cur) = e {
        // The client closed the connection inside a request or a response.
        if let Some(http) = cur.downcast_ref::<hyper::Error>()
            && (http.is_incomplete_message() || http.is_canceled() || http.is_closed())
        {
            return true;
        }
        if let Some(io) = cur.downcast_ref::<std::io::Error>() {
            return matches!(
                io.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::UnexpectedEof
            );
        }
        e = cur.source();
    }
    false
}

/// Writes the log line for a connection that ended with an error.
fn log_connection_error(err: &(dyn std::error::Error + 'static)) {
    if is_client_disconnect(err) {
        debug!("client disconnected during connection serving: {:?}", err);
    } else {
        error!("Error serving connection: {:?}", err);
    }
}

/// Serves the endpoint that makes a new admin token without a token.
///
/// The endpoint has one route: `POST /api/v3/configure/token/admin/regenerate`. It stops
/// after the first successful request. Bind its listener only to an address that operators
/// can reach.
pub async fn serve_admin_token_recovery_endpoint(
    server: Server,
    shutdown: CancellationToken,
) -> Result<()> {
    // Create HTTP trace layer for monitoring and metrics
    let http_trace_layer = server.create_http_trace_layer();

    // Create a dedicated shutdown token for the recovery endpoint
    // This allows us to shut down just the recovery endpoint after token regeneration
    let recovery_shutdown = CancellationToken::new();

    // Create the recovery API wrapper with the shutdown token
    let recovery_api = Arc::new(RecoveryHttpApi::new(
        Arc::clone(&server.http),
        recovery_shutdown.clone(),
    ));

    let tcp_listener = server.listener;
    let addr = tcp_listener.local_addr()?;
    info!(
        address = %addr,
        "starting admin token recovery endpoint on",
    );

    // Connection handling loop
    loop {
        tokio::select! {
            res = tcp_listener.accept() => {
                let (stream, _) = match res {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        warn!(error = %e, "accept error on the admin token recovery endpoint");
                        tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                        continue;
                    }
                };
                if let Err(e) = stream.set_nodelay(true) {
                    warn!(err = %e, "cannot set TCP_NODELAY on the incoming socket");
                }
                let io = TokioIo::new(stream);
                let recovery_api = Arc::clone(&recovery_api);
                let http_trace_layer = http_trace_layer.clone();

                tokio::spawn(async move {
                    // Create service with trace layer
                    let service_fn = tower::service_fn(move |req| {
                        let recovery_api = Arc::clone(&recovery_api);
                        async move {
                            route_admin_token_recovery_request(recovery_api, req).await
                        }
                    });
                    let service = tower::ServiceBuilder::new()
                        .layer(http_trace_layer.clone())
                        .service(service_fn);
                    let service = TowerToHyperService::new(service);

                    if let Err(err) = ConnectionBuilder::new(TokioExecutor::new())
                        .serve_connection(io, service)
                        .await
                    {
                        log_connection_error(err.as_ref());
                    }
                });
            }
            _ = shutdown.cancelled() => break,
            _ = recovery_shutdown.cancelled() => {
                info!("Admin token recovery endpoint shutting down after token regeneration");
                break;
            },
        }
    }

    Ok(())
}

/// Serves the HTTP API and the Flight API on the listener of `server` until `shutdown` is
/// cancelled. Then it waits for the open connections, at most for the shutdown timeout.
///
/// - `startup_timer`: the time at which the process started its start work. It is only for
///   the log line with the start duration.
/// - `without_auth`: true if the authorizer of the server does not check tokens. The token
///   routes then answer 405.
/// - `paths_without_authz`: paths that need no token, for example `/health`, `/ready`,
///   `/ping` and `/metrics`.
pub async fn serve(
    server: Server,
    shutdown: CancellationToken,
    startup_timer: Instant,
    without_auth: bool,
    paths_without_authz: &'static [&'static str],
) -> Result<()> {
    let shutdown_timeout = server.shutdown_timeout;

    // Create trace layers for HTTP and gRPC
    let http_trace_layer = server.create_http_trace_layer();
    let grpc_trace_layer = server.create_grpc_trace_layer();

    // Create gRPC service with trace layer
    let grpc_service = make_flight_server(
        Arc::clone(&server.http.queries),
        server.authorizer(),
        server.http.query_control(),
    );

    let http_api = Arc::clone(&server.http);

    // Create graceful shutdown handler
    let graceful = GracefulShutdown::new();

    // Create unified service once and wrap in Arc for sharing across connections
    let unified_service = Arc::new(UnifiedService::new(
        Arc::clone(&http_api),
        grpc_service,
        without_auth,
        paths_without_authz,
    ));

    let tcp_listener = server.listener;
    let tls = server.tls;
    let addr = tcp_listener.local_addr()?;

    let timer_end = Instant::now();
    let startup_time = timer_end.duration_since(startup_timer);
    info!(
        address = %addr,
        tls = tls.is_some(),
        "startup time: {}ms",
        startup_time.as_millis()
    );

    // Connection handling loop
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            res = tcp_listener.accept() => {
                let (stream, remote_addr) = match res {
                    Ok(accepted) => accepted,
                    Err(e) => {
                        // An accept error can be temporary, for example when the process
                        // has no free file descriptor. Upstream stops the server here. This
                        // server waits a short time and continues.
                        warn!(error = %e, "accept error");
                        tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                        continue;
                    }
                };
                if let Err(e) = stream.set_nodelay(true) {
                    warn!(err = %e, "cannot set TCP_NODELAY on the incoming socket");
                }
                let unified_service = Arc::clone(&unified_service);
                let http_trace_layer = http_trace_layer.clone();
                let grpc_trace_layer = grpc_trace_layer.clone();
                let graceful_watcher = graceful.watcher();
                let tls = tls.clone();

                tokio::spawn(async move {
                    // A failed handshake is not a fault of the server: a health probe of a
                    // load balancer or a scanner opens a connection and closes it.
                    let stream = match tls::accept(tls.as_ref(), stream).await {
                        Ok(stream) => stream,
                        Err(error) => {
                            debug!(%remote_addr, %error, "the TLS handshake failed");
                            return;
                        }
                    };
                    let io = TokioIo::new(stream);

                    // Build the service stack with both trace layers
                    let service = tower::ServiceBuilder::new()
                        .layer(RemoteAddrLayer::new(remote_addr))
                        .layer(http_trace_layer)
                        .layer(grpc_trace_layer)
                        .service(unified_service.as_ref().clone());

                    let service = TowerToHyperService::new(service);

                    // Create connection
                    let conn = ConnectionBuilder::new(TokioExecutor::new())
                        .serve_connection(io, service)
                        .into_owned();

                    // Watch with graceful
                    let conn = graceful_watcher.watch(conn);

                    // Handle connection
                    if let Err(e) = conn.await {
                        log_connection_error(e.as_ref());
                    }
                });
            }
        }
    }

    let connection_count = graceful.count();
    if shutdown_timeout.is_zero() {
        info!(
            connection_count,
            "shutdown timeout is 0s; skipping connection drain"
        );
        return Ok(());
    }
    info!(
        connection_count,
        ?shutdown_timeout,
        "waiting for connections to drain"
    );
    if tokio::time::timeout(shutdown_timeout, graceful.shutdown())
        .await
        .is_err()
    {
        warn!(
            connection_count,
            ?shutdown_timeout,
            "graceful connection drain timed out; forcing shutdown"
        );
    } else {
        info!("all connections closed gracefully");
    }

    Ok(())
}
