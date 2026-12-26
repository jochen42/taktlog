// New in taktlog. This file has no upstream source.
// The setup of the node follows `setup_server` in influxdb3_server/src/tests.rs of
// influxdata/influxdb, tag v3.12.3 (MIT OR Apache-2.0).
//! The test setup: a cluster with one node, and a server on `127.0.0.1` with a free port.
//!
//! The code here uses only the public API of the crate.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use taktlog_node::node::{Node, Surroundings};
use taktlog_node::queries::{Queries, Query, QueryError, QueryService, Reads, Statement};
use taktlog_node::settings::Settings;
use taktlog_server::fresh_auth::FreshAuth;
use taktlog_server::http::{HttpApi, ReadinessCheck, always_ready};
use taktlog_server::{CommonServerState, CreateServerArgs, QueryTimeout, Server, serve};
use arrow_array::{RecordBatch, record_batch};
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::{FlightClient, Ticket};
use async_trait::async_trait;
use datafusion::error::DataFusionError;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use influxdb3_authz::{AuthProvider, NoAuthAuthenticator};
use influxdb3_catalog::catalog::Catalog;
use influxdb3_write::WriteBuffer;
use iox_time::{MockProvider, Time};
use metric::Registry;
use observability_deps::tracing;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Channel;

/// The paths that the test servers serve without a token.
pub const PROBE_PATHS: &[&str] = &["/health", "/ready", "/ping", "/metrics"];

/// A cluster with one node, and the parts of it that a server needs. The bucket is in memory.
pub struct TestNode {
    pub node: Node,
    pub write_buffer: Arc<dyn WriteBuffer>,
    pub queries: Arc<TestQueries>,
    pub catalog: Arc<Catalog>,
    pub metrics: Arc<Registry>,
    pub time_provider: Arc<MockProvider>,
    /// The token that stops the server.
    pub shutdown: CancellationToken,
    _dir: TempDir,
}

impl TestNode {
    pub async fn new(start_time: i64, auth: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        // The port is free again after this line, and the node takes it.
        let address = bind_listener().await.local_addr().unwrap().to_string();
        let mut settings = Settings::new(1, "test", &address, dir.path().into());
        settings.first_members = [(1, address)].into();
        settings.flush = false;
        settings.auth = auth;
        settings.times.heartbeat = Duration::from_millis(50);
        settings.times.election = Duration::from_millis(150);
        let metrics = Arc::new(Registry::new());
        let store = Arc::new(object_store::memory::InMemory::new());
        let time_provider = Arc::new(MockProvider::new(Time::from_timestamp_nanos(start_time)));
        let surroundings = Surroundings {
            metrics: Arc::clone(&metrics),
            clock: Arc::clone(&time_provider) as _,
        };
        let node = Node::start_with(settings, store, surroundings);
        let node = node.await.unwrap();
        Self {
            write_buffer: Arc::clone(&node.writes),
            queries: Arc::new(TestQueries::new(Arc::clone(&node.queries))),
            catalog: Arc::clone(&node.catalog),
            metrics,
            time_provider,
            shutdown: CancellationToken::new(),
            node,
            _dir: dir,
        }
    }

    /// Moves the rows of the buffer into a Parquet file.
    pub async fn flush(&self) {
        let generation = self.node.seal().await.unwrap();
        let files = self.node.export(generation).await.unwrap();
        self.node.commit(generation, files).await.unwrap();
    }
}

/// The configuration of a test server.
#[derive(Clone)]
pub struct ServerOptions {
    /// False: the server does not check tokens.
    pub auth: bool,
    pub query_timeout: QueryTimeout,
    pub readiness: ReadinessCheck,
    pub paths_without_authz: &'static [&'static str],
    /// The maximum size of a request body in bytes.
    pub max_request_bytes: usize,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            auth: false,
            query_timeout: QueryTimeout::disabled(),
            readiness: always_ready(),
            paths_without_authz: &[],
            max_request_bytes: usize::MAX,
        }
    }
}

/// A server that runs on `127.0.0.1`. The server stops when this value is dropped.
pub struct TestServer {
    /// `http://127.0.0.1:<port>`
    pub url: String,
    pub addr: SocketAddr,
    pub node: TestNode,
    pub shutdown: CancellationToken,
    pub serve_task: JoinHandle<taktlog_server::Result<()>>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

/// Binds a listener on `127.0.0.1` with a port that the operating system selects.
pub async fn bind_listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind tcp address")
}

impl TestServer {
    /// Starts a node and a server with the default options.
    pub async fn start() -> Self {
        Self::start_with(ServerOptions::default()).await
    }

    /// Starts a node and a server.
    pub async fn start_with(options: ServerOptions) -> Self {
        let node = TestNode::new(0, options.auth).await;
        Self::start_on(node, options, bind_listener().await)
    }

    /// Starts a server for `node` on a listener that is already bound.
    pub fn start_on(node: TestNode, options: ServerOptions, listener: TcpListener) -> Self {
        let start_time = tokio::time::Instant::now();
        let addr = listener.local_addr().unwrap();
        let server = build_server(&node, &options, listener);

        let shutdown = node.shutdown.clone();
        let serve_task = tokio::spawn(serve(
            server,
            shutdown.clone(),
            start_time,
            !options.auth,
            options.paths_without_authz,
        ));

        Self {
            url: format!("http://{addr}"),
            addr,
            node,
            shutdown,
            serve_task,
        }
    }

    /// Returns the full URL of a path of this server.
    pub fn path(&self, path: &str) -> String {
        format!("{}{path}", self.url)
    }

    /// Writes line protocol with nanosecond timestamps. Returns the response.
    pub async fn write_lp(&self, db: &str, lp: &str, token: Option<&str>) -> reqwest::Response {
        let mut request = http_client()
            .post(self.path("/api/v3/write_lp"))
            .query(&[("db", db), ("precision", "nanosecond")])
            .body(lp.to_string());
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        request.send().await.expect("the server answers the write")
    }

    /// Sends a GET request to `/api/v3/query_sql`. Returns the response.
    pub async fn query_sql(
        &self,
        db: &str,
        query: &str,
        format: &str,
        token: Option<&str>,
    ) -> reqwest::Response {
        self.query("/api/v3/query_sql", db, query, format, token)
            .await
    }

    /// Sends a GET request to `/api/v3/query_influxql`. Returns the response.
    pub async fn query_influxql(
        &self,
        db: &str,
        query: &str,
        format: &str,
        token: Option<&str>,
    ) -> reqwest::Response {
        self.query("/api/v3/query_influxql", db, query, format, token)
            .await
    }

    async fn query(
        &self,
        path: &str,
        db: &str,
        query: &str,
        format: &str,
        token: Option<&str>,
    ) -> reqwest::Response {
        let mut request = http_client()
            .get(self.path(path))
            .query(&[("q", query), ("format", format)]);
        // An empty name means that the request has no `db` parameter.
        if !db.is_empty() {
            request = request.query(&[("db", db)]);
        }
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        request.send().await.expect("the server answers the query")
    }

    /// Sends a GET request without a token. Returns the status and the body.
    pub async fn get(&self, path: &str) -> (reqwest::StatusCode, String) {
        let response = http_client()
            .get(self.path(path))
            .send()
            .await
            .expect("the server answers");
        let status = response.status();
        (status, response.text().await.expect("a complete body"))
    }

    /// Returns the output of `/metrics`.
    pub async fn metrics_text(&self) -> String {
        let (status, body) = self.get("/metrics").await;
        assert_eq!(status, reqwest::StatusCode::OK);
        body
    }

    /// Returns the value of the timeout counter for one protocol from `/metrics`.
    pub async fn query_timeouts(&self, protocol: &str) -> u64 {
        let line_start = format!("taktlog_query_timeouts_total{{protocol=\"{protocol}\"}} ");
        self.metrics_text()
            .await
            .lines()
            .find_map(|line| line.strip_prefix(line_start.as_str()))
            .map(|value| value.trim().parse().expect("a counter value"))
            .unwrap_or_else(|| panic!("/metrics has no line that starts with {line_start}"))
    }

    /// Makes a gRPC channel to the server.
    pub async fn channel(&self) -> Channel {
        Channel::from_shared(self.url.clone())
            .expect("a valid URL")
            .connect()
            .await
            .expect("the server accepts the gRPC connection")
    }

    /// Makes a Flight client. The client sends `token` as a bearer token.
    pub async fn flight_client(&self, token: Option<&str>) -> FlightClient {
        let mut client = FlightClient::new(self.channel().await);
        if let Some(token) = token {
            client
                .add_header("authorization", &format!("Bearer {token}"))
                .unwrap();
        }
        client
    }

    /// Makes a FlightSQL client for one database.
    pub async fn flight_sql_client(
        &self,
        db: &str,
        token: Option<&str>,
    ) -> FlightSqlServiceClient<Channel> {
        let mut client = FlightSqlServiceClient::new(self.channel().await);
        client.set_header("database", db);
        if let Some(token) = token {
            client.set_token(token.to_string());
        }
        client
    }
}

/// Makes the server value for `node`. The caller gives it to a serve function.
pub fn build_server(node: &TestNode, options: &ServerOptions, listener: TcpListener) -> Server {
    let authorizer: Arc<dyn AuthProvider> = if options.auth {
        let clock = Arc::clone(&node.time_provider) as _;
        let queries = Arc::clone(&node.queries) as _;
        Arc::new(FreshAuth::new(&node.catalog, clock, queries))
    } else {
        Arc::new(NoAuthAuthenticator)
    };

    let common_state = CommonServerState::new(
        Arc::clone(&node.catalog),
        Arc::clone(&node.metrics),
        None,
        trace_http::ctx::TraceHeaderParser::new(),
    );
    let http = Arc::new(
        HttpApi::new(
            common_state.clone(),
            Arc::clone(&node.time_provider) as _,
            Arc::clone(&node.write_buffer),
            Arc::clone(&node.queries) as _,
            options.max_request_bytes,
            Arc::clone(&authorizer),
        )
        .with_readiness(Arc::clone(&options.readiness))
        .with_query_timeout(options.query_timeout.clone()),
    );
    Server::new(CreateServerArgs {
        common_state,
        http,
        authorizer,
        listener,
        tls: None,
        shutdown_timeout: Duration::from_secs(2),
    })
}

/// Reads the rest of the body of a response. Returns the error of the transport, if any.
pub async fn read_rest(response: &mut reqwest::Response) -> Result<Vec<u8>, reqwest::Error> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Makes an HTTP client that does not keep connections.
pub fn http_client() -> reqwest::Client {
    // reqwest needs it, also without TLS.
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .build()
        .expect("a client")
}

/// Makes the ticket that the Flight service accepts for a query in a database.
///
/// `query_type` is `sql` or `influxql`.
pub fn flight_ticket(db: &str, query: &str, query_type: &str) -> Ticket {
    Ticket::new(
        serde_json::json!({
            "database": db,
            "sql_query": query,
            "query_type": query_type,
        })
        .to_string(),
    )
}

/// Waits until `condition` is true. Panics after five seconds.
pub async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !condition() {
        if tokio::time::Instant::now() > deadline {
            panic!("waited too long: {what}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A query for [`TestQueries`]: one batch, then an error.
pub const SQL_BATCH_THEN_ERROR: &str = "test: batch, error";
/// A query for [`TestQueries`]: one batch, a pause of 300 ms, then an error.
pub const SQL_BATCH_PAUSE_ERROR: &str = "test: batch, pause, error";
/// A query for [`TestQueries`]: one batch, then no more data and no end.
pub const SQL_BATCH_THEN_PENDING: &str = "test: batch, pending";
/// A query for [`TestQueries`]: no data and no end.
pub const SQL_PENDING: &str = "test: pending";
/// The text of the error in the result streams of the test queries.
pub const SYNTHETIC_FAILURE: &str = "synthetic failure of the test";

/// The queries of the node, with special result streams for the test queries above.
#[derive(Debug)]
pub struct TestQueries {
    inner: Arc<Queries>,
    /// Each query that runs has a reference.
    live: Arc<()>,
    calls: AtomicUsize,
    planning_delay: Mutex<Duration>,
    not_ready: Mutex<Option<String>>,
}

impl TestQueries {
    fn new(inner: Arc<Queries>) -> Self {
        Self {
            inner,
            live: Arc::new(()),
            calls: AtomicUsize::new(0),
            planning_delay: Mutex::new(Duration::ZERO),
            not_ready: Mutex::new(None),
        }
    }

    /// Makes the node refuse each query, as a node that finds no leader. `None` ends it.
    pub fn set_not_ready(&self, reason: Option<&str>) {
        *self.not_ready.lock().unwrap() = reason.map(str::to_string);
    }

    /// Makes the planning of each query slow.
    pub fn set_planning_delay(&self, delay: Duration) {
        *self.planning_delay.lock().unwrap() = delay;
    }

    /// The number of the queries whose result the server did not drop.
    pub fn live(&self) -> usize {
        Arc::strong_count(&self.live) - 1
    }

    /// The number of the queries since the start.
    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub async fn wait_for_live(&self, expected: usize) {
        wait_until(&format!("{expected} queries"), || self.live() == expected).await;
        if expected == 0 {
            wait_until("the node stops the query", || self.inner.running() == 0).await;
        }
    }

    fn test_stream(&self, statement: &Statement) -> Option<SendableRecordBatchStream> {
        let Statement::Sql(query, _) = statement else {
            return None;
        };
        let batch: RecordBatch = record_batch!(("a", Int32, [1])).unwrap();
        let schema = batch.schema();
        let failure = || {
            let error = QueryError::Failed(SYNTHETIC_FAILURE.to_string());
            DataFusionError::External(Box::new(error))
        };
        let batches: BoxStream<'static, Result<RecordBatch, DataFusionError>> = match query.as_str()
        {
            SQL_BATCH_THEN_ERROR => stream::iter([Ok(batch), Err(failure())]).boxed(),
            SQL_BATCH_PAUSE_ERROR => stream::iter([Ok(batch)])
                .chain(stream::once(async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    Err(failure())
                }))
                .boxed(),
            SQL_BATCH_THEN_PENDING => stream::iter([Ok(batch)]).chain(stream::pending()).boxed(),
            SQL_PENDING => stream::pending().boxed(),
            _ => return None,
        };
        Some(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
    }
}

#[async_trait]
impl QueryService for TestQueries {
    async fn query(&self, query: Query) -> Result<SendableRecordBatchStream, QueryError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let live = Arc::clone(&self.live);
        let not_ready = self.not_ready.lock().unwrap().clone();
        if let Some(reason) = not_ready {
            return Err(QueryError::Unavailable(reason));
        }
        let rows = match self.test_stream(&query.statement) {
            Some(rows) => rows,
            None => {
                let delay = *self.planning_delay.lock().unwrap();
                tokio::time::sleep(delay).await;
                QueryService::query(&*self.inner, query).await?
            }
        };
        let schema = rows.schema();
        let rows = rows.inspect(move |_| {
            let _ = &live;
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }

    async fn reads(&self, influxql: String) -> Result<Reads, QueryError> {
        self.inner.reads(influxql).await
    }

    async fn refresh(&self) -> Result<(), QueryError> {
        self.inner.refresh().await
    }
}

thread_local! {
    /// The buffer of the log capture that is active on this thread.
    static ACTIVE_CAPTURE: std::cell::RefCell<Option<Arc<Mutex<Vec<u8>>>>> =
        const { std::cell::RefCell::new(None) };
}

/// Installs the subscriber of the test program one time.
static INSTALL_SUBSCRIBER: std::sync::Once = std::sync::Once::new();

/// The log lines of the current thread, from the level DEBUG.
///
/// Use this only in a test with the current-thread runtime. There the tasks of the server
/// run on the thread of the test.
///
/// The test program has one global subscriber. The subscriber writes each line to the
/// capture of the thread that made the line. It drops the line if that thread has no
/// capture. A subscriber for each thread (`set_default`) is not safe here: the `tracing`
/// library keeps one decision for each log statement, and a thread without a subscriber can
/// make that decision "off" for all threads.
#[derive(Debug, Clone, Default)]
pub struct LogCapture(Arc<Mutex<Vec<u8>>>);

/// Stops the capture of the current thread when it is dropped.
pub struct LogCaptureGuard;

impl Drop for LogCaptureGuard {
    fn drop(&mut self) {
        ACTIVE_CAPTURE.with(|active| *active.borrow_mut() = None);
    }
}

impl LogCapture {
    /// Starts to capture. The capture stops when the returned guard is dropped.
    pub fn start() -> (Self, LogCaptureGuard) {
        INSTALL_SUBSCRIBER.call_once(|| {
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::DEBUG)
                .with_ansi(false)
                .with_writer(ThreadCaptureWriter)
                .finish();
            tracing::subscriber::set_global_default(subscriber)
                .expect("no other code of the test program sets a subscriber");
        });
        let capture = Self::default();
        ACTIVE_CAPTURE.with(|active| *active.borrow_mut() = Some(Arc::clone(&capture.0)));
        (capture, LogCaptureGuard)
    }

    /// Returns the captured lines.
    pub fn lines(&self) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .map(str::to_string)
            .collect()
    }

    /// Returns the captured lines that contain `needle`.
    pub fn lines_with(&self, needle: &str) -> Vec<String> {
        self.lines()
            .into_iter()
            .filter(|line| line.contains(needle))
            .collect()
    }
}

/// Gives each log line a writer for the capture of the current thread.
struct ThreadCaptureWriter;

/// Writes to one capture, or drops the data.
struct CaptureWriter(Option<Arc<Mutex<Vec<u8>>>>);

impl std::io::Write for CaptureWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Some(buffer) = &self.0 {
            buffer.lock().unwrap().extend_from_slice(buf);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for ThreadCaptureWriter {
    type Writer = CaptureWriter;

    fn make_writer(&'a self) -> Self::Writer {
        CaptureWriter(ACTIVE_CAPTURE.with(|active| active.borrow().clone()))
    }
}
