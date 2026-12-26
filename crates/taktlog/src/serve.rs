//! `taktlog serve`: a node of the cluster.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use anyhow::Context;
use influxdb3_authz::{AuthProvider, NoAuthAuthenticator};
use metric::{Registry, U64Gauge};
use taktlog_node::node::{Node, Surroundings};
use taktlog_node::settings::Settings;
use taktlog_node::wire::Secret;
use taktlog_server::fresh_auth::FreshAuth;
use taktlog_server::http::{HttpApi, ServerIdentity};
use taktlog_server::startup_probe::StartupProbe;
use taktlog_server::tls::Tls;
use taktlog_server::{CommonServerState, CreateServerArgs, QueryTimeout, Server, serve};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::control::Control;
use crate::object_store_args::ObjectStoreArgs;

/// The paths that need no token. The probes of an orchestrator, a load balancer, and the
/// metrics scraper use them.
const PATHS_WITHOUT_TOKEN: &[&str] = &["/health", "/ready", "/ready/queries", "/ping", "/metrics"];

/// The time that the server waits for requests in progress at a stop. After it, the server
/// closes the connections, and a client with a streamed result gets an error. The full stop
/// must end before the time limit of the container runtime (Docker: 10 s).
const DRAIN: Duration = Duration::from_secs(5);

/// The interval of the check if the node is ready.
const CHECK: Duration = Duration::from_millis(500);

const MIB: u64 = 1 << 20;

#[derive(Debug, clap::Args)]
pub struct ServeArgs {
    /// The ID of this node, from 1. A node with a new disk needs an ID that the cluster never
    /// had.
    #[arg(long, env = "TAKTLOG_NODE_ID", value_parser = clap::value_parser!(u64).range(1..))]
    node_id: u64,

    /// The name of the cluster. A node refuses a node with a different name.
    #[arg(long, env = "TAKTLOG_CLUSTER", default_value = "taktlog")]
    cluster: String,

    /// The directory for the log and the snapshots. It must be on a disk that keeps its data
    /// after a restart. Never start a node with a copy of a disk.
    #[arg(long, env = "TAKTLOG_LOG_DIR")]
    log_dir: PathBuf,

    /// Address and port for the connections of the other nodes.
    #[arg(long, env = "TAKTLOG_NODE_LISTEN", default_value = "127.0.0.1:8182")]
    node_listen: String,

    /// The first members of a new cluster, as `id=address:port` with commas between them. Each
    /// of them needs the same list. A node that joins later has no list. The list has no effect
    /// after the first start.
    #[arg(long, env = "TAKTLOG_FIRST_MEMBERS", value_delimiter = ',', value_parser = member)]
    first_members: Vec<(u64, String)>,

    /// A file with the secret of the cluster: 32 characters or more, the same on each node. It
    /// encrypts the connections between the nodes, and no other client can use them.
    /// `openssl rand -hex 32` makes one.
    #[arg(
        long,
        env = "TAKTLOG_NODE_SECRET_FILE",
        required_unless_present = "without_node_secret"
    )]
    node_secret_file: Option<PathBuf>,

    /// No encryption and no password between the nodes. Each client that reaches
    /// `--node-listen` can then read and change all data.
    #[arg(
        long,
        env = "TAKTLOG_WITHOUT_NODE_SECRET",
        conflicts_with = "node_secret_file"
    )]
    without_node_secret: bool,

    /// Continue a cluster whose nodes are lost. The value is its ID, and the bucket has its
    /// data. All first members need the same value, and empty disks.
    #[arg(long, env = "TAKTLOG_RESTORE_CLUSTER", value_parser = cluster_id)]
    restore_cluster: Option<u128>,

    /// Address and port of the API (HTTP and FlightSQL).
    #[arg(long, env = "TAKTLOG_HTTP_LISTEN", default_value = "127.0.0.1:8181")]
    http_listen: SocketAddr,

    /// Start without tokens. Each request has all permissions.
    #[arg(long, env = "TAKTLOG_WITHOUT_AUTH")]
    without_auth: bool,

    /// A file with an admin token from `taktlog create token --admin --offline`. The node puts
    /// the token into the catalog if the catalog has no token with its name.
    #[arg(
        long,
        env = "TAKTLOG_ADMIN_TOKEN_FILE",
        conflicts_with = "without_auth"
    )]
    admin_token_file: Option<PathBuf>,

    /// The certificate chain of the API (PEM). With this flag, the port for HTTP and FlightSQL
    /// speaks only TLS, also for the probes.
    #[arg(long, env = "TAKTLOG_TLS_CERT", requires = "tls_key")]
    tls_cert: Option<PathBuf>,

    /// The private key of the certificate (PEM).
    #[arg(long, env = "TAKTLOG_TLS_KEY", requires = "tls_cert")]
    tls_key: Option<PathBuf>,

    /// The maximum size of a write request, in bytes.
    #[arg(long, env = "TAKTLOG_MAX_HTTP_REQUEST_SIZE", default_value_t = 10 << 20)]
    max_http_request_size: usize,

    /// The tags and fields that a table can have. The node refuses a line that adds a column above
    /// it, with the status 422. A table with more columns, for example from an import, still accepts
    /// lines without a new column.
    #[arg(long, env = "TAKTLOG_MAX_COLUMNS_PER_TABLE", default_value_t = 200)]
    max_columns_per_table: usize,

    /// The memory for rows that are not in a file yet, in MiB. The cluster refuses writes with
    /// the status 503 above it.
    #[arg(long, env = "TAKTLOG_BUFFER_MB", default_value_t = 2_048)]
    buffer_mb: u64,

    /// The leader moves the rows into files at this size, in MiB.
    #[arg(long, env = "TAKTLOG_FLUSH_MB", default_value_t = 512)]
    flush_mb: u64,

    /// The leader moves the rows into files at this age.
    #[arg(long, env = "TAKTLOG_FLUSH_AGE", default_value = "10m", value_parser = humantime::parse_duration)]
    flush_age: Duration,

    /// The leader deletes a file from the bucket at this time after a merge replaced it. It must be
    /// longer than --max-query-duration.
    #[arg(long, env = "TAKTLOG_DELETE_GRACE", default_value = "30m", value_parser = humantime::parse_duration)]
    delete_grace: Duration,

    /// The memory for the merges of files on this node, in MiB.
    #[arg(long, env = "TAKTLOG_COMPACTION_MEMORY_MB", default_value_t = 1_024)]
    compaction_memory_mb: u64,

    /// The memory of the process above which the node cancels its largest query, in MiB. The
    /// node refuses new queries at 6/7 of it. The machine needs more memory than this value.
    #[arg(long, env = "TAKTLOG_MEMORY_MB", default_value_t = 7_168)]
    memory_mb: u64,

    /// The memory of one query, in MiB.
    #[arg(long, env = "TAKTLOG_QUERY_MEMORY_MB", default_value_t = 1_024)]
    query_memory_mb: u64,

    /// The number of queries that run at the same time. The node refuses more with the status
    /// 503.
    #[arg(long, env = "TAKTLOG_MAX_CONCURRENT_QUERIES", default_value_t = 100)]
    max_concurrent_queries: usize,

    /// The number of threads for queries and for the work with files.
    #[arg(long, env = "TAKTLOG_QUERY_THREADS", default_value_t = 4)]
    query_threads: usize,

    /// The maximum duration of a query, with the transfer of its result.
    #[arg(long, env = "TAKTLOG_MAX_QUERY_DURATION", default_value = "10m", value_parser = humantime::parse_duration)]
    max_query_duration: Duration,

    /// A query fails if it reads more Parquet files than this number.
    #[arg(long, env = "TAKTLOG_QUERY_FILE_LIMIT", default_value_t = 5_000)]
    query_file_limit: usize,

    /// The cache for the indexes and the footers of the Parquet files, in MiB.
    #[arg(long, env = "TAKTLOG_METADATA_CACHE_MB", default_value_t = 64)]
    metadata_cache_mb: u64,

    #[command(flatten)]
    object_store: ObjectStoreArgs,
}

fn member(text: &str) -> Result<(u64, String), String> {
    let (id, address) = text
        .split_once('=')
        .ok_or("the format is `id=address:port`")?;
    let id: u64 = id
        .trim()
        .parse()
        .map_err(|error| format!("{id:?}: {error}"))?;
    if id == 0 || !address.contains(':') {
        return Err("the format is `id=address:port`, and the IDs start at 1".into());
    }
    Ok((id, address.trim().to_string()))
}

fn cluster_id(text: &str) -> Result<u128, String> {
    u128::from_str_radix(text, 16).map_err(|error| format!("not a cluster ID: {error}"))
}

impl ServeArgs {
    fn settings(&self) -> anyhow::Result<Settings> {
        let dir = self.log_dir.clone();
        let mut settings = Settings::new(self.node_id, &self.cluster, &self.node_listen, dir);
        let members: BTreeMap<_, _> = self.first_members.iter().cloned().collect();
        anyhow::ensure!(
            members.len() == self.first_members.len(),
            "--first-members has an ID two times"
        );
        anyhow::ensure!(
            members.is_empty() || members.contains_key(&self.node_id),
            "--first-members does not have this node ({})",
            self.node_id
        );
        settings.first_members = members;
        settings.secret = (self.node_secret_file.as_deref())
            .map(Secret::from_file)
            .transpose()?;
        settings.restore = self.restore_cluster;
        settings.auth = !self.without_auth;
        settings.times.flush_age = self.flush_age;
        settings.times.grace = self.delete_grace;
        settings.compaction.memory = (self.compaction_memory_mb * MIB) as usize;
        let limits = &mut settings.limits;
        anyhow::ensure!(
            self.flush_mb * 2 <= self.buffer_mb,
            "--buffer-mb must be two times --flush-mb or more"
        );
        anyhow::ensure!(self.query_threads > 0, "--query-threads must not be 0");
        anyhow::ensure!(
            !self.max_query_duration.is_zero(),
            "--max-query-duration must not be 0"
        );
        anyhow::ensure!(
            self.max_columns_per_table > 0,
            "--max-columns-per-table must not be 0"
        );
        limits.columns = self.max_columns_per_table;
        limits.buffer_bytes = self.buffer_mb * MIB;
        limits.flush_bytes = self.flush_mb * MIB;
        limits.memory_cancel = self.memory_mb * MIB;
        limits.memory_refuse = self.memory_mb * MIB / 7 * 6;
        limits.query_bytes = (self.query_memory_mb * MIB) as usize;
        limits.queries = self.max_concurrent_queries;
        limits.query_threads = self.query_threads;
        limits.tail_bytes = (self.metadata_cache_mb * MIB) as usize;
        limits.query_files = self.query_file_limit;
        // The server has this limit too, and its error has the status 504. The limit of the node
        // is for the case that the server cannot stop the query.
        limits.query_time = self.max_query_duration + Duration::from_secs(1);
        anyhow::ensure!(
            settings.check().is_ok(),
            "--delete-grace must be longer than --max-query-duration"
        );
        Ok(settings)
    }

    fn tls(&self) -> anyhow::Result<Option<Tls>> {
        match (&self.tls_cert, &self.tls_key) {
            (Some(cert), Some(key)) => Ok(Some(Tls::from_files(cert, key)?)),
            _ => Ok(None),
        }
    }
}

const NOT_READY: u8 = 0;
const READY: u8 = 1;
const PREFERS_QUERIES: u8 = 2;

/// Runs the node until `shutdown` is cancelled.
pub async fn run(args: ServeArgs, shutdown: CancellationToken) -> anyhow::Result<()> {
    let start = tokio::time::Instant::now();
    let settings = args.settings()?;
    let store = args.object_store.build()?;
    let tls = args.tls()?;
    let surroundings = Surroundings {
        metrics: Arc::new(Registry::new()),
        ..Default::default()
    };
    let metrics = Arc::clone(&surroundings.metrics);
    let clock = Arc::clone(&surroundings.clock);
    if settings.secret.is_none() {
        tracing::warn!("the connections between the nodes have no encryption and no password");
    }

    // Bind the port before the slow start. `/health` answers at once, and `/ready` answers 503
    // until the node can do its work. Thus an orchestrator does not stop a node that starts.
    let listener = TcpListener::bind(args.http_listen).await;
    let listener = listener.with_context(|| format!("cannot listen on {}", args.http_listen))?;
    tracing::info!(id = args.node_id, listen = %args.http_listen, "the node starts");
    let stop_tasks = CancellationToken::new();
    let _stop_tasks = stop_tasks.clone().drop_guard();
    tokio::spawn(crate::process_metrics::run(
        Arc::clone(&metrics),
        stop_tasks.clone(),
    ));
    let probe = StartupProbe::spawn(listener, Some(Arc::clone(&metrics)), tls.clone());

    let node = tokio::select! {
        node = Node::start_with(settings, store, surroundings) => {
            Arc::new(node.context("cannot start the node")?)
        }
        () = shutdown.cancelled() => {
            tracing::info!("stop signal during the start");
            return Ok(());
        }
    };
    if let Some(path) = &args.admin_token_file {
        crate::admin_token::load_file(&node.catalog, path).await?;
    }

    let authorizer: Arc<dyn AuthProvider> = if args.without_auth {
        tracing::warn!("the node runs without tokens: each request has all permissions");
        Arc::new(NoAuthAuthenticator)
    } else {
        let queries = Arc::clone(&node.queries) as _;
        Arc::new(FreshAuth::new(&node.catalog, Arc::clone(&clock), queries))
    };
    let common_state = CommonServerState::new(
        Arc::clone(&node.catalog),
        Arc::clone(&metrics),
        None,
        trace_http::ctx::TraceHeaderParser::new(),
    );
    let state = Arc::new(AtomicU8::new(NOT_READY));
    tokio::spawn(watch(
        Arc::downgrade(&node),
        Arc::clone(&state),
        metrics
            .register_metric::<U64Gauge>(
                "taktlog_ready",
                "1 if the node reads and writes the newest data (the answer of /ready)",
            )
            .recorder(&[]),
    ));
    let is = |least: u8, reason: &'static str| {
        let state = Arc::clone(&state);
        Arc::new(move || (state.load(Ordering::Relaxed) < least).then(|| reason.to_string()))
    };
    let http = HttpApi::new(
        common_state.clone(),
        clock,
        Arc::clone(&node.writes),
        Arc::clone(&node.queries) as _,
        args.max_http_request_size,
        Arc::clone(&authorizer),
    )
    .with_readiness(is(READY, "the node has no contact with the leader"))
    .with_query_preference(is(
        PREFERS_QUERIES,
        "the node is the leader, or it is not ready",
    ))
    .with_cluster(Arc::new(Control {
        core: Arc::clone(&node.core),
        flusher: Arc::clone(&node.flusher),
        keeper: Arc::clone(&node.keeper),
    }))
    .with_query_timeout(QueryTimeout::new(args.max_query_duration))
    .with_identity(ServerIdentity {
        version: env!("CARGO_PKG_VERSION").to_string(),
        ..Default::default()
    });
    let listener = probe.into_listener().await;
    let server = Server::new(CreateServerArgs {
        common_state,
        http: Arc::new(http),
        authorizer,
        listener: listener.context("cannot take the port from the startup probe")?,
        tls,
        shutdown_timeout: DRAIN,
    });
    let stop_server = CancellationToken::new();
    let served = tokio::spawn(serve(
        server,
        stop_server.clone(),
        start,
        args.without_auth,
        PATHS_WITHOUT_TOKEN,
    ));
    let failure = tokio::select! {
        () = shutdown.cancelled() => None,
        error = node.failed() => Some(error),
    };

    tracing::info!("the node stops");
    state.store(NOT_READY, Ordering::Relaxed);
    if failure.is_none() {
        node.hand_over().await;
    }
    stop_server.cancel();
    let served = served.await.context("the server task failed")?;
    if let Some(error) = failure {
        // For example a full disk. The log is not usable, thus there is nothing to wait for.
        anyhow::bail!("the node cannot continue: {error}");
    }
    let mut node = node;
    let node = loop {
        // The watch task can have the node for a short time.
        match Arc::try_unwrap(node) {
            Ok(node) => break node,
            Err(shared) => node = shared,
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    node.stop().await?;
    served.context("the server failed")?;
    tracing::info!("the node stopped");
    Ok(())
}

/// Asks the node again and again if it is ready.
async fn watch(node: std::sync::Weak<Node>, state: Arc<AtomicU8>, ready: U64Gauge) {
    while let Some(node) = node.upgrade() {
        let now = match node.queries.load().await {
            None => NOT_READY,
            Some(_) if node.queries.preferred() => PREFERS_QUERIES,
            Some(_) => READY,
        };
        drop(node);
        state.store(now, Ordering::Relaxed);
        ready.set(u64::from(now != NOT_READY));
        tokio::time::sleep(CHECK).await;
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Debug, Parser)]
    struct Cli {
        #[command(flatten)]
        args: ServeArgs,
    }

    fn settings(more: &[&str]) -> anyhow::Result<Settings> {
        let mut args = vec!["test", "--node-id", "2", "--log-dir", "/log"];
        args.extend(more);
        Cli::try_parse_from(args)?.args.settings()
    }

    #[test]
    fn the_flags_make_the_settings() {
        let members = "1=a:8182,2=b:8182,3=c:8182";
        let settings_ok = settings(&["--without-node-secret", "--first-members", members]);
        let settings_ok = settings_ok.unwrap();
        assert_eq!(settings_ok.first_members.len(), 3);
        assert_eq!(settings_ok.first_members[&3], "c:8182");
        assert!(settings_ok.auth);

        for (wrong, text) in [
            // Encryption is not a silent default.
            (&[][..], "--node-secret-file"),
            (
                &["--without-node-secret", "--first-members", "1=a:1"],
                "does not have this node",
            ),
            (
                &[
                    "--without-node-secret",
                    "--first-members",
                    "1=a:1,2=b:1,2=c:1",
                ],
                "two times",
            ),
            (
                &["--without-node-secret", "--flush-mb", "4096"],
                "--buffer-mb",
            ),
            (
                &["--without-node-secret", "--max-columns-per-table", "0"],
                "--max-columns-per-table",
            ),
            (
                &["--without-node-secret", "--delete-grace", "10m"],
                "--delete-grace",
            ),
        ] {
            let error = settings(wrong).unwrap_err().to_string();
            assert!(error.contains(text), "{error}");
        }
    }

    #[test]
    fn a_node_with_the_wrong_secret_file_does_not_start() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "short").unwrap();
        let path = file.path().to_str().unwrap();
        assert!(settings(&["--node-secret-file", path]).is_err());
        std::fs::write(file.path(), "0123456789abcdef0123456789abcdef\n").unwrap();
        let ok = settings(&["--node-secret-file", path]).unwrap();
        assert!(ok.secret.is_some());
    }
}
