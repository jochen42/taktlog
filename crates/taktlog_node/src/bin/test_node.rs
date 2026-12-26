//! One node in its own process, for the tests.
//!
//! `taktlog-test-node <id> <directory> <control address> <address of node 1> <address of node 2> ...`

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use arrow::array::RecordBatch;
use arrow::util::pretty::pretty_format_batches;
use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use openraft::async_runtime::WatchReceiver;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use taktlog_node::net::{receive, send};
use taktlog_node::node::Node;
use taktlog_node::queries::Query;
use taktlog_node::settings::{Compaction, Settings, Times};
use taktlog_node::wire::Secret;
use tokio::net::{TcpListener, TcpStream};
use tokio::signal::unix::{SignalKind, signal};

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// The same type is in `tests/processes/mod.rs`.
#[derive(Serialize, Deserialize)]
enum Call {
    IsLeader,
    Write(String),
    Sql(String),
    Here(String),
    Status,
    WriteAs(u128, String),
    Flush,
    Slow(String, String, u64),
    AddQueryNode(u64, String),
}

/// The same type is in `tests/processes/mod.rs`.
#[derive(Serialize, Deserialize)]
struct Status {
    term: u64,
    running: usize,
    started: u64,
    memory: Option<u64>,
    flushed: u64,
    files: usize,
    trash: usize,
    merges: u64,
    deleted: u64,
    format: u8,
}

/// The tables whose next read of a file waits: a part of the path, and the time.
static SLOW: Mutex<BTreeMap<String, Duration>> = Mutex::new(BTreeMap::new());

/// A bucket with single slow reads.
#[derive(Debug)]
struct SlowStore(Arc<dyn ObjectStore>);

impl std::fmt::Display for SlowStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SlowStore")
    }
}

#[async_trait]
impl ObjectStore for SlowStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let wait = {
            let mut slow = SLOW.lock();
            let table = slow.keys().find(|table| path.as_ref().contains(*table));
            let table = table.cloned();
            table.and_then(|table| slow.remove(&table))
        };
        if let Some(wait) = wait {
            tokio::time::sleep(wait).await;
        }
        self.0.get_opts(path, options).await
    }

    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(path, options).await
    }

    async fn delete(&self, path: &Path) -> Result<()> {
        self.0.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.0.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.0.copy_if_not_exists(from, to).await
    }
}

/// A directory, or `gs://`, the name of a bucket, and a path in it.
fn open_bucket(bucket: &str) -> anyhow::Result<Arc<dyn ObjectStore>> {
    let Some(bucket) = bucket.strip_prefix("gs://") else {
        return Ok(Arc::new(LocalFileSystem::new_with_prefix(bucket)?));
    };
    let (name, path) = bucket.split_once('/').context("no path in the bucket")?;
    let store = GoogleCloudStorageBuilder::from_env().with_bucket_name(name);
    Ok(Arc::new(PrefixStore::new(store.build()?, path)))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [id, dir, control, addresses @ ..] = &args[..] else {
        anyhow::bail!("wrong arguments");
    };
    let id: u64 = id.parse()?;
    let mut members: BTreeMap<u64, String> = (1..).zip(addresses.iter().cloned()).collect();
    let own = members.get(&id).context("no address")?.clone();
    let mut settings = Settings::new(id, "test", &own, dir.into());
    // The other nodes only answer queries. The test adds them.
    if let Ok(voters) = std::env::var("TAKTLOG_TEST_VOTERS") {
        let voters: u64 = voters.parse()?;
        members.retain(|member, _| *member <= voters && id <= voters);
    }
    settings.first_members = members;
    settings.secret = Some(Secret::new("a secret with more than 32 characters")?);
    settings.times = Times {
        heartbeat: Duration::from_millis(50),
        election: Duration::from_millis(300),
        patience: Duration::from_secs(4),
        ..Times::default()
    };
    // For machines with a real network.
    if std::env::var("TAKTLOG_TEST_TIMES").is_ok_and(|times| times == "default") {
        settings.times = Times::default();
    }
    // For `tests/overload.rs`: small limits, in MiB.
    if let Ok(limits) = std::env::var("TAKTLOG_TEST_LIMITS")
        && !limits.is_empty()
    {
        let limits: Vec<u64> = (limits.split(','))
            .map(|limit| Ok(limit.parse::<u64>()? << 20))
            .collect::<anyhow::Result<_>>()?;
        settings.limits.query_bytes = limits[0] as usize;
        settings.limits.memory_refuse = limits[1];
        settings.limits.memory_cancel = limits[2];
        settings.limits.query_time = Duration::from_secs(2);
        settings.limits.queries = 12;
    }
    // For `tests/power_loss.rs`: more snapshots, thus the log removes files more often.
    if let Ok(size) = std::env::var("TAKTLOG_TEST_SNAPSHOT_MIB") {
        settings.limits.snapshot_bytes = size.parse::<u64>()? << 20;
    }
    if let Ok(threads) = std::env::var("TAKTLOG_TEST_QUERY_THREADS")
        && !threads.is_empty()
    {
        settings.limits.query_threads = threads.parse()?;
    }
    // The age in milliseconds at which the leader flushes. Without it, only the test flushes.
    settings.flush = false;
    if let Ok(age) = std::env::var("TAKTLOG_TEST_FLUSH_MS")
        && !age.is_empty()
    {
        settings.flush = true;
        settings.times.flush_age = Duration::from_millis(age.parse()?);
    }
    // The time in milliseconds until the leader deletes a file. With it, the leader also merges
    // files early.
    if let Ok(grace) = std::env::var("TAKTLOG_TEST_GRACE_MS")
        && !grace.is_empty()
    {
        let grace = Duration::from_millis(grace.parse()?);
        settings.limits.query_time = grace / 5 * 4;
        settings.times.grace = grace;
        settings.times.orphan_age = Duration::from_secs(60);
        settings.times.orphan_interval = grace;
        settings.compaction = Compaction {
            settle: Duration::ZERO,
            quiet: Duration::from_secs(3),
            interval: Duration::from_millis(500),
            ..Compaction::default()
        };
    }
    // A node of an older or a newer build.
    if let Ok(format) = std::env::var("TAKTLOG_TEST_FORMAT") {
        settings.newest_format = format.parse()?;
    }
    // With a proxy, the other nodes use a different address.
    if let Ok(listen) = std::env::var("TAKTLOG_TEST_LISTEN") {
        settings.listen = listen;
    }
    let store: Arc<dyn ObjectStore> = match std::env::var("TAKTLOG_TEST_BUCKET") {
        Ok(bucket) => Arc::new(SlowStore(open_bucket(&bucket)?)),
        Err(_) => Arc::new(InMemory::new()),
    };
    let mut stop = signal(SignalKind::terminate())?;
    let mut node = tokio::select! {
        node = Node::start(settings, store) => Arc::new(node?),
        _ = stop.recv() => return Ok(()),
    };
    let listener = TcpListener::bind(control).await?;
    loop {
        let (mut stream, _) = tokio::select! {
            accepted = listener.accept() => accepted?,
            _ = stop.recv() => break,
        };
        let node = Arc::clone(&node);
        tokio::spawn(async move {
            // The other side closed the connection.
            let _ = handle(&mut stream, &node).await;
        });
    }
    // A clean stop: the calls in progress end first.
    drop(listener);
    for _ in 0..1000 {
        match Arc::try_unwrap(node) {
            Ok(node) => {
                node.hand_over().await;
                return node.stop().await;
            }
            Err(shared) => node = shared,
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    anyhow::bail!("a call did not end")
}

/// Moves the oldest generation into files. A generation without files comes first.
async fn flush(node: &Node) -> anyhow::Result<usize> {
    let oldest = {
        let state = node.core.shared.state.read();
        let (number, generation) = state.generations.first_key_value().context("none")?;
        generation.sealed_at.map(|_| *number)
    };
    let generation = match oldest {
        Some(oldest) => oldest,
        None => node.seal().await?,
    };
    let files = node.export(generation).await?;
    let count = files.len();
    node.commit(generation, files).await?;
    Ok(count)
}

/// The text of a large result needs a long time. The writes must not wait for it.
async fn format(rows: Vec<RecordBatch>) -> anyhow::Result<String> {
    let format = move || anyhow::Ok(pretty_format_batches(&rows)?.to_string());
    tokio::task::spawn_blocking(format).await?
}

async fn handle(stream: &mut TcpStream, node: &Node) -> std::io::Result<()> {
    match receive(stream).await? {
        Call::IsLeader => send(stream, &node.is_leader()).await,
        Call::Status => {
            let term = {
                let metrics = node.core.raft.metrics();
                metrics.borrow_watched().current_term
            };
            let trash = node.core.shared.state.read().trash.len();
            let files = {
                let state = node.core.shared.state.read();
                state.files.values().map(Vec::len).sum()
            };
            let flushed = {
                let state = node.core.shared.state.read();
                state
                    .generations
                    .first_key_value()
                    .map_or(0, |(n, _)| n - 1)
            };
            let status = Status {
                flushed,
                files,
                trash,
                merges: node.keeper.merges(),
                deleted: node.keeper.deleted(),
                term,
                format: node.core.shared.state.read().format,
                running: node.queries.running(),
                started: node.queries.started(),
                memory: node.queries.memory(),
            };
            send(stream, &status).await
        }
        Call::AddQueryNode(id, address) => {
            let result = node.add_query_node(id, &address).await;
            send(stream, &result.map_err(|e| format!("{e:#}"))).await
        }
        Call::Write(lines) => {
            let result = node.write("db", &lines).await;
            send(stream, &result.map_err(|e| e.to_string())).await
        }
        Call::WriteAs(id, lines) => {
            let result = node.write_as(id, "db", &lines).await;
            send(stream, &result.map_err(|e| format!("{e:#}"))).await
        }
        Call::Flush => {
            let result = flush(node).await;
            send(stream, &result.map_err(|e| format!("{e:#}"))).await
        }
        Call::Here(text) => {
            let query = Query::sql("db", text);
            let result = async {
                let rows = node.queries.here(query).await?.collect().await?;
                format(rows).await
            };
            send(stream, &result.await.map_err(|e| format!("{e:?}"))).await
        }
        Call::Slow(table, text, wait) => {
            // The next read of a file of this table waits. This is after the plan of the query,
            // which has its list of the files then.
            let ids = node.catalog.db_schema("db").and_then(|db| {
                let table = db.table_definition(table.as_str())?;
                Some(format!("/{}-{}-", db.id.get(), table.table_id.get()))
            });
            if let Some(ids) = &ids {
                let wait = Duration::from_millis(wait);
                SLOW.lock().insert(ids.clone(), wait);
            }
            let query = Query::sql("db", text);
            let result = async {
                let rows = node.queries.here(query).await?.collect().await?;
                format(rows).await
            };
            let result = result.await.map_err(|e| format!("{e:?}"));
            // A query of the buffer alone reads no file.
            let waited = ids.is_some_and(|ids| SLOW.lock().remove(&ids).is_none());
            send(stream, &result.map(|text| (text, waited))).await
        }
        Call::Sql(query) => {
            let result = async { format(node.sql("db", &query).await?).await };
            let result = result.await.map_err(|e| format!("{e:?}"));
            send(stream, &result).await
        }
    }
}
