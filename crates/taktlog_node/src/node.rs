//! One node: it starts Raft, and then the catalog and the query engine.
//!
//! Raft, its log, and the connections have their own threads. A query cannot take them, thus a
//! large query does not delay a heartbeat.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use anyhow::Context;
use arrow::array::RecordBatch;
use executor::DedicatedExecutor;
use influxdb3_catalog::catalog::{Catalog, CatalogArgs, CatalogLimits, CatalogSequenceNumber};
use influxdb3_sys_events::SysEventStore;
use influxdb3_types::DatabaseName;
use influxdb3_write::{Precision, WriteBuffer, write_buffer};
use iox_time::{SystemProvider, Time, TimeProvider};
use metric::Registry;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use openraft::async_runtime::WatchReceiver;
use openraft::{BasicNode, Config, Raft, RaftMetrics, SnapshotPolicy};
use taktlog_query::fresh::{BeforeQuery, NotFresh};
use taktlog_query::{CreateQueryExecutorArgs, QueryExecutorImpl};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;

use crate::admission::{self, Admission};
use crate::bucket::Bucket;
use crate::caches::{self, Caches};
use crate::catalog_store::CatalogStore;
use crate::core::{Core, Error};
use crate::engine::{self, QuerySource};
use crate::entry::{FileEntry, LogEntry};
use crate::flush::Exporter;
use crate::flusher::{self, Flusher};
use crate::keeper::{self, Keeper};
use crate::log_store::{Closed, LogStore, Sizes};
use crate::machine::Machine;
use crate::metrics;
use crate::net::{Factory, Net, Request};
use crate::queries::{self, Queries, Query};
use crate::restore;
use crate::server::Server;
use crate::settings::Settings;
use crate::state::State;
use crate::tail::TailStore;
use crate::write::{Lines, write};

/// The time between the deletion of a table or a database and the removal of its rows.
const HARD_DELETE: Duration = Duration::from_secs(72 * 60 * 60);

pub struct Node {
    pub core: Arc<Core>,
    pub catalog: Arc<Catalog>,
    log: Closed,
    server: Arc<Server>,
    raft_threads: Threads,
    pub flusher: Arc<Flusher>,
    /// The compaction, and the deletion of files.
    pub keeper: Arc<Keeper>,
    loops: Vec<JoinHandle<()>>,
    /// The threads of the queries and the exports.
    query_threads: DedicatedExecutor,
    pub queries: Arc<Queries>,
    /// The writes, the catalog, and the caches, for the server.
    pub writes: Arc<dyn WriteBuffer>,
}

/// The threads for Raft. The drop does not wait: a runtime must not wait inside a runtime.
struct Threads(Option<Runtime>);

impl Drop for Threads {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// The parts that a node shares with its process.
#[derive(Clone, Debug)]
pub struct Surroundings {
    pub metrics: Arc<Registry>,
    pub clock: Arc<dyn TimeProvider>,
}

impl Default for Surroundings {
    fn default() -> Self {
        Self {
            metrics: Arc::new(Registry::new()),
            clock: Arc::new(SystemProvider::new()),
        }
    }
}

pub async fn load_catalog(
    id: u64,
    store: Arc<dyn ObjectStore>,
    surroundings: &Surroundings,
    limits: CatalogLimits,
) -> anyhow::Result<Arc<Catalog>> {
    Ok(Catalog::load_or_create(
        "_catalog",
        Some(format!("node-{id}").into()),
        store,
        Arc::clone(&surroundings.clock),
        Arc::clone(&surroundings.metrics),
        Arc::new(limits),
        CatalogArgs::new(HARD_DELETE),
    )
    .await?)
}

fn raft_config(settings: &Settings) -> anyhow::Result<Arc<Config>> {
    let election = settings.times.election.as_millis() as u64;
    let config = Config {
        cluster_name: settings.cluster.clone(),
        heartbeat_interval: settings.times.heartbeat.as_millis() as u64,
        election_timeout_min: election,
        election_timeout_max: 2 * election,
        // The entries have different sizes. Thus the node decides by the bytes.
        snapshot_policy: SnapshotPolicy::Never,
        // A node that was off for a short time does not need a snapshot.
        max_in_snapshot_log_to_keep: 1000,
        purge_batch_size: 1,
        // The transfer has its own limit: the time without progress.
        install_snapshot_timeout: 3_600_000,
        // A node that was isolated does not force an election when it comes back.
        enable_pre_vote: Some(true),
        ..Default::default()
    };
    Ok(Arc::new(config.validate()?))
}

/// After a failed start, the next one needs the lock of the log. If Raft runs, it keeps the log.
async fn wait_for_lock(closed: &Closed) {
    let _ = tokio::time::timeout(Duration::from_secs(5), closed.wait()).await;
}

/// Starts the log, the connections, and Raft.
async fn start_raft(
    settings: Settings,
    listener: TcpListener,
) -> anyhow::Result<(Arc<Core>, Closed, Arc<Server>)> {
    let (id, dir) = (settings.id, settings.dir.clone());
    std::fs::create_dir_all(&dir)?;
    let log = LogStore::open(&dir.join("log"), Sizes::default())?;
    let closed = log.closed();
    let opened = async {
        let unused = load_catalog(
            id,
            Arc::new(InMemory::new()),
            &Surroundings::default(),
            CatalogLimits::none(),
        )
        .await?;
        let state = State::new(unused, settings.newest_format);
        anyhow::Ok(Machine::open(dir, state, log.reader())?)
    };
    let machine = match opened.await {
        Ok(machine) => machine,
        Err(error) => {
            drop(log);
            wait_for_lock(&closed).await;
            return Err(error);
        }
    };
    let shared = Arc::clone(&machine.shared);
    let last = log.last_index();
    (shared.replayed).store(last.unwrap_or(0), Ordering::Relaxed);
    let net = Net::new(
        id,
        settings.cluster.clone(),
        settings.secret.clone(),
        settings.newest_format,
    );
    let server = Arc::new(Server {
        admission: Admission::new(&settings, last.is_some()),
        settings: settings.clone(),
        core: OnceLock::new(),
        queries: OnceLock::new(),
        flusher: OnceLock::new(),
        stop: Notify::new(),
    });
    tokio::spawn(Arc::clone(&server).run(listener));
    let result = async {
        let makes_cluster = server.admission.wait(&settings, &net).await?;
        if let Some(last) = last {
            let mut members = settings.first_members.clone();
            let state = shared.state.read().membership.clone();
            members.extend(state.nodes().map(|(id, node)| (*id, node.addr.clone())));
            admission::check_age(&net, id, members.into_iter().collect(), last).await?;
        }
        let config = raft_config(&settings)?;
        let raft = Raft::new(id, config, Factory(net.clone()), log, machine).await?;
        let core = Core::new(raft, net, shared, settings.clone());
        let core = Arc::new(core);
        let _ = server.core.set(Arc::clone(&core));
        if makes_cluster {
            let members: BTreeMap<_, _> = (settings.first_members.iter())
                .map(|(id, address)| (*id, BasicNode::new(address)))
                .collect();
            core.raft.initialize(members).await?;
            server.admission.used();
        }
        anyhow::Ok(core)
    };
    match result.await {
        Ok(core) => {
            tokio::spawn(housekeeping(Arc::downgrade(&core)));
            tokio::spawn(raise_format(Arc::downgrade(&core)));
            Ok((core, closed, server))
        }
        Err(error) => {
            server.stop.notify_one();
            wait_for_lock(&closed).await;
            Err(error)
        }
    }
}

/// After an upgrade of all nodes, the leader permits the format of the new build.
async fn raise_format(core: Weak<Core>) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let Some(core) = core.upgrade() else {
            return;
        };
        if core.is_leader() && core.shared.state.read().format < core.settings.newest_format {
            match core.raise_format().await {
                Ok(true) => {}
                // A member has an older build. It is not a fault.
                Ok(false) => tracing::debug!("a member cannot read a newer format"),
                Err(error) => tracing::debug!("a member does not tell its format: {error:#}"),
            }
        }
    }
}

/// The bytes in the log after which a node makes a snapshot. `place`: the number of the members
/// with a lower ID.
///
/// A snapshot has all rows of the buffer again. Thus a node with a full buffer makes fewer of
/// them: it writes at most approximately two bytes for each byte in the log. The nodes have
/// different values, thus they do not make their snapshots at the same time, and a majority can
/// confirm writes.
fn snapshot_after(limit: u64, buffer: u64, place: usize) -> u64 {
    let least = limit.max(buffer / 2);
    least + least / 4 * (place as u64).min(4)
}

/// Measures the buffer, and makes a snapshot when the log is large.
async fn housekeeping(core: Weak<Core>) {
    loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let Some(core) = core.upgrade() else {
            return;
        };
        tokio::task::block_in_place(|| core.shared.measure());
        let since = core.shared.since_snapshot.load(Ordering::Relaxed);
        let limit = core.settings.limits.snapshot_bytes;
        let place = {
            let state = core.shared.state.read();
            state
                .membership
                .voter_ids()
                .take_while(|id| *id < core.id)
                .count()
        };
        if since > snapshot_after(limit, core.shared.buffer_bytes(), place)
            && let Err(error) = core.raft.trigger().snapshot().await
        {
            tracing::warn!(%error, "cannot make a snapshot");
        }
    }
}

impl Node {
    /// Starts a node. Returns when the cluster has a leader, and this node has the catalog.
    pub async fn start(settings: Settings, store: Arc<dyn ObjectStore>) -> anyhow::Result<Self> {
        Self::start_with(settings, store, Surroundings::default()).await
    }

    /// As [`Node::start`], with the registry that gets the metrics, and with a clock.
    pub async fn start_with(
        settings: Settings,
        store: Arc<dyn ObjectStore>,
        surroundings: Surroundings,
    ) -> anyhow::Result<Self> {
        settings.check()?;
        let raft_threads = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("taktlog-raft")
            .enable_all()
            .build()?;
        let raft_threads = Threads(Some(raft_threads));
        let threads = raft_threads.0.as_ref().expect("it runs").handle().clone();
        let address = settings.listen.clone();
        let started = threads.spawn(async move {
            let listener = TcpListener::bind(&address)
                .await
                .with_context(|| format!("cannot listen at {address}"))?;
            start_raft(settings, listener).await
        });
        let (core, log, server) = started.await??;

        // A new cluster needs time for its first leader, and a new node for its data.
        while core.read_barrier().await.is_err() {
            let state = core.raft.metrics().borrow_watched().running_state.clone();
            state.context("Raft stopped")?;
            tracing::info!(id = core.id, "wait for a leader");
        }
        if let Err(error) = restore::identify(&core, &Bucket(Arc::clone(&store))).await {
            server.stop.notify_one();
            core.raft.shutdown().await?;
            log.wait().await;
            return Err(error);
        }
        let changes = Arc::new(CatalogStore(Arc::clone(&core)));
        let columns = core.settings.limits.columns;
        let limits = CatalogLimits::new(usize::MAX, usize::MAX, columns);
        let catalog = load_catalog(core.id, changes, &surroundings, limits).await?;
        threads.spawn(follow_catalog(
            Arc::downgrade(&core),
            Arc::downgrade(&catalog),
        ));
        let time = Arc::clone(&surroundings.clock);
        let limits = core.settings.limits;
        let query_threads = engine::threads(&limits);
        // The bucket for the flush and the restore stays without this layer.
        let files: Arc<dyn ObjectStore> =
            Arc::new(TailStore::new(Arc::clone(&store), limits.tail_bytes));
        let executor = engine::executor(&query_threads, &files, &limits, limits.export_bytes);
        let merger = engine::executor(
            &query_threads,
            &files,
            &limits,
            core.settings.compaction.memory,
        );
        let caches =
            Caches::new(Arc::clone(&core), Arc::clone(&catalog), Arc::clone(&time)).await?;
        let source = QuerySource {
            core: Arc::clone(&core),
            catalog: Arc::clone(&catalog),
            store: Arc::clone(&files),
            caches: Arc::clone(&caches),
            no_snapshots: Arc::new(watch::channel(None).0),
            query: None,
        };
        let writes: Arc<dyn WriteBuffer> = Arc::new(source.clone());
        let gate = {
            let (core, catalog) = (Arc::clone(&core), Arc::clone(&catalog));
            BeforeQuery::new(move || {
                let (core, catalog) = (Arc::clone(&core), Arc::clone(&catalog));
                Box::pin(async move {
                    let fresh = fresh(&core, &catalog).await;
                    fresh.map_err(|error| NotFresh(error.to_string()))
                })
            })
        };
        let query = QueryExecutorImpl::new(CreateQueryExecutorArgs {
            catalog: Arc::clone(&catalog),
            write_buffer: Arc::clone(&writes),
            exec: Arc::clone(&executor),
            metrics: Arc::clone(&surroundings.metrics),
            time_provider: Arc::clone(&time),
            datafusion_config: Arc::new(
                [
                    ("iox.hint_known_object_size_to_object_store", "false"),
                    // The reader asks for the end of the file only. The cache has it, thus an
                    // estimate would only read pages that the query does not need.
                    ("datafusion.execution.parquet.metadata_size_hint", "8"),
                ]
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .into(),
            ),
            query_log_size: 10,
            sys_events_store: Arc::new(SysEventStore::new(time)),
            started_with_auth: core.settings.auth,
            max_concurrent_queries: limits.queries,
        })
        .with_before_query(gate);
        let queries = Queries::new(
            Arc::clone(&core),
            query_threads.clone(),
            threads.clone(),
            query,
            source,
            Arc::clone(&files),
        )
        .await?;
        let _ = server.queries.set(Arc::clone(&queries));
        threads.spawn(queries::watch_followers(Arc::downgrade(&queries)));
        threads.spawn(caches::feed(
            Arc::downgrade(&caches),
            Arc::downgrade(&queries),
        ));
        let exporter = Exporter {
            shared: Arc::clone(&core.shared),
            catalog: Arc::clone(&catalog),
            executor,
            merger,
            store,
            files,
        };
        let flusher = Flusher::new(Arc::clone(&core), Arc::clone(&queries), exporter);
        let _ = server.flusher.set(Arc::clone(&flusher));
        let clock = Arc::clone(&surroundings.clock);
        let keeper = Keeper::new(Arc::clone(&core), Arc::clone(&flusher), clock);
        metrics::register(
            &surroundings.metrics,
            &core,
            &queries,
            &flusher,
            &keeper,
            &caches,
        );
        let mut loops = Vec::new();
        if core.settings.flush {
            loops.push(threads.spawn(flusher::run(Arc::downgrade(&flusher))));
            loops.push(threads.spawn(keeper::run(Arc::downgrade(&keeper))));
        }
        Ok(Node {
            core,
            catalog,
            flusher,
            keeper,
            loops,
            log,
            server,
            raft_threads,
            query_threads,
            queries,
            writes,
        })
    }
}

/// Gives the catalog of this node all changes that are in its state.
pub(crate) async fn load_changes(core: &Core, catalog: &Catalog) -> anyhow::Result<()> {
    let needed = core.shared.state.read().catalog_sequence;
    let update = catalog.update_to_sequence_number(CatalogSequenceNumber::new(needed), None);
    tokio::time::timeout(core.settings.times.patience, update).await??;
    let have = catalog.sequence_number().get();
    anyhow::ensure!(have >= needed, "the catalog has {have}, not {needed}");
    Ok(())
}

/// Gives the catalog each change soon after it comes. Without this task, a node without queries
/// does not know a new token, and it accepts a token that a different node deleted.
async fn follow_catalog(core: Weak<Core>, catalog: Weak<Catalog>) {
    let Some(mut applied) = core.upgrade().map(|core| core.shared.watch_applied()) else {
        return;
    };
    loop {
        {
            let (Some(core), Some(catalog)) = (core.upgrade(), catalog.upgrade()) else {
                return;
            };
            let needed = core.shared.state.read().catalog_sequence;
            if catalog.sequence_number().get() < needed
                && let Err(error) = load_changes(&core, &catalog).await
            {
                tracing::warn!(%error, "cannot load the changes of the catalog");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        }
        if applied.changed().await.is_err() {
            return;
        }
    }
}

/// The gate before each query and each step of a flush: the rows first, then the catalog of the
/// rows. A flush needs it too: this node can be behind the node that sealed the generation.
pub(crate) async fn fresh(core: &Core, catalog: &Catalog) -> anyhow::Result<()> {
    core.read_barrier().await?;
    load_changes(core, catalog).await
}

impl Node {
    /// Returns when Raft cannot continue, for example after an error of the disk. The process
    /// must then end.
    pub async fn failed(&self) -> String {
        let mut metrics = self.core.raft.metrics();
        loop {
            if let Err(error) = &metrics.borrow_watched().running_state {
                return error.to_string();
            }
            if metrics.changed().await.is_err() {
                return "Raft stopped".into();
            }
        }
    }

    pub fn is_leader(&self) -> bool {
        self.core.is_leader()
    }

    /// Writes line protocol. After `Ok`, a majority has the rows on disk.
    pub async fn write(&self, db: &str, lines: &str) -> anyhow::Result<()> {
        self.write_as(uuid::Uuid::new_v4().as_u128(), db, lines)
            .await
    }

    /// Writes line protocol with an ID. A second write with this ID has no effect. Thus a client
    /// can repeat a write when it does not know the result.
    pub async fn write_as(&self, id: u128, db: &str, lines: &str) -> anyhow::Result<()> {
        let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
        let lines = Lines {
            db: DatabaseName::new(db.to_string())?,
            lines,
            now: Time::from_timestamp_nanos(now),
            precision: Precision::Nanosecond,
            accept_partial: false,
        };
        let written = write(&self.core, &self.catalog, id, lines).await;
        written.map_err(|error| match error {
            // The caller looks for the errors of the log.
            write_buffer::Error::AnyhowError(error) => error,
            error => error.into(),
        })?;
        Ok(())
    }

    /// Runs a query. A node for queries has the priority, and then a follower. A full node gives it
    /// to the next one.
    pub async fn sql(&self, db: &str, query: &str) -> anyhow::Result<Vec<RecordBatch>> {
        let query = Query::sql(db, query);
        Ok(self.queries.query(query).await?.collect().await?)
    }

    /// The signal for a load balancer: this node is ready for a query, and no other node has the
    /// priority. A query on a different node is correct too.
    pub async fn prefers_queries(&self) -> bool {
        self.queries.preferred() && self.queries.load().await.is_some()
    }

    /// Closes the open generation. Returns its number.
    pub async fn seal(&self) -> Result<u64, Error> {
        let generation = self.core.shared.state.read().open;
        self.core.propose(LogEntry::Seal { generation }).await?;
        Ok(generation)
    }

    /// Writes the Parquet files of a sealed generation. They are not live yet.
    pub async fn export(&self, generation: u64) -> anyhow::Result<Vec<FileEntry>> {
        self.flusher.export_here(generation).await
    }

    /// Compares the files with the buffer of this node, and then makes them live.
    pub async fn commit(&self, generation: u64, files: Vec<FileEntry>) -> anyhow::Result<()> {
        self.flusher.commit(generation, files).await
    }

    /// Adds a node with an empty disk. The ID must be new.
    pub async fn add_node(&self, id: u64, address: &str) -> anyhow::Result<()> {
        let request = Request::AddNode(id, address.to_string());
        self.core.change_members(request).await
    }

    /// Adds a node with an empty disk that answers queries. It has no vote, and it never becomes
    /// the leader.
    pub async fn add_query_node(&self, id: u64, address: &str) -> anyhow::Result<()> {
        let request = Request::AddQueryNode(id, address.to_string());
        self.core.change_members(request).await
    }

    pub async fn remove_node(&self, id: u64) -> anyhow::Result<()> {
        self.core.change_members(Request::RemoveNode(id)).await
    }

    /// Makes a snapshot.
    pub async fn snapshot(&self) -> anyhow::Result<()> {
        // The metrics of Raft can be behind the state.
        let applied = self.core.shared.applied();
        let deadline = Instant::now() + self.core.settings.times.patience;
        loop {
            self.core.raft.trigger().snapshot().await?;
            let wait = self.core.raft.wait(Some(Duration::from_millis(500)));
            let has = |m: &RaftMetrics<_>| m.snapshot.is_some_and(|id| id.index >= applied);
            match wait.metrics(has, "the snapshot").await {
                Ok(_) => break,
                // Raft ignores the command while it makes an older snapshot.
                Err(_) if Instant::now() < deadline => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Gives the role of the leader to the follower with the newest log. Without this step, the
    /// cluster has no leader after a stop until an election starts. An error has no effect: the
    /// other nodes find a new leader.
    pub async fn hand_over(&self) {
        let raft = &self.core.raft;
        let (id, voters) = {
            let state = self.core.shared.state.read();
            (
                self.core.id,
                state.membership.voter_ids().collect::<Vec<_>>(),
            )
        };
        let next = {
            let metrics = raft.metrics();
            let metrics = metrics.borrow_watched();
            let logs = metrics.replication.iter().flatten();
            logs.filter(|(to, _)| **to != id && voters.contains(to))
                .max_by_key(|(_, log)| log.as_ref().map(|log| log.index))
                .map(|(to, _)| *to)
        };
        // Only the leader has the logs of the followers.
        let Some(next) = next.filter(|_| self.is_leader()) else {
            return;
        };
        if raft.trigger().transfer_leader(next).await.is_ok() {
            let wait = raft.wait(Some(self.core.settings.times.election * 2));
            let new = |m: &RaftMetrics<_>| m.current_leader.is_some_and(|leader| leader != id);
            match wait.metrics(new, "the new leader").await {
                Ok(_) => tracing::info!(next, "this node gave the role of the leader away"),
                Err(error) => tracing::warn!(next, %error, "no new leader before the stop"),
            }
        }
    }

    /// Stops the node without a word to the other nodes.
    pub async fn stop(mut self) -> anyhow::Result<()> {
        for task in std::mem::take(&mut self.loops) {
            task.abort();
            // It must not run while its runtime stops.
            let _ = task.await;
        }
        self.queries.stop().await;
        self.server.stop.notify_one();
        self.core.raft.shutdown().await?;
        self.log.wait().await;
        drop(self.raft_threads);
        self.query_threads.shutdown();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::snapshot_after;

    #[test]
    fn a_full_buffer_has_fewer_snapshots_and_the_nodes_have_different_values() {
        const MIB: u64 = 1 << 20;
        // A small buffer: the limit of the settings.
        assert_eq!(snapshot_after(256 * MIB, 100 * MIB, 0), 256 * MIB);
        // Not again and again 2 GiB for 256 MiB.
        assert_eq!(snapshot_after(256 * MIB, 2048 * MIB, 0), 1024 * MIB);
        let places = [0, 1, 2].map(|place| snapshot_after(256 * MIB, 2048 * MIB, place) / MIB);
        assert_eq!(places, [1024, 1280, 1536]);
    }
}
