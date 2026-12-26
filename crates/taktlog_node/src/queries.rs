//! Runs the queries, and keeps them from stopping the node.
//!
//! - The leader sends a query to a follower. It runs a query itself only when no follower can.
//! - Each query has limits: its text, its memory, its time, its files, and its result.
//! - A function asks for the memory of a large result before it makes the result.
//! - A thread reads the memory of the process. Above a first value, the node refuses new
//!   queries. Above a second value, it cancels the largest query.
//!
//! A query sees each write that was confirmed before its start: the executor waits for the read
//! index of the leader on the node that runs the query.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow::ipc::reader::StreamDecoder;
use arrow::ipc::writer::StreamWriter;
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::common::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use executor::DedicatedExecutor;
use flightsql::{BaseTableType, FlightSQLCommand};
use futures::StreamExt;
use futures::future::join_all;
use influxdb_influxql_parser::statement as influxql;
use influxdb3_internal_api::query_executor::{QueryExecutor, QueryExecutorError};
use iox_query_influxql_rewrite::{Rewritten, parse_statements};
use iox_query_params::{StatementParam, StatementParams};
use object_store::ObjectStore;
use openraft::async_runtime::WatchReceiver;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use taktlog_query::QueryExecutorImpl;
use taktlog_query::flight::FlightCall;
use taktlog_query::fresh::is_not_fresh;
use taktlog_query::growth::{GrowthLimits, Memory};
use taktlog_query::guard::{self, Language};
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;

use crate::caches::Caches;
use crate::core::Core;
use crate::engine::{self, QuerySource};
use crate::memory;
use crate::net::{self, Conn, Frame, Net, Reply, Request};
use crate::node::fresh;
use crate::settings::Limits;

/// The leader asks the followers for their load in this interval.
const PROBE: Duration = Duration::from_millis(500);
/// A follower is ready if it gets the read index and applies the log in this time.
const READY: Duration = Duration::from_millis(500);
/// An answer about the load is valid for this time.
const VALID: Duration = Duration::from_secs(2);
/// A follower starts a query in this time, or the leader asks a different one.
const START: Duration = Duration::from_secs(1);
/// A node that runs a query for the leader sends a message in this interval.
pub const ALIVE: Duration = Duration::from_secs(1);
/// The leader gives up a query after this time without a message.
const SILENCE: Duration = Duration::from_secs(5);
/// The node measures its memory in this interval.
const MEASURE: Duration = Duration::from_millis(10);
/// The time that a cancelled query gets to release its memory, before the next one is cancelled.
const RELEASE: Duration = Duration::from_millis(200);
/// The node measures its memory each time when the functions asked for this much.
const ASK: u64 = 1 << 20;
/// The rows of a result travel in parts of approximately this size.
const PART: usize = 1 << 20;

/// A value for a parameter in the text of a query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Param {
    Null,
    Boolean(bool),
    UInt64(u64),
    Int64(i64),
    Float64(f64),
    String(String),
}

/// The names and the values of the parameters.
pub type Params = Vec<(String, Param)>;

/// Encodes the parameters for [`Query`]. The type of upstream needs a format that describes
/// itself, and the messages between the nodes do not have one.
pub fn params(params: StatementParams) -> Params {
    let params = HashMap::<String, StatementParam>::from(params).into_iter();
    let encode = |value| match value {
        StatementParam::Null => Param::Null,
        StatementParam::Boolean(value) => Param::Boolean(value),
        StatementParam::UInt64(value) => Param::UInt64(value),
        StatementParam::Int64(value) => Param::Int64(value),
        StatementParam::Float64(value) => Param::Float64(value),
        StatementParam::String(value) => Param::String(value),
    };
    params.map(|(name, value)| (name, encode(value))).collect()
}

fn statement_params(params: Params) -> StatementParams {
    let decode = |value| match value {
        Param::Null => StatementParam::Null,
        Param::Boolean(value) => StatementParam::Boolean(value),
        Param::UInt64(value) => StatementParam::UInt64(value),
        Param::Int64(value) => StatementParam::Int64(value),
        Param::Float64(value) => StatementParam::Float64(value),
        Param::String(value) => StatementParam::String(value),
    };
    let params = params.into_iter();
    params.map(|(name, value)| (name, decode(value))).collect()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Statement {
    Sql(String, Params),
    InfluxQl(String, Params),
    /// The bytes of a command of FlightSQL. `true`: a table has the type `TABLE` in the lists of
    /// the tables, and not `BASE TABLE`.
    FlightSql(Vec<u8>, bool),
    /// The answer is one row with one binary value.
    FlightSqlAction(Vec<u8>),
    /// The names of the databases. `true`: also the deleted ones, and a column that shows it.
    Databases(bool),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Query {
    /// Empty for a statement that reads no database.
    pub db: String,
    pub statement: Statement,
    /// The client needs the schema of the result, and no rows.
    pub only_schema: bool,
}

impl Query {
    pub fn new(db: impl Into<String>, statement: Statement) -> Self {
        Self {
            db: db.into(),
            statement,
            only_schema: false,
        }
    }

    pub fn sql(db: impl Into<String>, text: impl Into<String>) -> Self {
        Self::new(db, Statement::Sql(text.into(), Params::new()))
    }

    pub fn influxql(db: impl Into<String>, text: impl Into<String>) -> Self {
        Self::new(db, Statement::InfluxQl(text.into(), Params::new()))
    }
}

/// What a client can read with an InfluxQL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reads {
    /// The database that the statement names.
    pub db: Option<String>,
    /// The statement gives the names of all databases, also if it names one.
    pub all_databases: bool,
    /// The statement can run without a database.
    pub needs_no_db: bool,
}

impl Statement {
    fn text(&self) -> &[u8] {
        match self {
            Self::Sql(text, _) | Self::InfluxQl(text, _) => text.as_bytes(),
            Self::FlightSql(command, _) | Self::FlightSqlAction(command) => command,
            Self::Databases(_) => &[],
        }
    }

    fn reads_caches(&self) -> bool {
        !matches!(self, Self::InfluxQl(..)) && Caches::reads(self.text())
    }
}

/// The interface of the server to the queries of a node.
#[async_trait]
pub trait QueryService: std::fmt::Debug + Send + Sync + 'static {
    async fn query(&self, query: Query) -> Result<SendableRecordBatchStream, QueryError>;

    /// Reads an InfluxQL statement. The server needs the database before it checks the rights.
    async fn reads(&self, influxql: String) -> Result<Reads, QueryError>;

    /// Gives the catalog of this node each change that was complete before the call. The server
    /// uses it before it says that a token or a database does not exist: a client can make one on
    /// a different node, and use it here immediately.
    async fn refresh(&self) -> Result<(), QueryError>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum QueryError {
    /// The query is wrong, or it is too complex (status 400).
    #[error("{0}")]
    Invalid(String),
    #[error("not found: {0}")]
    NotFound(String),
    /// A later attempt can succeed (status 503).
    #[error("the node has too much work: {0}")]
    Busy(String),
    /// No leader answers (status 503).
    #[error("the node is not ready: {0}")]
    Unavailable(String),
    /// The query needs more than a limit permits. A repetition gives the same result.
    #[error("the query exceeded a limit: {0}")]
    Limit(String),
    #[error("the query failed: {0}")]
    Failed(String),
}

impl QueryError {
    /// Finds the error of a query in the causes of `error`.
    pub fn find<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a Self> {
        std::iter::successors(Some(error), |error| error.source())
            .find_map(|error| error.downcast_ref())
    }
}

fn from_datafusion(error: &DataFusionError, planning: bool) -> QueryError {
    let text = error.to_string();
    if is_not_fresh(error) {
        return QueryError::Unavailable(text);
    }
    // For example a command of FlightSQL that is not valid.
    if let DataFusionError::External(cause) = error
        && planning
        && cause.is::<flightsql::Error>()
    {
        return QueryError::Invalid(text);
    }
    match error.find_root() {
        DataFusionError::ResourcesExhausted(_) => QueryError::Limit(text),
        DataFusionError::SQL(..)
        | DataFusionError::Plan(_)
        | DataFusionError::SchemaError(..)
        | DataFusionError::NotImplemented(_)
        | DataFusionError::Configuration(_)
            if planning =>
        {
            QueryError::Invalid(text)
        }
        _ => QueryError::Failed(text),
    }
}

impl From<QueryExecutorError> for QueryError {
    fn from(error: QueryExecutorError) -> Self {
        match &error {
            QueryExecutorError::DatabaseNotFound { db_name } => {
                Self::NotFound(format!("the database {db_name}"))
            }
            QueryExecutorError::QueryPlanning(error) => from_datafusion(error, true),
            QueryExecutorError::ExecuteStream(error) => from_datafusion(error, false),
            _ => Self::Failed(error.to_string()),
        }
    }
}

/// A query that runs on this node.
pub struct Running {
    /// The reservations of this query only.
    pool: Arc<dyn MemoryPool>,
    /// The operators do not count the rows that they get from the buffer.
    buffer: Mutex<MemoryReservation>,
    files: AtomicUsize,
    file_limit: usize,
    stop: watch::Sender<Option<QueryError>>,
    process: Option<Arc<Process>>,
}

impl std::fmt::Debug for Running {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Running")
    }
}

/// The memory of the process for the results of functions.
struct Process {
    /// The results that the functions make now.
    pending: AtomicU64,
    /// The bytes since the last measurement.
    asked: AtomicU64,
    limit: u64,
}

struct Permit(Arc<Process>, u64);

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.pending.fetch_sub(self.1, Ordering::Relaxed);
    }
}

impl Memory for Running {
    /// The function runs only if its result fits. The watch of the memory cannot stop it later.
    fn permit(&self, bytes: u64) -> Result<Box<dyn Any + Send>, DataFusionError> {
        if let Some(error) = &*self.stop.borrow() {
            return Err(DataFusionError::ResourcesExhausted(error.to_string()));
        }
        let Some(process) = &self.process else {
            return Ok(Box::new(()));
        };
        let pending = process.pending.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let permit = Permit(Arc::clone(process), bytes);
        if process.asked.fetch_add(bytes, Ordering::Relaxed) + bytes >= ASK {
            process.asked.store(0, Ordering::Relaxed);
            let used = memory::used().unwrap_or(0);
            if used + pending > process.limit {
                return Err(DataFusionError::ResourcesExhausted(format!(
                    "the node has too little memory for the result of a function: {bytes} bytes"
                )));
            }
        }
        Ok(Box::new(permit))
    }
}

impl Running {
    /// The query has a copy of rows of the buffer with this size.
    pub fn use_buffer(&self, bytes: usize) -> Result<(), DataFusionError> {
        self.buffer.lock().try_grow(bytes)
    }

    pub fn free_buffer(&self, bytes: usize) {
        self.buffer.lock().shrink(bytes);
    }

    pub fn use_file(&self) -> Result<(), DataFusionError> {
        if self.files.fetch_add(1, Ordering::Relaxed) >= self.file_limit {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "the query reads more than {} files. A smaller range of time can help",
                self.file_limit
            )));
        }
        Ok(())
    }

    fn stop(&self, error: QueryError) {
        self.stop.send_if_modified(|stop| {
            let first = stop.is_none();
            if first {
                *stop = Some(error);
            }
            first
        });
    }
}

type Registry = Mutex<BTreeMap<u64, Arc<Running>>>;

/// The place of a query in the list of the running ones.
struct Entry {
    number: u64,
    running: Arc<Registry>,
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.running.lock().remove(&self.number);
    }
}

pub enum Item {
    Schema(SchemaRef),
    Rows(RecordBatch),
    /// The same as bytes of an Arrow IPC stream.
    Bytes(Bytes),
    /// The result is complete.
    End,
}

pub type Items = mpsc::Receiver<Result<Item, QueryError>>;

struct Follower {
    at: Instant,
    /// The number of its queries, if it is ready.
    load: Option<u32>,
}

/// Counts the queries that the leader sent to a node and that still run.
struct Forwarded(Arc<AtomicUsize>);

impl Drop for Forwarded {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What a member does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Voter,
    /// It has no vote, and it only answers queries.
    Queries,
}

/// Where a query can run.
enum Place {
    Here,
    /// The other nodes with this role, but not the leader.
    Other(Role),
}

pub struct Queries {
    core: Arc<Core>,
    threads: DedicatedExecutor,
    handle: tokio::runtime::Handle,
    /// The threads that watch the limits.
    supervisor: tokio::runtime::Handle,
    executor: QueryExecutorImpl,
    source: QuerySource,
    store: Arc<dyn ObjectStore>,
    limits: Limits,
    running: Arc<Registry>,
    next: AtomicU64,
    /// The memory of the process, or `None` if the node cannot measure it.
    memory: Option<AtomicU64>,
    process: Option<Arc<Process>>,
    followers: Mutex<HashMap<u64, Follower>>,
    forwarded: Mutex<HashMap<u64, Arc<AtomicUsize>>>,
    /// The start of the last complete refresh of the catalog.
    refreshed: tokio::sync::Mutex<Option<Instant>>,
}

impl Queries {
    pub async fn new(
        core: Arc<Core>,
        threads: DedicatedExecutor,
        supervisor: tokio::runtime::Handle,
        executor: QueryExecutorImpl,
        source: QuerySource,
        store: Arc<dyn ObjectStore>,
    ) -> anyhow::Result<Arc<Self>> {
        let handle = threads.spawn(async { tokio::runtime::Handle::current() });
        let handle = handle.await?;
        let memory = memory::works().then(|| AtomicU64::new(memory::used().unwrap_or(0)));
        if memory.is_none() {
            tracing::warn!("the allocator is not jemalloc. The node cannot limit its memory");
        }
        let queries = Arc::new(Self {
            limits: core.settings.limits,
            threads,
            handle,
            supervisor,
            executor,
            source,
            store,
            running: Arc::default(),
            next: AtomicU64::new(0),
            process: memory.is_some().then(|| {
                Arc::new(Process {
                    pending: AtomicU64::new(0),
                    asked: AtomicU64::new(0),
                    limit: core.settings.limits.memory_cancel,
                })
            }),
            memory,
            followers: Mutex::default(),
            forwarded: Mutex::default(),
            refreshed: Default::default(),
            core,
        });
        if queries.memory.is_some() {
            let weak = Arc::downgrade(&queries);
            std::thread::Builder::new()
                .name("taktlog-memory".into())
                .spawn(move || watch_memory(&weak))?;
        }
        Ok(queries)
    }

    /// The number of the queries that ran on this node since its start.
    pub fn started(&self) -> u64 {
        self.next.load(Ordering::Relaxed)
    }

    /// The memory that the running queries reserved.
    pub fn reserved(&self) -> usize {
        let running = self.running.lock();
        running.values().map(|query| query.pool.reserved()).sum()
    }

    /// The threads of the queries.
    pub fn handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }

    /// The memory of the process at the last measurement.
    pub fn memory(&self) -> Option<u64> {
        let memory = self.memory.as_ref()?;
        Some(memory.load(Ordering::Relaxed))
    }

    pub fn running(&self) -> usize {
        self.running.lock().len()
    }

    /// Cancels all queries, and waits for their end for a short time.
    pub async fn stop(&self) {
        for running in self.running.lock().values() {
            running.stop(QueryError::Unavailable("the node stops".into()));
        }
        let start = Instant::now();
        while self.running() > 0 && start.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Starts a query on this node. With `encode`, the result has bytes.
    pub fn start(&self, query: Query, encode: bool) -> Result<Items, QueryError> {
        let caches = query.statement.reads_caches();
        let caches = caches.then(|| Arc::clone(&self.source.caches));
        self.start_with(query, encode, caches)
    }

    /// The query that fills the caches does not wait for them.
    pub(crate) async fn for_caches(&self, query: Query) -> Result<QueryStream, QueryError> {
        first(self.start_with(query, false, None)?).await
    }

    fn start_with(
        &self,
        query: Query,
        encode: bool,
        caches: Option<Arc<Caches>>,
    ) -> Result<Items, QueryError> {
        let limits = &self.limits;
        if let Some(memory) = &self.memory
            && memory.load(Ordering::Relaxed) > limits.memory_refuse
        {
            return Err(QueryError::Busy("the memory is full".into()));
        }
        let share = if self.core.is_leader() { 4 } else { 1 };
        let mut list = self.running.lock();
        if list.len() >= (limits.queries / share).max(1) {
            return Err(QueryError::Busy("too many queries at the same time".into()));
        }
        let executor = engine::executor(
            &self.threads,
            &self.store,
            limits,
            limits.query_bytes / share,
        );
        let pool = executor.pool();
        let (stop, mut stopped) = watch::channel(None);
        let running = Arc::new(Running {
            buffer: Mutex::new(MemoryConsumer::new("rows of the buffer").register(&pool)),
            pool,
            files: AtomicUsize::new(0),
            file_limit: limits.query_files,
            stop,
            process: self.process.clone(),
        });
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        list.insert(number, Arc::clone(&running));
        drop(list);
        let entry = Entry {
            number,
            running: Arc::clone(&self.running),
        };
        let growth = GrowthLimits {
            step_bytes: limits.function_bytes,
            memory: Arc::clone(&running) as _,
        };
        let source = QuerySource {
            query: Some(running),
            ..self.source.clone()
        };
        let executor = self.executor.for_query(executor, Arc::new(source), growth);
        let (time, limits) = (limits.query_time, *limits);
        let (out, items) = mpsc::channel(2);
        // The parsers, the planner, and the drop of a plan need the large stack of these threads.
        let work = {
            let out = out.clone();
            self.handle.spawn(async move {
                // The place is free when the work stops, and not when the client gets the error.
                let _entry = entry;
                run(executor, query, caches, encode, &limits, &out).await
            })
        };
        // An operator can keep all threads of the queries for seconds. Thus the limits run on
        // the threads of Raft. The abort has its effect when the operator gives control back.
        let abort = work.abort_handle();
        self.supervisor.spawn(async move {
            let error = tokio::select! {
                result = work => match result {
                    Ok(result) => result.err(),
                    Err(error) => Some(QueryError::Failed(error.to_string())),
                },
                // The end of the query closes this channel. That is not a stop.
                Ok(stop) = stopped.wait_for(Option::is_some) => stop.clone(),
                () = tokio::time::sleep(time) => {
                    Some(QueryError::Limit(format!("the query needs more than {time:?}")))
                }
                // The client is gone.
                () = out.closed() => None,
            };
            abort.abort();
            if let Some(error) = error {
                let _ = out.send(Err(error)).await;
            }
        });
        Ok(items)
    }

    /// Runs a query on this node.
    pub async fn here(&self, query: Query) -> Result<QueryStream, QueryError> {
        first(self.start(query, false)?).await
    }

    /// Runs a query on the first node of [`Self::places`] that accepts it.
    pub async fn query(&self, query: Query) -> Result<QueryStream, QueryError> {
        let mut busy = None;
        for place in self.places() {
            let result = match place {
                Place::Here => Some(self.here(query.clone()).await),
                Place::Other(role) => self.forward(&query, *role).await,
            };
            match result {
                None => {}
                // It did not start, thus it can start on a different node.
                Some(Err(error @ QueryError::Busy(_))) => busy = Some(error),
                Some(result) => return result,
            }
        }
        match busy {
            // The load of the other nodes must not go to the leader.
            Some(error) => Err(error),
            // This is the leader, and no other node is ready.
            None => self.here(query).await,
        }
    }

    /// The nodes for queries come first, and then the followers. The leader is not in the list.
    fn places(&self) -> &'static [Place] {
        use Place::{Here, Other};
        if self.core.is_leader() {
            &[Other(Role::Queries), Other(Role::Voter)]
        } else if self.role(self.core.id) == Some(Role::Queries) {
            &[Here, Other(Role::Queries), Other(Role::Voter)]
        } else {
            &[Other(Role::Queries), Here, Other(Role::Voter)]
        }
    }

    /// True if no other node that is ready has the priority for queries.
    pub fn preferred(&self) -> bool {
        if self.core.is_leader() {
            return false;
        }
        self.role(self.core.id) == Some(Role::Queries) || self.ready(Role::Queries).is_empty()
    }

    /// `None`: it is not a member.
    fn role(&self, id: u64) -> Option<Role> {
        let state = self.core.shared.state.read();
        state.membership.get_node(&id)?;
        let votes = state.membership.voter_ids().any(|voter| voter == id);
        Some(if votes { Role::Voter } else { Role::Queries })
    }

    /// The other nodes with this role, without the leader.
    fn others(&self, role: Role) -> Vec<(u64, String)> {
        let leader = self.core.raft.metrics().borrow_watched().current_leader;
        let state = self.core.shared.state.read();
        let voters: HashSet<u64> = state.membership.voter_ids().collect();
        (state.membership.nodes())
            .filter(|(id, _)| **id != self.core.id && Some(**id) != leader)
            .filter(|(id, _)| voters.contains(id) == (role == Role::Voter))
            .map(|(id, node)| (*id, node.addr.clone()))
            .collect()
    }

    fn sent_to(&self, id: u64) -> Arc<AtomicUsize> {
        Arc::clone(self.forwarded.lock().entry(id).or_default())
    }

    fn set_load(&self, id: u64, load: Option<u32>) {
        let at = Instant::now();
        self.followers.lock().insert(id, Follower { at, load });
    }

    /// The other nodes with this role that are ready, and the one with the fewest queries first.
    pub fn ready(&self, role: Role) -> Vec<(u64, String)> {
        let mut ready: Vec<_> = {
            let followers = self.followers.lock();
            (self.others(role).into_iter())
                .filter_map(|(id, address)| {
                    let follower = followers.get(&id).filter(|f| f.at.elapsed() < VALID)?;
                    Some((follower.load? as usize, id, address))
                })
                .collect()
        };
        for (load, id, _) in &mut ready {
            // The follower did not count the newest ones yet.
            *load = (*load).max(self.sent_to(*id).load(Ordering::Relaxed));
        }
        ready.sort();
        ready.into_iter().map(|(_, id, a)| (id, a)).collect()
    }

    /// Asks the other nodes for their load.
    async fn probe(&self) {
        let ask = |(id, address): (u64, String)| async move {
            let request = Request::Load;
            let reply = self.core.net.call(id, &address, &request);
            let load = match timeout(READY + READY / 2, reply).await {
                Ok(Ok(Reply::Load(load))) => load,
                _ => None,
            };
            self.set_load(id, load);
        };
        let nodes = [Role::Queries, Role::Voter].into_iter();
        join_all(nodes.flat_map(|role| self.others(role)).map(ask)).await;
    }

    /// `None`: no node with this role is ready.
    async fn forward(&self, query: &Query, role: Role) -> Option<Result<QueryStream, QueryError>> {
        let others = self.others(role);
        if others.is_empty() {
            return None;
        }
        let known = {
            let followers = self.followers.lock();
            let valid = |id| followers.get(id).is_some_and(|f| f.at.elapsed() < VALID);
            others.iter().any(|(id, _)| valid(id))
        };
        if !known {
            self.probe().await;
        }
        let mut busy = None;
        for (id, address) in self.ready(role) {
            let count = self.sent_to(id);
            count.fetch_add(1, Ordering::Relaxed);
            let remote = Remote {
                net: self.core.net.clone(),
                to: id,
                address,
                conn: None,
                decoder: StreamDecoder::new(),
                bytes: Buffer::from(Vec::<u8>::new()),
                _count: Forwarded(count),
            };
            match remote.start(query).await {
                Ok(stream) => return Some(Ok(stream)),
                Err(NotStarted::Busy(error)) => busy = Some(Err(error)),
                Err(NotStarted::NotReady(error)) => {
                    tracing::info!(id, %error, "a node is not ready for a query");
                    self.set_load(id, None);
                }
                // A query that stops one node must not get the next one.
                Err(NotStarted::Failed(error)) => return Some(Err(error)),
            }
        }
        busy
    }

    /// The number of the queries on this node, if it is ready for more.
    pub async fn load(&self) -> Option<u32> {
        let fresh = timeout(READY, self.core.read_barrier()).await;
        matches!(fresh, Ok(Ok(_))).then(|| self.running() as u32)
    }
}

impl std::fmt::Debug for Queries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Queries")
    }
}

#[async_trait]
impl QueryService for Queries {
    async fn query(&self, query: Query) -> Result<SendableRecordBatchStream, QueryError> {
        Ok(Queries::query(self, query).await?.into_stream())
    }

    async fn reads(&self, text: String) -> Result<Reads, QueryError> {
        let limits = self.limits;
        // The parser needs the large stack of these threads.
        let read = self.handle.spawn(async move {
            check(Language::InfluxQl, &text, std::iter::empty(), &limits)?;
            let statement = parse_influxql(&text)?;
            let db = statement.resolve_dbrp();
            let all_databases =
                matches!(statement.statement(), influxql::Statement::ShowDatabases(_));
            let policies = matches!(
                statement.statement(),
                influxql::Statement::ShowRetentionPolicies(_)
            );
            Ok(Reads {
                db,
                all_databases,
                needs_no_db: all_databases || policies,
            })
        });
        (read.await).unwrap_or_else(|error| Err(QueryError::Failed(error.to_string())))
    }

    async fn refresh(&self) -> Result<(), QueryError> {
        let asked = Instant::now();
        let mut last = self.refreshed.lock().await;
        // Many requests with a wrong token cause only one refresh after the other.
        if last.is_some_and(|start| start >= asked) {
            return Ok(());
        }
        let start = Instant::now();
        let fresh = fresh(&self.core, &self.source.catalog).await;
        fresh.map_err(|error| QueryError::Unavailable(error.to_string()))?;
        *last = Some(start);
        Ok(())
    }
}

/// Keeps the load of the other nodes up to date.
pub async fn watch_followers(queries: Weak<Queries>) {
    loop {
        tokio::time::sleep(PROBE).await;
        let Some(queries) = queries.upgrade() else {
            return;
        };
        queries.probe().await;
    }
}

fn watch_memory(queries: &Weak<Queries>) {
    // The time of the last cancellation, and the memory at that time.
    let mut last: Option<(Instant, u64)> = None;
    loop {
        std::thread::sleep(MEASURE);
        let Some(queries) = queries.upgrade() else {
            return;
        };
        let (Some(used), Some(memory)) = (memory::used(), &queries.memory) else {
            return;
        };
        memory.store(used, Ordering::Relaxed);
        let limits = &queries.limits;
        if used <= limits.memory_cancel {
            continue;
        }
        // The memory of the last one can need some time. If the use grows, do not wait.
        let step = (limits.memory_cancel - limits.memory_refuse.min(limits.memory_cancel)) / 4;
        if last.is_some_and(|(at, then)| at.elapsed() < RELEASE && used < then + step) {
            continue;
        }
        let largest = {
            let running = queries.running.lock();
            let not_stopped = running.iter().filter(|(_, r)| r.stop.borrow().is_none());
            // Of equal ones, the newest.
            let largest = not_stopped.max_by_key(|(number, r)| (r.pool.reserved(), **number));
            largest.map(|(_, running)| Arc::clone(running))
        };
        if let Some(largest) = largest {
            let reserved = largest.pool.reserved();
            tracing::warn!(used, reserved, "too much memory: cancel the largest query");
            largest.stop(QueryError::Limit(
                "the node has too little memory, and this was its largest query".into(),
            ));
            last = Some((Instant::now(), used));
        }
    }
}

type Out = mpsc::Sender<Result<Item, QueryError>>;

/// The first bytes of each message in an Arrow IPC stream.
const MARKER: [u8; 4] = [0xff; 4];

/// Makes the bytes of an Arrow IPC stream, part by part.
///
/// The decoder uses a message without a body, for example the schema, only when it has a byte of
/// the next message. Thus each part has the marker of the next message at its end.
struct Encoder {
    writer: StreamWriter<Vec<u8>>,
    first: bool,
}

impl Encoder {
    fn take(&mut self) -> Item {
        let mut bytes = Bytes::from(std::mem::take(self.writer.get_mut()));
        if !std::mem::take(&mut self.first) {
            debug_assert!(bytes.starts_with(&MARKER));
            bytes = bytes.slice(MARKER.len()..);
        }
        Item::Bytes([&bytes[..], &MARKER[..]].concat().into())
    }
}

fn invalid(error: impl std::fmt::Display) -> QueryError {
    QueryError::Invalid(error.to_string())
}

/// Checks a text and the values of its parameters. A value is a constant of the plan, as a text in
/// quotes.
fn check(
    language: Language,
    text: &str,
    values: impl Iterator<Item = usize>,
    limits: &Limits,
) -> Result<(), QueryError> {
    let limits = &limits.query_text;
    guard::check(language, text, limits).map_err(invalid)?;
    let mut total = text.len();
    for bytes in values {
        total += bytes;
        if bytes > limits.literal_bytes || total > limits.text_bytes {
            return Err(invalid("the values of the parameters are too large"));
        }
    }
    Ok(())
}

fn sizes(params: &Params) -> impl Iterator<Item = usize> {
    params.iter().map(|(_, value)| match value {
        Param::String(text) => text.len(),
        _ => 8,
    })
}

fn parse_influxql(text: &str) -> Result<Rewritten<influxql::Statement>, QueryError> {
    let mut statements = parse_statements(text).map_err(invalid)?;
    match (statements.pop(), statements.is_empty()) {
        (Some(statement), true) => Ok(statement),
        _ => Err(invalid(
            "must provide only one InfluxQl statement per query",
        )),
    }
}

/// Reads a command of FlightSQL, and checks the text of its query.
fn parse_command(command: &[u8], limits: &Limits) -> Result<FlightSQLCommand, QueryError> {
    let command = Bytes::copy_from_slice(command);
    let command = FlightSQLCommand::try_decode(command).map_err(invalid)?;
    let (text, params) = match &command {
        FlightSQLCommand::CommandStatementQuery(command) => (command.query.as_str(), None),
        FlightSQLCommand::ActionCreatePreparedStatementRequest(command) => {
            (command.query.as_str(), None)
        }
        FlightSQLCommand::CommandPreparedStatementQuery(handle) => {
            (handle.query(), handle.params().as_ref())
        }
        _ => return Ok(command),
    };
    // Only the first row has an effect.
    let columns = params.map_or(&[][..], RecordBatch::columns).iter();
    let sizes = columns.map(|column| {
        let row = column.slice(0, column.len().min(1)).to_data();
        (row.get_slice_memory_size()).unwrap_or_else(|_| column.get_array_memory_size())
    });
    check(Language::Sql, text, sizes, limits)?;
    Ok(command)
}

/// Plans a query, and starts it. The checks are here, and not before: a long text needs time, and
/// other threads have other work.
async fn start(
    executor: &QueryExecutorImpl,
    query: &Query,
    limits: &Limits,
) -> Result<SendableRecordBatchStream, QueryError> {
    let db = &query.db;
    Ok(match &query.statement {
        Statement::Sql(text, params) => {
            check(Language::Sql, text, sizes(params), limits)?;
            let params = Some(statement_params(params.clone()));
            executor.query_sql(db, text, params, None, None).await?
        }
        Statement::InfluxQl(text, params) => {
            check(Language::InfluxQl, text, sizes(params), limits)?;
            let statement = parse_influxql(text)?.to_statement();
            match &statement {
                influxql::Statement::ShowDatabases(_) => {
                    executor.wait_fresh().await?;
                    executor.show_databases(true)?
                }
                influxql::Statement::ShowRetentionPolicies(_) => {
                    executor.wait_fresh().await?;
                    let db = (!db.is_empty()).then_some(db.as_str());
                    executor.show_retention_policies(db, None).await?
                }
                _ => {
                    let params = Some(statement_params(params.clone()));
                    (executor.query_influxql(db, text, statement, params, None, None)).await?
                }
            }
        }
        Statement::FlightSql(command, tables) => {
            let command = parse_command(command, limits)?;
            let call = match (query.only_schema, tables) {
                (true, _) => FlightCall::Schema,
                (false, true) => FlightCall::Rows(BaseTableType::Table),
                (false, false) => FlightCall::Rows(BaseTableType::BaseTable),
            };
            executor.flight_sql(db, command, call).await?
        }
        Statement::FlightSqlAction(command) => {
            let command = parse_command(command, limits)?;
            executor.flight_sql(db, command, FlightCall::Action).await?
        }
        Statement::Databases(deleted) => {
            executor.wait_fresh().await?;
            executor.show_databases(*deleted)?
        }
    })
}

async fn run(
    executor: QueryExecutorImpl,
    query: Query,
    caches: Option<Arc<Caches>>,
    encode: bool,
    limits: &Limits,
    out: &Out,
) -> Result<(), QueryError> {
    let result_bytes = limits.result_bytes;
    let ready = match caches {
        Some(caches) => Some(caches.ready(query.statement.text()).await?),
        None => None,
    };
    let mut rows = start(&executor, &query, limits).await?;
    drop(ready);
    let failed = |error: ArrowError| QueryError::Failed(error.to_string());
    // An error is a client that is gone. Then the caller stops this function.
    let send = async |item| {
        let _ = out.send(Ok(item)).await;
    };
    let schema = rows.schema();
    let mut encoder = if encode {
        let writer = StreamWriter::try_new(Vec::new(), &schema).map_err(failed)?;
        Some(Encoder {
            writer,
            first: true,
        })
    } else {
        None
    };
    match &mut encoder {
        Some(encoder) => send(encoder.take()).await,
        None => send(Item::Schema(schema)).await,
    }
    if query.only_schema {
        send(Item::End).await;
        return Ok(());
    }
    let mut total = 0;
    while let Some(batch) = rows.next().await {
        let batch = batch.map_err(|error| from_datafusion(&error, false))?;
        let bytes = size(&batch);
        total += bytes;
        if total > result_bytes {
            let error = format!("the result has more than {result_bytes} bytes");
            return Err(QueryError::Limit(error));
        }
        let Some(encoder) = &mut encoder else {
            send(Item::Rows(batch)).await;
            continue;
        };
        let parts = bytes.div_ceil(PART).clamp(1, batch.num_rows().max(1));
        let step = batch.num_rows().div_ceil(parts).max(1);
        for start in (0..batch.num_rows()).step_by(step) {
            let part = batch.slice(start, step.min(batch.num_rows() - start));
            encoder.writer.write(&part).map_err(failed)?;
            send(encoder.take()).await;
        }
    }
    send(Item::End).await;
    Ok(())
}

/// Waits for the first message of a query on this node.
async fn first(mut items: Items) -> Result<QueryStream, QueryError> {
    match items.recv().await {
        Some(Ok(Item::Schema(schema))) => Ok(QueryStream {
            schema,
            rows: Some(Rows::Here(items)),
        }),
        Some(Err(error)) => Err(error),
        _ => Err(QueryError::Failed(
            "the query ended without a result".into(),
        )),
    }
}

/// The bytes of the rows, without the parts of the memory that the batch does not show.
fn size(batch: &RecordBatch) -> usize {
    let columns = batch.columns().iter();
    let sizes = columns.map(|column| {
        let data = column.to_data();
        (data.get_slice_memory_size()).unwrap_or_else(|_| column.get_array_memory_size())
    });
    sizes.sum()
}

/// The result of a query. A drop cancels the query.
pub struct QueryStream {
    pub schema: SchemaRef,
    /// `None` after the end.
    rows: Option<Rows>,
}

enum Rows {
    Here(Items),
    Remote(Box<Remote>),
}

impl std::fmt::Debug for QueryStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "QueryStream({:?})", self.schema)
    }
}

impl QueryStream {
    /// The next rows. `None` is the end of a complete result.
    ///
    /// If the caller drops the future before its end, the stream ends with an error.
    pub async fn next(&mut self) -> Option<Result<RecordBatch, QueryError>> {
        let mut rows = self.rows.take()?;
        let next = match &mut rows {
            Rows::Here(items) => match items.recv().await {
                Some(Ok(Item::Rows(rows))) => Ok(Some(rows)),
                Some(Ok(Item::End)) => Ok(None),
                Some(Err(error)) => Err(error),
                _ => Err(QueryError::Failed("the query ended too early".into())),
            },
            Rows::Remote(remote) => remote.next().await,
        };
        match next {
            Ok(Some(batch)) => {
                self.rows = Some(rows);
                Some(Ok(batch))
            }
            Ok(None) => {
                if let Rows::Remote(remote) = rows {
                    remote.finish();
                }
                None
            }
            Err(error) => Some(Err(error)),
        }
    }

    /// The errors in the stream are [`QueryError`]s inside of [`DataFusionError::External`].
    pub fn into_stream(self) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let rows = futures::stream::unfold(self, |mut stream| async move {
            let next = stream.next().await?;
            let next = next.map_err(|error| DataFusionError::External(Box::new(error)));
            Some((next, stream))
        });
        // Some readers ask one more time after the end.
        Box::pin(RecordBatchStreamAdapter::new(schema, rows.fuse()))
    }

    pub async fn collect(mut self) -> Result<Vec<RecordBatch>, QueryError> {
        let mut batches = Vec::new();
        while let Some(batch) = self.next().await {
            batches.push(batch?);
        }
        Ok(batches)
    }
}

enum NotStarted {
    Busy(QueryError),
    /// The follower did not run the query, or it had no leader.
    NotReady(String),
    Failed(QueryError),
}

/// A query that runs on a different node.
struct Remote {
    net: Net,
    to: u64,
    address: String,
    conn: Option<Conn>,
    decoder: StreamDecoder,
    /// Bytes that the decoder did not read yet.
    bytes: Buffer,
    _count: Forwarded,
}

fn lost(error: impl std::fmt::Display) -> QueryError {
    QueryError::Failed(format!("the connection to the node is lost: {error}"))
}

impl Remote {
    async fn start(mut self, query: &Query) -> Result<QueryStream, NotStarted> {
        let not_ready = |error: String| NotStarted::NotReady(error);
        let request = Request::Query(query.clone());
        let opened = async {
            let mut conn = self.net.open(self.to, &self.address, &request).await?;
            let frame = net::receive::<Frame>(&mut conn.stream).await;
            let frame = frame.map_err(|error| net::Error::NoAnswer(error.to_string()))?;
            Ok::<_, net::Error>((conn, frame))
        };
        let (conn, frame) = match timeout(START, opened).await {
            Ok(Ok(opened)) => opened,
            Ok(Err(error)) => return Err(not_ready(error.to_string())),
            Err(_) => return Err(not_ready("no answer in time".into())),
        };
        match frame {
            Frame::Started => {}
            Frame::Refused(refused) => {
                self.net.give_back(conn);
                return Err(match refused {
                    QueryError::Busy(_) => NotStarted::Busy(refused),
                    QueryError::Unavailable(error) => not_ready(error),
                    refused => NotStarted::Failed(refused),
                });
            }
            frame => return Err(not_ready(format!("a wrong answer: {frame:?}"))),
        }
        self.conn = Some(conn);
        // The first bytes have the schema, and possibly no rows.
        while self.decoder.schema().is_none() {
            match self.receive().await {
                Ok(true) => {}
                Ok(false) => return Err(NotStarted::Failed(lost("no schema"))),
                Err(QueryError::Unavailable(error)) => return Err(not_ready(error)),
                Err(error) => return Err(NotStarted::Failed(error)),
            }
            // The first message is the schema alone, thus this gives no rows.
            self.decode().map_err(NotStarted::Failed)?;
        }
        Ok(QueryStream {
            schema: self.decoder.schema().expect("the loop ended"),
            rows: Some(Rows::Remote(Box::new(self))),
        })
    }

    fn decode(&mut self) -> Result<Option<RecordBatch>, QueryError> {
        self.decoder.decode(&mut self.bytes).map_err(lost)
    }

    /// Gets the next bytes. `false`: the result is complete.
    async fn receive(&mut self) -> Result<bool, QueryError> {
        let conn = self.conn.as_mut().ok_or_else(|| lost("closed"))?;
        let stream = &mut conn.stream;
        loop {
            let frame = match timeout(SILENCE, net::receive::<Frame>(stream)).await {
                Ok(frame) => frame.map_err(|error: io::Error| lost(error))?,
                Err(_) => return Err(lost("no message in time")),
            };
            match frame {
                Frame::Alive => {}
                Frame::Data(bytes) => {
                    self.bytes = Buffer::from(bytes);
                    return Ok(true);
                }
                Frame::End => return Ok(false),
                Frame::Failed(error) => return Err(error),
                frame => return Err(lost(format!("a wrong message: {frame:?}"))),
            }
        }
    }

    async fn next(&mut self) -> Result<Option<RecordBatch>, QueryError> {
        loop {
            if let Some(batch) = self.decode()? {
                return Ok(Some(batch));
            }
            if !self.receive().await? {
                return Ok(None);
            }
        }
    }

    /// Gives the connection back after the last message.
    fn finish(mut self) {
        if let Some(conn) = self.conn.take() {
            self.net.give_back(conn);
        }
    }
}
