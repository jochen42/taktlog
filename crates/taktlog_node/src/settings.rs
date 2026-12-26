//! The settings of a node.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use taktlog_query::guard::QueryLimits;

use crate::entry::NEWEST_FORMAT;
use crate::wire::Secret;

#[derive(Debug, Clone)]
pub struct Settings {
    /// The ID of this node. A new node, or a node with a new disk, needs an ID that the cluster
    /// never had.
    pub id: u64,
    /// The name of the cluster. A node refuses a connection with a different name.
    pub cluster: String,
    /// The address at which this node accepts connections of the other nodes.
    pub listen: String,
    /// The secret for the connections between the nodes. `None`: the connections have no
    /// encryption, and each client in the network can use them.
    pub secret: Option<Secret>,
    pub dir: PathBuf,
    /// The first members of the cluster, and their addresses. Each of them has the same list. The
    /// list has an effect only before the cluster exists.
    pub first_members: BTreeMap<u64, String>,
    pub limits: Limits,
    pub times: Times,
    pub compaction: Compaction,
    /// Continue an older cluster whose nodes are lost. The value is the ID of that cluster, and
    /// the bucket has its data. All first members have the same value, and empty disks. After the
    /// restore, the value has no effect.
    pub restore: Option<u128>,
    /// `false`: the node never seals or flushes a generation itself. Only a test changes it.
    pub flush: bool,
    /// The clients need a token. The system table of the tokens shows its rows only then.
    pub auth: bool,
    /// The newest format of an entry that this node reads. Only a test changes it.
    pub newest_format: u8,
}

impl Settings {
    /// A query must not run longer than the time for which its files stay in the bucket.
    pub fn check(&self) -> anyhow::Result<()> {
        let (query, grace) = (self.limits.query_time, self.times.grace);
        anyhow::ensure!(
            query + Duration::from_millis(500) <= grace,
            "the longest query ({query:?}) must be shorter than the time until a file is deleted \
             ({grace:?})"
        );
        Ok(())
    }

    pub fn new(id: u64, cluster: &str, listen: &str, dir: PathBuf) -> Self {
        Self {
            id,
            cluster: cluster.into(),
            listen: listen.into(),
            secret: None,
            dir,
            first_members: BTreeMap::new(),
            limits: Limits::default(),
            times: Times::default(),
            compaction: Compaction::default(),
            restore: None,
            flush: true,
            auth: false,
            newest_format: NEWEST_FORMAT,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// The encoded size of one entry.
    pub entry_bytes: usize,
    /// The memory of the buffer. The leader refuses a write above it.
    pub buffer_bytes: u64,
    /// The part of `buffer_bytes` and of `pending_bytes` that one database can use, in percent.
    pub database_percent: u64,
    /// The memory of the open generation at which the leader seals it.
    pub flush_bytes: u64,
    /// The encoded bytes that wait for their confirmation on the leader.
    pub pending_bytes: u64,
    /// The encoded bytes in the log at which a node makes a snapshot.
    pub snapshot_bytes: u64,
    /// The tags and fields of one table. The node refuses a line that adds a column above it. A
    /// table that has more columns keeps them, and accepts lines without a new column.
    pub columns: usize,
    /// The queries that run at the same time. A node refuses more. The leader has a quarter of
    /// this limit, and of the memory for one query.
    pub queries: usize,
    pub query_threads: usize,
    /// The memory of one query: the reservations of its operators, and its rows of the buffer.
    pub query_bytes: usize,
    /// The memory for the export of a generation.
    pub export_bytes: usize,
    pub query_time: Duration,
    /// The Parquet files that one query reads.
    pub query_files: usize,
    /// The cache for the indexes and the footers of the Parquet files.
    pub tail_bytes: usize,
    /// The size of the result of one query, in memory.
    pub result_bytes: usize,
    /// The result of one function for one batch of 8,192 rows. A constant has this limit divided
    /// by the number of the rows.
    pub function_bytes: usize,
    pub query_text: QueryLimits,
    /// The memory of the process above which the node refuses new queries.
    pub memory_refuse: u64,
    /// The memory of the process above which the node cancels the largest query.
    pub memory_cancel: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            entry_bytes: 16 << 20,
            buffer_bytes: 2 << 30,
            database_percent: 75,
            flush_bytes: 512 << 20,
            pending_bytes: 256 << 20,
            snapshot_bytes: 256 << 20,
            columns: 200,
            queries: 100,
            query_threads: 4,
            query_bytes: 1 << 30,
            export_bytes: 2 << 30,
            query_time: Duration::from_secs(600),
            query_files: 5000,
            tail_bytes: 64 << 20,
            result_bytes: 1 << 30,
            function_bytes: 128 << 20,
            query_text: QueryLimits {
                text_bytes: 1 << 20,
                depth: 500,
                parts: 100,
                literal_bytes: 16 << 10,
            },
            memory_refuse: 6 << 30,
            memory_cancel: 7 << 30,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Times {
    pub heartbeat: Duration,
    /// A follower starts an election after a time between one and two times this value.
    pub election: Duration,
    /// A write or a query fails after this time without a leader.
    pub patience: Duration,
    /// The leader seals the open generation when its first row has this age.
    pub flush_age: Duration,
    /// A file that is no longer live stays in the bucket for this time. It must be longer than
    /// each query on each node ([`Limits::query_time`]).
    pub grace: Duration,
    /// The leader deletes a file that the state does not know after this time.
    pub orphan_age: Duration,
    pub orphan_interval: Duration,
}

/// The merge of small files (see [`crate::plan`]).
#[derive(Debug, Clone, Copy)]
pub struct Compaction {
    /// The duration of the windows of level 2 and higher.
    pub levels: [Duration; 5],
    /// The leader merges this number of files of the level below also in a window that can get more.
    pub min_files: usize,
    pub max_files: usize,
    /// The sum of the inputs of one job. The jobs that run at the same time have two times this
    /// value together.
    pub max_bytes: u64,
    /// The time after the end of a window until it is complete.
    pub settle: Duration,
    /// A complete window with few files waits until it got no file for this time.
    pub quiet: Duration,
    /// The time between two cycles without work.
    pub interval: Duration,
    /// The jobs that run at the same time.
    pub jobs: usize,
    /// The memory for the merges on one node.
    pub memory: usize,
}

impl Default for Compaction {
    fn default() -> Self {
        const HOUR: u64 = 3600;
        Self {
            levels: [1, 4, 24, 5 * 24, 30 * 24].map(|hours| Duration::from_secs(hours * HOUR)),
            min_files: 10,
            max_files: 100,
            max_bytes: 256 << 20,
            settle: Duration::from_secs(15 * 60),
            quiet: Duration::from_secs(HOUR),
            interval: Duration::from_secs(10),
            jobs: 8,
            memory: 1 << 30,
        }
    }
}

impl Default for Times {
    fn default() -> Self {
        Self {
            heartbeat: Duration::from_millis(250),
            election: Duration::from_millis(1500),
            patience: Duration::from_secs(10),
            flush_age: Duration::from_secs(600),
            grace: Duration::from_secs(30 * 60),
            orphan_age: Duration::from_secs(24 * 3600),
            orphan_interval: Duration::from_secs(6 * 3600),
        }
    }
}
