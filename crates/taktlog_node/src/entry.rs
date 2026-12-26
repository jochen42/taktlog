//! The entries of the Raft log.

use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use influxdb3_wal::{Gen1Duration, WriteBatch};
use serde::{Deserialize, Serialize};

openraft::declare_raft_types!(
    /// The Raft types of taktlog.
    pub TypeConfig:
        D = Command,
        R = Response,
        Node = openraft::BasicNode,
);

/// The newest format that this build can read. One number is for the entries, the messages
/// between the nodes, the snapshots, and the backups.
///
/// Increase it with each change of one of them, and with each change of the effect of an entry.
/// Keep the code that reads and writes the older formats: a node uses a new format only after
/// [`LogEntry::SetFormat`]. Thus nodes of two builds can be in one cluster during an upgrade.
pub const NEWEST_FORMAT: u8 = 1;

/// The oldest format that this build can read and write. A build that increases it cannot be in
/// a cluster with the builds before.
pub const OLDEST_FORMAT: u8 = 1;

/// A [`Proposal`] in its encoded form: one byte with the format, and the content. The node that
/// proposes an entry encodes it one time. Raft, the log on disk, and a snapshot use the same
/// bytes.
#[derive(Clone, Serialize, Deserialize)]
pub struct Command(pub Bytes);

impl fmt::Debug for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Command({} bytes)", self.0.len())
    }
}

impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// An entry and its ID. The state machine ignores an entry whose ID it has. Thus a node can
/// propose an entry again when it does not know the result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Proposal {
    pub id: u128,
    pub entry: LogEntry,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum LogEntry {
    /// The rows of one write request. A node checked them against the catalog, and they name
    /// their tables and columns by ID. `catalog_sequence` is the catalog that
    /// they need. One request is one entry: all its rows become visible, or none.
    Write(WriteBatch),
    /// One write of the catalog into its store (see [`crate::catalog_store`]).
    CatalogPut {
        path: String,
        /// The write has an effect only if the path does not exist.
        create: bool,
        data: Bytes,
    },
    /// Closes the open generation, and opens the next one.
    Seal { generation: u64 },
    /// A part of the files of a sealed generation. They are not live yet. A backfill can have more
    /// files than one entry can have. The part 0 of a new export removes the parts of an older one.
    Exported {
        generation: u64,
        export: u128,
        part: u32,
        files: Vec<FileEntry>,
    },
    /// Replaces the rows of a sealed generation by files: the ones of the parts before, and the
    /// ones of this entry.
    Flushed {
        generation: u64,
        export: u128,
        /// The number of the [`LogEntry::Exported`] entries.
        parts: u32,
        files: Vec<FileEntry>,
    },
    /// Replaces live files of one table by one file with the same rows, or by nothing if the rows
    /// are expired. It has an effect only if all inputs are live, and only in the term of the
    /// leader that made it: a new leader can delete the output as an unknown file. The inputs go
    /// into the trash.
    Replace {
        term: u64,
        db_id: u32,
        table_id: u32,
        inputs: Vec<String>,
        output: Option<FileEntry>,
    },
    /// The files are no longer in the bucket.
    Purged { paths: Vec<String> },
    /// The nodes can propose entries of this format from now on. The leader proposes this only
    /// when each member can read the format.
    SetFormat { format: u8 },
    /// Gives the cluster its ID. Only the first one has an effect. With `restore`, the cluster
    /// accepts no rows before it has the files and the catalog of that older cluster.
    SetCluster { id: u128, restore: Option<u128> },
    /// A part of a restore. It has no effect before [`LogEntry::Restored`]. The part 0 of a new
    /// attempt removes the parts of an older one.
    RestorePart {
        attempt: u128,
        part: u32,
        files: Vec<FileEntry>,
        catalog: Vec<(String, Bytes)>,
    },
    /// All parts of the restore are in the log.
    Restored { attempt: u128, parts: u32 },
}

impl LogEntry {
    /// A flush whose files are all in one entry.
    pub fn flushed(generation: u64, files: Vec<FileEntry>) -> Self {
        Self::Flushed {
            generation,
            export: 0,
            parts: 0,
            files,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Unreadable {
    #[error("the entry has format {0}, and this build reads the formats up to {1}")]
    Format(u8, u8),
    #[error("the entry is damaged: {0}")]
    Damaged(String),
}

impl Proposal {
    pub fn encode(&self, format: u8) -> anyhow::Result<Command> {
        let mut bytes = vec![format];
        bytes.extend(bitcode::serialize(self)?);
        Ok(Command(bytes.into()))
    }

    /// `newest` is the newest format that this node reads.
    pub fn decode(bytes: &[u8], newest: u8) -> Result<Self, Unreadable> {
        let (format, content) =
            (bytes.split_first()).ok_or_else(|| Unreadable::Damaged("no content".into()))?;
        if !(1..=newest).contains(format) {
            return Err(Unreadable::Format(*format, newest));
        }
        bitcode::deserialize(content).map_err(|error| Unreadable::Damaged(error.to_string()))
    }
}

/// The result of an entry. It depends only on the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    Done,
    /// The entry had no effect: the state did not match its condition.
    Refused(String),
}

/// A live Parquet file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    pub path: String,
    pub db_id: u32,
    pub table_id: u32,
    /// The deduplication order: the number of the generation of the rows. After a compaction, the
    /// highest number of the inputs.
    pub file_id: u64,
    /// 1: from a flush. A compaction makes files of higher levels.
    pub level: u8,
    pub chunk_time: i64,
    pub min_time: i64,
    pub max_time: i64,
    pub size_bytes: u64,
    /// The number of the rows, and the digest of their content (see [`crate::digest`]). The
    /// exporter calculates them from the bytes of the file, not from its buffer.
    pub content: Content,
}

/// The window of time of a file of level 1 (the gen1 time). It is the same on all nodes, thus it is
/// not a setting: see `Generation::add` in [`crate::state`].
pub fn window_of_files() -> Gen1Duration {
    Gen1Duration::try_from(Duration::from_secs(600)).expect("10 minutes are permitted")
}

/// The rows of one generation, one table, and one gen1 time.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Content {
    pub rows: u64,
    pub digest: [u64; 2],
}

impl Content {
    /// Adds rows with other keys. The sequence of the additions has no effect.
    pub fn add(&mut self, other: Self) {
        let sum = self.value().wrapping_add(other.value());
        self.rows += other.rows;
        self.digest = [(sum >> 64) as u64, sum as u64];
    }

    pub fn of_row(hash: u128) -> Self {
        Self {
            rows: 1,
            digest: [(hash >> 64) as u64, hash as u64],
        }
    }

    fn value(&self) -> u128 {
        (u128::from(self.digest[0]) << 64) | u128::from(self.digest[1])
    }
}
