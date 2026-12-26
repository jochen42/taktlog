//! The state machine: what the log says. [`State::apply`] uses only the entry, its index, and
//! the state before it. It has no clock, no random value, and no limit of the node.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use data_types::Timestamp;
use influxdb3_catalog::catalog::Catalog;
use influxdb3_wal::{WalOp, WriteBatch};
use influxdb3_write::write_buffer::queryable_buffer::BufferState;
use openraft::type_config::alias::{LogIdOf, MembershipOf, StoredMembershipOf};
use serde::{Deserialize, Serialize};

use crate::entry::{
    Command, FileEntry, LogEntry, Proposal, Response, TypeConfig, Unreadable, window_of_files,
};

/// The state knows the IDs of this number of entries. It is a part of the log format: all nodes
/// must have the same value.
pub const WINDOW: usize = 1_000_000;

/// The rows of a range of the log. The number of a generation is the deduplication order of its
/// rows, in the buffer and in a file.
pub struct Generation {
    /// The index of the seal in the log. `None`: the generation is open.
    pub sealed_at: Option<u64>,
    /// The buffer of upstream. It merges the rows with one key in the sequence of the log.
    pub buffer: BufferState,
    /// The indexes of the write entries. A snapshot copies these entries from the disk.
    pub entries: Vec<u64>,
}

pub type TableKey = (u32, u32);

/// The IDs of the newest entries that had an effect.
#[derive(Default)]
struct Window {
    order: VecDeque<u128>,
    ids: HashSet<u128>,
}

impl Window {
    fn insert(&mut self, id: u128, size: usize) {
        self.order.push_back(id);
        self.ids.insert(id);
        if self.order.len() > size {
            let oldest = self.order.pop_front().expect("it is not empty");
            self.ids.remove(&oldest);
        }
    }
}

/// The parts of an export that is not complete.
#[derive(Clone, Serialize, Deserialize)]
struct Staged {
    export: u128,
    parts: u32,
    files: Vec<FileEntry>,
}

/// A restore that is not complete.
#[derive(Clone, Serialize, Deserialize)]
struct Restore {
    source: u128,
    attempt: u128,
    parts: u32,
    files: Vec<FileEntry>,
    catalog: Vec<(String, Bytes)>,
}

pub struct State {
    pub applied: Option<LogIdOf<TypeConfig>>,
    pub membership: StoredMembershipOf<TypeConfig>,
    /// The IDs of all nodes that were a member at any time. An ID must not come back: a node
    /// with a new disk does not know what the old one confirmed.
    pub used_ids: BTreeSet<u64>,
    pub cluster_id: Option<u128>,
    /// The older cluster whose data this cluster got.
    pub restored_from: Option<u128>,
    restore: Option<Restore>,
    /// The files of the oldest generation that are in the log and not live.
    staged: Option<Staged>,
    /// The nodes propose entries of this format.
    pub format: u8,
    /// The number of the open generation.
    pub open: u64,
    pub generations: BTreeMap<u64, Generation>,
    pub files: HashMap<TableKey, Vec<FileEntry>>,
    /// The files that are no longer live and still in the bucket, and the index of the entry that
    /// removed them from the list.
    pub trash: BTreeMap<String, u64>,
    /// The objects of the catalog, and the log index of the last write of each one.
    pub catalog: BTreeMap<String, (Bytes, u64)>,
    /// The newest sequence number of the catalog log in `catalog`.
    pub catalog_sequence: u64,
    /// The generation that the last entry replaced by files. Its release needs a long time, thus the
    /// caller of [`State::apply`] takes it, and releases it without the lock.
    pub flushed: Option<Generation>,
    window: Window,
    /// The newest format that this build can read. It decides only if the node can continue.
    readable: u8,
    /// `BufferState` needs a catalog in its constructor. Only a function that taktlog does not
    /// use reads it.
    unused: Arc<Catalog>,
}

/// The state without the rows. A snapshot has this, and then the write entries of the
/// generations. A restore applies the entries again with the same code.
#[derive(Serialize, Deserialize)]
pub struct Image {
    pub applied: Option<LogIdOf<TypeConfig>>,
    pub membership: StoredMembershipOf<TypeConfig>,
    used_ids: BTreeSet<u64>,
    cluster_id: Option<u128>,
    restored_from: Option<u128>,
    restore: Option<Restore>,
    staged: Option<Staged>,
    format: u8,
    open: u64,
    /// The number, the seal, and the indexes of the write entries.
    generations: Vec<(u64, Option<u64>, Vec<u64>)>,
    files: Vec<FileEntry>,
    trash: BTreeMap<String, u64>,
    catalog: Vec<(String, Bytes, u64)>,
    window: Vec<u128>,
}

impl Image {
    /// The indexes of all write entries that the snapshot must have, in their sequence.
    pub fn entries(&self) -> impl Iterator<Item = u64> {
        self.generations.iter().flat_map(|g| g.2.iter().copied())
    }
}

impl State {
    pub fn new(unused: Arc<Catalog>, readable: u8) -> Self {
        let mut state = Self {
            applied: None,
            membership: Default::default(),
            used_ids: BTreeSet::new(),
            cluster_id: None,
            restored_from: None,
            restore: None,
            staged: None,
            format: 1,
            open: 1,
            generations: BTreeMap::new(),
            files: HashMap::new(),
            trash: BTreeMap::new(),
            catalog: BTreeMap::new(),
            catalog_sequence: 0,
            flushed: None,
            window: Window::default(),
            readable,
            unused,
        };
        state.add_generation(1, None);
        state
    }

    /// An empty state with the settings of this one.
    pub fn empty(&self) -> Self {
        Self::new(Arc::clone(&self.unused), self.readable)
    }

    fn add_generation(&mut self, number: u64, sealed_at: Option<u64>) -> &mut Generation {
        self.generations.entry(number).or_insert(Generation {
            sealed_at,
            buffer: BufferState::new(Arc::clone(&self.unused)),
            entries: Vec::new(),
        })
    }

    pub fn apply_membership(
        &mut self,
        id: LogIdOf<TypeConfig>,
        membership: MembershipOf<TypeConfig>,
    ) {
        self.used_ids.extend(membership.nodes().map(|(id, _)| *id));
        self.membership = StoredMembershipOf::<TypeConfig>::new(Some(id), membership);
    }

    /// Applies one entry. An error is an entry that this build cannot read. The node must then
    /// stop: without the entry, it is different from the other nodes.
    pub fn apply(
        &mut self,
        index: u64,
        term: u64,
        command: &Command,
    ) -> Result<Response, Unreadable> {
        let Proposal { id, entry } = Proposal::decode(&command.0, self.readable)?;
        if self.window.ids.contains(&id) {
            return Ok(Response::Done);
        }
        let response = self.apply_entry(index, term, entry)?;
        if response == Response::Done {
            self.window.insert(id, WINDOW);
        }
        Ok(response)
    }

    fn apply_entry(
        &mut self,
        index: u64,
        term: u64,
        entry: LogEntry,
    ) -> Result<Response, Unreadable> {
        let refused = |reason: &str| Ok(Response::Refused(reason.to_string()));
        if self.restore.is_some()
            && !matches!(
                entry,
                LogEntry::RestorePart { .. }
                    | LogEntry::Restored { .. }
                    | LogEntry::SetFormat { .. }
                    | LogEntry::SetCluster { .. }
            )
        {
            return refused("the restore of the cluster is not complete");
        }
        match entry {
            LogEntry::Write(rows) => {
                // The catalog entry is always before the rows in the log. The check costs
                // nothing, and it stops a wrong writer on all nodes in the same way.
                if rows.catalog_sequence > self.catalog_sequence {
                    return refused("the catalog of the rows is not in the log");
                }
                let open = self.generations.get_mut(&self.open).expect("it exists");
                open.add(index, rows);
            }
            LogEntry::CatalogPut { path, create, data } => {
                if create && self.catalog.contains_key(&path) {
                    return refused("the path exists");
                }
                self.catalog_sequence = self.catalog_sequence.max(log_sequence(&path));
                self.catalog.insert(path, (data, index));
            }
            LogEntry::Seal { generation } => {
                let open = self.generations.get_mut(&self.open).expect("it exists");
                if generation != self.open || open.entries.is_empty() {
                    return refused("the generation is not open, or it is empty");
                }
                open.sealed_at = Some(index);
                self.open += 1;
                self.add_generation(self.open, None);
            }
            LogEntry::Exported {
                generation,
                export,
                part,
                mut files,
            } => {
                if let Some(reason) = self.not_flushable(generation, &files) {
                    return refused(reason);
                }
                match &mut self.staged {
                    _ if part == 0 => {
                        self.staged = Some(Staged {
                            export,
                            parts: 1,
                            files,
                        });
                    }
                    Some(staged) if staged.export == export && staged.parts == part => {
                        staged.parts += 1;
                        staged.files.append(&mut files);
                    }
                    _ => return refused("a different export of the generation is newer"),
                }
            }
            LogEntry::Flushed {
                generation,
                export,
                parts,
                mut files,
            } => {
                if let Some(reason) = self.not_flushable(generation, &files) {
                    return refused(reason);
                }
                if parts > 0 {
                    let complete = |s: &mut Staged| s.export == export && s.parts == parts;
                    match self.staged.take_if(complete) {
                        Some(staged) => files.splice(0..0, staged.files),
                        None => return refused("the log does not have all parts of the export"),
                    };
                }
                self.staged = None;
                self.flushed = self.generations.remove(&generation);
                for file in files {
                    let key = (file.db_id, file.table_id);
                    self.files.entry(key).or_default().push(file);
                }
            }
            LogEntry::Replace {
                term: leader,
                db_id,
                table_id,
                inputs,
                output,
            } => {
                if leader != term {
                    return refused("the leader changed");
                }
                let key = (db_id, table_id);
                let paths: HashSet<&str> = inputs.iter().map(String::as_str).collect();
                let files = self.files.get_mut(&key);
                let files = files.filter(|files| {
                    let live = files.iter().filter(|f| paths.contains(f.path.as_str()));
                    !paths.is_empty() && live.count() == paths.len()
                });
                let Some(files) = files else {
                    return refused("a file is not live");
                };
                if let Some(output) = &output {
                    let replaced = files.iter().filter(|f| paths.contains(f.path.as_str()));
                    let order = replaced.map(|file| file.file_id).max();
                    if (output.db_id, output.table_id) != key || Some(output.file_id) != order {
                        return refused("the new file has a wrong table or a wrong order");
                    }
                }
                files.retain(|file| !paths.contains(file.path.as_str()));
                files.extend(output);
                if files.is_empty() {
                    self.files.remove(&key);
                }
                self.trash
                    .extend(inputs.into_iter().map(|path| (path, index)));
            }
            LogEntry::Purged { paths } => {
                for path in paths {
                    self.trash.remove(&path);
                }
            }
            LogEntry::SetFormat { format } => {
                if format <= self.format {
                    return refused("the cluster has this format or a newer one");
                }
                if format > self.readable {
                    return Err(Unreadable::Format(format, self.readable));
                }
                self.format = format;
            }
            LogEntry::SetCluster { id, restore } => {
                if self.cluster_id.is_some() {
                    return refused("the cluster has an ID");
                }
                self.cluster_id = Some(id);
                self.restore = restore.map(|source| Restore {
                    source,
                    attempt: 0,
                    parts: 0,
                    files: Vec::new(),
                    catalog: Vec::new(),
                });
            }
            LogEntry::RestorePart {
                attempt,
                part,
                mut files,
                mut catalog,
            } => {
                let Some(restore) = &mut self.restore else {
                    return refused("the cluster does not wait for a restore");
                };
                if part == 0 {
                    (restore.attempt, restore.parts) = (attempt, 0);
                    restore.files.clear();
                    restore.catalog.clear();
                }
                if (restore.attempt, restore.parts) != (attempt, part) {
                    return refused("a different attempt of the restore is newer");
                }
                restore.parts += 1;
                restore.files.append(&mut files);
                restore.catalog.append(&mut catalog);
            }
            LogEntry::Restored { attempt, parts } => {
                let complete = |r: &mut Restore| (r.attempt, r.parts) == (attempt, parts);
                let Some(restore) = self.restore.take_if(complete) else {
                    return refused("the log does not have all parts of the restore");
                };
                self.restored_from = Some(restore.source);
                // Each new row is newer than each row in a file.
                let newest = restore.files.iter().map(|file| file.file_id).max();
                self.open = newest.unwrap_or(0) + 1;
                self.generations.clear();
                self.add_generation(self.open, None);
                for file in restore.files {
                    let key = (file.db_id, file.table_id);
                    self.files.entry(key).or_default().push(file);
                }
                let objects = restore.catalog.into_iter();
                self.catalog = objects.map(|(path, data)| (path, (data, index))).collect();
                self.catalog_sequence = newest_sequence(&self.catalog);
            }
        }
        Ok(Response::Done)
    }

    /// The older cluster, while the restore is not complete.
    pub fn restores(&self) -> Option<u128> {
        self.restore.as_ref().map(|restore| restore.source)
    }

    /// Only the oldest generation. Then the files are always older than the buffer, and a
    /// compaction never merges files around rows that are still in the buffer.
    fn not_flushable(&self, generation: u64, files: &[FileEntry]) -> Option<&'static str> {
        let (oldest, content) = self.generations.first_key_value().expect("it exists");
        if *oldest != generation || content.sealed_at.is_none() {
            return Some("the generation is not the oldest one, or it is open");
        }
        let wrong = files.iter().any(|file| file.file_id != generation);
        wrong.then_some("a file has the wrong deduplication order")
    }

    pub fn image(&self) -> Image {
        let generations = self.generations.iter();
        let catalog = self.catalog.iter();
        Image {
            applied: self.applied,
            membership: self.membership.clone(),
            used_ids: self.used_ids.clone(),
            cluster_id: self.cluster_id,
            restored_from: self.restored_from,
            restore: self.restore.clone(),
            staged: self.staged.clone(),
            format: self.format,
            open: self.open,
            generations: generations
                .map(|(number, g)| (*number, g.sealed_at, g.entries.clone()))
                .collect(),
            files: self.files.values().flatten().cloned().collect(),
            trash: self.trash.clone(),
            catalog: catalog
                .map(|(path, (data, index))| (path.clone(), data.clone(), *index))
                .collect(),
            window: self.window.order.iter().copied().collect(),
        }
    }

    /// Makes the state of a snapshot. `next` gives the write entries in the sequence of
    /// [`Image::entries`].
    pub fn restore(
        &self,
        image: Image,
        mut next: impl FnMut(u64) -> anyhow::Result<Bytes>,
    ) -> anyhow::Result<Self> {
        if image.format > self.readable {
            return Err(Unreadable::Format(image.format, self.readable).into());
        }
        let mut state = self.empty();
        state.generations.clear();
        for (number, sealed_at, entries) in image.generations {
            let generation = state.add_generation(number, sealed_at);
            for index in entries {
                match Proposal::decode(&next(index)?, self.readable)?.entry {
                    LogEntry::Write(rows) => generation.add(index, rows),
                    _ => anyhow::bail!("entry {index} of the snapshot has no rows"),
                }
            }
        }
        for file in image.files {
            let key = (file.db_id, file.table_id);
            state.files.entry(key).or_default().push(file);
        }
        state.trash = image.trash;
        state.catalog = (image.catalog.into_iter())
            .map(|(path, data, index)| (path, (data, index)))
            .collect();
        state.catalog_sequence = newest_sequence(&state.catalog);
        (state.restored_from, state.restore) = (image.restored_from, image.restore);
        state.staged = image.staged;
        for id in image.window {
            state.window.insert(id, WINDOW);
        }
        (state.open, state.applied) = (image.open, image.applied);
        (state.used_ids, state.membership) = (image.used_ids, image.membership);
        (state.cluster_id, state.format) = (image.cluster_id, image.format);
        Ok(state)
    }
}

impl Generation {
    fn add(&mut self, index: u64, mut rows: WriteBatch) {
        // A row must have the same window as an older row with its key, also if the program that
        // wrote the entry has a different window. Otherwise the two rows are in two files with the
        // same order, and the older one can win.
        let window = window_of_files();
        let window = |time: i64| window.chunk_time_for_timestamp(Timestamp::new(time));
        for table in rows.table_chunks.values_mut() {
            let chunks = &mut table.chunk_time_to_chunk;
            if chunks.keys().all(|time| window(*time) == *time) {
                continue;
            }
            for (time, chunk) in std::mem::take(chunks) {
                let rows = &mut chunks.entry(window(time)).or_default().rows;
                rows.extend(chunk.rows);
            }
        }
        self.buffer.buffer_write_ops(&[WalOp::Write(rows)]);
        self.entries.push(index);
    }
}

fn newest_sequence(catalog: &BTreeMap<String, (Bytes, u64)>) -> u64 {
    let sequences = catalog.keys().map(|path| log_sequence(path));
    sequences.max().unwrap_or(0)
}

/// The sequence number in the path of a catalog log file (`<prefix>/logs/<number>.catalog`).
/// 0: the path is a different object.
fn log_sequence(path: &str) -> u64 {
    path.rsplit_once("/logs/")
        .and_then(|(_, name)| name.split('.').next()?.parse().ok())
        .unwrap_or(0)
}
