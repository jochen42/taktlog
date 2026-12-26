//! The Raft log on disk: an adapter between `openraft` and `raft-engine`.
//!
//! One thread writes all changes, in the sequence of the calls. A second thread makes the syncs.
//! While it syncs, the first thread continues to write. The next sync then confirms all changes
//! that collected. Thus many entries share one sync, and a slow disk does not stop the Raft core.
//!
//! The engine has four properties that this adapter must handle:
//!
//! - **It has no removal of the end of the log.** An entry goes away only when a different entry
//!   with the same index replaces it. Thus the adapter keeps a mark ([`END`]) with the last valid
//!   entry. The next append removes the mark, in the same atomic batch.
//! - **It drops all records after a damaged one in the newest file.** It cannot know if the
//!   damage is a write that a crash interrupted, or a defect of the disk in confirmed entries.
//!   Thus each batch has a number, and the file [`SYNCED`] has the number of the last batch with
//!   a completed sync. If the engine recovers less than that, the store does not open.
//! - **It holds the lock for writes during a sync.** Thus the adapter does not use the sync of the
//!   engine. It syncs the active file itself ([`Tracked`]). The engine syncs a file before it
//!   starts the next one, thus all older files are on disk.
//! - **It panics when the sync of a full file fails.** The adapter makes an error from the panic,
//!   and accepts no change after it: after a failed sync, the state of the file is not known.

use std::any::Any;
use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::os::unix::fs::FileExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{LogIdOf, VoteOf};
use openraft::{LogState, OptionalSend};
use parking_lot::Mutex;
use raft_engine::env::{DefaultFileSystem, FileSystem, Handle, Permission};
use raft_engine::internals::FilePipeLog;
use raft_engine::{Command, Config, Engine, LogBatch, MessageExt, ReadableSize, ValueCodec};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{mpsc, oneshot};

use crate::entry::TypeConfig;

type Entry = openraft::type_config::alias::EntryOf<TypeConfig>;
type LogId = LogIdOf<TypeConfig>;
type Vote = VoteOf<TypeConfig>;

/// The engine can hold many Raft groups. taktlog has one.
const GROUP: u64 = 1;
const VOTE: &[u8] = b"vote";
const COMMITTED: &[u8] = b"committed";
const PURGED: &[u8] = b"purged";
/// The last valid entry: `Some(None)` is a log without a valid entry, `None` is no mark.
const END: &[u8] = b"end";
/// The number of the batch.
const BATCH: &[u8] = b"batch";
/// The file with the number of the last batch that had a completed sync. The store writes it
/// after each sync, and does not sync it. Thus its value can be too low, but never too high.
const SYNCED: &str = "synced";
/// The entries of one read for a different node or for a snapshot. One larger entry is possible.
const MESSAGE_BYTES: usize = 4 << 20;

#[derive(Debug, Clone, Copy)]
pub struct Sizes {
    /// The size at which the engine starts a new file. An entry can be larger.
    pub file: u64,
    /// The engine deletes files only while the log is larger.
    pub keep: u64,
}

impl Default for Sizes {
    fn default() -> Self {
        Self {
            file: 8 << 20,
            keep: 16 << 20,
        }
    }
}

/// An entry as the engine sees it: its index, and bytes.
#[derive(Clone, PartialEq)]
struct Raw(u64, Vec<u8>);

struct RawEntry;

impl MessageExt<RawEntry> for RawEntry {
    type Entry = Raw;

    fn index(entry: &Raw) -> u64 {
        entry.0
    }
}

impl ValueCodec<Raw> for RawEntry {
    fn encode_to(entry: &Raw, to: &mut Vec<u8>) -> raft_engine::Result<()> {
        to.extend_from_slice(&entry.0.to_le_bytes());
        to.extend_from_slice(&entry.1);
        Ok(())
    }

    fn decode(bytes: &[u8]) -> raft_engine::Result<Raw> {
        match bytes.split_first_chunk() {
            Some((index, data)) => Ok(Raw(u64::from_le_bytes(*index), data.to_vec())),
            None => Err(raft_engine::Error::Corruption("a short entry".into())),
        }
    }
}

fn encode(value: &impl Serialize) -> io::Result<Vec<u8>> {
    bitcode::serialize(value).map_err(io::Error::other)
}

fn invalid(error: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

fn engine_error(error: raft_engine::Error) -> io::Error {
    io::Error::other(format!("the Raft log: {error}"))
}

/// A file that the engine and the thread for the syncs use.
pub struct TrackedFile<H>(Arc<H>);

impl<H: Handle> Handle for TrackedFile<H> {
    fn truncate(&self, offset: usize) -> io::Result<()> {
        self.0.truncate(offset)
    }

    fn file_size(&self) -> io::Result<usize> {
        self.0.file_size()
    }

    fn sync(&self) -> io::Result<()> {
        self.0.sync()
    }
}

/// The file system of the engine. It knows the active file: the newest file of the log.
pub struct Tracked<F: FileSystem> {
    files: F,
    active: Mutex<Option<(PathBuf, Arc<F::Handle>)>>,
}

impl<F: FileSystem> Tracked<F> {
    fn track(&self, path: &Path, file: F::Handle) -> TrackedFile<F::Handle> {
        let file = Arc::new(file);
        let mut active = self.active.lock();
        // The engine has a second queue of files, for old entries. It syncs them itself.
        // The names of the files sort by age.
        if path
            .extension()
            .is_some_and(|extension| extension == "raftlog")
            && active.as_ref().is_none_or(|(newest, _)| path >= newest)
        {
            *active = Some((path.to_path_buf(), Arc::clone(&file)));
        }
        TrackedFile(file)
    }

    fn sync_active(&self) -> io::Result<()> {
        let file = self
            .active
            .lock()
            .as_ref()
            .map(|(_, file)| Arc::clone(file));
        file.ok_or_else(|| io::Error::other("the Raft log has no file"))?
            .sync()
    }
}

impl<F: FileSystem> FileSystem for Tracked<F> {
    type Handle = TrackedFile<F::Handle>;
    type Reader = F::Reader;
    type Writer = F::Writer;

    fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<Self::Handle> {
        let file = self.files.create(&path)?;
        Ok(self.track(path.as_ref(), file))
    }

    fn open<P: AsRef<Path>>(&self, path: P, permission: Permission) -> io::Result<Self::Handle> {
        let file = self.files.open(&path, permission)?;
        Ok(self.track(path.as_ref(), file))
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.files.delete(path)
    }

    fn rename<P: AsRef<Path>>(&self, from: P, to: P) -> io::Result<()> {
        self.files.rename(from, to)
    }

    fn new_reader(&self, handle: Arc<Self::Handle>) -> io::Result<F::Reader> {
        self.files.new_reader(Arc::clone(&handle.0))
    }

    fn new_writer(&self, handle: Arc<Self::Handle>) -> io::Result<F::Writer> {
        self.files.new_writer(Arc::clone(&handle.0))
    }
}

type LogEngine<F> = Engine<Tracked<F>, FilePipeLog<Tracked<F>>>;

/// The values that a read needs. They change when the engine has the change.
#[derive(Default)]
struct View {
    vote: Option<Vote>,
    committed: Option<LogId>,
    purged: Option<LogId>,
    last: Option<LogId>,
    /// The engine has entries after `last` that are not valid.
    mark: bool,
}

struct Shared<F: FileSystem> {
    engine: LogEngine<F>,
    files: Arc<Tracked<F>>,
    view: Mutex<View>,
    /// A write or a sync failed. The log must not continue.
    failed: AtomicBool,
    /// Must stay the last field. The fields drop in this order, thus the engine and its lock of
    /// the directory are gone before this one.
    open: Arc<()>,
}

enum Change {
    Append(Vec<Entry>),
    Vote(Vote),
    Committed(Option<LogId>),
    Truncate(Option<LogId>),
    Purge(LogId),
}

/// The function that gets the result of a sync.
type OnSynced = Box<dyn FnOnce(io::Result<()>) + Send>;

struct Job {
    change: Change,
    /// Gets the result when a read finds the change.
    written: oneshot::Sender<io::Result<()>>,
    synced: Option<OnSynced>,
}

pub struct LogStore<F: FileSystem + 'static = DefaultFileSystem> {
    shared: Arc<Shared<F>>,
    jobs: mpsc::UnboundedSender<Job>,
}

pub struct LogReader<F: FileSystem + 'static = DefaultFileSystem>(Arc<Shared<F>>);

impl LogStore {
    pub fn open(dir: &Path, sizes: Sizes) -> io::Result<Self> {
        Self::open_with(dir, sizes, DefaultFileSystem)
    }
}

impl<F: FileSystem + 'static> LogStore<F> {
    pub fn open_with(dir: &Path, sizes: Sizes, files: F) -> io::Result<Self> {
        let config = Config {
            dir: dir.to_string_lossy().into_owned(),
            target_file_size: ReadableSize(sizes.file),
            purge_threshold: ReadableSize(sizes.keep),
            // An old file has valid records. Without them, a check of a damaged file is simple.
            enable_log_recycle: false,
            // `recovery_mode` stays `TolerateTailCorruption`: an interrupted write is normal.
            ..Default::default()
        };
        let files = Arc::new(Tracked {
            files,
            active: Mutex::new(None),
        });
        let engine = Engine::open_with_file_system(config, Arc::clone(&files));
        let engine = engine.map_err(engine_error)?;
        // After a crash of the process, the file can have entries that are not on disk yet. Raft
        // sees each entry that it reads as an entry on disk.
        files.sync_active()?;
        let shared = Shared {
            view: Mutex::new(load(&engine)?),
            engine,
            files,
            failed: AtomicBool::new(false),
            open: Arc::new(()),
        };
        let batch = get(&shared.engine, BATCH)?.unwrap_or(0);

        let synced = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(SYNCED))?;
        let mut number = [0; 8];
        if synced.metadata()?.len() > 0 {
            synced.read_exact_at(&mut number, 0)?;
        }
        let expected = u64::from_le_bytes(number);
        if batch < expected {
            return Err(invalid(format!(
                "the Raft log is damaged: it ends at batch {batch}, and batch {expected} was on \
                 disk. This node can miss confirmed entries. Remove its data, and add it to the \
                 cluster as a new node"
            )));
        }

        let shared = Arc::new(shared);
        let (jobs, receiver) = mpsc::unbounded_channel();
        let (written, to_sync) = mpsc::unbounded_channel();
        let writer = Writer {
            shared: Arc::clone(&shared),
            batch,
            written,
        };
        let syncer = Syncer {
            shared: Arc::clone(&shared),
            synced,
        };
        std::thread::Builder::new()
            .name("raft-log-write".into())
            .spawn(move || writer.run(receiver))?;
        std::thread::Builder::new()
            .name("raft-log-sync".into())
            .spawn(move || syncer.run(to_sync))?;
        Ok(Self { shared, jobs })
    }

    /// The size of the files on disk.
    pub fn disk_bytes(&self) -> usize {
        self.shared.engine.get_used_size()
    }

    /// Writes a change. Returns when a read finds it.
    async fn change(&self, change: Change, synced: Option<OnSynced>) -> io::Result<()> {
        let (written, result) = oneshot::channel();
        let job = Job {
            change,
            written,
            synced,
        };
        let stopped = || io::Error::other("the thread of the Raft log stopped");
        self.jobs.send(job).map_err(|_| stopped())?;
        result.await.map_err(|_| stopped())?
    }

    /// Writes a change. Returns after the sync.
    async fn change_synced(&self, change: Change) -> io::Result<()> {
        let (sender, result) = oneshot::channel();
        let on_synced: OnSynced = Box::new(move |result| {
            let _ = sender.send(result);
        });
        self.change(change, Some(on_synced)).await?;
        result.await.map_err(io::Error::other)?
    }
}

fn get<T: DeserializeOwned, F: FileSystem>(
    engine: &LogEngine<F>,
    key: &[u8],
) -> io::Result<Option<T>> {
    (engine.get(GROUP, key))
        .map(|bytes| bitcode::deserialize(&bytes).map_err(invalid))
        .transpose()
}

/// With `max_bytes`, the result can have fewer entries, but not zero.
fn entries<F: FileSystem>(
    engine: &LogEngine<F>,
    from: u64,
    to: u64,
    max_bytes: Option<usize>,
) -> io::Result<Vec<Entry>> {
    let mut raw = Vec::new();
    engine
        .fetch_entries_to_with::<RawEntry, RawEntry>(GROUP, from, to, max_bytes, &mut raw)
        .map_err(engine_error)?;
    let complete = raw.len() as u64 == to - from || (max_bytes.is_some() && !raw.is_empty());
    let sequence = raw.iter().zip(from..).all(|(raw, index)| raw.0 == index);
    if !complete || !sequence {
        return Err(invalid(format!("the Raft log has a gap in {from}..{to}")));
    }
    raw.iter()
        .map(|Raw(_, data)| bitcode::deserialize(data).map_err(invalid))
        .collect()
}

fn load<F: FileSystem>(engine: &LogEngine<F>) -> io::Result<View> {
    let purged: Option<LogId> = get(engine, PURGED)?.flatten();
    let end: Option<Option<LogId>> = get(engine, END)?.flatten();
    let last = match (end, engine.last_index(GROUP)) {
        (Some(end), _) => end,
        (None, Some(last)) => entries(engine, last, last + 1, None)?
            .pop()
            .map(|e| e.log_id()),
        (None, None) => None,
    };
    Ok(View {
        vote: get(engine, VOTE)?,
        committed: get(engine, COMMITTED)?.flatten(),
        purged,
        last: last.max(purged),
        mark: end.is_some(),
    })
}

/// A change that is in the file, but possibly not on disk.
struct Written {
    batch: u64,
    /// The engine can now delete old files.
    purge: bool,
    synced: Option<OnSynced>,
}

struct Writer<F: FileSystem + 'static> {
    shared: Arc<Shared<F>>,
    /// The number of the last batch.
    batch: u64,
    written: mpsc::UnboundedSender<Written>,
}

impl<F: FileSystem + 'static> Writer<F> {
    fn run(mut self, mut jobs: mpsc::UnboundedReceiver<Job>) {
        while let Some(job) = jobs.blocking_recv() {
            let purge = matches!(job.change, Change::Purge(_));
            let result = if self.shared.failed.load(Ordering::SeqCst) {
                Err(io::Error::other("the Raft log stopped after an error"))
            } else {
                guard(|| self.write(job.change))
            };
            let failed = result.is_err();
            if let Err(error) = &result {
                self.shared.fail(error);
            }
            let _ = job.written.send(result);
            if failed {
                // The receiver closes: each later change gets an error, and the node stops.
                return;
            }
            let _ = self.written.send(Written {
                batch: self.batch,
                purge,
                synced: job.synced,
            });
        }
    }

    fn write(&mut self, change: Change) -> io::Result<()> {
        let mut view = self.shared.view.lock();
        let mut batch = LogBatch::default();
        let mut put = |key: &[u8], value: io::Result<Vec<u8>>| {
            let put = batch.put(GROUP, key.to_vec(), value?);
            put.map_err(engine_error)
        };
        match change {
            Change::Vote(vote) => {
                put(VOTE, encode(&vote))?;
                view.vote = Some(vote);
            }
            Change::Committed(committed) => {
                put(COMMITTED, encode(&committed))?;
                view.committed = committed;
            }
            Change::Truncate(last) => {
                if last < view.last {
                    put(END, encode(&Some(last)))?;
                    (view.last, view.mark) = (last.max(view.purged), true);
                }
            }
            Change::Purge(id) => {
                put(PURGED, encode(&Some(id)))?;
                batch.add_command(
                    GROUP,
                    Command::Compact {
                        index: id.index + 1,
                    },
                );
                view.purged = view.purged.max(Some(id));
                view.last = view.last.max(view.purged);
            }
            Change::Append(entries) => {
                let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
                    return Ok(());
                };
                let (first, last) = (first.index(), last.log_id());
                // The engine panics in these two cases.
                if view.last.is_some_and(|last| first != last.index + 1) {
                    return Err(invalid(format!("entry {first} does not follow the log")));
                }
                if view.mark {
                    put(END, encode(&None::<Option<LogId>>))?;
                }
                let engine = &self.shared.engine;
                if engine.last_index(GROUP).is_some_and(|end| end + 1 < first) {
                    batch.add_command(GROUP, Command::Compact { index: first });
                }
                let raw = (entries.iter())
                    .map(|entry| Ok(Raw(entry.index(), encode(entry)?)))
                    .collect::<io::Result<Vec<_>>>()?;
                batch
                    .add_entries_with::<RawEntry, RawEntry>(GROUP, &raw)
                    .map_err(engine_error)?;
                (view.last, view.mark) = (Some(last), false);
            }
        }
        self.batch += 1;
        let number = encode(&self.batch)?;
        (batch.put(GROUP, BATCH.to_vec(), number)).map_err(engine_error)?;
        // The lock stays until the engine has the change. If the write fails, the view is
        // wrong, and the node stops.
        self.shared
            .engine
            .write(&mut batch, false)
            .map_err(engine_error)?;
        Ok(())
    }
}

struct Syncer<F: FileSystem + 'static> {
    shared: Arc<Shared<F>>,
    synced: std::fs::File,
}

impl<F: FileSystem + 'static> Syncer<F> {
    fn run(self, mut written: mpsc::UnboundedReceiver<Written>) {
        while let Some(first) = written.blocking_recv() {
            let mut group = vec![first];
            while let Ok(next) = written.try_recv() {
                group.push(next);
            }
            let batch = group.last().map_or(0, |written| written.batch);
            if let Err(error) = self.sync(batch) {
                self.shared.fail(&error);
            }
            // After a failure, a later sync that has no error proves nothing.
            let failed = self.shared.failed.load(Ordering::SeqCst);
            for on_synced in group.iter_mut().filter_map(|written| written.synced.take()) {
                on_synced(match failed {
                    false => Ok(()),
                    true => Err(io::Error::other("the sync of the Raft log failed")),
                });
            }
            // Only after the sync: the engine deletes files, and the purge position must be on
            // disk before that. Otherwise a loss of power makes a hole at the start of the log.
            if failed {
                continue;
            }
            if group.iter().any(|written| written.purge) {
                let engine = &self.shared.engine;
                let result = guard(|| engine.purge_expired_files().map_err(engine_error));
                if let Err(error) = result {
                    self.shared.fail(&error);
                }
            }
        }
    }

    fn sync(&self, batch: u64) -> io::Result<()> {
        self.shared.files.sync_active()?;
        self.synced.write_all_at(&batch.to_le_bytes(), 0)
    }
}

/// Makes an error from a panic of the engine.
fn guard<T>(function: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    catch_unwind(AssertUnwindSafe(function)).unwrap_or_else(|panic: Box<dyn Any + Send>| {
        let text = (panic.downcast_ref::<String>().map(String::as_str))
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("a panic without a text");
        Err(io::Error::other(format!("the Raft log: {text}")))
    })
}

impl<F: FileSystem + 'static> Shared<F> {
    fn fail(&self, error: &io::Error) {
        tracing::error!(%error, "the Raft log cannot continue");
        self.failed.store(true, Ordering::SeqCst);
    }

    fn read(
        &self,
        range: impl RangeBounds<u64>,
        max_bytes: Option<usize>,
    ) -> io::Result<Vec<Entry>> {
        // The lock stops a change of the log during the read.
        let view = self.view.lock();
        let first = view.purged.map_or(0, |id| id.index + 1);
        let first = first.max(self.engine.first_index(GROUP).unwrap_or(0));
        let end = view.last.map_or(0, |id| id.index + 1);
        let from = match range.start_bound() {
            Bound::Included(from) => first.max(*from),
            Bound::Excluded(from) => first.max(from + 1),
            Bound::Unbounded => first,
        };
        let to = match range.end_bound() {
            Bound::Included(to) => end.min(to + 1),
            Bound::Excluded(to) => end.min(*to),
            Bound::Unbounded => end,
        };
        if from >= to {
            return Ok(Vec::new());
        }
        entries(&self.engine, from, to, max_bytes)
    }
}

impl<F: FileSystem + 'static> RaftLogReader<TypeConfig> for LogReader<F> {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: R,
    ) -> io::Result<Vec<Entry>> {
        let shared = Arc::clone(&self.0);
        let range = (range.start_bound().cloned(), range.end_bound().cloned());
        (tokio::task::spawn_blocking(move || shared.read(range, None)).await)
            .map_err(io::Error::other)?
    }

    async fn read_vote(&mut self) -> io::Result<Option<Vote>> {
        Ok(self.0.view.lock().vote)
    }

    /// Limits the memory of one message to a different node.
    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        let shared = Arc::clone(&self.0);
        let read = move || shared.read(start..end, Some(MESSAGE_BYTES));
        (tokio::task::spawn_blocking(read).await).map_err(io::Error::other)?
    }
}

impl<F: FileSystem + 'static> LogReader<F> {
    /// Reads some entries from `start`, at least one.
    pub fn read_some(&self, start: u64, end: u64) -> io::Result<Vec<Entry>> {
        self.0.read(start..end, Some(MESSAGE_BYTES))
    }
}

impl<F: FileSystem + 'static> LogStore<F> {
    pub fn reader(&self) -> LogReader<F> {
        LogReader(Arc::clone(&self.shared))
    }

    /// The index of the last entry. `None`: the store never had an entry or a vote.
    pub fn last_index(&self) -> Option<u64> {
        let view = self.shared.view.lock();
        let used = view.vote.is_some() || view.last.is_some();
        used.then(|| view.last.map_or(0, |id| id.index))
    }
}

impl<F: FileSystem + 'static> RaftLogStorage<TypeConfig> for LogStore<F> {
    type LogReader = LogReader<F>;

    async fn get_log_state(&mut self) -> io::Result<LogState<TypeConfig>> {
        let view = self.shared.view.lock();
        Ok(LogState {
            last_purged_log_id: view.purged,
            last_log_id: view.last,
        })
    }

    async fn get_log_reader(&mut self) -> LogReader<F> {
        LogReader(Arc::clone(&self.shared))
    }

    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        self.change_synced(Change::Vote(*vote)).await
    }

    /// Does not wait for the sync, which follows immediately. If a loss of power removes the
    /// value, the node applies the entries again when the leader tells it the committed position.
    /// A query is safe before that: it waits for the index that the leader gives.
    async fn save_committed(&mut self, committed: Option<LogId>) -> io::Result<()> {
        self.change(Change::Committed(committed), None).await
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogId>> {
        Ok(self.shared.view.lock().committed)
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let change = Change::Append(entries.into_iter().collect());
        let synced: OnSynced = Box::new(move |result| callback.io_completed(result));
        self.change(change, Some(synced)).await
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> io::Result<()> {
        self.change_synced(Change::Truncate(last)).await
    }

    /// Does not wait for the sync. The files go away only after it.
    async fn purge(&mut self, id: LogId) -> io::Result<()> {
        self.change(Change::Purge(id), None).await
    }
}

/// Tells when all parts of the store are closed. Only then can a new store open the directory.
pub struct Closed(Box<dyn Fn() -> bool + Send + Sync>);

impl<F: FileSystem + 'static> LogStore<F> {
    pub fn closed(&self) -> Closed {
        // Not `shared` itself: its count is 0 already when its drop starts.
        let open = Arc::downgrade(&self.shared.open);
        Closed(Box::new(move || open.strong_count() == 0))
    }
}

impl Closed {
    pub async fn wait(&self) {
        while !(self.0)() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}
