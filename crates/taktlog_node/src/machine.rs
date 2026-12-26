//! The connection between Raft and [`State`].

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures::{Stream, StreamExt};
use openraft::storage::{EntryResponder, RaftStateMachine, Snapshot};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{EntryPayload, OptionalSend, RaftSnapshotBuilder};
use parking_lot::{Mutex, RwLock, RwLockWriteGuard};
use tokio::sync::watch;
use tokio::task::{block_in_place, spawn_blocking};

use crate::caches::Feed;
use crate::entry::{Response, TypeConfig};
use crate::log_store::LogReader;
use crate::snapshot::{self, SnapshotFile};
use crate::state::{Image, State};

/// The state and the log index that it has.
pub struct Shared {
    pub state: RwLock<State>,
    applied: watch::Sender<u64>,
    /// The size of the buffer at the last measurement, and the encoded bytes after it. The exact
    /// size costs time, thus not each write calculates it.
    measured: AtomicU64,
    added: AtomicU64,
    /// The size of the open generation at the last measurement.
    open_bytes: AtomicU64,
    /// For each database: its size at the last measurement, and the encoded bytes after it.
    databases: Mutex<HashMap<u32, (u64, u64)>>,
    /// The time of the first row of the open generation. `None`: the row came before the start of
    /// this node, or with a snapshot, and its age is not known.
    first_row: Mutex<Option<Instant>>,
    /// The entries up to this one were on the disk at the start.
    pub replayed: AtomicU64,
    /// The encoded bytes of the entries after the last snapshot.
    pub since_snapshot: AtomicU64,
    pub feed: Feed,
}

impl Shared {
    pub fn new(state: State) -> Self {
        let applied = state.applied.map_or(0, |id| id.index);
        let shared = Self {
            state: RwLock::new(state),
            applied: watch::Sender::new(applied),
            measured: AtomicU64::new(0),
            added: AtomicU64::new(0),
            open_bytes: AtomicU64::new(0),
            databases: Mutex::default(),
            first_row: Mutex::new(None),
            replayed: AtomicU64::new(0),
            since_snapshot: AtomicU64::new(0),
            feed: Feed::default(),
        };
        shared.measure();
        shared
    }

    /// Waits until this node applied the entry `index`.
    pub async fn wait_applied(&self, index: u64) {
        let mut applied = self.applied.subscribe();
        let _ = applied.wait_for(|applied| *applied >= index).await;
    }

    pub fn applied(&self) -> u64 {
        *self.applied.borrow()
    }

    /// Shows each new number of the last applied entry.
    pub fn watch_applied(&self) -> watch::Receiver<u64> {
        self.applied.subscribe()
    }

    /// Calculates the size of the buffer.
    pub fn measure(&self) {
        let state = self.state.read();
        self.added.store(0, Ordering::Relaxed);
        let (mut total, mut open) = (0, 0);
        let mut databases = HashMap::new();
        for (number, generation) in &state.generations {
            let mut size = 0;
            for (db, tables) in &generation.buffer.db_to_table {
                let tables = tables.values().map(|table| table.computed_size() as u64);
                let bytes = tables.sum::<u64>();
                databases.entry(db.get()).or_insert((0, 0)).0 += bytes;
                size += bytes;
            }
            total += size;
            if *number == state.open {
                open = size;
            }
        }
        self.measured.store(total, Ordering::Relaxed);
        self.open_bytes.store(open, Ordering::Relaxed);
        *self.databases.lock() = databases;
    }

    /// An estimate of the memory of the rows of one database.
    pub fn database_bytes(&self, db: u32) -> u64 {
        let databases = self.databases.lock();
        databases.get(&db).map_or(0, |(size, added)| size + added)
    }

    /// The leader accepted rows of a database.
    pub fn add_to_database(&self, db: u32, bytes: u64) {
        self.databases.lock().entry(db).or_insert((0, 0)).1 += bytes;
    }

    /// The size of the open generation at the last measurement.
    pub fn open_bytes(&self) -> u64 {
        self.open_bytes.load(Ordering::Relaxed)
    }

    /// The age of the oldest row in the open generation. If a node does not know it, the row is
    /// old: a cluster that starts again and again must also flush.
    pub fn open_age(&self) -> Duration {
        let first = *self.first_row.lock();
        first.map_or(Duration::MAX, |first| first.elapsed())
    }

    /// An estimate of the memory of the buffer.
    pub fn buffer_bytes(&self) -> u64 {
        self.measured.load(Ordering::Relaxed) + self.added.load(Ordering::Relaxed)
    }

    /// A query can hold the lock while it copies rows. The runtime must then give the other
    /// tasks of this thread to a different thread.
    fn write(&self) -> RwLockWriteGuard<'_, State> {
        (self.state.try_write()).unwrap_or_else(|| block_in_place(|| self.state.write()))
    }
}

#[derive(Clone)]
pub struct Machine {
    pub shared: Arc<Shared>,
    dir: PathBuf,
    log: Arc<LogReader>,
    /// The position of the snapshot file. An older snapshot must not replace a newer one: the
    /// log no longer has the entries between them.
    published: Arc<Mutex<Option<LogIdOf<TypeConfig>>>>,
}

impl Machine {
    /// Loads the snapshot in `dir`. Raft then applies the entries of its log after it.
    pub fn open(dir: PathBuf, empty: State, log: LogReader) -> io::Result<Self> {
        SnapshotFile::clean(&dir)?;
        let state = match SnapshotFile::current(&dir)? {
            Some(file) => file.restore(&empty)?,
            None => empty,
        };
        Ok(Self {
            published: Arc::new(Mutex::new(state.applied)),
            shared: Arc::new(Shared::new(state)),
            dir,
            log: Arc::new(log),
        })
    }

    fn current(&self) -> io::Result<Option<SnapshotOf<TypeConfig, SnapshotFile>>> {
        let Some(snapshot) = SnapshotFile::current(&self.dir)? else {
            return Ok(None);
        };
        let meta = snapshot.meta()?;
        Ok(Some(Snapshot { meta, snapshot }))
    }
}

pub struct Builder {
    machine: Machine,
    image: Option<Image>,
    /// The bytes that are in this snapshot, and not in the one before.
    bytes: u64,
}

impl RaftSnapshotBuilder<TypeConfig> for Builder {
    type SnapshotData = SnapshotFile;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<TypeConfig, SnapshotFile>> {
        let (machine, bytes) = (self.machine.clone(), self.bytes);
        let image = (self.image.take()).ok_or_else(|| io::Error::other("a second snapshot"))?;
        let build = move || {
            let before = SnapshotFile::current(&machine.dir)?;
            let built = snapshot::build(&machine.dir, &image, before.as_ref(), &machine.log);
            let mut published = machine.published.lock();
            if *published > image.applied {
                // The leader sent a newer snapshot during the build.
                let current = machine.current()?;
                return current.ok_or_else(|| io::Error::other("the snapshot is gone"));
            }
            let (meta, mut new) = built?;
            new.publish(&machine.dir)?;
            *published = image.applied;
            // An open file has one position. The sender needs its own.
            let snapshot = SnapshotFile::current(&machine.dir)?
                .ok_or_else(|| io::Error::other("the snapshot is gone"))?;
            let since = &machine.shared.since_snapshot;
            let _ = since.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |since| {
                Some(since.saturating_sub(bytes))
            });
            Ok(Snapshot { meta, snapshot })
        };
        spawn_blocking(build).await.map_err(io::Error::other)?
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotData = SnapshotFile;
    type SnapshotBuilder = Builder;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>)> {
        let state = self.shared.state.read();
        Ok((state.applied, state.membership.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<TypeConfig>>> + Unpin + OptionalSend,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let id = entry.log_id;
            let (response, flushed) = {
                let mut state = self.shared.write();
                let response = match &entry.payload {
                    EntryPayload::Blank => Response::Done,
                    EntryPayload::Normal(command) => {
                        let bytes = command.0.len() as u64;
                        self.shared.added.fetch_add(bytes, Ordering::Relaxed);
                        (self.shared.since_snapshot).fetch_add(bytes, Ordering::Relaxed);
                        {
                            let term = id.committed_leader_id().term;
                            state.apply(id.index, term, command)
                        }
                        .map_err(io::Error::other)?
                    }
                    EntryPayload::Membership(membership) => {
                        state.apply_membership(id, membership.clone());
                        Response::Done
                    }
                };
                state.applied = Some(id);
                let open = &state.generations[&state.open];
                if open.entries.len() == 1 && open.entries[0] == id.index {
                    let old = id.index <= self.shared.replayed.load(Ordering::Relaxed);
                    *self.shared.first_row.lock() = (!old).then(Instant::now);
                }
                (response, state.flushed.take())
            };
            if let Some(flushed) = flushed {
                spawn_blocking(move || drop(flushed));
            }
            if let EntryPayload::Normal(command) = &entry.payload
                && response == Response::Done
            {
                self.shared.feed.applied(&command.0);
            }
            self.shared.applied.send_replace(id.index);
            // The confirmation comes after the change: a query that starts now finds the rows.
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Builder {
        let state = self.shared.state.read();
        Builder {
            machine: self.clone(),
            image: Some(state.image()),
            bytes: self.shared.since_snapshot.load(Ordering::Relaxed),
        }
    }

    async fn install_snapshot(
        &mut self,
        _meta: &SnapshotMetaOf<TypeConfig>,
        mut snapshot: SnapshotFile,
    ) -> io::Result<()> {
        let machine = self.clone();
        let install = move || {
            let empty = machine.shared.state.read().empty();
            let new = snapshot.restore(&empty)?;
            let mut published = machine.published.lock();
            snapshot.publish(&machine.dir)?;
            *published = new.applied;
            let applied = new.applied.map_or(0, |id| id.index);
            let old = std::mem::replace(&mut *machine.shared.state.write(), new);
            machine.shared.since_snapshot.store(0, Ordering::Relaxed);
            *machine.shared.first_row.lock() = None;
            machine.shared.measure();
            machine.shared.feed.lose();
            machine.shared.applied.send_replace(applied);
            drop(old);
            Ok(())
        };
        spawn_blocking(install).await.map_err(io::Error::other)?
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> io::Result<Option<SnapshotOf<TypeConfig, SnapshotFile>>> {
        let machine = self.clone();
        (spawn_blocking(move || machine.current()).await).map_err(io::Error::other)?
    }
}
