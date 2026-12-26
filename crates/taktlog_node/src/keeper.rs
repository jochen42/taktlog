//! The care for the files: compaction, retention, and deletion.
//!
//! Each node has these loops, and only the leader works. The leader selects the work, and a
//! follower merges the files. `Replace` changes the file list in one step, and only if all inputs
//! are live. Thus an old leader that still works is harmless.
//!
//! A file that is no longer live is in the trash of the state. The leader deletes it from the
//! bucket when two conditions are true:
//!
//! - It saw the file in the trash for the grace time, with its monotonic clock. No query runs so
//!   long. A new leader starts the time again.
//! - No backup in the bucket names the file. Thus a restore from each backup has its files.
//!
//! The compaction and the deletion are separate tasks. One never waits for the other.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use anyhow::Context;
use futures::{StreamExt, TryStreamExt};
use influxdb3_id::{DbId, TableId};
use iox_time::TimeProvider;
use object_store::Error;
use object_store::path::Path;
use parking_lot::Mutex;
use tokio::sync::{RwLock, Semaphore};
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};

use crate::bucket::{self, Backup};
use crate::core::Core;
use crate::entry::{FileEntry, LogEntry};
use crate::flush;
use crate::flusher::Flusher;
use crate::plan::{self, Job};
use crate::state::TableKey;

/// The paths in one entry.
const PATHS: usize = 1000;
/// The jobs of one cycle. The next cycle has a new plan, thus new small files do not wait for
/// a large backlog.
const JOBS: usize = 500;
/// The leader deletes this number of objects at the same time.
const DELETES: usize = 64;
/// The files of one step of the deletion.
const STEP: usize = 10_000;
/// A job that needs more time failed.
const LONGEST_JOB: Duration = Duration::from_secs(30 * 60);
/// The time after a failed job. It doubles with each error.
const RETRY: Duration = Duration::from_secs(10);
const LONGEST_RETRY: Duration = Duration::from_secs(3600);
/// After an error, the search for unknown files waits only this part of its interval.
const ORPHAN_RETRY: u32 = 36;
/// The largest difference between the clock of the node and the one of the bucket.
const CLOCKS: i64 = 10 * 60;

/// The window of a job: table, level, start.
type Place = (TableKey, u8, i64);

/// What one cycle did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Cycle {
    /// The files that expired, or whose table was deleted.
    pub removed: usize,
    pub merged: usize,
    pub failed: usize,
}

pub struct Keeper {
    core: Arc<Core>,
    flusher: Arc<Flusher>,
    clock: Arc<dyn TimeProvider>,
    /// For each closed window: the highest order of its files, and the time of its last change.
    windows: Mutex<HashMap<Place, (u64, Instant)>>,
    /// The windows with a failed job: the next attempt, and the time to wait after it.
    failures: Mutex<HashMap<Place, (Instant, Duration)>>,
    /// When this leader saw a file in the trash for the first time.
    trash: Mutex<HashMap<String, Instant>>,
    backup_at: Mutex<Option<Instant>>,
    /// A merge reads it while its output becomes live. The deletion of unknown files writes it.
    outputs: RwLock<()>,
    error: Mutex<Option<String>>,
    delete_error: Mutex<Option<String>>,
    /// Separate: the deletion of the trash succeeds much more often.
    orphan_error: Mutex<Option<String>>,
    merges: AtomicU64,
    deleted: AtomicU64,
}

impl std::fmt::Debug for Keeper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Keeper")
    }
}

impl Keeper {
    pub fn new(core: Arc<Core>, flusher: Arc<Flusher>, clock: Arc<dyn TimeProvider>) -> Arc<Self> {
        Arc::new(Self {
            core,
            flusher,
            clock,
            windows: Mutex::default(),
            failures: Mutex::default(),
            trash: Mutex::default(),
            backup_at: Mutex::default(),
            outputs: RwLock::default(),
            error: Mutex::default(),
            delete_error: Mutex::default(),
            orphan_error: Mutex::default(),
            merges: AtomicU64::new(0),
            deleted: AtomicU64::new(0),
        })
    }

    /// Why the last cycle of this leader had a failed job.
    pub fn error(&self) -> Option<String> {
        self.error.lock().clone()
    }

    /// Why the last deletion of this leader failed: of the trash, or of the unknown files.
    pub fn delete_error(&self) -> Option<String> {
        let trash = self.delete_error.lock().clone();
        trash.or_else(|| self.orphan_error.lock().clone())
    }

    /// The merges that this node committed.
    pub fn merges(&self) -> u64 {
        self.merges.load(Ordering::Relaxed)
    }

    /// The objects that this node deleted.
    pub fn deleted(&self) -> u64 {
        self.deleted.load(Ordering::Relaxed)
    }

    /// A new leader measures all times again.
    fn forget(&self) {
        self.windows.lock().clear();
        self.failures.lock().clear();
        self.trash.lock().clear();
        *self.backup_at.lock() = None;
        *self.error.lock() = None;
        *self.delete_error.lock() = None;
        *self.orphan_error.lock() = None;
    }

    /// Removes the expired files from the list, and merges files.
    pub async fn cycle(&self) -> anyhow::Result<Cycle> {
        if self.core.shared.state.read().files.is_empty() {
            return Ok(Cycle::default());
        }
        // Most cycles have no work. They need no request to the bucket.
        let (expired, jobs) = tokio::task::block_in_place(|| self.plan());
        if expired.is_empty() && jobs.is_empty() {
            if self.failures.lock().is_empty() {
                *self.error.lock() = None;
            }
            return Ok(Cycle::default());
        }
        // The bucket belongs to this cluster, and this node has all confirmed entries. Only a
        // plan with the newest catalog can remove files.
        self.flusher.check().await?;
        let term = self.core.leader_term();
        let term = term.context("this node is not the leader")?;
        let (expired, jobs) = tokio::task::block_in_place(|| self.plan());
        let mut cycle = Cycle::default();
        if !expired.is_empty() {
            self.check_clock().await?;
        }
        for ((db_id, table_id), paths) in expired {
            for inputs in paths.chunks(PATHS) {
                let entry = LogEntry::Replace {
                    term,
                    db_id,
                    table_id,
                    inputs: inputs.to_vec(),
                    output: None,
                };
                self.core.propose(entry).await?;
                cycle.removed += inputs.len();
            }
        }
        if cycle.removed > 0 {
            tracing::info!(files = cycle.removed, "removed expired files from the list");
        }
        let results = self.run(term, jobs).await;
        let mut first_error = None;
        for (place, result) in results {
            let mut failures = self.failures.lock();
            match result {
                Ok(()) => {
                    cycle.merged += 1;
                    failures.remove(&place);
                }
                Err(error) => {
                    cycle.failed += 1;
                    let wait = failures.get(&place).map_or(RETRY, |(_, wait)| *wait);
                    let next = (wait * 2).min(LONGEST_RETRY);
                    failures.insert(place, (Instant::now() + wait, next));
                    tracing::warn!(?place, "cannot merge files: {error:#}");
                    first_error.get_or_insert(format!("{error:#}"));
                }
            }
        }
        // A window that waits after an error is still a problem.
        if first_error.is_some() || self.failures.lock().is_empty() {
            *self.error.lock() = first_error;
        }
        Ok(cycle)
    }

    /// The files that are no longer necessary, and the jobs.
    fn plan(&self) -> (Vec<(TableKey, Vec<String>)>, Vec<Job>) {
        let now = self.clock.now();
        let limits = self.core.settings.compaction;
        let shared = &self.core.shared;
        let tables: Vec<TableKey> = shared.state.read().files.keys().copied().collect();
        let (mut expired, mut jobs) = (Vec::new(), Vec::new());
        let mut known = self.windows.lock();
        let mut seen = HashMap::new();
        for key in tables {
            // One table after the other: a write must not wait for a copy of all files.
            let files = shared.state.read().files.get(&key).cloned();
            let files = files.unwrap_or_default();
            let db = self.flusher.catalog.db_schema_by_id(&DbId::new(key.0));
            let table =
                (db.as_ref()).and_then(|db| db.table_definition_by_id(&TableId::new(key.1)));
            // Never remove a file because this node does not know its table.
            let (Some(db), Some(table)) = (db, table) else {
                tracing::warn!(?key, "the catalog does not have the table of a file");
                continue;
            };
            if db.deleted || table.deleted {
                let time = match table.deleted {
                    true => table.hard_delete_time,
                    false => db.hard_delete_time,
                };
                if time.is_some_and(|time| time <= now) {
                    let paths = files.into_iter().map(|file| file.path);
                    expired.push((key, paths.collect()));
                }
                continue;
            }
            let oldest = db.get_retention_period_cutoff_ts_nanos(now, &table.table_id);
            let oldest = oldest.map_or(i64::MIN, |oldest| oldest.timestamp_nanos());
            let old = (files.iter()).filter(|file| file.max_time < oldest);
            let old: Vec<_> = old.map(|file| file.path.clone()).collect();
            if !old.is_empty() {
                expired.push((key, old));
            }
            let quiet = |level: u8, start: i64, newest: u64| {
                let place = (key, level, start);
                let state = (known.get(&place).copied())
                    .filter(|(before, _)| *before == newest)
                    .unwrap_or((newest, Instant::now()));
                seen.insert(place, state);
                state.1.elapsed() >= limits.quiet
            };
            let usable = |file: &FileEntry| file.max_time >= oldest;
            let now = now.timestamp_nanos();
            jobs.extend(plan::plan(&files, &limits, now, usable, quiet));
        }
        *known = seen;
        let mut failures = self.failures.lock();
        // A window that has no more work is no longer a failure.
        let places: HashSet<_> = jobs.iter().map(place).collect();
        failures.retain(|place, _| places.contains(place));
        jobs.retain(|job| (failures.get(&place(job))).is_none_or(|(at, _)| *at <= Instant::now()));
        jobs.sort_by_key(|job| job.level);
        jobs.truncate(JOBS);
        (expired, jobs)
    }

    /// Runs the jobs at the same time. The sum of their inputs has a limit: each node keeps the
    /// output of its jobs in memory.
    async fn run(&self, term: u64, jobs: Vec<Job>) -> Vec<(Place, anyhow::Result<()>)> {
        let limits = &self.core.settings.compaction;
        let mib = |bytes: u64| (bytes >> 20) as u32 + 1;
        let budget = 2 * mib(limits.max_bytes);
        let memory = Semaphore::new(budget as usize);
        let work = jobs.into_iter().enumerate().map(|(number, job)| {
            let memory = &memory;
            async move {
                let place = place(&job);
                let part = mib(job.bytes()).min(budget);
                let _part = memory.acquire_many(part).await.expect("it stays open");
                if self.core.leader_term() != Some(term) {
                    return None;
                }
                let result = timeout(LONGEST_JOB, self.merge(term, number, job)).await;
                Some((place, result.context("no result in time").flatten()))
            }
        });
        (futures::stream::iter(work))
            .buffer_unordered(limits.jobs.max(1))
            .filter_map(|result| async { result })
            .collect()
            .await
    }

    async fn merge(&self, term: u64, number: usize, job: Job) -> anyhow::Result<()> {
        let mut outputs = self.flusher.merge(number, &job).await?;
        let output = outputs.pop().filter(|_| outputs.is_empty());
        let output = output.context("a merge gives one file")?;
        flush::verify_merge(&job, &output)?;
        // The search for unknown files must not delete the output between this check and the entry.
        let _known = self.outputs.read().await;
        let path = Path::from(output.path.as_str());
        (self.flusher.bucket.0.head(&path).await).context("the output is not in the bucket")?;
        let entry = LogEntry::Replace {
            term,
            db_id: job.db_id,
            table_id: job.table_id,
            inputs: job.inputs.into_iter().map(|file| file.path).collect(),
            output: Some(output),
        };
        self.core.propose(entry).await.context("cannot commit")?;
        self.merges.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// A wrong clock would remove files that are not expired. The bucket has a second clock.
    async fn check_clock(&self) -> anyhow::Result<()> {
        let store = &self.flusher.bucket.0;
        let path = Path::from("clock");
        store.put(&path, "A test of the clock.\n".into()).await?;
        let there = store.head(&path).await?.last_modified.timestamp();
        let here = self.clock.now().timestamp();
        anyhow::ensure!(
            (here - there).abs() <= CLOCKS,
            "the clock of this node differs by {} seconds from the clock of the bucket. Expired \
             files stay",
            here - there
        );
        Ok(())
    }

    /// Deletes files of the trash from the bucket. Returns their number.
    pub async fn purge(&self) -> anyhow::Result<usize> {
        let (trash, cluster) = {
            let state = self.core.shared.state.read();
            (state.trash.clone(), state.cluster_id)
        };
        {
            let mut seen = self.trash.lock();
            seen.retain(|path, _| trash.contains_key(path));
            for path in trash.keys() {
                if !seen.contains_key(path) {
                    seen.insert(path.clone(), Instant::now());
                }
            }
        }
        let (Some(newest), Some(cluster)) = (trash.values().max().copied(), cluster) else {
            return Ok(0);
        };
        self.flusher.check().await?;
        let grace = self.core.settings.times.grace;
        let bucket = &self.flusher.bucket;
        let mut oldest_backup = bucket.oldest_backup(cluster).await?;
        // The new backups replace the ones that name a file of the trash.
        let wait = self
            .backup_at
            .lock()
            .is_some_and(|at| at.elapsed() < grace / 10);
        if !wait && oldest_backup.is_none_or(|oldest| oldest < newest) {
            let shared = Arc::clone(&self.core.shared);
            let backup = spawn_blocking(move || Backup::of(&shared, &[])).await??;
            bucket.write_backup(&backup).await?;
            *self.backup_at.lock() = Some(Instant::now());
            bucket.remove_old_backups(cluster).await?;
            oldest_backup = bucket.oldest_backup(cluster).await?;
        }
        let due: Vec<String> = {
            let seen = self.trash.lock();
            let ready = |path: &String, index: u64| {
                oldest_backup.is_some_and(|oldest| oldest >= index)
                    && seen.get(path).is_some_and(|at| at.elapsed() >= grace)
            };
            let due = trash.iter().filter(|(path, index)| ready(path, **index));
            due.map(|(path, _)| path.clone()).take(STEP).collect()
        };
        for paths in due.chunks(PATHS) {
            let (deleted, error) = self.delete(paths.to_vec()).await;
            let count = deleted.len();
            if count > 0 {
                let entry = LogEntry::Purged { paths: deleted };
                self.core.propose(entry).await?;
            }
            if let Some(error) = error {
                return Err(error).context("cannot delete a file");
            }
        }
        Ok(due.len())
    }

    /// Deletes objects. Returns the ones that no longer exist, and the first error.
    async fn delete(&self, paths: Vec<String>) -> (Vec<String>, Option<Error>) {
        let store = &self.flusher.bucket.0;
        let results: Vec<_> = futures::stream::iter(paths)
            .map(|path| async move {
                match store.delete(&Path::from(path.as_str())).await {
                    Ok(()) | Err(Error::NotFound { .. }) => Ok(path),
                    Err(error) => Err(error),
                }
            })
            .buffer_unordered(DELETES)
            .collect()
            .await;
        let (mut deleted, mut first) = (Vec::new(), None);
        for result in results {
            match result {
                Ok(path) => deleted.push(path),
                Err(error) => drop(first.get_or_insert(error)),
            }
        }
        (self.deleted).fetch_add(deleted.len() as u64, Ordering::Relaxed);
        (deleted, first)
    }

    /// Deletes the files that the state does not know, for example from an export that stopped.
    /// Returns their number.
    pub async fn remove_orphans(&self) -> anyhow::Result<usize> {
        self.flusher.check().await?;
        self.check_clock().await?;
        // Only the files of this cluster. A backup of an older cluster, which somebody restored
        // into this bucket, can name files that this cluster does not know.
        let (cluster, buffer) = {
            let state = self.core.shared.state.read();
            anyhow::ensure!(state.restores().is_none(), "the restore is not complete");
            let cluster = state.cluster_id.context("the cluster has no ID")?;
            let oldest = state.generations.keys().next().copied();
            (cluster, oldest.context("no generation")?)
        };
        let age = self.core.settings.times.orphan_age;
        let newest = self.clock.now().timestamp() - age.as_secs() as i64;
        let mut found = Vec::new();
        let prefix = Path::from(bucket::data(cluster));
        let mut objects = self.flusher.bucket.0.list(Some(&prefix));
        while let Some(object) = objects.try_next().await? {
            let path = object.location.to_string();
            let old = object.last_modified.timestamp() <= newest;
            // The files of a generation in the buffer can become live at any time.
            let flushed = bucket::origin(&path).is_some_and(|(_, number)| number < buffer);
            if old && flushed {
                found.push(path);
            }
        }
        drop(objects);
        let (mut count, mut failed) = (0, None);
        for paths in found.chunks(PATHS) {
            let _known = self.outputs.write().await;
            // The state after the list, with all confirmed entries.
            self.flusher.check().await?;
            let unknown: Vec<String> = {
                let state = self.core.shared.state.read();
                let mut paths: HashSet<&String> = paths.iter().collect();
                for file in state.files.values().flatten() {
                    paths.remove(&file.path);
                }
                let paths = paths.into_iter();
                paths
                    .filter(|path| !state.trash.contains_key(*path))
                    .cloned()
                    .collect()
            };
            if unknown.is_empty() {
                continue;
            }
            tracing::warn!(
                files = unknown.len(),
                first = unknown[0],
                "delete unknown files"
            );
            let (deleted, error) = self.delete(unknown).await;
            count += deleted.len();
            // One file that stays does not stop the deletion of the others.
            failed = failed.or(error);
        }
        match failed {
            Some(error) => Err(error).context("cannot delete an unknown file"),
            None => Ok(count),
        }
    }
}

fn place(job: &Job) -> Place {
    ((job.db_id, job.table_id), job.level, job.window_start)
}

/// Repeats a step while this node is the leader. The step returns the time until the next one.
async fn repeat<F>(
    keeper: Weak<Keeper>,
    pause: Duration,
    error: impl Fn(&Keeper) -> &Mutex<Option<String>>,
    what: &str,
    mut step: impl FnMut(Arc<Keeper>, bool) -> F,
) where
    F: Future<Output = anyhow::Result<Duration>>,
{
    let mut led = false;
    loop {
        let Some(this) = keeper.upgrade() else {
            return;
        };
        let leads = this.core.is_leader();
        let mut next = pause;
        if leads {
            match step(Arc::clone(&this), !led).await {
                Ok(time) => next = time,
                Err(new) => {
                    tracing::error!("cannot {what}: {new:#}");
                    *error(&this).lock() = Some(format!("{new:#}"));
                }
            }
        } else if led {
            this.forget();
        }
        led = leads;
        drop(this);
        sleep(next).await;
    }
}

/// Cares for the files while this node is the leader.
pub async fn run(keeper: Weak<Keeper>) {
    let Some(this) = keeper.upgrade() else {
        return;
    };
    let (interval, times) = (
        this.core.settings.compaction.interval,
        this.core.settings.times,
    );
    drop(this);
    let compaction = repeat(
        keeper.clone(),
        interval,
        |keeper| &keeper.error,
        "compact",
        |keeper, _| async move {
            let cycle = keeper.cycle().await?;
            // After work, there can be more of it.
            Ok(match cycle.merged {
                0 => interval,
                _ => interval.min(Duration::from_millis(100)),
            })
        },
    );
    let pause = (times.grace / 50).clamp(Duration::from_millis(100), Duration::from_secs(30));
    let deletion = repeat(
        keeper.clone(),
        pause,
        |keeper| &keeper.delete_error,
        "delete files",
        |keeper, _| async move {
            let deleted = keeper.purge().await?;
            *keeper.delete_error.lock() = None;
            Ok(if deleted == STEP {
                Duration::ZERO
            } else {
                pause
            })
        },
    );
    // Not at once: a new leader has more important work.
    let next = Arc::new(Mutex::new(Instant::now()));
    let orphans = repeat(
        keeper,
        pause,
        |keeper| &keeper.orphan_error,
        "delete unknown files",
        move |keeper, first| {
            let next = Arc::clone(&next);
            async move {
                if first {
                    *next.lock() = Instant::now() + times.orphan_interval;
                }
                if Instant::now() < *next.lock() {
                    return Ok(pause);
                }
                // After an error, the next attempt is earlier.
                *next.lock() = Instant::now() + times.orphan_interval / ORPHAN_RETRY;
                keeper.remove_orphans().await?;
                *keeper.orphan_error.lock() = None;
                *next.lock() = Instant::now() + times.orphan_interval;
                Ok(pause)
            }
        },
    );
    tokio::join!(compaction, deletion, orphans);
}
