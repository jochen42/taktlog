//! The flush loop: it seals generations, and moves the oldest one to the bucket.
//!
//! Each node has this loop, and only the loop of the leader works. A step that stopped at any
//! point starts again from the state: on the same leader, or on the next one. Two leaders at the
//! same time are harmless. Each export writes new objects, and only one `Flushed` has an effect.

use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::Context;
use influxdb3_catalog::catalog::Catalog;
use parking_lot::Mutex;
use tokio::task::spawn_blocking;
use tokio::time::{sleep, timeout};

use crate::bucket::{Backup, Bucket, CheckError};
use crate::core::Core;
use crate::entry::{FileEntry, LogEntry};
use crate::flush::{self, Exporter, Task};
use crate::net::{self, Frame, Request};
use crate::node::fresh;
use crate::plan::Job;
use crate::queries::{Queries, Role};

const TICK: Duration = Duration::from_millis(100);
/// The time after the first error. It doubles with each error, up to the longest one.
const RETRY: Duration = Duration::from_millis(500);
const LONGEST_RETRY: Duration = Duration::from_secs(30);
/// The leader seals only by size while this number of generations waits.
const WAITING: usize = 4;
/// The other node sends a message each second while it exports.
const SILENCE: Duration = Duration::from_secs(5);
/// The encoded size of a file in an entry is always below this value.
const FILE_ENTRY: usize = 512;

pub struct Flusher {
    core: Arc<Core>,
    pub catalog: Arc<Catalog>,
    queries: Arc<Queries>,
    exporter: Exporter,
    pub bucket: Bucket,
    /// Why the last attempt of this node failed.
    error: Mutex<Option<String>>,
}

impl std::fmt::Debug for Flusher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Flusher")
    }
}

impl Flusher {
    pub fn new(core: Arc<Core>, queries: Arc<Queries>, exporter: Exporter) -> Arc<Self> {
        Arc::new(Self {
            core,
            catalog: Arc::clone(&exporter.catalog),
            queries,
            bucket: Bucket(Arc::clone(&exporter.store)),
            exporter,
            error: Mutex::new(None),
        })
    }

    /// Why the last attempt of a flush failed. `None`: it succeeded, or this node made none.
    pub fn error(&self) -> Option<String> {
        self.error.lock().clone()
    }

    /// Exports a generation on this node, on the threads of the queries.
    pub async fn export_here(&self, generation: u64) -> anyhow::Result<Vec<FileEntry>> {
        fresh(&self.core, &self.catalog).await?;
        let exporter = self.exporter.clone();
        let work = async move { exporter.export(generation).await };
        Task::spawn_on(self.queries.handle(), work).await
    }

    /// Exports a generation on the follower with the fewest queries. This node does it only when
    /// no follower can. A node for queries does not get this work.
    async fn export(&self, generation: u64) -> anyhow::Result<Vec<FileEntry>> {
        for (id, address) in self.queries.ready(Role::Voter) {
            match self.ask(id, &address, &Request::Export(generation)).await {
                Ok(files) => return Ok(files),
                Err(error) => {
                    tracing::warn!(id, generation, "a follower cannot export: {error:#}");
                }
            }
        }
        self.export_here(generation).await
    }

    /// Merges files on this node, on the threads of the queries.
    pub async fn merge_here(&self, job: Job) -> anyhow::Result<Vec<FileEntry>> {
        // Each input is in the log after the catalog that it needs.
        fresh(&self.core, &self.catalog).await?;
        let exporter = self.exporter.clone();
        let work = async move { exporter.merge(job).await };
        Ok(vec![Task::spawn_on(self.queries.handle(), work).await?])
    }

    /// Merges files on a follower. The jobs go to all followers in turn.
    pub async fn merge(&self, number: usize, job: &Job) -> anyhow::Result<Vec<FileEntry>> {
        let ready = self.queries.ready(Role::Voter);
        let (first, last) = ready.split_at(number % ready.len().max(1));
        for (id, address) in last.iter().chain(first) {
            match self.ask(*id, address, &Request::Merge(job.clone())).await {
                Ok(files) => return Ok(files),
                Err(error) => tracing::warn!(id, "a follower cannot merge: {error:#}"),
            }
        }
        self.merge_here(job.clone()).await
    }

    /// Gives work to a different node, and waits for the files.
    async fn ask(
        &self,
        id: u64,
        address: &str,
        request: &Request,
    ) -> anyhow::Result<Vec<FileEntry>> {
        let mut conn = timeout(SILENCE, self.core.net.open(id, address, request)).await??;
        loop {
            let frame = timeout(SILENCE, net::receive::<Frame>(&mut conn.stream)).await;
            match frame.context("no message in time")?? {
                Frame::Alive => {}
                Frame::Exported(result) => {
                    self.core.net.give_back(conn);
                    return result.map_err(anyhow::Error::msg);
                }
                frame => anyhow::bail!("a wrong message: {frame:?}"),
            }
        }
    }

    /// Checks an export against the buffer of this node, and makes the files live.
    pub async fn commit(&self, generation: u64, files: Vec<FileEntry>) -> anyhow::Result<()> {
        fresh(&self.core, &self.catalog).await?;
        let (shared, catalog) = (Arc::clone(&self.core.shared), Arc::clone(&self.catalog));
        let verify = move || {
            flush::verify(&shared, &catalog, generation, &files)?;
            // Before the entry. Thus each flush that has an effect also has a backup.
            let backup = Backup::of(&shared, &files)?;
            anyhow::Ok((backup, files))
        };
        let (backup, mut files) = spawn_blocking(verify).await??;
        self.bucket.write_backup(&backup).await?;
        let part = (self.core.settings.limits.entry_bytes / FILE_ENTRY).max(1);
        let (export, mut parts) = (uuid::Uuid::new_v4().as_u128(), 0);
        while files.len() > part {
            let rest = files.split_off(part);
            let entry = LogEntry::Exported {
                generation,
                export,
                part: parts,
                files: std::mem::replace(&mut files, rest),
            };
            self.core.propose(entry).await.context("cannot commit")?;
            parts += 1;
        }
        let entry = LogEntry::Flushed {
            generation,
            export,
            parts,
            files,
        };
        self.core.propose(entry).await.context("cannot commit")?;
        if let Err(error) = self.bucket.remove_old_backups(backup.cluster).await {
            tracing::warn!(%error, "cannot remove the old backups");
        }
        Ok(())
    }

    /// Makes sure that the bucket belongs to the state of the cluster.
    pub async fn check(&self) -> anyhow::Result<()> {
        fresh(&self.core, &self.catalog).await?;
        let first = self.bucket.check(&self.core.shared).await;
        if let Err(CheckError::Wrong(_)) = first {
            // A new leader can have written the names after this node read its state. With a
            // second barrier, this node has each entry that was before those names.
            fresh(&self.core, &self.catalog).await?;
        } else {
            first?;
            *self.core.wrong_bucket.lock() = None;
            return Ok(());
        }
        let result = self.bucket.check(&self.core.shared).await;
        // A bucket that does not answer is not a wrong one. Its last result stays.
        match &result {
            Ok(()) => *self.core.wrong_bucket.lock() = None,
            Err(CheckError::Wrong(reason)) => {
                *self.core.wrong_bucket.lock() = Some(reason.clone());
            }
            Err(CheckError::Bucket(_)) => {}
        }
        Ok(result?)
    }

    /// The oldest generation, if it is sealed.
    fn oldest_sealed(&self) -> Option<u64> {
        let state = self.core.shared.state.read();
        let (number, generation) = state.generations.first_key_value()?;
        generation.sealed_at.map(|_| *number)
    }

    /// Is it time to seal the open generation?
    fn must_seal(&self) -> Option<u64> {
        let (shared, limits) = (&self.core.shared, &self.core.settings.limits);
        let (open, waiting) = {
            let state = shared.state.read();
            if state.generations[&state.open].entries.is_empty() {
                return None;
            }
            (state.open, state.generations.len() - 1)
        };
        let old = shared.open_age() >= self.core.settings.times.flush_age;
        // A part of the buffer must become free before the buffer is full.
        let full = waiting == 0 && shared.buffer_bytes() >= limits.buffer_bytes / 2;
        let large = shared.open_bytes() >= limits.flush_bytes;
        (large || full || (old && waiting < WAITING)).then_some(open)
    }

    async fn seal_step(&self) -> anyhow::Result<()> {
        if let Some(generation) = self.must_seal() {
            self.core.propose(LogEntry::Seal { generation }).await?;
        }
        Ok(())
    }

    /// Flushes the oldest generation, if it is sealed. `checked`: this leader did the first check.
    async fn flush_step(&self, checked: &mut bool) -> anyhow::Result<()> {
        let oldest = self.oldest_sealed();
        if *checked && oldest.is_none() {
            return Ok(());
        }
        // Also before each flush: a bucket can become empty at any time.
        self.check().await?;
        if !*checked {
            self.first_backup().await?;
            *checked = true;
        }
        if let Some(generation) = oldest {
            let files = self.export(generation).await?;
            self.commit(generation, files).await?;
        }
        Ok(())
    }

    /// After a restore, the bucket has no backup of the new cluster.
    async fn first_backup(&self) -> anyhow::Result<()> {
        let backup = Backup::of(&self.core.shared, &[])?;
        if !backup.files.is_empty() && !self.bucket.has_backup(backup.cluster).await? {
            self.bucket.write_backup(&backup).await?;
        }
        Ok(())
    }
}

async fn seal_loop(flusher: Weak<Flusher>) {
    loop {
        sleep(TICK).await;
        let Some(flusher) = flusher.upgrade() else {
            return;
        };
        if flusher.core.is_leader()
            && let Err(error) = flusher.seal_step().await
        {
            tracing::warn!("cannot seal a generation: {error:#}");
        }
    }
}

async fn flush_loop(flusher: Weak<Flusher>) {
    let (mut checked, mut retry) = (false, RETRY);
    loop {
        sleep(TICK).await;
        let Some(flusher) = flusher.upgrade() else {
            return;
        };
        if !flusher.core.is_leader() {
            (checked, retry) = (false, RETRY);
            *flusher.error.lock() = None;
            *flusher.core.wrong_bucket.lock() = None;
            continue;
        }
        let result = flusher.flush_step(&mut checked).await;
        let error = result.err().map(|error| format!("{error:#}"));
        *flusher.error.lock() = error.clone();
        match error {
            None => retry = RETRY,
            Some(error) => {
                tracing::error!("cannot flush: {error}");
                drop(flusher);
                sleep(retry).await;
                retry = (retry * 2).min(LONGEST_RETRY);
            }
        }
    }
}

/// Seals and flushes while this node is the leader. A flush can need minutes, and the seals must
/// continue: thus there are two loops.
pub async fn run(flusher: Weak<Flusher>) {
    tokio::join!(seal_loop(flusher.clone()), flush_loop(flusher));
}
