//! A new cluster gets the files and the catalog of an older one from the bucket.
//!
//! The first entry of the new cluster says that it waits for a restore. From this moment, the
//! state accepts no other data, and no node starts its catalog. The leader puts the data into the
//! log in parts. One last entry makes all of them live. Thus a restore that stopped at any point
//! starts again, and a part of the data is never visible.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use tokio::time::sleep;

use crate::bucket::Bucket;
use crate::core::{Core, Error};
use crate::entry::LogEntry;

/// The encoded size of a file, and of the name of a catalog object, is below this value.
const OVERHEAD: usize = 512;
/// An attempt that failed starts again for this time. Then the node does not start.
const PATIENCE: Duration = Duration::from_secs(60);

/// Gives the cluster its ID, and waits until a restore is complete.
pub async fn identify(core: &Core, bucket: &Bucket) -> anyhow::Result<()> {
    let wanted = core.settings.restore;
    if core.shared.state.read().cluster_id.is_none() {
        let id = uuid::Uuid::new_v4().as_u128();
        let entry = LogEntry::SetCluster {
            id,
            restore: wanted,
        };
        match core.propose(entry).await {
            // A different node was first.
            Ok(_) | Err(Error::Refused(_)) => {}
            Err(error) => return Err(error.into()),
        }
    }
    let mut failed: Option<Instant> = None;
    loop {
        // A node without a leader waits: the cluster can continue the restore later.
        let barrier = core.read_barrier().await;
        let (source, got) = {
            let state = core.shared.state.read();
            (state.restores(), state.restored_from)
        };
        let has = source.or(got);
        if let Some(wanted) = wanted
            && has != Some(wanted)
        {
            anyhow::bail!(
                "this node must restore the cluster {wanted:032x}, and its cluster has other data. \
                 Give all nodes the same settings, and start them with empty disks"
            );
        }
        let Some(source) = source else {
            return Ok(());
        };
        if barrier.is_ok() && core.is_leader() {
            match restore(core, bucket, source).await {
                Ok(()) => continue,
                Err(error) => {
                    tracing::error!("the restore failed: {error:#}");
                    let first = *failed.get_or_insert_with(Instant::now);
                    if first.elapsed() > PATIENCE.min(core.settings.times.patience * 6) {
                        return Err(error.context("the restore failed"));
                    }
                }
            }
        }
        let pause = if failed.is_some() { 1000 } else { 100 };
        sleep(Duration::from_millis(pause)).await;
    }
}

async fn restore(core: &Core, bucket: &Bucket, source: u128) -> anyhow::Result<()> {
    let id = core.shared.state.read().cluster_id;
    let id = id.context("the cluster has no ID")?;
    // First the owner. If the older cluster still runs, it finds this and stops its flushes.
    bucket.take_over(source, id).await?;
    let backup = Arc::new(bucket.load(source).await?);
    let (files, objects) = (backup.files.len(), backup.catalog.len());
    tracing::info!(files, objects, "restore the cluster {source:032x}");
    let limit = core.settings.limits.entry_bytes;
    let attempt = uuid::Uuid::new_v4().as_u128();
    let mut parts = 0;
    let mut send = async |files, catalog| {
        let entry = LogEntry::RestorePart {
            attempt,
            part: parts,
            files,
            catalog,
        };
        parts += 1;
        core.propose(entry).await
    };
    for files in backup.files.chunks((limit / OVERHEAD).max(1)) {
        send(files.to_vec(), Vec::new()).await?;
    }
    let (mut part, mut size) = (Vec::new(), 0);
    for (path, data) in &backup.catalog {
        let bytes = path.len() + data.len() + 64;
        if size + bytes > limit / 2 && !part.is_empty() {
            send(Vec::new(), std::mem::take(&mut part)).await?;
            size = 0;
        }
        size += bytes;
        part.push((path.clone(), data.clone()));
    }
    send(Vec::new(), part).await?;
    core.propose(LogEntry::Restored { attempt, parts }).await?;
    Ok(())
}
