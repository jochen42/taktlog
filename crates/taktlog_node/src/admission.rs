//! The start of a node: does the cluster know this disk?
//!
//! A node confirms entries and gives votes, and Raft depends on both. A node with an empty disk
//! forgot them. If it takes part with its old ID, a confirmed row can be lost. Thus an empty disk
//! does not take part before the cluster admits it:
//!
//! - **The first start.** The first member with the lowest ID asks all others. Only if all disks
//!   are empty, it admits them and makes the cluster.
//! - **A new node.** The leader admits it when the operator adds it with a new ID.
//!
//! An old copy of a disk is not empty. The leader knows which entries the node had, thus the node
//! asks the leader before it starts.

use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Context;
use futures::future::join_all;
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

use crate::net::{Disk, Net, Reply, Request};
use crate::settings::Settings;

pub struct Admission {
    /// This file exists when the cluster admitted the disk.
    marker: PathBuf,
    used: AtomicBool,
    admitted: Notify,
}

impl Admission {
    pub fn new(settings: &Settings, used: bool) -> Self {
        Self {
            marker: settings.dir.join("admitted"),
            used: AtomicBool::new(used),
            admitted: Notify::new(),
        }
    }

    pub fn disk(&self) -> Disk {
        if self.used.load(Ordering::SeqCst) {
            Disk::Used
        } else if self.marker.exists() {
            Disk::Admitted
        } else {
            Disk::Empty
        }
    }

    /// The node has a vote or an entry now.
    pub fn used(&self) {
        self.used.store(true, Ordering::SeqCst);
    }

    /// The cluster accepts the disk. The answer comes after the sync.
    pub fn admit(&self) -> io::Result<()> {
        if self.disk() == Disk::Used {
            return Err(io::Error::other("the disk is not empty"));
        }
        File::create(&self.marker)?.sync_all()?;
        File::open(self.marker.parent().expect("a file in a directory"))?.sync_all()?;
        self.admitted.notify_one();
        Ok(())
    }

    /// Waits until this disk can take part. `true`: this node must make the cluster.
    pub async fn wait(&self, settings: &Settings, net: &Net) -> anyhow::Result<bool> {
        let first = settings.first_members.contains_key(&settings.id);
        let makes = first && settings.first_members.keys().next() == Some(&settings.id);
        loop {
            match self.disk() {
                Disk::Used => return Ok(false),
                Disk::Admitted if !makes => return Ok(false),
                _ => {}
            }
            if first {
                let others = ask(settings, net, &Request::Probe).await;
                let disks: Vec<_> = (others.iter())
                    .filter_map(|(id, reply)| match reply {
                        Some(Reply::Probe(disk, _)) => Some((*id, *disk)),
                        _ => None,
                    })
                    .collect();
                // The node that makes the cluster admits all disks before it makes an entry.
                if let Some((id, _)) = disks.iter().find(|(_, disk)| *disk == Disk::Used)
                    && self.disk() != Disk::Used
                    && (makes || self.disk() == Disk::Empty)
                {
                    anyhow::bail!(
                        "this disk is empty, and node {id} has data of the cluster. Remove node \
                         {} from the cluster, and add this one with a new ID",
                        settings.id
                    );
                }
                if makes && disks.len() == others.len() {
                    self.admit()?;
                    let admitted = ask(settings, net, &Request::Admit).await;
                    if (admitted.iter()).all(|(_, reply)| matches!(reply, Some(Reply::Done))) {
                        return Ok(true);
                    }
                }
            } else {
                tracing::info!(id = settings.id, "wait until the operator adds this node");
            }
            let _ = timeout(Duration::from_millis(200), self.admitted.notified()).await;
            if !first {
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

/// Sends a request to all other first members. `None`: no answer.
async fn ask(settings: &Settings, net: &Net, request: &Request) -> Vec<(u64, Option<Reply>)> {
    let others = (settings.first_members.iter()).filter(|(id, _)| **id != settings.id);
    join_all(others.map(|(id, address)| async move {
        let call = net.call(*id, address, request);
        let reply = timeout(Duration::from_secs(2), call).await;
        (*id, reply.ok().and_then(Result::ok))
    }))
    .await
}

/// Asks all members if they saw an entry on this disk that it does not have now.
pub async fn check_age(
    net: &Net,
    id: u64,
    members: Vec<(u64, String)>,
    last: u64,
) -> anyhow::Result<()> {
    let others = members.into_iter().filter(|(member, _)| *member != id);
    let known = join_all(others.map(|(member, address)| async move {
        let call = net.call(member, &address, &Request::Known);
        match timeout(Duration::from_secs(2), call).await {
            Ok(Ok(Reply::Known(known))) => known,
            _ => None,
        }
    }))
    .await;
    let known = known.into_iter().flatten().max().unwrap_or(0);
    if known > last {
        return Err(anyhow::anyhow!(
            "the disk ends at entry {last}, and it had entry {known}"
        ))
        .context(format!(
            "this is an old copy of the disk. Remove node {id} from the cluster, and add an \
             empty one with a new ID"
        ));
    }
    Ok(())
}
