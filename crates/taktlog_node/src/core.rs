//! The operations on the log that a node offers to its other parts.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use openraft::async_runtime::WatchReceiver;
use openraft::errors::RaftError;
use openraft::{BasicNode, ChangeMembers, Raft, ReadPolicy};
use parking_lot::Mutex;
use tokio::time::{Instant, sleep, timeout, timeout_at};

use crate::entry::{Command, LogEntry, Proposal, Response, TypeConfig};
use crate::machine::{Machine, Shared};
use crate::net::{self, Disk, Net, Reply, Request};
use crate::settings::Settings;

pub type TaktlogRaft = Raft<TypeConfig, Machine>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The entry is not in the log.
    #[error("no leader answers")]
    NoLeader,
    /// The entry can be in the log or not.
    #[error("the result is not known: {0}")]
    Unknown(String),
    /// The entry had no effect.
    #[error("refused: {0}")]
    Refused(String),
    /// The entry is not in the log. A later attempt can succeed (status 503).
    #[error("the cluster has too much work: {0}")]
    Busy(String),
    /// The entry is not in the log (status 413).
    #[error("the request has {0} bytes, and the limit is {1}")]
    TooLarge(usize, usize),
    #[error("not valid: {0}")]
    Invalid(String),
}

impl Error {
    /// Finds the error of the log in the causes of `error`, for example of an error of the catalog.
    pub fn find<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a Self> {
        std::iter::successors(Some(error), |error| error.source())
            .find_map(|error| error.downcast_ref())
    }
}

pub struct Core {
    pub id: u64,
    pub raft: TaktlogRaft,
    pub net: Net,
    pub shared: Arc<Shared>,
    pub settings: Settings,
    /// The encoded bytes of the entries that this leader proposed and did not apply yet.
    pending: Pending,
    /// Why this leader refuses rows: the bucket does not belong to the state of the cluster.
    pub wrong_bucket: Mutex<Option<String>>,
    /// One change of the members at a time.
    members: tokio::sync::Mutex<()>,
}

/// The bytes of the entries that are not applied, for all databases and for each one.
#[derive(Default)]
struct Pending(Mutex<(u64, HashMap<u32, u64>)>);

/// Counts the bytes of an entry until it is applied.
struct Counted<'a> {
    pending: &'a Pending,
    db: Option<u32>,
    bytes: u64,
}

impl Pending {
    /// Returns the bytes before this entry: of all databases, and of the one of the entry.
    fn add(&self, db: Option<u32>, bytes: u64) -> (Counted<'_>, u64, u64) {
        let mut pending = self.0.lock();
        let total = pending.0;
        pending.0 += bytes;
        let own = db.map_or(0, |db| {
            let own = pending.1.entry(db).or_default();
            std::mem::replace(own, *own + bytes)
        });
        let pending = self;
        (Counted { pending, db, bytes }, total, own)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        let mut pending = self.pending.0.lock();
        pending.0 -= self.bytes;
        if let Some(db) = self.db
            && let Some(own) = pending.1.get_mut(&db)
        {
            *own -= self.bytes;
            if *own == 0 {
                pending.1.remove(&db);
            }
        }
    }
}

impl Core {
    pub fn new(raft: TaktlogRaft, net: Net, shared: Arc<Shared>, settings: Settings) -> Self {
        Self {
            id: settings.id,
            raft,
            net,
            shared,
            settings,
            pending: Pending::default(),
            wrong_bucket: Mutex::new(None),
            members: tokio::sync::Mutex::new(()),
        }
    }

    pub fn is_leader(&self) -> bool {
        self.raft.metrics().borrow_watched().current_leader == Some(self.id)
    }

    /// The term in which this node is the leader.
    pub fn leader_term(&self) -> Option<u64> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        (metrics.current_leader == Some(self.id)).then_some(metrics.current_term)
    }

    /// The last entry that this node saw on the disk of a follower, if it is the leader.
    pub fn known(&self, follower: u64) -> Option<u64> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let matched = metrics.replication.as_ref()?.get(&follower)?;
        matched.as_ref().map(|id| id.index)
    }

    /// Asks the leader that this node knows. Does not wait longer when the leader changes: a
    /// process that is stopped keeps its connections open and gives no answer.
    async fn ask_leader(&self, request: &Request) -> Result<Reply, net::Error> {
        let mut metrics = self.raft.metrics();
        let (leader, address) = {
            let metrics = metrics.borrow_watched();
            let leader = metrics.current_leader;
            let node = leader.and_then(|id| metrics.membership_config.get_node(&id).cloned());
            (leader, node.map(|node| node.addr))
        };
        let no_leader = || net::Error::NotSent("no leader".into());
        let to = leader.ok_or_else(no_leader)?;
        if to == self.id {
            return Ok(Box::pin(self.lead(request)).await);
        }
        let address = address.ok_or_else(no_leader)?;
        let changed = async {
            while metrics.borrow_watched().current_leader == leader {
                if metrics.changed().await.is_err() {
                    break;
                }
            }
        };
        tokio::select! {
            reply = self.net.call(to, &address, request) => reply,
            () = changed => Err(net::Error::NoAnswer("the leader changed".into())),
        }
    }

    /// Does a request that only the leader can do.
    pub async fn lead(&self, request: &Request) -> Reply {
        if !self.is_leader() {
            return Reply::NotLeader;
        }
        match request {
            Request::Propose(command) => self.lead_proposal(command).await,
            Request::ReadIndex => (self.raft.get_read_log_id(ReadPolicy::ReadIndex).await)
                .map_or_else(failed, |(read, _)| Reply::ReadIndex(read.index())),
            Request::AddNode(id, address) => done(self.add_node(*id, address, true).await),
            Request::AddQueryNode(id, address) => done(self.add_node(*id, address, false).await),
            Request::RemoveNode(id) => done(self.remove_node(*id).await),
            _ => Reply::Invalid("not a request to a leader".into()),
        }
    }

    async fn lead_proposal(&self, command: &Command) -> Reply {
        let limits = &self.settings.limits;
        let bytes = command.0.len();
        if bytes > limits.entry_bytes {
            return Reply::Invalid(format!(
                "{bytes} bytes, and the limit is {}",
                limits.entry_bytes
            ));
        }
        // An entry that a node cannot read stops the cluster. Thus this check is before the log.
        let format = self.shared.state.read().format;
        let proposal = match Proposal::decode(&command.0, format) {
            Ok(proposal) => proposal,
            Err(error) => return Reply::Invalid(error.to_string()),
        };
        let bytes = bytes as u64;
        let db = match &proposal.entry {
            LogEntry::Write(rows) => Some(rows.database_id.get()),
            _ => None,
        };
        let (_counted, before, own) = self.pending.add(db, bytes);
        // Only rows. The buffer gets smaller only when the entries of a flush are possible.
        if let Some(db) = db {
            if let Some(reason) = &*self.wrong_bucket.lock() {
                return Reply::Busy(reason.clone());
            }
            if before + bytes > limits.pending_bytes {
                return Reply::Busy("too many writes at the same time".into());
            }
            if self.shared.buffer_bytes() + before + bytes > limits.buffer_bytes {
                return Reply::Busy("the buffer is full".into());
            }
            // One large backfill must leave a part for the other databases.
            let share = |limit: u64| limit / 100 * limits.database_percent;
            if own + bytes > share(limits.pending_bytes)
                || self.shared.database_bytes(db) + own + bytes > share(limits.buffer_bytes)
            {
                return Reply::Busy("the database uses its part of the buffer".into());
            }
        }
        match self.raft.client_write(command.clone()).await {
            Ok(answer) => {
                if let Some(db) = db {
                    self.shared.add_to_database(db, bytes);
                }
                Reply::Applied(answer.log_id.index, answer.data)
            }
            // Also an error that names a different leader: the entry can be in the log.
            Err(error) => failed(error),
        }
    }

    /// Puts an entry into the log. Returns after a majority has the entry on disk, and after
    /// this node applied it.
    pub async fn propose(&self, entry: LogEntry) -> Result<u64, Error> {
        self.propose_as(uuid::Uuid::new_v4().as_u128(), entry).await
    }

    /// Puts an entry with an ID into the log. If the cluster has an entry with this ID, the new
    /// one has no effect, and the result is the same. Thus the repetition here is safe.
    pub async fn propose_as(&self, id: u128, entry: LogEntry) -> Result<u64, Error> {
        let format = self.shared.state.read().format;
        let command = Proposal { id, entry }.encode(format);
        let command = command.map_err(|error| Error::Invalid(error.to_string()))?;
        let (bytes, limit) = (command.0.len(), self.settings.limits.entry_bytes);
        if bytes > limit {
            return Err(Error::TooLarge(bytes, limit));
        }
        let request = Request::Propose(command);
        let patience = self.settings.times.patience;
        let deadline = Instant::now() + patience;
        // The last error after which the entry can be in the log.
        let mut unknown = None;
        while Instant::now() < deadline {
            let attempt = deadline.min(Instant::now() + patience / 2);
            match timeout_at(attempt, self.ask_leader(&request)).await {
                Ok(Ok(Reply::Applied(index, response))) => {
                    // Without this wait, a node can refuse a catalog change and then not find
                    // the change of the other node.
                    let applied = self.shared.wait_applied(index);
                    if timeout_at(deadline, applied).await.is_err() {
                        let error = "this node did not apply the entry in time";
                        return Err(Error::Unknown(error.into()));
                    }
                    return match response {
                        Response::Done => Ok(index),
                        Response::Refused(reason) => Err(Error::Refused(reason)),
                    };
                }
                Ok(Ok(Reply::NotLeader) | Err(net::Error::NotSent(_))) => {}
                Ok(Ok(Reply::Busy(reason))) if unknown.is_none() => {
                    return Err(Error::Busy(reason));
                }
                Ok(Ok(Reply::Invalid(reason))) if unknown.is_none() => {
                    return Err(Error::Invalid(reason));
                }
                Ok(Ok(Reply::Busy(_) | Reply::Invalid(_))) => {}
                Ok(Ok(Reply::Failed(error))) => unknown = Some(error),
                Ok(Ok(reply)) => unknown = Some(format!("a wrong reply: {reply:?}")),
                Ok(Err(error)) => unknown = Some(error.to_string()),
                Err(_) => unknown = Some("no answer in time".into()),
            }
            sleep(Duration::from_millis(20)).await;
        }
        Err(unknown.map_or(Error::NoLeader, Error::Unknown))
    }

    /// Waits until this node has each entry that was confirmed before the call.
    ///
    /// The leader gives its commit index, and a majority confirms after the call that it is
    /// still the leader. The policy must be `ReadIndex`. `LeaseRead` trusts the clocks, and a
    /// clock can stop while the machine is suspended.
    pub async fn read_barrier(&self) -> Result<u64, Error> {
        let patience = self.settings.times.patience;
        timeout(patience, async {
            loop {
                let ask = self.ask_leader(&Request::ReadIndex);
                if let Ok(Ok(Reply::ReadIndex(index))) = timeout(patience / 2, ask).await {
                    self.shared.wait_applied(index).await;
                    return index;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .map_err(|_| Error::NoLeader)
    }

    /// Asks the leader to change the members. It can need a long time: a new node gets all data.
    pub async fn change_members(&self, request: Request) -> anyhow::Result<()> {
        match self.ask_leader(&request).await? {
            Reply::Done => Ok(()),
            reply => anyhow::bail!("the members did not change: {reply:?}"),
        }
    }

    async fn add_node(&self, id: u64, address: &str, votes: bool) -> anyhow::Result<()> {
        let _one = self.members.lock().await;
        self.read_barrier().await?;
        anyhow::ensure!(
            votes || !self.voters().contains(&id),
            "node {id} has a vote. Remove it, and add a new node with a new ID"
        );
        let (known, used, format) = {
            let state = self.shared.state.read();
            let known = state.membership.get_node(&id).map(|node| node.addr.clone());
            (known, state.used_ids.contains(&id), state.format)
        };
        match known {
            // An attempt before this one did not complete, or a node for queries gets a vote.
            Some(old) => anyhow::ensure!(old == address, "node {id} has the address {old}"),
            None => {
                anyhow::ensure!(!used, "the ID {id} was in use. A new node needs a new ID");
                let probe = self.ask(id, address, &Request::Probe).await?;
                let Reply::Probe(disk, newest) = probe else {
                    anyhow::bail!("a wrong reply: {probe:?}");
                };
                anyhow::ensure!(disk != Disk::Used, "the disk of node {id} is not empty");
                anyhow::ensure!(newest >= format, "node {id} cannot read format {format}");
                let reply = self.ask(id, address, &Request::Admit).await?;
                anyhow::ensure!(matches!(reply, Reply::Done), "{reply:?}");
                let node = BasicNode::new(address);
                self.raft.add_learner(id, node, false).await?;
            }
        }
        // The node must have the data before it votes.
        let has_data = |metrics: &openraft::RaftMetrics<TypeConfig>| {
            let replication = metrics.replication.as_ref();
            let matched = replication.and_then(|r| r.get(&id)?.as_ref().map(|id| id.index));
            let last = metrics.last_log_index.unwrap_or(0);
            metrics.current_leader != Some(self.id) || matched.is_some_and(|m| m + 1000 > last)
        };
        let wait = self.raft.wait(Some(Duration::from_secs(3600)));
        wait.metrics(has_data, "the data of the new node").await?;
        if votes {
            let mut voters = self.voters();
            voters.insert(id);
            self.raft.change_membership(voters, false).await?;
        }
        Ok(())
    }

    async fn remove_node(&self, id: u64) -> anyhow::Result<()> {
        let _one = self.members.lock().await;
        self.read_barrier().await?;
        let mut voters = self.voters();
        if voters.remove(&id) {
            anyhow::ensure!(!voters.is_empty(), "node {id} is the last member");
            self.raft.change_membership(voters, false).await?;
        } else {
            // A node without a vote.
            let known = self.shared.state.read().membership.get_node(&id).is_some();
            anyhow::ensure!(known, "node {id} is not a member");
            let remove = ChangeMembers::RemoveNodes(BTreeSet::from([id]));
            self.raft.change_membership(remove, false).await?;
        }
        Ok(())
    }

    fn voters(&self) -> BTreeSet<u64> {
        self.shared.state.read().membership.voter_ids().collect()
    }

    /// The leader permits the newest format that each member can read. Returns if the format
    /// changed. A member that does not answer is an error: its build is not known.
    pub async fn raise_format(&self) -> anyhow::Result<bool> {
        let _one = self.members.lock().await;
        self.read_barrier().await?;
        let (format, nodes) = {
            let state = self.shared.state.read();
            let nodes = state.membership.nodes();
            let nodes: Vec<_> = nodes.map(|(id, node)| (*id, node.addr.clone())).collect();
            (state.format, nodes)
        };
        let mut readable = self.settings.newest_format;
        for (id, address) in nodes.into_iter().filter(|(id, _)| *id != self.id) {
            match self.ask(id, &address, &Request::Probe).await? {
                Reply::Probe(_, newest) => readable = readable.min(newest),
                reply => anyhow::bail!("a wrong reply: {reply:?}"),
            }
        }
        if readable <= format {
            return Ok(false);
        }
        self.propose(LogEntry::SetFormat { format: readable })
            .await?;
        tracing::info!(format = readable, "each member can read the new format");
        Ok(true)
    }

    async fn ask(&self, id: u64, address: &str, request: &Request) -> anyhow::Result<Reply> {
        let call = self.net.call(id, address, request);
        Ok(timeout(self.settings.times.patience, call).await??)
    }
}

fn failed(error: RaftError<TypeConfig, impl std::error::Error>) -> Reply {
    Reply::Failed(error.to_string())
}

fn done(result: anyhow::Result<()>) -> Reply {
    result.map_or_else(|e| Reply::Failed(format!("{e:#}")), |()| Reply::Done)
}
