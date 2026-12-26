//! The connections to the other nodes.
//!
//! A connection carries one request at a time. The first message has the name of the cluster,
//! the formats that the node can read, and the IDs of both nodes. Thus a wrong address cannot damage a
//! cluster.
//!
//! The module [`crate::wire`] encrypts the connections.

use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::{BasicNode, EntryPayload};
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::entry::{Command, FileEntry, OLDEST_FORMAT, Response, TypeConfig};
use crate::plan::Job;
use crate::queries::{Query, QueryError};
use crate::snapshot::SnapshotFile;
use crate::wire::{Secret, Stream, Wire};

/// A message with entries has 4 MiB, or one entry of the largest size.
const LARGEST_MESSAGE: usize = 256 << 20;
/// The time for a message with entries: a base, and the bytes at this speed in a second.
const ENTRIES: Duration = Duration::from_secs(2);
const SLOWEST: f64 = 5e6;
const CONNECT: Duration = Duration::from_secs(2);
/// The node writes an error about a refused connection one time in this interval.
const REFUSED: Duration = Duration::from_secs(10);
/// A snapshot transfer fails after this time without progress.
const STALLED: Duration = Duration::from_secs(10);
/// The other node checks and loads the snapshot in this time.
const INSTALL: Duration = Duration::from_secs(600);
const CHUNK: usize = 1 << 20;
/// The connections to one node that wait for a request. With a small number, many clients at the
/// same time open and close thousands of connections in a second, and the system has no free port.
const IDLE: usize = 512;

/// The first message of a connection. It must never change: nodes of two builds read it.
#[derive(Debug, Serialize, Deserialize)]
pub struct Hello {
    /// The formats that the node can read and write.
    pub oldest: u8,
    pub newest: u8,
    pub cluster: String,
    pub from: u64,
    pub to: u64,
}

impl Hello {
    /// Checks the first message of a connection to the node `id`, which reads the formats up to
    /// `newest`. Both nodes need one format that they can read. The cluster uses this one: it
    /// uses a newer one only when each member can read it.
    pub fn check(&self, cluster: &str, id: u64, newest: u8) -> Result<(), String> {
        if self.newest < OLDEST_FORMAT || newest < self.oldest {
            return Err(format!(
                "the formats {} to {}, and node {id} has {OLDEST_FORMAT} to {newest}",
                self.oldest, self.newest
            ));
        }
        if self.cluster != cluster {
            return Err(format!("cluster {:?}, not {cluster:?}", self.cluster));
        }
        if self.to != id {
            return Err(format!("the address is of node {id}, not {}", self.to));
        }
        Ok(())
    }
}

/// What a node has on its disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Disk {
    /// The node has no data. It is possibly a new disk of an old member.
    Empty,
    /// The cluster accepted this disk, and it has no log yet.
    Admitted,
    /// The node has a log.
    Used,
}

/// A request of one node to a different node.
#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    Append(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    /// The leader stops, and wants a different leader.
    Transfer(TransferLeaderRequest<TypeConfig>),
    /// The bytes of the file follow the message.
    Snapshot(VoteOf<TypeConfig>, SnapshotMetaOf<TypeConfig>, u64),
    Propose(Command),
    ReadIndex,
    Probe,
    /// The cluster accepts the empty disk of the node.
    Admit,
    /// The last entry that this leader saw on the disk of the node that asks.
    Known,
    AddNode(u64, String),
    RemoveNode(u64),
    /// Can the node answer queries, and how many run there?
    Load,
    /// The answer is a row of [`Frame`]s.
    Query(Query),
    /// Write the Parquet files of a sealed generation. The answer is [`Frame::Alive`] until
    /// [`Frame::Exported`].
    Export(u64),
    /// Merge files. The answer is as for [`Request::Export`].
    Merge(Job),
    /// Add a node that answers queries and has no vote.
    AddQueryNode(u64, String),
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Reply {
    Appended(Option<LogIdOf<TypeConfig>>),
    Conflict(LogIdOf<TypeConfig>, Option<Vec<LogIdOf<TypeConfig>>>),
    HigherVote(VoteOf<TypeConfig>),
    Vote(VoteResponse<TypeConfig>),
    Transferred(TransferLeaderResponse<TypeConfig>),
    Snapshot(SnapshotResponse<TypeConfig>),
    /// The entry is applied on the leader.
    Applied(u64, Response),
    /// The node is not the leader, or it is not ready. It did not use the request.
    NotLeader,
    /// The leader refused the entry before it was in the log: a limit is reached.
    Busy(String),
    /// The leader refused the entry before it was in the log: it is not valid.
    Invalid(String),
    ReadIndex(u64),
    /// The disk, and the newest format that the node reads.
    Probe(Disk, u8),
    Known(Option<u64>),
    /// `None`: the node is not ready for queries.
    Load(Option<u32>),
    Done,
    /// For a proposal: the entry can be in the log or not.
    Failed(String),
}

/// A part of the answer to [`Request::Query`] or [`Request::Export`]. For a query, the first one is `Started` or `Refused`, and the
/// last one is `End` or `Failed`.
#[derive(Debug, Serialize, Deserialize)]
pub enum Frame {
    Started,
    /// The node did not start the query.
    Refused(QueryError),
    /// Bytes of an Arrow IPC stream.
    Data(Bytes),
    /// The query runs, and it has no new rows.
    Alive,
    End,
    Failed(QueryError),
    Exported(Result<Vec<FileEntry>, String>),
}

/// Reads one message: its length, and its content.
pub async fn receive<T: DeserializeOwned>(stream: &mut impl Stream) -> io::Result<T> {
    let mut length = [0; 4];
    stream.read_exact(&mut length).await?;
    let length = u32::from_be_bytes(length) as usize;
    if length > LARGEST_MESSAGE {
        return Err(io::Error::other(format!("a message of {length} bytes")));
    }
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes).await?;
    bitcode::deserialize(&bytes).map_err(io::Error::other)
}

pub async fn send(stream: &mut impl Stream, message: &impl Serialize) -> io::Result<()> {
    let mut bytes = vec![0; 4];
    bytes.extend(bitcode::serialize(message).map_err(io::Error::other)?);
    let length = bytes.len() - 4;
    if length > LARGEST_MESSAGE {
        return Err(io::Error::other(format!("a message of {length} bytes")));
    }
    bytes[..4].copy_from_slice(&(length as u32).to_be_bytes());
    stream.write_all(&bytes).await
}

async fn stalled<T>(step: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    timeout(STALLED, step).await?
}

/// Writes the bytes that follow [`Request::Snapshot`] into a file.
pub async fn receive_file(
    stream: &mut Wire,
    snapshot: SnapshotFile,
    mut length: u64,
) -> io::Result<SnapshotFile> {
    let mut file = tokio::fs::File::from_std(snapshot.file.try_clone()?);
    let mut chunk = vec![0; CHUNK];
    while length > 0 {
        let part = length.min(CHUNK as u64) as usize;
        stalled(stream.read_exact(&mut chunk[..part])).await?;
        file.write_all(&chunk[..part]).await?;
        length -= part as u64;
    }
    file.flush().await?;
    Ok(snapshot)
}

async fn send_file(stream: &mut Wire, file: std::fs::File, length: u64) -> io::Result<()> {
    let mut file = tokio::fs::File::from_std(file);
    // A read of the metadata moved the position.
    file.rewind().await?;
    let mut chunk = vec![0; CHUNK];
    let mut left = length;
    while left > 0 {
        let part = left.min(CHUNK as u64) as usize;
        file.read_exact(&mut chunk[..part]).await?;
        stalled(stream.write_all(&chunk[..part])).await?;
        left -= part as u64;
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The other node did not get the request.
    #[error("the node is not reachable: {0}")]
    NotSent(String),
    /// The other node can have done the request.
    #[error("the answer is lost: {0}")]
    NoAnswer(String),
}

/// The runtime whose threads wait for the socket, the node, and its address.
///
/// A socket stays with the runtime that opened it. If a heartbeat used a connection of the query
/// threads, a large query could delay the heartbeat.
type Key = (tokio::runtime::Id, u64, String);

/// A connection for one request.
pub struct Conn {
    pub stream: Wire,
    key: Key,
}

struct Inner {
    id: u64,
    cluster: String,
    secret: Option<Secret>,
    newest: u8,
    /// The time of the last message about a refused connection to a node.
    refused: Mutex<HashMap<u64, Instant>>,
    /// Connections that carry no request now.
    idle: Mutex<HashMap<Key, Vec<Wire>>>,
    /// For each follower: the vote of this leader, and the last entry that the follower had.
    seen: Mutex<HashMap<u64, (VoteOf<TypeConfig>, u64)>>,
    /// The followers that lost entries, and the vote of the leader that found it.
    lost: Mutex<HashMap<u64, VoteOf<TypeConfig>>>,
}

#[derive(Clone)]
pub struct Net(Arc<Inner>);

impl Net {
    /// `newest`: the newest format that this node reads.
    pub fn new(id: u64, cluster: String, secret: Option<Secret>, newest: u8) -> Self {
        Self(Arc::new(Inner {
            id,
            cluster,
            secret,
            newest,
            refused: Mutex::default(),
            idle: Mutex::default(),
            seen: Mutex::default(),
            lost: Mutex::default(),
        }))
    }

    async fn connect(&self, to: u64, address: &str) -> io::Result<Wire> {
        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        let mut stream = Wire::connect(stream, self.0.id, self.0.secret.as_ref())
            .await
            .inspect_err(|error| self.log_refusal(to, error))?;
        let hello = Hello {
            oldest: OLDEST_FORMAT,
            newest: self.0.newest,
            cluster: self.0.cluster.clone(),
            from: self.0.id,
            to,
        };
        send(&mut stream, &hello).await?;
        receive::<Result<(), String>>(&mut stream)
            .await?
            .map_err(io::Error::other)
            .inspect_err(|error| self.log_refusal(to, error))?;
        Ok(stream)
    }

    /// A wrong secret or a wrong address does not go away. An operator must see it.
    fn log_refusal(&self, to: u64, error: &io::Error) {
        if error.kind() != io::ErrorKind::Other {
            return;
        }
        let mut refused = self.0.refused.lock();
        if refused.get(&to).is_none_or(|at| at.elapsed() > REFUSED) {
            tracing::error!(to, %error, "a node refused the connection");
            refused.insert(to, Instant::now());
        }
    }

    /// The followers that lost entries which they had.
    pub fn lost(&self) -> Vec<u64> {
        self.0.lost.lock().keys().copied().collect()
    }

    /// Takes a connection. If the caller drops it, for example after a timeout, it closes. Thus
    /// a late answer never comes to a different request.
    async fn take(&self, to: u64, address: &str) -> Result<Conn, Error> {
        let runtime = tokio::runtime::Handle::current().id();
        let key = (runtime, to, address.to_string());
        while let Some(stream) = self.0.idle.lock().get_mut(&key).and_then(Vec::pop) {
            // An idle connection has nothing to read. If it has, the other side closed it.
            if stream.is_quiet() {
                return Ok(Conn { stream, key });
            }
        }
        match timeout(CONNECT, self.connect(to, address)).await {
            Ok(Ok(stream)) => Ok(Conn { stream, key }),
            Ok(Err(error)) => Err(Error::NotSent(error.to_string())),
            Err(_) => Err(Error::NotSent("no connection in time".into())),
        }
    }

    /// Sends a request with more than one answer. The caller reads them.
    pub async fn open(&self, to: u64, address: &str, request: &Request) -> Result<Conn, Error> {
        let mut conn = self.take(to, address).await?;
        let sent = send(&mut conn.stream, request).await;
        sent.map_err(|error| Error::NoAnswer(error.to_string()))?;
        Ok(conn)
    }

    /// Keeps a connection for the next request. The last answer on it must be complete.
    pub fn give_back(&self, conn: Conn) {
        let mut idle = self.0.idle.lock();
        let idle = idle.entry(conn.key).or_default();
        if idle.len() < IDLE {
            idle.push(conn.stream);
        }
    }

    /// Sends a request and gets the answer. The caller limits the time.
    pub async fn call(&self, to: u64, address: &str, request: &Request) -> Result<Reply, Error> {
        let lost = |error: io::Error| Error::NoAnswer(error.to_string());
        let mut conn = self.take(to, address).await?;
        send(&mut conn.stream, request).await.map_err(lost)?;
        let reply = receive(&mut conn.stream).await.map_err(lost)?;
        self.give_back(conn);
        Ok(reply)
    }

    async fn call_with_file(
        &self,
        (to, address): (u64, &str),
        request: &Request,
        file: std::fs::File,
        length: u64,
    ) -> Result<Reply, Error> {
        let lost = |error: io::Error| Error::NoAnswer(error.to_string());
        let mut stream = self.take(to, address).await?.stream;
        stalled(send(&mut stream, request)).await.map_err(lost)?;
        send_file(&mut stream, file, length).await.map_err(lost)?;
        match timeout(INSTALL, receive(&mut stream)).await {
            Ok(reply) => reply.map_err(lost),
            Err(_) => Err(Error::NoAnswer("the snapshot is not installed".into())),
        }
    }
}

#[derive(Clone)]
pub struct Factory(pub Net);

impl RaftNetworkFactory<TypeConfig> for Factory {
    type Network = Connection;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Connection {
        Connection {
            net: self.0.clone(),
            to: target,
            address: node.addr.clone(),
        }
    }
}

pub struct Connection {
    net: Net,
    to: u64,
    address: String,
}

fn unreachable(error: impl ToString) -> Unreachable<TypeConfig> {
    Unreachable::new(&Error::NoAnswer(error.to_string()))
}

impl Connection {
    async fn call(
        &self,
        request: Request,
        limit: Duration,
    ) -> Result<Reply, Unreachable<TypeConfig>> {
        let call = self.net.call(self.to, &self.address, &request);
        let reply = timeout(limit, call).await;
        reply
            .map_err(|e| Unreachable::new(&e))?
            .map_err(|e| Unreachable::new(&e))
    }

    async fn ask_vote(
        &self,
        request: Request,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self.call(request, option.soft_ttl()).await? {
            Reply::Vote(reply) => Ok(reply),
            reply => Err(unreachable(format!("{reply:?}")).into()),
        }
    }

    /// The last entry that the follower had for this leader.
    fn seen(&self, vote: VoteOf<TypeConfig>) -> Option<u64> {
        let seen = self.net.0.seen.lock();
        seen.get(&self.to)
            .filter(|(of, _)| *of == vote)
            .map(|s| s.1)
    }

    fn saw(&self, vote: VoteOf<TypeConfig>, last: u64) {
        let mut seen = self.net.0.seen.lock();
        let (of, had) = seen.entry(self.to).or_insert((vote, last));
        if *of != vote {
            (*of, *had) = (vote, last);
        }
        *had = last.max(*had);
    }
}

/// The encoded bytes of the entries in a request.
fn size(rpc: &AppendEntriesRequest<TypeConfig>) -> usize {
    let sizes = rpc.entries.iter().map(|entry| match &entry.payload {
        EntryPayload::Normal(command) => command.0.len(),
        _ => 0,
    });
    sizes.sum()
}

impl RaftNetworkV2<TypeConfig> for Connection {
    type SnapshotData = SnapshotFile;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let last = rpc.entries.last().map(|entry| entry.log_id);
        // `None`: a heartbeat to a follower whose log the leader does not know yet.
        let last = last.or(rpc.prev_log_id).map(|id| id.index);
        let vote = rpc.vote;
        // `openraft` proposes the time of a heartbeat. A large entry needs more: with that limit,
        // it would start again and again, and never arrive. The heartbeats have their own
        // connection, and find a node that is off.
        let limit = match rpc.entries.is_empty() {
            true => option.soft_ttl(),
            false => ENTRIES + Duration::from_secs_f64(size(&rpc) as f64 / SLOWEST),
        };
        // Before the request: a late answer can be older than a success on a second connection.
        let had = self.seen(vote);
        match self.call(Request::Append(rpc), limit).await? {
            Reply::Appended(id) => {
                if let Some(last) = id.map(|id| id.index).or(last) {
                    self.saw(vote, last);
                }
                Ok(Ok(id))
            }
            // The follower lost entries that it had, for example because it started with an old
            // copy of its disk. Raft is then no longer safe with this node. `openraft` stops the
            // leader in a debug build. In a release build, it continues to count the lost
            // entries. Thus it must see the node as not reachable.
            Reply::Conflict(id, _) if had.is_some_and(|had| id.index <= had) => {
                let error = format!(
                    "node {} lost entries that it had: it does not have entry {}. Remove the \
                     node, and add an empty one with a new ID",
                    self.to, id.index
                );
                // The leader tries again and again. One message is sufficient.
                if self.net.0.lost.lock().insert(self.to, vote) != Some(vote) {
                    tracing::error!("{error}");
                }
                Err(unreachable(error).into())
            }
            Reply::Conflict(log_id, hint) => {
                let hint = hint.map(ConflictHint::new);
                Ok(Err(AppendError::Conflict { log_id, hint }))
            }
            Reply::HigherVote(vote) => Ok(Err(AppendError::HigherVote(vote))),
            reply => Err(unreachable(format!("{reply:?}")).into()),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.ask_vote(Request::Vote(rpc), option).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.ask_vote(Request::PreVote(rpc), option).await
    }

    async fn transfer_leader(
        &mut self,
        request: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let request = Request::Transfer(request);
        match self.call(request, option.soft_ttl()).await? {
            Reply::Transferred(reply) => Ok(reply),
            reply => Err(unreachable(format!("{reply:?}")).into()),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, SnapshotFile>,
        cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let file = snapshot.snapshot.file.try_clone();
        let file = file.map_err(|e| Unreachable::new(&e))?;
        let length = file.metadata().map_err(|e| Unreachable::new(&e))?.len();
        let request = Request::Snapshot(vote, snapshot.meta, length);
        let to = (self.to, self.address.as_str());
        let reply = tokio::select! {
            reply = self.net.call_with_file(to, &request, file, length) => reply,
            closed = cancel => return Err(closed.into()),
        };
        match reply.map_err(|e| Unreachable::new(&e))? {
            Reply::Snapshot(reply) => Ok(reply),
            reply => Err(unreachable(format!("{reply:?}")).into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nodes_need_one_format_that_both_can_read() {
        let hello = |oldest, newest| Hello {
            oldest,
            newest,
            cluster: "c".into(),
            from: 1,
            to: 2,
        };
        // The build before, the same build, and the next one.
        for (oldest, newest) in [(1, 1), (1, 2), (1, 3), (2, 3)] {
            hello(oldest, newest).check("c", 2, 2).unwrap();
        }
        // This build does not have the format 3, and the other one no older format.
        let error = hello(3, 4).check("c", 2, 2).unwrap_err();
        assert!(
            error.contains("3 to 4") && error.contains("1 to 2"),
            "{error}"
        );
        assert!(hello(0, 0).check("c", 2, 2).is_err());
        assert!(hello(1, 1).check("d", 2, 2).is_err());
        assert!(hello(1, 1).check("c", 3, 2).is_err());
    }
}
