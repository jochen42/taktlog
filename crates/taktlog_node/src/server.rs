//! Answers the requests of the other nodes.

use std::io;
use std::sync::{Arc, OnceLock};

use openraft::raft::AppendError;
use openraft::storage::Snapshot;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::admission::Admission;
use crate::core::Core;
use crate::entry::FileEntry;
use crate::flusher::Flusher;
use crate::net::{Frame, Hello, Reply, Request, receive, receive_file, send};
use crate::queries::{ALIVE, Item, Queries, Query, QueryError};
use crate::settings::Settings;
use crate::snapshot::SnapshotFile;
use crate::wire::Wire;

/// The time for the first messages of a connection.
const START: std::time::Duration = std::time::Duration::from_secs(5);

pub struct Server {
    pub settings: Settings,
    pub admission: Admission,
    /// Raft starts after the admission.
    pub core: OnceLock<Arc<Core>>,
    /// The catalog and the query engine start after Raft.
    pub queries: OnceLock<Arc<Queries>>,
    pub flusher: OnceLock<Arc<Flusher>>,
    pub stop: Notify,
}

impl Server {
    /// Accepts connections until [`Server::stop`]. Then it closes all of them.
    pub async fn run(self: Arc<Self>, listener: TcpListener) {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                () = self.stop.notified() => return,
                Some(_) = connections.join_next() => {}
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        let server = Arc::clone(&self);
                        connections.spawn(async move { server.serve(stream).await });
                    }
                    Err(error) => {
                        // For example too many open files.
                        tracing::error!(%error, "cannot accept a connection");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                },
            }
        }
    }

    /// An error is a connection that closed.
    async fn serve(&self, stream: TcpStream) -> io::Result<()> {
        stream.set_nodelay(true)?;
        let start = async {
            let accepted = Wire::accept(stream, self.settings.secret.as_ref()).await;
            let (mut stream, _) = accepted.map_err(|(from, error)| {
                if error.kind() == io::ErrorKind::Other {
                    tracing::error!(from, %error, "refused a connection");
                }
                error
            })?;
            let hello: Hello = receive(&mut stream).await?;
            io::Result::Ok((stream, hello))
        };
        // A client that sends nothing must not keep the connection.
        let (mut stream, hello) = timeout(START, start).await??;
        let checked = hello.check(
            &self.settings.cluster,
            self.settings.id,
            self.settings.newest_format,
        );
        send(&mut stream, &checked).await?;
        if let Err(error) = checked {
            tracing::error!(from = hello.from, %error, "refused a connection");
            return Ok(());
        }
        loop {
            let request: Request = receive(&mut stream).await?;
            let reply = match request {
                Request::Snapshot(vote, meta, length) => {
                    let file = SnapshotFile::create(&self.settings.dir)?;
                    let snapshot = receive_file(&mut stream, file, length).await?;
                    let Some(core) = self.core.get() else {
                        return Ok(());
                    };
                    let snapshot = Snapshot { meta, snapshot };
                    let result = core.raft.install_full_snapshot(vote, snapshot).await;
                    result.map_or_else(|e| Reply::Failed(e.to_string()), Reply::Snapshot)
                }
                Request::Query(query) => {
                    self.run_query(&mut stream, query).await?;
                    continue;
                }
                Request::Export(generation) => {
                    let work = async |flusher: &Flusher| flusher.export_here(generation).await;
                    self.run_work(&mut stream, work).await?;
                    continue;
                }
                Request::Merge(job) => {
                    let work = async |flusher: &Flusher| flusher.merge_here(job).await;
                    self.run_work(&mut stream, work).await?;
                    continue;
                }
                request => self.answer(hello.from, request).await,
            };
            send(&mut stream, &reply).await?;
        }
    }

    /// Runs a query for the leader, and sends the result part by part. If the connection closes,
    /// a send fails, and the drop of `items` cancels the query.
    async fn run_query(&self, stream: &mut Wire, query: Query) -> io::Result<()> {
        // A connection that hangs must not keep the result longer than the query can run.
        let limit = self.settings.limits.query_time;
        let mut out = async |frame: Frame| timeout(limit, send(stream, &frame)).await?;
        let not_ready = || Err(QueryError::Unavailable("the node starts".into()));
        let started = (self.queries.get()).map_or_else(not_ready, |q| q.start(query, true));
        let mut items = match started {
            Ok(items) => items,
            Err(error) => return out(Frame::Refused(error)).await,
        };
        out(Frame::Started).await?;
        loop {
            let frame = match timeout(ALIVE, items.recv()).await {
                Err(_) => Frame::Alive,
                Ok(Some(Ok(Item::Bytes(bytes)))) => Frame::Data(bytes),
                Ok(Some(Ok(Item::End))) => Frame::End,
                Ok(Some(Err(error))) => Frame::Failed(error),
                Ok(_) => Frame::Failed(QueryError::Failed("the query ended too early".into())),
            };
            let last = matches!(frame, Frame::End | Frame::Failed(_));
            out(frame).await?;
            if last {
                return Ok(());
            }
        }
    }

    /// Writes files for the leader. If the connection closes, a send fails, and the drop of `export`
    /// cancels the work.
    async fn run_work(
        &self,
        stream: &mut Wire,
        work: impl AsyncFnOnce(&Flusher) -> anyhow::Result<Vec<FileEntry>>,
    ) -> io::Result<()> {
        let export = async {
            let flusher = self.flusher.get().ok_or("the node starts")?;
            let files = work(flusher).await;
            files.map_err(|error| format!("{error:#}"))
        };
        tokio::pin!(export);
        loop {
            let frame = match timeout(ALIVE, &mut export).await {
                Err(_) => Frame::Alive,
                Ok(result) => Frame::Exported(result),
            };
            let last = matches!(frame, Frame::Exported(_));
            timeout(self.settings.limits.query_time, send(stream, &frame)).await??;
            if last {
                return Ok(());
            }
        }
    }

    async fn answer(&self, from: u64, request: Request) -> Reply {
        match request {
            Request::Probe => {
                return Reply::Probe(self.admission.disk(), self.settings.newest_format);
            }
            Request::Admit => {
                return match self.admission.admit() {
                    Ok(()) => Reply::Done,
                    Err(error) => Reply::Failed(error.to_string()),
                };
            }
            Request::Load => {
                let queries = self.queries.get();
                return match queries {
                    Some(queries) => Reply::Load(queries.load().await),
                    None => Reply::Load(None),
                };
            }
            _ => {}
        }
        let Some(core) = self.core.get() else {
            return Reply::NotLeader;
        };
        let failed = |error: String| Reply::Failed(error);
        match request {
            Request::Append(rpc) => match core.raft.append_entries(rpc).await {
                Ok(Ok(id)) => {
                    self.admission.used();
                    Reply::Appended(id)
                }
                Ok(Err(AppendError::Conflict { log_id, hint })) => {
                    Reply::Conflict(log_id, hint.map(|hint| hint.log_ids))
                }
                Ok(Err(AppendError::HigherVote(vote))) => Reply::HigherVote(vote),
                Err(error) => failed(error.to_string()),
            },
            Request::Vote(rpc) => {
                self.admission.used();
                (core.raft.vote(rpc).await).map_or_else(|e| failed(e.to_string()), Reply::Vote)
            }
            Request::PreVote(rpc) => {
                (core.raft.pre_vote(rpc).await).map_or_else(|e| failed(e.to_string()), Reply::Vote)
            }
            Request::Transfer(request) => (core.raft.handle_transfer_leader(request).await)
                .map_or_else(|e| failed(e.to_string()), Reply::Transferred),
            Request::Known => Reply::Known(core.known(from)),
            request => core.lead(&request).await,
        }
    }
}
