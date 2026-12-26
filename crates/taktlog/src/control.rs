//! The members and the state of the cluster, for the API.

use std::sync::Arc;

use async_trait::async_trait;
use openraft::async_runtime::WatchReceiver;
use taktlog_node::core::Core;
use taktlog_node::flusher::Flusher;
use taktlog_node::keeper::Keeper;
use taktlog_node::net::Request;
use taktlog_server::http::{ClusterControl, ClusterStatus, Member};

#[derive(Clone)]
pub struct Control {
    pub core: Arc<Core>,
    pub flusher: Arc<Flusher>,
    pub keeper: Arc<Keeper>,
}

impl std::fmt::Debug for Control {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Control")
    }
}

#[async_trait]
impl ClusterControl for Control {
    fn status(&self) -> ClusterStatus {
        let core = &self.core;
        let (leader, term) = {
            let metrics = core.raft.metrics();
            let metrics = metrics.borrow_watched();
            (metrics.current_leader, metrics.current_term)
        };
        let state = core.shared.state.read();
        let voters: Vec<u64> = state.membership.voter_ids().collect();
        let members = state.membership.nodes().map(|(id, node)| Member {
            id: *id,
            address: node.addr.clone(),
            voter: voters.contains(id),
        });
        ClusterStatus {
            node: core.id,
            cluster_id: state.cluster_id.map(|id| format!("{id:032x}")),
            leader,
            term,
            format: state.format,
            newest_format: core.settings.newest_format,
            members: members.collect(),
            applied: core.shared.applied(),
            generations: state.generations.len(),
            files: state.files.values().map(Vec::len).sum(),
            trash: state.trash.len(),
            flush_error: self.flusher.error(),
            compaction_error: self.keeper.error(),
            deletion_error: self.keeper.delete_error(),
        }
    }

    async fn add_node(&self, id: u64, address: String, votes: bool) -> Result<(), String> {
        let request = if votes {
            Request::AddNode(id, address)
        } else {
            Request::AddQueryNode(id, address)
        };
        let change = self.core.change_members(request);
        change.await.map_err(|error| format!("{error:#}"))
    }

    async fn remove_node(&self, id: u64) -> Result<(), String> {
        let change = self.core.change_members(Request::RemoveNode(id));
        change.await.map_err(|error| format!("{error:#}"))
    }
}
