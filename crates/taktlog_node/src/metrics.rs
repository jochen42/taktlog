//! The metrics of a node. The node reads each value when somebody asks for the metrics.

use std::any::Any;
use std::sync::{Arc, Weak};

use metric::{Attributes, Instrument, MetricKind, Observation, Registry, Reporter};
use openraft::async_runtime::WatchReceiver;

use crate::caches::Caches;
use crate::core::Core;
use crate::flusher::Flusher;
use crate::keeper::Keeper;
use crate::queries::Queries;

/// The names do not change, because alerts use them.
#[derive(Clone, Debug)]
struct NodeMetrics {
    core: Weak<Core>,
    queries: Weak<Queries>,
    flusher: Weak<Flusher>,
    keeper: Weak<Keeper>,
    caches: Weak<Caches>,
}

pub fn register(
    registry: &Registry,
    core: &Arc<Core>,
    queries: &Arc<Queries>,
    flusher: &Arc<Flusher>,
    keeper: &Arc<Keeper>,
    caches: &Arc<Caches>,
) {
    registry.register_instrument("taktlog_node", || NodeMetrics {
        core: Arc::downgrade(core),
        queries: Arc::downgrade(queries),
        flusher: Arc::downgrade(flusher),
        keeper: Arc::downgrade(keeper),
        caches: Arc::downgrade(caches),
    });
}

fn gauge(reporter: &mut dyn Reporter, name: &'static str, text: &'static str, value: u64) {
    reporter.start_metric(name, text, MetricKind::U64Gauge);
    reporter.report_observation(&Attributes::from(&[]), Observation::U64Gauge(value));
    reporter.finish_metric();
}

impl std::fmt::Debug for Caches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Caches")
    }
}

impl NodeMetrics {
    fn raft(&self, reporter: &mut dyn Reporter) -> Option<()> {
        let core = self.core.upgrade()?;
        let (term, committed) = {
            let metrics = core.raft.metrics();
            let metrics = metrics.borrow_watched();
            let committed = metrics.cluster_committed.map_or(0, |id| id.index);
            (metrics.current_term, committed)
        };
        let applied = core.shared.applied();
        let (catalog, generations, files, bytes, trash, format) = {
            let state = core.shared.state.read();
            let files = state.files.values().flatten();
            let (count, bytes) = files.fold((0, 0), |(count, bytes), file| {
                (count + 1, bytes + file.size_bytes)
            });
            let generations = state.generations.len() as u64;
            (
                state.catalog_sequence,
                generations,
                count,
                bytes,
                state.trash.len(),
                u64::from(state.format),
            )
        };
        for (name, text, value) in [
            (
                "taktlog_raft_leader",
                "1 if this node is the leader",
                u64::from(core.is_leader()),
            ),
            ("taktlog_raft_term", "The number of the election", term),
            (
                "taktlog_raft_committed_index",
                "The newest entry of the log that a majority has, as far as this node knows",
                committed,
            ),
            (
                "taktlog_raft_applied_index",
                "The newest entry of the log that is in the state of this node",
                applied,
            ),
            (
                "taktlog_catalog_sequence",
                "The number of the newest change of the catalog",
                catalog,
            ),
            (
                "taktlog_buffer_bytes",
                "The estimated memory of the rows that are not in a live file",
                core.shared.buffer_bytes(),
            ),
            (
                "taktlog_buffer_generations",
                "The number of the generations in the buffer, with the open one",
                generations,
            ),
            (
                "taktlog_format",
                "The format that the cluster uses. It increases after an upgrade of all nodes",
                format,
            ),
            (
                "taktlog_files",
                "The number of the live Parquet files",
                files,
            ),
            (
                "taktlog_trash_files",
                "The files that are no longer live and still in the bucket",
                trash as u64,
            ),
            (
                "taktlog_files_bytes",
                "The size of the live Parquet files",
                bytes,
            ),
        ] {
            gauge(reporter, name, text, value);
        }
        Some(())
    }

    fn queries(&self, reporter: &mut dyn Reporter) -> Option<()> {
        let queries = self.queries.upgrade()?;
        gauge(
            reporter,
            "taktlog_queries_running",
            "The number of the queries that run on this node now",
            queries.running() as u64,
        );
        gauge(
            reporter,
            "taktlog_query_memory_bytes",
            "The memory that the running queries reserved",
            queries.reserved() as u64,
        );
        if let Some(memory) = queries.memory() {
            gauge(
                reporter,
                "taktlog_process_memory_bytes",
                "The memory of the process at the last measurement of the allocator",
                memory,
            );
        }
        let name = "taktlog_queries_started";
        let text = "The number of the queries that this node ran, also for other nodes";
        reporter.start_metric(name, text, MetricKind::U64Counter);
        let started = Observation::U64Counter(queries.started());
        reporter.report_observation(&Attributes::from(&[]), started);
        reporter.finish_metric();
        Some(())
    }
}

impl Instrument for NodeMetrics {
    fn report(&self, reporter: &mut dyn Reporter) {
        self.raft(reporter);
        self.queries(reporter);
        if let Some(flusher) = self.flusher.upgrade() {
            gauge(
                reporter,
                "taktlog_flush_failed",
                "1 if the last flush of this node failed. The leader tries again",
                u64::from(flusher.error().is_some()),
            );
        }
        if let Some(keeper) = self.keeper.upgrade() {
            for (name, text, value) in [
                (
                    "taktlog_compaction_failed",
                    "1 if a merge of files failed on this leader. The leader tries again",
                    u64::from(keeper.error().is_some()),
                ),
                (
                    "taktlog_deletion_failed",
                    "1 if the last deletion of files on this leader failed",
                    u64::from(keeper.delete_error().is_some()),
                ),
            ] {
                gauge(reporter, name, text, value);
            }
            for (name, text, value) in [
                (
                    "taktlog_compactions",
                    "The merges that this node committed as the leader",
                    keeper.merges(),
                ),
                (
                    "taktlog_deleted_files",
                    "The files that this node deleted from the bucket",
                    keeper.deleted(),
                ),
            ] {
                reporter.start_metric(name, text, MetricKind::U64Counter);
                let value = Observation::U64Counter(value);
                reporter.report_observation(&Attributes::from(&[]), value);
                reporter.finish_metric();
            }
        }
        if let Some(caches) = self.caches.upgrade() {
            gauge(
                reporter,
                "taktlog_caches_incomplete",
                "The number of the tables whose caches this node could not fill",
                caches.broken() as u64,
            );
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
