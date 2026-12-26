//! Large files are divided between the threads of a query.
//!
//! A merge makes one file for many days. The planner gives each file to one thread, and it divides
//! a sorted file only when there are fewer groups of files than threads. Thus one thread can get
//! almost all rows, while the other threads have no work.
//!
//! The rule [`DivideFiles`] cuts each group with too many bytes. **A group is a sorted sequence of
//! files. Each part of a sequence is also sorted, thus the rule needs no knowledge of the order.**
//! It only changes the scans that an aggregation reads directly. A query with a `LIMIT` stops
//! after the first rows, and a deduplication reads its inputs with one thread.
//!
//! The division alone changes little. The partial results go through a [`RepartitionExec`] that
//! keeps their order. It takes the parts in the order of time, and it stops a part when each of
//! its outputs has a batch. **Thus the parts of different times run one after the other.** The rule
//! [`WorkAhead`] puts an [`AheadExec`] between them: each part continues until its small buffer is
//! full. A sort in place of the kept order is not a solution: it needs memory for all groups, and
//! a query with some million groups fails.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::union::UnionExec;
use iox_query::Extension;

use crate::ahead::AheadExec;
use crate::bounds::BoundJoins;
use crate::ranges::LoadRanges;

/// The rule comes directly after this rule of the engine. The next rules are from DataFusion, and
/// they adapt the plan to the new number of partitions.
const AFTER: &str = "nested_union";

/// Adds the rules [`DivideFiles`], [`WorkAhead`], [`BoundJoins`], and [`LoadRanges`] to a session.
#[derive(Debug)]
pub struct DivideExtension;

impl Extension for DivideExtension {
    fn extend_session_state(&self, mut state: SessionStateBuilder) -> SessionStateBuilder {
        let optimizer = state.physical_optimizers().clone().unwrap_or_default();
        let mut rules = optimizer.rules;
        let at = rules.iter().position(|rule| rule.name() == AFTER);
        // A test makes sure that this name is correct.
        debug_assert!(at.is_some(), "no rule {AFTER}");
        if let Some(at) = at {
            rules.insert(at + 1, Arc::new(DivideFiles));
        }
        // At the end: no other rule has to know the operator.
        rules.push(Arc::new(WorkAhead));
        rules.push(Arc::new(BoundJoins));
        if let Some(runtime) = state.runtime_env().clone() {
            rules.push(Arc::new(LoadRanges { runtime }));
        }
        state.with_physical_optimizer_rules(rules)
    }
}

#[derive(Debug)]
struct DivideFiles;

impl PhysicalOptimizerRule for DivideFiles {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.repartition_file_scans || config.execution.target_partitions < 2 {
            return Ok(plan);
        }
        divide(plan, config, false)
    }

    fn name(&self) -> &str {
        "divide_files"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct WorkAhead;

impl PhysicalOptimizerRule for WorkAhead {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let ordered = (plan.as_any().downcast_ref::<RepartitionExec>())
                .filter(|repartition| repartition.preserve_order());
            let Some(input) = ordered.map(|repartition| repartition.input()) else {
                return Ok(Transformed::no(plan));
            };
            let partial = (input.as_any().downcast_ref::<AggregateExec>())
                .is_some_and(|input| *input.mode() == AggregateMode::Partial);
            if !partial {
                return Ok(Transformed::no(plan));
            }
            let ahead = Arc::new(AheadExec::new(Arc::clone(input)));
            plan.with_new_children(vec![ahead]).map(Transformed::yes)
        })
        .map(|new| new.data)
    }

    fn name(&self) -> &str {
        "work_ahead"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// `aggregated`: an aggregation reads all rows of `plan`.
fn divide(
    plan: Arc<dyn ExecutionPlan>,
    config: &ConfigOptions,
    aggregated: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let any = plan.as_any();
    if let Some(source) = any.downcast_ref::<DataSourceExec>() {
        let scan = source
            .data_source()
            .as_any()
            .downcast_ref::<FileScanConfig>();
        return Ok(
            match scan.filter(|scan| aggregated && scan.limit.is_none()) {
                None => plan,
                Some(scan) => match parts(
                    &scan.file_groups,
                    config.execution.target_partitions as u64,
                    config.optimizer.repartition_file_min_size as u64,
                ) {
                    None => plan,
                    Some(groups) => DataSourceExec::from_data_source(
                        FileScanConfigBuilder::from(scan.clone())
                            .with_file_groups(groups)
                            .build(),
                    ),
                },
            },
        );
    }
    let aggregated = any.is::<AggregateExec>()
        || aggregated
            && (any.is::<FilterExec>() || any.is::<ProjectionExec>() || any.is::<UnionExec>());
    let old = plan.children();
    let new = (old.iter())
        .map(|child| divide(Arc::clone(child), config, aggregated))
        .collect::<Result<Vec<_>>>()?;
    if old.iter().zip(&new).all(|(old, new)| Arc::ptr_eq(old, new)) {
        return Ok(plan);
    }
    plan.with_new_children(new)
}

/// Cuts the groups with more bytes than the share of one thread. Returns `None` if there is none.
fn parts(groups: &[FileGroup], threads: u64, min: u64) -> Option<Vec<FileGroup>> {
    let bytes = |group: &FileGroup| group.iter().map(|file| file.effective_size()).sum::<u64>();
    let total: u64 = groups.iter().map(bytes).sum();
    let share = total.div_ceil(threads).max(min).max(1);
    // A small difference is not worth one more reader of a file.
    if groups.iter().all(|group| bytes(group) <= share + share / 4) {
        return None;
    }
    let mut parts = Vec::new();
    for group in groups {
        let size = bytes(group);
        let count = size.div_ceil(share).max(1);
        let step = size.div_ceil(count).max(1);
        let (mut part, mut free) = (Vec::new(), step);
        for file in group.iter() {
            let (mut start, end) = file.range();
            // A file without bytes has no part, and no rows.
            while start < end {
                let next = end.min(start + free);
                let mut piece = file.clone();
                if (start, next) != file.range() {
                    piece = piece.with_range(start as i64, next as i64);
                }
                part.push(piece);
                free -= next - start;
                start = next;
                if free == 0 {
                    parts.push(FileGroup::new(std::mem::take(&mut part)));
                    free = step;
                }
            }
        }
        if !part.is_empty() {
            parts.push(FileGroup::new(part));
        }
    }
    Some(parts)
}

#[cfg(test)]
mod tests {
    use datafusion::datasource::listing::PartitionedFile;

    use super::*;

    fn group(sizes: &[u64]) -> FileGroup {
        let file = |size: &u64| PartitionedFile::new(format!("f{size}"), *size);
        FileGroup::new(sizes.iter().map(file).collect())
    }

    fn shown(groups: &[FileGroup]) -> Vec<Vec<(String, u64, u64)>> {
        let file = |file: &PartitionedFile| {
            let (start, end) = file.range();
            (file.path().to_string(), start, end)
        };
        (groups.iter())
            .map(|group| group.iter().map(file).collect())
            .collect()
    }

    #[test]
    fn a_large_file_is_divided_and_each_byte_has_one_part() {
        for (groups, threads) in [
            (
                vec![group(&[7, 901]), group(&[5, 11]), group(&[13]), group(&[3])],
                4,
            ),
            (vec![group(&[1000])], 8),
            (vec![group(&[400, 401, 402]), group(&[1])], 3),
            (vec![group(&[0, 90]), group(&[2])], 2),
        ] {
            let parts = parts(&groups, threads, 10).unwrap();
            let total: u64 = groups
                .iter()
                .flat_map(|g| g.iter())
                .map(|f| f.effective_size())
                .sum();
            assert!(parts.len() as u64 <= threads + groups.len() as u64);
            let mut found: Vec<(String, u64, u64)> = Vec::new();
            for part in shown(&parts) {
                let size: u64 = part.iter().map(|(_, start, end)| end - start).sum();
                assert!(size <= total.div_ceil(threads).max(10), "{part:?}");
                // The order in a group stays, and no group has two parts of one file.
                for (path, start, end) in part {
                    match found.last_mut().filter(|last| last.0 == path) {
                        Some(last) => {
                            assert_eq!(last.2, start);
                            last.2 = end;
                        }
                        None => found.push((path, start, end)),
                    }
                }
            }
            let whole = shown(&groups).concat();
            let whole: Vec<_> = whole.into_iter().filter(|file| file.2 > 0).collect();
            assert_eq!(found, whole);
        }
    }

    #[test]
    fn small_or_equal_groups_stay() {
        assert!(parts(&[group(&[900]), group(&[3])], 4, 1000).is_none());
        assert!(parts(&[group(&[100]), group(&[110])], 2, 10).is_none());
        assert!(parts(&[], 4, 10).is_none());
    }
}
