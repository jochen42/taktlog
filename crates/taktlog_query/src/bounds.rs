//! A join that looks for the row at each point of time does not compare all pairs.
//!
//! An integral or a duration for each hour needs the value at the start of each hour. SQL writes it
//! as a join: `row.time <= hour AND hour < row.next_time`. The engine has only one operator for it,
//! and it compares each row with each hour. A year with one row each second has 276 billion pairs,
//! and only 8,760 of them are results.
//!
//! The rule [`BoundJoins`] puts a [`BoundsExec`] below the large side. It removes the rows that
//! have no point of time between their limits. **It removes only rows that cannot have a partner.
//! The join stays, and it still checks its full condition.**
//!
//! The operator reads the points of time a second time. Thus they must come from the text of the
//! query (`VALUES`, `generate_series`), and not from a table.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, AsArray, BooleanArray};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType, Schema, TimeUnit, TimestampNanosecondType};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::memory::MemorySourceConfig;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinSide, JoinType};
use datafusion::config::ConfigOptions;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::memory::LazyMemoryExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_stream,
};
use futures::{StreamExt, TryStreamExt};
use tokio::sync::OnceCell;

/// With more points of time than this, the operator lets all rows pass.
const MOST_POINTS: usize = 1 << 20;

/// `point <op> row.column`, or true when the column `unless` of the row is true.
#[derive(Debug, Clone, PartialEq)]
struct Limit {
    op: Operator,
    column: usize,
    unless: Option<usize>,
}

#[derive(Debug)]
struct Points {
    /// Sorted. `None`: there are too many.
    times: Option<Vec<i64>>,
    _memory: MemoryReservation,
}

#[derive(Debug)]
pub struct BoundsExec {
    input: Arc<dyn ExecutionPlan>,
    /// The points of time, in the column `point`.
    points: Arc<dyn ExecutionPlan>,
    point: usize,
    limits: Vec<Limit>,
    read: Arc<OnceCell<Points>>,
}

impl BoundsExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        points: Arc<dyn ExecutionPlan>,
        point: usize,
        limits: Vec<Limit>,
    ) -> Self {
        Self {
            input,
            points,
            point,
            limits,
            read: Arc::default(),
        }
    }
}

impl DisplayAs for BoundsExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BoundsExec: limits={}", self.limits.len())
    }
}

impl ExecutionPlan for BoundsExec {
    fn name(&self) -> &str {
        "BoundsExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &PlanProperties {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true, false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false, false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input, &self.points]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (input, points) = (Arc::clone(&children[0]), Arc::clone(&children[1]));
        let limits = self.limits.clone();
        Ok(Arc::new(Self::new(input, points, self.point, limits)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let (points, point) = (Arc::clone(&self.points), self.point);
        let (read, limits) = (Arc::clone(&self.read), self.limits.clone());
        let batches = futures::stream::once(async move {
            read.get_or_try_init(|| read_points(points, point, context))
                .await?;
            let batches = input.map(move |batch| {
                let batch = batch?;
                match read.get().and_then(|points| points.times.as_ref()) {
                    Some(times) => Ok(filter_record_batch(
                        &batch,
                        &possible(&batch, times, &limits),
                    )?),
                    None => Ok(batch),
                }
            });
            Ok::<_, datafusion::error::DataFusionError>(batches)
        })
        .try_flatten()
        .try_filter(|batch| futures::future::ready(batch.num_rows() > 0));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            batches,
        )))
    }
}

async fn read_points(
    plan: Arc<dyn ExecutionPlan>,
    column: usize,
    context: Arc<TaskContext>,
) -> Result<Points> {
    let mut memory = MemoryConsumer::new("BoundsExec").register(context.memory_pool());
    let mut stream = execute_stream(plan, context)?;
    let mut times = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        if times.len() + batch.num_rows() > MOST_POINTS {
            memory.free();
            return Ok(Points {
                times: None,
                _memory: memory,
            });
        }
        // The vector can have two times the space of its values.
        memory.try_grow(batch.num_rows() * 2 * size_of::<i64>())?;
        let column = batch
            .column(column)
            .as_primitive::<TimestampNanosecondType>();
        times.extend(column.iter().flatten());
    }
    times.sort_unstable();
    Ok(Points {
        times: Some(times),
        _memory: memory,
    })
}

/// The number of `times` for that `before` is true. The rows are often sorted, thus the place of
/// the row before is the first attempt.
fn place(times: &[i64], last: &mut usize, before: impl Fn(i64) -> bool) -> usize {
    let same =
        (*last == 0 || before(times[*last - 1])) && (*last == times.len() || !before(times[*last]));
    if !same {
        *last = times.partition_point(|time| before(*time));
    }
    *last
}

/// True for each row that can have a partner in `times`.
fn possible(batch: &RecordBatch, times: &[i64], limits: &[Limit]) -> BooleanArray {
    let columns: Vec<_> = (limits.iter())
        .map(|limit| {
            let values = batch.column(limit.column);
            let unless = limit.unless.map(|i| batch.column(i).as_boolean());
            (
                limit.op,
                values.as_primitive::<TimestampNanosecondType>(),
                unless,
            )
        })
        .collect();
    let mut last = vec![0; limits.len()];
    let row = |row: usize| {
        let (mut from, mut to, mut limited) = (0, times.len(), false);
        for ((op, values, unless), last) in columns.iter().zip(&mut last) {
            if unless.is_some_and(|unless| unless.is_valid(row) && unless.value(row)) {
                continue;
            }
            if values.is_null(row) {
                return false;
            }
            limited = true;
            let value = values.value(row);
            match op {
                Operator::GtEq => from = from.max(place(times, last, |time| time < value)),
                Operator::Gt => from = from.max(place(times, last, |time| time <= value)),
                Operator::LtEq => to = to.min(place(times, last, |time| time <= value)),
                _ => to = to.min(place(times, last, |time| time < value)),
            }
        }
        // Without a limit, also a point that is NULL is a partner.
        !limited || from < to
    };
    (0..batch.num_rows()).map(row).map(Some).collect()
}

#[derive(Debug)]
pub struct BoundJoins;

impl PhysicalOptimizerRule for BoundJoins {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            Ok(match bound(&plan)? {
                Some(plan) => Transformed::yes(plan),
                None => Transformed::no(plan),
            })
        })
        .map(|new| new.data)
    }

    fn name(&self) -> &str {
        "bound_joins"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn bound(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(join) = plan.as_any().downcast_ref::<NestedLoopJoinExec>() else {
        return Ok(None);
    };
    let Some(filter) = join.filter() else {
        return Ok(None);
    };
    let (left, right) = (join.left(), join.right());
    // A row without a partner must have no effect on the result.
    let (points, input, side) = match join.join_type() {
        JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
            if from_text(left) =>
        {
            (left, right, JoinSide::Left)
        }
        JoinType::Inner | JoinType::Right | JoinType::RightSemi | JoinType::RightAnti
            if from_text(right) =>
        {
            (right, left, JoinSide::Right)
        }
        _ => return Ok(None),
    };
    let Some((point, limits)) = limits(filter, side, &points.schema(), &input.schema()) else {
        return Ok(None);
    };
    // The generators have a state, and all plans with the same generator share it.
    let again = Arc::clone(points)
        .transform_up(|plan| plan.reset_state().map(Transformed::yes))?
        .data;
    let few: Arc<dyn ExecutionPlan> =
        Arc::new(BoundsExec::new(Arc::clone(input), again, point, limits));
    let children = match side {
        JoinSide::Left => vec![Arc::clone(left), few],
        _ => vec![few, Arc::clone(right)],
    };
    Arc::clone(plan).with_new_children(children).map(Some)
}

/// True if the rows come from the text of the query or from the memory of the plan. Then a second
/// read needs no file, and it gives the same rows.
fn from_text(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let any = plan.as_any();
    if let Some(source) = any.downcast_ref::<DataSourceExec>() {
        return source.data_source().as_any().is::<MemorySourceConfig>();
    }
    if any.is::<LazyMemoryExec>() {
        return true;
    }
    let same = match any.downcast_ref::<ProjectionExec>() {
        Some(projection) => projection.expr().iter().all(|item| simple(&item.expr)),
        None => {
            any.is::<RepartitionExec>()
                || any.is::<CoalescePartitionsExec>()
                || any
                    .downcast_ref::<SortExec>()
                    .is_some_and(|sort| sort.fetch().is_none())
        }
    };
    same && plan.children().into_iter().all(from_text)
}

fn simple(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let any = expr.as_any();
    any.is::<Column>()
        || any.is::<Literal>()
        || (any.downcast_ref::<CastExpr>()).is_some_and(|cast| simple(cast.expr()))
}

/// The column with the points of time, and the parts of the condition that limit it.
fn limits(
    filter: &JoinFilter,
    side: JoinSide,
    points: &Schema,
    input: &Schema,
) -> Option<(usize, Vec<Limit>)> {
    let mut point = None;
    let mut limits = Vec::new();
    let mut parts = vec![filter.expression()];
    while let Some(part) = parts.pop() {
        let Some(binary) = part.as_any().downcast_ref::<BinaryExpr>() else {
            continue;
        };
        let found = match binary.op() {
            Operator::And => {
                parts.extend([binary.left(), binary.right()]);
                continue;
            }
            Operator::Or => {
                let flag = |expr| {
                    column(expr, filter).filter(|flag| {
                        flag.side != side
                            && *input.field(flag.index).data_type() == DataType::Boolean
                    })
                };
                let either = [
                    (binary.left(), binary.right()),
                    (binary.right(), binary.left()),
                ];
                either.into_iter().find_map(|(unless, other)| {
                    let (unless, other) = (flag(unless)?, other.as_any().downcast_ref()?);
                    let (point, limit) = compare(other, filter, side, points, input)?;
                    let unless = Some(unless.index);
                    Some((point, Limit { unless, ..limit }))
                })
            }
            _ => compare(binary, filter, side, points, input),
        };
        // Another column with points of time gives no limit. The join checks it.
        if let Some((column, limit)) = found
            && *point.get_or_insert(column) == column
        {
            limits.push(limit);
        }
    }
    point.map(|point| (point, limits))
}

fn column<'a>(expr: &Arc<dyn PhysicalExpr>, filter: &'a JoinFilter) -> Option<&'a ColumnIndex> {
    let column = expr.as_any().downcast_ref::<Column>()?;
    filter.column_indices().get(column.index())
}

/// `point < column`, also in the other sequence.
fn compare(
    binary: &BinaryExpr,
    filter: &JoinFilter,
    side: JoinSide,
    points: &Schema,
    input: &Schema,
) -> Option<(usize, Limit)> {
    let (a, b) = (
        column(binary.left(), filter)?,
        column(binary.right(), filter)?,
    );
    let (point, row, op) = match (a.side == side, b.side == side) {
        (true, false) => (a, b, *binary.op()),
        (false, true) => (b, a, binary.op().swap()?),
        _ => return None,
    };
    let compares = matches!(
        op,
        Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
    );
    let time = |schema: &Schema, i: usize| {
        matches!(
            schema.field(i).data_type(),
            DataType::Timestamp(TimeUnit::Nanosecond, _)
        )
    };
    let limit = Limit {
        op,
        column: row.index,
        unless: None,
    };
    (compares && time(points, point.index) && time(input, row.index))
        .then_some((point.index, limit))
}

#[cfg(test)]
mod tests {
    use arrow::util::pretty::pretty_format_batches;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;

    fn context(rule: bool) -> SessionContext {
        let config = SessionConfig::new()
            .with_target_partitions(3)
            .with_batch_size(100);
        let mut state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features();
        if rule {
            state = state.with_physical_optimizer_rule(Arc::new(BoundJoins));
        }
        SessionContext::new_with_state(state.build())
    }

    /// The result, the number of the operators, and the rows that they let pass to the joins.
    async fn run(rule: bool, sql: &str) -> (Vec<String>, usize) {
        let context = context(rule);
        // A row at each 7th second, not sorted, with a gap, and with NULL.
        let table = "CREATE TABLE r AS SELECT to_timestamp_nanos(t * 1000000000) AS time, \
             to_timestamp_nanos(lead(t) OVER (ORDER BY t) * 1000000000) AS next_time, t AS v, \
             lead(t) OVER (ORDER BY t) IS NULL AS last \
             FROM (SELECT value * 7 AS t FROM generate_series(0, 3000) \
                   WHERE value < 500 OR value > 900) ORDER BY v % 13";
        context.sql(table).await.unwrap().collect().await.unwrap();
        let plan = (context.sql(sql).await.unwrap())
            .create_physical_plan()
            .await
            .unwrap();
        let mut found = 0;
        plan.apply(|plan| {
            found += usize::from(plan.as_any().is::<BoundsExec>());
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
        let rows = collect(plan, context.task_ctx()).await.unwrap();
        let text = pretty_format_batches(&rows).unwrap().to_string();
        let mut lines: Vec<_> = text.lines().map(String::from).collect();
        lines.sort();
        (lines, found)
    }

    const HOURS: &str = "(SELECT value AS time FROM generate_series(TIMESTAMP '1970-01-01T00:00:00', \
                         TIMESTAMP '1970-01-01T07:00:00', INTERVAL '1 minute'))";
    const VALUES: &str = "(SELECT column1 AS time FROM (VALUES (TIMESTAMP '1970-01-01T00:00:07'), \
                          (TIMESTAMP '1970-01-01T01:30:00'), (NULL), \
                          (TIMESTAMP '1970-01-01T00:00:07'), (TIMESTAMP '1970-01-02T00:00:00')))";

    #[tokio::test]
    async fn the_result_is_the_same_with_and_without_the_rule() {
        let conditions = [
            "r.time <= b.time AND b.time < r.next_time",
            "r.time <= b.time AND (r.next_time IS NULL OR b.time < r.next_time)",
            "r.time < b.time AND (r.last OR b.time <= r.next_time) AND r.v % 2 = 0",
            "(r.last OR b.time < r.next_time) AND (b.time >= r.time OR r.last)",
            "b.time > r.next_time AND r.v > 20000",
        ];
        for points in [HOURS, VALUES] {
            for condition in conditions {
                let mut most = 0;
                for sql in [
                    format!("SELECT b.time, r.v FROM {points} b JOIN r ON {condition}"),
                    format!("SELECT b.time, r.v FROM {points} b LEFT JOIN r ON {condition}"),
                    format!("SELECT b.time, r.v FROM r RIGHT JOIN {points} b ON {condition}"),
                    format!(
                        "SELECT b.time FROM {points} b WHERE EXISTS \
                         (SELECT 1 FROM r WHERE {condition})"
                    ),
                    format!(
                        "SELECT b.time FROM {points} b WHERE NOT EXISTS \
                         (SELECT 1 FROM r WHERE {condition})"
                    ),
                ] {
                    let (want, none) = run(false, &sql).await;
                    let (got, found) = run(true, &sql).await;
                    assert_eq!((none, found), (0, 1), "{sql}");
                    assert_eq!(got, want, "{sql}");
                    most = most.max(want.len());
                }
                assert!(most > 5, "{condition}: no rows");
            }
        }
    }

    #[tokio::test]
    async fn a_row_without_a_partner_that_is_in_the_result_stays() {
        for sql in [
            format!(
                "SELECT r.v FROM r LEFT JOIN {HOURS} b ON r.time <= b.time AND b.time < r.next_time"
            ),
            format!(
                "SELECT r.v FROM r FULL JOIN {HOURS} b ON r.time <= b.time AND b.time < r.next_time"
            ),
            "SELECT a.v FROM r a JOIN r ON r.time < a.time AND a.time < r.next_time".into(),
        ] {
            let (want, _) = run(false, &sql).await;
            let (got, found) = run(true, &sql).await;
            assert_eq!(got, want, "{sql}");
            assert!(found == 0 || !sql.contains("FULL"), "{sql}");
        }
    }

    #[test]
    fn only_rows_with_a_point_between_their_limits_pass() {
        let time = |values: Vec<Option<i64>>| -> Arc<dyn Array> {
            Arc::new(arrow::array::TimestampNanosecondArray::from(values))
        };
        let batch = RecordBatch::try_from_iter_with_nullable([
            (
                "a",
                time(vec![Some(1), Some(10), Some(11), None, Some(25)]),
                true,
            ),
            (
                "b",
                time(vec![Some(10), Some(11), Some(20), Some(99), None]),
                true,
            ),
            (
                "last",
                Arc::new(BooleanArray::from(vec![false, false, false, false, true])),
                true,
            ),
        ])
        .unwrap();
        let limit = |op, column, unless| Limit { op, column, unless };
        let limits = [
            limit(Operator::GtEq, 0, None),
            limit(Operator::Lt, 1, Some(2)),
        ];
        let pass = |times: &[i64]| -> Vec<bool> {
            possible(&batch, times, &limits).iter().flatten().collect()
        };
        assert_eq!(pass(&[10, 20, 30]), [false, true, false, false, true]);
        assert_eq!(pass(&[]), [false; 5]);
    }
}
