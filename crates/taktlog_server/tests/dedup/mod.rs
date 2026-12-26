// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_server/tests/lib.rs. Licence: MIT OR Apache-2.0.
// The port removed: the telemetry store, the shared testing executor, the snapshot files of the query plans. The port added: assertions on the operators of the query plans. The port moved the setup of the node to `tests/common/mod.rs`.
use taktlog_node::queries::Query;
use arrow_array::RecordBatch;
use datafusion::assert_batches_sorted_eq;
use influxdb3_types::DatabaseName;
use influxdb3_write::Precision;
use iox_time::Time;

use crate::common::TestNode;

/// Asserts that the operator `upper` is above the operator `lower` in a query plan.
///
/// Upstream compares the full plan with a snapshot file.
fn assert_plan_order(plan: &str, upper: &str, lower: &str) {
    let upper_at = plan
        .find(upper)
        .unwrap_or_else(|| panic!("the plan has no {upper}:\n{plan}"));
    let lower_at = plan
        .rfind(lower)
        .unwrap_or_else(|| panic!("the plan has no {lower}:\n{plan}"));
    assert!(upper_at < lower_at, "{upper} is not above {lower}:\n{plan}");
}

/// Test that when duplicates are written into the write buffer, the query results do not contain
/// duplicate rows
#[tokio::test]
async fn test_deduplicate_rows_in_write_buffer_memory() {
    let service = TestService::setup().await;

    // do the same writes every time:
    let writes = [
        TestWrite::lp("bar val=1", 1),
        TestWrite::lp("bar val=2", 2),
        TestWrite::lp("bar val=3", 3),
    ];

    // query results should always be the same:
    let expected = [
        "+---------------------+-----+",
        "| time                | val |",
        "+---------------------+-----+",
        "| 1970-01-01T00:00:01 | 1.0 |",
        "| 1970-01-01T00:00:02 | 2.0 |",
        "| 1970-01-01T00:00:03 | 3.0 |",
        "+---------------------+-----+",
    ];

    // do the writes several times:
    for _ in 0..5 {
        service.do_writes("foo", writes.clone()).await;
        let batches = service.query_sql("foo", "select * from bar").await;
        assert_batches_sorted_eq!(expected, &batches);
    }

    // check the explain plan:
    let batches = service.query_sql("foo", "explain select * from bar").await;
    let plan = arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    // checking that the DeduplicateExec is above the RecordBatchesExec in the query plan:
    assert_plan_order(&plan, "DeduplicateExec", "RecordBatchesExec");
}

/// Test that when duplicates are written into the write buffer, across snapshot points, i.e., so
/// that there are duplicate rows contained across multiple parquet files, the query results do not
/// contain duplicate rows
#[tokio::test]
async fn test_deduplicate_rows_in_write_buffer_parquet() {
    let service = TestService::setup().await;

    // do the same 3 writes every time:
    let writes = [
        TestWrite::lp("bar val=1", 1),
        TestWrite::lp("bar val=2", 2),
        TestWrite::lp("bar val=3", 3),
    ];

    // query result should always be the same:
    let expected = [
        "+---------------------+-----+",
        "| time                | val |",
        "+---------------------+-----+",
        "| 1970-01-01T00:00:01 | 1.0 |",
        "| 1970-01-01T00:00:02 | 2.0 |",
        "| 1970-01-01T00:00:03 | 3.0 |",
        "+---------------------+-----+",
    ];

    // do the writes and query several times:
    for _ in 1..5 {
        // write then wait for a snapshot to ensure parquet
        // is persisted:
        service.do_writes("foo", writes.clone()).await;
        service.0.flush().await;

        let batches = service.query_sql("foo", "select * from bar").await;
        assert_batches_sorted_eq!(expected, &batches);
    }

    // check the query plan to ensure that deduplication is taking place:
    let batches = service.query_sql("foo", "explain select * from bar").await;
    let plan = arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    // looking to see that the `DeduplicateExec` is above the `ParquetExec` to ensure data from
    // multiple parquet files is deduplicated:
    assert_plan_order(&plan, "DeduplicateExec", "DataSourceExec");
}

#[tokio::test]
async fn test_deduplicate_rows_in_write_buffer_both_memory_and_parquet() {
    let service = TestService::setup().await;

    service
        .do_writes(
            "foo",
            [
                TestWrite::lp("bar value=false", 1),
                TestWrite::lp("bar value=false", 2),
                TestWrite::lp("bar value=false", 3),
            ],
        )
        .await;

    service.0.flush().await;

    let batches = service.query_sql("foo", "select * from bar").await;
    assert_batches_sorted_eq!(
        [
            "+---------------------+-------+",
            "| time                | value |",
            "+---------------------+-------+",
            "| 1970-01-01T00:00:01 | false |", // note that this is `false`
            "| 1970-01-01T00:00:02 | false |",
            "| 1970-01-01T00:00:03 | false |",
            "+---------------------+-------+",
        ],
        &batches
    );

    // write a duplicate row, but don't trigger a snapshot, so subsequent query will be served
    // by chunks in both memory buffer and persisted parquet; this also flips the `value` to `true`
    // to show that the most recent written line appears in the query result:
    service
        .do_writes("foo", [TestWrite::lp("bar value=true", 1)])
        .await;

    let batches = service.query_sql("foo", "select * from bar").await;
    assert_batches_sorted_eq!(
        [
            "+---------------------+-------+",
            "| time                | value |",
            "+---------------------+-------+",
            "| 1970-01-01T00:00:01 | true  |", // note that this is now `true`
            "| 1970-01-01T00:00:02 | false |",
            "| 1970-01-01T00:00:03 | false |",
            "+---------------------+-------+",
        ],
        &batches
    );

    let batches = service.query_sql("foo", "explain select * from bar").await;
    // There should be a union of a ParquetExec and RecordBatchesExec that feeds into a
    // DeduplicateExec in the query plan, i.e., there is both in-memory buffer chunks and persisted
    // parquet chunks:
    let plan = arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    assert_plan_order(&plan, "DeduplicateExec", "UnionExec");
    assert_plan_order(&plan, "UnionExec", "RecordBatchesExec");
    assert_plan_order(&plan, "UnionExec", "DataSourceExec");
}

struct TestService(TestNode);

impl TestService {
    async fn setup() -> Self {
        Self(TestNode::new(0, false).await)
    }
}

#[derive(Clone)]
struct TestWrite<LP> {
    lp: LP,
    time_seconds: i64,
}

impl<LP> TestWrite<LP>
where
    LP: AsRef<str>,
{
    fn lp(lp: LP, time_seconds: i64) -> Self {
        Self { lp, time_seconds }
    }
}

impl TestService {
    async fn do_writes<LP: AsRef<str>>(
        &self,
        db: &'static str,
        writes: impl IntoIterator<Item = TestWrite<LP>>,
    ) {
        for w in writes {
            self.0
                .write_buffer
                .write_lp(
                    DatabaseName::new(db).unwrap(),
                    w.lp.as_ref(),
                    Time::from_timestamp_nanos(w.time_seconds * 1_000_000_000),
                    false,
                    Precision::Nanosecond,
                    false,
                )
                .await
                .unwrap();
        }
    }

    async fn query_sql(&self, db: &str, query: &str) -> Vec<RecordBatch> {
        let rows = self.0.node.queries.query(Query::sql(db, query)).await;
        rows.unwrap().collect().await.unwrap()
    }
}
