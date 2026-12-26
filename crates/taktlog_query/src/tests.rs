// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_query_executor/src/tests.rs. Licence: MIT OR Apache-2.0.
// The port removed: the telemetry store, the temporary directory (the object store is in memory), the shared testing executor (each test has its own), and the product text in the expected file limit error.
//
// The tests below the line "Tests that are not in upstream" are new.
use super::CreateQueryExecutorArgs;
use crate::QueryExecutorImpl;
use crate::system_tables::AllSystemSchemaTablesProvider;
use arrow::array::RecordBatch;
use datafusion::assert_batches_eq;
use datafusion::assert_batches_sorted_eq;
use datafusion::catalog::SchemaProvider;
use futures::TryStreamExt;
use influxdb3_cache::{
    distinct_cache::DistinctCacheProvider, last_cache::LastCacheProvider,
    parquet_cache::test_cached_obj_store_and_oracle,
};
use influxdb3_catalog::catalog::Catalog;
use influxdb3_internal_api::query_executor::{QueryExecutor, QueryExecutorError};
use influxdb3_shutdown::ShutdownManager;
use influxdb3_sys_events::SysEventStore;
use influxdb3_types::DatabaseName;
use influxdb3_wal::{Gen1Duration, WalConfig};
use influxdb3_write::{
    WriteBuffer,
    persister::Persister,
    write_buffer::{N_SNAPSHOTS_TO_LOAD_ON_START, WriteBufferImpl, WriteBufferImplArgs},
};
use iox_query::QueryDatabase;
use iox_query::exec::{DedicatedExecutor, Executor, ExecutorConfig, PerQueryMemoryPoolConfig};
use iox_query::query_log::QueryLog;
use iox_time::{MockProvider, Time, TimeProvider};
use metric::Registry;
use object_store::{ObjectStore, memory::InMemory};
use parquet_file::storage::{ParquetStorage, StorageId};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

/// The largest permitted value for `max_concurrent_queries`.
///
/// Upstream keeps this value in the crate `cli_types`.
const QUERY_CONCURRENCY_LIMIT_MAX: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// Makes the DataFusion runtime for one test.
///
/// Upstream uses `DedicatedExecutor::new_testing()` here. That executor is one static value for
/// the process. It does its IO on the tokio runtime of the first test that uses it. Upstream
/// runs each test in its own process. `cargo test` runs all tests in one process. Thus each test
/// here gets its own executor with the same runtime configuration.
fn make_dedicated_executor(metrics: Arc<Registry>) -> DedicatedExecutor {
    let mut runtime_builder = tokio::runtime::Builder::new_current_thread();
    // Only the timer is on. IO must not run on the DataFusion runtime.
    runtime_builder.enable_time();
    DedicatedExecutor::builder("testing", runtime_builder, metrics)
        .shutdown_timeout(Duration::from_secs(5))
        .build()
}

pub(crate) fn make_exec(object_store: Arc<dyn ObjectStore>) -> Arc<Executor> {
    let metrics = Arc::new(metric::Registry::default());

    let parquet_store = ParquetStorage::new(
        Arc::clone(&object_store),
        StorageId::from("test_exec_storage"),
    );

    // Register the object store with both the StorageId and the URL used by DataSourceExecInput
    let mut object_stores = vec![(parquet_store.id(), Arc::clone(parquet_store.object_store()))];
    // Also register with the URL scheme that DataSourceExecInput uses
    object_stores.push((StorageId::from("influxdb3"), Arc::clone(&object_store)));

    Arc::new(Executor::new_with_config_and_executor(
        ExecutorConfig {
            target_query_partitions: NonZeroUsize::new(1).unwrap(),
            object_stores: object_stores.into_iter().collect(),
            metric_registry: Arc::clone(&metrics),
            // Default to 1gb
            mem_pool_size: 1024 * 1024 * 1024, // 1024 (b/kb) * 1024 (kb/mb) * 1024 (mb/gb)
            per_query_mem_pool_config: PerQueryMemoryPoolConfig::Disabled,
            heap_memory_limit: None,
        },
        make_dedicated_executor(metrics),
    ))
}

pub(crate) async fn setup(
    query_file_limit: Option<usize>,
    started_with_auth: bool,
) -> (
    Arc<dyn WriteBuffer>,
    QueryExecutorImpl,
    Arc<MockProvider>,
    Arc<SysEventStore>,
) {
    setup_with_query_limit(
        query_file_limit,
        started_with_auth,
        QUERY_CONCURRENCY_LIMIT_MAX,
    )
    .await
}

/// Does the same as [`setup`], with a limit for the number of concurrent queries.
pub(crate) async fn setup_with_query_limit(
    query_file_limit: Option<usize>,
    started_with_auth: bool,
    max_concurrent_queries: usize,
) -> (
    Arc<dyn WriteBuffer>,
    QueryExecutorImpl,
    Arc<MockProvider>,
    Arc<SysEventStore>,
) {
    // Set up QueryExecutor
    let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let time_provider = Arc::new(MockProvider::new(Time::from_timestamp_nanos(0)));
    let (object_store, parquet_cache) = test_cached_obj_store_and_oracle(
        object_store,
        Arc::clone(&time_provider) as _,
        Default::default(),
    );
    let persister = Arc::new(Persister::new(
        Arc::clone(&object_store),
        "test_host",
        Arc::clone(&time_provider) as _,
        None,
    ));
    let exec = make_exec(Arc::clone(&object_store));
    let node_id: Arc<str> = Arc::from("sample-host-id");
    let catalog = Catalog::new(
        node_id,
        Arc::clone(&object_store),
        Arc::clone(&time_provider) as _,
        Default::default(),
    )
    .await
    .unwrap();
    let shutdown = ShutdownManager::new_testing();
    let write_buffer_impl = WriteBufferImpl::new(WriteBufferImplArgs {
        persister,
        catalog: Arc::clone(&catalog),
        last_cache: LastCacheProvider::new_from_catalog(Arc::clone(&catalog))
            .await
            .unwrap(),
        distinct_cache: DistinctCacheProvider::new_from_catalog(
            Arc::<MockProvider>::clone(&time_provider),
            Arc::clone(&catalog),
        )
        .await
        .unwrap(),
        time_provider: Arc::<MockProvider>::clone(&time_provider),
        executor: Arc::clone(&exec),
        wal_config: WalConfig {
            gen1_duration: Gen1Duration::new_1m(),
            max_write_buffer_size: 100,
            flush_interval: Duration::from_millis(10),
            snapshot_size: 1,
            ..Default::default()
        },
        parquet_cache: Some(parquet_cache),
        metric_registry: Default::default(),
        snapshotted_wal_files_to_keep: 1,
        query_file_limit,
        n_snapshots_to_load_on_start: N_SNAPSHOTS_TO_LOAD_ON_START,
        shutdown: shutdown.register("test"),
        wal_replay_concurrency_limit: 1,
        parquet_snapshot_concurrency_limit: NonZeroUsize::new(10).unwrap(),
    })
    .await
    .unwrap();

    let sys_events_store = Arc::new(SysEventStore::new(Arc::<MockProvider>::clone(
        &time_provider,
    )));
    let write_buffer: Arc<dyn WriteBuffer> = write_buffer_impl;
    let metrics = Arc::new(Registry::new());
    let mut datafusion_config = HashMap::new();
    // NB: need to prevent iox_query from injecting a size hint. It currently does so using a
    // bit of a hack, and then strips it out with an additional object store layer. Instead of
    // adding the additional layer, we just avoid using the size hint with this configuration.
    datafusion_config.insert(
        "iox.hint_known_object_size_to_object_store".to_string(),
        false.to_string(),
    );
    let datafusion_config = Arc::new(datafusion_config);
    let query_executor = QueryExecutorImpl::new(CreateQueryExecutorArgs {
        catalog: write_buffer.catalog(),
        write_buffer: Arc::clone(&write_buffer),
        exec,
        metrics,
        datafusion_config,
        query_log_size: 10,
        sys_events_store: Arc::clone(&sys_events_store),
        started_with_auth,
        time_provider: Arc::clone(&time_provider) as _,
        max_concurrent_queries,
    });

    (
        write_buffer,
        query_executor,
        time_provider,
        sys_events_store,
    )
}

#[test_log::test(tokio::test)]
async fn system_parquet_files_success() {
    let (write_buffer, query_executor, time_provider, _) = setup(None, true).await;
    // Perform some writes to multiple tables
    let db_name = "test_db";
    // perform writes over time to generate WAL files and some snapshots
    // the time provider is bumped to trick the system into persisting files:
    for i in 0..10 {
        let time = i * 10;
        let _ = write_buffer
            .write_lp(
                DatabaseName::new(db_name).unwrap(),
                "\
            cpu,host=a,region=us-east usage=250\n\
            mem,host=a,region=us-east usage=150000\n\
            ",
                Time::from_timestamp_nanos(time),
                false,
                influxdb3_write::Precision::Nanosecond,
                false,
            )
            .await
            .unwrap();

        time_provider.set(Time::from_timestamp(time + 1, 0).unwrap());
    }

    // bump time again and sleep briefly to ensure time to persist things
    time_provider.set(Time::from_timestamp(20, 0).unwrap());
    tokio::time::sleep(Duration::from_millis(500)).await;

    struct TestCase<'a> {
        query: &'a str,
        expected: &'a [&'a str],
    }

    let test_cases = [
        TestCase {
            query: "\
                SELECT table_name, size_bytes, row_count, min_time, max_time \
                FROM system.parquet_files \
                WHERE table_name = 'cpu'",
            expected: &[
                "+------------+------------+-----------+----------+----------+",
                "| table_name | size_bytes | row_count | min_time | max_time |",
                "+------------+------------+-----------+----------+----------+",
                "| cpu        | 2139       | 3         | 0        | 20       |",
                "| cpu        | 2139       | 3         | 30       | 50       |",
                "| cpu        | 2139       | 3         | 60       | 80       |",
                "+------------+------------+-----------+----------+----------+",
            ],
        },
        TestCase {
            query: "\
                SELECT table_name, size_bytes, row_count, min_time, max_time \
                FROM system.parquet_files \
                WHERE table_name = 'mem'",
            expected: &[
                "+------------+------------+-----------+----------+----------+",
                "| table_name | size_bytes | row_count | min_time | max_time |",
                "+------------+------------+-----------+----------+----------+",
                "| mem        | 2139       | 3         | 0        | 20       |",
                "| mem        | 2139       | 3         | 30       | 50       |",
                "| mem        | 2139       | 3         | 60       | 80       |",
                "+------------+------------+-----------+----------+----------+",
            ],
        },
        TestCase {
            query: "\
                SELECT table_name, size_bytes, row_count, min_time, max_time \
                FROM system.parquet_files",
            expected: &[
                "+------------+------------+-----------+----------+----------+",
                "| table_name | size_bytes | row_count | min_time | max_time |",
                "+------------+------------+-----------+----------+----------+",
                "| cpu        | 2139       | 3         | 0        | 20       |",
                "| cpu        | 2139       | 3         | 30       | 50       |",
                "| cpu        | 2139       | 3         | 60       | 80       |",
                "| mem        | 2139       | 3         | 0        | 20       |",
                "| mem        | 2139       | 3         | 30       | 50       |",
                "| mem        | 2139       | 3         | 60       | 80       |",
                "+------------+------------+-----------+----------+----------+",
            ],
        },
        TestCase {
            query: "\
                SELECT table_name, size_bytes, row_count, min_time, max_time \
                FROM system.parquet_files \
                LIMIT 4",
            expected: &[
                "+------------+------------+-----------+----------+----------+",
                "| table_name | size_bytes | row_count | min_time | max_time |",
                "+------------+------------+-----------+----------+----------+",
                "| cpu        | 2139       | 3         | 0        | 20       |",
                "| cpu        | 2139       | 3         | 30       | 50       |",
                "| cpu        | 2139       | 3         | 60       | 80       |",
                "| mem        | 2139       | 3         | 60       | 80       |",
                "+------------+------------+-----------+----------+----------+",
            ],
        },
    ];

    for t in test_cases {
        let batch_stream = query_executor
            .query_sql(db_name, t.query, None, None, None)
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = batch_stream.try_collect().await.unwrap();
        assert_batches_sorted_eq!(t.expected, &batches);
    }
}

/// Asserts that the error is the file limit error of the upstream write buffer.
///
/// The upstream message continues with product text. The test compares only the first sentence.
fn assert_file_limit_error(err: QueryExecutorError, file_count: usize) {
    let message = err.to_string();
    let expected = format!(
        "error while planning query: External error: Query would scan {file_count} Parquet \
         files, exceeding the file limit."
    );
    assert!(
        message.starts_with(&expected),
        "unexpected error message: {message}"
    );
}

#[test_log::test(tokio::test)]
async fn query_file_limits_default() {
    let (write_buffer, query_executor, time_provider, _) = setup(None, true).await;
    // Perform some writes to multiple tables
    let db_name = "test_db";
    // perform writes over time to generate WAL files and some snapshots
    // the time provider is bumped to trick the system into persisting files:
    for i in 0..1298 {
        let time = i * 10;
        let _ = write_buffer
            .write_lp(
                DatabaseName::new(db_name).unwrap(),
                "\
            cpu,host=a,region=us-east usage=250\n\
            mem,host=a,region=us-east usage=150000\n\
            ",
                Time::from_timestamp_nanos(time),
                false,
                influxdb3_write::Precision::Nanosecond,
                false,
            )
            .await
            .unwrap();

        time_provider.set(Time::from_timestamp(time + 1, 0).unwrap());
    }

    // bump time again and sleep briefly to ensure time to persist things
    time_provider.set(Time::from_timestamp(20, 0).unwrap());
    tokio::time::sleep(Duration::from_millis(500)).await;

    struct TestCase<'a> {
        query: &'a str,
        expected: &'a [&'a str],
    }

    let test_cases = [
        TestCase {
            query: "\
                SELECT COUNT(*) \
                FROM system.parquet_files \
                WHERE table_name = 'cpu'",
            expected: &[
                "+----------+",
                "| count(*) |",
                "+----------+",
                "| 432      |",
                "+----------+",
            ],
        },
        TestCase {
            query: "\
                SELECT Count(host) \
                FROM cpu",
            expected: &[
                "+-----------------+",
                "| count(cpu.host) |",
                "+-----------------+",
                "| 1298            |",
                "+-----------------+",
            ],
        },
    ];

    for t in test_cases {
        let batch_stream = query_executor
            .query_sql(db_name, t.query, None, None, None)
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = batch_stream.try_collect().await.unwrap();
        assert_batches_sorted_eq!(t.expected, &batches);
    }

    // put us over the parquet limit
    let time = 12990;
    let _ = write_buffer
        .write_lp(
            DatabaseName::new(db_name).unwrap(),
            "\
            cpu,host=a,region=us-east usage=250\n\
            mem,host=a,region=us-east usage=150000\n\
            ",
            Time::from_timestamp_nanos(time),
            false,
            influxdb3_write::Precision::Nanosecond,
            false,
        )
        .await
        .unwrap();

    time_provider.set(Time::from_timestamp(time + 1, 0).unwrap());

    // bump time again and sleep briefly to ensure time to persist things
    time_provider.set(Time::from_timestamp(20, 0).unwrap());
    tokio::time::sleep(Duration::from_millis(500)).await;

    match query_executor
        .query_sql(db_name, "SELECT COUNT(host) FROM CPU", None, None, None)
        .await
    {
        Ok(_) => panic!("expected to exceed parquet file limit, yet query succeeded"),
        Err(err) => assert_file_limit_error(err, 432),
    }

    // Make sure if we specify a smaller time range that queries will still work
    query_executor
        .query_sql(
            db_name,
            "SELECT COUNT(host) FROM CPU WHERE time < '1970-01-01T00:00:00.000000010Z'",
            None,
            None,
            None,
        )
        .await
        .unwrap();
}

#[test_log::test(tokio::test)]
async fn query_file_limits_configured() {
    let (write_buffer, query_executor, time_provider, _) = setup(Some(3), true).await;
    // Perform some writes to multiple tables
    let db_name = "test_db";
    // perform writes over time to generate WAL files and some snapshots
    // the time provider is bumped to trick the system into persisting files:
    for i in 0..11 {
        let time = i * 10;
        let _ = write_buffer
            .write_lp(
                DatabaseName::new(db_name).unwrap(),
                "\
            cpu,host=a,region=us-east usage=250\n\
            mem,host=a,region=us-east usage=150000\n\
            ",
                Time::from_timestamp_nanos(time),
                false,
                influxdb3_write::Precision::Nanosecond,
                false,
            )
            .await
            .unwrap();

        time_provider.set(Time::from_timestamp(time + 1, 0).unwrap());
    }

    // bump time again and sleep briefly to ensure time to persist things
    time_provider.set(Time::from_timestamp(20, 0).unwrap());
    tokio::time::sleep(Duration::from_millis(500)).await;

    struct TestCase<'a> {
        query: &'a str,
        expected: &'a [&'a str],
    }

    let test_cases = [
        TestCase {
            query: "\
                SELECT COUNT(*) \
                FROM system.parquet_files \
                WHERE table_name = 'cpu'",
            expected: &[
                "+----------+",
                "| count(*) |",
                "+----------+",
                "| 3        |",
                "+----------+",
            ],
        },
        TestCase {
            query: "\
                SELECT Count(host) \
                FROM cpu",
            expected: &[
                "+-----------------+",
                "| count(cpu.host) |",
                "+-----------------+",
                "| 11              |",
                "+-----------------+",
            ],
        },
    ];

    for t in test_cases {
        let batch_stream = query_executor
            .query_sql(db_name, t.query, None, None, None)
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = batch_stream.try_collect().await.unwrap();
        assert_batches_sorted_eq!(t.expected, &batches);
    }

    // put us over the parquet limit
    let time = 120;
    let _ = write_buffer
        .write_lp(
            DatabaseName::new(db_name).unwrap(),
            "\
            cpu,host=a,region=us-east usage=250\n\
            mem,host=a,region=us-east usage=150000\n\
            ",
            Time::from_timestamp_nanos(time),
            false,
            influxdb3_write::Precision::Nanosecond,
            false,
        )
        .await
        .unwrap();

    time_provider.set(Time::from_timestamp(time + 1, 0).unwrap());

    // bump time again and sleep briefly to ensure time to persist things
    time_provider.set(Time::from_timestamp(20, 0).unwrap());
    tokio::time::sleep(Duration::from_millis(500)).await;

    match query_executor
        .query_sql(db_name, "SELECT COUNT(host) FROM CPU", None, None, None)
        .await
    {
        Ok(_) => panic!("expected to exceed parquet file limit, yet query succeeded"),
        Err(err) => assert_file_limit_error(err, 3),
    }

    // Make sure if we specify a smaller time range that queries will still work
    query_executor
        .query_sql(
            db_name,
            "SELECT COUNT(host) FROM CPU WHERE time < '1970-01-01T00:00:00.000000010Z'",
            None,
            None,
            None,
        )
        .await
        .unwrap();
}

#[test_log::test(tokio::test)]
async fn test_token_permissions_sys_table_query_wrong_db_name() {
    let (write_buffer, query_exec, _, _) = setup(None, true).await;
    write_buffer
        .write_lp(
            DatabaseName::new("foo").unwrap(),
            "\
        cpu,host=a,region=us-east usage=250\n\
        mem,host=a,region=us-east usage=150000\n\
        ",
            Time::from_timestamp_nanos(100),
            false,
            influxdb3_write::Precision::Nanosecond,
            false,
        )
        .await
        .unwrap();

    // create an admin token
    write_buffer
        .catalog()
        .create_admin_token(false)
        .await
        .unwrap();

    let query = "select token_id, name, created_at, expiry, permissions, description, created_by_token_id, updated_at, updated_by_token_id FROM system.tokens";

    let stream = query_exec
        // `foo` is present but `system.tokens` is only available in `_internal` db
        .query_sql("foo", query, None, None, None)
        .await;
    assert!(stream.is_err());
}

#[test_log::test(tokio::test)]
async fn test_token_permissions_sys_table_query_with_admin_token() {
    let (write_buffer, query_exec, _, _) = setup(None, true).await;

    // create an admin token
    write_buffer
        .catalog()
        .create_admin_token(false)
        .await
        .unwrap();

    let query = "select token_id, name, created_at, expiry, permissions, description, created_by_token_id, updated_at, updated_by_token_id FROM system.tokens";

    let stream = query_exec
        .query_sql("_internal", query, None, None, None)
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_batches_sorted_eq!(
        [
            "+----------+--------+---------------------+--------+-------------+-------------+---------------------+------------+---------------------+",
            "| token_id | name   | created_at          | expiry | permissions | description | created_by_token_id | updated_at | updated_by_token_id |",
            "+----------+--------+---------------------+--------+-------------+-------------+---------------------+------------+---------------------+",
            "| 0        | _admin | 1970-01-01T00:00:00 |        | *:*:*       |             |                     |            |                     |",
            "+----------+--------+---------------------+--------+-------------+-------------+---------------------+------------+---------------------+",
        ],
        &batches
    );
}

#[test_log::test(tokio::test)]
async fn test_token_permissions_sys_table_query_with_auth() {
    let (write_buffer, query_exec, _, _) = setup(None, true).await;

    // create an admin token
    write_buffer
        .catalog()
        .create_admin_token(false)
        .await
        .unwrap();

    let query = "select * FROM system.tokens";

    let stream = query_exec
        .query_sql("_internal", query, None, None, None)
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    // schema should contain hash when started with auth
    for batch in batches {
        assert!(
            batch
                .schema()
                .fields
                .iter()
                .any(|field| field.name() == "hash")
        );
    }
}

#[test_log::test(tokio::test)]
async fn test_token_permissions_sys_table_query_without_auth() {
    let (write_buffer, query_exec, _, _) = setup(None, false).await;

    // create an admin token
    write_buffer
        .catalog()
        .create_admin_token(false)
        .await
        .unwrap();

    let query = "select * FROM system.tokens";

    let stream = query_exec
        .query_sql("_internal", query, None, None, None)
        .await
        .unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    // schema should _not_ contain hash when started without auth
    for batch in batches {
        assert!(
            !batch
                .schema()
                .fields
                .iter()
                .any(|field| field.name() == "hash")
        );
    }
}

#[test_log::test(tokio::test)]
async fn test_influxql_time_filter_double_group_by() {
    use influxdb3_write::test_helpers::do_write;
    use iox_query_influxql_rewrite as rewrite;

    let (wb, qe, tp, ..) = setup(None, false).await;
    do_write(wb.as_ref(), "test_db", "test_table,t1=a val=1", tp.now()).await;

    for (query_str, expected) in [
        (
            "select * from test_table where time < 1337ms",
            vec![
                "+------------------+---------------------+----+-----+",
                "| iox::measurement | time                | t1 | val |",
                "+------------------+---------------------+----+-----+",
                "| test_table       | 1970-01-01T00:00:00 | a  | 1.0 |",
                "+------------------+---------------------+----+-----+",
            ],
        ),
        (
            "select sum(val) from test_table where time < 1337ms group by time(1d)",
            vec![
                "+------------------+---------------------+-----+",
                "| iox::measurement | time                | sum |",
                "+------------------+---------------------+-----+",
                "| test_table       | 1970-01-01T00:00:00 | 1.0 |",
                "+------------------+---------------------+-----+",
            ],
        ),
        (
            "\
            select \
                sum(a)/sum(b) as foo \
            from (\
                select \
                    sum(val) as a, \
                    last(val) as b, \
                    time \
                from test_table \
                where time >= 0ms \
                    and time <= 1337 \
                group by time(1d)\
            ) group by time(1d)\
            limit 1", // NB(tjh): add a limit because otherwise the result is massive
            vec![
                "+------------------+---------------------+-----+",
                "| iox::measurement | time                | foo |",
                "+------------------+---------------------+-----+",
                "| test_table       | 1970-01-01T00:00:00 | 1.0 |",
                "+------------------+---------------------+-----+",
            ],
        ),
    ] {
        let statement = rewrite::parse_statements(query_str)
            .unwrap()
            .pop()
            .unwrap()
            .to_statement();
        let stream = qe
            .query_influxql("test_db", query_str, statement, None, None, None)
            .await
            .expect("query should work");
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_batches_sorted_eq!(expected, &batches);
    }
}

/// A gen1 window persisted across two snapshots leaves two files with the same chunk time. An
/// overwrite in the later file must win deduplication over the value in the earlier one.
#[test_log::test(tokio::test)]
async fn overwrite_in_a_later_gen1_file_wins() {
    let (write_buffer, query_executor, _, _) = setup(None, true).await;
    let db_name = "test_db";
    // Each write is its own WAL file, and every third file snapshots, so the first three and
    // last three writes persist as two files in the same 1m gen1 window.
    for (usage, seconds) in [(1, 5), (1, 10), (1, 15), (2, 10), (1, 20), (1, 25)] {
        write_buffer
            .write_lp(
                DatabaseName::new(db_name).unwrap(),
                &format!("cpu,host=a usage={usage} {seconds}"),
                Time::from_timestamp_nanos(0),
                false,
                influxdb3_write::Precision::Second,
                false,
            )
            .await
            .unwrap();
    }

    let files_persisted = || async {
        let batches: Vec<RecordBatch> = query_executor
            .query_sql(
                db_name,
                "SELECT COUNT(*) AS n FROM system.parquet_files WHERE table_name = 'cpu'",
                None,
                None,
                None,
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        arrow::util::pretty::pretty_format_batches(&batches)
            .unwrap()
            .to_string()
            .contains("| 2 |")
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while !files_persisted().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both snapshots should persist a file");

    let batches: Vec<RecordBatch> = query_executor
        .query_sql(db_name, "SELECT time, usage FROM cpu", None, None, None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_batches_sorted_eq!(
        [
            "+---------------------+-------+",
            "| time                | usage |",
            "+---------------------+-------+",
            "| 1970-01-01T00:00:05 | 1.0   |",
            "| 1970-01-01T00:00:10 | 2.0   |",
            "| 1970-01-01T00:00:15 | 1.0   |",
            "| 1970-01-01T00:00:20 | 1.0   |",
            "| 1970-01-01T00:00:25 | 1.0   |",
            "+---------------------+-------+",
        ],
        &batches
    );
}

// Tests that are not in upstream.

/// Writes line protocol with timestamps in nanoseconds.
async fn write_lp(write_buffer: &dyn WriteBuffer, db_name: &str, lp: &str) {
    write_buffer
        .write_lp(
            DatabaseName::new(db_name.to_owned()).unwrap(),
            lp,
            Time::from_timestamp_nanos(0),
            false,
            influxdb3_write::Precision::Nanosecond,
            false,
        )
        .await
        .unwrap();
}

/// Runs a SQL query and collects all record batches.
async fn run_sql(
    query_executor: &QueryExecutorImpl,
    db_name: &str,
    query: &str,
) -> Vec<RecordBatch> {
    query_executor
        .query_sql(db_name, query, None, None, None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

/// Parses one InfluxQL statement, runs it and collects all record batches.
async fn run_influxql(
    query_executor: &QueryExecutorImpl,
    db_name: &str,
    query: &str,
) -> Vec<RecordBatch> {
    let statement = iox_query_influxql_rewrite::parse_statements(query)
        .unwrap()
        .pop()
        .unwrap()
        .to_statement();
    query_executor
        .query_influxql(db_name, query, statement, None, None, None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

#[test_log::test(tokio::test)]
async fn sql_query_reads_back_line_protocol() {
    let (write_buffer, query_executor, _, _) = setup(None, false).await;
    write_lp(
        write_buffer.as_ref(),
        "test_db",
        "cpu,host=a usage=1.5 1000000000\n\
         cpu,host=b usage=2.5 2000000000\n\
         cpu,host=a usage=3.5 3000000000\n",
    )
    .await;

    let batches = run_sql(
        &query_executor,
        "test_db",
        "SELECT host, time, usage FROM cpu ORDER BY time",
    )
    .await;
    assert_batches_eq!(
        [
            "+------+---------------------+-------+",
            "| host | time                | usage |",
            "+------+---------------------+-------+",
            "| a    | 1970-01-01T00:00:01 | 1.5   |",
            "| b    | 1970-01-01T00:00:02 | 2.5   |",
            "| a    | 1970-01-01T00:00:03 | 3.5   |",
            "+------+---------------------+-------+",
        ],
        &batches
    );

    let batches = run_sql(
        &query_executor,
        "test_db",
        "SELECT host, SUM(usage) AS total FROM cpu WHERE time >= '1970-01-01T00:00:02Z' \
         GROUP BY host ORDER BY host",
    )
    .await;
    assert_batches_eq!(
        [
            "+------+-------+",
            "| host | total |",
            "+------+-------+",
            "| a    | 3.5   |",
            "| b    | 2.5   |",
            "+------+-------+",
        ],
        &batches
    );
}

#[test_log::test(tokio::test)]
async fn influxql_query_reads_back_line_protocol() {
    let (write_buffer, query_executor, _, _) = setup(None, false).await;
    write_lp(
        write_buffer.as_ref(),
        "test_db",
        "cpu,host=a usage=1.5 1000000000\n\
         cpu,host=b usage=2.5 2000000000\n",
    )
    .await;

    let batches = run_influxql(
        &query_executor,
        "test_db",
        "SELECT usage FROM cpu WHERE host = 'b'",
    )
    .await;
    assert_batches_eq!(
        [
            "+------------------+---------------------+-------+",
            "| iox::measurement | time                | usage |",
            "+------------------+---------------------+-------+",
            "| cpu              | 1970-01-01T00:00:02 | 2.5   |",
            "+------------------+---------------------+-------+",
        ],
        &batches
    );

    let batches = run_influxql(&query_executor, "test_db", "SHOW MEASUREMENTS").await;
    assert_batches_eq!(
        [
            "+------------------+------+",
            "| iox::measurement | name |",
            "+------------------+------+",
            "| measurements     | cpu  |",
            "+------------------+------+",
        ],
        &batches
    );
}

#[test_log::test(tokio::test)]
async fn unknown_database_is_an_error() {
    let (_write_buffer, query_executor, _, _) = setup(None, false).await;

    let err = query_executor
        .query_sql("no_such_db", "SELECT 1", None, None, None)
        .await
        .err()
        .expect("the database does not exist");
    assert!(
        matches!(&err, QueryExecutorError::DatabaseNotFound { db_name } if db_name == "no_such_db"),
        "unexpected error: {err:?}"
    );

    let err = query_executor
        .show_retention_policies(Some("no_such_db"), None)
        .await
        .err()
        .expect("the database does not exist");
    assert!(
        matches!(&err, QueryExecutorError::DatabaseNotFound { db_name } if db_name == "no_such_db"),
        "unexpected error: {err:?}"
    );
}

#[test_log::test(tokio::test)]
async fn show_databases_and_retention_policies() {
    let (write_buffer, query_executor, _, _) = setup(None, false).await;
    write_lp(write_buffer.as_ref(), "foo", "cpu,host=a usage=1 10").await;
    write_lp(write_buffer.as_ref(), "bar/weekly", "cpu,host=a usage=1 10").await;

    let batches: Vec<RecordBatch> = query_executor
        .show_databases(false)
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_batches_eq!(
        [
            "+---------------+",
            "| iox::database |",
            "+---------------+",
            "| _internal     |",
            "| bar/weekly    |",
            "| foo           |",
            "+---------------+",
        ],
        &batches
    );

    let batches: Vec<RecordBatch> = query_executor
        .show_databases(true)
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_batches_eq!(
        [
            "+---------------+---------+",
            "| iox::database | deleted |",
            "+---------------+---------+",
            "| _internal     | false   |",
            "| bar/weekly    | false   |",
            "| foo           | false   |",
            "+---------------+---------+",
        ],
        &batches
    );

    // The internal database has a retention period of seven days.
    let batches: Vec<RecordBatch> = query_executor
        .show_retention_policies(None, None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_batches_eq!(
        [
            "+---------------+---------+----------+",
            "| iox::database | name    | duration |",
            "+---------------+---------+----------+",
            "| _internal     | autogen | 168h0m0s |",
            "| bar           | weekly  | 0s       |",
            "| foo           | autogen | 0s       |",
            "+---------------+---------+----------+",
        ],
        &batches
    );

    let batches: Vec<RecordBatch> = query_executor
        .show_retention_policies(Some("foo"), None)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_batches_eq!(
        [
            "+---------------+---------+----------+",
            "| iox::database | name    | duration |",
            "+---------------+---------+----------+",
            "| foo           | autogen | 0s       |",
            "+---------------+---------+----------+",
        ],
        &batches
    );
}

#[test_log::test(tokio::test)]
async fn system_queries_table_lists_queries() {
    let (write_buffer, query_executor, _, _) = setup(None, false).await;
    write_lp(write_buffer.as_ref(), "test_db", "cpu,host=a usage=1 10").await;

    run_sql(&query_executor, "test_db", "SELECT * FROM cpu").await;
    run_influxql(&query_executor, "test_db", "SELECT usage FROM cpu").await;
    // A query that fails in the planner is also in the log.
    query_executor
        .query_sql("test_db", "SELECT * FROM no_such_table", None, None, None)
        .await
        .err()
        .expect("the table does not exist");

    let batches = run_sql(
        &query_executor,
        "test_db",
        "SELECT query_type, query_text, phase, success FROM system.queries \
         WHERE query_text NOT LIKE '%system.queries%' ORDER BY issue_time, query_type",
    )
    .await;
    assert_batches_sorted_eq!(
        [
            "+------------+-----------------------------+---------+---------+",
            "| query_type | query_text                  | phase   | success |",
            "+------------+-----------------------------+---------+---------+",
            "| influxql   | SELECT usage FROM cpu       | success | true    |",
            "| sql        | SELECT * FROM cpu           | success | true    |",
            "| sql        | SELECT * FROM no_such_table | fail    | false   |",
            "+------------+-----------------------------+---------+---------+",
        ],
        &batches
    );

    // The query log of the `QueryDatabase` trait has the same entries, and the query above.
    assert_eq!(query_executor.query_log().entries.len(), 4);
}

#[test_log::test(tokio::test)]
async fn system_tables_of_the_internal_database() {
    let (write_buffer, query_executor, _, _) = setup(None, false).await;
    write_lp(
        write_buffer.as_ref(),
        "test_db",
        "cpu,host=a usage=1,ok=true 10",
    )
    .await;

    let batches = run_sql(
        &query_executor,
        "_internal",
        "SELECT database_name, deleted FROM system.databases ORDER BY database_name",
    )
    .await;
    assert_batches_eq!(
        [
            "+---------------+---------+",
            "| database_name | deleted |",
            "+---------------+---------+",
            "| _internal     | false   |",
            "| test_db       | false   |",
            "+---------------+---------+",
        ],
        &batches
    );

    let batches = run_sql(
        &query_executor,
        "_internal",
        "SELECT database_name, table_name, column_count, series_key_columns FROM system.tables \
         WHERE database_name = 'test_db'",
    )
    .await;
    assert_batches_eq!(
        [
            "+---------------+------------+--------------+--------------------+",
            "| database_name | table_name | column_count | series_key_columns |",
            "+---------------+------------+--------------+--------------------+",
            "| test_db       | cpu        | 4            | host               |",
            "+---------------+------------+--------------+--------------------+",
        ],
        &batches
    );

    let batches = run_sql(
        &query_executor,
        "test_db",
        "SELECT measurement, key, data_type FROM system.influxql_schema ORDER BY key",
    )
    .await;
    assert_batches_eq!(
        [
            "+-------------+-------+-----------+",
            "| measurement | key   | data_type |",
            "+-------------+-------+-----------+",
            "| cpu         | host  | tag       |",
            "| cpu         | ok    | boolean   |",
            "| cpu         | time  | time      |",
            "| cpu         | usage | float     |",
            "+-------------+-------+-----------+",
        ],
        &batches
    );
}

#[test_log::test(tokio::test)]
async fn system_schema_has_no_plugin_tables() {
    let (write_buffer, query_executor, time_provider, _) = setup(None, false).await;
    write_lp(write_buffer.as_ref(), "test_db", "cpu,host=a usage=1 10").await;
    let catalog = write_buffer.catalog();
    let query_log = Arc::new(QueryLog::new(
        10,
        Arc::clone(&time_provider) as _,
        &Registry::new(),
        None,
    ));

    let user_db = AllSystemSchemaTablesProvider::new(
        catalog.db_schema("test_db").unwrap(),
        Arc::clone(&query_log),
        Arc::clone(&write_buffer),
        Arc::clone(&catalog),
        false,
    );
    assert_eq!(
        user_db.table_names(),
        [
            "distinct_caches",
            "influxql_schema",
            "last_caches",
            "parquet_files",
            "queries",
        ]
    );

    let internal_db = AllSystemSchemaTablesProvider::new(
        catalog.db_schema("_internal").unwrap(),
        query_log,
        Arc::clone(&write_buffer),
        Arc::clone(&catalog),
        false,
    );
    assert_eq!(
        internal_db.table_names(),
        [
            "databases",
            "distinct_caches",
            "generation_durations",
            "influxql_schema",
            "last_caches",
            "parquet_files",
            "queries",
            "tables",
            "tokens",
        ]
    );

    for table in [
        "plugin_files",
        "processing_engine_triggers",
        "processing_engine_trigger_arguments",
        "processing_engine_logs",
    ] {
        assert!(!internal_db.table_exist(table));
        let err = query_executor
            .query_sql(
                "_internal",
                &format!("SELECT * FROM system.{table}"),
                None,
                None,
                None,
            )
            .await
            .err()
            .expect("the table does not exist");
        assert!(
            matches!(err, QueryExecutorError::QueryPlanning(_)),
            "unexpected error: {err:?}"
        );
    }
}

#[test_log::test(tokio::test)]
async fn execution_semaphore_limits_concurrent_queries() {
    let (_write_buffer, query_executor, _, _) = setup_with_query_limit(None, false, 1).await;

    let first = query_executor.acquire_execution_semaphore(None).await;
    // The only permit is in use. A second request must wait.
    let second = tokio::time::timeout(
        Duration::from_millis(50),
        query_executor.acquire_execution_semaphore(None),
    )
    .await;
    assert!(second.is_err());

    drop(first);
    tokio::time::timeout(
        Duration::from_secs(5),
        query_executor.acquire_execution_semaphore(None),
    )
    .await
    .expect("the permit is free again");
}
