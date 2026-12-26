//! The data source of the query engine, and the executor.
//!
//! A query gets the rows of a table from the generations in the buffer and from the files. It
//! takes both under one lock, thus it sees a flush fully or not at all.

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use async_trait::async_trait;
use data_types::{ChunkId, ChunkOrder, PartitionHashId, PartitionKey, TimestampMinMax};
use datafusion::catalog::Session;
use datafusion::common::DataFusionError;
use datafusion::execution::object_store::ObjectStoreUrl;
use influxdb3_cache::distinct_cache::DistinctCacheProvider;
use influxdb3_cache::last_cache::LastCacheProvider;
use influxdb3_catalog::catalog::{Catalog, DatabaseSchema, TableDefinition};
use influxdb3_id::{DbId, ParquetFileId, TableId};
use influxdb3_types::DatabaseName;
use influxdb3_wal::Wal;
use influxdb3_write::chunk::BufferChunk;
use influxdb3_write::persister::DEFAULT_OBJECT_STORE_URL;
use influxdb3_write::write_buffer::table_buffer::{BufferedBatches, TableBuffer};
use influxdb3_write::write_buffer::{self, parquet_chunk_from_file};
use influxdb3_write::{
    BufferedWriteRequest, Bufferer, ChunkContainer, ChunkFilter, DistinctCacheManager,
    LastCacheManager, ParquetFile, PersistedSnapshotVersion, Precision, WriteBuffer,
};
use iox_query::QueryChunk;
use iox_query::chunk_statistics::{NoColumnRanges, create_chunk_statistics};
use iox_query::exec::{DedicatedExecutor, Executor, ExecutorConfig, PerQueryMemoryPoolConfig};
use iox_time::Time;
use metric::Registry;
use object_store::ObjectStore;
use parquet_file::storage::StorageId;
use tokio::sync::watch;

use crate::caches::Caches;
use crate::core::Core;
use crate::entry::{FileEntry, window_of_files};
use crate::no_wal::NoWal;
use crate::queries::Running;
use crate::settings::Limits;
use crate::write::{Lines, write};

/// The stack of a thread for queries. The parsers and the planner are recursive, and the limit of
/// the depth is for this size. The system uses real memory only for the part that is in use.
const STACK: usize = 128 << 20;

/// The threads for the queries and the exports.
pub fn threads(limits: &Limits) -> DedicatedExecutor {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime
        .worker_threads(limits.query_threads)
        .thread_stack_size(STACK)
        .enable_all();
    DedicatedExecutor::builder("query", runtime, Arc::new(Registry::new()))
        .shutdown_timeout(Duration::from_secs(5))
        .build()
}

/// An executor with its own memory limit. All executors use the same threads.
pub fn executor(
    threads: &DedicatedExecutor,
    store: &Arc<dyn ObjectStore>,
    limits: &Limits,
    bytes: usize,
) -> Arc<Executor> {
    Arc::new(Executor::new_with_config_and_executor(
        ExecutorConfig {
            target_query_partitions: NonZeroUsize::new(limits.query_threads)
                .unwrap_or(NonZeroUsize::MIN),
            object_stores: HashMap::from([(StorageId::from("influxdb3"), Arc::clone(store))]),
            // A registry has the metrics of only one memory pool.
            metric_registry: Arc::new(Registry::new()),
            mem_pool_size: bytes,
            per_query_mem_pool_config: PerQueryMemoryPoolConfig::Disabled,
            // The monitor of upstream calculates wrong values when two threads use it at the
            // same time. The module `queries` watches the memory of the process.
            heap_memory_limit: None,
        },
        threads.clone(),
    ))
}

/// The planner removes duplicates only between chunks with the same partition ID. Thus each
/// chunk has this one: a file, and a part of the buffer.
fn partition_id() -> PartitionHashId {
    PartitionHashId::new(data_types::TableId::new(0), &PartitionKey::from("taktlog"))
}

pub fn buffer_chunk(
    table: &TableDefinition,
    rows: BufferedBatches,
    generation: u64,
) -> Arc<dyn QueryChunk> {
    let range = rows.timestamp_min_max();
    chunk_of(table, rows.combined(), range, generation)
}

/// A generation with more gen1 times than this gives a query chunks of [`CHUNK_ROWS`].
const FEW_CHUNKS: usize = 16;
/// The rows of one batch of the engine.
const CHUNK_ROWS: usize = 8192;
/// The gen1 times that a query copies at once when the rows of a generation have a long range.
const SLICE: i64 = 1000;
/// The number of slices has a limit: one row can have a wrong time that is far away.
const MOST_SLICES: i64 = 200;

/// The parts of the time that a query copies one after the other. Each gen1 time is in one part.
fn slices(buffer: &TableBuffer, filter: &ChunkFilter<'_>) -> Vec<Range<i64>> {
    let window = window_of_files().as_nanos();
    let range = buffer.timestamp_min_max();
    let from = range
        .min
        .max(filter.time_lower_bound_ns.unwrap_or(i64::MIN));
    let to = range
        .max
        .min(filter.time_upper_bound_ns.unwrap_or(i64::MAX));
    let first = from.div_euclid(window);
    let count = to.div_euclid(window) - first + 1;
    let size = SLICE.max(count / MOST_SLICES + 1);
    let mut slices: Vec<_> = (0..((count - 1).div_euclid(size) + 1).max(1))
        .map(|i| {
            let start = (first + i * size).saturating_mul(window);
            start..start.saturating_add(size.saturating_mul(window))
        })
        .collect();
    // Nothing is lost at the ends.
    slices[0].start = i64::MIN;
    slices.last_mut().expect("one slice").end = i64::MAX;
    slices
}

fn size(parts: &[BufferedBatches]) -> usize {
    let batches = parts
        .iter()
        .flat_map(|rows| rows.snapshotting.iter().chain(&rows.live));
    batches.map(RecordBatch::get_array_memory_size).sum()
}

/// The chunks of a query for the rows of one generation, in the sequence of the time.
///
/// The plan needs memory for each chunk. Old rows with large distances have few rows in each gen1
/// time: a year in the buffer was 52,434 chunks, and the plan needed 40 GiB. Two gen1 times never
/// have the same key, thus their rows can be in one chunk.
fn buffer_chunks(
    table: &TableDefinition,
    parts: Vec<BufferedBatches>,
    generation: u64,
    query: Option<&Running>,
) -> Result<Vec<Arc<dyn QueryChunk>>, DataFusionError> {
    if parts.len() <= FEW_CHUNKS {
        let chunk = |rows| buffer_chunk(table, rows, generation);
        return Ok(parts.into_iter().map(chunk).collect());
    }
    let before = size(&parts);
    let mut chunks = Vec::new();
    let (mut batches, mut range, mut count) = (Vec::new(), None::<TimestampMinMax>, 0);
    let mut parts = parts.into_iter().peekable();
    while let Some(rows) = parts.next() {
        let part = rows.timestamp_min_max();
        range = match (range, part) {
            (Some(range), Some(part)) => Some(range.union(&part)),
            (range, part) => range.or(part),
        };
        for batch in rows.combined() {
            count += batch.num_rows();
            batches.push(batch);
        }
        if count >= CHUNK_ROWS || parts.peek().is_none() {
            let small = std::mem::take(&mut batches);
            if let Some(first) = small.first() {
                let batch = concat_batches(&first.schema(), &small)?;
                if let Some(query) = query {
                    query.use_buffer(batch.get_array_memory_size())?;
                }
                chunks.push(chunk_of(table, vec![batch], range, generation));
            }
            (range, count) = (None, 0);
        }
    }
    // The small batches are gone. A column without values needed 8 KiB in each of them.
    if let Some(query) = query {
        query.free_buffer(before);
    }
    Ok(chunks)
}

fn chunk_of(
    table: &TableDefinition,
    batches: Vec<RecordBatch>,
    range: Option<TimestampMinMax>,
    generation: u64,
) -> Arc<dyn QueryChunk> {
    let count = batches.iter().map(|batch| batch.num_rows()).sum();
    let stats = create_chunk_statistics(Some(count), &table.schema, range, &NoColumnRanges);
    Arc::new(BufferChunk {
        batches,
        schema: table.schema.clone(),
        stats: Arc::new(stats),
        partition_id: partition_id(),
        sort_key: None,
        id: ChunkId::new(),
        chunk_order: ChunkOrder::new(generation as i64),
    })
}

/// The rows of a table in one generation, for each gen1 time.
pub fn batches(
    buffer: &TableBuffer,
    table: &Arc<TableDefinition>,
    filter: &ChunkFilter<'_>,
) -> Result<Vec<(i64, BufferedBatches)>, DataFusionError> {
    let batches = buffer
        .partitioned_record_batches(Arc::clone(table), filter)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    Ok(batches.into_iter().collect())
}

#[derive(Clone)]
pub struct QuerySource {
    pub core: Arc<Core>,
    pub catalog: Arc<Catalog>,
    pub store: Arc<dyn ObjectStore>,
    pub caches: Arc<Caches>,
    pub no_snapshots: Arc<watch::Sender<Option<PersistedSnapshotVersion>>>,
    /// The query that uses this source. Its limits count the rows of the buffer and the files.
    pub query: Option<Arc<Running>>,
}

impl fmt::Debug for QuerySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QuerySource")
    }
}

fn parquet_file(file: &FileEntry) -> ParquetFile {
    ParquetFile {
        id: ParquetFileId::from(file.file_id),
        path: Arc::from(file.path.as_str()),
        size_bytes: file.size_bytes,
        row_count: file.content.rows,
        chunk_time: file.chunk_time,
        min_time: file.min_time,
        max_time: file.max_time,
    }
}

/// The rows of a file, for a plan.
pub fn file_chunk(
    table: &TableDefinition,
    file: &FileEntry,
    store: &Arc<dyn ObjectStore>,
) -> Result<Arc<dyn QueryChunk>, DataFusionError> {
    let mut chunk = parquet_chunk_from_file(
        &parquet_file(file),
        &table.schema,
        ObjectStoreUrl::parse(DEFAULT_OBJECT_STORE_URL)?,
        Arc::clone(store),
        file.file_id as i64,
    );
    chunk.sort_key = (!table.sort_key.is_empty()).then(|| table.sort_key.clone());
    chunk.partition_id = partition_id();
    Ok(Arc::new(chunk))
}

impl ChunkContainer for QuerySource {
    fn get_table_chunks(
        &self,
        db: Arc<DatabaseSchema>,
        table: Arc<TableDefinition>,
        filter: &ChunkFilter<'_>,
        _projection: Option<&Vec<usize>>,
        _ctx: &dyn Session,
    ) -> Result<Vec<Arc<dyn QueryChunk>>, DataFusionError> {
        let mut chunks: Vec<Arc<dyn QueryChunk>> = Vec::new();

        let query = self.query.as_deref();
        let mut buffered = Vec::new();
        let state = self.core.shared.state.read();
        for (number, generation) in &state.generations {
            let tables = generation.buffer.db_to_table.get(&db.id);
            if let Some(buffer) = tables.and_then(|tables| tables.get(&table.table_id)) {
                let slices = slices(buffer, filter);
                let one = slices.len() == 1;
                for slice in slices {
                    let mut part = ChunkFilter::new(&table, &[])
                        .map_err(|error| DataFusionError::External(error.into()))?;
                    let lower = filter.time_lower_bound_ns.unwrap_or(i64::MIN);
                    let upper = filter.time_upper_bound_ns.unwrap_or(i64::MAX);
                    part.time_lower_bound_ns = Some(lower.max(slice.start));
                    part.time_upper_bound_ns = Some(upper.min(slice.end));
                    let mut parts = batches(buffer, &table, if one { filter } else { &part })?;
                    parts.retain(|(time, _)| slice.contains(time));
                    parts.sort_by_key(|(time, _)| *time);
                    let parts: Vec<_> = parts.into_iter().map(|(_, rows)| rows).collect();
                    if let Some(query) = query {
                        query.use_buffer(size(&parts))?;
                    }
                    if one {
                        buffered.push((*number, parts));
                    } else {
                        // Together, the small parts of all slices can need much memory.
                        chunks.extend(buffer_chunks(&table, parts, *number, query)?);
                    }
                }
            }
        }
        let files = state.files.get(&(db.id.get(), table.table_id.get()));
        for file in files.into_iter().flatten() {
            if filter.test_time_stamp_min_max(file.min_time, file.max_time) {
                if let Some(query) = &self.query {
                    query.use_file()?;
                }
                chunks.push(file_chunk(&table, file, &self.store)?);
            }
        }
        // The copy of the rows does not need the lock.
        drop(state);
        for (number, parts) in buffered {
            chunks.extend(buffer_chunks(&table, parts, number, query)?);
        }
        Ok(chunks)
    }
}

#[async_trait]
impl Bufferer for QuerySource {
    async fn write_lp(
        &self,
        db: DatabaseName,
        lines: &str,
        now: Time,
        accept_partial: bool,
        precision: Precision,
        // Each write waits for the disks of a majority.
        _no_sync: bool,
    ) -> write_buffer::Result<BufferedWriteRequest> {
        let lines = Lines {
            db,
            lines,
            now,
            precision,
            accept_partial,
        };
        let id = uuid::Uuid::new_v4().as_u128();
        write(&self.core, &self.catalog, id, lines).await
    }

    fn catalog(&self) -> Arc<Catalog> {
        Arc::clone(&self.catalog)
    }

    fn wal(&self) -> Arc<dyn Wal> {
        Arc::new(NoWal)
    }

    fn parquet_files_filtered(
        &self,
        db_id: DbId,
        table_id: TableId,
        filter: &ChunkFilter<'_>,
    ) -> Vec<ParquetFile> {
        let state = self.core.shared.state.read();
        let files = state.files.get(&(db_id.get(), table_id.get()));
        (files.into_iter().flatten())
            .filter(|file| filter.test_time_stamp_min_max(file.min_time, file.max_time))
            .map(parquet_file)
            .collect()
    }

    fn watch_persisted_snapshots(&self) -> watch::Receiver<Option<PersistedSnapshotVersion>> {
        self.no_snapshots.subscribe()
    }
}

impl DistinctCacheManager for QuerySource {
    fn distinct_cache_provider(&self) -> Arc<DistinctCacheProvider> {
        Arc::clone(&self.caches.distinct)
    }
}

impl LastCacheManager for QuerySource {
    fn last_cache_provider(&self) -> Arc<LastCacheProvider> {
        Arc::clone(&self.caches.last)
    }
}

impl WriteBuffer for QuerySource {}
