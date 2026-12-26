//! The export of a sealed generation to Parquet, and the check of the export.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use anyhow::Context;
use arrow::array::{AsArray, RecordBatch};
use arrow::compute::{max, min};
use arrow::datatypes::TimestampNanosecondType;
use bytes::Bytes;
use datafusion::execution::SendableRecordBatchStream;
use futures::{StreamExt, TryStreamExt};
use influxdb3_catalog::catalog::{Catalog, TableDefinition};
use influxdb3_id::{DbId, TableId};
use influxdb3_write::ChunkFilter;
use influxdb3_write::write_buffer::table_buffer::BufferedBatches;
use iox_query::QueryChunk;
use iox_query::exec::Executor;
use iox_query::frontend::reorg::ReorgPlanner;
use object_store::path::Path;
use object_store::{ObjectStore, PutMode};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::bucket;
use crate::digest;
use crate::engine;
use crate::entry::{Content, FileEntry};
use crate::machine::Shared;
use crate::plan::Job;
use crate::tail;

/// The files that an export writes into the bucket at the same time. A backfill has thousands of
/// small files, and the bucket needs approximately 0.1 s for each one.
const UPLOADS: usize = 128;
/// The bytes of these files. They are in the memory until the bucket has them.
const UPLOAD_BYTES: usize = 128 << 20;

/// The place of rows in a generation: database, table, gen1 time.
type Place = (u32, u32, i64);

/// The tables with rows in a sealed generation.
fn tables(shared: &Shared, generation: u64) -> anyhow::Result<Vec<(DbId, TableId)>> {
    let state = shared.state.read();
    let generation = (state.generations.get(&generation)).context("the generation is gone")?;
    anyhow::ensure!(generation.sealed_at.is_some(), "the generation is open");
    let mut found = Vec::new();
    for (db, tables) in &generation.buffer.db_to_table {
        found.extend(tables.keys().map(|table| (*db, *table)));
    }
    found.sort();
    Ok(found)
}

type Chunks = Vec<(i64, BufferedBatches)>;

/// Copies the rows of one table out of a sealed generation. The lock is free between two tables.
/// `None`: the catalog does not have the table any more, thus its rows are not necessary.
fn rows(
    shared: &Shared,
    catalog: &Catalog,
    generation: u64,
    (db_id, table_id): (DbId, TableId),
) -> anyhow::Result<Option<(Arc<TableDefinition>, Chunks)>> {
    let db = catalog.db_schema_by_id(&db_id);
    let Some(table) = db.and_then(|db| db.table_definition_by_id(&table_id)) else {
        return Ok(None);
    };
    let state = shared.state.read();
    let generation = (state.generations.get(&generation)).context("the generation is gone")?;
    let tables = generation.buffer.db_to_table.get(&db_id);
    let buffer = tables.and_then(|tables| tables.get(&table_id));
    let buffer = buffer.context("the generation has no such table")?;
    let chunks = engine::batches(buffer, &table, &ChunkFilter::default())?;
    Ok(Some((table, chunks)))
}

fn content(rows: &BufferedBatches) -> anyhow::Result<Content> {
    let mut sum = Content::default();
    for batch in rows.combined() {
        sum.add(digest::content(&batch)?);
    }
    Ok(sum)
}

/// A task that ends when its owner goes away.
pub struct Task<T>(JoinHandle<anyhow::Result<T>>);

impl<T: Send + 'static> Task<T> {
    /// Runs the work on the threads of the caller.
    fn spawn(work: impl Future<Output = anyhow::Result<T>> + Send + 'static) -> Self {
        Self(tokio::spawn(work))
    }

    pub fn spawn_on(
        threads: &tokio::runtime::Handle,
        work: impl Future<Output = anyhow::Result<T>> + Send + 'static,
    ) -> Self {
        Self(threads.spawn(work))
    }
}

impl<T> Future for Task<T> {
    type Output = anyhow::Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map(|result| result?)
    }
}

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What an export needs.
#[derive(Clone)]
pub struct Exporter {
    pub shared: Arc<Shared>,
    pub catalog: Arc<Catalog>,
    pub executor: Arc<Executor>,
    /// The merges have their own memory limit.
    pub merger: Arc<Executor>,
    pub store: Arc<dyn ObjectStore>,
    /// The same bucket, with a check of each index and footer.
    pub files: Arc<dyn ObjectStore>,
}

impl Exporter {
    /// Writes the rows of a sealed generation to Parquet. Each node can do this. The files are
    /// not live before the entry `Flushed` is in the log.
    pub async fn export(&self, generation: u64) -> anyhow::Result<Vec<FileEntry>> {
        let cluster = self.shared.state.read().cluster_id;
        let cluster = cluster.context("the cluster has no ID")?;
        // The iterator copies the next table only when the files before it are ready.
        let chunks =
            tables(&self.shared, generation)?
                .into_iter()
                .flat_map(|(db, table)| {
                    match rows(&self.shared, &self.catalog, generation, (db, table)) {
                        Ok(None) => Vec::new(),
                        Ok(Some((definition, chunks))) => (chunks.into_iter())
                            .map(|(time, rows)| {
                                let place = (db.get(), table.get(), time);
                                Ok((place, Arc::clone(&definition), rows))
                            })
                            .collect(),
                        Err(error) => vec![Err(error)],
                    }
                });
        // The other half of the threads stays free for the queries.
        let threads = tokio::runtime::Handle::current().metrics().num_workers();
        let room = Arc::new(Semaphore::new(UPLOAD_BYTES));
        futures::stream::iter(chunks)
            .map(|chunk| {
                let exporter = self.clone();
                Task::spawn(async move {
                    let (place, table, rows) = chunk?;
                    let file = exporter.export_file(cluster, generation, place, table, rows);
                    file.await
                })
            })
            .buffered((threads / 2).max(1))
            .and_then(|(file, bytes)| {
                let room = Arc::clone(&room);
                async move {
                    let size = bytes.len().min(UPLOAD_BYTES) as u32;
                    Ok((file, bytes, room.acquire_many_owned(size).await?))
                }
            })
            .map(|encoded| {
                let exporter = self.clone();
                Task::spawn(async move {
                    let (file, bytes, _room) = encoded?;
                    exporter.put(file, bytes).await
                })
            })
            .buffered(UPLOADS)
            .try_collect()
            .await
    }

    /// Makes the file of one table and one range of time.
    async fn export_file(
        &self,
        cluster: u128,
        generation: u64,
        (db_id, table_id, chunk_time): Place,
        table: Arc<TableDefinition>,
        rows: BufferedBatches,
    ) -> anyhow::Result<(FileEntry, Bytes)> {
        let chunk = engine::buffer_chunk(&table, rows, generation);
        let session = self.executor.new_context();
        let plan = ReorgPlanner::new().compact_plan(
            data_types::TableId::new(0),
            Arc::clone(&table.table_name),
            &table.schema,
            [chunk],
            table.sort_key.clone(),
        )?;
        let plan = session.create_physical_plan(&plan).await?;
        let stream = session.execute_stream(plan).await?;
        // A random part of the name: two exports never write the same object.
        let random = uuid::Uuid::new_v4().as_u128() as u64;
        let file = FileEntry {
            path: bucket::file_stem(cluster, generation, db_id, table_id, chunk_time, random),
            db_id,
            table_id,
            file_id: generation,
            level: 1,
            chunk_time,
            ..no_rows()
        };
        encode(file, stream).await
    }

    // The plan follows `influxdb3_write/src/compaction.rs` of a fork of upstream (see `NOTICE`).
    /// Merges the inputs of a job into one file. The file is not live before the entry `Replace`
    /// is in the log.
    pub async fn merge(&self, job: Job) -> anyhow::Result<FileEntry> {
        let cluster = self.shared.state.read().cluster_id;
        let cluster = cluster.context("the cluster has no ID")?;
        let db = self.catalog.db_schema_by_id(&DbId::new(job.db_id));
        let table = db.and_then(|db| db.table_definition_by_id(&TableId::new(job.table_id)));
        let table = table.context("the catalog does not have the table")?;
        let chunks = (job.inputs.iter())
            .map(|file| engine::file_chunk(&table, file, &self.files))
            .collect::<Result<Vec<_>, _>>()?;
        let stream = self.merged(&table, chunks).await?;
        let random = uuid::Uuid::new_v4().as_u128() as u64;
        let file = FileEntry {
            path: bucket::merged_stem(cluster, &job, random),
            db_id: job.db_id,
            table_id: job.table_id,
            file_id: job.file_id(),
            level: job.level,
            chunk_time: job.window_start,
            ..no_rows()
        };
        let (file, bytes) = encode(file, stream).await?;
        self.put(file, bytes).await
    }

    /// The rows of all chunks, in the order of the key, and with one row for each key.
    pub async fn merged(
        &self,
        table: &TableDefinition,
        chunks: Vec<Arc<dyn QueryChunk>>,
    ) -> anyhow::Result<SendableRecordBatchStream> {
        // With more inputs than this value, the plan would sort all rows again.
        let fanout = chunks.len().max(40).to_string();
        let session = (self.merger.new_session_config())
            .with_config_option("iox.max_parquet_fanout", &fanout)
            .with_config_option("iox.hint_known_object_size_to_object_store", "false")
            .with_config_option("datafusion.execution.parquet.metadata_size_hint", "8")
            .build();
        let plan = ReorgPlanner::new().compact_plan(
            data_types::TableId::new(0),
            Arc::clone(&table.table_name),
            &table.schema,
            chunks,
            table.sort_key.clone(),
        )?;
        let plan = session.create_physical_plan(&plan).await?;
        Ok(session.execute_stream(plan).await?)
    }

    async fn put(&self, file: FileEntry, bytes: Bytes) -> anyhow::Result<FileEntry> {
        let path = Path::from(file.path.as_str());
        (self
            .store
            .put_opts(&path, bytes.into(), PutMode::Create.into()))
        .await?;
        Ok(file)
    }
}

/// Makes a Parquet file from the rows of a plan. The path in `file` is the stem of the name, and
/// the result has the full path.
pub async fn encode(
    mut file: FileEntry,
    mut stream: SendableRecordBatchStream,
) -> anyhow::Result<(FileEntry, Bytes)> {
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .set_max_row_group_size(100_000)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), stream.schema(), Some(properties))?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        add_times(&mut file, &batch)?;
        file.content.add(digest::content(&batch)?);
        writer.write(&batch)?;
    }
    // A restore can need the entry when the backups are damaged.
    writer.append_key_value_metadata(bucket::footer(&file)?);
    let bytes = Bytes::from(writer.into_inner()?);
    let inside = inspect(&bytes)?;
    let range = |file: &FileEntry| (file.min_time, file.max_time);
    anyhow::ensure!(
        range(&inside) == range(&file) && inside.content == file.content,
        "the file has different rows than the plan"
    );
    file.path = tail::path(&file.path, &bytes)?;
    file.size_bytes = bytes.len() as u64;
    Ok((file, bytes))
}

/// An entry without rows. Its range of time is empty.
pub fn no_rows() -> FileEntry {
    FileEntry {
        path: String::new(),
        db_id: 0,
        table_id: 0,
        file_id: 0,
        level: 1,
        chunk_time: 0,
        min_time: i64::MAX,
        max_time: i64::MIN,
        size_bytes: 0,
        content: Content::default(),
    }
}

/// Compares the output of a merge with its inputs, as far as this is possible without the rows.
/// Each input has a row for a key only one time. Thus, if no row went away, the content is the
/// sum of the inputs.
pub fn verify_merge(job: &Job, output: &FileEntry) -> anyhow::Result<()> {
    let (mut sum, mut most) = (Content::default(), 0);
    let mut range = (i64::MAX, i64::MIN);
    for file in &job.inputs {
        sum.add(file.content);
        most = most.max(file.content.rows);
        range = (range.0.min(file.min_time), range.1.max(file.max_time));
    }
    let same_place = (output.db_id, output.table_id, output.level, output.file_id)
        == (job.db_id, job.table_id, job.level, job.file_id());
    let rows = output.content.rows;
    anyhow::ensure!(
        same_place
            && (output.min_time, output.max_time) == range
            && (most..=sum.rows).contains(&rows)
            && (rows < sum.rows || output.content == sum),
        "the output of a merge does not agree with its inputs"
    );
    Ok(())
}

fn add_times(file: &mut FileEntry, batch: &RecordBatch) -> anyhow::Result<()> {
    let times = batch.column_by_name("time").context("no time column")?;
    let times = (times.as_primitive_opt::<TimestampNanosecondType>()).context("wrong type")?;
    file.min_time = file.min_time.min(min(times).unwrap_or(i64::MAX));
    file.max_time = file.max_time.max(max(times).unwrap_or(i64::MIN));
    Ok(())
}

/// Reads the bytes of a Parquet file again, and calculates its content and its time range.
pub fn inspect(bytes: &Bytes) -> anyhow::Result<FileEntry> {
    let mut file = no_rows();
    for batch in ParquetRecordBatchReaderBuilder::try_new(bytes.clone())?.build()? {
        let batch = batch?;
        file.content.add(digest::content(&batch)?);
        add_times(&mut file, &batch)?;
    }
    Ok(file)
}

/// Compares an export with the buffer of this node. An error means that the export lost, added,
/// or changed a row, or that it has a table that the catalog of this node does not have.
pub fn verify(
    shared: &Shared,
    catalog: &Catalog,
    generation: u64,
    files: &[FileEntry],
) -> anyhow::Result<()> {
    let mut exported: BTreeMap<Place, Content> = BTreeMap::new();
    for file in files {
        let place = (file.db_id, file.table_id, file.chunk_time);
        exported.entry(place).or_default().add(file.content);
    }
    let different =
        || format!("the export of generation {generation} is different from the buffer");
    for (db, table) in tables(shared, generation)? {
        let Some((_, chunks)) = rows(shared, catalog, generation, (db, table))? else {
            continue;
        };
        for (time, batches) in chunks {
            let found = exported.remove(&(db.get(), table.get(), time));
            anyhow::ensure!(found == Some(content(&batches)?), different());
        }
    }
    anyhow::ensure!(exported.is_empty(), different());
    Ok(())
}

/// The content of all generations in the buffer of a node, for the comparison of nodes.
pub fn buffer_content(
    shared: &Shared,
    catalog: &Catalog,
) -> anyhow::Result<BTreeMap<(u64, DbId, TableId, i64), Content>> {
    let state = shared.state.read();
    let mut found = BTreeMap::new();
    for (number, generation) in &state.generations {
        for (db_id, tables) in &generation.buffer.db_to_table {
            let db = catalog.db_schema_by_id(db_id).context("no database")?;
            for (table_id, buffer) in tables {
                let table = db.table_definition_by_id(table_id).context("no table")?;
                for (time, rows) in engine::batches(buffer, &table, &ChunkFilter::default())? {
                    found.insert((*number, *db_id, *table_id, time), content(&rows)?);
                }
            }
        }
    }
    Ok(found)
}
