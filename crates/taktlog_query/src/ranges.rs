//! A query loads only the parts of a file that it needs, and all of them at the same time.
//!
//! The loader of the engine gets the complete file, also for five minutes and one column. The
//! reader of DataFusion gets only the necessary columns, but one row group after the other. With
//! the latency of a bucket, this is slower than the complete file.
//!
//! [`LoadRanges`] gives each scan of files a [`RangeReader`]. After the footer, the reader
//! calculates which row groups and columns DataFusion will ask for, and starts their requests.
//! **This is only a forecast.** A range that is not in it gets its own request, thus an error in the
//! forecast costs time, and never changes a result.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray};
use arrow::datatypes::{Schema, SchemaRef};
use bytes::Bytes;
use datafusion::common::pruning::PruningStatistics;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::datasource::listing::{FileRange, PartitionedFile};
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, ParquetFileMetrics, ParquetFileReaderFactory,
    ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::metadata::{
    PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::pruning::PruningPredicate;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use executor::spawn_io;
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::ObjectStore;
use object_store::path::Path;
use tokio::sync::Semaphore;

/// Two ranges with a smaller gap are one request.
const GAP: u64 = 256 << 10;
/// A request ends after the column with which it has this size. More requests at the same time are
/// faster than one: a bucket limits the speed of each.
const REQUEST: u64 = 8 << 20;
/// The requests of one scan at the same time.
const REQUESTS: usize = 32;

#[derive(Debug)]
pub struct LoadRanges {
    pub runtime: Arc<RuntimeEnv>,
}

impl PhysicalOptimizerRule for LoadRanges {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let source = plan.as_any().downcast_ref::<DataSourceExec>();
            let scan = source.and_then(|source| {
                source
                    .data_source()
                    .as_any()
                    .downcast_ref::<FileScanConfig>()
            });
            let Some(scan) = scan else {
                return Ok(Transformed::no(plan));
            };
            let source = scan.file_source();
            let Some(parquet) = source.as_any().downcast_ref::<ParquetSource>() else {
                return Ok(Transformed::no(plan));
            };
            let schema = Arc::clone(scan.file_schema());
            let predicate = source.filter();
            let mut columns: HashSet<String> = (predicate.iter())
                .flat_map(collect_columns)
                .map(|column| column.name().to_string())
                .collect();
            match source.projection() {
                Some(projection) => columns.extend(
                    // The columns after the ones of the file are not in the file.
                    (projection.column_indices().into_iter())
                        .filter_map(|i| Some(schema.fields().get(i)?.name().clone())),
                ),
                None => columns.extend(schema.fields().iter().map(|field| field.name().clone())),
            }
            let factory = Factory {
                store: self.runtime.object_store(&scan.object_store_url)?,
                forecast: Arc::new(Forecast {
                    columns,
                    predicate: predicate
                        .and_then(|it| PruningPredicate::try_new(it, Arc::clone(&schema)).ok()),
                    schema,
                }),
                requests: Arc::new(Semaphore::new(REQUESTS)),
            };
            let parquet = (parquet.clone()).with_parquet_file_reader_factory(Arc::new(factory));
            Ok(Transformed::yes(DataSourceExec::from_data_source(
                FileScanConfigBuilder::from(scan.clone())
                    .with_source(Arc::new(parquet))
                    .build(),
            )))
        })
        .map(|new| new.data)
    }

    fn name(&self) -> &str {
        "load_ranges"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// What a scan needs of each file.
#[derive(Debug)]
struct Forecast {
    columns: HashSet<String>,
    predicate: Option<PruningPredicate>,
    schema: SchemaRef,
}

impl Forecast {
    /// The ranges of the requests for one part of a file. Each column of a row group is in one.
    fn requests(&self, metadata: &ParquetMetaData, part: Option<&FileRange>) -> Vec<Range<u64>> {
        let groups: Vec<_> = (metadata.row_groups().iter())
            .filter(|group| part.is_none_or(|part| starts_in(group, part)))
            .collect();
        let statistics = Statistics {
            metadata,
            groups: &groups,
            schema: &self.schema,
        };
        let needed = (self.predicate.as_ref())
            .and_then(|predicate| predicate.prune(&statistics).ok())
            .unwrap_or_else(|| vec![true; groups.len()]);
        let mut ranges: Vec<Range<u64>> = (groups.iter().zip(needed))
            .filter(|(_, needed)| *needed)
            .flat_map(|(group, _)| group.columns())
            .filter(|column| {
                let name = column.column_path().parts().first();
                name.is_some_and(|name| self.columns.contains(name))
            })
            .map(|column| {
                let (start, length) = column.byte_range();
                start..start + length
            })
            .collect();
        ranges.sort_unstable_by_key(|range| range.start);
        let mut requests: Vec<Range<u64>> = Vec::new();
        for range in ranges {
            match requests.last_mut() {
                Some(last)
                    if last.end - last.start < REQUEST
                        && range.start.saturating_sub(last.end) <= GAP =>
                {
                    last.end = last.end.max(range.end);
                }
                _ => requests.push(range),
            }
        }
        requests
    }
}

/// The same rule as in DataFusion: a row group belongs to the part with its first page.
fn starts_in(group: &RowGroupMetaData, part: &FileRange) -> bool {
    let column = group.column(0);
    let start = (column.dictionary_page_offset()).unwrap_or_else(|| column.data_page_offset());
    (part.start..part.end).contains(&start)
}

struct Statistics<'a> {
    metadata: &'a ParquetMetaData,
    groups: &'a [&'a RowGroupMetaData],
    schema: &'a Schema,
}

impl<'a> Statistics<'a> {
    fn converter(&self, column: &Column) -> Option<StatisticsConverter<'a>> {
        let parquet = self.metadata.file_metadata().schema_descr();
        StatisticsConverter::try_new(&column.name, self.schema, parquet).ok()
    }

    fn groups(&self) -> impl Iterator<Item = &'a RowGroupMetaData> {
        self.groups.iter().copied()
    }
}

impl PruningStatistics for Statistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?.row_group_mins(self.groups()).ok()
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?.row_group_maxes(self.groups()).ok()
    }

    fn num_containers(&self) -> usize {
        self.groups.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let counts = self.converter(column)?.row_group_null_counts(self.groups());
        Some(Arc::new(counts.ok()?))
    }

    fn row_counts(&self, column: &Column) -> Option<ArrayRef> {
        let counts = self.converter(column)?.row_group_row_counts(self.groups());
        Some(Arc::new(counts.ok()??))
    }

    fn contained(&self, _: &Column, _: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

#[derive(Debug)]
struct Factory {
    store: Arc<dyn ObjectStore>,
    forecast: Arc<Forecast>,
    requests: Arc<Semaphore>,
}

impl ParquetFileReaderFactory for Factory {
    fn create_reader(
        &self,
        partition_index: usize,
        file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        Ok(Box::new(RangeReader {
            metrics: ParquetFileMetrics::new(partition_index, file.path().as_ref(), metrics),
            file: File {
                store: Arc::clone(&self.store),
                path: file.object_meta.location,
                size: file.object_meta.size,
                metadata_size_hint,
            },
            part: file.range,
            forecast: Arc::clone(&self.forecast),
            requests: Arc::clone(&self.requests),
            loaded: Vec::new(),
        }))
    }
}

#[derive(Clone)]
struct File {
    store: Arc<dyn ObjectStore>,
    path: Path,
    size: u64,
    metadata_size_hint: Option<usize>,
}

fn external(error: impl std::error::Error + Send + Sync + 'static) -> ParquetError {
    ParquetError::External(Box::new(error))
}

/// Without a forecast. The metadata comes through it, usually from the cache.
impl AsyncFileReader for File {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes, ParquetError>> {
        let (store, path) = (Arc::clone(&self.store), self.path.clone());
        spawn_io(async move { store.get_range(&path, range).await.map_err(external) }).boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        _: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>, ParquetError>> {
        async move {
            let (size, hint) = (self.size, self.metadata_size_hint);
            let reader = ParquetMetaDataReader::new()
                .with_prefetch_hint(hint)
                .with_page_index_policy(PageIndexPolicy::Required);
            Ok(Arc::new(reader.load_and_finish(self, size).await?))
        }
        .boxed()
    }
}

/// A request of the forecast.
struct Loaded {
    range: Range<u64>,
    /// The end of the reader stops the task.
    task: Option<SpawnedTask<Result<Bytes, ParquetError>>>,
    bytes: Bytes,
}

struct RangeReader {
    file: File,
    part: Option<FileRange>,
    forecast: Arc<Forecast>,
    requests: Arc<Semaphore>,
    metrics: ParquetFileMetrics,
    loaded: Vec<Loaded>,
}

impl RangeReader {
    fn start(&mut self, metadata: &ParquetMetaData) {
        let requests = self.forecast.requests(metadata, self.part.as_ref());
        self.loaded = (requests.into_iter())
            .map(|range| {
                let (mut file, wanted) = (self.file.clone(), range.clone());
                let free = Arc::clone(&self.requests);
                Loaded {
                    range,
                    task: Some(SpawnedTask::spawn(async move {
                        let _permit = free.acquire_owned().await.map_err(external)?;
                        file.get_bytes(wanted).await
                    })),
                    bytes: Bytes::new(),
                }
            })
            .collect();
    }

    async fn get(&mut self, range: Range<u64>) -> Result<Bytes, ParquetError> {
        self.metrics
            .bytes_scanned
            .add((range.end - range.start) as usize);
        let holds = |loaded: &&mut Loaded| {
            loaded.range.start <= range.start && range.end <= loaded.range.end
        };
        let Some(loaded) = self.loaded.iter_mut().find(holds) else {
            return self.file.get_bytes(range).await;
        };
        if let Some(task) = loaded.task.take() {
            loaded.bytes = task.join().await.map_err(external)??;
        }
        let start = (range.start - loaded.range.start) as usize;
        let end = (range.end - loaded.range.start) as usize;
        if end > loaded.bytes.len() {
            // Also after an error in this request before.
            return Err(ParquetError::IndexOutOfBound(end, loaded.bytes.len()));
        }
        Ok(loaded.bytes.slice(start..end))
    }
}

impl AsyncFileReader for RangeReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes, ParquetError>> {
        self.get(range).boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, Result<Vec<Bytes>, ParquetError>> {
        async move {
            let mut all = Vec::with_capacity(ranges.len());
            for range in ranges {
                all.push(self.get(range).await?);
            }
            Ok(all)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>, ParquetError>> {
        async move {
            let metadata = self.file.get_metadata(options).await?;
            self.start(&metadata);
            Ok(metadata)
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::Int64Array;
    use arrow::record_batch::RecordBatch;
    use datafusion::logical_expr::Operator;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use datafusion::physical_expr::expressions::{BinaryExpr, col, lit};

    use super::*;

    /// Four row groups. In group i, `time` has the values from i * 100,000. All values are random
    /// enough to stay larger than the gap between two requests.
    fn metadata() -> (SchemaRef, ParquetMetaData) {
        const ROWS: i64 = 100_000;
        let values = |salt: i64| {
            let value = move |i: i64| (i + salt).wrapping_mul(0x9e37_79b9_7f4a_7c15_u64 as i64);
            Arc::new(Int64Array::from_iter_values((0..4 * ROWS).map(value))) as ArrayRef
        };
        let time = Arc::new(Int64Array::from_iter_values(0..4 * ROWS)) as ArrayRef;
        let columns = [
            ("a", values(1)),
            ("b", values(2)),
            ("c", values(3)),
            ("time", time),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_size(ROWS as usize)
            .build();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        (batch.schema(), writer.close().unwrap())
    }

    #[test]
    fn the_forecast_has_only_the_necessary_groups_and_columns() {
        let (schema, metadata) = metadata();
        let place = |group: usize, column: usize| {
            let (start, length) = metadata.row_group(group).column(column).byte_range();
            start..start + length
        };
        let forecast = |columns: &[&str], from: Option<i64>| Forecast {
            columns: columns.iter().map(ToString::to_string).collect(),
            predicate: from.map(|from| {
                let time = col("time", &schema).unwrap();
                let filter = BinaryExpr::new(time, Operator::GtEq, lit(from));
                PruningPredicate::try_new(Arc::new(filter), Arc::clone(&schema)).unwrap()
            }),
            schema: Arc::clone(&schema),
        };

        let all = forecast(&["b"], None).requests(&metadata, None);
        assert_eq!(all, (0..4).map(|group| place(group, 1)).collect::<Vec<_>>());
        // Neighbours are one request.
        let last = forecast(&["a", "b"], Some(350_000)).requests(&metadata, None);
        assert_eq!(last.len(), 1);
        assert_eq!(last[0], place(3, 0).start..place(3, 1).end);
        assert_eq!(
            forecast(&["a"], Some(400_000)).requests(&metadata, None),
            []
        );
        assert_eq!(forecast(&[], None).requests(&metadata, None), []);

        // Two parts of the file have each group one time.
        let end = metadata.row_group(3).column(3).byte_range();
        let (middle, end) = (place(1, 2).start as i64, (end.0 + end.1) as i64);
        let mut parts = Vec::new();
        for (start, end) in [(0, middle), (middle, end)] {
            parts.extend(
                forecast(&["b"], None).requests(&metadata, Some(&FileRange { start, end })),
            );
        }
        assert_eq!(parts, all);
    }
}
