//! Parquet files that have two rows with one key. A query does not remove duplicates in one
//! file, and an older system wrote such files.

use std::any::Any;
use std::cmp::Ordering;
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::compute::cast;
use arrow::datatypes::DataType;
use arrow::row::{OwnedRow, RowConverter, SortField};
use bytes::Bytes;
use data_types::{ChunkId, ChunkOrder, PartitionHashId};
use datafusion::common::Statistics;
use iox_query::{QueryChunk, QueryChunkData};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use schema::Schema;
use schema::sort::SortKey;

/// The number of the rows with the same key as the row before them. It is an error if the rows do
/// not have the order of the key: the query engine trusts this order.
pub fn count(bytes: &Bytes, sort_key: &SortKey) -> anyhow::Result<u64> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes.clone())?;
    let schema = Arc::clone(builder.schema());
    let (mut key, mut fields, mut roots) = (Vec::new(), Vec::new(), Vec::new());
    for (name, options) in sort_key.iter() {
        // A file from before a new tag does not have its column. The value is null in each row.
        let Ok(index) = schema.index_of(name) else {
            continue;
        };
        roots.push(index);
        // The dictionaries of two batches are different. Compare the values.
        let data_type = match schema.field(index).data_type() {
            DataType::Dictionary(_, values) => values.as_ref().clone(),
            other => other.clone(),
        };
        key.push((name.to_string(), data_type.clone()));
        fields.push(SortField::new_with_options(data_type, *options));
    }
    anyhow::ensure!(!fields.is_empty(), "the file has no column of the key");
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    let converter = RowConverter::new(fields)?;
    let mut last: Option<OwnedRow> = None;
    let mut duplicates = 0;
    for batch in builder.with_projection(mask).build()? {
        let batch = batch?;
        let columns = key.iter().map(|(name, data_type)| {
            let column = batch.column_by_name(name).expect("the schema has it");
            cast(column, data_type)
        });
        let columns = columns.collect::<Result<Vec<ArrayRef>, _>>()?;
        let rows = converter.convert_columns(&columns)?;
        for (index, row) in rows.iter().enumerate() {
            let order = match index {
                0 => last.as_ref().map(|last| last.row().cmp(&row)),
                _ => Some(rows.row(index - 1).cmp(&row)),
            };
            match order {
                Some(Ordering::Equal) => duplicates += 1,
                Some(Ordering::Greater) => {
                    anyhow::bail!("the rows are not in the order of the key of the table")
                }
                _ => {}
            }
        }
        if rows.num_rows() > 0 {
            last = Some(rows.row(rows.num_rows() - 1).owned());
        }
    }
    Ok(duplicates)
}

/// A file that has such rows. Without this mark, the plan does not remove them. The later row in
/// the file wins, for each field.
#[derive(Debug)]
pub struct WithDuplicates(pub Arc<dyn QueryChunk>);

impl QueryChunk for WithDuplicates {
    fn stats(&self) -> Arc<Statistics> {
        self.0.stats()
    }

    fn schema(&self) -> &Schema {
        self.0.schema()
    }

    fn partition_id(&self) -> &PartitionHashId {
        self.0.partition_id()
    }

    fn sort_key(&self) -> Option<&SortKey> {
        self.0.sort_key()
    }

    fn id(&self) -> ChunkId {
        self.0.id()
    }

    fn may_contain_pk_duplicates(&self) -> bool {
        true
    }

    fn data(&self) -> QueryChunkData {
        self.0.data()
    }

    fn chunk_type(&self) -> &str {
        self.0.chunk_type()
    }

    fn order(&self) -> ChunkOrder {
        self.0.order()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}
