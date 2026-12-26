//! The digest of rows. It detects a row that a flush lost, added, or changed.
//!
//! A row count alone cannot do this: the buffer has one row for each key, thus the number of
//! rows in the log is higher than the number of rows in a file.
//!
//! The digest is the sum of one 128-bit hash for each row. Thus the sequence of the rows has no
//! effect. The hash of a row has only the columns with a value, by name. Thus a column that a
//! table gets after the rows has no effect. The hash has no random key: each node, and each
//! start of a node, gets the same value.

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    UInt64Array,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Float64Type, Int64Type, UInt64Type};
use xxhash_rust::xxh3::xxh3_128;

use crate::entry::Content;

enum Values {
    Int(Int64Array),
    UInt(UInt64Array),
    Float(Float64Array),
    Bool(BooleanArray),
    Text(StringArray),
}

impl Values {
    fn new(column: &ArrayRef) -> anyhow::Result<Self> {
        Ok(match column.data_type() {
            DataType::Int64 | DataType::Timestamp(_, _) => Self::Int(
                cast(column, &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone(),
            ),
            DataType::UInt64 => Self::UInt(column.as_primitive::<UInt64Type>().clone()),
            DataType::Float64 => Self::Float(column.as_primitive::<Float64Type>().clone()),
            DataType::Boolean => Self::Bool(column.as_boolean().clone()),
            DataType::Utf8 | DataType::Utf8View | DataType::Dictionary(_, _) => {
                Self::Text(cast(column, &DataType::Utf8)?.as_string::<i32>().clone())
            }
            other => anyhow::bail!("the digest does not know the type {other}"),
        })
    }

    fn write(&self, row: usize, to: &mut Vec<u8>) {
        match self {
            Self::Int(a) => {
                to.push(1);
                to.extend_from_slice(&a.value(row).to_le_bytes());
            }
            Self::UInt(a) => {
                to.push(2);
                to.extend_from_slice(&a.value(row).to_le_bytes());
            }
            Self::Float(a) => {
                to.push(3);
                to.extend_from_slice(&a.value(row).to_bits().to_le_bytes());
            }
            Self::Bool(a) => to.extend_from_slice(&[4, u8::from(a.value(row))]),
            Self::Text(a) => {
                to.push(5);
                write_text(a.value(row), to);
            }
        }
    }

    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Int(a) => a.is_null(row),
            Self::UInt(a) => a.is_null(row),
            Self::Float(a) => a.is_null(row),
            Self::Bool(a) => a.is_null(row),
            Self::Text(a) => a.is_null(row),
        }
    }
}

fn write_text(text: &str, to: &mut Vec<u8>) {
    to.extend_from_slice(&(text.len() as u64).to_le_bytes());
    to.extend_from_slice(text.as_bytes());
}

pub fn content(batch: &RecordBatch) -> anyhow::Result<Content> {
    let schema = batch.schema();
    let mut columns = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| Ok((field.name().as_str(), Values::new(column)?)))
        .collect::<anyhow::Result<Vec<_>>>()?;
    columns.sort_by_key(|(name, _)| *name);
    let mut sum = Content::default();
    let mut bytes = Vec::new();
    for row in 0..batch.num_rows() {
        bytes.clear();
        for (name, values) in &columns {
            if !values.is_null(row) {
                write_text(name, &mut bytes);
                values.write(row, &mut bytes);
            }
        }
        sum.add(Content::of_row(xxh3_128(&bytes)));
    }
    Ok(sum)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn batch(rows: &[(i64, Option<f64>)]) -> RecordBatch {
        let times: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0)));
        let values: ArrayRef = Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.1)));
        RecordBatch::try_from_iter_with_nullable([("time", times, false), ("v", values, true)])
            .unwrap()
    }

    #[test]
    fn the_sequence_of_the_rows_has_no_effect_and_each_change_of_a_row_has() {
        let a = content(&batch(&[(1, Some(1.0)), (2, None)])).unwrap();
        assert_eq!(a, content(&batch(&[(2, None), (1, Some(1.0))])).unwrap());
        assert_ne!(a, content(&batch(&[(1, Some(1.5)), (2, None)])).unwrap());
        assert_ne!(a, content(&batch(&[(1, None), (2, Some(1.0))])).unwrap());
        assert_ne!(a, content(&batch(&[(1, Some(1.0)), (3, None)])).unwrap());
        assert_ne!(a, content(&batch(&[(1, Some(1.0))])).unwrap());
    }

    #[test]
    fn a_new_column_without_values_has_no_effect() {
        let old = batch(&[(1, Some(1.0))]).project(&[0]).unwrap();
        assert_eq!(
            content(&old).unwrap(),
            content(&batch(&[(1, None)])).unwrap()
        );
    }
}
