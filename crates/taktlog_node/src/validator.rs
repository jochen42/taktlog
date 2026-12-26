// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_write/src/write_buffer/validator.rs. Licence: MIT OR Apache-2.0.
// The port removed: the functions that only the tests of the source use, and the number of the bytes.
// The port changed: the limit of the columns applies only to a line that adds a column.
//! Checks line protocol against the catalog, and makes the rows of it.

use std::collections::HashSet;
use std::hash::BuildHasherDefault;
use std::sync::Arc;

use data_types::Timestamp;
use indexmap::IndexMap;
use influxdb_line_protocol::{FieldValue, ParsedLine, parse_lines};
use influxdb3_catalog::catalog::{
    Catalog, CatalogSequenceNumber, DatabaseCatalogTransaction, Prompt,
};
use influxdb3_id::{ColumnId, DbId, TableId};
use influxdb3_types::{DatabaseName, write::WriteTimestampRejection};
use influxdb3_wal::{
    Field, FieldData, Gen1Duration, MAX_WRITE_TIMESTAMP_NS, Row, TableChunks, WriteBatch,
};
use influxdb3_write::write_buffer::{Error, Result};
use influxdb3_write::{Precision, WriteLineError};
use iox_time::Time;
use rustc_hash::FxHasher;
use schema::{InfluxColumnType, InfluxFieldType, TIME_COLUMN_NAME};

/// Type state for the [`WriteValidator`] after it has been initialized
/// with the catalog.
#[derive(Debug)]
pub struct Initialized {
    catalog: Arc<Catalog>,
    txn: DatabaseCatalogTransaction,
}

/// Type state for the [`WriteValidator`] after it has parsed v1 or v3
/// line protocol.
#[derive(Debug)]
pub struct LinesParsed {
    catalog: Arc<Catalog>,
    txn: DatabaseCatalogTransaction,
    lines: Vec<QualifiedLine>,
    errors: Vec<WriteLineError>,
}

/// Type state for [`WriteValidator`] after any catalog changes have been committed successfully
/// to the object store.
#[derive(Debug)]
pub struct CatalogChangesCommitted {
    catalog_sequence: CatalogSequenceNumber,
    db_id: DbId,
    db_name: Arc<str>,
    lines: Vec<QualifiedLine>,
    errors: Vec<WriteLineError>,
}

/// A state machine for validating v1 or v3 line protocol and updating
/// the [`Catalog`] with new tables or schema changes.
#[derive(Debug)]
pub struct WriteValidator<State> {
    state: State,
}

impl WriteValidator<Initialized> {
    /// Initialize the [`WriteValidator`] by starting a catalog transaction on the given database
    /// with name `db_name`. This initializes the database if it does not already exist.
    pub fn initialize(db_name: DatabaseName, catalog: Arc<Catalog>) -> Result<Self> {
        let txn = catalog.begin(db_name.as_str())?;
        // Check if the database is soft-deleted and reject writes if so.
        if txn.db_schema().deleted {
            return Err(Error::DatabaseDeleted(db_name.to_string()));
        }
        Ok(WriteValidator {
            state: Initialized { catalog, txn },
        })
    }

    /// Parse the incoming lines of line protocol using the v1 parser and update the transaction
    /// to the catalog if:
    ///
    /// * A new table is being added
    /// * New fields or tags are being added to an existing table
    ///
    /// # Implementation Note
    ///
    /// This does not apply the changes to the catalog, it only modifies the database copy that
    /// is held on the catalog transaction.
    pub fn v1_parse_lines_and_catalog_updates(
        mut self,
        lp: &str,
        accept_partial: bool,
        ingest_time: Time,
        precision: Precision,
    ) -> Result<WriteValidator<LinesParsed>> {
        let mut errors = vec![];
        let mut lp_lines = lp.lines();
        let mut lines = vec![];

        for (line_idx, maybe_line) in parse_lines(lp).enumerate() {
            let qualified_line = match maybe_line
                .map_err(|e| WriteLineError {
                    // This unwrap is fine because we're moving line by line
                    // alongside the output from parse_lines
                    original_line: lp_lines.next().unwrap().to_string(),
                    line_number: line_idx + 1,
                    timestamp_rejection: None,
                    error_message: e.to_string(),
                })
                .and_then(|l| {
                    lp_lines.next();
                    validate_and_qualify_v1_line(
                        &mut self.state.txn,
                        line_idx,
                        l,
                        ingest_time,
                        precision,
                    )
                }) {
                Ok(qualified_line) => qualified_line,
                Err(e) => {
                    if !accept_partial {
                        return Err(Error::ParseError(e));
                    } else {
                        errors.push(e);
                    }
                    continue;
                }
            };
            // This unwrap is fine because we're moving line by line
            // alongside the output from parse_lines
            lines.push(qualified_line);
        }

        Ok(WriteValidator {
            state: LinesParsed {
                catalog: self.state.catalog,
                txn: self.state.txn,
                lines,
                errors,
            },
        })
    }
}

/// Validate a line of line protocol against the given schema definition
///
/// The whole line is validated before the catalog is mutated, so a rejected
/// line contributes nothing to it and column-limit errors report the
/// projected count for the whole line.
fn validate_and_qualify_v1_line(
    txn: &mut DatabaseCatalogTransaction,
    line_number: usize,
    line: ParsedLine<'_>,
    ingest_time: Time,
    precision: Precision,
) -> Result<QualifiedLine, WriteLineError> {
    let table_name = line.series.measurement.as_str();
    let line_error = |error_message: String| WriteLineError {
        original_line: line.to_string(),
        line_number: line_number + 1,
        timestamp_rejection: None,
        error_message,
    };
    let lp_field_type = |field_val: &FieldValue<'_>| match field_val {
        FieldValue::I64(_) => InfluxFieldType::Integer,
        FieldValue::U64(_) => InfluxFieldType::UInteger,
        FieldValue::F64(_) => InfluxFieldType::Float,
        FieldValue::String(_) => InfluxFieldType::String,
        FieldValue::Boolean(_) => InfluxFieldType::Boolean,
    };

    let incoming_tag_count = line.series.tag_set.as_ref().map_or(0, |ts| ts.len());

    let timestamp_ns = precision
        .to_nanos(line.timestamp, ingest_time.timestamp_nanos())
        .map_err(|error| line_error(error.to_string()))?;
    if timestamp_ns > MAX_WRITE_TIMESTAMP_NS {
        return Err(WriteLineError {
            timestamp_rejection: Some(WriteTimestampRejection::TooFuture),
            ..line_error(format!(
                "write timestamp {} is later than the latest supported timestamp {}",
                Time::from_timestamp_nanos(timestamp_ns),
                Time::from_timestamp_nanos(MAX_WRITE_TIMESTAMP_NS),
            ))
        });
    }

    let existing = txn.existing_table_tx(table_name);
    let table_is_new = existing.is_none();
    let (mut new_tag_count, mut new_field_count) = (0usize, 0usize);
    // Reject a point that repeats a tag key. Without this a duplicate tag
    // produces two columns with the same id, which desyncs the table buffer
    // and later panics when building the record batch (all columns must have
    // the same length). Mirrors the duplicate-field check below.
    let mut tag_names = HashSet::with_capacity(incoming_tag_count);
    let mut resolved_tags: Vec<Option<ColumnId>> = Vec::with_capacity(incoming_tag_count);
    if let Some(tag_set) = &line.series.tag_set {
        for (tag_key, _) in tag_set {
            if !tag_names.insert(tag_key.as_str()) {
                return Err(line_error(format!(
                    "invalid line protocol - multiple instances of '{}' tag found",
                    tag_key.as_str()
                )));
            }
            let resolved = match existing {
                Some(table_tx) => table_tx
                    .resolve_column(tag_key.as_str(), InfluxColumnType::Tag)
                    .map_err(|error| line_error(error.to_string()))?
                    .map(|def| {
                        def.ord_id()
                            .expect("parquet write paths require legacy column ids")
                    }),
                None => None,
            };
            if resolved.is_none() {
                new_tag_count += 1;
            }
            resolved_tags.push(resolved);
        }
    }

    let mut field_names = HashSet::with_capacity(line.field_set.len());
    let mut resolved_fields: Vec<Option<ColumnId>> = Vec::with_capacity(line.field_set.len());
    for (field_name, field_val) in line.field_set.iter() {
        if !field_names.insert(field_name.as_str()) {
            return Err(line_error(format!(
                "invalid line protocol - multiple instances of '{field_name}' field found"
            )));
        }
        if tag_names.contains(field_name.as_str()) {
            return Err(line_error(format!(
                "invalid line protocol - '{field_name}' is used as both a tag and a field"
            )));
        }
        let resolved = match existing {
            Some(table_tx) => table_tx
                .resolve_column(
                    field_name,
                    InfluxColumnType::Field(lp_field_type(field_val)),
                )
                .map_err(|error| line_error(error.to_string()))?
                .map(|def| {
                    def.ord_id()
                        .expect("parquet write paths require legacy column ids")
                }),
            None => None,
        };
        if resolved.is_none() {
            new_field_count += 1;
        }
        resolved_fields.push(resolved);
    }

    // Projected column-limit check from the resolution results: unresolved
    // entries are the line's new columns.
    //
    // A line without new columns must pass: a table of an import can have more columns than the
    // limit.
    if let Some(table_tx) = existing
        && new_tag_count + new_field_count > 0
    {
        table_tx
            .check_projected_column_counts(new_tag_count, new_field_count)
            .map_err(|error| line_error(error.to_string()))?;
    }
    if table_is_new {
        txn.check_new_table_column_counts(table_name, new_tag_count, new_field_count)
            .map_err(|error| line_error(error.to_string()))?;
    }

    // The line is valid; apply it to the catalog.
    let mut fields = Vec::with_capacity(line.column_count());
    let mut index_count = 0;
    let mut field_count = 0;
    let table_id = txn
        .table_or_create(table_name)
        .map_err(|error| line_error(error.to_string()))?;

    if let Some(tag_set) = &line.series.tag_set {
        for ((tag_key, tag_val), resolved) in tag_set.iter().zip(resolved_tags) {
            let col_id = match resolved {
                Some(id) => id,
                None => txn
                    .column_or_create(table_name, tag_key.as_str(), InfluxColumnType::Tag)
                    .map_err(|error| line_error(error.to_string()))?
                    .ord_id()
                    .expect("parquet write paths require legacy column ids"),
            };
            fields.push(Field::new(col_id, FieldData::Tag(tag_val.to_string())));
            index_count += 1;
        }
    }

    for ((field_name, field_val), resolved) in line.field_set.iter().zip(resolved_fields) {
        let col_id = match resolved {
            Some(id) => id,
            None => txn
                .column_or_create(
                    table_name,
                    field_name,
                    InfluxColumnType::Field(lp_field_type(field_val)),
                )
                .map_err(|error| line_error(error.to_string()))?
                .ord_id()
                .expect("parquet write paths require legacy column ids"),
        };
        fields.push(Field::new(col_id, field_val));
        field_count += 1;
    }

    let time_col_id = txn
        .column_or_create(table_name, TIME_COLUMN_NAME, InfluxColumnType::Timestamp)
        .map_err(|error| line_error(error.to_string()))?
        .ord_id()
        .expect("parquet write paths require legacy column ids");
    fields.push(Field::new(time_col_id, FieldData::Timestamp(timestamp_ns)));

    Ok(QualifiedLine {
        table_id,
        row: Row {
            time: timestamp_ns,
            fields,
        },
        index_count,
        field_count,
    })
}

impl WriteValidator<LinesParsed> {
    pub async fn commit_catalog_changes(
        self,
    ) -> Result<Prompt<WriteValidator<CatalogChangesCommitted>>> {
        let db_schema = self.state.txn.db_schema();
        let db_id = db_schema.id;
        let db_name = Arc::clone(&db_schema.name);
        match self.state.catalog.commit(self.state.txn).await? {
            Prompt::Success(catalog_sequence) => Ok(Prompt::Success(WriteValidator {
                state: CatalogChangesCommitted {
                    catalog_sequence,
                    db_id,
                    db_name,
                    lines: self.state.lines,
                    errors: self.state.errors,
                },
            })),
            Prompt::Retry(_) => Ok(Prompt::Retry(())),
        }
    }
}

/// Result of conversion from line protocol to valid chunked data
/// for the buffer.
#[derive(Debug)]
pub struct ValidatedLines {
    /// Number of lines passed in
    pub(crate) line_count: usize,
    /// Number of fields passed in
    pub(crate) field_count: usize,
    /// Number of index columns passed in, whether tags (v1) or series keys (v3)
    pub(crate) index_count: usize,
    /// Any errors that occurred while parsing the lines
    pub errors: Vec<WriteLineError>,
    /// Only valid lines will be converted into a WriteBatch
    pub valid_data: WriteBatch,
}

impl WriteValidator<CatalogChangesCommitted> {
    /// Convert a set of valid parsed `v3` lines to a [`ValidatedLines`] which will
    /// be buffered and written to the WAL, if configured.
    ///
    /// This involves splitting out the writes into different batches for each chunk, which will
    /// map to the `Gen1Duration`. This function should be infallible, because
    /// the schema for incoming writes has been fully validated.
    pub fn convert_lines_to_buffer(self, gen1_duration: Gen1Duration) -> ValidatedLines {
        type FxBuildHasher = BuildHasherDefault<FxHasher>;
        let mut table_chunks = IndexMap::with_hasher(FxBuildHasher::default());
        let line_count = self.state.lines.len();
        let mut field_count = 0;
        let mut index_count = 0;

        for line in self.state.lines.into_iter() {
            field_count += line.field_count;
            index_count += line.index_count;

            convert_qualified_line(line, &mut table_chunks, gen1_duration);
        }

        let write_batch = WriteBatch::new(
            self.state.catalog_sequence.get(),
            self.state.db_id,
            self.state.db_name,
            table_chunks,
        );

        ValidatedLines {
            line_count,
            field_count,
            index_count,
            errors: self.state.errors,
            valid_data: write_batch,
        }
    }
}

fn convert_qualified_line(
    line: QualifiedLine,
    table_chunk_map: &mut IndexMap<TableId, TableChunks, BuildHasherDefault<FxHasher>>,
    gen1_duration: Gen1Duration,
) {
    // Add the row into the correct chunk in the table
    let chunk_time = gen1_duration.chunk_time_for_timestamp(Timestamp::new(line.row.time));
    let table_chunks = table_chunk_map.entry(line.table_id).or_default();
    table_chunks.push_row(chunk_time, line.row);
}

#[derive(Debug)]
struct QualifiedLine {
    table_id: TableId,
    row: Row,
    index_count: usize,
    field_count: usize,
}
