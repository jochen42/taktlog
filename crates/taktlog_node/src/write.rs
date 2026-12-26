//! Writes line protocol: the change of the catalog first, and then the rows.

use std::sync::Arc;

use influxdb3_catalog::catalog::{Catalog, INTERNAL_DB_NAME, Prompt};
use influxdb3_types::DatabaseName;
use influxdb3_write::write_buffer::{Error, Result};
use influxdb3_write::{BufferedWriteRequest, Precision};
use iox_time::Time;

use crate::core::Core;
use crate::entry::{LogEntry, window_of_files};
use crate::validator::WriteValidator;

pub struct Lines<'a> {
    pub db: DatabaseName,
    pub lines: &'a str,
    /// The time of the lines without a time.
    pub now: Time,
    pub precision: Precision,
    /// Write the valid lines also if others are not valid.
    pub accept_partial: bool,
}

/// After `Ok`, a majority has the rows on disk. A second write with the same ID has no effect.
///
/// An error of the log is a [`crate::core::Error`] inside of [`Error::AnyhowError`].
pub async fn write(
    core: &Core,
    catalog: &Arc<Catalog>,
    id: u128,
    write: Lines<'_>,
) -> Result<BufferedWriteRequest> {
    if write.db.as_str() == INTERNAL_DB_NAME {
        return Err(Error::InternalDbWriteNotAllowed);
    }
    let rows = loop {
        let validator = WriteValidator::initialize(write.db.clone(), Arc::clone(catalog))?;
        let parsed = validator.v1_parse_lines_and_catalog_updates(
            write.lines,
            write.accept_partial,
            write.now,
            write.precision,
        )?;
        match parsed.commit_catalog_changes().await? {
            Prompt::Success(lines) => break lines.convert_lines_to_buffer(window_of_files()),
            // A different node changed the catalog first.
            Prompt::Retry(_) => continue,
        }
    };
    let line_count = rows.line_count;
    if line_count > 0 {
        let written = core.propose_as(id, LogEntry::Write(rows.valid_data)).await;
        written.map_err(|error| Error::AnyhowError(error.into()))?;
    } else if rows.errors.is_empty() {
        return Err(Error::EmptyWrite);
    }
    Ok(BufferedWriteRequest {
        db_name: write.db,
        invalid_lines: rows.errors,
        line_count,
        field_count: rows.field_count,
        index_count: rows.index_count,
    })
}
