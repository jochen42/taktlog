// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_system_tables/src/lib.rs. Licence: MIT OR Apache-2.0.
// The port removed: the tables `plugin_files`, `processing_engine_triggers`, `processing_engine_trigger_arguments` and `processing_engine_logs`, and `nodes` (no node is in the catalog), their sources, and the `processing_engine` argument. The port changed: the name of the InfluxQL schema table is `influxql_schema`.
//! The tables of the `system` schema.
//!
//! The table implementations come from the upstream crate
//! `influxdb3_system_tables_common`. This module connects them to the
//! [`WriteBuffer`], the catalog and the query log.

use std::{any::Any, collections::HashMap, sync::Arc};

use async_trait::async_trait;
use datafusion::{catalog::SchemaProvider, datasource::TableProvider, error::DataFusionError};
use influxdb3_authz::TokenInfo;
use influxdb3_catalog::catalog::{Catalog, DatabaseSchema, INTERNAL_DB_NAME};
use influxdb3_id::{DbId, TableId};
use influxdb3_system_tables_common::{
    DatabasesTable, DistinctCachesTable, GenerationDurationsTable, InfluxdbSchemaTable,
    LastCachesTable, ParquetFileRow, ParquetFilesSource, ParquetFilesTable, QueriesTable,
    TablesTable, TokenPermissionsFormatter, TokenSystemTable,
};
use influxdb3_write::WriteBuffer;
use iox_query::query_log::QueryLog;
use iox_system_tables::SystemTableProvider;

/// Global system schema name used in queries
///
/// # Example
/// ```sql
/// SELECT * FROM system.queries;
/// ```
pub const SYSTEM_SCHEMA_NAME: &str = "system";

pub const QUERIES_TABLE_NAME: &str = "queries";
pub const LAST_CACHES_TABLE_NAME: &str = "last_caches";
pub const DISTINCT_CACHES_TABLE_NAME: &str = "distinct_caches";
pub const PARQUET_FILES_TABLE_NAME: &str = "parquet_files";
pub const TOKENS_TABLE_NAME: &str = "tokens";
pub const DATABASES_TABLE_NAME: &str = "databases";
pub const TABLES_TABLE_NAME: &str = "tables";
pub const GENERATION_DURATIONS_TABLE_NAME: &str = "generation_durations";
pub const INFLUXQL_SCHEMA_TABLE_NAME: &str = "influxql_schema";

#[derive(Debug)]
pub enum SystemSchemaProvider {
    AllSystemSchemaTables(AllSystemSchemaTablesProvider),
}

#[async_trait]
impl SchemaProvider for SystemSchemaProvider {
    fn as_any(&self) -> &dyn Any {
        self as &dyn Any
    }

    fn table_names(&self) -> Vec<String> {
        match self {
            Self::AllSystemSchemaTables(all_system_tables) => all_system_tables.table_names(),
        }
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        match self {
            Self::AllSystemSchemaTables(all_system_tables) => all_system_tables.table(name).await,
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        match self {
            Self::AllSystemSchemaTables(all_system_tables) => all_system_tables.table_exist(name),
        }
    }
}

pub struct AllSystemSchemaTablesProvider {
    tables: HashMap<&'static str, Arc<dyn TableProvider>>,
}

impl std::fmt::Debug for AllSystemSchemaTablesProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut keys = self.tables.keys().copied().collect::<Vec<_>>();
        keys.sort_unstable();

        f.debug_struct("AllSystemSchemaTablesProvider")
            .field("tables", &keys.join(", "))
            .finish()
    }
}

impl AllSystemSchemaTablesProvider {
    pub fn new(
        db_schema: Arc<DatabaseSchema>,
        query_log: Arc<QueryLog>,
        buffer: Arc<dyn WriteBuffer>,
        catalog: Arc<Catalog>,
        started_with_auth: bool,
    ) -> Self {
        let mut tables = HashMap::<&'static str, Arc<dyn TableProvider>>::new();
        let queries = Arc::new(SystemTableProvider::new(Arc::new(QueriesTable::new(
            query_log,
        ))));
        tables.insert(QUERIES_TABLE_NAME, queries);
        let last_caches = Arc::new(SystemTableProvider::new(Arc::new(LastCachesTable::new(
            Arc::clone(&db_schema),
        ))));
        tables.insert(LAST_CACHES_TABLE_NAME, last_caches);
        let distinct_caches = Arc::new(SystemTableProvider::new(Arc::new(
            DistinctCachesTable::new(Arc::clone(&db_schema)),
        )));
        tables.insert(DISTINCT_CACHES_TABLE_NAME, distinct_caches);
        let parquet_files = Arc::new(SystemTableProvider::new(Arc::new(ParquetFilesTable::new(
            db_schema.id,
            Arc::new(WriteBufferParquetFilesSource(Arc::clone(&buffer))),
        ))));
        tables.insert(PARQUET_FILES_TABLE_NAME, parquet_files);
        tables.insert(
            INFLUXQL_SCHEMA_TABLE_NAME,
            Arc::new(SystemTableProvider::new(Arc::new(
                InfluxdbSchemaTable::new(Arc::clone(&db_schema)),
            ))),
        );
        if db_schema.name.as_ref() == INTERNAL_DB_NAME {
            tables.insert(
                TOKENS_TABLE_NAME,
                Arc::new(SystemTableProvider::new(Arc::new(TokenSystemTable::new(
                    Arc::clone(&catalog),
                    started_with_auth,
                    Arc::new(CoreTokenPermissionsFormatter),
                )))),
            );
            tables.insert(
                DATABASES_TABLE_NAME,
                Arc::new(SystemTableProvider::new(Arc::new(DatabasesTable::new(
                    Arc::clone(&catalog),
                )))),
            );
            tables.insert(
                TABLES_TABLE_NAME,
                Arc::new(SystemTableProvider::new(Arc::new(TablesTable::new(
                    Arc::clone(&catalog),
                )))),
            );
            tables.insert(
                GENERATION_DURATIONS_TABLE_NAME,
                Arc::new(SystemTableProvider::new(Arc::new(
                    GenerationDurationsTable::new(Arc::clone(&catalog)),
                ))),
            );
        }
        Self { tables }
    }
}

#[async_trait]
impl SchemaProvider for AllSystemSchemaTablesProvider {
    fn as_any(&self) -> &dyn Any {
        self as &dyn Any
    }

    fn table_names(&self) -> Vec<String> {
        let mut names = self
            .tables
            .keys()
            .map(|s| (*s).to_owned())
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        Ok(self.tables.get(name).cloned())
    }

    fn table_exist(&self, name: &str) -> bool {
        self.tables.contains_key(name)
    }
}

/// Implement API to provide information about Parquet files for the
/// `system.parquet_files` system table for [`WriteBuffer`]
#[derive(Debug)]
struct WriteBufferParquetFilesSource(Arc<dyn WriteBuffer>);

impl ParquetFilesSource for WriteBufferParquetFilesSource {
    fn catalog(&self) -> Arc<Catalog> {
        self.0.catalog()
    }

    fn parquet_files(&self, db_id: DbId, table_id: TableId) -> Vec<ParquetFileRow> {
        self.0
            .parquet_files(db_id, table_id)
            .into_iter()
            .map(|file| ParquetFileRow {
                path: file.path,
                size_bytes: file.size_bytes,
                row_count: file.row_count,
                min_time: file.min_time,
                max_time: file.max_time,
            })
            .collect()
    }
}

/// Formats the `permissions` column of `system.tokens`.
///
/// There are no permissions for each resource. Thus every token reports full access.
#[derive(Debug)]
struct CoreTokenPermissionsFormatter;

impl TokenPermissionsFormatter for CoreTokenPermissionsFormatter {
    fn format_permissions(&self, tokens: &[Arc<TokenInfo>]) -> Vec<String> {
        tokens.iter().map(|_| "*:*:*".to_string()).collect()
    }
}
