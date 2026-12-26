// Ported from influxdata/influxdb, tag v3.12.3, influxdb3/src/commands/show.rs and
// show/system.rs. Licence: MIT OR Apache-2.0. `cli/mod.rs` lists the differences.
//! `taktlog show`.

use influxdb3_client::Client;
use serde::Deserialize;

use super::{ConnectionArgs, DatabaseArgs, Format, print_text};

/// The database that has the system tables of the full bucket.
const INTERNAL_DB: &str = "_internal";

#[derive(Debug, clap::Args)]
pub struct ShowArgs {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// List the databases.
    Databases(ShowDatabases),
    /// List the tokens. The output has no token text.
    Tokens(ShowTokens),
    /// Show the retention period of each database.
    Retention(ShowRetention),
    /// Show the system tables.
    System(ShowSystem),
}

#[derive(Debug, clap::Args)]
struct ShowDatabases {
    #[command(flatten)]
    connection: ConnectionArgs,

    /// Show also the deleted databases.
    #[arg(long)]
    show_deleted: bool,

    /// The output format.
    #[arg(value_enum, long, default_value = "pretty")]
    format: Format,
}

#[derive(Debug, clap::Args)]
struct ShowTokens {
    #[command(flatten)]
    connection: ConnectionArgs,

    /// The output format.
    #[arg(value_enum, long, default_value = "pretty")]
    format: Format,
}

#[derive(Debug, clap::Args)]
struct ShowRetention {
    #[command(flatten)]
    connection: ConnectionArgs,

    /// Show only this database.
    #[arg(long)]
    database: Option<String>,

    /// The output format.
    #[arg(value_enum, long, default_value = "pretty")]
    format: Format,
}

#[derive(Debug, clap::Args)]
struct ShowSystem {
    #[command(flatten)]
    database: DatabaseArgs,

    #[command(subcommand)]
    command: SystemCommand,
}

#[derive(Debug, clap::Subcommand)]
enum SystemCommand {
    /// List the system tables and their columns.
    TableList {
        /// The output format.
        #[arg(value_enum, long, default_value = "pretty")]
        format: Format,
    },
    /// Show the rows of one system table.
    Table(SystemTable),
    /// Show some rows of each system table.
    Summary {
        /// The maximum number of rows of each table. 0: no limit.
        #[arg(long, short = 'l', default_value_t = 10)]
        limit: u16,

        /// The output format.
        #[arg(value_enum, long, default_value = "pretty")]
        format: Format,
    },
}

#[derive(Debug, clap::Args)]
struct SystemTable {
    /// The name of the system table.
    system_table: String,

    /// The maximum number of rows. 0: no limit.
    #[arg(long, short = 'l', default_value_t = 100)]
    limit: u16,

    /// Sort by these columns, with commas between them.
    #[arg(long, short = 'o', value_delimiter = ',')]
    order_by: Vec<String>,

    /// Show only these columns, with commas between them.
    #[arg(long, short = 's', value_delimiter = ',')]
    select: Vec<String>,

    /// The output format.
    #[arg(value_enum, long, default_value = "pretty")]
    format: Format,
}

pub async fn run(args: ShowArgs) -> anyhow::Result<()> {
    match args.command {
        Command::Databases(args) => {
            let client = args.connection.client()?;
            let answer = client
                .api_v3_configure_db_show()
                .with_format(text_format(args.format)?.into())
                .with_show_deleted(args.show_deleted)
                .send()
                .await?;
            print_text(&answer)
        }
        Command::Tokens(args) => {
            let client = args.connection.client()?;
            print_query(
                &client,
                INTERNAL_DB,
                "SELECT * FROM system.tokens",
                args.format,
            )
            .await
        }
        Command::Retention(args) => {
            let client = args.connection.client()?;
            let query = retention_query(args.database.as_deref());
            print_query(&client, INTERNAL_DB, &query, args.format).await
        }
        Command::System(args) => show_system(args).await,
    }
}

/// The output of these commands is text.
fn text_format(format: Format) -> anyhow::Result<Format> {
    anyhow::ensure!(
        format != Format::Parquet,
        "this command does not have the format `parquet`"
    );
    Ok(format)
}

async fn print_query(
    client: &Client,
    database: &str,
    query: &str,
    format: Format,
) -> anyhow::Result<()> {
    let format = text_format(format)?;
    let request = client.api_v3_query_sql(database, query);
    print_text(&request.format(format.into()).send().await?)
}

fn retention_query(database: Option<&str>) -> String {
    let filter = database
        .map(|name| format!("WHERE database_name = '{}' ", name.replace('\'', "''")))
        .unwrap_or_default();
    // The column has the type UInt64. Without the cast, the division gives a decimal number.
    format!(
        "WITH d AS (SELECT database_name, CAST(retention_period_ns AS BIGINT) AS ns \
         FROM system.databases {filter}) \
         SELECT database_name, CASE \
         WHEN ns IS NULL THEN 'infinite' \
         WHEN ns % 86400000000000 = 0 THEN CAST(ns / 86400000000000 AS VARCHAR) || 'd' \
         WHEN ns % 3600000000000 = 0 THEN CAST(ns / 3600000000000 AS VARCHAR) || 'h' \
         WHEN ns % 60000000000 = 0 THEN CAST(ns / 60000000000 AS VARCHAR) || 'm' \
         ELSE CAST(ns / 1000000000 AS VARCHAR) || 's' \
         END AS retention_period \
         FROM d ORDER BY database_name"
    )
}

const SYSTEM_TABLES_QUERY: &str = "WITH cols (table_name, column_name) AS (\
     SELECT table_name, column_name FROM information_schema.columns \
     WHERE table_schema = 'system' ORDER BY (table_name, column_name)) \
     SELECT table_name, array_agg(column_name) AS column_names FROM cols \
     GROUP BY table_name ORDER BY table_name";

async fn show_system(args: ShowSystem) -> anyhow::Result<()> {
    let client = args.database.connection.client()?;
    let database = &args.database.database_name;
    match args.command {
        SystemCommand::TableList { format } => {
            print_query(&client, database, SYSTEM_TABLES_QUERY, format).await
        }
        SystemCommand::Table(args) => {
            let tables = system_tables(&client, database).await?;
            anyhow::ensure!(
                tables.contains(&args.system_table),
                "there is no system table {:?}, the tables are: {}",
                args.system_table,
                tables.join(", ")
            );
            let query = table_query(&args.system_table, &args.select, &args.order_by, args.limit);
            print_query(&client, database, &query, args.format).await
        }
        SystemCommand::Summary { limit, format } => {
            text_format(format)?;
            for table in system_tables(&client, database).await? {
                println!("{table}:");
                let query = table_query(&table, &[], &[], limit);
                print_query(&client, database, &query, format).await?;
            }
            Ok(())
        }
    }
}

async fn system_tables(client: &Client, database: &str) -> anyhow::Result<Vec<String>> {
    #[derive(Deserialize)]
    struct Row {
        table_name: String,
    }
    let request = client.api_v3_query_sql(database, SYSTEM_TABLES_QUERY);
    let answer = request.format(Format::Json.into()).send().await?;
    let rows: Vec<Row> = serde_json::from_slice(&answer)?;
    Ok(rows.into_iter().map(|row| row.table_name).collect())
}

fn table_query(table: &str, select: &[String], order_by: &[String], limit: u16) -> String {
    let columns = if select.is_empty() {
        "*".to_string()
    } else {
        select.join(",")
    };
    let mut query = format!("SELECT {columns} FROM system.\"{table}\"");
    if table == "queries" {
        // Without the queries of this command.
        query += " WHERE query_text !~ '.*(select.queries.|information_schema)*'";
    }
    let default_order = match table {
        "last_caches" => Some("count"),
        "parquet_files" => Some("size_bytes"),
        "queries" => Some("end2end_duration"),
        "distinct_caches" => Some("max_cardinality"),
        _ => None,
    };
    if !order_by.is_empty() {
        query += &format!(" ORDER BY {}", order_by.join(","));
    } else if let Some(order) = default_order {
        query += &format!(" ORDER BY {order}");
    }
    if limit > 0 {
        query += &format!(" LIMIT {limit}");
    }
    query
}
