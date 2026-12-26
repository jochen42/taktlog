// Ported from influxdata/influxdb, tag v3.12.3, influxdb3/src/commands/delete.rs.
// Licence: MIT OR Apache-2.0. `cli/mod.rs` lists the differences.
//! `taktlog delete`.

use influxdb3_types::http::HardDeletionTime;

use super::{ConnectionArgs, DatabaseArgs, confirm};

#[derive(Debug, clap::Args)]
pub struct DeleteArgs {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// Delete a database.
    Database(DeleteDatabase),
    /// Delete a table.
    Table(DeleteTable),
    /// Delete a last-value cache.
    #[command(name = "last_cache")]
    LastCache(DeleteCache),
    /// Delete a distinct-value cache.
    #[command(name = "distinct_cache")]
    DistinctCache(DeleteCache),
    /// Delete a token.
    Token(DeleteToken),
}

#[derive(Debug, clap::Args)]
struct DeleteDatabase {
    #[command(flatten)]
    connection: ConnectionArgs,

    /// The name of the database.
    #[arg(env = "TAKTLOG_DATABASE_NAME")]
    database_name: String,

    #[command(flatten)]
    how: HowArgs,
}

#[derive(Debug, clap::Args)]
struct DeleteTable {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The name of the table.
    table_name: String,

    #[command(flatten)]
    how: HowArgs,
}

#[derive(Debug, clap::Args)]
struct HowArgs {
    /// The time at which the files leave the bucket: `never`, `now`, `default`, or a time
    /// such as `2027-06-18T10:30:00Z`. Queries do not have the data from now on.
    #[arg(long, value_name = "WHEN", value_parser = parse_hard_delete)]
    hard_delete: Option<HardDeletionTime>,

    /// Do not ask for a confirmation.
    #[arg(long, short = 'y')]
    yes: bool,
}

#[derive(Debug, clap::Args)]
struct DeleteCache {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The table of the cache.
    #[arg(short = 't', long)]
    table: String,

    /// The name of the cache.
    cache_name: String,
}

#[derive(Debug, clap::Args)]
struct DeleteToken {
    #[command(flatten)]
    connection: ConnectionArgs,

    /// The name of the token.
    #[arg(long = "token-name")]
    token_name: String,

    /// Do not ask for a confirmation.
    #[arg(long, short = 'y')]
    yes: bool,
}

fn parse_hard_delete(text: &str) -> Result<HardDeletionTime, std::convert::Infallible> {
    Ok(match text.to_lowercase().as_str() {
        "never" => HardDeletionTime::Never,
        "now" => HardDeletionTime::Now,
        "default" => HardDeletionTime::Default,
        // The node checks the time.
        _ => HardDeletionTime::Timestamp(text.to_string()),
    })
}

pub async fn run(args: DeleteArgs) -> anyhow::Result<()> {
    match args.command {
        Command::Database(args) => {
            let name = &args.database_name;
            if !args.how.yes {
                confirm(&format!("Delete the database {name:?}?"))?;
            }
            args.connection
                .client()?
                .api_v3_configure_db_delete_with_hard_delete(name, args.how.hard_delete)
                .await?;
            println!("Database {name:?} deleted");
        }
        Command::Table(args) => {
            let (database, table) = (&args.database.database_name, &args.table_name);
            if !args.how.yes {
                confirm(&format!("Delete the table {database:?}.{table:?}?"))?;
            }
            args.database
                .connection
                .client()?
                .api_v3_configure_table_delete_with_hard_delete(
                    database,
                    table,
                    args.how.hard_delete,
                )
                .await?;
            println!("Table {database:?}.{table:?} deleted");
        }
        Command::LastCache(args) => {
            args.database
                .connection
                .client()?
                .api_v3_configure_last_cache_delete(
                    args.database.database_name,
                    args.table,
                    &args.cache_name,
                )
                .await?;
            println!("Last-value cache {:?} deleted", args.cache_name);
        }
        Command::DistinctCache(args) => {
            args.database
                .connection
                .client()?
                .api_v3_configure_distinct_cache_delete(
                    args.database.database_name,
                    args.table,
                    &args.cache_name,
                )
                .await?;
            println!("Distinct-value cache {:?} deleted", args.cache_name);
        }
        Command::Token(args) => {
            let name = &args.token_name;
            anyhow::ensure!(
                name != "_admin",
                "the first admin token cannot be deleted, replace it with \
                 `taktlog create token --admin --regenerate`"
            );
            if !args.yes {
                confirm(&format!("Delete the token {name:?}?"))?;
            }
            args.connection
                .client()?
                .api_v3_configure_token_delete(name)
                .await?;
            println!("Token {name:?} deleted");
        }
    }
    Ok(())
}
