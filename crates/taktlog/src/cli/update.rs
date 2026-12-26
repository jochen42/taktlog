// Ported from influxdata/influxdb, tag v3.12.3, influxdb3/src/commands/update.rs.
// Licence: MIT OR Apache-2.0. `cli/mod.rs` lists the differences.
//! `taktlog update`.

use std::time::Duration;

use influxdb3_types::http::FieldType;

use super::{DatabaseArgs, parse_field};

#[derive(Debug, clap::Args)]
pub struct UpdateArgs {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// Change the retention period of a database.
    Database(UpdateDatabase),
    /// Add tags and fields to a table.
    Table(UpdateTable),
}

#[derive(Debug, clap::Args)]
struct UpdateDatabase {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The retention period, for example `30d` or `24h`. `none` removes it.
    #[arg(long, short = 'r', value_parser = parse_retention)]
    retention_period: Retention,
}

#[derive(Debug, Clone, Copy)]
struct Retention(Option<Duration>);

fn parse_retention(text: &str) -> Result<Retention, humantime::DurationError> {
    if text.eq_ignore_ascii_case("none") {
        return Ok(Retention(None));
    }
    humantime::parse_duration(text).map(|period| Retention(Some(period)))
}

#[derive(Debug, clap::Args)]
#[command(group = clap::ArgGroup::new("columns").args(["tags", "fields"]).required(true).multiple(true))]
struct UpdateTable {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The name of the table.
    table_name: String,

    /// The names of the tags, with commas between them. Write the table name before this flag.
    #[arg(long, value_delimiter = ',', num_args = 1..)]
    tags: Vec<String>,

    /// The fields as `name:type`, with commas between them. The types are int64, uint64,
    /// float64, utf8, and bool.
    #[arg(short = 'f', long, value_parser = parse_field, value_delimiter = ',')]
    fields: Vec<(String, FieldType)>,
}

pub async fn run(args: UpdateArgs) -> anyhow::Result<()> {
    match args.command {
        Command::Database(args) => {
            let name = &args.database.database_name;
            args.database
                .connection
                .client()?
                .api_v3_configure_db_update(name, args.retention_period.0)
                .await?;
            println!("Database {name:?} updated");
        }
        Command::Table(args) => {
            let (database, table) = (&args.database.database_name, &args.table_name);
            let (tags, fields) = (args.tags.len(), args.fields.len());
            args.database
                .connection
                .client()?
                .api_v3_configure_table_add_columns(database, table, args.tags, args.fields)
                .await?;
            // A column that is there with the same type does not change. Thus this line has
            // the numbers of the request.
            println!("Table {database:?}.{table:?} updated with {tags} tags and {fields} fields");
        }
    }
    Ok(())
}
