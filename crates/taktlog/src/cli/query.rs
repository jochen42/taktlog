// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_commands/src/query.rs.
// Licence: MIT OR Apache-2.0. `cli/mod.rs` lists the differences.
//! `taktlog query`.

use std::io::{IsTerminal, Read, Write};
use std::path::PathBuf;

use super::{DatabaseArgs, Format, print_text};

#[derive(Debug, clap::Args)]
pub struct QueryArgs {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The URL of the node for queries. It has priority over `--host`.
    #[arg(long, env = "TAKTLOG_QUERY_HOST_URL")]
    query_host: Option<String>,

    /// The query language.
    #[arg(value_enum, long, short = 'l', default_value = "sql")]
    language: Language,

    /// The output format. The format `parquet` needs `--output` or a pipe.
    #[arg(value_enum, long, default_value = "pretty")]
    format: Format,

    /// Write the result into this file.
    #[arg(short = 'o', long)]
    output: Option<PathBuf>,

    /// Read the query from this file.
    #[arg(short = 'f', long, conflicts_with = "query")]
    file: Option<PathBuf>,

    /// The query. Without it and without `--file`, the command reads the query from stdin.
    query: Option<String>,
}

#[derive(Debug, clap::ValueEnum, Clone, Copy)]
enum Language {
    Sql,
    Influxql,
}

pub async fn run(args: QueryArgs) -> anyhow::Result<()> {
    let to_terminal = args.output.is_none() && std::io::stdout().is_terminal();
    anyhow::ensure!(
        args.format != Format::Parquet || !to_terminal,
        "the command does not write Parquet to a terminal, use `--output <file>` or a pipe"
    );
    let connection = &args.database.connection;
    let client = match &args.query_host {
        Some(host_url) => connection.client_for(host_url)?,
        None => connection.client()?,
    };
    let query = match (args.query, args.file) {
        (Some(query), _) => query,
        (None, Some(path)) => std::fs::read_to_string(path)?,
        (None, None) => {
            let mut stdin = std::io::stdin();
            anyhow::ensure!(
                !stdin.is_terminal(),
                "no query: give it as an argument, with `--file`, or through stdin"
            );
            let mut query = String::new();
            stdin.read_to_string(&mut query)?;
            query
        }
    };
    let database = args.database.database_name;
    let format = args.format.into();
    let answer = match args.language {
        Language::Sql => {
            let request = client.api_v3_query_sql(database, query);
            request.format(format).send().await?
        }
        Language::Influxql => {
            let request = client.api_v3_query_influxql(database, query);
            request.format(format).send().await?
        }
    };
    if let Some(path) = args.output {
        std::fs::write(path, &answer)?;
    } else if args.format == Format::Parquet {
        std::io::stdout().write_all(&answer)?;
    } else {
        print_text(&answer)?;
    }
    Ok(())
}
