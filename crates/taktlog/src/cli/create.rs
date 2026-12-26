// Ported from influxdata/influxdb, tag v3.12.3, influxdb3/src/commands/create.rs and
// create/token.rs. Licence: MIT OR Apache-2.0. `cli/mod.rs` lists the differences.
//! `taktlog create`.

use std::num::NonZeroUsize;
use std::path::PathBuf;

use anyhow::Context;
use influxdb3_catalog::catalog::SchemaMode;
use influxdb3_types::http::{
    CreateTokenWithPermissionsResponse, FieldType, LastCacheSize, LastCacheTtl,
};
use serde_json::json;

use super::{ConnectionArgs, DatabaseArgs, confirm, parse_field};
use crate::admin_token;

#[derive(Debug, clap::Args)]
pub struct CreateArgs {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// Create a database.
    Database(CreateDatabase),
    /// Create a table in a database.
    Table(CreateTable),
    /// Create a last-value cache.
    #[command(name = "last_cache")]
    LastCache(CreateLastCache),
    /// Create a distinct-value cache.
    #[command(name = "distinct_cache")]
    DistinctCache(CreateDistinctCache),
    /// Create a token.
    Token(CreateToken),
}

#[derive(Debug, clap::Args)]
struct CreateDatabase {
    #[command(flatten)]
    connection: ConnectionArgs,

    /// The name of the database. It has letters, digits, `-` and `_`, and it starts with a
    /// letter or a digit.
    #[arg(env = "TAKTLOG_DATABASE_NAME")]
    database_name: String,

    /// The retention period, for example `30d` or `24h`. Without it, the data stays.
    #[arg(long)]
    retention_period: Option<humantime::Duration>,
}

#[derive(Debug, clap::Args)]
struct CreateTable {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The name of the table.
    table_name: String,

    /// The names of the tags, with commas between them. Write the table name before this
    /// flag: `create table -d mydb mytable --tags a,b`.
    #[arg(long, value_delimiter = ',', num_args = 1..)]
    tags: Vec<String>,

    /// The fields as `name:type`, with commas between them. The types are int64, uint64,
    /// float64, utf8, and bool.
    #[arg(short = 'f', long, value_parser = parse_field, value_delimiter = ',')]
    fields: Vec<(String, FieldType)>,
}

#[derive(Debug, clap::Args)]
struct CreateLastCache {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The table of the cache.
    #[arg(short = 't', long)]
    table: String,

    /// The columns that are the key of the cache, with commas between them. The default is
    /// all tags.
    #[arg(long, value_delimiter = ',')]
    key_columns: Option<Vec<String>>,

    /// The columns whose values the cache keeps, with commas between them. The default is
    /// all other columns.
    #[arg(long, value_delimiter = ',')]
    value_columns: Option<Vec<String>>,

    /// The number of rows that the cache keeps for each key.
    #[arg(long, default_value = "1")]
    count: LastCacheSize,

    /// The time that a row stays in the cache, for example `10s` or `3 hours`.
    #[arg(long, default_value = "4 hours")]
    ttl: humantime::Duration,

    /// The name of the cache. Without it, the node makes a name.
    cache_name: Option<String>,
}

#[derive(Debug, clap::Args)]
struct CreateDistinctCache {
    #[command(flatten)]
    database: DatabaseArgs,

    /// The table of the cache.
    #[arg(short = 't', long)]
    table: String,

    /// The columns whose values the cache keeps, with commas between them. The order of the
    /// columns is the order of the levels in the cache.
    #[arg(long, value_delimiter = ',', required = true)]
    columns: Vec<String>,

    /// The maximum number of value combinations in the cache.
    #[arg(long, default_value = "100000")]
    max_cardinality: NonZeroUsize,

    /// The maximum age of a value, for example `30d` or `24h`.
    #[arg(long, default_value = "1d")]
    max_age: humantime::Duration,

    /// The name of the cache. Without it, the node makes a name.
    cache_name: Option<String>,
}

#[derive(Debug, clap::Args)]
#[command(
    group = clap::ArgGroup::new("kind").args(["admin", "permissions"]).required(true),
    after_help = "Examples:\n  \
        taktlog create token --admin\n  \
        taktlog create token --admin --name ops --expiry 90d\n  \
        taktlog create token --name reader --permissions 'db:*:read'\n  \
        taktlog create token --name app --permissions db:a:read --permissions db:b:read,write"
)]
struct CreateToken {
    #[command(flatten)]
    connection: ConnectionArgs,

    /// Create an admin token. Without `--name`, this is the first token of a new bucket, and
    /// the command needs no token.
    #[arg(long)]
    admin: bool,

    /// Replace the first admin token by a new one. The old token is then not valid.
    #[arg(long, requires = "admin", conflicts_with_all = ["name", "expiry"])]
    regenerate: bool,

    /// The name of the token.
    #[arg(long, required_unless_present = "admin")]
    name: Option<String>,

    /// A permission as `db:<name or *>:<read|write>[,…]`. Repeat the flag for more
    /// permissions.
    // No value delimiter: the list of the actions has commas.
    #[arg(long, value_parser = parse_permission)]
    permissions: Vec<Permission>,

    /// The time until the token expires, for example `10d` or `1y`. Without it, the token
    /// does not expire.
    #[arg(long, requires = "name")]
    expiry: Option<humantime::Duration>,

    /// The output format.
    #[arg(long, value_enum, default_value = "text")]
    format: TokenFormat,

    /// Make an admin token without a node, and write it into `--output-file`. A cluster gets
    /// the token with `taktlog serve --admin-token-file`.
    #[arg(long, requires_all = ["admin", "output_file"], conflicts_with = "regenerate")]
    offline: bool,

    /// The file for the token of `--offline`. The file must not exist.
    #[arg(long, value_name = "FILE", requires = "offline")]
    output_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum TokenFormat {
    Json,
    Text,
}

/// One permission, as the route `POST /api/v3/configure/token` reads it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
struct Permission {
    resource_type: String,
    resource_names: Vec<String>,
    actions: Vec<String>,
}

fn parse_permission(text: &str) -> Result<Permission, String> {
    let parts: Vec<&str> = text.split(':').collect();
    match parts[..] {
        [resource_type, name, actions]
            if !resource_type.is_empty()
                && !name.is_empty()
                && actions.split(',').all(|action| !action.is_empty()) =>
        {
            Ok(Permission {
                resource_type: resource_type.to_string(),
                resource_names: vec![name.to_string()],
                actions: actions.split(',').map(str::to_string).collect(),
            })
        }
        _ => Err(format!(
            "`{text}` is not a permission, the format is `db:<name or *>:<action>[,<action>]`"
        )),
    }
}

pub async fn run(args: CreateArgs) -> anyhow::Result<()> {
    match args.command {
        Command::Database(args) => {
            args.connection
                .client()?
                .api_v3_configure_db_create(
                    &args.database_name,
                    args.retention_period.map(Into::into),
                    SchemaMode::Implicit,
                )
                .await?;
            println!("Database {:?} created", args.database_name);
        }
        Command::Table(args) => {
            let database = &args.database.database_name;
            args.database
                .connection
                .client()?
                .api_v3_configure_table_create(database, &args.table_name, args.tags, args.fields)
                .await?;
            println!("Table {database:?}.{:?} created", args.table_name);
        }
        Command::LastCache(args) => {
            let client = args.database.connection.client()?;
            let mut request = client
                .api_v3_configure_last_cache_create(args.database.database_name, args.table)
                .count(args.count)
                .ttl(LastCacheTtl::from_secs(args.ttl.as_secs()));
            if let Some(name) = args.cache_name {
                request = request.name(name);
            }
            if let Some(columns) = args.key_columns {
                request = request.key_columns(columns);
            }
            if let Some(columns) = args.value_columns {
                request = request.value_columns(columns);
            }
            print_cache(request.send().await?)?;
        }
        Command::DistinctCache(args) => {
            let client = args.database.connection.client()?;
            let mut request = client
                .api_v3_configure_distinct_cache_create(
                    args.database.database_name,
                    args.table,
                    args.columns,
                )
                .max_cardinality(args.max_cardinality)
                .max_age(args.max_age.into());
            if let Some(name) = args.cache_name {
                request = request.name(name);
            }
            print_cache(request.send().await?)?;
        }
        Command::Token(args) => create_token(args).await?,
    }
    Ok(())
}

fn print_cache(definition: Option<impl serde::Serialize>) -> anyhow::Result<()> {
    match definition {
        Some(definition) => println!(
            "Cache created: {}",
            serde_json::to_string_pretty(&definition)?
        ),
        None => println!("A cache with these parameters is already there"),
    }
    Ok(())
}

async fn create_token(args: CreateToken) -> anyhow::Result<()> {
    if let Some(path) = &args.output_file {
        let expiry_millis = args.expiry.map(|expiry| {
            let expiry = chrono::Duration::from_std(*expiry).unwrap_or(chrono::Duration::MAX);
            chrono::Utc::now()
                .checked_add_signed(expiry)
                .map_or(i64::MAX, |time| time.timestamp_millis())
        });
        let token = admin_token::create_file(path, args.name, expiry_millis)?;
        eprintln!("The token is in {}", path.display());
        return print_token(&token, args.format);
    }
    let client = args.connection.client()?;
    let expiry_secs = args.expiry.map(|expiry| expiry.as_secs());
    let answer = match args.name {
        Some(name) if args.admin => {
            client
                .api_v3_configure_create_named_admin_token(name, expiry_secs)
                .await?
        }
        Some(name) => {
            let body = json!({
                "token_name": name,
                "permissions": args.permissions,
                "expiry_secs": expiry_secs,
            });
            let request = args.connection.post("/api/v3/configure/token")?;
            let response = request.json(&body).send().await?;
            let status = response.status();
            let text = response.text().await?;
            anyhow::ensure!(status.is_success(), "the node answered {status}: {text}");
            Some(serde_json::from_str::<CreateTokenWithPermissionsResponse>(
                &text,
            )?)
        }
        None if args.regenerate => {
            confirm("The current admin token becomes invalid. Make a new one?")?;
            client.api_v3_configure_regenerate_admin_token().await?
        }
        None => client.api_v3_configure_create_admin_token().await?,
    };
    let token = answer.context("the node did not send a token")?.token;
    print_token(&token, args.format)
}

fn print_token(token: &str, format: TokenFormat) -> anyhow::Result<()> {
    match format {
        TokenFormat::Json => println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "token": token,
                "help_msg": format!(
                    "Store this token securely, as it will not be shown again. HTTP requests \
                     require the following header: \"Authorization: Bearer {token}\""
                ),
            }))?
        ),
        TokenFormat::Text => println!(
            "Token: {token}\n\
             HTTP header: Authorization: Bearer {token}\n\n\
             Keep this token in a safe place. The node does not show it again."
        ),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_permission_has_three_parts_and_a_list_of_actions() {
        let permission = parse_permission("db:my-db:read,write").unwrap();
        assert_eq!(permission.resource_type, "db");
        assert_eq!(permission.resource_names, ["my-db"]);
        assert_eq!(permission.actions, ["read", "write"]);
        for wrong in ["db:read", "db::read", "db:a:", "db:a:read,", "db:a:read:x"] {
            assert!(parse_permission(wrong).is_err(), "{wrong}");
        }
    }
}
