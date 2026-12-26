//! taktlog: a time series database of three identical nodes and an object store.
//! See `docs/design.md`.

mod admin_token;
mod cli;
mod control;
mod import;
mod logging;
mod object_store_args;
mod process_metrics;
mod serve;

use clap::{Parser, Subcommand};
use tokio_util::sync::CancellationToken;

/// The limits for the memory of a node need this allocator.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Debug, Parser)]
#[command(name = "taktlog", version, about = "Time series database")]
struct Cli {
    /// Log filter, for example `info` or `warn,taktlog_node=debug`.
    /// The environment variable LOG_FILTER sets the same value. The flag has priority.
    #[arg(long, global = true)]
    log_filter: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Start a node.
    Serve(Box<serve::ServeArgs>),
    /// Write the data of a reflux bucket into the empty bucket of a new cluster.
    Import(import::ImportArgs),
    /// Show the cluster, or change its members.
    Cluster(cli::cluster::ClusterArgs),
    /// Create a database, a table, a cache, or a token.
    Create(cli::create::CreateArgs),
    /// Show databases, tokens, retention periods, or system tables.
    Show(cli::show::ShowArgs),
    /// Change a database or a table.
    Update(cli::update::UpdateArgs),
    /// Delete a database, a table, a cache, or a token.
    Delete(cli::delete::DeleteArgs),
    /// Run a query.
    #[command(visible_alias = "q")]
    Query(cli::query::QueryArgs),
    /// Write line protocol.
    #[command(visible_alias = "w")]
    Write(cli::write::WriteArgs),
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    logging::init(cli.log_filter.as_deref())?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    match cli.command {
        Command::Import(args) => runtime.block_on(import::run(args)),
        Command::Cluster(args) => runtime.block_on(cli::cluster::run(args)),
        Command::Create(args) => runtime.block_on(cli::create::run(args)),
        Command::Show(args) => runtime.block_on(cli::show::run(args)),
        Command::Update(args) => runtime.block_on(cli::update::run(args)),
        Command::Delete(args) => runtime.block_on(cli::delete::run(args)),
        Command::Query(args) => runtime.block_on(cli::query::run(args)),
        Command::Write(args) => runtime.block_on(cli::write::run(args)),
        Command::Serve(args) => {
            let result = runtime.block_on(async {
                let shutdown = CancellationToken::new();
                tokio::spawn(cancel_on_signal(shutdown.clone()));
                serve::run(*args, shutdown).await
            });
            // Do not wait for a task that does not end.
            runtime.shutdown_background();
            result
        }
    }
}

/// Cancels `shutdown` on SIGINT or SIGTERM.
async fn cancel_on_signal(shutdown: CancellationToken) {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate()).expect("install the SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
    shutdown.cancel();
}
