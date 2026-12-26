//! `taktlog cluster`.

use anyhow::Context;
use serde_json::json;

use super::ConnectionArgs;

#[derive(Debug, clap::Args)]
pub struct ClusterArgs {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// Show the members, the leader, and the state of the node.
    Status {
        #[command(flatten)]
        connection: ConnectionArgs,
    },
    /// Add a node with an empty disk. The ID must be new: an ID never comes back. Start the node
    /// before this command, without the flag `--first-members`.
    AddNode {
        #[command(flatten)]
        connection: ConnectionArgs,
        /// The node only answers queries. It has no vote, thus it is not a part of the majority,
        /// and it never becomes the leader.
        #[arg(long)]
        query_only: bool,
        id: u64,
        /// The address at which the other nodes find the new one.
        address: String,
    },
    /// Remove a node.
    RemoveNode {
        #[command(flatten)]
        connection: ConnectionArgs,
        id: u64,
    },
}

pub async fn run(args: ClusterArgs) -> anyhow::Result<()> {
    use reqwest::Method;
    let request = match args.command {
        Command::Status { connection } => connection.request(Method::GET, "/api/v3/cluster")?,
        Command::AddNode {
            connection,
            query_only,
            id,
            address,
        } => connection
            .request(Method::POST, "/api/v3/cluster/node")?
            .json(&json!({ "id": id, "address": address, "query_only": query_only })),
        Command::RemoveNode { connection, id } => connection
            .request(Method::DELETE, "/api/v3/cluster/node")?
            .query(&[("id", id)]),
    };
    let response = request.send().await.context("cannot reach the node")?;
    let status = response.status();
    let text = response.text().await?;
    anyhow::ensure!(status.is_success(), "{status}: {text}");
    if !text.is_empty() {
        println!("{text}");
    }
    Ok(())
}
