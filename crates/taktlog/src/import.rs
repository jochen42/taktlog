//! `taktlog import`: writes the data of a bucket of reflux into the empty bucket of taktlog.

use taktlog_node::import::{self, Options, Report};

use crate::object_store_args::{FromArgs, ObjectStoreArgs};

/// The paths that the report shows for each kind.
const SHOWN: usize = 20;

#[derive(Debug, clap::Args)]
pub struct ImportArgs {
    #[command(flatten)]
    from: FromArgs,

    /// The bucket of taktlog. It must be empty, or have an import that stopped.
    #[command(flatten)]
    object_store: ObjectStoreArgs,

    /// The node of reflux whose data the import reads. Necessary only if the bucket has more than
    /// one node with a catalog of its own.
    #[arg(long)]
    from_node: Option<String>,

    /// Continue if live files of reflux are not in the bucket. Their rows are lost.
    #[arg(long)]
    skip_missing_files: bool,

    /// Read all lists, show the result, and write nothing.
    #[arg(long)]
    dry_run: bool,

    /// The files that the import writes at the same time. Each one is in memory two times.
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u32).range(1..=64))]
    jobs: u32,

    /// The memory for the sort and the merge of rows, in MiB.
    #[arg(long, default_value_t = 2_048, value_parser = clap::value_parser!(u64).range(1..))]
    memory_mb: u64,

    /// The memory for the rows of the WAL, in MiB.
    #[arg(long, default_value_t = 512, value_parser = clap::value_parser!(u64).range(1..))]
    wal_memory_mb: u64,
}

pub async fn run(args: ImportArgs) -> anyhow::Result<()> {
    let from = args.from.build()?;
    let to = args.object_store.build()?;
    let options = Options {
        jobs: args.jobs as usize,
        memory: (args.memory_mb << 20) as usize,
        flush_bytes: args.wal_memory_mb << 20,
        dry_run: args.dry_run,
        node: args.from_node,
        skip_missing_files: args.skip_missing_files,
    };
    let report = import::run(from, to, options).await?;
    print(&report);
    Ok(())
}

fn print_paths(title: &str, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    println!("{title}: {}", paths.len());
    for path in paths.iter().take(SHOWN) {
        println!("  {path}");
    }
    if paths.len() > SHOWN {
        println!("  and {} more", paths.len() - SHOWN);
    }
}

fn print(report: &Report) {
    if !report.already_complete {
        println!(
            "files of reflux: {}, with {} rows",
            report.files, report.rows
        );
        println!("WAL files with more rows: {}", report.wal_files);
        if report.unknown_inputs > 0 {
            println!(
                "compacted files whose inputs are not known: {}",
                report.unknown_inputs
            );
        }
    }
    print_paths(
        "warning: files in the bucket that the old system does not have in its list, not imported",
        &report.unlisted,
    );
    print_paths(
        "warning: live files that are not in the bucket, their rows are lost",
        &report.missing,
    );
    print_paths(
        "warning: files with an overlap, and it is not known which one has the newer rows",
        &report.unclear_order,
    );
    if let Some(running) = &report.running {
        println!("warning: the import would not start now: {running}");
    }
    print_paths(
        "files of deleted tables, not imported",
        &report.without_table,
    );
    let Some(cluster) = report.cluster else {
        println!("dry run: nothing was written");
        return;
    };
    if report.already_complete {
        println!("an earlier run completed the import");
    } else {
        println!("files from an earlier run: {}", report.kept_files);
        println!("files from the WAL: {}", report.files_from_wal);
        println!(
            "rows with the key of a later row in the same file: {}",
            report.duplicates
        );
        print_paths("files with such rows", &report.files_with_duplicates);
    }
    println!("the import is complete. Start each node with an empty disk and with:");
    println!("  --restore-cluster {cluster:032x}");
}
