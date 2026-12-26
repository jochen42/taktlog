//! The import of a bucket of reflux (section 12 of the design).
//!
//! The import runs without a cluster. It writes the files and a backup into the bucket of taktlog,
//! as a cluster does that is gone. A new cluster then starts with a restore of that backup. Thus
//! the import needs no code in the nodes, and a cluster never has a part of the data.
//!
//! - **The old bucket does not change.** The import reads it through [`read_only::ReadOnly`].
//! - **Each file is written again**, and compared with its source. A file of taktlog has checksums
//!   and no two rows with one key. The old files do not have this in all cases.
//! - **The backup comes last.** Before it, nobody can use the files. An import that stopped starts
//!   again, and keeps the files that are complete.

pub mod duplicates;
pub mod read_only;
pub mod reflux;

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Context;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use influxdb3_catalog::catalog::{Catalog, TableDefinition};
use influxdb3_id::{DbId, TableId};
use influxdb3_wal::WalOp;
use iox_time::{SystemProvider, TimeProvider};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{Error, ObjectStore, PutMode};
use xxhash_rust::xxh3::xxh3_64;

use crate::bucket::{self, Backup, Bucket};
use crate::engine;
use crate::entry::{FileEntry, LogEntry, NEWEST_FORMAT, Proposal, Response};
use crate::flush::{self, Exporter};
use crate::machine::Shared;
use crate::settings::Limits;
use crate::state::State;
use crate::tail;
use reflux::{Listed, Source};

pub struct Options {
    /// The files that the import writes at the same time.
    pub jobs: usize,
    /// The memory for the sort and the merge of rows.
    pub memory: usize,
    /// The memory of the rows of the WAL that goes into one set of files.
    pub flush_bytes: u64,
    /// Read all lists, and write nothing.
    pub dry_run: bool,
    /// The node of reflux, if the bucket has the catalogs of more than one.
    pub node: Option<String>,
    /// Continue without the rows of live files that are not in the bucket.
    pub skip_missing_files: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            jobs: 4,
            memory: 2 << 30,
            flush_bytes: 512 << 20,
            dry_run: false,
            node: None,
            skip_missing_files: false,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// The value for `--restore-cluster`. `None` after a dry run.
    pub cluster: Option<u128>,
    /// An earlier run completed the import. This one changed nothing.
    pub already_complete: bool,
    /// The live files, and their rows.
    pub files: usize,
    pub rows: u64,
    /// The files that an earlier run had written.
    pub kept_files: usize,
    /// The files with two rows for one key, and the number of the rows that went away.
    pub files_with_duplicates: Vec<String>,
    pub duplicates: u64,
    /// The WAL files with rows that were in no Parquet file, and the files that they gave.
    pub wal_files: usize,
    pub files_from_wal: usize,
    /// Parquet files that the old system does not have in its list. The import does not use them:
    /// the results of the old system do not have their rows.
    pub unlisted: Vec<String>,
    /// Files of a table that the catalog does not have any more.
    pub without_table: Vec<String>,
    /// Live files that are not in the bucket. Their rows are lost.
    pub missing: Vec<String>,
    /// Files that overlap in time, and the bucket does not show which one has the newer rows. If
    /// two of them have different values for one key, the result can have the older one.
    pub unclear_order: Vec<String>,
    /// Compacted files whose inputs are not known.
    pub unknown_inputs: usize,
    /// A dry run found a node of the old system that runs.
    pub running: Option<String>,
}

fn table(catalog: &Catalog, db_id: u32, table_id: u32) -> Option<Arc<TableDefinition>> {
    let db = catalog.db_schema_by_id(&DbId::new(db_id))?;
    db.table_definition_by_id(&TableId::new(table_id))
}

/// Imports the bucket `from` into the bucket `to`.
pub async fn run(
    from: Arc<dyn ObjectStore>,
    to: Arc<dyn ObjectStore>,
    options: Options,
) -> anyhow::Result<Report> {
    let from = Arc::new(read_only::ReadOnly(from));
    let mut source = Source::open(from, options.node.as_deref()).await?;
    if !options.dry_run {
        source.check_leases().await?;
    }
    anyhow::ensure!(
        !reflux::is_reflux(&to).await?,
        "the bucket for taktlog is a bucket of reflux. Use a different bucket, or a prefix"
    );
    let objects = source.catalog().await?;
    let catalog = bucket::older_catalog(&objects).await?;
    let files = source.files().await?;
    let (writer, wal) = source.wal()?;
    let mut report = Report {
        unlisted: files.unlisted,
        wal_files: wal.len(),
        unclear_order: files.unclear_order,
        unknown_inputs: files.unknown_inputs,
        ..Default::default()
    };
    // The list of reflux is exact.
    let now = SystemProvider::new().now();
    let lost = (files.missing.iter()).filter(|file| !expired(file, &catalog, now));
    report.missing = lost.map(|file| file.path.clone()).collect();
    if let Some(path) = report.missing.first()
        && !options.skip_missing_files
        && !options.dry_run
    {
        anyhow::bail!(
            "{} live files of reflux are not in the bucket, for example {path}. Use \
             --skip-missing-files to continue without their rows",
            report.missing.len()
        );
    }
    let mut live = Vec::new();
    for file in files.live {
        match table(&catalog, file.db_id, file.table_id) {
            Some(table) => live.push((file, table)),
            None => report.without_table.push(file.path),
        }
    }
    report.files = live.len();
    report.rows = live.iter().map(|(file, _)| file.row_count).sum();
    tracing::info!(
        files = report.files,
        rows = report.rows,
        wal_files = report.wal_files,
        "read the lists of the old bucket"
    );
    if options.dry_run {
        if let Err(error) = source.check_unchanged().await {
            report.running = Some(format!("{error:#}"));
        }
        return Ok(report);
    }

    let bucket = Bucket(Arc::clone(&to));
    // The same text for each import of this bucket.
    let id = format!("reflux {}", catalog.catalog_uuid());
    let cluster = claim(&bucket, &id).await?;
    report.cluster = Some(cluster);
    if bucket.has_backup(cluster).await? {
        bucket.load(cluster).await?;
        report.already_complete = true;
        return Ok(report);
    }
    let import = Import::new(cluster, to, catalog, &options).await?;

    // The numbers follow the order for the deduplication.
    let done = import.objects().await?;
    let count = AtomicUsize::new(0);
    let copies: Vec<_> = (1..)
        .zip(&live)
        .map(|(number, (file, table))| {
            let (import, source, done, count) = (&import, &source, &done, &count);
            async move {
                let copy = import.copy(source, number, file, table, done).await;
                let copy = copy.with_context(|| format!("cannot import {}", file.path))?;
                let count = count.fetch_add(1, Ordering::Relaxed) + 1;
                if count.is_multiple_of(100) {
                    tracing::info!(files = count, "imported");
                }
                anyhow::Ok(copy)
            }
        })
        .collect();
    let copies: Vec<Copy> = (futures::stream::iter(copies).buffered(options.jobs.max(1)))
        .try_collect()
        .await?;
    for (copy, (file, _)) in copies.iter().zip(&live) {
        report.kept_files += usize::from(copy.kept);
        if copy.duplicates > 0 {
            report.files_with_duplicates.push(file.path.clone());
            report.duplicates += copy.duplicates;
        }
    }
    let copied = copies.len();
    import.start(copies, objects)?;
    let mut waiting = 0;
    for number in wal {
        let (contents, size) = reflux::wal_file(&source.store, &writer, number).await?;
        for op in contents.ops {
            if let WalOp::Write(rows) = op {
                let written = import.apply(LogEntry::Write(rows));
                written.with_context(|| format!("the WAL file {number}"))?;
            }
        }
        // The exact size costs time.
        waiting += size;
        if waiting > options.flush_bytes / 8 {
            import.shared.measure();
            waiting = 0;
            if import.shared.buffer_bytes() >= options.flush_bytes {
                import.flush().await?;
            }
        }
    }
    import.flush().await?;

    let backup = Backup::of(&import.shared, &[])?;
    report.files_from_wal = backup.files.len() - copied;
    import.remove_others(&backup).await?;
    // The last step before the data is usable.
    source.check_unchanged().await?;
    bucket.write_backup(&backup).await?;
    let written = bucket.load(cluster).await?;
    anyhow::ensure!(
        written.files.len() == backup.files.len(),
        "the backup of the import has a wrong number of files"
    );
    Ok(report)
}

/// True if no query can show the rows of the file.
fn expired(file: &Listed, catalog: &Catalog, now: iox_time::Time) -> bool {
    let db = catalog.db_schema_by_id(&DbId::new(file.db_id));
    match (&db, table(catalog, file.db_id, file.table_id)) {
        (Some(db), Some(table)) => {
            let oldest = db.get_retention_period_cutoff_ts_nanos(now, &table.table_id);
            db.deleted
                || table.deleted
                || oldest.is_some_and(|oldest| file.max_time < oldest.timestamp_nanos())
        }
        _ => true,
    }
}

/// Makes the import the owner of the bucket, or continues an older run.
async fn claim(bucket: &Bucket, source: &str) -> anyhow::Result<u128> {
    // The name of this object shows that the owner is an import, and not a cluster.
    let mark = |id: u128| Path::from(format!("import/{id:032x}"));
    let id = match bucket.owner().await? {
        Some(id) => id,
        None => {
            let id = uuid::Uuid::new_v4().as_u128();
            bucket.0.put(&mark(id), source.to_string().into()).await?;
            bucket.set_owner(id, PutMode::Create).await?;
            id
        }
    };
    let found = match bucket.0.get(&mark(id)).await {
        Ok(object) => object.bytes().await?,
        Err(Error::NotFound { .. }) => anyhow::bail!(
            "the bucket belongs to the cluster {id:032x}. The import needs an empty bucket or prefix"
        ),
        Err(error) => return Err(error.into()),
    };
    anyhow::ensure!(
        found == source.as_bytes(),
        "the bucket has the import of a different bucket"
    );
    Ok(id)
}

/// A file of taktlog with the rows of an old file.
struct Copy {
    file: FileEntry,
    duplicates: u64,
    kept: bool,
}

struct Import {
    cluster: u128,
    exporter: Exporter,
    shared: Arc<Shared>,
    /// The sources of the files that the import writes now.
    staging: Arc<dyn ObjectStore>,
    index: AtomicUsize,
}

impl Import {
    async fn new(
        cluster: u128,
        to: Arc<dyn ObjectStore>,
        catalog: Arc<Catalog>,
        options: &Options,
    ) -> anyhow::Result<Self> {
        let limits = Limits {
            query_threads: options.jobs.max(1),
            ..Default::default()
        };
        let staging: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let threads = engine::threads(&limits);
        let executor = engine::executor(&threads, &staging, &limits, options.memory);
        let state = State::new(Arc::clone(&catalog), NEWEST_FORMAT);
        let shared = Arc::new(Shared::new(state));
        Ok(Self {
            cluster,
            exporter: Exporter {
                shared: Arc::clone(&shared),
                catalog,
                merger: Arc::clone(&executor),
                executor,
                store: to,
                files: Arc::clone(&staging),
            },
            shared,
            staging,
            index: AtomicUsize::new(0),
        })
    }

    /// The files of this import in the bucket of taktlog, by the path without its end.
    async fn objects(&self) -> anyhow::Result<BTreeMap<String, u64>> {
        let prefix = Path::from(bucket::data(self.cluster));
        let objects = self.exporter.store.list(Some(&prefix));
        let objects = objects.map_ok(|object| (object.location.to_string(), object.size));
        Ok(objects.try_collect().await?)
    }

    /// Writes the rows of one old file into the bucket of taktlog.
    async fn copy(
        &self,
        from: &Source,
        number: u64,
        listed: &Listed,
        table: &Arc<TableDefinition>,
        done: &BTreeMap<String, u64>,
    ) -> anyhow::Result<Copy> {
        // Each run gives the same source the same name.
        let source = format!("{} {}", listed.path, listed.size_bytes);
        let stem = bucket::file_stem(
            self.cluster,
            number,
            listed.db_id,
            listed.table_id,
            listed.chunk_time,
            xxh3_64(source.as_bytes()),
        );
        let written = done.range(stem.clone()..);
        for (path, _) in written.take_while(|(path, _)| path.starts_with(&stem)) {
            match self.kept(path, &stem).await {
                Ok(file) => {
                    // The key has one row now, thus the difference is the number of duplicates.
                    let rows = file.content.rows;
                    let duplicates = listed.row_count.checked_sub(rows);
                    return Ok(Copy {
                        file,
                        duplicates: duplicates.context("a file has more rows than its source")?,
                        kept: true,
                    });
                }
                Err(error) => tracing::warn!("write {path} again: {error:#}"),
            }
        }

        let bytes = from
            .store
            .get(&Path::parse(&listed.path)?)
            .await?
            .bytes()
            .await?;
        let sort_key = table.sort_key.clone();
        let (inside, duplicates) = {
            let bytes = bytes.clone();
            // This work needs seconds for a large file.
            let read = move || {
                anyhow::Ok((
                    flush::inspect(&bytes)?,
                    duplicates::count(&bytes, &sort_key)?,
                ))
            };
            tokio::task::spawn_blocking(read).await??
        };
        anyhow::ensure!(
            inside.content.rows == listed.row_count && bytes.len() as u64 == listed.size_bytes,
            "the file does not agree with the list of reflux"
        );
        // The range of time in the list can be wrong for a file of an older version. The file
        // itself is correct.
        let staged = FileEntry {
            path: format!("{number}.parquet"),
            db_id: listed.db_id,
            table_id: listed.table_id,
            file_id: number,
            // The windows of the old system are different. The compaction of taktlog decides again.
            level: 1,
            chunk_time: listed.chunk_time,
            size_bytes: listed.size_bytes,
            ..inside
        };
        let place = Path::from(staged.path.as_str());
        self.staging.put(&place, bytes.into()).await?;
        let copy = self.rewrite(&staged, &stem, table, duplicates).await;
        self.staging.delete(&place).await?;
        let (file, bytes) = copy?;
        let path = Path::from(file.path.as_str());
        // The name has the hash of the content. A second write of it is harmless.
        self.exporter.store.put(&path, bytes.into()).await?;
        Ok(Copy {
            file,
            duplicates,
            kept: false,
        })
    }

    async fn rewrite(
        &self,
        staged: &FileEntry,
        stem: &str,
        table: &Arc<TableDefinition>,
        duplicates: u64,
    ) -> anyhow::Result<(FileEntry, Bytes)> {
        let mut chunk = engine::file_chunk(table, staged, &self.staging)?;
        if duplicates > 0 {
            chunk = Arc::new(duplicates::WithDuplicates(chunk));
        }
        let stream = self.exporter.merged(table, vec![chunk]).await?;
        let empty = FileEntry {
            path: stem.to_string(),
            db_id: staged.db_id,
            table_id: staged.table_id,
            file_id: staged.file_id,
            chunk_time: staged.chunk_time,
            ..flush::no_rows()
        };
        let (file, bytes) = flush::encode(empty, stream).await?;
        let rows = staged.content.rows - duplicates;
        anyhow::ensure!(
            (file.min_time, file.max_time, file.content.rows)
                == (staged.min_time, staged.max_time, rows)
                && (duplicates > 0 || file.content == staged.content),
            "the new file has different rows"
        );
        Ok((file, bytes))
    }

    /// A file of an earlier run, if it is complete.
    async fn kept(&self, path: &str, stem: &str) -> anyhow::Result<FileEntry> {
        let object = self.exporter.store.get(&Path::parse(path)?).await?;
        let bytes = object.bytes().await?;
        let (mut file, _) = bucket::read_footer(&bytes)?;
        anyhow::ensure!(
            file.path == stem && tail::path(stem, &bytes)? == path,
            "the name does not agree with the content"
        );
        let size = bytes.len() as u64;
        let inside = tokio::task::spawn_blocking(move || flush::inspect(&bytes)).await??;
        anyhow::ensure!(inside.content == file.content, "the rows are damaged");
        file.path = path.to_string();
        file.size_bytes = size;
        Ok(file)
    }

    /// Changes the state as the log of a cluster does.
    fn apply(&self, entry: LogEntry) -> anyhow::Result<()> {
        let index = self.index.fetch_add(1, Ordering::Relaxed) as u64 + 1;
        let id = uuid::Uuid::new_v4().as_u128();
        let command = Proposal { id, entry }.encode(NEWEST_FORMAT)?;
        let mut state = self.shared.state.write();
        match state.apply(index, 0, &command)? {
            Response::Done => Ok(()),
            Response::Refused(reason) => anyhow::bail!(reason),
        }
    }

    /// Gives the state the files and the catalog. The open generation is above all files.
    fn start(&self, copies: Vec<Copy>, catalog: Vec<(String, Bytes)>) -> anyhow::Result<()> {
        self.apply(LogEntry::SetCluster {
            id: self.cluster,
            restore: Some(self.cluster),
        })?;
        self.apply(LogEntry::RestorePart {
            attempt: 1,
            part: 0,
            files: copies.into_iter().map(|copy| copy.file).collect(),
            catalog,
        })?;
        self.apply(LogEntry::Restored {
            attempt: 1,
            parts: 1,
        })
    }

    /// Writes the rows of the WAL into files, with the code of a flush.
    async fn flush(&self) -> anyhow::Result<()> {
        let open = {
            let state = self.shared.state.read();
            let generation = &state.generations[&state.open];
            (!generation.entries.is_empty()).then_some(state.open)
        };
        let Some(generation) = open else {
            return Ok(());
        };
        self.apply(LogEntry::Seal { generation })?;
        let files = self.exporter.export(generation).await?;
        flush::verify(&self.shared, &self.exporter.catalog, generation, &files)?;
        self.apply(LogEntry::flushed(generation, files))?;
        let flushed = self.shared.state.write().flushed.take();
        drop(flushed);
        self.shared.measure();
        Ok(())
    }

    /// Removes the files of earlier runs that this one does not have. A restore could use them.
    /// No cluster knows them: the directory belongs to this import, and it has no backup.
    async fn remove_others(&self, backup: &Backup) -> anyhow::Result<()> {
        let live: HashSet<&str> = backup.files.iter().map(|file| file.path.as_str()).collect();
        for path in self.objects().await?.keys() {
            if !live.contains(path.as_str()) {
                self.exporter.store.delete(&Path::parse(path)?).await?;
            }
        }
        Ok(())
    }
}
