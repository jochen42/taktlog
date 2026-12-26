//! What a reflux bucket has: the live files, the catalog, and the rows that are only in the WAL.
//! The bucket must come from reflux 3.12.4 or later. It can have files of older versions.
//!
//! The formats are the ones of reflux. The order of the files follows the rules
//! of reflux.
//!
//! reflux has two layouts. **Separate nodes** share these objects:
//!
//! | Object | Content |
//! |---|---|
//! | `_inventory/checkpoint/<id>.full.json` | The live files up to a mark of each writer and of the compactions |
//! | `_inventory/wal/<writer>/<number>.info.json` | The snapshots of a writer: its new files |
//! | `_inventory/compactions/<id>.compaction.json` | The outputs and the inputs of a compaction. The IDs sort by time |
//! | `_catalog/catalog/v3` | The catalog, in the format of upstream |
//! | `_locks/*.lease` | The nodes that run |
//! | `<writer>/snapshots/...` | The same snapshots. The copy in `_inventory/` can be missing |
//! | `<writer>/wal/...`, `<node>/dbs/...` | Rows, and the Parquet files |
//!
//! **One node** has all objects below its own prefix: `<node>/catalog`, `<node>/snapshots`,
//! `<node>/snapshot-checkpoints/<month>`, and `<node>/compactions`. It has no lease.
//!
//! reflux ignores an object that it cannot read. Here this is an error: the result would not have
//! some rows, and nobody would see it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use anyhow::Context;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt};
use influxdb3_id::{DbId, SerdeVecMap};
use influxdb3_wal::object_store::wal_path;
use influxdb3_wal::serialize::verify_file_type_and_deserialize;
use influxdb3_wal::{WalContents, WalFileSequenceNumber};
use influxdb3_write::paths::SnapshotInfoFilePath;
use influxdb3_write::{DatabaseTables, PersistedSnapshot, PersistedSnapshotVersion};
use object_store::path::Path;
use object_store::{Error, ObjectMeta, ObjectStore};
use serde::Deserialize;
use serde::de::DeserializeOwned;

const INVENTORY: &str = "_inventory";
const LEASES: [&str; 2] = ["_locks/writer.lease", "_locks/compactor.lease"];
/// Small requests at the same time.
const REQUESTS: usize = 64;

/// A live Parquet file of reflux.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub path: String,
    pub db_id: u32,
    pub table_id: u32,
    /// From the path. A file of a writer has 1.
    pub generation: u8,
    pub chunk_time: i64,
    pub min_time: i64,
    pub max_time: i64,
    pub size_bytes: u64,
    pub row_count: u64,
}

/// The live files, and what the import must tell the user.
#[derive(Default)]
pub struct Files {
    pub live: Vec<Listed>,
    /// Parquet files in the bucket that reflux does not have in its lists.
    pub unlisted: Vec<String>,
    /// Files of the lists that are not in the bucket.
    pub missing: Vec<Listed>,
    /// Files that overlap in time, and the bucket does not show which one has the newer rows.
    pub unclear_order: Vec<String>,
    /// Compacted files whose inputs are not known.
    pub unknown_inputs: usize,
}

/// Where reflux keeps its lists and its catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Layout {
    SeparateNodes,
    OneNode(String),
}

/// The parts of a checkpoint that the import uses.
#[derive(Deserialize)]
struct Checkpoint {
    /// The newest snapshot of each writer in the checkpoint.
    wal_high_water: HashMap<String, u64>,
    #[serde(default)]
    wal_file_high_water: HashMap<String, u64>,
    /// The newest compaction in the checkpoint.
    compactions_high_water: Option<String>,
    merged_snapshot: PersistedSnapshot,
    /// Removed files that a later snapshot can still name.
    #[serde(default)]
    tombstones: Vec<(String, u64)>,
    #[serde(default)]
    compaction_tombstones: Vec<(String, String)>,
}

/// The parts of a monthly checkpoint of one node that the import uses.
#[derive(Deserialize)]
struct Month {
    last_snapshot_sequence_number: u64,
    /// The last WAL file whose rows are in Parquet files.
    wal_file_sequence_number: u64,
    databases: SerdeVecMap<DbId, DatabaseTables>,
    /// Files of the months before.
    #[serde(default)]
    pending_removed_files: SerdeVecMap<DbId, DatabaseTables>,
}

struct Compaction {
    id: String,
    outputs: Vec<Listed>,
    inputs: Vec<Listed>,
}

/// The WAL files whose rows are in a Parquet file, as their lowest and highest number. The name
/// of a file of a writer has this number.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Lineage {
    writer: String,
    /// `None`: an input is not known.
    oldest: Option<u64>,
    newest: u64,
}

type Lineages = HashMap<String, Lineage>;

/// The objects that a node of reflux changes while it runs.
type Mark = BTreeMap<String, (u64, Option<String>, DateTime<Utc>)>;

pub struct Source {
    pub store: Arc<dyn ObjectStore>,
    layout: Layout,
    mark: Mark,
    /// The writers, and the last WAL file whose rows are in Parquet files.
    writers: BTreeMap<String, Option<u64>>,
}

async fn list(store: &dyn ObjectStore, prefix: &str) -> anyhow::Result<Vec<ObjectMeta>> {
    let objects = store.list(Some(&Path::parse(prefix)?));
    Ok(objects.try_collect().await?)
}

async fn has_objects(store: &dyn ObjectStore, prefix: &str) -> anyhow::Result<bool> {
    let mut objects = store.list(Some(&Path::parse(prefix)?));
    Ok(objects.try_next().await?.is_some())
}

async fn read_json<T>(store: &dyn ObjectStore, path: &str) -> anyhow::Result<T>
where
    T: DeserializeOwned + Send + 'static,
{
    let bytes = store.get(&Path::parse(path)?).await?.bytes().await?;
    // A checkpoint of a large bucket has more than 100 MB.
    let value = tokio::task::spawn_blocking(move || serde_json::from_slice(&bytes)).await?;
    value.with_context(|| format!("{path} is not valid"))
}

async fn read_all<T, F>(paths: Vec<String>, read: impl Fn(String) -> F) -> anyhow::Result<Vec<T>>
where
    F: Future<Output = anyhow::Result<T>>,
{
    let reads = futures::stream::iter(paths).map(read).buffered(REQUESTS);
    reads.try_collect().await
}

/// The directories at the top of the bucket that belong to a node.
async fn nodes(store: &dyn ObjectStore) -> anyhow::Result<Vec<String>> {
    let top = store.list_with_delimiter(None).await?.common_prefixes;
    let names = top.into_iter().map(|path| path.to_string());
    Ok(names.filter(|name| !name.starts_with('_')).collect())
}

/// The nodes that have a catalog of their own.
async fn single_nodes(store: &dyn ObjectStore) -> anyhow::Result<Vec<String>> {
    let mut found = Vec::new();
    for node in nodes(store).await? {
        if has_objects(store, &format!("{node}/catalog")).await? {
            found.push(node);
        }
    }
    Ok(found)
}

/// True if reflux wrote into this bucket.
pub async fn is_reflux(store: &dyn ObjectStore) -> anyhow::Result<bool> {
    Ok(has_objects(store, INVENTORY).await? || !single_nodes(store).await?.is_empty())
}

/// The generation in the path of a compacted file. A file of a writer has none.
fn generation(path: &str) -> Option<u8> {
    path.split('/')
        .find_map(|part| part.strip_prefix("gen")?.parse().ok())
}

/// The files that a snapshot names.
fn listed(databases: &SerdeVecMap<DbId, DatabaseTables>) -> impl Iterator<Item = Listed> {
    databases.iter().flat_map(|(db, tables)| {
        tables.tables.iter().flat_map(move |(table, files)| {
            files.iter().map(move |file| Listed {
                path: file.path.to_string(),
                db_id: db.get(),
                table_id: table.get(),
                generation: generation(&file.path).unwrap_or(1),
                chunk_time: file.chunk_time,
                min_time: file.min_time,
                max_time: file.max_time,
                size_bytes: file.size_bytes,
                row_count: file.row_count,
            })
        })
    })
}

/// The number in a name such as `<number>.wal`.
pub fn number(path: &str, end: &str) -> Option<u64> {
    path.rsplit('/').next()?.strip_suffix(end)?.parse().ok()
}

fn name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

impl Source {
    /// `wanted`: the node, if the bucket has more than one node with a catalog of its own.
    pub async fn open(store: Arc<dyn ObjectStore>, wanted: Option<&str>) -> anyhow::Result<Self> {
        let layout = if has_objects(&store, INVENTORY).await? {
            Layout::SeparateNodes
        } else {
            let nodes = single_nodes(&store).await?;
            let node = match (wanted, nodes.as_slice()) {
                (_, []) => anyhow::bail!("reflux did not write this bucket"),
                (Some(wanted), nodes) => nodes.iter().find(|node| *node == wanted),
                (None, [node]) => Some(node),
                (None, _) => None,
            };
            let node = node.with_context(|| {
                format!(
                    "select a node with --from-node. The bucket has: {}. Each one has a catalog of \
                     its own, thus one import has the data of one node",
                    nodes.join(", ")
                )
            })?;
            Layout::OneNode(node.clone())
        };
        let mut source = Self {
            store,
            layout,
            mark: Mark::new(),
            writers: BTreeMap::new(),
        };
        // Before all other reads: a change after this point is visible at the end.
        source.mark = source.read_mark().await?;
        Ok(source)
    }

    async fn read_mark(&self) -> anyhow::Result<Mark> {
        let prefixes = match &self.layout {
            Layout::SeparateNodes => {
                let shared = ["checkpoint", "compactions", "wal"];
                let shared = shared.map(|name| format!("{INVENTORY}/{name}"));
                let nodes = nodes(&self.store).await?.into_iter();
                (shared.into_iter())
                    .chain(["_catalog".to_string()])
                    .chain(
                        nodes.flat_map(|node| ["wal", "snapshots"].map(|n| format!("{node}/{n}"))),
                    )
                    .collect()
            }
            Layout::OneNode(node) => {
                let own = [
                    "catalog",
                    "wal",
                    "snapshots",
                    "snapshot-checkpoints",
                    "compactions",
                ];
                own.map(|name| format!("{node}/{name}")).to_vec()
            }
        };
        let mut mark = Mark::new();
        for prefix in prefixes {
            for object in list(&self.store, &prefix).await? {
                let version = (object.size, object.e_tag, object.last_modified);
                mark.insert(object.location.to_string(), version);
            }
        }
        Ok(mark)
    }

    /// Fails if a node of reflux runs, or if one wrote into the bucket after [`Self::open`].
    pub async fn check_unchanged(&self) -> anyhow::Result<()> {
        self.check_leases().await?;
        let now = self.read_mark().await?;
        let changed = (now.iter())
            .find(|(path, version)| self.mark.get(*path) != Some(version))
            .or_else(|| self.mark.iter().find(|(path, _)| !now.contains_key(*path)));
        if let Some((path, _)) = changed {
            anyhow::bail!(
                "a reflux node changed {path} during the import. Stop all nodes of reflux, and \
                 start the import again"
            );
        }
        Ok(())
    }

    /// Fails if a node holds a lease. A node without leases is visible only by its writes.
    pub async fn check_leases(&self) -> anyhow::Result<()> {
        #[derive(Deserialize)]
        struct Lease {
            owner: String,
            expires_at_unix_ms: i64,
        }
        for path in LEASES {
            match self.store.head(&Path::parse(path)?).await {
                Err(Error::NotFound { .. }) => continue,
                other => other?,
            };
            let lease: Lease = read_json(&self.store, path).await?;
            let expires = DateTime::<Utc>::from_timestamp_millis(lease.expires_at_unix_ms);
            let expires = expires.with_context(|| format!("{path} is not valid"))?;
            anyhow::ensure!(
                expires <= Utc::now(),
                "reflux runs on this bucket: {} holds {path}. Stop all nodes of reflux. After a \
                 crash, wait until {}",
                lease.owner,
                expires.to_rfc3339()
            );
        }
        Ok(())
    }

    fn marked(&self, prefix: &str, end: &str) -> Vec<String> {
        let paths = self.mark.range(prefix.to_string()..).map(|(path, _)| path);
        let paths = paths.take_while(|path| path.starts_with(prefix));
        paths.filter(|path| path.ends_with(end)).cloned().collect()
    }

    /// The catalog, below `_catalog`.
    pub async fn catalog(&self) -> anyhow::Result<Vec<(String, Bytes)>> {
        let prefix = match &self.layout {
            Layout::SeparateNodes => "_catalog",
            Layout::OneNode(node) => node,
        };
        // reflux writes this object at the end of the conversion of an older catalog.
        anyhow::ensure!(
            (self.mark).contains_key(&format!("{prefix}/catalog/v3/snapshot")),
            "the bucket has no catalog of reflux 3.12 below {prefix}. The import needs a bucket of \
             reflux 3.12.4 or later. Start this version on the bucket first"
        );
        let store = &self.store;
        read_all(
            self.marked(&format!("{prefix}/catalog/v3/"), ""),
            |path| async move {
                let object = store.get(&Path::parse(&path)?).await?;
                let path = path.replacen(prefix, "_catalog", 1);
                anyhow::Ok((path, object.bytes().await?))
            },
        )
        .await
    }

    /// The live files in the order of their writes.
    pub async fn files(&mut self) -> anyhow::Result<Files> {
        let mut added: HashMap<String, Listed> = HashMap::new();
        let mut removed: HashSet<String> = HashSet::new();
        let mut marks: HashMap<String, u64> = HashMap::new();
        let mut last_compaction = None;
        let mut last_month = 0;

        // 1. The checkpoints.
        match &self.layout {
            Layout::SeparateNodes => {
                let checkpoints = self.marked("_inventory/checkpoint/", ".full.json");
                if let Some(path) = checkpoints.last() {
                    let found: Checkpoint = read_json(&self.store, path).await?;
                    let files = listed(&found.merged_snapshot.databases);
                    added.extend(files.map(|file| (file.path.clone(), file)));
                    for writer in found.wal_high_water.keys() {
                        let wal = found.wal_file_high_water.get(writer).copied();
                        self.writers.insert(writer.clone(), wal);
                    }
                    removed.extend(found.tombstones.into_iter().map(|(path, _)| path));
                    removed.extend(
                        found
                            .compaction_tombstones
                            .into_iter()
                            .map(|(path, _)| path),
                    );
                    marks = found.wal_high_water;
                    last_compaction = found.compactions_high_water;
                }
                for path in self.marked("_inventory/wal/", ".info.json") {
                    let writer = path.split('/').nth(2).unwrap_or_default();
                    self.writers.entry(writer.to_string()).or_default();
                }
            }
            Layout::OneNode(node) => {
                // They are necessary only if someone deleted old snapshots.
                let months = self.marked(&format!("{node}/snapshot-checkpoints/"), ".json");
                let store = &self.store;
                let read = |path: String| async move { read_json::<Month>(store, &path).await };
                let months = read_all(months, read).await?;
                let mut wal = None;
                for month in months {
                    wal = wal.max(Some(month.wal_file_sequence_number));
                    last_month = last_month.max(month.last_snapshot_sequence_number);
                    added.extend(listed(&month.databases).map(|file| (file.path.clone(), file)));
                    removed.extend(listed(&month.pending_removed_files).map(|file| file.path));
                }
                self.writers.insert(node.clone(), wal);
            }
        }

        // 2. The snapshots of the writers.
        for writer in self.writers.keys().cloned().collect::<Vec<_>>() {
            let mark = marks.get(&writer).copied();
            for (path, snapshot) in self.snapshots(&writer, mark, last_month).await? {
                let wal = self.writers.get_mut(&writer).expect("it is in the map");
                *wal = (*wal).max(Some(snapshot.wal_file_sequence_number.as_u64()));
                let sequence = snapshot.snapshot_sequence_number.as_u64();
                tracing::debug!(path, sequence, "read a snapshot");
                if mark.is_none_or(|mark| sequence > mark) {
                    let files = listed(&snapshot.databases);
                    added.extend(files.map(|file| (file.path.clone(), file)));
                    removed.extend(listed(&snapshot.removed_files).map(|file| file.path));
                }
            }
        }

        // 3. The compactions. Also the ones of the checkpoint: they give the order of the files.
        let compactions = self.compactions().await?;
        let lineages = trace(&compactions);
        let mut inputs_before = HashSet::new();
        for compaction in compactions {
            // Two jobs of reflux could publish their IDs in the wrong order. Then the checkpoint
            // can have the mark of the later one, and the inputs of the earlier one.
            let known = last_compaction.as_ref() >= Some(&compaction.id);
            let alive =
                |file: &Listed| added.contains_key(&file.path) && !removed.contains(&file.path);
            if known && !compaction.inputs.iter().any(alive) {
                inputs_before.extend(compaction.inputs.into_iter().map(|file| file.path));
                continue;
            }
            let outputs = compaction.outputs.into_iter();
            added.extend(outputs.map(|file| (file.path.clone(), file)));
            removed.extend(compaction.inputs.into_iter().map(|file| file.path));
        }

        // 4. What the bucket has. No path is used two times, thus the sequence of an addition and
        //    a removal is not important.
        added.retain(|path, _| !removed.contains(path));
        let mut objects = self.objects(added.keys()).await?;
        let mut files = Files::default();
        let mut live = Vec::new();
        for (path, mut file) in added {
            let Some(size) = objects.remove(&path) else {
                files.missing.push(file);
                continue;
            };
            file.size_bytes = size;
            let lineage = lineage_of(&path, &lineages);
            live.push((file, lineage));
        }
        // The output of a job without a manifest has only rows that its inputs also have. A file
        // of a writer can have rows that no other file has.
        files.unlisted = (objects.into_keys())
            .filter(|path| generation(path).is_none())
            .filter(|path| !removed.contains(path) && !inputs_before.contains(path))
            .collect();
        files.unlisted.sort();
        files.missing.sort_by(|a, b| a.path.cmp(&b.path));
        files.unknown_inputs = live.iter().filter(|(_, lineage)| lineage.is_none()).count();
        files.unclear_order = unclear_order(&live);
        sort_by_writes(&mut live);
        files.live = live.into_iter().map(|(file, _)| file).collect();
        Ok(files)
    }

    /// The snapshots of a writer after `mark`, and its newest one. It has the position of the
    /// writer, also if the checkpoint does not have it.
    async fn snapshots(
        &self,
        writer: &str,
        mark: Option<u64>,
        last_month: u64,
    ) -> anyhow::Result<Vec<(String, PersistedSnapshot)>> {
        let after = |sequence: &u64| mark.is_none_or(|mark| *sequence > mark);
        let mut found: BTreeMap<u64, String> = BTreeMap::new();
        for path in self.marked(&format!("_inventory/wal/{writer}/"), ".info.json") {
            let inverted = number(&path, ".info.json");
            let inverted = inverted.with_context(|| format!("the name of {path} is not valid"))?;
            found.insert(u64::MAX - inverted, path);
        }
        // reflux writes the snapshot here first. It does not repeat a copy that failed.
        for path in self.marked(&format!("{writer}/snapshots/"), ".info.json") {
            let sequence = SnapshotInfoFilePath::parse_sequence_number(&path);
            let sequence = sequence.with_context(|| format!("the name of {path} is not valid"))?;
            found.insert(sequence.as_u64(), path);
        }
        let newest = found.keys().next_back().copied();
        if self.layout != Layout::SeparateNodes {
            // One node counts its snapshots without a gap.
            for sequence in last_month + 1..=newest.unwrap_or(0) {
                anyhow::ensure!(
                    found.contains_key(&sequence),
                    "the snapshot {sequence} of {writer} is not in the bucket, and no checkpoint has \
                     its files"
                );
            }
        }
        found.retain(|sequence, _| after(sequence) || Some(*sequence) == newest);
        let store = &self.store;
        read_all(found.into_values().collect(), |path| async move {
            // The copy has no field for the version.
            let snapshot = if path.starts_with(INVENTORY) {
                read_json(store, &path).await?
            } else {
                let PersistedSnapshotVersion::V1(snapshot) = read_json(store, &path).await?;
                snapshot
            };
            anyhow::Ok((path, snapshot))
        })
        .await
    }

    /// All compactions, sorted by their ID.
    async fn compactions(&self) -> anyhow::Result<Vec<Compaction>> {
        const END: &str = ".compaction.json";
        let paths = match &self.layout {
            Layout::SeparateNodes => self.marked("_inventory/compactions/", END),
            Layout::OneNode(node) => self.marked(&format!("{node}/compactions/"), END),
        };
        let store = &self.store;
        let mut compactions = read_all(paths, |path| async move {
            let snapshot: PersistedSnapshot = read_json(store, &path).await?;
            anyhow::Ok(Compaction {
                id: name(&path).trim_end_matches(END).to_string(),
                outputs: listed(&snapshot.databases).collect(),
                inputs: listed(&snapshot.removed_files).collect(),
            })
        })
        .await?;
        compactions.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(compactions)
    }

    /// The Parquet files of all nodes that a writer or a live file names.
    async fn objects<'a>(
        &self,
        live: impl Iterator<Item = &'a String>,
    ) -> anyhow::Result<HashMap<String, u64>> {
        let mut prefixes: BTreeSet<String> = self
            .writers
            .keys()
            .map(|writer| format!("{writer}/dbs"))
            .collect();
        for path in live {
            let (node, _) = path
                .split_once("/dbs/")
                .with_context(|| format!("{path} has no directory dbs"))?;
            prefixes.insert(format!("{node}/dbs"));
        }
        let mut found = HashMap::new();
        for prefix in prefixes {
            let mut objects = self.store.list(Some(&Path::parse(prefix)?));
            while let Some(object) = objects.try_next().await? {
                if object.location.extension() == Some("parquet") {
                    found.insert(object.location.to_string(), object.size);
                }
            }
        }
        Ok(found)
    }

    /// The writer with WAL files after its newest snapshot, and their numbers. Only one writer
    /// can have such files: the order of the rows of two writers is not known.
    pub fn wal(&self) -> anyhow::Result<(String, Vec<u64>)> {
        let mut found: Option<(String, Vec<u64>)> = None;
        for (writer, covered) in &self.writers {
            let paths = self.marked(&format!("{writer}/wal/"), ".wal");
            let numbers: Vec<_> = (paths.iter().filter_map(|path| number(path, ".wal")))
                .filter(|number| covered.is_none_or(|covered| *number > covered))
                .collect();
            // The first WAL file of a writer has the number 1.
            let numbers = without_gap(numbers, Some(covered.unwrap_or(0)))?;
            if numbers.is_empty() {
                continue;
            }
            if let Some((other, _)) = &found {
                anyhow::bail!(
                    "{other} and {writer} have rows that are only in the WAL. Start and stop one of \
                     these writers with reflux, until its rows are in Parquet files"
                );
            }
            found = Some((writer.clone(), numbers));
        }
        Ok(found.unwrap_or_default())
    }
}

/// The numbers in their sequence. Fails if one of the WAL files after `cursor` is missing.
pub fn without_gap(mut numbers: Vec<u64>, cursor: Option<u64>) -> anyhow::Result<Vec<u64>> {
    numbers.sort_unstable();
    let first = cursor.map(|cursor| cursor + 1).or(numbers.first().copied());
    for (expected, number) in (first.unwrap_or(0)..).zip(&numbers) {
        anyhow::ensure!(
            expected == *number,
            "the WAL has a gap: the file {expected} is not in the bucket"
        );
    }
    Ok(numbers)
}

/// The content of a WAL file, and its encoded size.
pub async fn wal_file(
    store: &dyn ObjectStore,
    writer: &str,
    number: u64,
) -> anyhow::Result<(WalContents, u64)> {
    let path = wal_path(writer, WalFileSequenceNumber::new(number));
    let object = store.get(&path).await;
    let object = object.with_context(|| format!("cannot read {path}"))?;
    let bytes = object.bytes().await?;
    let size = bytes.len() as u64;
    let contents = verify_file_type_and_deserialize(bytes);
    let contents = contents.with_context(|| format!("the WAL file {path} is damaged"))?;
    Ok((contents, size))
}

/// The lineage of a file of a writer, from its name: `<number>.parquet`, or `<number>-<part>.parquet`.
fn of_writer(path: &str) -> Option<Lineage> {
    if generation(path).is_some() {
        return None;
    }
    let stem = name(path).strip_suffix(".parquet")?;
    let number = stem.split('-').next()?.parse().ok()?;
    Some(Lineage {
        writer: path.split_once("/dbs/")?.0.to_string(),
        oldest: Some(number),
        newest: number,
    })
}

fn lineage_of(path: &str, known: &Lineages) -> Option<Lineage> {
    of_writer(path).or_else(|| known.get(path).cloned())
}

/// The lineage of each compacted file.
fn trace(compactions: &[Compaction]) -> Lineages {
    let mut known = Lineages::new();
    let mut open: Vec<_> = (compactions.iter())
        .flat_map(|job| job.outputs.iter().map(move |output| (output, &job.inputs)))
        .collect();
    // A compaction can come before the one that made its inputs: old versions of reflux made the
    // ID at the start of a job. Thus the files with only known inputs come first.
    for partial in [false, true] {
        loop {
            let before = open.len();
            open.retain(|(output, inputs)| {
                let lineage = trace_one(output, inputs, &known, partial);
                let found = lineage.is_some();
                known.extend(lineage.map(|lineage| (output.path.clone(), lineage)));
                !found
            });
            if open.len() == before {
                break;
            }
        }
    }
    known
}

fn trace_one(
    output: &Listed,
    inputs: &[Listed],
    known: &Lineages,
    partial: bool,
) -> Option<Lineage> {
    let mut result: Option<Lineage> = None;
    let mut complete = true;
    // A job can write more than one file. An input has rows only in the files of its time range.
    let inputs = (inputs.iter())
        .filter(|input| input.max_time >= output.min_time && input.min_time <= output.max_time);
    for input in inputs {
        let Some(lineage) = lineage_of(&input.path, known) else {
            if partial {
                complete = false;
                continue;
            }
            return None;
        };
        complete &= lineage.oldest.is_some();
        result = Some(match result {
            None => lineage,
            Some(sum) => {
                // The numbers of two writers have no relation.
                complete &= sum.writer == lineage.writer;
                Lineage {
                    oldest: sum.oldest.min(lineage.oldest),
                    newest: sum.newest.max(lineage.newest),
                    writer: sum.writer,
                }
            }
        });
    }
    result.map(|lineage| Lineage {
        oldest: lineage.oldest.filter(|_| complete),
        ..lineage
    })
}

/// The file with the newest write comes last. A compacted file whose inputs are not known comes
/// first: reflux also gives a file of the writer the priority.
fn sort_by_writes(files: &mut [(Listed, Option<Lineage>)]) {
    files.sort_by(|(a, first), (b, second)| {
        let newest = |lineage: &Option<Lineage>| lineage.as_ref().map(|lineage| lineage.newest);
        // The name of a compacted file sorts by the time of the compaction.
        (newest(first), name(&a.path), &a.path).cmp(&(newest(second), name(&b.path), &b.path))
    });
}

/// The files that overlap a different file of their table in time, and it is not known which one
/// has the newer rows.
fn unclear_order(files: &[(Listed, Option<Lineage>)]) -> Vec<String> {
    let mut tables: HashMap<(u32, u32), Vec<_>> = HashMap::new();
    for entry in files {
        let key = (entry.0.db_id, entry.0.table_id);
        tables.entry(key).or_default().push(entry);
    }
    let mut unclear = BTreeSet::new();
    for mut table in tables.into_values() {
        table.sort_by_key(|(file, _)| file.min_time);
        let mut open: Vec<&(Listed, Option<Lineage>)> = Vec::new();
        for entry in table {
            open.retain(|(other, _)| other.max_time >= entry.0.min_time);
            for other in &open {
                if !clear_order(entry, other) {
                    unclear.extend([entry.0.path.clone(), other.0.path.clone()]);
                }
            }
            open.push(entry);
        }
    }
    unclear.into_iter().collect()
}

/// True if all rows of one file are newer than all rows of the other one.
fn clear_order(a: &(Listed, Option<Lineage>), b: &(Listed, Option<Lineage>)) -> bool {
    let before = |a: &Lineage, b: &Lineage| b.oldest.is_some_and(|oldest| a.newest < oldest);
    match (&a.1, &b.1) {
        (Some(a), Some(b)) => a.writer == b.writer && (before(a, b) || before(b, a)),
        // The compactor takes all files of the writer that it sees. Thus a file of the writer
        // next to a compacted file is newer.
        (None, Some(_)) => b.0.generation == 1,
        (Some(_), None) => a.0.generation == 1,
        (None, None) => false,
    }
}
