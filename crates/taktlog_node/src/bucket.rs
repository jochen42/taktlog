//! What the bucket has, except the rows: the owner, the backups, and the names.
//!
//! | Path | Content |
//! |---|---|
//! | `cluster` | The ID of the cluster that owns the bucket |
//! | `data/<cluster>/<generation>/...` | The Parquet files |
//! | `backup/<cluster>/<log index>-<random>` | The list of the files, and the catalog |
//!
//! **A backup comes before its flush is in the log.** Thus each flush that has an effect also has
//! a backup. A backup can have the files of a flush that had no effect. That is harmless: their
//! rows were confirmed.
//!
//! **The names protect the bucket against an old state.** If all nodes start with old copies of
//! their disks, the bucket has names that the state cannot know. The leader then stops.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::Context;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use influxdb3_catalog::catalog::{Catalog, CatalogLimits};
use influxdb3_id::{DbId, TableId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{Error, ObjectStore, PutMode};
use parquet::file::metadata::{KeyValue, ParquetMetaDataReader};
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_128;

use crate::entry::FileEntry;
use crate::flush::inspect;
use crate::machine::Shared;
use crate::node::{Surroundings, load_catalog};
use crate::plan::Job;
use crate::tail;

const OWNER: &str = "cluster";
const START: &[u8; 8] = b"tklgbk01";
/// The key of the [`FileEntry`] in the footer of a Parquet file.
const FOOTER: &str = "taktlog.file.1";
/// The mark of a merged file in its name.
const MERGED: &str = "level";
/// The leader keeps this number of backups.
const BACKUPS: usize = 10;

pub fn data(cluster: u128) -> String {
    format!("data/{cluster:032x}")
}

/// The path of a merged file without its end. A flush never makes such a name.
pub fn merged_stem(cluster: u128, job: &Job, random: u64) -> String {
    let (data, generation) = (data(cluster), job.file_id());
    let (db, table, start) = (job.db_id, job.table_id, job.window_start);
    let level = job.level;
    format!("{data}/{generation:012}/{db}-{table}-{start}-{MERGED}{level}-{random:016x}")
}

fn is_merged(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    name.contains(&format!("-{MERGED}"))
}

/// The path of a new file without its end (see [`crate::tail`]).
pub fn file_stem(
    cluster: u128,
    generation: u64,
    db: u32,
    table: u32,
    chunk_time: i64,
    random: u64,
) -> String {
    let data = data(cluster);
    format!("{data}/{generation:012}/{db}-{table}-{chunk_time}-{random:016x}")
}

/// The cluster and the generation in the path of a Parquet file.
pub fn origin(path: &str) -> Option<(u128, u64)> {
    let mut parts = path.strip_prefix("data/")?.split('/');
    let cluster = u128::from_str_radix(parts.next()?, 16).ok()?;
    Some((cluster, parts.next()?.parse().ok()?))
}

/// The entry of a file, without its size and its digest. Its path is the stem: the full path has
/// the hash of the footer.
pub fn footer(file: &FileEntry) -> anyhow::Result<KeyValue> {
    Ok(KeyValue::new(FOOTER.into(), serde_json::to_string(file)?))
}

/// The files and the catalog at one position of the log.
#[derive(Serialize, Deserialize)]
pub struct Backup {
    pub cluster: u128,
    pub applied: u64,
    pub files: Vec<FileEntry>,
    pub catalog: Vec<(String, Bytes)>,
}

impl Backup {
    /// The state of this node, and the files of a flush that is not in the log yet.
    pub fn of(shared: &Shared, new: &[FileEntry]) -> anyhow::Result<Self> {
        let state = shared.state.read();
        let catalog = state.catalog.iter();
        Ok(Self {
            cluster: state.cluster_id.context("the cluster has no ID")?,
            applied: state.applied.map_or(0, |id| id.index),
            files: state.files.values().flatten().chain(new).cloned().collect(),
            catalog: catalog
                .map(|(path, (data, _))| (path.clone(), data.clone()))
                .collect(),
        })
    }

    fn encode(&self) -> anyhow::Result<Bytes> {
        let mut bytes = START.to_vec();
        bytes.extend(bitcode::serialize(self)?);
        let hash = xxh3_128(&bytes);
        bytes.extend(hash.to_le_bytes());
        Ok(bytes.into())
    }

    fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let (content, hash) = bytes
            .split_last_chunk()
            .context("the backup is too short")?;
        anyhow::ensure!(
            xxh3_128(content) == u128::from_le_bytes(*hash),
            "the backup is damaged"
        );
        let content = content.strip_prefix(START).context("a different format")?;
        Ok(bitcode::deserialize(content)?)
    }
}

/// The result of [`Bucket::check`].
#[derive(Debug, thiserror::Error)]
pub enum CheckError {
    /// The bucket and the state do not belong together. Only an operator can help.
    #[error("{0}")]
    Wrong(String),
    #[error("the bucket does not answer: {0}")]
    Bucket(#[from] Error),
}

#[derive(Clone)]
pub struct Bucket(pub Arc<dyn ObjectStore>);

impl Bucket {
    /// The cluster that owns the bucket.
    pub async fn owner(&self) -> Result<Option<u128>, CheckError> {
        let bytes = match self.0.get(&OWNER.into()).await {
            Ok(object) => object.bytes().await?,
            Err(Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let id = std::str::from_utf8(&bytes).ok();
        let id = id.and_then(|id| u128::from_str_radix(id.trim(), 16).ok());
        let wrong = || CheckError::Wrong(format!("the object {OWNER:?} has no ID of a cluster"));
        id.map(Some).ok_or_else(wrong)
    }

    pub async fn set_owner(&self, id: u128, mode: PutMode) -> Result<(), Error> {
        let content = format!("{id:032x}\n");
        let path = Path::from(OWNER);
        let put = self.0.put_opts(&path, content.into(), mode.into());
        put.await.map(|_| ())
    }

    /// The first object below `prefix` whose name comes after `after`.
    async fn first_after(&self, prefix: &str, after: &str) -> Result<Option<Path>, Error> {
        let mut found = (self.0).list_with_offset(Some(&prefix.into()), &after.into());
        Ok(found
            .next()
            .await
            .transpose()?
            .map(|object| object.location))
    }

    /// Makes sure that the bucket belongs to this state. The caller must be the leader, and it
    /// must have each confirmed entry.
    pub async fn check(&self, shared: &Shared) -> Result<(), CheckError> {
        let (id, open, applied, has_files) = {
            let state = shared.state.read();
            let id = state.cluster_id;
            let id = id.ok_or_else(|| CheckError::Wrong("the cluster has no ID".into()))?;
            let applied = state.applied.map_or(0, |id| id.index);
            (id, state.open, applied, !state.files.is_empty())
        };
        let mut owner = self.owner().await?;
        if owner.is_none() && !has_files {
            owner = match self.set_owner(id, PutMode::Create).await {
                Ok(()) => Some(id),
                // The answer to the first attempt can be lost.
                Err(Error::AlreadyExists { .. }) => self.owner().await?,
                Err(error) => return Err(error.into()),
            };
        }
        let wrong = |reason: String| Err(CheckError::Wrong(reason));
        match owner {
            None => {
                return wrong("the bucket is empty, and the cluster has files in it".into());
            }
            Some(owner) if owner != id => {
                return wrong(format!(
                    "the bucket belongs to the cluster {owner:032x}, and this is {id:032x}. Use a \
                     different bucket or prefix, or make a new cluster with a restore"
                ));
            }
            Some(_) => {}
        }
        let data = data(id);
        let newer = self
            .first_after(&data, &format!("{data}/{open:012}"))
            .await?;
        let backups = format!("backup/{id:032x}");
        let after = format!("{backups}/{:020}", applied + 1);
        let newer = match newer {
            None => self.first_after(&backups, &after).await?,
            newer => newer,
        };
        match newer {
            None => Ok(()),
            Some(path) => wrong(format!(
                "the disks of the nodes are old: the bucket has {path}, and the state of the \
                 cluster ends before it. Make a new cluster with a restore"
            )),
        }
    }

    /// Makes the cluster `id` the owner of the bucket of `source`.
    pub async fn take_over(&self, source: u128, id: u128) -> anyhow::Result<()> {
        match self.owner().await? {
            Some(owner) if owner == id => return Ok(()),
            Some(owner) if owner == source => {}
            None => {}
            // A restore that nobody completed: its cluster never wrote a file.
            Some(owner) => anyhow::ensure!(
                self.first_after(&data(owner), "data").await?.is_none()
                    && !self.has_backup(owner).await?,
                "the bucket belongs to the cluster {owner:032x}, and not to {source:032x}"
            ),
        }
        Ok(self.set_owner(id, PutMode::Overwrite).await?)
    }

    pub async fn has_backup(&self, cluster: u128) -> Result<bool, Error> {
        let prefix = format!("backup/{cluster:032x}");
        Ok(self.first_after(&prefix, &prefix).await?.is_some())
    }

    pub async fn write_backup(&self, backup: &Backup) -> anyhow::Result<()> {
        let random = uuid::Uuid::new_v4().as_u128() as u64;
        let (cluster, applied) = (backup.cluster, backup.applied);
        let path = format!("backup/{cluster:032x}/{applied:020}-{random:016x}");
        self.0.put(&path.into(), backup.encode()?.into()).await?;
        Ok(())
    }

    /// The paths of the backups, and the newest one last.
    async fn backups(&self, cluster: u128) -> Result<Vec<Path>, Error> {
        let prefix = Path::from(format!("backup/{cluster:032x}"));
        let objects = self.0.list(Some(&prefix)).map_ok(|object| object.location);
        let mut paths: Vec<_> = objects.try_collect().await?;
        paths.sort();
        Ok(paths)
    }

    /// The index in the log of the oldest backup.
    pub async fn oldest_backup(&self, cluster: u128) -> Result<Option<u64>, Error> {
        let paths = self.backups(cluster).await?;
        // A name that this build does not know could be an old backup: 0.
        let index = |path: &Path| {
            let index = path.filename()?.split('-').next()?;
            index.parse().ok()
        };
        Ok((paths.iter()).map(|path| index(path).unwrap_or(0)).min())
    }

    /// Removes all backups of a cluster except the newest ones.
    pub async fn remove_old_backups(&self, cluster: u128) -> Result<(), Error> {
        let paths = self.backups(cluster).await?;
        for path in &paths[..paths.len().saturating_sub(BACKUPS)] {
            match self.0.delete(path).await {
                Ok(()) | Err(Error::NotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// All backups that are readable, from the oldest to the newest.
    pub async fn all_backups(&self, cluster: u128) -> anyhow::Result<Vec<Backup>> {
        let mut backups = Vec::new();
        for path in self.backups(cluster).await? {
            let bytes = self.0.get(&path).await?.bytes().await?;
            backups.push(Backup::decode(&bytes)?);
        }
        Ok(backups)
    }

    /// Reads what a new cluster needs to continue an older one. The files stay at their place.
    ///
    /// The newest backup has each flush. If it is damaged, an older one and the footers of the
    /// later files have them too.
    pub async fn load(&self, cluster: u128) -> anyhow::Result<Backup> {
        let paths = self.backups(cluster).await?;
        anyhow::ensure!(
            !paths.is_empty(),
            "the bucket has no backup of {cluster:032x}"
        );
        let mut damaged = 0;
        for path in paths.iter().rev() {
            let bytes = self.0.get(path).await?.bytes().await?;
            let mut backup = match Backup::decode(&bytes) {
                Ok(backup) => backup,
                Err(error) => {
                    tracing::warn!(%path, %error, "cannot use a backup");
                    damaged += 1;
                    continue;
                }
            };
            anyhow::ensure!(
                backup.cluster == cluster,
                "{path} is of a different cluster"
            );
            let sizes = self.sizes(cluster, &backup.files).await?;
            if damaged > 0 {
                self.add_later_files(cluster, &sizes, &mut backup).await?;
            }
            let wrong = |file: &&FileEntry| sizes.get(&file.path) != Some(&file.size_bytes);
            let missing: Vec<_> = backup.files.iter().filter(wrong).collect();
            if let Some(first) = missing.first() {
                anyhow::bail!(
                    "{} files of the backup are not in the bucket, or have a different size. The \
                     first one is {}",
                    missing.len(),
                    first.path
                );
            }
            return Ok(backup);
        }
        anyhow::bail!("all {damaged} backups of {cluster:032x} are damaged")
    }

    /// The sizes of all files of the cluster, and of the older clusters whose files it has.
    async fn sizes(
        &self,
        cluster: u128,
        files: &[FileEntry],
    ) -> anyhow::Result<BTreeMap<String, u64>> {
        let origins = files.iter().filter_map(|file| origin(&file.path));
        let clusters: BTreeSet<_> = origins.map(|(id, _)| id).chain([cluster]).collect();
        let mut sizes = BTreeMap::new();
        for id in clusters {
            let mut objects = self.0.list(Some(&data(id).into()));
            while let Some(object) = objects.try_next().await? {
                sizes.insert(object.location.to_string(), object.size);
            }
        }
        Ok(sizes)
    }

    /// Adds the files of the generations after the backup.
    ///
    /// These are only the files of the flushes. Their rows can also be in a merged file, but the
    /// leader never deletes the input of a merge while a backup from before the merge exists.
    async fn add_later_files(
        &self,
        cluster: u128,
        sizes: &BTreeMap<String, u64>,
        backup: &mut Backup,
    ) -> anyhow::Result<()> {
        let newest = backup.files.iter().map(|file| file.file_id).max();
        let newest = newest.unwrap_or(0);
        let later = |path: &str| {
            origin(path).is_some_and(|(id, generation)| id == cluster && generation > newest)
                && !is_merged(path)
        };
        let catalog = older_catalog(&backup.catalog).await?;
        let catalog = &catalog;
        let later: Vec<_> = (sizes.iter())
            .filter(|(path, _)| later(path))
            .map(|(path, size)| async move {
                let bytes = self.0.get(&path.as_str().into()).await?.bytes().await?;
                let (mut file, columns) = read_footer(&bytes).with_context(|| path.clone())?;
                anyhow::ensure!(
                    tail::is_path_of(path, &file.path),
                    "{path} has the footer of {}",
                    file.path
                );
                file.path = path.clone();
                let db = catalog.db_schema_by_id(&DbId::new(file.db_id));
                let table =
                    db.and_then(|db| db.table_definition_by_id(&TableId::new(file.table_id)));
                let known = table.is_some_and(|table| {
                    (columns.iter()).all(|name| table.column_exists(name.as_str()))
                });
                anyhow::ensure!(known, "{path} has a table or a column that no backup has");
                (file.content, file.size_bytes) = (inspect(&bytes)?.content, *size);
                anyhow::Ok(file)
            })
            .collect();
        let files: Vec<_> = (futures::stream::iter(later).buffered(16))
            .try_collect()
            .await?;
        backup.files.extend(files);
        Ok(())
    }
}

/// The catalog in a backup.
pub async fn older_catalog(objects: &[(String, Bytes)]) -> anyhow::Result<Arc<Catalog>> {
    let store = InMemory::new();
    for (path, data) in objects {
        (store.put(&path.as_str().into(), data.clone().into())).await?;
    }
    load_catalog(
        0,
        Arc::new(store),
        &Surroundings::default(),
        CatalogLimits::none(),
    )
    .await
}

/// The entry of a file, and the names of its columns.
pub fn read_footer(bytes: &Bytes) -> anyhow::Result<(FileEntry, Vec<String>)> {
    let metadata = ParquetMetaDataReader::new().parse_and_finish(bytes)?;
    let values = metadata.file_metadata().key_value_metadata();
    let value = (values.into_iter().flatten())
        .find(|value| value.key == FOOTER)
        .and_then(|value| value.value.as_ref());
    let file = serde_json::from_str(value.context("no footer of taktlog")?)?;
    let columns = metadata.file_metadata().schema_descr().columns().iter();
    Ok((
        file,
        columns.map(|column| column.name().to_string()).collect(),
    ))
}
