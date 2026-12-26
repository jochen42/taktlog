//! The flags that select the object store.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, bail};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::prefix::PrefixStore;

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ObjectStoreKind {
    /// Keeps the files in memory. Only for a test with one node.
    Memory,
    /// A directory. Only for a test: all nodes need the same directory.
    File,
    /// Google Cloud Storage.
    Google,
    /// Amazon S3 or a compatible store.
    S3,
}

#[derive(Debug, clap::Args)]
pub struct ObjectStoreArgs {
    /// The type of the object store.
    #[arg(long, value_enum, env = "TAKTLOG_OBJECT_STORE")]
    object_store: Option<ObjectStoreKind>,

    /// The directory for the type `file`.
    #[arg(long, env = "TAKTLOG_BUCKET_DIR")]
    bucket_dir: Option<PathBuf>,

    /// The bucket for the types `google` and `s3`.
    #[arg(long, env = "TAKTLOG_BUCKET")]
    bucket: Option<String>,

    /// The path of a service account key file for the type `google`. Without this flag,
    /// taktlog uses the default credentials of the environment.
    #[arg(long, env = "TAKTLOG_GOOGLE_SERVICE_ACCOUNT")]
    google_service_account: Option<PathBuf>,

    /// taktlog uses only the objects below this path in the bucket. Without it, the bucket belongs
    /// to one cluster.
    #[arg(long, env = "TAKTLOG_BUCKET_PREFIX")]
    bucket_prefix: Option<String>,
}

/// The bucket of a different system that a command reads. The credentials for `s3` come from the
/// same environment variables as the ones for the bucket of taktlog.
#[derive(Debug, clap::Args)]
pub struct FromArgs {
    /// The type of the object store that has the data.
    #[arg(long, value_enum)]
    from_object_store: ObjectStoreKind,

    /// Its directory for the type `file`.
    #[arg(long)]
    from_bucket_dir: Option<PathBuf>,

    /// Its bucket for the types `google` and `s3`.
    #[arg(long)]
    from_bucket: Option<String>,

    /// The path of a service account key file for the type `google`.
    #[arg(long)]
    from_google_service_account: Option<PathBuf>,
}

impl FromArgs {
    pub fn build(self) -> anyhow::Result<Arc<dyn ObjectStore>> {
        if let Some(dir) = &self.from_bucket_dir {
            anyhow::ensure!(dir.is_dir(), "{} is not a directory", dir.display());
        }
        let args = ObjectStoreArgs {
            object_store: Some(self.from_object_store),
            bucket_dir: self.from_bucket_dir,
            bucket: self.from_bucket,
            google_service_account: self.from_google_service_account,
            bucket_prefix: None,
        };
        args.build().context("the source")
    }
}

impl ObjectStoreArgs {
    /// Makes the object store. For `s3`, the region, the endpoint and the credentials come
    /// from the standard `AWS_*` environment variables.
    pub fn build(&self) -> anyhow::Result<Arc<dyn ObjectStore>> {
        let store = self.bucket()?;
        Ok(match self.bucket_prefix.as_deref() {
            None => store,
            Some(prefix) => {
                let prefix = Path::parse(prefix).context("--bucket-prefix")?;
                anyhow::ensure!(!prefix.as_ref().is_empty(), "--bucket-prefix is empty");
                Arc::new(PrefixStore::new(store, prefix))
            }
        })
    }

    fn bucket(&self) -> anyhow::Result<Arc<dyn ObjectStore>> {
        let Some(kind) = self.object_store else {
            bail!("--object-store is missing");
        };
        let bucket = || {
            self.bucket
                .as_deref()
                .context("this object store type needs --bucket")
        };
        Ok(match kind {
            ObjectStoreKind::Memory => Arc::new(InMemory::new()),
            ObjectStoreKind::File => {
                let dir = self
                    .bucket_dir
                    .as_deref()
                    .context("--object-store file needs --bucket-dir")?;
                std::fs::create_dir_all(dir)
                    .with_context(|| format!("cannot create {}", dir.display()))?;
                let store = LocalFileSystem::new_with_prefix(dir);
                Arc::new(store.with_context(|| format!("cannot use {}", dir.display()))?)
            }
            ObjectStoreKind::Google => {
                let mut builder = GoogleCloudStorageBuilder::from_env().with_bucket_name(bucket()?);
                if let Some(path) = &self.google_service_account {
                    builder = builder.with_service_account_path(path.to_string_lossy());
                }
                Arc::new(builder.build().context("cannot open the bucket")?)
            }
            ObjectStoreKind::S3 => Arc::new(
                AmazonS3Builder::from_env()
                    .with_bucket_name(bucket()?)
                    .build()
                    .context("cannot open the bucket")?,
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Debug, Parser)]
    struct Cli {
        #[command(flatten)]
        args: ObjectStoreArgs,
    }

    fn build(args: &[&str]) -> anyhow::Result<Arc<dyn ObjectStore>> {
        let mut argv = vec!["test"];
        argv.extend(args);
        Cli::try_parse_from(argv)?.args.build()
    }

    #[test]
    fn the_flags_select_the_store() {
        assert!(build(&["--object-store", "memory"]).is_ok());
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("a/b");
        assert!(
            build(&[
                "--object-store",
                "file",
                "--bucket-dir",
                nested.to_str().unwrap()
            ])
            .is_ok()
        );
        assert!(nested.is_dir());
        assert!(build(&["--object-store", "memory", "--bucket-prefix", "a/b"]).is_ok());
        assert!(build(&["--object-store", "memory", "--bucket-prefix", ""]).is_err());

        let error = build(&[]).unwrap_err().to_string();
        assert!(error.contains("--object-store"), "{error}");
        let error = build(&["--object-store", "file"]).unwrap_err().to_string();
        assert!(error.contains("--bucket-dir"), "{error}");
        let error = build(&["--object-store", "google"])
            .unwrap_err()
            .to_string();
        assert!(error.contains("--bucket"), "{error}");
    }
}
