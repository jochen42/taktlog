//! The object store of the catalog: a write goes through Raft, and a read uses the state of
//! this node.
//!
//! The catalog of upstream keeps its data as objects: a log with one object for each change,
//! and a snapshot. It makes each change on one node, with the clock and the new IDs of that
//! node, and writes the result with a create-only condition. taktlog replicates these bytes. The
//! other nodes load them, thus no node calculates a change again.
//!
//! **The function that applies the log must never call the catalog.** The catalog holds its
//! lock while it waits for a write, and the write waits for the function that applies the log.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::DateTime;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path;
use object_store::{
    Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

use crate::core::{self, Core};
use crate::entry::LogEntry;

pub struct CatalogStore(pub Arc<Core>);

impl fmt::Debug for CatalogStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for CatalogStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CatalogStore({})", self.0.id)
    }
}

fn meta(path: &Path, data: &Bytes, index: u64) -> ObjectMeta {
    ObjectMeta {
        location: path.clone(),
        last_modified: DateTime::UNIX_EPOCH,
        size: data.len() as u64,
        e_tag: Some(index.to_string()),
        version: None,
    }
}

fn unsupported(source: &str) -> Error {
    Error::NotSupported {
        source: source.into(),
    }
}

#[async_trait]
impl ObjectStore for CatalogStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let create = match opts.mode {
            PutMode::Create => true,
            PutMode::Overwrite => false,
            PutMode::Update(_) => return Err(unsupported("a conditional update")),
        };
        let entry = LogEntry::CatalogPut {
            path: location.to_string(),
            create,
            data: payload.into(),
        };
        match self.0.propose(entry).await {
            Ok(index) => Ok(PutResult {
                e_tag: Some(index.to_string()),
                version: None,
            }),
            Err(error @ core::Error::Refused(_)) => Err(Error::AlreadyExists {
                path: location.to_string(),
                source: Box::new(error),
            }),
            Err(error) => Err(Error::Generic {
                store: "raft",
                source: Box::new(error),
            }),
        }
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let state = self.0.shared.state.read();
        let Some((data, index)) = state.catalog.get(location.as_ref()) else {
            return Err(Error::NotFound {
                path: location.to_string(),
                source: "the catalog has no such object".into(),
            });
        };
        let meta = meta(location, data, *index);
        options.check_preconditions(&meta)?;
        let range = match &options.range {
            None => 0..meta.size,
            Some(_) => return Err(unsupported("a read of a range")),
        };
        let data = data.clone();
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::iter([Ok(data)]).boxed()),
            meta,
            range,
            attributes: Default::default(),
        })
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let state = self.0.shared.state.read();
        // The map has the order of the paths. The catalog needs that order.
        let found: Vec<_> = (state.catalog.iter())
            .map(|(path, (data, index))| meta(&Path::from(path.as_str()), data, *index))
            .filter(|meta| prefix.is_none_or(|prefix| meta.location.prefix_matches(prefix)))
            .map(Ok)
            .collect();
        stream::iter(found).boxed()
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(unsupported("an upload in parts"))
    }

    async fn delete(&self, _location: &Path) -> Result<()> {
        Err(unsupported("a deletion"))
    }

    async fn list_with_delimiter(&self, _prefix: Option<&Path>) -> Result<ListResult> {
        Err(unsupported("a list with a delimiter"))
    }

    async fn copy(&self, _from: &Path, _to: &Path) -> Result<()> {
        Err(unsupported("a copy"))
    }

    async fn copy_if_not_exists(&self, _from: &Path, _to: &Path) -> Result<()> {
        Err(unsupported("a copy"))
    }
}
