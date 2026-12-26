//! The index and the footer of a Parquet file: their check, and their cache.
//!
//! The format has a checksum for a page, and none for the parts after the pages. One changed bit
//! there can remove rows from a result without an error. Thus the name of a file has the position
//! of this tail and its hash: `…-<position>-<hash>.parquet`, both as hexadecimal numbers.
//!
//! The queries read the files through [`TailStore`]. It reads a tail in one request, compares its
//! hash, and keeps it. A file without a hash in its name stays readable, without this check.

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parking_lot::Mutex;
use parquet::file::metadata::ParquetMetaDataReader;
use sha2::{Digest, Sha256};

const STORE: &str = "TailStore";
const END: &str = ".parquet";

/// The position of the tail of a file, and its hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Tail {
    start: u64,
    hash: u64,
}

fn hash(bytes: &[u8]) -> u64 {
    let digest = Sha256::digest(bytes);
    u64::from_be_bytes(digest[..8].try_into().expect("8 bytes"))
}

/// The path of a file with the content `bytes`: `stem`, and the position and the hash of its tail.
pub fn path(stem: &str, bytes: &Bytes) -> anyhow::Result<String> {
    let metadata = ParquetMetaDataReader::new().parse_and_finish(bytes)?;
    let columns = (metadata.row_groups().iter()).flat_map(|group| group.columns());
    let ends = columns
        .map(|column| column.byte_range())
        .map(|(at, n)| at + n);
    let start = ends.max().unwrap_or(0);
    let hash = hash(&bytes[start as usize..]);
    Ok(format!("{stem}-{start:x}-{hash:016x}{END}"))
}

/// True if `path` is a path that [`path`] made from `stem`.
pub fn is_path_of(path: &str, stem: &str) -> bool {
    let rest = path.strip_prefix(stem);
    rest.is_some_and(|rest| rest.starts_with('-') && tail(&Path::from(path)).is_some())
}

fn tail(path: &Path) -> Option<Tail> {
    let mut parts = path.filename()?.strip_suffix(END)?.rsplit('-');
    let hash = parts.next().filter(|hash| hash.len() == 16)?;
    let hash = u64::from_str_radix(hash, 16).ok()?;
    let start = u64::from_str_radix(parts.next()?, 16).ok()?;
    // The names before this format had five parts: database, table, time, and a random number.
    // A time before 1970 starts with the sign `-`.
    (parts.count() >= 4).then_some(Tail { start, hash })
}

#[derive(Default)]
struct Cache {
    /// The tails, and the time of their last use.
    tails: HashMap<Path, (ObjectMeta, Bytes, u64)>,
    bytes: usize,
    clock: u64,
}

impl Cache {
    fn get(&mut self, path: &Path) -> Option<(ObjectMeta, Bytes)> {
        self.clock += 1;
        let (meta, bytes, used) = self.tails.get_mut(path)?;
        *used = self.clock;
        Some((meta.clone(), bytes.clone()))
    }

    fn put(&mut self, path: Path, meta: ObjectMeta, bytes: Bytes, limit: usize) {
        if bytes.len() > limit {
            return;
        }
        if self.bytes + bytes.len() > limit {
            // Half of them, thus the next calls do not need this work.
            let mut uses: Vec<_> = self.tails.values().map(|(_, _, used)| *used).collect();
            uses.sort_unstable();
            let keep = uses.get(uses.len() / 2).copied().unwrap_or(0);
            self.tails.retain(|_, (_, _, used)| *used > keep);
            self.bytes = self.tails.values().map(|(_, bytes, _)| bytes.len()).sum();
        }
        if self.bytes + bytes.len() <= limit {
            self.clock += 1;
            self.bytes += bytes.len();
            if let Some((_, old, _)) = self.tails.insert(path, (meta, bytes, self.clock)) {
                self.bytes -= old.len();
            }
        }
    }
}

/// The bucket, for the queries.
pub struct TailStore {
    inner: Arc<dyn ObjectStore>,
    limit: usize,
    cache: Mutex<Cache>,
}

impl TailStore {
    /// `limit`: the bytes of the cache.
    pub fn new(inner: Arc<dyn ObjectStore>, limit: usize) -> Self {
        Self {
            inner,
            limit,
            cache: Mutex::default(),
        }
    }

    /// Returns the tail of a file after the check of its hash.
    async fn tail(&self, path: &Path, tail: Tail) -> Result<(ObjectMeta, Bytes)> {
        if let Some(found) = self.cache.lock().get(path) {
            return Ok(found);
        }
        // The second attempt is for damage on the way.
        for _ in 0..2 {
            let options = GetOptions {
                range: Some(GetRange::Offset(tail.start)),
                ..Default::default()
            };
            let result = self.inner.get_opts(path, options).await?;
            let meta = result.meta.clone();
            let bytes = result.bytes().await?;
            if hash(&bytes) == tail.hash {
                // A slice of a larger buffer would keep all of it.
                let bytes = Bytes::copy_from_slice(&bytes);
                let mut cache = self.cache.lock();
                cache.put(path.clone(), meta.clone(), bytes.clone(), self.limit);
                return Ok((meta, bytes));
            }
        }
        tracing::error!(%path, "the index or the footer of a file is damaged");
        Err(object_store::Error::Generic {
            store: STORE,
            source: format!("the index or the footer of {path} is damaged").into(),
        })
    }
}

impl fmt::Debug for TailStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{STORE}({})", self.inner)
    }
}

impl fmt::Display for TailStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{STORE}({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for TailStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let conditions = options.if_match.is_some()
            || options.if_none_match.is_some()
            || options.if_modified_since.is_some()
            || options.if_unmodified_since.is_some()
            || options.version.is_some();
        let Some(tail) = tail(path).filter(|_| !options.head && !conditions) else {
            return self.inner.get_opts(path, options).await;
        };
        // The tail has its own request. Thus this one reads only pages.
        if let Some(GetRange::Bounded(range)) = &options.range
            && range.end <= tail.start
        {
            return self.inner.get_opts(path, options).await;
        }
        let (meta, bytes) = self.tail(path, tail).await?;
        let size = tail.start + bytes.len() as u64;
        let range = match &options.range {
            None => 0..size,
            Some(range) => {
                (range.as_range(size)).map_err(|error| object_store::Error::Generic {
                    store: STORE,
                    source: error.to_string().into(),
                })?
            }
        };
        let from = range.start.max(tail.start) - tail.start;
        let to = range.end.max(tail.start) - tail.start;
        let end = bytes.slice(from as usize..to as usize);
        let content = if range.start < tail.start {
            let pages: Range<u64> = range.start..range.end.min(tail.start);
            let pages = self.inner.get_range(path, pages).await?;
            let mut all = BytesMut::with_capacity(pages.len() + end.len());
            all.extend_from_slice(&pages);
            all.extend_from_slice(&end);
            all.freeze()
        } else {
            end
        };
        let content = futures::stream::once(async move { Ok(content) });
        Ok(GetResult {
            payload: GetResultPayload::Stream(content.boxed()),
            meta,
            range,
            attributes: Default::default(),
        })
    }

    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn delete(&self, path: &Path) -> Result<()> {
        self.inner.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    const PAGES: &[u8] = b"0123456789";
    const TAIL: &[u8] = b"index and footer";

    fn name(tail: &[u8]) -> Path {
        let (start, hash) = (PAGES.len(), hash(tail));
        format!("data/1/000000000001/1-2--600-00ff-{start:x}-{hash:016x}.parquet").into()
    }

    async fn store(path: &Path, limit: usize) -> (Arc<InMemory>, TailStore) {
        let inner = Arc::new(InMemory::new());
        let content = [PAGES, TAIL].concat();
        inner.put(path, content.into()).await.unwrap();
        (Arc::clone(&inner), TailStore::new(inner, limit))
    }

    #[tokio::test]
    async fn each_range_has_the_correct_bytes() {
        let path = name(TAIL);
        let all = [PAGES, TAIL].concat();
        for limit in [0, 1000] {
            let (_, store) = store(&path, limit).await;
            let whole = store.get(&path).await.unwrap();
            assert_eq!(whole.meta.size, all.len() as u64);
            assert_eq!(whole.bytes().await.unwrap(), all);
            for start in 0..all.len() {
                for end in start + 1..=all.len() {
                    let range = start as u64..end as u64;
                    let found = store.get_range(&path, range).await.unwrap();
                    assert_eq!(found, all[start..end]);
                }
                let range = Some(GetRange::Suffix((all.len() - start) as u64));
                let options = GetOptions {
                    range,
                    ..Default::default()
                };
                let found = store.get_opts(&path, options).await.unwrap();
                assert_eq!(found.bytes().await.unwrap(), all[start..]);
            }
        }
    }

    #[tokio::test]
    async fn a_damaged_tail_is_an_error_and_the_pages_stay_readable() {
        let path = name(b"index and Footer");
        let (_, store) = store(&path, 1000).await;
        let error = store.get(&path).await.unwrap_err().to_string();
        assert!(error.contains("is damaged"), "{error}");
        assert!(store.get_range(&path, 9..11).await.is_err());
        assert_eq!(store.get_range(&path, 0..10).await.unwrap(), PAGES);
    }

    #[tokio::test]
    async fn a_file_without_a_hash_stays_readable() {
        for path in [
            "data/1/000000000001/1-2-600-0123456789abcdef.parquet",
            "data/1/000000000001/1-2--600-0123456789abcdef.parquet",
            "data/1/000000000001/other.parquet",
        ] {
            let path = Path::from(path);
            assert_eq!(tail(&path), None, "{path}");
            let (_, store) = store(&path, 1000).await;
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(bytes, [PAGES, TAIL].concat());
        }
    }

    #[tokio::test]
    async fn the_cache_keeps_its_limit_and_the_tails_in_use() {
        let mut cache = Cache::default();
        let (inner, store) = store(&name(TAIL), 1000).await;
        store.get_range(&name(TAIL), 12..14).await.unwrap();
        let meta = inner.head(&name(TAIL)).await.unwrap();
        // The next read needs no request.
        inner.delete(&name(TAIL)).await.unwrap();
        assert!(store.get_range(&name(TAIL), 12..14).await.is_ok());

        let path = |i: usize| Path::from(format!("{i}"));
        for i in 0..100 {
            cache.put(path(i), meta.clone(), Bytes::from(vec![0; 10]), 100);
            assert!(cache.get(&path(0)).is_some(), "{i}");
            let bytes: usize = cache.tails.values().map(|(_, bytes, _)| bytes.len()).sum();
            assert!(bytes == cache.bytes && bytes <= 100);
        }
        cache.put(path(200), meta, Bytes::from(vec![0; 101]), 100);
        assert!(cache.get(&path(200)).is_none());
    }
}
