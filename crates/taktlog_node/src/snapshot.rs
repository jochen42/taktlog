//! The snapshot file.
//!
//! | Part | Content |
//! |---|---|
//! | Start | 8 bytes with the name and the version of the format |
//! | Image | Its length (u64), and the encoded [`Image`] |
//! | Write entries | For each one: its index (u64), its length (u32), and its bytes |
//! | End | `u64::MAX`, and a hash of all bytes before |
//!
//! The log and the snapshots can be on the same disk, and a write waits for the sync of the log.
//! Thus the node writes a snapshot in small steps, and the disk is free between them.
//!
//! A node never has the complete file in memory. It makes a snapshot from the entries in its
//! log and in its snapshot before, and it sends and receives the file as a stream.

use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use openraft::EntryPayload;
use openraft::entry::RaftEntry;
use openraft::storage::SnapshotMeta;
use openraft::type_config::alias::SnapshotMetaOf;
use xxhash_rust::xxh3::Xxh3Default;

use crate::entry::TypeConfig;
use crate::log_store::LogReader;
use crate::state::{Image, State};

const START: &[u8; 8] = b"tklgsn01";
const NAME: &str = "snapshot";
const TEMPORARY: &str = "snapshot-new-";
/// A snapshot has a sync after this number of bytes. With one sync at the end, the log waited for
/// gigabytes, and no write had a confirmation for 7 seconds.
const STEP: usize = 8 << 20;
/// The longest pause after a step.
const PAUSE: Duration = Duration::from_millis(500);

/// An open snapshot file. A new snapshot replaces the name, but not an open file.
pub struct SnapshotFile {
    pub file: File,
    /// The name of a file that is not yet the snapshot of this node.
    temporary: Option<PathBuf>,
}

impl Drop for SnapshotFile {
    fn drop(&mut self) {
        if let Some(path) = &self.temporary {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl SnapshotFile {
    /// Makes an empty file for a snapshot that this node builds or receives.
    pub fn create(dir: &Path) -> io::Result<Self> {
        static NUMBER: AtomicU64 = AtomicU64::new(0);
        let number = NUMBER.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("{TEMPORARY}{number}"));
        let mut options = File::options();
        let file = (options.read(true).write(true).create(true).truncate(true)).open(&path)?;
        Ok(Self {
            file,
            temporary: Some(path),
        })
    }

    /// The snapshot of this node.
    pub fn current(dir: &Path) -> io::Result<Option<Self>> {
        match File::open(dir.join(NAME)) {
            Ok(file) => Ok(Some(Self {
                file,
                temporary: None,
            })),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Makes this file the snapshot of the node.
    pub fn publish(&mut self, dir: &Path) -> io::Result<()> {
        if self.temporary.is_none() {
            // The published file of a different node. Only a test does this.
            let new = Self::create(dir)?;
            let mut from = &self.file;
            from.rewind()?;
            io::copy(&mut from, &mut &new.file)?;
            *self = new;
        }
        if let Some(path) = &self.temporary {
            self.file.sync_all()?;
            std::fs::rename(path, dir.join(NAME))?;
            self.temporary = None;
            File::open(dir)?.sync_all()?;
        }
        Ok(())
    }

    /// Removes the files that a crash left.
    pub fn clean(dir: &Path) -> io::Result<()> {
        for file in std::fs::read_dir(dir)? {
            let file = file?;
            if file.file_name().to_string_lossy().starts_with(TEMPORARY) {
                std::fs::remove_file(file.path())?;
            }
        }
        Ok(())
    }

    /// Reads from the start of the file.
    fn reader(&self) -> io::Result<Reader> {
        let mut file = self.file.try_clone()?;
        file.rewind()?;
        let mut reader = Reader {
            file: BufReader::with_capacity(1 << 20, file),
            hash: Xxh3Default::new(),
        };
        if reader.bytes(START.len())? != START[..] {
            return Err(invalid(
                "the file is not a snapshot, or it is from a newer build",
            ));
        }
        Ok(reader)
    }

    pub fn meta(&self) -> io::Result<SnapshotMetaOf<TypeConfig>> {
        Ok(meta(&self.reader()?.image()?))
    }

    /// Makes the state again. An error is a damaged file.
    pub fn restore(&self, empty: &State) -> io::Result<State> {
        let mut reader = self.reader()?;
        let image = reader.image()?;
        let state = empty.restore(image, |index| match reader.entry()? {
            Some((found, bytes)) if found == index => Ok(bytes),
            _ => anyhow::bail!("the snapshot does not have entry {index}"),
        });
        let state = state.map_err(invalid)?;
        // The hash is after the last entry.
        match reader.entry()? {
            None => Ok(state),
            Some(_) => Err(invalid("the snapshot has too many entries")),
        }
    }
}

fn meta(image: &Image) -> SnapshotMetaOf<TypeConfig> {
    SnapshotMeta {
        last_log_id: image.applied,
        last_membership: image.membership.clone(),
    }
}

fn invalid(error: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

struct Reader {
    file: BufReader<File>,
    hash: Xxh3Default,
}

impl Reader {
    fn bytes(&mut self, length: usize) -> io::Result<Vec<u8>> {
        // The length can be wrong in a damaged file. Thus the memory grows with the content.
        let mut bytes = Vec::new();
        (&mut self.file)
            .take(length as u64)
            .read_to_end(&mut bytes)?;
        if bytes.len() != length {
            return Err(invalid("the snapshot is too short"));
        }
        self.hash.update(&bytes);
        Ok(bytes)
    }

    fn number(&mut self) -> io::Result<u64> {
        let bytes = self.bytes(8)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("8 bytes")))
    }

    fn image(&mut self) -> io::Result<Image> {
        let length = self.number()?;
        let bytes = self.bytes(length as usize)?;
        bitcode::deserialize(&bytes).map_err(invalid)
    }

    /// `None`: the end, and the hash is correct.
    fn entry(&mut self) -> io::Result<Option<(u64, Bytes)>> {
        let index = self.number()?;
        if index == u64::MAX {
            let expected = self.hash.digest128();
            return match self.bytes(16)? == expected.to_le_bytes() {
                true => Ok(None),
                false => Err(invalid("the snapshot is damaged")),
            };
        }
        let length = self.bytes(4)?;
        let length = u32::from_le_bytes(length.try_into().expect("4 bytes"));
        Ok(Some((index, self.bytes(length as usize)?.into())))
    }
}

struct Writer<'a> {
    file: BufWriter<&'a File>,
    hash: Xxh3Default,
    /// The bytes after the last sync.
    unsynced: usize,
}

impl Writer<'_> {
    fn bytes(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.hash.update(bytes);
        self.file.write_all(bytes)?;
        self.unsynced += bytes.len();
        if self.unsynced >= STEP {
            self.unsynced = 0;
            self.file.flush()?;
            let start = Instant::now();
            self.file.get_ref().sync_data()?;
            // At least half of the time, the disk is free for the log.
            std::thread::sleep(start.elapsed().min(PAUSE));
        }
        Ok(())
    }

    fn entry(&mut self, index: u64, bytes: &[u8]) -> io::Result<()> {
        self.bytes(&index.to_le_bytes())?;
        let length = u32::try_from(bytes.len()).map_err(invalid)?;
        self.bytes(&length.to_le_bytes())?;
        self.bytes(bytes)
    }
}

/// Writes a snapshot. The entries come from the snapshot before, and from the log.
pub fn build(
    dir: &Path,
    image: &Image,
    before: Option<&SnapshotFile>,
    log: &LogReader,
) -> io::Result<(SnapshotMetaOf<TypeConfig>, SnapshotFile)> {
    let new = SnapshotFile::create(dir)?;
    let mut writer = Writer {
        file: BufWriter::with_capacity(1 << 20, &new.file),
        hash: Xxh3Default::new(),
        unsynced: 0,
    };
    writer.bytes(START)?;
    let bytes = bitcode::serialize(image).map_err(io::Error::other)?;
    writer.bytes(&(bytes.len() as u64).to_le_bytes())?;
    writer.bytes(&bytes)?;

    let mut wanted = image.entries().peekable();
    if let Some(before) = before {
        let mut reader = before.reader()?;
        reader.image()?;
        // Always to the end: the hash is there. Without it, the new snapshot could give a damaged
        // entry a correct hash.
        while let Some((index, bytes)) = reader.entry()? {
            if wanted.next_if_eq(&index).is_some() {
                writer.entry(index, &bytes)?;
            }
        }
    }
    let end = image.applied.map_or(0, |id| id.index + 1);
    while let Some(start) = wanted.peek().copied() {
        let entries = log.read_some(start, end)?;
        if entries.first().is_none_or(|entry| entry.index() != start) {
            return Err(invalid(format!("the log does not have entry {start}")));
        }
        for entry in entries {
            if wanted.next_if_eq(&entry.index()).is_some() {
                match &entry.payload {
                    EntryPayload::Normal(command) => writer.entry(entry.index(), &command.0)?,
                    _ => return Err(invalid("a write entry has no rows")),
                }
            }
        }
    }
    writer.bytes(&u64::MAX.to_le_bytes())?;
    let hash = writer.hash.digest128();
    writer.file.write_all(&hash.to_le_bytes())?;
    writer.file.flush()?;
    drop(writer);
    Ok((meta(image), new))
}
