//! The Raft log on disk: the test suite of `openraft`, a loss of power, and damaged files.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use influxdb3_catalog::catalog::Catalog;
use object_store::memory::InMemory;
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::{EntryOf, LogIdOf, OneshotReceiverOf, VoteOf};
use openraft::vote::RaftLeaderId;
use openraft::{EntryPayload, StorageError};
use parking_lot::Mutex;
use raft_engine::env::{DefaultFileSystem, FileSystem, Handle, Permission};
use taktlog_node::entry::{Command, TypeConfig};
use taktlog_node::log_store::{LogStore, Sizes};
use taktlog_node::machine::Machine;
use taktlog_node::state::State;
use tempfile::TempDir;

type Entry = EntryOf<TypeConfig>;
type LogId = LogIdOf<TypeConfig>;

const SMALL: Sizes = Sizes {
    file: 64 << 10,
    keep: 64 << 10,
};

struct Builder;

impl StoreBuilder<TypeConfig, LogStore, Machine, TempDir> for Builder {
    async fn build(&self) -> Result<(TempDir, LogStore, Machine), StorageError<TypeConfig>> {
        let dir = tempfile::tempdir().unwrap();
        let time = Arc::new(iox_time::SystemProvider::new());
        let store = Arc::new(InMemory::new());
        let catalog = Catalog::new("unused", store, time, Default::default());
        let log = LogStore::open(&dir.path().join("log"), Sizes::default()).unwrap();
        let state = State::new(catalog.await.unwrap(), 1);
        let machine = Machine::open(dir.path().into(), state, log.reader()).unwrap();
        Ok((dir, log, machine))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn passes_the_test_suite_of_openraft() {
    Suite::test_all(Builder).await.unwrap();
}

fn id(term: u64, index: u64) -> LogId {
    let vote = VoteOf::<TypeConfig>::new_committed(term, 1);
    LogId::new(vote.leader_id.to_committed(), index)
}

fn entry(term: u64, index: u64, size: usize) -> Entry {
    // Random bytes: the compression cannot make them small.
    let mut state = index.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let bytes: Vec<u8> = std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 56) as u8
    })
    .take(size)
    .collect();
    Entry::new(id(term, index), EntryPayload::Normal(Command(bytes.into())))
}

/// Appends, and returns the receiver of the confirmation.
async fn append<F: FileSystem + 'static>(
    store: &mut LogStore<F>,
    entries: Vec<Entry>,
) -> OneshotReceiverOf<TypeConfig, io::Result<()>> {
    let (sender, receiver) = TypeConfig::oneshot();
    let callback = IOFlushed::signal(sender);
    store.append(entries, callback).await.unwrap();
    receiver
}

async fn all<F: FileSystem + 'static>(store: &mut LogStore<F>) -> Vec<(u64, u64)> {
    let entries = store.get_log_reader().await.try_get_log_entries(..).await;
    let ids = entries.unwrap().into_iter().map(|entry| entry.log_id());
    ids.map(|id| (id.leader_id.term, id.index)).collect()
}

async fn reopen(store: LogStore, dir: &Path, sizes: Sizes) -> LogStore {
    let closed = store.closed();
    drop(store);
    closed.wait().await;
    LogStore::open(dir, sizes).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn removed_entries_do_not_return_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = LogStore::open(dir.path(), SMALL).unwrap();
    let entries = (1..=10).map(|i| entry(1, i, 10)).collect();
    append(&mut store, entries).await.await.unwrap().unwrap();
    store.truncate_after(Some(id(1, 4))).await.unwrap();

    let mut store = reopen(store, dir.path(), SMALL).await;
    let expected: Vec<_> = (1..=4).map(|i| (1, i)).collect();
    assert_eq!(all(&mut store).await, expected);
    assert_eq!(
        store.get_log_state().await.unwrap().last_log_id,
        Some(id(1, 4))
    );

    // A shorter log of a new leader. The old entries 6 to 10 must stay away.
    append(&mut store, vec![entry(2, 5, 10)])
        .await
        .await
        .unwrap()
        .unwrap();
    let mut store = reopen(store, dir.path(), SMALL).await;
    assert_eq!(all(&mut store).await, [&expected[..], &[(2, 5)]].concat());

    // A snapshot after the removal: the position goes over old entries.
    store.truncate_after(Some(id(1, 2))).await.unwrap();
    store.purge(id(3, 4)).await.unwrap();
    append(&mut store, vec![entry(3, 5, 10)])
        .await
        .await
        .unwrap()
        .unwrap();
    store.truncate_after(Some(id(3, 4))).await.unwrap();
    store.purge(id(3, 40)).await.unwrap();
    append(&mut store, vec![entry(3, 41, 10)])
        .await
        .await
        .unwrap()
        .unwrap();
    let mut store = reopen(store, dir.path(), SMALL).await;
    assert_eq!(all(&mut store).await, [(3, 41)]);
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(3, 40)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_entry_is_possible_and_a_purge_gives_the_space_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = LogStore::open(dir.path(), SMALL).unwrap();
    let vote = VoteOf::<TypeConfig>::new(7, 2);
    store.save_vote(&vote).await.unwrap();
    // One entry is 300 times larger than a file.
    append(&mut store, vec![entry(1, 1, 20 << 20)])
        .await
        .await
        .unwrap()
        .unwrap();
    for i in 2..=400 {
        drop(append(&mut store, vec![entry(1, i, 4 << 10)]).await);
    }
    let before = size(dir.path());
    store.purge(id(1, 395)).await.unwrap();
    append(&mut store, vec![entry(1, 401, 10)])
        .await
        .await
        .unwrap()
        .unwrap();
    // The thread for the syncs deletes the files after it confirmed the entry.
    let start = Instant::now();
    let mut after = size(dir.path());
    while after >= 256 << 10 && start.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(10)).await;
        after = size(dir.path());
    }
    println!("{before} bytes, and {after} bytes after the purge");
    assert!(before > 20 << 20 && after < 256 << 10, "{before} {after}");

    // The vote was in a file that is gone now.
    let mut store = reopen(store, dir.path(), SMALL).await;
    let read = store.get_log_reader().await.read_vote().await.unwrap();
    assert_eq!(read, Some(vote));
    let expected: Vec<_> = (396..=401).map(|i| (1, i)).collect();
    assert_eq!(all(&mut store).await, expected);
}

fn size(dir: &Path) -> u64 {
    let size = |file: io::Result<std::fs::DirEntry>| match file.unwrap().metadata() {
        Ok(metadata) => metadata.len(),
        // The store deleted it after the directory was read.
        Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
        Err(error) => panic!("{error}"),
    };
    std::fs::read_dir(dir).unwrap().map(size).sum()
}

/// A disk that forgets each write without a completed sync, and that can refuse a sync.
#[derive(Clone, Default)]
struct Disk(Arc<DiskState>);

#[derive(Default)]
struct DiskState {
    /// The content of each file at its last sync.
    durable: Mutex<HashMap<PathBuf, Vec<u8>>>,
    syncs: AtomicU64,
    broken: AtomicBool,
    /// A sync waits while this is set, for at most 2 seconds: the engine also syncs a full file
    /// during a write.
    hold: AtomicBool,
}

struct DiskFile {
    file: Arc<<DefaultFileSystem as FileSystem>::Handle>,
    path: PathBuf,
    disk: Disk,
}

impl Handle for DiskFile {
    fn truncate(&self, offset: usize) -> io::Result<()> {
        self.file.truncate(offset)
    }

    fn file_size(&self) -> io::Result<usize> {
        self.file.file_size()
    }

    fn sync(&self) -> io::Result<()> {
        if self.disk.0.broken.load(Ordering::SeqCst) {
            return Err(io::Error::other("the disk is broken"));
        }
        // A real disk needs time. Thus some writes have no sync when the power cut comes.
        std::thread::sleep(Duration::from_millis(2));
        let start = std::time::Instant::now();
        while self.disk.0.hold.load(Ordering::SeqCst) && start.elapsed().as_secs() < 2 {
            std::thread::sleep(Duration::from_millis(1));
        }
        // The lock comes first: a power cut is before the sync or after it.
        let mut durable = self.disk.0.durable.lock();
        durable.insert(self.path.clone(), std::fs::read(&self.path)?);
        self.disk.0.syncs.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

impl Disk {
    fn file(&self, path: &Path, file: <DefaultFileSystem as FileSystem>::Handle) -> DiskFile {
        DiskFile {
            file: Arc::new(file),
            path: path.to_path_buf(),
            disk: self.clone(),
        }
    }

    /// Writes what is on the disk after a power cut into `to`. `torn` more bytes of the write
    /// that was not complete are there too.
    fn cut_power(&self, to: &Path, torn: usize) {
        for (path, bytes) in self.0.durable.lock().iter() {
            let mut bytes = bytes.clone();
            if let Ok(now) = std::fs::read(path) {
                let end = now.len().min(bytes.len() + torn);
                bytes.extend_from_slice(now.get(bytes.len()..end).unwrap_or_default());
            }
            std::fs::write(to.join(path.file_name().unwrap()), bytes).unwrap();
        }
    }
}

impl FileSystem for Disk {
    type Handle = DiskFile;
    type Reader = <DefaultFileSystem as FileSystem>::Reader;
    type Writer = <DefaultFileSystem as FileSystem>::Writer;

    fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<DiskFile> {
        let file = DefaultFileSystem.create(&path)?;
        Ok(self.file(path.as_ref(), file))
    }

    fn open<P: AsRef<Path>>(&self, path: P, permission: Permission) -> io::Result<DiskFile> {
        let file = DefaultFileSystem.open(&path, permission)?;
        Ok(self.file(path.as_ref(), file))
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        let mut durable = self.0.durable.lock();
        DefaultFileSystem.delete(&path)?;
        durable.remove(path.as_ref());
        Ok(())
    }

    fn rename<P: AsRef<Path>>(&self, from: P, to: P) -> io::Result<()> {
        DefaultFileSystem.rename(from, to)
    }

    fn new_reader(&self, handle: Arc<DiskFile>) -> io::Result<Self::Reader> {
        DefaultFileSystem.new_reader(Arc::clone(&handle.file))
    }

    fn new_writer(&self, handle: Arc<DiskFile>) -> io::Result<Self::Writer> {
        DefaultFileSystem.new_writer(Arc::clone(&handle.file))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_power_cut_removes_no_confirmed_entry() {
    let (disk, dir) = (Disk::default(), tempfile::tempdir().unwrap());
    let mut store = LogStore::open_with(dir.path(), SMALL, disk.clone()).unwrap();
    let confirmed = Arc::new(AtomicU64::new(0));
    let mut cuts = 0;
    let mut lost = 0;
    for i in 1..=600_u64 {
        // Each second cut comes before the sync of the newest entry, also on a slow machine.
        disk.0.hold.store(i % 18 == 0, Ordering::SeqCst);
        let receiver = append(&mut store, vec![entry(1, i, 700)]).await;
        let newest = Arc::clone(&confirmed);
        tokio::spawn(async move {
            receiver.await.unwrap().unwrap();
            newest.fetch_max(i, Ordering::SeqCst);
        });
        if i % 100 == 0 {
            store.purge(id(1, i - 50)).await.unwrap();
        }
        if i % 9 == 0 {
            // The confirmed position first, the content of the disk second.
            let least = confirmed.load(Ordering::SeqCst);
            let after = tempfile::tempdir().unwrap();
            // First this file: it can be older than the disk, but never newer.
            std::fs::copy(dir.path().join("synced"), after.path().join("synced")).unwrap();
            disk.cut_power(after.path(), (i * 37 % 900) as usize);
            let mut store = LogStore::open(after.path(), SMALL).unwrap();
            let last = store.get_log_state().await.unwrap().last_log_id;
            let last = last.map_or(0, |id| id.index);
            assert!((least..=i).contains(&last), "{least} <= {last} <= {i}");
            let entries = all(&mut store).await;
            assert_eq!(entries.last().map_or(0, |e| e.1), last);
            assert!(entries.windows(2).all(|e| e[0].1 + 1 == e[1].1));
            cuts += 1;
            lost += u64::from(last < i);
        }
    }
    // Each entry gets its confirmation at the end.
    while confirmed.load(Ordering::SeqCst) < 600 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    println!("{cuts} power cuts, {lost} removed an entry without confirmation");
    // The test is useful only if a cut can remove something.
    assert!(lost > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn entries_that_wait_share_a_sync() {
    let (disk, dir) = (Disk::default(), tempfile::tempdir().unwrap());
    let mut store = LogStore::open_with(dir.path(), SMALL, disk.clone()).unwrap();
    let before = disk.0.syncs.load(Ordering::SeqCst);
    for round in 0..10_u64 {
        // The entries of a round wait for the same sync.
        disk.0.hold.store(true, Ordering::SeqCst);
        let mut receivers = Vec::new();
        for i in 1..=20 {
            let entry = entry(1, round * 20 + i, 700);
            receivers.push(append(&mut store, vec![entry]).await);
        }
        disk.0.hold.store(false, Ordering::SeqCst);
        for receiver in receivers {
            receiver.await.unwrap().unwrap();
        }
    }
    let syncs = disk.0.syncs.load(Ordering::SeqCst) - before;
    println!("{syncs} syncs for 200 entries");
    assert!(syncs < 100, "{syncs}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_vote_and_a_removal_are_on_disk_before_the_answer() {
    let (disk, dir) = (Disk::default(), tempfile::tempdir().unwrap());
    let mut store = LogStore::open_with(dir.path(), SMALL, disk.clone()).unwrap();
    let entries = (1..=10).map(|i| entry(1, i, 10)).collect();
    append(&mut store, entries).await.await.unwrap().unwrap();
    for term in 2..20 {
        let vote = VoteOf::<TypeConfig>::new(term, 3);
        store.save_vote(&vote).await.unwrap();
        let last = Some(id(1, 10 - term / 3));
        store.truncate_after(last).await.unwrap();
        let after = tempfile::tempdir().unwrap();
        std::fs::copy(dir.path().join("synced"), after.path().join("synced")).unwrap();
        disk.cut_power(after.path(), 0);
        let mut store = LogStore::open(after.path(), SMALL).unwrap();
        assert_eq!(store.get_log_state().await.unwrap().last_log_id, last);
        let read = store.get_log_reader().await.read_vote().await.unwrap();
        assert_eq!(read, Some(vote));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_sync_confirms_nothing_and_stops_the_log() {
    let (disk, dir) = (Disk::default(), tempfile::tempdir().unwrap());
    let mut store = LogStore::open_with(dir.path(), SMALL, disk.clone()).unwrap();
    append(&mut store, vec![entry(1, 1, 10)])
        .await
        .await
        .unwrap()
        .unwrap();
    disk.0.broken.store(true, Ordering::SeqCst);
    let result = append(&mut store, vec![entry(1, 2, 10)])
        .await
        .await
        .unwrap();
    assert!(result.is_err());
    // The disk operates again. The log must not continue.
    disk.0.broken.store(false, Ordering::SeqCst);
    assert!(
        store
            .save_vote(&VoteOf::<TypeConfig>::new(9, 1))
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_confirmed_entry_is_an_error_and_a_torn_end_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = LogStore::open(dir.path(), Sizes::default()).unwrap();
    for i in 1..=50 {
        append(&mut store, vec![entry(1, i, 1000)])
            .await
            .await
            .unwrap()
            .unwrap();
    }
    let mut store = reopen(store, dir.path(), Sizes::default()).await;
    assert_eq!(all(&mut store).await.len(), 50);
    let closed = store.closed();
    drop(store);
    closed.wait().await;
    let newest = (std::fs::read_dir(dir.path()).unwrap())
        .map(|file| file.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "raftlog"))
        .max()
        .unwrap();
    let good = std::fs::read(&newest).unwrap();

    // Bytes after the last sync.
    std::fs::write(&newest, [&good[..], &good[60..400]].concat()).unwrap();
    let mut store = LogStore::open(dir.path(), Sizes::default()).unwrap();
    assert_eq!(all(&mut store).await.len(), 50);
    let closed = store.closed();
    drop(store);
    closed.wait().await;

    // One bit in each part of the file: an error at the start, or at the read. Never a short log.
    let (mut at_start, mut at_read, mut silent) = (0, 0, 0);
    let synced = std::fs::read(dir.path().join("synced")).unwrap();
    for position in (100..good.len()).step_by(397) {
        let mut bad = good.clone();
        bad[position] ^= 1;
        std::fs::write(&newest, bad).unwrap();
        match LogStore::open(dir.path(), Sizes::default()) {
            Err(_) => {
                at_start += 1;
                // The engine alone does not see this damage.
                std::fs::write(dir.path().join("synced"), []).unwrap();
                let mut store = LogStore::open(dir.path(), Sizes::default()).unwrap();
                silent += u64::from(all(&mut store).await.len() < 50);
                let closed = store.closed();
                drop(store);
                closed.wait().await;
                std::fs::write(dir.path().join("synced"), &synced).unwrap();
            }
            Ok(mut store) => {
                let mut reader = store.get_log_reader().await;
                let read = reader.try_get_log_entries(..).await;
                assert!(read.is_err(), "position {position}");
                at_read += 1;
                let closed = store.closed();
                drop((store, reader));
                closed.wait().await;
            }
        }
    }
    println!("{at_start} errors at the start, {at_read} at the read");
    println!("{silent} times the engine alone gives a short log without an error");
    assert!(at_start > 0 && silent > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn entries_that_a_start_reads_are_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = LogStore::open(dir.path(), SMALL).unwrap();
    append(&mut store, vec![entry(1, 1, 10), entry(1, 2, 10)])
        .await
        .await
        .unwrap()
        .unwrap();
    let closed = store.closed();
    drop(store);
    closed.wait().await;
    // For this disk, no file has a sync. The state is the same as after a crash of the process.
    let disk = Disk::default();
    let mut store = LogStore::open_with(dir.path(), SMALL, disk.clone()).unwrap();
    assert_eq!(all(&mut store).await.len(), 2);
    let after = tempfile::tempdir().unwrap();
    disk.cut_power(after.path(), 0);
    let mut store = LogStore::open(after.path(), SMALL).unwrap();
    assert_eq!(all(&mut store).await.len(), 2);
}

/// `cargo test -p taktlog_node --test log_store -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn the_start_time_with_a_large_log() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = LogStore::open(dir.path(), Sizes::default()).unwrap();
    let EntryPayload::Normal(rows) = entry(1, 0, 64 << 10).payload else {
        unreachable!()
    };
    let start = std::time::Instant::now();
    for first in (1..=4096).step_by(16) {
        let entries = (first..first + 16)
            .map(|i| Entry::new(id(1, i), EntryPayload::Normal(rows.clone())))
            .collect();
        append(&mut store, entries).await.await.unwrap().unwrap();
    }
    let bytes = size(dir.path()) >> 20;
    println!("{bytes} MiB written in {:?}, 256 syncs", start.elapsed());
    let closed = store.closed();
    drop(store);
    closed.wait().await;
    let start = std::time::Instant::now();
    let mut store = LogStore::open(dir.path(), Sizes::default()).unwrap();
    println!("open: {:?}", start.elapsed());
    let start = std::time::Instant::now();
    assert_eq!(all(&mut store).await.len(), 4096);
    println!("read all entries: {:?}", start.elapsed());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_purge_and_commit_positions_are_on_disk_without_a_later_entry() {
    let (disk, dir) = (Disk::default(), tempfile::tempdir().unwrap());
    let mut store = LogStore::open_with(dir.path(), SMALL, disk.clone()).unwrap();
    let vote = VoteOf::<TypeConfig>::new(7, 2);
    store.save_vote(&vote).await.unwrap();
    let entries = (1..=200).map(|i| entry(1, i, 4 << 10)).collect();
    append(&mut store, entries).await.await.unwrap().unwrap();
    let before = size(dir.path());
    store.save_committed(Some(id(1, 200))).await.unwrap();
    store.purge(id(1, 200)).await.unwrap();
    // The old files go away, and no entry follows.
    let start = std::time::Instant::now();
    while size(dir.path()) > before / 4 {
        assert!(start.elapsed().as_secs() < 10, "the files stay");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    let after = tempfile::tempdir().unwrap();
    std::fs::copy(dir.path().join("synced"), after.path().join("synced")).unwrap();
    disk.cut_power(after.path(), 0);
    let mut store = LogStore::open(after.path(), SMALL).unwrap();
    let state = store.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(id(1, 200)));
    assert_eq!(state.last_log_id, Some(id(1, 200)));
    assert_eq!(store.read_committed().await.unwrap(), Some(id(1, 200)));
    let read = store.get_log_reader().await.read_vote().await.unwrap();
    assert_eq!(read, Some(vote));
}
