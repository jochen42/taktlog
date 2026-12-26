//! The caches for the last values and the distinct values.
//!
//! Upstream has the caches. This module gives them their rows, in the sequence of the log and
//! after the catalog change that the rows need. The state machine only puts the bytes of an
//! entry into a queue. It never waits for the caches.
//!
//! A cache is complete, or a query on it fails. At the start of a node, after a snapshot from
//! the leader, after a queue that was full, and for a new cache, a query reads the rows from the
//! buffer and the files.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use anyhow::Context;
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{
    DataType, Float64Type, Int64Type, TimeUnit, TimestampNanosecondType, UInt64Type,
};
use bytes::Bytes;
use influxdb3_cache::distinct_cache::DistinctCacheProvider;
use influxdb3_cache::last_cache::LastCacheProvider;
use influxdb3_catalog::catalog::{Catalog, DatabaseSchema, TableDefinition, legacy};
use influxdb3_id::{DistinctCacheId, LastCacheId};
use influxdb3_wal::{
    Field, FieldData, Row, TableChunk, TableChunks, WalContents, WalFileSequenceNumber, WalOp,
    WriteBatch,
};
use iox_time::TimeProvider;
use parking_lot::Mutex;
use tokio::sync::{OwnedRwLockReadGuard, RwLock, mpsc, oneshot};
use tokio::task::{block_in_place, spawn_blocking};

use crate::core::Core;
use crate::entry::{LogEntry, Proposal};
use crate::node::{fresh, load_changes};
use crate::queries::{Queries, Query, QueryError};
use crate::state::TableKey;

/// The bytes of the entries that wait for the caches. Above it, the node reads the rows again.
const QUEUE_BYTES: u64 = 64 << 20;
/// The entries that the caches get in one step.
const STEP: usize = 256;
/// The interval for the removal of old rows, and for a new attempt after an error.
const INTERVAL: Duration = Duration::from_secs(10);
/// The shortest range of time of one query, if a longer one needs too much memory.
const SHORTEST_RANGE: i64 = 60_000_000_000;

enum Message {
    Entry(Bytes),
    /// The caches have all entries before this message.
    Sync(oneshot::Sender<Broken>),
}

/// The tables whose caches are not complete, and the reason.
type Broken = Arc<BTreeMap<TableKey, (String, String)>>;

/// The queue between the state machine and the caches.
pub struct Feed {
    /// The caches do not have all rows, or there is no cache. The queue then gets no entries.
    lost: AtomicBool,
    bytes: AtomicU64,
    queue: mpsc::UnboundedSender<Message>,
    messages: Mutex<Option<mpsc::UnboundedReceiver<Message>>>,
}

impl Default for Feed {
    fn default() -> Self {
        let (queue, messages) = mpsc::unbounded_channel();
        Self {
            lost: AtomicBool::new(true),
            bytes: AtomicU64::new(0),
            queue,
            messages: Mutex::new(Some(messages)),
        }
    }
}

impl Feed {
    /// The state machine calls this after the entry is in the state, and before a reader sees the
    /// new position.
    pub fn applied(&self, entry: &Bytes) {
        if self.lost.load(Ordering::SeqCst) {
            return;
        }
        let bytes = entry.len() as u64;
        if self.bytes.fetch_add(bytes, Ordering::SeqCst) + bytes > QUEUE_BYTES {
            self.lose();
        }
        let _ = self.queue.send(Message::Entry(entry.clone()));
    }

    /// The state changed without the entries.
    pub fn lose(&self) {
        self.lost.store(true, Ordering::SeqCst);
    }
}

/// The caches of one table.
type Ids = (BTreeSet<LastCacheId>, BTreeSet<DistinctCacheId>);

pub struct Caches {
    core: Arc<Core>,
    catalog: Arc<Catalog>,
    clock: Arc<dyn TimeProvider>,
    pub last: Arc<LastCacheProvider>,
    pub distinct: Arc<DistinctCacheProvider>,
    /// The planner of a query reads the cache. A new content must not come during this time.
    planning: Arc<RwLock<()>>,
    broken: Mutex<Broken>,
}

impl Caches {
    pub async fn new(
        core: Arc<Core>,
        catalog: Arc<Catalog>,
        clock: Arc<dyn TimeProvider>,
    ) -> anyhow::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            last: LastCacheProvider::new_from_catalog(Arc::clone(&catalog)).await?,
            distinct: DistinctCacheProvider::new_from_catalog(
                Arc::clone(&clock),
                Arc::clone(&catalog),
            )
            .await?,
            core,
            catalog,
            clock,
            planning: Arc::default(),
            broken: Mutex::default(),
        }))
    }

    /// True if a query with this text can read a cache. A wrong `true` costs only a short wait.
    pub fn reads(text: &[u8]) -> bool {
        [&b"last_cache"[..], b"distinct_cache"].iter().any(|name| {
            text.windows(name.len())
                .any(|part| part.eq_ignore_ascii_case(name))
        })
    }

    /// Waits until the caches have each row that was confirmed before the call. The caller keeps
    /// the result until the plan of the query is complete.
    pub async fn ready(&self, text: &[u8]) -> Result<OwnedRwLockReadGuard<()>, QueryError> {
        let unavailable = |error: String| QueryError::Unavailable(error);
        // Each entry up to this position is in the queue before the message.
        let fresh = fresh(&self.core, &self.catalog).await;
        fresh.map_err(|error| unavailable(error.to_string()))?;
        let (done, wait) = oneshot::channel();
        let _ = self.core.shared.feed.queue.send(Message::Sync(done));
        let broken = wait.await;
        let broken = broken.map_err(|_| unavailable("the node stops".into()))?;
        let text = String::from_utf8_lossy(text);
        for (table, error) in broken.values() {
            if text.contains(table.as_str()) {
                let error = format!("the cache of the table {table} is not complete: {error}");
                return Err(unavailable(error));
            }
        }
        Ok(Arc::clone(&self.planning).read_owned().await)
    }

    /// The number of the tables whose caches are not complete.
    pub fn broken(&self) -> usize {
        self.broken.lock().len()
    }
}

/// Gives the rows to the caches until the node stops.
pub async fn feed(caches: Weak<Caches>, queries: Weak<Queries>) {
    let Some((mut messages, mut applied)) = caches.upgrade().and_then(|caches| {
        let shared = &caches.core.shared;
        let messages = shared.feed.messages.lock().take()?;
        Some((messages, shared.watch_applied()))
    }) else {
        return;
    };
    let mut interval = tokio::time::interval(INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut built = Built::default();
    loop {
        let mut next = Vec::new();
        let mut tick = false;
        tokio::select! {
            count = messages.recv_many(&mut next, STEP) => if count == 0 { return },
            changed = applied.changed() => if changed.is_err() { return },
            _ = interval.tick() => tick = true,
        }
        let (Some(caches), Some(queries)) = (caches.upgrade(), queries.upgrade()) else {
            return;
        };
        let mut feeder = Feeder {
            caches: &caches,
            queries: &queries,
            built: &mut built,
        };
        if tick {
            let caches = Arc::clone(&caches);
            let evict = spawn_blocking(move || {
                caches.last.evict_expired_cache_entries();
                caches.distinct.evict_cache_entries();
            });
            let _ = evict.await;
        }
        feeder.step(next, &mut messages, tick).await;
    }
}

/// The content of the caches.
#[derive(Default)]
struct Built {
    /// The sequence of the catalog at the last look.
    sequence: Option<u64>,
    tables: HashMap<TableKey, Ids>,
    broken: BTreeMap<TableKey, (String, String)>,
    attempt: Option<Instant>,
}

struct Feeder<'a> {
    caches: &'a Arc<Caches>,
    queries: &'a Arc<Queries>,
    built: &'a mut Built,
}

impl Feeder<'_> {
    async fn step(
        &mut self,
        mut next: Vec<Message>,
        messages: &mut mpsc::UnboundedReceiver<Message>,
        tick: bool,
    ) {
        let feed = &self.caches.core.shared.feed;
        if feed.lost.load(Ordering::SeqCst) && self.has_caches() {
            // The rows of these entries are in the state. The query below reads them.
            while let Ok(message) = messages.try_recv() {
                next.push(message);
            }
            next.retain(|message| match message {
                Message::Entry(entry) => {
                    feed.bytes.fetch_sub(entry.len() as u64, Ordering::SeqCst);
                    false
                }
                Message::Sync(_) => true,
            });
            *self.built = Built::default();
            feed.lost.store(false, Ordering::SeqCst);
        }
        let mut entries = Vec::new();
        for message in next {
            match message {
                Message::Entry(entry) => entries.push(entry),
                Message::Sync(done) => {
                    self.write(std::mem::take(&mut entries)).await;
                    self.update(true).await;
                    let _ = done.send(self.caches.broken.lock().clone());
                }
            }
        }
        self.write(entries).await;
        self.update(tick).await;
    }

    fn has_caches(&self) -> bool {
        let databases = self.caches.catalog.list_db_schema();
        databases.iter().any(|db| !tables(db).is_empty())
    }

    async fn write(&mut self, entries: Vec<Bytes>) {
        if entries.is_empty() {
            return;
        }
        let core = &self.caches.core;
        let bytes = entries.iter().map(|entry| entry.len() as u64).sum();
        core.shared.feed.bytes.fetch_sub(bytes, Ordering::SeqCst);
        let newest = core.settings.newest_format;
        let decode = move || {
            let entries = entries.iter().filter_map(|entry| {
                // The state machine read the same bytes.
                match Proposal::decode(entry, newest).ok()?.entry {
                    LogEntry::Write(rows) => Some(rows),
                    _ => None,
                }
            });
            entries.collect::<Vec<_>>()
        };
        let Ok(batches) = spawn_blocking(decode).await else {
            return;
        };
        let needed = batches.iter().map(|batch| batch.catalog_sequence).max();
        if needed > Some(self.caches.catalog.sequence_number().get())
            && let Err(error) = load_changes(core, &self.caches.catalog).await
        {
            tracing::warn!(%error, "the caches do not have the catalog of their rows");
            core.shared.feed.lose();
            return;
        }
        let caches = Arc::clone(self.caches);
        let push = move || {
            let contents = contents(batches);
            caches.last.write_wal_contents_to_cache(&contents);
            caches.distinct.write_wal_contents_to_cache(&contents);
        };
        if spawn_blocking(push).await.is_err() {
            self.caches.core.shared.feed.lose();
        }
    }

    /// Fills the caches that are new, and the ones that had an error.
    async fn update(&mut self, again: bool) {
        let catalog = &self.caches.catalog;
        if self.caches.core.shared.feed.lost.load(Ordering::SeqCst) && !self.has_caches() {
            return;
        }
        let sequence = catalog.sequence_number();
        let wait = (self.built.attempt).is_some_and(|attempt| attempt.elapsed() < INTERVAL);
        let retry = again && !self.built.broken.is_empty() && !wait;
        if self.built.sequence == Some(sequence.get()) && !retry {
            return;
        }
        // The providers of upstream make a new, empty cache in their own task. This call returns
        // after that.
        if let Err(error) = catalog.update_to_sequence_number(sequence, None).await {
            tracing::warn!(%error, "cannot read the catalog for the caches");
            return;
        }
        let mut known = BTreeSet::new();
        for db in catalog.list_db_schema() {
            for (table, ids) in tables(&db) {
                let key = (db.id.get(), table.table_id.get());
                known.insert(key);
                if self.built.tables.get(&key) == Some(&ids) {
                    continue;
                }
                self.built.attempt = Some(Instant::now());
                match self.fill(&db, &table, &ids).await {
                    Ok(rows) => {
                        tracing::info!(db = %db.name, table = %table.table_name, rows, "caches filled");
                        self.built.tables.insert(key, ids);
                        self.built.broken.remove(&key);
                    }
                    Err(error) => {
                        let table = table.table_name.to_string();
                        tracing::warn!(db = %db.name, table, "cannot fill the caches: {error:#}");
                        let broken = (table, format!("{error:#}"));
                        self.built.broken.insert(key, broken);
                    }
                }
            }
        }
        self.built.tables.retain(|key, _| known.contains(key));
        self.built.broken.retain(|key, _| known.contains(key));
        self.built.sequence = Some(sequence.get());
        *self.caches.broken.lock() = Arc::new(self.built.broken.clone());
    }

    /// Replaces the caches of a table by complete ones. All caches of the table are new: a cache
    /// ignores a row that is older than its newest one, thus each of them needs its rows in the
    /// sequence of their time.
    async fn fill(
        &self,
        db: &DatabaseSchema,
        table: &Arc<TableDefinition>,
        ids: &Ids,
    ) -> anyhow::Result<usize> {
        let now = self.caches.clock.now().timestamp_nanos();
        let ranks = ranks(table)?;
        let oldest = ranks.iter().map(|rank| rank.since(now)).min();
        let mut rows = Vec::new();
        // The last range has no end: a row can have a time in the future.
        let mut ranges = vec![(oldest.unwrap_or(now), None)];
        while let Some((start, end)) = ranges.pop() {
            let text = select(table, &ranks, now, start, end);
            let query = Query::sql(db.name.as_ref(), text);
            let result = match self.queries.for_caches(query).await {
                Ok(result) => result.collect().await,
                Err(error) => Err(error),
            };
            match result {
                Ok(batches) => {
                    for batch in batches {
                        add_rows(table, &batch, &mut rows)?;
                    }
                }
                Err(QueryError::Limit(_)) if end.unwrap_or(now) - start > SHORTEST_RANGE => {
                    let middle = start + (end.unwrap_or(now) - start) / 2;
                    // The older range is the next one.
                    ranges.push((middle, end));
                    ranges.push((start, Some(middle)));
                }
                Err(error) => return Err(error.into()),
            }
        }
        let count = rows.len();
        let _alone = self.caches.planning.write().await;
        block_in_place(|| {
            for id in &ids.0 {
                (self.caches.last).create_cache_from_definition(db.id, table.table_id, *id);
            }
            for id in &ids.1 {
                (self.caches.distinct).create_from_catalog(db.id, table.table_id, *id);
            }
            let chunks = TableChunks {
                min_time: rows.first().map_or(i64::MAX, |row| row.time),
                max_time: rows.last().map_or(i64::MIN, |row| row.time),
                chunk_time_to_chunk: [(0, TableChunk { rows })].into(),
            };
            let batch = WriteBatch::new(
                0,
                db.id,
                Arc::clone(&db.name),
                [(table.table_id, chunks)].into_iter().collect(),
            );
            let contents = contents(vec![batch]);
            self.caches.last.write_wal_contents_to_cache(&contents);
            self.caches.distinct.write_wal_contents_to_cache(&contents);
        });
        Ok(count)
    }
}

/// The tables with caches.
fn tables(db: &DatabaseSchema) -> Vec<(Arc<TableDefinition>, Ids)> {
    if db.deleted {
        return Vec::new();
    }
    let tables = db.tables().filter(|table| !table.deleted);
    tables
        .map(|table| {
            let last = table.last_caches.iter().map(|(id, _)| *id).collect();
            let distinct = table.distinct_caches.iter().map(|(id, _)| *id).collect();
            (table, (last, distinct))
        })
        .filter(|(_, ids)| *ids != Ids::default())
        .collect()
}

fn contents(batches: Vec<WriteBatch>) -> WalContents {
    WalContents {
        persist_timestamp_ms: 0,
        min_timestamp_ns: 0,
        max_timestamp_ns: 0,
        wal_file_number: WalFileSequenceNumber::new(0),
        ops: batches.into_iter().map(WalOp::Write).collect(),
        snapshot: None,
    }
}

/// The rows that one cache needs: the newest ones for each value of its key.
struct Rank {
    keys: Vec<Arc<str>>,
    count: usize,
    age: Duration,
}

impl Rank {
    fn since(&self, now: i64) -> i64 {
        now.saturating_sub(i64::try_from(self.age.as_nanos()).unwrap_or(i64::MAX))
    }
}

fn ranks(table: &TableDefinition) -> anyhow::Result<Vec<Rank>> {
    let names = |ids: &[_]| {
        let names = ids.iter().map(|id| table.column_id_to_name(id));
        names
            .collect::<Option<Vec<_>>>()
            .context("a cache has a column that does not exist")
    };
    let mut ranks = Vec::new();
    for (_, cache) in table.last_caches.iter() {
        ranks.push(Rank {
            keys: names(&cache.key_columns)?,
            count: cache.count.into(),
            age: cache.ttl.into(),
        });
    }
    for (_, cache) in table.distinct_caches.iter() {
        ranks.push(Rank {
            keys: names(&cache.column_ids)?,
            count: 1,
            age: cache.max_age_seconds.into(),
        });
    }
    Ok(ranks)
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The query for the rows of all caches of a table.
fn select(
    table: &TableDefinition,
    ranks: &[Rank],
    now: i64,
    start: i64,
    end: Option<i64>,
) -> String {
    let time = |time: i64| format!("arrow_cast({time}, 'Timestamp(Nanosecond, None)')");
    let (mut columns, mut conditions) = (String::new(), Vec::new());
    for (number, rank) in ranks.iter().enumerate() {
        // A column of the user cannot have this name by accident.
        let name = format!("\"taktlog cache {number}\"");
        let keys: Vec<_> = rank.keys.iter().map(|key| quoted(key)).collect();
        let partition = if keys.is_empty() {
            String::new()
        } else {
            format!("PARTITION BY {}", keys.join(", "))
        };
        columns.push_str(&format!(
            ", row_number() OVER ({partition} ORDER BY time DESC) AS {name}"
        ));
        let since = time(rank.since(now));
        conditions.push(format!("({name} <= {} AND time >= {since})", rank.count));
    }
    let end = end.map_or(String::new(), |end| format!(" AND time < {}", time(end)));
    format!(
        "SELECT * FROM (SELECT *{columns} FROM {} WHERE time >= {}{end}) WHERE {} ORDER BY time",
        quoted(&table.table_name),
        time(start),
        conditions.join(" OR ")
    )
}

/// Makes the rows of a query rows of the log.
fn add_rows(
    table: &Arc<TableDefinition>,
    batch: &RecordBatch,
    rows: &mut Vec<Row>,
) -> anyhow::Result<()> {
    let table = legacy::TableDefinition::new(Arc::clone(table));
    let times = batch.column_by_name("time").context("no column `time`")?;
    let times = cast(times, &DataType::Timestamp(TimeUnit::Nanosecond, None))?;
    let times = times.as_primitive::<TimestampNanosecondType>();
    let first = rows.len();
    rows.extend(times.values().iter().map(|time| Row {
        time: *time,
        fields: Vec::new(),
    }));
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        // The numbers of the ranks are not columns of the table.
        let Some(id) = table.column_name_to_id(field.name()) else {
            continue;
        };
        let texts;
        let value: Box<dyn Fn(usize) -> FieldData> = match field.data_type() {
            DataType::Timestamp(..) => Box::new(|row| FieldData::Timestamp(times.value(row))),
            DataType::Int64 => {
                let column = column.as_primitive::<Int64Type>();
                Box::new(|row| FieldData::Integer(column.value(row)))
            }
            DataType::UInt64 => {
                let column = column.as_primitive::<UInt64Type>();
                Box::new(|row| FieldData::UInteger(column.value(row)))
            }
            DataType::Float64 => {
                let column = column.as_primitive::<Float64Type>();
                Box::new(|row| FieldData::Float(column.value(row)))
            }
            DataType::Boolean => {
                let column = column.as_boolean();
                Box::new(|row| FieldData::Boolean(column.value(row)))
            }
            DataType::Dictionary(..) => {
                texts = cast(column, &DataType::Utf8)?;
                let texts = texts.as_string::<i32>();
                Box::new(|row| FieldData::Tag(texts.value(row).into()))
            }
            _ => {
                texts = cast(column, &DataType::Utf8)?;
                let texts = texts.as_string::<i32>();
                Box::new(|row| FieldData::String(texts.value(row).into()))
            }
        };
        for (number, row) in rows[first..].iter_mut().enumerate() {
            if column.is_valid(number) {
                row.fields.push(Field {
                    id,
                    value: value(number),
                });
            }
        }
    }
    Ok(())
}
