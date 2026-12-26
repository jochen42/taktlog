//! A load with checks, and a schedule of faults, for a cluster of processes.
//!
//! - **Live load.** The row `i` of a table has the field `f0 = i`. A writer sends the next row
//!   only after the confirmation of the one before. It repeats a write with the same ID on the
//!   next node. Thus the rows of a table are always the rows 1 to n.
//! - **Registers.** One row that gets a larger value with each write. A query gives no value
//!   that is older than the last confirmation. Some old writes arrive a second time.
//! - **Backfill.** Old rows, in large requests.
//! - **Queries.** Each node gets queries all the time. A result with a missing confirmed row, a
//!   row two times, or a row that no client sent is a violation. An error is not a violation.
//! - **Averages.** With `averages`, more queries calculate the average for each step of a range of
//!   time, as a dashboard does. A longer range has longer steps ([`RANGES`]). The test calculates
//!   each average too.
//! - **Dashboards.** With `dashboard_queries`, this number of queries starts in each second, also if
//!   the ones before did not end. Their time begins at the planned start, thus a pause of the
//!   cluster is in the times. Most read the last minutes of a live table.
//! - **Key figures.** The same with `kpi_queries`, and with the complex queries of [`kpi`].
//! - **Flushes** by the leader, at the age of the scenario.
//! - **Faults** at the times of the scenario.
//!
//! The nodes come from a [`Provider`]: processes on this computer, or other machines.
//!
//! At the end, all nodes run, and each one must give the correct result for each table. The run
//! fails if an event did not happen: a test without its faults proves nothing.

pub mod kpi;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::SeqCst};
use std::sync::{Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;

use crate::common::Fault;
use crate::processes::{Call, Nodes, Status, call_within, leader};
use crate::provider::Provider;

/// 2026-01-01.
const BASE: i64 = 1_767_225_600_000_000_000;
/// The length of one line of the report.
const WINDOW: u64 = 10;
/// Only the slow queries read these live tables.
const SLOW_TABLES: usize = 4;
/// A node that hangs keeps a client for this time.
const PATIENCE: Duration = Duration::from_secs(5);
/// The range of a dashboard for a live table, and its step, in seconds.
const RECENT: (i64, i64) = (300, 5);
/// The clients of the dashboards.
const DASHBOARDS: usize = 96;
/// The ranges of the averages, and their steps, in seconds.
const RANGES: [(&str, i64, i64); 9] = [
    ("5 minutes", 300, 5),
    ("1 hour", 3_600, 10),
    ("6 hours", 6 * 3_600, 60),
    ("1 day", 86_400, 300),
    ("7 days", 7 * 86_400, 1_800),
    ("30 days", 30 * 86_400, 7_200),
    ("90 days", 90 * 86_400, 21_600),
    ("180 days", 180 * 86_400, 43_200),
    ("360 days", 360 * 86_400, 86_400),
];

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub name: String,
    /// Seconds.
    pub duration: u64,
    /// Without it, three nodes with a vote.
    #[serde(default)]
    pub nodes: Nodes,
    pub load: Load,
    #[serde(default)]
    pub events: Vec<Event>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Load {
    pub tables: usize,
    pub fields: usize,
    /// The time between two rows of a series.
    pub interval_ms: u64,
    /// The series of a table. Each one gets a row at the same time.
    #[serde(default = "one")]
    pub series: i64,
    /// Each field has its own line, as some collectors send it.
    #[serde(default)]
    pub field_per_line: bool,
    pub tables_per_request: usize,
    #[serde(default)]
    pub backfill_tables: usize,
    #[serde(default)]
    pub backfill_rows: i64,
    /// The time between two rows of the backfill, in the data.
    #[serde(default)]
    pub backfill_step_ms: i64,
    #[serde(default)]
    pub backfill_rows_per_request: i64,
    /// The pause of a writer of the backfill after each request.
    #[serde(default)]
    pub backfill_pause_ms: u64,
    /// The clients that calculate averages.
    #[serde(default)]
    pub averages: usize,
    /// The queries of dashboards that start in each second.
    #[serde(default)]
    pub dashboard_queries: u64,
    /// The complex queries that start in each second.
    #[serde(default)]
    pub kpi_queries: u64,
    /// The live load gets these speeds one after the other, each for the same part of the time. The
    /// report has the rate and the times of each speed. Then only the writes run, without queries.
    #[serde(default)]
    pub speeds: Vec<u32>,
    /// At the end, no writer of the live load is later than this. Without it, there is no check.
    pub most_behind_seconds: Option<u64>,
    /// The leader seals a generation at this age.
    pub flush_seconds: u64,
    /// The leader merges files, and it deletes the old ones after this time. No query is longer.
    pub grace_seconds: u64,
    /// The threads of a node for queries. Without it, the default.
    pub query_threads: Option<usize>,
}

fn one() -> i64 {
    1
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    /// Seconds after the start of the load.
    pub at: u64,
    pub action: Action,
    #[serde(default)]
    pub target: Target,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Action {
    /// SIGKILL.
    Kill,
    /// SIGTERM. The process must end without an error.
    Stop,
    /// Starts all nodes that do not run.
    Start,
    Pause,
    /// Continues all nodes that a pause stopped.
    Continue,
    /// The connections of the node to the other nodes close, or no byte arrives.
    Cut,
    Hold,
    Heal,
    BucketDown,
    BucketUp,
    /// A clean stop, and a start with the next build. The target is a follower with the old
    /// build, or all nodes with the old build.
    Upgrade,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Target {
    #[default]
    None,
    Leader,
    Follower,
    /// A node that only answers queries.
    QueryNode,
    All,
}

impl Scenario {
    /// The setting for [`Provider::start`].
    pub fn limits(&self) -> String {
        let load = &self.load;
        format!(
            "flush:{}:{}:{}",
            load.flush_seconds * 1000,
            load.grace_seconds * 1000,
            load.query_threads.map_or(String::new(), |n| n.to_string())
        )
    }

    pub fn load(path: &Path) -> Self {
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
        let scenario: Self = toml::from_str(&text).unwrap_or_else(|e| panic!("{path:?}: {e}"));
        scenario.check();
        scenario
    }

    fn check(&self) {
        let times: Vec<_> = self.events.iter().map(|event| event.at).collect();
        assert!(times.is_sorted(), "the events are not in their sequence");
        assert!(times.last().is_none_or(|last| *last < self.duration));
        // One file for each 10 minutes of the data. A query reads at most 5,000 files, and the
        // compaction can be late. The averages can wait for it.
        let files = self.load.backfill_rows * self.load.backfill_step_ms / 600_000;
        assert!(
            files < 5000 || self.load.averages > 0,
            "a query cannot read {files} files"
        );
        assert!(
            self.load.dashboard_queries + self.load.kpi_queries == 0
                || (RECENT.1 as u64 * 1000).is_multiple_of(self.load.interval_ms)
                    && self.load.fields > 1,
            "a step of a dashboard must have complete rows with two fields"
        );
        for event in &self.events {
            use Action::*;
            let needs = matches!(event.action, Kill | Stop | Pause | Cut | Hold | Upgrade);
            assert_eq!(needs, event.target != Target::None, "{event:?}");
        }
    }
}

struct Table {
    name: String,
    started: AtomicI64,
    confirmed: AtomicI64,
}

impl Table {
    fn new(name: String) -> Self {
        Self {
            name,
            started: AtomicI64::new(0),
            confirmed: AtomicI64::new(0),
        }
    }
}

/// The live writes that the cluster confirmed at one speed.
#[derive(Default, Clone)]
struct Speed {
    rows: i64,
    refused: u64,
    times: Vec<f32>,
}

#[derive(Default, Clone)]
struct Window {
    rows: i64,
    longest_write: Duration,
    /// The longest time from the plan of a live write to its confirmation.
    behind: Duration,
    refused_writes: u64,
    queries: u64,
    failed_queries: u64,
    longest_query: Duration,
    flushes: u64,
    files: usize,
    trash: usize,
    memory: u64,
    events: Vec<String>,
}

struct Run<'a> {
    scenario: &'a Scenario,
    addresses: Vec<std::net::SocketAddr>,
    live: Vec<Table>,
    backfill: Vec<Table>,
    registers: Vec<Table>,
    start: Instant,
    done: AtomicBool,
    next_id: AtomicU64,
    /// The generations that are in files.
    flushed: AtomicU64,
    /// For each node: the merges, the deleted files, and the queries, and the values before its
    /// last start.
    work: Mutex<Vec<[[u64; 2]; 3]>>,
    windows: Mutex<Vec<Window>>,
    write_times: Mutex<Vec<f32>>,
    /// For each speed of the live load.
    speeds: Mutex<Vec<Speed>>,
    query_times: Mutex<Vec<f32>>,
    /// For each range: the times of its queries.
    average_times: Mutex<[Vec<f32>; RANGES.len()]>,
    dashboard_times: Mutex<Vec<f32>>,
    /// For each query of [`kpi`]: its times.
    kpi_times: Mutex<[Vec<f32>; kpi::NAMES.len()]>,
    /// The dashboards and key figures without a result from any node.
    failed_dashboards: AtomicU64,
    /// How late each writer of the live load was at its end.
    behind: Mutex<Vec<Duration>>,
    /// The queries with a correct result and a slow read of a file.
    slow: AtomicU64,
    violations: Mutex<Vec<String>>,
    errors: Mutex<BTreeMap<String, u64>>,
    /// The nodes that the schedule stopped.
    down: RwLock<BTreeSet<usize>>,
}

/// The cells of the one row of a result. An empty cell is `None`.
pub fn cells(text: &str) -> Option<Vec<Option<i64>>> {
    let row = text.lines().nth(3)?.trim_matches('|');
    let cell = |cell: &str| match cell.trim() {
        "" => Some(None),
        number => number.parse().ok().map(Some),
    };
    row.split('|').map(cell).collect()
}

/// The count, the sum, and the largest value are the ones of the rows 1 to n.
pub fn rows_of(text: &str) -> Result<i64, String> {
    match cells(text).as_deref() {
        Some([Some(0), None, None]) => Ok(0),
        Some([Some(n), Some(sum), Some(max)]) if max == n && *sum == n * (n + 1) / 2 => Ok(*n),
        _ => Err(format!("not the rows 1 to n:\n{text}")),
    }
}

/// Compares the averages of a result with the first and the last row of each step.
pub fn averages_of(text: &str, expected: &[(i64, i64)]) -> Result<(), String> {
    // The frame and the title have four lines.
    let rows: Vec<_> = text
        .lines()
        .skip(3)
        .filter(|l| l.starts_with('|'))
        .collect();
    if rows.len() != expected.len() {
        return Err(format!("{} steps, not {}", rows.len(), expected.len()));
    }
    for (row, (first, last)) in rows.iter().zip(expected) {
        let cells: Vec<_> = row.trim_matches('|').split('|').map(str::trim).collect();
        let number = |i: usize| cells.get(i).and_then(|cell| cell.parse::<f64>().ok());
        let average = (first + last) as f64 / 2.0;
        let count = (last - first + 1) as f64;
        // The second field is the first one plus 0.5.
        if number(1) != Some(count)
            || number(2) != Some(average)
            || number(3) != Some(average + 0.5)
        {
            return Err(format!("not the rows {first} to {last}: {row}"));
        }
    }
    Ok(())
}

fn rows_query(table: &str) -> String {
    format!("SELECT count(*) AS n, sum(f0) AS s, max(f0) AS m FROM {table}")
}

impl Run<'_> {
    fn ended(&self) -> bool {
        self.done.load(SeqCst) || self.start.elapsed().as_secs() >= self.scenario.duration
    }

    fn window(&self, change: impl FnOnce(&mut Window)) {
        let number = (self.start.elapsed().as_secs() / WINDOW) as usize;
        let mut windows = self.windows.lock().unwrap();
        if windows.len() <= number {
            windows.resize(number + 1, Window::default());
        }
        change(&mut windows[number]);
    }

    fn violation(&self, text: String) {
        eprintln!("VIOLATION at {:?}: {text}", self.start.elapsed());
        self.violations.lock().unwrap().push(text);
    }

    fn error(&self, kind: &str, error: &str) {
        let text: String = error
            .lines()
            .next()
            .unwrap_or("")
            .chars()
            .take(110)
            .collect();
        let mut errors = self.errors.lock().unwrap();
        *errors.entry(format!("{kind}: {text}")).or_default() += 1;
    }

    /// Sends a write until a node confirms it. Each attempt has the same ID.
    fn write(&self, mut node: usize, lines: String, rows: i64) -> (u128, u64) {
        let mut refused = 0;
        let id = u128::from(self.next_id.fetch_add(1, SeqCst)) + 1;
        let start = Instant::now();
        loop {
            let call = Call::WriteAs(id, lines.clone());
            let result: Result<Result<(), String>, _> =
                call_within(self.addresses[node % self.addresses.len()], &call, PATIENCE);
            match result.flatten() {
                Ok(()) => break,
                Err(error) => {
                    refused += 1;
                    self.window(|window| window.refused_writes += 1);
                    self.error("write", &error);
                    let limit = Duration::from_secs(120);
                    if start.elapsed() > limit {
                        self.violation(format!("no confirmation in {limit:?}: {error}"));
                        self.done.store(true, SeqCst);
                        return (id, refused);
                    }
                    thread::sleep(Duration::from_millis(20));
                    node += 1;
                }
            }
        }
        let time = start.elapsed();
        self.write_times.lock().unwrap().push(time.as_secs_f32());
        self.window(|window| {
            window.rows += rows;
            window.longest_write = window.longest_write.max(time);
        });
        (id, refused)
    }

    /// The number of the speed at this moment, and its value.
    fn speed(&self) -> (usize, u32) {
        let speeds = &self.scenario.load.speeds;
        let part = self.start.elapsed().as_secs_f64() / self.scenario.duration as f64;
        let number = (part * speeds.len() as f64) as usize;
        let number = number.min(speeds.len().saturating_sub(1));
        (number, speeds.get(number).copied().unwrap_or(1))
    }

    fn write_live(&self, tables: &[Table], number: usize) {
        let interval = Duration::from_millis(self.scenario.load.interval_ms);
        // The writers do not send at the same moment.
        let groups = self
            .live
            .len()
            .div_ceil(self.scenario.load.tables_per_request);
        let offset = interval * number as u32 / groups as u32;
        let load = &self.scenario.load;
        let (mut tick, mut behind) = (0, Duration::ZERO);
        let (mut planned, mut before) = (offset, 0);
        while !self.ended() {
            let (step, speed) = self.speed();
            if step != before {
                // The delay of one speed must not go to the next one.
                (planned, before) = (self.start.elapsed() + offset / speed, step);
                thread::sleep(offset / speed);
            }
            tick += 1;
            let time = BASE + tick * interval.as_nanos() as i64;
            let (mut lines, mut count) = (String::new(), 0);
            for table in tables {
                table.started.store(tick * load.series, SeqCst);
                for series in 1..=load.series {
                    let row = (tick - 1) * load.series + series;
                    let _ = write!(lines, "{},k={series} f0={row}i", table.name);
                    for field in 1..load.fields {
                        if load.field_per_line {
                            let _ = write!(lines, " {time}\n{},k={series} ", table.name);
                            count += 1;
                        } else {
                            lines.push(',');
                        }
                        let _ = write!(lines, "f{field}={}.5", row * field as i64);
                    }
                    let _ = writeln!(lines, " {time}");
                    count += 1;
                }
            }
            let begin = Instant::now();
            let refused = self.write(number + tick as usize, lines, count).1;
            if self.done.load(SeqCst) {
                return;
            }
            if let Some(speed) = self.speeds.lock().unwrap().get_mut(step) {
                speed.rows += tables.len() as i64 * load.series;
                speed.refused += refused;
                speed.times.push(begin.elapsed().as_secs_f32());
            }
            for table in tables {
                table.confirmed.store(tick * load.series, SeqCst);
            }
            behind = self.start.elapsed().saturating_sub(planned);
            self.window(|window| window.behind = window.behind.max(behind));
            planned += interval / speed;
            thread::sleep(planned.saturating_sub(self.start.elapsed()));
        }
        self.behind.lock().unwrap().push(behind);
    }

    fn write_register(&self, table: &Table, number: usize) {
        let mut before = None;
        while !self.ended() {
            let value = table.started.fetch_add(1, SeqCst) + 1;
            let line = format!("{},k=a f0={value}i 0", table.name);
            let (id, _) = self.write(number + value as usize, line.clone(), 1);
            if self.done.load(SeqCst) {
                return;
            }
            table.confirmed.store(value, SeqCst);
            // An old attempt arrives late. It must not bring the old value back.
            if value % 5 == 0
                && let Some((id, line)) = before
            {
                let call = Call::WriteAs(id, line);
                let node = self.addresses[value as usize % self.addresses.len()];
                let _ = call_within::<Result<(), String>>(node, &call, PATIENCE);
            }
            before = Some((id, line));
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn write_backfill(&self, table: &Table, number: usize) {
        let load = &self.scenario.load;
        let mut row = 0;
        while row < load.backfill_rows && !self.ended() {
            let first = row + 1;
            row = (row + load.backfill_rows_per_request).min(load.backfill_rows);
            table.started.store(row, SeqCst);
            let mut lines = String::new();
            for i in first..=row {
                let time = BASE - i * load.backfill_step_ms * 1_000_000;
                let _ = writeln!(lines, "{},k={} f0={i}i,f1={i}.5 {time}", table.name, i % 5);
            }
            self.write(number, lines, row + 1 - first);
            if self.done.load(SeqCst) {
                return;
            }
            table.confirmed.store(row, SeqCst);
            thread::sleep(Duration::from_millis(load.backfill_pause_ms));
        }
    }

    /// Calculates averages of the backfill, as a dashboard does.
    fn query_averages(&self, node: usize) {
        let step_ms = self.scenario.load.backfill_step_ms;
        let mut number = node;
        while !self.ended() {
            number += 1;
            let table = &self.backfill[number / RANGES.len() % self.backfill.len()];
            let (_, range, step) = RANGES[number % RANGES.len()];
            // The row i has the time BASE - i * step_ms.
            let (rows, step_rows) = (range * 1000 / step_ms, step * 1000 / step_ms);
            if table.confirmed.load(SeqCst) < rows {
                thread::sleep(Duration::from_millis(5));
                continue;
            }
            let start = BASE - range * 1_000_000_000;
            let query = format!(
                "SELECT date_bin(INTERVAL '{step} seconds', time) AS t, count(*) AS n, \
                 avg(f0) AS a, avg(f1) AS b FROM {} WHERE time >= to_timestamp_nanos({start}) \
                 AND time < to_timestamp_nanos({BASE}) GROUP BY t ORDER BY t",
                table.name
            );
            let start = Instant::now();
            let limit = Duration::from_secs(self.scenario.load.grace_seconds);
            let result: Result<Result<String, String>, _> = call_within(
                self.addresses[node % self.addresses.len()],
                &Call::Sql(query),
                limit,
            );
            match result.flatten() {
                Ok(text) => {
                    let time = start.elapsed().as_secs_f32();
                    self.average_times.lock().unwrap()[number % RANGES.len()].push(time);
                    // The oldest step is the first one. It has the highest rows.
                    let expected: Vec<_> = (1..=rows / step_rows)
                        .rev()
                        .map(|i| ((i - 1) * step_rows + 1, i * step_rows))
                        .collect();
                    if let Err(error) = averages_of(&text, &expected) {
                        self.violation(format!("node {}, {range} s: {error}", node % 3 + 1));
                    }
                }
                Err(error) => {
                    self.check_error(node % 3, &error);
                    self.error("average", &error);
                    thread::sleep(Duration::from_millis(20));
                }
            }
        }
    }

    /// The query of a dashboard, and the first and the last row of each step.
    fn dashboard(&self, number: u64) -> Option<(String, Vec<(i64, i64)>)> {
        let load = &self.scenario.load;
        let average = |table: &Table, start: i64, end: i64, step: i64| {
            format!(
                "SELECT date_bin(INTERVAL '{step} seconds', time) AS t, count(*) AS n, \
                 avg(f0) AS a, avg(f1) AS b FROM {} WHERE time >= to_timestamp_nanos({start}) \
                 AND time < to_timestamp_nanos({end}) GROUP BY t ORDER BY t",
                table.name
            )
        };
        // Each fifth query is for a longer range of the old rows.
        if number.is_multiple_of(5) && !self.backfill.is_empty() {
            let number = number / 5;
            let (_, range, step) = RANGES[1 + number as usize % 4];
            let table = &self.backfill[number as usize / 4 % self.backfill.len()];
            let rows = range * 1000 / load.backfill_step_ms;
            if table.confirmed.load(SeqCst) >= rows {
                let step_rows = step * 1000 / load.backfill_step_ms;
                let steps = (1..=rows / step_rows).rev();
                return Some((
                    average(table, BASE - range * 1_000_000_000, BASE, step),
                    steps
                        .map(|i| ((i - 1) * step_rows + 1, i * step_rows))
                        .collect(),
                ));
            }
        }
        let live = &self.live[SLOW_TABLES..];
        let table = &live[number as usize * 7919 % live.len()];
        // The row at the time BASE does not exist. Thus the first step is not complete.
        let (range, step) = RECENT;
        let ticks = step * 1000 / load.interval_ms as i64;
        let end = (table.confirmed.load(SeqCst) / load.series + 1) / ticks;
        let start = (end - range / step).max(1);
        let nanos = |step_number: i64| BASE + step_number * step * 1_000_000_000;
        (end > start).then(|| {
            let steps = (start..end).map(|i| {
                let (first, last) = (i * ticks, (i + 1) * ticks - 1);
                ((first - 1) * load.series + 1, last * load.series)
            });
            (
                average(table, nanos(start), nanos(end), step),
                steps.collect(),
            )
        })
    }

    /// A complex query, and the correct result.
    fn kpi(&self, number: u64) -> Option<(String, Vec<Vec<f64>>)> {
        let load = &self.scenario.load;
        let kind = number as usize % kpi::NAMES.len();
        let number = number as usize / kpi::NAMES.len();
        // Each fourth one is for a day of the old rows.
        let (day, step) = (86_400_000, 1_800_000);
        let rows = day / load.backfill_step_ms.max(1);
        let ready = |table: &Table| table.confirmed.load(SeqCst) >= rows;
        if number.is_multiple_of(4) && self.backfill.len() >= 3 && self.backfill.iter().all(ready) {
            let table = |i: usize| &*self.backfill[(number / 4 + i) % self.backfill.len()].name;
            let row = |i: i64| kpi::Row {
                time: -i * load.backfill_step_ms,
                series: i % 5,
                value: i,
            };
            let source = kpi::Source {
                tables: [table(0), table(1), table(2)],
                base: BASE,
                start: -day,
                end: 0,
                step,
                rows: (1..=rows).rev().map(row).collect(),
            };
            return Some(source.query(kind));
        }
        let live = &self.live[SLOW_TABLES..];
        let tables = [0, 1, 2].map(|i| &live[(number * 7919 + i) % live.len()]);
        let confirmed = tables.map(|table| table.confirmed.load(SeqCst));
        let interval = load.interval_ms as i64;
        let step = RECENT.1 * 1000;
        let end = (confirmed.iter().min()? / load.series + 1) * interval / step;
        // The first step is not complete, and the number of the steps must be even.
        let steps = (end - 1).clamp(0, RECENT.0 / RECENT.1) / 2 * 2;
        let (start, end) = ((end - steps) * step, end * step);
        let rows = (start / interval..end / interval).flat_map(|tick| {
            (1..=load.series).map(move |series| kpi::Row {
                time: tick * interval,
                series,
                value: (tick - 1) * load.series + series,
            })
        });
        let source = kpi::Source {
            tables: tables.map(|table| &*table.name),
            base: BASE,
            start,
            end,
            step,
            rows: rows.collect(),
        };
        (steps > 0).then(|| source.query(kind))
    }

    /// Starts each query at its time: `rate` in each second. A client asks the next node after an
    /// error.
    fn query_dashboards(&self, next: &AtomicU64, rate: u64, complex: bool) {
        while !self.ended() {
            let number = next.fetch_add(1, SeqCst);
            let planned = Duration::from_secs_f64(number as f64 / rate as f64);
            thread::sleep(planned.saturating_sub(self.start.elapsed()));
            if self.ended() {
                return;
            }
            type Check = Box<dyn Fn(&str) -> Result<(), String>>;
            let query: Option<(String, Check)> = match complex {
                true => self.kpi(number).map(|(query, expected)| {
                    let check: Check = Box::new(move |text| kpi::check(text, &expected));
                    (query, check)
                }),
                false => self.dashboard(number).map(|(query, expected)| {
                    let check: Check = Box::new(move |text| averages_of(text, &expected));
                    (query, check)
                }),
            };
            let Some((query, check)) = query else {
                continue;
            };
            let kind = if complex { "key figure" } else { "dashboard" };
            let mut answer = None;
            // The number also selects the kind of the query. Without the mix, one node can get all
            // expensive ones.
            let mix = (number.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32) as usize;
            for attempt in 0..3 {
                let node = (mix + attempt) % self.addresses.len();
                let call = Call::Sql(query.clone());
                let result: Result<Result<String, String>, _> =
                    call_within(self.addresses[node], &call, PATIENCE);
                match result.flatten() {
                    Ok(text) => {
                        answer = Some((node, text));
                        break;
                    }
                    Err(error) => {
                        self.check_error(node, &error);
                        self.error(kind, &error);
                    }
                }
            }
            let time = self.start.elapsed().saturating_sub(planned);
            let Some((node, text)) = answer else {
                self.failed_dashboards.fetch_add(1, SeqCst);
                self.window(|window| window.failed_queries += 1);
                continue;
            };
            let seconds = time.as_secs_f32();
            match complex {
                true => {
                    self.kpi_times.lock().unwrap()[number as usize % kpi::NAMES.len()].push(seconds)
                }
                false => self.dashboard_times.lock().unwrap().push(seconds),
            }
            self.window(|window| {
                window.queries += 1;
                window.longest_query = window.longest_query.max(time);
            });
            if let Err(error) = check(&text) {
                self.violation(format!("node {}, {kind}: {error}: {query}", node + 1));
            }
        }
    }

    fn query(&self, node: usize) {
        let mut random = 0x9e37_79b9_7f4a_7c15_u64 + node as u64;
        let all: Vec<_> = (self.live[SLOW_TABLES..].iter().chain(&self.backfill))
            .map(|table| (table, false))
            .chain(self.registers.iter().map(|table| (table, true)))
            .collect();
        while !self.ended() {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            // Each second query is for a register.
            let number = match random % 2 {
                0 => all.len() - 1 - (random >> 8) as usize % self.registers.len(),
                _ => (random >> 8) as usize % all.len(),
            };
            let (table, register) = all[number];
            let least = table.confirmed.load(SeqCst);
            if least == 0 {
                thread::sleep(Duration::from_millis(10));
                continue;
            }
            let query = match register {
                true => format!("SELECT f0 FROM {}", table.name),
                false => rows_query(&table.name),
            };
            // The node itself, or the node that it selects.
            let call = match random >> 32 & 1 {
                0 => Call::Here(query),
                _ => Call::Sql(query),
            };
            let start = Instant::now();
            let result: Result<Result<String, String>, _> =
                call_within(self.addresses[node], &call, PATIENCE);
            let time = start.elapsed();
            let most = table.started.load(SeqCst);
            let text = match result.flatten() {
                Ok(text) => text,
                Err(error) => {
                    self.check_error(node, &error);
                    self.window(|window| window.failed_queries += 1);
                    self.error("query", &error);
                    thread::sleep(Duration::from_millis(20));
                    continue;
                }
            };
            self.query_times.lock().unwrap().push(time.as_secs_f32());
            self.window(|window| {
                window.queries += 1;
                window.longest_query = window.longest_query.max(time);
            });
            let found = match register {
                true => match cells(&text).as_deref() {
                    Some([Some(value)]) => Ok(*value),
                    _ => Err(format!("not one value:\n{text}")),
                },
                false => rows_of(&text),
            };
            match found {
                Ok(found) if (least..=most).contains(&found) => {}
                Ok(found) => self.violation(format!(
                    "node {}, {}: {least} <= {found} <= {most} is not true",
                    node + 1,
                    table.name
                )),
                Err(error) => self.violation(format!("node {}: {error}", node + 1)),
            }
        }
    }

    /// Queries that read their files a long time after their plan. The leader merges and deletes
    /// files in this time.
    fn query_slowly(&self, node: usize) {
        let grace = Duration::from_secs(self.scenario.load.grace_seconds);
        // The limit of a query is 80 % of the grace time.
        let wait = grace.as_millis() as u64 * 6 / 10;
        // The other queries do not read these tables, thus they do not take the slow read.
        let mut number = node;
        while !self.ended() {
            number += 7;
            let table = &self.live[number % SLOW_TABLES];
            let least = table.confirmed.load(SeqCst);
            if least == 0 {
                thread::sleep(Duration::from_millis(50));
                continue;
            }
            let call = Call::Slow(table.name.clone(), rows_query(&table.name), wait);
            let result: Result<Result<(String, bool), String>, _> =
                call_within(self.addresses[node], &call, grace);
            let most = table.started.load(SeqCst);
            match result.flatten() {
                Ok((text, waited)) => match rows_of(&text) {
                    Ok(found) if (least..=most).contains(&found) => {
                        self.slow.fetch_add(u64::from(waited), SeqCst);
                    }
                    found => self.violation(format!(
                        "node {}, slow, {}: {found:?}, not {least} to {most}",
                        node + 1,
                        table.name
                    )),
                },
                Err(error) => {
                    self.check_error(node, &error);
                    self.error("slow query", &error);
                    thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }

    /// The leader deleted a file too early, or the list has a wrong file.
    fn check_error(&self, node: usize, error: &str) {
        let missing = ["No such file", "NotFound {", "Object at location"];
        if missing.iter().any(|text| error.contains(text)) {
            self.violation(format!("node {}: a missing file: {error}", node + 1));
        }
    }

    fn sample(&self) {
        while !self.ended() {
            for node in 0..self.addresses.len() {
                let time = Duration::from_secs(1);
                let status = call_within::<Status>(self.addresses[node], &Call::Status, time);
                if let Ok(status) = status {
                    let memory = status.memory.unwrap_or(0);
                    let before = self.flushed.fetch_max(status.flushed, SeqCst);
                    {
                        let work = &mut self.work.lock().unwrap()[node];
                        let now = [status.merges, status.deleted, status.started];
                        for ([last, before], value) in work.iter_mut().zip(now) {
                            // A new process starts at 0.
                            if value < *last {
                                *before += *last;
                            }
                            *last = value;
                        }
                    }
                    self.window(|window| {
                        window.files = window.files.max(status.files);
                        window.trash = window.trash.max(status.trash);
                        window.memory = window.memory.max(memory);
                        window.flushes += status.flushed.saturating_sub(before);
                    });
                }
            }
            thread::sleep(Duration::from_secs(1));
        }
    }

    /// The merges and the deleted files of all nodes.
    fn work(&self) -> [u64; 2] {
        let work = self.work.lock().unwrap();
        [0, 1].map(|i| work.iter().map(|node| node[i][0] + node[i][1]).sum())
    }

    /// After some time without writes, the bucket has only the live files.
    fn check_bucket(&self, provider: &mut dyn Provider) {
        let start = Instant::now();
        let limit = Duration::from_secs(60 + 4 * self.scenario.load.grace_seconds);
        loop {
            let files = provider.files();
            let time = Duration::from_secs(5);
            let status = call_within::<Status>(self.addresses[0], &Call::Status, time);
            let state = status.map(|status| (status.files, status.trash));
            if matches!(state, Ok((live, 0)) if live == files) {
                println!(
                    "the bucket has only its {files} live files after {:?}",
                    start.elapsed()
                );
                return;
            }
            if start.elapsed() > limit {
                let text = format!("the bucket has {files} files, and the state has {state:?}");
                return self.violation(text);
            }
            thread::sleep(Duration::from_millis(500));
        }
    }

    fn all(&self) -> impl Iterator<Item = &Table> {
        self.live.iter().chain(&self.backfill)
    }

    /// Each node must have exactly the confirmed rows.
    fn check_all(&self, moment: &str) {
        for node in 0..self.addresses.len() {
            let start = Instant::now();
            for (table, register) in (self.all().map(|table| (table, false)))
                .chain(self.registers.iter().map(|table| (table, true)))
            {
                let expected = table.confirmed.load(SeqCst);
                if expected == 0 {
                    continue;
                }
                let query = match register {
                    true => format!("SELECT f0 FROM {}", table.name),
                    false => rows_query(&table.name),
                };
                let text = loop {
                    let call = Call::Here(query.clone());
                    let time = Duration::from_secs(60);
                    let result: Result<Result<String, String>, _> =
                        call_within(self.addresses[node], &call, time);
                    match result.flatten() {
                        Ok(text) => break text,
                        // A repetition does not help against a limit, but the compaction makes
                        // the number of the files smaller.
                        Err(error)
                            if (error.contains("exceeded a limit")
                                && !error.contains("the query reads more than"))
                                || start.elapsed() > Duration::from_secs(120) =>
                        {
                            self.violation(format!("{moment}: node {} : {error}", node + 1));
                            return;
                        }
                        Err(_) => thread::sleep(Duration::from_millis(50)),
                    }
                };
                let found = match register {
                    true => cells(&text).and_then(|cells| cells[0]).ok_or(text),
                    false => rows_of(&text),
                };
                if found != Ok(expected) {
                    let name = &table.name;
                    self.violation(format!(
                        "{moment}: node {}, {name}: {found:?}, not {expected}",
                        node + 1
                    ));
                }
            }
        }
    }

    fn report(&self) -> String {
        let mut text = format!("scenario {}\n", self.scenario.name);
        text += "second    rows  refused  longest write  behind  queries  failed  longest query  \
                 flushes   files   trash  memory MiB  events\n";
        for (i, window) in self.windows.lock().unwrap().iter().enumerate() {
            let _ = writeln!(
                text,
                "{:>6} {:>7} {:>8} {:>14.3} {:>7.1} {:>8} {:>7} {:>14.3} {:>8} {:>7} {:>7} {:>11}  {}",
                i as u64 * WINDOW,
                window.rows,
                window.refused_writes,
                window.longest_write.as_secs_f32(),
                window.behind.as_secs_f32(),
                window.queries,
                window.failed_queries,
                window.longest_query.as_secs_f32(),
                window.flushes,
                window.files,
                window.trash,
                window.memory >> 20,
                window.events.join(", ")
            );
        }
        for (name, times) in [
            ("write", &self.write_times),
            ("query", &self.query_times),
            ("dashboard", &self.dashboard_times),
        ] {
            let mut times = times.lock().unwrap();
            times.sort_by(f32::total_cmp);
            let at = |part: f64| {
                let last = times.len().saturating_sub(1);
                times
                    .get((last as f64 * part) as usize)
                    .copied()
                    .unwrap_or(0.0)
            };
            let (p50, p99, max) = (at(0.5), at(0.99), at(1.0));
            let count = times.len();
            let _ = writeln!(
                text,
                "{name}: {count}, p50 {p50:.4} s, p99 {p99:.4} s, max {max:.3} s"
            );
        }
        let load = &self.scenario.load;
        for (speed, done) in load.speeds.iter().zip(&mut *self.speeds.lock().unwrap()) {
            done.times.sort_by(f32::total_cmp);
            let at = |part: usize| done.times.get(done.times.len() * part / 100);
            let seconds = self.scenario.duration as f64 / load.speeds.len() as f64;
            let rows = load.tables as f64 * load.series as f64 * 1000.0 / load.interval_ms as f64;
            let _ = writeln!(
                text,
                "speed {speed}: planned {:.0} rows/s, confirmed {:.0} rows/s with {} fields, \
                 p50 {:.4} s, p99 {:.4} s, max {:.3} s, refused {}",
                rows * f64::from(*speed),
                done.rows as f64 / seconds,
                load.fields,
                at(50).unwrap_or(&0.0),
                at(99).unwrap_or(&0.0),
                done.times.last().unwrap_or(&0.0),
                done.refused,
            );
        }
        for ((name, _, step), times) in RANGES.iter().zip(&mut *self.average_times.lock().unwrap())
        {
            times.sort_by(f32::total_cmp);
            if let (Some(most), count) = (times.last(), times.len()) {
                let (p50, p99) = (times[count / 2], times[count * 99 / 100]);
                let _ = writeln!(
                    text,
                    "average of {name}, step {step} s: {count}, p50 {p50:.4} s, p99 {p99:.4} s, \
                     max {most:.3} s"
                );
            }
        }
        for (name, times) in kpi::NAMES.iter().zip(&mut *self.kpi_times.lock().unwrap()) {
            times.sort_by(f32::total_cmp);
            if let (Some(most), count) = (times.last(), times.len()) {
                let (p50, p99) = (times[count / 2], times[count * 99 / 100]);
                let _ = writeln!(
                    text,
                    "key figure, {name}: {count}, p50 {p50:.4} s, p99 {p99:.4} s, max {most:.3} s"
                );
            }
        }
        let _ = writeln!(
            text,
            "dashboards and key figures without a result: {}, the latest writer at the end: {:?}",
            self.failed_dashboards.load(SeqCst),
            self.behind.lock().unwrap().iter().max()
        );
        let sum = |tables: &[Table]| -> i64 {
            tables
                .iter()
                .map(|table| table.confirmed.load(SeqCst))
                .sum()
        };
        let _ = writeln!(
            text,
            "confirmed rows: {} live, {} backfill, {} registers",
            sum(&self.live),
            sum(&self.backfill),
            sum(&self.registers)
        );
        let [merges, deleted] = self.work();
        let _ = writeln!(text, "merges: {merges}, deleted files: {deleted}");
        let work = self.work.lock().unwrap();
        let queries: Vec<_> = work.iter().map(|[.., [last, old]]| last + old).collect();
        let _ = writeln!(text, "queries that each node ran: {queries:?}");
        let _ = writeln!(text, "slow queries: {}", self.slow.load(SeqCst));
        for (error, count) in &*self.errors.lock().unwrap() {
            let _ = writeln!(text, "{count:>6} × {error}");
        }
        let _ = writeln!(
            text,
            "violations: {}",
            self.violations.lock().unwrap().len()
        );
        text
    }
}

/// Does the events. The nodes and the network are correct again at the end.
struct Schedule<'a> {
    provider: &'a mut dyn Provider,
    paused: BTreeSet<usize>,
    /// The newest format that each node can read.
    formats: Vec<u8>,
}

impl Schedule<'_> {
    fn start(&mut self, run: &Run<'_>, node: usize) {
        let limits = run.scenario.limits();
        self.provider.start(node, &limits, self.formats[node]);
    }

    fn act(&mut self, run: &Run<'_>, event: &Event) {
        let Nodes { voters, .. } = run.scenario.nodes;
        let all = 0..run.addresses.len();
        let nodes = match event.target {
            Target::None => Vec::new(),
            // The nodes that still have the old build.
            Target::All if event.action == Action::Upgrade => {
                all.filter(|node| self.formats[*node] == 1).collect()
            }
            Target::All => all.collect(),
            Target::Leader => vec![leader(&run.addresses)],
            Target::Follower => {
                let leader = leader(&run.addresses);
                let down = run.down.read().unwrap();
                let upgrade = event.action == Action::Upgrade;
                let mut others = (1..voters)
                    .map(|i| (leader + i) % voters)
                    .filter(|node| !down.contains(node) && !(upgrade && self.formats[*node] > 1));
                vec![others.next().expect("no follower for this event")]
            }
            Target::QueryNode => {
                let down = run.down.read().unwrap();
                let mut nodes = (voters..all.end).filter(|node| !down.contains(node));
                vec![nodes.next().expect("no node for queries for this event")]
            }
        };
        let names: Vec<_> = nodes.iter().map(|node| (node + 1).to_string()).collect();
        let text = format!("{:?} {}", event.action, names.join(" "));
        run.window(|window| window.events.push(text.trim().to_string()));
        match event.action {
            Action::Kill | Action::Stop | Action::Upgrade => {
                run.down.write().unwrap().extend(&nodes);
                let signal = match event.action {
                    Action::Kill => "-KILL",
                    _ => "-TERM",
                };
                for node in &nodes {
                    let ended = self.provider.ended(*node);
                    assert!(ended.is_none(), "node {} did not run: {ended:?}", node + 1);
                    self.provider.signal(*node, signal);
                }
                for node in nodes {
                    let status = self.provider.wait(node);
                    if event.action != Action::Kill && status != "0" {
                        run.violation(format!("node {} stopped with {status}", node + 1));
                    }
                    if event.action == Action::Upgrade {
                        assert_eq!(self.formats[node], 1, "the node has the new build");
                        self.formats[node] = 2;
                        self.start(run, node);
                        run.down.write().unwrap().remove(&node);
                    }
                }
            }
            Action::Start => {
                let down = std::mem::take(&mut *run.down.write().unwrap());
                assert!(!down.is_empty(), "all nodes run");
                for node in down {
                    self.start(run, node);
                }
            }
            Action::Pause => {
                for node in nodes {
                    self.provider.signal(node, "-STOP");
                    self.paused.insert(node);
                }
            }
            Action::Continue => {
                assert!(!self.paused.is_empty(), "no node has a pause");
                for node in std::mem::take(&mut self.paused) {
                    self.provider.signal(node, "-CONT");
                }
            }
            Action::Cut | Action::Hold => {
                let fault = match event.action {
                    Action::Cut => Fault::Cut,
                    _ => Fault::Hold,
                };
                for node in nodes {
                    self.provider.isolate(node, fault);
                }
            }
            Action::Heal => self.provider.heal(),
            Action::BucketDown => self.provider.permit_bucket(false),
            Action::BucketUp => self.provider.permit_bucket(true),
        }
    }

    /// A node that ended without an event is a fault.
    fn check_processes(&mut self, run: &Run<'_>) {
        for node in 0..run.addresses.len() {
            let ended = self.provider.ended(node);
            if let Some(status) = ended
                && run.down.write().unwrap().insert(node)
            {
                run.violation(format!("node {} ended: {status}", node + 1));
            }
        }
    }
}

/// Runs a scenario. Returns the report. A violation, or an event that did not happen, is an
/// error.
pub fn run(scenario: &Scenario, provider: &mut dyn Provider) -> String {
    let load = &scenario.load;
    let tables = |name: &str, count: usize| -> Vec<Table> {
        (0..count)
            .map(|i| Table::new(format!("{name}{i}")))
            .collect()
    };
    let run = Run {
        scenario,
        addresses: provider.addresses(),
        live: tables("live", load.tables),
        backfill: tables("backfill", load.backfill_tables),
        registers: tables("register", 3),
        start: Instant::now(),
        done: AtomicBool::new(false),
        next_id: AtomicU64::new(0),
        flushed: AtomicU64::new(0),
        work: Mutex::new(vec![Default::default(); scenario.nodes.all()]),
        windows: Mutex::default(),
        write_times: Mutex::default(),
        speeds: Mutex::new(vec![Speed::default(); load.speeds.len()]),
        query_times: Mutex::default(),
        average_times: Mutex::default(),
        dashboard_times: Mutex::default(),
        kpi_times: Mutex::default(),
        failed_dashboards: AtomicU64::new(0),
        behind: Mutex::default(),
        slow: AtomicU64::new(0),
        violations: Mutex::default(),
        errors: Mutex::default(),
        down: RwLock::default(),
    };
    let mut schedule = Schedule {
        provider,
        paused: BTreeSet::new(),
        formats: vec![1; scenario.nodes.all()],
    };
    let mut events = 0;
    let (next_dashboard, next_kpi) = (AtomicU64::new(0), AtomicU64::new(0));
    thread::scope(|scope| {
        let run = &run;
        for (i, tables) in run.live.chunks(load.tables_per_request).enumerate() {
            scope.spawn(move || run.write_live(tables, i));
        }
        for (i, table) in run.registers.iter().enumerate() {
            scope.spawn(move || run.write_register(table, i));
        }
        for (i, table) in run.backfill.iter().enumerate() {
            scope.spawn(move || run.write_backfill(table, i));
        }
        for i in 0..if load.speeds.is_empty() { 6 } else { 0 } {
            let node = i % run.addresses.len();
            scope.spawn(move || run.query(node));
            scope.spawn(move || run.query_slowly(node));
        }
        for i in 0..load.averages {
            scope.spawn(move || run.query_averages(i));
        }
        for (next, rate, complex) in [
            (&next_dashboard, load.dashboard_queries, false),
            (&next_kpi, load.kpi_queries, true),
        ] {
            for _ in 0..if rate > 0 { DASHBOARDS } else { 0 } {
                scope.spawn(move || run.query_dashboards(next, rate, complex));
            }
        }
        scope.spawn(|| run.sample());
        // A failed event must end the other threads.
        let work = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            while !run.ended() {
                if let Some(event) = scenario.events.get(events)
                    && run.start.elapsed().as_secs() >= event.at
                {
                    schedule.act(run, event);
                    events += 1;
                }
                schedule.check_processes(run);
                thread::sleep(Duration::from_millis(50));
            }
        }));
        // The last writes need a cluster that works.
        schedule.provider.heal();
        schedule.provider.permit_bucket(true);
        for node in std::mem::take(&mut schedule.paused) {
            schedule.provider.signal(node, "-CONT");
        }
        for node in std::mem::take(&mut *run.down.write().unwrap()) {
            schedule.start(run, node);
        }
        if let Err(error) = work {
            run.done.store(true, SeqCst);
            std::panic::resume_unwind(error);
        }
    });
    run.check_all("at the end");
    // The same from the disks and the bucket only.
    for node in 0..run.addresses.len() {
        schedule.provider.signal(node, "-KILL");
        schedule.provider.wait(node);
    }
    for node in 0..run.addresses.len() {
        schedule.start(&run, node);
    }
    run.check_all("after a restart of all nodes");
    run.check_bucket(schedule.provider);
    // After an upgrade of all nodes, and only then, the cluster uses the new format.
    let oldest = *schedule.formats.iter().min().unwrap();
    for address in &run.addresses {
        let status = call_within::<Status>(*address, &Call::Status, PATIENCE);
        assert_eq!(status.unwrap().format, oldest);
    }
    run.check_all("after the deletions");
    let report = run.report();
    println!("{report}");
    assert_eq!(events, scenario.events.len(), "not each event happened");
    // A part of the time has faults that stop the flushes.
    let (flushed, least) = (
        run.flushed.load(SeqCst),
        scenario.duration / load.flush_seconds / 4,
    );
    assert!(flushed >= least, "{flushed} flushes, not {least}");
    let [merges, deleted] = run.work();
    assert!(
        merges > 5 && deleted > 50,
        "{merges} merges, {deleted} deleted files"
    );
    assert!(
        run.slow.load(SeqCst) > 10 || !load.speeds.is_empty(),
        "too few slow queries"
    );
    if load.averages > 0 {
        let rows = load.backfill_rows * load.backfill_step_ms / 1000;
        let times = run.average_times.lock().unwrap();
        for ((name, range, _), times) in RANGES.iter().zip(&*times) {
            assert!(*range > rows || !times.is_empty(), "no average of {name}");
        }
    }
    assert!(
        load.dashboard_queries == 0 || !run.dashboard_times.lock().unwrap().is_empty(),
        "no dashboard"
    );
    for (name, times) in kpi::NAMES.iter().zip(&*run.kpi_times.lock().unwrap()) {
        assert!(load.kpi_queries == 0 || !times.is_empty(), "no {name}");
    }
    if let Some(most) = load.most_behind_seconds {
        let behind = run.behind.lock().unwrap().iter().max().copied();
        let behind = behind.expect("no writer came to its end");
        assert!(
            behind <= Duration::from_secs(most),
            "a writer was {behind:?} late at the end"
        );
    }
    let violations = run.violations.lock().unwrap();
    assert!(violations.is_empty(), "{violations:#?}");
    report
}
