//! Key figures over months and years, in the forms that applications use: averages, counter
//! differences, state durations, and integrals, also with a state filter over two tables.
//!
//! The test calculates each result itself, and compares each row. The days and the months are in a
//! time zone with summer time.
//!
//! `a_year` is a measurement. `TAKTLOG_STEP` is the distance of the rows in seconds (default 60),
//! `TAKTLOG_DAYS` the range (default 365), and `TAKTLOG_THIN=1` writes a state only when it changes
//! and once each hour.

mod common;
mod ports;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{AsArray, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Float64Type};
use common::Cluster;
use futures::future::join_all;
use object_store::memory::InMemory;
use taktlog_node::node::Node;
use taktlog_node::queries::Query;

const QUERIES: &str = include_str!("key_figures/queries.sql");
/// The start of the year 2025 in the time zone of the queries.
const START: i64 = 1_735_686_000;
const HOUR: i64 = 3600;
const DAY: i64 = 24 * HOUR;
const MONTHS: [i64; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
/// A state is unknown when its last value is older.
const STATE_VALID: i64 = 2 * HOUR;

#[derive(Clone, Copy)]
struct Data {
    days: i64,
    /// The seconds between two rows of `table_a`. `table_b` has five times this distance.
    step: i64,
    thin: bool,
}

struct Point {
    time: i64,
    counter: Option<i64>,
    power: f64,
    temp: f64,
    step: Option<i64>,
}

/// The start of a day of 2025. In the summer it is one hour earlier in UTC.
fn midnight(day: i64) -> i64 {
    let summer = (89..299).contains(&day);
    START + day * DAY - i64::from(summer) * HOUR
}

/// No value in the first three hours of some days.
fn gap(time: i64) -> bool {
    time.div_euclid(DAY) % 50 == 7 && time.rem_euclid(DAY) < 3 * HOUR
}

/// The time of a row. The distances are not equal, except for one row in each second.
fn time(from: i64, i: i64, step: i64) -> i64 {
    let shift = if step > 1 {
        i * 37 % (step - step / 6)
    } else {
        0
    };
    from + i * step + shift
}

/// Keeps a state when it changes, and the first one of each hour.
fn thin<T: PartialEq + Copy>(states: Vec<(i64, T)>) -> Vec<(i64, T)> {
    let mut last = None;
    let new = |state: &(i64, T)| {
        let now = Some((state.0 / HOUR, state.1));
        std::mem::replace(&mut last, now) != now
    };
    states.into_iter().filter(new).collect()
}

impl Data {
    fn end(&self) -> i64 {
        midnight(self.days)
    }

    fn months(&self) -> Vec<i64> {
        let mut day = 0;
        let mut starts = vec![START];
        for days in MONTHS {
            day += days;
            starts.push(midnight(day.min(self.days)));
        }
        starts.dedup();
        starts
    }

    /// The rows of `table_a`. They start one day before the range, and end one day after it.
    fn points(&self) -> Vec<Point> {
        let point = |i| Point {
            time: time(START - DAY, i, self.step),
            counter: (i % 7 != 3).then_some(i * 3 + i / 1000),
            power: (i % 1000) as f64 / 8.0 + 0.25,
            temp: (i % 400) as f64 / 8.0,
            step: None,
        };
        let count = (self.end() - START + 2 * DAY) / self.step;
        let points = (0..count).map(point).enumerate();
        let mut points: Vec<_> = points.filter(|(_, point)| !gap(point.time)).collect();
        let states = points.iter().filter(|(i, _)| i % 10 == 0);
        let states = states.map(|(_, point)| (point.time, 10 + point.time / HOUR % 4));
        let states: BTreeMap<_, _> = self.states(states.collect()).into_iter().collect();
        for (_, point) in &mut points {
            point.step = states.get(&point.time).copied();
        }
        points.into_iter().map(|(_, point)| point).collect()
    }

    /// The rows of `table_b`: 35 days more on both sides.
    fn running(&self) -> Vec<(i64, bool)> {
        let count = (self.end() - START + 70 * DAY) / (5 * self.step);
        // No row has the same time as a row of `table_a` with a whole step.
        let times = (0..count).map(|i| time(START - 35 * DAY, i, 5 * self.step) + 1);
        let times = times.filter(|time| !gap(*time));
        self.states(times.map(|time| (time, time / 1800 % 3 != 0)).collect())
    }

    fn states<T: PartialEq + Copy>(&self, states: Vec<(i64, T)>) -> Vec<(i64, T)> {
        if self.thin { thin(states) } else { states }
    }

    fn queries(&self) -> Vec<(String, String)> {
        let time = |time: i64| {
            let time = chrono::DateTime::from_timestamp(time, 0).unwrap();
            format!("TIMESTAMP '{}'", time.format("%Y-%m-%dT%H:%M:%S.000Z"))
        };
        let list = |times: Vec<i64>| {
            let times: Vec<_> = (times.into_iter().map(|t| format!("({})", time(t)))).collect();
            times.join(", ")
        };
        let days = list((0..=self.days).map(midnight).collect());
        let text = QUERIES
            .replace("{from}", &time(START))
            .replace("{to}", &time(self.end()))
            .replace("{state_from}", &time(START - STATE_VALID))
            .replace("{days}", &days)
            .replace("{months}", &list(self.months()));
        let parts = text.split("### ").skip(1);
        let parts = parts.map(|part| part.split_once('\n').unwrap());
        parts
            .map(|(name, sql)| (name.into(), sql.trim().into()))
            .collect()
    }
}

/// The number of the bin with this time.
fn bin(edges: &[i64], time: i64) -> usize {
    edges.partition_point(|edge| *edge <= time) - 1
}

/// Divides a part of the time at the edges of the bins.
fn divide(edges: &[i64], mut from: i64, to: i64, mut part: impl FnMut(usize, i64, i64)) {
    while from < to {
        let bin = bin(edges, from);
        let end = to.min(edges.get(bin + 1).copied().unwrap_or(i64::MAX));
        part(bin, from, end);
        from = end;
    }
}

struct States {
    step: Vec<(i64, i64)>,
    running: Vec<(i64, bool)>,
}

impl States {
    /// The last value counts, also with the same time.
    fn on(&self, time: i64) -> bool {
        fn last<T: Copy>(states: &[(i64, T)], time: i64) -> Option<T> {
            let count = states.partition_point(|state| state.0 <= time);
            let (at, state) = *states.get(count.checked_sub(1)?)?;
            (time - at <= STATE_VALID).then_some(state)
        }
        let step = last(&self.step, time).is_some_and(|step| [11, 12].contains(&step));
        step && last(&self.running, time) == Some(true)
    }
}

type Column = Vec<Option<f64>>;

/// The results, in the sequence of the queries.
fn results(data: &Data, points: &[Point], running: &[(i64, bool)]) -> Vec<Column> {
    let end = data.end();
    let hours: Vec<_> = (START..=end).step_by(HOUR as usize).collect();
    let days: Vec<_> = (0..=data.days).map(midnight).collect();
    let months = data.months();
    let inside = |time: i64| (START..=end).contains(&time);
    let some = |values: Vec<f64>| values.into_iter().map(Some).collect::<Column>();
    let zero = |edges: &[i64]| vec![0.0; edges.len() - 1];

    let rows: Vec<_> = points.iter().filter(|point| inside(point.time)).collect();
    let binned: Vec<_> = rows.iter().filter(|point| point.time < end).collect();
    let average = |edges: &[i64]| -> Column {
        let mut sums = vec![(0.0, 0); edges.len() - 1];
        for point in &binned {
            let sum = &mut sums[bin(edges, point.time)];
            *sum = (sum.0 + point.temp, sum.1 + 1);
        }
        let average = |(sum, count)| (count > 0).then(|| sum / f64::from(count));
        sums.into_iter().map(average).collect()
    };
    let mut highest = vec![f64::MIN; days.len() - 1];
    for point in &binned {
        let highest = &mut highest[bin(&days, point.time)];
        *highest = highest.max(point.temp);
    }

    let from = START - STATE_VALID..=end;
    let steps = points
        .iter()
        .filter_map(|point| Some((point.time, point.step?)));
    let states = States {
        step: steps
            .clone()
            .filter(|state| from.contains(&state.0))
            .collect(),
        running: (running.iter().copied())
            .filter(|state| from.contains(&state.0))
            .collect(),
    };
    let counter: Vec<_> = rows
        .iter()
        .filter_map(|row| Some((row.time, row.counter?)))
        .collect();
    let difference = |edges: &[i64], states: Option<&States>| {
        let mut sums = zero(edges);
        for pair in counter.windows(2) {
            if pair[0].0 < end && states.is_none_or(|states| states.on(pair[0].0)) {
                sums[bin(edges, pair[0].0)] += (pair[1].1 - pair[0].1) as f64;
            }
        }
        some(sums)
    };
    let integral = |edges: &[i64], states: Option<&States>| {
        let mut sums = zero(edges);
        for pair in rows.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let slope = (b.power - a.power) / (b.time - a.time) as f64;
            let value = |time: i64| a.power + slope * (time - a.time) as f64;
            divide(edges, a.time, b.time, |bin, from, to| {
                if states.is_none_or(|states| states.on(from)) {
                    sums[bin] += (value(from) + value(to)) / 2.0 * (to - from) as f64 / 3600.0;
                }
            });
        }
        some(sums)
    };
    let duration = |states: &[(i64, bool)], longest: i64, edges: &[i64]| {
        let mut sums = zero(edges);
        for (i, (from, on)) in states.iter().enumerate() {
            let to = states.get(i + 1).map_or(end, |next| next.0);
            if *on && to - from <= longest && to > START && *from < end {
                divide(edges, (*from).max(START), to.min(end), |bin, from, to| {
                    sums[bin] += (to - from) as f64 / 3600.0;
                });
            }
        }
        some(sums)
    };
    let hot: Vec<_> = points
        .iter()
        .map(|point| (point.time, point.temp > 25.0))
        .collect();
    let steps: Vec<_> = steps
        .map(|(time, step)| (time, [11, 12].contains(&step)))
        .collect();
    let only: Vec<_> = running
        .iter()
        .copied()
        .filter(|state| inside(state.0))
        .collect();
    let gaps = counter.windows(2).map(|pair| pair[1].0 - pair[0].0);
    let edges = [counter[0].0 - START, end - counter.last().unwrap().0];
    let gap = gaps.chain(edges).max().unwrap();

    let all = i64::MAX;
    vec![
        average(&months),
        average(&hours),
        difference(&days, None),
        integral(&months, None),
        integral(&hours, None),
        duration(running, STATE_VALID, &months),
        difference(&months, Some(&states)),
        integral(&months, Some(&states)),
        duration(&only, all, &[START, end]),
        // The value is in the second column: here the number of the rows, and not the gap.
        vec![Some(counter.len() as f64), Some(gap as f64 * 1000.0)],
        average(&days),
        some(highest),
        duration(&hot, all, &days),
        duration(&hot, 600, &days),
        duration(&hot, all, &hours),
        duration(&steps, all, &months),
        difference(&months, None),
        integral(&days, None),
        integral(&days, Some(&states)),
        integral(&hours, Some(&states)),
    ]
}

fn column(rows: &[RecordBatch], column: usize) -> Column {
    let values = rows.iter().flat_map(|batch| {
        let values = cast(batch.column(column), &DataType::Float64).unwrap();
        let values = values.as_primitive::<Float64Type>();
        values.iter().collect::<Vec<_>>()
    });
    values.collect()
}

async fn check(node: &Node, name: &str, sql: &str, want: &Column) -> Result<(), String> {
    let error = |error: &dyn std::fmt::Display| format!("{name}: {error}");
    let rows = node.queries.here(Query::sql("db", sql)).await;
    let rows = rows.map_err(|e| error(&e))?.collect().await;
    let rows = rows.map_err(|e| error(&e))?;
    let mut got = column(&rows, 1);
    if name == "largest gap" {
        got.extend(column(&rows, 0));
    }
    if got.len() != want.len() {
        return Err(format!("{name}: {} rows, not {}", got.len(), want.len()));
    }
    for (row, pair) in got.iter().zip(want).enumerate() {
        let same = match pair {
            (Some(got), Some(want)) => (got - want).abs() <= 1e-6 * want.abs().max(1.0),
            (got, want) => got == want,
        };
        if !same {
            return Err(format!("{name}: {pair:?} in row {row}"));
        }
    }
    Ok(())
}

async fn write(node: &Node, data: &Data) -> Vec<Column> {
    let (points, running) = (data.points(), data.running());
    let mut lines = Vec::new();
    for point in &points {
        let mut line = format!("table_a power={},temp={}", point.power, point.temp);
        if let Some(counter) = point.counter {
            write!(line, ",counter={counter}i").unwrap();
        }
        if let Some(step) = point.step {
            write!(line, ",step={step}i").unwrap();
        }
        lines.push(format!("{line} {}000000000\n", point.time));
    }
    let running_line = |(time, on): &(i64, bool)| format!("table_b running={on} {time}000000000\n");
    lines.extend(running.iter().map(running_line));
    for part in lines.chunks(30_000) {
        let start = Instant::now();
        // The buffer can be full.
        while let Err(error) = node.write("db", &part.concat()).await {
            assert!(start.elapsed() < Duration::from_secs(300), "{error:#}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    results(data, &points, &running)
}

async fn key_figures_are_correct(thin: bool) {
    let cluster = Cluster::start().await;
    let node = cluster.leader().await;
    let data = Data {
        days: 95,
        step: 300,
        thin,
    };
    let want = write(node, &data).await;
    let queries = data.queries();
    assert_eq!(queries.len(), want.len());
    let mut errors = Vec::new();
    for ((name, sql), want) in queries.iter().zip(&want) {
        errors.extend(check(node, name, sql, want).await.err());
    }
    assert!(errors.is_empty(), "{errors:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn key_figures_with_many_states_are_correct() {
    key_figures_are_correct(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn key_figures_with_a_state_for_each_change_are_correct() {
    key_figures_are_correct(true).await;
}

fn option(name: &str, default: i64) -> i64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn a_year() {
    let cluster = Cluster::start_on(Arc::new(InMemory::new()), |settings| {
        settings.flush = true;
        // The three nodes are in one process, and each one sees the memory of all.
        settings.limits.memory_refuse *= 3;
        settings.limits.memory_cancel *= 3;
        settings.times.flush_age = Duration::from_secs(4);
        settings.compaction.settle = Duration::ZERO;
        settings.compaction.quiet = Duration::from_secs(3);
        settings.compaction.interval = Duration::from_millis(300);
    })
    .await;
    let data = Data {
        days: option("TAKTLOG_DAYS", 365),
        step: option("TAKTLOG_STEP", 60),
        thin: option("TAKTLOG_THIN", 0) == 1,
    };
    let node = cluster.leader().await;
    let want = write(node, &data).await;
    let start = Instant::now();
    let mut quiet = (0, Instant::now());
    while quiet.1.elapsed() < Duration::from_secs(10) {
        assert!(
            start.elapsed() < Duration::from_secs(600),
            "no end of the compaction"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
        let state = node.core.shared.state.read();
        let files: usize = state.files.values().map(|files| files.len()).sum();
        if files != quiet.0 || state.generations.len() > 1 || files > 500 {
            quiet = (files, Instant::now());
        }
    }
    println!("{} files", quiet.0);

    // A follower has the same data, and no work for the bucket.
    let node = cluster.nodes.iter().find(|node| !node.is_leader()).unwrap();
    let queries = data.queries();
    let mut errors = Vec::new();
    for ((name, sql), want) in queries.iter().zip(&want) {
        let start = Instant::now();
        errors.extend(check(node, name, sql, want).await.err());
        println!("{:8.3} s  {name}", start.elapsed().as_secs_f64());
    }
    // The largest dashboard, with the most frequent forms.
    let start = Instant::now();
    let dashboard = join_all((0..23).map(|i| {
        let i = [1, 2, 10, 12, 14][i % 5];
        check(node, &queries[i].0, &queries[i].1, &want[i])
    }));
    errors.extend(dashboard.await.into_iter().filter_map(Result::err));
    println!(
        "{:8.3} s  23 at the same time",
        start.elapsed().as_secs_f64()
    );
    assert!(errors.is_empty(), "{errors:#?}");
}
