//! Queries that calculate key figures, as a report does: `WITH`, joins of three tables, window
//! functions, a median, and the comparison with the period before.
//!
//! The test calculates each result too, from the rows that the clients sent.

use std::collections::BTreeMap;

/// The names of the queries, for the report.
pub const NAMES: [&str; 6] = [
    "effectiveness, 3 tables",
    "increase of counters",
    "time in each state",
    "ranking of the series",
    "median and moving average",
    "comparison with the period before",
];

/// A row of a table: the time in milliseconds after `base`, the series, and the field `f0`. The
/// field `f1` is `f0` plus 0.5.
#[derive(Debug, Clone, Copy)]
pub struct Row {
    pub time: i64,
    pub series: i64,
    pub value: i64,
}

/// What a query reads. The three tables have the same rows in the range.
pub struct Source<'a> {
    pub tables: [&'a str; 3],
    /// Nanoseconds.
    pub base: i64,
    /// Milliseconds after `base`. Both are multiples of `step`, with an even number of steps.
    pub start: i64,
    pub end: i64,
    pub step: i64,
    /// In the sequence of the time.
    pub rows: Vec<Row>,
}

fn sum(rows: &[Row]) -> f64 {
    rows.iter().map(|row| row.value as f64).sum()
}

impl Source<'_> {
    fn range(&self) -> String {
        self.part(self.start, self.end)
    }

    fn part(&self, start: i64, end: i64) -> String {
        let nanos = |time: i64| self.base + time * 1_000_000;
        format!(
            "time >= to_timestamp_nanos({}) AND time < to_timestamp_nanos({})",
            nanos(start),
            nanos(end)
        )
    }

    /// The rows of each step.
    fn steps(&self) -> BTreeMap<i64, Vec<Row>> {
        let mut steps: BTreeMap<i64, Vec<Row>> = BTreeMap::new();
        for row in &self.rows {
            let step = row.time.div_euclid(self.step);
            steps.entry(step).or_default().push(*row);
        }
        steps
    }

    /// The rows of each series.
    fn series(&self) -> BTreeMap<i64, Vec<Row>> {
        let mut series: BTreeMap<i64, Vec<Row>> = BTreeMap::new();
        for row in &self.rows {
            series.entry(row.series).or_default().push(*row);
        }
        series
    }

    /// The query with this number in [`NAMES`], and the correct result.
    pub fn query(&self, number: usize) -> (String, Vec<Vec<f64>>) {
        let ([a, b, c], range) = (self.tables, self.range());
        let bin = format!("date_bin(INTERVAL '{} milliseconds', time)", self.step);
        match number {
            0 => {
                let query = format!(
                    "WITH run AS (SELECT {bin} AS t, count(*) AS n FROM {a} \
                       WHERE {range} AND f0 % 10 <> 0 GROUP BY 1), \
                     made AS (SELECT {bin} AS t, count(*) AS n, sum(f0) AS s FROM {b} \
                       WHERE {range} GROUP BY 1), \
                     good AS (SELECT {bin} AS t, \
                       sum(CASE WHEN f0 % 7 <> 0 THEN f0 ELSE 0 END) AS s FROM {c} \
                       WHERE {range} GROUP BY 1) \
                     SELECT CAST(run.n AS DOUBLE) / made.n AS availability, made.s AS made, \
                       CAST(good.s AS DOUBLE) / made.s AS quality, \
                       CAST(run.n AS DOUBLE) / made.n * good.s / made.s AS effectiveness \
                     FROM run JOIN made ON run.t = made.t JOIN good ON run.t = good.t \
                     ORDER BY run.t"
                );
                let one = |rows: &Vec<Row>| {
                    let run = rows.iter().filter(|row| row.value % 10 != 0).count();
                    let good = rows.iter().filter(|row| row.value % 7 != 0);
                    let good: f64 = good.map(|row| row.value as f64).sum();
                    let (run, made) = (run as f64 / rows.len() as f64, sum(rows));
                    vec![run, made, good / made, run * good / made]
                };
                (query, self.steps().values().map(one).collect())
            }
            1 => {
                let query = format!(
                    "WITH d AS (SELECT time, \
                       abs(f0 - lag(f0) OVER (PARTITION BY k ORDER BY time)) AS d \
                       FROM {a} WHERE {range}) \
                     SELECT count(d) AS n, coalesce(sum(d), 0) AS s FROM d \
                     GROUP BY {bin} ORDER BY {bin}"
                );
                let mut steps: BTreeMap<_, _> =
                    (self.steps().into_keys().map(|step| (step, [0.0; 2]))).collect();
                for rows in self.series().values() {
                    for pair in rows.windows(2) {
                        let step = pair[1].time.div_euclid(self.step);
                        let step = steps.get_mut(&step).unwrap();
                        step[0] += 1.0;
                        step[1] += (pair[1].value - pair[0].value).abs() as f64;
                    }
                }
                (query, steps.values().map(|step| step.to_vec()).collect())
            }
            2 => {
                let query = format!(
                    "WITH s AS (SELECT f0 % 3 AS state, CAST(time AS BIGINT) AS begin, \
                       CAST(lead(time) OVER (PARTITION BY k ORDER BY time) AS BIGINT) AS stop \
                       FROM {a} WHERE {range}) \
                     SELECT state, count(*) AS n, coalesce(sum(stop - begin), 0) / 1000000 AS ms \
                     FROM s GROUP BY state ORDER BY state"
                );
                let mut states: BTreeMap<i64, [f64; 2]> = BTreeMap::new();
                for rows in self.series().values() {
                    for (i, row) in rows.iter().enumerate() {
                        let state = states.entry(row.value % 3).or_default();
                        state[0] += 1.0;
                        state[1] += rows.get(i + 1).map_or(0, |next| next.time - row.time) as f64;
                    }
                }
                let states = states
                    .iter()
                    .map(|(state, [n, ms])| vec![*state as f64, *n, *ms]);
                (query, states.collect())
            }
            3 => {
                let query = format!(
                    "WITH l AS (SELECT k, f0, f1, \
                       row_number() OVER (PARTITION BY k ORDER BY time DESC) AS r, \
                       avg(f0) OVER (PARTITION BY k) AS a FROM {a} WHERE {range}) \
                     SELECT rank() OVER (ORDER BY f0 DESC) AS place, CAST(k AS BIGINT) AS k, \
                       f0, f1, a FROM l WHERE r = 1 ORDER BY place LIMIT 5"
                );
                let mut last: Vec<_> = (self.series().into_iter())
                    .map(|(series, rows)| {
                        let value = rows[rows.len() - 1].value as f64;
                        let average = sum(&rows) / rows.len() as f64;
                        vec![0.0, series as f64, value, value + 0.5, average]
                    })
                    .collect();
                last.sort_by(|a, b| b[2].total_cmp(&a[2]));
                last.truncate(5);
                for (i, row) in last.iter_mut().enumerate() {
                    row[0] = i as f64 + 1.0;
                }
                (query, last)
            }
            4 => {
                let query = format!(
                    "WITH m AS (SELECT {bin} AS t, avg(f0) AS a, \
                       median(CAST(f0 AS DOUBLE)) AS m FROM {a} WHERE {range} GROUP BY 1) \
                     SELECT a, m, avg(a) OVER (ORDER BY t ROWS BETWEEN 4 PRECEDING AND \
                       CURRENT ROW) AS moving FROM m ORDER BY t"
                );
                let steps: Vec<_> = (self.steps().into_values())
                    .map(|rows| {
                        let mut values: Vec<_> = rows.iter().map(|row| row.value).collect();
                        values.sort_unstable();
                        let half = values.len() / 2;
                        let low = values[(values.len() - 1) / 2];
                        let median = (low + values[half]) as f64 / 2.0;
                        (sum(&rows) / rows.len() as f64, median)
                    })
                    .collect();
                let result = (0..steps.len()).map(|i| {
                    let last = &steps[i.saturating_sub(4)..=i];
                    let moving = last.iter().map(|(a, _)| a).sum::<f64>() / last.len() as f64;
                    vec![steps[i].0, steps[i].1, moving]
                });
                (query, result.collect())
            }
            _ => {
                let half = (self.end - self.start) / 2;
                let middle = self.start + half;
                let query = format!(
                    "WITH new AS (SELECT {bin} AS t, sum(f0) AS s FROM {a} WHERE {} GROUP BY 1), \
                     old AS (SELECT {bin} + INTERVAL '{half} milliseconds' AS t, sum(f0) AS s \
                       FROM {a} WHERE {} GROUP BY 1) \
                     SELECT new.s AS new, old.s AS old, \
                       100.0 * (new.s - old.s) / old.s AS change \
                     FROM new LEFT JOIN old ON new.t = old.t ORDER BY new.t",
                    self.part(middle, self.end),
                    self.part(self.start, middle),
                );
                let steps: Vec<_> = self.steps().values().map(|rows| sum(rows)).collect();
                let (old, new) = steps.split_at(steps.len() / 2);
                let result = new.iter().zip(old);
                let result = result.map(|(new, old)| vec![*new, *old, 100.0 * (new - old) / old]);
                (query, result.collect())
            }
        }
    }
}

/// Compares the numbers of a result. The threads add in a different order, thus the last digits of
/// a fraction can differ.
pub fn check(text: &str, expected: &[Vec<f64>]) -> Result<(), String> {
    // The frame and the title have three lines.
    let rows: Vec<_> = (text.lines().skip(3))
        .filter(|line| line.starts_with('|'))
        .collect();
    if rows.len() != expected.len() {
        return Err(format!("{} rows, not {}", rows.len(), expected.len()));
    }
    for (row, expected) in rows.iter().zip(expected) {
        let cells = row.trim_matches('|').split('|');
        let cells: Option<Vec<f64>> = cells.map(|cell| cell.trim().parse().ok()).collect();
        let same = |(a, b): (&f64, &f64)| (a - b).abs() <= 1e-9 * b.abs().max(1.0);
        let right = cells.is_some_and(|cells| {
            cells.len() == expected.len() && cells.iter().zip(expected).all(same)
        });
        if !right {
            return Err(format!("{row}, not {expected:?}"));
        }
    }
    Ok(())
}
