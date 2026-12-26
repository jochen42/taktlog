//! The selection of the files that a compaction merges. The code has no side effects.
//!
//! - **A job writes one file for one window of time.** The windows of a level have the same
//!   duration. A flush writes files of level 1. The inputs of a job are files of lower levels
//!   that are completely in the window. **A window that can still get files takes only files of the
//!   level directly below.** Otherwise each ten small files go to the highest level at once, and
//!   stay there as many files until its window ends. When a window of the highest level got no
//!   file for some time, a job can also merge the files of that level again.
//! - **The order for the deduplication stays correct** (see [`divide`]).
//! - **A job has limits.** The node keeps its output in memory.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::entry::{FileEntry, window_of_files};
use crate::settings::Compaction;

/// The normal merges of a window are complete at this time after its end. A new file with rows from
/// before it comes from a backfill, an import, or a late client.
const OLD: Duration = Duration::from_secs(24 * 3600);

/// One merge: the inputs, and the place of the output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub db_id: u32,
    pub table_id: u32,
    /// The level of the output.
    pub level: u8,
    pub window_start: i64,
    /// In the order for the deduplication: the rows of the last file win.
    pub inputs: Vec<FileEntry>,
}

impl Job {
    /// The place of the output in the order for the deduplication.
    pub fn file_id(&self) -> u64 {
        let ids = self.inputs.iter().map(|file| file.file_id);
        ids.max().unwrap_or_default()
    }

    pub fn bytes(&self) -> u64 {
        self.inputs.iter().map(|file| file.size_bytes).sum()
    }
}

fn overlap(a: &FileEntry, b: &FileEntry) -> bool {
    a.min_time <= b.max_time && b.min_time <= a.max_time
}

/// Finds the files that overlap a range of time. A table can have many thousands of files and
/// windows. A read of all files for each window would need minutes.
struct TimeIndex<'a> {
    files: &'a [FileEntry],
    /// The files by the number of bits of their time span, each list sorted by its lowest time.
    /// Thus one long file does not make the search between the short files longer.
    by_span: BTreeMap<u32, Vec<usize>>,
}

impl<'a> TimeIndex<'a> {
    fn new(files: &'a [FileEntry]) -> Self {
        let mut by_span: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
        for (i, file) in files.iter().enumerate() {
            let span = i128::from(file.max_time) - i128::from(file.min_time);
            let bits = i128::BITS - span.max(0).leading_zeros();
            by_span.entry(bits).or_default().push(i);
        }
        for list in by_span.values_mut() {
            list.sort_by_key(|i| files[*i].min_time);
        }
        Self { files, by_span }
    }

    /// The files with a time in `[start, end)`.
    fn overlapping(&self, start: i64, end: i64) -> Vec<usize> {
        let mut found = Vec::new();
        for (bits, list) in &self.by_span {
            // The span of each file of this list is less than 2^bits.
            let lowest = i128::from(start) - (1_i128 << bits);
            let first = list.partition_point(|i| i128::from(self.files[*i].min_time) < lowest);
            found.extend(
                (list[first..].iter().copied())
                    .take_while(|i| self.files[*i].min_time < end)
                    .filter(|i| self.files[*i].max_time >= start),
            );
        }
        found
    }
}

/// Divides the candidates of one window into the inputs of jobs. `near` has all live files that
/// overlap the window.
///
/// The output of a job has the highest order of its inputs. Let a live file F stay outside of the
/// job, and let it overlap an input I with a lower order than F. Before the job, the rows of F win
/// against the ones of I. Thus the order of F must be higher than the order of the output. All
/// files of one flush have the same order, and they have no common key. Thus an equal order is
/// permitted between F and I, but not between F and the output.
fn divide(
    files: &[FileEntry],
    near: &[usize],
    mut candidates: Vec<usize>,
    limits: &Compaction,
) -> Vec<Vec<usize>> {
    candidates.sort_by_key(|i| (files[*i].file_id, files[*i].min_time, &files[*i].path));
    let is_candidate: HashSet<usize> = candidates.iter().copied().collect();
    let mut runs = Vec::new();
    let mut first = 0;
    while first < candidates.len() {
        // For each near file: the lowest order of an input that it overlaps.
        let mut lowest = vec![u64::MAX; near.len()];
        let mut inputs = HashSet::new();
        let (mut bytes, mut valid) = (0_u64, 1);
        'more: for (count, i) in candidates[first..].iter().enumerate() {
            let input = &files[*i];
            bytes = bytes.saturating_add(input.size_bytes);
            if count > 0 && (count >= limits.max_files.max(2) || bytes > limits.max_bytes) {
                break;
            }
            inputs.insert(*i);
            let mut correct = true;
            for (lowest, near) in lowest.iter_mut().zip(near) {
                let file = &files[*near];
                if overlap(file, input) {
                    *lowest = input.file_id.min(*lowest);
                }
                let wrong = *lowest < file.file_id && file.file_id <= input.file_id;
                if wrong && !inputs.contains(near) {
                    if !is_candidate.contains(near) {
                        break 'more;
                    }
                    // The file can be one of the next inputs.
                    correct = false;
                }
            }
            if correct {
                valid = count + 1;
            }
        }
        runs.push(candidates[first..first + valid].to_vec());
        first += valid;
    }
    // A job with one input would write the same rows again.
    runs.retain(|run| run.len() > 1);
    runs
}

/// Returns the jobs for one table. `files` has all its live files, and a job uses only the files
/// for which `usable` is true. `now` is the time of the clock in nanoseconds.
///
/// `quiet` gets a level, the start of a window, and the highest order of its files. It returns
/// true when this value did not change for some time.
pub fn plan(
    files: &[FileEntry],
    limits: &Compaction,
    now: i64,
    usable: impl Fn(&FileEntry) -> bool,
    mut quiet: impl FnMut(u8, i64, u64) -> bool,
) -> Vec<Job> {
    let nanos = |time: Duration| i64::try_from(time.as_nanos()).unwrap_or(i64::MAX);
    let settle = nanos(limits.settle);
    let index = TimeIndex::new(files);
    let mut taken: HashSet<usize> = HashSet::new();
    let mut jobs = Vec::new();
    let mut shorter = nanos(window_of_files().as_duration());
    for (level, duration) in (2_u8..).zip(limits.levels) {
        let highest = usize::from(level) == limits.levels.len() + 1;
        let duration = nanos(duration).max(1);
        let all = usize::try_from(duration / shorter).unwrap_or(usize::MAX);
        shorter = duration;
        let window_of = |time: i64| time.div_euclid(duration);
        let mut windows: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
        for (i, file) in files.iter().enumerate() {
            let window = window_of(file.min_time);
            if (file.level < level || (highest && file.level == level))
                && window == window_of(file.max_time)
                && !taken.contains(&i)
                && usable(file)
            {
                windows.entry(window).or_default().push(i);
            }
        }
        for (window, mut candidates) in windows {
            let start = window.saturating_mul(duration);
            let end = start.saturating_add(duration);
            let below = |i: &usize| files[*i].level + 1 == level;
            let new = candidates.iter().filter(|i| below(i)).count();
            let newest = candidates.iter().map(|i| files[*i].file_id).max();
            let complete = candidates.len() > 1
                && now >= end.saturating_add(settle)
                && quiet(level, start, newest.unwrap_or_default());
            if !complete {
                // A few late rows must not cause a merge of the complete window.
                // But a backfill gives an old window all its files at once, and they can be fewer
                // than `min_files`. They must not wait for the quiet time.
                let enough = match now >= end.saturating_add(nanos(OLD)) {
                    true => limits.min_files.min(all),
                    false => limits.min_files,
                };
                if new < enough.max(2) {
                    continue;
                }
                candidates.retain(below);
            }
            let near = index.overlapping(start, end);
            for run in divide(files, &near, candidates, limits) {
                taken.extend(&run);
                jobs.push(Job {
                    db_id: files[run[0]].db_id,
                    table_id: files[run[0]].table_id,
                    level,
                    window_start: start,
                    inputs: run.into_iter().map(|i| files[i].clone()).collect(),
                });
            }
        }
    }
    jobs
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Instant;

    use super::*;
    use crate::entry::Content;

    const MIN: i64 = 60_000_000_000;
    const HOUR: i64 = 60 * MIN;

    fn limits() -> Compaction {
        Compaction {
            levels: [1, 4, 24, 96, 384].map(|hours| Duration::from_secs(hours * 3600)),
            min_files: 4,
            max_files: 100,
            max_bytes: 1000,
            settle: Duration::from_secs(600),
            ..Default::default()
        }
    }

    fn file(file_id: u64, level: u8, min_time: i64, max_time: i64) -> FileEntry {
        FileEntry {
            path: format!("{file_id}-{level}-{min_time}"),
            db_id: 1,
            table_id: 2,
            file_id,
            level,
            chunk_time: min_time,
            min_time,
            max_time,
            size_bytes: 10,
            content: Content::default(),
        }
    }

    /// The minute `minute` of the flush `file_id`.
    fn minute(file_id: u64, minute: i64) -> FileEntry {
        file(file_id, 1, minute * MIN, (minute + 1) * MIN - 1)
    }

    fn ids(job: &Job) -> Vec<u64> {
        job.inputs.iter().map(|file| file.file_id).collect()
    }

    fn jobs(files: &[FileEntry], now: i64, quiet: bool) -> Vec<Job> {
        plan(files, &limits(), now, |_| true, |_, _, _| quiet)
    }

    #[test]
    fn an_open_window_needs_the_minimum_number_of_files() {
        let files: Vec<_> = (1..=4).map(|id| minute(id, id as i64)).collect();
        assert_eq!(jobs(&files[..3], 0, true), []);
        let found = jobs(&files, 0, false);
        assert_eq!(found.len(), 1);
        assert_eq!((found[0].level, ids(&found[0])), (2, vec![1, 2, 3, 4]));
        assert_eq!(found[0].file_id(), 4);
    }

    #[test]
    fn a_closed_window_needs_a_quiet_time() {
        let files = [minute(1, 0), minute(2, 5), minute(3, 70)];
        assert_eq!(jobs(&files, HOUR + 10 * MIN, false), []);
        assert_eq!(jobs(&files, HOUR + 9 * MIN, true), []);
        let found = jobs(&files, HOUR + 10 * MIN, true);
        assert_eq!(found.len(), 1);
        assert_eq!(ids(&found[0]), [1, 2]);
        // One file is not a job, and an expired file is not an input.
        assert_eq!(jobs(&files[1..], 100 * HOUR, true).len(), 1);
        let expired = |file: &FileEntry| file.file_id != 1;
        let quiet = |_: u8, _: i64, _: u64| true;
        assert_eq!(plan(&files[..2], &limits(), 9 * HOUR, expired, quiet), []);
    }

    #[test]
    fn an_open_window_takes_only_files_of_the_level_below() {
        // Four files in one window of 4 hours, and in different windows of 1 hour.
        let mut files: Vec<_> = (0..4).map(|i| minute(1 + i, i as i64 * 60)).collect();
        assert_eq!(jobs(&files, 0, true), []);
        // They wait for the end of the window.
        assert_eq!(jobs(&files, 5 * HOUR, true).len(), 1);
        for file in &mut files {
            file.level = 2;
        }
        let found = jobs(&files, 0, true);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].level, 3);
    }

    /// With the default limits, a query over 60 days reads more than 5,000 files after the flush.
    #[test]
    fn the_files_of_a_backfill_do_not_wait_for_the_quiet_time() {
        let limits = Compaction::default();
        let window = |i: i64| file(1, 1, i * 10 * MIN, (i + 1) * 10 * MIN - 1);
        let mut files: Vec<_> = (0..60 * 144).map(window).collect();
        for round in 0.. {
            let found = plan(&files, &limits, 1000 * 24 * HOUR, |_| true, |_, _, _| false);
            if found.is_empty() {
                break;
            }
            assert!(round < 5);
            for job in found {
                let inputs: HashSet<_> = job.inputs.iter().map(|file| &file.path).collect();
                files.retain(|file| !inputs.contains(&file.path));
                let min = job.inputs.iter().map(|file| file.min_time).min().unwrap();
                let max = job.inputs.iter().map(|file| file.max_time).max().unwrap();
                files.push(file(job.file_id(), job.level, min, max));
            }
        }
        assert!(files.len() < 5, "{}", files.len());
    }

    /// Flushes each 10 minutes for two years, with the default levels.
    #[test]
    fn a_query_over_a_long_time_reads_few_files() {
        const DAY: i64 = 24 * HOUR;
        let limits = Compaction::default();
        let mut files: Vec<FileEntry> = Vec::new();
        let mut last_change = HashMap::new();
        let (mut number, mut most) = (0, 0);
        for step in 1..=730 * 144 {
            // A flush is not at the end of a window: its rows are in two windows.
            let now = step * 10 * MIN + 3 * MIN;
            for minutes in [-10..-3, -3..0] {
                let (start, end) = (now + minutes.start * MIN, now + minutes.end * MIN);
                files.push(file(step as u64, 1, start, end - 1));
            }
            let found = plan(
                &files,
                &limits,
                now,
                |_| true,
                |level, start, newest| {
                    let change = last_change.entry((level, start)).or_insert((newest, now));
                    if change.0 != newest {
                        *change = (newest, now);
                    }
                    now - change.1 >= HOUR
                },
            );
            for job in found {
                let inputs: HashSet<_> = job.inputs.iter().map(|file| &file.path).collect();
                files.retain(|file| !inputs.contains(&file.path));
                let min = job.inputs.iter().map(|file| file.min_time).min().unwrap();
                let max = job.inputs.iter().map(|file| file.max_time).max().unwrap();
                number += 1;
                let mut output = file(job.file_id(), job.level, min, max);
                output.path = format!("merged-{number}");
                files.push(output);
            }
            if now > 365 * DAY {
                most = most.max(files.len());
            }
        }
        // One file for each window of the highest level, and the files of the last windows.
        let windows = 730 * 24 * 3600 / limits.levels[4].as_secs();
        assert!(
            files.len() < windows as usize + 20 && most < 60,
            "{} files, most {most}",
            files.len()
        );
    }

    /// The file 2 is not completely in the window. A merge of 1 and 3 would give old rows of 1
    /// the order 3, and they would win against 2.
    #[test]
    fn a_file_outside_of_the_job_keeps_its_place_in_the_order() {
        let files = [
            minute(1, 58),
            file(2, 1, 58 * MIN, 62 * MIN),
            minute(3, 58),
            minute(4, 57),
        ];
        let first = |files: &[FileEntry]| {
            let near: Vec<_> = (0..files.len()).collect();
            let inside = (0..files.len()).filter(|i| files[*i].file_id != 2);
            divide(files, &near, inside.collect(), &limits())
        };
        assert_eq!(first(&files), [[2, 3]]);
        // Without a common time, the order of the file 2 has no effect.
        let mut free = files.clone();
        free[1].min_time = 59 * MIN;
        assert_eq!(first(&free), [[0, 2, 3]]);
    }

    /// All files of one flush have the same order. If a job has a part of them, the output has
    /// their order, and an older row in it would be equal to a row of the other part.
    #[test]
    fn a_job_does_not_divide_a_flush_when_it_has_an_older_file() {
        let mut files = vec![file(1, 2, 0, HOUR - 1)];
        files.extend((0..6).map(|i| minute(7, i)));
        let mut limits = limits();
        limits.max_files = 4;
        let near: Vec<_> = (0..files.len()).collect();
        let runs = divide(&files, &near, near.clone(), &limits);
        // The old file waits. The flush alone can be divided.
        assert_eq!(runs, [vec![1, 2, 3, 4], vec![5, 6]]);
        limits.max_files = 7;
        assert_eq!(divide(&files, &near, near.clone(), &limits), [near]);
    }

    #[test]
    fn a_backlog_of_many_files_is_divided_in_a_short_time() {
        // A backfill of 7 days, in 3 flushes.
        let files: Vec<_> = (1..=3)
            .flat_map(|id| (0..10_080).map(move |i| minute(id, i)))
            .collect();
        let start = Instant::now();
        let found = jobs(&files, 200 * HOUR, true);
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
        let inputs: usize = found.iter().map(|job| job.inputs.len()).sum();
        assert!(inputs > files.len() / 2, "{inputs}");
        assert!(found.iter().all(|job| job.inputs.len() <= 100));
    }

    /// A model of the merge: after each job in any sequence, the newest value of each minute wins.
    #[test]
    fn random_jobs_never_change_the_newest_value() {
        let mut random = 7_u64;
        let mut next = |limit: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % limit
        };
        for round in 0..300 {
            let mut limits = limits();
            limits.min_files = 2 + next(3) as usize;
            limits.max_files = 2 + next(6) as usize;
            limits.max_bytes = 40 + next(200);
            // The rows of a file: minute -> the flush that wrote the value.
            let mut rows: HashMap<String, BTreeMap<i64, u64>> = HashMap::new();
            let mut files: Vec<FileEntry> = Vec::new();
            let mut expected: BTreeMap<i64, u64> = BTreeMap::new();
            for flush in 1..=30_u64 {
                let start = next(400) as i64;
                for i in 0..1 + next(8) as i64 {
                    let minute = start + i * (1 + next(2) as i64);
                    let new = self::minute(flush, minute);
                    if rows
                        .insert(new.path.clone(), [(minute, flush)].into())
                        .is_none()
                    {
                        files.push(new);
                    }
                    expected.insert(minute, flush);
                }
                let mut planned = jobs_of(&files, &limits, next(2) == 0);
                // Jobs of one plan end in any sequence, and some fail.
                while !planned.is_empty() {
                    let job = planned.swap_remove(next(planned.len() as u64) as usize);
                    if next(4) == 0 {
                        continue;
                    }
                    let mut merged = BTreeMap::new();
                    for input in &job.inputs {
                        merged.extend(rows.remove(&input.path).unwrap());
                        files.retain(|file| file.path != input.path);
                    }
                    let (min, max) = (merged.keys().next(), merged.keys().last());
                    let (min, max) = (*min.unwrap() * MIN, (*max.unwrap() + 1) * MIN - 1);
                    let mut output = file(job.file_id(), job.level, min, max);
                    output.path = format!("{round}-{flush}-{}", planned.len());
                    output.size_bytes = job.bytes();
                    rows.insert(output.path.clone(), merged);
                    files.push(output);
                }
                let mut found: BTreeMap<i64, (u64, u64)> = BTreeMap::new();
                for file in &files {
                    for (minute, value) in &rows[&file.path] {
                        let new = (file.file_id, *value);
                        let old = found.entry(*minute).or_insert(new);
                        assert!(
                            old.0 != file.file_id || old.1 == *value,
                            "two files with one order have a value for minute {minute}"
                        );
                        *old = new.max(*old);
                    }
                }
                let found: BTreeMap<_, _> = found.into_iter().map(|(m, v)| (m, v.1)).collect();
                assert_eq!(found, expected, "round {round}, flush {flush}");
            }
        }
    }

    fn jobs_of(files: &[FileEntry], limits: &Compaction, quiet: bool) -> Vec<Job> {
        plan(files, limits, 1000 * HOUR, |_| true, |_, _, _| quiet)
    }

    /// Each job makes the number of files smaller. Thus the work ends.
    #[test]
    fn the_work_ends() {
        let mut files: Vec<_> = (0..2000)
            .map(|i| minute(1 + i as u64 / 100, i % 700))
            .collect();
        let mut rounds = 0;
        loop {
            let found = jobs(&files, 1000 * HOUR, true);
            if found.is_empty() {
                break;
            }
            for job in found {
                let inputs: HashSet<_> = job.inputs.iter().map(|file| &file.path).collect();
                files.retain(|file| !inputs.contains(&file.path));
                let min = job.inputs.iter().map(|file| file.min_time).min().unwrap();
                let max = job.inputs.iter().map(|file| file.max_time).max().unwrap();
                files.push(file(job.file_id(), job.level, min, max));
            }
            rounds += 1;
            assert!(rounds < 20);
        }
        assert!(files.len() < 5, "{}", files.len());
    }
}
