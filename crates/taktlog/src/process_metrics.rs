//! The memory and the CPU time of this process as metrics.
//!
//! The values come from `/proc/self` and exist only on Linux. On a different system the
//! metrics stay at 0.

use std::sync::Arc;
use std::time::Duration;

use metric::{Registry, U64Gauge};
use tokio_util::sync::CancellationToken;

/// The interval at which the task reads the values.
const INTERVAL: Duration = Duration::from_secs(1);

/// The kernel gives the CPU time in units of 1/100 second (`USER_HZ`). This value is a part
/// of the interface of Linux for programs, and it does not change with the kernel settings.
const TICKS_PER_SECOND: u64 = 100;

/// Updates the metrics until `shutdown` is cancelled.
pub async fn run(registry: Arc<Registry>, shutdown: CancellationToken) {
    let resident = registry
        .register_metric::<U64Gauge>(
            "taktlog_process_resident_bytes",
            "The resident memory of the process",
        )
        .recorder(&[]);
    let cpu = registry
        .register_metric::<U64Gauge>(
            "taktlog_process_cpu_milliseconds",
            "The CPU time of the process since its start, user and system",
        )
        .recorder(&[]);
    loop {
        if let Some(bytes) = resident_bytes().await {
            resident.set(bytes);
        }
        if let Some(milliseconds) = cpu_milliseconds().await {
            cpu.set(milliseconds);
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(INTERVAL) => {}
        }
    }
}

async fn resident_bytes() -> Option<u64> {
    let status = tokio::fs::read_to_string("/proc/self/status").await.ok()?;
    parse_resident_bytes(&status)
}

async fn cpu_milliseconds() -> Option<u64> {
    let stat = tokio::fs::read_to_string("/proc/self/stat").await.ok()?;
    parse_cpu_milliseconds(&stat)
}

/// The value of the line `VmRSS:` in kB.
fn parse_resident_bytes(status: &str) -> Option<u64> {
    let line = status.lines().find(|line| line.starts_with("VmRSS:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib * 1_024)
}

/// The fields `utime` and `stime` (14 and 15). The name of the program in field 2 can have
/// spaces, thus the count starts after its closing parenthesis.
fn parse_cpu_milliseconds(stat: &str) -> Option<u64> {
    let rest = &stat[stat.rfind(')')? + 1..];
    let fields: Vec<&str> = rest.split_whitespace().collect();
    // `rest` starts with field 3.
    let user: u64 = fields.get(11)?.parse().ok()?;
    let system: u64 = fields.get(12)?.parse().ok()?;
    Some((user + system) * 1_000 / TICKS_PER_SECOND)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_values_of_the_proc_files_give_the_resident_memory_and_the_cpu_time() {
        let status = "Name:\ttaktlog\nVmPeak:\t  900 kB\nVmRSS:\t  2048 kB\nThreads:\t9\n";
        assert_eq!(parse_resident_bytes(status), Some(2 * 1_024 * 1_024));
        let stat = "4242 (yat sdb) S 1 4242 4242 0 -1 4194560 2405 0 0 0 250 50 0 0 20 0 9 0";
        assert_eq!(parse_cpu_milliseconds(stat), Some(3_000));
        assert_eq!(parse_resident_bytes("Name: x\n"), None);
        assert_eq!(parse_cpu_milliseconds("garbage"), None);
    }
}
