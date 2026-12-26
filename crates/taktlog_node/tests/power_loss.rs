//! Three machines that stop without a shutdown while clients write.
//!
//! `tests/machines/agent.py` runs on each machine. The variable `POWER_LOSS_MACHINES` has the
//! address of each agent. The node uses the next two ports.
//!
//! In a cluster, one node can hide what a different node lost. Thus the first test uses each
//! machine alone: a confirmed row is there only if the disk of this machine has it.

mod machines;
mod ports;
mod processes;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use machines::{agent, port};
use processes::{Call, result, send};
use serde_json::{Value, json};

const WRITERS: usize = 6;

fn rounds(default: usize) -> usize {
    let rounds = std::env::var("POWER_LOSS_ROUNDS").ok();
    rounds.map_or(default, |rounds| rounds.parse().unwrap())
}

fn machines() -> Vec<SocketAddr> {
    machines::parse(&std::env::var("POWER_LOSS_MACHINES").expect("POWER_LOSS_MACHINES"))
}

fn call(machine: SocketAddr, call: &Call, wait: u64) -> Result<String, String> {
    let stream = send(port(machine, 1), call)?;
    (stream.set_read_timeout(Some(Duration::from_secs(wait)))).map_err(|e| e.to_string())?;
    match call {
        Call::Write(_) => result::<Result<(), String>>(stream)?.map(|()| String::new()),
        _ => result::<Result<String, String>>(stream)?,
    }
}

/// Nodes that belong to one cluster, and the rows that clients write there.
struct Group {
    machines: Vec<SocketAddr>,
    /// The newest confirmed row of each writer. It wrote each row from 1 to this one.
    confirmed: [AtomicI64; WRITERS],
}

impl Group {
    fn start(machines: &[SocketAddr], directory: &str, sync: bool) -> Self {
        let nodes: Vec<_> = machines.iter().map(|m| port(*m, 2).to_string()).collect();
        for (i, machine) in machines.iter().enumerate() {
            let mut arguments = vec![(i + 1).to_string(), "{dir}".into()];
            arguments.push(port(*machine, 1).to_string());
            arguments.extend(nodes.clone());
            let config = json!({
                "directory": directory, "sync": sync, "program": "taktlog-test-node",
                "arguments": arguments,
                "environment": {"TAKTLOG_TEST_SNAPSHOT_MIB": "4", "RUST_LOG": "warn"},
            });
            agent(*machine, "/start", &config).unwrap();
        }
        Self {
            machines: machines.to_vec(),
            confirmed: Default::default(),
        }
    }

    fn write(&self, writer: usize, stop: &AtomicBool) {
        let mut machine = writer;
        for row in self.confirmed[writer].load(Ordering::SeqCst) + 1.. {
            // Entries with different sizes.
            let text = "x".repeat((row as usize * 37 + writer) % 900);
            let line = format!("w,k={writer} v={row}i,s=\"{text}\" {row}");
            loop {
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                let node = self.machines[machine % self.machines.len()];
                if call(node, &Call::Write(line.clone()), 3).is_ok() {
                    break;
                }
                machine += 1;
                thread::sleep(Duration::from_millis(20));
            }
            self.confirmed[writer].store(row, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(2));
        }
    }

    /// Reads all rows on each node.
    fn check(&self) -> Result<(), String> {
        for machine in &self.machines {
            for (writer, confirmed) in self.confirmed.iter().enumerate() {
                let query = format!("SELECT count(*), max(v), sum(v) FROM w WHERE k = '{writer}'");
                let query = Call::Here(query);
                let start = Instant::now();
                let text = loop {
                    match call(*machine, &query, 20) {
                        Ok(text) => break text,
                        Err(error) if start.elapsed() > Duration::from_secs(60) => {
                            return Err(format!("{machine} does not answer: {error}"));
                        }
                        Err(_) => thread::sleep(Duration::from_millis(100)),
                    }
                };
                let row = text.lines().nth(3).ok_or("no row")?;
                let numbers = row.split('|').filter_map(|part| part.trim().parse().ok());
                let numbers: Vec<i64> = numbers.collect();
                let confirmed = confirmed.load(Ordering::SeqCst);
                // A row without a confirmation can be there, but only the newest one.
                let complete = |last: i64| numbers == [last, last, last * (last + 1) / 2];
                if !complete(confirmed) && !complete(confirmed + 1) {
                    return Err(format!(
                        "{machine} lost rows of the writer {writer}: {confirmed} confirmed, \
                         and it has count, max, sum = {numbers:?}"
                    ));
                }
            }
        }
        Ok(())
    }
}

fn status(machine: SocketAddr) -> Result<Value, String> {
    agent(machine, "/status", &Value::Null)
}

fn boot(machine: SocketAddr) -> String {
    status(machine).unwrap()["boot"].to_string()
}

/// How the machines stop: each one with its delay in seconds, or by somebody else.
enum Crash {
    Agents(Vec<(SocketAddr, f64)>),
    Outside,
}

/// Stops machines while the clients write, and waits until they are back.
fn crash(groups: &[Group], round: usize, crash: &Crash) -> Result<(), String> {
    let all: Vec<SocketAddr> = groups.iter().flat_map(|g| g.machines.clone()).collect();
    let stopped: Vec<SocketAddr> = match crash {
        Crash::Agents(machines) => machines.iter().map(|(machine, _)| *machine).collect(),
        Crash::Outside => all.clone(),
    };
    let before: Vec<_> = stopped.iter().map(|m| boot(*m)).collect();
    let stop = AtomicBool::new(false);
    let start = Instant::now();
    let written = || -> i64 {
        let confirmed = groups.iter().flat_map(|g| &g.confirmed);
        confirmed.map(|c| c.load(Ordering::SeqCst)).sum()
    };
    let (first, mut at_crash) = (written(), 0);
    thread::scope(|scope| {
        for group in groups {
            for writer in 0..WRITERS {
                let stop = &stop;
                scope.spawn(move || group.write(writer, stop));
            }
        }
        // Different points in the work of the node.
        thread::sleep(Duration::from_millis(4000 + (round as u64 * 1700) % 4000));
        match crash {
            Crash::Agents(machines) => {
                at_crash = written();
                for (machine, delay) in machines {
                    agent(*machine, "/crash", &json!(1.0 + delay)).unwrap();
                }
            }
            Crash::Outside => println!("ready: stop all machines now"),
        }
        let back = |(machine, before): (&SocketAddr, &String)| {
            let now = status(*machine).map(|status| status["boot"].to_string());
            now.is_ok_and(|now| now != *before)
        };
        let limit = Duration::from_secs(600);
        while !stopped.iter().zip(&before).all(back) && start.elapsed() < limit {
            thread::sleep(Duration::from_millis(200));
        }
        // The nodes work again: the clients write after the old rows.
        thread::sleep(Duration::from_secs(4));
        stop.store(true, Ordering::SeqCst);
    });
    if start.elapsed() > Duration::from_secs(600) {
        return Err("a machine did not come back".into());
    }
    let markers: Vec<_> = (stopped.iter())
        .map(|m| status(*m).unwrap()["markers"].to_string())
        .collect();
    println!(
        "round {round}: {} machines stopped, {} rows before and {} rows in total, \
         files with and without a sync: {}, {:?}",
        stopped.len(),
        at_crash - first,
        written() - first,
        markers.join(" "),
        start.elapsed()
    );
    if let Crash::Agents(_) = crash {
        assert!(
            markers.iter().all(|m| m.starts_with("[true")),
            "{markers:?}"
        );
    }
    Ok(())
}

fn directory(name: &str) -> String {
    let time = std::time::UNIX_EPOCH.elapsed().unwrap();
    format!("{name}-{}", time.as_millis())
}

fn all_at_once(machines: &[SocketAddr]) -> Crash {
    Crash::Agents(machines.iter().map(|m| (*m, 0.0)).collect())
}

/// Each machine is a cluster of one node.
#[test]
#[ignore = "needs machines"]
fn each_disk_keeps_the_confirmed_rows() {
    let machines = machines();
    let name = directory("alone");
    let groups: Vec<_> = (machines.iter())
        .map(|m| Group::start(&[*m], &name, true))
        .collect();
    for round in 1..=rounds(12) {
        crash(&groups, round, &all_at_once(&machines)).unwrap();
        for group in &groups {
            group.check().unwrap();
        }
    }
}

#[test]
#[ignore = "needs machines"]
fn the_cluster_keeps_the_confirmed_rows() {
    let machines = machines();
    let groups = [Group::start(&machines, &directory("cluster"), true)];
    for round in 1..=rounds(12) {
        let leader = (machines.iter()).find(|m| {
            let stream = send(port(**m, 1), &Call::IsLeader);
            stream.and_then(result::<bool>).unwrap_or(false)
        });
        let leader = *leader.unwrap_or(&machines[0]);
        let mut others = machines.iter().filter(|m| **m != leader);
        let how = match round % 3 {
            1 => all_at_once(&machines),
            2 => Crash::Agents(vec![(leader, 0.0)]),
            // The majority is gone, and a node is back at a different time.
            _ => Crash::Agents(vec![(leader, 0.0), (*others.next().unwrap(), 2.0)]),
        };
        crash(&groups, round, &how).unwrap();
        groups[0].check().unwrap();
    }
}

/// Somebody stops the machines from the outside, for example with the reset of the cloud.
#[test]
#[ignore = "needs machines"]
fn a_reset_from_the_outside_loses_no_confirmed_row() {
    let machines = machines();
    let groups = [Group::start(&machines, &directory("outside"), true)];
    for round in 1..=rounds(3) {
        crash(&groups, round, &Crash::Outside).unwrap();
        groups[0].check().unwrap();
        println!("round {round}: all rows are there");
    }
}

/// The proof that the other tests can find an error: without a sync, rows are lost.
#[test]
#[ignore = "needs machines"]
fn without_a_sync_the_test_finds_lost_rows() {
    let machines = machines();
    let mut lost = 0;
    for round in 1..=rounds(3) {
        let name = directory("no-sync");
        let groups: Vec<_> = (machines.iter())
            .map(|m| Group::start(&[*m], &name, false))
            .collect();
        crash(&groups, round, &all_at_once(&machines)).unwrap();
        for group in &groups {
            if let Err(error) = group.check() {
                println!("{error}");
                lost += 1;
            }
        }
    }
    assert!(lost > 0, "the test cannot find an error");
}
