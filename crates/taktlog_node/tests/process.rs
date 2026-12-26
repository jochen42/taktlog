//! Three processes with TCP. A test can stop a process, continue it, or kill it.

mod ports;
mod processes;

use std::thread;
use std::time::{Duration, Instant};

use processes::{Call, Cluster, call, result, send, start};

/// The value of the one key in the text of a result.
fn value(text: &str) -> i64 {
    let digits: String = text.chars().filter(char::is_ascii_digit).collect();
    digits.parse().unwrap()
}

#[test]
fn a_leader_that_continues_after_a_pause_gives_no_old_value() {
    let cluster = Cluster::start();
    let query = Call::Sql("SELECT v FROM n".into());
    let (mut new, mut errors) = (0, 0);
    for round in 1..=8_i64 {
        let leader = cluster.leader();
        let old_value = round * 10;
        cluster.write_until_confirmed(leader, old_value);
        cluster.signal(leader, "-STOP");
        // The other nodes elect a leader, and confirm a new value.
        cluster.write_until_confirmed((leader + 1) % 3, old_value + 1);

        // The queries wait in the socket of the stopped process. Answers of the other nodes to
        // its last heartbeats wait there too. The process still thinks that it is the leader.
        let queries: Vec<_> = (0..4)
            .map(|_| send(cluster.addresses[leader], &query).unwrap())
            .collect();
        cluster.signal(leader, "-CONT");
        for query in queries {
            match result::<Result<String, String>>(query).unwrap() {
                Ok(text) => {
                    assert_eq!(value(&text), old_value + 1, "round {round}: an old value");
                    new += 1;
                }
                Err(_) => errors += 1,
            }
        }
    }
    println!("{new} new values, {errors} errors, no old value");
    assert!(new > 0);
}

#[test]
fn a_kill_of_the_leader_and_of_all_nodes_loses_no_confirmed_value() {
    let mut cluster = Cluster::start();
    let query = Call::Sql("SELECT v FROM n".into());
    for round in 1..=3_i64 {
        let leader = cluster.leader();
        for i in 0..20 {
            cluster.write_until_confirmed((leader + 1) % 3, round * 100 + i);
        }
        // The leader in the first rounds, and then all nodes at the same time.
        let killed = if round < 3 {
            vec![leader]
        } else {
            vec![0, 1, 2]
        };
        for node in &killed {
            cluster.signal(*node, "-KILL");
        }
        for node in killed {
            cluster.processes[node].wait().unwrap();
            cluster.processes[node] = start(node, cluster.dir.path(), &cluster.addresses, "");
        }
        for address in &cluster.addresses[..3] {
            let start = Instant::now();
            loop {
                match call::<Result<String, String>>(*address, &query).flatten() {
                    Ok(text) => {
                        assert_eq!(value(&text), round * 100 + 19);
                        break;
                    }
                    Err(error) => assert!(start.elapsed() < Duration::from_secs(20), "{error}"),
                }
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
}
