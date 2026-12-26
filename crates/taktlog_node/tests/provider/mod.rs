//! The places where the nodes of a test run.
//!
//! `TAKTLOG_PROVIDER` selects one:
//!
//! - `local` (or not set): three processes on this computer.
//! - `machines`: three machines with `tests/machines/agent.py`. `TAKTLOG_MACHINES` has the addresses
//!   of the agents, and `TAKTLOG_TEST_BUCKET` the bucket.
//! - `agents`: three agents on this computer, without faults of the network. This tests the way
//!   to the machines.
//! - `gcp`: makes machines and a bucket, runs the tests there with the provider `machines`,
//!   and deletes everything. See [`gcp`].

#![allow(dead_code)]

pub mod gcp;
mod local;
mod machines;

use std::net::SocketAddr;

pub use machines::Machines;

use crate::common::Fault;
use crate::machines::Fleet;
use crate::processes::Nodes;

/// The nodes of a cluster, and what a schedule of faults does to them.
pub trait Provider {
    /// The addresses for the calls of the test.
    fn addresses(&self) -> Vec<SocketAddr>;
    /// Starts a node on its old disk. `limits` and `format`: see `processes::environment`.
    fn start(&mut self, node: usize, limits: &str, format: u8);
    /// `-KILL`, `-TERM`, `-STOP`, or `-CONT`.
    fn signal(&mut self, node: usize, signal: &str);
    /// Waits for the end of the process. `0`: it ended without an error.
    fn wait(&mut self, node: usize) -> String;
    /// How the process ended, if it does not run.
    fn ended(&mut self, node: usize) -> Option<String>;
    /// Stops the connections between this node and the other nodes.
    fn isolate(&mut self, node: usize, fault: Fault);
    fn heal(&mut self);
    /// `false`: no node can use the bucket.
    fn permit_bucket(&mut self, permit: bool);
    /// The number of the Parquet files in the bucket.
    fn files(&mut self) -> usize;
}

pub fn name() -> String {
    std::env::var("TAKTLOG_PROVIDER").unwrap_or_else(|_| "local".into())
}

/// Starts the nodes on this computer.
pub fn local(limits: &str, nodes: Nodes) -> Box<dyn Provider> {
    Box::new(local::Local::start(limits, true, nodes))
}

fn machines(limits: &str, nodes: Nodes) -> Option<Box<dyn Provider>> {
    let fleet = Fleet::selected(env!("CARGO_BIN_EXE_taktlog-test-node"), nodes.all())?;
    Some(Box::new(Machines::start(fleet, limits, nodes)))
}

/// Starts the nodes at the place that `TAKTLOG_PROVIDER` selects.
pub fn selected(limits: &str, nodes: Nodes) -> Box<dyn Provider> {
    machines(limits, nodes).unwrap_or_else(|| local(limits, nodes))
}

/// As [`selected`], but with three nodes, and the local nodes have no proxy between them, and no faults of the network.
/// For a test that measures times.
pub fn direct(limits: &str) -> Box<dyn Provider> {
    let nodes = Nodes::default();
    machines(limits, nodes).unwrap_or_else(|| Box::new(local::Local::start(limits, false, nodes)))
}
