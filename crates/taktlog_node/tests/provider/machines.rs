//! Machines, one for each node. An agent on each one starts the node, sends the signals, and changes the
//! firewall.

use std::net::SocketAddr;

use serde_json::json;

use super::Provider;
use crate::common::Fault;
use crate::machines::{Fleet, objects, port};
use crate::processes::{Nodes, environment};

pub struct Machines(Fleet, Nodes);

impl Machines {
    pub fn start(fleet: Fleet, limits: &str, nodes: Nodes) -> Self {
        let mut machines = Self(fleet, nodes);
        for node in 0..nodes.all() {
            Provider::start(&mut machines, node, limits, 1);
        }
        let agents = machines.0.agents.iter();
        let between: Vec<_> = agents.map(|agent| port(*agent, 2)).collect();
        nodes.complete(&machines.addresses(), &between);
        machines
    }
}

impl Provider for Machines {
    fn addresses(&self) -> Vec<SocketAddr> {
        self.0.agents.iter().map(|agent| port(*agent, 1)).collect()
    }

    fn start(&mut self, node: usize, limits: &str, format: u8) {
        let agents = &self.0.agents;
        let mut arguments = vec![(node + 1).to_string(), "{dir}".into()];
        arguments.push(port(agents[node], 1).to_string());
        arguments.extend(agents.iter().map(|agent| port(*agent, 2).to_string()));
        let mut variables = environment(limits, format, &self.0.bucket);
        // The default times of the product: these machines have a real network.
        variables.push(("TAKTLOG_TEST_TIMES", "default".into()));
        variables.push(("RUST_LOG", "warn".into()));
        variables.push(("TAKTLOG_TEST_VOTERS", self.1.voters.to_string()));
        let variables = (variables.into_iter())
            .map(|(name, value)| (name.to_string(), json!(value)))
            .collect();
        let program = "taktlog-test-node";
        (self.0).start(node, program, &arguments, &variables, &Default::default());
    }

    fn signal(&mut self, node: usize, signal: &str) {
        self.0.signal(node, signal);
    }

    fn wait(&mut self, node: usize) -> String {
        self.0.wait(node)
    }

    fn ended(&mut self, node: usize) -> Option<String> {
        self.0.ended(node)
    }

    fn isolate(&mut self, node: usize, fault: Fault) {
        let fault = match fault {
            Fault::Cut => "cut",
            Fault::Hold => "hold",
            fault => panic!("no rule for {fault:?}"),
        };
        self.0.isolate(node, fault);
    }

    fn heal(&mut self) {
        self.0.heal();
    }

    fn permit_bucket(&mut self, permit: bool) {
        self.0.permit_bucket(permit);
    }

    fn files(&mut self) -> usize {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let objects = runtime.block_on(objects(&self.0.bucket));
        let files = objects.iter().filter(|(name, _)| name.starts_with("data/"));
        files.count()
    }
}
