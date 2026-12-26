//! Processes on this computer. The network between them is a proxy, and the bucket is a
//! directory.

use std::net::SocketAddr;
use std::path::Path;

use tokio::runtime::Runtime;

use super::Provider;
use crate::common::{Fault, Network};
use crate::machines::permit_directory;
use crate::processes::{Cluster, Nodes, free_addresses, start_format};

pub struct Local {
    cluster: Cluster,
    /// The proxies between the nodes, and their threads.
    network: Option<(Network, Runtime)>,
}

impl Local {
    pub fn start(limits: &str, faults: bool, nodes: Nodes) -> Self {
        let count = nodes.all();
        if !faults {
            return Self {
                cluster: Cluster::start_at(free_addresses(2 * count), limits, nodes),
                network: None,
            };
        }
        let runtime = Runtime::new().unwrap();
        let network = Network::new();
        // The addresses at which the nodes listen. The other nodes use the address of a proxy.
        let free = free_addresses(2 * count);
        let mut addresses = free[..count].to_vec();
        for (id, address) in (1..).zip(&free[count..]) {
            let proxy = runtime.block_on(network.proxy(id, address.to_string()));
            addresses.push(proxy.parse().unwrap());
        }
        addresses.extend(&free[count..]);
        Self {
            cluster: Cluster::start_at(addresses, limits, nodes),
            network: Some((network, runtime)),
        }
    }
}

impl Local {
    fn network(&self) -> &Network {
        &self.network.as_ref().expect("no proxy is there").0
    }
}

fn count_files(dir: &Path) -> usize {
    let entries = std::fs::read_dir(dir).unwrap().map(Result::unwrap);
    let count = |entry: std::fs::DirEntry| match entry.file_type().unwrap().is_dir() {
        true => count_files(&entry.path()),
        false => 1,
    };
    entries.map(count).sum()
}

impl Provider for Local {
    fn addresses(&self) -> Vec<SocketAddr> {
        self.cluster.addresses[..self.cluster.nodes.all()].to_vec()
    }

    fn start(&mut self, node: usize, limits: &str, format: u8) {
        let (dir, addresses) = (self.cluster.dir.path(), &self.cluster.addresses);
        self.cluster.processes[node] =
            start_format(node, dir, addresses, limits, format, self.cluster.nodes);
    }

    fn signal(&mut self, node: usize, signal: &str) {
        self.cluster.signal(node, signal);
    }

    fn wait(&mut self, node: usize) -> String {
        let status = self.cluster.processes[node].wait().unwrap();
        status
            .code()
            .map_or(status.to_string(), |code| code.to_string())
    }

    fn ended(&mut self, node: usize) -> Option<String> {
        let status = self.cluster.processes[node].try_wait().unwrap();
        status.map(|status| status.to_string())
    }

    fn isolate(&mut self, node: usize, fault: Fault) {
        self.network().isolate(node as u64 + 1, Some(fault));
    }

    fn heal(&mut self) {
        self.network().heal();
    }

    fn permit_bucket(&mut self, permit: bool) {
        permit_directory(&self.cluster.dir.path().join("bucket"), permit);
    }

    fn files(&mut self) -> usize {
        count_files(&self.cluster.dir.path().join("bucket/data"))
    }
}
