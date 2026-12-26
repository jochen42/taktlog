//! Three or more nodes in their own processes. Their bucket is a directory.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;

/// The same type is in `src/bin/test_node.rs`.
#[derive(Serialize, Deserialize)]
pub enum Call {
    IsLeader,
    Write(String),
    Sql(String),
    /// Runs the query on this node, also if it is the leader.
    Here(String),
    Status,
    /// The same ID in each attempt.
    WriteAs(u128, String),
    /// Moves the oldest generation into files. The answer has the number of the files.
    Flush,
    /// A table, and as `Here`, but the first read of a file of the table waits for this number of
    /// milliseconds. The answer also says if a read waited.
    Slow(String, String, u64),
    /// The ID, and the address for the other nodes.
    AddQueryNode(u64, String),
}

/// The nodes of a cluster. The ones that only answer queries come last.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Nodes {
    pub voters: usize,
    #[serde(default)]
    pub queries: usize,
}

impl Default for Nodes {
    fn default() -> Self {
        Self {
            voters: 3,
            queries: 0,
        }
    }
}

impl Nodes {
    pub fn all(self) -> usize {
        self.voters + self.queries
    }

    /// Waits until each node confirms a write. Before that, it adds the nodes for queries.
    /// `calls`: the addresses for the test. `nodes`: the ones for the other nodes.
    pub fn complete(self, calls: &[SocketAddr], nodes: &[SocketAddr]) {
        for address in &calls[..self.voters] {
            write_until_confirmed(*address, 0);
        }
        for node in self.voters..self.all() {
            let add = Call::AddQueryNode(node as u64 + 1, nodes[node].to_string());
            let start = Instant::now();
            while let Err(error) = call::<Result<(), String>>(calls[0], &add).flatten() {
                assert!(start.elapsed() < Duration::from_secs(60), "{error}");
                thread::sleep(Duration::from_millis(100));
            }
            write_until_confirmed(calls[node], 0);
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Status {
    pub term: u64,
    pub running: usize,
    pub started: u64,
    pub memory: Option<u64>,
    /// The generations that are in files.
    pub flushed: u64,
    pub files: usize,
    pub trash: usize,
    /// The merges that this node committed since its start, and the files that it deleted.
    pub merges: u64,
    pub deleted: u64,
    /// The format that the cluster uses.
    pub format: u8,
}

pub struct Cluster {
    pub nodes: Nodes,
    pub dir: TempDir,
    /// The addresses for the calls of the test, then the ones for the nodes, and then the ones at
    /// which the nodes listen, if a proxy is between them.
    pub addresses: Vec<SocketAddr>,
    pub processes: Vec<Child>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for process in &mut self.processes {
            let _ = process.kill();
            let _ = process.wait();
        }
    }
}

/// The settings of a test node. `limits`: the limits for the test node, or an empty text, or
/// `flush:` and the age in milliseconds at which the leader flushes, and `:` and the time until it
/// deletes a file, and `:` and the threads for queries. `format`: the newest format that the node can read, as a different build has it.
/// `bucket`: a directory, or `gs://`, the name of a bucket, and a path in it.
pub fn environment(limits: &str, format: u8, bucket: &str) -> Vec<(&'static str, String)> {
    let (limits, flush) = match limits.strip_prefix("flush:") {
        Some(flush) => ("", flush),
        None => (limits, ""),
    };
    let mut flush = flush.split(':');
    let mut next = || flush.next().unwrap_or_default().to_string();
    let (flush, grace, threads) = (next(), next(), next());
    vec![
        ("TAKTLOG_TEST_LIMITS", limits.into()),
        ("TAKTLOG_TEST_FLUSH_MS", flush),
        ("TAKTLOG_TEST_GRACE_MS", grace),
        ("TAKTLOG_TEST_QUERY_THREADS", threads),
        ("TAKTLOG_TEST_FORMAT", format.to_string()),
        ("TAKTLOG_TEST_BUCKET", bucket.into()),
    ]
}

/// Starts a node as [`start_format`], with the format 1.
pub fn start(id: usize, dir: &Path, addresses: &[SocketAddr], limits: &str) -> Child {
    start_format(id, dir, addresses, limits, 1, Nodes::default())
}

pub fn start_format(
    id: usize,
    dir: &Path,
    addresses: &[SocketAddr],
    limits: &str,
    format: u8,
    nodes: Nodes,
) -> Child {
    let count = nodes.all();
    let (dir, bucket) = (dir.join(id.to_string()), dir.join("bucket"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(&bucket).unwrap();
    let listen = addresses
        .get(2 * count + id)
        .unwrap_or(&addresses[count + id]);
    // A different build of the node, for example one with a fault that the tests must find.
    let build = std::env::var("TAKTLOG_TEST_NODE");
    let build = build.unwrap_or_else(|_| env!("CARGO_BIN_EXE_taktlog-test-node").into());
    Command::new(build)
        .arg((id + 1).to_string())
        .arg(dir)
        .arg(addresses[id].to_string())
        .args(
            addresses[count..2 * count]
                .iter()
                .map(SocketAddr::to_string),
        )
        .envs(environment(limits, format, bucket.to_str().unwrap()))
        .env("TAKTLOG_TEST_LISTEN", listen.to_string())
        .env("TAKTLOG_TEST_VOTERS", nodes.voters.to_string())
        .stdout(Stdio::null())
        .spawn()
        .unwrap()
}

/// Waits for the leader. `addresses`: the ones for the calls of the test.
pub fn leader(addresses: &[SocketAddr]) -> usize {
    let start = Instant::now();
    loop {
        let is_leader = |node: &usize| call(addresses[*node], &Call::IsLeader);
        if let Some(leader) = (0..addresses.len()).find(|node| is_leader(node).unwrap_or(false)) {
            return leader;
        }
        assert!(start.elapsed() < Duration::from_secs(20), "no leader");
        thread::sleep(Duration::from_millis(20));
    }
}

/// Writes the value of the one key.
pub fn write(address: SocketAddr, value: i64) -> Result<(), String> {
    call(address, &Call::Write(format!("n,k=0 v={value}i 0")))?
}

pub fn write_until_confirmed(address: SocketAddr, value: i64) {
    let start = Instant::now();
    while let Err(error) = write(address, value) {
        assert!(start.elapsed() < Duration::from_secs(60), "{error}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// Addresses of this computer that nobody uses.
pub fn free_addresses(count: usize) -> Vec<SocketAddr> {
    let bind = |_| TcpListener::bind("127.0.0.1:0").unwrap();
    let listeners: Vec<_> = (0..count).map(bind).collect();
    listeners.iter().map(|l| l.local_addr().unwrap()).collect()
}

impl Cluster {
    pub fn start() -> Self {
        Self::start_with_limits("")
    }

    /// The limits for the test node, or an empty text.
    pub fn start_with_limits(limits: &str) -> Self {
        let nodes = Nodes::default();
        Self::start_at(free_addresses(2 * nodes.all()), limits, nodes)
    }

    pub fn start_at(addresses: Vec<SocketAddr>, limits: &str, nodes: Nodes) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let count = nodes.all();
        let processes = (0..count)
            .map(|id| start_format(id, dir.path(), &addresses, limits, 1, nodes))
            .collect();
        let cluster = Self {
            nodes,
            dir,
            addresses,
            processes,
        };
        nodes.complete(&cluster.addresses[..count], &cluster.addresses[count..]);
        cluster
    }

    pub fn signal(&self, node: usize, signal: &str) {
        let id = self.processes[node].id().to_string();
        assert!(
            Command::new("kill")
                .args([signal, &id])
                .status()
                .unwrap()
                .success()
        );
    }

    pub fn leader(&self) -> usize {
        leader(&self.addresses[..self.nodes.all()])
    }

    /// Writes the value of the one key.
    pub fn write(&self, node: usize, value: i64) -> Result<(), String> {
        write(self.addresses[node], value)
    }

    pub fn write_until_confirmed(&self, node: usize, value: i64) {
        write_until_confirmed(self.addresses[node], value);
    }
}

/// Sends a call. The result comes later: the process can be stopped now.
pub fn send(address: SocketAddr, call: &Call) -> Result<TcpStream, String> {
    let connected = TcpStream::connect_timeout(&address, Duration::from_secs(2));
    let mut stream = connected.map_err(|e| e.to_string())?;
    // While no process listens at a local port, the system can connect the socket to itself. Then
    // the client reads its own call as the answer.
    if stream.local_addr().ok() == Some(address) {
        return Err("Connection refused: the socket has its own address".into());
    }
    (stream.set_read_timeout(Some(Duration::from_secs(20)))).map_err(|e| e.to_string())?;
    let bytes = bitcode::serialize(call).map_err(|e| e.to_string())?;
    let length = (bytes.len() as u32).to_be_bytes();
    (stream.write_all(&[&length, &bytes[..]].concat())).map_err(|e| e.to_string())?;
    Ok(stream)
}

pub fn result<T: DeserializeOwned>(mut stream: TcpStream) -> Result<T, String> {
    let mut length = [0; 4];
    (stream.read_exact(&mut length)).map_err(|e| e.to_string())?;
    let mut bytes = vec![0; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut bytes).map_err(|e| e.to_string())?;
    bitcode::deserialize(&bytes).map_err(|e| e.to_string())
}

pub fn call<T: DeserializeOwned>(address: SocketAddr, call: &Call) -> Result<T, String> {
    result(send(address, call)?)
}

pub fn call_within<T: DeserializeOwned>(
    address: SocketAddr,
    call: &Call,
    time: Duration,
) -> Result<T, String> {
    let stream = send(address, call)?;
    (stream.set_read_timeout(Some(time))).map_err(|e| e.to_string())?;
    result(stream)
}
