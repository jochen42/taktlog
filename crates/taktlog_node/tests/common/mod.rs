//! A cluster in one process. The nodes use TCP, and each connection goes through a proxy that
//! can cut, hold, or delay it.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow::util::pretty::pretty_format_batches;
use futures::future::try_join_all;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use taktlog_node::core::Error;
use taktlog_node::flush::buffer_content;
use taktlog_node::node::Node;
use taktlog_node::queries::Query;
use taktlog_node::settings::{Settings, Times};
use taktlog_node::wire::Secret;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fault {
    /// The connections close, and new ones fail.
    Cut,
    /// The connections stay open, and no byte arrives.
    Hold,
    Delay(Duration),
}

type Faults = HashMap<(u64, u64), Fault>;

/// The network between the nodes. A link has a direction: the node that connects, and the other.
#[derive(Clone)]
pub struct Network(Arc<watch::Sender<Faults>>, Arc<AtomicU64>);

impl Network {
    pub fn new() -> Self {
        Self(Arc::new(watch::Sender::new(Faults::new())), Arc::default())
    }

    pub fn set(&self, from: u64, to: u64, fault: Option<Fault>) {
        self.0.send_modify(|faults| {
            match fault {
                Some(fault) => faults.insert((from, to), fault),
                None => faults.remove(&(from, to)),
            };
        });
    }

    /// Changes all links from and to a node.
    pub fn isolate(&self, id: u64, fault: Option<Fault>) {
        for other in (1..=9).filter(|other| *other != id) {
            self.set(id, other, fault);
            self.set(other, id, fault);
        }
    }

    pub fn heal(&self) {
        self.0.send_replace(Faults::new());
    }

    /// The number of the connections that the nodes opened.
    pub fn opened(&self) -> u64 {
        self.1.load(Ordering::Relaxed)
    }

    /// Starts the proxy for one node. Returns its address.
    pub async fn proxy(&self, to: u64, target: String) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (faults, opened) = (self.0.subscribe(), Arc::clone(&self.1));
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                opened.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(connection(client, to, target.clone(), faults.clone()));
            }
        });
        address
    }
}

async fn connection(
    mut client: TcpStream,
    to: u64,
    target: String,
    faults: watch::Receiver<Faults>,
) -> std::io::Result<()> {
    // The mode, and the ID of the node that connects.
    let mut start = [0; 12];
    client.read_exact(&mut start).await?;
    let from = u64::from_be_bytes(start[4..].try_into().unwrap());
    let link = (from, to);
    if faults.borrow().get(&link) == Some(&Fault::Cut) {
        return Ok(());
    }
    let mut server = TcpStream::connect(target).await?;
    server.set_nodelay(true)?;
    client.set_nodelay(true)?;
    server.write_all(&start).await?;
    let (client_read, client_write) = client.into_split();
    let (server_read, server_write) = server.into_split();
    tokio::select! {
        r = pump(client_read, server_write, link, faults.clone()) => r,
        r = pump(server_read, client_write, link, faults) => r,
    }
}

async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    link: (u64, u64),
    mut faults: watch::Receiver<Faults>,
) -> std::io::Result<()> {
    let mut bytes = vec![0; 64 << 10];
    loop {
        let count = tokio::select! {
            count = from.read(&mut bytes) => count?,
            _ = faults.wait_for(|f| f.get(&link) == Some(&Fault::Cut)) => return Ok(()),
        };
        if count == 0 {
            return Ok(());
        }
        let _ = faults
            .wait_for(|f| f.get(&link) != Some(&Fault::Hold))
            .await;
        let fault = faults.borrow().get(&link).copied();
        match fault {
            Some(Fault::Cut) => return Ok(()),
            Some(Fault::Delay(time)) => tokio::time::sleep(time).await,
            _ => {}
        }
        to.write_all(&bytes[..count]).await?;
    }
}

/// The secret of all clusters in the tests.
pub fn secret() -> Secret {
    Secret::new("a secret with more than 32 characters").unwrap()
}

pub const TIMES: Times = Times {
    heartbeat: Duration::from_millis(50),
    election: Duration::from_millis(300),
    patience: Duration::from_secs(4),
    flush_age: Duration::from_secs(3600),
    grace: Duration::from_secs(1800),
    orphan_age: Duration::from_secs(24 * 3600),
    orphan_interval: Duration::from_secs(6 * 3600),
};

pub struct Cluster {
    pub network: Network,
    pub store: Arc<dyn ObjectStore>,
    pub dir: TempDir,
    pub settings: BTreeMap<u64, Settings>,
    /// The addresses of the proxies.
    pub addresses: BTreeMap<u64, String>,
    pub nodes: Vec<Node>,
}

fn free_address() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

impl Cluster {
    pub async fn start() -> Self {
        Self::start_with(|_| {}).await
    }

    pub async fn start_with(change: impl Fn(&mut Settings)) -> Self {
        Self::start_on(Arc::new(InMemory::new()), change).await
    }

    pub async fn start_on(store: Arc<dyn ObjectStore>, change: impl Fn(&mut Settings)) -> Self {
        let mut cluster = Self::prepared(store, change).await;
        // All nodes at the same time: they race to create the catalog.
        cluster.start_nodes(&[1, 2, 3]).await;
        cluster
    }

    /// A cluster whose nodes did not start.
    pub async fn prepared(store: Arc<dyn ObjectStore>, change: impl Fn(&mut Settings)) -> Self {
        // For example `RUST_LOG=openraft=info`.
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .try_init();
        let mut cluster = Self {
            network: Network::new(),
            store,
            dir: tempfile::tempdir().unwrap(),
            settings: BTreeMap::new(),
            addresses: BTreeMap::new(),
            nodes: Vec::new(),
        };
        for id in 1..=3 {
            cluster.prepare(id).await;
        }
        for settings in cluster.settings.values_mut() {
            settings.first_members = cluster.addresses.clone();
            change(settings);
        }
        cluster
    }

    /// Makes the settings and the proxy of a node.
    pub async fn prepare(&mut self, id: u64) {
        let dir = self.dir.path().join(id.to_string());
        let mut settings = Settings::new(id, "test", &free_address(), dir);
        settings.times = TIMES;
        settings.secret = Some(secret());
        // Most tests flush at an exact moment.
        settings.flush = false;
        let address = self.network.proxy(id, settings.listen.clone()).await;
        self.addresses.insert(id, address);
        self.settings.insert(id, settings);
    }

    pub async fn try_start(&self, id: u64) -> anyhow::Result<Node> {
        Node::start(self.settings[&id].clone(), Arc::clone(&self.store)).await
    }

    pub async fn start_nodes(&mut self, ids: &[u64]) {
        let nodes = try_join_all(ids.iter().map(|id| self.try_start(*id)));
        let nodes = nodes.await.unwrap();
        self.nodes.extend(nodes);
    }

    pub fn node(&self, id: u64) -> &Node {
        self.nodes.iter().find(|node| node.core.id == id).unwrap()
    }

    pub fn take(&mut self, id: u64) -> Node {
        let position = self.nodes.iter().position(|node| node.core.id == id);
        self.nodes.remove(position.unwrap())
    }

    pub async fn stop_all(&mut self) -> Vec<u64> {
        let mut ids = Vec::new();
        for node in self.nodes.drain(..) {
            ids.push(node.core.id);
            node.stop().await.unwrap();
        }
        ids
    }

    /// Waits for a leader that the most nodes agree on.
    pub async fn leader(&self) -> &Node {
        let start = Instant::now();
        loop {
            for node in self.nodes.iter().filter(|node| node.is_leader()) {
                if node.core.read_barrier().await.is_ok() && node.is_leader() {
                    return node;
                }
            }
            assert!(start.elapsed() < Duration::from_secs(20), "no leader");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub async fn follower(&self) -> &Node {
        let leader = self.leader().await.core.id;
        let node = self.nodes.iter().find(|node| node.core.id != leader);
        node.unwrap()
    }

    /// The result of a query. All nodes must have the same one.
    pub async fn sql(&self, query: &str) -> String {
        let mut results = Vec::new();
        for node in &self.nodes {
            // On the node itself: the leader sends a usual query to a follower.
            results.push(eventually(|| here(node, query)).await);
        }
        assert!(results.iter().all(|r| *r == results[0]), "{results:#?}");
        results.remove(0)
    }

    pub async fn assert_same_buffers(&self) {
        for node in &self.nodes {
            eventually(|| node.sql("db", "SELECT 1")).await;
        }
        let contents: Vec<_> = (self.nodes.iter())
            .map(|node| buffer_content(&node.core.shared, &node.catalog).unwrap())
            .collect();
        // No test with this check has a node that lost entries.
        assert!(
            self.nodes
                .iter()
                .all(|node| node.core.net.lost().is_empty())
        );
        assert!(contents.iter().all(|c| *c == contents[0]));
    }
}

/// Tries until a result comes, for at most 20 seconds.
pub async fn eventually<T, F>(mut attempt: impl FnMut() -> F) -> T
where
    F: Future<Output = anyhow::Result<T>>,
{
    let start = Instant::now();
    loop {
        match attempt().await {
            Ok(result) => return result,
            Err(error) => assert!(start.elapsed() < Duration::from_secs(20), "{error:?}"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub async fn here(node: &Node, query: &str) -> anyhow::Result<String> {
    let query = Query::sql("db", query);
    let rows = node.queries.here(query).await?.collect().await?;
    Ok(pretty_format_batches(&rows)?.to_string())
}

pub async fn text(node: &Node, query: &str) -> anyhow::Result<String> {
    Ok(pretty_format_batches(&node.sql("db", query).await?)?.to_string())
}

/// The one number that a query gives.
pub async fn number(node: &Node, query: &str) -> anyhow::Result<i64> {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;
    let batches = node.sql("db", query).await?;
    let column = batches[0].column(0).as_primitive::<Int64Type>();
    Ok(column.value(0))
}

/// The error of the log in the error of a write.
pub fn log_error(error: &anyhow::Error) -> &Error {
    let found = error.chain().find_map(|e| e.downcast_ref::<Error>());
    found.unwrap_or_else(|| panic!("{error:?}"))
}
