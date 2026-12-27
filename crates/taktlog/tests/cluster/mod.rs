//! Three processes of the real binary, and a bucket in a directory. The tests use HTTP and
//! FlightSQL, as a client does.
//!
//! With `TAKTLOG_PROVIDER=machines` or `agents`, the processes run on three machines, as the ones of
//! `taktlog_node/tests/provider`. The command line always runs here. The machines have one cluster at
//! a time: use `--test-threads=1`.
#![allow(dead_code)]

#[path = "../../../taktlog_node/tests/machines/mod.rs"]
mod machines;
#[path = "../../../taktlog_node/tests/ports/mod.rs"]
mod ports;

use std::fs::File;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use arrow::util::pretty::pretty_format_batches;
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::TryStreamExt;
use machines::Fleet;
use reqwest::{Client, Method, RequestBuilder, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::time::sleep;
use tonic::transport::Channel;

pub const SECRET: &str = "a secret with more than 32 characters";
pub const DB: &str = "db";

pub type Answer<T> = Result<T, String>;

pub struct Cluster {
    /// The files of the test. Local nodes use them, and other machines get a copy at the start.
    pub dir: TempDir,
    /// The other machines, if the nodes do not run here.
    fleet: Option<Fleet>,
    /// The addresses of the API, and the ones for the nodes.
    pub api: Vec<SocketAddr>,
    pub nodes: Vec<SocketAddr>,
    processes: Vec<Option<Child>>,
    pub token: String,
    pub client: Client,
    /// More flags for each node.
    pub flags: Vec<String>,
    /// The path in the bucket.
    pub prefix: Option<String>,
    /// The nodes start this program. An upgrade changes it. On other machines, the program with
    /// this file name.
    pub program: PathBuf,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for process in self.processes.iter_mut().flatten() {
            let _ = process.kill();
            let _ = process.wait();
        }
    }
}

fn size(dir: &Path) -> u64 {
    let entries = std::fs::read_dir(dir).unwrap().map(Result::unwrap);
    let size = |entry: std::fs::DirEntry| match entry.metadata() {
        Ok(data) if data.is_dir() => size(&entry.path()),
        Ok(data) => data.len(),
        Err(_) => 0,
    };
    entries.map(size).sum()
}

/// The program of the tests: this build, or the one at the path in `TAKTLOG_PROGRAM`, for example
/// the binary of a release.
pub fn program() -> String {
    let Ok(path) = std::env::var("TAKTLOG_PROGRAM") else {
        return env!("CARGO_BIN_EXE_taktlog").into();
    };
    assert!(Path::new(&path).is_file(), "no program at {path:?}");
    path
}

pub fn taktlog(args: &[&str]) -> Output {
    let mut command = Command::new(program());
    command.args(args).output().unwrap()
}

/// A client without TLS.
fn http_client() -> Client {
    // reqwest needs it, also without TLS.
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    Client::new()
}

/// Runs a command that must succeed. Returns its output.
pub fn run(args: &[&str]) -> String {
    let output = taktlog(args);
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{args:?}: {error}");
    String::from_utf8(output.stdout).unwrap()
}

pub async fn until<T>(mut attempt: impl AsyncFnMut() -> Answer<T>) -> T {
    let start = Instant::now();
    loop {
        match attempt().await {
            Ok(result) => return result,
            Err(error) => assert!(start.elapsed() < Duration::from_secs(40), "{error}"),
        }
        sleep(Duration::from_millis(20)).await;
    }
}

pub async fn text(request: RequestBuilder) -> Answer<String> {
    let request = request.timeout(Duration::from_secs(15));
    let response = request.send().await.map_err(|e| format!("{e:?}"))?;
    let status = response.status();
    let text = response.text().await.map_err(|e| format!("{e:?}"))?;
    match status.is_success() {
        true => Ok(text),
        false => Err(format!("{status}: {text}")),
    }
}

impl Cluster {
    /// Makes the files and the addresses at the place that `TAKTLOG_PROVIDER` selects. No node runs.
    pub fn new(flags: &[&str]) -> Self {
        Self::new_at(Fleet::selected(&program(), 3), flags)
    }

    /// With three agents on this computer.
    pub fn with_agents(flags: &[&str]) -> Self {
        let fleet = Fleet::on_this_computer(&program(), 3);
        Self::new_at(Some(fleet), flags)
    }

    fn new_at(fleet: Option<Fleet>, flags: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut api = ports::free_addresses(6);
        if let Some(fleet) = &fleet {
            let port = |add| (fleet.agents.iter()).map(move |agent| machines::port(*agent, add));
            api = port(1).chain(port(2)).collect();
        }
        let nodes = api.split_off(3);
        std::fs::create_dir(dir.path().join("bucket")).unwrap();
        std::fs::write(dir.path().join("secret"), SECRET).unwrap();
        let file = dir.path().join("token");
        run(&[
            "create",
            "token",
            "--admin",
            "--offline",
            "--output-file",
            file.to_str().unwrap(),
        ]);
        let content: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        Self {
            dir,
            fleet,
            api,
            nodes,
            processes: vec![None, None, None],
            token: content["token"].as_str().unwrap().to_string(),
            client: http_client(),
            flags: flags.iter().map(ToString::to_string).collect(),
            prefix: None,
            program: program().into(),
        }
    }

    pub async fn start(flags: &[&str]) -> Self {
        let mut cluster = Self::new(flags);
        cluster.start_all().await;
        cluster
    }

    pub async fn start_all(&mut self) {
        for node in 0..3 {
            self.start_node(node);
        }
        for node in 0..3 {
            self.ready(node).await;
        }
    }

    fn log_file(&self, node: usize) -> PathBuf {
        self.dir.path().join(format!("{node}.log"))
    }

    /// The messages of the node since the start of the test.
    pub fn log(&self, node: usize) -> String {
        match &self.fleet {
            Some(fleet) => fleet.log(node),
            None => std::fs::read_to_string(self.log_file(node)).unwrap(),
        }
    }

    /// The path of a file of the test, for a flag of a node.
    pub fn path(&self, name: &str) -> String {
        match &self.fleet {
            Some(_) => format!("{{dir}}/{name}"),
            None => self.dir.path().join(name).to_str().unwrap().into(),
        }
    }

    /// The bucket, as a directory or with `gs://`.
    fn bucket(&self) -> String {
        match &self.fleet {
            Some(fleet) => fleet.bucket.clone(),
            None => self.path("bucket"),
        }
    }

    /// The flags for the bucket of the cluster.
    pub fn bucket_flags(&self) -> Vec<String> {
        let bucket = self.bucket();
        let (mut flags, path) = match bucket.strip_prefix("gs://") {
            Some(bucket) => {
                let (name, path) = bucket.split_once('/').unwrap();
                (vec!["google", "--bucket", name], Some(path))
            }
            None => (vec!["file", "--bucket-dir", bucket.as_str()], None),
        };
        let prefix: Vec<_> = path.into_iter().chain(self.prefix.as_deref()).collect();
        let prefix = prefix.join("/");
        if !prefix.is_empty() {
            flags.extend(["--bucket-prefix", &prefix]);
        }
        flags.insert(0, "--object-store");
        flags.into_iter().map(ToString::to_string).collect()
    }

    /// The names and the sizes of the objects in the bucket.
    pub async fn objects(&self) -> Vec<(String, u64)> {
        machines::objects(&self.bucket()).await
    }

    /// `false`: no node can use the bucket.
    pub fn permit_bucket(&mut self, permit: bool) {
        match &mut self.fleet {
            Some(fleet) => fleet.permit_bucket(permit),
            None => machines::permit_directory(&self.dir.path().join("bucket"), permit),
        }
    }

    /// The bytes of the log and the snapshots of a node.
    pub fn log_size(&self, node: usize) -> u64 {
        let directory = format!("log{node}");
        match &self.fleet {
            Some(fleet) => fleet.size(node, &directory),
            None => size(&self.dir.path().join(directory)),
        }
    }

    pub fn start_node(&mut self, node: usize) {
        self.start_node_with(node, "secret");
    }

    pub fn start_node_with(&mut self, node: usize, secret: &str) {
        let members: Vec<_> = (self.nodes.iter().enumerate())
            .map(|(i, address)| format!("{}={address}", i + 1))
            .collect();
        let mut flags = vec!["--first-members".into(), members.join(",")];
        flags.extend(["--admin-token-file".into(), self.path("token")]);
        flags.extend(self.flags.clone());
        self.serve(node, node + 1, &format!("log{node}"), secret, flags);
    }

    /// Starts a node with a new ID and an empty disk at the address of an old one.
    pub fn start_new_node(&mut self, node: usize, id: usize) {
        self.serve(node, id, &format!("new-log{id}"), "secret", Vec::new());
    }

    fn serve(&mut self, node: usize, id: usize, log_dir: &str, secret: &str, more: Vec<String>) {
        let mut arguments = ["serve", "--node-id", &id.to_string()]
            .map(ToString::to_string)
            .to_vec();
        for (flag, value) in [
            ("--log-dir", self.path(log_dir)),
            ("--node-listen", self.nodes[node].to_string()),
            ("--http-listen", self.api[node].to_string()),
            ("--node-secret-file", self.path(secret)),
        ] {
            arguments.extend([flag.into(), value]);
        }
        arguments.extend(self.bucket_flags());
        arguments.extend(more);
        if let Some(fleet) = &self.fleet {
            let program = self.program.file_name().unwrap().to_str().unwrap();
            let files = std::fs::read_dir(self.dir.path()).unwrap();
            let files = files
                .map(Result::unwrap)
                .filter(|file| file.file_type().unwrap().is_file())
                .map(|file| {
                    let content = std::fs::read_to_string(file.path()).unwrap();
                    (file.file_name().into_string().unwrap(), content.into())
                })
                .collect();
            return fleet.start(node, program, &arguments, &Default::default(), &files);
        }
        let mut log = File::options();
        let log = log.create(true).append(true).open(self.log_file(node));
        let process = Command::new(&self.program)
            .args(arguments)
            .stdout(Stdio::null())
            .stderr(log.unwrap())
            .spawn()
            .unwrap();
        self.processes[node] = Some(process);
    }

    /// Ends a node with a signal, and waits for its end.
    pub fn end(&mut self, node: usize, signal: &str) {
        let status = if let Some(fleet) = &self.fleet {
            fleet.signal(node, signal);
            fleet.wait(node)
        } else {
            let mut process = self.processes[node].take().unwrap();
            let mut kill = Command::new("kill");
            let sent = kill.args([signal, &process.id().to_string()]).status();
            assert!(sent.unwrap().success());
            let status = process.wait().unwrap();
            (status.code()).map_or(status.to_string(), |code| code.to_string())
        };
        if signal == "-TERM" {
            assert_eq!(status, "0", "node {node}\n{}", self.log(node));
        }
    }

    pub fn url(&self, node: usize) -> String {
        format!("http://{}", self.api[node])
    }

    pub fn request(&self, node: usize, method: Method, path: &str, token: &str) -> RequestBuilder {
        let url = format!("{}{path}", self.url(node));
        self.client.request(method, url).bearer_auth(token)
    }

    pub async fn status(&self, node: usize, path: &str) -> Answer<StatusCode> {
        let request = self.client.get(format!("{}{path}", self.url(node)));
        let response = request.timeout(Duration::from_secs(5)).send().await;
        Ok(response.map_err(|e| format!("{e:?}"))?.status())
    }

    pub async fn ready(&self, node: usize) {
        until(async || match self.status(node, "/ready").await? {
            StatusCode::OK => Ok(()),
            status => Err(format!("node {node}: {status}")),
        })
        .await;
    }

    pub async fn write(&self, node: usize, lines: String) -> Answer<()> {
        let path = "/api/v3/write_lp?db=db&precision=second";
        let request = self.request(node, Method::POST, path, &self.token);
        text(request.body(lines)).await.map(drop)
    }

    pub async fn sql_as(&self, node: usize, sql: &str, token: &str) -> Answer<Value> {
        let request = self.request(node, Method::GET, "/api/v3/query_sql", token);
        let text = text(request.query(&[("db", DB), ("q", sql), ("format", "json")])).await?;
        serde_json::from_str(&text).map_err(|e| format!("{e}: {text}"))
    }

    pub async fn sql(&self, node: usize, sql: &str) -> Answer<Value> {
        self.sql_as(node, sql, &self.token).await
    }

    pub async fn flight_sql(&self, node: usize, sql: &str) -> Answer<String> {
        let channel = Channel::from_shared(self.url(node)).unwrap();
        let channel = channel.connect().await.map_err(|e| e.to_string())?;
        let mut client = FlightSqlServiceClient::new(channel);
        client.set_header("database", DB);
        client.set_token(self.token.clone());
        let info = client.execute(sql.into(), None).await;
        let info = info.map_err(|e| e.to_string())?;
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let stream = client.do_get(ticket).await.map_err(|e| e.to_string())?;
        let batches: Vec<_> = stream.try_collect().await.map_err(|e| e.to_string())?;
        Ok(pretty_format_batches(&batches).unwrap().to_string())
    }

    pub async fn cluster(&self, node: usize) -> Answer<Value> {
        let request = self.request(node, Method::GET, "/api/v3/cluster", &self.token);
        Ok(serde_json::from_str(&text(request).await?).unwrap())
    }

    pub async fn leader(&self) -> usize {
        until(async || {
            let leader = self.cluster(0).await?["leader"].as_u64();
            Ok(leader.ok_or("no leader")? as usize - 1)
        })
        .await
    }

    /// Writes the row `i`. Each row has its own key and time.
    pub async fn row(&self, node: usize, i: i64) -> Answer<()> {
        self.write(node, format!("rows,k={} v={i}i {}", i % 7, i + 1))
            .await
    }

    /// Each node must have the rows 0 to `rows`, one time, over HTTP and over FlightSQL.
    pub async fn check(&self, rows: i64) {
        let sql = "SELECT count(*) AS n, sum(v) AS s, count(DISTINCT time) AS d FROM rows";
        let sum = rows * (rows - 1) / 2;
        for node in 0..3 {
            let result = until(async || self.sql(node, sql).await).await;
            assert_eq!(result, json!([{"n": rows, "s": sum, "d": rows}]), "{node}");
            let table = until(async || self.flight_sql(node, sql).await).await;
            let cells: Vec<i64> = (table.lines().nth(3).unwrap().split('|'))
                .filter_map(|cell| cell.trim().parse().ok())
                .collect();
            assert_eq!(cells, [rows, sum, rows], "node {node} over FlightSQL");
        }
    }
}
