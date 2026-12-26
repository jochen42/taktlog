//! The client of `agent.py`, which runs on each machine of a test. The tests of the crate `taktlog`
//! use this file too.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use serde_json::{Value, json};
use tempfile::TempDir;

/// The port of the agent, and with 1 and 2 the ones of its node: for the calls of the test, and
/// for the other nodes.
pub fn port(machine: SocketAddr, add: u16) -> SocketAddr {
    SocketAddr::new(machine.ip(), machine.port() + add)
}

pub fn parse(machines: &str) -> Vec<SocketAddr> {
    machines.split(',').map(|m| m.parse().unwrap()).collect()
}

pub fn agent(machine: SocketAddr, path: &str, body: &Value) -> Result<Value, String> {
    let request = || -> std::io::Result<String> {
        let mut stream = TcpStream::connect_timeout(&machine, Duration::from_secs(1))?;
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        let body = body.to_string();
        let length = body.len();
        write!(
            stream,
            "POST {path} HTTP/1.0\r\nContent-Length: {length}\r\n\r\n{body}"
        )?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer)?;
        Ok(answer)
    };
    let answer = request().map_err(|e| e.to_string())?;
    let (head, body) = answer.split_once("\r\n\r\n").ok_or("no body")?;
    if !head.contains(" 200 ") {
        return Err(format!("{path}: {head}"));
    }
    serde_json::from_str(body).map_err(|e| e.to_string())
}

/// The names and the sizes of the objects. `bucket`: a directory, or `gs://`, the name of a
/// bucket, and a path in it.
pub async fn objects(bucket: &str) -> Vec<(String, u64)> {
    let (store, path): (Box<dyn ObjectStore>, _) = match bucket.strip_prefix("gs://") {
        Some(name) => {
            let (name, path) = name.split_once('/').unwrap();
            let builder = GoogleCloudStorageBuilder::from_env().with_bucket_name(name);
            (Box::new(builder.build().unwrap()), format!("{path}/"))
        }
        None => {
            let store = LocalFileSystem::new_with_prefix(Path::new(bucket)).unwrap();
            (Box::new(store), String::new())
        }
    };
    let prefix = ObjectPath::from(path.trim_end_matches('/'));
    let list: Vec<_> = store.list(Some(&prefix)).try_collect().await.unwrap();
    let object = |object: object_store::ObjectMeta| {
        let name = object.location.as_ref().strip_prefix(&path).unwrap();
        (name.to_string(), object.size)
    };
    list.into_iter().map(object).collect()
}

/// Agents on this computer. They cannot change its network, and cannot stop it.
struct Agents {
    dir: TempDir,
    processes: Vec<Child>,
}

impl Agents {
    fn start(programs: &Path, count: usize) -> (Self, Vec<SocketAddr>) {
        let dir = tempfile::tempdir().unwrap();
        // An agent needs three ports in a row.
        let free = |port: u16| (0..3).all(|i| TcpListener::bind(("127.0.0.1", port + i)).is_ok());
        let ports = (21_000..28_000).step_by(3).filter(|port| free(*port));
        let addresses: Vec<SocketAddr> = (ports.take(count))
            .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
            .collect();
        let agent = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../taktlog_node/tests/machines/agent.py"
        );
        let start = |address: &SocketAddr| {
            let disk = dir.path().join(address.port().to_string());
            std::fs::create_dir(&disk).unwrap();
            let mut command = Command::new("python3");
            command.arg(agent).arg(address.to_string()).arg(disk);
            command.arg(programs).arg("-").env("AGENT_DRY_RUN", "1");
            command.spawn().unwrap()
        };
        let processes = addresses.iter().map(start).collect();
        (Self { dir, processes }, addresses)
    }
}

impl Drop for Agents {
    fn drop(&mut self) {
        for agent in &mut self.processes {
            let _ = agent.kill();
            let _ = agent.wait();
        }
    }
}

/// The machines have one cluster at a time.
static BUSY: AtomicBool = AtomicBool::new(false);

/// The machines of one cluster.
pub struct Fleet {
    pub agents: Vec<SocketAddr>,
    /// Each run has its own directory on the disks, and its own path in the bucket.
    run: String,
    pub bucket: String,
    /// For each machine, the fault of its network: `cut` or `hold`.
    faults: Vec<Option<&'static str>>,
    bucket_works: bool,
    /// The agents that belong to this test.
    _own: Option<Agents>,
}

impl Fleet {
    /// The machines that `TAKTLOG_PROVIDER` selects, or nothing for `local`. `program` is one that
    /// the machines start: agents on this computer find the others in the same directory. `count`:
    /// the number of the nodes. More machines are permitted.
    pub fn selected(program: &str, count: usize) -> Option<Self> {
        let variable = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("no {name}"));
        match std::env::var("TAKTLOG_PROVIDER").as_deref() {
            Err(_) | Ok("local") => None,
            Ok("agents") => Some(Self::on_this_computer(program, count)),
            Ok("machines") => {
                let mut agents = parse(&variable("TAKTLOG_MACHINES"));
                assert!(agents.len() >= count, "{count} machines are necessary");
                agents.truncate(count);
                Some(Self::new(agents, &variable("TAKTLOG_TEST_BUCKET"), None))
            }
            Ok("gcp") => panic!("use the test `chaos selected`, and TAKTLOG_SCENARIO"),
            Ok(name) => panic!("the provider {name:?} does not exist"),
        }
    }

    pub fn on_this_computer(program: &str, count: usize) -> Self {
        let (own, agents) = Agents::start(Path::new(program).parent().unwrap(), count);
        let bucket = own.dir.path().join("bucket");
        Self::new(agents, bucket.to_str().unwrap(), Some(own))
    }

    fn new(agents: Vec<SocketAddr>, bucket: &str, own: Option<Agents>) -> Self {
        while BUSY.swap(true, Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(50));
        }
        let time = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis();
        let run = format!("run-{time}");
        let mut fleet = Self {
            faults: vec![None; agents.len()],
            agents,
            bucket: format!("{bucket}/{run}"),
            run,
            bucket_works: true,
            _own: own,
        };
        if !bucket.starts_with("gs://") {
            std::fs::create_dir_all(&fleet.bucket).unwrap();
        }
        fleet.heal();
        fleet
    }

    /// A machine can be slow, and an agent restarts after an error.
    fn ask(&self, node: usize, path: &str, body: &Value) -> Value {
        let (start, machine) = (Instant::now(), self.agents[node]);
        loop {
            match agent(machine, path, body) {
                Ok(answer) => return answer,
                Err(error) => assert!(
                    start.elapsed() < Duration::from_secs(20),
                    "the agent {machine}: {error}"
                ),
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    /// Starts a program in the directory of this run. `{dir}` in an argument is this directory.
    /// `files`: the names and the contents of files that the agent writes there first.
    pub fn start(
        &self,
        node: usize,
        program: &str,
        arguments: &[String],
        environment: &serde_json::Map<String, Value>,
        files: &serde_json::Map<String, Value>,
    ) {
        let config = json!({
            "directory": self.run, "sync": true, "program": program, "arguments": arguments,
            "environment": environment, "files": files,
        });
        self.ask(node, "/start", &config);
    }

    pub fn signal(&self, node: usize, signal: &str) {
        let number = match signal {
            "-KILL" => 9,
            "-TERM" => 15,
            // The numbers are different on Linux and on macOS.
            "-STOP" if cfg!(target_os = "linux") => 19,
            "-CONT" if cfg!(target_os = "linux") => 18,
            "-STOP" => 17,
            "-CONT" => 19,
            _ => panic!("{signal}"),
        };
        self.ask(node, "/signal", &json!(number));
    }

    /// How the process ended, if it does not run.
    pub fn ended(&self, node: usize) -> Option<String> {
        let status = self.ask(node, "/status", &Value::Null);
        (status["alive"] == false).then(|| status["code"].to_string())
    }

    pub fn wait(&self, node: usize) -> String {
        let start = Instant::now();
        loop {
            if let Some(code) = self.ended(node) {
                return code;
            }
            assert!(start.elapsed() < Duration::from_secs(60), "it does not end");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The output of all programs that the machine started in this run.
    pub fn log(&self, node: usize) -> String {
        let log = self.ask(node, "/log", &json!(1 << 30));
        log.as_str().unwrap().into()
    }

    /// The bytes of the files below a directory of this run.
    pub fn size(&self, node: usize, directory: &str) -> u64 {
        let size = self.ask(node, "/size", &json!(directory));
        size.as_u64().unwrap()
    }

    fn set_rules(&self, node: usize) {
        let rules = json!({
            "node": self.faults[node], "port": port(self.agents[node], 2).port(),
            "bucket": !self.bucket_works,
        });
        self.ask(node, "/rules", &rules);
    }

    pub fn isolate(&mut self, node: usize, fault: &'static str) {
        self.faults[node] = Some(fault);
        self.set_rules(node);
    }

    pub fn heal(&mut self) {
        self.faults.fill(None);
        (0..self.agents.len()).for_each(|node| self.set_rules(node));
    }

    pub fn permit_bucket(&mut self, permit: bool) {
        self.bucket_works = permit;
        match self.bucket.starts_with("gs://") {
            true => (0..self.agents.len()).for_each(|node| self.set_rules(node)),
            false => permit_directory(Path::new(&self.bucket), permit),
        }
    }
}

/// `false`: no process can use the directory.
pub fn permit_directory(directory: &Path, permit: bool) {
    let mode = if permit { 0o755 } else { 0o000 };
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(mode)).unwrap();
}

impl Drop for Fleet {
    fn drop(&mut self) {
        for machine in &self.agents {
            let _ = agent(*machine, "/signal", &json!(9));
        }
        BUSY.store(false, Ordering::SeqCst);
    }
}
