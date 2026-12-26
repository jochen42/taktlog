//! Machines and a bucket in a project of the Google Cloud, for the time of one test.
//!
//! ```text
//! TAKTLOG_PROVIDER=gcp TAKTLOG_GCP_PROJECT=<project> TAKTLOG_SCENARIO=smoke,load,power-loss,e2e \
//!   cargo test -p taktlog_node --test chaos selected -- --ignored --nocapture
//! ```
//!
//! `power-loss`, `overload`, `e2e`, and `limits` are test suites. The other names are scenarios.
//!
//! **Without `TAKTLOG_GCP_CREATE=yes`, it only prints the commands.** The machines cost money.
//!
//! Three machines, each in its own zone, have a node, a disk for the log, and no public address.
//! `TAKTLOG_GCP_NODES` gives a different number, for scenarios with more nodes. One more machine builds the tests and has the clients. All resources have the same name with a
//! random part. The test deletes them at its end, also after a failure. If this computer stops,
//! the machines delete themselves after [`LONGEST`]. `TAKTLOG_GCP_CLEAN=<name>` deletes the rest.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const LONGEST: &str = "3h";
const NETWORK: &str = "10.77.0.0/24";
const CLIENT: &str = "10.77.0.10";
const CLIENT_MACHINE: &str = "n2d-standard-32";
/// 4 processors and 16 GiB: more than the default limits of a node need. `TAKTLOG_GCP_NODE_MACHINE`
/// selects a different type.
const NODE_MACHINE: &str = "n2-standard-4";

pub struct Plan {
    project: String,
    region: String,
    name: String,
    /// The machines for nodes.
    nodes: usize,
    /// The files of this run on this computer: the key for SSH.
    dir: PathBuf,
}

type Args = Vec<String>;

fn args(text: &str) -> Args {
    text.split_whitespace().map(ToString::to_string).collect()
}

fn sources() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/machines")
}

impl Plan {
    fn node(&self, node: usize) -> String {
        format!("{}-{}", self.name, node + 1)
    }

    fn zone(&self, node: usize) -> String {
        format!("{}-{}", self.region, ["a", "b", "c"][node % 3])
    }

    fn account(&self) -> String {
        format!("{}@{}.iam.gserviceaccount.com", self.name, self.project)
    }

    /// Each step needs the ones before. The commands of one step run at the same time.
    fn create(&self) -> Vec<Vec<Args>> {
        let (name, region, account) = (&self.name, &self.region, self.account());
        let node_machine = std::env::var("TAKTLOG_GCP_NODE_MACHINE");
        let node_machine = node_machine.unwrap_or_else(|_| NODE_MACHINE.into());
        let common = format!(
            "--image-family ubuntu-2404-lts-amd64 --image-project ubuntu-os-cloud \
             --max-run-duration={LONGEST} --instance-termination-action=DELETE \
             --labels=purpose=taktlog-test --service-account {account} --scopes storage-rw"
        );
        let key = self.dir.join("key.pub");
        let machine = |machine: String, zone: String, more: String| {
            args(&format!(
                "compute instances create {machine} --zone {zone} {common} {more}"
            ))
        };
        let mut client = machine(
            format!("{name}-client"),
            self.zone(0),
            format!(
                "--machine-type {CLIENT_MACHINE} --boot-disk-size 100 --boot-disk-type pd-ssd \
                 --network-interface subnet={name},private-network-ip={CLIENT} \
                 --metadata block-project-ssh-keys=TRUE"
            ),
        );
        client.push("--metadata-from-file".into());
        client.push(format!("ssh-keys={}", key.display()));
        let nodes = (0..self.nodes).map(|node| {
            let mut command = machine(
                self.node(node),
                self.zone(node),
                format!(
                    "--machine-type {node_machine} --boot-disk-size 10 \
                     --network-interface subnet={name},private-network-ip=10.77.0.1{},no-address \
                     --create-disk \
                     name={name}-data-{},device-name=data,size=100,type=pd-ssd,auto-delete=yes \
                     --metadata block-project-ssh-keys=TRUE,client={CLIENT}",
                    node + 1,
                    node + 1
                ),
            );
            command.push("--metadata-from-file".into());
            command.push(format!(
                "startup-script={}",
                sources().join("node.sh").display()
            ));
            command
        });
        vec![
            vec![
                args(&format!(
                    "compute networks create {name} --subnet-mode custom"
                )),
                args(&format!("iam service-accounts create {name}")),
                args(&format!(
                    "storage buckets create gs://{name} --location {region} \
                     --uniform-bucket-level-access --public-access-prevention \
                     --soft-delete-duration 0"
                )),
            ],
            vec![
                // The nodes have no public address, and they need the bucket.
                args(&format!(
                    "compute networks subnets create {name} --network {name} --region {region} \
                     --range {NETWORK} --enable-private-ip-google-access"
                )),
                args(&format!(
                    "compute firewall-rules create {name}-internal --network {name} \
                     --allow tcp,icmp --source-ranges {NETWORK}"
                )),
                // SSH only through the proxy of the cloud, which checks the user.
                args(&format!(
                    "compute firewall-rules create {name}-ssh --network {name} --allow tcp:22 \
                     --source-ranges 35.235.240.0/20"
                )),
                args(&format!(
                    "storage buckets add-iam-policy-binding gs://{name} \
                     --member serviceAccount:{account} --role roles/storage.objectUser"
                )),
            ],
            std::iter::once(client).chain(nodes).collect(),
        ]
    }

    fn delete(&self) -> Vec<Vec<Args>> {
        let (name, region) = (&self.name, &self.region);
        let machines = std::iter::once((format!("{name}-client"), self.zone(0)))
            .chain((0..self.nodes).map(|node| (self.node(node), self.zone(node))))
            .map(|(machine, zone)| {
                args(&format!(
                    "compute instances delete {machine} --zone {zone} --delete-disks all"
                ))
            });
        vec![
            machines.collect(),
            vec![
                args(&format!("storage rm --recursive gs://{name}")),
                args(&format!("compute firewall-rules delete {name}-internal")),
                args(&format!("compute firewall-rules delete {name}-ssh")),
                args(&format!("iam service-accounts delete {}", self.account())),
            ],
            vec![args(&format!(
                "compute networks subnets delete {name} --region {region}"
            ))],
            vec![args(&format!("compute networks delete {name}"))],
        ]
    }

    fn gcloud(&self, args: &[String]) -> Result<String, String> {
        let mut command = Command::new("gcloud");
        let output = command
            .args(args)
            .args(["--project", &self.project, "--quiet"])
            .output();
        let output = output.map_err(|error| format!("gcloud: {error}"))?;
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).trim().to_string();
        match output.status.success() {
            true => Ok(text(&output.stdout)),
            false => Err(format!("{}: {}", args.join(" "), text(&output.stderr))),
        }
    }

    /// Runs the steps. Returns the errors of the commands that failed again and again.
    fn run(&self, steps: Vec<Vec<Args>>, attempts: usize) -> Vec<String> {
        let mut errors = Vec::new();
        for step in steps {
            let failed = thread::scope(|scope| {
                let one = |command: Args| {
                    let mut result = Ok(String::new());
                    for attempt in 1..=attempts {
                        result = self.gcloud(&command);
                        match &result {
                            Ok(_) => break,
                            // The attempt before had an effect.
                            Err(error) if error.contains("already exists") && attempt > 1 => {
                                return None;
                            }
                            // A new service account needs some seconds.
                            Err(_) if attempt < attempts => thread::sleep(Duration::from_secs(10)),
                            Err(_) => {}
                        }
                    }
                    result.err()
                };
                let tasks: Vec<_> = (step.into_iter())
                    .map(|command| scope.spawn(move || one(command)))
                    .collect();
                let results = tasks.into_iter().map(|task| task.join().unwrap());
                results.flatten().collect::<Vec<_>>()
            });
            errors.extend(failed);
        }
        errors
    }

    /// The resources of this run that exist.
    fn left(&self) -> Result<Vec<String>, String> {
        let mut left = Vec::new();
        let filter = format!("name~^{}", self.name);
        for kind in [
            "compute instances",
            "compute disks",
            "compute firewall-rules",
            "compute networks subnets",
            "compute networks",
            "storage buckets",
        ] {
            let mut command = args(kind);
            command.extend(["list".into(), "--filter".into(), filter.clone()]);
            command.push("--format=value(name)".into());
            let found = self.gcloud(&command)?;
            left.extend(found.lines().map(|name| format!("{kind} {name}")));
        }
        let mut command = args("iam service-accounts list --format=value(email)");
        command.extend(["--filter".into(), format!("email~^{}@", self.name)]);
        left.extend(self.gcloud(&command)?.lines().map(ToString::to_string));
        Ok(left)
    }

    fn clean(&self) {
        println!("deleting {}", self.name);
        // A second attempt deletes what a first one could not, because something used it.
        let errors = self.run(self.delete(), 2);
        match self.left() {
            Ok(left) if left.is_empty() => println!("nothing of {} is left", self.name),
            left => eprintln!(
                "NOT DELETED: {left:?}\n{errors:#?}\nUse TAKTLOG_GCP_CLEAN={}",
                self.name
            ),
        }
    }

    fn ssh(&self, script: &str) -> Command {
        let proxy = format!(
            "ProxyCommand=gcloud compute start-iap-tunnel {}-client 22 --listen-on-stdin \
             --zone {} --project {} --verbosity=error",
            self.name,
            self.zone(0),
            self.project
        );
        let mut command = Command::new("ssh");
        command.arg("-i").arg(self.dir.join("key"));
        command.args(["-o", "StrictHostKeyChecking=accept-new"]);
        command.arg("-o").arg(format!(
            "UserKnownHostsFile={}",
            self.dir.join("known").display()
        ));
        command.args(["-o", "IdentitiesOnly=yes", "-o", "ConnectTimeout=20"]);
        command.args(["-o", "ServerAliveInterval=15", "-o", &proxy]);
        command.args([&format!("test@{}-client", self.name), script]);
        command
    }

    /// Gives a file to the client machine.
    fn send(&self, content: &[u8], path: &str) -> Result<(), String> {
        let mut command = self.ssh(&format!("cat > {path}"));
        let child = command.stdin(Stdio::piped()).spawn();
        let mut child = child.map_err(|e| e.to_string())?;
        let written = child.stdin.take().unwrap().write_all(content);
        let status = child.wait().map_err(|e| e.to_string())?;
        written.map_err(|e| e.to_string())?;
        status.success().then_some(()).ok_or("ssh failed".into())
    }

    /// Runs a script on the client machine and shows its output. The script continues when the
    /// connection to the machine is lost.
    fn remote(&self, name: &str, script: &str, limit: Duration) -> Result<(), String> {
        let start = format!(
            "cat > {name}.sh; rm -f {name}.end; \
             setsid nohup bash -c 'bash {name}.sh; echo $? > {name}.end' > {name}.log 2>&1 \
             < /dev/null &"
        );
        let mut command = self.ssh(&start);
        let mut child = (command.stdin(Stdio::piped()).spawn()).map_err(|e| e.to_string())?;
        let written = child.stdin.take().unwrap().write_all(script.as_bytes());
        written.map_err(|e| e.to_string())?;
        let status = child.wait().map_err(|e| e.to_string())?;
        if !status.success() {
            return Err(format!("cannot start {name}"));
        }
        let (begin, mut shown) = (Instant::now(), 0);
        while begin.elapsed() < limit {
            thread::sleep(Duration::from_secs(10));
            // First the end, then the output. Thus the output is complete.
            let read = format!(
                "cat {name}.end 2>/dev/null || echo -; tail -c +{} {name}.log",
                shown + 1
            );
            let Ok(output) = self.ssh(&read).stderr(Stdio::null()).output() else {
                continue;
            };
            let Some(first) = output.stdout.iter().position(|b| *b == b'\n') else {
                continue;
            };
            let (end, new) = output.stdout.split_at(first + 1);
            if !output.status.success() {
                continue;
            }
            shown += new.len();
            print!("{}", String::from_utf8_lossy(new));
            match String::from_utf8_lossy(end).trim() {
                "-" => {}
                "0" => return Ok(()),
                code => return Err(format!("{name} ended with {code}")),
            }
        }
        Err(format!("{name} needs more than {limit:?}"))
    }

    fn test(&self, scenarios: &[String]) -> Result<(), String> {
        let errors = self.run(self.create(), 6);
        if !errors.is_empty() {
            return Err(errors.join("\n"));
        }
        let begin = Instant::now();
        while !(self.ssh("true").stderr(Stdio::null()).status()).is_ok_and(|s| s.success()) {
            if begin.elapsed() > Duration::from_secs(300) {
                return Err("the client machine does not answer".into());
            }
            thread::sleep(Duration::from_secs(5));
        }
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut tar = Command::new("tar");
        tar.env("COPYFILE_DISABLE", "1");
        tar.args([
            "--exclude",
            "./target",
            "--exclude",
            "./.git",
            "-czf",
            "-",
            "-C",
        ]);
        let source = tar.arg(root).arg(".").output();
        let source = source.map_err(|e| e.to_string())?.stdout;
        self.send(&source, "source.tgz")?;
        let build = std::fs::read_to_string(sources().join("build.sh")).unwrap();
        let unpack = "mkdir -p ~/taktlog && tar xzf ~/source.tgz -C ~/taktlog\n";
        let hour = Duration::from_secs(3600);
        self.remote("build", &format!("set -e\n{unpack}{build}"), hour)?;

        let mut failed = Vec::new();
        for scenario in scenarios {
            println!("=== {scenario}");
            let result = self.remote(scenario, &self.script(scenario), hour);
            if let Err(error) = result {
                failed.push(format!("{scenario}: {error}"));
            }
        }
        failed.is_empty().then_some(()).ok_or(failed.join("\n"))
    }

    fn script(&self, scenario: &str) -> String {
        let ips: Vec<_> = (1..=self.nodes).map(|n| format!("10.77.0.1{n}")).collect();
        let agents = |count: usize| ips[..count].join(":7000,") + ":7000";
        let (all, three) = (agents(self.nodes), agents(3));
        let ips = ips.join(" ");
        // The machines have one cluster at a time.
        let (tests, filter) = match scenario {
            // The reset from the outside needs somebody who does it.
            "power-loss" => (
                "taktlog_node --test power_loss",
                "_the_confirmed_rows --ignored",
            ),
            "overload" => ("taktlog_node --test overload", "--include-ignored"),
            "e2e" => ("taktlog --test e2e", ""),
            "limits" => ("taktlog --test limits", "--ignored"),
            _ => ("taktlog_node --test chaos", "selected --ignored"),
        };
        let test = format!(
            "cargo test --profile measure -p {tests} -- {filter} --nocapture --test-threads=1"
        );
        format!(
            "set -e\n. ~/.cargo/env\ncd ~/taktlog\nulimit -n 65536 || true\n\
             for ip in {ips}; do\n  \
             until curl -sf -m 3 -d null $ip:7000/status >/dev/null; do sleep 2; done\n\
             done\n\
             export TAKTLOG_PROVIDER=machines TAKTLOG_MACHINES={all} POWER_LOSS_MACHINES={three}\n\
             export TAKTLOG_TEST_BUCKET=gs://{} TAKTLOG_SCENARIO={scenario}\n{test}\n",
            self.name
        )
    }
}

/// Deletes the resources also after a panic.
struct Guard<'a>(&'a Plan);

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.clean();
    }
}

pub fn run(scenarios: &str) {
    let variable = |name: &str| std::env::var(name).ok();
    let dir = tempfile::tempdir().unwrap();
    let clean = variable("TAKTLOG_GCP_CLEAN");
    let random = uuid::Uuid::new_v4().simple().to_string();
    let plan = Plan {
        project: variable("TAKTLOG_GCP_PROJECT").expect("TAKTLOG_GCP_PROJECT is not set"),
        region: variable("TAKTLOG_GCP_REGION").unwrap_or("europe-west3".into()),
        name: (clean.clone()).unwrap_or_else(|| format!("taktlog-test-{}", &random[..8])),
        nodes: variable("TAKTLOG_GCP_NODES").map_or(3, |nodes| nodes.parse().unwrap()),
        dir: dir.path().into(),
    };
    assert!((3..=9).contains(&plan.nodes), "TAKTLOG_GCP_NODES is 3 to 9");
    if clean.is_some() {
        assert!(
            plan.name.starts_with("taktlog-test-"),
            "not a test: {}",
            plan.name
        );
        plan.clean();
        return;
    }
    let scenarios: Vec<_> = scenarios.split(',').map(ToString::to_string).collect();
    if variable("TAKTLOG_GCP_CREATE").as_deref() != Some("yes") {
        println!("# Nothing was created. TAKTLOG_GCP_CREATE=yes runs these commands:");
        for command in plan.create().iter().chain(&plan.delete()).flatten() {
            println!("gcloud {}", command.join(" "));
        }
        for scenario in &scenarios {
            println!("# On the client machine, for {scenario}:");
            println!("{}", plan.script(scenario));
        }
        return;
    }
    let mut keygen = Command::new("ssh-keygen");
    keygen.args(["-q", "-t", "ed25519", "-N", "", "-C", "test", "-f"]);
    assert!(
        keygen
            .arg(dir.path().join("key"))
            .status()
            .unwrap()
            .success()
    );
    // The format of the metadata: the name of the user, and the key.
    let key = std::fs::read_to_string(dir.path().join("key.pub")).unwrap();
    std::fs::write(dir.path().join("key.pub"), format!("test:{key}")).unwrap();
    println!("creating {}", plan.name);
    let _guard = Guard(&plan);
    if let Err(error) = plan.test(&scenarios) {
        panic!("{error}");
    }
}

#[test]
fn the_plan_deletes_what_it_creates_and_limits_the_time() {
    let plan = Plan {
        project: "project".into(),
        region: "region".into(),
        name: "taktlog-test-1".into(),
        nodes: 5,
        dir: "dir".into(),
    };
    let (create, delete) = (plan.create().concat(), plan.delete().concat());
    let names = |commands: &[Args], verb: &str| {
        let names = commands.iter().filter_map(|command| {
            let at = command.iter().position(|part| part == verb)?;
            let kind = command[at - 1].clone();
            let name = command[at + 1].split('@').next().unwrap().to_string();
            Some((kind, name))
        });
        names.collect::<std::collections::BTreeSet<_>>()
    };
    let mut created = names(&create, "create");
    // The bucket has a different command for the deletion.
    assert!(created.remove(&("buckets".into(), "gs://taktlog-test-1".into())));
    assert!(
        delete
            .iter()
            .any(|c| c.join(" ") == "storage rm --recursive gs://taktlog-test-1")
    );
    assert_eq!(created, names(&delete, "delete"));
    let machines: Vec<_> = (create.iter())
        .filter(|command| command[1] == "instances")
        .map(|command| command.join(" "))
        .collect();
    assert_eq!(machines.len(), 6);
    for machine in machines {
        assert!(machine.contains("--max-run-duration=3h"), "{machine}");
        assert!(machine.contains("--instance-termination-action=DELETE"));
        assert_eq!(
            machine.contains("no-address"),
            !machine.contains("-client --zone")
        );
    }
}
