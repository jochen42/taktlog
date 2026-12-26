# taktlog

[![CI](https://github.com/jochen42/taktlog/actions/workflows/ci.yml/badge.svg)](https://github.com/jochen42/taktlog/actions/workflows/ci.yml)

taktlog is a time series database. Three or more nodes hold the new rows in one Raft group, and an object store holds the data as Parquet files. There is one binary, and no other service is necessary.

- **Write** with line protocol through HTTP.
- **Query** with SQL or InfluxQL through HTTP, or with SQL through FlightSQL.
- **A confirmed write is on the disks of two of three nodes.** The cluster continues when one node fails.
- **Each node accepts each request.** A client does not need to know the leader.

```mermaid
flowchart LR
  C([Clients]) --> LB[Load balancer]
  LB --> N1[Node 1]
  LB --> N2[Node 2]
  LB --> N3[Node 3]
  N1 <-- Raft --> N2
  N2 <-- Raft --> N3
  N1 <-- Raft --> N3
  N1 & N2 & N3 --> B[(Object store)]
```

## Get a binary

Each [release](https://github.com/jochen42/taktlog/releases) has binaries for Linux (x86_64 and ARM, glibc 2.39 or newer) and macOS (ARM), with a SHA-256 checksum.

The image [`jochen42/taktlog`](https://hub.docker.com/r/jochen42/taktlog) has the same binaries for `linux/amd64` and `linux/arm64`. There is only a pre-release at this time, and a pre-release does not have the tag `latest`: always name the version. This starts one node for a test, without a password:

```sh
docker run -d --name taktlog -p 127.0.0.1:8181:8181 -v taktlog:/var/lib/taktlog jochen42/taktlog:0.1.0-rc.1 serve \
  --node-id 1 --first-members 1=127.0.0.1:8182 --without-node-secret --without-auth \
  --object-store file --bucket-dir /var/lib/taktlog/bucket
```

The node starts in a few seconds. Before that, it answers `503 Service Unavailable`. Then make a database:

```sh
docker exec taktlog taktlog create database plant
```

## Build

```sh
cargo build --release -p taktlog              # target/release/taktlog, the link needs approximately 15 minutes
cargo build --profile measure -p taktlog      # target/measure/taktlog, a faster build for tests
```

`rust-toolchain.toml` has the version of Rust. The first build compiles all dependencies.

## Start one node on your computer

This node has no password and no encryption. Use it only for tests.

```sh
taktlog serve --node-id 1 --log-dir ./data/log \
  --first-members 1=127.0.0.1:8182 \
  --without-node-secret --without-auth \
  --object-store file --bucket-dir ./data/bucket
```

In a second terminal:

```sh
taktlog create database plant --retention-period 1y
taktlog write -d plant --precision s "machine,line=a,name=press temperature=71.5,running=true $(date +%s)"
taktlog query -d plant "SELECT date_bin(INTERVAL '1 minute', time) AS minute, name, avg(temperature) AS t
  FROM machine WHERE time > now() - INTERVAL '1 hour' GROUP BY 1, 2 ORDER BY 1"
```

The same through HTTP:

```sh
curl "http://127.0.0.1:8181/api/v3/write_lp?db=plant&precision=second" \
  --data-binary "machine,line=a,name=press temperature=72 $(date +%s)"
curl -G http://127.0.0.1:8181/api/v3/query_sql --data-urlencode db=plant \
  --data-urlencode format=json --data-urlencode "q=SELECT count(*) AS n FROM machine"
```

A node with tokens needs `--token` or `TAKTLOG_AUTH_TOKEN` for the command line, and the header `Authorization: Bearer <token>` for HTTP.

## Production

[docs/operations.md](docs/operations.md) has the operation: a cluster of three nodes, one node alone, machine sizes, monitoring, the write rate, upgrade, replacement of a node, and restore.

## More documents

| Document | Content |
|---|---|
| [docs/operations.md](docs/operations.md) | How to operate a cluster |
| [docs/design.md](docs/design.md) | The design, its reasons, the measurements, and the tests |
| [AGENTS.md](AGENTS.md) | Commands for tests, and the rules for changes |
| [CONTRIBUTING.md](CONTRIBUTING.md) | How to build, test, and send a change, and how to make a release |
| [NOTICE](NOTICE) | The sources of the code and their licences |

`taktlog help` and `taktlog serve --help` show all commands and options.

## Licence

taktlog has the [MIT licence](LICENSE). It contains and uses code of others: [NOTICE](NOTICE) names the sources, and their licence files stay in the directories of the crates. Some of this code has only the Apache-2.0 licence, for example DataFusion and the Parquet library. If you give a binary to others, add `LICENSE`, `NOTICE`, and the file that `python3 scripts/licenses.py` makes.
