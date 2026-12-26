# AGENTS.md

This file gives guidance to coding agents that work in this repository.

## What taktlog is

taktlog is a time series database: three identical nodes, one binary, and an object store.
One Raft group holds the new rows, the schema catalog, and the list of the live Parquet files.
The query engine is DataFusion.

`docs/design.md` is the design. Read the related section before you change a behaviour, and change the document in the same change.
`docs/operations.md` is the guide for operators: change it when an option, a metric, or a procedure changes.
The user approved the design. Section 17 has the build phases and their state. `crates/taktlog_node` is the node, `crates/taktlog_server` is the API, and `crates/taktlog` is the binary with its command line.

## Commands

```sh
cargo test -p taktlog_node                          # all tests of the node, approximately 4 minutes
cargo test -p taktlog_node --test cluster a_flush   # one test
cargo test -p taktlog_node --test log_store         # the log on disk, with simulated power cuts
cargo test -p taktlog_node --test network           # random faults of the network
cargo test -p taktlog_node --test past_faults       # faults of the older systems
cargo test -p taktlog_node --test flush             # flush loop, backup, restore, wrong bucket
cargo test -p taktlog_node --test keeper            # compaction, retention, deletion, orphans
cargo test -p taktlog_node --test import            # import of an older bucket, from samples in tests/samples
cargo test -p taktlog_node --test key_figures       # averages, durations, and integrals over 95 days
TAKTLOG_STEP=1 cargo test --profile measure -p taktlog_node --test key_figures a_year -- --ignored --nocapture   # a year with 31 million rows, some minutes
cargo test -p taktlog_node --test caches            # last-value and distinct caches in a cluster
cargo test -p taktlog --test e2e -- --test-threads=3   # three processes of the binary: HTTP, FlightSQL, tokens, command line
cargo test -p taktlog_server                         # the API tests
cargo test -p taktlog_node --test upgrade           # this build reads the data of each older format
TAKTLOG_OLD_PROGRAM=<path of an older binary> cargo test -p taktlog --test e2e writes_continue   # a real upgrade. Do it before each release
cargo test --profile measure -p taktlog --test limits -- --ignored --nocapture --test-threads=1   # measures the default limits, needs 32 GiB and no other load
TAKTLOG_DAMAGE_STEP=1 cargo test -p taktlog_node --test past_faults damage_in   # 100 seconds: damage at each byte of a file
cargo test -p taktlog_node --test chaos -- --nocapture   # 1 minute of load with each kind of fault
TAKTLOG_SCENARIO=long-chaos cargo test --profile measure -p taktlog_node --test chaos selected -- --ignored --nocapture   # also: load, history, peak
cargo test -p taktlog_node --test overload -- --test-threads=1   # queries above the limits. Do not run other tests at the same time
RUST_LOG=openraft=info cargo test -p taktlog_node --test members   # with log output
cargo test -p taktlog_query                          # the tests of the query path
cargo clippy -p taktlog -p taktlog_server -p taktlog_node --all-targets   # must show no warning
cargo fmt -p taktlog -p taktlog_node                  # taktlog_query keeps the format of its source
```

The first build compiles DataFusion and the upstream crates. `target/` then has approximately 13 GiB, and more after many changes. Measurements use the profile `measure`: the link of `release` needs 15 minutes.

`tests/power_loss.rs` needs other machines with `tests/machines/agent.py`, and it stops them. Never run the agent on your computer without `AGENT_DRY_RUN=1`.

The suites `chaos`, `overload`, `e2e`, and `limits` run with a provider (`TAKTLOG_PROVIDER`): `local`, `agents`, `machines`, or `gcp`. A new fault needs an implementation in `local` and in `machines`. After a change of the agent or of a suite, run it with `agents`:

```sh
TAKTLOG_PROVIDER=agents cargo test -p taktlog --test e2e -- --test-threads=1
```

This prints the commands of the cloud test, and creates nothing:

```sh
TAKTLOG_PROVIDER=gcp TAKTLOG_GCP_PROJECT=<project> TAKTLOG_SCENARIO=smoke,load,long-chaos,power-loss,overload,e2e,limits cargo test -p taktlog_node --test chaos selected -- --ignored --nocapture
```

`TAKTLOG_GCP_NODES=5` makes five machines for nodes, for the scenarios `peak-five` and `peak-query-nodes`. A scenario has its number of nodes in `[nodes]`.

With `TAKTLOG_GCP_CREATE=yes`, it creates machines that cost money: ask the user before each run.

## Rules

- Write documents, comments, and file names in English, in Simplified Technical English. Draw diagrams in Mermaid.
- Do not write names or data of companies, people, services, buckets, or environments into the repository.
- Do not use the product name of upstream in names, flags, metrics, or documents. Crate identifiers are permitted. `NOTICE` and the licence headers name the source, because the licence needs it.
- All tests and their data are in this repository. A test never needs a different project, its programs, or its files, and does not refer to it. Only the import tests name an older system, because they read its format.
- Documents never name a project that is not public, and have no numbers or descriptions of the data of a user.
- Commit or push only when the user asks.
- Use Conventional Commits for each commit and for the title of each pull request: `<type>(<scope>): <text>`, for example `fix(import): refuse a bucket without a catalog`. The types are in `CONTRIBUTING.md`. `scripts/check-title.sh "<text>"` checks a text.
- `main` is protected: each change needs a pull request with green checks. Make a branch, and never push to `main`.
- Review a change with the skill `taktlog-review` (`.claude/skills/taktlog-review/SKILL.md`) before you open a pull request.
- Fill in each section of `.github/pull_request_template.md` for a pull request. Do not tick a line that you did not do.
- Ask the user before an action that costs money, for example a test in a cloud.
- Code from upstream is permitted. Keep its licence files and headers, and add it to `NOTICE`.
- The licence of taktlog is MIT. A dependency must not have the GPL, the LGPL, or the AGPL. `python3 scripts/licenses.py` checks this, and makes the list of the licences for a binary. Run it after a change of the dependencies.

## Rules of the architecture

- **A phase needs its tests from the list "Faults for later phases"** in section 15 of the design. A new kind of fault gets a line in `tests/scenarios/smoke.toml`.
- **Nothing large is released while the lock of the state is held.**
- **The function that applies the log is deterministic.** It has no clock, no random value, no limit of the node, and no access to the bucket.
- **The function that applies the log never calls the catalog.** The catalog holds its lock while it waits for the log. A call is a deadlock.
- **A node without a vote only answers queries.** `Queries::ready(Role::Voter)` selects the nodes for exports and merges. Nothing counts such a node for a majority.
- **A read uses the policy `ReadIndex`, never `LeaseRead`.** A lease trusts the clocks.
- **The number of the generation is the deduplication order**, in the buffer and in the files. Each chunk of a query has the same partition ID.
- **The window of a file of level 1 is the same on all nodes** (`window_of_files`). It is not a setting. The state machine gives it to each row.
- **A query takes the buffer and the file list under one lock.**
- **A flush goes live only after the check of its content.** Its backup is in the bucket before that.
- **Nothing changes the bucket before `Bucket::check`**, on the leader and after a read barrier. A list that grows with the data goes into the log in parts.
- **The log confirms an entry only after a sync, and deletes files only after the sync of the purge position.**
- **A change of `LogEntry`, of its effect, of a message between the nodes, of a snapshot, or of a backup needs a new format.** Increase `NEWEST_FORMAT`, and keep the code that reads and writes the older ones: a node uses the new format only when `State::format` has it. Add a sample with `tests/upgrade.rs`. `net::Hello` never changes. Before the first release, a change without a new format is permitted: then make the sample again.
- **An empty disk does not take part in Raft before the cluster admits it.** An ID of a node never comes back.
- **The name of a Parquet file has the hash of its index and footer.** Each code that writes a file uses `tail::path`. Queries read files only through `TailStore`.
- **A merge keeps the order of the deduplication.** The rule is in `plan::divide`. All files of one flush have the same order. Run the random test of `plan` after each change.
- **A file leaves the bucket only through the trash**, after the grace time and when no backup names it. The only other deletion is `Keeper::remove_orphans`.
- **`Replace` is valid only in the term of its leader.** Its output can be an orphan for the next leader.
- **The import never writes into the old bucket** (`ReadOnly`). Its backup is the last write, after the check that no node of the old system wrote. A change of the reader needs a test with the sample bucket.
- **The caches get rows only from `Feed`.** Code that changes the state without the log calls `Feed::lose`.
- **A refusal of a token is final only after a refresh of the catalog** (`FreshAuth`).
- **Each query goes through `Queries`.** No parser gets the text before the check in `taktlog_query::guard`: a deep query ends the process.
- **A function that can make a large result is in the list of `taktlog_query::growth`.** Check the list after a change of the DataFusion version.
- **The rules of `taktlog_query::divide` depend on the name of a rule of the engine.** Measure a long average after a change of the DataFusion version. Never replace the kept order with a sort.
- **`taktlog_query::bounds` removes only rows that cannot have a partner in the join.** A new form of a condition needs a case in the test that compares both results.
- **The requests of `taktlog_query::ranges` are only a forecast.** A range that is not in it must stay readable. All requests run on the runtime for I/O (`spawn_io`).
- **Nothing that Raft or a write needs waits for the threads of the queries.** A connection stays with the runtime that opened it.
- **`third_party/parquet` has one change: a checksum for each page.** Keep it when the version changes. `damage_in_a_file_never_gives_a_wrong_result` finds its loss.
- **`raft-engine` stays at its commit.** `Engine::sync` in the release 0.4.2 does nothing. Run the tests of the log store after a change of the version.
