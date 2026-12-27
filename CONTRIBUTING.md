# Contributing to taktlog

Thank you for your help. For a large change, open an issue first, so that we can agree on the design before you write the code.

## Build and test

You need Rust (`rust-toolchain.toml` has the version), `clang`, `cmake`, `protoc`, and Python 3. On Ubuntu:

```sh
sudo apt-get install build-essential clang libclang-dev cmake pkg-config libssl-dev protobuf-compiler python3-dev
```

The commands are in the `justfile`. Install [just](https://just.systems) with `brew install just` or `sudo apt-get install just`. `just` without a name shows all recipes. The CI uses the same recipes for a pull request:

```sh
just check    # format, clippy, licences
just test     # all tests, one group after the other
```

`just suite cluster a_flush` runs one test. Without `just`, copy the commands from the `justfile`: they are usual `cargo` commands.

The first build compiles DataFusion and needs approximately 25 GiB of disk space with all tests.

[AGENTS.md](AGENTS.md) has more about the tests, and the rules of the architecture. They are for people too. Read them before you change `crates/taktlog_node`.

## Commits and pull requests

We use [Conventional Commits](https://www.conventionalcommits.org): `<type>(<scope>): <text>`. The scope is optional.

| Type | Use |
|---|---|
| `feat` | A new function |
| `fix` | A correction of a fault |
| `perf` | The same result, faster or with less memory |
| `refactor`, `test`, `docs` | No change for a user |
| `build`, `ci`, `chore` | Dependencies, workflows, other work |
| `revert` | Takes back an earlier commit |

- An incompatible change has a `!` before the colon, and a line `BREAKING CHANGE: <text>` that says what an operator must do.
- Write the text as an instruction and with a small first letter: `fix(import): refuse a bucket without a catalog`.
- **The title of the pull request must have this form too.** It becomes the commit on `main`, because we squash pull requests. A check examines it.
- `main` is protected. Each change needs a pull request, and all checks must be green.
- [The review skill](.claude/skills/taktlog-review/SKILL.md) has the questions that a review must answer. In Claude Code, `/taktlog-review` starts it.
- One pull request has one subject. Each correction of a fault has a test that fails without it.
- Write code comments and documents in simple English, with short sentences.

## Updates of dependencies

Renovate makes the pull requests (`renovate.json`, `.github/workflows/renovate.yml`). It runs each hour.

- A new version must be 7 days old. A security update comes at once.
- The versions of the engine belong together: the upstream crates, DataFusion, Arrow, Parquet, `openraft`, `raft-engine`, `jemalloc`, and Rust. Renovate shows them in the issue "Dependency Dashboard", and makes a pull request only after you select one there. A security update does not wait for this.
- Renovate changes only the crates that a `Cargo.toml` of taktlog names. For the other crates in `Cargo.lock`, look at the Dependabot alerts of the repository, and use `cargo update -p <crate>`.

The workflow needs the secret `RENOVATE_TOKEN`: a fine-grained token for this repository only, with read and write access to contents, pull requests, issues, commit statuses, and workflows, and read access to Dependabot alerts.

## Releases

A tag makes a release. The version is in `Cargo.toml`, below `[workspace.package]`:

1. Change the version in a pull request, for example `chore: release 0.2.0`. Run `cargo check` so that `Cargo.lock` has it too.
2. Do the test of a real upgrade: `just test-upgrade <path of the older binary>`.
3. After the merge, make the tag on `main`: `git tag v0.2.0 && git push origin v0.2.0`.

The workflow examines the version, runs all tests, builds the binaries for Linux and macOS, and makes the release with its notes. It runs the end-to-end tests with each packed binary, and starts the image on both processor types, as one node and as a cluster of three, and then sends it to Docker Hub with the secret `DOCKERHUB_TOKEN`. A tag such as `v0.2.0-rc.1` gives a pre-release.

## Licence

Your contribution gets the [MIT licence](LICENSE). Send only code that you wrote, or that has a licence that permits this. Name the source of code from others in [NOTICE](NOTICE). Code with the GPL, the LGPL, or the AGPL is not possible.
