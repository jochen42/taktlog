#!/bin/bash
# Runs on the client: builds the tests, and gives the files to the other machines.
set -ex
export DEBIAN_FRONTEND=noninteractive CARGO_NET_GIT_FETCH_WITH_CLI=true
sudo apt-get -qq -o DPkg::Lock::Timeout=300 update
sudo apt-get -qq -o DPkg::Lock::Timeout=300 install -y build-essential clang libclang-dev cmake \
  pkg-config libssl-dev protobuf-compiler python3-dev git curl >/dev/null
[ -x ~/.cargo/bin/rustup ] || curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain none
. ~/.cargo/env
cd ~/taktlog
cargo build --profile measure -p taktlog_node --bin taktlog-test-node
cargo build --profile measure -p taktlog --bin taktlog
cargo test --profile measure -p taktlog_node --test chaos --test power_loss --test overload --no-run
cargo test --profile measure -p taktlog --test e2e --test limits --no-run
mkdir -p ~/www
cp target/measure/taktlog-test-node target/measure/taktlog crates/taktlog_node/tests/machines/agent.py ~/www/
gcc -shared -fPIC -o ~/www/no_sync.so crates/taktlog_node/tests/machines/no_sync.c
touch ~/www/ok
cd ~/www
# Each call of the clients has its own connection. Without this, the ports are not sufficient.
sudo sysctl -qw net.ipv4.ip_local_port_range="1024 65535" net.ipv4.tcp_tw_reuse=1
setsid nohup python3 -m http.server 8000 >/dev/null 2>&1 </dev/null &
