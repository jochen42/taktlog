# The commands of this repository. `just` shows the list. The CI uses the same recipes.
# Ubuntu 24.04 has just 1.21: use no newer function here.

# No recipe starts a machine in a cloud, also if the shell has a different provider.
export TAKTLOG_PROVIDER := "local"

# Show this list
default:
    @just --list --unsorted

# Format, clippy, and licences: the first check of a pull request
check: fmt-check clippy licences

# Format the code. taktlog_query and taktlog_server keep the format of their source
fmt:
    cargo fmt -p taktlog -p taktlog_node

# Examine the format, and change nothing
fmt-check:
    cargo fmt --check -p taktlog -p taktlog_node

# Clippy, where a warning is an error. First the binary alone: the tests give it more features
clippy:
    cargo clippy --locked -p taktlog -- -D warnings
    cargo clippy --locked -p taktlog -p taktlog_server -p taktlog_node --all-targets -- -D warnings

# Examine the licences of the dependencies, and make THIRD_PARTY_LICENSES.txt
licences:
    python3 scripts/licenses.py

# All tests of a pull request, one group after the other
test: test-node test-faults test-overload test-server

# The node: cluster, log on disk, flush, compaction, import, upgrade, network
test-node:
    cargo test --locked -p taktlog_node --lib --bins \
        --test cluster --test members --test log_store --test process \
        --test flush --test keeper --test import --test caches --test upgrade
    cargo test --locked -p taktlog_node --test network -- --test-threads=1

# Faults of older systems, queries, key figures, and a load with each kind of fault
test-faults:
    cargo test --locked -p taktlog_node --test past_faults --test queries --test key_figures -- --test-threads=2
    cargo test --locked -p taktlog_node --test chaos -- --test-threads=1

# Queries above the limits. Do not run other tests at the same time
test-overload:
    cargo test --locked -p taktlog_node --test overload -- --test-threads=1

# The query path, the API, and three processes of the binary
test-server:
    cargo test --locked -p taktlog_query -p taktlog_server
    cargo test --locked -p taktlog --bins
    cargo test --locked -p taktlog --test e2e -- --test-threads=2

# One suite of the node, or one test of it: just suite cluster a_flush
suite name *args:
    cargo test --locked -p taktlog_node --test {{name}} -- {{args}}

# The real binary with the agents of tests/machines on this computer
test-agents:
    TAKTLOG_PROVIDER=agents cargo test --locked -p taktlog --test e2e -- --test-threads=1

# The end-to-end tests with a different binary, for example the one of a release
test-program program profile="dev":
    "{{absolute_path(program)}}" --version
    TAKTLOG_PROGRAM="{{absolute_path(program)}}" cargo test --locked --profile {{profile}} -p taktlog --test e2e -- --test-threads=2

# A real upgrade from an older binary. Do it before each release
test-upgrade program:
    TAKTLOG_OLD_PROGRAM="{{absolute_path(program)}}" cargo test --locked -p taktlog --test e2e writes_continue

# Damage at each byte of a file, 100 seconds
test-damage:
    TAKTLOG_DAMAGE_STEP=1 cargo test --locked -p taktlog_node --test past_faults damage_in

# A long scenario of tests/scenarios on this computer: long-chaos, load, history, peak
scenario name:
    TAKTLOG_SCENARIO={{name}} cargo test --locked --profile measure -p taktlog_node --test chaos selected -- --ignored --nocapture

# Key figures over a year with 31 million rows, some minutes
measure-year:
    TAKTLOG_STEP=1 cargo test --locked --profile measure -p taktlog_node --test key_figures a_year -- --ignored --nocapture

# Measure the default limits. Needs 32 GiB and no other load
measure-limits:
    cargo test --locked --profile measure -p taktlog --test limits -- --ignored --nocapture --test-threads=1

# The binary target/measure/taktlog, the same profile as in a release
build:
    cargo build --locked --profile measure -p taktlog

# Build and test the image from an archive of a release: just image taktlog-v0.1.0-aarch64-linux.tar.gz
image archive:
    rm -rf target/image
    scripts/image-context.sh target/image "{{archive}}"
    docker build -f docker/Dockerfile -t taktlog:test target/image
    scripts/test-image.sh taktlog:test
    scripts/test-image-cluster.sh taktlog:test

# Three containers of an image as a cluster, with the loss of a node
test-image-cluster image:
    scripts/test-image-cluster.sh "{{image}}"
