#!/bin/sh
# Starts three nodes from an image, and examines that no row is missing after the loss of a node:
# scripts/test-image-cluster.sh <image>
set -eu
image=$1
name=taktlog-cluster-test-$$
dir=$(mktemp -d)
clean() {
  docker rm -f "$name-1" "$name-2" "$name-3" >/dev/null 2>&1 || true
  docker volume rm "$name-1" "$name-2" "$name-3" "$name-bucket" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -rf "$dir"
}
trap clean EXIT

# Runs a command on a node, until it succeeds.
on() {
  node=$1
  shift
  for _ in $(seq 1 60); do
    if output=$(docker exec "$name-$node" taktlog "$@" 2>&1); then return; fi
    sleep 1
  done
  echo "node $node: $* failed: $output" >&2
  docker logs --tail 30 "$name-$node" >&2
  exit 1
}

# Writes rows, each through a different one of these nodes: write <number of rows> <node>...
rows=0
write() {
  end=$((rows + $1))
  shift
  while [ "$rows" -lt "$end" ]; do
    for node in "$@"; do
      rows=$((rows + 1))
      on "$node" write -d test "t v=${rows}i $((1700000000000000000 + rows))"
    done
  done
}

# Each of these nodes must have all rows.
check() {
  expected="$rows,$((rows * (rows + 1) / 2))"
  for node in "$@"; do
    on "$node" query -d test --format csv "SELECT count(*) AS n, sum(v) AS s FROM t"
    result=$(echo "$output" | tail -1)
    [ "$result" = "$expected" ] || { echo "node $node: $result, not $expected" >&2; exit 1; }
    echo "node $node has all $rows rows"
  done
}

od -An -N32 -tx1 /dev/urandom | tr -d ' \n' > "$dir/secret"
# The process in the container has a different user.
chmod 755 "$dir"
chmod 644 "$dir/secret"
docker network create "$name" >/dev/null
# With this path, the volume gets the user of the image.
docker run --rm -v "$name-bucket:/var/lib/taktlog" "$image" --version
for node in 1 2 3; do
  docker run -d --name "$name-$node" --network "$name" -v "$name-$node:/var/lib/taktlog" \
    -v "$name-bucket:/bucket" -v "$dir/secret:/secret:ro" "$image" serve --node-id "$node" \
    --first-members "1=$name-1:8182,2=$name-2:8182,3=$name-3:8182" \
    --node-secret-file /secret --without-auth --flush-age 2s \
    --object-store file --bucket-dir /bucket >/dev/null
done
on 1 create database test
write 15 1 2 3
check 1 2 3

echo "node 1 crashes"
docker kill "$name-1" >/dev/null
write 10 2 3
check 2 3
docker start "$name-1" >/dev/null
check 1

echo "node 2 stops"
docker stop -t 30 "$name-2" >/dev/null
code=$(docker inspect -f '{{.State.ExitCode}}' "$name-2")
[ "$code" = 0 ] || { echo "node 2 stopped with the code $code" >&2; exit 1; }
write 10 1 3
check 1 3
docker start "$name-2" >/dev/null
check 2

# The rows are also correct when they come from files.
for _ in $(seq 1 30); do
  on 1 cluster status
  case "$output" in *'"files":0'*) sleep 1 ;; *) break ;; esac
done
case "$output" in *'"files":0'*) echo "no flush: $output" >&2; exit 1 ;; esac
check 1 2 3
echo "the cluster works"
