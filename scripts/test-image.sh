#!/bin/sh
# Starts one node from an image, and examines that its data stays after a restart:
# scripts/test-image.sh <image>
set -eu
image=$1
name=taktlog-image-test-$$
clean() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker volume rm "$name" >/dev/null 2>&1 || true
}
trap clean EXIT

healthy() {
  port=$(docker port "$name" 8181/tcp | head -1 | sed 's/.*://')
  for _ in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:$port/health" >/dev/null 2>&1; then return; fi
    sleep 1
  done
  echo "the node is not ready" >&2
  docker logs "$name" >&2
  exit 1
}

has_the_row() {
  # The port answers before the node is ready for a query.
  for _ in $(seq 1 30); do
    result=$(docker exec "$name" taktlog query -d test "SELECT v FROM t" 2>&1) || true
    case "$result" in *4711*) return ;; esac
    sleep 1
  done
  echo "wrong result: $result" >&2
  exit 1
}

docker run --rm "$image" --version
docker volume create "$name" >/dev/null
docker run -d --name "$name" -v "$name:/var/lib/taktlog" -p 127.0.0.1::8181 "$image" serve \
  --node-id 1 --first-members 1=127.0.0.1:8182 --without-node-secret --without-auth \
  --object-store file --bucket-dir /var/lib/taktlog/bucket >/dev/null
healthy
for _ in $(seq 1 30); do
  if docker exec "$name" taktlog create database test; then break; fi
  sleep 1
done
docker exec "$name" taktlog write -d test "t v=4711i"
has_the_row
docker stop -t 30 "$name" >/dev/null
code=$(docker inspect -f '{{.State.ExitCode}}' "$name")
[ "$code" = 0 ] || { echo "the node stopped with the code $code" >&2; docker logs "$name" >&2; exit 1; }
docker start "$name" >/dev/null
healthy
has_the_row
echo "the image works"
