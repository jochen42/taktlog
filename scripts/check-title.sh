#!/bin/sh
# Checks that a text is the first line of a conventional commit: scripts/check-title.sh "<text>"
set -eu
types='feat|fix|perf|refactor|docs|test|build|ci|chore|revert'
if ! printf '%s\n' "$1" | grep -qE "^($types)(\([a-z0-9_-]+\))?!?: [^ ].*"; then
  echo "Not a conventional commit: $1"
  echo "Use <type>(<scope>): <text>, for example: fix(import): refuse a bucket without a catalog"
  echo "Types: $types"
  exit 1
fi
