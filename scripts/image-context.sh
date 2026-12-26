#!/bin/sh
# Makes the directory for the build of the image from archives of a release:
# scripts/image-context.sh <directory> <archive>...
set -eu
out=$1
shift
mkdir -p "$out/licences" "$out/data"
for archive in "$@"; do
  case "$archive" in
    *-x86_64-linux.tar.gz) arch=amd64 ;;
    *-aarch64-linux.tar.gz) arch=arm64 ;;
    *) echo "not an archive for Linux: $archive" >&2; exit 1 ;;
  esac
  mkdir -p "$out/$arch"
  tar -xzf "$archive" -C "$out/$arch" --strip-components=1
  for file in LICENSE NOTICE THIRD_PARTY_LICENSES.txt; do
    mv "$out/$arch/$file" "$out/licences/"
  done
done
