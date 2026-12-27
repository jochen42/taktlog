#!/bin/sh
# Installs what the build needs on a machine of GitHub Actions.
set -eu
if [ "$(uname)" = Darwin ]; then
  brew install --quiet protobuf just
else
  # The outputs of the build need more space than the machine has free.
  sudo rm -rf /usr/local/lib/android /usr/share/dotnet /opt/ghc /usr/local/.ghcup
  sudo apt-get -qq update
  sudo apt-get -qq install -y build-essential clang libclang-dev cmake pkg-config libssl-dev \
    protobuf-compiler python3-dev just >/dev/null
fi
# rust-toolchain.toml has the version.
rustup toolchain install
df -h .
