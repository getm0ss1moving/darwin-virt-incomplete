#!/bin/sh
set -eu

repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
export RUSTUP_HOME="$repo/.toolchain/rustup"
export CARGO_HOME="$repo/.toolchain/cargo"

exec "$CARGO_HOME/bin/cargo" build \
    --manifest-path "$repo/Cargo.toml" \
    --release \
    --target armv7-unknown-linux-gnueabihf \
    --features linux-dma,zmq \
    "$@"
