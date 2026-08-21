#!/bin/sh
set -eu

repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
toolchain="$repo/.toolchain/arm-focal"

exec "$toolchain/usr/bin/arm-linux-gnueabihf-gcc-15" \
    --sysroot="$toolchain" "$@"
