#!/bin/sh
# Enables LLVM source-based coverage for workspace crates without instrumenting third-party deps.
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

# Cargo calls this as RUSTC_WRAPPER for every crate. It hands on to kache where that is installed,
# which caches no crate that Cargo builds through RUSTC_WORKSPACE_WRAPPER.
set -eu

rustc=$1
shift

instrument=0
case "${CARGO_MANIFEST_DIR:-}/" in "$GITHUB_WORKSPACE"/*) instrument=1 ;; esac
prev=""
for arg in "$@"; do
  case "$prev $arg" in
    "--crate-name build_script_"* | "--crate-type proc-macro") instrument=0 ;;
  esac
  prev=$arg
done

if [ "$instrument" -eq 1 ]; then
  set -- "$@" -C instrument-coverage
fi
if command -v kache > /dev/null; then
  exec kache "$rustc" "$@"
fi
exec "$rustc" "$@"
