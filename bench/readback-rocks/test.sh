#!/usr/bin/env bash
# Checks the read-back program: format, lints and tests, against the locked versions. It is outside
# the root workspace, so the workspace's commands do not reach it.
set -euo pipefail

cd "$(dirname "$0")"
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
