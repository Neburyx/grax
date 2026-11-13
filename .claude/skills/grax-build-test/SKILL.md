---
name: grax-build-test
description: Grax build, test, lint, bench, and coverage commands (cargo/xtask), including the A5/A6 coverage-gate details and the llvm-cov workaround. Use when building, testing, linting, benchmarking, or running coverage gates for the Grax workspace.
---

# Grax build & test commands

```
cargo build --workspace                        # build all crates
cargo test --workspace                         # run all tests (nextest optional: cargo nextest run)
cargo test -p grax-testkit --test phase0c_gate # a specific phase gate
cargo xtask gate 0c                            # fmt --check + clippy -D warnings + build + tests
cargo xtask ci                                 # full local CI mirror (adds release build)
cargo bench -p grax-core                       # criterion benchmarks (smoke bench wired)
cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings  # lint
cargo run -p xtask -- coverage --profile a5    # A5 coverage gate (>=80% lines, six packages)
cargo run -p xtask -- coverage --profile a6    # A6 coverage gate (100% lines+branches, grax-wire)
```

**Coverage.** `cargo-llvm-cov` cannot be installed here (the Artifactory mirror cannot serve its
tarball), so `cargo run -p xtask -- coverage` drives `llvm-profdata`/`llvm-cov` — which ship via
rustup's own `llvm-tools` component — directly. Thresholds, package sets, and test filters are
compiled-in constants in `xtask/src/coverage/profile.rs`, not CLI flags, so an acceptance criterion
cannot be relaxed from a shell invocation. `--profile a6` needs the nightly toolchain (branch coverage
is nightly-only): `rustup toolchain install nightly && rustup component add llvm-tools --toolchain
nightly`.
See ADR-072.
