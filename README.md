# Grax

Grax is an embeddable property-graph database written in Rust. It ships as a library (`grax`), an
HTTP/gRPC server (`grax-server`), and an interactive REPL (`grax`, from `grax-cli`), and it speaks a
Cypher-style query language.

The storage layer currently runs on [redb](https://github.com/cberner/redb). A move to RocksDB is
planned in [`rocksdb/`](rocksdb/00-README.md), and [`rocksdb/MIGRATION.md`](rocksdb/MIGRATION.md)
tracks its status.

## Workspace layout

| Path | Contents |
|---|---|
| `crates/grax-core` | IDs, `Value`, recursive `ResultCell`, comparison regimes, memory governor |
| `crates/grax-storage` | Catalog/storage traits, `ReadView`, `WriteGate`, redb backend |
| `crates/grax-topology` | Adjacency/topology views over storage *(stub, see below)* |
| `crates/grax-traverse` | Traversal engine *(stub)* |
| `crates/grax-index` | Planner-facing index trait: seek, DDL, cardinality |
| `crates/grax-query` | Lexer, parser, AST, planner, executor |
| `crates/grax-wire` | Wire-format codec *(stub)* |
| `crates/grax` | Embedded facade: public API and structured logging |
| `crates/grax-server` | Writer lane, bounded read executor, HTTP (`axum`) and gRPC (`tonic`) |
| `crates/grax-cli` | `grax` REPL shell |
| `crates/grax-testkit` | Dev-only oracle model, generators, fakes, vector loader |
| `crates/fence-windows` | Windows-only storage shim *(stub)* |
| `xtask` | Workspace automation: gates, CI mirror, coverage *(stub)* |
| `bench/` | `graxbench` crate, Python/shell harnesses, Neo4j comparison, results |
| `spec/` | Normative specs: durability, wire format, value and aggregate semantics, perf contract |
| `spikes/` | Throwaway architecture spikes, each its own isolated Cargo workspace |
| `rocksdb/` | redb to RocksDB migration plan, phase specs, and evidence |
| `scripts/` | Helper scripts for loading data and running queries |

> **Note:** `grax-topology`, `grax-traverse`, `grax-wire`, `fence-windows`, and `xtask` are
> currently empty placeholders. They let the workspace resolve, but the build will fail until the
> real crates are restored.

## Requirements

- Rust 1.90 (pinned in `rust-toolchain.toml`; rustup installs it automatically)
- `protoc` on `PATH` (or set `PROTOC`); `grax-server`'s build script needs it to generate gRPC code
- Optional: [`cargo-nextest`](https://nexte.st) (config lives in `.config/nextest.toml`)

## Build and test

```sh
cargo build --workspace
cargo test --workspace                 # or: cargo nextest run --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo bench -p grax-core

cargo xtask gate <phase>               # fmt + clippy + build + tests
cargo xtask ci                         # full local CI mirror
```

## Running

```sh
cargo run -p grax-cli                  # interactive REPL
cargo run -p grax-server --example serve   # see crates/grax-server/README.md
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
