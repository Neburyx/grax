# Grax

Grax is a property-graph database written in Rust. It is run as a server (`grax-server`, speaking
HTTP and gRPC), with an interactive REPL (`grax`, from `grax-cli`), and it speaks a Cypher-style
query language.

The storage layer runs on [redb](https://github.com/cberner/redb). A move to RocksDB is planned;
[`spikes/rocksdb-spike`](spikes/rocksdb-spike) holds the throwaway feasibility spike and
[`spikes/spike-report.md`](spikes/spike-report.md) its findings.

## Workspace layout

| Path | Contents |
|---|---|
| `crates/grax-core` | IDs, `Value`, recursive `ResultCell`, comparison regimes, memory governor |
| `crates/grax-storage` | Catalog/storage traits, `ReadView`, `WriteGate`, redb backend |
| `crates/grax-topology` | Adjacency/topology views over storage read products |
| `crates/grax-traverse` | Traversal executor: operator pipeline, row frames, execution context |
| `crates/grax-index` | Planner-facing index trait: seek, DDL, cardinality |
| `crates/grax-query` | Lexer, parser, AST, planner, executor |
| `crates/grax-wire` | Wire format: DTOs, codecs and canonical fixtures |
| `crates/grax` | Core database API (`Database`, sessions, transactions) the server and CLI build on, plus structured logging |
| `crates/grax-server` | Writer lane, bounded read executor, HTTP (`axum`) and gRPC (`tonic`) |
| `crates/grax-cli` | `grax` REPL shell |
| `crates/grax-testkit` | Dev-only oracle model, generators, fakes, vector loader |
| `crates/fence-windows` | Windows-only storage shim *(stub)* |
| `xtask` | Workspace automation entry point for `cargo xtask` *(placeholder, see below)* |
| `bench/` | `graxbench` crate, Python/shell harnesses, Neo4j comparison, results |
| `spec/` | Normative specs: durability, wire format, value and aggregate semantics, perf contract |
| `spikes/` | Throwaway architecture spikes, each its own isolated Cargo workspace |
| `scripts/` | Helper scripts for loading data and running queries |

> **Note:** `fence-windows` and `xtask` are placeholder stubs. They let the workspace resolve, but
> `cargo xtask` currently exits with an error, so use the plain `cargo` commands below.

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
```

## Running

```sh
cargo run -p grax-cli                  # interactive REPL
cargo run -p grax-server --example serve   # see crates/grax-server/README.md
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
