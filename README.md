# Grax

Grax is a property-graph database written in Rust. It runs as a server that speaks HTTP and gRPC,
comes with an interactive REPL (`grax`, from `grax-cli`), and uses a Cypher-style query language.
It is a server, not an embeddable database.

The storage engine is RocksDB, behind a backend-neutral boundary, and a database is a directory. A
commit returns only after it has been synced to disk ([`spec/durability.md`](spec/durability.md));
on macOS that sync does not flush the drive's own cache.

`main` is a pre-release line. Grax is not yet production-qualified. The names of the metrics may change before
a release. A closed database can be copied on Apple, Linux and Android platforms, and an open one can be
backed up (`Database::backup`); writers wait while the checkpoint is made and inspected, and resume before
publication. The `grax-server` binary takes an online backup for `POST /admin/backup` and compacts its
database for `POST /admin/compaction`, both over HTTP, on a loopback listener only and with no authentication;
it has no request for a copy.

## Key properties

- **Concurrency model:** one writer and many snapshot readers. Reads see a consistent snapshot, and
  a write transaction can read its own writes ([`spec/durability.md`](spec/durability.md)). The
  server runs foreground writes on a single writer lane and reads on a bounded read executor
  ([`crates/grax-server/README.md`](crates/grax-server/README.md)). Background index maintenance
  commits through the storage write gate on its own worker.
- **Query language:** a subset of openCypher 9 with documented deviations
  ([`spec/query-language.md`](spec/query-language.md)).
- **Interfaces:** HTTP and gRPC, sharing one wire contract
  ([`spec/wire-format.md`](spec/wire-format.md), [`crates/grax-server/proto/grax.proto`](crates/grax-server/proto/grax.proto)).
- **REPL:** `grax` connects to a running server or opens a database directly.
- **Safety:** every crate library sets `#![forbid(unsafe_code)]`.

## Workspace layout

| Path | Role |
|---|---|
| [`crates/grax-core`](crates/grax-core) | Ids, `Value`, recursive `ResultCell`, comparison regimes, memory governor |
| [`crates/grax-storage`](crates/grax-storage) | `Catalog`/`Storage` traits, `LocalRead` and `SnapshotRead` read products, the shared write gate, index scheduler |
| [`crates/grax-topology`](crates/grax-topology) | Adjacency views over storage read products |
| [`crates/grax-traverse`](crates/grax-traverse) | Traversal executor: operator pipeline, row frames, execution context |
| [`crates/grax-index`](crates/grax-index) | Planner-facing `Index` trait (cardinality, index selection) and separate seek functions. Index DDL lives in `grax` and `grax-storage` |
| [`crates/grax-query`](crates/grax-query) | Lexer, parser, AST, planner, executor |
| [`crates/grax-wire`](crates/grax-wire) | Wire format: JSON and protobuf DTOs, codec, fixtures |
| [`crates/grax`](crates/grax) | Core database library (`Database`, sessions, transactions) plus structured logging |
| [`crates/grax-server`](crates/grax-server) | Writer lane, bounded read executor, HTTP and gRPC |
| [`crates/grax-cli`](crates/grax-cli) | The `grax` REPL binary |
| [`crates/grax-testkit`](crates/grax-testkit) | Dev-only oracle model, generators, fakes, vector loader |
| [`crates/fence-windows`](crates/fence-windows) | Windows file-fence shim (placeholder stub) |
| [`frontend/`](frontend) | Browser console (in development) |
| [`xtask`](xtask) | Workspace automation: gates, feature policy, wire contract, coverage |
| [`bench/`](bench) | `graxbench` crate and Grax vs Neo4j harness |
| [`spec/`](spec) | Normative specs |
| [`testkit/vectors/`](testkit/vectors) | Machine-checkable test vectors for the specs |
| [`scripts/`](scripts) | Helpers for loading data and running queries |
| [`spikes/`](spikes) | Throwaway architecture spikes, each in an isolated workspace |

## Quick start

Requirements: Rust 1.100.1 (pinned in [`rust-toolchain.toml`](rust-toolchain.toml); rustup installs it
automatically); `protoc` on `PATH` or in `PROTOC`, which the `grax-server` build script needs to
generate gRPC code; and a C++ compiler and libclang, which building RocksDB needs.

```sh
cargo build --workspace
```

Windows is not supported yet: `fence-windows` is a stub, so the storage layer does not build there.

Start the HTTP server in one terminal
([`crates/grax-server/examples/serve.rs`](crates/grax-server/examples/serve.rs)):

```sh
cargo run -p grax-server --example serve
```

It takes two optional positional arguments after `--`: a database path (a directory; default
`grax.db`, created if missing) and a bind address (default `127.0.0.1:8080`). The example serves HTTP only and binds loopback
only; it rejects non-loopback addresses.

The server requires a request to name it by an IP address or `localhost` and to carry no `Origin`
header, and over HTTP a method other than `GET` or `HEAD` needs `Content-Type: application/json`
([request headers](spec/wire-format.md#request-headers)). So give a client an address or
`localhost`: a server reached by a name (a container's or machine's host name,
`host.docker.internal`) must be called by its IP address or through `localhost`. The server's log
names the rule that refused a request.

Warning: there is no authentication or TLS yet: any program that can connect can read and change all
the data. Do not keep data in it that you cannot lose. This applies to both the example server and the
`grax-server` binary.

In a second terminal, connect with the REPL
([`crates/grax-cli/src/main.rs`](crates/grax-cli/src/main.rs)). This starts an interactive session:

```sh
cargo run -p grax-cli -- connect http://127.0.0.1:8080
```

To run one statement and exit instead, pass `-c`:

```sh
cargo run -p grax-cli -- connect http://127.0.0.1:8080 -c 'CREATE (:Person {name: "Ada", age: 36})'
cargo run -p grax-cli -- connect http://127.0.0.1:8080 -c 'MATCH (p:Person) RETURN p.name AS name, p.age AS age'
```

Type `:help` in the REPL for its meta-commands. Both modes support, for example, `:explain <query>`,
`:profile <query>`, `:schema`, `:indexes` and `:quit`. `:begin`, `:commit` and `:rollback` work only
in a local session, started with `grax open <path>` or entered with `:open <path>`; a REPL connected to a server rejects them.

In a session, a statement ends with `;`. `:source <file>` runs statements from a file, nested at most
16 deep. The history of lines is kept only when `GRAX_HISTORY_FILE` names a file. `connect` takes
`http://` URLs only. From a server the REPL reads an answer of at most 10 MiB, the server's default
response limit; `LIMIT` keeps a result smaller. A server set to a higher limit can send more: the
REPL then reports the size, and for a read that is a failure. For a write it reports that the write
was committed but its result could not be shown, if the start of the answer shows that; otherwise
the outcome is unknown.

A run that is not interactive (`-c` or piped input) exits with `0` for success, `1` for a failure, `2`
when the outcome of a write is unknown and `3` when a write was committed but its result could not be
shown; a script must not repeat that write. A script (`-c`, piped input or `:source`) stops at an
unknown command, at a command that is not on its own line, and at a `:begin`, `:commit` or `:rollback`
that cannot be carried out. A line typed in a terminal keeps its error and the session goes on.

`grax open <path>` opens an existing database directory directly. It cannot open a database that a
running server holds, so stop the server first.

`grax import <new-db>` makes a new database from CSV files in the header format of
`neo4j-admin database import`: see [`crates/grax-cli/IMPORT.md`](crates/grax-cli/IMPORT.md).

Without the REPL, [`scripts/grax-query.sh`](scripts/grax-query.sh) sends a query to the HTTP server
(it needs `curl` and `python3`):

```sh
bash scripts/grax-query.sh 'MATCH (p:Person) RETURN p.name AS name, p.age AS age'
bash scripts/grax-query.sh --health
```

The example server has no authentication or TLS; see Quick start above for what it requires. The
`grax-server` binary serves HTTP on `127.0.0.1:7474` and gRPC on `127.0.0.1:7475` by default; the
example serves HTTP only.

## Query language

Defined in [`spec/query-language.md`](spec/query-language.md). Supported, per that spec:

| Area | Supported |
|---|---|
| Reading | `MATCH` with `WHERE` (5.2); a node named by `id()` is looked up directly. The parser accepts comma-separated patterns. The binder requires connected patterns and rejects general disjoint ones. It admits specific correlated and uncorrelated cases, for example two independently matched nodes that a following `CREATE` connects with a relationship |
| Generators | `UNWIND [1, 2, 3] AS x`, `UNWIND $list AS x`, or any list expression without an aggregate; only as the first clause or directly after `WITH` (5.3) |
| Projection | `WITH` and `RETURN` with `DISTINCT`, `AS`, `ORDER BY`, `SKIP`, `LIMIT`; an item without `AS` is named by its text (5.4) |
| Writing | `CREATE`, `SET` (property, labels, `=` and `+=` maps), `REMOVE`, `DELETE`, `DETACH DELETE` (5.5) |
| Indexes | `CREATE INDEX ON :Label(property)` and `DROP INDEX ON :Label(property)` (5.7) |
| Plans | `EXPLAIN` and `PROFILE` prefixes (5.1) |
| Expressions | Boolean, comparison, arithmetic, `IS [NOT] NULL`, `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS`, lists, `+` to join and extend them, parameters (`$name`), function calls, their names in any case (`size()` of a list among them), `CASE` (3) |
| Not supported | `MERGE`, `CALL`, `OPTIONAL MATCH` (rejected as unsupported, 6.1.1); backtick-quoted names (2.3); among others, `UNION`, `RETURN *`, `count(DISTINCT x)`, `[:A\|B]`, named paths, map literals as values, `x[0]` and a `;` ending the query text sent to the server or the library (3.2, 4, 9) |

A `MATCH` that looks a node up by a value taken from `UNWIND` or `WITH` needs an online index on that
label and property; without one the statement is refused. The library and the REPL name the label and
property in the error; over HTTP and gRPC the answer is the fixed text of the code. Create the index
first and wait until it is online.

A text or list that an expression builds may take at most a sixteenth of the database's memory
budget, with that limit kept between 4 MiB and 64 MiB. The values that a statement keeps are charged
to the budget, a large one before the next is made, and a statement that would pass the budget is
refused; values in flight, small amounts, and what the allocator adds come on top
([spec 6.4](spec/query-language.md)). Over a server, one value of an answer is at most 1 MiB as
encoded.

Value, result and aggregate semantics are pinned in
[`value-semantics.md`](spec/value-semantics.md), [`resultcell-semantics.md`](spec/resultcell-semantics.md)
and [`aggregate-semantics.md`](spec/aggregate-semantics.md).

## Wire protocol and API

| What | Where |
|---|---|
| HTTP routes (`POST /query`, `POST /query/cancel`, `GET /health`, `GET /ready`, `GET /metrics`, `GET /indexes`, `POST`/`DELETE /indexes`, `GET /index-jobs/{id}`, `GET /schema`, `POST /admin/compaction`, `POST /admin/backup`) | [`crates/grax-server/README.md`](crates/grax-server/README.md) |
| JSON and protobuf contract, value encoding, errors | [`spec/wire-format.md`](spec/wire-format.md) |
| gRPC service `Grax` (exactly four RPCs: `Run`, `Schema`, `Health`, `Cancel`) | [`crates/grax-server/proto/grax.proto`](crates/grax-server/proto/grax.proto) |
| In-process Rust API (`Database`, `Session`, `ReadTxn`, `WriteTxn`) | [`crates/grax/README.md`](crates/grax/README.md) |
| Durability, ACID model, admission and bounded writes | [`spec/durability.md`](spec/durability.md) |

## Testing

```sh
cargo test --workspace
cargo nextest run --workspace          # config: .config/nextest.toml
cargo nextest run -p grax-storage      # one crate
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo xtask gate all                   # full gate
```

The gate requires [`cargo-nextest`](https://nexte.st), `curl` with HTTP/2 and, for the branch coverage of
`grax-wire`, a nightly toolchain with `llvm-tools`:

```sh
rustup toolchain install nightly
rustup component add llvm-tools --toolchain nightly
```

The gate runs the Python tests with `python3`; they need no packages and run on Python 3.9 or later (they have
been run with 3.9, 3.12 and 3.15). The full gate on Linux needs 3.12 or later: an older one skips one more test, and
the gate fails when fewer tests run than `xtask/test-counts.txt` records. `cargo xtask ci` runs the same stages and adds
a locked release build. `cargo xtask` also provides `feature-policy`, `wire-contract`, `production-binary`
and `coverage` stages ([`xtask/src/main.rs`](xtask/src/main.rs)). The `production-binary` stage also starts
the release `grax-server` and `grax`.

## Benchmarks

- `cargo bench -p grax-core` runs the criterion smoke benchmark.
- [`bench/`](bench) holds a Grax vs Neo4j harness over one generated dataset. Answer parity between
  the engines is checked before the later query measurements. It also contains
  the Python and shell drivers and a `graxbench` crate that defines the dataset. This README does not
  give a one-line run command for it.
- Performance floors and targets are defined in [`spec/perf-contract.md`](spec/perf-contract.md).

## Status and invariants

- Pre-release and not yet production-qualified. A closed database can be copied, and an open one backed up by checkpoint, on Apple, Linux and Android platforms ([`spec/durability.md`](spec/durability.md)); writers wait while the checkpoint is made and inspected, and resume before publication.
- Rust 1.100.1 (minimum supported 1.95); every crate library sets `#![forbid(unsafe_code)]`.
- Normal (non-dev) dependencies between shipping crates flow one way only, enforced by `cargo xtask feature-policy`. Dev-dependencies, such as between `grax` and `grax-testkit`, are outside that rule.
- Topology is dispatched by enum, not `dyn Trait`. There is no general join operator in v1.
- In the shipping crates, tokio is used only in `grax-server`, and never with `rt-multi-thread`.
- `grax-wire` stays a leaf crate. The in-process `grax` library stays runtime-free.
- A directory confirmed to be left by an interrupted create that `destroy` refuses because its family inventory is incomplete is deleted by hand and carries no Grax marker file; a refusal because the store is held, not removable or unreadable for lack of permission is a different case ([`spec/durability.md`](spec/durability.md) section 4).
- Windows is not supported yet; `fence-windows` is a placeholder stub.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
