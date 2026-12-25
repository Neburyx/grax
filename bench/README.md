# Grax vs Neo4j — benchmark harness

A head-to-head comparison of this repository's Grax engine against Neo4j 5.26 Community, run on one
identical generated dataset, with every comparison verified answer-identical before it's timed.

For the findings this harness has actually produced, see the separate comparison findings write-up
— this file documents the harness itself.

## What makes the comparison meaningful

**One dataset definition, every loader driven from it.** `graxbench/src/lib.rs` is the single source
of truth for the graph: node properties, edge endpoints, and edge weights all come from one
SplitMix64-derived closed form, parameterized by `(nodes, edges_per_node)`. `gen-csv` emits it as
Neo4j bulk-import CSVs; `grax-load` generates the same tuples in-process; `py/graxbench_spec.py`
re-implements the same functions for the Python network clients. `graxbench/tests/spec_parity.rs`
pins the Rust and Python implementations against each other bit-for-bit.

**Verified, not assumed.** `py/parity.py` checks, against the real loaded databases, that (a) the
properties actually stored in each engine match the spec's prediction, (b) both engines report the
same total node and relationship counts, and (c) every workload returns the same answer from both
engines for the same probe key. A semantic divergence between the two query languages is reported as
a finding, not averaged into the numbers.

**Identical probe sequences.** Every workload draws its probe keys from `query_keys(stream, n)`, so
every engine/transport combination answers the same questions about the same nodes in the same order.

**Equal outer resource envelope.** Neo4j runs in a container with `--memory=12g`, no additional swap,
and `--cpus=16` (8 GiB page cache + 3 GiB heap). Every Grax binary, including the HTTP server, runs
under a `systemd-run` scope with the same 12 GiB/no-swap/16-CPU envelope (an 11 GiB reservation budget and
a 4 GiB store cache setting by default; the RocksDB adapter applies that setting as the capacity of its
shared block cache, with a write-buffer threshold of a quarter of it (1 GiB), but the governor does not
yet account for them). A verifier inspects the live scope before starting
the payload and can record the bounded applied facts for evidence. Without this scope, Grax's own caches
and the engine's could use the host's remaining page cache while Neo4j stayed capped. Each engine is measured with the other
stopped.

Relationship-create behavior is identified by `cap.a1.relationship_create.two_anchor` and
`cap.a2.create.fresh_slot_semantics`; see their generated report entries. The historical probe and
load comparison remain evidence, not a current status authority.

## Two further asymmetries worth knowing before reading any number

1. Index-seek forms are identified by `cap.a3.index_seek.inline_literal_equality`,
   `cap.a3.index_seek.parameterized`, and `cap.a3.index_seek.pushed_where`; see their generated
   report entries.
2. The L7 load leg is identified by `cap.legacy.load.offline_bulk_import`; see its generated report
   entry. It remains a footnote rather than a like-for-like headline measurement.

## Layout

| path | role |
|---|---|
| `graxbench/src/lib.rs` | dataset spec, key streams, latency statistics (`Spec::new(nodes, edges_per_node)`) |
| `graxbench/src/load.rs` | the loader logic shared by `grax-load` and `tests/end_to_end.rs` |
| `graxbench/src/bin/gen-csv.rs` | dataset → Neo4j bulk-import CSVs |
| `graxbench/src/bin/grax-load.rs` | Grax loader — `--node-mode {stmt,batch}`, `--phases {all,nodes}` |
| `graxbench/src/bin/grax-read.rs` | in-process read workloads |
| `graxbench/src/bin/grax-write.rs` | in-process write workloads |
| `graxbench/src/bin/grax-serve.rs` | Grax HTTP listener over a loaded database |
| `graxbench/examples/probe-edge-creation.rs` | historical edge-creation probe; interpret through `cap.a1.relationship_create.two_anchor` and `cap.a2.create.fresh_slot_semantics` |
| `graxbench/tests/spec_parity.rs` | Rust↔Python dataset-generator parity (run with `cargo test`) |
| `graxbench/tests/end_to_end.rs` | loads a small graph, checks every workload against the generator |
| `graxbench/src/diff.rs` | Core-P6B-R06's cross-engine disposition/verdict classification (`classify`/`compare`) |
| `graxbench/tests/phase6b_diff.rs` | the real, `#[ignore]`d Grax-vs-Neo4j differential (`phase6b_diff::unbound_create_vs_neo4j`) |
| `py/diff_unbound_create.py` | pure Bolt executor for the R06 differential's Neo4j side — reports raw facts only, no classification |
| `run-phase6b-diff.sh` | the R06 differential's own dedicated lifecycle + gate — see below |
| `py/graxbench_spec.py` | client-side mirror of the dataset spec + the workload statement set |
| `py/runner.py` | the shared client timing harness (one loop for both transports) |
| `py/run_bolt.py`, `py/run_http.py` | Neo4j/Bolt and Grax/HTTP read clients |
| `py/load_neo4j.py` | Neo4j loader, phase-matched to `grax-load` (`--node-mode`, `--edge-mode`, `--phases`) |
| `py/run_writes.py` | write workloads over either transport |
| `py/parity.py` | cross-engine answer/data parity checks |
| `py/summarize.py` | result JSONs → the markdown comparison report |
| `neo4j/neo4j-up.sh`, `neo4j/neo4j-import.sh` | container lifecycle and offline bulk import |
| `run-in-cgroup.sh` | verified equal-resource-envelope wrapper for every Grax process |
| `run-all.sh` | **the single entry point** — build, load (both engines, both parity levels), verify parity, sweep reads/writes, emit the report |
| `readback-rocks/` | writes every row of a closed RocksDB store to a file, for row-by-row comparison; a workspace of its own, checked by `readback-rocks/test.sh` only |
| `run-reads.sh`, `run-cold.sh`, `run-writes.sh` | standalone sweep scripts `run-all.sh` supersedes; kept for targeted re-runs |

All paths inside every script are computed relative to the script's own location (`git worktree
add`-safe), so this harness works whether it lives in a separate worktree or committed directly into
the main repository, as it currently is (`bench/`).

## Running it

Cargo must be invoked with the working directory set to a checkout whose `.cargo/config.toml` does
not point at an internal package mirror — this repository's own working tree has none (see the root
`CLAUDE.md`), so building from the repository root works without extra setup.

```sh
# the whole pipeline, one command — build, load, verify, sweep reads/writes, report
NODES=1000000 EPN=5 BATCH=10000 OPS=2000 bash bench/run-all.sh
```

Environment knobs (all optional; shown with `run-all.sh`'s defaults): `NODES=1000000 EPN=5
BATCH=10000 OPS=2000 THREADS="1 4 16" MEM=12G CPUS=16 CEIL=11264 CACHE=4096 NEO4J_MEM=12g
GRAX_TUNED_EDGE_BATCH=1000000`.

Results land in `bench/results/*.json` (one file per leg) plus `bench/results/REPORT.md` (the
rendered comparison table). `run-all.sh` is resumable in spirit but not automatically: if it's
stopped partway, rerun the specific leg's command directly (each `step "..."` block in the script is
self-contained and shows the exact command it ran) rather than restarting the whole sweep.

To check just the harness's own correctness (no database, no Docker, seconds not minutes):

```sh
cargo test --release --manifest-path bench/graxbench/Cargo.toml --test spec_parity
cargo test --release --manifest-path bench/graxbench/Cargo.toml --test end_to_end
cargo run --release --manifest-path bench/graxbench/Cargo.toml --example probe-edge-creation
```

### Core-P6B-R06: the real Grax-vs-Neo4j differential

`phase6b_diff::unbound_create_vs_neo4j` (`graxbench/tests/phase6b_diff.rs`) is `#[ignore]`d, so
it never runs as part of `cargo xtask gate`, `cargo nextest run --workspace`, or the harness-only
checks above — it requires a real, isolated Neo4j and is its own dedicated gate:

```sh
bash bench/run-phase6b-diff.sh
```

This provisions a fresh, harness-owned Neo4j container (sized for a two-node probe, not the
10M-node sweep), verifies it reports Neo4j 5.26 Community, runs the exact ignored test, and tears
the container/temp data down deterministically on success, failure, or interruption alike.
Missing Docker, an unobtainable image, a wrong Neo4j version, or any incomplete observation makes
this red — there is no skip-to-green path.

By default this only **validates** the current real engines' behavior against the already
committed evidence (`bench/results/phase6b-diff-unbound-create-vs-neo4j.json`) and the delimited
section it publishes in the comparison findings write-up. To (re)generate both from a
fresh real run instead:

```sh
PHASE6B_DIFF_RECORD=1 bash bench/run-phase6b-diff.sh
```

**One-time local setup, this environment only:** this network blocks unauthenticated Docker Hub
pulls of the official `neo4j:5.26-community` image (`403 Forbidden`), the same restriction
`CLAUDE.md` documents for the Cargo registry. Pull it through the existing internal mirror and
retag it locally under the plain name `bench/neo4j/neo4j-up.sh` expects — a one-time step, not a
script change:
