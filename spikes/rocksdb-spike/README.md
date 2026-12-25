# RocksDB native-build qualification spike

This throwaway workspace qualifies the exact RocksDB binding and native build selected by RD-011.
It is separate from both the root workspace and the existing P0B package in `spikes/`.

The `runtime` package carries RD-011's selected dependency declaration verbatim. The `static`
package differs only by selecting `bindgen-static`, allowing the two modes to be built separately
without Cargo feature unification. Both packages compile the same safe consumer, which configures
LZ4 and bottommost Zstandard compression, creates and uses a multi-threaded column-family handle,
and round-trips a value through a database on `/bench`.

Run the modes separately:

```sh
cargo build --locked --release -p rocksdb-spike-runtime
cargo run --locked --release -p rocksdb-spike-runtime -- /bench/rocksdb-spike-runtime-manual

cargo build --locked --release -p rocksdb-spike-static
cargo run --locked --release -p rocksdb-spike-static -- /bench/rocksdb-spike-static-manual
```

Each probe path must not already exist, must have a parent on `/bench`, and must use a directory name
beginning with `rocksdb-spike-`. The probe destroys only the database it created at that path after
all handles are dropped.

For a cold qualification, set `CARGO_TARGET_DIR` to a distinct path that has never existed and time
the build with `/usr/bin/time`. A clean target is not a cold registry fetch: record Cargo's source-
cache and network state separately. Never build both packages in one Cargo invocation, because that
would unify the mutually exclusive bindgen features and invalidate the result.

Successful compilation and execution establish build reachability only. They are not evidence for
adopting RocksDB and make no transaction, durability, concurrency, or performance claim.

## Current-redb workload consumer

`redb-baseline` is the standalone redb 4.2.0 consumer of the engine-neutral `workload` package. Its
bounded command creates a new database file on `/bench`, executes one canonical matrix coordinate,
scans the stored tables through the shared oracle, and emits a result only after graph and physical
commit identities agree. This bounded path is correctness proof, not admitted performance evidence.

```sh
cargo run --offline -p rocksdb-spike-redb-baseline --bin redb-baseline -- \
  --database /bench/rocksdb-redb-baseline-manual.redb \
  --device nvme1n1 \
  --payload imdb --regime ingest --sync true \
  --growth-edges 0 --grouping 100 --edge-count 1001 --cache-mib 128
```

The target must not exist. Add `--delete-after-verify` only when the exact created file should be
removed after successful verification. `sync=false` is emitted as non-durability-equivalent and is
never interchangeable with redb's immediate-commit arm.

The binary also exposes closed evidence operations: `record-attempt` writes one immutable raw
attempt, `admit` writes a separate Slice-2 decision without changing the raw bytes, `summarize`
recomputes a cell summary from at least three accepted raw/decision pairs, and `verify-artifact`
checks canonical content identity. Use each subcommand's `--help` for its exact contract. These
interfaces do not call or extend the Slice-1 Python validator.

`candidate` derives a metric-free comparison contract from one immutable admitted summary;
`comparison-eligibility` reports only whether two engine arms have like-for-like logical work and
same-day alternating execution. A result without direct weight remains a valid redb baseline.
`rerun-selection` emits the exact arm needed for later pairing. `publish-baseline` accepts only the
complete 128-cell redb census and emits references plus fixed limitations—never RocksDB numbers, a
ratio, a G0 verdict, or a readiness or migration-safety claim. `verify-baseline` rebuilds that
closed index from its summaries.

The authoritative campaign uses the same binary's `preflight`, `campaign-init`, `campaign-run`,
`campaign-status`, `campaign-verify`, and `campaign-finalize` commands. Run the release binary
inside `MEM=12G CPUS=16 bench/run-in-cgroup.sh`. The content-addressed schedule contains 384 slots:
all 96 base repetitions first, then the 1M, 5M, and 10M growth blocks. Every attempt receives a
fresh frozen-host check and `linux_drop_caches_v1` reset. Append-only events make interruption and
rerun history explicit; an exact attempt database is removed only after its raw result, admission,
and terminal checkpoint have been durably reread. Finalization remains impossible until all 128
cell summaries verify.
