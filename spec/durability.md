# Grax storage model, durability, ACID & lifecycle (P0A)

The written statement of the storage engine's guarantees and the operational contracts every later
phase inherits. Pins the concrete (provisional) constants that P0B confirms and P1/P3/P5/P7
implement. Cross-refs ADR-002/018/052/055/058/063/065/087.

Companion vectors: `../testkit/vectors/errors.json` (the named error surface for the caps below).

---

## 1. Storage engine (ADR-002/055)

- **redb 4.x** — pure-Rust embedded, ACID, MVCC (single writer / many snapshot readers), **COW
  B-trees over regular file I/O plus a configurable user-space page cache — NOT mmap** (mmap removed
  in redb 0.14.0 as unsound). The performance model is **cache-hit vs. file-read syscall**, not
  page-fault; the cache is part of process RSS and is a **fixed startup reservation** in the memory
  governor (ADR-058, `perf-contract.md`).
- **Pin the exact redb version** and define an **upgrade policy**. The redb *file-format* upgrade
  toolchain is a **distinct contract** from Grax's own schema/codec migration (§6).
- **Larger-than-RAM works** (a disk B-tree with a bounded cache); performance depends on the hot set
  fitting the cache — measured in P0B, never assumed.

## 2. Durability = selected-store `Immediate` (ADR-018)

- `commit()` returns **only after fsync** — persisted-when-it-returns.
- **Disk-full / I/O error** → the transaction **fails and the database stays consistent** (no partial
  state). An `ENOSPC` or other I/O failure surfaces as an `Err(StorageError::Io)` — v1 has no distinct
  `DiskFull` error (P1 crash gate: `disk_full_mid_commit_leaves_consistent_db`).
  - **Known redb-inherited edge (the failure is handle-wide, not transaction-local):** a failed data
    write, `sync`, or `set_len`/file-growth call is returned by redb 4.2.0 as an `Err` — there is no
    panic path. redb then latches the I/O failure and, if a commit was in flight, discards its
    in-memory allocator state, so every later file access on the handle fails until reopen (redb's
    own error text says to close and re-open the database). **Consistency still holds** (redb's
    on-reopen recovery restores a clean state; no corruption, no partial commit), so the *durability*
    guarantee is intact; what differs is the **error surface**: the caller must reopen, not merely
    retry. v1 documents it rather than papering over it.
- **Crash model precision** — `SIGKILL` tests validate **process-crash** safety; **power-loss /
  device** durability is **inherited from redb `Immediate`** (we do not hand-roll a WAL and do not
  over-claim device-level guarantees).
- **Recovery mode = full-repair on unclean open (default); `quick_repair` OFF (P0B-decided).** In
  redb 4.2.0 `set_quick_repair(true)` / `set_two_phase_commit(true)` are **per-`WriteTransaction`**
  settings (not a `Builder`/open option); the recovery strategy is chosen at open by what the file
  contains. P0B measured `quick_repair` as ~**2× commit latency** (a second fsync) buying ~**3×
  faster** recovery; since commits dominate crashes and commit latency is the hard floor (HF-4), v1
  pays the cheaper commit and keeps `quick_repair` a documented **opt-in** for very large DBs whose
  full-repair scan would blow the startup budget. `Durability::None` loses all un-fsynced commits on
  crash (P0B: 0/200k survived) → **`Immediate` is mandatory** for user commits.

## 3. ACID for the declared model (ADR-018)

Not "ACID-ish": **Atomicity** (all-or-nothing txn), **Consistency** (preserves the invariants Grax
*declares* — structural integrity, no dangling edges, index/data agreement incl. the
indexed-property-mutation atomicity rule of `value-semantics.md` §4), **Isolation** (snapshot readers
+ single writer; read-your-own-writes within a `WriteTxn`, ADR-065), **Durability** (`Immediate`).
v1 declares **no general user constraints** — a *smaller declared model*, **not** weaker ACID.

## 4. Single-owner file ownership (ADR-063)

- One Grax **lifetime OS advisory lock** + a **process-local canonical-path registry** guard a
  database path. An independent same-process `open` or a second process gets **`DatabaseBusy`**;
  clones/sessions share the original outer handle.
- The lock is **retained while exclusive maintenance temporarily drops the inner store handle** (§6),
  and a crash releases it via OS handle semantics (**no stale PID files**).
- **Canonical-path / symlink** aliases are resolved so they cannot bypass the lock.
- Opening a **hard-linked** database checks **`st_nlink > 1`** and returns `UnsupportedFile`, a
  deliberately blunt rule that also deflects otherwise-benign transient hard links (a sidecar lock
  cannot give a hard-linked file one portable identity).

## 5. Transaction admission & bounded writes

### Open-snapshot admission
- **`max_open_read_txns`** bounds concurrent storage read snapshots across **in-process and server**
  callers; each open reserves a measured per-handle governor reservation. Exceeding it returns
  **`Busy`** *before* opening another snapshot. (P5's `max_read_concurrency` cannot exceed it.)

### Writer admission
- **`max_write_waiters`**, **FIFO / no-barging**, deadline/cancellation, **one reserved internal
  maintenance retry slot**. Releasing a bounded maintenance batch and reacquiring puts its
  continuation **behind** already-waiting foreground writers. Waiter state is governor-charged.

### Server auto-commit coalescing (ADR-087)
- The dedicated server writer may opportunistically drain up to `max_write_batch_size` already-
  queued plain writes into one physical `WriteTxn` and one `Immediate` commit. Default `32`; `1`
  disables coalescing. The drain never waits for a timer and never includes dispatch/DDL jobs.
- Each request keeps its own terminal result, cancellation/deadline token, registration, and
  bounded response. No success is published before the shared physical commit returns.
- Failure isolation is intentionally physical-batch scoped once a member mutates: a poisoning or
  mutation-bearing statement failure, panic, or late control failure rolls back the transaction;
  the causal member receives its own error and otherwise-successful siblings receive
  `BatchAborted`. A pre-execution cancellation/deadline or an ordinary zero-mutation,
  non-poisoning error is isolated. This is a documented trade-off, not independent storage
  transactions disguised as grouping.
- A shared commit advances the physical `commit_seq` once and emits one combined effects record.
  The exact V5 throughput, p99, fairness, recovery, shutdown, and observability gates remain open;
  grouped throughput is not evidence that HF-4's one-small-commit floor passed.

### Bounded atomic writes (ADR-052/065)
- **`max_write_mutations`**, **`max_write_bytes`** (deterministic *logical* encoded key/value bytes —
  **not** a promise about redb's physical COW amplification), and **`max_detach_relationships`**
  accumulate across an explicit multi-statement `WriteTxn`. Crossing a cap makes the txn
  **rollback-only** (commit cannot preserve an earlier prefix).
- **User statements stay atomic.** An oversized supernode `DETACH DELETE` is **preflighted** and
  returns **`WriteTooLarge`** *before* it mutates the transaction (its self-loop counts once,
  ADR-052); atomic segmentation of one statement is intentionally **not** implied.
- **Eager-write buffer (ADR-065):** a single write statement buffers its entire matched read frontier
  before mutating. That buffer is charged to the **governor query reservation** (like `Distinct`/sort
  breakers, ADR-014/027) — **not** to `max_write_mutations`/`max_write_bytes`, which bound only the
  *produced* mutations. A statement is therefore bounded by the eager buffer's reservation **and** the
  mutation caps; an unbounded single-statement bulk update (`MATCH (n) SET …` over a whole large
  graph) exceeds those bounds, so callers use batches (e.g. `SKIP`/`LIMIT` windows). This is a
  documented v1 user-facing limit (also stated in P4).
- **Maintenance jobs** (index build/drop) have a **separate bounded-batch contract** (ADR-060), one
  bounded transaction per `WriteGate` acquisition.

### In-process write-handle liveness
- An explicit in-process `WriteTxn` holds the **sole writer** until commit/rollback/drop. Rust cannot
  safely revoke an abandoned caller-owned handle, so Grax defines **age telemetry/warnings** and
  documents this as a host responsibility. Network users never receive such a handle (per-request
  auto-commit, P5).

## 6. Storage lifecycle — exclusive maintenance (ADR-063)

A **common exclusive-maintenance protocol** underlies backup/compaction/migration: reject new
user txns/DDL, pause the P3 scheduler + cache builds, cancel queued scheduler gate waits, acquire the
`WriteGate`, quiesce the scheduler/effect consumer, and **drain the transaction registry within
`maintenance_drain_timeout`**. On timeout, reverse the steps (incl. the gate-held cache reset),
restore admission, and return **`Busy { reason, oldest_snapshot_age?, current_write_age? }`** — never
hang, never forcibly invalidate a retained Rust handle.

- **Offline backup** — after a successful drain, close/drop the inner store handle for the **entire
  file copy** into a **same-filesystem staging directory**, fsync files + directory, **atomically
  rename**, fsync parent, then reopen (the outer advisory lock stays held throughout). Manifest
  records **database UUID, `commit_seq`, Grax schema/codec version, selected-store version, size, checksum**;
  restore verifies it before open. A momentary "no writer active" check is **insufficient** — hence
  offline. (Online/hot backup + PITR remain deferred.)
- **Compaction** — same exclusive state (no live txns/savepoints), exposes the selected store's compaction;
  preflights/reports disk headroom, estimated fragmented bytes, blocking duration, cancellation
  boundary, crash/reopen behavior, and whether more compaction remains.
  - **Measured redb trait (P1 `space_amp` gate):** after redb's in-place `compact()`, the file was
    observed at ~4× logical, vs ~1.06× layout framing. That residual is the measured outcome, **not**
    evidence that `compact()` never returns slack: `compact()` relocates high pages into lower free
    pages, drains the pages it frees, and shrinks the file where the layout allows. In-place
    compaction is therefore **not shown** to reclaim the on-disk footprint to framing; the reclaim
    path is the **offline backup/copy-to-a-fresh-file** above (the fresh file only materializes live
    pages). **P7 must measure that the fresh-file copy actually reclaims to ~framing** — that is what
    determines whether the deployed footprint at scale is ~1.06× or ~4× of logical. Operators: use
    offline backup/copy for reclaim; in-place `compact()` did not reach framing in the P1 measurement.
- **Migration** — ordinary `open` returns **`MigrationRequired`** for an old supported Grax schema
  (never an automatic surprise). Explicit `grax migrate` / `open_with_migrate` requires a **verified
  offline backup + free-space preflight**, then runs **registered, journaled,
  `(from,to,state,watermark,generation)`, bounded, crash-resumable** steps. Unknown/downgrade refuses
  clearly.
  - **Current boundary:** schema version **3** keeps the version 2 layout (no `in_pair` or
    `node_total_degree` table) and records which storage engine created the database in the
    `storage_engine` metadata key (the engine's name as plain UTF-8 text, `redb` or `rocksdb`,
    written in the same commit that initialises the database). A database of an older schema is
    never opened interchangeably: `open` returns **`MigrationRequired`**, whose diagnostic names the
    engine and schema this build expects and the target kind, schema and recorded engine it found. A
    build that expects an older schema likewise rejects a newer database. `open` also rejects, with
    the same diagnostic, a database whose recorded engine is absent, is another engine's, or is not
    recognised, even when its schema is the current one. Before it opens a target at all, `open`
    also refuses one shaped like another engine's database (a file with the redb header where
    RocksDB is selected, a directory holding the RocksDB `CURRENT` file where redb is selected)
    with the same diagnostic, which carries no schema in that case; a target it does not recognise
    keeps its existing refusal. Under RocksDB, `open` also rejects, with the same diagnostic, a store
    whose column families are not exactly the ones Grax defines (a missing or an extra one, or a
    family listing that cannot be read, for a directory holding `CURRENT`) and a store whose reserved
    `default` column family holds data. Under redb, `open` likewise rejects, with the same
    diagnostic, a database whose tables are not exactly the ones Grax defines (a missing, an extra
    or a wrongly typed table). `create` never replaces, truncates, re-keys or adopts an existing
    target. A target shaped like another engine's database is refused with the same
    migration-required diagnostic (no schema); any other existing target (complete, incomplete,
    empty or unrecognised) is refused with an invalid-argument refusal carrying the intended
    identity and the target's kind. Under redb, an unrecognised directory (an unsupported file) and
    a FIFO keep their existing refusals. No automatic or in-place migration ships in this change;
    the explicit offline migration command remains a later deliverable. Until then, operators must
    retain a verified backup or export of an older database and build a fresh database through the
    supported ingest path.

## 7. Corruption / monitoring

Corruption detection is delegated to redb's open-time checks; Grax additionally exposes **file-growth
and oldest-snapshot-age** telemetry (a long-lived reader pins pages / grows the file — the registry
reports its age, matured into metrics in P7).

## 8. Provisional constants (defaults; configurable; confirmed in P0B)

| Constant | Provisional default | Owner / notes |
|----------|--------------------|---------------|
| `max_write_mutations` | `1_000_000` | per explicit `WriteTxn`, cumulative |
| `max_write_bytes` | `268_435_456` (256 MiB) | logical encoded bytes, cumulative |
| `max_detach_relationships` | `100_000` | preflighted; `WriteTooLarge` above |
| `max_open_read_txns` | `1_024` | in-process + server; `Busy` above |
| `max_write_waiters` | `1_024` | FIFO; + 1 reserved maintenance retry slot |
| `max_write_batch_size` | `32` | server plain-write coalescing; `1` disables (ADR-087) |
| `maintenance_drain_timeout` | `30s` | `Busy` on timeout |
| `max_index_key_bytes` | `2_048` | encoded `OrderKey`; oversize ⇒ unencodable |
| `max_result_nesting_depth` | `64` | `ResultCell` recursion; `ResourceLimit` above |
| `max_log_event_bytes` | `16_384` (16 KiB) | logging record ceiling (ADR-054) |

These are **provisional inputs to P0B**; P0B may tune them (and pins the store cache size + recovery
mode) but a change to a value that feeds a **hard floor** (`perf-contract.md`) is a documented
decision, not a silent edit.
