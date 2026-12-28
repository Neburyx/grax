# Grax performance contract

The numbers the engine is held to, split into **hard floors** (missing one blocks progress and forces
a design decision or a written ADR amendment) and **aspirational targets** (inform tuning and the
topology cache decision; do not block a gate). Also fixes the **per-`Database` memory budget** (a hard floor by
construction) and the target datasets/workloads. Cross-refs ADR-020/055/058.

> **PROVISIONAL.** Every number here is a *provisional input* to measurement on a **dedicated bench
> host** (not shared CI — wall-clock there is too noisy, ADR-020), which may revise **aspirational**
> targets with real numbers. A **hard floor** that a perf gate misses triggers a **documented design
> decision** (change the storage engine, change adjacency layout, pull the topology cache forward, or
> renegotiate the floor via a **written ADR amendment**) — **never** a silent lowering. Reference
> hardware for the floors below: one modern x86-64 machine, local **NVMe SSD**, warm/hot store cache,
> in-process unless stated. Figures below that are marked as redb history were measured on the engine
> RocksDB replaced; they do not describe the current engine.

---

## 1. Hard floors (blocking; provisional values)

| # | Workload / property | Hard floor (provisional) | Notes |
|---|---------------------|--------------------------|-------|
| HF-1 | Point lookup by index, hot | **p99 < 1 ms** (in-process, single query) | the "seek changes a scan to a seek" success criterion must be *fast* |
| HF-2 | 1-hop expansion, hot, moderate degree (≤ ~100) | **p99 < 2 ms** | one ordered adjacency scan, no per-neighbor edge fetch |
| HF-3 | Sustained single-writer ingest, hot, batched commits | **≥ 50,000 edges/sec** | Coordinator + `Immediate`; batch size documented with the number. **redb history (dev laptop, release, 5k/commit): 59.2k edges/sec — met (indicative).** There the bottleneck was measured to be **alloc/CPU, not fsync** (~200 commits ⇒ fsync ≈ 1 s of 17 s), dominated by **~112 allocs/edge**. Not measured on RocksDB. |
| HF-4 | Single small commit latency (`Immediate` fsync) | **p99 < 5 ms** | device-sensitive. **redb history:** dev laptop (macOS `F_FULLFSYNC`) p99 8.09 ms; **confirmed missed on the designated dedicated host (arm64, macOS, Apple Fabric SSD): p99 5.092834 ms — MISS, ~1.86% over the floor** (pure fsync latency, not a layout defect). Accepted as an open, non-waived gap per ADR-071 — no threshold change; group-commit ingest mode and a genuine x86-64 dedicated-host re-measurement are the two recorded forward paths, neither scheduled yet. Not measured on RocksDB. |
| HF-5 | Engine memory ceiling | **RSS of engine-owned memory ≤ the configured per-`Database` ceiling** (§4) | a floor *by construction* for what the governor accounts (ADR-058). The engine's block cache and write buffers are not yet accounted (§4), so it is **not established**. |
| HF-6 | Larger-than-cache correctness & liveness | **no correctness loss, no unbounded memory** when the working set exceeds the store cache | throughput may drop (file-read cost is real); it must not break or OOM |

A missed hard floor is a measurement doing its job: it surfaces a design decision *before* more is
built on top.

## 2. Aspirational targets (informative; do not block a gate)

| Workload | Aspirational |
|----------|--------------|
| 2-hop / 3-hop expansion, hot | p99 within a small multiple of `HF-2 × hops` |
| Fixed & variable-length pattern match, hot | competitive with Neo4j on the pinned workload set (win or lose, published) |
| Filtered scan (index seed + residual) | seek+filter beats full-scan by the selectivity ratio |
| Mixed read/write | readers unaffected by a concurrent single writer (snapshot isolation) |
| **Layout** amplification (engine-stored / logical) | **≤ 3×** (checked by the `space_amp` test); this is the metric that measures the B+E layout (E adds ~18–32% of logical — the space-for-`edges_between`-speed trade). redb history: ~1.06× measured |
| On-disk **file** amplification | reported, **not** a layout figure. redb history: ~4× after in-place compaction, free space that run did not return. The current engine's on-disk footprint is still to be measured |
| Clean startup / post-crash recovery | seconds-scale at target DB sizes |
| Neo4j comparison | reported per release on the workload set — **an aspirational lens, never a v1 gate.** Two narrow, real exceptions: one gate is on Grax's *own* measured adjacency-throughput floors (defer/adopt/blocked), not on beating Neo4j; another is on the *completeness* of the published comparison (every declared-publishable cell has a real number), not its outcome. Neither requires Grax to win — this row's "win or lose, published" framing (above) still holds. |

**Condition on the next use of `perf-gate` and the Neo4j comparison report.** The records these read do
not name the storage engine they were measured on. Neither is used for a new decision, claim or
published figure until the programs that feed it record the storage engine and both `perf-gate` and the
report refuse a record without one.

## 3. Target datasets (the benchmarks use these)

- **Sizes**: small (~1e5 nodes), medium (~1e7), large (~1e8+ edges).
- **Degree distributions**: low / medium / **supernode** (max degree up to ~1e6) — the supernode case
  drives `edges_between`, bounded `DETACH DELETE`, and the topology-cache decision.
- **Cache residency**: **hot (working set fits the store cache)** vs **larger-than-cache** — *not*
  "in-RAM vs larger-than-RAM". Cold-cache numbers are reported separately.
- **Property width**: **narrow** vs **wide-property** nodes — property width drives inline-record
  rewrite cost on `SET`, so both are measured.

## 4. Per-`Database` memory budget (hard floor, ADR-058)

The **sum** of engine-owned memory must stay under a **stated per-`Database` ceiling**. The governor
enforces this over the reservations it accounts for (the items below); the engine's own block cache and
write buffers are sized from the store budget but not among them yet, so the resident-memory ceiling is **not established** (§4a):

```
store cache (fixed)  +  read-executor query reservations  +  output channels
  +  topology cache  +  dictionaries  +  logging buffers   ≤  ceiling
```

- **Scope**: the governor is owned **per opened `Database`** (not a process-global static). "Per-
  `Database`" = engine-wide across one database's subsystems. Each opened database has its own
  ceiling, so memory use **grows with the number of open databases** (a deployment must budget for
  that).
- **Fixed vs elastic classes** (one RAII API, `MemoryGovernor::try_reserve` → `Reservation`):
  - **Fixed** (reserved at startup, not reclaimable by Grax): the configured **store cache maximum
    plus measured overhead**, minimum dictionary/log buffers, server channel floors. An **impossible
    configuration is rejected before the service opens**.
  - **Elastic** (reserve-before-grow, checked, released on drop): per-query/operator buffers, output
    channels, cache-build allocations, write-txn dictionary overlays, effect sets, eager-write
    frontier buffers, bounded detach/job staging, and a foreground write transaction's pending
    batch (accounted as its logical byte charge).
- **Engine-owned only**: a result already handed to the calling program is **its own** and outside
  the ceiling; queued/server `RowBatch` memory remains **engine-owned and charged until
  serialization/drop**. Because the engine owns its block cache, Grax **reserves the configured store
  cache maximum** rather than pretending it can evict individual pages. The engine adapter accepts
  that size and applies it to the engine's block cache and write-buffer manager, but the engine's
  figures are not yet accounted by the governor, so HF-5 is **not established**.
- **Index cleanup positions are outside the governor.** An open database remembers, for at most 64
  partly cleaned index generations, the key a cleanup resumes after: one key each, no longer than an
  encoded value's `prop_index` key (the index key bound plus 16 bytes). It is retained state, not
  staging, and is not charged.
- **Records a snapshot read holds are not charged.** While a statement runs, its read keeps the raw
  bytes of up to four node or relationship records of at most 2 KiB each: 8 KiB a read. A caller
  that reads through the storage crate directly, outside a statement, keeps them until it drops
  the read.
- **The iterator behind a scan's property reads is not charged.** A statement that reads node records
  in ascending order may hold one engine iterator, which pins blocks and files; it is dropped when
  the node scan is seen to end (a `LIMIT` that stops pulling does not), when a read goes to the
  engine for an earlier node (one served from a kept record does not), and at the end of the
  statement. While a statement waits for its client, it stays.
- **Open adjacency cursors are charged only on query threads.** Where a statement is folded in
  pieces for several threads, their adjacency cursors are charged (4,096 nominal bytes each, and as much for an
  iterator an expansion keeps; an expansion holds both until its input ends). On the statement's own
  thread, when it is not folding a split statement, they are not charged; they follow the number of
  open cursors, not the amount of data. A known limit: the governor is not connected to the topology
  there.
- **Variable-length traversal is `O(depth)` on both storage backings.**
  `VarLengthExpand`'s resumable DFS holds one neighbor cursor per current-path node, so its resident
  state scales with **path depth, not the enumerated-path count** (DFS, never a BFS frontier). On the
  **read-snapshot** backing `Topology::neighbors` is a *streaming*
  engine cursor, and on the **write-transaction** backing it is the transaction-local streaming
  `LocalAdjCursor`; neither path materializes a neighbor buffer, so RYOW-in-a-write traversal gets
  the same streaming `O(depth)` bound as read-path queries.

### 4a. Memory configuration — ceiling, store budget and write-buffer share (ADR-070)

Three budget parameters (`MemoryConfig`, set at open alongside `WriteLimits`), **not** one. `MemoryConfig` also carries
the four pressure thresholds (§4b: percentages of 1 to 100, validated at open, with provisional defaults):
- **`total_ceiling`** — the per-`Database` memory budget above (this hard floor), enforced over the
  governor's reservations. The primary operator knob.
- **`store_cache`** — the selected store's user-space block-cache size, a **fixed** line item in
  the budget. **Modest by design** (see the caveat below), provisional default 256 MiB; defaults to a
  fraction of `total_ceiling` if unset. Applied to the engine as the capacity of one shared block cache.
- **`write_buffer_percent`** — the write-buffer limit as a percentage of `store_cache`, provisional
  default 25, valid 1 to 99, rounded down. It is a soft threshold on the memory write buffers may
  hold, not a separate allocation. The resulting limit must be at least 4 MiB (so the smallest
  accepted `store_cache` at the default is 16 MiB), and `store_cache` may not exceed an eighth of the
  largest `usize`. Applied to the engine as the write-buffer manager's limit. The manager does not
  stall writers, and memtables the engine keeps for conflict checking stay charged, so write-buffer
  use can exceed the limit; `Database::engine_memory` reports the excess as `overshoot`.
  The same observation reports the cache capacity each family sees (a family that differs from the
  configured budget is a typed failure), the three memtable sizes and the table-reader memory, each
  summed over the families. Block-only cache usage, compaction memory and iterator memory are not
  exposed by the engine's safe binding and are reported as such, never estimated.
  **No native-overhead floor is established.** The observation also carries a recorded measurement
  (`MemoryAccounting::native_overhead`): resident memory of a measuring process beyond its baseline
  and beyond the cache's usage, from one measurement of six runs on one macOS arm64 machine (not
  Linux; taken 2026-12-21 UTC and provisional), about 96 to 98 MiB at a 16 MiB store budget and 385 to 394 MiB at 256 MiB in samples tagged as having no write
  transaction open (up to 427 MiB over all samples with a cache reading). These are observed upper readings that mix
  the engine's allocations, memory the allocator kept after freeing it and memory the process held to
  stage writes; they are not a bound, not a reservation and not a live reading, and no configuration
  is accepted or refused on them.

  **The observation's classes** (`MemoryAccounting::classes`) are seven rows, each with a category,
  a bound, a use and its availability, read one after another and not added together because some
  overlap. *Charged*: the shared cache (capacity), the write buffers (a soft threshold, so memtables
  kept for conflict checking can sit above it; the overshoot is observed, not a bound), and
  foreground write batches (the write lane, the governor's write-overlay charge; maintenance writes
  are exempt). *Pinned*: pinned cache pressure (a soft capacity, overlapping the shared-cache row;
  block-only and read-only pinned bytes are not exposed, so it is partial) and governed read
  reservations (a limit on the number of open reads, which implies no limit on bytes; the bytes
  share the query owner and are not attributable per read, so the row is a stated gap with the query
  bytes and the live read count beside it). *Native overhead*, reported only: compaction work (no
  figure is exposed and no allowance exists) and the table-reader bytes (partial: the live table-reader bytes
  only; the recorded readings above are a separate evidence record, not the remainder of this row). A figure the engine does not expose is a stated gap, never an
  estimate.

**Startup validation, reject before serving** (`MemoryConfigInvalid`): `store_cache + fixed_floors +
write_lane ≤ total_ceiling` and the `write_buffer_percent` bounds above, where the **write lane** is `max_write_bytes` (a write transaction
reserves its logical byte charge from the same governor, §4), and the **concurrency-covering guard**
`total_ceiling ≥ store_cache + fixed_floors + write_lane + max_read_concurrency × min_per_query_budget`.
That concurrency guard — not the cache size — is the real scalability check (storage validates the
cache-and-lane-fit-ceiling part, with checked arithmetic; the server's `ServerConfig` adds the
`max_read_concurrency` part). At the shipped defaults the storage sum is 513 MiB and the server sum 641
MiB, both within the 1 GiB ceiling. **Never auto-grab a fraction of host RAM** as a default (good-citizen
etiquette *and*, per the caveat, the performant choice); any future auto-sizing targets
`total_ceiling`, not the store cache, and is opt-in/server-only.

> **Caveat — the budget is not total caching RAM, and a big store cache is not a perf win here
> (ADR-070).** The engine runs with **buffered file I/O** (its default: no direct I/O), so the **OS
> page cache holds the file pages regardless** and a store cache would be a *second* cache on top →
> **double-caching**. Therefore (a) the budget bounds the governor's reservations, not the
> (uncontrollable, reclaimable) OS page cache, and not yet the engine's own block cache and write
> buffers, which the adapter sizes from `store_cache` (the governor reserves the budget; the engine's actual usage is reported by the memory observation, not reserved separately); and (b) a large `store_cache` would **starve** the
> OS cache of RAM and double-store pages — counterproductive at scale. The performant + scalable
> posture is a **modest store cache + leave the bulk of RAM to the OS page cache**; the real levers
> are physical-RAM provisioning (→ OS-cache hit rate), the concurrency budget, and the topology
> cache. Raise `store_cache` only if profiling shows a store-cache miss
> (not an OS-cache miss) is the bottleneck. The setting sizes the engine's block cache and write buffers and the governor's reservation together.
> (redb history: cache size was an RSS knob, not a latency knob, when the file fit OS RAM.)

### 4b. What the pressure classification and the conformance check show

Both are caller-driven **observations**; nothing acts on them. They separate two kinds of bound. The
governor's ceiling is **enforced**: it refuses elastic reservations that would pass it, so governed use above the
ceiling is a defect. The engine's bounds (the write-buffer limit and the cache capacity; pinned bytes are
compared with the full cache capacity) and the resident-memory ceiling are **soft**: they are measured, and an excess is reported as drift.

- **`Database::memory_pressure`** classifies one observation as `Normal` or `Pressure`, with the signals
  raised. There are four, each a percentage threshold of a bound: governed use against the governor's
  ceiling (raised on **reaching** the threshold, because the governor never lets use pass its ceiling),
  and write-buffer usage against its limit, shared-cache usage against its capacity and pinned cache
  usage against the capacity (each raised only **strictly above** its threshold; equality is no signal).
  The classification is stateless and clears as soon as no signal is raised. The thresholds are given at
  create or open, and their defaults are provisional: not derived from a measurement, with no claim that
  they suit any deployment. The pinned percentage (default 50) controls only the pinned **signal**; the
  conformance comparison of pinned bytes is against the full cache capacity. Resident size never enters it. A figure that **failed** to read is listed as
  unverified and never counted clear; a figure the engine does not expose is an expected gap, neither a
  failure nor listed; and an error from the accounting read itself is returned by the call.
- **The conformance check** (`ConformanceSample`, `assess`) takes samples when the caller takes them:
  **no thread, timer or watchdog runs in the background**. It compares a series with the bounds and
  reports a verdict, always with every row and finding listed:
  - `Defect`: governed use over the ceiling; a signal the accounting calls for that the carried
    classification lacks; a carried classification that differs from the recomputed one.
  - `Incomplete`: something required could not be read or applied: a figure of a live sample that failed
    to read, an engine read that failed, a required resident reading or baseline missing, no live
    sample, or an empty series.
  - `Drift`: an excess over a soft bound (the write-buffer limit can be exceeded and is, as memtables
    kept for conflict checking stay charged; resident size and its growth are compared with the ceiling
    in the same way). It is reported, and is not a defect.
  - `Conforms`: none of the above.
  The highest applies (`Defect`, then `Incomplete`, then `Drift`, then `Conforms`). A verdict covers
  the listed samples only, says nothing about what happened between them, and each sample reads its
  figures one after another, so it is **not an atomic snapshot**.
- **Resident size** is the measuring process's own and covers everything in it. The library reads it
  only on Linux (`/proc/self/status`); elsewhere a caller may supply a reading, which the library cannot
  verify. Native allocations beyond what the engine exposes are not accounted and no floor for them is
  derived; compaction and iterator memory are not exposed.
- **Close and reopen** are sampled by a 1 ms sampler between marks set just before and cleared just
  after each call, not at the call's own boundaries, so a sample may fall just outside the call, and a
  window that passes between two samples fails its witness. During those windows the sampler holds only
  a governor handle and the resident reader, so engine figures are not read; the claim there is limited
  to the governor and resident figures.
- **What the tests cover.** Five workloads run at a **minimum budget only** (a 64 MiB ceiling, a
  16 MiB store cache giving a 4 MiB write-buffer limit, an 8 MiB write bound): writes up to the bound,
  readers holding cursors beside writes, maintenance with a contending writer, a backup with writes
  offered, and a close and reopen with a reopen at a changed budget. The sampler runs every 25 ms plus a
  sample after each step. Off Linux the resident reading is a fixed injected figure, so those runs do
  not measure resident memory. A run at the default budget with real resident readings has not been
  made; a probe for it exists and has not been run. No timing is recorded.
- **The server acts on this state for readiness only.** Pressure, or a failure to read it, makes a
  service not ready. After pressure it stays so until the state has been seen clear for 10 s; a
  state that could not be read starts no such hold.
- **Where the server shows it.** The health answer, over HTTP and gRPC, carries `memory_pressure`
  and, among the readiness reasons and holds, `memory_pressure`; `GET /ready` carries the reason and
  the hold. `GET /metrics` has the reason and the hold, `store_memory_pressure` (clear, pressured or
  unknown) and `store_memory_pressure_raised`, which is 1 for each bound that is raised. The server
  log's `readiness changed` lines name the reason and the hold, and the readiness line written at
  start names the reason.

## 5. Workloads (goals measured per workload)

Point lookup by index · 1/2/3-hop expansion · fixed & variable-length pattern match · filtered scan ·
single-writer ingest · mixed read/write · **capped supernode `DETACH DELETE`** · **slow-client**
(client not draining results, server layer). For each: **latency (p50/p95/p99), throughput, memory,
storage amplification**, each tagged hard-floor or aspirational per §1–§2.

## 6. Benchmark methodology (targets here; the measurement method is documented separately)

Separate **in-process vs server vs protocol** overhead; **warm vs cold** cache; pinned
Neo4j/JVM/heap/GC/config; pinned dataset **seed**; index definitions; batch sizes; client concurrency;
hardware/storage medium. Micro-benches (`criterion`) carry saved baselines with a regression gate on
the bench host; the macro **vs-Neo4j** report is published per release — **win or lose** — subject to the condition in §2.
