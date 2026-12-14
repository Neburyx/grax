# Grax performance contract (P0A)

The numbers the engine is held to, split into **hard floors** (missing one blocks progress and forces
a design decision or a written ADR amendment) and **aspirational targets** (inform tuning and the P7
cache decision; do not block a gate). Also fixes the **per-`Database` memory budget** (a hard floor by
construction) and the target datasets/workloads. Cross-refs ADR-020/055/058.

> **PROVISIONAL.** Every number here is a *provisional input to P0B*. P0B measures on a **dedicated
> bench host** (not shared CI — wall-clock there is too noisy, ADR-020) and may revise **aspirational**
> targets with real numbers. A **hard floor** that P0B or any later phase's perf gate misses triggers
> a **documented design decision** (swap storage engine per ADR-002, change adjacency layout, pull the
> topology cache forward, or renegotiate the floor via a **written ADR amendment**) — **never** a
> silent lowering. Reference hardware for the floors below: one modern x86-64 machine, local **NVMe
> SSD**, warm/hot store cache, in-process unless stated.

---

## 1. Hard floors (blocking; provisional values)

| # | Workload / property | Hard floor (provisional) | Notes |
|---|---------------------|--------------------------|-------|
| HF-1 | Point lookup by index, hot | **p99 < 1 ms** (in-process, single query) | the "seek changes a scan to a seek" success criterion must be *fast* |
| HF-2 | 1-hop expansion, hot, moderate degree (≤ ~100) | **p99 < 2 ms** | one ordered adjacency scan, no per-neighbor edge fetch |
| HF-3 | Sustained single-writer ingest, hot, batched commits | **≥ 50,000 edges/sec** | Coordinator + `Immediate`; batch size documented with the number. **P1 stress (dev laptop, release, 5k/commit): 59.2k edges/sec — MET (indicative).** Bottleneck was measured to be **alloc/CPU, not fsync** (~200 commits ⇒ fsync ≈ 1 s of 17 s), dominated by **~112 allocs/edge** (each `create_edge` re-opens ~10 tables). So **cache table handles per-`WriteTxn` before the ingest bench / Neo4j ingest comparison** — that is the real lever here; NVMe barely moves this number at batch scale (fsync is already amortized). |
| HF-4 | Single small commit latency (`Immediate` fsync) | **p99 < 5 ms** | device-sensitive. **P0B (dev laptop, macOS `F_FULLFSYNC`): p99 8.09 ms — AT RISK, bench-host-to-confirm.** **CONFIRMED MISSED on the Slice 21 designated dedicated host (arm64, macOS, Apple Fabric SSD): p99 5.092834 ms — MISS, ~1.86% over the floor** (pure fsync latency, not a layout defect). Accepted as an open, non-waived gap per ADR-071 — no threshold change; group-commit ingest mode and a genuine x86-64 dedicated-host re-measurement are the two recorded forward paths, neither scheduled yet. recovery-mode = full-repair (`durability.md` §2) |
| HF-5 | Engine memory ceiling | **RSS of engine-owned memory ≤ the configured per-`Database` ceiling** (§4) | a floor *by construction* — the governor enforces it (ADR-058) |
| HF-6 | Larger-than-cache correctness & liveness | **no correctness loss, no unbounded memory** when the working set exceeds the store cache | throughput may drop (file-read cost is real); it must not break or OOM |

A missed hard floor is the P0B spike **succeeding** at its job (ADR-002 risk note): it surfaces a
design decision *before* P2–P6 are built on top.

## 2. Aspirational targets (informative; do not block a gate)

| Workload | Aspirational |
|----------|--------------|
| 2-hop / 3-hop expansion, hot | p99 within a small multiple of `HF-2 × hops` |
| Fixed & variable-length pattern match, hot | competitive with Neo4j on the pinned workload set (win or lose, published) |
| Filtered scan (index seed + residual) | seek+filter beats full-scan by the selectivity ratio |
| Mixed read/write | readers unaffected by a concurrent single writer (snapshot isolation) |
| **Layout** amplification (redb-stored / logical) | **≤ 3× — MET (~1.06× measured, P1 `space_amp` gate)**; this is the metric that measures the B+E layout (E adds ~18–32% of logical — the space-for-`edges_between`-speed trade) |
| On-disk **file** amplification | reported, **not** a layout figure: measured ~4× after in-place `compact()` (P1 `space_amp` gate) — residual redb free-page/region slack that compaction did not reclaim in that run, **not** evidence that `compact()` never returns slack; the reclaim path is ADR-063's offline copy-to-a-fresh-file — **whether that reclaims to ~framing is a P7 lifecycle-gate measurement** (deciding whether the deployed footprint is ~1.06× or ~4× at scale) |
| Clean startup / post-crash recovery | seconds-scale at target DB sizes (recovery-mode dependent; P0B) |
| Neo4j comparison | reported per release on the workload set — **an aspirational lens, never a v1 gate.** Core-P6B's R18/R28 name two narrow, real exceptions: R18 gates on Grax's *own* measured adjacency-throughput floors (defer/adopt/blocked), not on beating Neo4j; R28 gates the *completeness* of the published comparison (every declared-publishable cell has a real number), not its outcome. Neither requires Grax to win — this row's "win or lose, published" framing (above) still holds. |

## 3. Target datasets (P0B + P7 benchmarks use these)

- **Sizes**: small (~1e5 nodes), medium (~1e7), large (~1e8+ edges).
- **Degree distributions**: low / medium / **supernode** (max degree up to ~1e6) — the supernode case
  drives `edges_between`, bounded `DETACH DELETE`, and the topology-cache decision.
- **Cache residency**: **hot (working set fits the store cache)** vs **larger-than-cache** — *not*
  "in-RAM vs larger-than-RAM" (redb isn't mmap, ADR-055). Cold-cache numbers are reported separately.
- **Property width**: **narrow** vs **wide-property** nodes — property width drives inline-record
  rewrite cost on `SET` (Q4), so both are measured.

## 4. Per-`Database` memory budget (hard floor, ADR-058)

The **sum** of engine-owned memory must stay under a **stated per-`Database` ceiling**:

```
store cache (fixed)  +  read-executor query reservations  +  output channels
  +  topology cache (P7)  +  dictionaries  +  logging buffers   ≤  ceiling
```

- **Scope**: the governor is owned **per opened `Database`** (not a process-global static). "Per-
  `Database`" = engine-wide across one database's subsystems. It is **process-wide only** when a host
  **injects** one governor across several databases; otherwise `N` un-injected databases each hold
  their own ceiling and **true process RSS scales with `N`** (a deployment must budget for that).
- **Fixed vs elastic classes** (P0A fixes the policy; P0C implements the single RAII API,
  `MemoryGovernor::try_reserve` → `Reservation`):
  - **Fixed** (reserved at startup, not reclaimable by Grax): the configured **store cache maximum
    plus measured overhead**, minimum dictionary/log buffers, server channel floors. An **impossible
    configuration is rejected before the service opens**.
  - **Elastic** (reserve-before-grow, checked, released on drop): per-query/operator buffers, output
    channels, cache-build allocations, write-txn dictionary overlays, effect sets, eager-write
    frontier buffers, bounded detach/job staging.
- **Engine-owned only**: a result already handed to an embedding host is **host-owned** and outside
  the ceiling; queued/server `RowBatch` memory remains **engine-owned and charged until
  serialization/drop**. Because the selected store owns its block cache, Grax **reserves its configured maximum**
  rather than pretending it can evict individual redb pages.
- **Variable-length traversal is `O(depth)` on both storage backings.**
  `VarLengthExpand`'s resumable DFS holds one neighbor cursor per current-path node, so its resident
  state scales with **path depth, not the enumerated-path count** (DFS, never a BFS frontier). On the
  **read-snapshot** backing `Topology::neighbors` is a *streaming*
  redb cursor, and on the **write-transaction** backing it is the transaction-local streaming
  `LocalAdjCursor`; neither path materializes a neighbor buffer, so RYOW-in-a-write traversal gets
  the same streaming `O(depth)` bound as read-path queries.

### 4a. Memory configuration — two knobs, conservative defaults (ADR-070)

Two configurable numbers (`MemoryConfig`, set at open alongside `WriteLimits`), **not** one:
- **`total_ceiling`** — the per-`Database` engine-owned RSS budget above (this hard floor). The
  primary operator knob.
- **`store_cache`** — the selected store's user-space block-cache size, a **fixed** line item in
  the budget. **Modest by design** (see the caveat below), provisional default 256 MiB; defaults to a
  fraction of `total_ceiling` if unset.

**Startup validation, reject before serving** (`MemoryConfigInvalid`): `store_cache + fixed_floors ≤
total_ceiling`, and the **concurrency-covering guard** `total_ceiling ≥ store_cache + fixed_floors +
max_read_concurrency × min_per_query_budget`. That concurrency guard — not the cache size — is the
real scalability check (storage validates the cache-fits-ceiling part; P5's `ServerConfig` adds the
`max_read_concurrency` part). **Never auto-grab a fraction of host RAM** as a default (good-citizen
etiquette *and*, per the caveat, the performant choice); any future auto-sizing targets
`total_ceiling`, not the store cache, and is opt-in/server-only.

> **Caveat — HF-5 bounds engine RSS, not total caching RAM; and a big store cache is not a perf win
> here (ADR-070).** The selected adapter uses **buffered file I/O** (`std::fs::File`, not `O_DIRECT`; mmap removed in
> 0.14.0, ADR-055), so the **OS page cache holds the file pages regardless** and `store_cache` is a
> *second* cache on top → **double-caching**. Therefore (a) the ceiling bounds engine-owned RSS, not
> the (uncontrollable, reclaimable) OS page cache; and (b) a large `store_cache` **starves** the OS
> cache of RAM and double-stores pages — counterproductive at scale. The performant + scalable posture
> is a **modest store cache + leave the bulk of RAM to the OS page cache**; the real levers are
> physical-RAM provisioning (→ OS-cache hit rate), the concurrency budget, and the P7 topology cache.
> Raise `store_cache` only if profiling shows a store-cache miss (not an OS-cache miss) is the
> bottleneck (P0B Spike 0: cache size was an RSS knob, not a latency knob, when the file fit OS RAM).

## 5. Workloads (goals measured per workload)

Point lookup by index · 1/2/3-hop expansion · fixed & variable-length pattern match · filtered scan ·
single-writer ingest · mixed read/write · **capped supernode `DETACH DELETE`** · **slow-client**
(client not draining results, server layer). For each: **latency (p50/p95/p99), throughput, memory,
storage amplification**, each tagged hard-floor or aspirational per §1–§2.

## 6. Benchmark methodology (targets here; the measurement method is documented separately)

Separate **in-process vs server vs protocol** overhead; **warm vs cold** cache; pinned
Neo4j/JVM/heap/GC/config; pinned dataset **seed**; index definitions; batch sizes; client concurrency;
hardware/storage medium. Micro-benches (`criterion`) carry saved baselines with a regression gate on
the bench host; the macro **vs-Neo4j** report is published per release — **win or lose**.
