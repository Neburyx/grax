# Grax P0B — Architecture Spike Report

**Status:** complete. Each spike produced a decision backed by numbers. This report is
**authoritative (ADR-056)**: it amends ADR-017/025 and the P1/P2/P5 phase docs to the measured
winners before P0C begins. Prototype code lives in `spikes/` (isolated workspace, excluded from the
grax workspace) and is **throwaway** — P1 re-implements cleanly.

## Method & honesty caveat

- **Pinned:** `redb = 4.1.0` (exact). Rust 1.97, `--release`, deterministic SplitMix64 datasets.
- **Host:** Apple M3 Max / arm64 / macOS / 36 GiB. This is a **dev laptop, not the pinned NVMe
  x86-64 bench host** the perf-contract specifies. Therefore:
  - **Authoritative regardless of host:** the redb 4.1.0 **API facts**, the ADR-065 `ReadView`
    correctness sequences, the **allocation-per-relationship** counts (Spike 2 uses a counting global
    allocator — machine-independent), the **relative** layout ordering, and the `Send`/`!Send` seam.
  - **Indicative only (confirm on the bench host):** absolute latencies, especially anything
    **fsync-bound** (macOS `F_FULLFSYNC` is far slower than Linux/NVMe) and anything sensitive to the
    OS page cache. Every such number is flagged below.
- Reproduce: `cargo run --release --bin spike{0_redb,1_adjacency,2_rowmodel,3_server}`.

---

## Spike 0 — redb configuration & lifecycle → **GO**

| Measurement | Result |
|---|---|
| Version pinned | **redb 4.1.0** (crates-io `4.1.0`; `2.6.3` was the default `"2"` resolve — rejected) |
| `Durability` enum | `None \| Immediate` **only** (no `Eventual`); `Immediate` is the default |
| Immediate persistence | 10k rows persisted across clean reopen — **OK** |
| Commit latency (Immediate fsync, 200×100) | full-repair p50 **4.98 ms** / p99 **8.09 ms**; quick_repair p50 **8.99 ms** / p99 **15.76 ms** |
| Crash recovery (SIGKILL, 200k rows) | full **24.8 ms** (all survived); quick **8.8 ms** (all survived); `None` **0 rows survived** |
| Cache size (64 MiB DB) | 2 MiB cache: point-lookup p50 **1.1 µs**, RSS 73 MB · 256 MiB cache: p50 **0.6 µs**, RSS 113 MB |
| Fragmentation | churn under a long-lived reader grew the file **8 → 128 MiB (16×)**; `compact()` reclaimed to **5.6 MiB** |
| Locks | 2nd open (same path) **blocked**; **hard-link** alias **blocked** (nlink=2); **symlink** alias **blocked** |

**Findings & decisions.**
- **`set_quick_repair` / `set_two_phase_commit` are per-`WriteTransaction` methods, not a
  `Builder`/open option** as `durability.md` implied. Recovery strategy is chosen at open by what the
  file contains. → durability.md corrected.
- **Recovery mode = full-repair (default), quick_repair OFF by default.** quick_repair ~**doubles**
  commit latency (a second fsync for 2-phase commit) to buy ~**3× faster** recovery (8.8 vs 24.8 ms).
  Commits vastly outnumber crashes and **commit latency is a hard floor (HF-4)** while recovery is
  aspirational, so we pay the cheaper commit. quick_repair is a documented **opt-in** for very large
  DBs whose full-repair scan would blow the startup budget.
- **`Durability::None` loses everything on SIGKILL (0/200k)** → **Immediate is mandatory** for user
  commits (confirms ADR-018). `None` is usable only for rebuildable bulk-load scratch.
- **redb cache size is primarily an RSS / memory-governor knob, not a latency knob** when the file
  fits the OS page cache (here 64 MiB ≪ 36 GiB): latency was ~1 µs at either cache size; only RSS
  moved (73 vs 113 MB). This **validates ADR-058 counting the redb cache as a fixed RSS reservation**.
  The true larger-than-OS-RAM (HF-6) case needs a dataset > RAM on the bench host.
- **A long-lived reader concurrent with write churn causes unbounded file growth (16× here);
  `compact()` reclaims it only after the reader drops.** → validates ADR-063 compaction, and
  `max_open_read_txns` + oldest-snapshot-age telemetry (`durability.md §5/§7`).
- **redb's lock is inode-based (flock):** it blocks a 2nd open via a **hard-link or symlink** alias
  while the DB is open. The Grax `st_nlink > 1` guard is therefore **defensive/identity** hygiene,
  not strictly required to prevent concurrent double-open (redb already does). → durability.md nuance.

**Hard-floor flag:** HF-4 (commit p99 < 5 ms) is **NOT met on this laptop** (p99 8.09 ms, fsync-bound
by macOS `F_FULLFSYNC`) — **bench-host-to-confirm**. The *relative* quick=2×-commit result is solid.

---

## Spike 1 — storage & adjacency layouts A/B/C/D/E → **GO (winner: B + E, codec postcard)**

Graph: 100k nodes, ~4 avg out-degree, one **supernode** (node 0, +50k out-edges). 2000-iter medians.

**1-hop Expand (per source):**

| | normal node (~4 nbrs) p50 | supernode (50k nbrs) p50 |
|---|---|---|
| **A** `()` + edge fetch | 3.58 µs | **8 429 µs** |
| **B** dst-in-value | 1.67 µs | 1 281 µs |
| **C** packed blob | 0.92 µs | **10.3 µs** |
| **D** dst-in-key | 1.96 µs | 1 290 µs |

**`edges_between(0 → v)` on the supernode:**

| | typed p50 | untyped p50 |
|---|---|---|
| **B** (prefix src[,ty] + filter) | 428 µs | 1 259 µs |
| **D** (dst in key) | **0.42 µs** | 1 300 µs (no help — `ty` precedes `dst`) |
| **E** (pair table `(src,dst,ty,edge)`) | **0.42 µs** | **0.42 µs** |

**Mutation (add ONE edge to the supernode):** B = **one key insert** (4.0 ms, fsync-bound) · C =
**rewrite the whole 978 KiB blob** (6.9 ms) → C write-amplifies **O(degree)**.

**Codec (Q2):** narrow(2 props) postcard **10 B** vs bincode 48 B · wide(50 props) postcard **145 B**
vs bincode **628 B** → **postcard ~4× smaller** (varints vs bincode-1.x fixints), enc/dec ≤ 0.6 µs.

**Decisions.**
- **Base adjacency = B (neighbor-id in value)** + **E (always-maintained endpoint-pair table)** =
  **"B + E"**.
  - **A rejected** — the flagged defect: 2× space (needs the edge-record fetch) and a catastrophic
    **8.4 ms** supernode Expand.
  - **C rejected as the *mutable* base** — unbeatable reads (supernode Expand **10 µs**, 125× B) but
    **O(degree) write amplification** (rewrites a ~1 MB blob per edge). **Kept as a candidate for the
    P7 read-only topology cache (ADR-061)**, where data is static and its read win is decisive.
  - **D dominated by E** — D accelerates only **typed** `edges_between`; **untyped stays O(degree)**
    because `ty` precedes `dst` in the key, and D pays a fatter 28-byte key on every base entry. E
    accelerates **both** typed and untyped at **0.42 µs**.
  - **E (pair) is justified by the marquee bound-endpoint / multi-anchor workload** (`ExpandInto` /
    `VarLengthExpandInto`, ADR-057/067): without it a supernode `edges_between` is 400–1300 µs.
- **Codec = postcard** (Q2 resolved).
- **Property storage = inline (Q4)** for v1 — a wide 50-prop node is ~145 B; rewriting it on `SET` is
  cheap next to C's 1 MB blob. Revisit out-of-line only for pathologically wide records.
- **Degree counters = lean YES** — computing degree by scanning a supernode is ~1.28 ms; a per
  `(node,dir,type)` `u64` counter avoids it and feeds ADR-062 stats. Confirm the incremental write
  cost in P1 (it is one extra small key update per edge mutation).

**Space caveat (honest):** the on-disk numbers measured only the **out-side** and, for B/C/D/E, no
separate edge-property table. A production layout also needs the **incoming mirror** and an **edges
record table** (edge properties), and **E is an additive table** over B. So B+E's real footprint is
larger than the 32 MiB shown; the *relative* read/write conclusions are unaffected. P1 measures full
space amplification against the aspirational ≤ 3× target.

---

## Spike 2 — execution & row-model → **GO** (gate = allocations/bytes **per relationship**)

R = 100 000 produced relationships. Counts are from a counting global allocator (machine-independent).

| Concern | Strategy | allocs/rel | bytes/rel |
|---|---|---|---|
| Row value | deep-clone `Vec<ValOwned>` | **6.0** | 412 |
| | **Arc-shared `Vec<ValArc>`** | **2.0** | 256 |
| | **mutable frame (push/pop undo)** | **0.0** | ~0 |
| Used-edge set | clone `HashSet` per neighbor (naive) | 1.0 | **1160** (O(D) — quadratic in path len) |
| | **single set insert/remove undo** | **0.0** | **0** |
| | inline `Vec` push/pop + linear scan | 0.0 | ~0 |
| Var-length | **DFS frame (1 path)** | 1 alloc **total** | 64 B total |
| | BFS frontier (clone path/node) | **671 853 allocs** | 44.6 MB |

Governor RAII toy: fixed 600 reserved; elastic +150 **ok**, +100 **rejected** (would exceed cap),
over-cap reserve **rejected**, drop → 600 → 0 (**no leak**). `Send` seam: `Vec<ValArc>: Send+Sync`
compiles; `Vec<ValRc>: !Send` compiles (asserted).

**Decisions.**
- **Row binding = mutable frame + push/pop undo** for the expand pipeline (**0 alloc/rel**);
  **`Arc<str>`/`Arc<[T]>` shared values** for rows that must be **retained or shipped** over the P5
  channel (**2 alloc/rel**, `Send`). **`Rc` rejected** (embedded-only `!Send`, no win over `Arc`).
  **Deep-clone rejected** (6 alloc/rel).
- **Used-edge set = a single set with insert-on-descend / remove-on-backtrack undo, seeded from the
  incoming row (ADR-046).** **Never clone per neighbor** — that is the O(D) quadratic the plan
  flagged (1160 bytes/neighbor here, growing with depth). For short paths an inline `Vec` + linear
  scan is equally allocation-free.
- **Variable-length = frame-based DFS** — 1 allocation vs BFS's 671 853 / 44.6 MB. Decisive.
- **Batch / morsel execution stays DEFERRED** — the frame/undo + Arc design already hits ~0–2
  alloc/rel, so there is **no measured need** (resolves the roadmap contradiction, ADR-056).
- **Governor RAII API shape is implementable** exactly as ADR-058 describes → P0C freezes it.
- **Embedded may use `Rc`, the server executor must use `Arc`** (or an owned/serialized batch).

---

## Spike 3 — server transaction / thread-lifetime → **GO**

All correctness validations **pass** on redb 4.1.0:

| Validation | Result |
|---|---|
| `ReadTransaction: Send`, owns snapshot across a thread move | moved to another thread, read OK |
| **ADR-065**: scan a table to completion, buffer, then write the **same** table (1 WriteTxn) | buffered 1000 → wrote 1000 → 2000 rows **OK** |
| **ADR-065**: read-your-own-writes across statements + concurrent snapshot isolation | same-txn read = `Some(7)`; concurrent snapshot = `None` **OK** |
| Eager frontier avoids the Halloween loop | matched 500 → created 500, terminated (final 1000) **OK** |
| Writer lane (single serialized `WriteGate`) | 500 txns, 21.8k txn/s (durability=None; fsync in Spike 0) |
| Semaphore-bounded reads | 5000 queries, **peak concurrency = 8 = cap**, 121k q/s |
| Slow-client timeout | timed out at 200 ms, **read slot reclaimed** (permits 8 → 8) |

**Decisions.**
- **ADR-065 `ReadView` sequence is validated on the pinned redb** — scan-buffer-then-write the same
  table, read-your-own-writes within a `WriteTxn`, and snapshot isolation all hold. **P0C may freeze
  the `ReadView` seam.** (Mechanism: the eager buffer collects the range and drops the `Range`
  iterator before the first `insert` — the borrow checker *enforces* the eager order on one table
  handle, which is exactly the Halloween-safe sequencing.)
- **redb read snapshots are `Send` and own their state** → the async server may run a read on a
  `spawn_blocking` thread that owns its snapshot; no pre-2.0 lifetime constraint applies.
- **P5 read executor = (B) semaphore-bounded `spawn_blocking` tasks**, one owned snapshot + owned row
  batch per active query. Simpler than a fixed worker pool and the numbers are fine; **(A) fixed
  worker pool is an equivalent alternative** — final tail-latency tuning is bench-host work.
- **Writer lane = a single serialized `WriteGate`** consumer (FIFO). **Explicit multi-request network
  transactions remain outside this provisional design** (per-request auto-commit plus the embedded
  API for real multi-statement transactions; the pinned probe observed RYOW within `WriteTxn`).
- **Provisional sizing:** `max_read_concurrency ≈ 8` (tune to core count), per-query bounded channel
  small (1–16 batches), `slow_client_timeout` real default larger than the 200 ms test value.

---

## Amendments applied before P0C (ADR-056)

- **ADR-017** — adjacency: the measured winner is **B + E** (neighbor-id-in-value base + endpoint-pair
  table); C is reclassified as a P7 read-cache candidate; D is dropped (dominated by E).
- **ADR-025** — row model: mutable-frame + undo used-edge set; `Arc` shared values across the server
  boundary, `Rc` embedded-only; batch execution deferred.
- **P1** (`phase-1`): layout **B+E**, codec **postcard**, inline properties, degree counters (confirm
  write cost), recovery mode full-repair.
- **P2** (`phase-2`): frame-based DFS, undo used-edge set seeded from the incoming row, `Arc`/`Rc`
  split; no batch operator.
- **P5** (`phase-5`): semaphore-bounded `spawn_blocking` read executor + single writer lane; sizing.
- **`durability.md`**: `set_quick_repair`/`set_two_phase_commit` are per-`WriteTransaction`; recovery
  mode = full-repair default (quick_repair opt-in); redb lock is inode-based (hard/symlink aliases
  caught while open); `Durability` is `None|Immediate` only.

## Perf-contract reconciliation

| Floor | Spike result (dev laptop) | Action |
|---|---|---|
| **HF-1** point lookup p99 < 1 ms | ~2.8 µs (≈ 400× margin) | **met** (bench-host re-confirm) |
| **HF-2** 1-hop p99 < 2 ms | normal Expand p99 ~3 µs (B) | **met** |
| **HF-3** ingest ≥ 50k edges/s | bulk build ~2M edges/s (None); Immediate batched TBD | **met (bulk); confirm Immediate-batched on bench host** |
| **HF-4** commit p99 < 5 ms | **8.09 ms** (macOS `F_FULLFSYNC`) | **AT RISK on this host — documented design decision required** (see below) |
| **HF-5** RSS ≤ ceiling | governor toy holds; cache = fixed reservation | **met (design)** |
| **HF-6** larger-than-cache correctness/liveness | not exercised (64 MiB ≪ 36 GiB) | **deferred to a > RAM dataset on the bench host** |

**HF-4 design decision (not a silent edit):** on macOS `F_FULLFSYNC` the single-commit p99 is 8 ms,
above the 5 ms floor. This is a **host/durability property, not a Grax-layout defect** (Spike 0 shows
it is pure fsync latency). The floor must be **validated on the pinned NVMe Linux bench host** before
being accepted or renegotiated via a written ADR amendment. If the bench host also misses 5 ms, the
options are: (a) renegotiate HF-4 upward with rationale, or (b) offer a group-commit / batched-commit
mode for ingest (already how HF-3 is stated) while keeping per-commit Immediate for correctness. No
number was silently lowered.

## Exit gate

Every Spike 0–3 row produced a decision backed by numbers; the ADR-017/025 + P1/P2/P5 amendments are
enumerated above; no hard floor was silently missed (HF-4 is flagged with an explicit design
decision, HF-6 explicitly deferred to the bench host). **P0B is GREEN → P0C may begin.**
