# Grax specifications (`spec/`) — the P0A deliverable

These are the **frozen semantics and contracts** produced by **Phase 0A**
(`plan/0a/phase-0a-semantics-and-contract.md`), *before* any engine code. Later phases implement and
test against them; they change only via a documented decision (an ADR amendment in
`plan/02-design-decisions.md`), never silently.

| Spec | Pins | Consumed by |
|------|------|-------------|
| [value-semantics.md](value-semantics.md) | the three `Value` regimes (predicate-eq / total-order / grouping-hash), unified exact numeric model (no `f64` coercion), null/missing/special-float rules, indexable types + collation + `max_index_key_bytes` | P0C `grax-core`, P3 `OrderKey`, P4 executor |
| [resultcell-semantics.md](resultcell-semantics.md) | recursive `ResultCell`, entity identity (UUID-led), cross-category total order, cross-lineage, recursive normalization, max nesting depth | P0C `grax-core`, P2 `EvalCell`, P4, P5 wire |
| [aggregate-semantics.md](aggregate-semantics.md) | the six aggregates and every edge case (null elimination, empty, promotion, overflow, `NaN`, mixed-type `min`/`max`, `collect`) | P4 |
| [durability.md](durability.md) | storage model, `Immediate` durability, recovery mode, ACID (declared model), lifecycle (backup/compaction/migration), ownership, admission, bounded writes, provisional constants | P1, P3, P5, P7 |
| [perf-contract.md](perf-contract.md) | hard floors vs aspirational targets, datasets, workloads, the per-`Database` memory budget | P0B (measures), every later perf gate |

## Test vectors (`../testkit/vectors/`)

Machine-checkable JSON, consumed first by P0C's `phase0c_prop::*` and reused by P3/P4:

| File | Regime |
|------|--------|
| `eq.json` | predicate equality (3-valued) |
| `order.json` | total order (`sorted` sequence + `pairs`) |
| `group.json` | grouping / hash equality |
| `entity.json` | `ResultCell` entity eq/order/group + recursive normalization |
| `aggregate.json` | per-function aggregate edge cases |
| `errors.json` | the named error surface for the P0A caps/lifecycle |

**Value encoding** is defined once in `value-semantics.md` §0 (a tagged object per value, since JSON
can't distinguish `Int(1)`/`Float(1.0)` or carry `NaN`/`-0.0`/full-range `i64`); the `ResultCell`
superset (entities + runtime containers) is in `resultcell-semantics.md` §0.

## Location note

`spec/` and `testkit/vectors/` sit at the **repo root** because P0A runs *before* P0C creates the
Cargo workspace. When P0C builds the workspace, `grax-testkit` reads these vector files (moved under
`crates/grax-testkit/vectors/` or referenced in place); the specs remain the design-of-record
alongside `plan/`.

## Provisional values

Every numeric constant (perf floors, `max_write_*`, `max_index_key_bytes`, cache size, recovery mode)
is a **provisional input to P0B**. P0B confirms/tunes them on the dedicated bench host; a change to a
value feeding a **hard floor** is a written decision, not a silent edit.
