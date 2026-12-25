# Grax specifications (`spec/`)

These are the **contracts** of Grax. The code is tested against them, and they change only by a
documented decision, never silently.

The storage engine is RocksDB. `main` is a pre-release line: Grax is not yet production-qualified.

| Spec | Pins | Consumed by |
|------|------|-------------|
| [value-semantics.md](value-semantics.md) | the three `Value` regimes (predicate-eq / total-order / grouping-hash), unified exact numeric model (no `f64` coercion), null/missing/special-float rules, indexable types + collation + `max_index_key_bytes` | `grax-core`, the `OrderKey` codec, the executor |
| [resultcell-semantics.md](resultcell-semantics.md) | recursive `ResultCell`, entity identity (UUID-led), cross-category total order, cross-lineage, recursive normalization, max nesting depth | `grax-core`, `EvalCell`, the executor, the wire format |
| [query-language.md](query-language.md) | the accepted syntax, its errors and its limits | the lexer, parser and binder |
| [wire-format.md](wire-format.md) | value encoding, requests and answers, errors, plan documents, the gRPC form | `grax-wire`, the server, clients |
| [aggregate-semantics.md](aggregate-semantics.md) | the six aggregates and every edge case (null elimination, empty, promotion, overflow, `NaN`, mixed-type `min`/`max`, `collect`) | the executor |
| [durability.md](durability.md) | storage model, `Immediate` durability, ACID (declared model), lifecycle (compaction; online backup by checkpoint and its cost; migration as planned, not available), ownership, admission, bounded writes, provisional constants | storage, the index scheduler, the server |
| [perf-contract.md](perf-contract.md) | hard floors vs aspirational targets, datasets, workloads, the per-`Database` memory budget | benchmarks and perf gates |

## Test vectors (`../testkit/vectors/`)

Machine-checkable JSON, consumed by `phase0c_prop::*` and reused by later tests:

| File | Regime |
|------|--------|
| `eq.json` | predicate equality (3-valued) |
| `order.json` | total order (`sorted` sequence + `pairs`) |
| `group.json` | grouping / hash equality |
| `entity.json` | `ResultCell` entity eq/order/group + recursive normalization |
| `aggregate.json` | per-function aggregate edge cases |
| `errors.json` | the named error surface for the caps/lifecycle |

**Value encoding** is defined once in `value-semantics.md` §0 (a tagged object per value, since JSON
can't distinguish `Int(1)`/`Float(1.0)` or carry `NaN`/`-0.0`/full-range `i64`); the `ResultCell`
superset (entities + runtime containers) is in `resultcell-semantics.md` §0.

## Location note

`spec/` and `testkit/vectors/` sit at the **repo root**. `grax-testkit` reads the vector files in
place; the specs remain the design-of-record.

## Provisional values

Every numeric constant (perf floors, `max_write_*`, `max_index_key_bytes`, cache size) is
**provisional**, to be confirmed or tuned on the dedicated bench host; a change to a value feeding a
**hard floor** is a written decision, not a silent edit.
