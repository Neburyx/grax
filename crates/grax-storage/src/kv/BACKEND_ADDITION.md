# Backend addition map

This document is the single, checked map from every backend-neutral obligation the `kv` module
declares (a trait, or a `Selected*` type alias) to the concrete `redb`-backed type that currently
implements or realizes it. It is mechanically checked by
`crates/grax-storage/tests/phase_r_slice4b_closed_inventory.rs`'s
`backend_addition_map_names_every_neutral_obligation_and_a_real_redb_implementation` test: that test
parses the table below directly (this document is the single source of truth for both the
human-readable map and the machine check, not a hand-duplicated summary of it), so this table cannot
silently drift from the real obligation surface without a test failure.

**This document maps the one selected backend implementation and makes no claim that adding a
second backend would be simple.** Today, an ordinary *change of the selected backend* (swapping which
concrete type realizes each obligation below) is limited to the `Selected*` type-alias bindings in
`kv/lifecycle.rs`/`kv/owner.rs`/`kv/write.rs`/`kv/batch.rs`/`kv/mod.rs`, plus adding the new
implementation module and its dependency. There is no runtime multi-backend dispatch anywhere in
this crate -- exactly one backend is compiled in and selected at a time, by these fixed type
aliases.

`DatabaseLifecycle` includes the selected physical-byte observation. Its implementation must accept
both neutral file and directory targets even when the selected backend's create/open admission is
narrower; target measurement is a lifecycle capability, not permission to open that target kind as
a database.

`DatabaseOwner` includes snapshot-scoped backend measurements and bounded semantic maintenance. Its
implementation must report only facts the selected engine actually exposes, distinguish unsupported
metrics from available zeroes, propagate attempted measurement failures, and consume the caller's
already-admitted neutral `SnapshotDiagnostics` capability rather than opening a second transaction.
Maintenance must distinguish work from an already-reached fixed point and must propagate an error
even when an earlier bounded pass performed work.

| Obligation | Kind | Selected implementation(s) |
|---|---|---|
| `DatabaseLifecycle` | trait (`kv/lifecycle.rs`) | `RedbDatabaseLifecycle` |
| `SelectedDatabaseLifecycle` | type alias (`kv/lifecycle.rs`) | `RedbDatabaseLifecycle` |
| `DatabaseOwner` | trait (`kv/owner.rs`) | `RedbDatabaseOwner` |
| `SelectedDatabaseOwner` | type alias (`kv/owner.rs`) | `RedbDatabaseOwner` |
| `InitializationSession` | trait (`kv/owner.rs`) | `RedbInitializationSession` |
| `SelectedInitializationSession` | type alias (`kv/owner.rs`) | `RedbInitializationSession` |
| `SelectedSnapshot<R>` | type alias (`kv/owner.rs`) | `RedbSnapshot<R>` |
| `WriteSession` | trait (`kv/write.rs`) | `RedbWriteSession` |
| `SelectedWriteSession` | type alias (`kv/write.rs`) | `RedbWriteSession` |
| `PointRead` | trait (`kv/point.rs`) | `RedbWriteSession`, `RedbLocalRead`, `redb::WriteTransaction`, `RedbMutationBatch`, `RedbSnapshot` |
| `ValueGuard` | trait (`kv/point.rs`) | `RedbWriteValueGuard`, `RedbValueGuard` |
| `MutationBatch` | trait (`kv/batch.rs`) | `RedbMutationBatch` |
| `SelectedMutationBatch` | type alias (`kv/batch.rs`) | `RedbMutationBatch` |
| `SnapshotTraversal` | trait (`kv/traversal.rs`) | `RedbSnapshot` |
| `OwnedTraversal` | trait (`kv/traversal.rs`) | `RedbTraversal` |
| `BorrowingTraversal` | trait (`kv/traversal.rs`) | `RedbLocalTraversalOwner`, `RedbMutationBatch` |
| `BorrowingCursor` | trait (`kv/traversal.rs`) | `RedbBorrowingTraversal` |
| `SnapshotDiagnostics` | trait (`kv/traversal.rs`) | `RedbSnapshot` |
| `SelectedLocalRead` | type alias (`kv/mod.rs`) | `RedbLocalRead` |
| `SelectedLocalTraversal` | type alias (`kv/mod.rs`) | `RedbLocalTraversal` |
| `SelectedOwnedTraversal` | type alias (`kv/mod.rs`) | `RedbTraversal` |
| `CfId` | enum (`kv/family.rs`) | 24 persisted column families; see `table_definitions_exist_only_in_the_redb_implementation` for the exact per-family `TableDefinition` mapping (not duplicated here) |
| `FamilyDescriptor` | struct (`kv/family.rs`) | per-family metadata consumed by the selected implementation |
| `Codec` | enum (`kv/codec.rs`) | per-family codec selection consumed by the selected implementation |
| `LogicalValue` | enum (`kv/codec.rs`) | decoded property value shape produced by the selected implementation |
| `StorageError` | engine-error translation (`kv/redb/mod.rs`) | translated from `redb::DatabaseError`, `redb::TableError`, `CodecError`, and generic I/O failures |

Every name in the "Selected implementation(s)" column above is either a concrete `Redb*` type
defined in `crates/grax-storage/src/kv/redb/mod.rs` -- the one file this sub-slice's own
closed-inventory audit (Phase R Slice 5 sub-slice 5g) permits to reference the external `redb`
crate or `TableDefinition` directly -- or, for `PointRead` specifically, the one reviewed exception
where `redb::WriteTransaction` (a raw external type, not a `Redb*`-prefixed wrapper) implements the
trait directly.

## Falsification conditions

The claim above -- that an ordinary backend-selection change is limited to the `Selected*` bindings
plus a new implementation and dependency -- is falsifiable, not asserted on faith. A reviewer (or the
mechanical audit) can disprove it by finding any of the following:

1. Ordinary graph behavior (anything outside `kv` and its selected implementation) needs an edit to
   accommodate a new backend.
2. Adapter code (`kv/redb/**`) owns graph, catalog, scheduler, or index *policy* -- as opposed to
   merely implementing the neutral obligations `kv`'s own traits and `Selected*` aliases declare.
3. Ordinary code needs a raw-engine escape (a direct reference to the external `redb` crate, or to a
   concrete `kv::redb` implementation type, outside the reviewed exceptions this sub-slice's audit
   already names).
4. A raw API or persisted definition (`TableDefinition`, `redb::Database`, `redb::ReadableTable`, ...)
   appears anywhere outside the selected implementation.

Absent such a finding, a reviewer can describe a second backend as: implement the same neutral
obligations (the table above) in a new module, then repoint the `Selected*` type aliases at it --
with no edit to `db.rs`/`catalog.rs`/`read.rs`/`scheduler.rs`/`prop_index.rs`/`record.rs`/`stats.rs`
(the "ordinary" modules; see "Operation ownership" below) beyond the alias rebinding itself.

## Operation ownership

Every operation category below is owned by an ordinary module, never by the selected implementation
-- confirmed against real code, not assumed:

| Operation category | Owning module |
|---|---|
| Read | `read.rs` |
| Catalog | `catalog.rs` |
| Ordinary/bulk mutation | `db.rs` |
| DDL | `db.rs` |
| Scheduler | `scheduler.rs` |
| Recovery | `db.rs` |
| Reclamation | `db.rs` |
| Pruning | `db.rs` |

Five of the eight categories collapse onto `db.rs` because `Database` is this crate's one central
type and these are all its own methods (`reclaim_failed_generations_inner`,
`prune_index_job_history_inner`, the DDL `create_index`/`apply_drop_index` family, and ordinary
mutation/recovery paths) -- this is the expected shape, not a modeling gap.

## Fault injection decorator

Fault injection (`kv::fault::FaultPlan`, decorating the selected implementation via
`RedbFaultBackend` in `kv/redb/fault.rs`) is a second, independent kind of entry in this document:
not a backend-neutral *obligation* every backend must implement, but a reusable, neutral, test-only
*decorator* at the same selected boundary. A future selected backend reuses the same six semantic
families and their neutral controls unchanged; it does not need to reproduce redb's own page/file
mechanics, and this document makes no claim that it does. Real kill/power-loss physical fault
qualification remains Phase H's own, separate ownership -- this decorator states semantic
commit/durability/panic outcomes, never a physical crash.

| Family | Construction/arm method(s) | Configuration method | Release/notification/observation control(s) |
|---|---|---|---|
| `commit_failure` | `arm_next_commit_failure`, `arm_next_commit_failure_with_payload` | (none) | (none) |
| `no_space` | `arm_no_space_after_bytes` | (none) | (none) |
| `intermittent` | `arm_intermittent_commit_failure` | (none) | (none) |
| `blocked_commit` | `arm_blocked_commit` | (none) | `release_blocked_commit`, `blocked_commit_arrivals`, `wait_until_blocked_commit_arrived` |
| `commit_panic` | `arm_commit_panic` | `configure_panic_on_commit_for_named_thread` | (none) |
| `durability_stage_panic` | `arm_panic_at_durability_stage` | `configure_panic_at_durability_stage` | (none) |

The decorator is gated by `grax-storage`'s own non-default `fault-injection` Cargo feature. Every
edge that requests it is a reviewed dev-only edge: `grax-storage`'s own `[dev-dependencies]`
self-reference (unifying the feature on for this crate's own integration tests), plus `grax-server`,
`grax-query`, and `grax`'s own identical `[dev-dependencies]` self-references. No normal/product
dependency edge may request this feature.
