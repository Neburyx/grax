# Backend addition map

This document is the single map from every backend-neutral obligation the `kv` module declares (a
trait, or a `Selected*` type alias, plus the inherent methods ordinary code calls on the selected
types) to the concrete type that implements it, for each of the two storage backends: `redb` and
RocksDB.

Exactly one backend is compiled in, chosen by a Cargo feature (`backend-redb`, the default, or
`backend-rocksdb`). Selecting neither or both is a compile error, and `xtask feature-policy` checks
that each refusal fires. There is no runtime multi-backend dispatch anywhere in this crate: the
`Selected*` aliases in `kv/lifecycle.rs`, `kv/owner.rs`, `kv/write.rs`, `kv/batch.rs` and `kv/mod.rs`
are the only place a neutral obligation is bound to a backend, each with one arm per backend. The
selection also gates the backend modules, the fault module and a few lines in `db.rs` and `lib.rs`. Adding a backend means
implementing the neutral obligations in a new module, adding that module's arm to every alias and its
column to the table below. This document makes no claim that doing so would be simple.

`DatabaseLifecycle` includes the selected physical-byte observation. Its implementation must accept
both neutral file and directory targets even when the selected backend's create/open admission is
narrower; target measurement is a lifecycle capability, not permission to open that target kind as
a database. Under RocksDB, copying a directory database is refused with a typed error and creates
nothing.

`DatabaseLifecycle` also names the engine it implements (`ENGINE`). Create writes that name into the
database's metadata and an open rejects a schema or engine mismatch and reports both. It is a
trait item, not a new obligation, so it has no row in the map. A lifecycle's `validate_open` must
begin by calling the neutral shape rejection (`reject_foreign_shape`) with its own `ENGINE`, so a
target that looks like another engine's database is refused with the typed diagnostic before the
backend's own checks or its native open run.

A lifecycle's `validate_create` must refuse every existing target through `refuse_existing_target`,
with its own `ENGINE`, so create never replaces, truncates or adopts one: a target shaped like another
engine's database is refused with the typed migration diagnostic, and any other existing target with
the typed existing-target refusal. An outcome that a platform contract pins (for the redb build, the
hard-link, directory and FIFO results) keeps its own refusal, and the call comes before the native
create.

`DatabaseOwner` includes backend measurements taken through the caller's already-admitted neutral
`SnapshotDiagnostics` capability, and bounded semantic maintenance. Its implementation must report
only facts the selected engine actually exposes, distinguish unsupported metrics from available
zeroes, propagate attempted measurement failures, and never open a second transaction for them.
Maintenance must distinguish work from an already-reached fixed point and must propagate an error
even when an earlier bounded pass performed work. Under RocksDB the binding's compaction call
returns no status, so a compaction failure is observed through the engine's background error, which
maintenance checks after each family; a flush error is returned directly. The engine can also decline
or abort a manual compaction without recording any error, and the binding does not expose a
compaction call's status. For RocksDB, `AlreadyAtFixedPoint` therefore means only that a flush and a
manual compaction pass of every family completed with no recorded background error and no change in
the live table-file list; it is a narrower outcome than redb's and not a proof that nothing was left
to compact.

A directory-backed backend's create, open and destroy act on the target path by name. They assume the
path keeps naming the same directory for the duration of the call; the checks made just before the
native call, and the cleanup of a failed create (which removes only the directory it reserved, and
only while it is empty), narrow the window and do not close it.

`family_stored_bytes` is a figure each backend defines for itself, and its scope differs. The redb
figure is snapshot-scoped. The RocksDB figure is a figure of the live store (table-file bytes plus
memtable bytes read from the engine), not of the snapshot's sequence. The `SnapshotDiagnostics`
documentation says so, and a figure is comparable only with another figure of the same backend.

## What checks the table

The table under "Obligation map" is parsed by two checks, so a row cannot drift from the code
unnoticed.

1. **A source-level check in `xtask feature-policy`** (`xtask/src/feature_policy/backend_map.rs`),
   which reads the `kv` sources with `syn` and never compiles either backend. It inspects the
   top-level declarations the files hold now, and reads `cfg` attributes as text without evaluating
   them. It runs in the workspace gate and covers **both** columns. It fails when: a trait or `Selected*` alias declared in
   `kv/*.rs` has no row, or a row names an obligation that is not declared; an alias lacks exactly one
   arm with a backend's exact `cfg` predicate, or an arm names a type other than the recorded one, or
   the recorded type is not defined in that backend's module tree; a trait row names a type with no
   `impl Trait for Type` in that backend's tree, or that tree has an `impl` of a neutral trait that the
   row does not record; a cell is empty; or an inherent row names a method the recorded type does not
   have (by name; it does not compare signatures). It cannot see an `impl` generated by a macro or a
   blanket `impl`, or a declaration inside an inline module or a function body.
2. **Compiled witnesses in `grax-storage`** (`kv/backend_map.rs`, test builds), for the **active**
   backend only. The compiler proves, for the active selection, that each recorded type satisfies its
   trait and that each alias is the recorded type. For the inherent rows it proves only that the
   listed calls compile in the call shapes ordinary code uses; it does not compare exact signatures.
   The recorded pairs come from the same tokens as the proof and must equal the document's column for
   that backend. Planted wrong bindings are rejected.

The default `cargo xtask gate all` compiles and tests the `redb` backend, so it runs the compiled
witnesses for the `redb` column and the source-level check for both. The compiled witnesses for the
RocksDB column run only under the explicit selection:

```
cargo nextest run --locked -p grax-storage --lib --no-default-features \
    --features backend-rocksdb -E 'test(backend_addition)'
```

## Obligation map

Type names are as written in the source; a generic argument list is ignored when comparing, and
`redb::WriteTransaction` is the one reviewed implementation on a raw engine type (of the
crate-private `PointRead`). A `Selected*` alias is bound per backend by the `cfg` arm that selects it.

| Obligation | Kind | redb selection | RocksDB selection |
|---|---|---|---|
| `DatabaseLifecycle` | trait | `RedbDatabaseLifecycle` | `RocksDatabaseLifecycle` |
| `SelectedDatabaseLifecycle` | alias | `RedbDatabaseLifecycle` | `RocksDatabaseLifecycle` |
| `DatabaseOwner` | trait | `RedbDatabaseOwner` | `RocksDatabaseOwner` |
| `SelectedDatabaseOwner` | alias | `RedbDatabaseOwner` | `RocksDatabaseOwner` |
| `InitializationSession` | trait | `RedbInitializationSession` | `RocksInitializationSession` |
| `SelectedInitializationSession` | alias | `RedbInitializationSession` | `RocksInitializationSession` |
| `SelectedSnapshot` | alias | `RedbSnapshot` | `RocksSnapshot` |
| `WriteSession` | trait | `RedbWriteSession` | `RocksWriteSession` |
| `SelectedWriteSession` | alias | `RedbWriteSession` | `RocksWriteSession` |
| `PointRead` | trait | `RedbWriteSession`, `RedbLocalRead`, `redb::WriteTransaction`, `RedbMutationBatch`, `RedbSnapshot<R>` | `RocksWriteSession`, `RocksLocalRead`, `RocksMutationBatch`, `RocksSnapshot<R>` |
| `ValueGuard` | trait | `RedbWriteValueGuard`, `RedbValueGuard` | `RocksValueGuard` |
| `MutationBatch` | trait | `RedbMutationBatch` | `RocksMutationBatch` |
| `SelectedMutationBatch` | alias | `RedbMutationBatch` | `RocksMutationBatch` |
| `BorrowingTraversal` | trait | `RedbLocalTraversalOwner`, `RedbMutationBatch` | `RocksMutationBatch` |
| `BorrowingCursor` | trait | `RedbBorrowingTraversal` | `RocksBorrowingTraversal` |
| `SnapshotTraversal` | trait | `RedbSnapshot<R>` | `RocksSnapshot<R>` |
| `OwnedTraversal` | trait | `RedbTraversal<R>` | `RocksTraversal<R>` |
| `SnapshotDiagnostics` | trait | `RedbSnapshot<R>` | `RocksSnapshot<R>` |
| `SelectedLocalRead` | alias | `RedbLocalRead` | `RocksLocalRead` |
| `SelectedLocalTraversal` | alias | `RedbLocalTraversal` | `RocksBorrowingTraversal` |
| `SelectedOwnedTraversal` | alias | `RedbTraversal` | `RocksTraversal` |
| `SelectedInitializationSession::begin` | inherent | `RedbInitializationSession` | `RocksInitializationSession` |
| `SelectedSnapshot::validate_family` | inherent | `RedbSnapshot` | `RocksSnapshot` |
| `SelectedSnapshot::into_txn` | inherent | `RedbSnapshot` | `RocksSnapshot` |
| `SelectedSnapshot::new` | inherent | `RedbSnapshot` | `RocksSnapshot` |
| `SelectedLocalRead::borrowing_traversal` | inherent | `RedbLocalRead` | `RocksLocalRead` |
| `SelectedLocalTraversal::next_decoded` | inherent | `RedbLocalTraversal` | `RocksBorrowingTraversal` |

The inherent rows are the duck-typed surface: ordinary code calls these methods on a `Selected*`
type without a trait naming them, so the compiler would only report a change once a backend stopped
providing one. `SelectedInitializationSession` carries a lifetime for RocksDB and none for `redb`;
ordinary code names it only in expression position, which accepts either.

### Neutral data types

`CfId` (24 persisted families), `FamilyDescriptor`, `Codec`, `LogicalValue` and the engine-error
translation into `StorageError` are plain data and functions, not traits or aliases, so the table does
not check them. Each backend keeps its own layout and translation: table definitions and error
translation in `kv/redb/`, column-family names (sourced from the same descriptors) and error
translation in `kv/rocks_impl/`. Integer keys are big-endian bytes under RocksDB so the engine's
byte order is their numeric order; `redb` keeps native integer tables, and both persist the same
composite byte strings.

## Known counterexample

Ordinary code is meant never to name a raw engine type, but `Database::lease_snapshot` receives a
value from `SelectedSnapshot::into_txn` and hands it straight back to `SelectedSnapshot::new`. The
type is inferred and never written, so the source-level scans do not see it. Under `redb` that value
is the engine's raw read transaction, so an ordinary module does hold a raw engine value there. Under
RocksDB it is Grax's own opaque lease handle, not an engine type. Replacing the `redb` hand-off with
an engine-free one is a separate piece of work.

## Falsification conditions

The claim above, that a backend change is limited to the `Selected*` arms plus a new implementation
and dependency, can be disproved by finding any of:

1. Ordinary graph behavior (anything outside `kv` and its selected implementation) needs an edit to
   accommodate a new backend.
2. Adapter code (`kv/redb/**`, `kv/rocks_impl/**`) owns graph, catalog, scheduler, or index *policy*,
   as opposed to merely implementing the neutral obligations.
3. Ordinary code needs a raw-engine escape (a direct reference to an external engine crate, or to a
   concrete adapter type, outside the reviewed exceptions above).
4. A raw API or persisted definition (`TableDefinition`, `redb::Database`, a RocksDB handle, ...)
   appears outside the selected implementation.

Absent such a finding, a second backend is: implement the same neutral obligations in a new module,
then add its arm to the `Selected*` aliases, with no edit to
`db.rs`/`catalog.rs`/`read.rs`/`scheduler.rs`/`prop_index.rs`/`record.rs`/`stats.rs` (the "ordinary"
modules; see "Operation ownership") beyond the cfg gating named above and the engine-identity
bookkeeping a new engine must supply (the engine name recorded in the store and checked when it is
opened, in `db.rs`, `read.rs`, `tables.rs` and `lib.rs`).

## Operation ownership

Every operation category below is owned by an ordinary module, never by a selected implementation:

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
mutation/recovery paths); this is the expected shape, not a modeling gap.

## Fault injection decorators

`kv::fault::FaultPlan` is the backend-neutral vocabulary; each backend consumes it through its own
test-only decorator, built by that backend's inherent fault-plan constructor (compiled in test builds
or with the `fault-injection` feature). Neither decorator is a neutral obligation, so neither has a
row in the map. Both state semantic commit and durability outcomes, never a physical crash, and both
run the families in the same order. They act at different physical points:

- **redb** (`RedbFaultBackend` in `kv/redb/fault.rs`) wraps the storage backend inside the engine's
  own commit flush. The no-space budget counts the bytes of each write, and the durability-stage
  panic fires at the sync.
- **RocksDB** (`kv/rocks_impl/fault.rs`) acts once per commit, initialization included, after the
  commit's writes are pending and before the engine commit. The no-space budget counts the pending
  write batch, and the durability-stage panic fires before anything reaches the engine. It cannot
  model a failure after the engine applied a commit, or a partial sync.

So a byte budget or a stored state after the durability-stage panic need not match between the two.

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
