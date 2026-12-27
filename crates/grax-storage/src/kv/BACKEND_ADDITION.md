# Backend addition map

This document is the single map from every backend-neutral obligation the `kv` module declares (a
trait, or a `Selected*` type alias, plus the inherent methods ordinary code calls on the selected
types) to the concrete type that implements it. The one storage engine is RocksDB.

There is no runtime multi-backend dispatch anywhere in this crate: the `Selected*` aliases in
`kv/lifecycle.rs`, `kv/owner.rs`, `kv/write.rs`, `kv/batch.rs` and `kv/mod.rs` are the only place a
neutral obligation is bound to a backend. Adding a backend means implementing the neutral obligations
in a new module, choosing how the aliases select it, and adding its column to the table below. This
document makes no claim that doing so would be simple.

`DatabaseLifecycle` includes the selected physical-byte observation. Its implementation must accept
both neutral file and directory targets even when the selected backend's create/open admission is
narrower; target measurement is a lifecycle capability, not permission to open that target kind as
a database. Copying a directory database is the lifecycle's too: the adapter names the engine's lock file and
its file grammar and copies the files, and the neutral code owns the staging directory, its
publication and the rollback.

`DatabaseLifecycle` also names the engine it implements (`ENGINE`). Create writes that name into the
database's metadata and an open rejects a schema or engine mismatch and reports both. It is a
trait item, not a new obligation, so it has no row in the map. A lifecycle's `validate_open` must
begin by calling the neutral shape rejection (`reject_foreign_shape`) with its own `ENGINE`, so a
target that looks like another engine's database is refused with the typed diagnostic before the
backend's own checks or its native open run.

Create and open receive the store options (`StoreOptions`): the cache size and the log flush trigger
in bytes. An engine with a write-ahead log that has a flush trigger applies it at every create and
open; one without ignores it.

A lifecycle's `validate_create` must refuse every existing target through `refuse_existing_target`,
with its own `ENGINE`, so create never replaces, truncates or adopts one: a target shaped like another
engine's database is refused with the typed migration diagnostic, and any other existing target with
the typed existing-target refusal. The call comes before the native create.

`DatabaseOwner` includes backend measurements taken through the caller's already-admitted neutral
`SnapshotDiagnostics` capability, bounded semantic maintenance, and the figures of a maintenance
report (reclaimable bytes, bytes awaiting compaction, free disk bytes), each read independently,
unavailable as a whole when the engine has no value for any part, and never opening a read. Its implementation must report
only facts the selected engine actually exposes, distinguish unsupported metrics from available
zeroes, propagate attempted measurement failures, and never open a second transaction for them.
Maintenance must distinguish work from an already-reached fixed point and must propagate an error
even when an earlier bounded pass performed work. Under RocksDB the binding's compaction call
returns no status, so a compaction failure is observed through the engine's background error, which
maintenance checks after each family; a flush error is returned directly. The engine can also decline
or abort a manual compaction without recording any error, and the binding does not expose a
compaction call's status. `AlreadyAtFixedPoint` therefore means only that a flush and a manual
compaction pass of every family completed with no recorded background error and no change in the
live table-file list; it is not a proof that nothing was left to compact. `AlreadyAtFixedPoint` is reported only when the run's first pass found no change; a run whose
first pass changed the list reports `WorkPerformed` even if a later pass found nothing more. A
measurement read, a
commit-sequence read or a snapshot opened and dropped can each leave one more round of work, so a
backend must settle within three runs of the first that did work and then stay settled.

A maintenance pass is, for each of the store's families in turn, one flush step and one
compaction step. The compaction step is the whole-range compaction together with the retrieval of
its status: the engine's compaction call returns none, so a compaction that fails is seen only at
the wait that follows, and the two are one unit. A step that fails ends the pass with its error.
A run limit and the call's cancellation token are checked before each step and never inside one, so
the status of a compaction that has begun is always retrieved before the run can stop; a step that
fails wins over a stop. A run that stops reports the pass (numbered from 1), the family and the kind
of step it did not start.

A directory-backed backend's create, open and destroy act on the target path by name. They assume the
path keeps naming the same directory for the duration of the call; the checks made just before the
native call, and the cleanup of a failed create (which removes only the directory it reserved, and
only while it is empty), narrow the window and do not close it.

`family_stored_bytes` is a figure each backend defines for itself. The RocksDB figure is a figure of
the live store (table-file bytes plus memtable bytes read from the engine), not of the snapshot's
sequence. The `SnapshotDiagnostics` documentation says so, and a figure is comparable only with
another figure of the same backend.

A backend that supports online backup supplies the measurement its free-space check uses: the
unflushed in-memory bytes summed over every column family or its equivalent, the `default` family
included, a backend that cannot report it refusing the backup. It also supplies a checkpoint: a call that writes a complete,
openable store of the live database into a directory that does not yet exist, and a list of the live
table files with their levels. The checkpoint runs while the write lane is held, so it may not wait
on a writer, and it cannot be interrupted. The backup operation, not the backend, owns the staging
directory, the lock on the written store, the move to the destination and every removal. A backend
that cannot hard-link, or that checkpoints by copying, still meets the contract; the cost report then
counts every file as copied.

A backend supplies the four steps a close takes before its owner is destroyed: a sync of the
write-ahead log (or its equivalent, so every acknowledged commit is durable), a request to write
everything held in memory to its files, a bounded wait for its outstanding background work, that
request among it, and the free bytes of the disk holding the store. The request does not wait for
the writing. The wait takes a nonzero timeout and tells a wait that ran out of time from any other
failure; it starts no flush of its own, and no step cancels background work. The destruction of the owner is the close itself,
so a backend's close is its drop. A backend's open can also be observed: given an observation it
measures the log files just before its own open and times that open attempt alone (its directory recheck and option construction included), and given none it does
neither.

## What checks the table

The table under "Obligation map" is parsed by two checks, so a row cannot drift from the code
unnoticed.

1. **A source-level check in `xtask feature-policy`** (`xtask/src/feature_policy/backend_map.rs`),
   which reads the `kv` sources with `syn` and never compiles the backend. It inspects the top-level
   declarations the files hold now. It runs in the workspace gate. It fails when: a trait or
   `Selected*` alias declared in `kv/*.rs` has no row, or a row names an obligation that is not
   declared; an alias does not have exactly one arm with no `cfg`, or the arm names a type other than
   the recorded one, or the recorded type is not defined in the backend's module tree; a trait row
   names a type with no `impl Trait for Type` in that tree, or the tree has an `impl` of a neutral
   trait that the row does not record; a cell is empty; or an inherent row names a method the recorded
   type does not have (by name; it does not compare signatures). It cannot see an `impl` generated by
   a macro or a blanket `impl`, or a declaration inside an inline module or a function body.
2. **Compiled witnesses in `grax-storage`** (`kv/backend_map.rs`, test builds). The compiler proves
   that each recorded type satisfies its trait and that each alias is the recorded type. For the
   inherent rows it proves only that the listed calls compile in the call shapes ordinary code uses;
   it does not compare exact signatures. The recorded pairs come from the same tokens as the proof and
   must equal the document's column. Planted wrong bindings are rejected.

`cargo xtask gate all` runs both. To run the witnesses alone:

```
cargo nextest run --locked -p grax-storage --lib -E 'test(backend_addition)'
```

## Obligation map

Type names are as written in the source; a generic argument list is ignored when comparing.

| Obligation | Kind | RocksDB selection |
|---|---|---|
| `DatabaseLifecycle` | trait | `RocksDatabaseLifecycle` |
| `SelectedDatabaseLifecycle` | alias | `RocksDatabaseLifecycle` |
| `DatabaseOwner` | trait | `RocksDatabaseOwner` |
| `SelectedDatabaseOwner` | alias | `RocksDatabaseOwner` |
| `InitializationSession` | trait | `RocksInitializationSession` |
| `SelectedInitializationSession` | alias | `RocksInitializationSession` |
| `SelectedSnapshot` | alias | `RocksSnapshot` |
| `WriteSession` | trait | `RocksWriteSession` |
| `SelectedWriteSession` | alias | `RocksWriteSession` |
| `PointRead` | trait | `RocksWriteSession`, `RocksLocalRead`, `RocksMutationBatch`, `RocksSnapshot<R>` |
| `ValueGuard` | trait | `RocksValueGuard` |
| `MutationBatch` | trait | `RocksMutationBatch` |
| `SelectedMutationBatch` | alias | `RocksMutationBatch` |
| `BorrowingTraversal` | trait | `RocksMutationBatch` |
| `BorrowingCursor` | trait | `RocksBorrowingTraversal` |
| `SnapshotTraversal` | trait | `RocksSnapshot<R>` |
| `OwnedTraversal` | trait | `RocksTraversal<R>` |
| `SnapshotDiagnostics` | trait | `RocksSnapshot<R>` |
| `SelectedLocalRead` | alias | `RocksLocalRead` |
| `SelectedLocalTraversal` | alias | `RocksBorrowingTraversal` |
| `SelectedOwnedTraversal` | alias | `RocksTraversal` |
| `SelectedBulkStore` | alias | `RocksBulkStore` |
| `SelectedInitializationSession::begin` | inherent | `RocksInitializationSession` |
| `SelectedSnapshot::validate_family` | inherent | `RocksSnapshot` |
| `SelectedSnapshot::into_txn` | inherent | `RocksSnapshot` |
| `SelectedSnapshot::new` | inherent | `RocksSnapshot` |
| `SelectedLocalRead::borrowing_traversal` | inherent | `RocksLocalRead` |
| `SelectedLocalTraversal::next_decoded` | inherent | `RocksBorrowingTraversal` |
| `SelectedBulkStore::new` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::create` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::reopen` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::owner` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::writer` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::check_parts` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::made_files` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::ingest` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::family_digest` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::verify` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::drop_marker` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::close` | inherent | `RocksBulkStore` |
| `SelectedBulkStore::release` | inherent | `RocksBulkStore` |

The inherent rows are the duck-typed surface: ordinary code calls these methods on a `Selected*`
type without a trait naming them, so the compiler would only report a change once a backend stopped
providing one. `SelectedInitializationSession` carries a lifetime that ordinary code does not spell:
it names the alias only in expression position.

### Neutral data types

`CfId` (25 persisted families), `FamilyDescriptor`, `Codec`, `LogicalValue` and the engine-error
translation into `StorageError` are plain data and functions, not traits or aliases, so the table does
not check them. The backend keeps its own layout and translation in `kv/rocks_impl/`: column-family
names (sourced from the same descriptors) and error translation. Integer keys are big-endian bytes,
so the engine's byte order is their numeric order.

## Falsification conditions

The claim above, that a backend change is limited to the `Selected*` arms plus a new implementation
and dependency, can be disproved by finding any of:

1. Ordinary graph behavior (anything outside `kv` and its selected implementation) needs an edit to
   accommodate a new backend.
2. Adapter code (`kv/rocks_impl/**`) owns graph, catalog, scheduler, or index *policy*, as opposed to
   merely implementing the neutral obligations.
3. Ordinary code needs a raw-engine escape (a direct reference to an external engine crate, or to a
   concrete adapter type).
4. A raw API or persisted definition (a RocksDB handle, a column-family name, ...) appears outside
   the selected implementation.

Absent such a finding, a second backend is: implement the same neutral obligations in a new module,
then select it through the `Selected*` aliases, with no edit to
`db.rs`/`catalog.rs`/`read.rs`/`scheduler.rs`/`prop_index.rs`/`record.rs`/`stats.rs` (the "ordinary"
modules; see "Operation ownership") beyond the engine-identity bookkeeping a new engine must supply
(the engine name recorded in the store and checked when it is opened, in `db.rs`, `read.rs`,
`tables.rs` and `lib.rs`).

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
`prune_in_chunks`, the DDL `create_index`/`apply_drop_index` family, and ordinary
mutation/recovery paths); this is the expected shape, not a modeling gap.

## Fault injection decorator

`kv::fault::FaultPlan` is the backend-neutral vocabulary; a backend consumes it through its own
test-only decorator, built by that backend's inherent fault-plan constructor (compiled in test builds
or with the `fault-injection` feature). The decorator is not a neutral obligation, so it has no row in
the map. It states semantic commit and durability outcomes, never a physical crash.

The RocksDB decorator (`kv/rocks_impl/fault.rs`) acts once per commit, initialization included, after
the commit's writes are pending and before the engine commit. The no-space budget counts the pending
write batch, and the durability-stage panic fires before the engine commit. One further fault acts
after the engine commit, of a write session only: the commit has applied and the call reports an I/O
failure, with the outcome unknown. It models "applied, then reported as failed"; a partial sync or a
partly applied batch is not modeled.

The maintenance hold is consulted at five points of a run, not at a commit: once the lane is held
and before reads are closed, once reads are closed and before the open reads are judged, inside the
owner's maintenance (the lane held, new reads refused), between a family's flush and its compaction
and just after the lane is released, before the maintenance claim ends. Each arm is consumed by one run, and its controller releases it when
dropped.

A maintenance step failure is consulted once per step, after the step has run, at the engine result
of the flush and at the status retrieval of the compaction (the wait that follows the compaction
call). The armed status replaces that result and is classified at the step's own site as a real
status of that kind would be. Its count is of steps of the armed kind, across the passes of a run
and across runs, and it fires once.

The summed figures, of a maintenance report and of the store's signals, are consulted per family:
an armed answer replaces the engine's reading of one of the six summed properties at one family (a
value, no value, or a failed reading), and a separate answer replaces the disk headroom. Answers
persist until replaced; a reading with none is the engine's.

The one-shot commit failure holds one slot with two forms: a payload returned verbatim, or a neutral status
kind with a message that the backend classifies as it would a real status at its commit. A later arm of
either form replaces the earlier.

| Family | Construction/arm method(s) | Configuration method | Release/notification/observation control(s) |
|---|---|---|---|
| `commit_failure` | `arm_next_commit_failure`, `arm_next_commit_failure_with_payload`, `arm_next_commit_failure_with_status` | (none) | (none) |
| `after_commit_failure` | `arm_after_commit_failure` | (none) | (none) |
| `no_space` | `arm_no_space_after_bytes` | (none) | (none) |
| `intermittent` | `arm_intermittent_commit_failure` | (none) | (none) |
| `blocked_commit` | `arm_blocked_commit` | (none) | `release_blocked_commit`, `blocked_commit_arrivals`, `wait_until_blocked_commit_arrived` |
| `commit_panic` | `arm_commit_panic` | `configure_panic_on_commit_for_named_thread` | (none) |
| `durability_stage_panic` | `arm_panic_at_durability_stage` | `configure_panic_at_durability_stage` | (none) |
| `maintenance_pause` | `arm_maintenance_pause` | (none) | `MaintenancePause::release` (also on drop), `MaintenancePause::wait_until_paused` |
| `figure_answers` | `arm_figure_answer`, `arm_headroom_answer` | (none) | (none) |
| `run_expiry` | `arm_run_expiry_after_admission` | (none) | `maintenance_status_retrievals` (compaction steps that reached their status) |
| `table_listing_failure` | `arm_table_listing_failure` | (none) | (none) |
| `maintenance_step_failure` | `arm_maintenance_step_failure` | (none) | `Database::live_table_files_for_test` (the file listing a test compares) and `Database::settle_background_work_for_test` (waits for outstanding flush and compaction jobs on a quiet fixture) |

The decorator is gated by `grax-storage`'s own non-default `fault-injection` Cargo feature. Every
edge that requests it is a reviewed dev-only edge: `grax-storage`'s own `[dev-dependencies]`
self-reference (unifying the feature on for this crate's own integration tests), plus `grax-server`,
`grax-query`, and `grax`'s own identical `[dev-dependencies]` self-references. No normal/product
dependency edge may request this feature.
