//! Source scans of the boundary between storage and this adapter: the neutral contracts name no
//! engine type, the selected aliases name the adapter's types, and blind writes never read.

/// The source texts the scans read. A scan takes them as a value, so an edited copy can show that it
/// fails.
struct Sources {
    batch_contract: String,
    owner_contract: String,
    traversal_contract: String,
    write_contract: String,
    database: String,
    database_maintenance: String,
    maintenance_vocabulary: String,
    fault_vocabulary: String,
    library: String,
    read: String,
    adapter_batch: String,
    adapter_write: String,
    backup_report: String,
    backup_call: String,
    backup_store: String,
    close_runner: String,
    close_adapter: String,
    close_forward: String,
}

impl Sources {
    fn committed() -> Self {
        Self {
            batch_contract: include_str!("../batch.rs").to_owned(),
            owner_contract: include_str!("../owner.rs").to_owned(),
            traversal_contract: include_str!("../traversal.rs").to_owned(),
            write_contract: include_str!("../write.rs").to_owned(),
            database: include_str!("../../db.rs").to_owned(),
            database_maintenance: include_str!("../../db/maintenance.rs").to_owned(),
            maintenance_vocabulary: include_str!("../../maintenance.rs").to_owned(),
            fault_vocabulary: include_str!("../fault.rs").to_owned(),
            library: include_str!("../../lib.rs").to_owned(),
            read: include_str!("../../read.rs").to_owned(),
            adapter_batch: include_str!("batch.rs").to_owned(),
            adapter_write: include_str!("write.rs").to_owned(),
            backup_report: include_str!("../../backup.rs").to_owned(),
            backup_call: include_str!("../../db/backup.rs").to_owned(),
            backup_store: include_str!("../lifecycle/backup.rs").to_owned(),
            close_runner: include_str!("../../db/shutdown.rs").to_owned(),
            close_adapter: include_str!("shutdown.rs").to_owned(),
            close_forward: include_str!("owner.rs").to_owned(),
        }
    }
}

/// How the engine's own types are spelled, in a path or in a signature.
const ENGINE_TYPES: [&str; 8] = [
    "rocksdb::",
    "NativeDb",
    "NativeTxn",
    "BoundColumnFamily",
    "WriteOptions",
    "WriteBatch",
    "DBPinnableSlice",
    "DBRawIterator",
];

/// The engine calls that reach a column family directly, which a neutral consumer never makes.
const ENGINE_ACCESS: [&str; 11] = [
    "rocksdb::",
    "cf_handle",
    "family_handle",
    "get_cf",
    "get_pinned",
    "put_cf",
    "delete_cf",
    "merge_cf",
    "iterator_cf",
    "prefix_iterator",
    "raw_iterator",
];

/// Every spelling of a read, by the engine or through the neutral point reads.
const READS: [&str; 8] = [
    "read_guard",
    "point_get",
    "inspect_point",
    ".get(",
    ".get_",
    "multi_get",
    "iterator",
    "key_may_exist",
];

/// The text of `source` from the first `from` up to the next `to` after it.
fn region<'s>(source: &'s str, from: &str, to: &str) -> &'s str {
    let start = source
        .find(from)
        .unwrap_or_else(|| panic!("`{from}` is not in the source"));
    let rest = &source[start..];
    let end = rest[from.len()..]
        .find(to)
        .unwrap_or_else(|| panic!("`{to}` does not follow `{from}`"));
    &rest[..from.len() + end]
}

/// `source` without its whole-line comments, for needles that prose may use.
fn code(source: &str) -> String {
    source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// `source` with every run of white space collapsed, so a wrapped item can be matched.
fn squashed(source: &str) -> String {
    source.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn assert_holds(part: &str, required: &[&str], what: &str) {
    for needle in required {
        assert!(part.contains(needle), "{what}: missing `{needle}`");
    }
}

fn assert_free_of(part: &str, forbidden: &[&str], what: &str) {
    for needle in forbidden {
        assert!(!part.contains(needle), "{what}: found `{needle}`");
    }
}

#[test]
fn mutation_batch_contract_is_borrowing_static_and_uses_neutral_traversal() {
    check_mutation_batch_contract_is_borrowing_static_and_uses_neutral_traversal(
        &Sources::committed(),
    );
}

fn check_mutation_batch_contract_is_borrowing_static_and_uses_neutral_traversal(sources: &Sources) {
    let batch_contract = sources.batch_contract.as_str();
    let traversal_contract = sources.traversal_contract.as_str();
    let write_contract = sources.write_contract.as_str();
    let database = sources.database.as_str();
    let adapter_batch = sources.adapter_batch.as_str();
    assert_holds(
        batch_contract,
        &[
            "trait MutationBatch: PointRead + BorrowingTraversal + Sized",
            "blind_put",
            "blind_delete",
            "put_with_prior",
            "delete_with_prior",
        ],
        "batch.rs",
    );
    assert_holds(
        traversal_contract,
        &[
            "trait BorrowingCursor",
            "trait BorrowingTraversal",
            "type Cursor<'batch>: BorrowingCursor",
        ],
        "traversal.rs",
    );
    assert_holds(
        write_contract,
        &[
            "type Batch<'session>: MutationBatch",
            "fn mutation_batch(&self) -> Result<Self::Batch<'_>",
        ],
        "write.rs",
    );
    assert_free_of(batch_contract, &["prop_index_value_exists"], "batch.rs");

    let neutral_trait = &batch_contract[batch_contract
        .find("pub(crate) trait MutationBatch")
        .expect("the batch trait is declared")..];
    assert_free_of(neutral_trait, &ENGINE_TYPES, "the MutationBatch trait");
    assert_free_of(neutral_trait, &["Rocks", "dyn "], "the MutationBatch trait");

    // The adapter's blind writes delegate without asking for the prior value, and the shared
    // helpers read only when it is asked for.
    let blind_put = region(adapter_batch, "fn blind_put(", "fn blind_delete(");
    let blind_delete = region(adapter_batch, "fn blind_delete(", "fn put_with_prior(");
    assert_holds(
        blind_put,
        &["self.put(family, key, value, false)"],
        "batch blind_put",
    );
    assert_holds(
        blind_delete,
        &["self.delete(family, key, false)"],
        "batch blind_delete",
    );
    for (part, what) in [
        (blind_put, "batch blind_put"),
        (blind_delete, "batch blind_delete"),
    ] {
        assert_free_of(part, &READS, what);
    }
    let put = region(adapter_batch, "fn put(", "fn delete(");
    let delete = region(adapter_batch, "fn delete(", "impl PointRead for");
    for (helper, what) in [(put, "batch put"), (delete, "batch delete")] {
        let guarded = "if capture_prior { read_guard(";
        let helper = squashed(helper);
        assert_holds(&helper, &[guarded], what);
        assert_free_of(&helper.replacen(guarded, "", 1), &READS, what);
    }
    let production = adapter_batch
        .split("#[cfg(test)]")
        .next()
        .expect("split yields a first piece");
    assert_free_of(
        production,
        &["fn prop_index_value_exists"],
        "the adapter batch",
    );

    let ingest = region(database, "pub fn ingest<F, T>", "pub fn catalog(");
    let order = [
        "let flush_result = batch.counters.flush(&mut batch.tables);",
        "drop(batch);",
        "match flush_result {",
    ]
    .map(|step| {
        ingest
            .find(step)
            .unwrap_or_else(|| panic!("ingest: missing `{step}`"))
    });
    assert!(order[0] < order[1] && order[1] < order[2], "{order:?}");
}

#[test]
fn selected_capability_aliases_name_the_rocksdb_types() {
    check_selected_capability_aliases_name_the_rocksdb_types(&Sources::committed());
}

fn check_selected_capability_aliases_name_the_rocksdb_types(sources: &Sources) {
    let batch_contract = sources.batch_contract.as_str();
    let traversal_contract = sources.traversal_contract.as_str();
    let write_contract = sources.write_contract.as_str();
    assert_holds(
        &squashed(batch_contract),
        &["type SelectedMutationBatch<'session> = super::rocks_impl::RocksMutationBatch<'session>;"],
        "batch.rs",
    );
    assert_holds(
        &squashed(write_contract),
        &["type SelectedWriteSession<'db> = super::rocks_impl::RocksWriteSession<'db>;"],
        "write.rs",
    );
    assert_holds(
        traversal_contract,
        &["trait OwnedTraversal", "trait BorrowingCursor"],
        "traversal.rs",
    );
    assert_free_of(batch_contract, &["prop_index_value_exists"], "batch.rs");
    for (contract, what) in [
        (batch_contract, "batch.rs"),
        (write_contract, "write.rs"),
        (traversal_contract, "traversal.rs"),
    ] {
        assert_free_of(contract, &["dyn ", "rocksdb::"], what);
    }
}

#[test]
fn selected_write_session_owns_no_neutral_rocksdb_vocabulary() {
    check_selected_write_session_owns_no_neutral_rocksdb_vocabulary(&Sources::committed());
}

fn check_selected_write_session_owns_no_neutral_rocksdb_vocabulary(sources: &Sources) {
    let write_contract = sources.write_contract.as_str();
    let database = sources.database.as_str();
    assert_free_of(write_contract, &ENGINE_TYPES, "write.rs");
    assert_free_of(write_contract, &["dyn ", "Box<"], "write.rs");
    assert_holds(
        &squashed(write_contract),
        &["type SelectedWriteSession<'db> = super::rocks_impl::RocksWriteSession<'db>;"],
        "write.rs",
    );

    assert_holds(
        database,
        &[
            "session: Option<SelectedWriteSession<'db>>",
            "self.core.owner.begin_write()",
        ],
        "db.rs",
    );
    assert_free_of(database, &["rocksdb::"], "db.rs");
    // A doc comment there points at the adapter's fault module, so these are judged on code only.
    for (part, what) in [
        (database, "db.rs"),
        (sources.database_maintenance.as_str(), "db/maintenance.rs"),
        (sources.maintenance_vocabulary.as_str(), "maintenance.rs"),
        (sources.fault_vocabulary.as_str(), "kv/fault.rs"),
    ] {
        assert_free_of(
            &code(part),
            &[
                "rocks_impl",
                "RocksWriteSession",
                "RocksDatabaseOwner",
                "NativeDb",
                "NativeTxn",
            ],
            what,
        );
    }
    for (part, what) in [
        (&sources.database_maintenance, "db/maintenance.rs"),
        (&sources.maintenance_vocabulary, "maintenance.rs"),
        (&sources.fault_vocabulary, "kv/fault.rs"),
    ] {
        assert_free_of(part, &["rocksdb::"], what);
    }
}

#[test]
fn owner_contracts_are_backend_neutral_and_use_only_selected_aliases() {
    check_owner_contracts_are_backend_neutral_and_use_only_selected_aliases(&Sources::committed());
}

fn check_owner_contracts_are_backend_neutral_and_use_only_selected_aliases(sources: &Sources) {
    let owner_contract = sources.owner_contract.as_str();
    for (name, alias) in [
        ("DatabaseOwner", "SelectedDatabaseOwner"),
        ("InitializationSession", "SelectedInitializationSession"),
    ] {
        let body = region(
            owner_contract,
            &format!("pub(crate) trait {name}"),
            &format!("pub(crate) type {alias}"),
        );
        assert_free_of(body, &ENGINE_TYPES, name);
        assert_free_of(body, &["Rocks", "rocks_impl", "dyn ", "Box<"], name);
    }
    assert_free_of(
        owner_contract,
        &[
            "rocksdb::",
            "use super::rocks_impl",
            "use crate::kv::rocks_impl",
        ],
        "owner.rs",
    );
    assert_holds(
        &squashed(owner_contract),
        &[
            "type SelectedSnapshot<R> = super::rocks_impl::RocksSnapshot<R>;",
            "type SelectedInitializationSession<'db> = super::rocks_impl::RocksInitializationSession<'db>;",
            "type SelectedDatabaseOwner = super::rocks_impl::RocksDatabaseOwner;",
        ],
        "owner.rs",
    );
}

#[test]
fn session_point_writes_are_blind_and_consumers_stay_neutral() {
    check_session_point_writes_are_blind_and_consumers_stay_neutral(&Sources::committed());
}

fn check_session_point_writes_are_blind_and_consumers_stay_neutral(sources: &Sources) {
    let database = sources.database.as_str();
    let read = sources.read.as_str();
    let adapter_write = sources.adapter_write.as_str();
    let blind_put = region(adapter_write, "fn blind_put(", "fn blind_delete(");
    let blind_delete = region(adapter_write, "fn blind_delete(", "fn commit(self)");
    assert_free_of(blind_put, &READS, "session blind_put");
    assert_free_of(blind_delete, &READS, "session blind_delete");

    let node_property = region(
        database,
        "fn batch_apply_node_prop(",
        "fn batch_apply_edge_prop(",
    );
    assert_holds(
        node_property,
        &["read_node_rec_neutral", "tables.blind_put"],
        "batch_apply_node_prop",
    );
    assert_free_of(node_property, &ENGINE_ACCESS, "batch_apply_node_prop");

    let local_read = region(read, "impl<'txn> LocalRead<'txn>", "const _: fn()");
    assert_holds(
        local_read,
        &[
            "read_node(&self.inner, id, db)",
            "read_edge(&self.inner, id, db)",
        ],
        "LocalRead",
    );
    assert_free_of(local_read, &ENGINE_ACCESS, "LocalRead");
}

#[test]
fn snapshot_traversal_contract_names_no_engine_or_lease_type() {
    check_snapshot_traversal_contract_names_no_engine_or_lease_type(&Sources::committed());
}

fn check_snapshot_traversal_contract_names_no_engine_or_lease_type(sources: &Sources) {
    let traversal_contract = sources.traversal_contract.as_str();
    assert_free_of(traversal_contract, &ENGINE_TYPES, "traversal.rs");
    assert_free_of(
        traversal_contract,
        &[
            "rocks_impl",
            "SnapshotLease",
            "SnapshotPin",
            "LeaseRegistry",
            "unsafe",
            "dyn ",
        ],
        "traversal.rs",
    );
    // A doc comment there says what RocksDB reports, so this name is judged on code only.
    assert_free_of(&code(traversal_contract), &["Rocks"], "traversal.rs");
}

#[test]
fn snapshot_out_raw_uses_bounded_neutral_traversal() {
    check_snapshot_out_raw_uses_bounded_neutral_traversal(&Sources::committed());
}

fn check_snapshot_out_raw_uses_bounded_neutral_traversal(sources: &Sources) {
    let library = sources.library.as_str();
    let helper = region(library, "fn snapshot_out_raw(", "/// Fixed per-open-cursor");
    assert_holds(
        helper,
        &[
            "CfId::OutAdj",
            "TraversalBound::Included",
            "LogicalValue::Bytes",
            "cursor.next_entry()",
        ],
        "snapshot_out_raw",
    );
    assert_free_of(helper, &ENGINE_ACCESS, "snapshot_out_raw");
    assert_free_of(helper, &[".range(", "DBPinnableSlice"], "snapshot_out_raw");
}

#[test]
fn focused_node_consumer_contains_no_column_family_or_slice_mechanics() {
    check_focused_node_consumer_contains_no_column_family_or_slice_mechanics(&Sources::committed());
}

fn check_focused_node_consumer_contains_no_column_family_or_slice_mechanics(sources: &Sources) {
    let read = sources.read.as_str();
    let consumer = region(read, "pub(crate) fn read_node(", "pub(crate) fn read_edge(");
    assert_holds(
        consumer,
        &["PointRead", "CfId::Nodes", "LogicalValue::U64"],
        "read_node",
    );
    assert_free_of(consumer, &ENGINE_ACCESS, "read_node");
    assert_free_of(consumer, &["tables::", "DBPinnableSlice"], "read_node");
}

#[test]
fn backup_sources_name_no_engine_type_or_access() {
    check_backup_sources_name_no_engine_type_or_access(&Sources::committed());
}

fn check_backup_sources_name_no_engine_type_or_access(sources: &Sources) {
    for (name, source) in [
        ("backup.rs", &sources.backup_report),
        ("db/backup.rs", &sources.backup_call),
        ("lifecycle/backup.rs", &sources.backup_store),
    ] {
        assert_free_of(source, &ENGINE_TYPES, name);
        assert_free_of(source, &ENGINE_ACCESS, name);
    }
}

#[test]
fn close_sources_sync_flush_and_wait_and_nothing_else() {
    check_close_sources_sync_flush_and_wait_and_nothing_else(&Sources::committed());
}

/// The close runner names no engine type, and neither close source reads the commit sequence,
/// compacts, cancels background work or passes a zero (unbounded) timeout. The adapter syncs the
/// log, asks once for a flush of every family without waiting for it, and waits for background work
/// without a flush of its own.
fn check_close_sources_sync_flush_and_wait_and_nothing_else(sources: &Sources) {
    let runner = production(&sources.close_runner);
    let adapter = production(&sources.close_adapter);
    assert_free_of(&runner, &ENGINE_TYPES, "db/shutdown.rs");
    assert_free_of(&runner, &ENGINE_ACCESS, "db/shutdown.rs");
    // The one permitted flush call, pinned below.
    let others = adapter.replacen("flush_cfs_opt(", "", 1);
    for (name, source) in [("db/shutdown.rs", &runner), ("shutdown.rs", &others)] {
        assert_free_of(
            source,
            &[
                "commit_seq",
                "cancel_all_background_work",
                "flush_cf",
                "flush_opt",
                "compact_range",
                ".flush(",
                "set_timeout(0",
            ],
            name,
        );
    }
    let adapter = compact(&adapter);
    assert_holds(
        &adapter,
        &[
            "flush_wal(true)",
            "set_flush(false)",
            "set_timeout(timeout_micros)",
        ],
        "shutdown.rs",
    );
    // The effective wait: its options are exactly these and reach the engine as built, and the
    // timeout is the one the runner derived from the time left and never zero.
    let wait = body(
        &production(&sources.close_adapter),
        "fn native_wait_background(",
    )
    .map(compact)
    .unwrap_or_default();
    assert_eq!(
        wait,
        "{letmutoptions=WaitForCompactOptions::default();options.set_flush(false);options.set_abort_on_pause(true);options.set_timeout(timeout_micros);self.inner.wait_for_compact(&options).map_err(|error|wait_failure_of_kind(&self.latch,error.kind(),error.as_ref()))}",
        "shutdown.rs: the wait is not configured as pinned"
    );
    let sync = body(&production(&sources.close_adapter), "fn native_sync_log(")
        .map(compact)
        .unwrap_or_default();
    assert_eq!(
        sync, "{self.inner.flush_wal(true).map_err(|error|self.latch.engine_status(&error,Site::LogSync))}",
        "shutdown.rs: the log sync is not pinned"
    );
    let flush = body(
        &production(&sources.close_adapter),
        "fn native_request_flush(",
    )
    .map(compact)
    .unwrap_or_default();
    assert_eq!(
        flush,
        "{lethandles=CfId::ALL.into_iter().map(|family|self.family_handle(family)).collect::<Result<Vec<_>,_>>()?;lethandles:Vec<_>=handles.iter().collect();letmutoptions=FlushOptions::default();options.set_wait(false);self.inner.flush_cfs_opt(&handles,&options).map_err(|error|self.latch.engine_status(&error,Site::Flush))}",
        "shutdown.rs: the flush request is not pinned"
    );
    // The forwarders add nothing but the fault hook, which is test-only code.
    let forward = production(&sources.close_forward);
    let forwarded = |header: &str, hook: &str| {
        body(&forward, header)
            .map(compact)
            .unwrap_or_default()
            .replace("#[cfg(any(test,feature=))]", "")
            .replace(hook, "")
    };
    assert_eq!(
        forwarded("fn wait_background(", "self.close_wait_hook()?;"),
        "{self.native_wait_background(timeout_micros)}",
        "owner.rs: the wait is not forwarded unchanged"
    );
    assert_eq!(
        forwarded("fn sync_log(", "self.close_sync_hook()?;"),
        "{self.native_sync_log()}",
        "owner.rs: the log sync is not forwarded unchanged"
    );
    assert_eq!(
        forwarded("fn request_flush(", "self.close_flush_hook()?;"),
        "{self.native_request_flush()}",
        "owner.rs: the flush request is not forwarded unchanged"
    );
    let runner = compact(&runner);
    let derived = runner.matches("wait_background(").count() == 1
        && runner.contains("letremaining=deadline.saturating_duration_since(Instant::now());letSome(wait)=native_wait_micros(remaining)else")
        && runner.contains("self.core.owner.wait_background(wait)");
    let name = "db/shutdown.rs";
    assert!(
        derived,
        "{name}: the wait is not the time derived from the deadline"
    );
    let waited = "self.wait_for_jobs(deadline)";
    let ordered = runner.split_once("self.core.owner.request_flush()");
    assert!(
        ordered.is_some_and(|(before, after)| before.contains(waited) && after.contains(waited)),
        "{name}: the flush request is not between two waits"
    );
}

#[test]
fn an_ordinary_open_observes_nothing() {
    check_an_ordinary_open_observes_nothing(&Sources::committed());
}

/// The ordinary open hands the shared open no observation, and the owner measures and times only
/// when it is given one.
fn check_an_ordinary_open_observes_nothing(sources: &Sources) {
    let ordinary = region(
        &sources.database,
        "pub fn open_with_recovery_config(",
        "pub fn open_reported(",
    );
    let packed = compact(&production(ordinary));
    let name = "db.rs";
    assert!(
        packed.contains(
            "Self::open_inner(path.as_ref(),limits,memory,recovery,effects_sink,None,governor,)"
        ),
        "{name}: the ordinary open is given an observation"
    );
    let shared = region(&sources.database, "fn open_inner(", "fn assemble(");
    let shared = compact(&production(shared));
    let forwarded = shared
        .contains("Self::open_admitted(path,limits,memory,recovery,effects_sink,observe,governor,")
        && shared
            .contains("SelectedDatabaseOwner::open_observed(admission.target(),options,observe)");
    assert!(forwarded, "{name}: the shared open drops the observation");
    let owner = compact(&production(&sources.close_forward));
    let conditional = owner
        .contains("ifletSome(seen)=observe.as_deref_mut(){seen.log_bytes=walk(target)")
        && owner.contains("letbegan=observe.is_some().then(Instant::now);");
    let owner_name = "owner.rs";
    assert!(
        conditional,
        "{owner_name}: the walk or the clock is not conditional"
    );
}

/// Each scan, with one edit to a source it reads that it must reject.
#[test]
fn every_seam_scan_rejects_a_mutated_source() {
    type Case = (fn(&Sources), fn(&mut Sources), &'static str);
    let cases: [Case; 25] = [
        (
            check_mutation_batch_contract_is_borrowing_static_and_uses_neutral_traversal,
            |s| s.batch_contract.push_str("\nfn f(_: rocksdb::Error) {}\n"),
            "the MutationBatch trait: found `rocksdb::`",
        ),
        (
            check_selected_capability_aliases_name_the_rocksdb_types,
            |s| {
                s.write_contract = s
                    .write_contract
                    .replace("rocks_impl::RocksWriteSession", "OtherSession")
            },
            "write.rs: missing",
        ),
        (
            check_selected_write_session_owns_no_neutral_rocksdb_vocabulary,
            |s| s.database.push_str("\nuse crate::kv::rocks_impl;\n"),
            "db.rs: found `rocks_impl`",
        ),
        (
            check_selected_write_session_owns_no_neutral_rocksdb_vocabulary,
            |s| {
                s.database_maintenance.push_str(
                    "
struct RocksWriteSession;
",
                )
            },
            "db/maintenance.rs: found `RocksWriteSession`",
        ),
        (
            check_selected_write_session_owns_no_neutral_rocksdb_vocabulary,
            |s| s.maintenance_vocabulary.push_str("\nuse rocksdb::DB;\n"),
            "maintenance.rs: found `rocksdb::`",
        ),
        (
            check_selected_write_session_owns_no_neutral_rocksdb_vocabulary,
            |s| {
                s.maintenance_vocabulary
                    .push_str("\nstruct RocksWriteSession;\n")
            },
            "maintenance.rs: found `RocksWriteSession`",
        ),
        (
            check_selected_write_session_owns_no_neutral_rocksdb_vocabulary,
            |s| s.fault_vocabulary.push_str("\nuse rocksdb::DB;\n"),
            "kv/fault.rs: found `rocksdb::`",
        ),
        (
            check_selected_write_session_owns_no_neutral_rocksdb_vocabulary,
            |s| s.fault_vocabulary.push_str("\nstruct NativeTxn;\n"),
            "kv/fault.rs: found `NativeTxn`",
        ),
        (
            check_owner_contracts_are_backend_neutral_and_use_only_selected_aliases,
            |s| s.owner_contract.push_str("\nuse rocksdb::DB;\n"),
            "owner.rs: found `rocksdb::`",
        ),
        (
            check_session_point_writes_are_blind_and_consumers_stay_neutral,
            |s| {
                s.adapter_write =
                    s.adapter_write
                        .replacen("fn blind_put(", "fn blind_put(point_get,", 1)
            },
            "session blind_put: found `point_get`",
        ),
        (
            check_snapshot_traversal_contract_names_no_engine_or_lease_type,
            |s| s.traversal_contract.push_str("\nstruct SnapshotLease;\n"),
            "traversal.rs: found `SnapshotLease`",
        ),
        (
            check_snapshot_out_raw_uses_bounded_neutral_traversal,
            |s| {
                s.library =
                    s.library
                        .replacen("fn snapshot_out_raw(", "fn snapshot_out_raw(cf_handle,", 1)
            },
            "snapshot_out_raw: found `cf_handle`",
        ),
        (
            check_focused_node_consumer_contains_no_column_family_or_slice_mechanics,
            |s| {
                s.read = s.read.replacen(
                    "pub(crate) fn read_node(",
                    "pub(crate) fn read_node(get_pinned,",
                    1,
                )
            },
            "read_node: found `get_pinned`",
        ),
        (
            check_backup_sources_name_no_engine_type_or_access,
            |s| s.backup_store.push_str("\nuse rocksdb::DB;\n"),
            "lifecycle/backup.rs: found `rocksdb::`",
        ),
        (
            check_an_ordinary_open_observes_nothing,
            |s| {
                s.database = s.database.replacen(
                    "recovery,\n            effects_sink,\n            None,",
                    "recovery,\n            effects_sink,\n            Some(&mut OpenObservation::new()),",
                    1,
                )
            },
            "db.rs: the ordinary open is given an observation",
        ),
        (
            check_an_ordinary_open_observes_nothing,
            |s| {
                s.database = s
                    .database
                    .replacen("options, observe)?;", "options, None)?;", 1)
            },
            "db.rs: the shared open drops the observation",
        ),
        (
            check_an_ordinary_open_observes_nothing,
            |s| {
                s.database = s.database.replacen(
                    "            observe,\n            governor,",
                    "            None,\n            governor,",
                    1,
                )
            },
            "db.rs: the shared open drops the observation",
        ),
        (
            check_an_ordinary_open_observes_nothing,
            |s| {
                s.close_forward = s.close_forward.replacen(
                    "observe.is_some().then(Instant::now)",
                    "Some(Instant::now())",
                    1,
                )
            },
            "owner.rs: the walk or the clock is not conditional",
        ),
        (
            check_close_sources_sync_flush_and_wait_and_nothing_else,
            |s| {
                s.close_runner
                    .push_str("\nfn f(db: &Db) { db.cancel_all_background_work(true); }\n")
            },
            "db/shutdown.rs: found `cancel_all_background_work`",
        ),
        (
            check_close_sources_sync_flush_and_wait_and_nothing_else,
            |s| {
                s.close_adapter = s
                    .close_adapter
                    .replacen("set_flush(false)", "set_flush(true)", 1)
            },
            "shutdown.rs: missing `set_flush(false)`",
        ),
        (
            check_close_sources_sync_flush_and_wait_and_nothing_else,
            |s| {
                s.close_adapter = s.close_adapter.replacen(
                    "options.set_flush(false);",
                    "options.set_flush(false);\n        options.set_flush(true);",
                    1,
                )
            },
            "shutdown.rs: the wait is not configured as pinned",
        ),
        (
            check_close_sources_sync_flush_and_wait_and_nothing_else,
            |s| {
                s.close_adapter = s.close_adapter.replacen(
                    "options.set_abort_on_pause(true);",
                    "options.set_abort_on_pause(true);\n        options = WaitForCompactOptions::default();",
                    1,
                )
            },
            "shutdown.rs: the wait is not configured as pinned",
        ),
        (
            check_close_sources_sync_flush_and_wait_and_nothing_else,
            |s| {
                s.close_runner =
                    s.close_runner
                        .replacen("wait_background(wait)", "wait_background(0)", 1)
            },
            "db/shutdown.rs: the wait is not the time derived from the deadline",
        ),
        (
            check_close_sources_sync_flush_and_wait_and_nothing_else,
            |s| {
                s.close_runner =
                    s.close_runner
                        .replacen("self.wait_for_jobs(deadline)", "Ok(())", 1)
            },
            "db/shutdown.rs: the flush request is not between two waits",
        ),
        (
            check_close_sources_sync_flush_and_wait_and_nothing_else,
            |s| {
                s.close_adapter = s
                    .close_adapter
                    .replacen("set_wait(false)", "set_wait(true)", 1)
            },
            "shutdown.rs: the flush request is not pinned",
        ),
    ];
    for (scan, mutate, expected) in cases {
        let mut sources = Sources::committed();
        mutate(&mut sources);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scan(&sources)))
            .expect_err(expected);
        let message = panic
            .downcast_ref::<String>()
            .expect("a scan panics with a formatted message");
        assert!(message.contains(expected), "{message}");
    }
}

/// The adapter's production sources, as the commit-path guard reads them.
macro_rules! sources {
    ($($file:literal),*) => { vec![$(($file, include_str!($file).to_owned())),*] };
}

fn adapter_sources() -> Vec<(&'static str, String)> {
    sources!(
        "mod.rs",
        "write.rs",
        "batch.rs",
        "checks.rs",
        "definitions.rs",
        "owner.rs",
        "lease.rs",
        "read.rs",
        "snapshot.rs",
        "traversal.rs",
        "lifecycle.rs",
        "copy_inventory.rs",
        "copy_files.rs",
        "fault.rs",
        "figures.rs",
        "health.rs",
        "signals.rs",
        "observe.rs",
        "status.rs",
        "checkpoint.rs",
        "maintenance.rs",
        "shutdown.rs",
        "rejection_fixtures.rs",
        "bulk.rs"
    )
}

/// `source` with comments, string literals and character literals replaced by spaces (newlines
/// kept), so a brace or a needle inside one never counts. An unterminated one panics.
fn blank(source: &str) -> String {
    let c: Vec<char> = source.chars().collect();
    let (mut out, mut i) = (String::new(), 0);
    while i < c.len() {
        let end = literal_end(&c, i);
        out.extend(
            c[i..end.unwrap_or(i + 1)]
                .iter()
                .map(|&ch| match (end, ch) {
                    (None, ch) | (Some(_), ch @ '\n') => ch,
                    _ => ' ',
                }),
        );
        i = end.unwrap_or(i + 1);
    }
    out
}

/// Where the comment, string or character literal starting at `c[i]` ends, if one starts there.
fn literal_end(c: &[char], i: usize) -> Option<usize> {
    let find = |from: usize, pat: &[char]| {
        (from..c.len())
            .find(|&j| c[j..].starts_with(pat))
            .map(|j| j + pat.len())
    };
    let unterminated = || -> usize { panic!("unterminated literal or comment at char {i}") };
    let after_ident = i > 0 && (c[i - 1].is_alphanumeric() || c[i - 1] == '_');
    let r_at = i + usize::from(c[i] == 'b');
    let hashes = c
        .get(r_at + 1..)
        .unwrap_or_default()
        .iter()
        .take_while(|&&h| h == '#')
        .count();
    match (c[i], c.get(i + 1)) {
        ('/', Some('/')) => Some((i..c.len()).find(|&j| c[j] == '\n').unwrap_or(c.len())),
        ('/', Some('*')) => {
            let (mut j, mut depth) = (i, 0);
            loop {
                assert!(j < c.len(), "unterminated block comment");
                let step = if c[j..].starts_with(&['/', '*']) {
                    depth += 1;
                    2
                } else if c[j..].starts_with(&['*', '/']) {
                    depth -= 1;
                    2
                } else {
                    1
                };
                j += step;
                if depth == 0 {
                    break Some(j);
                }
            }
        }
        ('"', _) => {
            let mut j = i + 1;
            while c.get(j) != Some(&'"') {
                assert!(j < c.len(), "unterminated string literal");
                j += if c[j] == '\\' { 2 } else { 1 };
            }
            Some(j + 1)
        }
        ('r' | 'b', _)
            if !after_ident
                && c.get(r_at) == Some(&'r')
                && c.get(r_at + 1 + hashes) == Some(&'"') =>
        {
            let close: Vec<char> = std::iter::once('"').chain(vec!['#'; hashes]).collect();
            Some(find(r_at + 2 + hashes, &close).unwrap_or_else(unterminated))
        }
        ('\'', Some('\\')) => Some(find(i + 3, &['\'']).unwrap_or_else(unterminated)),
        ('\'', _) if c.get(i + 2) == Some(&'\'') => Some(i + 3),
        _ => None,
    }
}

/// Words that begin an item, whose signature may hold commas (`Result<A, B>`); anything else
/// attributed is a field or variant that a comma ends.
const ITEM_WORDS: [&str; 13] = [
    "fn", "mod", "impl", "struct", "enum", "trait", "use", "const", "static", "type", "unsafe",
    "extern", "async",
];

/// `source` blanked and without every item attributed `#[cfg(test)]`: the attribute, any further
/// attributes, and the item up to its `;` at depth zero (a `use`, `mod x;`), its `,` (a field), the
/// `}` that closes a `{` it opened (a `mod`, `impl`, `fn`), or a `}` that closes the enclosing
/// block (a last field without a comma; that brace is kept). Code after the item stays: the
/// attribute is not a cut point. Text after the item's end on its last line, unbalanced angle
/// brackets in a field, or braces that do not balance afterwards panic as unsupported.
fn production(source: &str) -> String {
    let text = blank(source);
    let mut lines = text.lines();
    let mut out = String::new();
    while let Some(line) = lines.next() {
        if line.trim() != "#[cfg(test)]" {
            out.push_str(&format!("{line}\n"));
            continue;
        }
        let (mut depth, mut angle, mut previous, mut is_item) = (0_i32, 0_i32, ' ', None);
        'item: for line in lines.by_ref() {
            if depth == 0 && is_item.is_none() && line.trim_start().starts_with("#[") {
                continue;
            }
            let head = line.split(':').next().unwrap_or_default();
            let is_item =
                *is_item.get_or_insert(head.split_whitespace().any(|w| ITEM_WORDS.contains(&w)));
            for (pos, ch) in line.char_indices() {
                angle += i32::from(!is_item && ch == '<')
                    - i32::from(!is_item && ch == '>' && !"-=".contains(previous));
                depth += i32::from("([{".contains(ch)) - i32::from(")]}".contains(ch));
                previous = ch;
                if ch == '}' && depth < 0 {
                    out.push_str(&format!("{}\n", &line[pos..]));
                    break 'item;
                }
                if depth == 0 && (ch == ';' || ch == '}' || (ch == ',' && !is_item)) {
                    let rest = line[pos + 1..].trim();
                    assert!(
                        angle == 0 && rest.is_empty(),
                        "unsupported structure in a test-only item: {line}"
                    );
                    break 'item;
                }
            }
        }
    }
    let (open, close) = (out.matches('{').count(), out.matches('}').count());
    assert_eq!(
        open, close,
        "unsupported structure: braces do not balance after removing test items"
    );
    out
}

/// Spaces removed, so a wrapped call chain matches as one text.
fn compact(source: &str) -> String {
    source.split_whitespace().collect()
}

/// The text from the first `{` after `header` to its matching `}`.
fn body<'t>(text: &'t str, header: &str) -> Option<&'t str> {
    let open = text.find(header)? + text[text.find(header)?..].find('{')?;
    let mut depth = 0;
    for (at, ch) in text[open..].char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&text[open..open + at + 1]);
                }
            }
            _ => {}
        }
    }
    None
}

/// Whether `before` ends with `suffix` at a token boundary: the character ahead of the match is not
/// part of an identifier or a path, so `notself.txn.` and `other.self.txn.` do not end with
/// `self.txn.`.
fn ends_with_token(before: &str, suffix: &str) -> bool {
    before.ends_with(suffix)
        && !before[..before.len() - suffix.len()]
            .chars()
            .last()
            .is_some_and(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | ':'))
}

/// Whether the compacted function body holds exactly one `.commit()`, called on exactly `receiver`
/// (token-bounded) as a statement of the function's own block: not inside a closure, a nested block
/// or an argument list, and not after an operator. A lexical check: it does not resolve names.
fn direct_commit(body: &str, receiver: &str) -> bool {
    let mut calls = body.match_indices(".commit()");
    let (Some((at, _)), None) = (calls.next(), calls.next()) else {
        return false;
    };
    let head = &body[..at];
    let Some(start) = head.len().checked_sub(receiver.len()) else {
        return false;
    };
    let (before, tail) = head.split_at(start);
    let (mut braces, mut parens) = (0_i32, 0_i32);
    for c in before.chars() {
        match c {
            '{' => braces += 1,
            '}' => braces -= 1,
            '(' | '[' => parens += 1,
            ')' | ']' => parens -= 1,
            _ => {}
        }
    }
    tail == receiver && braces == 1 && parens == 0 && before.ends_with([';', '{', '}'])
}

/// Records a violation (formatted like `format!`) unless the condition holds. Brace-called, so the
/// layout of a long condition stays as written.
macro_rules! check {
    ($findings:ident, $holds:expr, $($message:tt)+) => {
        if !$holds {
            $findings.push(format!($($message)+));
        }
    };
}

/// Engine settings and types the commit path must not use: none appears in production code.
const FORBIDDEN: [&str; 8] = [
    "disable_wal",
    "set_manual_wal_flush(",
    "merge",
    "delete_range",
    "delete_file",
    "ingest_external",
    "_with_ts",
    "WriteBatch",
];

/// What the check for whether a write would be accepted may use of the above, and how often: its
/// empty batch, imported and built, and its one unlogged write. No other source may.
const WRITE_CHECK_ONLY: [(&str, usize); 2] = [("disable_wal", 1), ("WriteBatch", 2)];

// The read-only and secondary opens are listed so that none is ever allowed: a crash (`SIGSEGV`) is
// reported for them on a store whose logs the engine tracks, which every store here is.
/// Every writing, opening and transaction-creating entry point of the pinned binding (rocksdb 0.25.0, database and
/// transaction), named once so no spelling of a call evades it: a method, a qualified path, a
/// function path, an explicit generic call, or the bare name.
const NATIVE_CALLS: [&str; 37] = [
    "put",
    "put_cf",
    "put_opt",
    "put_cf_opt",
    "delete",
    "delete_cf",
    "delete_opt",
    "delete_cf_opt",
    "merge",
    "merge_cf",
    "merge_opt",
    "merge_cf_opt",
    "write",
    "write_opt",
    "write_without_wal",
    "single_delete",
    "open",
    "open_default",
    "open_as_secondary",
    "open_cf",
    "open_cf_as_secondary",
    "open_cf_descriptors",
    "open_cf_descriptors_as_secondary",
    "open_cf_descriptors_read_only",
    "open_cf_descriptors_with_ttl",
    "open_cf_for_read_only",
    "open_cf_with_opts",
    "open_cf_with_opts_for_read_only",
    "open_cf_with_ttl",
    "open_for_read_only",
    "open_with_ttl",
    "put_cf_with_ts",
    "delete_cf_with_ts",
    "ingest_external_file",
    "transaction",
    "transaction_opt",
    "commit",
];

/// Each use of a native call name in `text` as `(name, the whitespace-free text before it)`: a
/// call, an explicit generic call, or a path (preceded by `.` or `::`), never a declaration. The
/// generic name `open` counts only on a database type path.
fn native_calls(text: &str) -> Vec<(&'static str, String)> {
    let ident = |c: Option<char>| c.is_some_and(|c| c.is_alphanumeric() || c == '_');
    let uses = NATIVE_CALLS.iter().flat_map(|&name| {
        text.match_indices(name).filter_map(move |(at, _)| {
            let (head, tail) = (&text[..at], text[at + name.len()..].trim_start());
            let before: String = head.split_whitespace().collect();
            let used =
                tail.starts_with('(') || tail.starts_with("::<") || before.ends_with(['.', ':']);
            let native =
                name != "open" || ["Db::", "DB::", ">::"].iter().any(|p| before.ends_with(p));
            let bounded =
                !ident(head.chars().last()) && !ident(text[at + name.len()..].chars().next());
            (used && native && bounded && !before.ends_with("fn")).then_some((name, before))
        })
    });
    uses.collect()
}

/// The body of `table_profile`, whitespace removed, one entry for each set of families.
const TABLE_PROFILES: [&str; 5] = [
    "{matchfamily{Some(CfId::Nodes|CfId::Edges)=>TableProfile{bottommost:DBCompressionType::Zstd,block_size:POINT_BLOCK_BYTES,bloom_filter:true,skip_bottom_filters:true,},",
    "Some(CfId::OutAdj|CfId::InAdj|CfId::OutPair|CfId::LabelIndex)=>TableProfile{bottommost:DBCompressionType::Zstd,block_size:SCAN_BLOCK_BYTES,bloom_filter:false,skip_bottom_filters:false,},",
    "Some(CfId::PropIndex|CfId::StatIndexValueCount)=>TableProfile{bottommost:DBCompressionType::Zstd,block_size:SCAN_BLOCK_BYTES,bloom_filter:true,skip_bottom_filters:false,},",
    "Some(CfId::Meta|CfId::LabelFwd|CfId::LabelRev|CfId::ReltypeFwd|CfId::ReltypeRev|CfId::PropkeyFwd|CfId::PropkeyRev|CfId::Degree|CfId::StatLabelCount|CfId::StatReltypeCount|CfId::SelfLoopDegree|CfId::IndexByDefinition|CfId::IndexCatalog|CfId::IndexNextGeneration|CfId::StatIndexEntryCount|CfId::StatIndexDistinctCount|CfId::IndexJobs,)=>TableProfile{bottommost:DBCompressionType::Lz4,block_size:SCAN_BLOCK_BYTES,bloom_filter:true,skip_bottom_filters:false,},",
    "None=>TableProfile{bottommost:DBCompressionType::Lz4,block_size:SCAN_BLOCK_BYTES,bloom_filter:false,skip_bottom_filters:false,},}}",
];

/// The functions a test build replaces, each with the whole body a product build compiles.
const SWITCHES: [(&str, &str); 3] = [
    ("fn limit_compaction(", "{}"),
    ("fn table_profile_for(", "{table_profile(family)}"),
    (
        "fn set_codecs(",
        "{set_designed_codecs(options,bottommost);}",
    ),
];

/// Whether `header` is defined exactly twice, first for a product build and then for a test build,
/// each directly under its whole `cfg` attribute. `body` reads the first definition only, so the
/// second and any further one are counted here. `raw` keeps the attributes' string literals.
fn cfg_pair(raw: &str, production: &str, header: &str) -> bool {
    let at = |condition: &str| {
        let definition = format!("\n#[cfg({condition})]\n{header}");
        let mut found = raw.match_indices(&definition).map(|(at, _)| at);
        found.next().filter(|_| found.next().is_none())
    };
    let product = at("not(any(test, feature = \"fault-injection\"))");
    let test = at("any(test, feature = \"fault-injection\")");
    production.matches(header).count() == 2
        && matches!((product, test), (Some(product), Some(test)) if product < test)
}

/// What the commit path must keep, as violations: one synced optimistic-transaction constructor
/// whose options reach the engine, the write-ahead log enabled, point deletes, writes only through
/// a transaction (the batch wrappers excepted), the strict recovery mode reaching both recovering
/// opens, and the tracked exclusive `commit_seq` read followed by the increment, the put, the fault
/// decorator and the commit, in the session's `commit`.
///
/// The scan is lexical. A commit is permitted only on a token-bounded receiver (`self.txn` in the two
/// boundaries, `txn` in the planting helper) as a direct statement of that function's own body; it
/// does not resolve names, so an alias bound to a differently spelled receiver is caught by the total
/// count of native commits, not by type.
fn commit_path_findings(files: &[(&str, String)]) -> Vec<String> {
    let mut findings = Vec::new();
    let prod: Vec<(&str, String)> = files.iter().map(|(n, s)| (*n, production(s))).collect();
    let packed: Vec<String> = prod.iter().map(|(_, s)| compact(s)).collect();
    let count = |needle: &str| -> usize { packed.iter().map(|s| s.matches(needle).count()).sum() };
    let text = |file: &str| -> &str { &prod.iter().find(|(n, _)| *n == file).expect("a source").1 };
    let packed_body =
        |file: &str, header: &str| body(text(file), header).map(compact).unwrap_or_default();
    for needle in FORBIDDEN {
        let allowed = WRITE_CHECK_ONLY
            .iter()
            .find(|a| a.0 == needle)
            .map_or(0, |a| a.1);
        let in_check = files
            .iter()
            .position(|(n, _)| *n == "checks.rs")
            .map_or(0, |at| packed[at].matches(needle).count());
        // A bulk load brings its table files in by one ingest.
        let ingests = usize::from(needle == "ingest_external");
        let in_bulk = files
            .iter()
            .position(|(n, _)| *n == "bulk.rs")
            .map_or(0, |at| packed[at].matches(needle).count());
        check! { findings, in_check == allowed && count(needle) == allowed + ingests
            && (ingests == 0 || in_bulk == ingests),
        "production code contains `{needle}`" }
    }
    let mut check_writes = 0;
    let (mut wrappers, mut opens, mut commits) = (0, 0, 0);
    // The one place a bare local transaction is committed: a feature-gated helper that plants a row
    // for tests, outside every commit boundary. Its body stays fully scanned; only its single
    // `txn.commit()` is permitted, and the helper must hold exactly that one, so every other commit
    // on any receiver, path, closure or alias is a finding.
    let planting_helper = body(text("mod.rs"), "fn plant_row_for_test(")
        .map(compact)
        .unwrap_or_default();
    check! { findings, direct_commit(&planting_helper, "txn"),
    "the planting helper does not hold exactly one commit" }
    // The record an open writes is the other commit on a local transaction: the schema row put back
    // as read, synced by `native_txn`, then its family flushed.
    let open_record = packed_body("mod.rs", "fn write_open_record(");
    check! { findings, direct_commit(&open_record, "txn"),
    "the open record does not hold exactly one commit" }
    let mut from = 0;
    for step in [
        "letkey=crate::tables::M_SCHEMA_VERSION.as_bytes();",
        "lettxn=self.native_txn();",
        "txn.get_cf(&meta,key)",
        "txn.put_cf(&meta,key,value)",
        "txn.commit()",
        "self.inner.flush_cf(&meta)",
    ] {
        let at = open_record[from..].find(step);
        from += at.map_or(0, |at| at + step.len());
        check! { findings, at.is_some(), "the open record does not follow its order at `{step}`" }
    }
    // The refused-store fixtures write to a closed fixture and create one, in a module compiled only
    // for tests. The writes stay inside one function and the create is one open.
    check! { findings,
    files.iter().any(|(n, s)| *n == "mod.rs" && compact(s).contains("#[cfg(any(test,feature=\"fault-injection\"))]modrejection_fixtures;")),
    "the refused-store fixtures are not gated" }
    let edits = packed_body("rejection_fixtures.rs", "fn apply_edit(");
    check! { findings,
    edits.matches("db.put_cf(").count() == 1 && edits.matches("db.delete_cf(").count() == 2 && edits.matches("db.put(").count() == 1,
    "the fixture edit does not hold exactly its writes" }
    let (mut fixture_writes, mut fixture_opens) = (0, 0);
    let mut table_writes = 0;
    let mut helper_commits = 0;
    for (file, source) in &prod {
        for (name, before) in native_calls(source) {
            if name == "commit" {
                let boundary =
                    matches!(*file, "write.rs" | "mod.rs") && ends_with_token(&before, "self.txn.");
                let helper = !boundary && *file == "mod.rs" && ends_with_token(&before, "txn.");
                commits += usize::from(boundary);
                helper_commits += usize::from(helper);
                check! { findings, boundary || helper, "{file}: native `commit` outside the two commit boundaries" }
                continue;
            }
            let txn = matches!(name, "put_cf" | "delete_cf") && before.ends_with("txn.");
            let wrapper = *file == "batch.rs"
                && matches!(name, "put" | "delete")
                && before.ends_with("self.");
            let ctor =
                *file == "mod.rs" && name == "transaction_opt" && before.ends_with("self.inner.");
            let open = *file == "definitions.rs"
                && name == "open_cf_descriptors"
                && before.ends_with("NativeDb::");
            (wrappers, opens) = (wrappers + usize::from(wrapper), opens + usize::from(open));
            let checked =
                *file == "checks.rs" && name == "write_opt" && before.ends_with("self.inner.");
            check_writes += usize::from(checked);
            // A row put into a table file, which only an ingest brings into a store.
            let table_write =
                *file == "bulk.rs" && name == "put" && ends_with_token(&before, "writer.");
            table_writes += usize::from(table_write);
            let fixture = *file == "rejection_fixtures.rs";
            let fixture_write = fixture
                && matches!(name, "put" | "put_cf" | "delete_cf")
                && ends_with_token(&before, "db.");
            let fixture_open =
                fixture && name == "open_cf_descriptors" && before.ends_with("NativeDb::");
            fixture_writes += usize::from(fixture_write);
            fixture_opens += usize::from(fixture_open);
            check! { findings, txn || wrapper || open || ctor || checked || fixture_write || fixture_open || table_write, "{file}: native `{name}` outside the allowed forms" }
        }
    }
    check! { findings, check_writes == 1, "the write check is not one write" }
    check! { findings, wrappers == 4 && opens == 3, "the batch wrappers or the three openers changed" }
    check! { findings, table_writes == 1, "a table file is written in more than one place" }
    check! { findings, fixture_writes == 4 && fixture_opens == 1, "the fixtures write or open beyond their forms" }
    check! { findings,
    count("transaction_opt(") == 1
        && packed_body("mod.rs", "fn native_txn(") == "{letmutwrite_options=WriteOptions::default();write_options.set_sync(true);self.inner.transaction_opt(&write_options,&OptimisticTransactionOptions::default())}",
    "native_txn is not the one constructor, synced, passing its write options to the engine" }
    check! { findings,
    count("set_wal_recovery_mode(") == 1 && count("set_atomic_flush(") == 1 && count("set_max_total_wal_size(") == 1
        && count("get_options_from_string(") == 1 && count("set_track_and_verify_wals_in_manifest(") == 1
        // `production` blanks string literals, so the option string is matched in the source itself.
        && files.iter().any(|(n, s)| *n == "definitions.rs" && s.contains("\"track_and_verify_wals={track};avoid_flush_during_shutdown=true\""))
        && packed_body("definitions.rs", "fn recovery_options(") == "{lettrack=tracks_logs(resources);letmutoptions=Options::default().get_options_from_string(format!())?;options.set_track_and_verify_wals_in_manifest(track);options.set_write_buffer_manager(&resources.write_buffers);record_statistics(&mutoptions,resources);options.set_wal_recovery_mode(DBRecoveryMode::AbsoluteConsistency);options.set_atomic_flush(true);options.set_max_total_wal_size(wal_flush_trigger_bytes);options.set_max_log_file_size(ENGINE_LOG_MAX_BYTES);options.set_keep_log_file_num(ENGINE_LOGS_KEPT);Ok(options)}"
        // The first definition is the one a build without the test feature compiles.
        && packed_body("definitions.rs", "fn tracks_logs(") == "{true}",
    "recovery_options is not exactly log tracking, the strict recovery mode, atomic flush, the given log trigger and the engine log limits returned" }
    // Each opener's whole fallible assignment, so nothing can stand between the options and the open.
    for (opener, assignment) in [
        ("fn create_native(", "letmutoptions=recovery_options(wal_flush_trigger_bytes,resources)?;"),
        ("fn open_native(", "letmutoptions=recovery_options(wal_flush_trigger_bytes,resources).map_err(|error|engine_status(&error,Site::OpenReplay(path)))?;"),
    ] {
        let opened = packed_body("definitions.rs", opener);
        check! { findings,
        opened.contains(assignment) && opened.matches("options=").count() == 1
            && opened.contains("open_cf_descriptors(&options,") && !opened.contains("Options::default"),
        "`{opener}` does not open with recovery_options unchanged" }
    }
    // The store being loaded: the same options and families, the unfinished family added.
    let unfinished = packed_body("definitions.rs", "fn open_unfinished(");
    check! { findings,
    unfinished.contains("letmutoptions=recovery_options(wal_flush_trigger_bytes,resources)?;")
        && unfinished.matches("options=").count() == 1 && !unfinished.contains("Options::default")
        && unfinished.contains("letmutdescriptors=column_family_descriptors(resources);")
        && unfinished.contains("open_cf_descriptors(&options,path,descriptors)"),
    "`fn open_unfinished(` does not open with recovery_options and the normal families" }
    // The one table write and the one ingest, each where it belongs.
    check! { findings, packed_body("bulk.rs", "fn put(").matches("writer.put(key,value)").count() == 1
        && packed_body("bulk.rs", "fn ingest(").matches(".ingest_external_file_cf_opts(").count() == 1,
    "the table write or the ingest has moved" }
    // Only a test build may change the options of the store being loaded.
    let bulk = files
        .iter()
        .find(|(n, _)| *n == "bulk.rs")
        .map(|(_, s)| compact(s));
    let bulk = bulk.unwrap_or_default();
    check! { findings,
    bulk.contains("#[cfg(not(any(test,feature=\"fault-injection\")))]fnadjust(&self,_options:&mutOptions){}")
        && bulk.contains("#[cfg(any(test,feature=\"fault-injection\"))]fnadjust(&self,options:&mutOptions){"),
    "a product build changes the options of the store being loaded" }
    check! { findings,
    count("Cache::new_lru_cache(") == 1 && count("new_write_buffer_manager_with_cache(") == 1
        && count("new_write_buffer_manager(") == 0 && count("set_write_buffer_manager(") == 1 && count("set_block_cache(") == 1,
    "the store's cache and write-buffer manager are not built once and shared" }
    check! { findings,
    packed_body("definitions.rs", "fn new(").contains("letcache=Cache::new_lru_cache(options.cache_size);")
        && packed_body("definitions.rs", "fn new(").contains("options.write_buffer_limit,")
        && packed_body("definitions.rs", "fn new(").contains("family_buffer:options.family_buffer,store_budget:options.cache_size,"),
    "the cache and manager are not sized from the options the owner was given" }
    for (file, header, needle) in [
        (
            "figures.rs",
            "fn engine_memory_from(",
            "memtable_active:sum_figure(source,CUR_SIZE_ACTIVE_MEM_TABLE)",
        ),
        (
            "figures.rs",
            "fn engine_memory_from(",
            "memtable_unflushed:sum_figure(source,CUR_SIZE_ALL_MEM_TABLES)",
        ),
        (
            "figures.rs",
            "fn engine_memory_from(",
            "memtable_retained:sum_figure(source,SIZE_ALL_MEM_TABLES)",
        ),
        (
            "figures.rs",
            "fn engine_memory_from(",
            "table_readers:sum_figure(source,ESTIMATE_TABLE_READERS_MEM)",
        ),
        (
            "figures.rs",
            "fn cache_capacity(",
            "capacity_figure(source,self.resources.store_budget)",
        ),
        (
            "figures.rs",
            "fn capacity_figure(",
            "forfamilyinfamily_names(){",
        ),
        (
            "figures.rs",
            "fn capacity_figure(",
            "source(family,BLOCK_CACHE_CAPACITY)",
        ),
        ("figures.rs", "fn capacity_figure(", "!=Some(configured)"),
        (
            "figures.rs",
            "fn sum_figure(",
            "family_names().try_fold(0u64,",
        ),
        ("figures.rs", "fn sum_figure(", "total.checked_add(value)"),
        (
            "figures.rs",
            "fn engine_property(",
            "self.inner.cf_handle(family)",
        ),
        (
            "figures.rs",
            "fn engine_property(",
            "property_int_value_cf(&handle,property.as_c_str())",
        ),
        (
            "owner.rs",
            "fn engine_memory(",
            "self.engine_memory_from(&|family,property|self.engine_property(family,property))",
        ),
        (
            "signals.rs",
            "fn store_signals_from(",
            "source(DEFAULT_COLUMN_FAMILY_NAME,property)?",
        ),
        (
            "signals.rs",
            "fn store_signals_from(",
            "pending_compaction_bytes:required(self.sum_over_families(Summed::PendingCompaction),",
        ),
        (
            "signals.rs",
            "fn store_signals_from(",
            "running_compactions:one(NUM_RUNNING_COMPACTIONS)",
        ),
        (
            "signals.rs",
            "fn store_signals_from(",
            "running_flushes:one(NUM_RUNNING_FLUSHES)",
        ),
        (
            "signals.rs",
            "fn store_signals_from(",
            "letdelayed=one(ACTUAL_DELAYED_WRITE_RATE);letstopped=one(IS_WRITE_STOPPED);",
        ),
        (
            "signals.rs",
            "fn store_signals_from(",
            "snapshot_count:one(NUM_SNAPSHOTS)",
        ),
        (
            "signals.rs",
            "fn store_signals_from(",
            "oldest_snapshot_unix_seconds:one(OLDEST_SNAPSHOT_TIME)",
        ),
        (
            "signals.rs",
            "fn files_at_level(",
            "num_files_at_level(level)",
        ),
        ("signals.rs", "fn files_at_level(", "CfId::ALL.into_iter()"),
        (
            "signals.rs",
            "fn files_at_level(",
            "self.family_text(family,property.as_c_str())",
        ),
        ("signals.rs", "fn store_signals_from(", "estimated_entries:required(self.sum_over_families(Summed::Entries),"),
        ("signals.rs", "fn store_signals_from(", "estimated_live_bytes:required(self.sum_over_families(Summed::LiveData),"),
        ("signals.rs", "fn store_signals_from(", "live_table_bytes:required(self.sum_over_families(Summed::LiveTableFiles),"),
        ("signals.rs", "fn store_signals_from(", "letmuttable_files=self.family_readings(Summed::TableFiles);letevery_table_file=table_files.sum(&CfId::ALL);letstored_table_files=table_files.sum(&STORED_BYTES_FAMILIES);"),
        ("signals.rs", "fn store_signals_from(", "total_table_bytes:required(every_table_file,"),
        ("signals.rs", "fn store_signals_from(", "letstored_bytes=self.stored_bytes_signal(stored_table_files);letreclaimable_estimate_bytes=required("),
        ("signals.rs", "fn store_signals_from(", "self.reclaimable_figure(every_table_file.clone()),"),
        ("signals.rs", "fn stored_bytes_signal(", "self.sum_over(Summed::Memtables,&STORED_BYTES_FAMILIES)"),
        ("maintenance.rs", "fn reclaimable_figure(", "files.saturating_sub(live)"),
        ("maintenance.rs", "fn collect_maintenance_figures(", "reclaimable_estimate:self.reclaimable_figure(self.sum_over_families(Summed::TableFiles))"),
        ("signals.rs", "fn collect_file_signals(", "measure_target_wal_bytes(&resolve_portable_target(store)?)"),
        ("signals.rs", "fn collect_file_signals(", "database_physical_bytes(store)"),
        ("signals.rs", "fn collect_file_signals(", "letfiles=self.inner.live_files()"),
        ("signals.rs", "fn collect_file_signals(", "disk_free_bytes:free_space(self.disk_headroom_figure(store))"),
        ("owner.rs", "fn store_file_signals(", "self.collect_file_signals(store)"),
        ("signals.rs", "fn files_at_level(", "level_count(property.as_str(),&text)"),
        (
            "signals.rs",
            "fn family_text(",
            "property_value_cf(&handle,name)",
        ),
        ("signals.rs", "fn store_signals_from(", "let[keyspace_flushes]=self.report_totals([Counted::Flushes]);"),
        ("signals.rs", "fn store_signals_from(", "let[stall_delays,stall_stops]=self.report_totals([Counted::StallDelays,Counted::StallStops]);"),
        ("signals.rs", "fn report_totals<", "lettext=self.family_text(family,counted[0].report());"),
        ("signals.rs", "fn report_totals<", "counted.read(text.as_ref().map_err(Clone::clone)?)?"),
        ("signals.rs", "fn report_totals<", "forfamilyinCfId::ALL{"),
        (
            "signals.rs",
            "fn report(",
            "Self::Flushes=>CFSTATS_NO_FILE_HISTOGRAM.as_c_str()",
        ),
        (
            "signals.rs",
            "fn report(",
            "Self::StallDelays|Self::StallStops=>WRITE_STALL_STATS",
        ),
        (
            "signals.rs",
            "fn signal_property(",
            "self.engine_property(family,property)",
        ),
        (
            "owner.rs",
            "fn store_signals(",
            "self.store_signals_from(&|family,property|self.signal_property(family,property))",
        ),
    ] {
        check! { findings,
        packed_body(file, header).contains(needle),
        "an engine figure is not read from its named property through the engine, or the capacity is not compared with the configured budget: `{header}` lacks `{needle}`" }
    }
    check! { findings,
    packed_body("fault.rs", "fn create_with_fault_plan_for_test(").contains("StoreResources::new(&options)")
        && packed_body("fault.rs", "fn create_with_fault_plan_for_test(").contains("create_native(path,wal_flush_trigger_bytes,&resources)")
        && packed_body("fault.rs", "fn create_with_fault_plan_for_test(").contains("Self::from_native(native,resources)"),
    "the fault-injected create does not build the resources once, create with them and keep them" }
    for opener in ["fn create_native(", "fn open_native("] {
        check! { findings,
        packed_body("definitions.rs", opener).contains("open_cf_descriptors(&options,path,column_family_descriptors(resources))"),
        "`{opener}` builds its families from other resources than the ones it was given" }
    }
    check! { findings,
    packed_body("definitions.rs", "fn create_reserved(").contains("create_native(path,wal_flush_trigger_bytes,resources)"),
    "`fn create_reserved(` does not hand its resources to the native create" }
    check! { findings,
    packed_body("definitions.rs", "fn column_family_descriptors(") == "{families().map(|family|{ColumnFamilyDescriptor::new(family_name(family),resources.family_options(family))}).collect()}"
        && packed_body("definitions.rs", "fn families(") == "{std::iter::once(None).chain(CfId::ALL.map(Some))}"
        && packed_body("owner.rs", "fn create(").contains("StoreResources::new(&options)")
        && packed_body("owner.rs", "fn create(").contains("create_reserved(path,options.wal_flush_trigger_bytes,&resources)")
        && packed_body("owner.rs", "fn create(").contains("Self::from_native(inner,resources)")
        && packed_body("owner.rs", "fn open_with_walk(").contains("StoreResources::new(&options)")
        && packed_body("owner.rs", "fn open_with_walk(").contains("open_native(path,options.wal_flush_trigger_bytes,&resources)")
        && packed_body("owner.rs", "fn open_with_walk(").contains("Self::from_native(inner,resources)"),
    "an opener does not build the resources once, open with them and keep them" }
    check! { findings,
    packed_body("definitions.rs", "fn new(").contains("new_write_buffer_manager_with_cache(options.write_buffer_limit,false,cache.clone(),)"),
    "the write-buffer manager is not built without stalling, charged to the shared cache" }
    check! { findings,
    packed_body("definitions.rs", "fn family_options(") == "{letprofile=table_profile_for(family,self);letmuttable=BlockBasedOptions::default();table.set_block_cache(&self.cache);table.set_cache_index_and_filter_blocks(true);table.set_cache_index_and_filter_blocks_with_high_priority(true);table.set_pin_l0_filter_and_index_blocks_in_cache(true);table.set_block_size(profile.block_size);ifprofile.bloom_filter{table.set_bloom_filter(10.0,false);}letmutoptions=Options::default();options.set_block_based_table_factory(&table);set_codecs(&mutoptions,profile.bottommost,self);options.set_optimize_filters_for_hits(profile.skip_bottom_filters);options.set_level_compaction_dynamic_level_bytes(true);options.set_write_buffer_size(self.family_buffer);options.set_max_write_buffer_number(2);options.set_max_write_buffer_size_to_maintain(i64::try_from(self.family_buffer).unwrap_or(i64::MAX),);limit_compaction(&mutoptions,self);options}"
        // The first definition is the one a build without the test feature compiles.
        && packed_body("definitions.rs", "fn limit_compaction(") == "{}",
    "a family's options are not the shared cache, pinned level-0 blocks, the codecs, block size and filter of its profile and the sized, explicitly retained write buffers" }
    check! { findings,
    packed_body("definitions.rs", "fn table_profile(") == TABLE_PROFILES.concat()
        && compact(text("definitions.rs")).contains("constPOINT_BLOCK_BYTES:usize=16*1024;")
        && compact(text("definitions.rs")).contains("constSCAN_BLOCK_BYTES:usize=4*1024;"),
    "the families do not take the designed table profiles" }
    check! { findings,
    packed_body("definitions.rs", "fn set_designed_codecs(") == "{options.set_compression_type(DBCompressionType::Lz4);options.set_bottommost_compression_type(bottommost);}",
    "the designed codecs are not set" }
    let raw = &files
        .iter()
        .find(|(n, _)| *n == "definitions.rs")
        .expect("a source")
        .1;
    for (header, product) in SWITCHES {
        check! { findings,
        cfg_pair(raw, text("definitions.rs"), header) && packed_body("definitions.rs", header) == product,
        "`{header}` is not one product definition that changes nothing followed by one test definition" }
    }
    let write = text("write.rs");
    let session = write
        .find("impl WriteSession for RocksWriteSession")
        .map_or("", |at| &write[at..]);
    let commit = body(session, "fn commit(self)")
        .map(compact)
        .unwrap_or_default();
    let mut from = 0;
    for step in [
        "self.txn.get_for_update_cf(&meta,tables::M_COMMIT_SEQ,true)",
        "checked_add(1)",
        "self.txn.put_cf(&meta,tables::M_COMMIT_SEQ",
        "self.owner.before_commit(&self.txn)",
        "crate::commit_mark::raise()",
        "self.txn.commit()",
    ] {
        let in_order = commit[from..]
            .find(step)
            .inspect(|at| from += at + step.len())
            .is_some();
        check! { findings, in_order && commit.matches(step).count() == 1, "commit does not follow the tracked read order at `{step}`" }
    }
    // A failed commit is reported once and never retried: each commit boundary holds exactly one
    // native commit and no looping construct, and no other commit exists.
    let initialization = text("mod.rs")
        .find("impl InitializationSession for RocksInitializationSession")
        .map_or("", |at| &text("mod.rs")[at..]);
    for (name, source) in [
        ("write session commit", body(session, "fn commit(self)")),
        (
            "initialization commit",
            body(initialization, "fn commit(self)"),
        ),
    ] {
        let source = source.unwrap_or_default();
        check! { findings, compact(source).matches(".commit()").count() == 1,
        "{name} does not hold exactly one native commit" }
        check! { findings, direct_commit(&compact(source), "self.txn"),
        "{name} does not commit `self.txn` as a direct statement of its own body" }
        check! { findings, !source
            .split(|c: char| !(c.is_alphanumeric() || c == '_'))
            .any(|word| matches!(word, "loop" | "while" | "for")),
        "{name} contains a looping construct" }
    }
    check! { findings, commits == 2 && helper_commits == 2, "the adapter holds a native commit beyond the two boundaries, the planting helper and the open record" }
    findings
}

#[test]
fn commit_path_is_one_synced_transaction_with_a_tracked_sequence_read() {
    let findings = commit_path_findings(&adapter_sources());
    assert!(findings.is_empty(), "{findings:#?}");
}

#[test]
fn commit_path_guard_rejects_each_mutation() {
    // (file, text to replace, replacement, text the finding must contain)
    let mutations = [
        ("mod.rs", "set_sync(true)", "set_sync(false)", "synced"),
        ("mod.rs", "#[cfg(any(test, feature = \"fault-injection\"))]\nmod rejection_fixtures;", "mod rejection_fixtures;", "fixtures are not gated"),
        ("rejection_fixtures.rs", "fn read_fingerprint(path: &Path)", "fn stray(db: &NativeDb) {\n    db.put(b\"k\", b\"v\").unwrap();\n}\n\nfn read_fingerprint(path: &Path)", "beyond their forms"),
        ("rejection_fixtures.rs", "db.put(key, value)", "db.merge(key, value)", "merge"),
        ("rejection_fixtures.rs", "db.delete_cf(&meta, engine)", "db.delete_cf_opt(&meta, engine)", "delete_cf_opt"),
        ("mod.rs", "set_sync(true);", "set_sync(true);\n        write_options.set_sync(false);", "synced"),
        ("mod.rs", "transaction_opt(&write_options,", "transaction_opt(&WriteOptions::default(),", "synced"),
        ("mod.rs", "fn native_txn(&self)", "fn other(&self) -> NativeTxn<'_> {\n        self.inner.transaction()\n    }\n    fn native_txn(&self)", "native `transaction`"),
        ("mod.rs", "set_sync(true);", "set_sync(true);\n        write_options.disable_wal(true);", "disable_wal"),
        ("mod.rs", "self.inner\n            .transaction_opt(&write_options,", "NativeDb::transaction_opt(&self.inner, &write_options,", "native `transaction_opt`"),
        ("definitions.rs", "DBRecoveryMode::AbsoluteConsistency", "DBRecoveryMode::PointInTime", "strict recovery mode"),
        ("definitions.rs", "    Ok(options)\n}", "    options.set_manual_wal_flush(true);\n    Ok(options)\n}", "set_manual_wal_flush"),
        ("definitions.rs", "let mut options = recovery_options(wal_flush_trigger_bytes, resources)\n        .map_err(|error| engine_status(&error, Site::OpenReplay(path)))?;", "let mut options = Options::default();", "fn open_native("),
        ("definitions.rs", "open_cf_descriptors(&options, path, column_family_descriptors(resources))\n        .map_err", "open_cf_descriptors(&Options::default(), path, column_family_descriptors(resources))\n        .map_err", "fn open_native("),
        ("bulk.rs", "writer\n            .put(key, value)", "db_writer\n            .put(key, value)", "table file"),
        ("bulk.rs", "#[cfg(not(any(test, feature = \"fault-injection\")))]\n    fn adjust", "#[cfg(any(test, feature = \"fault-injection\"))]\n    fn adjust", "a product build changes"),
        ("definitions.rs", "open_cf_descriptors(&options, path, descriptors)", "open_cf_descriptors(&Options::default(), path, descriptors)", "fn open_unfinished("),
        ("write.rs", ".delete_cf(&handle", ".delete_range_cf(&handle", "delete_range"),
        ("maintenance.rs", "self.inner\n            .property_int_value_cf(&handle, engine.as_c_str())", "self.inner\n            .delete_cf(&handle, engine.as_c_str())", "maintenance.rs: native `delete_cf`"),
        ("write.rs", ".delete_cf(&handle", ".merge_cf(&handle", "merge"),
        ("write.rs", "self.txn\n            .put_cf(&handle, key.as_bytes()", "self.owner.put_cf(&handle, key.as_bytes()", "native `put_cf`"),
        ("write.rs", "self.txn\n            .put_cf(&handle, key.as_bytes()", "self.owner.inner.put_cf_opt(&handle, key.as_bytes()", "put_cf_opt"),
        ("write.rs", "self.txn\n            .delete_cf(&handle, key.as_bytes())", "self.owner.inner.write_opt(batch)", "write_opt"),
        ("checks.rs", "options.disable_wal(true);", "options.disable_wal(true);\n        options.disable_wal(true);", "disable_wal"),
        ("checks.rs", "let mut options = WriteOptions::default();", "let spare = WriteBatch::default();\n        let mut options = WriteOptions::default();", "WriteBatch"),
        ("checks.rs", "Ok(()) => StoreWriteCheck::Passed,", "Ok(()) => self.inner.write_opt(spare, &options),", "the write check is not one write"),
        ("write.rs", "self.txn\n            .delete_cf(&handle, key.as_bytes())", "self.owner.inner.write_without_wal(batch)", "write_without_wal"),
        ("write.rs", "self.txn\n            .delete_cf(&handle, key.as_bytes())", "self.put(&handle)", "write.rs: native `put`"),
        ("write.rs", "self.txn\n            .delete_cf(&handle, key.as_bytes())", "NativeDb::put(&self.owner.inner, key)", "native `put`"),
        ("write.rs", "self.txn\n            .delete_cf(&handle, key.as_bytes())", "self.owner.inner.put_cf::<_, _>(&handle, key)", "native `put_cf`"),
        ("write.rs", "self.txn\n            .delete_cf(&handle, key.as_bytes())", "Transaction::put_cf(&self.txn, &handle, key)", "native `put_cf`"),
        ("definitions.rs", "set_error_if_exists(true);\n    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors(resources))", "set_error_if_exists(true);\n    NativeDb::open(&options, path)", "native `open`"),
        ("definitions.rs", "open_cf_descriptors(&options, path, column_family_descriptors(resources))\n        .map_err", "open_default(path)\n        .map_err", "native `open_default`"),
        ("definitions.rs", "    Ok(options)\n}", "    Ok(Options::default())\n}", "recovery_options is not exactly"),
        ("definitions.rs", "resources)?;\n    options.create_if_missing(true);\n    options.create_missing_column_families(true);\n    options.set_error_if_exists(true);", "resources).map(|_| other)?;\n    options.create_if_missing(true);\n    options.create_missing_column_families(true);\n    options.set_error_if_exists(true);", "fn create_native("),
        ("definitions.rs", "resources)\n        .map_err(|error| engine_status(&error, Site::OpenReplay(path)))?;", "resources)\n        .map(|_| other)\n        .map_err(|error| engine_status(&error, Site::OpenReplay(path)))?;", "fn open_native("),
        ("definitions.rs", "fn limit_compaction(_options: &mut Options, _resources: &StoreResources) {}", "fn limit_compaction(options: &mut Options, _resources: &StoreResources) {\n    options.set_disable_auto_compactions(true);\n}", "a family's options are not"),
        ("definitions.rs", "options.set_track_and_verify_wals_in_manifest(track);", "", "recovery_options is not exactly"),
        ("definitions.rs", "avoid_flush_during_shutdown=true", "avoid_flush_during_shutdown=false", "recovery_options is not exactly"),
        ("definitions.rs", "fn tracks_logs(_resources: &StoreResources) -> bool {\n    true", "fn tracks_logs(_resources: &StoreResources) -> bool {\n    false", "recovery_options is not exactly"),
        ("mod.rs", "txn.put_cf(&meta, key, value)", "txn.put_cf(&meta, tables::M_COMMIT_SEQ, value)", "the open record does not follow its order"),
        ("mod.rs", ".flush_cf(&meta)", ".cf_handle(\"meta\")", "the open record does not follow its order"),
        ("mod.rs", "txn.commit()\n            .map_err(|error| self.latch.engine_status(&error, Site::Commit))?;", "let _ = txn.rollback();", "the open record does not hold exactly one commit"),
        ("definitions.rs", "options.set_atomic_flush(true);", "", "recovery_options is not exactly"),
        ("definitions.rs", "options.set_max_log_file_size(ENGINE_LOG_MAX_BYTES);", "", "recovery_options is not exactly"),
        ("definitions.rs", "options.set_keep_log_file_num(ENGINE_LOGS_KEPT);", "", "recovery_options is not exactly"),
        ("definitions.rs", "table.set_pin_l0_filter_and_index_blocks_in_cache(true);", "", "a family's options are not"),
        ("definitions.rs", "options.set_max_write_buffer_number(2);", "options.set_max_write_buffer_number(8);", "a family's options are not"),
        ("definitions.rs", "table.set_block_cache(&self.cache);", "", "not built once and shared"),
        ("definitions.rs", "options.set_write_buffer_manager(&resources.write_buffers);", "", "recovery_options is not exactly"),
        ("definitions.rs", "options.write_buffer_limit,\n            false,", "options.write_buffer_limit,\n            true,", "without stalling"),
        ("definitions.rs", "set_error_if_exists(true);\n    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors(resources))", "set_error_if_exists(true);\n    NativeDb::open_cf_descriptors(&options, path, column_family_descriptors(&default_resources()))", "other resources than the ones it was given"),
        ("definitions.rs", "create_native(path, wal_flush_trigger_bytes, resources)\n    })", "create_native(path, wal_flush_trigger_bytes, &default_resources())\n    })", "does not hand its resources"),
        ("fault.rs", "create_native(path, wal_flush_trigger_bytes, &resources)", "create_native(path, wal_flush_trigger_bytes, &definitions::default_resources())", "fault-injected create does not build"),
        ("figures.rs", "memtable_unflushed: sum_figure(source, CUR_SIZE_ALL_MEM_TABLES)", "memtable_unflushed: sum_figure(source, CUR_SIZE_ACTIVE_MEM_TABLE)", "not read from its named property"),
        ("figures.rs", ".inner\n            .cf_handle(family)", ".inner\n            .cf_handle(\"default\")", "not read from its named property"),
        ("figures.rs", "total.checked_add(value)", "Some(total.wrapping_add(value))", "not read from its named property"),
        ("figures.rs", "for family in family_names() {\n        let reported", "for family in family_names().take(1) {\n        let reported", "not read from its named property"),
        ("figures.rs", "!= Some(configured)", "!= None", "not read from its named property"),
        ("owner.rs", "self.engine_memory_from(&|family, property| self.engine_property(family, property))", "self.engine_memory_from(&|_, _| Ok(Some(0)))", "not read from its named property"),
        ("signals.rs", "running_flushes: one(NUM_RUNNING_FLUSHES)", "running_flushes: one(NUM_RUNNING_COMPACTIONS)", "not read from its named property"),
        ("signals.rs", ".property_value_cf(&handle, name)", ".property_value_cf(&handle, \"rocksdb.stats\")", "not read from its named property"),
        ("definitions.rs", "NativeDb::open_cf_descriptors(&options, path, column_family_descriptors(resources))\n        .map_err", "NativeDb::open_cf_descriptors(&options, path, column_family_descriptors(&default_resources()))\n        .map_err", "other resources than the ones it was given"),
        ("definitions.rs", "Cache::new_lru_cache(options.cache_size)", "Cache::new_lru_cache(1 << 20)", "not sized from the options"),
        ("definitions.rs", "ColumnFamilyDescriptor::new(family_name(family), resources.family_options(family))", "ColumnFamilyDescriptor::new(family_name(family), Options::default())", "an opener does not build"),
        ("definitions.rs", "resources.family_options(family))", "resources.family_options(None))", "an opener does not build"),
        ("definitions.rs", "resources.family_options(family))", "resources.family_options(CfId::ALL.into_iter().find(|id| column_family_name(*id) == family_name(family))))", "an opener does not build"),
        ("definitions.rs", "std::iter::once(None).chain(CfId::ALL.map(Some))", "std::iter::once(None).chain(CfId::ALL.map(|_| None))", "an opener does not build"),
        ("definitions.rs", "    table_profile(family)\n}\n\n#[cfg", "    table_profile(None)\n}\n\n#[cfg", "is not one product definition"),
        ("definitions.rs", "    set_designed_codecs(options, bottommost);\n}", "    set_designed_codecs(options, DBCompressionType::None);\n}", "is not one product definition"),
        ("definitions.rs", "#[cfg(not(any(test, feature = \"fault-injection\")))]\nfn set_codecs(", "#[cfg(any(test, feature = \"fault-injection\"))]\nfn set_codecs(", "is not one product definition"),
        ("definitions.rs", "#[cfg(not(any(test, feature = \"fault-injection\")))]\nfn table_profile_for(", "fn table_profile_for(", "is not one product definition"),
        ("definitions.rs", "#[cfg(any(test, feature = \"fault-injection\"))]\nfn set_codecs(", "#[cfg(feature = \"fault-injection\")]\nfn set_codecs(", "is not one product definition"),
        ("definitions.rs", "#[cfg(not(any(test, feature = \"fault-injection\")))]\nfn set_codecs(", "fn set_codecs() {}\n\n#[cfg(not(any(test, feature = \"fault-injection\")))]\nfn set_codecs(", "is not one product definition"),
        ("definitions.rs", "fn table_profile_for(family: Option<CfId>, _resources", "fn table_profile_for() {}\n\n#[cfg(not(any(test, feature = \"fault-injection\")))]\nfn table_profile_for(family: Option<CfId>, _resources", "is not one product definition"),
        // The two definitions swapped.
        ("definitions.rs", "#[cfg(not(any(test, feature = \"fault-injection\")))]\nfn set_codecs(options: &mut Options, bottommost: DBCompressionType, _resources: &StoreResources) {\n    set_designed_codecs(options, bottommost);\n}\n\n#[cfg(any(test, feature = \"fault-injection\"))]\nfn set_codecs(options: &mut Options, bottommost: DBCompressionType, resources: &StoreResources) {\n    match resources.table_settings {\n        TableSettingsForTest::Designed => set_designed_codecs(options, bottommost),\n        TableSettingsForTest::Uncompressed => {\n            options.set_compression_type(DBCompressionType::None);\n            options.set_bottommost_compression_type(DBCompressionType::None);\n        }\n        // The engine's own choice.\n        TableSettingsForTest::Previous => {}\n    }\n}\n\n", "#[cfg(any(test, feature = \"fault-injection\"))]\nfn set_codecs(options: &mut Options, bottommost: DBCompressionType, resources: &StoreResources) {\n    match resources.table_settings {\n        TableSettingsForTest::Designed => set_designed_codecs(options, bottommost),\n        TableSettingsForTest::Uncompressed => {\n            options.set_compression_type(DBCompressionType::None);\n            options.set_bottommost_compression_type(DBCompressionType::None);\n        }\n        // The engine's own choice.\n        TableSettingsForTest::Previous => {}\n    }\n}\n\n#[cfg(not(any(test, feature = \"fault-injection\")))]\nfn set_codecs(options: &mut Options, bottommost: DBCompressionType, _resources: &StoreResources) {\n    set_designed_codecs(options, bottommost);\n}\n\n", "is not one product definition"),
        ("definitions.rs", "set_codecs(&mut options, profile.bottommost, self);", "", "a family's options are not"),
        ("definitions.rs", "    options.set_compression_type(DBCompressionType::Lz4);\n    options.set_bottommost_compression_type(bottommost);", "    options.set_bottommost_compression_type(bottommost);", "the designed codecs are not set"),
        ("definitions.rs", "    options.set_compression_type(DBCompressionType::Lz4);\n    options.set_bottommost_compression_type(bottommost);", "    options.set_compression_type(DBCompressionType::Lz4);", "the designed codecs are not set"),
        ("definitions.rs", "table.set_bloom_filter(10.0, false);", "", "a family's options are not"),
        ("definitions.rs", "table.set_bloom_filter(10.0, false);", "table.set_bloom_filter(9.0, false);", "a family's options are not"),
        ("definitions.rs", "table.set_block_size(profile.block_size);", "table.set_block_size(SCAN_BLOCK_BYTES);", "a family's options are not"),
        ("definitions.rs", "options.set_optimize_filters_for_hits(profile.skip_bottom_filters);", "", "a family's options are not"),
        ("definitions.rs", "options.set_level_compaction_dynamic_level_bytes(true);", "", "a family's options are not"),
        ("definitions.rs", "Some(CfId::Nodes | CfId::Edges) => TableProfile {\n            bottommost: DBCompressionType::Zstd", "Some(CfId::Nodes | CfId::Edges) => TableProfile {\n            bottommost: DBCompressionType::Lz4", "designed table profiles"),
        ("definitions.rs", "Some(CfId::PropIndex | CfId::StatIndexValueCount)", "Some(CfId::PropIndex | CfId::Degree)", "designed table profiles"),
        ("definitions.rs", "bloom_filter: false,\n            skip_bottom_filters: false,\n        },\n        Some(CfId::PropIndex | CfId::StatIndexValueCount)", "bloom_filter: true,\n            skip_bottom_filters: false,\n        },\n        Some(CfId::PropIndex | CfId::StatIndexValueCount)", "designed table profiles"),
        ("definitions.rs", "const POINT_BLOCK_BYTES: usize = 16 * 1024;", "const POINT_BLOCK_BYTES: usize = 4 * 1024;", "designed table profiles"),
        ("definitions.rs", "const SCAN_BLOCK_BYTES: usize = 4 * 1024;", "const SCAN_BLOCK_BYTES: usize = 16 * 1024;", "designed table profiles"),
        ("owner.rs", "create_reserved(path, options.wal_flush_trigger_bytes, &resources)", "create_reserved(path, options.wal_flush_trigger_bytes, &definitions::default_resources())", "an opener does not build"),
        ("owner.rs", "Ok(Self::from_native(inner, resources))\n    }\n}\n\n#[cfg(test)]", "Ok(Self::from_native(inner, definitions::default_resources()))\n    }\n}\n\n#[cfg(test)]", "an opener does not build"),
        ("definitions.rs", "options.set_max_total_wal_size(wal_flush_trigger_bytes);", "options.set_max_total_wal_size(0);", "recovery_options is not exactly"),
        ("mod.rs", "set_sync(true);", "set_sync(true);\n        write_options = WriteOptions::new();", "synced"),
        ("definitions.rs", "options.set_error_if_exists(true);", "options.set_error_if_exists(true);\n    options = Options::default();", "fn create_native("),
        ("write.rs", "current.checked_add(1)", "current.checked_sub(1)", "checked_add(1)"),
        ("write.rs", "tables::M_COMMIT_SEQ, true)", "tables::M_COMMIT_SEQ, false)", "tracked read order"),
        (
            "write.rs",
            "self.owner.before_commit(&self.txn)?;\n        crate::commit_mark::raise();\n        // An error of the engine's own commit leaves the outcome unknown, save one it is known to\n        // report from validation, which writes nothing.\n        self.txn.commit().map_err(|error| CommitError {\n            outcome: if refused_in_validation(&error.kind(), error.as_ref()) {\n                CommitOutcome::Definite\n            } else {\n                CommitOutcome::Unknown\n            },\n            error: latch.engine_status(&error, Site::Commit),\n        })?;",
            "self.txn.commit().map_err(|error| CommitError {\n            outcome: if refused_in_validation(&error.kind(), error.as_ref()) {\n                CommitOutcome::Definite\n            } else {\n                CommitOutcome::Unknown\n            },\n            error: latch.engine_status(&error, Site::Commit),\n        })?;\n        self.owner.before_commit(&self.txn)?;\n        crate::commit_mark::raise();",
            "tracked read order",
        ),
        (
            "write.rs",
            "crate::commit_mark::raise();",
            "",
            "tracked read order",
        ),
        (
            "write.rs",
            "self.txn.commit().map_err(|error| CommitError {\n            outcome: if refused_in_validation(&error.kind(), error.as_ref()) {\n                CommitOutcome::Definite\n            } else {\n                CommitOutcome::Unknown\n            },\n            error: latch.engine_status(&error, Site::Commit),\n        })?;",
            "loop {\n            if self.txn.commit().is_ok() {\n                break;\n            }\n        }",
            "write session commit contains a looping construct",
        ),
        (
            "write.rs",
            "let _ = self.txn.rollback();",
            "let txn = self.txn;\n        let _ = txn.commit();",
            "write.rs: native `commit` outside the two commit boundaries",
        ),
        (
            "write.rs",
            "let _ = self.txn.rollback();",
            "let _ = Transaction::commit(self.txn);",
            "write.rs: native `commit` outside the two commit boundaries",
        ),
        (
            "write.rs",
            "let _ = self.txn.rollback();",
            "let _commit = Transaction::commit;\n        let _ = self.txn.rollback();",
            "write.rs: native `commit` outside the two commit boundaries",
        ),
        (
            "mod.rs",
            "txn.put_cf(&handle, key, value)",
            "owner.inner.put_cf(&handle, key, value)",
            "mod.rs: native `put_cf` outside the allowed forms",
        ),
        (
            "mod.rs",
            "    txn.commit()\n        .map_err(|error| StorageError::Io(error.to_string()))\n}",
            "    let _ = owner.inner.commit();\n    txn.commit()\n        .map_err(|error| StorageError::Io(error.to_string()))\n}",
            "mod.rs: native `commit` outside the two commit boundaries",
        ),
        (
            "mod.rs",
            "    txn.commit()\n        .map_err(|error| StorageError::Io(error.to_string()))\n}",
            "    let _ = txn.commit();\n    txn.commit()\n        .map_err(|error| StorageError::Io(error.to_string()))\n}",
            "the planting helper does not hold exactly one commit",
        ),
        (
            "mod.rs",
            "self.owner.before_commit(&self.txn)?;\n        self.txn\n            .commit()\n            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "self.owner.before_commit(&self.txn)?;\n        let txn = &self.txn;\n        let _ = txn.commit();\n        self.txn\n            .commit()\n            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "the adapter holds a native commit beyond the two boundaries, the planting helper and the open record",
        ),
        (
            "mod.rs",
            "self.owner.before_commit(&self.txn)?;\n        self.txn\n            .commit()\n            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "self.owner.before_commit(&self.txn)?;\n        let txn = self.owner.native_txn();\n        txn.commit()\n            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "the adapter holds a native commit beyond the two boundaries, the planting helper and the open record",
        ),
        (
            "write.rs",
            "let _ = self.txn.rollback();",
            "let _ = notself.txn.commit();",
            "write.rs: native `commit` outside the two commit boundaries",
        ),
        (
            "mod.rs",
            "    txn.commit()\n        .map_err(|error| StorageError::Io(error.to_string()))\n}",
            "    other.txn.commit()\n        .map_err(|error| StorageError::Io(error.to_string()))\n}",
            "mod.rs: native `commit` outside the two commit boundaries",
        ),
        (
            "mod.rs",
            "self.txn\n            .commit()\n            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "let run = || {\n            self.txn.commit()\n        };\n        run().map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "initialization commit does not commit `self.txn` as a direct statement",
        ),
        (
            "write.rs",
            "Ok(next)\n    }\n\n    fn rollback(self) {",
            "let _ = self.txn.commit();\n        Ok(next)\n    }\n\n    fn rollback(self) {",
            "write session commit does not hold exactly one native commit",
        ),
        (
            "mod.rs",
            "self.txn\n            .commit()\n            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "loop {\n            if self.txn.commit().is_ok() {\n                break Ok(());\n            }\n        }",
            "initialization commit contains a looping construct",
        ),
        (
            "mod.rs",
            "self.owner.before_commit(&self.txn)?;\n        self.txn\n            .commit()\n            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "self.owner.before_commit(&self.txn)?;\n        let _ = self.txn.commit();\n        self.txn\n            .commit()\n            .map_err(|error| self.owner.latch.engine_status(&error, Site::InitCommit))",
            "initialization commit does not hold exactly one native commit",
        ),
    ];
    for (file, from, to, expected) in mutations {
        let mut files = adapter_sources();
        let (_, source) = files.iter_mut().find(|(name, _)| *name == file).unwrap();
        assert_eq!(
            source.matches(from).count(),
            1,
            "{file}: `{from}` is not unique"
        );
        *source = source.replace(from, to);
        let findings = commit_path_findings(&files);
        assert!(
            findings.iter().any(|finding| finding.contains(expected)),
            "{file}: `{to}` was not caught ({expected}): {findings:#?}"
        );
    }
}

#[test]
fn production_text_keeps_production_code_around_test_only_items() {
    let source = r##"
struct Registry {
    live: usize,
    /// Doc with a brace {
    #[cfg(test)]
    opened: usize,
    #[cfg(test)]
    pub(super) trace: Trace,
}
impl Registry {
    fn production(&self) { self.owner.put_cf_opt(); }
}
#[cfg(test)]
mod fixtures;
#[cfg(test)]
impl Gone {
    fn gone() { let s = "}}"; let c = '}'; let r = r#"{ "}"#; /* } { */ x(); }
}
fn kept() { let s = "{"; let c = '{'; call(); }
/* outer /* inner */ " still a comment */ fn after_comment() { self.owner.put_opt(); }
fn after_bytes() { let b = br#"{ " }"#; self.owner.write_opt(); }
"##;
    let text = compact(&production(source));
    assert!(
        text.contains("}implRegistry{fnproduction(&self){self.owner.put_cf_opt();}}"),
        "{text}"
    );
    assert!(text.contains("fnkept()"), "{text}");
    assert!(
        text.contains("self.owner.put_opt();") && text.contains("self.owner.write_opt();"),
        "{text}"
    );
    assert!(
        !text.contains("opened") && !text.contains("trace") && !text.contains("gone"),
        "{text}"
    );
    let committed = adapter_sources();
    assert!(committed
        .iter()
        .all(|(_, source)| !production(source).is_empty()));
}

#[test]
#[should_panic(expected = "unsupported structure")]
fn production_text_refuses_a_test_only_field_it_cannot_delimit() {
    production("struct A {\n    #[cfg(test)]\n    map: HashMap<u8,\n        u8>,\n}\n");
}

/// The only functions that may classify an engine status without recording it on a latch: they
/// run where no open store is kept. Each entry is the file, the function and how many uses it has.
const UNRECORDED_STATUSES: [(&str, &str, usize); 8] = [
    ("bulk.rs", "fn create(", 1),
    ("bulk.rs", "fn reopen(", 1),
    ("checks.rs", "fn refusal_of(", 1),
    ("definitions.rs", "fn create_reserved_around(", 1),
    ("definitions.rs", "fn open_native(", 2),
    ("lifecycle.rs", "fn validate_copy_source(", 1),
    ("lifecycle.rs", "fn destroy_complete_store_with(", 2),
    ("owner.rs", "fn open_with_walk(", 2),
];

/// The only functions that may turn an error into `StorageError::Io` by hand. None of these errors
/// is one the latch records: the planting seam and the refused-store fixtures (`mutate_closed_store`,
/// `with_closed_store` and `read_fingerprint`) work on a closed store, and the others are the file
/// system's.
const HAND_CONVERSIONS: [(&str, &str, usize); 7] = [
    ("definitions.rs", "fn create_reserved_around(", 1),
    ("fault.rs", "fn perform_create_step(", 1),
    ("maintenance.rs", "fn disk_headroom(", 1),
    ("mod.rs", "fn plant_row_for_test(", 2),
    ("rejection_fixtures.rs", "fn mutate_closed_store(", 1),
    ("rejection_fixtures.rs", "fn with_closed_store<", 1),
    ("rejection_fixtures.rs", "fn read_fingerprint(", 2),
];

/// How often `text` builds `StorageError::Io` straight from an error, which would skip the latch:
/// from its `to_string`, or in the closure of a `map_err`.
fn hand_conversions(text: &str) -> usize {
    let text = compact(text);
    let part = |c: char| c.is_alphanumeric() || c == '_';
    text.match_indices("Io(")
        .filter(|(at, name)| {
            let inside = text[at + name.len()..].trim_start_matches(part);
            let closure = text[..*at]
                .strip_suffix("|StorageError::")
                .is_some_and(|head| head.trim_end_matches(part).ends_with("map_err(|"));
            inside.starts_with(".to_string())") || closure
        })
        .count()
}

/// `source` without its `use` declarations.
fn without_imports(source: &str) -> String {
    let (mut out, mut importing) = (String::new(), false);
    for line in source.lines() {
        let head = line.trim_start();
        importing |= head.starts_with("use ")
            || (head.starts_with("pub") && head.split_whitespace().nth(1) == Some("use"));
        if importing {
            importing = !line.contains(';');
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// How often `text` names a classifier other than through a latch or in its own definition. A
/// call, a path and a function passed as a value all count.
fn unrecorded_statuses(text: &str) -> usize {
    let part = |c: char| c.is_alphanumeric() || c == '_';
    ["engine_status", "classify"]
        .iter()
        .flat_map(|name| text.match_indices(name))
        .filter(|(at, name)| {
            let (before, after) = (&text[..*at], &text[at + name.len()..]);
            if before.ends_with(part) || after.starts_with(part) {
                return false;
            }
            let head =
                compact(&before[before.floor_char_boundary(before.len().saturating_sub(64))..]);
            !(head.ends_with("latch.") || head.ends_with("latch().") || head.ends_with("fn"))
        })
        .count()
}

fn unrecorded_status_findings(files: &[(&str, String)]) -> Vec<String> {
    let mut findings = Vec::new();
    for (file, source) in files.iter().filter(|(file, _)| *file != "status.rs") {
        let text = without_imports(&production(source));
        let mut allowed = 0;
        for (_, header, uses) in UNRECORDED_STATUSES.iter().filter(|a| a.0 == *file) {
            let found = body(&text, header).map_or(0, unrecorded_statuses);
            check! { findings, found == *uses,
            "{file}: `{header}` classifies {found} statuses without a latch, not {uses}" }
            allowed += uses;
        }
        let found = unrecorded_statuses(&text);
        check! { findings, found == allowed,
        "{file}: {found} statuses are classified without a latch, {allowed} are allowed" }

        let mut allowed = 0;
        for (_, header, uses) in HAND_CONVERSIONS.iter().filter(|a| a.0 == *file) {
            let found = body(&text, header).map_or(0, hand_conversions);
            check! { findings, found == *uses,
            "{file}: `{header}` converts {found} errors by hand, not {uses}" }
            allowed += uses;
        }
        let found = hand_conversions(&text);
        check! { findings, found == allowed,
        "{file}: {found} errors are converted by hand, {allowed} are allowed" }
    }
    findings
}

#[test]
fn an_engine_status_is_recorded_wherever_a_store_is_open() {
    assert_eq!(
        unrecorded_status_findings(&adapter_sources()),
        Vec::<String>::new()
    );
}

#[test]
fn the_latch_guard_rejects_each_mutation() {
    let mutations = [
        (
            "shutdown.rs",
            "self.latch.engine_status(&error, Site::LogSync)",
            "engine_status(&error, Site::LogSync)",
        ),
        (
            "shutdown.rs",
            "self.latch.engine_status(&error, Site::LogSync)",
            "status::engine_status(&error, Site::LogSync)",
        ),
        (
            "shutdown.rs",
            "latch.classify(&other, message, Site::CloseWait)",
            "classify(&other, message, Site::CloseWait)",
        ),
        (
            "write.rs",
            "latch.engine_status(&error, Site::Commit)",
            "Some(error).map(engine_status).unwrap()",
        ),
        (
            "shutdown.rs",
            "self.latch.engine_status(&error, Site::LogSync)",
            "StorageError::Io(error.to_string())",
        ),
        (
            "read.rs",
            "latch.engine_status(&error, Site::Read))?\n        .map(RocksValueGuard)",
            "StorageError::Io(format!(\"{error}\")))?\n        .map(RocksValueGuard)",
        ),
        (
            "definitions.rs",
            "engine_status(&error, Site::Create(path))",
            "StorageError::Io(error.to_string())",
        ),
    ];
    for (file, from, to) in mutations {
        let mut files = adapter_sources();
        let (_, source) = files.iter_mut().find(|(name, _)| *name == file).unwrap();
        assert_eq!(
            source.matches(from).count(),
            1,
            "{file}: `{from}` is not unique"
        );
        *source = source.replace(from, to);
        let findings = unrecorded_status_findings(&files);
        assert!(
            findings.iter().any(|finding| finding.starts_with(file)),
            "{file}: `{to}` was not caught: {findings:#?}"
        );
    }
}
