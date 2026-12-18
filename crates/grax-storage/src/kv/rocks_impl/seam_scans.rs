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
    library: String,
    read: String,
    adapter_batch: String,
    adapter_write: String,
}

impl Sources {
    fn committed() -> Self {
        Self {
            batch_contract: include_str!("../batch.rs").to_owned(),
            owner_contract: include_str!("../owner.rs").to_owned(),
            traversal_contract: include_str!("../traversal.rs").to_owned(),
            write_contract: include_str!("../write.rs").to_owned(),
            database: include_str!("../../db.rs").to_owned(),
            library: include_str!("../../lib.rs").to_owned(),
            read: include_str!("../../read.rs").to_owned(),
            adapter_batch: include_str!("batch.rs").to_owned(),
            adapter_write: include_str!("write.rs").to_owned(),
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

    let presence = region(
        database,
        "fn batch_prop_index_any(",
        "fn batch_stat_dec_gen(",
    );
    assert_holds(presence, &["tables.traverse("], "batch_prop_index_any");
    assert_free_of(presence, &ENGINE_ACCESS, "batch_prop_index_any");
    assert_free_of(presence, &[".range("], "batch_prop_index_any");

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
    assert_free_of(
        &code(database),
        &[
            "rocks_impl",
            "RocksWriteSession",
            "RocksDatabaseOwner",
            "NativeDb",
            "NativeTxn",
        ],
        "db.rs",
    );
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

/// Each scan, with one edit to a source it reads that it must reject.
#[test]
fn every_seam_scan_rejects_a_mutated_source() {
    type Case = (fn(&Sources), fn(&mut Sources), &'static str);
    let cases: [Case; 8] = [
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
