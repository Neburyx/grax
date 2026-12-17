//! Source scans of the boundary between storage and this adapter: the neutral contracts name no
//! engine type, the selected aliases name the adapter's types, and blind writes never read.

const BATCH_CONTRACT: &str = include_str!("../batch.rs");
const OWNER_CONTRACT: &str = include_str!("../owner.rs");
const TRAVERSAL_CONTRACT: &str = include_str!("../traversal.rs");
const WRITE_CONTRACT: &str = include_str!("../write.rs");
const DATABASE: &str = include_str!("../../db.rs");
const LIBRARY: &str = include_str!("../../lib.rs");
const READ: &str = include_str!("../../read.rs");
const ADAPTER_BATCH: &str = include_str!("batch.rs");
const ADAPTER_WRITE: &str = include_str!("write.rs");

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
    assert_holds(
        BATCH_CONTRACT,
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
        TRAVERSAL_CONTRACT,
        &[
            "trait BorrowingCursor",
            "trait BorrowingTraversal",
            "type Cursor<'batch>: BorrowingCursor",
        ],
        "traversal.rs",
    );
    assert_holds(
        WRITE_CONTRACT,
        &[
            "type Batch<'session>: MutationBatch",
            "fn mutation_batch(&self) -> Result<Self::Batch<'_>",
        ],
        "write.rs",
    );
    assert_free_of(BATCH_CONTRACT, &["prop_index_value_exists"], "batch.rs");

    let neutral_trait = &BATCH_CONTRACT[BATCH_CONTRACT
        .find("pub(crate) trait MutationBatch")
        .expect("the batch trait is declared")..];
    assert_free_of(neutral_trait, &ENGINE_TYPES, "the MutationBatch trait");
    assert_free_of(neutral_trait, &["Rocks", "dyn "], "the MutationBatch trait");

    // The adapter's blind writes delegate without asking for the prior value, and the shared
    // helpers read only when it is asked for.
    let blind_put = region(ADAPTER_BATCH, "fn blind_put(", "fn blind_delete(");
    let blind_delete = region(ADAPTER_BATCH, "fn blind_delete(", "fn put_with_prior(");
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
    let put = region(ADAPTER_BATCH, "fn put(", "fn delete(");
    let delete = region(ADAPTER_BATCH, "fn delete(", "impl PointRead for");
    for (helper, what) in [(put, "batch put"), (delete, "batch delete")] {
        let guarded = "if capture_prior { read_guard(";
        let helper = squashed(helper);
        assert_holds(&helper, &[guarded], what);
        assert_free_of(&helper.replacen(guarded, "", 1), &READS, what);
    }
    let production = ADAPTER_BATCH
        .split("#[cfg(test)]")
        .next()
        .expect("split yields a first piece");
    assert_free_of(
        production,
        &["fn prop_index_value_exists"],
        "the adapter batch",
    );

    let presence = region(
        DATABASE,
        "fn batch_prop_index_any(",
        "fn batch_stat_dec_gen(",
    );
    assert_holds(presence, &["tables.traverse("], "batch_prop_index_any");
    assert_free_of(presence, &ENGINE_ACCESS, "batch_prop_index_any");
    assert_free_of(presence, &[".range("], "batch_prop_index_any");

    let ingest = region(DATABASE, "pub fn ingest<F, T>", "pub fn catalog(");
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
    assert_holds(
        &squashed(BATCH_CONTRACT),
        &["type SelectedMutationBatch<'session> = super::rocks_impl::RocksMutationBatch<'session>;"],
        "batch.rs",
    );
    assert_holds(
        &squashed(WRITE_CONTRACT),
        &["type SelectedWriteSession<'db> = super::rocks_impl::RocksWriteSession<'db>;"],
        "write.rs",
    );
    assert_holds(
        TRAVERSAL_CONTRACT,
        &["trait OwnedTraversal", "trait BorrowingCursor"],
        "traversal.rs",
    );
    assert_free_of(BATCH_CONTRACT, &["prop_index_value_exists"], "batch.rs");
    for (contract, what) in [
        (BATCH_CONTRACT, "batch.rs"),
        (WRITE_CONTRACT, "write.rs"),
        (TRAVERSAL_CONTRACT, "traversal.rs"),
    ] {
        assert_free_of(contract, &["dyn ", "rocksdb::"], what);
    }
}

#[test]
fn selected_write_session_owns_no_neutral_rocksdb_vocabulary() {
    assert_free_of(WRITE_CONTRACT, &ENGINE_TYPES, "write.rs");
    assert_free_of(WRITE_CONTRACT, &["dyn ", "Box<"], "write.rs");
    assert_holds(
        &squashed(WRITE_CONTRACT),
        &["type SelectedWriteSession<'db> = super::rocks_impl::RocksWriteSession<'db>;"],
        "write.rs",
    );

    assert_holds(
        DATABASE,
        &[
            "session: Option<SelectedWriteSession<'db>>",
            "self.core.owner.begin_write()",
        ],
        "db.rs",
    );
    assert_free_of(DATABASE, &["rocksdb::"], "db.rs");
    // A doc comment there points at the adapter's fault module, so these are judged on code only.
    assert_free_of(
        &code(DATABASE),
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
    for (name, alias) in [
        ("DatabaseOwner", "SelectedDatabaseOwner"),
        ("InitializationSession", "SelectedInitializationSession"),
    ] {
        let body = region(
            OWNER_CONTRACT,
            &format!("pub(crate) trait {name}"),
            &format!("pub(crate) type {alias}"),
        );
        assert_free_of(body, &ENGINE_TYPES, name);
        assert_free_of(body, &["Rocks", "rocks_impl", "dyn ", "Box<"], name);
    }
    assert_free_of(
        OWNER_CONTRACT,
        &[
            "rocksdb::",
            "use super::rocks_impl",
            "use crate::kv::rocks_impl",
        ],
        "owner.rs",
    );
    assert_holds(
        &squashed(OWNER_CONTRACT),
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
    let blind_put = region(ADAPTER_WRITE, "fn blind_put(", "fn blind_delete(");
    let blind_delete = region(ADAPTER_WRITE, "fn blind_delete(", "fn commit(self)");
    assert_free_of(blind_put, &READS, "session blind_put");
    assert_free_of(blind_delete, &READS, "session blind_delete");

    let node_property = region(
        DATABASE,
        "fn batch_apply_node_prop(",
        "fn batch_apply_edge_prop(",
    );
    assert_holds(
        node_property,
        &["read_node_rec_neutral", "tables.blind_put"],
        "batch_apply_node_prop",
    );
    assert_free_of(node_property, &ENGINE_ACCESS, "batch_apply_node_prop");

    let local_read = region(READ, "impl<'txn> LocalRead<'txn>", "const _: fn()");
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
    assert_free_of(TRAVERSAL_CONTRACT, &ENGINE_TYPES, "traversal.rs");
    assert_free_of(
        TRAVERSAL_CONTRACT,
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
    assert_free_of(&code(TRAVERSAL_CONTRACT), &["Rocks"], "traversal.rs");
}

#[test]
fn snapshot_out_raw_uses_bounded_neutral_traversal() {
    let helper = region(LIBRARY, "fn snapshot_out_raw(", "/// Fixed per-open-cursor");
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
    let consumer = region(READ, "pub(crate) fn read_node(", "pub(crate) fn read_edge(");
    assert_holds(
        consumer,
        &["PointRead", "CfId::Nodes", "LogicalValue::U64"],
        "read_node",
    );
    assert_free_of(consumer, &ENGINE_ACCESS, "read_node");
    assert_free_of(consumer, &["tables::", "DBPinnableSlice"], "read_node");
}
