//! Sub-slice 5d's negative escape-boundary witnesses: each producer path gets its own
//! separately-named compile-fail fixture so a failure in one cannot be read as evidence for the
//! other (see `plan/rocksdb/phases/0/phase-0-slice-5-sub-slices.md`, section 5d).

#[test]
fn snapshot_pinned_value_cannot_escape_producer() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/snapshot_pinned_value_escape.rs");
}

#[test]
fn transaction_pinned_value_cannot_escape_producer() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/transaction_pinned_value_escape.rs");
}
