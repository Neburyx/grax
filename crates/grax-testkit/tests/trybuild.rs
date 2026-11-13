//! Compile-fail gate: ids cannot be mixed at compile time.
#[test]
fn id_type_safety() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/mix_ids.rs");
    t.compile_fail("tests/ui/temp_target_private.rs");
    t.compile_fail("tests/ui/retained_product_private.rs");
    t.compile_fail("tests/ui/retained_product_no_get_mut.rs");
}
