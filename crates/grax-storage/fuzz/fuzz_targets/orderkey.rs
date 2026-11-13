//! `cargo fuzz run orderkey` — coverage-guided differential fuzzing of the `OrderKey` codec
//! against `grax_core::cmp::total_cmp`, the same oracle `order_key::phase5_tests::order_matches_total_cmp`
//! (proptest, 20k cases) checks. This target is complementary, not redundant: libFuzzer's
//! mutation engine explores raw byte-level input space (arbitrary `i64`/`f64` bit patterns and
//! `String` byte sequences) far longer and with a persisted corpus, versus proptest's bounded case
//! count per `cargo test` run.
//!
//! **Not verified in the authoring environment** — this repo's Cargo registry mirror only proxies
//! index metadata for brand-new crates; the actual `.crate` download for `libfuzzer-sys`/`arbitrary`
//! resolves to `static.crates.io` directly, which the corporate network blocks (confirmed via a
//! direct fetch test, not just `cargo install`). `#![forbid(unsafe_code)]` is intentionally absent
//! here because `libfuzzer-sys`'s own macro-generated `main` requires `unsafe` at its FFI boundary —
//! consistent with every other crate in this workspace never touching `unsafe` themselves.

#![no_main]

use arbitrary::Arbitrary;
use grax_core::cmp::total_cmp;
use grax_core::Value;
use grax_storage::order_key;
use libfuzzer_sys::fuzz_target;

/// Only the four types `OrderKey` actually encodes (ADR-016) -- `Null`/`Bytes`/`List`/`Map` are
/// out of scope for this codec and are exercised by `order_key::phase5_tests::non_indexable_kinds_are_rejected`
/// instead.
#[derive(Debug, Arbitrary)]
enum FuzzValue {
    Bool(bool),
    Int(i64),
    /// Raw bits, not `f64` directly, so every bit pattern -- including signaling NaNs and every
    /// possible NaN payload -- is reachable, not just what `f64: Arbitrary` would happen to prefer.
    FloatBits(u64),
    Str(String),
}

impl From<FuzzValue> for Value {
    fn from(v: FuzzValue) -> Value {
        match v {
            FuzzValue::Bool(b) => Value::Bool(b),
            FuzzValue::Int(i) => Value::Int(i),
            FuzzValue::FloatBits(bits) => Value::Float(f64::from_bits(bits)),
            FuzzValue::Str(s) => Value::Str(s),
        }
    }
}

fuzz_target!(|pair: (FuzzValue, FuzzValue)| {
    let a: Value = pair.0.into();
    let b: Value = pair.1.into();
    let (ea, eb) = (order_key::encode(&a), order_key::encode(&b));
    // `TooLarge` (an oversized fuzzed string) and `NotIndexable` never apply to this type set at
    // all -- Bool/Int/Float/Str are always indexable, and only a String can ever hit the size cap.
    if let (Ok(ea), Ok(eb)) = (ea, eb) {
        assert_eq!(
            ea.cmp(&eb),
            total_cmp(&a, &b),
            "order mismatch: {a:?} vs {b:?}"
        );
        assert!(ea.len() <= order_key::MAX_INDEX_KEY_BYTES);
        assert!(eb.len() <= order_key::MAX_INDEX_KEY_BYTES);
    }
});
