//! `OrderKey` — the order-preserving byte encoding for index keys (ADR-016/023, P3). Lives here
//! (not in `grax-index`) so the Mutation Coordinator can encode index keys during ordinary property
//! mutations without creating a `grax-storage` <-> `grax-index` dependency cycle (ADR-012);
//! `grax-index` imports this module rather than redefining it.
//!
//! **Guarantee:** for every pair of *indexable* [`Value`]s `a`, `b`,
//! `encode(a)?.cmp(&encode(b)?) == grax_core::cmp::total_cmp(a, b)` — byte-lexicographic order on
//! the encoded key exactly matches P0A's total order. This is the single highest-risk codec in the
//! build; this module's `order_key::phase5_tests` differentially test every case
//! against `total_cmp` itself, not a re-derivation of the ordering rules.
//!
//! **Indexable types only (v1, ADR-016):** `Bool`, `Int`/`Float` (one unified numeric domain — `1`
//! and `1.0` canonicalize to *identical* bytes), and `String` (byte-order/`memcmp`, never locale
//! collation). `Null`, `Bytes`, `List`, and `Map` are not indexable and are rejected with
//! [`OrderKeyError::NotIndexable`] — callers (the Coordinator, an async backfill batch) turn that
//! into the ADR-030/060 catalog-state behavior (`ONLINE` aborts the write; `BUILDING` fails the job
//! and allows the write); this module has no opinion on which.
//!
//! **Deliberately not reversible.** Encoding is a many-to-one canonicalization on purpose:
//! predicate-equal values (`1`/`1.0`, `-0.0`/`+0.0`) collapse to one key. There is no `decode`.
//!
//! **Cross-type note:** the *tag* byte ordering here (`Bool < Number < String`) matches
//! `Value::tag_rank()`'s relative order among the indexable subset, so a single index's keys sort
//! consistently even if the underlying property holds mixed dynamic types across different nodes.
//! The order is not the predicates': `NaN` sorts above every number yet compares with none.
//! This module only owns the byte encoding; `grax-index` chooses the range a seek reads.

use grax_core::Value;

/// Maximum encoded key size in bytes (provisional default, ADR-016; confirmed against the
/// selected backend's actual key limit in P0B). Measured on the **final encoded** bytes, not the
/// source value's size.
pub const MAX_INDEX_KEY_BYTES: usize = 2048;

/// Errors from encoding a [`Value`] as an `OrderKey` byte string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OrderKeyError {
    /// `Null`/`Bytes`/`List`/`Map` are not indexable in v1 (ADR-016).
    #[error("value of kind {0} is not indexable")]
    NotIndexable(&'static str),
    /// The encoded key would exceed [`MAX_INDEX_KEY_BYTES`].
    #[error("encoded key is {encoded_len} bytes, exceeds the {max}-byte cap")]
    TooLarge { encoded_len: usize, max: usize },
}

impl OrderKeyError {
    /// Both arms are the same public condition (an indexed value cannot be encoded); matched
    /// explicitly (no wildcard) so a future codec variant must be classified here to compile.
    pub const fn code(&self) -> grax_core::ErrorCode {
        match self {
            OrderKeyError::NotIndexable(_) => grax_core::ErrorCode::IndexEncodingError,
            OrderKeyError::TooLarge { .. } => grax_core::ErrorCode::IndexEncodingError,
        }
    }
}

// ---- type tags (relative order matches Value::tag_rank() among the indexable subset) ----------
const TAG_BOOL: u8 = 0;
const TAG_NUMBER: u8 = 1;
const TAG_STRING: u8 = 2;

fn type_tag(value: &Value) -> Result<u8, OrderKeyError> {
    match value {
        Value::Bool(_) => Ok(TAG_BOOL),
        Value::Int(_) | Value::Float(_) => Ok(TAG_NUMBER),
        Value::Str(_) => Ok(TAG_STRING),
        Value::Null => Err(OrderKeyError::NotIndexable("Null")),
        Value::Bytes(_) => Err(OrderKeyError::NotIndexable("Bytes")),
        Value::List(_) => Err(OrderKeyError::NotIndexable("List")),
        Value::Map(_) => Err(OrderKeyError::NotIndexable("Map")),
    }
}

/// Encoded inclusive lower boundary of `value`'s indexable type domain. The returned bytes are a
/// ready-to-use `OrderKey` prefix, not a complete encoded value: every complete key of that type is
/// lexicographically greater than or equal to this boundary. Classification depends only on the
/// [`Value`] variant, so an oversized string still has an obtainable String-domain boundary.
pub fn type_domain_lower(value: &Value) -> Result<Vec<u8>, OrderKeyError> {
    Ok(vec![type_tag(value)?])
}

/// Encoded exclusive upper boundary of `value`'s indexable type domain. Pair with
/// [`type_domain_lower`] to obtain a half-open interval containing every complete key of exactly one
/// type domain. The terminal String boundary is intentionally not itself a public type tag.
pub fn type_domain_upper(value: &Value) -> Result<Vec<u8>, OrderKeyError> {
    let lower = type_domain_lower(value)?;
    Ok(successor(&lower).expect("every private OrderKey type tag is below 0xFF"))
}

/// Encode an indexable [`Value`] as an order-preserving byte string. See the module docs for the
/// exact guarantee. Never coerces a number through `f64` (ADR-016) — an `Int` is decomposed exactly
/// from its own bits, never converted to/from a `Float` first.
pub fn encode(value: &Value) -> Result<Vec<u8>, OrderKeyError> {
    let bytes = match value {
        Value::Bool(b) => vec![TAG_BOOL, u8::from(*b)],
        Value::Int(i) => {
            let mut v = Vec::with_capacity(1 + NUM_FINITE_LEN);
            v.push(TAG_NUMBER);
            v.extend(encode_num_form(num_form_from_i64(*i)));
            v
        }
        Value::Float(f) => {
            let mut v = Vec::with_capacity(1 + NUM_FINITE_LEN);
            v.push(TAG_NUMBER);
            v.extend(encode_num_form(num_form_from_f64(*f)));
            v
        }
        Value::Str(s) => {
            let mut v = Vec::with_capacity(1 + s.len() + 2);
            v.push(TAG_STRING);
            v.extend(encode_string_body(s));
            v
        }
        Value::Null => return Err(OrderKeyError::NotIndexable("Null")),
        Value::Bytes(_) => return Err(OrderKeyError::NotIndexable("Bytes")),
        Value::List(_) => return Err(OrderKeyError::NotIndexable("List")),
        Value::Map(_) => return Err(OrderKeyError::NotIndexable("Map")),
    };
    if bytes.len() > MAX_INDEX_KEY_BYTES {
        return Err(OrderKeyError::TooLarge {
            encoded_len: bytes.len(),
            max: MAX_INDEX_KEY_BYTES,
        });
    }
    Ok(bytes)
}

/// The inclusive lower bound for a `STARTS WITH prefix` seek: the string tag byte followed by
/// `prefix`'s escaped body, **without** a terminator (so it is a true byte-prefix of every full key
/// whose string starts with `prefix`, including `prefix` itself). Pair with [`successor`] on the
/// returned bytes to get the exclusive upper bound; that call is guaranteed to return `Some` (the
/// leading tag byte is never `0xFF`), naturally producing "the next type-tag boundary" if the
/// escaped prefix body itself happens to end in `0xFF`.
pub fn encode_string_prefix(prefix: &str) -> Vec<u8> {
    let mut v = Vec::with_capacity(1 + prefix.len());
    v.push(TAG_STRING);
    v.extend(escape_body(prefix));
    v
}

/// The smallest byte string strictly greater than every string that has `bytes` as a prefix
/// (`None` only if `bytes` is empty or entirely `0xFF`, which never happens for a real encoded key
/// or key prefix produced by this module — the leading type tag is always `< 0xFF`).
pub fn successor(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut v = bytes.to_vec();
    while let Some(&last) = v.last() {
        if last == 0xFF {
            v.pop();
        } else {
            *v.last_mut().expect("just checked non-empty") = last + 1;
            return Some(v);
        }
    }
    None
}

// ---- string body: escape 0x00 -> [0x00, 0xFF], terminate with [0x00, 0x00] --------------------
//
// UTF-8 never contains the raw byte 0xFF in any position (valid lead bytes top out at 0xF4), so it
// is safe to use as an unambiguous escape/terminator marker with zero risk of colliding with real
// string content. Escaping only 0x00 (not 0xFF) preserves plain lexicographic order for the common
// case (no embedded NUL) and gives the correct "shorter is less on a common prefix" behavior when
// one string is a literal prefix of another that continues with an embedded NUL (see
// `order_key::phase5_tests::string_prefix_of_embedded_null_sorts_first` for the worked case).

fn escape_body(s: &str) -> Vec<u8> {
    let mut v = Vec::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b == 0x00 {
            v.push(0x00);
            v.push(0xFF);
        } else {
            v.push(b);
        }
    }
    v
}

fn encode_string_body(s: &str) -> Vec<u8> {
    let mut v = escape_body(s);
    v.push(0x00);
    v.push(0x00);
    v
}

// ---- unified numeric domain: exact, lossless, never coerced through f64 (ADR-016) --------------
//
// Every finite nonzero i64/f64 is canonicalized to `mantissa * 2^exp2`, where `mantissa` is a
// **normalized** u64 (top bit set) and `exp2` is a signed exponent — the same "biased exponent +
// normalized mantissa" trick IEEE-754 itself uses to make its own bit pattern order-comparable,
// widened to 64 mantissa bits so it exactly covers the full i64 range (which needs up to 63
// significant bits) as well as any f64 mantissa (<=53 significant bits) with zero rounding: all
// shifts below are exact bit shifts on already-exact integers, never a floating-point rounding.
//
// `Int(2)` and `Float(2.0)` both canonicalize to the identical (mantissa=2^63, exp2=-62) — this is
// what makes `1 == 1.0` collapse to identical bytes without ever converting one type through the
// other (ADR-016's "2^53 vs 2^53+1 must not collide" rule holds because the i64 branch never touches
// f64 arithmetic at all).

enum NumForm {
    NegInf,
    NegFinite { exp2: i32, mantissa: u64 },
    Zero,
    PosFinite { exp2: i32, mantissa: u64 },
    PosInf,
    NaN,
}

/// Bias applied to `exp2` before encoding as a `u16`. The true range across every i64 and every
/// finite f64 (including subnormals) is `[-1137, 960]`; `1200` keeps the biased value comfortably
/// non-negative with headroom, well inside `u16`.
const EXP_BIAS: i32 = 1200;
/// class byte (1) + biased exponent (2) + mantissa (8), for a finite nonzero number.
const NUM_FINITE_LEN: usize = 1 + 2 + 8;

fn num_form_from_i64(i: i64) -> NumForm {
    if i == 0 {
        return NumForm::Zero;
    }
    let neg = i < 0;
    let mag = i.unsigned_abs(); // exact; handles i64::MIN (magnitude 2^63) correctly
    let nlz = mag.leading_zeros();
    let mantissa = mag << nlz; // normalize: top bit now at position 63, no bits lost
    let exp2 = -(nlz as i32);
    if neg {
        NumForm::NegFinite { exp2, mantissa }
    } else {
        NumForm::PosFinite { exp2, mantissa }
    }
}

fn num_form_from_f64(f: f64) -> NumForm {
    if f.is_nan() {
        return NumForm::NaN;
    }
    if f == f64::INFINITY {
        return NumForm::PosInf;
    }
    if f == f64::NEG_INFINITY {
        return NumForm::NegInf;
    }
    if f == 0.0 {
        return NumForm::Zero; // covers both +0.0 and -0.0 (IEEE `==` is true for them)
    }
    let bits = f.to_bits();
    let neg = (bits >> 63) != 0;
    let biased_exp = (bits >> 52) & 0x7FF;
    let frac = bits & 0x000F_FFFF_FFFF_FFFF;
    let (mantissa, exp2) = if biased_exp == 0 {
        // Subnormal (frac != 0, since f == 0.0 was already handled above): value = frac * 2^-1074.
        let nlz = frac.leading_zeros();
        (frac << nlz, -1074 - nlz as i32)
    } else {
        // Normal: value = (1<<52 | frac) * 2^(biased_exp - 1023 - 52); normalize the 53-significant-
        // bit mantissa into the 64-bit field by shifting left 11 (53 + 11 == 64, exact, no overflow).
        let raw = (1u64 << 52) | frac;
        (raw << 11, (biased_exp as i32 - 1023 - 52) - 11)
    };
    if neg {
        NumForm::NegFinite { exp2, mantissa }
    } else {
        NumForm::PosFinite { exp2, mantissa }
    }
}

fn encode_num_form(form: NumForm) -> Vec<u8> {
    // class order matches -Inf < NegFinite < Zero < PosFinite < +Inf < NaN.
    match form {
        NumForm::NegInf => vec![0],
        NumForm::NegFinite { exp2, mantissa } => {
            // Complement every byte: within this class, larger magnitude (bigger real |value|) is
            // MORE negative, i.e. a SMALLER real value, so it must sort EARLIER (smaller bytes).
            // Bitwise-complementing a fixed-width big-endian integer is exactly order-reversing.
            let mut v = Vec::with_capacity(NUM_FINITE_LEN);
            v.push(1);
            let biased = (exp2 + EXP_BIAS) as u16;
            v.extend(biased.to_be_bytes().map(|b| !b));
            v.extend(mantissa.to_be_bytes().map(|b| !b));
            v
        }
        NumForm::Zero => vec![2],
        NumForm::PosFinite { exp2, mantissa } => {
            let mut v = Vec::with_capacity(NUM_FINITE_LEN);
            v.push(3);
            let biased = (exp2 + EXP_BIAS) as u16;
            v.extend(biased.to_be_bytes());
            v.extend(mantissa.to_be_bytes());
            v
        }
        NumForm::PosInf => vec![4],
        NumForm::NaN => vec![5],
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;
    use grax_core::cmp::total_cmp;
    use proptest::prelude::*;
    use std::cmp::Ordering;

    fn int(i: i64) -> Value {
        Value::Int(i)
    }
    fn float(f: f64) -> Value {
        Value::Float(f)
    }

    // ---- ADR-016 / value-semantics.md §2 committed boundary vectors ---------------------------

    #[test]
    fn large_integers_2_53_and_2_53_plus_1_do_not_collide() {
        let a = encode(&int(9_007_199_254_740_992)).unwrap(); // 2^53
        let b = encode(&int(9_007_199_254_740_993)).unwrap(); // 2^53 + 1
        assert_ne!(a, b, "2^53 and 2^53+1 must not collide onto one key");
        assert_eq!(a.cmp(&b), Ordering::Less);
    }

    #[test]
    fn int_2_53_equals_float_2_53_exactly() {
        let a = encode(&int(9_007_199_254_740_992)).unwrap();
        let b = encode(&float(9_007_199_254_740_992.0)).unwrap();
        assert_eq!(a, b, "same real value must canonicalize to identical bytes");
    }

    #[test]
    fn int_2_53_plus_1_is_greater_than_float_2_53() {
        let a = encode(&int(9_007_199_254_740_993)).unwrap();
        let b = encode(&float(9_007_199_254_740_992.0)).unwrap();
        assert_eq!(a.cmp(&b), Ordering::Greater);
    }

    #[test]
    fn i64_max_is_less_than_float_two_pow_63() {
        let a = encode(&int(i64::MAX)).unwrap();
        let b = encode(&float(9_223_372_036_854_775_808.0)).unwrap(); // 2^63, exactly representable
        assert_eq!(a.cmp(&b), Ordering::Less);
    }

    #[test]
    fn one_int_equals_one_float() {
        assert_eq!(encode(&int(1)).unwrap(), encode(&float(1.0)).unwrap());
    }

    #[test]
    fn negative_zero_equals_positive_zero() {
        assert_eq!(encode(&float(-0.0)).unwrap(), encode(&float(0.0)).unwrap());
        assert_eq!(encode(&float(0.0)).unwrap(), encode(&int(0)).unwrap());
    }

    #[test]
    fn nan_is_the_single_terminal_maximum_of_numbers() {
        let nan_bytes = encode(&float(f64::NAN)).unwrap();
        let other_nan = encode(&float(-f64::NAN)).unwrap(); // a different NaN bit pattern
        assert_eq!(nan_bytes, other_nan, "every NaN canonicalizes identically");
        assert_eq!(
            encode(&float(f64::INFINITY)).unwrap().cmp(&nan_bytes),
            Ordering::Less,
            "+Inf < NaN"
        );
        assert_eq!(
            encode(&int(i64::MAX)).unwrap().cmp(&nan_bytes),
            Ordering::Less
        );
    }

    #[test]
    fn neg_inf_is_less_than_every_finite_and_pos_inf() {
        let neg_inf = encode(&float(f64::NEG_INFINITY)).unwrap();
        assert_eq!(
            neg_inf.cmp(&encode(&int(i64::MIN)).unwrap()),
            Ordering::Less
        );
        assert_eq!(neg_inf.cmp(&encode(&int(0)).unwrap()), Ordering::Less);
        assert_eq!(
            neg_inf.cmp(&encode(&float(f64::INFINITY)).unwrap()),
            Ordering::Less
        );
    }

    #[test]
    fn subnormal_floats_order_correctly_around_zero() {
        let smallest_subnormal = f64::from_bits(1); // 2^-1074
        let largest_subnormal = f64::from_bits(0x000F_FFFF_FFFF_FFFF);
        let smallest_normal = f64::MIN_POSITIVE;
        let a = encode(&float(0.0)).unwrap();
        let b = encode(&float(smallest_subnormal)).unwrap();
        let c = encode(&float(largest_subnormal)).unwrap();
        let d = encode(&float(smallest_normal)).unwrap();
        assert!(
            a < b && b < c && c < d,
            "0 < smallest subnormal < largest subnormal < smallest normal"
        );
        let neg_b = encode(&float(-smallest_subnormal)).unwrap();
        assert!(neg_b < a, "-smallest_subnormal < 0");
    }

    #[test]
    fn bool_order_matches_false_lt_true() {
        assert!(encode(&Value::Bool(false)).unwrap() < encode(&Value::Bool(true)).unwrap());
    }

    #[test]
    fn cross_type_tag_order_matches_bool_lt_number_lt_string() {
        assert!(encode(&Value::Bool(true)).unwrap() < encode(&int(i64::MIN)).unwrap());
        assert!(encode(&float(f64::NAN)).unwrap() < encode(&Value::Str(String::new())).unwrap());
    }

    #[test]
    fn type_domain_boundaries_cover_each_domain_and_preserve_domain_order() {
        let domains = [
            vec![Value::Bool(false), Value::Bool(true)],
            vec![
                float(f64::NEG_INFINITY),
                int(i64::MIN),
                int(0),
                int(i64::MAX),
                float(f64::INFINITY),
                float(f64::NAN),
            ],
            vec![
                Value::Str(String::new()),
                Value::Str("a\0z".into()),
                Value::Str("\u{10ffff}".into()),
            ],
        ];

        let boundaries: Vec<_> = domains
            .iter()
            .map(|values| {
                let lower = type_domain_lower(&values[0]).unwrap();
                let upper = type_domain_upper(&values[0]).unwrap();
                for value in values {
                    let encoded = encode(value).unwrap();
                    assert!(
                        lower <= encoded && encoded < upper,
                        "{value:?} must remain inside its encoded type domain"
                    );
                }
                (lower, upper)
            })
            .collect();

        assert_eq!(boundaries[0].1, boundaries[1].0);
        assert_eq!(boundaries[1].1, boundaries[2].0);
        assert!(boundaries[2].0 < boundaries[2].1);
    }

    #[test]
    fn oversized_string_still_has_string_domain_boundaries() {
        let oversized = Value::Str("x".repeat(MAX_INDEX_KEY_BYTES));
        assert!(matches!(
            encode(&oversized),
            Err(OrderKeyError::TooLarge { .. })
        ));
        assert_eq!(
            type_domain_lower(&oversized).unwrap(),
            type_domain_lower(&Value::Str(String::new())).unwrap()
        );
        assert_eq!(
            type_domain_upper(&oversized).unwrap(),
            type_domain_upper(&Value::Str(String::new())).unwrap()
        );
    }

    #[test]
    fn non_indexable_kinds_are_rejected() {
        assert_eq!(
            encode(&Value::Null),
            Err(OrderKeyError::NotIndexable("Null"))
        );
        assert_eq!(
            encode(&Value::Bytes(vec![1, 2, 3])),
            Err(OrderKeyError::NotIndexable("Bytes"))
        );
        assert_eq!(
            encode(&Value::List(vec![])),
            Err(OrderKeyError::NotIndexable("List"))
        );
        assert_eq!(
            encode(&Value::Map(Default::default())),
            Err(OrderKeyError::NotIndexable("Map"))
        );
    }

    #[test]
    fn oversized_string_is_too_large() {
        let len = MAX_INDEX_KEY_BYTES + 1;
        let s = "x".repeat(len);
        assert_eq!(
            encode(&Value::Str(s)),
            Err(OrderKeyError::TooLarge {
                encoded_len: len + 3, // tag(1) + body(len) + terminator(2)
                max: MAX_INDEX_KEY_BYTES,
            })
        );
    }

    #[test]
    fn exact_encoded_size_cap_is_accepted_and_next_byte_is_rejected() {
        // tag (1) + body (2045) + terminator (2) == 2048 exactly.
        let at_cap = "x".repeat(MAX_INDEX_KEY_BYTES - 3);
        let encoded = encode(&Value::Str(at_cap)).expect("exactly-at-cap key must be accepted");
        assert_eq!(encoded.len(), MAX_INDEX_KEY_BYTES);

        let over_cap = "x".repeat(MAX_INDEX_KEY_BYTES - 2);
        assert_eq!(
            encode(&Value::Str(over_cap)),
            Err(OrderKeyError::TooLarge {
                encoded_len: MAX_INDEX_KEY_BYTES + 1,
                max: MAX_INDEX_KEY_BYTES,
            })
        );
    }

    #[test]
    fn numeric_boundary_lattice_matches_total_cmp() {
        // Hit both signs at every IEEE exponent-class boundary, with fractions at the low/high
        // edges, plus every i64 power-of-two neighborhood. After oracle-sorting, adjacent pairs
        // prove monotonicity across the lattice; oracle-equal pairs must encode identically.
        let mut values = Vec::new();
        const FRACS: [u64; 4] = [0, 1, 0x0007_FFFF_FFFF_FFFF, 0x000F_FFFF_FFFF_FFFF];
        for exponent in 0u64..=0x7FF {
            for fraction in FRACS {
                for sign in [0u64, 1] {
                    values.push(Value::Float(f64::from_bits(
                        (sign << 63) | (exponent << 52) | fraction,
                    )));
                }
            }
        }
        values.extend([Value::Int(i64::MIN), Value::Int(i64::MAX)]);
        // `bit` only reaches 62 (never 63), so `power` never exceeds 2^62 and neither `power +
        // delta` nor `-power + delta` can overflow i64 for delta in {-1,0,1} -- plain arithmetic,
        // no checked/Option ceremony needed (or a dead, permanently-unreachable branch to cover).
        for bit in 0..63 {
            let power = 1i64 << bit;
            for delta in [-1i64, 0, 1] {
                values.push(Value::Int(power + delta));
                values.push(Value::Int(-power + delta));
            }
        }
        values.sort_by(total_cmp);
        for pair in values.windows(2) {
            let expected = total_cmp(&pair[0], &pair[1]);
            let actual = encode(&pair[0]).unwrap().cmp(&encode(&pair[1]).unwrap());
            // Precompute the message unconditionally (not as assert_eq!'s lazily-evaluated,
            // failure-only args) so this line has no permanently-uncovered "on failure" region.
            let msg = format!("boundary mismatch: left={:?}, right={:?}", pair[0], pair[1]);
            assert_eq!(actual, expected, "{msg}");
        }
    }

    // ---- string encoding: escaping, terminator, prefix bounds ---------------------------------

    /// A unique index is taken to mean that no two of its nodes hold values that group together,
    /// and no two values with one key that would not.
    #[test]
    fn two_values_have_one_key_exactly_where_they_group_together() {
        const P53: i64 = 1 << 53;
        let mut values: Vec<Value> = [false, true].map(Value::Bool).into();
        values.extend([i64::MIN, -1, 0, 1, P53, P53 + 1, i64::MAX - 1, i64::MAX].map(int));
        values.extend(
            [
                f64::NEG_INFINITY,
                -9_223_372_036_854_775_808.0,
                -1.0,
                -0.0,
                0.0,
                f64::MIN_POSITIVE,
                f64::from_bits(1),
                1.0,
                1.5,
                P53 as f64,
                (P53 + 2) as f64,
                9_223_372_036_854_775_808.0,
                f64::INFINITY,
                f64::NAN,
                -f64::NAN,
                f64::from_bits(0x7ff0_0000_0000_0001),
            ]
            .map(float),
        );
        let text = [
            "", "0", "1", "true", "a", "a\0", "a\0\0", "A", "\u{e9}", "e\u{301}",
        ];
        values.extend(text.map(|s| Value::Str(s.to_string())));
        for a in &values {
            for b in &values {
                assert_eq!(
                    encode(a).unwrap() == encode(b).unwrap(),
                    grax_core::cmp::group_eq(a, b),
                    "{a:?} {b:?}"
                );
            }
        }
        // The other kinds have no key, and an online index takes no node that holds one.
        let others = [
            Value::Null,
            Value::Bytes(vec![1]),
            Value::List(vec![int(1)]),
            Value::Map(Default::default()),
        ];
        assert!(others.iter().all(|value| encode(value).is_err()));
    }

    #[test]
    fn ab_is_less_than_abc() {
        assert!(
            encode(&Value::Str("ab".into())).unwrap() < encode(&Value::Str("abc".into())).unwrap()
        );
    }

    #[test]
    fn string_prefix_of_embedded_null_sorts_first() {
        // "ab" is a strict prefix of "ab\0" -- shorter-is-less must hold even though the longer
        // string's next byte is the smallest possible content byte (0x00), which is exactly the
        // case the escape scheme (not a bare terminator) exists to get right.
        let short = encode(&Value::Str("ab".into())).unwrap();
        let long = encode(&Value::Str("ab\0".into())).unwrap();
        assert!(short < long, "\"ab\" must sort before \"ab\\0\"");
    }

    #[test]
    fn empty_string_is_less_than_any_nonempty_string() {
        let empty = encode(&Value::Str(String::new())).unwrap();
        let a = encode(&Value::Str("a".into())).unwrap();
        assert!(empty < a);
    }

    #[test]
    fn starts_with_prefix_bounds_include_exact_matches_and_extensions_only() {
        let lower = encode_string_prefix("ab");
        let upper = successor(&lower).expect("tag byte is never 0xFF");
        let matching = ["ab", "abc", "ab\0", "abzzz"];
        let non_matching = ["a", "ac", "b", "", "aa"];
        for s in matching {
            let k = encode(&Value::Str(s.into())).unwrap();
            assert!(
                k >= lower && k < upper,
                "{s:?} should be within [lower, upper); key={k:?} lower={lower:?} upper={upper:?}"
            );
        }
        for s in non_matching {
            let k = encode(&Value::Str(s.into())).unwrap();
            assert!(
                !(k >= lower && k < upper),
                "{s:?} should NOT be within [lower, upper)"
            );
        }
    }

    #[test]
    fn successor_strips_trailing_ff_and_increments() {
        assert_eq!(successor(&[1, 2, 3]), Some(vec![1, 2, 4]));
        assert_eq!(successor(&[1, 0xFF]), Some(vec![2]));
        assert_eq!(successor(&[0xFF, 0xFF]), None);
        assert_eq!(successor(&[]), None);
    }

    // ---- differential property test: encode(a).cmp(encode(b)) == total_cmp(a, b) -------------

    /// Weighted toward the special/boundary values that matter most, plus broad random coverage.
    fn arb_indexable_value() -> impl Strategy<Value = Value> {
        let special_ints: Vec<i64> = vec![
            0,
            1,
            -1,
            i64::MAX,
            i64::MIN,
            9_007_199_254_740_992, // 2^53
            9_007_199_254_740_993, // 2^53 + 1
            -9_007_199_254_740_992,
            9_223_372_036_854_775_807, // i64::MAX again, explicit
        ];
        let special_floats: Vec<f64> = vec![
            0.0,
            -0.0,
            1.0,
            -1.0,
            f64::NAN,
            -f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            f64::from_bits(1), // smallest subnormal
            9_007_199_254_740_992.0,
            9_223_372_036_854_775_808.0, // 2^63
        ];
        prop_oneof![
            3 => any::<bool>().prop_map(Value::Bool),
            5 => any::<i64>().prop_map(Value::Int),
            2 => proptest::sample::select(special_ints).prop_map(Value::Int),
            5 => any::<f64>().prop_map(Value::Float),
            3 => proptest::sample::select(special_floats).prop_map(Value::Float),
            5 => ".{0,24}".prop_map(Value::Str),
            2 => "[\0\u{1}ab\u{10FFFF}]{0,8}".prop_map(Value::Str), // embedded NUL, high Unicode
        ]
    }

    proptest! {
        #[test]
        fn order_matches_total_cmp(a in arb_indexable_value(), b in arb_indexable_value()) {
            let (ea, eb) = (encode(&a), encode(&b));
            prop_assert!(ea.is_ok(), "encode({a:?}) must not fail for an indexable value: {ea:?}");
            prop_assert!(eb.is_ok());
            let byte_order = ea.unwrap().cmp(&eb.unwrap());
            prop_assert_eq!(byte_order, total_cmp(&a, &b));
        }

        #[test]
        fn encoding_is_deterministic(a in arb_indexable_value()) {
            prop_assert_eq!(encode(&a), encode(&a));
        }

        #[test]
        fn every_indexable_encoding_is_inside_its_type_domain(a in arb_indexable_value()) {
            let encoded = encode(&a).unwrap();
            let lower = type_domain_lower(&a).unwrap();
            let upper = type_domain_upper(&a).unwrap();
            prop_assert!(lower <= encoded && encoded < upper);
        }

        #[test]
        fn never_panics_and_respects_size_cap(a in arb_indexable_value()) {
            if let Ok(bytes) = encode(&a) {
                prop_assert!(bytes.len() <= MAX_INDEX_KEY_BYTES);
            }
        }

        #[test]
        fn prefix_bounds_match_str_starts_with(
            prefix in "[\0\u{1}ab\u{80}\u{10FFFF}]{0,12}",
            candidate in "[\0\u{1}ab\u{80}\u{10FFFF}]{0,24}",
        ) {
            let lower = encode_string_prefix(&prefix);
            let upper = successor(&lower).expect("the string tag is below 0xFF");
            let key = encode(&Value::Str(candidate.clone())).unwrap();
            prop_assert_eq!(key >= lower && key < upper, candidate.starts_with(&prefix));
        }
    }
}
