//! The three P0A comparison regimes for [`Value`] (`spec/value-semantics.md`):
//! **predicate equality** (3-valued), **total order** (`ORDER BY`/index keys), and
//! **grouping/hash** equality. The numeric model is one unified domain with **exact, lossless**
//! `Int`/`Float` comparison — never an `f64` coercion (ADR-016).

use crate::value::Value;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::hash::Hasher;

/// Result of 3-valued predicate equality. `Unknown` is SQL/Cypher `NULL`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trilean {
    True,
    False,
    Unknown,
}

// --------------------------------------------------------------------------------------------
// Numeric model — exact, lossless, unified (ADR-016).
// --------------------------------------------------------------------------------------------

/// Total order over a single numeric slot: `-Inf < finite-by-value < +Inf < NaN`, with
/// `-0.0 == +0.0`. `Int`/`Float` compare by **exact real value** (no `f64` coercion).
pub(crate) fn num_total_cmp(a: NumRef, b: NumRef) -> Ordering {
    use NumRef::*;
    match (a, b) {
        (I(x), I(y)) => x.cmp(&y),
        (F(x), F(y)) => f_total_cmp(x, y),
        (I(i), F(f)) => cmp_i64_f64(i, f),
        (F(f), I(i)) => cmp_i64_f64(i, f).reverse(),
    }
}

/// Float-vs-float total order with `-0.0 == +0.0` and `NaN` as the single terminal-max position.
fn f_total_cmp(x: f64, y: f64) -> Ordering {
    match (x.is_nan(), y.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater, // NaN is the max
        (false, true) => Ordering::Less,
        (false, false) => x.partial_cmp(&y).unwrap(), // -0.0 == +0.0 via partial_cmp
    }
}

/// Compare an exact `i64` with a (possibly non-finite) `f64` by real value.
fn cmp_i64_f64(i: i64, f: f64) -> Ordering {
    if f.is_nan() {
        return Ordering::Less; // the float side holds NaN (max) => i < NaN
    }
    if f == f64::INFINITY {
        return Ordering::Less;
    }
    if f == f64::NEG_INFINITY {
        return Ordering::Greater;
    }
    // f is finite. Anything at/above 2^63 (or below -2^63) is outside i64 range.
    const TWO_63: f64 = 9_223_372_036_854_775_808.0; // 2^63, exactly representable
    if f >= TWO_63 {
        return Ordering::Less;
    }
    if f < -TWO_63 {
        return Ordering::Greater;
    }
    // floor(f) now fits in i64 (range (-2^63, 2^63)).
    let ff = f.floor();
    let fi = ff as i64;
    match i.cmp(&fi) {
        Ordering::Equal => {
            if f == ff {
                Ordering::Equal
            } else {
                // f has a positive fractional part => i < f
                Ordering::Less
            }
        }
        other => other,
    }
}

/// Predicate equality for two numbers: any `NaN` operand is a **definite** `false`.
fn num_pred_eq(a: NumRef, b: NumRef) -> bool {
    if a.is_nan() || b.is_nan() {
        return false;
    }
    num_total_cmp(a, b) == Ordering::Equal
}

/// A borrowed numeric operand.
#[derive(Clone, Copy)]
pub(crate) enum NumRef {
    I(i64),
    F(f64),
}
impl NumRef {
    fn is_nan(self) -> bool {
        matches!(self, NumRef::F(f) if f.is_nan())
    }
}
fn as_num(v: &Value) -> Option<NumRef> {
    match v {
        Value::Int(i) => Some(NumRef::I(*i)),
        Value::Float(f) => Some(NumRef::F(*f)),
        _ => None,
    }
}

/// Canonical numeric hash so `hash(Int(1)) == hash(Float(1.0))`, `hash(-0.0) == hash(+0.0)`,
/// and all `NaN`s hash alike — consistent with grouping/total-order equality.
fn hash_num<H: Hasher>(n: NumRef, h: &mut H) {
    match n {
        NumRef::I(i) => {
            h.write_u8(1);
            h.write_i128(i as i128);
        }
        NumRef::F(f) => {
            if f.is_nan() {
                h.write_u8(0); // single canonical NaN token
            } else if f == 0.0 {
                h.write_u8(1);
                h.write_i128(0);
            } else if f.fract() == 0.0 && f.abs() < 1.7014118e38 {
                h.write_u8(1);
                h.write_i128(f as i128);
            } else {
                h.write_u8(2);
                h.write_u64(f.to_bits());
            }
        }
    }
}

// --------------------------------------------------------------------------------------------
// Predicate equality (3-valued).
// --------------------------------------------------------------------------------------------

/// 3-valued predicate equality (`WHERE a = b`). `NULL` operands yield [`Trilean::Unknown`];
/// `NaN` yields definite `False`; `1 = 1.0` and `-0.0 = +0.0` are `True`.
pub fn pred_eq(a: &Value, b: &Value) -> Trilean {
    if a.is_null() || b.is_null() {
        return Trilean::Unknown;
    }
    if let (Some(x), Some(y)) = (as_num(a), as_num(b)) {
        return b3(num_pred_eq(x, y));
    }
    match (a, b) {
        (Value::Bool(x), Value::Bool(y)) => b3(x == y),
        (Value::Str(x), Value::Str(y)) => b3(x == y),
        (Value::Bytes(x), Value::Bytes(y)) => b3(x == y),
        (Value::List(x), Value::List(y)) => list_pred_eq(x, y),
        (Value::Map(x), Value::Map(y)) => map_pred_eq(x, y),
        // any other combination is a definite type mismatch
        _ => Trilean::False,
    }
}

fn b3(b: bool) -> Trilean {
    if b {
        Trilean::True
    } else {
        Trilean::False
    }
}

fn list_pred_eq(x: &[Value], y: &[Value]) -> Trilean {
    if x.len() != y.len() {
        return Trilean::False;
    }
    let mut any_unknown = false;
    for (a, b) in x.iter().zip(y) {
        match pred_eq(a, b) {
            Trilean::False => return Trilean::False,
            Trilean::Unknown => any_unknown = true,
            Trilean::True => {}
        }
    }
    if any_unknown {
        Trilean::Unknown
    } else {
        Trilean::True
    }
}

fn map_pred_eq(x: &BTreeMap<String, Value>, y: &BTreeMap<String, Value>) -> Trilean {
    if x.len() != y.len() {
        return Trilean::False;
    }
    let mut any_unknown = false;
    for (k, va) in x {
        match y.get(k) {
            None => return Trilean::False,
            Some(vb) => match pred_eq(va, vb) {
                Trilean::False => return Trilean::False,
                Trilean::Unknown => any_unknown = true,
                Trilean::True => {}
            },
        }
    }
    if any_unknown {
        Trilean::Unknown
    } else {
        Trilean::True
    }
}

// --------------------------------------------------------------------------------------------
// Total order.
// --------------------------------------------------------------------------------------------

/// Total order over all [`Value`]s (`ORDER BY`, index keys, `min`/`max`). `Null` is the maximum.
pub fn total_cmp(a: &Value, b: &Value) -> Ordering {
    let (ra, rb) = (a.tag_rank(), b.tag_rank());
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        _ if ra == 1 => num_total_cmp(as_num(a).unwrap(), as_num(b).unwrap()),
        (Value::Str(x), Value::Str(y)) => x.as_bytes().cmp(y.as_bytes()),
        (Value::Bytes(x), Value::Bytes(y)) => x.cmp(y),
        (Value::List(x), Value::List(y)) => list_total_cmp(x, y),
        (Value::Map(x), Value::Map(y)) => map_total_cmp(x, y),
        _ => unreachable!("equal tag ranks handled above"),
    }
}

fn list_total_cmp(x: &[Value], y: &[Value]) -> Ordering {
    for (a, b) in x.iter().zip(y) {
        match total_cmp(a, b) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }
    x.len().cmp(&y.len()) // shorter-is-less on a common prefix
}

fn map_total_cmp(x: &BTreeMap<String, Value>, y: &BTreeMap<String, Value>) -> Ordering {
    for ((ka, va), (kb, vb)) in x.iter().zip(y.iter()) {
        match ka.as_bytes().cmp(kb.as_bytes()) {
            Ordering::Equal => {}
            ord => return ord,
        }
        match total_cmp(va, vb) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }
    x.len().cmp(&y.len())
}

// --------------------------------------------------------------------------------------------
// Grouping / hash equality (coincides with total-order equality everywhere).
// --------------------------------------------------------------------------------------------

/// Grouping equality (`DISTINCT`/`GROUP`): coincides with total-order `Eq` everywhere
/// (`NULL≡NULL`, `NaN≡NaN`, `-0.0≡+0.0`, `1≡1.0`).
pub fn group_eq(a: &Value, b: &Value) -> bool {
    total_cmp(a, b) == Ordering::Equal
}

/// A hash consistent with [`group_eq`]: grouping-equal values always share this hash.
pub fn group_hash<H: Hasher>(v: &Value, h: &mut H) {
    h.write_u8(v.tag_rank());
    match v {
        Value::Null => {}
        Value::Bool(b) => h.write_u8(*b as u8),
        Value::Int(_) | Value::Float(_) => hash_num(as_num(v).unwrap(), h),
        Value::Str(s) => h.write(s.as_bytes()),
        Value::Bytes(b) => h.write(b),
        Value::List(xs) => {
            h.write_usize(xs.len());
            for x in xs {
                group_hash(x, h);
            }
        }
        Value::Map(m) => {
            h.write_usize(m.len());
            for (k, val) in m {
                h.write(k.as_bytes());
                group_hash(val, h);
            }
        }
    }
}

/// Convenience: a `u64` grouping hash.
pub fn group_hash_u64(v: &Value) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    group_hash(v, &mut h);
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn i(v: i64) -> Value {
        Value::Int(v)
    }
    fn f(v: f64) -> Value {
        Value::Float(v)
    }

    #[test]
    fn predicate_int_float_equal() {
        assert_eq!(pred_eq(&i(1), &f(1.0)), Trilean::True);
        assert_eq!(pred_eq(&f(-0.0), &f(0.0)), Trilean::True);
        assert_eq!(pred_eq(&f(f64::NAN), &f(f64::NAN)), Trilean::False);
        assert_eq!(pred_eq(&Value::Null, &Value::Null), Trilean::Unknown);
        assert_eq!(pred_eq(&i(1), &Value::Str("1".into())), Trilean::False);
    }

    #[test]
    fn numeric_boundary_no_coercion() {
        let a = i(9_007_199_254_740_992); // 2^53
        let b = i(9_007_199_254_740_993); // 2^53 + 1
        assert_eq!(total_cmp(&a, &b), Ordering::Less);
        assert_eq!(pred_eq(&a, &b), Trilean::False);
        // 2^53 (int) == 2^53 (float)
        assert_eq!(total_cmp(&a, &f(9_007_199_254_740_992.0)), Ordering::Equal);
        // 2^53+1 (int) > 2^53 (float)
        assert_eq!(
            total_cmp(&b, &f(9_007_199_254_740_992.0)),
            Ordering::Greater
        );
        // i64::MAX (2^63-1) < f64 2^63
        assert_eq!(
            total_cmp(&i(i64::MAX), &f(9_223_372_036_854_775_808.0)),
            Ordering::Less
        );
    }

    #[test]
    fn total_order_tag_ranks_null_is_max() {
        assert_eq!(total_cmp(&Value::Bool(true), &i(0)), Ordering::Less);
        assert_eq!(total_cmp(&i(0), &Value::Str("".into())), Ordering::Less);
        assert_eq!(total_cmp(&Value::Null, &i(0)), Ordering::Greater); // Null is the maximum
                                                                       // NaN is terminal-max of the numeric block, but numbers still sort below strings
        assert_eq!(
            total_cmp(&f(f64::NAN), &f(f64::INFINITY)),
            Ordering::Greater
        );
        assert_eq!(
            total_cmp(&f(f64::NAN), &Value::Str("".into())),
            Ordering::Less
        );
    }

    #[test]
    fn grouping_and_hash_consistent() {
        assert!(group_eq(&i(1), &f(1.0)));
        assert_eq!(group_hash_u64(&i(1)), group_hash_u64(&f(1.0)));
        assert!(group_eq(&f(-0.0), &f(0.0)));
        assert_eq!(group_hash_u64(&f(-0.0)), group_hash_u64(&f(0.0)));
        assert!(group_eq(&f(f64::NAN), &f(f64::NAN)));
        assert_eq!(group_hash_u64(&f(f64::NAN)), group_hash_u64(&f(f64::NAN)));
        assert!(group_eq(&Value::Null, &Value::Null));
    }

    #[test]
    fn lists_lexicographic_shorter_less() {
        let a = Value::List(vec![i(1)]);
        let b = Value::List(vec![i(1), i(2)]);
        assert_eq!(total_cmp(&a, &b), Ordering::Less);
    }
}
