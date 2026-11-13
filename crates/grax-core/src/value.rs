//! The stored [`Value`] type — property-domain only (no graph entities). Comparison is **not**
//! derived; it goes through the three regimes in [`crate::cmp`] (P0A `value-semantics.md`).

use std::collections::BTreeMap;

/// A stored property value. Recurses only through its own `List`/`Map` (never into entities).
///
/// Equality/ordering/hashing are intentionally **not** derived — a derived `PartialEq` would make
/// `Int(1) != Float(1.0)` and `NaN != NaN` in the wrong places. Use [`crate::cmp`].
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
}

impl Value {
    /// Total-order tag rank (`Null` is the **maximum**, P0A flip: `ORDER BY ASC` puts null last).
    /// `Bool < Number < String < Bytes < List < Map < Null`.
    pub(crate) fn tag_rank(&self) -> u8 {
        match self {
            Value::Bool(_) => 0,
            Value::Int(_) | Value::Float(_) => 1, // one unified Number domain
            Value::Str(_) => 2,
            Value::Bytes(_) => 3,
            Value::List(_) => 4,
            Value::Map(_) => 5,
            Value::Null => 6, // maximum
        }
    }

    /// True if this is `Null`.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Value::Int(v)
    }
}
impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Value::Float(v)
    }
}
impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Value::Bool(v)
    }
}
impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Value::Str(v.to_owned())
    }
}
impl From<String> for Value {
    fn from(v: String) -> Self {
        Value::Str(v)
    }
}
