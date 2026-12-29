//! The normalized grouping key over a slot tuple (`resultcell-semantics.md` §1, §4, §5).
//!
//! A stored `Value::List`/`Value::Map` and a runtime `EvalCell::List`/`EvalCell::Map` with the same
//! logical contents become one key, so they compare and hash equal.

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::mem::size_of;

use grax_core::cmp::{group_eq, group_hash};
use grax_core::resultcell::value_extra_bytes;
use grax_core::{EdgeId, NodeId, Value};

use crate::cell::EvalCell;
use crate::error::TraverseError;
use crate::frame::Frame;
use crate::held::Staged;
use crate::preflight::deeper;

/// A non-container scalar under the grouping regime (`1 ≡ 1.0`, `NaN ≡ NaN`, `NULL ≡ NULL`).
#[derive(Debug)]
pub(crate) struct GroupValue(Value);

impl PartialEq for GroupValue {
    fn eq(&self, other: &Self) -> bool {
        group_eq(&self.0, &other.0)
    }
}

impl Eq for GroupValue {}

impl Hash for GroupValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        group_hash(&self.0, state);
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) enum KeyCell {
    Empty,
    Scalar(GroupValue),
    Node(NodeId),
    Edge(EdgeId),
    Path(Vec<NodeId>, Vec<EdgeId>),
    List(Vec<KeyCell>),
    Map(BTreeMap<String, KeyCell>),
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct GroupKey(Vec<KeyCell>);

impl GroupKey {
    /// The key over `slots` in the given order, with its owned byte measure. Nesting past
    /// `MAX_RESULT_NESTING_DEPTH` is refused before the deeper level is visited.
    pub(crate) fn of(
        frame: &Frame,
        slots: &[usize],
        held: Option<&mut Staged<'_>>,
    ) -> Result<(Self, usize), TraverseError> {
        Self::of_cells(slots.iter().map(|&slot| frame.get(slot)), held)
    }

    /// The key over `cells` in order, as [`GroupKey::of`] builds it from slots.
    /// With `held`, each part of the key is charged to it before it is copied; without, the caller
    /// has charged the key already.
    pub(crate) fn of_cells<'a>(
        cells: impl ExactSizeIterator<Item = &'a EvalCell>,
        held: Option<&mut Staged<'_>>,
    ) -> Result<(Self, usize), TraverseError> {
        let mut bytes = Measure { bytes: 0, held };
        bytes.add(cells.len().saturating_mul(size_of::<KeyCell>()))?;
        let cells = cells
            .map(|c| cell(c, 0, &mut bytes))
            .collect::<Result<_, _>>()?;
        Ok((Self(cells), bytes.bytes))
    }
}

/// What a key being built takes.
struct Measure<'h, 'g> {
    bytes: usize,
    held: Option<&'h mut Staged<'g>>,
}

impl Measure<'_, '_> {
    fn add(&mut self, n: usize) -> Result<(), TraverseError> {
        self.bytes = self.bytes.saturating_add(n);
        match &mut self.held {
            Some(held) => held.add(n),
            None => Ok(()),
        }
    }
}

fn cell(c: &EvalCell, depth: usize, bytes: &mut Measure<'_, '_>) -> Result<KeyCell, TraverseError> {
    Ok(match c {
        EvalCell::Empty => KeyCell::Empty,
        EvalCell::Value(v) => value(v, depth, bytes)?,
        EvalCell::NodeRef(id) => KeyCell::Node(*id),
        EvalCell::EdgeRef(id) => KeyCell::Edge(*id),
        EvalCell::PathRef { nodes, edges } => {
            bytes.add(nodes.len().saturating_mul(size_of::<NodeId>()))?;
            bytes.add(edges.len().saturating_mul(size_of::<EdgeId>()))?;
            KeyCell::Path(nodes.clone(), edges.clone())
        }
        EvalCell::List(items) => {
            bytes.add(items.len().saturating_mul(size_of::<KeyCell>()))?;
            KeyCell::List(
                items
                    .iter()
                    .map(|item| cell(item, deeper(depth)?, bytes))
                    .collect::<Result<_, _>>()?,
            )
        }
        EvalCell::Map(map) => KeyCell::Map(
            map.iter()
                .map(|(k, v)| {
                    bytes.add(map_entry_bytes(k))?;
                    Ok((k.clone(), cell(v, deeper(depth)?, bytes)?))
                })
                .collect::<Result<_, TraverseError>>()?,
        ),
    })
}

fn value(v: &Value, depth: usize, bytes: &mut Measure<'_, '_>) -> Result<KeyCell, TraverseError> {
    Ok(match v {
        Value::List(items) => {
            bytes.add(items.len().saturating_mul(size_of::<KeyCell>()))?;
            KeyCell::List(
                items
                    .iter()
                    .map(|item| value(item, deeper(depth)?, bytes))
                    .collect::<Result<_, _>>()?,
            )
        }
        Value::Map(map) => KeyCell::Map(
            map.iter()
                .map(|(k, item)| {
                    bytes.add(map_entry_bytes(k))?;
                    Ok((k.clone(), value(item, deeper(depth)?, bytes)?))
                })
                .collect::<Result<_, TraverseError>>()?,
        ),
        scalar => {
            bytes.add(value_extra_bytes(scalar))?;
            KeyCell::Scalar(GroupValue(scalar.clone()))
        }
    })
}

fn map_entry_bytes(key: &str) -> usize {
    size_of::<String>()
        .saturating_add(key.len())
        .saturating_add(size_of::<KeyCell>())
}

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::collections::BTreeMap;
    use std::hash::{Hash, Hasher};
    use std::mem::size_of;

    use grax_core::{EdgeId, NodeId, Value};

    use super::{GroupKey, KeyCell};
    use crate::cell::EvalCell;
    use crate::error::TraverseError;
    use crate::frame::Frame;

    fn try_key(cells: &[EvalCell]) -> Result<(GroupKey, usize), TraverseError> {
        let mut frame = Frame::new(cells.len(), 0);
        for (slot, c) in cells.iter().enumerate() {
            frame.set_slot(slot, c.clone());
        }
        let slots: Vec<usize> = (0..cells.len()).collect();
        GroupKey::of(&frame, &slots, None)
    }

    fn key(c: EvalCell) -> GroupKey {
        try_key(&[c]).expect("key").0
    }

    fn hash(k: &GroupKey) -> u64 {
        let mut h = DefaultHasher::new();
        k.hash(&mut h);
        h.finish()
    }

    fn same(a: EvalCell, b: EvalCell) {
        let (ka, kb) = (key(a), key(b));
        assert_eq!(ka, kb);
        assert_eq!(hash(&ka), hash(&kb), "{ka:?}");
    }

    fn differ(a: EvalCell, b: EvalCell) {
        assert_ne!(key(a), key(b));
    }

    fn v(value: Value) -> EvalCell {
        EvalCell::Value(value)
    }

    fn ints(xs: &[i64]) -> Vec<Value> {
        xs.iter().map(|&x| Value::Int(x)).collect()
    }

    fn path(nodes: &[u64], edges: &[u64]) -> EvalCell {
        EvalCell::PathRef {
            nodes: nodes.iter().map(|&n| NodeId(n)).collect(),
            edges: edges.iter().map(|&e| EdgeId(e)).collect(),
        }
    }

    #[test]
    fn scalars_group_under_the_hash_regime() {
        same(v(Value::Int(1)), v(Value::Float(1.0)));
        same(v(Value::Float(f64::NAN)), v(Value::Float(f64::NAN)));
        same(v(Value::Float(-0.0)), v(Value::Float(0.0)));
        same(v(Value::Null), v(Value::Null));
        differ(v(Value::Int(1)), v(Value::Str("1".into())));
        differ(v(Value::Bool(true)), v(Value::Int(1)));
        differ(v(Value::Null), v(Value::Int(0)));
    }

    #[test]
    fn entities_group_by_identity_and_paths_by_sequence() {
        same(EvalCell::NodeRef(NodeId(1)), EvalCell::NodeRef(NodeId(1)));
        differ(EvalCell::NodeRef(NodeId(1)), EvalCell::NodeRef(NodeId(2)));
        differ(EvalCell::NodeRef(NodeId(1)), EvalCell::EdgeRef(EdgeId(1)));
        differ(EvalCell::NodeRef(NodeId(1)), v(Value::Int(1)));
        same(path(&[1, 2], &[5]), path(&[1, 2], &[5]));
        differ(path(&[1, 2], &[5]), path(&[2, 1], &[5]));
        differ(path(&[1, 2], &[5]), path(&[1, 2], &[6]));
    }

    #[test]
    fn empty_is_its_own_group() {
        same(EvalCell::Empty, EvalCell::Empty);
        differ(EvalCell::Empty, v(Value::Null));
    }

    #[test]
    fn stored_and_runtime_containers_are_one_key() {
        let runtime = |xs: &[i64]| EvalCell::List(ints(xs).into_iter().map(v).collect());
        same(v(Value::List(ints(&[1, 2]))), runtime(&[1, 2]));
        same(
            v(Value::List(vec![Value::Int(1)])),
            EvalCell::List(vec![v(Value::Float(1.0))]),
        );
        let all_stored = v(Value::List(vec![Value::List(ints(&[1]))]));
        let stored_in_runtime = EvalCell::List(vec![v(Value::List(ints(&[1])))]);
        let all_runtime = EvalCell::List(vec![runtime(&[1])]);
        same(all_stored.clone(), stored_in_runtime);
        same(all_stored, all_runtime);
        differ(runtime(&[1, 2]), runtime(&[2, 1]));

        let stored_map =
            |k: &str, x: i64| v(Value::Map(BTreeMap::from([(k.into(), Value::Int(x))])));
        let runtime_map =
            |k: &str, x: i64| EvalCell::Map(BTreeMap::from([(k.to_owned(), v(Value::Int(x)))]));
        same(stored_map("k", 1), runtime_map("k", 1));
        differ(stored_map("k", 1), runtime_map("j", 1));
        differ(stored_map("k", 1), runtime_map("k", 2));
        differ(
            EvalCell::List(vec![EvalCell::NodeRef(NodeId(1))]),
            EvalCell::List(vec![v(Value::Int(1))]),
        );
    }

    #[test]
    fn the_key_follows_the_given_slots_in_order() {
        let mut frame = Frame::new(3, 0);
        frame.set_slot(0, v(Value::Int(1)));
        frame.set_slot(1, v(Value::Int(2)));
        frame.set_slot(2, v(Value::Int(3)));
        let (k01, _) = GroupKey::of(&frame, &[0, 1], None).expect("key");
        let (k10, _) = GroupKey::of(&frame, &[1, 0], None).expect("key");
        assert_ne!(k01, k10);
        frame.set_slot(2, v(Value::Int(9)));
        assert_eq!(GroupKey::of(&frame, &[0, 1], None).expect("key").0, k01);
    }

    fn runtime_wrapped(levels: usize, inner: EvalCell) -> EvalCell {
        (0..levels).fold(inner, |c, _| EvalCell::List(vec![c]))
    }

    fn stored_wrapped(levels: usize) -> Value {
        (0..levels).fold(Value::Int(1), |x, _| Value::List(vec![x]))
    }

    fn map_wrapped(levels: usize) -> EvalCell {
        (0..levels).fold(v(Value::Int(1)), |c, _| {
            EvalCell::Map(BTreeMap::from([("k".to_owned(), c)]))
        })
    }

    fn stored_map_wrapped(levels: usize) -> Value {
        (0..levels).fold(Value::Int(1), |x, _| {
            Value::Map(BTreeMap::from([("k".to_owned(), x)]))
        })
    }

    fn refused(c: EvalCell) {
        let err = try_key(&[c]).expect_err("too deep");
        assert!(
            matches!(err, TraverseError::Cap("max_result_nesting_depth")),
            "{err:?}"
        );
    }

    #[test]
    fn nesting_is_bounded_at_64() {
        let one = || v(Value::Int(1));
        let empty = || EvalCell::List(Vec::new());
        try_key(&[runtime_wrapped(64, one())]).expect("64 runtime");
        refused(runtime_wrapped(65, one()));
        try_key(&[v(stored_wrapped(64))]).expect("64 stored");
        refused(v(stored_wrapped(65)));
        try_key(&[runtime_wrapped(32, v(stored_wrapped(32)))]).expect("64 mixed");
        refused(runtime_wrapped(32, v(stored_wrapped(33))));
        try_key(&[map_wrapped(64)]).expect("64 maps");
        refused(map_wrapped(65));
        try_key(&[v(stored_map_wrapped(64))]).expect("64 stored maps");
        refused(v(stored_map_wrapped(65)));
        // An empty list at depth 64 has no child to visit.
        try_key(&[runtime_wrapped(64, empty())]).expect("empty at 64");
        refused(runtime_wrapped(65, empty()));
    }

    #[test]
    fn the_measure_is_exact_and_representation_free() {
        let cell = size_of::<KeyCell>();
        let cells = [
            v(Value::Str("abc".into())),
            EvalCell::List(vec![v(Value::Int(1)), v(Value::Str("de".into()))]),
            EvalCell::Map(BTreeMap::from([(
                "k".to_owned(),
                EvalCell::NodeRef(NodeId(1)),
            )])),
            path(&[1, 2], &[5]),
            EvalCell::Empty,
        ];
        let (_, bytes) = try_key(&cells).expect("key");
        let expected = 5 * cell
            + 3
            + (2 * cell + 2)
            + (size_of::<String>() + 1 + cell)
            + (2 * size_of::<NodeId>() + size_of::<EdgeId>());
        assert_eq!(bytes, expected);

        let stored = v(Value::List(vec![Value::Int(1), Value::Str("xy".into())]));
        let runtime = EvalCell::List(vec![v(Value::Int(1)), v(Value::Str("xy".into()))]);
        assert_eq!(
            try_key(&[stored]).expect("key").1,
            try_key(&[runtime]).expect("key").1
        );

        let stored = v(Value::Map(BTreeMap::from([
            ("a".to_owned(), Value::Str("xyz".into())),
            ("bc".to_owned(), Value::Int(1)),
        ])));
        let runtime = EvalCell::Map(BTreeMap::from([
            ("a".to_owned(), v(Value::Str("xyz".into()))),
            ("bc".to_owned(), v(Value::Int(1))),
        ]));
        let map_bytes = cell + 2 * (size_of::<String>() + cell) + 3 + 3;
        assert_eq!(try_key(&[stored]).expect("key").1, map_bytes);
        assert_eq!(try_key(&[runtime]).expect("key").1, map_bytes);
    }
}
