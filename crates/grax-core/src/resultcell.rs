//! The recursive [`ResultCell`] result type and entity identity/ordering (P0A
//! `resultcell-semantics.md`). Ordering is total across every variant:
//! `Bool < Number < String < Bytes < List < Map < Node < Edge < Path < Null`
//! (Null is the single global maximum). A stored `Value::List`/`Map` and a runtime
//! `ResultCell::List`/`Map` with equivalent contents compare/group/sort **equal** (ADR-034).

use crate::cmp::{self, Trilean};
use crate::ids::{DatabaseId, EdgeId, LabelId, NodeId, PropKeyId, RelTypeId};
use crate::resource::{MemoryOwner, Reservation};
use crate::value::Value;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::mem::size_of;

/// A property map keyed by interned property-key id.
pub type PropMap = BTreeMap<PropKeyId, Value>;

/// A hydrated node (id + labels + properties + lineage).
#[derive(Clone, Debug)]
pub struct NodeSnapshot {
    pub db: DatabaseId,
    pub id: NodeId,
    pub labels: Vec<LabelId>,
    pub props: PropMap,
}

/// A hydrated edge (id + type + endpoints + properties + lineage).
#[derive(Clone, Debug)]
pub struct EdgeSnapshot {
    pub db: DatabaseId,
    pub id: EdgeId,
    pub ty: RelTypeId,
    pub src: NodeId,
    pub dst: NodeId,
    pub props: PropMap,
}

/// A hydrated path: the alternating node/edge sequence (`k` edges ⇒ `k+1` nodes).
#[derive(Clone, Debug)]
pub struct PathSnapshot {
    pub db: DatabaseId,
    pub nodes: Vec<NodeId>,
    pub edges: Vec<EdgeId>,
}

impl NodeSnapshot {
    /// Entity identity: same lineage and id.
    pub fn same_entity(&self, other: &NodeSnapshot) -> bool {
        self.db == other.db && self.id == other.id
    }
}
impl EdgeSnapshot {
    pub fn same_entity(&self, other: &EdgeSnapshot) -> bool {
        self.db == other.db && self.id == other.id
    }
}
impl PathSnapshot {
    /// Structural identity: same lineage and the same ordered step sequence.
    pub fn same_entity(&self, other: &PathSnapshot) -> bool {
        self.db == other.db && self.nodes == other.nodes && self.edges == other.edges
    }
}

/// A runtime/result value. Recursive: `List`/`Map` may hold entities (e.g. `collect(node)`).
#[derive(Clone, Debug)]
pub enum ResultCell {
    Value(Value),
    Node(NodeSnapshot),
    Edge(EdgeSnapshot),
    Path(PathSnapshot),
    List(Vec<ResultCell>),
    Map(BTreeMap<String, ResultCell>),
}

impl From<Value> for ResultCell {
    fn from(v: Value) -> Self {
        ResultCell::Value(v)
    }
}

impl ResultCell {
    /// 3-valued predicate equality (identity for entities; normalized for containers).
    pub fn pred_eq(&self, other: &ResultCell) -> Trilean {
        pred_eq_elem(Elem::Cell(self), Elem::Cell(other))
    }

    /// Total order across all variants (Null is the global maximum).
    pub fn total_cmp(&self, other: &ResultCell) -> Ordering {
        cmp_elem(Elem::Cell(self), Elem::Cell(other))
    }

    /// Grouping equality — coincides with total-order `Eq` everywhere.
    pub fn group_eq(&self, other: &ResultCell) -> bool {
        self.total_cmp(other) == Ordering::Equal
    }
}

// --------------------------------------------------------------------------------------------
// `RowBatch` (Phase 5 Slice 06a, ADR-014/027/033/044/058): one core-owned recursive
// accounted-byte model for fully owned result rows, and the checked, non-cloneable carrier that
// retains a matching `MemoryOwner::OutputChannel` charge until host consumption or drop.
// --------------------------------------------------------------------------------------------

/// A fully owned, non-cloneable batch of hydrated result rows plus the [`Reservation`] charged
/// against [`MemoryOwner::OutputChannel`] for their accounted bytes (ADR-014/027/033/044/058,
/// Phase 5 Slice 06a).
///
/// `RowBatch` has no lifetime parameter: it owns every row and holds no `ReadTxn`/`WriteTxn`,
/// read product, snapshot lease, topology/catalog view, cursor, guard, or trait object, and no
/// `ResultCell` it stores can borrow anything. It is therefore `Send + 'static`.
///
/// [`RowBatch::from_reserved_rows`] is the only constructor and it is **checked**: it recomputes
/// [`RowBatch::accounted_bytes_for`] and accepts the reservation only if its owner is exactly
/// [`MemoryOwner::OutputChannel`] and its byte count exactly equals that recomputed value. A
/// mismatched owner, an undercharge, or an overcharge is a programmer invariant violation and
/// panics with a distinct fixed message before a batch is constructed; the rejected rows and
/// reservation then unwind/drop normally — nothing is leaked, forgotten, duplicated, or manually
/// released.
///
/// A live batch exposes only shared access ([`RowBatch::rows`], [`RowBatch::reserved_bytes`]); its
/// rows, cells, and reservation cannot be mutated or grown after construction, so its charge can
/// never go stale. `RowBatch` does not implement (and must never derive) `Clone` — moving it moves
/// the one retained reservation, never duplicating or releasing the charge early. Ordinary drop
/// releases the charge through [`Reservation`]'s existing `Drop`. [`RowBatch::into_rows`] is the
/// Phase 5 embedding-host boundary: it releases the engine-owned output charge (host-retained
/// results are explicitly outside the engine ceiling, ADR-058) and then returns the still-valid
/// owned rows.
///
/// This slice does not reserve memory before rows are created; it only validates the charge on
/// already-owned rows. Reserve-before-hydrate for `EvalCell`/snapshot-backed payloads without
/// allocating is Slice 06b, which uses this checked constructor as its postcondition.
///
/// ```compile_fail
/// # use grax_core::{MemoryGovernor, MemoryOwner, RowBatch};
/// let governor = MemoryGovernor::new(1024);
/// let reservation = governor.try_reserve(MemoryOwner::OutputChannel, 0).unwrap();
/// let batch = RowBatch::from_reserved_rows(Vec::new(), reservation);
/// let _copy = batch.clone(); // `RowBatch` has no `Clone`: this must fail to compile.
/// ```
pub struct RowBatch {
    rows: Vec<Vec<ResultCell>>,
    reservation: Reservation,
}

impl RowBatch {
    /// The one authoritative, deterministic, nonallocating, saturating-`usize` measure of the
    /// accounted bytes owned by `rows`. Uses only logical lengths and `size_of` of core types —
    /// never `Vec`/`String`/`BTreeMap` spare capacity or allocator-private bookkeeping — so a
    /// caller can compute the identical value before the owned containers exist (Slice 06b).
    ///
    /// **Included**, recursively:
    /// - one row-slot cost (`size_of::<Vec<ResultCell>>()`) per outer row;
    /// - one [`ResultCell`] slot cost (`size_of::<ResultCell>()`) per row entry;
    /// - the logical byte length of every `Value::Str`/`Value::Bytes` payload;
    /// - `Value::List` element-slot costs (`size_of::<Value>()`) and their recursive nested
    ///   payloads; a string-keyed `Value::Map` entry charges one `String` key-slot cost
    ///   (`size_of::<String>()`), the key's logical byte length, one value-slot cost
    ///   (`size_of::<Value>()`), and the value's own recursive nested payload;
    /// - `ResultCell::List` element-slot costs (`size_of::<ResultCell>()`) and their recursive
    ///   nested payloads; a string-keyed `ResultCell::Map` entry charges one `String` key-slot
    ///   cost (`size_of::<String>()`), the key's logical byte length, one cell-slot cost
    ///   (`size_of::<ResultCell>()`), and the value's own recursive nested payload;
    /// - [`NodeSnapshot`] label-slot costs (`size_of::<LabelId>()`) and recursive property
    ///   key/value costs (`size_of::<PropKeyId>()` + `size_of::<Value>()` + the value's own
    ///   recursive payload);
    /// - [`EdgeSnapshot`] recursive property key/value costs (as above, with no label slots); and
    /// - [`PathSnapshot`] node-id (`size_of::<NodeId>()`) and edge-id (`size_of::<EdgeId>()`) slot
    ///   costs.
    ///
    /// **Excluded** — this is Grax's documented accounted-owned-byte model, not a claim to
    /// intercept every allocator/RSS byte (ADR-027):
    /// - `Vec`/`String`/`BTreeMap` allocator overhead, alignment padding, or spare capacity beyond
    ///   logical length;
    /// - B-tree internal node/branching overhead for `PropMap`/`ResultCell::Map`/`Value::Map`;
    /// - the fixed inline scalar fields of [`NodeSnapshot`]/[`EdgeSnapshot`]/[`PathSnapshot`]
    ///   (`db`, `id`, `ty`, `src`, `dst`) — already covered by the enclosing `ResultCell` slot cost
    ///   above, since they are inline fields, not separate heap allocations; and
    /// - process/thread/global allocator metadata, fragmentation, or RSS.
    pub fn accounted_bytes_for(rows: &[Vec<ResultCell>]) -> usize {
        let mut total = rows.len().saturating_mul(size_of::<Vec<ResultCell>>());
        for row in rows {
            total = total.saturating_add(row.len().saturating_mul(size_of::<ResultCell>()));
            for cell in row {
                total = total.saturating_add(result_cell_extra_bytes(cell));
            }
        }
        total
    }

    /// Construct a batch from already-owned rows and a reservation that must already hold exactly
    /// [`RowBatch::accounted_bytes_for`] bytes under [`MemoryOwner::OutputChannel`].
    ///
    /// # Panics
    ///
    /// Panics with a distinct, fixed, non-secret message — before constructing a batch — if:
    /// - `reservation.owner()` is not [`MemoryOwner::OutputChannel`];
    /// - `reservation.bytes()` is less than `accounted_bytes_for(&rows)` (undercharge); or
    /// - `reservation.bytes()` is greater than `accounted_bytes_for(&rows)` (overcharge).
    ///
    /// Each of these is a programmer invariant violation, not a runtime condition a caller should
    /// recover from; the rejected `rows` and `reservation` unwind/drop normally.
    pub fn from_reserved_rows(rows: Vec<Vec<ResultCell>>, reservation: Reservation) -> Self {
        assert_eq!(
            reservation.owner(),
            MemoryOwner::OutputChannel,
            "RowBatch::from_reserved_rows: wrong reservation owner (must be MemoryOwner::OutputChannel)"
        );
        let accounted = Self::accounted_bytes_for(&rows);
        let charged = reservation.bytes();
        assert!(
            charged >= accounted,
            "RowBatch::from_reserved_rows: reservation undercharges accounted_bytes_for(&rows)"
        );
        assert!(
            charged <= accounted,
            "RowBatch::from_reserved_rows: reservation overcharges accounted_bytes_for(&rows)"
        );
        RowBatch { rows, reservation }
    }

    /// Shared read-only access to the owned rows.
    pub fn rows(&self) -> &[Vec<ResultCell>] {
        &self.rows
    }

    /// The retained reservation's actual charged byte count — never a second cached count.
    pub fn reserved_bytes(&self) -> usize {
        self.reservation.bytes()
    }

    /// Release the engine-owned output charge, then hand the owned rows to the embedding host.
    pub fn into_rows(self) -> Vec<Vec<ResultCell>> {
        let RowBatch { rows, reservation } = self;
        drop(reservation);
        rows
    }
}

/// The recursive "extra bytes" a [`Value`] contributes under [`RowBatch::accounted_bytes_for`] —
/// i.e. its heap-backed payload beyond the inline slot the enclosing container already charges.
/// Scalars (`Null`/`Bool`/`Int`/`Float`) contribute `0`; `Str`/`Bytes` contribute their logical
/// byte length; `List`/`Map` contribute per-element/-entry `size_of::<Value>()` slot costs (a
/// string-keyed `Map` also charges the key slot + key length) plus each element/value's own
/// recursive payload. `pub` since Slice 06b (`grax-traverse`) sizes an already-owned `Value` with
/// this exact formula rather than duplicating it; visibility-only, the logic is unchanged from 06a.
pub fn value_extra_bytes(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) | Value::Int(_) | Value::Float(_) => 0,
        Value::Str(s) => s.len(),
        Value::Bytes(b) => b.len(),
        Value::List(items) => {
            let mut total = items.len().saturating_mul(size_of::<Value>());
            for item in items {
                total = total.saturating_add(value_extra_bytes(item));
            }
            total
        }
        Value::Map(map) => {
            let mut total = 0usize;
            for (key, val) in map {
                total = total
                    .saturating_add(size_of::<String>())
                    .saturating_add(key.len())
                    .saturating_add(size_of::<Value>())
                    .saturating_add(value_extra_bytes(val));
            }
            total
        }
    }
}

/// The recursive "extra bytes" a [`PropMap`] contributes under [`RowBatch::accounted_bytes_for`]:
/// per entry, one interned-key slot (`size_of::<PropKeyId>()`), one value slot
/// (`size_of::<Value>()`), and the value's own [`value_extra_bytes`] payload — no key length, since
/// property keys are interned ids, not strings. `pub` alongside [`value_extra_bytes`] since Slice
/// 06b (visibility-only; logic unchanged from 06a).
pub fn prop_map_extra_bytes(props: &PropMap) -> usize {
    let mut total = 0usize;
    for value in props.values() {
        total = total
            .saturating_add(size_of::<PropKeyId>())
            .saturating_add(size_of::<Value>())
            .saturating_add(value_extra_bytes(value));
    }
    total
}

fn result_cell_extra_bytes(cell: &ResultCell) -> usize {
    match cell {
        ResultCell::Value(v) => value_extra_bytes(v),
        ResultCell::Node(n) => n
            .labels
            .len()
            .saturating_mul(size_of::<LabelId>())
            .saturating_add(prop_map_extra_bytes(&n.props)),
        ResultCell::Edge(e) => prop_map_extra_bytes(&e.props),
        ResultCell::Path(p) => p
            .nodes
            .len()
            .saturating_mul(size_of::<NodeId>())
            .saturating_add(p.edges.len().saturating_mul(size_of::<EdgeId>())),
        ResultCell::List(items) => {
            let mut total = items.len().saturating_mul(size_of::<ResultCell>());
            for item in items {
                total = total.saturating_add(result_cell_extra_bytes(item));
            }
            total
        }
        ResultCell::Map(map) => {
            let mut total = 0usize;
            for (key, val) in map {
                total = total
                    .saturating_add(size_of::<String>())
                    .saturating_add(key.len())
                    .saturating_add(size_of::<ResultCell>())
                    .saturating_add(result_cell_extra_bytes(val));
            }
            total
        }
    }
}

// --------------------------------------------------------------------------------------------
// Normalization view: a stored `Value::List/Map` and a runtime `ResultCell::List/Map` are
// compared identically. `Elem` lets us walk both without allocating (ADR-034).
// --------------------------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Elem<'a> {
    Cell(&'a ResultCell),
    Val(&'a Value),
}

/// Lower `ResultCell::Value(v)` to the underlying `Value` so scalars/containers normalize.
fn lower(e: Elem<'_>) -> Elem<'_> {
    match e {
        Elem::Cell(ResultCell::Value(v)) => Elem::Val(v),
        other => other,
    }
}

/// Global variant rank. `Null` = 9 (max); entities sit between `Map` (5) and `Null`.
fn rank(e: Elem<'_>) -> u8 {
    match e {
        Elem::Val(Value::Null) => 9,
        Elem::Val(v) => v.tag_rank(), // Bool0 Num1 Str2 Bytes3 List4 Map5
        Elem::Cell(c) => match c {
            ResultCell::Value(_) => unreachable!("lowered before ranking"),
            ResultCell::List(_) => 4,
            ResultCell::Map(_) => 5,
            ResultCell::Node(_) => 6,
            ResultCell::Edge(_) => 7,
            ResultCell::Path(_) => 8,
        },
    }
}

fn as_val<'a>(e: Elem<'a>) -> &'a Value {
    match e {
        Elem::Val(v) => v,
        _ => unreachable!("scalar rank implies Elem::Val"),
    }
}
fn as_cell<'a>(e: Elem<'a>) -> &'a ResultCell {
    match e {
        Elem::Cell(c) => c,
        _ => unreachable!("entity rank implies Elem::Cell"),
    }
}

fn list_len(e: Elem<'_>) -> usize {
    match e {
        Elem::Val(Value::List(vs)) => vs.len(),
        Elem::Cell(ResultCell::List(cs)) => cs.len(),
        _ => unreachable!(),
    }
}
fn list_at(e: Elem<'_>, i: usize) -> Elem<'_> {
    match e {
        Elem::Val(Value::List(vs)) => Elem::Val(&vs[i]),
        Elem::Cell(ResultCell::List(cs)) => Elem::Cell(&cs[i]),
        _ => unreachable!(),
    }
}
fn map_pairs<'a>(e: Elem<'a>) -> Vec<(&'a str, Elem<'a>)> {
    match e {
        Elem::Val(Value::Map(m)) => m.iter().map(|(k, v)| (k.as_str(), Elem::Val(v))).collect(),
        Elem::Cell(ResultCell::Map(m)) => {
            m.iter().map(|(k, v)| (k.as_str(), Elem::Cell(v))).collect()
        }
        _ => unreachable!(),
    }
}

fn cmp_elem(a: Elem<'_>, b: Elem<'_>) -> Ordering {
    let (a, b) = (lower(a), lower(b));
    let (ra, rb) = (rank(a), rank(b));
    if ra != rb {
        return ra.cmp(&rb);
    }
    match ra {
        9 => Ordering::Equal, // Null == Null
        0..=3 => cmp::total_cmp(as_val(a), as_val(b)),
        4 => {
            let (la, lb) = (list_len(a), list_len(b));
            for i in 0..la.min(lb) {
                match cmp_elem(list_at(a, i), list_at(b, i)) {
                    Ordering::Equal => {}
                    ord => return ord,
                }
            }
            la.cmp(&lb)
        }
        5 => {
            let (pa, pb) = (map_pairs(a), map_pairs(b));
            for ((ka, va), (kb, vb)) in pa.iter().zip(pb.iter()) {
                match ka.as_bytes().cmp(kb.as_bytes()) {
                    Ordering::Equal => {}
                    ord => return ord,
                }
                match cmp_elem(*va, *vb) {
                    Ordering::Equal => {}
                    ord => return ord,
                }
            }
            pa.len().cmp(&pb.len())
        }
        6 => match (as_cell(a), as_cell(b)) {
            (ResultCell::Node(x), ResultCell::Node(y)) => x.db.cmp(&y.db).then(x.id.cmp(&y.id)),
            _ => unreachable!(),
        },
        7 => match (as_cell(a), as_cell(b)) {
            (ResultCell::Edge(x), ResultCell::Edge(y)) => x.db.cmp(&y.db).then(x.id.cmp(&y.id)),
            _ => unreachable!(),
        },
        8 => match (as_cell(a), as_cell(b)) {
            (ResultCell::Path(x), ResultCell::Path(y)) => {
                x.db.cmp(&y.db)
                    .then_with(|| x.nodes.cmp(&y.nodes))
                    .then_with(|| x.edges.cmp(&y.edges))
            }
            _ => unreachable!(),
        },
        _ => unreachable!(),
    }
}

fn pred_eq_elem(a: Elem<'_>, b: Elem<'_>) -> Trilean {
    let (a, b) = (lower(a), lower(b));
    // NULL operand => Unknown (checked before rank divergence)
    if matches!(a, Elem::Val(Value::Null)) || matches!(b, Elem::Val(Value::Null)) {
        return Trilean::Unknown;
    }
    let (ra, rb) = (rank(a), rank(b));
    if ra != rb {
        return Trilean::False; // definite type mismatch (entities vs scalars included)
    }
    match ra {
        0..=3 => cmp::pred_eq(as_val(a), as_val(b)),
        4 => {
            let (la, lb) = (list_len(a), list_len(b));
            if la != lb {
                return Trilean::False;
            }
            let mut any_unknown = false;
            for i in 0..la {
                match pred_eq_elem(list_at(a, i), list_at(b, i)) {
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
        5 => {
            let (pa, pb) = (map_pairs(a), map_pairs(b));
            if pa.len() != pb.len() {
                return Trilean::False;
            }
            let mut any_unknown = false;
            for ((ka, va), (kb, vb)) in pa.iter().zip(pb.iter()) {
                if ka != kb {
                    return Trilean::False;
                }
                match pred_eq_elem(*va, *vb) {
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
        6..=8 => {
            // entity identity is definite
            if cmp_elem(a, b) == Ordering::Equal {
                Trilean::True
            } else {
                Trilean::False
            }
        }
        _ => unreachable!(),
    }
}

#[cfg(test)]
mod phase5_tests {
    use super::*;

    fn db(n: u128) -> DatabaseId {
        DatabaseId(n)
    }
    fn node(d: u128, id: u64) -> ResultCell {
        ResultCell::Node(NodeSnapshot {
            db: db(d),
            id: NodeId(id),
            labels: vec![],
            props: PropMap::new(),
        })
    }

    #[test]
    fn entity_identity_and_lineage() {
        assert_eq!(node(1, 1).pred_eq(&node(1, 1)), Trilean::True);
        assert_eq!(node(1, 1).pred_eq(&node(1, 2)), Trilean::False);
        // cross-lineage: same id, different UUID => not equal, but still ordered
        assert_eq!(node(1, 1).pred_eq(&node(2, 1)), Trilean::False);
        assert_eq!(node(1, 1).total_cmp(&node(2, 1)), Ordering::Less); // UUID leads
                                                                       // NULL operand => Unknown
        assert_eq!(
            node(1, 1).pred_eq(&ResultCell::Value(Value::Null)),
            Trilean::Unknown
        );
    }

    #[test]
    fn null_is_global_maximum_over_entities() {
        let null = ResultCell::Value(Value::Null);
        assert_eq!(null.total_cmp(&node(1, 1)), Ordering::Greater);
        assert_eq!(
            ResultCell::Value(Value::Int(0)).total_cmp(&node(1, 1)),
            Ordering::Less
        );
    }

    #[test]
    fn node_edge_path_category_order() {
        let n = node(9, 1);
        let e = ResultCell::Edge(EdgeSnapshot {
            db: db(1),
            id: EdgeId(1),
            ty: RelTypeId(0),
            src: NodeId(0),
            dst: NodeId(0),
            props: PropMap::new(),
        });
        // category tag dominates UUID: Node(db=9) < Edge(db=1)
        assert_eq!(n.total_cmp(&e), Ordering::Less);
    }

    #[test]
    fn stored_list_equals_runtime_list_normalization() {
        let stored = ResultCell::Value(Value::List(vec![Value::Int(1), Value::Int(2)]));
        let runtime = ResultCell::List(vec![
            ResultCell::Value(Value::Int(1)),
            ResultCell::Value(Value::Float(2.0)), // 2 == 2.0
        ]);
        assert_eq!(stored.total_cmp(&runtime), Ordering::Equal);
        assert_eq!(stored.pred_eq(&runtime), Trilean::True);
        assert!(stored.group_eq(&runtime));
    }

    #[test]
    fn collect_node_shape_holds_entities() {
        // `collect(n)` where n is a node: a List holding entities must be representable.
        let list = ResultCell::List(vec![node(1, 1), node(1, 2)]);
        let mut m = BTreeMap::new();
        m.insert("k".to_string(), node(1, 3));
        let map = ResultCell::Map(m);
        assert_eq!(list.total_cmp(&list), Ordering::Equal);
        assert_eq!(map.total_cmp(&map), Ordering::Equal);
    }
}
