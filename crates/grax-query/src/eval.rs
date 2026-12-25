//! The P4 expression evaluator. Evaluates a bound [`Expr`] against one
//! traversal row (a [`grax_traverse::Frame`]) plus the read snapshot,
//! producing a [`grax_traverse::EvalCell`] — the same identity-ref-based cell
//! the frame slots hold, so a bare entity variable stays a
//! `NodeRef`/`EdgeRef` (hydrated only later, by `MaterializeResults`) and
//! only computed scalars become `Value`s.
//!
//! **Three regimes, one source of truth (`grax_core::cmp`, ADR-016/P0A):** predicate equality is
//! 3-valued ([`Trilean`]); ordering comparisons reuse the total order but re-impose the predicate
//! `NULL`/`NaN`/mixed-type rules on top (a total order has no `NULL`, but `WHERE a < b` must yield
//! `NULL` when either side is null or incomparable). Grouping/`ORDER BY`'s use of the total order is
//! slice 14's, not here.
//!
//! **Deliberately total** (the executor's `Filter`/`Project` closures need a `Result<_,
//! TraverseError>`, and a query must never *panic* on a type mismatch): every type error, missing
//! property, unknown-but-referenced name, integer div/mod-by-zero, or integer arithmetic overflow
//! evaluates to `NULL` rather than erroring (a *float* div/mod-by-zero follows IEEE — `1.0/0.0` is
//! `+Inf`, `1.0 % 0.0` is `NaN` — still total, and both propagate as a definite non-match in
//! comparisons). The only `Err` this module surfaces is a genuine [`grax_storage`] read failure
//! while hydrating a referenced entity (never conflated with not-found: a missing node ref is a
//! dangling-reference bug, surfaced as such). Parameters are pre-validated by the executor before
//! any row is pulled, so a `$name` miss here is treated as `NULL` defensively, not as a
//! user-visible error.

use std::collections::BTreeMap;
use std::collections::HashMap;

use grax_core::cmp::{self, Trilean};
use grax_core::{DatabaseId, NodeId, PropKeyId, Value};
use grax_storage::{Catalog, QueryReadProduct, RefCatalog};
use grax_traverse::{EvalCell, Frame, TraverseError};

use crate::ast::{BinaryOp, Expr, ExprKind, UnaryOp};
use crate::bind::Slot;

/// Everything the evaluator reads besides the per-row [`Frame`]: the read snapshot (entity
/// hydration for property/label/function access), the [`Catalog`] (name↔id de-interning for
/// `.key`/`labels`/`type`/`keys`/`properties` and label tests), the parameter map, the segment's
/// variable→slot scope, and the database lineage stamp. Borrowed for the whole drive.
pub struct EvalCtx<'a, R: QueryReadProduct> {
    pub view: &'a R,
    pub catalog: &'a dyn Catalog,
    pub params: &'a HashMap<String, Value>,
    pub scope: &'a BTreeMap<String, Slot>,
    pub db: DatabaseId,
}

/// Evaluate `expr` against `frame`, producing an [`EvalCell`]. See the module doc for totality.
pub fn eval<R: QueryReadProduct>(
    expr: &Expr,
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    match &expr.kind {
        ExprKind::Literal(v) => Ok(EvalCell::Value(v.clone())),
        ExprKind::Parameter(name) => Ok(EvalCell::Value(
            ctx.params.get(name).cloned().unwrap_or(Value::Null),
        )),
        ExprKind::Variable(name) => match ctx.scope.get(name) {
            Some(slot) => Ok(frame.get(slot.0).clone()),
            None => Ok(null()),
        },
        ExprKind::PropertyAccess(base, key) => {
            // Fast path for the `var.key` shape. Evaluating `base` the general way returns an
            // *owned* cell, which for a bound variable means deep-cloning whatever it holds --
            // and for an `UNWIND $rows AS r` row that is the entire row map -- only to read one
            // key out of the copy and drop the rest. A statement touching P properties of the
            // same row therefore cloned the whole row P times: O(P^2) per row. Borrowing the
            // frame slot instead makes it O(P). Equivalent by construction rather than by
            // argument: this hands `read_property` the very cell the general path would have
            // handed it a clone of, and `read_property` only ever reads its base. An
            // out-of-scope name resolves to the same `NULL` cell the `Variable` arm above
            // yields, so it too reaches `read_property`'s catch-all arm exactly as before.
            if let ExprKind::Variable(name) = &base.kind {
                let cell = ctx.scope.get(name).map_or(&NULL_CELL, |s| frame.get(s.0));
                return read_property(cell, key, ctx);
            }
            let base = eval(base, frame, ctx)?;
            read_property(&base, key, ctx)
        }
        ExprKind::LabelTest(base, labels) => {
            let base = eval(base, frame, ctx)?;
            eval_label_test(&base, labels, ctx)
        }
        ExprKind::ListLiteral(items) => {
            let mut cells = Vec::with_capacity(items.len());
            for it in items {
                cells.push(eval(it, frame, ctx)?);
            }
            let list = EvalCell::List(cells);
            // Each statement part may wrap the last one's value again, and `clone`, comparison
            // and `Drop` recurse over it.
            within_depth(&list, 0)?;
            Ok(list)
        }
        ExprKind::FunctionCall { name, args } => eval_function(name, args, frame, ctx),
        // A bare `*` is only ever `count(*)`'s argument (binder-enforced); reaching the evaluator
        // standalone shouldn't happen, but staying total we treat it as null.
        ExprKind::Wildcard => Ok(null()),
        ExprKind::Unary { op, expr } => eval_unary(*op, expr, frame, ctx),
        ExprKind::Binary { op, lhs, rhs } => eval_binary(*op, lhs, rhs, frame, ctx),
        ExprKind::IsNull { expr, negated } => {
            let v = eval(expr, frame, ctx)?;
            let is_null = is_null_cell(&v);
            Ok(bool_cell(is_null != *negated))
        }
        ExprKind::InList { expr, list } => eval_in_list(expr, list, frame, ctx),
    }
}

/// Evaluate `expr` in boolean (`WHERE`) context, collapsing to a [`Trilean`]: `Bool(true)`→`True`,
/// `Bool(false)`→`False`, `NULL`→`Unknown`, and any non-boolean value→`Unknown` (a non-boolean in
/// predicate position keeps no rows — Cypher would type-error; v1 is lenient and simply drops).
pub fn eval_predicate<R: QueryReadProduct>(
    expr: &Expr,
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<Trilean, TraverseError> {
    Ok(as_trilean(&eval(expr, frame, ctx)?))
}

/// The deepest value an expression may build, counted as a result's nesting is: the outermost
/// cell is depth 0.
const MAX_VALUE_NESTING: usize = 64;

fn within_depth(cell: &EvalCell, depth: usize) -> Result<(), TraverseError> {
    match cell {
        EvalCell::List(items) => items
            .iter()
            .try_for_each(|item| within_depth(item, deeper(depth)?)),
        EvalCell::Map(map) => map
            .values()
            .try_for_each(|item| within_depth(item, deeper(depth)?)),
        EvalCell::Value(value) => value_within_depth(value, depth),
        _ => Ok(()),
    }
}

fn value_within_depth(value: &Value, depth: usize) -> Result<(), TraverseError> {
    match value {
        Value::List(items) => items
            .iter()
            .try_for_each(|item| value_within_depth(item, deeper(depth)?)),
        Value::Map(map) => map
            .values()
            .try_for_each(|item| value_within_depth(item, deeper(depth)?)),
        _ => Ok(()),
    }
}

fn deeper(depth: usize) -> Result<usize, TraverseError> {
    if depth < MAX_VALUE_NESTING {
        Ok(depth + 1)
    } else {
        Err(TraverseError::Cap("max_result_nesting_depth"))
    }
}

// --------------------------------------------------------------------------------------------
// Small cell constructors / inspectors.
// --------------------------------------------------------------------------------------------

/// The `NULL` cell, as a borrowable constant. Lets [`eval`]'s `var.key` fast path route an
/// out-of-scope name through `read_property` on a *borrowed* NULL, matching the general path's
/// behaviour without materializing a cell or duplicating its catch-all. Mirrors
/// `grax_traverse::unwind`'s own `NULL_VALUE` static.
static NULL_CELL: EvalCell = EvalCell::Value(Value::Null);

fn null() -> EvalCell {
    EvalCell::Value(Value::Null)
}
fn bool_cell(b: bool) -> EvalCell {
    EvalCell::Value(Value::Bool(b))
}
fn tri(b: bool) -> Trilean {
    if b {
        Trilean::True
    } else {
        Trilean::False
    }
}
fn is_null_cell(c: &EvalCell) -> bool {
    matches!(c, EvalCell::Value(Value::Null))
}

fn as_trilean(c: &EvalCell) -> Trilean {
    match c {
        EvalCell::Value(Value::Bool(b)) => tri(*b),
        EvalCell::Value(Value::Null) => Trilean::Unknown,
        _ => Trilean::Unknown,
    }
}

fn from_trilean(t: Trilean) -> EvalCell {
    match t {
        Trilean::True => bool_cell(true),
        Trilean::False => bool_cell(false),
        Trilean::Unknown => null(),
    }
}

// --------------------------------------------------------------------------------------------
// Entity hydration + property/label/function access.
// --------------------------------------------------------------------------------------------

/// One property of a hydrated node, or `NULL` if absent (missing ≡ null, ADR-069 / value-semantics
/// §3). `prop` must be an interned id; an un-interned key is definitely absent.
fn read_node_prop<R: QueryReadProduct>(
    id: NodeId,
    prop: PropKeyId,
    ctx: &EvalCtx<'_, R>,
) -> Result<Value, TraverseError> {
    let snap = ctx
        .view
        .node(id, ctx.db)?
        .ok_or(TraverseError::Dangling("node"))?;
    Ok(snap.props.get(&prop).cloned().unwrap_or(Value::Null))
}

/// `base.key` as an expression reads it, for a caller that holds no expression. The name is looked
/// up now, so a property that the running statement wrote for the first time is found.
pub(crate) fn property_of<R: QueryReadProduct>(
    base: &EvalCell,
    key: &str,
    view: &R,
    db: DatabaseId,
) -> Result<EvalCell, TraverseError> {
    let ctx = EvalCtx {
        view,
        catalog: &RefCatalog::new(view),
        params: &HashMap::new(),
        scope: &BTreeMap::new(),
        db,
    };
    read_property(base, key, &ctx)
}

fn read_property<R: QueryReadProduct>(
    base: &EvalCell,
    key: &str,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    // The catalog de-interning lookup stays inside the two branches that can actually use an
    // interned id. It is not free on either path: the execution path's `RefCatalog` deliberately
    // does not consult the shared `DictCache` (ADR-041 snapshot isolation -- see its type doc in
    // `grax_storage::catalog`), so every call is an unconditional durable point read via
    // `dict_id_raw`; `WriteTxn::catalog`'s `StoreCatalog` takes a `DictCache` mutex and falls
    // through to that same durable read on a miss. A map-valued base -- every `UNWIND $rows AS r`
    // row -- reads its own surface-name keys and needs no interned id at all, yet previously paid
    // that lookup once per property access.
    //
    // Both entity branches keep the original lookup-then-hydrate order, so their error precedence
    // is unchanged. A map or non-entity base no longer surfaces a dictionary-read error, which
    // restores this module's own contract (see the module doc above): the only `Err` it surfaces
    // is a storage read failure *while hydrating a referenced entity*, and a map or scalar base
    // hydrates nothing.
    match base {
        // An un-interned key can never be a stored property, so it is definitely absent → NULL.
        EvalCell::NodeRef(id) => {
            let prop = ctx.catalog.propkey_id(key)?;
            match prop {
                Some(pk) => Ok(EvalCell::Value(read_node_prop(*id, pk, ctx)?)),
                None => Ok(null()),
            }
        }
        EvalCell::EdgeRef(e) => {
            let prop = ctx.catalog.propkey_id(key)?;
            let snap = ctx
                .view
                .edge(*e, ctx.db)?
                .ok_or(TraverseError::Dangling("edge"))?;
            Ok(EvalCell::Value(
                prop.and_then(|pk| snap.props.get(&pk).cloned())
                    .unwrap_or(Value::Null),
            ))
        }
        // A map value's `.key` path reads the surface-name key (e.g. `properties(n).name`).
        EvalCell::Value(Value::Map(m)) => {
            Ok(EvalCell::Value(m.get(key).cloned().unwrap_or(Value::Null)))
        }
        EvalCell::Map(m) => Ok(m.get(key).cloned().unwrap_or_else(null)),
        _ => Ok(null()),
    }
}

fn eval_label_test<R: QueryReadProduct>(
    base: &EvalCell,
    labels: &[String],
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    match base {
        EvalCell::Value(Value::Null) => Ok(null()),
        EvalCell::NodeRef(id) => {
            let snap = ctx
                .view
                .node(*id, ctx.db)?
                .ok_or(TraverseError::Dangling("node"))?;
            for name in labels {
                // An un-interned label name cannot be carried by anything → the conjunction fails.
                match ctx.catalog.label_id(name)? {
                    Some(lid) if snap.labels.contains(&lid) => {}
                    _ => return Ok(bool_cell(false)),
                }
            }
            Ok(bool_cell(true))
        }
        _ => Ok(bool_cell(false)),
    }
}

fn eval_function<R: QueryReadProduct>(
    name: &str,
    args: &[Expr],
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    match name {
        "id" => {
            let a = eval1(args, frame, ctx)?;
            Ok(match a {
                Some(EvalCell::NodeRef(n)) => EvalCell::Value(Value::Int(n.get() as i64)),
                Some(EvalCell::EdgeRef(e)) => EvalCell::Value(Value::Int(e.get() as i64)),
                _ => null(),
            })
        }
        "labels" => {
            let a = eval1(args, frame, ctx)?;
            match a {
                Some(EvalCell::NodeRef(n)) => {
                    let snap = ctx
                        .view
                        .node(n, ctx.db)?
                        .ok_or(TraverseError::Dangling("node"))?;
                    let mut out = Vec::with_capacity(snap.labels.len());
                    for l in &snap.labels {
                        if let Some(name) = ctx.catalog.label_name(*l)? {
                            out.push(Value::Str(name));
                        }
                    }
                    Ok(EvalCell::Value(Value::List(out)))
                }
                _ => Ok(null()),
            }
        }
        "type" => {
            let a = eval1(args, frame, ctx)?;
            match a {
                Some(EvalCell::EdgeRef(e)) => {
                    let snap = ctx
                        .view
                        .edge(e, ctx.db)?
                        .ok_or(TraverseError::Dangling("edge"))?;
                    Ok(match ctx.catalog.reltype_name(snap.ty)? {
                        Some(name) => EvalCell::Value(Value::Str(name)),
                        None => null(),
                    })
                }
                _ => Ok(null()),
            }
        }
        "keys" => {
            let a = eval1(args, frame, ctx)?;
            let keys: Vec<PropKeyId> = match &a {
                Some(EvalCell::NodeRef(n)) => ctx
                    .view
                    .node(*n, ctx.db)?
                    .ok_or(TraverseError::Dangling("node"))?
                    .props
                    .keys()
                    .copied()
                    .collect(),
                Some(EvalCell::EdgeRef(e)) => ctx
                    .view
                    .edge(*e, ctx.db)?
                    .ok_or(TraverseError::Dangling("edge"))?
                    .props
                    .keys()
                    .copied()
                    .collect(),
                _ => return Ok(null()),
            };
            let mut out = Vec::with_capacity(keys.len());
            for k in keys {
                if let Some(name) = ctx.catalog.propkey_name(k)? {
                    out.push(Value::Str(name));
                }
            }
            Ok(EvalCell::Value(Value::List(out)))
        }
        "properties" => {
            let a = eval1(args, frame, ctx)?;
            let props = match &a {
                Some(EvalCell::NodeRef(n)) => {
                    ctx.view
                        .node(*n, ctx.db)?
                        .ok_or(TraverseError::Dangling("node"))?
                        .props
                }
                Some(EvalCell::EdgeRef(e)) => {
                    ctx.view
                        .edge(*e, ctx.db)?
                        .ok_or(TraverseError::Dangling("edge"))?
                        .props
                }
                Some(EvalCell::Value(Value::Map(m))) => {
                    return Ok(EvalCell::Value(Value::Map(m.clone())))
                }
                _ => return Ok(null()),
            };
            let mut out = BTreeMap::new();
            for (k, v) in props {
                if let Some(name) = ctx.catalog.propkey_name(k)? {
                    out.insert(name, v);
                }
            }
            Ok(EvalCell::Value(Value::Map(out)))
        }
        "coalesce" => {
            for a in args {
                let c = eval(a, frame, ctx)?;
                if !is_null_cell(&c) {
                    return Ok(c);
                }
            }
            Ok(null())
        }
        // The binder's allow-list only admits the six above; anything else is unreachable, but
        // staying total we return null rather than panicking.
        _ => Ok(null()),
    }
}

/// Evaluate a single-argument function's lone argument, or `None` if the arity is wrong (treated as
/// null upstream, staying total — the binder does not arity-check the scalar functions).
fn eval1<R: QueryReadProduct>(
    args: &[Expr],
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<Option<EvalCell>, TraverseError> {
    match args {
        [only] => Ok(Some(eval(only, frame, ctx)?)),
        _ => Ok(None),
    }
}

// --------------------------------------------------------------------------------------------
// Operators.
// --------------------------------------------------------------------------------------------

fn eval_unary<R: QueryReadProduct>(
    op: UnaryOp,
    expr: &Expr,
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    let v = eval(expr, frame, ctx)?;
    Ok(match op {
        UnaryOp::Not => from_trilean(not3(as_trilean(&v))),
        UnaryOp::Neg => match scalar(&v) {
            Some(Value::Int(i)) => i
                .checked_neg()
                .map(Value::Int)
                .map(EvalCell::Value)
                .unwrap_or_else(null),
            Some(Value::Float(f)) => EvalCell::Value(Value::Float(-f)),
            _ => null(),
        },
    })
}

fn eval_binary<R: QueryReadProduct>(
    op: BinaryOp,
    lhs: &Expr,
    rhs: &Expr,
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    // AND/OR short-circuit in 3-valued logic, so evaluate operands lazily for them.
    match op {
        BinaryOp::And => {
            let a = as_trilean(&eval(lhs, frame, ctx)?);
            if a == Trilean::False {
                return Ok(bool_cell(false)); // False AND anything = False (no need to eval rhs)
            }
            let b = as_trilean(&eval(rhs, frame, ctx)?);
            return Ok(from_trilean(and3(a, b)));
        }
        BinaryOp::Or => {
            let a = as_trilean(&eval(lhs, frame, ctx)?);
            if a == Trilean::True {
                return Ok(bool_cell(true)); // True OR anything = True
            }
            let b = as_trilean(&eval(rhs, frame, ctx)?);
            return Ok(from_trilean(or3(a, b)));
        }
        _ => {}
    }
    let a = eval(lhs, frame, ctx)?;
    let b = eval(rhs, frame, ctx)?;
    Ok(match op {
        BinaryOp::Eq => from_trilean(pred_eq_cell(&a, &b)),
        BinaryOp::Neq => from_trilean(not3(pred_eq_cell(&a, &b))),
        BinaryOp::Lt => from_trilean(order_cmp(&a, &b, |o| o.is_lt())),
        BinaryOp::Lte => from_trilean(order_cmp(&a, &b, |o| o.is_le())),
        BinaryOp::Gt => from_trilean(order_cmp(&a, &b, |o| o.is_gt())),
        BinaryOp::Gte => from_trilean(order_cmp(&a, &b, |o| o.is_ge())),
        BinaryOp::Add => arith_add(&a, &b),
        BinaryOp::Sub => arith_num(&a, &b, |x, y| x.checked_sub(y), |x, y| x - y),
        BinaryOp::Mul => arith_num(&a, &b, |x, y| x.checked_mul(y), |x, y| x * y),
        BinaryOp::Div => arith_num(&a, &b, |x, y| x.checked_div(y), |x, y| x / y),
        BinaryOp::Mod => arith_num(&a, &b, |x, y| x.checked_rem(y), |x, y| x % y),
        BinaryOp::StartsWith => str_test(&a, &b, |h, n| h.starts_with(n)),
        BinaryOp::EndsWith => str_test(&a, &b, |h, n| h.ends_with(n)),
        BinaryOp::Contains => str_test(&a, &b, |h, n| h.contains(n)),
        BinaryOp::And | BinaryOp::Or => unreachable!("handled above"),
    })
}

fn eval_in_list<R: QueryReadProduct>(
    expr: &Expr,
    list: &Expr,
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    let needle = eval(expr, frame, ctx)?;
    let hay = eval(list, frame, ctx)?;
    let items: Vec<EvalCell> = match hay {
        EvalCell::List(cs) => cs,
        EvalCell::Value(Value::List(vs)) => vs.into_iter().map(EvalCell::Value).collect(),
        EvalCell::Value(Value::Null) => return Ok(null()), // `x IN null` → null
        _ => return Ok(bool_cell(false)),                  // non-list right side
    };
    let mut any_unknown = false;
    for it in &items {
        match pred_eq_cell(&needle, it) {
            Trilean::True => return Ok(bool_cell(true)),
            Trilean::Unknown => any_unknown = true,
            Trilean::False => {}
        }
    }
    Ok(if any_unknown {
        null()
    } else {
        bool_cell(false)
    })
}

// --------------------------------------------------------------------------------------------
// 3-valued Kleene logic.
// --------------------------------------------------------------------------------------------

fn not3(t: Trilean) -> Trilean {
    match t {
        Trilean::True => Trilean::False,
        Trilean::False => Trilean::True,
        Trilean::Unknown => Trilean::Unknown,
    }
}
fn and3(a: Trilean, b: Trilean) -> Trilean {
    use Trilean::*;
    match (a, b) {
        (False, _) | (_, False) => False,
        (True, True) => True,
        _ => Unknown,
    }
}
fn or3(a: Trilean, b: Trilean) -> Trilean {
    use Trilean::*;
    match (a, b) {
        (True, _) | (_, True) => True,
        (False, False) => False,
        _ => Unknown,
    }
}

// --------------------------------------------------------------------------------------------
// Comparison over cells (identity for entities, `grax_core::cmp` for values).
// --------------------------------------------------------------------------------------------

fn pred_eq_cell(a: &EvalCell, b: &EvalCell) -> Trilean {
    use EvalCell::*;
    match (a, b) {
        (Value(x), Value(y)) => cmp::pred_eq(x, y), // covers NULL→Unknown, NaN→False, 1==1.0, lists/maps
        // A null operand against a non-value (entity/container) is still Unknown.
        (Value(grax_core::Value::Null), _) | (_, Value(grax_core::Value::Null)) => Trilean::Unknown,
        (NodeRef(x), NodeRef(y)) => tri(x == y),
        (EdgeRef(x), EdgeRef(y)) => tri(x == y),
        (
            PathRef {
                nodes: n1,
                edges: e1,
            },
            PathRef {
                nodes: n2,
                edges: e2,
            },
        ) => tri(n1 == n2 && e1 == e2),
        // Runtime containers (may hold refs). Compare element-wise, lifting a stored `Value` side.
        (List(_), List(_))
        | (List(_), Value(grax_core::Value::List(_)))
        | (Value(grax_core::Value::List(_)), List(_)) => list_pred_eq(a, b),
        (Map(_), Map(_))
        | (Map(_), Value(grax_core::Value::Map(_)))
        | (Value(grax_core::Value::Map(_)), Map(_)) => map_pred_eq(a, b),
        // entity vs scalar, node vs edge, ref vs container, etc. — definite type mismatch.
        _ => Trilean::False,
    }
}

/// Borrow the elements of a list-shaped cell (runtime `List` or stored `Value::List`) as cells,
/// lifting the stored side into transient `EvalCell::Value`s.
fn list_pred_eq(a: &EvalCell, b: &EvalCell) -> Trilean {
    let xs = list_cells(a);
    let ys = list_cells(b);
    if xs.len() != ys.len() {
        return Trilean::False;
    }
    let mut any_unknown = false;
    for (x, y) in xs.iter().zip(ys.iter()) {
        match pred_eq_cell(x, y) {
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

fn map_pred_eq(a: &EvalCell, b: &EvalCell) -> Trilean {
    let xs = map_cells(a);
    let ys = map_cells(b);
    if xs.len() != ys.len() {
        return Trilean::False;
    }
    let mut any_unknown = false;
    for (k, x) in &xs {
        match ys.get(k) {
            None => return Trilean::False,
            Some(y) => match pred_eq_cell(x, y) {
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

fn list_cells(c: &EvalCell) -> Vec<EvalCell> {
    match c {
        EvalCell::List(cs) => cs.clone(),
        EvalCell::Value(Value::List(vs)) => vs.iter().cloned().map(EvalCell::Value).collect(),
        _ => Vec::new(),
    }
}
fn map_cells(c: &EvalCell) -> BTreeMap<String, EvalCell> {
    match c {
        EvalCell::Map(m) => m.clone(),
        EvalCell::Value(Value::Map(m)) => m
            .iter()
            .map(|(k, v)| (k.clone(), EvalCell::Value(v.clone())))
            .collect(),
        _ => BTreeMap::new(),
    }
}

/// 3-valued ordering comparison (`<`/`<=`/`>`/`>=`): `NULL` operand → `Unknown`; any `NaN` operand →
/// definite `False` (IEEE, matching predicate equality's `NaN` rule); numbers compare by exact real
/// value and strings by bytes (reusing the total order, valid because both operands are the same
/// comparable kind); every other combination (entities, mixed types, containers) → `Unknown` (Cypher
/// returns `NULL` for an order comparison it cannot make).
fn order_cmp(a: &EvalCell, b: &EvalCell, keep: impl Fn(std::cmp::Ordering) -> bool) -> Trilean {
    let (x, y) = match (scalar(a), scalar(b)) {
        (Some(x), Some(y)) => (x, y),
        _ => return Trilean::Unknown,
    };
    if matches!(x, Value::Null) || matches!(y, Value::Null) {
        return Trilean::Unknown;
    }
    let x_num = matches!(x, Value::Int(_) | Value::Float(_));
    let y_num = matches!(y, Value::Int(_) | Value::Float(_));
    if x_num && y_num {
        if is_nan(x) || is_nan(y) {
            return Trilean::False;
        }
        return tri(keep(cmp::total_cmp(x, y)));
    }
    match (x, y) {
        (Value::Str(_), Value::Str(_)) => tri(keep(cmp::total_cmp(x, y))),
        _ => Trilean::Unknown, // mixed / non-ordered types
    }
}

fn is_nan(v: &Value) -> bool {
    matches!(v, Value::Float(f) if f.is_nan())
}

/// The underlying scalar/stored `Value` of a cell, if it is one (entities/refs → `None`).
fn scalar(c: &EvalCell) -> Option<&Value> {
    match c {
        EvalCell::Value(v) => Some(v),
        _ => None,
    }
}

// --------------------------------------------------------------------------------------------
// Arithmetic (numeric with exact Int/Float promotion; `+` also concatenates strings).
// --------------------------------------------------------------------------------------------

/// `+`: numeric addition (exact `Int` while both sides are `Int`, else `Float`), **or** string
/// concatenation if either side is a string (Cypher's overloaded `+`). Any other combination, or a
/// `NULL` operand, or `Int` overflow → `NULL`.
fn arith_add(a: &EvalCell, b: &EvalCell) -> EvalCell {
    let (x, y) = match (scalar(a), scalar(b)) {
        (Some(x), Some(y)) => (x, y),
        _ => return null(),
    };
    if matches!(x, Value::Null) || matches!(y, Value::Null) {
        return null();
    }
    if matches!(x, Value::Str(_)) || matches!(y, Value::Str(_)) {
        // string concat: stringify a scalar operand; a non-scalar-stringifiable side → null.
        return match (stringify(x), stringify(y)) {
            (Some(sx), Some(sy)) => EvalCell::Value(Value::Str(format!("{sx}{sy}"))),
            _ => null(),
        };
    }
    arith_num(a, b, |p, q| p.checked_add(q), |p, q| p + q)
}

/// A numeric binary op with exact `Int`/`Float` promotion. `int_op` is the checked `i64` path (both
/// `Int`), `float_op` the `f64` path (any `Float`). A `NULL`/non-numeric operand, or an `int_op`
/// that overflows / divides by zero (`checked_*` → `None`), yields `NULL`.
fn arith_num(
    a: &EvalCell,
    b: &EvalCell,
    int_op: impl Fn(i64, i64) -> Option<i64>,
    float_op: impl Fn(f64, f64) -> f64,
) -> EvalCell {
    match (scalar(a), scalar(b)) {
        (Some(Value::Int(x)), Some(Value::Int(y))) => int_op(*x, *y)
            .map(Value::Int)
            .map(EvalCell::Value)
            .unwrap_or_else(null),
        (Some(x), Some(y)) => match (as_f64(x), as_f64(y)) {
            (Some(fx), Some(fy)) => EvalCell::Value(Value::Float(float_op(fx, fy))),
            _ => null(),
        },
        _ => null(),
    }
}

fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    }
}

fn stringify(v: &Value) -> Option<String> {
    match v {
        Value::Str(s) => Some(s.clone()),
        Value::Int(i) => Some(i.to_string()),
        Value::Float(f) => Some(f.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// `STARTS WITH`/`ENDS WITH`/`CONTAINS`: both operands must be strings; `NULL` → `Unknown`; any
/// non-string (including a non-null type mismatch) → `Unknown` (Cypher yields `NULL`).
fn str_test(a: &EvalCell, b: &EvalCell, test: impl Fn(&str, &str) -> bool) -> EvalCell {
    match (scalar(a), scalar(b)) {
        (Some(Value::Str(h)), Some(Value::Str(n))) => bool_cell(test(h, n)),
        _ => null(),
    }
}
