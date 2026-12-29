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
//! **A value that cannot be computed** (a wrong type, integer div/mod-by-zero, integer overflow) is
//! `NULL` where the result only selects or returns rows, and an error where [`EvalCtx::strict`] is
//! set: a value a writing statement stores or carries on, since `NULL` there would remove a
//! property, and the sort keys of its `WITH`s. [`EvalCtx::strict_properties`] is that error for a
//! property access alone: it is set in every sort key, and everywhere in a writing statement. A label
//! test on anything but a node, relationship or `NULL` is an error in every context.
//! A missing property, an unknown name or a `NULL` operand is `NULL` in all of them (a *float* div/mod-by-zero follows IEEE — `1.0/0.0` is
//! `+Inf`, `1.0 % 0.0` is `NaN` — still total, and both propagate as a definite non-match in
//! comparisons). The other `Err` this module surfaces is a genuine [`grax_storage`] read failure
//! while hydrating a referenced entity (never conflated with not-found: a missing node ref is a
//! dangling reference, which the materializer reports as missing if the statement deleted it).
//! Parameters are pre-validated by the executor before any row is pulled, so a `$name` miss here is
//! treated as `NULL` defensively, not as a user-visible error.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;

use grax_core::cmp::{self, Trilean};
use grax_core::{
    append_float, CancellationToken, DatabaseId, Deadline, EdgeId, MemoryGovernor, MemoryOwner,
    NodeId, PropKeyId, Reservation, Value,
};
use grax_storage::{Catalog, QueryReadProduct};
use grax_traverse::{cell_size, value_limit, CellRef, EvalCell, Frame, TraverseError, View};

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
    /// A value that cannot be computed is an error rather than `NULL`.
    pub strict: bool,
    /// A property taken from anything but a node, relationship, map or `NULL` is an error.
    pub strict_properties: bool,
    /// Where `IN` keeps the lists it has hashed; without one it walks the list on each row.
    pub in_sets: Option<&'a InSets>,
    /// How large a value the expression may build, and where what it holds meanwhile is charged.
    pub limits: ValueLimits<'a>,
}

/// The most memory one value that an expression builds may take, and the governor that the values
/// it holds while it goes on are charged to.
#[derive(Clone, Copy)]
pub struct ValueLimits<'a> {
    max_bytes: usize,
    governor: Option<&'a MemoryGovernor>,
}

impl<'a> ValueLimits<'a> {
    /// For an evaluation that only reads.
    pub const NONE: Self = Self {
        max_bytes: usize::MAX,
        governor: None,
    };

    /// The limits of a statement that runs under `governor`.
    pub fn new(governor: &'a MemoryGovernor) -> Self {
        Self {
            max_bytes: value_limit(governor),
            governor: Some(governor),
        }
    }

    /// Refuses a value of `bytes` that is over the limit, before it is built.
    fn admit(self, bytes: usize) -> Result<(), TraverseError> {
        if bytes > self.max_bytes {
            return Err(TraverseError::Cap("max_value_bytes"));
        }
        Ok(())
    }

    fn working(self) -> Working<'a> {
        Working {
            governor: self.governor,
            bytes: 0,
            charge: None,
        }
    }

    /// Charges `cell` for as long as the result is kept.
    fn hold(self, cell: &EvalCell) -> Result<Working<'a>, TraverseError> {
        let mut working = self.working();
        let bytes = cell_size(cell);
        if bytes > 0 {
            working.add(bytes)?;
        }
        Ok(working)
    }
}

/// Values no larger than this in all are not charged while an expression holds them.
const UNCHARGED_BYTES: usize = 64 << 10;

/// The charge for what an expression holds while it evaluates more; released on drop.
struct Working<'a> {
    governor: Option<&'a MemoryGovernor>,
    bytes: usize,
    charge: Option<Reservation>,
}

impl Working<'_> {
    fn add(&mut self, bytes: usize) -> Result<(), TraverseError> {
        self.bytes = self.bytes.saturating_add(bytes);
        let Some(governor) = self.governor else {
            return Ok(());
        };
        if self.bytes <= UNCHARGED_BYTES {
            return Ok(());
        }
        match &mut self.charge {
            Some(charge) => charge.try_grow(self.bytes - charge.bytes())?,
            None => self.charge = Some(governor.try_reserve(MemoryOwner::Query, self.bytes)?),
        }
        Ok(())
    }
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
            // A map made for this read gives up the member; it is not copied out of it.
            match eval(base, frame, ctx)? {
                EvalCell::Value(Value::Map(mut map)) => {
                    Ok(EvalCell::Value(map.remove(key).unwrap_or(Value::Null)))
                }
                EvalCell::Map(mut map) => Ok(map.remove(key).unwrap_or_else(null)),
                base => read_property(&base, key, ctx),
            }
        }
        ExprKind::LabelTest(base, labels) => {
            let base = eval(base, frame, ctx)?;
            eval_label_test(&base, labels, ctx)
        }
        ExprKind::ListLiteral(items) => {
            let slots = items.len().saturating_mul(size_of::<EvalCell>());
            ctx.limits.admit(slots)?;
            let mut working = ctx.limits.working();
            working.add(slots)?;
            let mut cells = Vec::with_capacity(items.len());
            let mut size = 0usize;
            let mut admit = |held: usize| {
                size = size.saturating_add(size_of::<EvalCell>().saturating_add(held));
                ctx.limits.admit(size)?;
                if held > 0 {
                    working.add(held)?;
                }
                Ok::<_, TraverseError>(())
            };
            for it in items {
                // What is already held is admitted before it is copied.
                cells.push(match held_value(it, frame, ctx) {
                    Some(source) => {
                        admit(source.size())?;
                        source.to_cell()
                    }
                    None => {
                        let cell = eval(it, frame, ctx)?;
                        admit(cell_size(&cell))?;
                        cell
                    }
                });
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
        ExprKind::Case {
            operand,
            branches,
            otherwise,
        } => eval_case(
            operand.as_deref(),
            branches,
            otherwise.as_deref(),
            frame,
            ctx,
        ),
    }
}

/// The value `expr` names where it is held already, so that reading it copies nothing: a literal,
/// a parameter, a variable, or a member of a map so named. `None` for anything that is computed or
/// read from storage.
pub(crate) fn held_value<'v, R: QueryReadProduct>(
    expr: &'v Expr,
    frame: &'v Frame,
    ctx: &EvalCtx<'v, R>,
) -> Option<CellRef<'v>> {
    static NULL: Value = Value::Null;
    Some(match &expr.kind {
        ExprKind::Literal(value) => CellRef::Value(value),
        ExprKind::Parameter(name) => CellRef::Value(ctx.params.get(name).unwrap_or(&NULL)),
        ExprKind::Variable(name) => {
            CellRef::Cell(ctx.scope.get(name).map_or(&NULL_CELL, |s| frame.get(s.0)))
        }
        ExprKind::PropertyAccess(base, key) => match held_value(base, frame, ctx)?.view() {
            View::Map(map) => map.get(key).unwrap_or(CellRef::Value(&NULL)),
            _ => return None,
        },
        _ => return None,
    })
}

/// `CASE`: the `WHEN`s in the order written until one matches, then its `THEN`; if none does, the
/// `ELSE`, or null. Nothing else is evaluated. An operand is evaluated once, and a `WHEN` matches
/// it as `=` does; with no operand each `WHEN` is a predicate.
fn eval_case<R: QueryReadProduct>(
    operand: Option<&Expr>,
    branches: &[(Expr, Expr)],
    otherwise: Option<&Expr>,
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    let operand = operand.map(|e| eval(e, frame, ctx)).transpose()?;
    let _held = operand
        .as_ref()
        .map(|cell| ctx.limits.hold(cell))
        .transpose()?;
    for (when, then) in branches {
        let value = eval(when, frame, ctx)?;
        let matched = match &operand {
            Some(operand) => pred_eq_cell(operand, &value),
            None => boolean(&value, "CASE WHEN", ctx)?,
        };
        if matched == Trilean::True {
            return eval(then, frame, ctx);
        }
    }
    otherwise.map_or_else(|| Ok(null()), |e| eval(e, frame, ctx))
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

/// One property of a stored node, or `NULL` if absent (missing ≡ null, ADR-069 / value-semantics
/// §3). `prop` must be an interned id; an un-interned key is definitely absent.
pub(crate) fn read_node_prop<R: QueryReadProduct>(
    id: NodeId,
    prop: PropKeyId,
    view: &R,
) -> Result<Value, TraverseError> {
    let value = view
        .node_property(id, prop)?
        .ok_or(TraverseError::DanglingNode(id))?;
    Ok(value.unwrap_or(Value::Null))
}

/// As [`read_node_prop`], for a relationship.
pub(crate) fn read_edge_prop<R: QueryReadProduct>(
    id: EdgeId,
    prop: PropKeyId,
    view: &R,
) -> Result<Value, TraverseError> {
    let value = view
        .edge_property(id, prop)?
        .ok_or(TraverseError::DanglingEdge(id))?;
    Ok(value.unwrap_or(Value::Null))
}

/// `base.key` as an expression reads it, for a caller that holds no expression. The name is looked
/// up now, so a property that the running statement wrote for the first time is found.
pub(crate) fn property_of<R: QueryReadProduct>(
    base: &EvalCell,
    key: &str,
    view: &R,
    catalog: &dyn Catalog,
    db: DatabaseId,
    strict_properties: bool,
) -> Result<EvalCell, TraverseError> {
    let ctx = EvalCtx {
        view,
        catalog,
        params: &HashMap::new(),
        scope: &BTreeMap::new(),
        db,
        strict: false,
        strict_properties,
        in_sets: None,
        limits: ValueLimits::NONE,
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
                Some(pk) => Ok(EvalCell::Value(read_node_prop(*id, pk, ctx.view)?)),
                None => Ok(null()),
            }
        }
        EvalCell::EdgeRef(e) => {
            if let Some(pk) = ctx.catalog.propkey_id(key)? {
                return Ok(EvalCell::Value(read_edge_prop(*e, pk, ctx.view)?));
            }
            // A key no record has still reads the relationship, which may be gone.
            ctx.view
                .edge(*e, ctx.db)?
                .ok_or(TraverseError::DanglingEdge(*e))?;
            Ok(null())
        }
        // A map value's `.key` path reads the surface-name key (e.g. `properties(n).name`).
        EvalCell::Value(Value::Map(m)) => {
            Ok(EvalCell::Value(m.get(key).cloned().unwrap_or(Value::Null)))
        }
        EvalCell::Map(m) => Ok(m.get(key).cloned().unwrap_or_else(null)),
        other if ctx.strict_properties && !is_null_cell(other) => {
            Err(TraverseError::OperandType("a property access"))
        }
        other => wrong_type(other, "a property access", ctx),
    }
}

/// The `NULL` that an operation on `cell`, of the wrong type for it, answers; an error if strict,
/// unless `cell` is itself `NULL`.
fn wrong_type<R: QueryReadProduct>(
    cell: &EvalCell,
    operation: &'static str,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    uncomputable(
        (!is_null_cell(cell)).then_some(TraverseError::OperandType(operation)),
        ctx,
    )
}

/// `NULL`, or `error` if there is one and the evaluation is strict.
fn uncomputable<R: QueryReadProduct>(
    error: Option<TraverseError>,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    match error {
        Some(error) if ctx.strict => Err(error),
        _ => Ok(null()),
    }
}

/// A scalar function's answer when it has no single argument of the right type.
fn bad_argument<R: QueryReadProduct>(
    arg: Option<&EvalCell>,
    function: &'static str,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    match arg {
        Some(cell) => wrong_type(cell, function, ctx),
        None => uncomputable(Some(TraverseError::OperandType(function)), ctx),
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
            let dangling = || TraverseError::DanglingNode(*id);
            for name in labels {
                // An un-interned label name cannot be carried by anything → the conjunction fails,
                // for a node that is there.
                let Some(lid) = ctx.catalog.label_id(name)? else {
                    ctx.view.node(*id, ctx.db)?.ok_or_else(dangling)?;
                    return Ok(bool_cell(false));
                };
                // Keeps the record for the property reads that follow.
                if !ctx.view.node_has_label(*id, lid)?.ok_or_else(dangling)? {
                    return Ok(bool_cell(false));
                }
            }
            Ok(bool_cell(true))
        }
        EvalCell::EdgeRef(id) => {
            let snap = ctx
                .view
                .edge(*id, ctx.db)?
                .ok_or(TraverseError::DanglingEdge(*id))?;
            for name in labels {
                if ctx.catalog.reltype_id(name)? != Some(snap.ty) {
                    return Ok(bool_cell(false));
                }
            }
            Ok(bool_cell(true))
        }
        EvalCell::Empty => Ok(bool_cell(false)),
        EvalCell::Value(_) | EvalCell::List(_) | EvalCell::Map(_) | EvalCell::PathRef { .. } => {
            Err(TraverseError::OperandType("a label test"))
        }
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
            match a {
                Some(EvalCell::NodeRef(n)) => Ok(EvalCell::Value(Value::Int(n.get() as i64))),
                Some(EvalCell::EdgeRef(e)) => Ok(EvalCell::Value(Value::Int(e.get() as i64))),
                other => bad_argument(other.as_ref(), "id()", ctx),
            }
        }
        "labels" => {
            let a = eval1(args, frame, ctx)?;
            match a {
                Some(EvalCell::NodeRef(n)) => {
                    let snap = ctx
                        .view
                        .node(n, ctx.db)?
                        .ok_or(TraverseError::DanglingNode(n))?;
                    let mut out = Vec::with_capacity(snap.labels.len());
                    for l in &snap.labels {
                        if let Some(name) = ctx.catalog.label_name(*l)? {
                            out.push(Value::Str(name));
                        }
                    }
                    Ok(EvalCell::Value(Value::List(out)))
                }
                other => bad_argument(other.as_ref(), "labels()", ctx),
            }
        }
        "type" => {
            let a = eval1(args, frame, ctx)?;
            match a {
                Some(EvalCell::EdgeRef(e)) => {
                    let snap = ctx
                        .view
                        .edge(e, ctx.db)?
                        .ok_or(TraverseError::DanglingEdge(e))?;
                    Ok(match ctx.catalog.reltype_name(snap.ty)? {
                        Some(name) => EvalCell::Value(Value::Str(name)),
                        None => null(),
                    })
                }
                other => bad_argument(other.as_ref(), "type()", ctx),
            }
        }
        "keys" => {
            let a = eval1(args, frame, ctx)?;
            let keys: Vec<PropKeyId> = match &a {
                Some(EvalCell::NodeRef(n)) => ctx
                    .view
                    .node(*n, ctx.db)?
                    .ok_or(TraverseError::DanglingNode(*n))?
                    .props
                    .keys()
                    .copied()
                    .collect(),
                Some(EvalCell::EdgeRef(e)) => ctx
                    .view
                    .edge(*e, ctx.db)?
                    .ok_or(TraverseError::DanglingEdge(*e))?
                    .props
                    .keys()
                    .copied()
                    .collect(),
                other => return bad_argument(other.as_ref(), "keys()", ctx),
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
                        .ok_or(TraverseError::DanglingNode(*n))?
                        .props
                }
                Some(EvalCell::EdgeRef(e)) => {
                    ctx.view
                        .edge(*e, ctx.db)?
                        .ok_or(TraverseError::DanglingEdge(*e))?
                        .props
                }
                Some(EvalCell::Value(Value::Map(m))) => {
                    return Ok(EvalCell::Value(Value::Map(m.clone())))
                }
                other => return bad_argument(other.as_ref(), "properties()", ctx),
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

/// Evaluate a single-argument function's lone argument, or `None` if the arity is wrong, which the
/// caller answers as `NULL`, or as an error if strict (the binder does not arity-check the scalar
/// functions).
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
    match op {
        UnaryOp::Not => Ok(from_trilean(not3(boolean(&v, "NOT", ctx)?))),
        UnaryOp::Neg => match scalar(&v) {
            Some(Value::Int(i)) => match i.checked_neg() {
                Some(n) => Ok(EvalCell::Value(Value::Int(n))),
                None => uncomputable(Some(TraverseError::Arithmetic("negation")), ctx),
            },
            Some(Value::Float(f)) => Ok(EvalCell::Value(Value::Float(-f))),
            _ => wrong_type(&v, "-", ctx),
        },
    }
}

/// `cell` as a predicate operand; if strict, anything but a boolean or `NULL` is an error.
fn boolean<R: QueryReadProduct>(
    cell: &EvalCell,
    operation: &'static str,
    ctx: &EvalCtx<'_, R>,
) -> Result<Trilean, TraverseError> {
    if !matches!(cell, EvalCell::Value(Value::Bool(_))) {
        wrong_type(cell, operation, ctx)?;
    }
    Ok(as_trilean(cell))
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
            let a = boolean(&eval(lhs, frame, ctx)?, "AND", ctx)?;
            if a == Trilean::False {
                return Ok(bool_cell(false)); // False AND anything = False (no need to eval rhs)
            }
            let b = boolean(&eval(rhs, frame, ctx)?, "AND", ctx)?;
            return Ok(from_trilean(and3(a, b)));
        }
        BinaryOp::Or => {
            let a = boolean(&eval(lhs, frame, ctx)?, "OR", ctx)?;
            if a == Trilean::True {
                return Ok(bool_cell(true)); // True OR anything = True
            }
            let b = boolean(&eval(rhs, frame, ctx)?, "OR", ctx)?;
            return Ok(from_trilean(or3(a, b)));
        }
        _ => {}
    }
    let a = eval(lhs, frame, ctx)?;
    let _held = ctx.limits.hold(&a)?;
    let b = eval(rhs, frame, ctx)?;
    Ok(match op {
        BinaryOp::Eq => from_trilean(pred_eq_cell(&a, &b)),
        BinaryOp::Neq => from_trilean(not3(pred_eq_cell(&a, &b))),
        BinaryOp::Lt => from_trilean(order_cmp(&a, &b, |o| o.is_lt())),
        BinaryOp::Lte => from_trilean(order_cmp(&a, &b, |o| o.is_le())),
        BinaryOp::Gt => from_trilean(order_cmp(&a, &b, |o| o.is_gt())),
        BinaryOp::Gte => from_trilean(order_cmp(&a, &b, |o| o.is_ge())),
        BinaryOp::Add => arith_add(&a, &b, ctx)?,
        BinaryOp::Sub => arith_num(&a, &b, ("-", i64::checked_sub, |x, y| x - y), ctx)?,
        BinaryOp::Mul => arith_num(&a, &b, ("*", i64::checked_mul, |x, y| x * y), ctx)?,
        BinaryOp::Div => arith_num(&a, &b, ("/", i64::checked_div, |x, y| x / y), ctx)?,
        BinaryOp::Mod => arith_num(&a, &b, ("%", checked_remainder, |x, y| x % y), ctx)?,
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
    if let Some(sets) = ctx.in_sets {
        if let Some(answer) = sets.answer(list, &needle, ctx.params)? {
            return Ok(answer);
        }
    }
    let _held = ctx.limits.hold(&needle)?;
    if let ExprKind::ListLiteral(items) = &list.kind {
        return in_written_list(&needle, items, frame, ctx);
    }
    let made;
    let hay = match held_value(list, frame, ctx) {
        Some(held) => held,
        None => {
            made = eval(list, frame, ctx)?;
            CellRef::Cell(&made)
        }
    };
    Ok(match hay.view() {
        View::List(items) => in_items(&needle, (0..items.len()).map(|i| items.get(i))),
        View::Scalar(Value::Null) => null(), // `x IN null` → null
        _ => bool_cell(false),               // non-list right side
    })
}

/// `needle IN [..]`: each item is evaluated, compared and dropped, so no list is built. As for a
/// list, every item is evaluated, and one nested too deep to be in a list is refused.
fn in_written_list<R: QueryReadProduct>(
    needle: &EvalCell,
    items: &[Expr],
    frame: &Frame,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    let mut nesting = Ok(());
    let mut found = false;
    let mut any_unknown = false;
    for item in items {
        let item = eval(item, frame, ctx)?;
        nesting = nesting.and_then(|()| within_depth(&item, deeper(0)?));
        if nesting.is_ok() && !found {
            match pred_eq_cell(needle, &item) {
                Trilean::True => found = true,
                Trilean::Unknown => any_unknown = true,
                Trilean::False => {}
            }
        }
    }
    nesting?;
    Ok(if any_unknown && !found {
        null()
    } else {
        bool_cell(found)
    })
}

fn in_items<'a>(needle: &EvalCell, items: impl Iterator<Item = CellRef<'a>>) -> EvalCell {
    let mut any_unknown = false;
    for item in items {
        let answer = match (needle, item) {
            (EvalCell::Value(x), CellRef::Value(y) | CellRef::Cell(EvalCell::Value(y))) => {
                cmp::pred_eq(x, y)
            }
            _ => walk_eq(CellRef::Cell(needle), item),
        };
        match answer {
            Trilean::True => return bool_cell(true),
            Trilean::Unknown => any_unknown = true,
            Trilean::False => {}
        }
    }
    if any_unknown {
        null()
    } else {
        bool_cell(false)
    }
}

#[cfg(test)]
thread_local! {
    /// The sets built, and the answers taken from a set.
    pub(crate) static SET_USE: std::cell::Cell<(u32, u32)> = const { std::cell::Cell::new((0, 0)) };
}

/// The sets of list parameters, which all closures of one statement share.
#[derive(Clone, Default)]
pub(crate) struct ParameterSets(Rc<RefCell<SharedSets>>);

/// Parameter sets as one thread hands them to another, which only reads them.
pub(crate) type SharedSets = HashMap<String, Option<Arc<InSet>>>;

impl ParameterSets {
    /// Another thread's sets: the built ones are read, not built or charged again.
    pub(crate) fn holding(sets: &SharedSets) -> Self {
        Self(Rc::new(RefCell::new(sets.clone())))
    }

    pub(crate) fn shared(&self) -> SharedSets {
        self.0.borrow().clone()
    }
}

/// The lists of `IN` that are the same on every row, each hashed when first read. One belongs to one
/// compiled closure and must not outlive the expressions it keys by address.
pub struct InSets {
    governor: MemoryGovernor,
    cancel: Option<CancellationToken>,
    deadline: Option<Deadline>,
    /// `None` for a list that has to be walked.
    lists: RefCell<HashMap<*const Expr, Option<Arc<InSet>>>>,
    parameters: ParameterSets,
}

impl InSets {
    pub(crate) fn new(
        governor: MemoryGovernor,
        cancel: Option<CancellationToken>,
        deadline: Option<Deadline>,
        parameters: ParameterSets,
    ) -> Self {
        Self {
            governor,
            cancel,
            deadline,
            lists: RefCell::default(),
            parameters,
        }
    }

    /// `needle IN list`, or `None` where the list has to be walked.
    fn answer(
        &self,
        list: &Expr,
        needle: &EvalCell,
        params: &HashMap<String, Value>,
    ) -> Result<Option<EvalCell>, TraverseError> {
        let mut lists = self.lists.borrow_mut();
        let key: *const Expr = list;
        let set = match lists.entry(key) {
            Entry::Occupied(held) => held.into_mut(),
            Entry::Vacant(free) => free.insert(self.set_of(list, params)?),
        };
        #[cfg(test)]
        if set.is_some() {
            SET_USE.with(|u| u.set((u.get().0, u.get().1 + 1)));
        }
        Ok(set.as_ref().map(|set| set.answer(needle)))
    }

    fn set_of(
        &self,
        list: &Expr,
        params: &HashMap<String, Value>,
    ) -> Result<Option<Arc<InSet>>, TraverseError> {
        let ExprKind::Parameter(name) = &list.kind else {
            return Ok(self.hash(list, params)?.map(Arc::new));
        };
        if let Some(shared) = self.parameters.0.borrow().get(name) {
            return Ok(shared.clone());
        }
        let set = self.hash(list, params)?.map(Arc::new);
        self.parameters
            .0
            .borrow_mut()
            .insert(name.clone(), set.clone());
        Ok(set)
    }

    fn hash(
        &self,
        list: &Expr,
        params: &HashMap<String, Value>,
    ) -> Result<Option<InSet>, TraverseError> {
        let Some(items) = constant_items(list, params) else {
            return Ok(None);
        };
        let bytes = items.iter().fold(0usize, |sum, item| {
            let held = match item {
                Value::Str(s) => s.len(),
                Value::Bytes(b) => b.len(),
                _ => 0,
            };
            sum.saturating_add(held).saturating_add(SET_ITEM_BYTES)
        });
        // No room for the set is not a refusal: the list is walked, as before.
        let Ok(charge) = self.governor.try_reserve(MemoryOwner::Query, bytes) else {
            return Ok(None);
        };
        let mut set = InSet {
            len: items.len(),
            ..InSet::default()
        };
        for (index, item) in items.into_iter().enumerate() {
            if index % 1024 == 0 {
                if self.cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
                    return Err(TraverseError::Cancelled);
                }
                if self.deadline.is_some_and(|d| d.is_expired()) {
                    return Err(TraverseError::DeadlineExceeded);
                }
            }
            if !set.add(item) {
                return Ok(None);
            }
        }
        // Duplicates took no room.
        let mut charge = charge;
        charge.shrink(bytes.saturating_sub(set.held_bytes()));
        set._charge = Some(charge);
        #[cfg(test)]
        SET_USE.with(|u| u.set((u.get().0 + 1, u.get().1)));
        Ok(Some(set))
    }
}

/// What one item of a hashed list is charged, besides the bytes of its text.
const SET_ITEM_BYTES: usize = 64;

/// The items of a list that is written out or passed as a parameter.
fn constant_items<'v>(
    list: &'v Expr,
    params: &'v HashMap<String, Value>,
) -> Option<Vec<&'v Value>> {
    let value = |expr: &'v Expr| match &expr.kind {
        ExprKind::Literal(value) => Some(value),
        ExprKind::Parameter(name) => Some(params.get(name).unwrap_or(&Value::Null)),
        _ => None,
    };
    match &list.kind {
        ExprKind::ListLiteral(items) => items.iter().map(value).collect(),
        _ => match value(list)? {
            Value::List(items) => Some(items.iter().collect()),
            _ => None,
        },
    }
}

/// A list of scalars, held so that equal values meet as `=` has them: an integral float with the
/// integer of the same value, and `NaN` with nothing.
#[derive(Default)]
pub(crate) struct InSet {
    len: usize,
    null: bool,
    bools: [bool; 2],
    ints: HashSet<i64>,
    /// The bits of the floats that equal no integer.
    floats: HashSet<u64>,
    strings: HashSet<String>,
    bytes: HashSet<Vec<u8>>,
    _charge: Option<Reservation>,
}

fn integral(f: f64) -> Option<i64> {
    // 2^63 itself is the first float past the last integer.
    let range = -9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0;
    (f.fract() == 0.0 && range.contains(&f)).then_some(f as i64)
}

impl InSet {
    /// `false` for a list or a map, which this cannot hold.
    fn add(&mut self, item: &Value) -> bool {
        match item {
            Value::Null => self.null = true,
            Value::Bool(b) => self.bools[usize::from(*b)] = true,
            Value::Int(i) => {
                self.ints.insert(*i);
            }
            Value::Float(f) => match integral(*f) {
                Some(i) => {
                    self.ints.insert(i);
                }
                None if f.is_nan() => {}
                None => {
                    self.floats.insert(f.to_bits());
                }
            },
            Value::Str(s) => {
                self.strings.insert(s.clone());
            }
            Value::Bytes(b) => {
                self.bytes.insert(b.clone());
            }
            Value::List(_) | Value::Map(_) => return false,
        }
        true
    }

    /// The charge for what the set holds.
    fn held_bytes(&self) -> usize {
        let scalars = self.ints.len() + self.floats.len() + self.strings.len() + self.bytes.len();
        let text: usize = self.strings.iter().map(String::len).sum();
        let bytes: usize = self.bytes.iter().map(Vec::len).sum();
        scalars * SET_ITEM_BYTES + text + bytes
    }

    /// As [`in_items`] over the list's own items. A node, list or map equals none of them.
    fn answer(&self, needle: &EvalCell) -> EvalCell {
        let found = match needle {
            EvalCell::Value(Value::Bool(b)) => self.bools[usize::from(*b)],
            EvalCell::Value(Value::Int(i)) => self.ints.contains(i),
            EvalCell::Value(Value::Float(f)) => match integral(*f) {
                Some(i) => self.ints.contains(&i),
                None => self.floats.contains(&f.to_bits()),
            },
            EvalCell::Value(Value::Str(s)) => self.strings.contains(s),
            EvalCell::Value(Value::Bytes(b)) => self.bytes.contains(b),
            _ => false,
        };
        let unknown = matches!(needle, EvalCell::Value(Value::Null)) && self.len > 0;
        if found {
            bool_cell(true)
        } else if self.null || unknown {
            null()
        } else {
            bool_cell(false)
        }
    }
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

pub(crate) fn pred_eq_cell(a: &EvalCell, b: &EvalCell) -> Trilean {
    match (a, b) {
        (EvalCell::Value(x), EvalCell::Value(y)) => cmp::pred_eq(x, y), // covers NULL→Unknown, NaN→False, 1==1.0, lists/maps
        _ => walk_eq(CellRef::Cell(a), CellRef::Cell(b)),
    }
}

/// [`pred_eq_cell`] of values where they are: a list or map is compared entry by entry, whether
/// each side is stored or computed, and nothing is copied.
pub(crate) fn walk_eq(a: CellRef<'_>, b: CellRef<'_>) -> Trilean {
    match (a.view(), b.view()) {
        (View::Scalar(x), View::Scalar(y)) => cmp::pred_eq(x, y),
        // A null operand against an entity or a container is still Unknown.
        (View::Scalar(Value::Null), _) | (_, View::Scalar(Value::Null)) => Trilean::Unknown,
        (View::Node(x), View::Node(y)) => tri(x == y),
        (View::Edge(x), View::Edge(y)) => tri(x == y),
        (View::Path(n, e), View::Path(m, f)) => tri(n == m && e == f),
        (View::List(x), View::List(y)) if x.len() == y.len() => {
            all_of((0..x.len()).map(|i| walk_eq(x.get(i), y.get(i))))
        }
        // Both are in key order, so equal maps meet key for key.
        (View::Map(x), View::Map(y)) if x.len() == y.len() => {
            all_of(x.entries().zip(y.entries()).map(|((k, v), (l, w))| {
                if k == l {
                    walk_eq(v, w)
                } else {
                    Trilean::False
                }
            }))
        }
        // entity vs scalar, node vs edge, lengths that differ, etc. — definite mismatch.
        _ => Trilean::False,
    }
}

/// Kleene `AND` over `parts`, stopping at the first that is false.
fn all_of(parts: impl Iterator<Item = Trilean>) -> Trilean {
    let mut any_unknown = false;
    for part in parts {
        match part {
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
/// concatenation if either side is a string (Cypher's overloaded `+`). A `NULL` operand gives
/// `NULL`; any other combination, or `Int` overflow, cannot be computed.
fn arith_add<R: QueryReadProduct>(
    a: &EvalCell,
    b: &EvalCell,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    if let (Some(x), Some(y)) = (scalar(a), scalar(b)) {
        if matches!(x, Value::Str(_)) || matches!(y, Value::Str(_)) {
            // string concat: a scalar operand joins as its text.
            if let (Some(sx), Some(sy)) = (text_of(x), text_of(y)) {
                let bytes = sx.len().saturating_add(sy.len());
                ctx.limits.admit(bytes)?;
                let mut joined = String::with_capacity(bytes);
                joined.push_str(&sx);
                joined.push_str(&sy);
                return Ok(EvalCell::Value(Value::Str(joined)));
            }
        }
    }
    arith_num(a, b, ("+", i64::checked_add, |p, q| p + q), ctx)
}

/// `checked_rem`, except that `i64::MIN % -1` is 0, its exact answer.
fn checked_remainder(x: i64, y: i64) -> Option<i64> {
    (y != 0).then(|| x.wrapping_rem(y))
}

/// An operator's name, its checked `i64` path (both operands `Int`) and its `f64` path (any
/// `Float`).
type NumericOp = (
    &'static str,
    fn(i64, i64) -> Option<i64>,
    fn(f64, f64) -> f64,
);

/// A numeric binary op with exact `Int`/`Float` promotion. A `NULL` operand gives `NULL`; a
/// non-numeric operand, or an `Int` pair that overflows / divides by zero, cannot be computed.
fn arith_num<R: QueryReadProduct>(
    a: &EvalCell,
    b: &EvalCell,
    (name, int_op, float_op): NumericOp,
    ctx: &EvalCtx<'_, R>,
) -> Result<EvalCell, TraverseError> {
    if is_null_cell(a) || is_null_cell(b) {
        return Ok(null());
    }
    match (scalar(a), scalar(b)) {
        (Some(Value::Int(x)), Some(Value::Int(y))) => match int_op(*x, *y) {
            Some(n) => Ok(EvalCell::Value(Value::Int(n))),
            None if *y == 0 && matches!(name, "/" | "%") => {
                uncomputable(Some(TraverseError::DivisionByZero), ctx)
            }
            None => uncomputable(Some(TraverseError::Arithmetic(name)), ctx),
        },
        (x, y) => match (x.and_then(as_f64), y.and_then(as_f64)) {
            (Some(fx), Some(fy)) => Ok(EvalCell::Value(Value::Float(float_op(fx, fy)))),
            _ => uncomputable(Some(TraverseError::OperandType(name)), ctx),
        },
    }
}

fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    }
}

/// The text a scalar joins as; a text is borrowed.
fn text_of(v: &Value) -> Option<Cow<'_, str>> {
    match v {
        Value::Str(s) => Some(Cow::Borrowed(s)),
        Value::Int(i) => Some(Cow::Owned(i.to_string())),
        Value::Float(f) => {
            let mut text = String::new();
            append_float(&mut text, *f);
            Some(Cow::Owned(text))
        }
        Value::Bool(b) => Some(Cow::Owned(b.to_string())),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::span::Span;

    fn parameter() -> Expr {
        Expr {
            kind: ExprKind::Parameter("list".into()),
            span: Span::new(0, 0),
        }
    }

    fn sets(cap: usize) -> InSets {
        InSets::new(
            MemoryGovernor::new(cap),
            None,
            None,
            ParameterSets::default(),
        )
    }

    /// Scalars, entities, and lists and maps both as stored values and as computed cells.
    fn mixed_cells() -> Vec<EvalCell> {
        let v = EvalCell::Value;
        let int = |i| v(Value::Int(i));
        let null = || v(Value::Null);
        let nan = || v(Value::Float(f64::NAN));
        let node = |i| EvalCell::NodeRef(NodeId(i));
        let list = EvalCell::List;
        let map = |k: &str, x| EvalCell::Map(BTreeMap::from([(k.to_string(), x)]));
        let stored = |xs: Vec<Value>| v(Value::List(xs));
        let stored_map = |k: &str, x| v(Value::Map(BTreeMap::from([(k.to_string(), x)])));
        let one_null = || vec![Value::Int(1), Value::Null];
        let path = |n: &[u64], e: &[u64]| EvalCell::PathRef {
            nodes: n.iter().map(|&n| NodeId(n)).collect(),
            edges: e.iter().map(|&e| EdgeId(e)).collect(),
        };
        let two_keys =
            |a, b| EvalCell::Map(BTreeMap::from([("a".to_string(), a), ("b".to_string(), b)]));
        vec![
            EvalCell::Empty,
            null(),
            v(Value::Bool(true)),
            int(1),
            v(Value::Float(1.0)),
            nan(),
            v(Value::Str("a".into())),
            v(Value::Bytes(vec![1])),
            node(1),
            node(2),
            EvalCell::EdgeRef(EdgeId(1)),
            EvalCell::PathRef {
                nodes: vec![NodeId(1)],
                edges: Vec::new(),
            },
            stored(Vec::new()),
            list(Vec::new()),
            stored(one_null()),
            list(vec![v(Value::Float(1.0)), null()]),
            list(vec![int(1), int(2)]),
            stored(vec![Value::Int(1), Value::Int(2)]),
            list(vec![nan()]),
            stored(vec![Value::Float(f64::NAN)]),
            list(vec![node(1)]),
            list(vec![stored(one_null())]),
            stored(vec![Value::List(one_null())]),
            stored_map("a", Value::Int(1)),
            map("a", v(Value::Float(1.0))),
            map("b", null()),
            stored_map("a", Value::Null),
            map("a", node(1)),
            list(vec![null()]),
            stored(vec![Value::Null]),
            list(vec![EvalCell::Empty]),
            map("a", list(vec![int(1)])),
            stored_map("a", Value::List(vec![Value::Int(1)])),
            v(Value::Float(0.0)),
            v(Value::Float(-0.0)),
            int(0),
            EvalCell::EdgeRef(EdgeId(2)),
            path(&[1, 2], &[1]),
            path(&[1, 2], &[2]),
            v(Value::Map(BTreeMap::from([
                ("a".to_string(), Value::Int(1)),
                ("b".to_string(), Value::Int(2)),
            ]))),
            two_keys(int(1), int(2)),
            two_keys(null(), int(2)),
            two_keys(null(), int(3)),
            list(vec![null(), int(1)]),
            stored(vec![Value::Null, Value::Int(1)]),
            list(vec![int(2), int(2)]),
        ]
    }

    #[test]
    fn equality_is_pinned_over_every_pair() {
        // `T` true, `.` false, `?` null: one row per cell, against every cell in the same order.
        const ANSWERS: [&str; 46] = [
            ".?............................................",
            "??????????????????????????????????????????????",
            ".?T...........................................",
            ".?.TT.........................................",
            ".?.TT.........................................",
            ".?............................................",
            ".?....T.......................................",
            ".?.....T......................................",
            ".?......T.....................................",
            ".?.......T....................................",
            ".?........T...................................",
            ".?.........T..................................",
            ".?..........TT................................",
            ".?..........TT................................",
            ".?............????.........................??.",
            ".?............????.........................??.",
            ".?............??TT............................",
            ".?............??TT............................",
            ".?..........................??................",
            ".?..........................??................",
            ".?..................T.......??................",
            ".?...................??.....??................",
            ".?...................??.....??................",
            ".?.....................TT.?...................",
            ".?.....................TT.?...................",
            ".?.......................?....................",
            ".?.....................??.??...??.............",
            ".?........................?T..................",
            ".?................?????.....???...............",
            ".?................?????.....???...............",
            ".?..........................??................",
            ".?........................?....TT.............",
            ".?........................?....TT.............",
            ".?...............................TTT..........",
            ".?...............................TTT..........",
            ".?...............................TTT..........",
            ".?..................................T.........",
            ".?...................................T........",
            ".?....................................T.......",
            ".?.....................................TT?....",
            ".?.....................................TT?....",
            ".?.....................................???....",
            ".?........................................?...",
            ".?............??...........................??.",
            ".?............??...........................??.",
            ".?...........................................T",
        ];
        let cells = mixed_cells();
        assert_eq!(cells.len(), ANSWERS.len());
        for (a, row) in cells.iter().zip(ANSWERS) {
            assert_eq!(row.len(), cells.len(), "{a:?}");
            for (b, want) in cells.iter().zip(row.chars()) {
                let got = match pred_eq_cell(a, b) {
                    Trilean::True => 'T',
                    Trilean::False => '.',
                    Trilean::Unknown => '?',
                };
                assert_eq!(got, want, "{a:?} = {b:?}");
            }
        }
    }

    #[test]
    fn a_hashed_list_answers_as_walking_it_does() {
        let scalars = [
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Int(0),
            Value::Int(1),
            Value::Int(i64::MIN),
            Value::Int(i64::MAX),
            Value::Int(9_007_199_254_740_993),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Float(1.0),
            Value::Float(1.5),
            Value::Float(9_007_199_254_740_992.0),
            Value::Float(9_223_372_036_854_775_808.0),
            Value::Float(-9_223_372_036_854_775_808.0),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NAN),
            Value::Str(String::new()),
            Value::Str("1".into()),
            Value::Str("x".repeat(5000)),
            Value::Bytes(vec![1]),
        ];
        let mut needles: Vec<EvalCell> = scalars.iter().cloned().map(EvalCell::Value).collect();
        needles.extend([
            EvalCell::NodeRef(NodeId(1)),
            EvalCell::Value(Value::List(vec![Value::Int(1)])),
            EvalCell::Value(Value::Map(BTreeMap::new())),
            EvalCell::List(vec![EvalCell::NodeRef(NodeId(1))]),
            EvalCell::Map(BTreeMap::new()),
        ]);
        let mut lists = vec![Vec::new(), scalars.to_vec()];
        for first in &scalars {
            lists.push(vec![first.clone()]);
            lists.push(vec![first.clone(), Value::Null]);
            lists.push(vec![first.clone(), first.clone(), Value::Int(1)]);
        }
        let list = parameter();
        for items in lists {
            let params = HashMap::from([("list".to_string(), Value::List(items.clone()))]);
            let cells: Vec<EvalCell> = items.iter().cloned().map(EvalCell::Value).collect();
            let sets = sets(1 << 20);
            for needle in &needles {
                let hashed = sets.answer(&list, needle, &params).unwrap().unwrap();
                assert_eq!(
                    format!("{hashed:?}"),
                    format!("{:?}", in_items(needle, cells.iter().map(CellRef::Cell))),
                    "{needle:?} IN {items:?}"
                );
            }
        }
    }

    #[test]
    fn lists_that_are_walked() {
        let list = parameter();
        let needle = EvalCell::Value(Value::Int(1));
        for value in [
            Value::Null,
            Value::Int(1),
            Value::List(vec![Value::List(Vec::new())]),
            Value::List(vec![Value::Map(BTreeMap::new())]),
        ] {
            let params = HashMap::from([("list".to_string(), value.clone())]);
            let answer = sets(1 << 20).answer(&list, &needle, &params).unwrap();
            assert!(answer.is_none(), "{value:?}");
        }
        let params = HashMap::from([("list".to_string(), Value::List(vec![Value::Int(1)]))]);
        assert!(sets(1).answer(&list, &needle, &params).unwrap().is_none());
    }

    #[test]
    fn duplicates_are_not_charged() {
        let governor = MemoryGovernor::new(1 << 20);
        let sets = InSets::new(governor.clone(), None, None, ParameterSets::default());
        let params = HashMap::from([("list".into(), Value::List(vec![Value::Int(1); 3000]))]);
        let needle = EvalCell::Value(Value::Int(1));
        sets.answer(&parameter(), &needle, &params).unwrap();
        assert_eq!(governor.in_use(), SET_ITEM_BYTES);
    }

    #[test]
    fn hashing_is_charged_and_cancelled() {
        let list = parameter();
        let needle = EvalCell::Value(Value::Int(1));
        let params = HashMap::from([(
            "list".to_string(),
            Value::List((0..3000).map(Value::Int).collect()),
        )]);
        let governor = MemoryGovernor::new(1 << 20);
        let token = CancellationToken::new();
        let sets = InSets::new(
            governor.clone(),
            Some(token.clone()),
            None,
            ParameterSets::default(),
        );
        assert!(sets.answer(&list, &needle, &params).unwrap().is_some());
        assert_eq!(governor.in_use(), 3000 * SET_ITEM_BYTES);
        drop(sets);
        assert_eq!(governor.in_use(), 0);
        token.cancel();
        let sets = InSets::new(
            governor.clone(),
            Some(token),
            None,
            ParameterSets::default(),
        );
        assert!(matches!(
            sets.answer(&list, &needle, &params),
            Err(TraverseError::Cancelled)
        ));
        assert_eq!(governor.in_use(), 0);
    }
}
