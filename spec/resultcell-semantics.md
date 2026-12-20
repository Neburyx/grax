# Grax `ResultCell` semantics

Specifies the **recursive** result type and the comparison/grouping/ordering rules for graph
entities, the cross-category total order over *all* result variants, cross-lineage comparison, and
recursive normalization between stored and runtime containers. Implemented and tested in
`grax-core`; consumed by `EvalCell`, by `RETURN`/`ORDER BY`/`DISTINCT`/`collect`, and by wire
identity. Builds on `value-semantics.md` (regimes, tag order) and ADR-022/034/043/045.

Companion vectors: `../testkit/vectors/entity.json`.

---

## 0. Definition and vector encoding

```rust
pub enum ResultCell {
    Value(Value),                          // a stored value, wrapped as-is (recurses only via Value)
    Node(NodeSnapshot),                    // { db_uuid, NodeId, labels, props }
    Edge(EdgeSnapshot),                    // { db_uuid, EdgeId, ty, src, dst, props }
    Path(PathSnapshot),                    // { db_uuid, [NodeSnapshot, EdgeSnapshot, …, NodeSnapshot] }
    List(Vec<ResultCell>),                 // runtime list — MAY mix scalars and entities
    Map(BTreeMap<String, ResultCell>),     // runtime map — MAY mix scalars and entities
}
```

A flat `Value ∪ {Node,Edge,Path}` union cannot represent `collect(n)` where `n` is a node, or a list
literal mixing entities and scalars — hence `List`/`Map` recurse into `ResultCell`. Reading a stored
property is a cheap `ResultCell::Value(v)` wrap (no recursive rebuild); only runtime construction
(`collect`, list/map literals, projections) produces `ResultCell::List`/`::Map`.

**Vector encoding** (`entity.json`), distinguishing a *stored* `Value` from a *runtime* `ResultCell`
container:

| ResultCell | Encoding |
|------------|----------|
| `Value(v)` | `{"t":"value","v":<Value>}` — `<Value>` uses the `value-semantics.md` §0 tagged form |
| `List` | `{"t":"rlist","v":[<ResultCell>, …]}` |
| `Map` | `{"t":"rmap","v":{"k":<ResultCell>, …}}` |
| `Node` | `{"t":"node","db":"A","id":"1"}` |
| `Edge` | `{"t":"edge","db":"A","id":"5"}` |
| `Path` | `{"t":"path","db":"A","steps":[{"n":"1"},{"e":"5"},{"n":"2"}]}` (alternating node/edge, ends on nodes) |

`db` is a **lineage label** (`"A"`, `"B"`, …) standing in for a database UUID: equal label ⇒ same
lineage ⇒ same UUID. Ids are decimal strings (full `u64`).

---

## 1. Entity equality & grouping — by identity (ADR-022/043/045)

Entities compare by **identity**, never by properties/labels:

- **`Node`**: equal iff `same db_uuid && same NodeId`.
- **`Edge`**: equal iff `same db_uuid && same EdgeId`.
- **`Path`**: **structural** — equal iff `same db_uuid` **and** the same ordered **step sequence**:
  every `NodeId` and `EdgeId`, **both endpoint nodes included** (a `k`-edge path has `k+1` nodes). Two
  paths with the same edges but a different traversal direction are different sequences ⇒ unequal.

Predicate equality of two entities is **definite** `true`/`false` (identity match) — it is only
`NULL` when an operand is `NULL`. Grouping equality equals predicate equality here (there is no `NaN`
analogue for entities), and both include the UUID.

An entity is **never** equal to a scalar/list/map (different category ⇒ `false`, definite).

---

## 2. Cross-lineage comparison (ADR-043/045)

The UUID is **lineage**, not physical instance/opening. A copy of a database would preserve its
UUID, so two copies would share one lineage and corresponding entity ids compare **equal**; a persisted
UUID deliberately cannot distinguish two *diverged* copies of one original. (Copying a closed
database and backing up an open one are supported and keep the UUID.) Entities from **distinct**
lineages (distinct UUIDs) are never equal under predicate/grouping identity, even if their numeric
ids coincide (e.g. after a wipe/reinit) — but they remain deterministically **ordered** (§3), UUID
leading.

---

## 3. Ordering — a total order over *all* `ResultCell` variants

`ORDER BY` and `min`/`max` may see a column mixing scalars and entities, so the order must be total
across every variant. The **fixed variant-tag order** extends `value-semantics.md` §5:

```
Bool < Number < String < Bytes < List < Map < Node < Edge < Path < Null
```

- The `Value`-kind order (`Bool … Map`, with `Null` the maximum) is exactly `value-semantics.md` §5;
  entities (`Node < Edge < Path`) slot in **before** `Null`, so `Null` stays the single global
  maximum (`ORDER BY … ASC` lists `NULL` last, matching Cypher/GQL).
- **`Node`/`Edge`** order by `(db_uuid, id)` **within their category** — but the **category tag
  dominates**: every `Node` sorts before every `Edge` before every `Path`, *regardless of UUID*
  (so `Node(db=B,id=1) < Edge(db=A,id=1)`).
- **`Path`** orders by `(db_uuid, node-id sequence, then edge-id sequence)` lexicographically
  (consistent with its structural equality; a path has no single id, so it cannot use "type-tag then
  id"). This is one implementation-defined total order among several valid ones — entity order is
  non-semantic beyond determinism.
- **`List`/`Map`** (runtime `ResultCell` containers) order by the same recursive rules as their
  `Value` counterparts (§4), element-wise over `ResultCell`.

Entity ordering is **implementation-defined, non-semantic beyond determinism** — but it **leads with
the UUID** so equality and ordering stay consistent: an entity *unequal* by UUID must not sort as
*equal* (ADR-043's consistency fix). Grouping-equal ⇔ total-order `Eq` holds for entities too.

> `NULL` is the global **maximum** (`value-semantics.md` §5), sorting after every entity — `ORDER BY
> … ASC` lists `NULL` last, matching Cypher/GQL.

---

## 4. Recursive normalization (ADR-034)

A logical list/map has **two** representations that must be indistinguishable to
`WHERE`/`DISTINCT`/grouping/ordering:

- `ResultCell::Value(Value::List(vs))` — a stored property, read as-is.
- `ResultCell::List(vs.map(ResultCell::Value))` — built by a list literal or `collect`.

**Rule: comparison normalizes structurally before comparing.** `Value(Value::List(vs))` is treated
as equivalent to `List(vs.map(Value))` (same for `Map`), so a stored list and a runtime-built list
with the same logical contents **compare equal, group together, and sort identically**. Concretely:

- **Equality/grouping/hash**: element-wise / key-wise, each element under **its own regime**, applied
  **recursively**; the hash is over the normalized structure (so the two representations hash equal).
- **Ordering**: lexicographic — element-wise, **shorter-is-less** on a common prefix — recursively,
  after normalization.

A `ResultCell::List` may mix scalars and entities (e.g. `collect(node)`); comparison recurses using
each element's regime (entities by identity §1, scalars by `value-semantics.md`).

---

## 5. Maximum result-nesting depth

A fixed cap, **`max_result_nesting_depth` (provisional default `64`)**, bounds recursion in
construction and in comparison/hash/order. It is enforced by the **existing execution resource
contract** (ADR-014/027) — exceeding it yields a `ResourceLimit` error, not unbounded recursion or a
stack overflow in the comparison/hash code. No new mechanism.

---

## 6. What `entity.json` pins

`eq` (identity, incl. cross-lineage and `Node`≠`Edge`≠scalar), `order` (a canonical ascending
sequence crossing the scalar↔entity boundary and the `Node<Edge<Path` category order, plus `pairs`
for UUID-leading ties and path lexicographic order), `group` (entities group by identity), and
`normalize` (stored-`Value`-list ≡ runtime-`ResultCell`-list; a `collect(node)`-shaped mixed list is
representable and compares element-wise). Consumed by `phase0c_prop::entity_semantics_match_vectors`
and `..::entity_identity_uuid_consistent`.
