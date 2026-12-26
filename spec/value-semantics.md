# Grax value semantics

Authoritative specification of the three comparison regimes for the **stored `Value`** type, the
unified numeric model, null/missing/special-float behavior, and the indexable-type restriction.
This is the contract `grax-core` implements and tests against the committed vectors, and that the
`OrderKey` codec and the executor must honor.

Scope of this file: **`Value`** only —
`Null | Bool | Int(i64) | Float(f64) | Str(String) | Bytes(Vec<u8>) | List(Vec<Value>) |
Map(BTreeMap<String, Value>)`. Graph entities and the recursive result type are specified in
`resultcell-semantics.md`; aggregate edge cases in `aggregate-semantics.md`.

Companion vectors (this directory's sibling `../testkit/vectors/`): `eq.json` (predicate equality),
`order.json` (total order), `group.json` (grouping/hash equality). The encoding those files use is
defined in §0.

---

## 0. Vector encoding (shared by every `testkit/vectors/*.json`)

JSON cannot natively distinguish `Int(1)` from `Float(1.0)`, represent `NaN`/`±Inf`/`-0.0`, or carry
full-range `i64`. Every value in a vector file is therefore a **tagged object**:

| Value | Encoding |
|-------|----------|
| `Null` | `{"t":"null"}` |
| `Bool` | `{"t":"bool","v":true}` |
| `Int(i64)` | `{"t":"int","v":"9223372036854775807"}` — **decimal string** (preserves full i64 range) |
| `Float(f64)` | `{"t":"float","v":"1.0"}`, or a special token: `"nan"`, `"inf"`, `"-inf"`, `"0.0"`, `"-0.0"` — string form; ordinary values are exact decimal literals |
| `Str` | `{"t":"str","v":"abc"}` |
| `Bytes` | `{"t":"bytes","b64":"AAEC"}` — base64 |
| `List` | `{"t":"list","v":[<val>, …]}` |
| `Map` | `{"t":"map","v":{"k":<val>, …}}` |

Every file begins with `{"format":"grax-vectors/1","kind":"<regime>", …}`. A conforming
implementation parses the tagged form into its own `Value`, applies the regime under test, and checks
the stated outcome. Float values are exact IEEE-754 `binary64`; the boundary constants used below
(`9007199254740992`, `9223372036854775808`) are exactly representable, so decimal is unambiguous.

---

## 1. The three regimes (why there are three)

A graph/relational engine needs **three distinct** notions of "same", and they intentionally differ.
Conflating them is a class of silent bugs, so each is pinned separately.

| Regime | Result kind | Used by |
|--------|-------------|---------|
| **Predicate equality** | 3-valued (`true`/`false`/`NULL`) | `WHERE a = b`, `<>`, `IN`, comparisons |
| **Total ordering** | total order (`Lt`/`Eq`/`Gt`, no `NULL`) | `ORDER BY`, index keys, `min`/`max` |
| **Grouping / hash equality** | 2-valued (`true`/`false`) + a consistent hash | `DISTINCT`, `GROUP`, `collect` grouping keys |

The **only** places the three diverge are `NULL` and `NaN`:

| Pair | Predicate `=` | Total order | Grouping |
|------|---------------|-------------|----------|
| `NULL, NULL` | `NULL` | `Eq` | **equal** (one group) |
| `NaN, NaN` | `false` | `Eq` (one terminal position) | **equal** (one group) |
| `NaN, 1.0` | `false` | `Gt` (NaN is terminal-max of numbers) | not equal |
| `-0.0, +0.0` | `true` | `Eq` | equal |
| `1 (Int), 1.0 (Float)` | `true` | `Eq` | equal |

Grouping equality and total-order equality **coincide everywhere** (both say `NULL≡NULL`,
`NaN≡NaN`, `-0.0≡+0.0`, `1≡1.0`). Predicate equality is the outlier on `NULL` (→`NULL`) and `NaN`
(→`false`). This divergence is **intended and pinned** — it is what lets `DISTINCT`/hashing terminate
(a `NaN` that never equals itself could never be de-duplicated) while `WHERE x = x` still correctly
rejects `NaN` and yields `NULL` for `NULL`.

---

## 2. Numeric model — one unified domain, exact, no `f64` coercion (ADR-016)

`1 = 1.0` is **true**, so integers and floats live in **one numeric domain**; a type-tagged split
(ints under one tag, floats under another) would make an equality seek for `1` miss a stored `1.0`.

**Ordering and equality are by exact mathematical value.** Both `i64` and finite `f64` are exact
(an `f64` is an exact dyadic rational `m·2^e`), so the comparison is exact — never rounded. Concretely,
for the numeric block:

```
-Inf  <  (all finite numbers, ordered by exact real value)  <  +Inf  <  NaN
```

- `-0.0` and `+0.0` have the **same real value** → they compare `Eq` / collapse to one key /
  group together.
- `NaN` is not a real value → it occupies **one defined terminal position** (numeric-max, above
  `+Inf`); all `NaN`s share that single position (so they group together and de-duplicate).
- An `Int` and a `Float` compare by real value (`Int(2) > Float(1.5)`; `Int(1) = Float(1.0)`).

**The encoding must be lossless and injective on unequal values (ADR-016).** Predicate-equal numbers
(`1`/`1.0`, `-0.0`/`+0.0`) must encode to **identical** key bytes; predicate-**unequal** numbers must
encode to **distinct**, correctly ordered bytes. **Coercing every number through `f64` is
forbidden**: two distinct `i64`s that round to the same `f64` (e.g. `2^53` and `2^53+1`) would collide
onto one key, so an equality seek for one would spuriously return the other — silent index corruption.
The `OrderKey` codec must therefore use an **exact canonical form** (e.g. a normalized
sign/exponent/odd-significand triple, or a big-integer/decimal key) — never a lossy `f64` funnel.

**Boundary / large-integer vectors** (pinned in `eq.json` and `order.json`, the crux of the
no-coercion rule):

| Case | Outcome |
|------|---------|
| `Int(9007199254740992)` = `Int(9007199254740993)` | predicate **false**; order `Lt` — `2^53` and `2^53+1` are distinct and must **not** collide |
| `Int(9007199254740992)` = `Float(9007199254740992.0)` | predicate **true**; order `Eq` — same real value |
| `Int(9007199254740993)` = `Float(9007199254740992.0)` | predicate **false**; order `Gt` — the `Int` is one larger than the exactly-representable `Float` |
| `Int(9223372036854775807)` (`i64::MAX`) vs `Float(9223372036854775808.0)` (`2^63`) | predicate **false**; order `Lt` — the `Float` exceeds the `i64` range and is one larger in real value |

**Overflow / precision:** comparison and index encoding never do arithmetic, so they never overflow.
Integer `+ - * / %` and negation can overflow, and integer division or remainder can be by zero. In a
statement that writes, such a value in a write clause, a `WITH` item or an `UNWIND` source fails the
statement, which then changes nothing; so does an operator or function given a value of the wrong type. The exceptions: `sum`
and `avg` skip values that are not numbers; `IN`, `=` and `<>` do not fail; and `<`, `<=`,
`>`, `>=`, `STARTS WITH`, `ENDS WITH` and `CONTAINS` give `NULL` for other types in a write too
(`SET n.p = 1 < 'a'` removes `n.p`, as `SET n.p = null` does). A sort key of a `WITH`
in a writing statement, and an item such a key is written as, fail in the same way, since the order decides which
rows are carried on. Elsewhere (a `WHERE`, a `RETURN`, a statement that only reads) it is `NULL`.

Taking a property from a value that is not a node, relationship, map or `NULL` is stricter: it fails in a sort
key of any statement, and anywhere in a statement that writes, `WHERE`, `RETURN` and `UNWIND` included.
A label test on a value that is not a node, relationship or `NULL` is a type error in every statement. On a
literal other than `null`, a list literal or a variable-length relationship's variable, binding refuses it.

`sum` over integers accumulates in checked `i64`
and **errors on overflow** (`aggregate-semantics.md`); any `Float` input accumulates in `f64`, and `avg`
does not overflow. The alternative — **type-strict `=`** (where `1 ≠ 1.0`) — is **rejected**: it diverges from
Cypher for no benefit.

---

## 3. Null, missing, and special floats

- **Missing property reads as `NULL`** (Cypher; ADR-069). **Decision: `NULL` is represented purely by absence
  in stored properties** — a stored `PropMap` never contains a `Value::Null`. `SET n.p = null` is
  therefore equivalent to `REMOVE n.p` (it deletes the key). `Value::Null` still exists as a
  *runtime/result* value (e.g. a `WHERE`/projection producing null); it is only *storage* that
  represents null by absence. This keeps "missing ≡ null" exact and index membership trivial.
- **`NULL` is not indexed.** An index holds only present, non-null, encodable values. Membership rule:
  a node is in index `(L, p)` iff it has label `L` **and** has property `p` present **and** `p`'s value
  is non-null and encodable. Full scans apply the identical predicate, so a seek and a scan agree.
- **Special floats, per regime** (also in §1's divergence table; restated so the vectors are
  determinate):
  - **Predicate**: `NaN = NaN` → `false`; `NaN = x` → `false`; `-0.0 = +0.0` → `true`.
  - **Total order / index**: `NaN` → the single terminal position (numeric-max); `-0.0` and `+0.0`
    → one shared position / one key.
  - **Grouping**: all `NaN`s → one group; `-0.0` and `+0.0` → one group.
  Grouping equality is therefore **not** identical to predicate equality on `NULL`/`NaN`; that is the
  intended, pinned behavior (§1), not an inconsistency.

---

## 4. Indexable types (v1 restriction)

v1 property indexes cover **scalar** types only: `Int`, `Float` (unified numeric, §2), `Bool`, and
`String`.

- **String collation = byte-order over UTF-8 (`memcmp`)**, explicitly **not** locale/Unicode
  collation. `"ab" < "abc"` (a terminator, not a length prefix, preserves this — an `OrderKey`
  detail).
- **Maximum encoded key size = `max_index_key_bytes` (provisional default `2048`)**, measured on the
  final encoded `OrderKey` bytes. A value whose
  encoded key would exceed the cap is treated as **unencodable** (below).
- **`List`, `Map`, `Bytes` are not indexable in v1**, and an over-cap `String` is likewise
  unencodable. Because DDL population is asynchronous (ADR-060), an unencodable value is handled by the
  **catalog-state rule** (ADR-030): existing unencodable data makes the build job `FAILED`; a later
  write against a `BUILDING` generation fails the job but permits the write, while against an `ONLINE`
  generation it is refused (`IndexEncodingError`) before it stages anything. A storage
  transaction can go on and commit what it had staged before. An explicit `grax::WriteTxn` becomes
  rollback-only, as for any failed statement. In the server the statement fails alone unless it
  had already stored something.

The total-order regime (§5 of `resultcell-semantics.md`, and the tag order below) is still defined for
*non-indexable* values so that `ORDER BY`/`min`/`max` over `Bytes`/`List`/`Map` columns are
well-defined — "not indexable" restricts *index keys*, not *ordering*.

---

## 5. The cross-type total order (for `Value`)

`ORDER BY` and `min`/`max` need a total order over **all** `Value` kinds, not just within one type.
`<`, `<=`, `>`, `>=` do not use it: they give `NULL` unless both sides are numbers or both are
strings, in a writing statement too. The **fixed variant-tag order** is (`Null` is the **maximum**):

```
Bool  <  Number  <  String  <  Bytes  <  List  <  Map  <  Null
```

(`resultcell-semantics.md` extends this by inserting `Node < Edge < Path` **before** `Null`, so
`Null` remains the single global maximum of the whole result order.) Within each category:

- **Null**: a single value; `Null cmp Null = Eq`.
- **Bool**: `false < true`.
- **Number**: the §2 unified order (`-Inf < finite-by-value < +Inf < NaN`; `±0.0` collapse).
- **String**: `memcmp` on UTF-8 bytes.
- **Bytes**: `memcmp`.
- **List**: lexicographic — element-wise using each element's own total order, **shorter-is-less** on
  a common prefix; recursive.
- **Map**: compared as the lexicographically-ordered sequence of `(key, value)` pairs (keys by
  `memcmp`, then values recursively); recursive.

> **`NULL` ordering — the maximum, matching Cypher/GQL.** `Null` is the **global maximum** of the
> total order, so `ORDER BY x ASC` lists `NULL` values **last** (and `DESC` first) — matching Cypher,
> GQL, and the SQL `NULLS LAST`-in-ascending default, and giving the correct behavior for a future
> `ORDER BY … NULLS FIRST/LAST`. **`NULL`'s ordinal has exactly one consumer — `ORDER BY`**: index
> keys never contain `NULL` (§3/§4, not indexed), `min`/`max` skip `NULL` (see
> `aggregate-semantics.md`), `WHERE` comparisons use the 3-valued predicate regime (not the total
> order), and `DISTINCT`/grouping use the hash regime (where `NULL` is its own group regardless of
> rank). So placing `NULL` at the top costs nothing internally and removes a Cypher/GQL porting
> foot-gun; a later flip would be a breaking change to query results, so it is matched now.

**Equality/ordering consistency** holds: grouping-equal ⇔ total-order `Eq` for every pair (§1). The
hash used for grouping is computed over the **canonical** value (e.g. the canonical numeric form, so
`hash(Int(1)) == hash(Float(1.0))`; `hash(-0.0) == hash(+0.0)`; one canonical `NaN` hash), guaranteeing
grouping-equal values share a hash.

---

## 6. What each vector file pins

- **`eq.json`** — predicate equality (3-valued): null-involving → `null`; `1=1.0`→true; `NaN`
  cases→false; `-0.0=+0.0`→true; string exact-bytes; list/map element-wise; the large-integer boundary
  cases of §2.
- **`order.json`** — a canonical ascending `sorted` sequence spanning all categories (sorting a
  shuffled copy must reproduce it), plus `pairs` for the collapse/terminal/boundary cases that a plain
  sorted list can't express (`-0.0 ≡ +0.0`, `1 ≡ 1.0`, `NaN` terminal, the `2^53` and `i64::MAX`
  boundaries).
- **`group.json`** — `groups`: values within a group are mutually grouping-equal **and** share a hash;
  values in different groups are not grouping-equal. Covers the `NULL`/`NaN`/`±0.0`/`1≡1.0` groups.

These three files are consumed by `phase0c_prop::regimes_match_vectors`.
