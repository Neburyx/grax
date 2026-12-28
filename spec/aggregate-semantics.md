# Grax aggregate semantics

The **six** v1 aggregate functions and their pinned edge-case behavior. `count` covers both
`count(*)` and `count(expr)` (one function, not two — the "all five" in an earlier draft was a
counting error, ADR-035). Edge cases are fixed here so that the executor implements a spec rather
than inventing behavior. Comparison/ordering rules referenced from `value-semantics.md` and
`resultcell-semantics.md`.

Companion vectors: `../testkit/vectors/aggregate.json` (uses the **ResultCell encoding** of
`resultcell-semantics.md` §0 throughout, since aggregates operate on `ResultCell`s).

The six: **`count`**, **`collect`**, **`sum`**, **`avg`**, **`min`**, **`max`**.

---

## 1. `NULL` elimination (Cypher)

Every aggregate **skips `NULL` inputs** — it does **not** propagate `NULL` through the whole
aggregation the way a scalar `NULL` operand would in a predicate. The one exception is `count(*)`,
which counts **rows** and so counts a row even when a projected value is `NULL`.

## 2. Empty input (and all-`NULL` input, which reduces to empty after elimination)

| Function | Empty / all-`NULL` result |
|----------|---------------------------|
| `count(*)` | `0` (counts rows; all-`NULL` rows still count) |
| `count(expr)` | `0` |
| `sum` | `0` (an `Int`) |
| `avg` | `NULL` |
| `min` | `NULL` |
| `max` | `NULL` |
| `collect` | `[]` (empty list) |

`collect(NULL)` / an all-`NULL` group collects to `[]` — never `[NULL, NULL, …]`.

## 3. `count`

- **`count(*)`** — number of rows in the group, regardless of nulls. Result `Int`.
- **`count(expr)`** — number of rows where `expr` is **non-null**. Result `Int`.
- The row/expr counters use checked arithmetic (ADR-052); overflow of `count` at `i64::MAX` is an
  `ArithmeticOverflow` error, not wraparound (not reachable in practice, but defined).

## 4. `sum` (type promotion + overflow) and `avg`

- **`sum`**:
  - **All non-null inputs are `Int`** → the sum is exact, and the aggregate **errors with
    `ArithmeticOverflow`** only if the final total is outside `i64` (no silent wraparound, no silent
    precision loss). Result type `Int`.
  - **Any non-null input is `Float`** → accumulate in `f64`; result type `Float`. `NaN` propagates
    (a running `f64` sum that sees a `NaN` input yields `NaN`); `±Inf` follow IEEE-754.
  - Empty/all-null → `Int 0`.
- **`avg`** — always returns **`Float`** (or `NULL` for empty/all-null). Accumulated in `f64`
  (`sum_f64 / count`), so it does **not** raise `ArithmeticOverflow`; `NaN`/`±Inf` follow IEEE-754
  (any `NaN` input ⇒ `NaN`). `f64` accumulation may lose precision for very large integer inputs —
  acceptable for an average, and explicitly the reason `avg` never errors where `sum` (which is
  exact for `Int`) does.
- **Order of `Float` addition** — `avg`, also over `Int` inputs alone, and `sum` with a `Float`
  among its inputs are worked out in `f64`, so their result depends on the order of adding. (`Int`
  inputs whose running total stays within 2^53 add exactly in any order.) Where every grouping key is
  a property of one expanded node, the rows may be folded node by node and the partial sums of nodes
  with equal keys then added. A statement that may be folded on several threads adds the rows of
  fixed pieces of its input apart and then puts the pieces' sums together, in the order of the rows,
  whether or not threads are free at the time. Either can differ by rounding from adding the rows in
  turn: usually in the last digits, more where large values of opposite sign cancel, so that a
  condition or an order on the value can decide differently. Values near the `f64` limit can also
  overflow, to `±Inf` or `NaN`, where adding in turn did not. A split statement gives the same
  result on any number of threads from two up. Where memory is refused to the threads, or a thread
  cannot be started, the statement is folded again on one, and gives one thread's result.
- **Non-numeric inputs** — a non-null, non-numeric input to `sum`/`avg` (a `String`, `Bool`, entity,
  list, …) is **skipped**, exactly like a `NULL` (§1); it does not error. This keeps aggregation
  total, consistent with the read evaluator's type-mismatch-→-`NULL` rule (a `sum` over an all-string
  column is therefore `Int 0`, an `avg` is `NULL`). This is the v1 choice; the Cypher runtime
  type-error is a conscious future option, not a v1 obligation; a
  stricter response can be added later without changing any currently-correct result.

> The pinned choice is **an error for an exact `Int` `sum` that does not fit** rather than saturate
> or promote-to-float, because a silently-wrong total is the worst outcome for a database. `avg` is
> inherently floating and so uses `f64`.

## 5. `min` / `max`

- Use the **total-order regime** (`value-semantics.md` §5 + `resultcell-semantics.md` §3), so they
  are **well-defined over mixed types and entities**, not an error: `min`/`max` over a column mixing
  `Int`/`String`/`Node` returns the total-order extreme (e.g. a scalar is less than any entity;
  `Number < String`).
- **`NULL` skipped**; all-null/empty → `NULL`.
- **`NaN`** sits at the numeric **terminal-max** position (`value-semantics.md` §2). Therefore,
  **over numeric inputs**, `max` over inputs containing a `NaN` returns `NaN`; `min` returns `NaN`
  **only** if every input is `NaN` (otherwise `NaN` is dominated). This is a direct, defined
  consequence of the total order — no special case. **Mixed-type inputs follow the total order of
  `value-semantics.md` §5**, where `NaN` is a `Number` and so ranks below every `String`, `Bytes`,
  `List`, `Map` and entity and above every `Bool`: `min([NaN, "x"])` is `NaN`, `max([NaN, "x"])` is
  `"x"`, `min([NaN, true])` is `true`.

## 6. `collect`

- Produces a **`List`** (`ResultCell::List`) of the **non-null** input values (`NULL`s skipped, §1),
  in the **arrival order** of rows at the aggregate operator.
- Arrival order is **unspecified without an upstream `ORDER BY`** (ADR-051); a deterministic collect
  is written `WITH x ORDER BY x RETURN collect(x)`. Tests without an upstream `ORDER BY` compare
  `collect` output as a **multiset**, not a sequence.
- `collect` may hold entities (`collect(n)` where `n` is a `Node`) — this is exactly why
  `ResultCell::List` recurses into `ResultCell` (`resultcell-semantics.md`).

## 7. Grouping keys

Implicit grouping (non-aggregated `RETURN`/`WITH` keys) and explicit grouping use the **grouping/hash
regime** with **recursive normalization** (`value-semantics.md` §1, `resultcell-semantics.md` §4): a
list/map/entity grouping key behaves consistently with `DISTINCT`, and a stored-list key groups with
an equivalent runtime-list key. `NULL` keys group together; `NaN` keys group together (one group
each), exactly as in `group.json`.

## 8. What `aggregate.json` pins

Per-function cases: empty, all-null, null-elimination, `count(*)` vs `count(expr)`, mixed `Int`/
`Float` `sum`/`avg` with the promotion rule, `Int` `sum` overflow (`ArithmeticOverflow`), `NaN`
propagation through `sum`/`avg`, `min`/`max` over `NaN`/mixed-type/entity, and `collect` skipping
`NULL`. Consumed by `phase4_agg::aggregate_semantics_matches_spec`.
