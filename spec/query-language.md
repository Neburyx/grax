# Grax query language: lexical grammar, expressions, statements, errors

**Status: accepted, 2026-12-13.** This is the authority for the lexer, expression, statement and error
behaviour of the query language, including every decision recorded in section 9.

## 0. How to read this document

- The base is the openCypher 9 grammar (the openCypher reference and its EBNF). Grax is a **subset**
  of it with a few deliberate deviations.
- Every rule carries a **source tag**:
  - **[oC]** taken from openCypher.
  - **[ADR-NNN]** a Grax deviation or addition that an accepted decision record fixes. The code location
    that names the decision is given, because the decision text itself is not reproduced here.
  - **[Grax decision (§9.N)]** a Grax rule that differs from openCypher or that openCypher does not
    define, decided on 2026-12-13 and recorded as item N of section 9, with the openCypher contrast.
- Where the implementation was consulted, it was to learn *that* a deviation exists and what it is,
  never to supply an expected token, span or tree. Code locations are given as `file:line` in
  `crates/grax-query/src`.
- Offsets in examples are byte offsets, `[start, end)`, counted from 0.

## 1. Source text and spans

1. A query is UTF-8 text. [oC]
2. Every token has a **span**: the half-open byte range `[start, end)` of its text in the source.
   [Grax decision (§9.14)]
3. The token stream always ends with an end-of-input token whose span is the empty range at the length
   of the source (for example `[3, 3)` for the three-byte source `1 +`). [Grax decision (§9.14)]
4. Whitespace separates tokens and is not itself a token. The whitespace set is the Unicode
   `White_Space` characters. [oC for the idea; Grax decision (§9.14) for the exact set]
5. Lexing stops at the first error. No multi-error recovery. [Grax decision (§9.15)]

## 2. Lexical grammar

### 2.1 Comments

`//` starts a comment that ends before the next CR or LF, or at the end of the source. `/*` starts a comment
that ends with the first `*/`; block comments do not nest. A comment counts as white space: it separates
tokens and makes none. Neither marker starts a comment inside a string literal. A `/*` with no `*/` is an
`unterminated comment` lexical error. Positions remain byte positions of the source as written. In the query
log each comment is shown as one space. [oC; the log rule is a Grax decision (§9.6)]

### 2.2 Keywords

Keywords are matched **case-insensitively** (`match`, `Match`, `MATCH` are the same token). [oC]

The keyword tokens of Grax v1 are:

```
MATCH WHERE RETURN AS DISTINCT ORDER BY ASC DESC SKIP LIMIT WITH
CREATE SET REMOVE DELETE DETACH INDEX ON DROP EXPLAIN PROFILE
AND OR NOT IS IN STARTS ENDS CONTAINS
MERGE UNWIND CALL OPTIONAL
```

- `TRUE`, `FALSE`, `NULL` are reserved words that lex as the literal tokens of 2.4 (a boolean token and a
  null token), not as keyword tokens. [oC]
- `EXPLAIN` and `PROFILE` are the statement-modifier prefixes. [ADR-064] (`parser.rs:170-176`)
- `INDEX`, `ON`, `DROP` serve the index DDL of 5.7. [Grax decision (§9.13)]
- `MERGE`, `CALL`, `OPTIONAL` are tokenised as keywords so the parser can report them as unsupported
  (section 6.1). `UNWIND` is a keyword that opens a generator clause only at the two positions of
  [ADR-082] (5.3; `parser.rs:650-652`, `lexer.rs:17-19`).
- Words that are reserved in openCypher but are **not** keyword tokens here (`XOR`, `CASE`, `WHEN`,
  `THEN`, `ELSE`, `END`, `ALL`, `ANY`, `NONE`, `SINGLE`, `EXISTS`, `UNION`, `FOREACH`, `LOAD`, `YIELD` and
  the like) are ordinary identifiers. [Grax decision (§9.5, §9.10)]
- A keyword spelled in any case may not be used as a variable name. [oC]. Unlike openCypher, a keyword
  may also not be used where openCypher allows any word as a *schema name* (a label, relationship type
  or property key, for example `n.order` or `:Index`). [Grax decision (§9.5)]

### 2.3 Identifiers

openCypher: an identifier starts with a Unicode letter or `_` (and other `IdentifierStart` characters),
continues with those and digits, and any name may be written between backticks to include arbitrary
characters. [oC]

Grax v1: an identifier is `[A-Za-z_][A-Za-z0-9_]*` only (ASCII), **case-sensitive**, with its original
spelling preserved; there is no backtick quoting. A non-ASCII letter outside a string literal is an
unexpected-character error (6.2). [Grax decision (§9.5)] (`lexer.rs:9-11`, `lexer.rs:500`)

An identifier is a variable, label, relationship type or property key depending on grammar position.

### 2.4 Literals

**Integers.** A decimal integer is a run of ASCII digits. [oC] A sign is not part of the literal: `-1`
is the unary minus operator applied to `1` (3.1, 3.2). [oC] A literal outside the 64-bit signed range is a
lexical error of kind *invalid number* (6.2), not a float. [Grax decision (§9.8)] openCypher also has hexadecimal
(`0x1F`) and octal (`017`) integers; Grax v1 has neither, so `0x1F` lexes as the integer `0`
followed by the identifier `x1F`, and `017` as the decimal integer 17. [Grax decision (§9.8)]

**Floats.** A float has a fractional part `digits '.' digits`, an exponent `(e|E) [+|-] digits`, or both.
[oC] The text `1..5` is the integer `1`, the `..` token, the integer `5`, never a float: a `.` begins a
fractional part only when a digit follows it. [oC for `..` as range; the disambiguation is Grax decision (§9.8) only
in that a leading-dot float `.5` is a float in openCypher and is a `.` token then an integer here] An
`e` or `E` begins an exponent only when digits (optionally signed) follow; otherwise the number ends
before it (`1e` is the integer `1` then the identifier `e`). [Grax decision (§9.8)] A float literal must denote a
finite value; `1e400` is an *invalid number* error. [Grax decision (§9.8)]

**Strings.** A string is delimited by `'...'` or `"..."`. [oC] Its content is any UTF-8 text, including
raw newlines, except an unescaped delimiter or backslash. [oC] Escapes: `\\`, `\'`, `\"`, `\n`, `\t`,
`\r` give the obvious character. [oC] openCypher also defines `\b`, `\f`, `\uXXXX`, `\UXXXXXXXX`;
Grax v1 does not, and treats a backslash followed by any other character as an *invalid escape* error.
[Grax decision (§9.7)] A string with no closing delimiter is an *unterminated string* error. [Grax decision (§9.15)]

**Booleans and null.** `TRUE`, `FALSE`, `NULL` in any case. [oC]

**Parameters.** `$` immediately followed by an identifier (2.3); the parameter name is the identifier,
without the `$`. [oC] openCypher also allows a numeric parameter `$0`; in Grax v1 a `$` not followed by
an identifier start is an *unterminated parameter* error. [Grax decision (§9.9)]

### 2.5 Token catalogue

A golden for the lexer is a sequence of tokens. A token has a **kind**, a **payload** where noted and a
span (1). The kinds are named as follows. [Grax decision (§9.14)]

| Kind | Payload | Span |
|---|---|---|
| `Int` | the integer value | the digits |
| `Float` | the value as a 64-bit float (`1.5E-3` is 0.0015) | the whole literal |
| `Str` | the **decoded** content (escapes resolved, delimiters removed) | the whole literal **including both delimiters** |
| `Bool` | true or false (the word in any case) | the word |
| `Null` | none | the word |
| `Param` | the name without `$` | `$` through the name |
| `Ident` | the original spelling | the identifier |
| keyword kinds `Match Where Return As Distinct Order By Asc Desc Skip Limit With Create Set Remove Delete Detach Index On Drop Explain Profile And Or Not Is In Starts Ends Contains Merge Unwind Call Optional` | none (the spelling's case is not kept) | the word |
| punctuation and operators `LParen RParen LBracket RBracket LBrace RBrace Comma Dot DotDot Colon Semicolon Eq Neq Lt Lte Gt Gte Plus Minus Star Slash Percent PlusEq` | none | the characters |
| `Eof` | none | the empty range at the source length |

### 2.6 Punctuation and operator tokens

```
(  )  [  ]  {  }  ,  .  ..  :  ;
=  <>  <  <=  >  >=  +  -  *  /  %  +=
```

- Longest match applies to `..`, `<>`, `<=`, `>=`, `+=`. [oC for the operators; `+=` is the SET merge
  token of [ADR-069], `lexer.rs:111-113`]
- `->` and `<-` are **not** tokens (`<-[]->` is `Lt Minus LBracket RBracket Minus Gt`): they are `-` `>` and `<` `-`; the relationship pattern grammar
  composes them (section 4). `-[]-` is `-` `[` `]` `-`.
- `!`, `^`, `=~`, `|` and `&` are not tokens in Grax v1; the offending character (for `=~` it is `~`) is an *unexpected character*
  error (6.2). [Grax decision (§9.10)]
- `;` is lexed as a token but no rule of this grammar accepts it, so a statement containing one is
  rejected at that token. [Grax decision (§9.11)]

## 3. Expression grammar

```
expr        := or_expr
or_expr     := and_expr ( OR and_expr )*
and_expr    := not_expr ( AND not_expr )*
not_expr    := NOT not_expr | cmp_expr
cmp_expr    := add_expr ( cmp_op add_expr | IS [NOT] NULL | IN add_expr
                        | STARTS WITH add_expr | ENDS WITH add_expr | CONTAINS add_expr )*
cmp_op      := '=' | '<>' | '<' | '<=' | '>' | '>='
add_expr    := mul_expr ( ('+' | '-') mul_expr )*
mul_expr    := unary_expr ( ('*' | '/' | '%') unary_expr )*
unary_expr  := '-' unary_expr | postfix
postfix     := primary ( '.' ident | ':' ident ( ':' ident )* )*
primary     := integer | float | string | TRUE | FALSE | NULL | parameter | ident
             | ident '(' ( '*' | [ expr ( ',' expr )* ] ) ')'
             | '(' expr ')'
             | '[' [ expr ( ',' expr )* ] ']'
             | case
case        := CASE [ expr ] WHEN expr THEN expr ( WHEN expr THEN expr )* [ ELSE expr ] END
```

The shape above is the Grax reading of the openCypher expression grammar; where it differs from the
openCypher EBNF the difference is a decided rule of section 9.

### 3.1 Precedence and associativity (lowest to highest)

| Level | Operators | Associativity | Source |
|---|---|---|---|
| 1 | `OR` | left | [oC] |
| 2 | `AND` | left | [oC] |
| 3 | `NOT` (prefix) | right, its operand is a full level-4 expression | [oC, wider acceptance Grax decision (§9.17)] |
| 4 | `=` `<>` `<` `<=` `>` `>=`, `IS [NOT] NULL`, `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS` | left | [Grax decision (§9.1, §9.2)] |
| 5 | binary `+` `-` | left | [oC] |
| 6 | `*` `/` `%` | left | [oC] |
| 7 | prefix `-` | right | [oC] |
| 8 | postfix `.key`, `:Label` | left | [oC, repeated labels Grax decision (§9.17)] |

Consequences stated as rules (each follows from the table):

- `a AND b OR c` is `(a AND b) OR c`; `a OR b AND c` is `a OR (b AND c)`.
- `NOT a AND b` is `(NOT a) AND b`; `NOT a = b` is `NOT (a = b)`; `NOT a IN b` is `NOT (a IN b)`; there is no
  combined `NOT IN` token.
- `2 + 3 * 4` is `2 + (3 * 4)`; `(2 + 3) * 4` groups as written.
- `-2 * 3` is `(-2) * 3`; `- -1` is `-(-1)`; `-a.b` is `-(a.b)` (postfix binds tighter than prefix `-`).
- Binary operators of one level group to the left: `a - b - c` is `(a - b) - c`. The exception is a run of
  `AND`, or of `OR`, which is grouped as a balanced tree over its operands in the order written: `a OR b OR
  c OR d` is `(a OR b) OR (c OR d)`. Both operators are associative, so the result and the order of
  evaluation are unchanged, and a plan shows the run flat.
- Parentheses group and produce no node of their own (3.3).
- `NOT` is accepted as a prefix operand of any operator, not only at the start of a level-3 operand:
  `a = NOT b`, `1 + NOT x` and `-NOT x` parse, with the `NOT` operand again a full level-4 expression
  (so `a = NOT b = c` is `a = NOT (b = c)`). openCypher's grammar does not allow this. [Grax decision (§9.17)]
- After a label test the postfix loop continues: `a:L.b` and `a:L:M.b:N` parse (a property access on a
  label test, a label test on a property access); openCypher allows labels only once, at the end. [Grax decision (§9.17)]
- `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS` take a right operand at the additive level, so `a IN b + c`
  is `a IN (b + c)` and `a IN b IN c` is `(a IN b) IN c`. [Grax decision (§9.1)]

### 3.2 Expression forms

- **Literal** (integer, float, string, boolean, null). `-1` is a unary minus node over a literal, not a
  negative literal. [oC]
- **Parameter** `$name`. **Variable** `ident`.
- **Property access** `expr.key`; chains nest to the left: `a.b.c` is `(a.b).c`. The key is an identifier.
  [oC; keyword keys: Grax decision (§9.5)]
- **Label test** `expr:L1:L2...` a single node holding the base expression and the list of labels. [oC]
  On a node it is true when the node has every listed label. On a relationship it is true when its type is
  each listed name. On `NULL` it is `NULL`. On any other value it is a type error; binding already refuses
  a literal other than `null`, a list literal and a variable-length relationship's variable. A name never
  used is carried by nothing.
- **List literal** `[e1, e2, ...]`, possibly empty; a trailing comma is an error. [oC]
- **Function call** `name(args)`; any identifier but `case` (below) is a syntactically valid name and the argument list may be
  empty; names are not resolved at parse time, though a known function name, written in any case, is held in its own spelling (§5.10). A single argument `*` is accepted for **any** function name (only `count(*)` is meaningful; the name is checked later); `*` may not be mixed with other arguments and may not appear elsewhere in an expression. [Grax decision (§9.10)]
- **Property access on a call result** `foo().bar` is a property access whose base is the call. [oC]
- **Arithmetic and concatenation** `+` is numeric addition and the concatenation of strings and of
  lists; the grammar does not distinguish them. [oC]
- **Predicates** `IS NULL`, `IS NOT NULL`, `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS`. `IS` must be
  followed by `NULL` or `NOT NULL`; `STARTS` and `ENDS` must be followed by `WITH`. [oC]
- **`CASE`** in the simple form `CASE x WHEN v THEN r ... END` and the searched form
  `CASE WHEN p THEN r ... END`, with one `WHEN` or more, one value after each, and an optional
  `ELSE r` before `END`; every part is an expression. [oC] `CASE`, `WHEN`, `THEN`, `ELSE` and `END`
  are not keywords. Where an expression starts, `case` opens a `CASE` only when the next token is a
  literal, a parameter, an identifier, `(`, `[` or `NOT`, and is otherwise a name (`case - 1`,
  `case.x`, `case IN l`), so `case(1)` is not a function call; elsewhere (a label, a property key,
  an alias) it is always a name; `WHEN` directly after `CASE` starts the searched form, and
  `when`, `then`, `else` and `end` are names wherever an expression starts, so a variable named
  `case` or `when` is written in parentheses where a `CASE` would otherwise read it as the word.
  [Grax decision]
- Constructs openCypher has and Grax v1 does not parse (each is rejected at the first token that cannot
  continue the rule above; for `count(DISTINCT x)` that token is `DISTINCT`): `XOR`, `^`, unary `+`, `=~`, map literals as
  expressions, indexing and slicing `x[i]` `x[i..j]`, list comprehensions and pattern
  comprehensions, quantifiers, pattern predicates, `count(DISTINCT x)`, namespaced function names,
  `EXISTS { }`. Each is rejected with the ordinary structural error (6.1), except `^` and `=~`, which are lexical *unexpected character* errors (at `^` and at `~`; the `=` of `=~` lexes as `Eq`). [Grax decision (§9.10)]

### 3.3 Abstract shape (what a golden checks)

Node and field names in 3.3, 5.8 and 8 are descriptive; a conforming golden maps them one-to-one onto the implementation's names (binary operators `Eq Neq Lt Lte Gt Gte Add Sub Mul Div Mod And Or StartsWith EndsWith Contains`; unary `Neg`, `Not`; `IsNull{expr, negated}`; `InList{expr, list}`; `Case{operand, branches, otherwise}`, where `operand` and `otherwise` are optional and `branches` is a list of `WHEN` and `THEN` pairs; `Literal` carries an Int, Float, Str, Bool or Null value). [Grax decision (§9.14)]

The syntax tree for an expression has these node kinds: `Literal`, `Parameter`, `Variable`,
`PropertyAccess(base, key)`, `LabelTest(base, labels)`, `ListLiteral(items)`, `FunctionCall(name, args)`,
`Wildcard`, `Case(operand, branches, otherwise)`, `Unary(op, operand)` with `op` in {negation, not}, `Binary(op, lhs, rhs)` with `op` in {add,
subtract, multiply, divide, modulo, equal, not-equal, less, less-or-equal, greater, greater-or-equal,
and, or, starts-with, ends-with, contains}, `IsNull(operand, negated)`, `InList(operand, list)`. Each node
carries a span. The span rules:

- A node's span runs from the first byte of its first token to the last byte of its last token. [Grax decision (§9.14)]
- A parenthesised expression has no node; the inner expression is returned with its **span widened to
  include the parentheses**, while descendants keep their own spans. [Grax decision (§9.14)]
- Unary: from the operator to the end of the operand. Binary and `InList`: from the start of the left
  operand to the end of the right operand. `IsNull`: from the start of the operand to the end of `NULL`.
  `PropertyAccess`: from the start of the base to the end of the key. `LabelTest`: from the start of the
  base to the end of the last label. `FunctionCall`: from the name to the closing `)`. `ListLiteral`:
  from `[` to `]`. `Case`: from `CASE` to `END`. [Grax decision (§9.14)]

Maximum size: an expression nested more than **64** levels deep, or with a tree more than **96** high, is an
error (6.3). [Grax decision (§9.15)]

## 4. Patterns

```
node_pattern := '(' [ident] ( ':' ident )* [ '{' [ key ':' expr ( ',' key ':' expr )* ] '}' ] ')'
rel_pattern  := ['<'] '-' [ rel_detail ] '-' ['>']
rel_detail   := '[' [ident] [ ':' ident ] [ '*' [int] [ '..' [int] ] ] [ prop_map ] ']'
path         := node_pattern ( rel_pattern node_pattern )*
```

- A node pattern has an optional variable, zero or more labels and an optional property map. [oC]
- A relationship pattern has an optional variable, at most one type, an optional variable-length range and
  an optional property map, all inside brackets. [oC, subset Grax decision (§9.4)]
- `-->`, `<--` and `--` mean the same as `-[]->`, `<-[]-` and `-[]-`. White space and comments may stand between the signs.
  [oC]
- Direction comes from the arrowheads: `-[..]->` outgoing, `<-[..]-` incoming, `-[..]-` either (no
  arrowhead). [oC] Both heads (`<-[..]->`) are rejected in Grax v1. [Grax decision (§9.3)]
- One variable-length relationship covers at most 64 relationships. A written maximum or minimum above 64 is
  refused with a resource limit error. With no written maximum, the match fails with the same error if the
  search reaches 64 relationships and an unused relationship continues from there, even if no longer path
  would match the rest of the pattern. Where the pattern is walked from is the planner's choice, so whether
  such a match meets the cap can depend on it; a written maximum avoids that. [Grax decision]
- Variable length: `*` (no written bounds), `*N` (exactly N: minimum and maximum both N), `*N..M`, `*N..`, `*..M`.
  The bounds written are recorded as written; the absence of a bound is "not written", not a default.
  [oC; the range grammar is openCypher's `RangeLiteral`]
- A range whose minimum is 0 matches its start node as the end node with no relationship, also when the store holds no
  relationship of the type named. [Grax decision]
- The property-map values are full expressions. [oC]
- Named paths (`p = (a)-->(b)`), type alternatives (`[:A|B]`) and `$params` as a pattern property map are
  not parsed. [Grax decision (§9.4, §9.11)]

## 5. Statements

### 5.1 Overall form

```
statement   := [ EXPLAIN | PROFILE ] ( query | create_index | drop_index )
query       := ( [unwind] match* write* WITH_body )* [unwind] match* write* [ return ]
```

- At most one `EXPLAIN` or `PROFILE` prefix. A second modifier is rejected. [ADR-064]
  (`parser.rs:170-176`, `statement.rs:2`)
- `source=stored totals` on an `Aggregate` in a plan names where it takes its counts from when it
  is pulled: totals the store keeps. The operators below it do not run, so `PROFILE` shows no rows or
  work for them. An `Aggregate` that nothing pulls, as under `LIMIT 0`, reads nothing.
- A query is zero or more **segments**, each ending at a `WITH` clause, followed by a final part. Every
  part is `MATCH*` then write clauses `(CREATE|SET|REMOVE|DELETE|DETACH DELETE)*` in any order and count,
  as in openCypher `ReadingClause* UpdatingClause*`. [oC]
- A part with no write clause **must** end in `RETURN`; a part with at least one write clause may end
  without one. [oC]
- A reading clause (`MATCH`) after a write clause in the same part, without an intervening `WITH`, is an
  error of kind *read after write* (6.1). [oC for the ordering; kind: Grax decision (§9.15)]
- A `MATCH` is not required: `RETURN 1`, `WITH 1 AS x RETURN x` and `CREATE (n)` are queries. [oC]

### 5.2 MATCH

`MATCH path (',' path)* [WHERE expr]`. Several `MATCH` clauses may follow one another and each carries its
own optional `WHERE`. [oC] Whether the comma-separated paths are connected is a later (binding) decision
([ADR-066], `pattern.rs:9`) and is not a parse rule.

**A relationship is used once within one `MATCH` clause** [oC] [ADR-040]. In one result row, the
relationship patterns of a clause, its comma-separated paths included, are matched to different
relationships, and a variable-length pattern uses none of them a second time. Another `MATCH` clause,
of the same part or of a later one, may use the same relationship again. Which pattern the planner
starts from, and the order it matches them in, do not change the rows.

A relationship variable that an earlier clause or `WITH` bound, named again in a later clause, stands
for that same relationship. Naming it twice in one clause is an error, as is naming a variable-length
variable again.

A later clause's pattern must also be connected to the others by a node variable, or be the one
pattern of the statement that a value from `UNWIND` or `WITH` anchors (a literal does not count): a shared
relationship variable alone does not connect it.

A `MATCH` that looks a node up by a value taken from `UNWIND` or `WITH` (`{key: r.s}`, or the same
equality in `WHERE`) needs an online index on that label and property. Without one the statement is
refused when it is run (`UNSUPPORTED_STATEMENT`). The library and the REPL name the label and property
of the missing index in the error; over HTTP and gRPC the answer is the fixed text of the code. Create
the index first and wait until it is `online`.

Without `ORDER BY` the order of rows is not fixed. It may differ between two plans of one statement.

#### Lookup by id

A `WHERE` condition of a `MATCH` that names a node by its id lets the statement start at that node in place
of reading every node: `id(n) = 7`, `$id = id(n)`, `id(n) IN $ids` or `id(n) IN [1, 2, $x]`, alone or joined to
other conditions with `AND`. Labels, inline properties and other conditions are checked as usual. A value that
is no node's id, `NULL` or a string for example, gives no row; a whole float finds its integer's node. In the
plan the step is `NodeByIdSeek`. [Grax decision]

These are planned as if `id` were any other function:

- `OR`, `NOT`, `<>` and ranges over ids, a computed side such as `3 + 4` or `-1`, and `id` inside another call;
- a value taken from a variable, as in `id(n) = row.id` or `id(a) = id(b)`;
- a `WHERE` after `WITH`, a `MATCH` that uses a node carried by `WITH`, and one fed by `UNWIND`;
- a pattern with two or more variable-length relationships, or with one whose inline property names a variable.

An index seek for an equality, or for a list of at most 16 values, that is known to return at most 16 rows
keeps its start. Writing `id(n) + 0 = 7` gives the plan without the lookup. `EXPLAIN` of a statement sent
without its parameter values is planned without them, and may show the lookup where a run with the values
starts from an index. A statement that writes is planned without them when it runs.

The lookup can visit rows in another order. Without a total `ORDER BY` this can change which rows `LIMIT` and
`SKIP` keep, the order within `collect`, the last digits of a floating-point `sum` or `avg`, whether `1` or
`1.0` stands for a group, which of two writes to a property is last, and which new node gets which id. Where a
write's success depends on that order, its error may change too; a statement that fails on several rows may
report another of them. Running out of time or memory can happen under one plan and not the other. A damaged
node record can fail a lookup that reads it where a scan did not. The lookup can also read more, when the
named node has very many relationships.

### 5.3 UNWIND

`UNWIND expr AS name` is a generator clause that may appear **only** at two positions: as the first
clause of the query, and immediately after a `WITH` clause (before the next part's `MATCH` clauses).
[ADR-082] (`parser.rs:650-657`, `parser.rs:705-707`) At any other position (after a `MATCH` in the same
part, after a write clause) it is not a reserved position and is rejected by the ordinary structural error
(6.1), not as an unsupported clause. A malformed `UNWIND` (missing `AS`, missing name, malformed source
expression) is rejected by the ordinary expression or identifier rule at the offending token. That the source
calls no aggregate is a later (binding) rule, not a parse rule.

The source is any expression without an aggregate: a literal or a list written in the query
(`UNWIND [1, 2, 3] AS x`), a parameter, a variable, a property, a function call or an operator. A list
yields one row per item in order, `NULL` no row, and any other value one row holding it. The list is
read in full before its first row, so a write in the same statement does not change the items. In a
statement that writes, a source that cannot be computed is an error ([value semantics](value-semantics.md)).
An `UNWIND` takes a list of at most 1,000,000 items, each `UNWIND` yields at most 1,000,000 rows in
all, and a statement with an `UNWIND` returns at most 1,000,000 rows.

Limits of this version:

- A part has one `UNWIND`: two in a row need a `WITH` between them.
- A pattern cannot start from an unwound node (`UNWIND nodes AS n MATCH (n)-[:R]->(m)` is refused).
- A `MATCH` on an unwound value needs an index (5.2).

### 5.4 WITH and RETURN

```
return := RETURN [DISTINCT] item (',' item)* [ORDER BY order (',' order)*] [SKIP expr] [LIMIT expr]
with   := WITH   [DISTINCT] item (',' item)* [ORDER BY order (',' order)*] [SKIP expr] [LIMIT expr] [WHERE expr]
item   := expr [AS ident]        order := expr [ASC | DESC]
```

- An item without `AS` is named by its source text, from its first token to its last. Outside string literals, every
  run of blanks and comments is one space; inside them the text is as written, except that each control character is a
  space. A name of more than 1,024 bytes is cut between characters and ends in `...`, 1,024 bytes at most in all. An
  alias is taken as written and is not cut. Two items without an alias may have equal names. The name is display only:
  `WITH` still needs `AS` for anything but a variable. A header that holds enough long names can pass a server's cap on
  one response message, which fails the read, also when its rows are small. [Grax decision]
- At least one item is required. `SKIP` and `LIMIT` take any expression syntactically (for example a
  parameter); binding rejects a variable or an aggregate call in them. [oC]
- In `WITH` the `WHERE` comes last, after `ORDER BY`, `SKIP`, `LIMIT`. [oC]
- `ORDER BY` reads the names its clause introduces. A sort key written exactly as an item sorts by that item's value,
  also where a computed alias reuses a name in it (`a.k AS a ... ORDER BY a.k`). Where a variable is renamed onto a
  name (`b AS a ... ORDER BY a.k`), a key reads the new variable; if the projection aggregates, only when it projects
  all the key's names. After an aggregate, any other key may read only the names the clause projects. [Grax decision]
- In every `RETURN` and `WITH`, a sort key that takes a property from a value that is not a node, relationship, map or
  `NULL` is a type error when the statement runs, also in a statement that only reads (`value-semantics.md` §2). So
  `WITH r.item AS r ORDER BY r.rank` sorts maps, and `WITH a.k AS a ORDER BY a.w` fails where `a.k` is a number.
  [Grax decision]
- A key written exactly as an item that also reads a renamed variable, and takes a property, label or function result
  from a computed alias that reuses a variable's name (`b AS a, a.k AS b, b.k + a.k AS s ... ORDER BY b.k + a.k`),
  mixes the old and new names and is refused. The error names the alias in the REPL and the library; HTTP and gRPC send
  a fixed text. [Grax decision]
- Order direction defaults to ascending. [oC]
- `RETURN *`, `WITH *` and the spellings `ASCENDING`/`DESCENDING` of openCypher are not accepted.
  [Grax decision (§9.11)]

### 5.5 CREATE, SET, REMOVE, DELETE

- `CREATE path (',' path)*`: at least one path. A property map reads only what was bound before the clause: a name
  the same clause creates is an undefined variable. [oC] When `CREATE` is followed by `INDEX` it is the index
  DDL of 5.7 instead.
- `SET item (',' item)*`: at least one item; each item is one of: `var.key = expr`; `var:L1:L2...`;
  `var = { key: expr, ... }` (replace all properties); `var += { key: expr, ... }` (merge properties).
  The last two forms and the `+=` token are fixed by [ADR-069] (`lexer.rs:111-113`, `statement.rs:228-247`).
  The right side of the map forms is a literal property map, not an arbitrary expression (so no
  `SET n = $props`), [Grax decision (§9.11)]. The target is a bare variable, not a property chain. [Grax decision (§9.11)]
- `REMOVE item (',' item)*`: at least one item; each is `var.key` or `var:L1:L2...`. [oC, subset Grax decision (§9.11)]
- `[DETACH] DELETE expr (',' expr)*`: at least one expression; `DETACH` must be followed by `DELETE`. [oC]
- A node or relationship that the statement has deleted, `DETACH DELETE`'s relationships included, is not
  found by what reads it later in the statement (returning it, a property, label or type, or a later `MATCH`
  that tests a label or property of it): the statement fails with `NodeNotFound` or `EdgeNotFound` and writes
  nothing. `id()`, `count()` and, of a node, a property name that the store has never held read nothing and
  still answer. A `CREATE` of a relationship from or to a deleted node fails with `MissingEndpoint`.
  [Grax decision]
- A `SET` or `REMOVE` target not followed by one of its allowed suffixes (`.`, `:`, and for `SET` also `=`
  and `+=`) is rejected at the offending token (6.1).

### 5.6 Reading and writing order

`MATCH`* precede write clauses within a part; write clauses may be repeated and mixed in any order within
a part (for example `SET`, `REMOVE`, `CREATE` in sequence). [oC]

### 5.7 Index DDL

`CREATE INDEX ON :Label(property)` and `DROP INDEX ON :Label(property)`. Each takes a label identifier
after the colon and one property identifier inside parentheses; the colon is required. [Grax decision (§9.13)] The
statement modifier of 5.1 may precede them. [ADR-064]

### 5.8 Abstract shape and spans of statements (what a golden checks)

All of this is [Grax decision (§9.14)] (openCypher defines no abstract syntax or spans). Every node carries a span.

- **Statement**: a modifier (none, explain or profile), the statement (query, create-index, drop-index) and
  a span that starts at the modifier token when present, else at the statement start, and ends at the end
  of the inner statement.
- **Query**: `segments` (the `WITH`-terminated parts, in order), then for the final part an optional
  `unwind`, the list of `matches`, the list of `writes` in source order, and an optional `return`. The
  query span runs from the first token to the end of the `RETURN` clause, or, when there is no `RETURN`,
  to the end of the last write clause.
- **Segment**: an optional `unwind`, `matches`, `writes`, and its `with` clause. Its span runs from the
  segment's first token (including an opening `UNWIND`) to the end of its `WITH` clause.
- **UNWIND placement**: a leading `UNWIND` of a query with no `WITH` is the final part's `unwind`; a
  leading `UNWIND` of a query that has a `WITH` is the first segment's `unwind`; an `UNWIND` immediately
  after a `WITH` is the `unwind` of the next segment, or of the final part if no further `WITH` follows.
  An unwind carries `source` (an expression), `name`, `name_span` and `span` (from `UNWIND` to the end of
  the name). [ADR-082 for the positions]
- **Match**: its paths and optional `where`; the span runs from `MATCH` to the end of the `WHERE`
  expression, else to the end of the last path.
- **Return / With**: `distinct` flag, items, order items, optional skip and limit expressions (and for
  `WITH` an optional `where`). The span runs from the keyword to the end of the last piece present
  (items, order items, `SKIP`, `LIMIT`, and for `WITH` the `WHERE` expression).
- **Item**: an expression and optional alias; its span runs from the expression start to the end of the
  alias if present. **Order item**: an expression and a `descending` flag; its span includes `ASC` or
  `DESC` when written. Absence of a direction is ascending.
- **Create**: the paths; the span ends at the last path. **Delete**: a `detach` flag and the expressions;
  the span starts at `DETACH` when present. **Set**: items of four kinds: property (variable, key,
  value: span from the variable to the end of the value), label (variable, labels: span from the variable
  to the last label), replace-properties and merge-properties (variable, ordered key/expression list:
  span from the variable to `}`). **Remove**: items of two kinds: property (span from the variable to the
  end of the key) and label. Each clause span ends at its last item.
  Where this section gives no explicit bound for a statement node, the span rule of 3.3 applies (from the first
  byte of its first token to the last byte of its last token): every clause span starts at its keyword
  (`CREATE`, `SET`, `REMOVE`, `DELETE`, or `DETACH` when present), and a `REMOVE` label item runs from its
  variable to its last label.
- **Path**: a start node and zero or more (relationship, node) steps, in source order; its span runs from
  the first node to the end of the last node.
- **Node pattern**: optional variable, labels in order, an ordered list of (key, expression), span from
  `(` to `)`. **Relationship pattern**: optional variable, optional type, direction (outgoing, incoming,
  either), optional variable-length bounds, ordered property list; the span runs from the leading `<` or
  `-` to the final `-` or `>`. **Variable-length bounds**: `min` and `max`, each optional: `*` is (none,
  none); `*N` is (N, N); `*N..M` is (N, M); `*N..` is (N, none); `*..M` is (none, M). A bare `*` and `*..`
  both give (none, none).
- **Index DDL**: the label, the property and a span from the first keyword to `)`.

### 5.9 Accepted by the grammar, refused when the statement is prepared or run

| Written | Refused as |
|---|---|
| a variable-length relationship with a property map (a property name the store has never seen gives no rows instead) | unsupported statement |
| a variable-length relationship in `CREATE` | invalid query |
| `CREATE` with a relationship that has no direction or no type | unsupported statement |
| an aggregate call inside a larger expression, such as `count(*) + 1` | unsupported statement |
| in `RETURN`, after aggregation, an `ORDER BY` key that reads something not returned (after `WITH`, a name it does not carry is an undefined variable) | unsupported statement |
| `WITH a.x` without `AS` | invalid query |
| `PROFILE` before `CREATE INDEX` or `DROP INDEX` | unsupported statement |

### 5.10 Functions and evaluation

- The scalar functions are `id`, `labels`, `type`, `keys`, `properties`, `coalesce` and `size`; the aggregates
  are `count`, `collect`, `sum`, `avg`, `min` and `max`. These names are matched ignoring ASCII case; another name is an
  unknown-function error (the library's message shows it as written; over HTTP and gRPC the message is fixed), and `*` as the argument of any name but `count` is an invalid query. A scalar function other than `coalesce` given the wrong number of arguments yields
  `NULL`, except where a writing statement fails instead (`value-semantics.md` §2).
- `size(list)` is the number of elements in a list, and `NULL` for `NULL`. A value of any other
  type, a string included, or the wrong number of arguments yields `NULL`, except where a writing
  statement fails instead (`value-semantics.md` §2). [oC; Grax decision]
- `+` with a list on a side joins two lists, and appends or prepends any other value to one list:
  a string, map, node or relationship is one element (`'a' + [1]` is `['a', 1]`). A list is appended
  as one element as `l + [[x]]`. `NULL` on either side gives `NULL`. The result may nest no deeper
  than any built list (6.3), a map counting as a level. [oC]
- Otherwise `+` adds two numbers. With a string on one side and a string, number or boolean on the other it
  joins their text. A joined integer is written in decimal and a boolean as `true` or `false`. A float
  is written as the command-line client writes a float value: the shortest decimal digits that read
  back as the same value, with no exponent and always a fraction part (`1.0`, `-0.0`,
  `1000000000000000000000.0`), or `NaN`, `Infinity`, `-Infinity`. [Grax decision]
  Other operands and integer overflow yield `NULL`; in a write clause, a `WITH`
  item or a sort key of a `WITH` of a writing statement the statement fails instead
  (`value-semantics.md` §2).
- `CASE` takes the `THEN` of the first `WHEN` that matches, else the `ELSE`, else `NULL`. In the
  simple form a `WHEN` matches when its value equals the operand as `=` does: `NULL` matches
  nothing, `NaN` does not match itself, an integer matches a float of the same value (`1` and
  `1.0`), and `'1'` does not match `1`; the operand is evaluated once. In the searched form a
  `WHEN` matches when it is `true`; `false` and `NULL` do not match. A `WHEN` of any other type
  fails the statement in the places `value-semantics.md` §2 names (in a statement that writes: a
  write clause, a `WITH` item, an `UNWIND` source, a sort key of a `WITH`) and elsewhere does not
  match. `WHEN`s are evaluated in the order written until one matches, and no other `THEN` or
  `ELSE` is evaluated, so an error of evaluation there does not occur. A part that is not
  evaluated is still bound: an unknown variable there is refused, and a parameter there must be
  supplied. The branches may give values of different types. [oC; Grax decision]
- Returning a list that `collect` built copies it, so it needs about twice the list's size of the
  statement's memory budget, and about three times when a `WITH` takes the list and a later `RETURN`
  gives it (6.4).
- The variable of a variable-length relationship is a list of relationships.
- A relationship is used at most once within one `MATCH` clause; another clause may use it again
  (5.2).
- `SKIP` and `LIMIT` must evaluate to a non-negative integer, or the statement fails with an invalid
  argument. A parameter that is not supplied is an unknown-parameter error.

## 6. Errors

### 6.1 Categories

Every error is one of the following kinds, each with a position (6.2). Only the first error is reported.

| Kind | When | Public error class |
|---|---|---|
| *unexpected character* | a character that begins no token | syntax error |
| *unterminated string* | a string with no closing delimiter | syntax error |
| *invalid escape* | a backslash followed by a character that is not a recognised escape | syntax error |
| *invalid number* | an integer outside the i64 range, or a float that is not finite | syntax error |
| *unterminated parameter* | `$` not followed by an identifier start | syntax error |
| *unterminated comment* | a `/*` with no `*/` | syntax error |
| *unexpected token* | the parser met a token that cannot continue the construct being parsed (this includes end of input) | syntax error |
| *nesting too deep* | a statement past one of the limits of 6.3 | request too large |
| *unsupported clause* | `MERGE`, `CALL` or `OPTIONAL` where a clause may start (6.1.1) | unsupported statement |
| *read after write* | a `MATCH` after a write clause in the same part with no `WITH` | syntax error |

The kind names, their assignment to the situations above and the public class assignment are [Grax decision (§9.15)]; openCypher defines no error kinds. A kind carries a payload, which a golden also checks: *unexpected character* the character; *invalid escape* the character after the backslash; *unexpected token* the kind of the offending token; *unsupported clause* the keyword in upper case (`MERGE`, `CALL`, `OPTIONAL`); *invalid number* a reason text (wording accepted when accurate about the kind and position). A lexical error found while parsing is
reported as itself (its kind and position), not wrapped in a different kind.

#### 6.1.1 Unsupported clauses

`MERGE`, `CALL` and `OPTIONAL` (as in `OPTIONAL MATCH`) are rejected at the keyword token with kind
*unsupported clause*, naming the keyword in upper case. They are rejected wherever a `MATCH` clause could
begin and also where a write clause could begin (so `CREATE (a) MERGE (b) RETURN b` reports `MERGE`, not
a structural error). [Grax decision (§9.12)]

### 6.2 Positions

The reported position is a span `[start, end)`.

| Kind | Position | Source |
|---|---|---|
| unexpected character | the one offending character (its UTF-8 length) | [Grax decision (§9.15)] |
| unterminated string | from the opening delimiter to the end of the source | [Grax decision (§9.15)] |
| invalid escape | from the backslash through the character after it (that character's full UTF-8 length) | [Grax decision (§9.15)] |
| invalid number | the whole numeric literal | [Grax decision (§9.15)] |
| unterminated parameter | the `$` only | [Grax decision (§9.15)] |
| unterminated comment | from the `/*` to the end of the source | [Grax decision (§9.6)] |
| unexpected token | the offending token; at end of input the empty span at the source length | [Grax decision (§9.15)] |
| nesting too deep | the token at which the limit of 6.3 is found to be exceeded | [Grax decision (§9.15)] |
| unsupported clause | the keyword token | [Grax decision (§9.15)] |
| read after write | the `MATCH` token | [Grax decision (§9.15)] |

The **offending token** of *unexpected token* is the first token, scanning left to right, that cannot
extend any valid prefix of the grammar of sections 3 to 5. A statement must end at end of input: once a
complete statement has been read, any further token (including a second `MATCH` after a `RETURN`, or an
`UNWIND` after a write clause) is the offending token, and at end of input the offending token is the
end-of-input token. [Grax decision (§9.15)] The message text (the human description of the
kind and position) is not fixed by this document; wording is accepted when it is accurate about the kind
and the position.

### 6.3 Nesting limit

An expression is parsed through one entry point; each active entry is one level of nesting. The levels are
entered by: the whole expression, each parenthesised sub-expression, each operand of a prefix `NOT` or `-`,
the right operand of a binary operator, each function argument, each list element, each property-map value,
the argument expressions of `SKIP`, `LIMIT`, `WHERE`, and each part of a `CASE` (its operand, each
`WHEN` and `THEN`, and the `ELSE`). The limit is 64 levels.

A chain does not nest, but it can make the expression tree tall, so the **height** of the tree is limited
too, to 96. A literal, parameter or variable has height 1. An operator, postfix, function call, list or `CASE` is one
higher than its tallest operand or part, and parentheses add nothing. So `1 + 1 + ...` may have 96 terms. A run of
`AND`, or of `OR`, is held as a balanced tree: n operands add at most log2(n), rounded up, to the tallest.
A chain of more than 95 operators other than `AND` and `OR` (e.g. `+`) is refused; use `IN` or a list
parameter instead of long chains.

A whole statement is also limited to:

- **200 operators**, counted together: each relationship of a `MATCH` pattern, each write clause (`CREATE`,
  `SET`, `REMOVE`, `DELETE`, `DETACH DELETE`), and each `MATCH` path without a relationship, except the first
  path of a part's first `MATCH`. What one `CREATE` clause lists is not counted, however long.
- **64 parts**, which `WITH` separates.

Exceeding any of these limits is the *nesting too deep* error: nothing of the statement runs, and the message
names what there is too much of. These limits are set for the 8 MiB stack that Grax gives its own threads. A
program that uses the library and runs statements on a thread of its own needs 8 MiB there in a debug
build; a release build runs within 2 MiB. Separately, a list that an expression builds
may nest at most 64 lists deep, over all parts; a deeper one is a resource limit error when the statement
runs. [Grax decision (§9.15)]

### 6.4 Memory limits

A text or list that an expression builds may take at most a sixteenth of the database's memory
budget, but a limit of no less than 4 MiB and no more than 64 MiB. This counts the bytes of its text
and, for a list, a slot for each element besides what the element holds. It applies to a text joined
with `+`, the numbers and booleans in it counting as their text, to a list joined or extended with `+`,
to a list literal and to the list of an `UNWIND` literal. A list written after `IN` is not a built value: the result is that of comparing
item by item, though its brackets still count as one level of nesting. A value that is read, copied
or gathered by `collect` has no limit of its own, so a list built around one that is over the limit
is refused. `labels()` and `keys()` read stored names and are not limited.

The values that a statement keeps are charged to the memory budget, a large one before the next is
made, and a statement that would pass the budget is refused; values in flight, small amounts, and
what the allocator adds come on top. Charged are a value an item of `WITH` or `RETURN`
takes until the row is replaced, and the properties a `CREATE` or `SET x = {..}` is about to store. A
variable that `WITH` carries on under its own or another name is not another value; one that `RETURN`
gives is copied into the answer. Small amounts are not counted one by one, so small properties and
intermediate values may be left out. A statement close to the budget can fail for it.

A statement that is cancelled or past its deadline stops also while it works on one row, but one
step over a very large value, such as copying it, searching it or ordering it, runs to its end first.

Either limit is a resource limit error, and a writing statement then stores nothing. Over a server,
one value of an answer is limited besides to 1 MiB as encoded.

## 7. Query-statement classes (informative)

A statement is read-class (a query with no write clause, and `EXPLAIN` of anything), write-class (a query
with a write clause, `PROFILE` of it) or DDL (index DDL). `EXPLAIN` adds no names to the store: where a later
part matches a label, relationship type or property key that only an earlier part writes and the store does not
yet hold, the plan it shows matches nothing there, while running the statement does. This is informative here and not a golden
subject. (`statement.rs:36-37`, `statement.rs:82`)

## 8. Worked examples (for reader orientation, not goldens)

1. `1..5` is tokens `1`, `..`, `5`. `1.5` is a float. `1.5e10` is a float.
2. In `1 +` the end-of-input token is at `[3, 3)`.
3. `NOT a = b` is `Not(Binary(equal, a, b))`.
4. `MATCH (a) UNWIND [1,2] AS x RETURN x` is rejected at `UNWIND`: not a reserved position, and the part
   needs a `RETURN`.

## 9. Decided rules (2026-12-13)

Each rule below was decided on 2026-12-13. It gives the openCypher reading, what the implementation does
(`file:line`, in `crates/grax-query/src`) and the decision. Sections 0 to 8 cite these rules as
`Grax decision (§9.N)`.

**9.1. Precedence tier of `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS`, `IS [NOT] NULL`.** openCypher
EBNF: these string/list/null operators bind *tighter* than arithmetic and unary minus (so `a + b IN c` is
`a + (b IN c)` and `-a IN b` is `-(a IN b)`). Code: they sit in the comparison tier, looser than `+ -`
(`parser.rs:6-18`, `parser.rs:48`, `parser.rs:359-396`), so `a + b IN c` is `(a + b) IN c`. The code
comment calls the table a convention and not pinned by any decision. Note that by the same EBNF `a IN b + c` is `(a IN b) + c`; the code gives `a IN (b + c)`. Decision: keep the code (comparison tier), because `x + 1 IN list` then reads as the arithmetic result tested against the list,
the less surprising grouping; this is a deliberate Grax rule.

**9.2. Comparison chaining.** openCypher: `a < b < c` means `a < b AND b < c`; likewise `a = b = c`.
Code: a plain left-associative binary tree `(a < b) < c` (`parser.rs:325-358`). The same applies to the other operators of the tier (`a IN b IN c` is `(a IN b) IN c`). Decision: keep the code (left-associative binary); document that chained comparison is not conjunction.

**9.3. Both-arrow relationship `(a)<-[:R]->(b)`.** The openCypher EBNF accepts it (the both-arrow alternative; its semantics were not confirmed here). The error carries `found` = the `>` token kind (`parser.rs:897-903`) while its span covers the whole pattern. Code rejects it with *unexpected token* positioned on the **whole relationship pattern**,
not on a single token (`parser.rs:863-905`, error return at 897-903). Decision: keep the rejection (clear error beats a
direction nobody meant), and fix the rule: kind *unexpected token*, position the whole relationship
pattern `<-[:R]->`.

**9.4. Relationship pattern subset.** openCypher also allows type alternatives `[:A|B]` and named paths.
Code requires at most one type. Decision: keep as a v1 subset; the spec lists them as unsupported. The bracket-less
forms `-->`, `--`, `<--` are accepted (section 4).

**9.5. Identifier rules.** openCypher: Unicode identifiers, backtick quoting, and any word usable as a
schema name. Code: ASCII only, no backticks, and a keyword cannot be a label, key or type
(`lexer.rs:9-11`, `lexer.rs:500`, `lexer.rs:514`, `parser.rs:280`). No accepted decision record covering this was located. Decision: keep (v1 subset), and state that
`n.order`, `:Index` and the like are rejected.

**9.6. Comments.** `//` and `/* */` are comments, as in openCypher (section 2.1). The query log replaces
each with one space, since a comment may hold a value that the literal rule would not see.

**9.7. String escapes.** openCypher also has `\b`, `\f`, `\uXXXX`, `\UXXXXXXXX`; code has only
`\\ \' \" \n \t \r` and reports every other escape as invalid (`lexer.rs:409-460`). Decision: keep.

**9.8. Numeric literals.** openCypher has hex and octal integers and the leading-dot float `.5`; code
has neither, and additionally rejects a float literal that is not finite and an integer beyond i64
(`lexer.rs:346-405`). Rules about `1..5` and a dangling exponent are stated in 2.4 and follow the
openCypher tokenisation. Decision: keep; the finite-literal rule is Grax's, and the integer range is
the stored integer's.

**9.9. Parameter names.** openCypher allows `$0`; code requires an identifier after `$`
(`lexer.rs:475-489`). Decision: keep.

**9.10. Expression subset.** The parser also accepts a lone `*` argument for any function name, not only `count` (`parser.rs:580-600`; the abstract-syntax documentation says the binder rejects other names); openCypher's `count(*)` is a dedicated production. The constructs listed in 3.2 as not parsed (`XOR`, `^`, unary `+`, `=~`,
map literals as expressions, indexing and slicing, comprehensions, quantifiers, pattern
predicates, `count(DISTINCT x)`, namespaced functions). Code accepts none of them (`ast.rs:1-18`,
`parser.rs:298-420`, `parser.rs:580-604`). The code comment states the list-literal is the single addition
beyond the original scope. Decision: keep as a v1 subset.

**9.11. Statement subset.** Not accepted: `RETURN *`, `WITH *` (`parser.rs:1227-1233` and the unexpected-token path of the primary-expression parser), `ASCENDING` and
`DESCENDING` (`parser.rs:1247-1268`), a trailing `;` (lexed but no rule accepts it), parameter pattern
maps, `SET n = $props` and `SET n += $props` (ADR-069's forms are literal maps only in the code,
`statement.rs:240-246`), general `SET` and `REMOVE` targets (`parser.rs:977`, `parser.rs:1051`), `UNION`,
`FOREACH`, `LOAD CSV`. Decision: keep as a v1 subset; the code comment says widening the SET map form
would need a separate justification.

**9.12. Rejected clauses `MERGE`, `CALL`, `OPTIONAL`.** openCypher has all three. Code rejects them at
the keyword with kind *unsupported clause* (`parser.rs:742-744`, `parser.rs:778-780`, `parser.rs:787`);
no accepted decision record covering it was located.
Decision: keep; the rejection and its kind, class and position are the stated rule.

**9.13. Index DDL syntax.** `CREATE INDEX ON :Label(prop)` and `DROP INDEX ON :Label(prop)` are not in
openCypher 9; they are the older reference-implementation form. Code: `parser.rs:1194-1226`. The decision
record on DDL (ADR-029) is cited only for auto-commit behaviour (`statement.rs:118`), not for syntax.
Decision: accept as Grax's DDL syntax.

**9.14. Span, token and abstract-shape conventions.** openCypher defines no source spans, token catalogue (2.5) or abstract syntax (3.3, 5.8); the names and shapes there are the implementation's type definitions. Code: byte-offset half-open
spans (`span.rs:9-24`), an end-of-input token with an empty span (`lexer.rs:162-167`), the composite-node
span rules and parenthesis widening (`parser.rs:552-566`), and the Unicode whitespace set
(`lexer.rs:336-340`). Decision: accept as stated in 1 and 3.3.

**9.15. Error taxonomy, positions and the nesting limit.** openCypher defines no error kinds or
positions. Code: the kinds of 6.1 (`lexer.rs:126-141`, `parser.rs:81-111`), the public classes
(`lexer.rs:143-153`, `parser.rs:116-127`), the positions of 6.2 (`lexer.rs:156-290`, `lexer.rs:409-490`,
`parser.rs:268-300`), first-error-only, and the limits of 6.3 (the constants `MAX_EXPR_DEPTH`,
`MAX_EXPR_HEIGHT`, `MAX_OPERATORS` and `MAX_PARTS` in `parser.rs`). Decision: accept as stated.

**9.16. The unbound-create diagnostic (binding, not parsing).** The one benchmark-surface snapshot
(the unbound `CREATE` fresh-node warning) is a binder diagnostic, not a lexer or parser product: its
identity, severity, message and the span `[46, 64)` covering `(b:Person {key:2})` in the statement
`MATCH (a:Person {key:1}) CREATE (a)-[:KNOWS]->(b:Person {key:2})` are pinned only by the test and its
doc comment (`tests/phase6b_snap.rs`). The code's trigger (`bind.rs:1086-1115`): inside a `CREATE`, a node pattern whose variable is not already in scope and which has at least one label or one property yields exactly one warning whose span is the node pattern; an anonymous node with a label or property (`(:L)`) is not warned. Decision: the diagnostic is accepted as the binder behaves today: it fires exactly as described in the
previous sentence (a `CREATE` that introduces a new node with at least one label or property), and its span
is the node pattern.

**9.17. `NOT` and label tests accepted more widely than openCypher.** openCypher: `NOT` only as a prefix
of a comparison-level expression; labels only once at the end of a property chain (`a.b:L`). Code: `NOT` is
a prefix at any operand position (`parser.rs:427-460`, the `NOT` arm from 429), so `a = NOT b` parses, and the postfix loop
continues after a label test (`parser.rs:462-494`), so `a:L.b` parses. Decision: keep the code and
state the wider acceptance (it only accepts extra, still unambiguous, inputs).
