# Grax wire format

> **Version authority:** this document is the baseline. Later versions may add result or
> operation shapes only by incrementing `format_version` and updating every supported codec,
> compatibility fixture, range, migration note, and fail-closed negotiation as required by
> the new shape.

## Value encoding

The grammar in this section is normative. Encoders emit the canonical form; decoders reject
non-canonical alternatives.

**Envelope.** A non-native value is EXACTLY `{"$grax":"<tag>","v":<payload>}` — precisely two members,
`$grax` a known tag string, `v` the payload. Decode is STRICT: an object is an envelope iff it has a
`$grax` member; then it MUST have exactly `{$grax, v}` (reject extra/missing members, a non-string tag,
an unknown tag, duplicate keys). serde_json's ordinary map decoding accepts duplicate keys with the
last value winning; this decoder instead rejects them via a checking visitor.

**Native (no envelope), used iff unambiguous:**

- `null`; `true`/`false`.
- Integer with `|n| ≤ 2^53−1` → JSON number.
- Finite float that is NOT `-0.0` → JSON number.
- String → JSON string.
- **List → ALWAYS a JSON array `[<WireCell>…]`** — every element is encoded recursively as a
  `WireCell` (so a native element stays plain and a tagged element is an envelope, e.g.
  `collect(node)` → `[{"$grax":"node",…}, …]`). There is deliberately **no `list` tag**: a JSON array
  is unambiguously a list, and an array element that is itself an object with a `$grax` member is an
  envelope by the envelope rule.
- Map whose keys NONE start with `$grax` → JSON object `{<key>:<WireCell>…}` (values recursive).

**Canonical `<ID>` (NodeId/EdgeId, `u64`).** Decimal string matching `0|[1-9][0-9]*` (no leading `+`/
`-`, no leading zeros except the single `"0"`), parsed via `u64::from_str` and rejected on overflow.
`<UUID>` = lowercase 32-hex of the `u128` (no dashes). JS-unsafe `int` tag payload = an `i64` in the
same canonical decimal shape (allowing a single leading `-`), rejected if it is actually JS-safe.

**Depth counting (exact).** `depth` starts at 0 for the top-level `WireCell`. Entering the elements
of a list, the values of a map, or the recursive payload of an entity envelope (a node/edge `props`
map, a path is a leaf) increments `depth` by 1. Scalars (null/bool/number/string/int/f64/bytes) add
no depth. Decode and encode both reject `depth > 64` with a typed error.

**Tags (exhaustive):**

- `int`: `v` = decimal string of an `i64` whose `|n| > 2^53−1`. Decode: strict `i64::from_str` (reject
  leading `+`, leading zeros except `"0"`/`"-0"`→ actually `-0` invalid for int, empty, non-digits,
  overflow). Used ONLY for JS-unsafe ints (a JS-safe int is always native), so an `int` tag whose value
  is in JS-safe range is a decode error (non-canonical).
- `f64`: `v` ∈ EXACTLY {`"nan"`,`"inf"`,`"-inf"`,`"-0"`}. `nan`→NaN, `inf`→+∞, `-inf`→−∞, `-0`→`-0.0`
  (bit-distinct from `+0.0`). No other string accepted. A finite non-`-0.0` float is always native, so an
  `f64` tag is used ONLY for those four.
- `bytes`: `v` = STANDARD base64 WITH padding (`base64::engine::general_purpose::STANDARD`). Decode
  rejects non-canonical (wrong padding, invalid alphabet, trailing bits).
- `node`: `v` = `{"db":<UUID>, "id":<ID>, "labels":[<name>…], "props":{<name>:<WireCell>…}}`.
- `edge`: `v` = `{"db":<UUID>, "id":<ID>, "type":<name>, "src":<ID>, "dst":<ID>,
  "props":{<name>:<WireCell>…}}`.
- `path`: `v` = `{"db":<UUID>, "nodes":[<ID>…], "edges":[<ID>…]}` (k edges ⇒ k+1 nodes; validate).
- `map`: the ESCAPE for a user map with ≥1 key starting with `$grax`; `v` = the user map VERBATIM (its
  keys taken literally on decode, including `$grax`-prefixed ones). A user map with no `$grax` key is
  native; a user map that is `$grax`-keyed is ALWAYS wrapped in `map`.
- **`<UUID>`** = lowercase 32-hex string (no dashes) of the `u128` `DatabaseId`. **`<ID>`** (NodeId/
  EdgeId, `u64`) = decimal string. **`<name>`** (label/type/prop-key) = the RESOLVED string from the
  `EntityNameResolver`.

**Recursion depth** ≤ **64** enforced on BOTH encode and decode; deeper ⇒ typed error. Base64 decode
allocates bounded by the input length and the single-value cap.

**Single-value size.** `MAX_VALUE_BYTES` is 1 MiB (`1 << 20`) per encoded `WireCell` of an answer.
Encode uses a byte-counting writer. Decode performs a raw-span preflight before allocating a string,
bytes, array, or map payload. An over-limit cell is a typed error.

**Request parameter size.** A top-level parameter that is a list or map may encode to
`MAX_PARAMETER_BYTES`, 16 MiB (`16 << 20`); the whole-request cap, 4 MiB by default, is reached first
unless it is raised. Every other parameter, and every text, byte value and map key inside a list or
map, stays within `MAX_VALUE_BYTES`, each measured as it would be on its own, so that a parameter
cannot bring in a text that no answer can return. In JSON a text or byte value over its limit, or a
tag or payload of a tagged value, is refused before it is copied; a map key is read first and is
bounded by the request cap. Over gRPC the message is already decoded, texts included, when the limit
is checked, and the check prevents the second copy.

A stored list or map can therefore be larger than one answer value may be: returning it is
`ResponseBufferOverflow`, and a list is read element by element with
`MATCH (n) WITH n.key AS list UNWIND list AS x RETURN x`.

**Request parameters.** Parameters use the same `WireCell` grammar and accept tagged `int`, `f64`,
`bytes`, list, and map values. Entity tags (`node`, `edge`, and `path`) are rejected because
`grax_core::Value` has no entity variant.

## Transport-neutral consumer result and failure seam

`grax-wire` is the shared, runtime-free leaf both [`grax-server`](../crates/grax-server/README.md)
and `grax-cli` consume — no `grax-query`, `grax-server`, or async-runtime dependency
(`leaf_crate_has_no_query_facade_server_or_runtime_dependency` is the executable guard). See
[`grax`](../crates/grax/README.md) for the in-process core library this wire contract lets a network
caller reach the same engine as. Its `consumer` module is the **inward** boundary: it turns an
already-decoded wire representation into one owned, transport-neutral client result, over entry
points including `consume_json_response`, `consume_json_ndjson_read`, `consume_proto_terminal`,
`consume_proto_run`, `consume_json_failure`, `consume_proto_failure`, and
`fold_terminal_envelope`, the shared fold both the NDJSON and protobuf
read-stream consumers reuse for their terminal record.

Every success path produces a `ConsumerOutcome`:

| Variant | Meaning |
|---|---|
| `Rows` | A read query's tabular result. |
| `Write` | A write query's tabular result (distinct from `Rows` — same shape, different lane). |
| `Ddl` | An asynchronous index-DDL registration. |
| `Plan` | A completed `EXPLAIN`/`PROFILE` document. |
| `Committed` | A definitive success acknowledging an already-durably-committed statement whose full detailed result could not be delivered (ADR-037). |

`ConsumerOutcome::Committed` is never presentable as a failure — by construction it is only
produced for a mutation that has already fully happened.

`consume_json_ndjson_read`/`consume_proto_run`'s read-stream fold returns a `ReadOutcome`, not a bare
`ConsumerOutcome`, since a read stream's terminal record can end the stream three ways: `Outcome
{ outcome: ConsumerOutcome::Rows, reason: None, handle, effective_deadline }` (a clean completion),
`Outcome { outcome, reason: Some(..), handle, effective_deadline }` (an early, non-error completion —
the accumulated rows are still meaningful, tagged with which of the five reasons ended it), or
`Failure { failure: ConsumerFailure, handle, effective_deadline }` (a decoded mid-stream error; a
read changes nothing, so its outcome is never in doubt). `handle`/`effective_deadline` mirror the terminal envelope's own
optional metadata on EVERY arm, including `Failure` (an earlier version dropped
them on the Error path specifically) — carried through rather than discarded. Live query producers emit
a populated effective deadline when one was snapshotted at admission, and a `Reason` or `Error` terminal
when that is the query's winning outcome; they always echo the request's populated handle.

Three failure concepts are deliberately kept apart:

| Concept | Meaning | Owner |
|---|---|---|
| `ConsumerError` | The decoded input is not a well-formed logical response. | `grax-wire` |
| `ConsumerFailure` | The server executed and reported a sanitized error. | `grax-wire` |
| Transport loss | The request's fate is genuinely unknown. | `grax-cli` only |

A truncated or malformed response is "this is not a well-formed response," never a statement about
what was stored (ADR-049), and nothing in this crate decides that. A well-formed `ConsumerFailure` is
the server's own decision, reported; where the server could not tell whether a change was stored,
that decision is the code `OUTCOME_UNKNOWN` (see "Unknown outcomes"). Apart from it, ADR-037's
`OutcomeUnknown` is a **client-side** (SDK/CLI) classification: a client that dispatched a write,
then lost the connection before the response arrived, cannot know whether the write committed.
`grax-cli` makes it when a send or receive never completes, and treats an `OUTCOME_UNKNOWN` answer
the same way.

**Ownership boundary.** `grax-wire` plus `grax-server` own decoding, validation, and the sanitized
success/failure vocabulary above. `grax-cli` owns everything downstream of a decoded
`ConsumerOutcome`/`ReadOutcome`/`ConsumerFailure`/`ConsumerError`: transport I/O, the real
client-side `OutcomeUnknown` classification ADR-037 defines, retries, presentation, and REPL
behavior.

## Examples

The examples use database UUID `00000000000000000000000000001234`.

### Node

```json
{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"age":36,"name":"Ada"}}}
```

### Edge

```json
{"$grax":"edge","v":{"db":"00000000000000000000000000001234","id":"5","type":"KNOWS","src":"42","dst":"43","props":{"since":2026}}}
```

### Path

```json
{"$grax":"path","v":{"db":"00000000000000000000000000001234","nodes":["42","43"],"edges":["5"]}}
```

### `collect(node)`

A list is still a native JSON array; its node elements are envelopes:

```json
[{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"42","labels":["Person"],"props":{"name":"Ada"}}},{"$grax":"node","v":{"db":"00000000000000000000000000001234","id":"43","labels":["Person"],"props":{"name":"Grace"}}}]
```

### JS-unsafe integer and lookalike string

These values decode distinctly:

```json
{"$grax":"int","v":"9007199254740992"}
```

```json
"9007199254740992"
```

### Exceptional floating-point values

Negative zero and NaN are:

```json
{"$grax":"f64","v":"-0"}
```

```json
{"$grax":"f64","v":"nan"}
```

Positive zero remains the native JSON number `0.0`. Positive and negative infinity use `"inf"` and
`"-inf"` respectively.

### Bytes

The bytes `[0x00, 0x01, 0x02, 0xff]` use STANDARD padded base64:

```json
{"$grax":"bytes","v":"AAEC/w=="}
```

### User map with a reserved-prefix key

The payload keys are literal and round-trip unchanged:

```json
{"$grax":"map","v":{"$grax-user":"literal","plain":1}}
```

## `POST /query`

The request needs `Content-Type: application/json`. Its body is one JSON object:

```json
{"query_handle":"ABEiM0RVZneImaq7zN3u_w","requested_deadline":null,"statement":"RETURN 1 AS n","params":{},"mode":"read","framing":"ndjson","format_version":3}
```

Every member except `requested_deadline` is required, and no other member is accepted.
`query_handle`, `requested_deadline` and `format_version` are described under "Versioning and byte
limits".

| Member | Value |
|---|---|
| `statement` | the statement text |
| `params` | an object from parameter name to value, in the value encoding above; `{}` for none |
| `mode` | `auto`, `read` or `write` |
| `framing` | `json` or `ndjson` |

`read` refuses a statement that writes (`INVALID_QUERY`) and an index change
(`DDL_REQUIRES_AUTO_COMMIT`). `auto` and `write` accept every statement.

### Answers

A completed request answers 200. With `json` framing the body is one object, sent as
`application/json`:

```json
{"format_version":3,"handle":"ABEiM0RVZneImaq7zN3u_w","effective_deadline":{"timeout_ms":30000,"clamped":false},"body":{"kind":"rows","columns":["n"],"rows":[[1]],"stats":{"rows_returned":1}}}
```

`handle` is the request's `query_handle`. `effective_deadline` is the deadline applied,
`{"timeout_ms":N,"clamped":B}`, or `null`; `clamped` says that the request asked for more than the
server allows. `body` is one of:

| `kind` | Other members | For |
|---|---|---|
| `rows` | `columns`, `rows`, `stats` | a read |
| `write` | `columns`, `rows`, `stats` | a write |
| `ddl` | `job_id`, `index_id`, `generation`, `state` | an index change; `state` is as for `GET /index-jobs/{id}` |
| `plan` | `plan` (a plan document) | `EXPLAIN` or `PROFILE` |
| `committed` | none | a change that was saved but whose full answer could not be delivered |

`columns` is a list of names, `rows` a list of rows, each a list of values in column order, and
`stats` is `{"rows_returned":N}`. `PROFILE` of an index change is refused as `UNSUPPORTED_STATEMENT`.

With `ndjson` framing the answer is sent as `application/x-ndjson`, one JSON object a line. A read
gives a `header`, then zero or more `row` records, then one `terminal`:

```json
{"kind":"header","format_version":3,"columns":["n"]}
{"kind":"row","values":[1]}
{"kind":"terminal","format_version":3,"handle":"ABEiM0RVZneImaq7zN3u_w","effective_deadline":{"timeout_ms":5000,"clamped":false},"body":{"kind":"clean","stats":{"rows_returned":1}}}
```

The terminal's `body` is `{"kind":"clean","stats":..}`,
`{"kind":"reason","reason":R,"stats":..}` for a stream that ended early (`R` is `deadline`,
`cancelled`, `disconnect`, `administrative_termination` or `commit_critical`), or
`{"kind":"error","code":..,"message":..}`. A stream that ends without a terminal is incomplete.

Every other statement gives one line: the same object as with `json` framing, with no record
`kind` around it.

### Failed requests

A request turned away before the statement is admitted (a bad body, a syntax error, a statement that
`read` mode refuses) is answered with an error response (see "Error responses"). A statement is
admitted as soon as it has been parsed and accepted, before names are resolved and before it runs.
From then on a failure of the statement is answered with a terminal object, under the HTTP status of
its code (only a failure to build or encode the answer itself, or to find room for a plan, is still
an error response):

```json
{"format_version":3,"handle":"ABEiM0RVZneImaq7zN3u_w","effective_deadline":{"timeout_ms":5000,"clamped":false},"body":{"kind":"error","code":"INTERNAL_ERROR","message":"An internal error occurred."}}
```

One failure is answered with an error response instead: a `PROFILE` that fails while running and
has a partial plan to send (see "Partial PROFILE failures"). A terminal object's `body` is of kind
`error` or `reason`, as above, and it never has a `partial_plan`. A `reason`
answer has status 504 for `deadline` and 503 for `cancelled` and `administrative_termination`. With
`ndjson` framing the last line is the terminal record; a `header` may come before it, also under a
status other than 200. Once a 200 stream has started, the status cannot change and the failure is in
the terminal record. Such a stream can also be cut with no terminal, when a row or the terminal
itself cannot be encoded. A client must be able to read both shapes.

## Versioning and byte limits

Every request and every response carries a top-level `format_version`; `WireVersion::CURRENT` equals
3 and defines no compatibility range. Version 3 replaces version 2: neither side accepts the other
version, so a server and its clients are upgraded together. A request decoder first reads the raw field without
materializing the remaining request and returns `UnsupportedVersion` for every unequal value. An
equal value proceeds to control-field and structural decoding.
The mandatory query handle is validated immediately after the version check; the optional requested
deadline is structurally decoded before any parameter is converted. Response decoders perform the
same client-side check before decoding the response body, so an unsupported response is also
`UnsupportedVersion`. Response encoders always stamp `WireVersion::CURRENT`.

### Query handle and requested deadline

Every query request must supply `query_handle`: the unpadded base64url encoding of exactly 16 bytes
produced by a cryptographically secure random number generator (128 CSPRNG bits). Receivers validate
the encoded shape and canonical form but cannot verify the producer's entropy provenance. The
canonical representation is exactly 22 ASCII characters from
`A-Z a-z 0-9 - _`; the final sextet's four unused bits must be zero. Missing, null, malformed, or
noncanonical handles are rejected with `InvalidArgument` before parameter decoding.

`requested_deadline` is optional. Missing or JSON `null` means no caller-supplied duration; an object
`{"timeout_ms": N}` carries a structural `u64` millisecond request. Zero is structurally valid here
but the server policy rejects it with `InvalidArgument` before admission. Malformed objects/scalars
and integers beyond `u64` are request decode failures. Values above the server maximum are clamped
when the live transport policy is applied; gRPC's `grpc-timeout` metadata remains an equivalent
transport input.

### HTTP owner cancellation

`POST /query/cancel` accepts the established versioned owner-control body:

```json
{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","control":{"reserved":{}}}
```

The handle must be canonical. `control.reserved` remains bounded, permission-ready metadata and
carries no authority under the V2 loopback/anonymous binding. A first control against an active query
cancels its registered execution token; a concurrent or later repeat while that entry is still active
receives the same payload-free acknowledgement:

```json
{"format_version":3}
```

Idempotency is effect-only: the token transitions at most once and a repeat cannot rewrite the
query's terminal outcome. Once the entry is retained, or when the target is forged or not owned by
the V2 loopback/anonymous owner, the response is the same sanitized `InvalidArgument` error. No
existence or ownership detail, handle value, or control metadata appears in the response or access
log.

### Build identity

`GET /health` (and `HealthResponse`, fields 10 to 12) also says what build is answering. The three
members follow `capabilities` and all are required:

| Member | JSON | Protobuf | Value |
|---|---|---|---|
| `storage_engine` | string | `string` | The storage engine of the server's build, 1 to 64 bytes. It is for display; a client does not branch on it. |
| `schema_version` | integer | `uint32` | The storage schema version of the build, 1 to 4294967295. |
| `build_version` | string | `string` | The server's version, 1 to 64 bytes. |

A missing, `null`, wrong-type or out-of-bounds member refuses the whole document. Protobuf cannot tell an
empty string or a zero from an absent field, so both forms refuse them. An open store is always of the
build's engine and schema version, since both are checked at open.

### Storage health

After the identity members come `storage_health` (field 13) and `memory_pressure` (field 14), both
required. Both are of one reading of the store, which the server takes about once a second.

`storage_health` is an object (`StorageHealth` in protobuf):

| Member | JSON | Protobuf | Value |
|---|---|---|---|
| `state` | string | enum, 1 | `healthy`, `stalled`, `unknown`, `write_unavailable` or `failed`; required |
| `observed_state` | string | `optional` enum, 2 | the same values: what the last reading found |
| `observed_age_ms` | integer | `optional uint64`, 3 | milliseconds before this answer that the reading began |
| `background_errors` | integer | `optional uint64`, 4 | the storage engine's count of failed background work |

`state` is what the server acts on: the last reading, raised by its write and read checks and by a
failure the store has recorded, and `unknown` once the reading is too old unless such a failure stands.
`observed_state` and `observed_age_ms` come together or not at all, and `background_errors` only with
them. All three are absent until a first reading ends; the count also when it could not be read, so that
an unread count is never a zero. The two integers are 64-bit: a reader keeps them exact.

`memory_pressure` is `clear`, `pressured` or `unknown`. `unknown` claims neither: the pressure was not
read, or a clear reading is too old to stand.

A `null`, wrong-type or unknown member, or an unknown value, refuses the whole document, and so does a
broken pairing. In protobuf an unspecified or unknown enum number refuses it, and so does an absent
`storage_health`. While a reading is current and no further failure is recorded, answers from it are equal
in every member of the two but `observed_age_ms`, which is computed for each answer. `observed_state` and
`background_errors` never change for one reading.

### Readiness

After the storage members come `readiness` (field 15), `reasons` (field 16) and `generation` (field 17),
all required.

| Member | JSON | Protobuf | Value |
|---|---|---|---|
| `readiness` | string | enum `Readiness` | `ready`, `degraded` or `not_ready` |
| `reasons` | array of strings | repeated enum `ReadinessReason` | every condition that holds, most severe first |
| `generation` | integer | `uint64` | a 64-bit number; a reader keeps it exact |

The reasons, most severe first: `lifecycle_failed`, `stopped`, `stopping`, `draining`, `storage_failed`,
`write_unavailable`, `write_check_failing`, `read_check_failing`, `storage_unknown`, `maintenance`,
`writer_stopped`, `scheduler_stopped`, `stalled`, `memory_pressure`, `scheduler_failing`. `maintenance` holds
while a compaction refuses new reads; nothing produces `writer_stopped` yet. In protobuf `maintenance` is
number 15: the numbers of the enum do not give the order. The list is in this order with none twice, and it
gives the answer: an empty list is `ready`, `scheduler_failing` alone is `degraded` (the server still takes
work), and anything else is `not_ready`. A list out of order, a repeat or an answer the list does not give
refuses the whole document, as does an unknown value or, in protobuf, an unspecified one.

`state`, the two storage members and these three are read from one snapshot. Answers of one `generation`
are equal in all of them except `observed_age_ms`. The counters of the answer are not part of it. This
holds within one run of the server: the generation starts again after a restart.

#### Held conditions

`stalled` and `memory_pressure` can stay listed after they are last seen: each counts until it has been
seen clear for long enough. After `generation` comes `holds` (field 18), required in JSON and empty when
nothing is held, of the same snapshot as `reasons`.

| Member | JSON | Protobuf (`ReadinessHold`) | Value |
|---|---|---|---|
| `reason` | string | enum `ReadinessReason`, 1 | `stalled` or `memory_pressure` |
| `condition_observed` | string | enum `ConditionObserved`, 2 | `absent` or `unknown` |
| `remaining_ms` | integer | `uint64`, 3 | how much longer the condition must be seen clear, rounded up; never 0 |

`absent` says that the latest observation is current and shows the condition gone; `unknown`, that it
could not be read or is too old. A reason in `reasons` without an entry is active or could not be read.
The entries are in the order of `reasons`. An entry for another reason or for one `reasons` does not
list, a repeat, entries out of order, `remaining_ms` of 0, a missing or unknown member or an unknown or
unspecified value refuses the whole document.

### Capability advertisement

The `GET /health` response (and its gRPC `HealthResponse` mirror) carries a `capabilities` field: a
bounded, open advertisement of `{id, metadata}` entries, where `id` is a bounded stable string (never
a closed enum) and `metadata` is a small bounded key/value map. Entries are sorted by identifier.
The live V2 baseline is exactly:

| Identifier | Metadata | Support fact |
|---|---|---|
| `cap.v2.buffered_terminal` | `grammar=terminal-envelope` | Buffered results use the canonical terminal envelope. |
| `cap.v2.deadline_policy` | `policy=server-default-and-maximum` | One server default/maximum deadline policy applies across transports. |
| `cap.v2.owner_cancel` | `semantics=owner-effect-idempotent` | The owner-cancel operation is effect-idempotent. |
| `cap.v2.query_handle` | `entropy=128-bit-csprng`, `producer=client`, `server_validation=canonical-form-only` | V2 delegates production to the client under the normative 128-bit CSPRNG rule; the server validates canonical form but does not claim to prove client entropy or the stronger V2-ADR-011 server-side guarantee. |
| `cap.v2.streaming_terminal` | `grammar=header-rows-terminal` | Streaming results end with the canonical terminal record. |
| `cap.v2.wire_format` | `version=3` | The wire-version metadata value is exactly 3. |

The encoder emits no query-language capability entries. Later work may contribute additive `cap.*` data
without changing this carrier. Capability output serializes capability metadata and excludes
statement/parameter/query-handle values, registry contents, configuration values or secrets, and
operator inventories.

Entry count and per-entry metadata size are bounded by `grax-wire`'s `MAX_CAPABILITY_*` constants.
`grax-server` additionally caps the canonical JSON and protobuf advertisement encodings at 32 KiB,
and caps the complete health encoding at that advertisement ceiling plus 2 KiB of fixed-envelope
allowance. Malformed, duplicate, conflicting, or oversized snapshots fail health with a sanitized
stable error rather than emitting an ambiguous or oversized success. HTTP `/health` remains exempt
from the unrelated `HttpConfig::max_response_bytes`; gRPC retains its configured whole-message cap
as an additional transport backstop.

The HTTP and codec limits are:

| Limit | Owner and default | Enforcement | Typed error | HTTP status |
|---|---|---|---|---|
| Whole request body | `grax-server::HttpConfig::max_request_bytes`, 4 MiB | While collecting the body, before any decode | `RequestTooLarge` | 413 |
| Cell nesting | `grax-wire::MAX_NESTING_DEPTH`, 64 | Encode and structural decode | Request: `NestingTooDeep` → `InvalidArgument` | 400 |
| Encoded request list or map parameter | `grax-wire::MAX_PARAMETER_BYTES`, 16 MiB | Raw-span preflight before decoding the parameter | `ValueTooLarge` → `InvalidArgument` | 400 |
| Any other request parameter; each text, byte value and map key inside one | `grax-wire::MAX_VALUE_BYTES`, 1 MiB | Raw-span preflight before allocating the value; a map key after reading it | `ValueTooLarge` → `InvalidArgument` | 400 |
| Encoded response cell | `grax-server::ServerConfig::max_batch_bytes`, 1 MiB by default, also bounded by `MAX_VALUE_BYTES` | Non-allocating `CountingWriter` preflight before the response buffer grows | `ResponseBufferOverflow` | 500 |
| Buffered response | `grax-server::HttpConfig::max_response_bytes`, 10 MiB | Capped serialization buffer | `ResponseBufferOverflow` | 500 |
| NDJSON record | `grax-server::ServerConfig::max_batch_bytes`, 1 MiB by default | Capped serialization buffer, including the trailing newline | `ResponseBufferOverflow` | 500 before streaming begins; an already-started stream terminates with a body error |

Limit and validation precedence is fixed:

1. On HTTP the [request headers](#request-headers) are checked first, and a request they refuse is
   answered without its body being read: `Host` and `Origin` (`NotPermitted` / 403), then, for a
   method other than `GET` or `HEAD`, the content type (`InvalidArgument` / 415).
2. The whole-request byte cap is checked next. An over-cap request is `RequestTooLarge` / 413
   without attempting JSON or version decoding.
3. The wire version is checked next. An unsupported version is `UnsupportedVersion` / 400 before
   structural request decoding.
4. Request nesting and parameter size limits are enforced during structural decode.
   `NestingTooDeep` and `ValueTooLarge` are both `InvalidArgument` / 400 at the server boundary.
5. Response per-cell and per-record limits are enforced during encode. An oversized response cell
   or record is `ResponseBufferOverflow` / 500.

A statement past one of the limits of its own size (`query-language.md` 6.3: nesting, expression
height, operators, parts) is `RequestTooLarge` / 413, gRPC `ResourceExhausted`. Nothing of it has run.

**Buffered JSON terminal.** For a plain buffered JSON read, the HTTP
consumer, not the producer, records the read's `Clean` or response-encoding outcome. It does so
after finalizing the buffered response, and only if no earlier winner is recorded. Producer
completion only means execution finished. An execution error is still recorded by the producer, as
before. A completion the consumer can no longer receive, because it was dropped, is recorded as a
disconnect. `Clean` is recorded only once the complete response, including its suffix, fits
`max_response_bytes`. A suffix-only overflow records `Error(ResponseBufferOverflow)`, which matches
the flat 500 `ResponseBufferOverflow` response with zero rows. The finished answer is held in
memory until it has been sent, and is charged to the server's memory ceiling: an answer that does not
fit records `Error(ResourceLimit)` and is answered, like any failure of the statement, with a terminal
object of kind `error` and code `RESOURCE_LIMIT` under 503, with no rows. An earlier winner is
projected through the existing response path instead:

- A deadline whose timer is ready before the consumer observes producer completion wins, and the
  response is the 504 `Deadline` terminal.
- An owner cancellation or administrative termination can win between producer completion and the
  consumer's claim.

Prefix and row encoding failures still record their error before signalling. NDJSON reads, the
gRPC `Run` stream, other read paths and writes keep producer-recorded completion.

Serialized-byte accounting is deliberately separate from queued result memory. Core `RowBatch`
values waiting in the output channel retain their memory-governor charge. Encoded JSON uses
the independent capped serialization buffers and the non-allocating cell counter described above.
There is no additional cumulative counter joining these mechanisms.

## Readiness route

`GET /ready` says whether to send the server work. It answers 200 for `ready` and `degraded` and 503
for `not_ready`, always with the document below. A 503 here carries that document, not an error
response.

| Member | Value |
|---|---|
| `format_version` | the wire version |
| `readiness` | as on `Health` (see "Readiness") |
| `reasons` | as on `Health` |
| `holds` | as on `Health`, empty when nothing is held (see "Held conditions") |
| `generation` | as on `Health` |

All five are required, in this order. The document is read from one readiness snapshot, so within a
`generation` it and a `Health` answer agree in full in `readiness`, `reasons` and `holds`,
`remaining_ms` included. The route reads nothing else and calls no storage
engine: it does not wait for a reading, and a store that no longer answers is listed as
`storage_unknown` once its last reading is too old. The document is at most 2 KiB, and
`max_response_bytes` does not apply to it.

A missing, unknown, `null` or wrong-type member, another version, and everything that refuses
`reasons`, `holds` or the answer they give on `Health` refuse the whole document.

There is no protobuf form and no gRPC call: `Health` carries the same values.

## Request headers

What a client must send for the server to serve a request. The rules are checked in the order of
the rows below, before the body is read or anything of the request runs, and there is no setting
that turns them off. On gRPC they are the listener's, checked before the request-size preflight.

| Rule | HTTP | gRPC |
|---|---|---|
| The server is named by an IP address or `localhost` | exactly one `Host` over HTTP/1.1; `:authority` or one `Host` over HTTP/2 | the same, over `:authority` or `Host` |
| No `Origin` header, whatever its value | required | required |
| `Content-Type` | a method other than `GET` or `HEAD` needs exactly one, of media type `application/json`; parameters are allowed | as gRPC itself requires |

The name is a host with or without a port. The port is not compared. An IPv6 address is written in
brackets. `localhost` may be in any case and may end in one dot. Any other name is refused, so a
server on another machine is reached by its IP address. Where a request has both `:authority` (or a
target that names a server) and `Host`, the two must agree.

A server that is reached by a name, such as a container's or a machine's host name or
`host.docker.internal`, must be called by its IP address or through `localhost`. The server's log
names the rule that refused a request.

A request that breaks one of the first two rules is refused with `NOT_PERMITTED`
(see "Refused requests"): HTTP 403, or gRPC `PermissionDenied` as a trailers-only answer. A
`Content-Type` that is not accepted is `INVALID_ARGUMENT` with HTTP 415.

Every HTTP answer to a request that could be parsed carries `X-Content-Type-Options: nosniff` and
`Cross-Origin-Resource-Policy: same-origin`, `Cache-Control: no-store` unless the answer sets a
`Cache-Control` of its own, and no CORS header.

## Plan documents

A completed `EXPLAIN` or `PROFILE` success uses the `plan` response body:

```json
{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"plan","plan":{"segments":[{"id":0,"name":"Projection","args":[{"name":"distinct","value":"false"}],"children":[{"id":1,"name":"LabelScan","args":[],"children":[]}]}]}}}
```

The exact plan types are:

```text
WirePlanDocument {
  segments: [WirePlanNode, ...]
}

WirePlanNode {
  id: u64,
  name: string,
  args: [WirePlanArg, ...],
  children: [WirePlanNode, ...],
  profile: WirePlanProfile  // optional; member omitted when absent
}

WirePlanArg {
  name: string,
  value: string
}

WirePlanProfile {
  rows: u64,
  work: u64,
  time_coarse: string
}
```

`segments`, `args`, and `children` retain their source order. There is no synthetic root. `id` is a
JSON unsigned integer. The child tree uses the same maximum recursive depth of 64; a deeper plan is
`NestingTooDeep`.

An EXPLAIN node has no `profile` member. It is omitted, never encoded as `"profile":null`. Every
operator in a completed or partial PROFILE carries one complete `profile` block, including operators
whose counters are all zero. `rows` and `work` are JSON `u64` integers. `time_coarse` is the canonical
decimal string for the core `Duration`'s **total nanoseconds** (`u128`), with no sign, exponent,
fraction, unit suffix, or leading zeroes except the single value `"0"`. The string representation
avoids `i64` overflow and `f64` precision loss.

A profiled plan example is:

```json
{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"plan","plan":{"segments":[{"id":0,"name":"Create","args":[],"children":[{"id":1,"name":"Unit","args":[],"children":[],"profile":{"rows":1,"work":0,"time_coarse":"458"}}],"profile":{"rows":1,"work":0,"time_coarse":"294750"}}]}}}
```

If delivery of a plan fails, commit truth is determined by the execution lane. A writer-lane plan
from an already-committed PROFILE mutation may fall back to
`{"format_version":3,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"committed"}}`.
A read-lane EXPLAIN or read-PROFILE has no mutation to acknowledge, so the same conversion or
encoding failure, or a plan there is no memory to hold, is returned as its typed error, never as
`committed`.

## Admin index endpoints

`POST /indexes` and `DELETE /indexes` are convenience wrappers over query-language index DDL, and
`GET /index-jobs/{id}` reports one index job's durable status.

### `POST`/`DELETE /indexes` request

Both take the same top-level, version-stamped request body:

```json
{"label":"Person","property":"name","format_version":3}
```

```text
WireIndexDdlRequest {
  label: string,
  property: string,
  format_version: WireVersion
}
```

`format_version` is validated before the fields are used: an unsupported version is
`UnsupportedVersion` / 400. The server then validates each of `label` and `property` as EXACTLY ONE
non-reserved identifier under the query lexer's grammar — non-empty, `[A-Za-z_][A-Za-z0-9_]*`, with
no leading/trailing/embedded whitespace or punctuation, and absent from the complete case-insensitive
reserved-word table (which INCLUDES the literal-producing `TRUE`/`FALSE`/`NULL`). A malformed or
reserved field is `InvalidArgument` / 400 (a structured-field validation error — distinct from the
`/query` statement path's `SyntaxError`). A well-formed request synthesizes a rigid
`CREATE INDEX ON :Label(property)` / `DROP INDEX ON :Label(property)` and drives it through the same
shared writer-lane primitive `/query` DDL uses, so a well-formed input's durable registration is
identical to the statement path's.

### `POST`/`DELETE /indexes` response

On success the wrapper returns **`202 Accepted`** with the `Ddl` response body (the same shape a
`/query` DDL returns, only with a 202 rather than 200 status):

```json
{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"ddl","job_id":0,"index_id":0,"generation":0,"state":"building"}}
```

If the operation durably commits but its detailed `Ddl` body cannot be encoded within
`max_response_bytes`, the response degrades to **`200 OK`** with the payload-free `Committed`
acknowledgement (`{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"committed"}}`) — never a client error
(ADR-037). Duplicate create → `IndexAlreadyExists` / 409; absent drop → `IndexNotFound` / 404.

### `GET /index-jobs/{id}` response

A top-level, version-stamped `WireIndexJob`:

```json
{"format_version":3,"job_id":0,"kind":"create","index_id":0,"generation":0,"label":"Person","property":"name","state":"online","progress":"3"}
```

```text
WireIndexJob {
  format_version: WireVersion,
  job_id: u32,
  kind: "create" | "drop",
  index_id: u32,
  generation: u32,
  label: string,
  property: string,
  state: "building" | "online" | "failed" | "cancelled" | "dropping" | "removed",
  error: string,       // optional; member omitted when absent (never null)
  progress: string     // optional; member omitted when absent (never null)
}
```

`format_version` is validated on decode (client-side reject of an unsupported version). `kind` and
`state` are lowercase enums. `error` is present only for a `failed` job. `progress` is a **lossless
decimal string** of the job's `u64` progress (never a bare JSON number, so no client loses precision
across the JS-unsafe `2^53` boundary), mirroring `WirePlanProfile.time_coarse`. Its meaning is
**kind-dependent**:

- **create**: the last-scanned `NodeId` label-scan watermark — set for EVERY label-scanned node
  BEFORE the property-presence check, so a label whose nodes all lack the indexed property still
  reports `Some(last_scanned_node)`, not `None` (the watermark can exceed `2^53`);
- **drop**: the count of `prop_index` entries removed so far;
- `None` (member omitted) **only** before any progress is recorded — no label node has been scanned
  (including an empty label set), or the job is a freshly registered `Building`/`Dropping` job.

`GET /index-jobs/{id}`: an unknown or pruned id → `IndexJobNotFound` / 404; a malformed (non-`u32`)
`{id}` path segment → `InvalidArgument` / 400.

### Admin byte limits and error statuses

The admin request body is bounded by `HttpConfig::max_request_bytes` (`RequestTooLarge` / 413 before
any decode); each success response is encoded under `HttpConfig::max_response_bytes` (`GET`
overflow → `ResponseBufferOverflow` / 500, `POST`/`DELETE` overflow → 200 `Committed` per ADR-037).
Governed-read failures map through storage's authoritative code: snapshot exhaustion → `Busy` / 429,
`CodecError` / 500, `Corruption` / 500, `IoError` / 500; governor exhaustion → `ResourceLimit` / 503;
the admission channel-slot multiplication overflow → `ArithmeticOverflow` / 500; a caught admin-read
panic → `InternalError` / 500. Admin ERROR envelopes are bounded by construction (`message` is only
the allowlisted `code.public_message()`, `partial_plan` is always unset),
so they need no runtime cap.

## Admin enumeration endpoints

`GET /indexes` and `GET /schema` are read-only enumerations served over ONE governed, counted
snapshot each (never scanning `prop_index`), with the same correlation (`x-request-id` + one access
event) and byte limits as the other admin routes.

### `GET /indexes` response

A top-level, version-stamped `WireIndexList` of every CURRENT logical index mapping — a `DROP INDEX`
withdraws its mapping, so a dropped generation is absent here even though its terminal job persists in
`GET /index-jobs/{id}` — in ascending `(label_id, prop_id)` order (the durable
`index_by_definition` key is `label` big-endian then `prop` big-endian, so raw key order IS ascending
id order). No entry/distinct counts.

```json
{"format_version":3,"indexes":[{"label":"Person","property":"name","index_id":0,"generation":0,"state":"online"}]}
```

```text
WireIndexList {
  format_version: WireVersion,
  indexes: [WireIndexDescriptor, ...]   // ascending (label_id, prop_id)
}

WireIndexDescriptor {              // nested — carries NO format_version
  label: string,
  property: string,
  index_id: u32,
  generation: u32,
  state: "building" | "online" | "failed" | "dropping"
}
```

`state` is the index GENERATION's lifecycle state (`WireIndexState`), distinct from the job-lifecycle
`WireIndexJobState`: it has no `removed`/`cancelled` (those are job states, surfaced via
`GET /index-jobs`). Only the top-level `WireIndexList` carries+validates `format_version`; the nested
`WireIndexDescriptor` does not.

### `GET /schema` response

A top-level, version-stamped `WireSchemaResponse`: every interned node-label, relationship-type, and
property-key NAME, each in ascending dictionary-id order (membership = every interned name;
interning is permanent, so a name persists even after its last use or a dropped index). No embedded
indexes and no counts.

```json
{"format_version":3,"labels":["Person"],"relationship_types":["KNOWS"],"property_keys":["name","age"]}
```

```text
WireSchemaResponse {
  format_version: WireVersion,
  labels: [string, ...],              // ascending label dictionary-id order
  relationship_types: [string, ...],  // ascending reltype dictionary-id order
  property_keys: [string, ...]        // ascending propkey dictionary-id order
}
```

### Enumeration byte limits and error statuses

Each response is encoded under `HttpConfig::max_response_bytes`; an oversize list/schema →
`ResponseBufferOverflow` / 500. Governed-read failures map exactly as for `GET /index-jobs/{id}`
above: snapshot exhaustion → `Busy` / 429; `CodecError` / `Corruption` / `IoError` → 500; governor
exhaustion (reserve-before-grow refusal) → `ResourceLimit` / 503; admission overflow →
`ArithmeticOverflow` / 500; a caught panic → `InternalError` / 500. The enumeration is bounded only by
the governor (`O(#current mappings)` + `O(#interned names)`), never by a wire constant, and never
scans `prop_index`.

## Operator documents

The documents of the two operator operations, compaction and backup. `POST /admin/compaction` and
`POST /admin/backup` serve them ("Operator routes"). They are
JSON only, with no protobuf form. Each starts with `format_version` and is decoded strictly: the version
first, then no member but the document's own. An absent member is omitted, never `null`. A 64-bit member
is a JSON integer, read exactly.

### Compaction

The request is `{"format_version":3}`. The report:

```json
{"format_version":3,"end":"completed","work":"performed","waited_ms":12,"duration_ms":40,"reclaimable_estimate_bytes":{"status":"available","bytes":4096},"pending_compaction_bytes":{"status":"unavailable"},"disk_headroom_bytes":{"status":"failed"},"cancellation":"before_each_step"}
```

- `end` is `completed` or `stopped`.
- `work`, `performed` or `already_compact`, is required with `completed` and refused with `stopped`.
- `files_changed`, `yes`, `no` or `unknown`, is required with `stopped` and refused with `completed`.
- `waited_ms` is the time from the call until the run began. `duration_ms` is counted from the same instant,
  so it includes that wait, the run and reading the figures: the two are not added. Both are whole
  milliseconds, fractions cut.
- Each of the three figures is `{"status":"available","bytes":N}`, `{"status":"unavailable"}` or
  `{"status":"failed"}`, the last with no cause. A figure is an estimate or a file-system reading.
- `cancellation` is `before_each_step`: a run can be stopped only between its steps.

**`completed` with `performed` does not show that the store is fully compacted:** the run also ends when
it reaches its limit of passes. Ask again, or read the figures. `already_compact` says that the first pass
left the table files as it found them; it does not prove that nothing was left to compact. `stopped` with
`files_changed` `unknown` shows neither that files changed nor that they did not.

### Backup

The request is `{"format_version":3,"label":"nightly-1"}`. The label is any string here: which labels are
taken is the server's rule, and another answers `invalid_label`. The report:

```json
{"format_version":3,"database_id":"00000000000000000000000000001234","commit_seq":42,"schema_version":5,"size_bytes":1048576,"method":"online","shares_files":true,"files_linked":7,"files_copied":2,"new_table_file_observed":false,"elapsed_ms":40,"lane_held_ms":3}
```

- `database_id` is 32 lowercase hexadecimal characters, as in a cell.
- `commit_seq` is the last commit the backup holds, `schema_version` the store's schema.
- `method` is `online`.
- `size_bytes` is what the backup's files hold, linked files counted in full, so not the new space it took.
- `files_linked` counts the files that are hard links to files of the live store, for which no bytes were
  written. `files_copied` counts the files that are not linked, the lock file included.
- `shares_files` is `files_linked > 0`: when the backup was made, it shared files with the live store or
  another backup, so it is no independent copy.
- `elapsed_ms` is the whole call and `lane_held_ms` how long the backup itself held the write lane, both
  in whole milliseconds. A write can wait longer: it may have queued before.
- `new_table_file_observed` says that a table file which was not there when the checkpoint began appeared
  in the store during it. The backup need not have caused it.
- Neither the label nor any path is in the report.

### Refusal

The one answer of both operations when they give no report:

```json
{"format_version":3,"refusal":"busy_reads","writer_age":{"status":"absent"},"oldest_read_age":{"status":"present","age_ms":31000}}
{"format_version":3,"refusal":"failed","code":"IO_ERROR"}
```

- `refusal` is one of `already_running`, `busy_scheduler`, `busy_writer`, `busy_reads`,
  `write_queue_full`, `limit_reached`, `cancelled`, `shutting_down`, `not_configured`, `invalid_label`,
  `destination_exists` and `failed`.
- `writer_age` and `oldest_read_age` say how long the write lane had been held and the oldest read had
  been open: `{"status":"absent"}`, `{"status":"present","age_ms":N}` or `{"status":"not_examined"}`.
  Both are required with the three `busy_*` words and `write_queue_full`, and refused with the others.
- `code` is one of the error codes below. It is required with `failed` and refused with the others.
  There is no message.

**`failed`, whatever its `code`, does not show that nothing was changed or left behind.** A compaction can
fail after earlier steps have rewritten files. A backup that failed can leave a staging directory beside
its destination, or the destination itself; one that failed with `INTERNAL_ERROR` can have left a
complete destination. Look for the label under the backup root before asking again: what is there is
removed by hand, and until then the same label answers `destination_exists`. A staging directory is a
`.grax-copy-dir-*` beside the destination, and its name does not contain the label; delete one only after
confirming that its attempt is abandoned (`durability.md`). `cancelled` for a backup says that no backup
was made, and `shutting_down` that nothing was started.

### Operator routes

| Route | Request | Success |
|---|---|---|
| `POST /admin/compaction` | the compaction request | 200, the compaction report |
| `POST /admin/backup` | the backup request | 200, the backup report |

The answer is sent when the run has ended; a caller that goes away does not stop it. A compaction
that was stopped answers 200 with `"end":"stopped"`, so 200 does not mean that the compaction
completed. The server's response-size limit does not apply; its request-size limit does.

The routes are open only on the server's own HTTP listener, opened without `allow_insecure_remote`.
There is no authentication: whoever reaches that listener can use them. Past the checks of "Request
headers", a request is judged in this order, and nothing is started for one that is refused here,
which gets an error response:

| Case | Status | `code` |
|---|---|---|
| The route is not open (the body is not read) | 403 | `NOT_PERMITTED` |
| Body over the request-size limit | 413 | `REQUEST_TOO_LARGE` |
| Body unreadable or not a JSON object, or `format_version` absent or not a valid number | 400 | `CODEC_ERROR` |
| Another `format_version`, whatever the other members | 400 | `UNSUPPORTED_VERSION` |
| A member the request does not have, or a backup request whose `label` is absent or not a string | 400 | `CODEC_ERROR` |

A method other than `POST` is answered 405 with no body. A request that gets no report is then
answered with the refusal document:

| `refusal` | Status |
|---|---|
| `invalid_label` | 400 |
| `not_configured`, `already_running`, `destination_exists` | 409 |
| `busy_scheduler`, `busy_writer`, `busy_reads`, `write_queue_full` | 429 |
| `limit_reached` | 504 |
| `cancelled`, `shutting_down` | 503 |
| `failed` | the status of its `code` |

## Error responses

An error response has `format_version`, `code`, and `message`. It is what a request turned away
before admission gets. **Most failures of `POST /query` come after admission** and carry `code` and
`message` under `body` instead, or a `reason` and no code (see "Failed requests"). The exception is a
`PROFILE` that fails while running and has a partial plan to send, which also gets this form, with
`partial_plan` (see "Partial PROFILE failures"). Every other route
uses this form for all its failures, except the two `/admin` routes: a request of theirs that gets
past the checks but no report is answered with the refusal document ("Operator routes"). It is always sent as `application/json`, also when `ndjson`
framing was asked for.

```json
{"format_version":3,"code":"SYNTAX_ERROR","message":"The statement is not valid."}
```

`message` is exactly the sanitized `grax_core::ErrorCode::public_message()` text. Raw internal error
text, statement text, parameters, paths, and debug output are not included. `code` is a wire-owned
enum with an individually pinned spelling:

| Core `ErrorCode` | Wire `code` |
|---|---|
| `SyntaxError` | `SYNTAX_ERROR` |
| `UnsupportedStatement` | `UNSUPPORTED_STATEMENT` |
| `UnsupportedVersion` | `UNSUPPORTED_VERSION` |
| `ResourceLimit` | `RESOURCE_LIMIT` |
| `UndefinedVariable` | `UNDEFINED_VARIABLE` |
| `UnknownFunction` | `UNKNOWN_FUNCTION` |
| `InvalidQuery` | `INVALID_QUERY` |
| `UnknownParameter` | `UNKNOWN_PARAMETER` |
| `InvalidArgument` | `INVALID_ARGUMENT` |
| `TypeError` | `TYPE_ERROR` |
| `DdlRequiresAutoCommit` | `DDL_REQUIRES_AUTO_COMMIT` |
| `RequestTooLarge` | `REQUEST_TOO_LARGE` |
| `WriteTooLarge` | `WRITE_TOO_LARGE` |
| `ArithmeticOverflow` | `ARITHMETIC_OVERFLOW` |
| `CapacityError` | `CAPACITY_ERROR` |
| `Cancelled` | `CANCELLED` |
| `DeadlineExceeded` | `DEADLINE_EXCEEDED` |
| `Busy` | `BUSY` |
| `DatabaseBusy` | `DATABASE_BUSY` |
| `SchedulerAlreadyRunning` | `SCHEDULER_ALREADY_RUNNING` |
| `SchedulerPanicked` | `SCHEDULER_PANICKED` |
| `AlreadyServing` | `ALREADY_SERVING` |
| `InvalidConfiguration` | `INVALID_CONFIGURATION` |
| `UnsupportedFile` | `UNSUPPORTED_FILE` |
| `MigrationRequired` | `MIGRATION_REQUIRED` |
| `IoError` | `IO_ERROR` |
| `CodecError` | `CODEC_ERROR` |
| `Corruption` | `CORRUPTION` |
| `NodeNotFound` | `NODE_NOT_FOUND` |
| `EdgeNotFound` | `EDGE_NOT_FOUND` |
| `MissingEndpoint` | `MISSING_ENDPOINT` |
| `NodeHasEdges` | `NODE_HAS_EDGES` |
| `IndexEncodingError` | `INDEX_ENCODING_ERROR` |
| `IndexAlreadyExists` | `INDEX_ALREADY_EXISTS` |
| `IndexNotFound` | `INDEX_NOT_FOUND` |
| `IndexJobNotFound` | `INDEX_JOB_NOT_FOUND` |
| `InternalError` | `INTERNAL_ERROR` |
| `ResponseBufferOverflow` | `RESPONSE_BUFFER_OVERFLOW` |
| `SchedulerStopped` | `SCHEDULER_STOPPED` |
| `StorageUnavailable` | `STORAGE_UNAVAILABLE` |
| `NotPermitted` | `NOT_PERMITTED` |
| `OutcomeUnknown` | `OUTCOME_UNKNOWN` |

The mapping is one-to-one and exhaustive in both directions. Adding a core variant requires adding
and pinning its wire spelling before the wire crate compiles.

The HTTP status follows from the code:

| Status | Codes |
|---|---|
| 400 | `SYNTAX_ERROR`, `UNSUPPORTED_STATEMENT`, `UNSUPPORTED_VERSION`, `UNDEFINED_VARIABLE`, `UNKNOWN_FUNCTION`, `INVALID_QUERY`, `UNKNOWN_PARAMETER`, `INVALID_ARGUMENT`, `TYPE_ERROR`, `DDL_REQUIRES_AUTO_COMMIT`, `MISSING_ENDPOINT`, `INDEX_ENCODING_ERROR` |
| 403 | `NOT_PERMITTED` |
| 404 | `NODE_NOT_FOUND`, `EDGE_NOT_FOUND`, `INDEX_NOT_FOUND`, `INDEX_JOB_NOT_FOUND` |
| 409 | `SCHEDULER_ALREADY_RUNNING`, `SCHEDULER_STOPPED`, `ALREADY_SERVING`, `INDEX_ALREADY_EXISTS`, `NODE_HAS_EDGES` |
| 413 | `REQUEST_TOO_LARGE`, `WRITE_TOO_LARGE` |
| 429 | `BUSY` |
| 500 | `ARITHMETIC_OVERFLOW`, `CAPACITY_ERROR`, `SCHEDULER_PANICKED`, `INVALID_CONFIGURATION`, `UNSUPPORTED_FILE`, `IO_ERROR`, `CODEC_ERROR`, `CORRUPTION`, `INTERNAL_ERROR`, `RESPONSE_BUFFER_OVERFLOW`, `OUTCOME_UNKNOWN` |
| 503 | `RESOURCE_LIMIT`, `DATABASE_BUSY`, `CANCELLED`, `MIGRATION_REQUIRED`, `STORAGE_UNAVAILABLE` |
| 504 | `DEADLINE_EXCEEDED` |

Two cases differ. A request body that cannot be read or decoded is 400 whatever its code, so
`CODEC_ERROR` can come with 400. A wrong content type is `INVALID_ARGUMENT`
with 415.

### Refused requests

`NOT_PERMITTED` (HTTP 403, gRPC `PermissionDenied`): "This request is not permitted." The server
refused the request for who sent it or how it was addressed, and nothing of it ran. Repeating the
same request does not help. The message is the same whatever the reason; the server's log tells it.

### Refused writes

After a failure that shows the store can no longer write (for instance a full disk, or corruption
reported by the engine), the store refuses every later write until it is opened again. A refused
write, `PROFILE` write or index change, whichever route sent it, is answered with
`STORAGE_UNAVAILABLE` (HTTP 503, gRPC `Unavailable`): "The store cannot accept writes. This request
was not applied." The request whose failure caused this is not a refusal. It keeps that failure's own
code, or is answered `OUTCOME_UNKNOWN` ([below](#unknown-outcomes)) when the failure came from the
storage engine's commit and does not prove that nothing was written; do not take it as not saved.

Repeating a refused request is of no use until the server has been restarted, and a client must not
repeat it on the status alone: 503 is also sent for conditions that pass. After the restart it is safe
to repeat **only when no earlier copy of the same write lost its answer**, because the message speaks
only of the request it answers. A resent copy that carries the same `query_handle` is refused for the
handle (`InvalidArgument`) before the store is asked, for as long as the server remembers it. The
server does not remember a handle

- after a restart;
- after its retention time: 60 seconds more than the maximum deadline or 300 seconds, whichever is
  longer, from when the statement finished;
- when more finished statements than its limit have followed, 100,000 by default.

`POST /indexes` and `DELETE /indexes` carry no handle at all. In each of these cases a resent copy of
a change that was saved can be answered `STORAGE_UNAVAILABLE`, so check before repeating it.

### Unknown outcomes

`OUTCOME_UNKNOWN` (HTTP 500, gRPC `Unknown`): "The outcome of the change is unknown. Check before
repeating it." The server cannot say whether the change was stored: it may be, in full, or not at
all. A client must not repeat such a request by itself; it reads what is stored and decides.

For graph writes and index changes the code is sent only when the storage engine's own commit
returned an error that does not prove nothing was written, or when the server's execution of the
write stopped unexpectedly after that commit had begun. It covers a statement, every statement
that shared that commit, a `PROFILE` write and an index change, on every route. A failure ahead of
that commit keeps its own code, and so does a commit the engine turned away while validating it
(`BUSY`). Other kinds of change that the server comes to report may send the code for other points,
including a failure after the storage engine committed.

The promise runs one way. `OUTCOME_UNKNOWN` says to check first and `STORAGE_UNAVAILABLE` says the
request was not applied; `IO_ERROR` or `INTERNAL_ERROR` alone says neither.

### Partial PROFILE failures

A partial PROFILE failure adds `partial_plan` with the exact `WirePlanDocument` shape, **when
that document is representable and fits**. The failure's `code` and sanitized `message` always
arrive; the plan is optional detail that is never a result by itself.

- `POST /query` sends it in an error response (not a terminal object), with the same code and HTTP
  status, when that whole response is within the server's response limit. The error response has no
  `handle` or `effective_deadline`, and is `application/json` under either framing. A failure with a
  `reason` (deadline, cancellation, administrative termination) stays a terminal object and carries
  no plan.
- gRPC sends it in the error details when the encoded `ErrorDetail` is at most 4096 bytes. The
  details travel base64-encoded in the trailers, and gRPC core and grpc-java take 8 KiB of metadata
  on default settings, counting 32 bytes for each field.

When the server had a plan and left it out, for its size, its depth (over `MAX_NESTING_DEPTH`) or
because the answer is a `reason`, the answer is marked by `x-grax-partial-plan: omitted`, an HTTP
response header and a gRPC trailer.
A client treats an absent `partial_plan` as "no annotated plan is available", never as a different
failure. The shape of an error response with a plan:

```json
{"format_version":3,"code":"RESOURCE_LIMIT","message":"The operation exceeded a configured resource limit.","partial_plan":{"segments":[{"id":0,"name":"Projection","args":[],"children":[],"profile":{"rows":2,"work":3,"time_coarse":"17000"}}]}}
```

For every failure without a partial PROFILE, the `partial_plan` member is omitted entirely; it is
never `null`. The last-resort body used only if the normal error response itself cannot be encoded is
exactly:

```json
{"format_version":3,"code":"INTERNAL_ERROR","message":"An internal error occurred."}
```

It has no `partial_plan` member.

## gRPC protobuf format (`grax.v1`)

The gRPC surface (`crates/grax-server/proto/grax.proto`, package `grax.v1`, service `Grax`) is an
ALTERNATE encoding of the same logical model as the JSON format above — HTTP/protobuf parity is
asserted over decoded `WireCell`/`WirePlanDocument` values, never over serialized bytes. The Rust
message/enum types are hand-authored in `grax_wire::proto`; `grax-server/build.rs` generates only the
tonic server service and `extern_path`-maps `.grax.v1` onto those types. This section is normative for
the protobuf shapes, the `Value` oneof rules, the `Run` stream state machine, and versioning/limits.

### Service surface

```proto
service Grax {
  rpc Run(RunRequest) returns (stream RowBatch);   // read streams; non-read is one terminal batch
  rpc Schema(AdminRequest) returns (SchemaResponse);
  rpc Health(AdminRequest) returns (HealthResponse);
  rpc Cancel(CancelRequest) returns (CancelResponse);
}
```

Exactly four RPCs exist. `Cancel` is owner control over the same logical operation and registry as
`POST /query/cancel`; it is not DDL. DDL remains a statement sent only to `Run`, and there are no
Begin/Commit/Rollback, index-admin, or index-job RPCs.
`grpc_surface_is_run_schema_health_only` proves this from the compiled `FileDescriptorSet`.

### `Value` oneof representation rules

`Value` is a `oneof kind` with exactly one case set (a missing case is a typed rejection). Field
numbers are stable:

| # | case | logical `WireCell` |
|---|---|---|
| 1 | `NullValue null_value` | `Null` |
| 2 | `bool bool_value` | `Bool` |
| 3 | `int64 int_value` | `Int` |
| 4 | `double double_value` | `Float` |
| 5 | `string string_value` | `Str` |
| 6 | `bytes bytes_value` | `Bytes` |
| 7 | `ListValue list_value` | `List` |
| 8 | `MapValue map_value` | `Map` |
| 9 | `Node node` | `Node` |
| 10 | `Edge edge` | `Edge` |
| 11 | `Path path` | `Path` |

- `int64` preserves every `i64` natively (no JS-safe-integer restriction and no tagged-string escape
  — a JS-unsafe integer that the JSON format tags as `{"$grax":"int","v":"..."}` is a plain `int_value`
  here).
- `double` preserves the full IEEE-754 bit pattern, including `NaN` payloads, `±inf`, and `-0.0` — the
  values the JSON format must spell as `{"$grax":"f64","v":"nan|inf|-inf|-0"}`.
- `bytes` is raw bytes, never base64.
- Maps and parameters are `repeated` entries (`MapValue.entries` / `RunRequest.parameters`), NOT
  protobuf `map` fields, so duplicate keys/names are detected and rejected before conversion.
  Canonical encoders emit ascending `BTreeMap` key order. A `$grax`-prefixed map key needs no escaping
  (protobuf has no sentinel).
- A graph entity's database UUID (`Node.db`/`Edge.db`/`Path.db`) is exactly 16 network-order
  (big-endian) bytes; node/edge ids and endpoints are `uint64`. A `Path` decode verifies
  `edges.len() + 1 == nodes.len()`.
- `PlanProfile.time_coarse` is a canonical decimal total-nanoseconds string (identical grammar to the
  JSON plan document), because the core duration can exceed a `uint64` of nanoseconds.
- `ErrorCode` occupies explicit stable nonzero values `1..=42` (declaration order mirrors
  `grax_core::ErrorCode`); `ERROR_CODE_UNSPECIFIED = 0` is never emitted and is rejected on decode.
  Every other enum (`ExecutionMode`, `IndexJobState`, `ServiceState`) likewise reserves `0` for
  `_UNSPECIFIED` and rejects it.

### `Run` stream state machine

A `RowBatch` carries `uint32 format_version`, an optional top-level query handle, and a `oneof body`.
Read messages leave the top-level handle absent and carry the mandatory echoed identity in the final
`TerminalEnvelope`; non-read terminal batches carry it in the top-level field because their body
variants have no nested terminal envelope. A read produces (this is the V2 sequence; V1 used a
fixed `RunComplete{rows_returned}` in the same position):

```
RunHeader{columns}  →  Rows{rows}*  (zero or more, each bounded)  →  TerminalEnvelope{body}
```

exactly one `header`, zero or more `rows`, then exactly one `terminal`. The terminal's `body` is
exactly one of `TerminalStats` (a clean completion), `TerminalError{code, message}` (a sanitized
mid-stream failure — a decoded error terminal is a failure, never treated as a partial success), or
`TerminalReasonBody{reason, stats}` (an early, non-error completion tagged with one of five reasons:
deadline, cancellation, disconnect, administrative termination, or commit-critical completion). The
server emits `TerminalError` or `TerminalReasonBody` when an admitted read's winning outcome is an
error or a reason, and `TerminalStats` for a clean one; the consumer accepts all three, rejecting
only the grammar violations (empty stream, missing terminal, duplicate terminal, a record after the
terminal). EVERY emitted read message — the `header`, each `rows`, and the `terminal` — is measured
with `encoded_len` and bounded: one engine batch is split across as many `rows` messages as needed
so every emitted message's encoded length stays within `min(GrpcConfig.max_response_message_bytes,
service max batch bytes)`; a message that cannot fit (e.g. a long column alias in the `header`) is a
`ResponseBufferOverflow` Status, never an oversized frame. The stream retains the current engine
batch (and its governor reservation) until all of its rows have been converted and yielded,
releasing on the next poll or on drop (ADR-058); it holds at most one engine batch plus one bounded
message and adds **no** extra adapter queue — it rides HTTP/2 flow control plus the existing bounded
engine channel. If a single row cannot fit its own bounded message, the stream ends with a
`ResponseBufferOverflow` Status. A slow consumer stalls downstream polling. A streamed result, over
HTTP or gRPC, whose next piece the client has not taken for the slow-client timeout (over HTTP/1, a
quarter as long again after the socket last took bytes) releases its slots, memory and snapshot; a
connection closed first ends the body short. Over HTTP the response then ends with a `cancelled`
terminal, a `deadline` terminal once the deadline has passed, or the recorded outcome where another
had already ended the query. Over gRPC the stream drops what it had still to send and, once the
client makes room, ends with that terminal where all that had been handed over for sending had been
sent, and otherwise with no terminal message and a gRPC status for what ended the read, a failed
read's with its code, message and `ErrorDetail` as `status_for` builds them, `DEADLINE_EXCEEDED` for
a deadline, `CANCELLED` for a cancel or for the client's own stall: it is never a complete result. A
connection whose socket takes nothing for that timeout while the server has bytes for it is closed.
So is an HTTP/2 connection, on either port, with calls that all wait for their client, of which the
client takes nothing for that timeout. Until then a released stream holds a task, its stream state
and at most two 16 KiB pieces. A connection has at most 200 streams open; further calls, a `Cancel`
among them, wait in the client, so a program with that many open results cancels from a second
connection or drops the streams. While a listener is stopping, the limit on a blocked write is that
timeout or a quarter of the transport join deadline, whichever is less, and a connection with no
call the server is still working on, on which nothing moves for as long, is closed too (pings and
window updates of an HTTP/2 connection that has calls do not count as moving). Client disconnect
(body drop) drops the stream, which drops the read handle, cancels the producer, and releases its
snapshot/permit/reservations. The effective normalized request deadline (from HTTP input, gRPC
metadata/protobuf input, or server default) bounds BOTH the wait for an execution permit (a read
still QUEUED behind saturated permits) and the first-columns wait: an expiry in either stage yields
`DeadlineExceeded` and reclaims admission (the wait is cancelled; a still-running background
producer retains its admission until it actually finishes). An expiry during streaming ends the
stream with a terminal message of reason `deadline` and gRPC status OK (unless the client had
stopped taking it): the rows received are partial, so a client must always read the terminal before
treating them as complete.

A non-read result is exactly one terminal `RowBatch` carrying the echoed query handle plus
`write_result`, `ddl_result`, `plan`, or `committed`, bounded by
`GrpcConfig.max_response_message_bytes`. A committed mutation (Write/DDL, or a write-lane PROFILE)
whose detailed result cannot be converted, encoded or held in the memory the server has returns
`committed` (ADR-037 commit-truthfulness), never an error implying rollback. A tabular cell outside
the protobuf carrier depth budget (see "Versioning and limits (protobuf)") is one such conversion
failure. An **uncommitted** EXPLAIN / read-lane PROFILE whose plan cannot be converted, encoded or
held is a Status (it did not commit). Likewise, a terminal tabular result that committed nothing, so
no `committed` fallback applies, is the `InvalidArgument` Status when one of its cells is outside
that budget. Any error is a `tonic::Status` (see below) — never a clean EOF or a partially populated
success message.

### Errors

A typed Grax failure is a `tonic::Status` whose gRPC `Code` comes only from the independent,
wildcard-free `grpc_code_for` mapping, whose message is exactly `ErrorCode::public_message()`, and
whose details carry a prost-encoded `ErrorDetail{format_version, code (stable nonzero ErrorCode),
message (same sanitized text), partial_plan?}`; the `x-request-id` correlation id is in the metadata.
No raw `Display`/`Debug`, statement, parameter, path, storage message, or panic payload is ever
returned. The settled `ErrorCode` → gRPC `Code` table (independent of the HTTP status table):

| ErrorCode | gRPC Code | | ErrorCode | gRPC Code |
|---|---|---|---|---|
| SyntaxError | InvalidArgument | | IoError | Unavailable |
| UnsupportedStatement | Unimplemented | | CodecError | DataLoss |
| UnsupportedVersion | FailedPrecondition | | Corruption | DataLoss |
| ResourceLimit | ResourceExhausted | | NodeNotFound | NotFound |
| UndefinedVariable | InvalidArgument | | EdgeNotFound | NotFound |
| UnknownFunction | Unimplemented | | MissingEndpoint | NotFound |
| InvalidQuery | InvalidArgument | | NodeHasEdges | FailedPrecondition |
| UnknownParameter | InvalidArgument | | IndexEncodingError | InvalidArgument |
| InvalidArgument | InvalidArgument | | IndexAlreadyExists | AlreadyExists |
| TypeError | InvalidArgument | | IndexNotFound | NotFound |
| DdlRequiresAutoCommit | FailedPrecondition | | IndexJobNotFound | NotFound |
| RequestTooLarge | ResourceExhausted | | InternalError | Internal |
| WriteTooLarge | ResourceExhausted | | ResponseBufferOverflow | ResourceExhausted |
| ArithmeticOverflow | OutOfRange | | SchedulerAlreadyRunning | FailedPrecondition |
| CapacityError | ResourceExhausted | | SchedulerPanicked | Internal |
| Cancelled | Cancelled | | AlreadyServing | FailedPrecondition |
| DeadlineExceeded | DeadlineExceeded | | InvalidConfiguration | FailedPrecondition |
| Busy | ResourceExhausted | | UnsupportedFile | FailedPrecondition |
| DatabaseBusy | Unavailable | | MigrationRequired | FailedPrecondition |
| SchedulerStopped | FailedPrecondition | | StorageUnavailable | Unavailable |
| NotPermitted | PermissionDenied | | | |
| OutcomeUnknown | Unknown | | | |

Semantic separations are deliberate: `Busy` (ResourceExhausted) vs `DatabaseBusy` (Unavailable);
`Cancelled` (Cancelled) vs `DeadlineExceeded` (DeadlineExceeded); corruption/codec (DataLoss) vs
transient I/O (Unavailable); arithmetic overflow (OutOfRange) not generic Internal.

### Versioning and limits (protobuf)

`format_version` is required on `RunRequest`, `AdminRequest`, `CancelRequest`, every `RowBatch`,
every unary response, and every `ErrorDetail`; only `WIRE_VERSION` (`3`) is accepted. For `Run`, the
adapter validates `grpc-timeout` grammar, format version, the mandatory canonical query handle, an
explicit-zero deadline check, mode and parameters (missing oneof / duplicate key / nesting / value
size / entity parameter), then shared deadline normalization, all before execution or admission. The
handler's logical nesting check (64) applies only to a request the codec could decode. The codec's
own recursion limit first rejects any parameter nested deeper than stock prost decodes. With a null
leaf, the deepest parameters it accepts are 48 list levels or 32 map levels, as measured. That
rejection is a typed `InvalidArgument` (see "Request-size preflight and
correlation"), never an untyped `Internal`. Positive sub-millisecond `grpc-timeout` values round up
to one canonical millisecond; when metadata and `RunRequest.requested_deadline` are both present,
their minimum enters the server's 300-second maximum clamp. With neither present, the effective
default is 30 seconds. The protobuf limits mirror the JSON ones, measured on the protobuf encoding:
a list or map parameter is bounded by `MAX_PARAMETER_BYTES` (16 MiB), every other parameter and each
text, byte value and map key inside one by `MAX_VALUE_BYTES` (1 MiB), nesting by `MAX_NESTING_DEPTH`
(64), and the default whole-request cap is 4 MiB
(`GrpcConfig.max_request_bytes`, the same default as HTTP). The response-message cap
(`GrpcConfig.max_response_message_bytes`, default 10 MiB) bounds every unary response
(`SchemaResponse`/`HealthResponse` measured with `encoded_len`; fixed-shape `CancelResponse` is
smaller than the enforced minimum response floor) and every terminal `RowBatch`; the effective cap
for every streamed read message (`header`/`rows`/`terminal`) is the
smaller of it and the service's per-batch byte cap. In ADDITION to the whole-message cap, EVERY emitted
response cell — each streamed `Run` row cell AND each terminal tabular `WriteResult` cell — is validated
per-cell exactly like the HTTP response path (`wire_cell_to_checked_value`): its structure/path/nesting
via `WireCell::validate` (`MAX_NESTING_DEPTH` = 64) and its PROTOBUF-encoded size against `MAX_VALUE_BYTES`
(1 MiB). So a single over-`MAX_VALUE_BYTES` or over-`MAX_NESTING_DEPTH` cell is rejected even when the
whole-message cap is larger than 1 MiB — an UNCOMMITTED read whose cell reaches the converter
over-nested or oversized is a Status (`ResourceExhausted`/`InvalidArgument`, never a clean or partial
stream), while a COMMITTED write whose detailed rows overflow falls back to `Committed` (ADR-037), never a
false error.

**Protobuf carrier depth budget.** Stock protobuf decoders, prost among
them, stop at 100 nested messages. So the same checked conversion also bounds each response cell's
protobuf message depth, separately from the logical `MAX_NESTING_DEPTH`, which stays 64. A cell's
`Value` sits below the `Rows` or `WriteResult` message and a `Row`, so it may span at most 98 nested
messages. A list level costs two messages and a map level three. A node's or edge's properties count
as one map level. Mixed nesting is counted exactly. For plain lists and maps the budget is 48 list
levels or 32 map levels with a scalar, null or path leaf (the measured bounds the wire tests pin as
`PROTOBUF_DECODABLE_LIST_DEPTH` and `PROTOBUF_DECODABLE_MAP_DEPTH`). A cell within 64 but outside
the budget is valid JSON, and the HTTP paths still deliver it. On gRPC it is `NestingTooDeep`,
carried as `InvalidArgument`, and no undecodable message is ever emitted:

- an uncommitted read ends with a non-OK `InvalidArgument` Status after the `header` and any rows
  already emitted, with no wire terminal;
- a committed write falls back to the correlated, payload-free `committed` acknowledgement with
  status OK (ADR-037);
- a terminal tabular result that committed nothing is the `InvalidArgument` Status.

A read can lose this race. If its producer already recorded a clean terminal before the failing row
was converted, the query registry keeps that clean outcome while the client receives
`InvalidArgument`. The same holds for the per-cell size overflow above. This mismatch is a known,
carried disagreement, not a client-visible success. The budget is not the execution cap described
next.

A read whose result value nests past the execution cap `max_result_nesting_depth` (64;
`resultcell-semantics.md` §5, `durability.md`) is stopped when execution materializes the offending row,
so that row never reaches the converter: the stream ends, after the `header` and any rows already streamed
in earlier batches, with an in-band `TerminalError` (`ResourceLimit`) under gRPC status 0. `GrpcConfig` is
validated so the cap can always encode the minimal versioned `committed`
`RowBatch` (the commit-truthful fallback floor). A `grpc-timeout` deadline uses the standard bounded
grammar — a POSITIVE integer of 1..=8 digits and one unit `H|M|S|m|u|n`, with checked seconds
multiplication so a value whose nanoseconds overflow `u64` but whose seconds fit a `Duration` (e.g.
`99999999H`) is accepted; a zero magnitude, >8 digits, or any other malformed value is
`InvalidArgument` before execution. An ALREADY-EXPIRED `Run`/`Schema`/`Health`/`Cancel` deadline is
rejected (`DeadlineExceeded`) BEFORE any admission/snapshot/`Header`/admin task/control effect (an
explicit pre-check, since a timer would otherwise let an immediately-ready first event win). A write's deadline is passed into the
writer lane (never wrapped by an adapter or transport timer): the lane decides the pre-commit deadline
and an in-progress fsync is never interrupted or falsely reported as rolled back. To keep this true on
the real listener — where tonic's transport wraps the service with a `GrpcTimeout` that races the
CLIENT `grpc-timeout` against the response future and drops it on expiry — the adapter DEFERS all
execution to the `Run` response body: `run` returns its response in a single poll without awaiting
execution, so the response future is never `Pending` for `GrpcTimeout` to race, and the write's commit
runs during body streaming with the writer lane as the sole pre-commit deadline enforcer. Because HTTP
and protobuf measure their own serialized bytes, exact byte counts are NOT required to match — only the
defaults, logical cell/depth constraints, stable error semantics, and bounded behavior are identical.

### Request-size preflight and correlation

The generated `GraxServer<GrpcAdapter>` is wrapped by one outer Tower service, `GrpcService`
(`GrpcAdapter::into_service()`), which both the in-process harness and the `serve_grpc` listener
drive. The listener puts the [request header](#request-headers) checks in front of it: a call they
refuse does not reach it, and gets its own `x-request-id` and access event there. Per request that
reaches it, `GrpcService` does the following. Steps 1 and 2 run BEFORE any protobuf
decode; steps 3 and 4 act on the codec's response:

1. mints one server-owned `x-request-id` (from the shared `ExecutionService`) and hands it to the
   handler, which takes no id from the request metadata, leading or trailing, so the handler and the
   query/writer-outcome logs all join on the id the server controls;
2. runs the **5-byte unary-envelope preflight** as a TRUE streaming peek: it polls only enough leading
   (possibly fragmented) frames to read the standard uncompressed gRPC message envelope (a 1-byte
   compression flag + a 4-byte big-endian length), and STOPS the instant those 5 bytes are in hand — it
   never fully collects the body, and it never deep-copies request payload into the peek buffer (each
   received chunk is retained as the original refcounted `Bytes`; only the 4-byte length prefix is read,
   via a stack copy of at most 5 bytes). If the declared message length exceeds
   `GrpcConfig.max_request_bytes`, a rich `RequestTooLarge` `Status` (gRPC `ResourceExhausted`) is
   returned IMMEDIATELY, before any further frame is polled and without ever materializing the over-cap
   body (so a later pending/error frame is never awaited, and the error precedence is
   `RequestTooLarge`-wins). Otherwise the retained leading chunk(s) are REPLAYED BY REFERENCE ahead of
   the remainder of the original body stream to the codec (a `PrefixedBody` wrapper), which is streamed
   lazily — the codec's own maximum-decoding-message-size (set from the same cap) bounds the actual
   message size as defense-in-depth beneath the preflight;
3. answers a `Run` request whose protobuf decode hit the stock recursion limit with the typed
   `InvalidArgument` Status. This is a parameter nested past the decoder's depth, or nested unknown
   groups past the same limit. The Status carries the versioned `ErrorDetail`, the public message and
   the minted `x-request-id`, and is trailers-only. It emits exactly one access event. The handler is
   never reached, so there is no query registration, admission, snapshot or
   mutation. The codec reports this failure as `Internal`. The service tells it apart from other
   codec failures by matching all four of these:
   - the RPC is `Run`;
   - no handler-set request id is present;
   - the head status is `Internal`;
   - the message contains prost's recursion-limit text.

   Every other decode failure, framing error and byte-cap rejection keeps its own outcome.
4. attaches the `x-request-id` to the initial response metadata even on other codec-level failures,
   and emits exactly one sanitized `grax_server::access` event for a malformed request that never
   reached a handler (no statement or parameter values, ADR-038). A request that DOES reach a handler is
   logged by the adapter (or, for a streaming `Run`, by its RAII stream guard on drop), so exactly one
   access event fires per request across every path. A call or a stream that is given up unfinished,
   with no terminal or replacement status recorded for it, logs `Cancelled`, or `Unknown` where the
   server unwinds, both without a Grax `code`.

A malformed request (truncated envelope, a declared length over the available bytes, an invalid
protobuf body, a missing value oneof, an unknown/unspecified execution mode, duplicate parameters, or an
unsupported `format_version`) is always a sanitized non-OK `Status`, produces no mutation, and does not
poison the service — the next valid request on the same service succeeds.

The typed request-depth rejection covers `Run` only. A `Schema`, `Health` or `Cancel` request that
nests unknown groups past the decoder's recursion limit is undecodable like any other invalid body.
It keeps the codec's non-OK `Internal` Status, with the request id, one access event and no handler.
This is an accepted limitation.

### Listener (`serve_grpc`)

`serve_grpc(Arc<ExecutionService>, GrpcConfig)` mirrors the HTTP `serve_http` listener: it takes an
ALREADY-started service (it never calls `ExecutionService::start`; a source-scan gate enforces this),
validates before binding via `bind_grpc_listener` (an un-acknowledged non-loopback address, or a byte
cap below its floor, is `GrpcListenerError::InvalidConfiguration` with no socket ever opened), and
defaults to loopback (`GrpcConfig.bind_addr = 127.0.0.1:0`). A non-loopback bind requires an explicit
`allow_insecure_remote = true` acknowledgement (there is no auth/TLS yet) and emits exactly one prominent
`tracing::warn!` after binding. It binds a `tokio::net::TcpListener`, wraps it with
`TcpListenerStream`, and drives the single generated service through
`tonic::transport::Server::serve_with_incoming` on the CALLER's runtime — `serve_with_incoming` spawns
per-connection protocol tasks with `tokio::spawn` and never constructs a runtime or thread pool, so the
listener runs on a current-thread runtime with `rt-multi-thread` forbidden everywhere.

The `grax-server` binary listens on loopback addresses only and has no setting to change that.
`allow_insecure_remote` exists only for programs that use the library.

## Logical JSON/protobuf parity

JSON and protobuf decode the same consumer seam (above) to logically equivalent results. Parity
is defined over:

- decoded `WireCell` values (the same value graph, not the same bytes) — except that NaN payloads
  canonicalize to one NaN in JSON;
- resolved entity names and database identity;
- plan structure (`WirePlanDocument`'s segment/child/argument order);
- outcome kind (which `ConsumerOutcome` variant a success decodes to);
- a sanitized failure's exact fields (`ConsumerFailure`'s `code`, `message`, and `partial_plan`);
  and
- a stable, transport-independent lower error code.

This is exactly what `wire_parity_embedded_json_protobuf` and `wire_error_code_parity_http_grpc`
(both in `crates/grax-wire/tests/phase5_prop.rs`) assert — **not** by comparing a JSON-decoded
result directly against a protobuf-decoded result, but by independently checking each against the
same third, independently generated expected value. `wire_error_code_parity_http_grpc` holds both
to plain exact equality (`ConsumerFailure`'s fields carry no float). `wire_parity_embedded_json_protobuf`
holds protobuf to fully bit-exact equality (protobuf's `double` field is a raw IEEE-754 write), and
holds JSON to the same bit equality for every float that is not a NaN: JSON numbers are read
correctly rounded, so finite floats round-trip bit-exactly, and the infinities and `-0.0` travel
exactly in their tagged forms. A NaN stays a NaN, but its payload is not preserved in JSON.

**Explicitly excluded from parity** — these differ by design, not by defect:

- raw bytes (JSON and protobuf never produce byte-identical wire output);
- encoding-specific integer/float/bytes representation (see "Value encoding" above);
- serialized byte counts (see "Versioning and byte limits");
- HTTP status code versus gRPC `Status` code **class** (see "Error responses" and the gRPC
  section above — both map from the same lower error code, but the HTTP/gRPC status taxonomies
  themselves are not required to be numerically identical);
- framing (buffered JSON, NDJSON, and the protobuf `Run` stream each frame differently — see
  "Examples" and the gRPC section above); and
- cells within `MAX_NESTING_DEPTH` but past the protobuf carrier depth budget (deeper than 48 list
  or 32 map levels; see "Versioning and limits (protobuf)"). Such a cell is a valid JSON result but
  a gRPC `InvalidArgument`, or `committed` for an already-committed write. The parity generators
  therefore keep generated nesting within the measured `PROTOBUF_DECODABLE_*` bounds.
