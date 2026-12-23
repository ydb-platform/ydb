# Structured JSON projections in shared reading

Shared reading allows `json_each_row` clients to request different types for the
same source field. This supports schema evolution and queries selecting different
subsets of a large nested structure without requiring a combined schema in every
query. The `raw` format retains its conflicting-type rejection.

## Column identity and conversion semantics

The format handler identifies a shared column by `(original field name, exact type
YSON)`. Identical pairs share one parser output; different types become separate
projections of the same JSON field. Client names, column order, filter expressions
and transport types remain unchanged. No name hashing, filter rewriting or wire
settings are needed.

Every requested projection is evaluated independently; this is not first-match
variant selection. Existing conversions and nullability rules apply at every
nested path. For example, 2147483648 can succeed as Int64 and fail as Int32, and
arbitrary text can succeed as String and fail as Timestamp. Integer/Double
projections retain their existing range and rounding behavior. There is no new
schema-compatibility check, widening or coercion policy. Optional nulls and missing
optional fields are valid values, distinct from failed cells.

## Successful parsing

`json_parser.cpp` groups projections by original field name and compiles plans
when the schema changes:

- One requested type uses the direct typed decoder.
- Json plus one other type uses direct typed decoding with source-slice capture
  for Json. Json still passes through `IsValidJson`; success needs no replay copy
  or extra simdjson parser.
- Multiple typed projections share object/array traversal and compatible primitive
  decoding, including string unescaping and identical conversions. Plans route
  members/elements for Struct/Dict and Tuple/List combinations. Unshared subtrees
  use direct decoding.
- Subtrees without a shared plan use isolated replay. Speculative compilation is
  bounded to 1,024 nodes and 16,384 accumulated targets per top-level group;
  exceeding the budget discards that plan and uses replay without rejecting the
  schema. Child tables are bounded before expansion, including wildcard fan-out.
  The read-group counter `JsonProjectionPlanBudgetFallbacks` counts groups that
  exceed the budget each time plans are compiled.

Simdjson ondemand traversal is one-pass. Replay captures raw JSON in a reusable
padded `[value]` buffer so scalar, object and array fields work alike. The buffer
is indexed once and rewound between projections; an abandoned document is
reinitialized before reuse. All replay paths share one lazily allocated parser,
buffer and quota reservation per `TJsonParser`. Replay resources are released when
schema changes no longer require them. With no alternative types, temporary
replay storage is released at the end of each exceptional batch.

`TJsonParserConfig::UseSharedProjections` and `UseMixedProjections` are internal
comparison switches, enabled by default. They add no query or service settings.

## Projection failures and client delivery

A typed failure or missing required field retries the buffered batch through
isolated field decoders, including unique fields. Partial speculative outputs are
discarded before retry; callbacks and counters are not published twice. Isolating
even unique fields prevents an abandoned decoder from disrupting other fields.
On the first failed conversion of a replayed field, the parser validates its raw
slice with `IsValidJson`. Invalid slices follow shared message recovery. The outer
iterator alone cannot detect syntax errors inside a skipped slice. This check does
not validate every unrequested field.
Original message boundaries and offsets are preserved.

Consumers opting into `IParsedDataConsumer::SupportsColumnErrors()` receive dense
`TParsedColumnView` values and sparse `(row, status)` failures through
`GetParsedColumnView()`. Failed cells are cleared and unavailable, not optional
nulls. Views live only during `OnParsedData()`, and row indexes refer to the common
batch and its offsets. Only strict mode retains diagnostics. Skip mode records
row indexes with an empty status pointer. Legacy consumers retain aggregate strict errors and
whole-row compaction in skip mode.

Production delivery opts into these views. In `../filters/filters_set.cpp`, each
client's requested columns and next message offset determine eligibility before
PureCalc accesses values:

- Strict mode reports an eligible projection failure only to affected clients and
  stops those clients before processing the current batch. Failed clients receive
  no further data or progress callbacks.
- With `skip_json_errors`, only the affected clients skip the invalid rows. Other
  clients retain independently parseable projections of those rows. A physical
  failed row is counted once, independently of retries or client count.

Offsets are nondecreasing within each batch, with equal offsets for rows of one
message. Topic session restarts flush buffered records before seeking backwards.
The JSON parser also splits batches at decreasing offsets so binary search for a
client’s first eligible row remains valid.

A client starting at offset 100 ignores typed failures at offset 42, including
failures in an identical projection requested by another client. Row selections
retain original row indexes and apply to both filtered and unfiltered delivery.
`../format_handler.cpp` finalizes pending messages on delivered offset transitions
and `OnBatchFinish()`. Invalid trailing rows and entirely skipped messages must
not strand packed rows or prevent progress; wholly skipped messages use the
existing last-message progress handling.

Malformed JSON retains the existing shared message/batch recovery behavior.
Resource failures also retain shared handling; they are not per-client conversion
failures.

## Ownership and memory

Projections build independently owned MiniKQL strings and containers. Refcount
validation is a safety net, with full recursive checks only in debug builds. The
lifetime invariant is that PureCalc must never retain the last reference. Output
serialization makes data sent to clients independent, but does not remove the
need to preserve this invariant during filtering.

Plan metadata, builders, replay buffers and scratch storage are quota-accounted.
Simdjson allocations use the conservative `EstimateSimdJsonMemory` reservation;
input copies are charged through the parser allocator. Failure metadata uses that
allocator, while diagnostic strings/issue trees have a separate lazy quota
reservation. Per-client row selections reserve quota only when needed and report it under
the read group’s `MemoryQuota/ClientRowSelectionMemory` counter.
Exceptional reservations are released after use, including recovery and
destruction. Retained quota counters do not measure peak allocation or RSS.

## Validation and performance

Run correctness tests with debug checks enabled, from the repository root:

```bash
YA_SOURCE_ROOT="$PWD" ./ya make --build relwithdebinfo -tA \
  ydb/core/fq/libs/row_dispatcher/format_handler/ut 2>&1 | tail -80
```

Tests cover differential legacy/shared parsing, nested and mixed-container
projections, Json companions, duplicate keys, missing/null values, scalar
boundaries, malformed input, strict/skip isolation, historical offsets,
filtered/unfiltered delivery, message completion, schema changes and quota
exhaustion/recovery. The topic-session integration regression is
`TopicSessionTests::TwoSessionsWithDifferentColumnTypes` in
`ydb/core/fq/libs/row_dispatcher/ut`.

Use release or profile builds for performance measurements: relwithdebinfo enables
debug ownership checks that affect timing and memory. See
[the benchmark documentation](../bench/README.md) for commands, workloads and
measurements. Successful shared traversal targets Json-plus-typed fields and many
partially overlapping narrow schemas. Exceptional batches deliberately replay;
frequent failures can be materially more expensive.

## TODOs

- Add offset-aware provenance and client eligibility for malformed-message errors;
  typed projection failures already have client-specific handling.
- Explore sharing output values before selective PureCalc filters, especially for
  allocation-heavy structures. Preserve the last-reference invariant; evaluate
  refcount-check changes separately after measuring the benefit.
- Optimize frequent-error replay if workloads justify its complexity.
- Investigate the small Struct/Dict workload regression documented in the
  benchmarks.
- Extend conversion boundary coverage where useful: signed/unsigned limits,
  fraction/exponent lexemes, values around 2^53, float overflow and timestamp
  lexical/range limits, including nested containers. Any broader conversion or
  compatibility policy needs an explicit decision.
