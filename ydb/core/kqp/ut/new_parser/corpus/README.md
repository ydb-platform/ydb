# Parser EXPLAIN corpus

SQL inputs from the new-parser prototype, [PR #59891](https://github.com/ydb-platform/ydb/pull/59891),
at commit `0ae528d9b7f8fc9c60fffd9aecc109a671b42f76`.

This is the input corpus for the production parser work. It currently uses the
legacy frontend with New RBO enabled and optimizer fallback allowed, as required
by the prototype's fallback cases. Each query is explained twice through independent compilations of the current
pipeline; the second run mocks the future new frontend. The harness compares
semantic RBO snapshots captured immediately after `PlanConverter`. It also checks
successful EXPLAIN and the presence of a physical plan. It does not execute query
data effects, compare result sets, or canonize physical plans.

## Files and execution

- `data/schemas/*.sql`: table definitions, including storage kind, nullability,
  primary keys, indexes, defaults, and generated columns.
- `data/queries/<source-suite>/*.sql`: standalone queries. SDK parameter types
  are represented by `DECLARE` statements when the original SQL omitted them;
  EXPLAIN does not need parameter values or table data.
- `data/manifest.json`: schema/query associations and original suite/test names.
  The same SQL file can be used with several schemas. Identical schema/query
  pairs are deduplicated while retaining their source tests.
- `data/prototype_only.json`: successful prototype EXPLAIN cases that the current
  frontend rejects. These are retained as inputs for the production parser and
  are not registered by the current harness. `prototype_frontend` distinguishes
  five cases verified through native AST-to-RBO lowering from four JOIN USING
  write cases that explain via the prototype's legacy frontend fallback.

The harness registers one test per manifest entry, creates an isolated in-process
YDB database, loads its schema, then submits each query using query-service
`EExecMode::Explain`. The compilation cache is disabled, and each run must produce
a compile request. A request-local observer captures all converted roots before
statistics or optimization, including result indices and effect ordering. The
test runtime dispatches events explicitly so capture injection is scoped to the
runner and request, without a process-global compiler hook.

Entries contain at most 32 queries sharing a schema to
amortize database setup. All query failures in an entry are reported with their
SQL paths. A failed schema setup fails the entry immediately. Tests do not depend
on data or on execution of earlier queries.

```bash
./ya make --build relwithdebinfo -tA ydb/core/kqp/ut/new_parser/corpus 2>&1 | tail -n 60
# Select a manifest entry by its key:
./ya make --build relwithdebinfo -tA ydb/core/kqp/ut/new_parser/corpus -F 'KqpParserCorpus::<entry>' 2>&1 | tail -n 60
```

To add a case, add a query file and associate it with the appropriate schema in
`manifest.json`. Create a new entry/schema when necessary. The harness discovers
entries from the manifest, so adding a case requires no C++ registration changes.
Keep the source test reference on imported cases.

## Semantic plan comparison and coverage

The test-only `opt/rbo/verification` library ports the initial-boundary subset of
semantic snapshot v1 from `upstream/smt-verification-main`, commit
`a89dcda11aacd6d74f89379627102b30f1a97cc0`. Physical-stage export and transformation
verification are excluded. The initial capture materializes derived type
annotations needed by the exporter; it applies no optimizer rules. Unsupported
operators, scalar operations and types retain the exporter's explicit rejection.

Comparison uses full-precision, key-sorted serialization of parsed snapshots.
It normalizes unordered catalog entries, graph-node/subplan collections, scan
mappings, join-key pairs and aggregate mappings. It preserves result-column
order, sort-key order, scalar argument order, UNION correspondences, root/result
identity, and IU/node IDs. This is structural comparison, not a proof of semantic
equivalence or comparison modulo ID renaming. New frontend integration may need
an explicit correspondence for independently allocated IDs.

Each fixture writes `<fixture>.rbo-coverage.json` under its test output directory
and logs a summary. Each query reports compilation counts, compared-root count,
source tests, and one of `matched`, `partial`, `gap`, `mismatch`, or
`explain_failed`. Missing conversion captures and unsupported snapshots are
coverage gaps, never matches. Supported roots are still compared in partially
supported bundles. Root/bundle cardinality, result-slot, and supported snapshot
mismatches fail the test and retain both complete captures in the report. EXPLAIN
failures also fail the test. The nine prototype-only cases remain deferred.

Focused regression checks are registered under `KqpTranslatedPlanComparison` and
`KqpTranslatedPlanIntegration`.

## Import scope

The import covers the prototype's RBO compatibility suites (operators,
aggregation, basic, effects, explain, fallback, join order, joins, metadata,
OLAP, physical, reads, subqueries, and workloads), plus its native SQL lowering
and end-to-end cases, including the standalone ClickBench row/column variants
and the gated 3,500-column schema variant. Query text and table metadata were
recovered from successful compilation replay records when running the prototype
tests. Direct AST-lowering
cases were imported from their SQL literals and mock schemas. Specialized OLAP
schema operations were copied from their original setup SQL.

The active manifest contains only inputs verified to EXPLAIN successfully on this
branch. The separate prototype-only manifest contains inputs verified to EXPLAIN
with the prototype; its five native cases also passed the prototype's guard
against frontend fallback.
Operator-only tests have no SQL to import. Negative compilation cases, setup DDL,
and internal statistics-service queries are omitted. Runtime-error cases are
included when their SQL explains successfully. Performance-only repetitions and
optimizer-setting variants of the same schema/query pair do not duplicate inputs.
No rows are loaded. The original result/plan assertions and benchmark statistics
are not copied.
