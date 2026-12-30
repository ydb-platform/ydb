# Parser EXPLAIN corpus

SQL inputs from the new-parser prototype, [PR #59891](https://github.com/ydb-platform/ydb/pull/59891),
at commit `0ae528d9b7f8fc9c60fffd9aecc109a671b42f76`.

The harness normally compiles each active input with both the legacy frontend and
the native frontend imported from the prototype. Both use this branch's New RBO and
its production pre-CBO cache checkpoint, after early logical rewrites and before
range and index selection. The two independent runners use identical schemas and
settings, with `EnableNewYqlParser` disabled for the baseline and enabled for the
candidate. The flag defaults to false outside these tests.

Fixtures marked `native_only` cover syntax unsupported by the legacy frontend.
They require successful native EXPLAIN and pre-CBO captures, fail on frontend
fallback or serialization failure, and do not claim legacy plan equivalence.

Each query must EXPLAIN successfully and produce a physical plan. The manifest
fixtures do not execute data effects or compare result sets; focused integration
tests separately execute regressions for confirmed semantic differences.
Native frontend selection and
explicit fallback reasons are captured separately from the plans: successfully
compiling through fallback never counts as native coverage.

## Files and execution

- `data/schemas/*.sql`: table definitions, including storage kind, nullability,
  primary keys, indexes, defaults, and generated columns.
- `data/queries/<source-suite>/*.sql`: standalone queries. SDK parameter types
  are represented by `DECLARE` statements when the original SQL omitted them;
  EXPLAIN does not need parameter values or table data.
- `data/manifest.json`: schema/query associations and original suite/test names.
  The same SQL file can be used with several schemas. Identical schema/query
  pairs are deduplicated while retaining their source tests.
- `data/prototype_only.json`: reserved for prototype inputs not yet registered
  by the current harness. It is empty: all nine former exclusions are active.
- `../fallback/data/schema_fallback.json`: schema/query associations covered by
  fallback rejection tests instead of successful-plan comparison. The three
  queries associated with `TestTable_a0084877b9` require a stored generated
  column using `RandomNumber`. Shared schema validation rejects it in both
  frontends, before any query can run. Their SQL and original source references
  are retained; `KqpYqlCoverage::StoredRandomGeneratedSchemaUsesFallback` checks
  the legacy route and expected rejection with the native parser on and off.
  These cases do not count as native coverage or successful fallback EXPLAINs.

The harness registers one test per manifest entry, creates an isolated in-process
YDB database, loads its schema, then submits each query using query-service
`EExecMode::Explain`. The compilation cache is disabled, and each run must produce
a compile request. Pre-CBO snapshot generation is enabled. A request-local observer
copies each `TPlanRoot` produced by `SerializePlanRoot` at the cache checkpoint,
including result indices, effect ordering, and block-engine mode. It records
serialization exceptions as explicit gaps and continues capturing later roots even
if the cache snapshot has been abandoned. The observer never annotates or rewrites
the plan. The test runtime dispatches events explicitly so capture injection is
scoped to the runner and request, without a process-global compiler hook.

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

Two Serial/generated-column fixtures follow the upstream correction in
[PR #62097](https://github.com/ydb-platform/ydb/pull/62097): `PreparedRows` generates
its stored value from the payload default, and `TestTable_961b4d6054` uses a VIRTUAL
column for its Serial-dependent expression. Their original query paths and source
references are retained. The runner enables both stored and virtual generated
columns so these cases remain executable under current schema validation.


## Protobuf plan comparison and coverage

Captures store `NKikimrKqpRbo::TPlanRoot` messages directly. Identical messages
have a fast path; otherwise the comparator walks the protobuf operator graph and
deserializes the embedded YQL expression graph into a separate context.

Structural comparison permits source-position differences and a consistent,
bijective correspondence between IU, operator, expression and hub IDs. Lambda
arguments are compared by binding identity rather than spelling. Unused registry
entries, generated-name counters and diagnostic IU aliases/temporary labels do
not determine equivalence. Physical source columns, public output names/order,
callables, literals, parameters, argument types, operator properties, result
identity and effect ordering remain significant. Source-column sets are matched
by physical column name; ID-keyed maps are matched through their output bindings.
Dead generated fields retained only in cached lambda argument types are ignored;
all live argument types are checked. Atom quoting/multiline flags are formatting,
while binary-content flags remain significant. Other sequence orders are retained.

The comparator does not perform algebraic rewrites or normalize away different
operator structures. Missing captures and serialization failures remain coverage
gaps. The observer never modifies the production plan, and diagnostics retain
both original protobuf messages so differences can be reviewed without losing
source information.

Each fixture writes `<fixture>.rbo-coverage.json` under its test output directory
and logs a summary. JSON is only the coverage-report format. Each query reports
compilation counts and errors, compared-root count, source tests, and one of `matched`, `native_only`,
`partial`, `gap`, `mismatch`, `frontend_fallback`, or `explain_failed`. Missing or failed serialization
captures are non-failing gaps, never matches. Unequal capture counts are reported
with both counts as a gap; positional root pairing is skipped because it is
ambiguous. With equal capture counts, supported roots are still compared when
other roots cannot be serialized. Structural mismatches fail the test and include
protobuf field differences and both complete protobuf text dumps in the report.
EXPLAIN failures also fail the test.

Focused regression checks are registered under `KqpPreCboPlanComparison`,
`KqpPreCboStructuralComparison` and `KqpPreCboPlanIntegration`. They cover allowed
ID/position changes, changed literals/types/parameters/bindings, ordering, root
identity, missing captures and serialization failures. Integration checks compile
reads, sorts and aggregates through both frontends and require native selection;
additional baseline checks cover writes, windows and parameter sources. The integration test also checks
that a redundant nested sort is removed before capture while a top-level sort is
preserved.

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

The active manifest contains 399 fixtures / 3,274 schema-query pairs. It includes
the five formerly excluded native cases for CTE sharing, column aliases, nested
correlated subqueries, aggregate aliases in HAVING, and expression grouping keys.
The `t_c0f6522b1b_native_only` fixture requires native compilation for these five
cases and four two-argument MIN_BY/MAX_BY cases. The legacy YqlSelect translator
does not support these aggregates. The four restored JOIN USING
write inputs also require native compilation, in the
`UsingLeft_UsingOutput_UsingRight_08fb2c75d9` fixture.
`BigSerialValuesAndReturning` and `BigSerialValuesAndReturningIndexed` import the
INSERT cases from `KqpYqlCoverage::BigSerialValuesAndReturning` in PR #63022,
including generated and explicit IDs, INSERT SELECT, multirow VALUES and RETURNING.
`BigSerialInsertSelectKeepsSemiJoinAtCbo4` imports that PR's semi-join reproducer
as a native-only fixture because the legacy frontend's RBO translation rejects
SEMI joins. All three fixtures use CBO level 4. The other 396 fixtures retain
the two-frontend comparison.
Operator-only tests have no SQL to import. Negative compilation cases, setup DDL,
and internal statistics-service queries are omitted. Runtime-error cases are
included when their SQL explains successfully. Performance-only repetitions and
optimizer-setting variants of the same schema/query pair do not duplicate inputs.
No rows are loaded. The original result/plan assertions and benchmark statistics
are not copied.

## Controlled frontend import

The imported frontend lives in `ydb/core/kqp/host/new_parser`: default and ANSI
ANTLR parsers, the owning AST (`TScriptAST`, `TTypeSyntax`), name resolution,
YQL scalar lowering/type annotation and direct RBO lowering. Host integration
loads metadata and explicitly retries unsupported constructs through the legacy
frontend. Syntax, name-resolution and type errors remain diagnostics.

The import retains this branch's optimizer and snapshot infrastructure. It does
not bring over the prototype's lazy-provider, physical-optimizer or compilation
performance refactors. Native execution respects the branch's row-table, DML and multi-statement fallback
policies. Native RBO supports two-argument MIN_BY/MAX_BY. The limit, DISTINCT
and window variants still request fallback. Native reads compute virtual
generated columns from physical dependencies
using the provider's validated expressions. Generated-column writes retain their
frontend fallback. Native JOIN USING supports inner, outer, semi, only and
exclusion joins, retaining qualified input keys and merged unqualified keys.
The legacy YqlSelect path supports IN COMPACT; JOIN USING remains unsupported
in that path.

Native metadata resolution uses the provider's session-local temporary-table
aliases and preserves catalog kind, system-view identity and hidden system
columns. Temporary tables and system views use native reads; enabled system
columns are available explicitly but are excluded from stars, aliases and write
defaults. External-table schemas resolve natively, with source lowering still
requesting fallback. SQL views are recognized before requesting fallback for
view expansion.

The frontend also handles SQL/JSON expressions, scalar data constructors,
PostgreSQL literals/types, module callable values, regex predicates and closed
deterministic scalar definitions. Supported query pragmas include column order,
block execution, warning policy, nullable IN semantics, LIKE optimization,
literal modes and arithmetic modes. Volatile scalar definitions retain the
explicit fallback that protects single evaluation across relational roots.

The imported phase tests are in `ydb/core/kqp/host/ut`. Focused native RBO,
parameter, write, pragma and fallback tests are in `new_parser/fallback`. POC
workload-counter tests and physical-optimizer feature tests are not imported;
their SQL inputs remain in this corpus. This avoids bringing in unrelated
optimizer changes just to satisfy prototype-specific runtime assertions.

## Initial port validation

The 2026-12-08 run on base commit `d07f621e63070831c16e51688c3adeb192f45362`
completed all 395 fixtures / 3,257 schema-query pairs with no EXPLAIN failures
or timeouts. It reported 1,610 native matches, 1,079 mismatches and 568 fallback
statuses. One mismatch records a native-to-legacy retry with a different capture
count, so the total number of queries that used fallback is 569. Fallback does
not establish native equivalence.

All 166 imported phase/fallback tests and all 15 focused comparator/integration
tests passed, including the native column-table aggregate regression. The full
corpus target remains failing: 171 tests passed and 239 failed, including those
15 focused tests in the passing count. No mismatch is suppressed or marked as
an expected failure.

The differences include scalar expression shape, expression reference/sharing
patterns, write options, result-column metadata, limit ordering and window
definitions. They require individual investigation: a mismatch is not by itself
proof of different query results, and the comparator conservatively preserves
field presence and computational sharing. The default-off flag keeps this
initial import separate from production frontend selection while the corpus
provides regression coverage for subsequent compatibility fixes.

## Compatibility-fix validation

The full runs on 2026-12-08 completed all 395 fixtures / 3,257 schema-query
pairs with no EXPLAIN failures or timeouts:

| Outcome | Initial import | After native compatibility fixes | After legacy fixes and gap reporting |
| --- | ---: | ---: | ---: |
| Native plan matches | 1,610 | 2,673 | 2,676 |
| Frontend fallback statuses | 568 | 569 | 570 |
| Capture-gap statuses | 0 | 0 | 11 |
| Mismatches | 1,079 | 15 | 0 |

The native compatibility run passed all 174 parser phase/fallback tests. The
latest plan-only run passes **all 408 tests: 395 corpus fixtures and 13 focused
comparator/integration checks**, including nullable UNION and FULL JOIN.
The same 12 missing-capture cases remain visible: 11 have `gap` status and one
has `frontend_fallback` status with the capture gap recorded alongside it.
There are no structural mismatches. Neither gaps nor fallback count as native
equivalence. There are no expected-failure annotations or query-specific
mismatch suppressions.

Reproduce the plan-equivalence validation with:

```bash
./ya make --build relwithdebinfo -tA ydb/core/kqp/ut/new_parser/corpus -F 'KqpParserCorpus::*' -F 'KqpPreCboPlanComparison::*' -F 'KqpPreCboStructuralComparison::*' -F '*NativeAndLegacyPreCboPlans*' 2>&1 | tail -n 60
```

The fixes align native scalar expression shapes and sharing, projection and
aggregate boundaries, window inputs/frames, column ordering, set-operation
coercions, subquery bindings, and write contracts with the existing pipeline.
Scalar sharing uses the existing YQL CSEE on typed lambdas, preserving resolved
input bindings. Validated table descriptors are cached within a compilation.

Relational sharing also stays within a compilation. Its structural key includes
validated table/schema identities, output names/types, settings represented in
the typed tree, and scalar expressions with explicit input-slot mappings. Hashes
only select candidates; full key equality is required. Equivalent deterministic,
uncorrelated read producers use the existing `TReplicate` hub with fresh consumer
bindings. Writes, volatile/unknown UDF calls, correlated queries, LIMIT/OFFSET,
windows, grouping sets, and compound-query roots are excluded from this cache.
Uncorrelated scalar, EXISTS, and IN subqueries can participate in an enclosing
query's key; IN includes its lookup expression. Independent sublink producers
remain local to their expressions. Repeated aliases of an already shared named
producer preserve the mapping from visible columns to producer slots.

Regression coverage checks identical aggregates, different predicates/types/
schema versions/settings, self-join and swapped-alias bindings, volatile and
correlated queries, scalar subqueries, and IN lookup expressions. The comparator
was not changed during these compatibility fixes.

### Remaining corpus differences

Twelve cases have no legacy pre-CBO capture and one candidate capture. They are
reported as non-failing coverage gaps because plan equivalence cannot be established:

| Query group (paths under `data/queries`) | Cases |
| --- | ---: |
| `fallback/KqpRboYql_QualifiedStarSubqueryFallsBackToYqlOptimizer_001.sql` | 1 |
| `fallback/KqpRboYql_SemiJoinFallbackWithStats_Profile_001.sql` | 1 |
| `physical/KqpRboYql_ShuffleEliminationRightJoinAliasReproducer_001.sql` | 1 |
| `workloads/KqpRboYql_ClickBench_YQL_{006,016,020,026}.sql` | 4 |
| `native/KqpNewYqlRboLowering_SemiCrossAndOuterJoinKinds_{003,004,005}.sql` | 3 |
| `native/KqpNewYqlRboLowering_SetProjectionOrderSurvivesTypeRecomputation_{001,004}.sql` | 2 |

### Resolved legacy plan differences

- `effects/KqpRboYql_InsertSelectColumnOrder_Distinct_{002,008}.sql`: the
  legacy INSERT wrapper moved ORDER BY outside the source SELECT but left its
  top-level LIMIT/OFFSET inside. KQP lowering now defers the source LIMIT/OFFSET
  until after the generated INSERT wrapper's sort, preserving sort-before-limit
  order in the pre-CBO plan without changing the SQL frontend.
- `physical/KqpRboYql_PushFilterThroughUnionAll_007.sql`: legacy set-operation
  conversion widened non-nullable inputs only for immediate Map producers.
  It now adds the same edge-local nullable conversion for nested UNIONs and
  other producers, without mutating shared producer bindings.

All three cases now match through the unchanged comparator. The focused run
passes both affected fixtures (10 schema-query pairs) and the strict
integration test. The separate FULL JOIN star-projection fix from
[PR #62267](https://github.com/ydb-platform/ydb/pull/62267) was cherry-picked as
`8d766081788cc64cbdc1fb5da43e2fdffd5cc669`; its plan comparison also passes.
Validation for these changes uses plan equivalence; no execution-test additions
are included. `EnableNewYqlParser` remains disabled by default.
