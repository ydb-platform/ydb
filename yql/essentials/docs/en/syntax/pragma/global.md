# Global

## Scope {#pragmascope}

Unless otherwise specified, a pragma affects all the subsequent expressions up to the end of the module where it's used. If necessary and logically possible, you can change the value of this setting several times within a given query to make it different at different execution steps.

There are also special scoped pragmas with the scope defined by the same rules as the scope of [named expressions](../expressions.md#named-nodes). Unlike scoped pragmas, regular pragmas can only be used in the global scope (not inside lambda functions, `ACTION`, `SUBQUERY`, etc.).

## AutoCommit {#autocommit}

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

Automatically run [COMMIT](../commit.md) after every statement.

## UDF {#udf}

| Arguments | Allowed in project settings |
| --- | --- |
| Attached library alias and optional module name prefix | Yes |

Imports all UDFs from an attached shared library (`.so`, compiled for Linux x64). If a prefix is specified, it is prepended to each imported module name, allowing multiple versions of a library to be loaded under different names.

## RuntimeLogLevel {#runtime-log-level}

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| String, one of `Trace`, `Debug`, `Info`, `Notice`, `Warn`, `Error`, `Fatal` | `Info` | No |

Allows you to change the logging level of calculations (for example, for UDFs) during query execution or at the stage of declaring the UDF signature.

## TablePathPrefix {#table-path-prefix}

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| String | — | Yes |

Add the specified prefix to the cluster table paths. It uses standard file system path concatenation, supporting parent folder `..` referencing and requiring no trailing slash. For example,

```yql
PRAGMA TablePathPrefix = "home/yql";
SELECT * FROM test;
```

The prefix is not added if the table name is an absolute path (starts with /).

## UseTablePrefixForEach {#use-table-prefix-for-each}

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

`EACH` uses [TablePathPrefix](#table-path-prefix) for each list item.

## Warning {#warning}

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| 1. Action<br/>2. Warning code or "*" | — | Yes |

Action:

* `disable`: Disable.
* `error`: Treat as an error.
* `default`: Revert to the default behavior.

The warning code is returned with the text itself (it's displayed on the right side of the web interface).

### Example

`PRAGMA Warning("error", "*");`
`PRAGMA Warning("disable", "1101");`
`PRAGMA Warning("default", "4503");`

In this case, all the warnings are treated as errors, except for the warning `1101` (that will be disabled) and `4503` (that will be processed by default, that is, remain a warning). Since warnings may be added in new YQL releases, use `PRAGMA Warning("error", "*");` with caution (at least cover such queries with autotests).

## SimpleColumns {#simplecolumns}

`SimpleColumns` / `DisableSimpleColumns`

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | true | Yes |

When you use `SELECT foo.* FROM ... AS foo`, remove the `foo.` prefix from the names of the result columns.

It can be also used with a [JOIN](../join.md), but in this case it may fail in the case of a name conflict (that can be resolved by using [WITHOUT](../select/without.md) and renaming columns). For `JOIN` in SimpleColumns mode, an implicit Coalesce is made for key columns: the query `SELECT * FROM T1 AS a JOIN T2 AS b USING(key)` in the SimpleColumns mode works same as `SELECT a.key ?? b.key AS key, ... FROM T1 AS a JOIN T2 AS b USING(key)`.

## CoalesceJoinKeysOnQualifiedAll

`CoalesceJoinKeysOnQualifiedAll` / `DisableCoalesceJoinKeysOnQualifiedAll`

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | true | No |

Controls implicit Coalesce for the key `JOIN` columns in the `SimpleColumns` mode. If the flag is set, the Coalesce is made for key columns if there is at least one expression in the format `foo.*` or `*` in `SELECT`: for example, `SELECT a.* FROM T1 AS a JOIN T2 AS b USING(key)`. If the flag is not set, then Coalesce for JOIN keys is made only if there is an asterisk '*' after `SELECT`

## StrictJoinKeyTypes

`StrictJoinKeyTypes` / `DisableStrictJoinKeyTypes`

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

If the flag is set, then [JOIN](../join.md) will require strict matching of key types.
By default, `JOIN` preconverts keys to a shared type, which might result in performance degradation.
`StrictJoinKeyTypes` is a [scoped](#pragmascope) setting.

## AnsiInForEmptyOrNullableItemsCollections

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

This pragma brings the behavior of the `IN` operator in accordance with the standard when there's `NULL` in the left or right side of `IN`. The behavior of `IN` when on the right side there is a Tuple with elements of different types also changed. Examples:

`1 IN (2, 3, NULL) = NULL (was Just(False))`
`NULL IN () = Just(False) (was NULL)`
`(1, null) IN ((2, 2), (3, 3)) = Just(False) (was NULL)`

For more information about the `IN` behavior when operands include `NULL`s, see [here](../expressions.md#in). You can explicitly select the old behavior by specifying the pragma `DisableAnsiInForEmptyOrNullableItemsCollections`. If no pragma is set, then a warning is issued and the old version works.

## AnsiRankForNullableKeys

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

Aligns the `RANK`/`DENSE_RANK` behavior with the standard if there are optional types in the window sort keys or in the argument of such window functions. It means that:

* The result type is always Uint64 rather than Uint64?.
* NULLs in keys are treated as equal to each other (the current implementation returns NULL).

You can explicitly select the old behavior by using the `DisableAnsiRankForNullableKeys` pragma. If no pragma is set, then a warning is issued and the old version works.

## AnsiCurrentRow

`AnsiCurrentRow` / `DisableAnsiCurrentRow`

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

`AnsiCurrentRow` aligns the implicit setting of a window frame with the standard if there is `ORDER BY`. `DisableAnsiCurrentRow` disables this mode. Both pragmas take no arguments.
If `AnsiCurrentRow` is not set, then the `(ORDER BY key)` window is equivalent to `(ORDER BY key ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`.
The standard also requires that this window behave as `(ORDER BY key RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`.
The difference is in how `CURRENT ROW` is interpreted. In `ROWS` mode `CURRENT ROW` is interpreted literally: the current row in a partition.
In `RANGE` mode, the end of the `CURRENT ROW` frame means "the last row in a partition with a sort key equal to the current row".

## OrderedColumns {#orderedcolumns}

| Allowed in project settings |
| --- |
| Yes |

`OrderedColumns`/`DisableOrderedColumns`

Output the [column order](../select/order_by.md) in `SELECT`/`JOIN`/`UNION ALL` and preserve it when writing the results. The order of columns is undefined by default.

## PositionalUnionAll {#positionalunionall}

| Allowed in project settings |
| --- |
| No |

Enable the standard column-by-column execution for [UNION ALL](../select/union.md#unionall). This automatically enables
[ordered columns](#orderedcolumns).

## RegexUseRe2

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

Use Re2 UDF instead of Pcre to execute SQL the `REGEX`,`MATCH`,`RLIKE` statements. Re2 UDF can properly handle Unicode characters, unlike the default Pcre UDF.

## ClassicDivision

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | true | Yes |

In the classical version, the result of integer division remains integer (by default).
If disabled, the result is always Double.
`ClassicDivision` is a [scoped](#pragmascope) setting.

## EmptyStructDistinctFix {#emptystructdistinctfix}

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| `'legacy'`, `'fail'`, or `'new'` | `'legacy'` before 2026.03, `'new'` starting with 2026.03 | No |

Controls how `SELECT DISTINCT *` handles rows without columns. The pragma applies to the whole query. You can explicitly select any of the three modes in every supported language version.

- `'legacy'` returns one empty row even when the input is empty.
- `'fail'` raises a type-checking error whenever the input row type has no columns, regardless of the number of rows.
- `'new'` returns no rows for empty input and one empty row for nonempty input.

```yql
PRAGMA EmptyStructDistinctFix = 'fail';
```

## StructMergeFix {#structmergefix}

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| `'legacy'`, `'fail'`, or `'new'` | `'legacy'` before 2026.03, `'new'` starting with 2026.03 | No |

Controls how [StructUnion and StructIntersection](../../builtins/struct.md#struct-combining) handle a field present in both structures when you omit the merge lambda. The pragma applies to the whole query.

- `'legacy'` uses both field types to infer the result type. The right field can determine the type even when the value comes from the left. For example, merging `1` with `2l` returns `1` of type `Int64`. Merging an `Int32?` on the left with an `Int32` on the right produces an `Int32`. If the left optional is empty, the query fails at runtime with `Failed to unwrap empty optional`.
- `'fail'` raises a type-checking error if the legacy result type differs from the left field type. This check also catches a populated `Int32?` paired with an `Int32`. If the types match, the query runs in legacy mode.
- `'new'` keeps the left field's type and value, including `NULL` and empty optionals. Only `StructUnion` includes fields found exclusively on the right.

The pragma does not affect custom merge lambdas, `StructDifference`, or `StructSymmetricDifference`.

```yql
PRAGMA StructMergeFix = 'new';
SELECT StructUnion(<|x: Nothing(Int32?)|>, <|x: 12345|>); -- <|x: NULL|> (x: Int32?)
```

## StrictSqlPragmaArgsValidation {#strictsqlpragmaargsvalidation}

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| Optional boolean | `'false'` before 2026.03, `'true'` starting with 2026.03 | No |

Controls argument validation for subsequent SQL pragmas in the module. Omitting the argument is equivalent to specifying `'true'`.

- `'false'` uses each pragma's original checks. Some pragmas ignore extra arguments. This value is allowed only before 2026.03.
- `'true'` checks the argument count against the minimum and maximum declared for each pragma before processing its values. Starting with 2026.03, strict validation is mandatory and setting `'false'` raises an error.

To check a query before upgrading, put this line at the beginning of the module.

```yql
PRAGMA StrictSqlPragmaArgsValidation;
```

For example, strict mode rejects `PRAGMA AutoCommit = 'true';` because `AutoCommit` takes no arguments. Use `PRAGMA AutoCommit;` instead.

## TestBitStringSemantics {#testbitstringsemantics}

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| `'legacy'`, `'new'`, or `'fail'` | `'legacy'` before 2026.03, `'new'` starting with 2026.03 | No |

Selects the behavior of [TestBit](../../builtins/basic.md#testbit-strings) for `String`, `Utf8`, and their optional types.

- `'legacy'` returns `Bool?` for all string arguments and `Just(false)` for a missing string.
- `'new'` returns `Bool` for plain strings and `Bool?` for optional strings. A missing string yields `NULL`.
- `'fail'` raises a type-checking error for string arguments, including optional strings. Use it to find calls affected by the 2026.03 change.

All three modes are available in 2026.02 and 2026.03. Integer arguments use the same semantics in every mode. This is a [scoped](#pragmascope) setting.

## UnicodeLiterals

`UnicodeLiterals`/`DisableUnicodeLiterals`

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

When this mode is enabled, string literals without suffixes like "foo"/'bar'/@@multiline@@ will be of type `Utf8`, when disabled - `String`.
`UnicodeLiterals` is a [scoped](#pragmascope) setting.

## WarnUntypedStringLiterals

`WarnUntypedStringLiterals`/`DisableWarnUntypedStringLiterals`

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

When this mode is enabled, a warning will be generated for string literals without suffixes like "foo"/'bar'/@@multiline@@. It can be suppressed by explicitly choosing the suffix `s` for the `String` type, or `u` for the `Utf8` type.
`WarnUntypedStringLiterals` is a [scoped](#pragmascope) setting.

## SimplePg

`SimplePg`/`DisableSimplePg`

| Value Type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

When enabled, functions from the [SimplePg](../../udf/list/simple_pg.md) module are imported into the global function scope.
When disabled, the `SimplePg::` prefix is ​​required to call them.

`SimplePg` is a [scoped](#pragmascope) setting.

## AllowDotInAlias

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

Enable dot in names of result columns. This behavior is disabled by default, since the further use of such columns in `JOIN` is not fully implemented.

## WarnUnnamedColumns

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | No |

Generate a warning if a column name was automatically generated for an unnamed expression in `SELECT` (in the format `column[0-9]+`).

## GroupByLimit

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Positive number | 32 | Yes |

Increasing the limit on the number of dimensions in [GROUP BY](../group_by.md).

## GroupByCubeLimit

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Positive number | 5 | Yes |

Increasing the limit on the number of dimensions in [GROUP BY](../group_by.md#rollup-cube-group-sets).

Use this option with care, because the computational complexity of the query grows exponentially with the number of dimensions.

## ResultRowsLimit

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| Non-negative integer | 0 | Yes |

Limits the number of rows returned in a query result. `0` adds no limit.

## ResultSizeLimit

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| Non-negative integer number of bytes | 0 | Yes |

Limits the returned result size in bytes. `0` adds no limit.

## BlockEngine

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| `disable`, `auto`, `force` | `disable` (may be overridden by service settings) | Yes |

Controls block execution: `disable` turns it off, `auto` permits block processing for supported operations, and `force` requires block execution.

## JsonQueryReturnsJsonDocument

`JsonQueryReturnsJsonDocument` / `DisableJsonQueryReturnsJsonDocument`

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| None | false | Yes |

Selects the result type of `JSON_QUERY`: `JsonQueryReturnsJsonDocument` enables `JsonDocument`, while `DisableJsonQueryReturnsJsonDocument` selects `Json`.

## AnsiOptionalAs

`AnsiOptionalAs` / `DisableAnsiOptionalAs`

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| None | true | Yes |

Allows omitting `AS` before an alias in `SELECT` and `GROUP BY`. `DisableAnsiOptionalAs` makes `AS` mandatory.

## WarnOnAnsiAliasShadowing

`WarnOnAnsiAliasShadowing` / `DisableWarnOnAnsiAliasShadowing`

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| None | true | Yes |

Enables a warning when an alias declared without `AS` matches an input column name, helping detect a missing comma. `DisableWarnOnAnsiAliasShadowing` disables the warning.

## AnsiImplicitCrossJoin

`AnsiImplicitCrossJoin` / `DisableAnsiImplicitCrossJoin`

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| None | false | Yes |

Allows implicit cross joins in `FROM`, such as `FROM A, B`. `DisableAnsiImplicitCrossJoin` disables this syntax.

## Greetings

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| Optional string | `"Hello, world! And best wishes from the YQL Team!"` | Yes |

Emits an informational message during query translation. Without an argument, prints a greeting from the YQL team.

## WarningMsg

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| String | — | Yes |

Emits a warning with the specified text during query translation. The warning can be controlled with [Warning](#warning).

## CheckedOps

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| `"true"` or `"false"` | false | Yes |

Enables checked integer arithmetic. Addition, subtraction, multiplication, division, modulo, negation, and the aggregation functions `SUM`/`SUM_IF` return `NULL` on overflow or division by zero.

## CostBasedOptimizer

| Arguments | Default | Allowed in project settings |
| --- | --- | --- |
| `disable`, `pg`, or `native` | `disable` | Yes |

Selects the cost-based optimizer for choosing the join order: `disable` disables it, `pg` selects the PostgreSQL optimizer, and `native` selects the native optimizer.
