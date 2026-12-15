# SimplePg

The SimplePg module provides access to some functions from the PostgreSQL codebase, with input and output arguments adapted to [primitive types](../../types/primitive.md).
By default, these functions require the module name to be specified as `SimplePg::foo`, but by adding [PRAGMA `SimplePg`](../../syntax/pragma.md#simplepg), they can be used in the global scope as `foo` (which guarantees that they will override the built-in YQL function, if any). With this pragma enabled, supported function names resolve to `SimplePg` even with an explicit namespace; for example, `Math::Round` calls `SimplePg::round`.

Many of the functions in this module have equivalents among other YQL functions.

## now

### Signature

```yql
SimplePg::now() -> Timestamp?
```

Available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md#added-the-simplepg-module-simple-pg-module).
No arguments.
Returns the current time.
Original [documentation](https://www.postgresql.org/docs/16/functions-datetime.html).
See also [CurrentUtcTimestamp](../../builtins/basic.md#current-utc), which returns a non-optional `Timestamp`; `SimplePg::now` returns `Timestamp?`. The time sources also differ: `SimplePg::now` uses the PostgreSQL execution context start time, whereas zero-argument `CurrentUtcTimestamp()` uses YQL cached time.

### Examples

```yql
PRAGMA SimplePg;
SELECT now();
```

## to_date

### Signature

```yql
SimplePg::to_date(Utf8?,Utf8?) -> Date32?
```

Available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md#added-the-simplepg-module-simple-pg-module).

Arguments:

* Date value string;
* Format string.

Parses the date according to the format string.
Original [documentation](https://www.postgresql.org/docs/16/functions-formatting.html).
See also [DateTime::Parse64](datetime.md#parse).

### Examples

```yql
PRAGMA SimplePg;
SELECT to_date('05 Dec 2000', 'DD Mon YYYY'); -- 2000-12-05
```

## to_char

### Signature

```yql
SimplePg::to_char(T?,Utf8?) -> Utf8?
```

`T` is a value type for which PostgreSQL can select a `to_char` overload using permitted implicit conversions. For example, `Bool` is not supported.

Available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md#added-the-simplepg-module-simple-pg-module).

Arguments:

* Primitive type value;
* Format string.

Formats the value according to the format string.
Original [documentation](https://www.postgresql.org/docs/16/functions-formatting.html).
See also [DateTime::Format](datetime.md#format).

### Examples

```yql
PRAGMA SimplePg;
SELECT to_char(125.8, '999D9'); -- " 125.8"
SELECT to_char(Timestamp('2002-04-20T17:31:12.66Z'), 'HH12:MI:SS'); -- 05:31:12
```

## date_part

### Signature

```yql
SimplePg::date_part(Utf8?,Timestamp64?) -> Double?
SimplePg::date_part(Utf8?,Interval64?) -> Double?
```

Available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md#added-the-simplepg-module-simple-pg-module).

Arguments:

* Component, possible [values](https://www.postgresql.org/docs/16/functions-datetime.html#FUNCTIONS-DATETIME-EXTRACT);
* Timestamp or interval.

Extracts the specified component from a timestamp or interval. Permitted components depend on the second argument type. Timestamps are converted to PostgreSQL `timestamp without time zone`, so `timezone`, `timezone_hour`, and `timezone_minute` are not supported for them.
Original [documentation](https://www.postgresql.org/docs/16/functions-datetime.html).
See also [DateTime::Get...](datetime.md#get).

### Examples

```yql
PRAGMA SimplePg;
SELECT date_part('hour', Timestamp('2001-02-16T20:38:40Z')); -- 20
SELECT date_part('minute', Interval('PT01H02M03S')); -- 2
```

## date_trunc

### Signature

```yql
SimplePg::date_trunc(Utf8?,Timestamp64?) -> Timestamp64?
```

Available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md#added-the-simplepg-module-simple-pg-module).

Arguments:

* Scale, possible [values](https://www.postgresql.org/docs/16/functions-datetime.html#FUNCTIONS-DATETIME-TRUNC);
* Timestamp.

Rounds the timestamp to the start of the specified scale.
Original [documentation](https://www.postgresql.org/docs/16/functions-datetime.html).
See also [DateTime::StartOfYear](datetime.md#startof), etc.

### Examples

```yql
PRAGMA SimplePg;
SELECT date_trunc('hour', Timestamp('2001-02-16T20:38:40Z')); -- 2001-02-16 20:00:00
SELECT date_trunc('year', Timestamp('2001-02-16T20:38:40Z')); -- 2001-01-01 00:00:00
```

## floor

### Signature

```yql
SimplePg::floor(Double?) -> Double?
```

Available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md#added-the-simplepg-module-simple-pg-module).

Arguments:

* Floating-point value;

Rounds a value down to the nearest integer.
Original [documentation](https://www.postgresql.org/docs/16/functions-math.html).
Analog - [Math::Floor](math.md).

### Examples

```yql
PRAGMA SimplePg;
SELECT floor(42.8); -- 42
SELECT floor(-42.8); -- -43
```

## ceil

### Signature

```yql
SimplePg::ceil(Double?) -> Double?
```

Available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md#added-the-simplepg-module-simple-pg-module).

Arguments:

* Floating-point value;

Rounds a value up to the nearest integer.
Original [documentation](https://www.postgresql.org/docs/16/functions-math.html).
Equivalent to [Math::Ceil](math.md).

### Examples

```yql
PRAGMA SimplePg;
SELECT ceil(42.2); -- 43
SELECT ceil(-42.8); -- -42
```

## round

### Signature

```yql
SimplePg::round(Double?,Int32?) -> Double?
```

Available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md#added-the-simplepg-module-simple-pg-module).

Arguments:

* Floating-point value;
* Number of decimal places. Pass `0` to round to an integer. In this release, specify this argument explicitly: the one-argument call selects a PostgreSQL SQL-language overload whose implementation is unavailable in YDB.

Rounds a value to the specified number of decimal places. Ties are rounded away from zero.
Original [documentation](https://www.postgresql.org/docs/16/functions-math.html).
See also [Math::Round](math.md), which uses different rounding semantics: with the `SimplePg` pragma disabled, `SimplePg::round(-2.5, 0)` returns `-3`, whereas `Math::Round(-2.5)` returns `-2`. With the pragma enabled, `Math::Round(-2.5)` selects the unavailable one-argument overload and fails; `Math::Round(-2.5, 0)` calls `SimplePg::round` and returns `-3`.

### Examples

```yql
PRAGMA SimplePg;
SELECT round(42.4382, 2); -- 42.44
SELECT round(1234.56, -1); -- 1230
```

Comparison with `Math::Round` with the pragma disabled:

```yql
PRAGMA DisableSimplePg;
SELECT SimplePg::round(-2.5, 0) AS pg_round, Math::Round(-2.5) AS math_round; -- -3, -2
```
