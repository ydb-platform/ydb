# Unsupported classic SQL constructs

## Correlated EXISTS and NOT EXISTS {#not-exists}

`EXISTS` and `NOT EXISTS` can be used with uncorrelated subqueries. Correlated subqueries are not supported. To select rows based on the presence or absence of matching rows, use `LEFT SEMI JOIN` or `LEFT ONLY JOIN`. For details, see [Correlated subqueries, EXISTS, and NOT EXISTS](correlated-subqueries.md).

## NATURAL JOIN {#natural-join}

An alternative is to explicitly list the matching columns on both sides.

## NOW() / CURRENT_TIME() {#now}

An alternative is to use the functions [CurrentUtcDate, CurrentUtcDatetime and CurrentUtcTimestamp](../builtins/basic.md#current-utc).

## Supported set operations: INTERSECT and EXCEPT {#intersect-except}

YQL supports `INTERSECT` and `EXCEPT`. See [Compound query](select/index.md#compound-select-overview) for syntax, duplicate handling, and operator precedence.
