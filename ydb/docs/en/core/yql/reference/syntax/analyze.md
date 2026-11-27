# ANALYZE

<<<<<<< HEAD
`ANALYZE` forces the collection of statistics for [{{ ydb-short-name }} cost-based optimizer](../../../concepts/query_execution/optimizer.md).
=======
{% if feature_flags.enable_column_statistics == false %}
{% note info "Feature is disabled by default" %}

In this version, column statistics are disabled by the [`enable_column_statistics`](../../../reference/configuration/feature_flags.md) flag. `ANALYZE` and the use of statistics by the optimizer become available after you enable the flag in the cluster configuration. [How to check availability](../../../reference/configuration/feature_flags.md#check-availability).

{% endnote %}
{% endif %}

`ANALYZE` collects statistics for a table and its columns. The [{{ ydb-short-name }} cost-based optimizer](../../../concepts/query_execution/optimizer.md) uses them to estimate how much data a query will process and choose an execution plan.

The statement works with one table and completes after updating the statistics.
>>>>>>> 68997f0c935 (add description about feature flag enable_column_statistics (#59841))

## Syntax

```yql
ANALYZE <path_to_table> [ (<column_name> [, ...]) ]
```

This command forces the synchronous collection of table statistics and column statistics for the specified columns or for all columns if none are specified. `ANALYZE` returns once all the requested statistics have been collected and are up to date.

* `path_to_table` — the path to the table for which statistics should be collected.
* `column_name` — collect column statistics only for the specified columns of the table.

The current set of statistics is described in [{#T}](../../../concepts/query_execution/optimizer.md#statistics).
