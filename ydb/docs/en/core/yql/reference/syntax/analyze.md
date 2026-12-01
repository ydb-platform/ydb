# ANALYZE

{% if feature_flags.enable_column_statistics == false %}
{% note info "Feature is disabled by default" %}

In this version, column statistics are disabled by the [`enable_column_statistics`](../../../reference/configuration/feature_flags.md) flag. `ANALYZE` and the use of statistics by the optimizer become available after you enable the flag in the cluster configuration. [How to check availability](../../../reference/configuration/feature_flags.md#check-availability).

{% endnote %}
{% endif %}

`ANALYZE` forces the collection of statistics for [{{ ydb-short-name }} cost-based optimizer](../../../concepts/query_execution/optimizer.md).

## Syntax

```yql
ANALYZE <path_to_table> [ (<column_name> [, ...]) ]
```

This command forces the synchronous collection of table statistics and column statistics for the specified columns or for all columns if none are specified. `ANALYZE` returns once all the requested statistics have been collected and are up to date.

* `path_to_table` — the path to the table for which statistics should be collected.
* `column_name` — collect column statistics only for the specified columns of the table.

The current set of statistics is described in [{#T}](../../../concepts/query_execution/optimizer.md#statistics).
