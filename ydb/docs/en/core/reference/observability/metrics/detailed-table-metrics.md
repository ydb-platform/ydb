# Detailed metrics for row tables

Detailed metrics show which row table receives the most writes and how those writes are distributed across its [partitions](../../../concepts/datamodel/table.md#partitioning_row_table). The level of detail does not affect how {{ ydb-short-name }} collects [aggregate metrics](index.md#datashards).

## Before you start {#prerequisites}

Ask your administrator to check two prerequisites.

1. The database has a [SysViewProcessor](../../../concepts/glossary.md#sys-view-processor).
1. All nodes serving the database started with the [feature flag](../../configuration/feature_flags.md#check-availability) `enable_data_shard_detailed_metrics` enabled.

The flag is off by default. You can set or reset `METRICS_LEVEL` only when the flag is on.

At the `PARTITION` level, the number of time series grows with the number of partitions and replicas. [Secondary index](../../../concepts/glossary.md#secondary-index) tables usually inherit the base table's setting.

## Enable detailed metrics {#enable}

Run one of the following [`ALTER TABLE`](../../../yql/reference/syntax/alter_table/index.md) statements. Replace `orders` with the path to an existing row table relative to the database.

Choose `TABLE` for **table totals**.

```yql
ALTER TABLE `orders` SET (METRICS_LEVEL = "TABLE");
```

Choose `PARTITION` for **table totals and metrics for each partition**.

```yql
ALTER TABLE `orders` SET (METRICS_LEVEL = "PARTITION");
```

## Check the setting {#check}

Run [`SHOW CREATE TABLE`](../../../yql/reference/syntax/show_create.md) after changing the level.

```yql
SHOW CREATE TABLE `orders`;
```

Look for `METRICS_LEVEL` in the `CreateQuery` column. For example, `METRICS_LEVEL = 'PARTITION'` confirms that you enabled partition metrics. If the parameter is absent, the table inherits the database setting.

## Compare write rates across partitions {#compare}

Open the database's [Compute tab](../../ydb-ui/ydb-monitoring.md#tenant_compute_page). In the **Tablets** column, find the node running `SysViewProcessor`. Open the node's [monitoring interface](../../../devops/observability/monitoring.md#web-metrics-subgroup), select `ydb_detailed` and find the table by its [labels](index.md#detailed-table-metrics).

At the `PARTITION` level, wait for the counters to appear for all partitions. Metrics update periodically, so take two samples about a minute apart. If a counter resets or the set of partitions changes, start a new interval.

1. For each `tablet_id`, calculate the increase in both row counters. Use `table.datashard.partition.write.rows` for regular writes and `table.datashard.partition.bulk_upsert.rows` for bulk uploads.
1. Add the two increases and divide by the number of seconds between samples. Compare the resulting rates in rows per second.

These rates measure write activity. They can include writes that YDB rolled back and rows it skipped during bulk uploads. An overloaded partition can show a zero bulk upload rate if it rejects every batch.

To keep a history, collect `ydb_detailed` separately on every node that can host `SysViewProcessor`. This lets you follow the database if the processor moves. For [Prometheus](../../../devops/observability/monitoring.md#web-metrics-prometheus), use the path `/counters/counters=ydb_detailed/name_label=name/prometheus`. The exporter replaces dots in metric names with underscores.

## Disable detailed metrics or restore the default {#disable}

To stop collecting detailed metrics for this table, set `METRICS_LEVEL` to `DATABASE`.

```yql
ALTER TABLE `orders` SET (METRICS_LEVEL = "DATABASE");
```

To inherit the database setting again, reset the parameter. If the database default enables detailed metrics, the table will report them again.

```yql
ALTER TABLE `orders` RESET (METRICS_LEVEL);
```

[Check the setting](#check) again. After `SET`, the result includes `METRICS_LEVEL = 'DATABASE'`. After `RESET`, it omits `METRICS_LEVEL`.
