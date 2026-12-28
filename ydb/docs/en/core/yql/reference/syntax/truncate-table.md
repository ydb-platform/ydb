# TRUNCATE TABLE

`TRUNCATE TABLE` removes all rows from a [row-oriented](../../../concepts/glossary.md#row-oriented-table) or [column-oriented](../../../concepts/glossary.md#column-oriented-table) table and clears its indexes. The table schema stays intact.

{% if feature_flags.enable_truncate_column_table == false %}

In this version, `TRUNCATE TABLE` is disabled by default for column-oriented tables. [Check whether the cluster has the `enable_truncate_column_table` flag enabled](../../../reference/configuration/feature_flags.md#check-availability).

{% endif %}

## Syntax

```yql
TRUNCATE TABLE <table_name>;
```

For `<table_name>`, specify the table name or its full path, for example `/Root/test/my_table`.

## Concurrent reads and writes

* **Row-oriented tables** are locked for reads and writes while the operation runs.
* **Column-oriented tables** remain readable. New snapshots no longer include the deleted rows. A [Snapshot Read-Only](../../../concepts/transactions.md#snapshot-read-only) transaction that took its snapshot before `TRUNCATE TABLE` can continue reading the original data. {{ ydb-short-name }} physically deletes the data in the background once older snapshots no longer need it. A concurrent read-write transaction may abort if it conflicts with `TRUNCATE TABLE`.

## Limitations

* A column-oriented table must be writable and must not belong to a column store. `TRUNCATE TABLE` currently does not support column-oriented tables configured to [evict data to external storage](create_table/with.md#time-to-live).
* The operation cannot be interrupted or canceled after it has started.
* The operation cannot be performed if the table has:
    - an [asynchronous secondary index](../../../concepts/query_execution/secondary_indexes.md#async),
    - a [changefeed](alter_table/changefeed.md),
    - [asynchronous replication](../../../concepts/async-replication.md).

## Examples

Removes all data from the table with the full path `/Root/test/my_table`.

```yql
TRUNCATE TABLE `/Root/test/my_table`;
```

Removes all data from table `my_table` in the current database.

```yql
TRUNCATE TABLE `my_table`;
```

## See also

* [CREATE TABLE](create_table/index.md)
* [ALTER TABLE](alter_table/index.md)
* [DROP TABLE](drop_table.md)
