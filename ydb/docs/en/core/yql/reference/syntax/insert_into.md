# INSERT INTO

{% include [column-and-row-tables-in-read-only-tx](../../../_includes/limitation-column-row-in-read-only-tx-warn.md) %}

{% if select_command != "SELECT STREAM" %} Adds rows to the table.{% if feature_bulk_tables %} If the target table already exists and is not sorted, the operation `INSERT INTO` adds rows at the end of the table. In the case of a sorted table, YQL tries to preserve sorting by running a sorted merge. {% endif %}{% if feature_map_tables %} If you try to insert a row into a table with an existing primary key value, the operation fails with the `PRECONDITION_FAILED` error code and the `Operation aborted due to constraint violation: insert_pk` message returned.{% endif %}

{% if feature_mapreduce %}The table is searched by name in the database specified by the [USE](use.md) operator.{% endif %}

The examples below assume that `my_table` has columns `Column1: Int32`, `Column2: String`, `Column3: String?`, and `Column4: Int32?`. The `source_table` used in the `SELECT` example has columns `SourceTableColumn1: Int32` and `SourceTableColumn2: String`.

`INSERT INTO` lets you perform the following operations:

* Adding constant values using [`VALUES`](values.md).

  ```yql
  INSERT INTO my_table (Column1, Column2, Column3, Column4)
  VALUES (345987,'ydb', 'Pied piper', 1414);
  COMMIT;
  ```

  ```yql
  INSERT INTO my_table (Column1, Column2)
  VALUES (345988, "foo"), (345989, "bar");
  ```

* Saving the `SELECT` result.

  ```yql
  INSERT INTO my_table
  SELECT SourceTableColumn1 AS Column1, "Empty" AS Column2, SourceTableColumn2 AS Column3
  FROM source_table;
  ```

{% else %}

Send the result of the [SELECT STREAM](select_stream.md) calculation to the specified stream on the cluster specified by the [USE](use.md) operator. The stream must exist and have a scheme matching the query result.

## Examples

```yql
INSERT INTO my_stream_dst
SELECT STREAM key FROM my_stream_src;
```

You can specify a table on a {{ ydb-short-name }} cluster as the target. The table must exist at the time you create the operation. The table schema must be compatible with the type of query result.


```yql
INSERT INTO ydb_cluster.`my_table_dst`
SELECT STREAM * FROM rtmr_cluster.`my_stream_source`;
```

{% endif %}



{% if feature_insert_with_truncate %}

Inserts can be made with one or more modifiers. A modifier is specified after the `WITH` keyword following the table name: `INSERT INTO ... WITH SOME_HINT`.

The following rules apply when working with modifiers:

- If a modifier has a value, it's indicated after the `=` sign: `INSERT INTO ... WITH SOME_HINT=value`.
- If necessary, specify multiple modifiers, they should be enclosed in parentheses: `INSERT INTO ... WITH (SOME_HINT1=value, SOME_HINT2, SOME_HINT3=value)`.

To clear the table of existing data before writing new data to it, add the modifier: `INSERT INTO ... WITH TRUNCATE`.

## Examples

```yql
INSERT INTO my_table WITH TRUNCATE
SELECT key FROM my_table_source;
```

{% endif %}

{% if feature_federated_queries %}

When working with [external file data sources](../../../concepts/datamodel/external_data_source.md), you can specify additional parameters:

* `FORMAT` — stored data format in file storage for [federated queries](../../../concepts/query_execution/federated_query/s3/formats.md). Allowed values: `csv_with_names`, `tsv_with_names`, `json_list`, `json_each_row`, `json_as_string`, `parquet`, `raw`.
* `COMPRESSION` — file compression in file storage for [federated queries](../../../concepts/query_execution/federated_query/s3/formats.md#compression). Allowed values: [gzip](https://en.wikipedia.org/wiki/Gzip), [zstd](https://en.wikipedia.org/wiki/Zstd), [lz4](https://en.wikipedia.org/wiki/LZ4), [brotli](https://en.wikipedia.org/wiki/Brotli), [bzip2](https://en.wikipedia.org/wiki/Bzip2), [xz](https://en.wikipedia.org/wiki/XZ_(compression_algorithm)).
* `PARTITIONED_BY` — list of [partition columns](../../../concepts/query_execution/federated_query/s3/partitioning.md) for data in file storage in federated queries. Lists columns in the order they appear in the file layout.
* `projection.enabled` — flag to enable [extended data partitioning](../../../concepts/query_execution/federated_query/s3/partition_projection.md). Allowed values: `true`, `false`.
* `projection.<field_name>.type` — field type for [extended data partitioning](../../../concepts/query_execution/federated_query/s3/partition_projection.md). Allowed values: `integer`, `enum`, `date`.
* `projection.<field_name>.<options>` — extended properties of a field for [extended data partitioning](../../../concepts/query_execution/federated_query/s3/partition_projection.md).

## Example

```yql
INSERT INTO `connection`.`test/`
WITH
(
  FORMAT = "csv_with_names"
)
SELECT
    "value" AS value, "name" AS name
```

Where:

* `connection` — name of the connection to S3 ({{ objstorage-full-name }}).
* `test/` — path inside the bucket where data is written. Files are created with random names.

{% endif %}

## INSERT INTO ... RETURNING {insert-into-returning}

Inserts rows and returns their values in a single operation. It allows to retrieve data from the rows being inserted without needing to perform a separate SELECT query afterwards.

### Examples

* Return all values of modified rows

```yql
INSERT INTO some_table (id, year, color, price)
VALUES (1103, 2023, 'blue', 400)
RETURNING *;
```

* Return specific columns

```yql
INSERT INTO some_table (id, color, price)
VALUES 
    (1101, 'red', 200),
    (1102, 'green', 300)
RETURNING id, price;
```
