# CREATE EXTERNAL TABLE

The `CREATE EXTERNAL TABLE` statement creates an [external table](../../../concepts/datamodel/external_table.md) with the given schema.

```yql
CREATE EXTERNAL TABLE table_name (
  column1 type1,
  column2 type2 NOT NULL,
  ...
  columnN typeN NULL
) WITH (
  DATA_SOURCE="data_source_name",
  LOCATION="path",
  FORMAT="format_name",
  COMPRESSION="compression_name",
  VALIDATE="true"
);
```

Where:

* `column1 type1`, `columnN typeN NULL` — column definitions and types;
* `data_source_name` — name of the [connection](../../../concepts/datamodel/external_data_source.md) to S3 ({{ objstorage-name }}).
* `path` — a file path, a directory prefix ending in `/`, or a wildcard pattern inside the data bucket.
* `format_name` — one of the [supported storage formats](../../../concepts/query_execution/federated_query/s3/formats.md).
* `compression_name` — one of the [supported compression algorithms](../../../concepts/query_execution/federated_query/s3/formats.md#compression).

By default, {{ ydb-short-name }} checks `LOCATION` when creating or replacing an S3 external table (`VALIDATE="true"`). {{ ydb-short-name }} uses the external data source's credentials to list objects in the bucket. If the bucket or path is missing, access is denied, or S3 fails to respond, the operation fails. A failed replacement leaves the existing table unchanged.

* A file path must match an object key exactly. The object can be empty.
* A wildcard pattern such as `logs/*.csv` must match at least one file.
* A directory must contain an object or a subdirectory. A directory marker such as `logs/` is sufficient. With `PARTITIONED_BY`, the path is a directory even without a trailing slash.
* `LOCATION="/"` accepts an empty bucket.

The check requires permission to list the bucket. It does not inspect file contents, apply `FILE_PATTERN`, or evaluate partition projections.

To create a table before uploading data, set `VALIDATE="false"` in the `WITH` clause. This skips the S3 request. {{ ydb-short-name }} still checks the schema and options locally. The setting applies only to the current statement.

Only a limited subset of data types is allowed:

- `Bool`.
- `Int8`, `Uint8`, `Int16`, `Uint16`, `Int32`, `Uint32`, `Int64`, `Uint64`.
- `Float`, `Double`.
- `Date`, `DateTime`.
- `String`, `Utf8`.

Without extra modifiers, a column has an [optional type](../types/optional.md) and may contain `NULL`. Use `NOT NULL` for a non-optional column.

## Example

The following query checks that `folder/` exists in the bucket specified by the external data source `bucket` and creates a table for gzip-compressed CSV files.

```yql
CREATE EXTERNAL TABLE s3_test_data (
  key Utf8 NOT NULL,
  value Utf8 NOT NULL
) WITH (
  DATA_SOURCE="bucket",
  LOCATION="folder/",
  FORMAT="csv_with_names",
  COMPRESSION="gzip"
);
```
