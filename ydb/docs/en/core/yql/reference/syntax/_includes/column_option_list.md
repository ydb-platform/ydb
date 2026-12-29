### FAMILY <family_name> (column setting)

{% if oss == true and backend_name == "YDB" %}

{% include [OLTP_only_allow_note](../../../../_includes/only_allow_for_oltp_note.md) %}

{% endif %}

Specifies the belonging of this column to the specified group of columns. For more details, see the section [{#T}](../create_table/family.md).

### DEFAULT <default_value>

{% include [column_table_default_note](column_table_default_note.md) %}

{% note warning %}

The `DEFAULT` option is supported with literals and constant expressions that can be evaluated when the table is created or altered.

{% endnote %}

Allows you to set a default value for the column. If no value is specified for this column when inserting a row, the specified default value will be used. The default value must match the data type of the column.

For example, `DEFAULT` can contain `2 + 2` or `CAST(2 + 2 AS Uint32)`. The evaluated value is stored in the table schema; the expression is not evaluated again when a row is inserted.

`DEFAULT NULL` does not provide a value to substitute on write. For a nullable column, it is equivalent to omitting `DEFAULT`. Combining `NOT NULL` with `DEFAULT NULL` does not fill omitted values: `ADD COLUMN ... NOT NULL DEFAULT NULL` is rejected, and a write that omits the column fails.

[`BulkUpsert`](../../../../recipes/ydb-sdk/bulk-upsert.md) does not apply `DEFAULT`. If a column has a default, include that column in the `BulkUpsert` request.

The `DEFAULT false NOT NULL` construct is not allowed due to ambiguity of interpretation. In this case, use `(DEFAULT false, NOT NULL)` or `NOT NULL DEFAULT false`.

### NULL

This column can contain `NULL` values (by default).

### NOT NULL

This column does not accept `NULL` values.

### COMPRESSION([algorithm=<algorithm_name>[, level=<value>]]) {#compression}

{% if oss == true and backend_name == "YDB" %}

{% include [OLAP_only_allow_note](../../../../_includes/only_allow_for_olap_note.md) %}

{% endif %}

The following compression parameters can be set for columns:

* `algorithm` — the data compression algorithm. Allowed values: `off` (disable compression), `lz4`, `zstd`.
* `level` — the compression level, supported only for the `zstd` algorithm (values from 0 to 22 are allowed).

If `COMPRESSION()` is specified without parameters, the default compression is used for the column. Currently, it is `lz4`; in future versions, it will be possible to configure the default compression at the cluster or table level.

### ENCODING([OFF|DICT]) {#encoding}

{% if oss == true and backend_name == "YDB" %}

{% include [OLAP_only_allow_note](../../../../_includes/only_allow_for_olap_note.md) %}

{% endif %}

Allows you to set the data encoding method for the column.

Available options:

* `ENCODING(DICT)` — enables dictionary encoding. Repeating values are replaced with small integer identifiers, and the values themselves are stored in a dictionary. Dictionary encoding is effective for columns with low cardinality (a small number of unique values). It reduces the amount of stored data and speeds up some operations. It is supported only for comparable data types, such as `String`, `Timestamp`, `UInt64`, and others. Using `ENCODING(DICT)` for incomparable types, such as `Json`, `JsonDocument`, or `Yson`, will result in an error.
* `ENCODING(OFF)` — disables special encoding. Data will be stored in the standard format without additional encoding.

If `ENCODING()` is set without parameters, the default encoding will be used for the column. Currently, it is `OFF`; in future versions, it will be possible to configure the default encoding at the database or table level.
