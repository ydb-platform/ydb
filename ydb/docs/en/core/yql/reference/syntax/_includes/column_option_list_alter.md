### FAMILY <family_name> (column setting)

{% if oss == true and backend_name == "YDB" %}

{% include [OLTP_only_allow_note](../../../../_includes/only_allow_for_oltp_note.md) %}

{% endif %}

Specifies that this column belongs to the specified column group. For more information, see [{#T}](../create_table/family.md).

### DEFAULT <default_value>

{% include [column_table_default_note](column_table_default_note.md) %}

{% note warning %}

The `DEFAULT` option is supported with literals and constant expressions that can be evaluated when the table is created or altered.

{% endnote %}

Sets a default value for the column. If no value is specified for this column when inserting a row, the specified default value is used. The default value must match the column's data type.

For example, `DEFAULT` can contain `2 + 2` or `CAST(2 + 2 AS Uint32)`. The evaluated value is stored in the table schema; the expression is not evaluated again when a row is inserted.

`SET DEFAULT` and `DROP DEFAULT` do not change values already stored in the table. The new default applies only to subsequent writes that omit the column.

`SET DEFAULT NULL` clears the default, the same way as `DROP DEFAULT`.

[`BulkUpsert`](../../../../recipes/ydb-sdk/bulk-upsert.md) does not apply `DEFAULT`. If a column has a default, include that column in the `BulkUpsert` request.

### NOT NULL

The following operations are available:

{% if feature_flags.enable_set_column_constraint == true %}
* `SET NOT NULL` — sets the `NOT NULL` constraint for the column.
{% endif %}
* `DROP NOT NULL` — removes the `NOT NULL` constraint from the column, again allowing `NULL` values.

For details, see [Changing the `NOT NULL` constraint](../alter_table/not_null.md).

### COMPRESSION([algorithm=<algorithm_name>[, level=<value>]]) {#compression}

{% if oss == true and backend_name == "YDB" %}

{% include [OLAP_only_allow_note](../../../../_includes/only_allow_for_olap_note.md) %}

{% endif %}

The following compression parameters can be set for columns:

* `algorithm` — data compression algorithm. Valid values: `off` (disable compression), `lz4`, `zstd`.
* `level` — compression level, supported only for the `zstd` algorithm (valid values from 0 to 22).

If `COMPRESSION()` is specified without parameters, the default compression is used for the column. Currently this is `lz4`; future versions will allow configuring default compression at the cluster or table level.

### ENCODING([OFF|DICT]) {#encoding}

{% if oss == true and backend_name == "YDB" %}

{% include [OLAP_only_allow_note](../../../../_includes/only_allow_for_olap_note.md) %}

{% endif %}

Sets the encoding method for the column data.

Available options:

* `ENCODING(DICT)`: enables dictionary encoding. Duplicate values are replaced with small integer identifiers, and the values themselves are stored in a dictionary. Dictionary encoding is effective for columns with low cardinality (a small number of unique values). It reduces the amount of stored data and speeds up some operations. Supported only for comparable data types, such as `String`, `Timestamp`, `UInt64`, and others. For non-comparable types, such as `Json`, `JsonDocument`, or `Yson`, using `ENCODING(DICT)` will result in an error.
* `ENCODING(OFF)`: disables special encoding. Data will be stored in standard format without additional encoding.

If `ENCODING()` is specified without parameters, the default encoding will be used for the column. Currently it is `OFF`; future versions will allow configuring the default encoding at the database or table level.
