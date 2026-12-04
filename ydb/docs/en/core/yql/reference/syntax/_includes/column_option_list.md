### FAMILY <family_name> (column setting)

{% if oss == true and backend_name == "YDB" %}

{% include [OLTP_only_allow_note](../../../../_includes/only_allow_for_oltp_note.md) %}

{% endif %}

Specifies the belonging of this column to the specified group of columns. For more details, see the section [{#T}](../create_table/family.md).

### DEFAULT <default_value>

{% note warning %}

The `DEFAULT` option is supported:

* Only for [row-oriented](../../../../concepts/datamodel/table.md#row-oriented-tables) tables.
* With literals and constant expressions that can be evaluated when the table is created or altered.
* With runtime expressions when `EnableDefaultFromExpression` is enabled.

{% endnote %}

Allows you to set a default value for the column. If no value is specified for this column when inserting a row, the specified default value will be used. The default value must match the data type of the column.

For example, YDB evaluates a constant `DEFAULT` such as `2 + 2` or `CAST(2 + 2 AS Uint32)` and stores the result in the table schema.

When a runtime `DEFAULT` supplies a value, YDB evaluates each random generator (`Random()`, `RandomNumber()`, or `RandomUuid()`) once per inserted row, including calls with constant arguments such as `RandomUuid(1)`. YDB materializes the result once for that row and uses the same value in the table, secondary indexes, stored generated columns, and `RETURNING`. Time functions such as `CurrentUtcTimestamp()` and `Now()` retain statement scope.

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
