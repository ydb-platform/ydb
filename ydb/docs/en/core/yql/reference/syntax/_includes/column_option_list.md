### FAMILY <family_name> (column setting)

{% if oss == true and backend_name == "YDB" %}

{% include [OLTP_only_allow_note](../../../../_includes/only_allow_for_oltp_note.md) %}

{% endif %}

Specifies the belonging of this column to the specified group of columns. For more details, see the section [{#T}](../create_table/family.md).

### DEFAULT <default_value>

{% include [add-column-default-experimental-warning](../../../../_includes/add-column-default-experimental-warning.md) %}

{% note warning %}

The `DEFAULT` option is supported:

* Only for [row-oriented](../../../../concepts/datamodel/table.md#row-oriented-tables) tables.
* With literals and constant expressions that can be evaluated when the table is created or altered.

{% endnote %}

Allows you to set a default value for the column. If no value is specified for this column when inserting a row, the specified default value will be used. The default value must match the data type of the column.

For example, `DEFAULT` can contain `2 + 2` or `CAST(2 + 2 AS Uint32)`. The evaluated value is stored in the table schema; the expression is not evaluated again when a row is inserted.

The `DEFAULT false NOT NULL` construct is not allowed due to ambiguity of interpretation. In this case, use `(DEFAULT false, NOT NULL)` or `NOT NULL DEFAULT false`.

### NULL

This column can contain `NULL` values (by default).

### NOT NULL

This column does not accept `NULL` values.
