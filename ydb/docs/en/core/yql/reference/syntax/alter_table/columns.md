# Changing the composition of columns

<<<<<<< HEAD
{{ backend_name }} supports adding columns to {% if backend_name == "YDB" %} [row](../../../../concepts/datamodel/table.md#row-oriented-tables) and [column](../../../../concepts/datamodel/table.md#column-oriented-tables) tables{% else %} [tables](../../../../concepts/datamodel/table.md) {% endif %}, as well as deleting non-key columns from tables.
=======
{{ backend_name }} supports adding columns to {% if backend_name == "YDB" and oss == true %} row and column tables{% else %} tables {% endif %}, deleting non-key columns from tables, and changing properties of existing columns.

## ADD COLUMN

Builds a new column with the specified name, type, and options for the specified table.


```yql
ALTER TABLE table_name ADD COLUMN column_name column_data_type [FAMILY <family_name>] [NULL | NOT NULL] [DEFAULT <default_value>] [COMPRESSION([algorithm=<algorithm_name>[, level=<value>]])] [ENCODING([OFF|DICT])];
```

When you add a column with `DEFAULT` to a row-oriented table, the specified value populates the new column in existing rows. It is also used when inserting new rows if no value is specified for that column.

{% include [add-column-default-experimental-warning](../../../../_includes/add-column-default-experimental-warning.md) %}

When adding a `NOT NULL` column to a [row-oriented table](../../../../concepts/datamodel/table.md#row-oriented-tables), you must also specify `DEFAULT` so that the new column can be populated in existing rows. Column-oriented tables do not support adding a `NOT NULL` column because they do not support `DEFAULT` values.


## Request parameters

### table_name

The path of the table to which you want to add a new column.

### column_name

The name of the column to be created. When choosing a name for the column, consider the common [column naming rules](../../../../concepts/datamodel/table.md#column-naming-rules).

### column_data_type

The data type of the column. The complete list of data types supported by {{ ydb-short-name }} is available in the [{#T}](../../types/index.md) section.

{% include [column_option_list.md](../_includes/column_option_list.md) %}

## Example

The code below will add a column named `views` with data type `Uint64` to the `episodes` table.
>>>>>>> ef06a69ef77 (docs: add feature-flag warning for ADD COLUMN DEFAULT)

`ADD COLUMN` — adds a column with the specified name and type. The code below will add a column named `views` with data type `Uint64` to the `episodes` table.

```yql
ALTER TABLE episodes ADD COLUMN views Uint64;
```

`DROP COLUMN` — deletes a column with the specified name. The code below will delete the column named `views` from the `episodes` table.

```yql
ALTER TABLE episodes DROP COLUMN views;
```
