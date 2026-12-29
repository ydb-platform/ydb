# Changing columns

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


```yql
ALTER TABLE episodes ADD COLUMN views Uint64;
```


The code below will add a column named `rate` with data type `Double` and default value `5.0` to the `episodes` table.


```yql
ALTER TABLE episodes ADD COLUMN rate Double NOT NULL DEFAULT 5.0;
ALTER TABLE episodes ADD COLUMN rate Double (DEFAULT 5.0, NOT NULL); -- alternative syntax
```


## ALTER COLUMN

Modifies properties of an existing column in the specified table. Property changes are applied without recreating the column. Some properties apply only to newly written data or during compaction (see the description of each property for details).


```yql
ALTER TABLE table_name ALTER COLUMN column_name SET [FAMILY <family_name>]{% if feature_flags.enable_set_column_constraint == true %} [NOT NULL]{% endif %} [DEFAULT <default_value>] [COMPRESSION([algorithm=<algorithm_name>[, level=<value>]])] [ENCODING([OFF|DICT])];
ALTER TABLE table_name ALTER COLUMN column_name DROP [FAMILY] [NOT NULL] [DEFAULT] [COMPRESSION] [ENCODING];
```


### Request parameters

#### table_name

The path of the table containing the column to change.

#### column_name

The name of the column to change in the specified table.

#### SET

Set a column property.

#### DROP

Remove a column property.

{% include [column_option_list_alter.md](../_includes/column_option_list_alter.md) %}

A single `ALTER TABLE` statement can specify multiple `ALTER COLUMN` actions separated by commas.

### Examples

The code below sets a default value for the `rate` column of the `episodes` table.


```yql
ALTER TABLE episodes ALTER COLUMN rate SET DEFAULT 5.0;
```


The code below changes default values for several columns of a table in a single statement — setting new defaults for `col_1` and `col_2` and clearing the default for `col_3`.


```yql
ALTER TABLE default_columns
    ALTER COLUMN col_1 SET DEFAULT "new_a"u,
    ALTER COLUMN col_2 SET DEFAULT 99,
    ALTER COLUMN col_3 DROP DEFAULT;
```


Reset column compression settings:


```yql
ALTER TABLE compressed_table ALTER COLUMN info SET COMPRESSION();
```


After the query runs, the column uses the default compression algorithm again (see the `COMPRESSION` option above).

Enable dictionary encoding on a column:


```yql
ALTER TABLE movies ALTER COLUMN genre SET ENCODING(DICT);
```


## DROP COLUMN

Deletes a column with the specified name from the specified table.


```yql
ALTER TABLE table_name DROP COLUMN column_name;
```


### Request parameters

#### table_name

The path of the table from which you want to delete a column.

#### column_name

The name of the column to be deleted.

### Example

The code below will delete the column named `views` from the `episodes` table.


```yql
ALTER TABLE episodes DROP COLUMN views;
```
