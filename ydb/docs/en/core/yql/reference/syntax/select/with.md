# WITH

{% if backend_name == "YDB" %}

In {{ backend_name }}, the available `WITH` parameters depend on the data source type. Format and schema parameters apply when reading external data sources. They do not change the schema of a row-oriented or column-oriented table: use [ALTER TABLE](../alter_table/index.md) for that.

{% if feature_federated_queries %}

* `SCHEMA` type: the data schema when reading directly from an external data source. Reading an external table uses its schema stored in metadata.

{% endif %}

{% else %}

It's set after the data source in `FROM` and is used for additional hints for {% if backend_name == "YDB" %}row-oriented and column-oriented{% else %} tables{% endif %}. You can't use hints for subqueries and [named expressions](../expressions.md#named-nodes).

The following values are supported:

* `INFER_SCHEMA`: Sets the flag for output of the table schema. The behavior is similar to the [yt.inferSchema pragma](../pragma.md), but for a specific data source. You can specify the number of rows to output (from 1 to 1000).
* `FORCE_INFER_SCHEMA`: Sets the flag for table schema output. The behavior is similar to the [yt.ForceInferSchema pragma](../pragma.md), but for a specific data source. You can specify the number of rows to output (from 1 to 1000).
* `DIRECT_READ`: Suppresses certain optimizers and enforces accessing table contents as is. The behavior is similar to the debug {% if tech and feature_webui %}[pragma DirectRead](../pragma.md#debug){% else %}pragma DirectRead{% endif %}, but for a specific data source.
* `INLINE`: Hints that the table contents is small and you need to use its in-memory view to process the query. The actual size of the table is not controlled in this case, and if it's large, the query might fail with an out-of-memory error.
* `UNORDERED`: Suppresses original table sorting.
* `XLOCK`: Hints that you need to lock the table exclusively. It's useful when you read a table at the stage of processing the [query metaprogram](../action.md), and then update its contents in the main query. Avoids data loss if an external process managed to change the table between executing a metaprogram phase and the main part of the query.
* `SCHEMA` type: Hints that the specified table schema must be used entirely, ignoring the schema in the metadata.
* `COLUMNS` type: Hints that the specified types should be used for columns whose names match the table's column names in the metadata, as well as which columns are additionally present in the table.
* `IGNORETYPEV3`, `IGNORE_TYPE_V3`: Sets the flag to ignore type_v3 types in the table. The behavior is similar to the `yt.IgnoreTypeV3` pragma, but for a specific data source.

When setting the `SCHEMA` and `COLUMNS` hints, the type must be a [structure](../../types/containers.md).

{% if feature_bulk_tables %}

If you use the `SCHEMA` hint, then with the table functions [EACH](concat.md#each), [RANGE](concat.md#range), [LIKE](concat.md#like), [REGEXP](concat.md#regexp), [FILTER](concat.md#filter) you can use an empty list of tables that is treated as an empty table with columns defined in the `SCHEMA`.

{% endif %}

## Examples

```yql
SELECT key FROM my_table WITH INFER_SCHEMA;
SELECT key FROM my_table WITH FORCE_INFER_SCHEMA="42";
```

```yql
$s = (SELECT COUNT(*) FROM my_table WITH XLOCK);

INSERT INTO my_table WITH TRUNCATE
SELECT EvaluateExpr($s) AS a;
```

```yql
SELECT key, value FROM my_table WITH SCHEMA Struct<key:String, value:Int32>;
```

```yql
SELECT key, value FROM my_table WITH COLUMNS Struct<value:Int32?>;
```

```yql
SELECT key, value FROM EACH($my_tables) WITH SCHEMA Struct<key:String, value:List<Int32>>;
```

{% endif %}

{% if backend_name == "YDB" and feature_federated_queries %}

## Examples

```yql
SELECT key, value
FROM my_source.`path/to/data/`
WITH (
    FORMAT = json_each_row,
    SCHEMA = (key String, value Int32)
);
```

{% endif %}
