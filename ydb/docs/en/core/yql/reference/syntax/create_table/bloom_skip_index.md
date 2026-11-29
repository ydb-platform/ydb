# Bloom skip index

{% include [enable_local_bloom_filter_index_warning.md](../_includes/enable_local_bloom_filter_index_warning.md) %}

{% include [enable_local_bloom_ngram_filter_index_warning.md](../_includes/enable_local_bloom_ngram_filter_index_warning.md) %}

{% if backend_name == 'YDB' %}[Bloom skip indexes](../../../../dev/bloom-skip-indexes.md){% else %}Bloom skip indexes{% endif %} are [local indexes](../../../../concepts/glossary.md#local-index) and must be declared with `LOCAL`. In the `INDEX` clause use `bloom_filter` or `bloom_ngram_filter` (similar to a [secondary index](secondary_index.md), but with `LOCAL` and the matching `USING` type). See also [local indexes](../../../../concepts/query_execution/local_indexes.md).

```yql
CREATE TABLE `<table_name>` (
    ...
    INDEX `<index_name>`
        LOCAL
        USING { bloom_filter | bloom_ngram_filter }
        ON ( <index_columns> )
        [WITH ( <parameter_name> = <parameter_value>[, ...])]
    [,   ...]
)
```

Where:

* `<index_name>`: Index name.
* `LOCAL`: Required keyword for Bloom skip indexes.
* `<index_columns>`: List of columns used to build the index; the number of columns depends on the table type and index type. On [row-oriented tables](../../../../concepts/glossary.md#row-oriented-table), the indexed columns of a `bloom_filter` must be a left prefix of the [primary key](../../../../concepts/glossary.md#primary-key).
* `COVER (...)` and data columns are not supported for Bloom skip indexes.

`WITH (...)` parameters:

{% include [bloom_skip_index_parameters.md](../_includes/bloom_skip_index_parameters.md) %}

Creating and altering these indexes on an existing table is described in [`ALTER TABLE ADD INDEX`](../alter_table/indexes.md#local-bloom).

## Examples

### `bloom_filter` index

```yql
CREATE TABLE events (
    id Uint64 NOT NULL,
    resource_id Utf8,
    PRIMARY KEY (id),
    INDEX idx_bloom LOCAL USING bloom_filter
        ON (resource_id)
        WITH (false_positive_probability = 0.01)
)
WITH (
    STORE = COLUMN
);
```

### `bloom_ngram_filter` index

```yql
CREATE TABLE events (
    id Uint64 NOT NULL,
    message Utf8,
    PRIMARY KEY (id),
    INDEX idx_ngram LOCAL USING bloom_ngram_filter
        ON (message)
        WITH (
            ngram_size = 3,
            false_positive_probability = 0.01,
            case_sensitive = true
        )
)
WITH (
    STORE = COLUMN
);
```
