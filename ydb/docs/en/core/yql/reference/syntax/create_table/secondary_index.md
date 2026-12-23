# INDEX

The `INDEX` construct defines a {% if concept_secondary_index %}[secondary index]({{ concept_secondary_index }}){% else %}secondary index{% endif %} {% if backend_name == "YDB" and oss == true %}on [row-oriented](../../../../concepts/datamodel/table.md#row-oriented-tables) and [column-oriented](../../../../concepts/datamodel/table.md#column-oriented-tables) tables{% else %}on a table{% endif %}:

```yql
CREATE TABLE `<table_name>` (
  ...
    INDEX `<index_name>`
    { GLOBAL [SYNC | ASYNC]
    | GLOBAL UNIQUE [SYNC]
    | GLOBAL [SYNC] USING <index_type>
    | LOCAL USING <index_type> }
    ON ( <index_columns> )
    [COVER ( <cover_columns> )]
    [WITH ( <parameter_name> = <parameter_value>[, ...])]
  [,   ...]
)
```

where:

{% include [index_grammar_explanation.md](../_includes/index_grammar_explanation.md) %}

## Example

```yql
CREATE TABLE my_table (
    a Uint64,
    b Bool,
    c Utf8,
    d Date,
    INDEX idx_d GLOBAL ON (d),
    INDEX idx_ba GLOBAL ASYNC ON (b, a) COVER (c),
    INDEX idx_uniq GLOBAL UNIQUE SYNC ON (c),
    PRIMARY KEY (a)
)
```
