# INDEX

Конструкция `INDEX` используется для определения {% if concept_secondary_index %}[вторичного индекса]({{ concept_secondary_index }}){% else %}вторичного индекса{% endif %} {% if backend_name == "YDB" and oss == true %}для [строковых](../../../../concepts/datamodel/table.md#row-oriented-tables) и [колоночных](../../../../concepts/datamodel/table.md#column-oriented-tables) таблиц{% else %}на таблице{% endif %}:

```yql
CREATE TABLE <table_name> (
    <column_definition> [, ...]
    , <index_definition> [, ...]
    , PRIMARY KEY ( <column_name> [, ...] )
)
```

где `<index_definition>` — это:

```yql
INDEX <index_name>
    { GLOBAL [SYNC | ASYNC]
    | GLOBAL UNIQUE [SYNC]
    | GLOBAL [SYNC] USING <index_type>
    | LOCAL USING <index_type> }
    ON ( <index_columns> )
    [COVER ( <cover_columns> )]
    [WITH ( <index_parameter> [, ...] )]
```

`<index_parameter>` — это:

```yql
<parameter_name> = <parameter_value>
```

где:

{% include [index_grammar_explanation.md](../_includes/index_grammar_explanation.md) %}

## Пример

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
