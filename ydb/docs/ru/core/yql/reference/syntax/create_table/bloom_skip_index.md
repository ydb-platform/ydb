# Блум-индекс

{% include [enable_local_bloom_filter_index_warning.md](../_includes/enable_local_bloom_filter_index_warning.md) %}

{% include [enable_local_bloom_ngram_filter_index_warning.md](../_includes/enable_local_bloom_ngram_filter_index_warning.md) %}

{% if backend_name == 'YDB' %}[Блум-индексы](../../../../dev/bloom-skip-indexes.md){% else %}Блум-индексы{% endif %} — [локальные индексы](../../../../concepts/glossary.md#local-index), их можно задать только с ключевым словом `LOCAL`. При создании таблицы в секции `INDEX` используются типы `bloom_filter` или `bloom_ngram_filter` (по аналогии с [вторичным индексом](secondary_index.md), но с обязательным `LOCAL` и соответствующим `USING`). См. также [локальные индексы](../../../../concepts/query_execution/local_indexes.md).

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

Где:

* `<index_name>` — имя индекса.
* `LOCAL` — обязательное ключевое слово для Блум-индексов.
* `<index_columns>` — список колонок, по которым строится индекс; количество колонок зависит от типа таблицы и типа индекса. На [строковых таблицах](../../../../concepts/glossary.md#row-oriented-table) индексируемые колонки `bloom_filter` должны образовывать левый префикс [первичного ключа](../../../../concepts/glossary.md#primary-key).
* Для Блум-индексов не поддерживаются колонки покрытия (`COVER (...)`).

Параметры `WITH (...)`:

{% include [bloom_skip_index_parameters.md](../_includes/bloom_skip_index_parameters.md) %}

Создание и изменение таких индексов для уже существующей таблицы описаны в разделе [`ALTER TABLE ADD INDEX`](../alter_table/indexes.md#local-bloom).

## Примеры

### Индекс `bloom_filter`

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

### Индекс `bloom_ngram_filter`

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
