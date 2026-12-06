# SHOW CREATE

`SHOW CREATE` возвращает запрос, возможно состоящий из нескольких DDL-выражений, необходимых для воссоздания структуры выбранного объекта: {% if oss == true and backend_name == 'YDB' %}[таблицы](../../../concepts/datamodel/table.md){% else %}таблицы{% endif %}{% if feature_view and oss == true and backend_name == 'YDB' %} или [представления](../../../concepts/datamodel/view.md){% endif %}{% if feature_view and backend_name != 'YDB' %} или представления{% endif %}{% if feature_federated_queries %}, а также [потокового запроса](../../../concepts/streaming-query/streaming-query.md){% endif %}.

## Синтаксис

{% if feature_federated_queries %}

```yql
SHOW CREATE [TABLE|VIEW|STREAMING QUERY] <name>;
```

{% else %}

```yql
SHOW CREATE [TABLE|VIEW] <name>;
```

{% endif %}

## Параметры

* `TABLE|VIEW{% if feature_federated_queries %}|STREAMING QUERY{% endif %}` - тип объекта: `TABLE` для таблицы{% if feature_federated_queries %}, `VIEW` для представления или `STREAMING QUERY` для потокового запроса{% else %} или `VIEW` для представления{% endif %}.
* `<name>` - имя объекта, также может быть указан абсолютный путь до объекта.

## Результат выполнения

Команда возвращает **ровно одну строку** с тремя колонками:

| Path            | PathType   | CreateQuery                        |
|-----------------|------------|------------------------------------|
| Путь            | Table/View{% if feature_federated_queries %}/StreamingQuery{% endif %} | DDL-выражения для создания объекта |

- **Path** — путь к объекту (например, `MyTable` или `MyView`).
- **PathType** — тип объекта: `Table`{% if feature_federated_queries %}, `View` или `StreamingQuery`{% else %} или `View`{% endif %}.
- **CreateQuery** — полный набор DDL-выражений, необходимых для создания объекта:
    - Для таблиц: основной оператор [CREATE TABLE](create_table/index.md) (с путем относительно базы), а также дополнительные команды, необходимые для описания текущего состояния и настроек:
        - [ALTER TABLE ... ALTER INDEX](alter_table/secondary_index#alter-index)— для задания настроек партицирования вторичных индексов.
        {% if feature_changefeed and backend_name == "YDB" %}
        - [ALTER TABLE ... ADD CHANGEFEED](alter_table/changefeed.md)— для добавления потока изменений.
        {% endif %}
        {% if feature_serial %}
        - `ALTER SEQUENCE` — для восстановления состояния `Sequence` у колонок типа [Serial](../../../yql/reference/types/serial.md).
        {% endif %}
    {% if feature_view %}
    - Для представлений: определение посредством команды [CREATE VIEW](create-view.md), а также, если необходимо, выражения, которые были зафиксированы представлением из контекста создания, например, [PRAGMA TablePathPrefix](pragma#table-path-prefix).
    {% endif %}
    {% if feature_federated_queries %}
    - Для потоковых запросов: команда [CREATE STREAMING QUERY](create-streaming-query.md) содержит сохранённый текст запроса и текущие настройки с учётом изменений, внесённых с помощью [ALTER STREAMING QUERY](alter-streaming-query.md).
    {% endif %}

## Примеры

### Строковые таблицы

```yql
SHOW CREATE TABLE my_table;
```

| Path            | PathType  | CreateQuery                    |
|-----------------|-----------|--------------------------------|
| `my_table`      | `Table`   | `CREATE TABLE...` - см. ниже   |

```yql
CREATE TABLE `my_table` (
    `Key1` Uint32 NOT NULL,
    `Key2` Utf8 NOT NULL,
    `Key3` Serial4 NOT NULL,
    `Value1` Utf8 FAMILY `my_family`,
    `Value2` Bool,
    `Value3` String,
    INDEX `my_index` GLOBAL SYNC ON (`Key2`, `Value1`, `Value2`),
    FAMILY `my_family` (COMPRESSION = 'lz4'),
    PRIMARY KEY (`Key1`, `Key2`, `Key3`)
)
WITH (
    AUTO_PARTITIONING_BY_SIZE = ENABLED,
    AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000
);

ALTER TABLE `my_table`
    ADD CHANGEFEED `feed_3` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = INTERVAL('PT30M'), TOPIC_MIN_ACTIVE_PARTITIONS = 3)
;

ALTER SEQUENCE `/Root/my_table/_serial_column_Key3` START WITH 101 INCREMENT BY 404 RESTART;

ALTER TABLE `my_table`
    ALTER INDEX `my_index` SET (AUTO_PARTITIONING_BY_LOAD = ENABLED, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1000, AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 5000)
;
```

### Колоночные таблицы

```yql
SHOW CREATE TABLE my_table;
```

| Path            | PathType  | CreateQuery                    |
|-----------------|-----------|--------------------------------|
| `my_table`      | `Table`   | `CREATE TABLE...` - см. ниже   |

```yql
CREATE TABLE `my_table` (
    `Key1` Uint64 NOT NULL,
    `Key2` Utf8 NOT NULL,
    `Key3` Int32 NOT NULL,
    `Value1` Utf8,
    `Value2` Int16,
    `Value3` String,
    PRIMARY KEY (`Key1`, `Key2`, `Key3`)
)
PARTITION BY HASH (`Key1`, `Key2`)
WITH (
    STORE = COLUMN,
    AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 100,
    TTL =
        INTERVAL('PT10S') TO EXTERNAL DATA SOURCE `/Root/tier1`,
        INTERVAL('PT1H') DELETE
    ON Key1 AS SECONDS
);
```

### Представления

```yql
SHOW CREATE VIEW my_view;
```

| Path            | PathType  | CreateQuery                              |
|-----------------|-----------|------------------------------------------|
| `my_view`       | `View`    | `PRAGMA TablePathPrefix...` - см. ниже   |

```yql
PRAGMA TablePathPrefix = '/Root/DirA/DirB/DirC';

CREATE VIEW `my_view` WITH (security_invoker = TRUE) AS
SELECT
    *
FROM
    test_table
;
```

{% if feature_federated_queries %}

### Потоковые запросы {#streaming-queries}

Для просмотра определения требуется [разрешение](grant.md#permissions-list) `DESCRIBE SCHEMA` на потоковый запрос. В колонке `Path` указан путь относительно корня базы данных.

```yql
SHOW CREATE STREAMING QUERY `/Root/my_folder/my_query`;
```

| Path                 | PathType         | CreateQuery                             |
|----------------------|------------------|-----------------------------------------|
| `my_folder/my_query` | `StreamingQuery` | `CREATE STREAMING QUERY...` - см. ниже   |

```yql
CREATE STREAMING QUERY `my_folder/my_query` WITH (
    RUN = FALSE,
    CHECKPOINT_INTERVAL = 'PT3S'
) AS DO BEGIN
    INSERT INTO output_topic SELECT Data FROM input_topic;
END DO;
```

{% endif %}
