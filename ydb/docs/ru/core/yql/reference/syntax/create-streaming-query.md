# CREATE STREAMING QUERY

`CREATE STREAMING QUERY` создаёт [потоковый запрос](../../../concepts/streaming-query/streaming-query.md).

## Синтаксис

```sql
CREATE [OR REPLACE] STREAMING QUERY [IF NOT EXISTS] <query_name> [WITH (
    <key1> = <value1>,
    <key2> = <value2>,
    ...
)] AS
DO BEGIN
    <query_statement1>;
    <query_statement2>;
    ...
END DO
```

### Параметры

* `OR REPLACE` — если потоковый запрос с таким именем уже существует, то он будет заменён на новый запрос с сохранением смещений чтения из топика.
* `IF NOT EXISTS` — не выводить ошибку, если потоковый запрос с таким именем уже существует, в этом случае существующий запрос останется неизменённым.
* `query_name` — имя потокового запроса, который нужно создать.
* `WITH (<key> = <value>)` — список настроек нового потокового запроса, опционально.
* `AS DO BEGIN ... END DO` — полный текст нового потокового запроса, включая все необходимые SQL-выражения. Ограничения для текста запроса приведены в [{#T}](../../../concepts/streaming-query/streaming-query.md#limitations), примеры текста [см. ниже](#examples).

Настройки `OR REPLACE` и `IF NOT EXISTS` нельзя использовать одновременно.

Доступные параметры блока `WITH`:

* `RUN = (TRUE|FALSE)` — запустить запрос после создания, по умолчанию `TRUE`.
* `RESOURCE_POOL = <resource_pool_name>` — имя [пула ресурсов](../../../concepts/glossary.md#resource-pool), в котором будет выполняться запрос.
* `CHECKPOINT_INTERVAL = "<interval>"` — [интервал сохранения чекпоинтов](../../../dev/streaming-query/checkpoints.md#checkpoint-interval). Указывается неотрицательный интервал в формате ISO 8601, по умолчанию `"PT30S"` (30 секунд).

Примеры создания потокового запроса [см. ниже](#examples).

## Использование читателя {#consumer-usage}

{% include [consumer-usage](../../../_includes/consumer-usage.md) %}

Независимо от наличия читателя позиция чтения потокового запроса сохраняется в [чекпоинте](../../../dev/streaming-query/checkpoints.md).

## Примеры {#examples}

### Запись в топик (JSON) {#example-topic-json}

Запрос читает события из входного топика, формирует JSON-объект из отдельных полей и записывает результат в выходной топик.

Функция `AsStruct` создаёт структуру из указанных полей, `Yson::From` преобразует её в Yson, `Yson::SerializeJson` сериализует в JSON-строку, а `ToBytes` конвертирует в тип `String`, который требуется для записи в топик.

{% note info %}

Потоковые запросы могут работать с [локальными и внешними топиками](../../../concepts/query_execution/topics.md#local-external-topics).

В примере:

- `ext_source` — это заранее созданный [`external data source`](../../../concepts/datamodel/external_data_source.md);
- `input_topic` и `output_topic` — локальные или внешние [топики](../../../concepts/datamodel/topic.md).

{% endnote %}

```yql
CREATE STREAMING QUERY my_streaming_query AS
DO BEGIN

    INSERT INTO output_topic -- или внешний топик ext_source.output_topic
    SELECT
        -- Формирование JSON из отдельных полей
        ToBytes(Unwrap(Yson::SerializeJson(Yson::From(
            AsStruct(Id AS id, Name AS name)
        ))))
    FROM
        ext_source.input_topic -- или локальный топик input_topic
    WITH (
        FORMAT = json_each_row,  -- Формат входных данных
        SCHEMA = (               -- Схема входных данных
            Id Uint64 NOT NULL,
            Name Utf8 NOT NULL
        )
    );

END DO
```

### Запись в таблицу {#example-table}

Запрос читает события из топика и записывает их в таблицу `output_table`. Таблица должна быть создана заранее со схемой, соответствующей выбираемым колонкам.

{% note warning %}

Запись в таблицы в потоковых запросах поддерживается **только в режиме UPSERT**. Операция `INSERT INTO` не поддерживается, так как при повторной обработке событий (гарантия [at-least-once](../../../concepts/streaming-query/streaming-query.md#guarantees)) она привела бы к дублированию строк. При `UPSERT`, если строка с таким первичным ключом уже существует, она будет обновлена, иначе будет вставлена новая строка, a `INSERT INTO` завершится с ошибкой.

{% endnote %}

```sql
CREATE STREAMING QUERY my_streaming_query AS
DO BEGIN

    -- Запись в таблицу (только UPSERT, INSERT не поддерживается)
    UPSERT INTO output_table
    SELECT
        Id,
        Name
    FROM
        input_topic -- или внешний топик ext_source.input_topic
    WITH (
        FORMAT = json_each_row,  -- Формат входных данных
        SCHEMA = (               -- Схема входных данных
            Id Uint64 NOT NULL,
            Name Utf8 NOT NULL
        )
    );

END DO
```

### Чтение с указанием читателя {#example-consumer}

Чтение топика [читателем](../../../concepts/datamodel/topic.md#consumer), заданным в прагме `PRAGMA pq.Consumer`. Подробнее о читателях — в разделе [Использование читателя](#consumer-usage).

```yql
CREATE STREAMING QUERY my_streaming_query AS
DO BEGIN

PRAGMA pq.Consumer = "my_consumer";

UPSERT INTO output_table
SELECT
    Id,
    Name
FROM
    input_topic -- или внешний топик ext_source.input_topic
WITH (
    FORMAT = json_each_row,  -- Формат входных данных
    SCHEMA = (               -- Схема входных данных
        Id Uint64 NOT NULL,
        Name Utf8 NOT NULL
    )
);

END DO
```

### Настройка интервала сохранения чекпоинтов {#example-checkpoint-interval}

Запрос читает сообщения из топика `input_topic` и записывает их в топик `output_topic`. Интервал сохранения [чекпоинтов](../../../dev/streaming-query/checkpoints.md#checkpoint-interval) для этого запроса составляет 5 секунд.

```yql
CREATE STREAMING QUERY my_streaming_query WITH (
    CHECKPOINT_INTERVAL = "PT5S"
) AS
DO BEGIN

    INSERT INTO output_topic
    SELECT
        Data
    FROM
        input_topic;

END DO
```

Если при замене запроса с помощью `CREATE OR REPLACE STREAMING QUERY` не указать `CHECKPOINT_INTERVAL`, будет использовано значение по умолчанию.

### Запуск в пуле ресурсов {#example-resource-pool}

Запрос создаётся в указанном [пуле ресурсов](../../../concepts/glossary.md#resource-pool), но не запускается автоматически (`RUN = FALSE`). Это позволяет проверить конфигурацию перед запуском или запустить запрос позже через [ALTER STREAMING QUERY](alter-streaming-query.md).

```sql
CREATE STREAMING QUERY my_streaming_query WITH (
    RUN = FALSE,                      -- Не запускать автоматически
    RESOURCE_POOL = my_resource_pool  -- Пул ресурсов для выполнения
) AS
DO BEGIN

    INSERT INTO output_topic -- или внешний топик ext_source.output_topic
    SELECT
        ToBytes(Unwrap(Yson::SerializeJson(Yson::From(
            AsStruct(Id AS id, Name AS name)
        ))))
    FROM
        ext_source.input_topic -- или локальный топик input_topic
    WITH (
        FORMAT = json_each_row,
        SCHEMA = (
            Id Uint64 NOT NULL,
            Name Utf8 NOT NULL
        )
    );

END DO
```

Другие примеры: [{#T}](../../../dev/streaming-query/patterns.md).

## См. также

* [{#T}](../../../dev/streaming-query/patterns.md)
* [{#T}](../../../concepts/streaming-query/streaming-query.md)
* [{#T}](alter-streaming-query.md)
* [{#T}](drop-streaming-query.md)
{% if feature_federated_queries %}
* [SHOW CREATE STREAMING QUERY](show_create.md#streaming-queries)
{% endif %}
