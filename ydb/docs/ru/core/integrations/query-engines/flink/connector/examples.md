# Примеры использования коннектора {{ ydb-short-name }} для Apache Flink

Примеры показывают типовые сценарии работы с топиками {{ ydb-short-name }} в Flink SQL: фильтрацию потока, работу с метаданными сообщений, копирование сообщений между базами данных, распределение сообщений по партициям и отложенную повторную обработку. Параметры коннектора описаны в [справочнике](reference.md).

Запросы Flink SQL выполняются в [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/) на кластере Apache Flink с установленным коннектором и включёнными чекпоинтами: `SET 'execution.checkpointing.interval' = '10 s';`. Запросы YQL выполняются в {{ ydb-ui-name }}. Все примеры, кроме копирования между базами данных, используют локальную базу данных `/local` по адресу `localhost:2136`. Как подготовить такое окружение, описано в [быстром старте](quickstart.md). При параллелизме 1 каждой джобе нужен один слот TaskManager. Список джоб выводит команда `SHOW JOBS;`, а остановить ненужную джобу можно командой `STOP JOB '<идентификатор_джобы>';`.

## Фильтрация потока {#filter}

Джоба читает заказы из топика `orders`, отбирает оплаченные (`status = 'paid'`) и записывает их номера и суммы в топик `paid_orders`. Для примера нужен топик `orders` с заказами в формате JSON, например записанными в [быстром старте](quickstart.md).

1. В {{ ydb-ui-name }} добавьте в топик `orders` читателя `paid_filter` для джобы фильтрации и создайте топик `paid_orders` с читателем `checker` для проверки результата. Новый читатель начинает чтение с самого раннего доступного сообщения, поэтому джоба обработает и заказы, записанные до её запуска.

   ```yql
   ALTER TOPIC `orders` ADD CONSUMER paid_filter;

   CREATE TOPIC `paid_orders` (
       CONSUMER checker
   );
   ```

1. В SQL Client создайте таблицы для чтения `orders` и записи `paid_orders` и запустите джобу:

   ```sql
   CREATE TABLE orders_source (
       order_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders',
       'consumer' = 'paid_filter',
       'format' = 'json'
   );

   CREATE TABLE paid_orders (
       order_id BIGINT,
       amount DECIMAL(10, 2)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'paid_orders',
       'format' = 'json'
   );

   INSERT INTO paid_orders
   SELECT order_id, amount
   FROM orders_source
   WHERE status = 'paid';
   ```

   Таблица `orders_source` объявляет только нужные поля заказа: формат JSON пропускает поля сообщения, которых нет в таблице.

1. Проверьте результат с помощью [{{ ydb-short-name }} CLI](../../../../reference/ydb-cli/install.md). Команда [topic read](../../../../reference/ydb-cli/topic-read.md) читает топик `paid_orders` от имени читателя `checker`, выводит по одному сообщению в строке и ждёт новые сообщения, пока вы не нажмёте Ctrl+C:

   ```bash
   {{ ydb-cli }} -e grpc://localhost:2136 -d /local topic read paid_orders \
     --consumer checker \
     --format newline-delimited \
     --wait
   ```

   В выводе есть только оплаченные заказы. Команда не фиксирует позицию читателя `checker`, поэтому при повторном запуске выведет те же сообщения.

При сбое джоба восстанавливается из последнего завершённого чекпоинта и повторно записывает заказы, прочитанные после него, поэтому в `paid_orders` возможны дубликаты. Получатели этого топика должны их обрабатывать, например отбрасывать повторы по `order_id`. Почему коннектор не обеспечивает гарантию exactly-once, описано в разделе [Особенности и ограничения](index.md#limitations).

## Метаданные сообщений {#metadata}

Помимо тела, сообщение топика содержит служебные поля, например время создания и время записи на сервер, и пользовательские метаданные: пары ключ-значение, которые задаёт отправитель. Пример записывает заказы со временем создания и пользовательскими метаданными, а затем читает их вместе со служебными полями. Для записи и чтения используются разные таблицы, потому что набор столбцов метаданных при записи и при чтении различается.

1. В {{ ydb-ui-name }} создайте топик `orders_meta` с читателем `meta_reader` запросом `CREATE TOPIC orders_meta (CONSUMER meta_reader);`.

1. В SQL Client создайте таблицу для записи и запишите в топик два заказа:

   ```sql
   CREATE TABLE orders_meta_sink (
       order_id BIGINT,
       headers MAP<STRING, BYTES> METADATA,
       msg_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp'
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_meta',
       'format' = 'json'
   );

   INSERT INTO orders_meta_sink VALUES
       (1, MAP['source', CAST('web' AS BYTES)], CURRENT_TIMESTAMP),
       (2, MAP['source', CAST('mobile' AS BYTES)], CURRENT_TIMESTAMP);
   ```

   Столбец `headers` задаёт пользовательские метаданные: конструктор [MAP](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#value-construction-functions) создаёт отображение строковых ключей на байтовые значения, а [CAST](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#type-conversion-functions) преобразует строку в байты в кодировке UTF-8. Столбец `msg_timestamp` задаёт время создания сообщения, здесь текущее время. Если столбец не задан, {{ ydb-short-name }} Java SDK подставляет текущее время при создании сообщения.

1. Создайте таблицу для чтения и выполните запрос:

   ```sql
   CREATE TABLE orders_meta_source (
       order_id BIGINT,
       message_meta MAP<STRING, BYTES> METADATA VIRTUAL,
       created_at TIMESTAMP(3) METADATA VIRTUAL,
       written_at TIMESTAMP(3) METADATA VIRTUAL
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_meta',
       'consumer' = 'meta_reader',
       'format' = 'json'
   );

   SELECT
       order_id,
       CAST(message_meta['source'] AS STRING) AS source_header,
       created_at,
       written_at
   FROM orders_meta_source;
   ```

   Выражение `message_meta['source']` [извлекает](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#value-access-functions) значение по ключу, а `CAST(... AS STRING)` преобразует байты обратно в строку. Время создания и время записи при чтении имеют тип `TIMESTAMP(3)` и содержат время в UTC. Остальные служебные поля, например номер партиции и идентификатор источника, перечислены в [справочнике](reference.md#metadata).

## Копирование сообщений между базами данных {#copy}

Джоба копирует сообщения из топика одной базы данных {{ ydb-short-name }} в топик другой базы данных, в том числе на другом кластере, например при миграции между кластерами. Тело сообщения передаётся без разбора в формате [raw](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/raw/): таблица с таким форматом содержит один физический столбец типа `BYTES`. Пользовательские метаданные и время создания копируются через столбцы метаданных.

Перед запуском добавьте в исходный топик читателя для этой джобы запросом [ALTER TOPIC ... ADD CONSUMER](../../../../yql/reference/syntax/alter-topic.md#add-consumer) и создайте целевой топик запросом [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md). Затем выполните в SQL Client:

```sql
SET 'table.local-time-zone' = 'UTC';

CREATE TABLE source_topic (
    body BYTES,
    message_meta MAP<STRING, BYTES> METADATA VIRTUAL,
    created_at TIMESTAMP(3) METADATA VIRTUAL
) WITH (
    'connector' = 'ydb-topic',
    'endpoint' = '<source_endpoint>',
    'database' = '<source_database>',
    'topic' = '<source_topic>',
    'consumer' = '<consumer>',
    'format' = 'raw'
);

CREATE TABLE target_topic (
    body BYTES,
    headers MAP<STRING, BYTES> METADATA,
    msg_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp'
) WITH (
    'connector' = 'ydb-topic',
    'endpoint' = '<target_endpoint>',
    'database' = '<target_database>',
    'topic' = '<target_topic>',
    'format' = 'raw'
);

INSERT INTO target_topic
SELECT
    body,
    message_meta AS headers,
    CAST(created_at AS TIMESTAMP_LTZ(3)) AS msg_timestamp
FROM source_topic;
```

Где:

- `<source_endpoint>`: эндпоинт исходной базы данных без протокола, например `localhost:2136`;
- `<source_database>`: путь к исходной базе данных, например `/local`;
- `<source_topic>`: путь к исходному топику, например `orders`;
- `<consumer>`: читатель исходного топика, выделенный для этой джобы, например `orders_mirror`;
- `<target_endpoint>`: эндпоинт целевой базы данных без протокола, например `ydb.example.com:2135`;
- `<target_database>`: путь к целевой базе данных, например `/Root/analytics`;
- `<target_topic>`: путь к целевому топику, например `orders_copy`.

Время создания при чтении имеет тип `TIMESTAMP(3)` и содержит время в UTC, а столбец `timestamp` при записи ожидает абсолютный момент времени типа `TIMESTAMP_LTZ(3)`. Функция `CAST` интерпретирует `TIMESTAMP` в [часовом поясе сеанса](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/timezone/), поэтому команда `SET 'table.local-time-zone' = 'UTC'` нужна, чтобы время создания скопировалось без сдвига.

Источник получает тело сообщения уже распакованным, а приёмник сжимает его кодеком из параметра `codec`, поэтому кодек в целевом топике не зависит от кодека в исходном. В целевом топике сообщения получают новые смещения. Исходные порядковые номера не копируются. Выбор партиции, идентификатора источника и группы сообщений зависит от [стратегии распределения](reference.md#partitioning) приёмника. Обе таблицы используют способ аутентификации из параметра `credentials`, по умолчанию токен из переменной окружения `YDB_TOKEN`, общий для всей джобы. Если базам данных нужны разные токены, задайте для каждой таблицы параметры `'credentials' = 'options-oauth'` и `'token'`. Если база данных принимает только защищённые соединения, добавьте в таблицу параметр `'protocol' = 'grpcs'`. Подробнее в разделе [Аутентификация](reference.md#authentication) справочника.

## Распределение по партициям {#partitioning}

Стратегия распределения выбирает партицию для подзадачи приёмника, а не для отдельного сообщения. Со стратегией `fixed`, которая используется по умолчанию, каждая подзадача пишет в одну партицию, поэтому при параллелизме приёмника 1 все сообщения попадают в одну партицию топика.

Чтобы сообщения попадали во все партиции, задайте параллелизм приёмника, равный числу партиций топика. Например, для топика с двумя партициями добавьте в секцию `WITH` таблицы, в которую пишет джоба, строку:

```sql
'sink.parallelism' = '2'
```

Каждая из двух подзадач приёмника пишет в свою партицию, а записи между подзадачами распределяет Apache Flink. Джоба занимает два слота TaskManager. В {{ ydb-ui-name }} на вкладке Partitions топика по конечному смещению (End offset) видно, что сообщения записаны в обе партиции. Если партицию должен выбирать {{ ydb-short-name }}, задайте параметр `sink.partitioner` со значением `round-robin` или `random-group`. Чем различаются стратегии, описано в разделе [Распределение по партициям](reference.md#partitioning) справочника.

## Отложенная повторная обработка {#read-delay}

Очередь недоставленных сообщений (dead letter queue, DLQ) хранит сообщения, которые не удалось обработать с первого раза, например заказы, для которых внешний сервис был временно недоступен. Джоба повторной обработки читает топик DLQ и возвращает сообщения в основной поток. Чтобы задержать чтение пакета до тех пор, пока с момента создания первого сообщения в нём не пройдёт 5 минут, добавьте в секцию `WITH` таблицы для чтения DLQ строку:

```sql
'properties.reader.read-delay.ms' = '300000'
```

Например, если первое сообщение создано в 12:00, а второе в 12:03, источник может передать оба сообщения в джобу уже в 12:05. Если к моменту получения пакета 5 минут уже прошли, источник не ждёт. Время создания сообщения можно задать при записи в DLQ через столбец метаданных `timestamp`, как в примере [Метаданные сообщений](#metadata). О том, что происходит при перезапуске джобы, см. в разделе [Отложенное чтение](reference.md#read-delay).
