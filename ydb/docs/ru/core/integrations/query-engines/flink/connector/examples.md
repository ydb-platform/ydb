# Примеры использования Flink Connector {{ ydb-short-name }}

Примеры выполняются в окружении из [быстрого старта](quickstart.md): база данных `/local`, кластер Apache Flink с коннектором и топик `orders`. Запросы YQL выполняйте в {{ ydb-ui-name }}, запросы Flink SQL в SQL Client. Если SQL Client перезапускали, заново создайте таблицы `orders_gen` и `orders` из [быстрого старта](quickstart.md#write) и включите режим вывода `tableau`. Параметры коннектора описаны в [справочнике](reference.md), функции Flink SQL в [документации Apache Flink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/).

## Фильтрация потока {#filter}

Джоба читает топик `orders` и записывает в топик `large_orders` только сообщения с суммой не меньше 500.

1. Добавьте [читателя](../../../../concepts/datamodel/topic.md#consumer) в топик `orders` запросом [ALTER TOPIC](../../../../yql/reference/syntax/alter-topic.md#add-consumer) и создайте топик для результата запросом [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md):

   ```yql
   ALTER TOPIC `orders` ADD CONSUMER large_filter;

   CREATE TOPIC `large_orders` (
       CONSUMER checker
   );
   ```

1. Создайте таблицы Flink SQL и запустите джобу:

   ```sql
   CREATE TABLE orders_source (
       order_id BIGINT,
       amount DECIMAL(10, 2)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders',
       'consumer' = 'large_filter',
       'format' = 'json'
   );

   CREATE TABLE large_orders (
       order_id BIGINT,
       amount DECIMAL(10, 2)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'large_orders',
       'consumer' = 'checker',
       'format' = 'json'
   );

   INSERT INTO large_orders
   SELECT order_id, amount
   FROM orders_source
   WHERE amount >= 500;
   ```

1. Проверьте результат:

   ```sql
   SELECT * FROM large_orders;
   ```

   SQL Client выведет сообщения с суммой не меньше 500:

   ```text
   +----+----------------------+--------------+
   | op |             order_id |       amount |
   +----+----------------------+--------------+
   | +I |                    1 |       579.14 |
   | +I |                    4 |       580.41 |
   | +I |                    5 |       916.31 |
   | +I |                    6 |       593.33 |
   | +I |                    7 |       707.40 |
   ...
   ```

1. В {{ ydb-ui-name }} сообщения видны на вкладке **Data** топика `large_orders`:

   ![Сообщения топика large_orders в {{ ydb-ui-name }}](_assets/flink-examples-filter.png)

## Чтение метаданных сообщений {#metadata}

Пример записывает сообщения с пользовательскими метаданными и временем создания, а затем читает их вместе со служебными полями. Ключи метаданных перечислены в [справочнике](reference.md#metadata).

1. Создайте топик:

   ```yql
   CREATE TOPIC `orders_meta` (
       CONSUMER meta_reader
   );
   ```

1. Запишите два сообщения:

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

1. Прочитайте сообщения:

   ```sql
   CREATE TABLE orders_meta_source (
       order_id BIGINT,
       message_meta MAP<STRING, BYTES> METADATA VIRTUAL,
       created_at TIMESTAMP(3) METADATA VIRTUAL,
       written_at TIMESTAMP(3) METADATA VIRTUAL,
       `partition` BIGINT METADATA VIRTUAL,
       `offset` BIGINT METADATA VIRTUAL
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
       CAST(message_meta['source'] AS STRING) AS source,
       created_at,
       written_at,
       `partition`,
       `offset`
   FROM orders_meta_source;
   ```

   SQL Client выведет оба сообщения с метаданными:

   ```text
   +----+----------------------+--------------------------------+-------------------------+-------------------------+----------------------+----------------------+
   | op |             order_id |                         source |              created_at |              written_at |            partition |               offset |
   +----+----------------------+--------------------------------+-------------------------+-------------------------+----------------------+----------------------+
   | +I |                    1 |                            web | 2026-12-20 13:05:54.652 | 2026-12-20 13:05:54.819 |                    0 |                    0 |
   | +I |                    2 |                         mobile | 2026-12-20 13:05:54.653 | 2026-12-20 13:05:54.821 |                    0 |                    1 |
   ```

1. В {{ ydb-ui-name }} метаданные видны на вкладке **Data** топика `orders_meta`, если выбрать сообщение:

   ![Метаданные сообщения в {{ ydb-ui-name }}](_assets/flink-examples-metadata.png)

Время `created_at` и `written_at` указано в UTC. Имена `partition` и `offset` заключены в обратные кавычки, потому что совпадают с ключевыми словами Flink SQL.

## Построение ODS из сырых сообщений {#raw-to-ods}

Сырой слой (RAW) хранит сообщения в том виде, в каком их прислали источники. Джоба разбирает такие сообщения, приводит поля к типам, отбрасывает некорректные и записывает результат в топик слоя ODS (operational data store). Схема сообщения JSON описывается в таблице Flink SQL целиком: вложенные объекты задаются типом [ROW](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/types/#row), а к их полям запрос обращается через точку.

1. Создайте топики RAW и ODS:

   ```yql
   CREATE TOPIC `orders_raw` (
       CONSUMER ods_builder
   );

   CREATE TOPIC `orders_ods` (
       CONSUMER checker
   );
   ```

1. Создайте таблицы:

   ```sql
   CREATE TABLE orders_raw (
       order_id BIGINT,
       customer ROW<id BIGINT, city STRING>,
       payment ROW<amount DECIMAL(10, 2), status STRING>,
       ts TIMESTAMP(3),
       written_at TIMESTAMP(3) METADATA VIRTUAL
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_raw',
       'consumer' = 'ods_builder',
       'format' = 'json',
       'json.ignore-parse-errors' = 'true'
   );

   CREATE TABLE orders_ods (
       order_id BIGINT,
       customer_id BIGINT,
       city STRING,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP(3),
       raw_written_at TIMESTAMP(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_ods',
       'consumer' = 'checker',
       'format' = 'json'
   );
   ```

   С параметром `json.ignore-parse-errors` формат [JSON](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/json/) пропускает сообщения, которые не удалось разобрать, а поля с ошибками заменяет на `NULL`.

1. Запишите в топик RAW тестовые сообщения. Таблица с форматом [raw](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/raw/) записывает строку в тело сообщения без изменений. Два последних сообщения некорректны: в одном сумма не является числом, другое не является JSON.

   ```sql
   CREATE TABLE orders_raw_input (
       body STRING
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_raw',
       'format' = 'raw'
   );

   INSERT INTO orders_raw_input VALUES
       ('{"order_id": 1, "customer": {"id": 42, "city": "Moscow"}, "payment": {"amount": 120.50, "status": "PAID"}, "ts": "2026-12-17 10:00:00"}'),
       ('{"order_id": 2, "customer": {"id": 7, "city": "Kazan"}, "payment": {"amount": 75, "status": "Created"}, "ts": "2026-12-17 10:01:30"}'),
       ('{"order_id": 3, "customer": {"id": 42, "city": "Moscow"}, "payment": {"amount": "n/a", "status": "PAID"}, "ts": "2026-12-17 10:02:00"}'),
       ('order 4 paid');
   ```

1. Запустите джобу:

   ```sql
   INSERT INTO orders_ods
   SELECT
       order_id,
       customer.id,
       customer.city,
       payment.amount,
       LOWER(payment.status),
       ts,
       written_at
   FROM orders_raw
   WHERE order_id IS NOT NULL AND payment.amount IS NOT NULL;
   ```

   Сообщение `order 4 paid` формат JSON пропускает. В третьем сообщении он заменяет сумму на `NULL`, и строку отбрасывает условие `WHERE`.

1. Проверьте результат:

   ```sql
   SELECT * FROM orders_ods;
   ```

   SQL Client выведет два сообщения:

   ```text
   +----+----------------------+----------------------+--------------------------------+--------------+--------------------------------+-------------------------+-------------------------+
   | op |             order_id |          customer_id |                           city |       amount |                         status |              event_time |          raw_written_at |
   +----+----------------------+----------------------+--------------------------------+--------------+--------------------------------+-------------------------+-------------------------+
   | +I |                    1 |                   42 |                         Moscow |       120.50 |                           paid | 2026-12-17 10:00:00.000 | 2026-12-20 13:04:25.545 |
   | +I |                    2 |                    7 |                          Kazan |        75.00 |                        created | 2026-12-17 10:01:30.000 | 2026-12-20 13:04:25.547 |
   ```

1. В {{ ydb-ui-name }} сообщения видны на вкладке **Data** топика `orders_ods`:

   ![Сообщения топика orders_ods в {{ ydb-ui-name }}](_assets/flink-examples-raw-to-ods.png)

## Распределение по партициям {#partitioning}

Со стратегией `fixed`, которая используется по умолчанию, каждая подзадача приёмника пишет в одну партицию. Чтобы сообщения попадали во все партиции, задайте параллелизм приёмника, равный числу партиций.

1. Создайте топик с двумя партициями:

   ```yql
   CREATE TOPIC `orders_partitioned` WITH (
       min_active_partitions = 2
   );
   ```

1. Создайте таблицу с параметром `sink.parallelism` и запустите джобу. Таблица `orders_gen` создана в [быстром старте](quickstart.md#write).

   ```sql
   CREATE TABLE orders_partitioned (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_partitioned',
       'format' = 'json',
       'sink.parallelism' = '2'
   );

   INSERT INTO orders_partitioned
   SELECT * FROM orders_gen;
   ```

1. В {{ ydb-ui-name }} откройте топик `orders_partitioned`. На вкладке **Partitions** видно, что сообщения записаны в обе партиции:

   ![Партиции топика orders_partitioned в {{ ydb-ui-name }}](_assets/flink-examples-partitioning.png)

Чтобы партицию выбирал {{ ydb-short-name }}, задайте параметр `sink.partitioner` со значением `round-robin` или `random-group`. Стратегии описаны в разделе [Распределение по партициям](reference.md#partitioning) справочника.

## Повторная обработка сообщений из DLQ {#read-delay}

Сообщения, которые джоба не смогла обработать из-за временной ошибки, например недоступности внешнего сервиса, можно записывать в отдельный топик: очередь недоставленных сообщений (dead letter queue, DLQ). Джоба повторной обработки читает DLQ с задержкой, заданной параметром `properties.reader.read-delay.ms`, и возвращает сообщения в топик `orders`.

1. Создайте топик DLQ:

   ```yql
   CREATE TOPIC `orders_dlq` (
       CONSUMER retry
   );
   ```

1. Создайте таблицу с задержкой чтения 5 минут и запустите джобу:

   ```sql
   CREATE TABLE orders_dlq (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_dlq',
       'consumer' = 'retry',
       'format' = 'json',
       'properties.reader.read-delay.ms' = '300000'
   );

   INSERT INTO orders
   SELECT * FROM orders_dlq;
   ```

1. Запишите сообщение в DLQ:

   ```sql
   INSERT INTO orders_dlq VALUES
       (1001, 1, 10.00, CURRENT_TIMESTAMP);
   ```

   Сообщение появится в топике `orders` примерно через 5 минут после записи в DLQ.

1. В {{ ydb-ui-name }} сообщение видно на вкладке **Data** топика `orders`:

   ![Сообщение из DLQ в топике orders в {{ ydb-ui-name }}](_assets/flink-examples-dlq.png)
