# Examples of Using Flink Connector {{ ydb-short-name }}

The examples run in the environment from the [quickstart](quickstart.md): the `/local` database, an Apache Flink cluster with the connector, and the `orders` topic. Run YQL queries in {{ ydb-ui-name }} and Flink SQL queries in the SQL Client. If you restarted the SQL Client, create the `orders_gen` and `orders` tables from the [quickstart](quickstart.md#write) again and enable the `tableau` result mode. The connector options are described in the [reference](reference.md), and Flink SQL functions in the [Apache Flink documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/).

## Stream Filtering {#filter}

The job reads the `orders` topic and writes to the `large_orders` topic only messages with an amount of 500 or more.

1. Add a [consumer](../../../../concepts/datamodel/topic.md#consumer) to the `orders` topic with an [ALTER TOPIC](../../../../yql/reference/syntax/alter-topic.md#add-consumer) query and create a topic for the result with a [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md) query:

   ```yql
   ALTER TOPIC `orders` ADD CONSUMER large_filter;

   CREATE TOPIC `large_orders` (
       CONSUMER checker
   );
   ```

1. Create the Flink SQL tables and start the job:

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

1. Check the result:

   ```sql
   SELECT * FROM large_orders;
   ```

   The SQL Client prints the messages with an amount of at least 500:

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

1. In {{ ydb-ui-name }}, the messages are shown on the **Data** tab of the `large_orders` topic:

   ![Messages of the large_orders topic in {{ ydb-ui-name }}](_assets/flink-examples-filter.png)

## Reading Message Metadata {#metadata}

The example writes messages with custom metadata and a creation time, and then reads them together with system fields. The metadata keys are listed in the [reference](reference.md#metadata).

1. Create a topic:

   ```yql
   CREATE TOPIC `orders_meta` (
       CONSUMER meta_reader
   );
   ```

1. Write two messages:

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

1. Read the messages:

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

   The SQL Client prints both messages with their metadata:

   ```text
   +----+----------------------+--------------------------------+-------------------------+-------------------------+----------------------+----------------------+
   | op |             order_id |                         source |              created_at |              written_at |            partition |               offset |
   +----+----------------------+--------------------------------+-------------------------+-------------------------+----------------------+----------------------+
   | +I |                    1 |                            web | 2026-12-20 13:05:54.652 | 2026-12-20 13:05:54.819 |                    0 |                    0 |
   | +I |                    2 |                         mobile | 2026-12-20 13:05:54.653 | 2026-12-20 13:05:54.821 |                    0 |                    1 |
   ```

1. In {{ ydb-ui-name }}, the metadata is shown on the **Data** tab of the `orders_meta` topic when you select a message:

   ![Message metadata in {{ ydb-ui-name }}](_assets/flink-examples-metadata.png)

The `created_at` and `written_at` times are in UTC. The `partition` and `offset` names are enclosed in backticks because they match Flink SQL keywords.

## Building ODS from Raw Messages {#raw-to-ods}

The raw layer (RAW) stores messages as the sources sent them. The job parses such messages, casts the fields to types, drops invalid messages, and writes the result to an ODS (operational data store) layer topic. The whole JSON message schema is described in the Flink SQL table: nested objects are declared with the [ROW](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/types/#row) type, and the query accesses their fields with a dot.

1. Create the RAW and ODS topics:

   ```yql
   CREATE TOPIC `orders_raw` (
       CONSUMER ods_builder
   );

   CREATE TOPIC `orders_ods` (
       CONSUMER checker
   );
   ```

1. Create the tables:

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

   With the `json.ignore-parse-errors` option, the [JSON](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/json/) format skips messages that cannot be parsed and sets fields with errors to `NULL`.

1. Write test messages to the RAW topic. A table with the [raw](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/raw/) format writes a string to the message body as is. The last two messages are invalid: in one, the amount is not a number, and the other is not JSON.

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

1. Start the job:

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

   The JSON format skips the `order 4 paid` message. In the third message, it sets the amount to `NULL`, and the `WHERE` clause drops the row.

1. Check the result:

   ```sql
   SELECT * FROM orders_ods;
   ```

   The SQL Client prints two messages:

   ```text
   +----+----------------------+----------------------+--------------------------------+--------------+--------------------------------+-------------------------+-------------------------+
   | op |             order_id |          customer_id |                           city |       amount |                         status |              event_time |          raw_written_at |
   +----+----------------------+----------------------+--------------------------------+--------------+--------------------------------+-------------------------+-------------------------+
   | +I |                    1 |                   42 |                         Moscow |       120.50 |                           paid | 2026-12-17 10:00:00.000 | 2026-12-20 13:04:25.545 |
   | +I |                    2 |                    7 |                          Kazan |        75.00 |                        created | 2026-12-17 10:01:30.000 | 2026-12-20 13:04:25.547 |
   ```

1. In {{ ydb-ui-name }}, the messages are shown on the **Data** tab of the `orders_ods` topic:

   ![Messages of the orders_ods topic in {{ ydb-ui-name }}](_assets/flink-examples-raw-to-ods.png)

## Distribution Across Partitions {#partitioning}

With the default `fixed` strategy, each sink subtask writes to one partition. To write messages to all partitions, set the sink parallelism equal to the number of partitions.

1. Create a topic with two partitions:

   ```yql
   CREATE TOPIC `orders_partitioned` WITH (
       min_active_partitions = 2
   );
   ```

1. Create a table with the `sink.parallelism` option and start the job. The `orders_gen` table was created in the [quickstart](quickstart.md#write).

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

1. In {{ ydb-ui-name }}, open the `orders_partitioned` topic. The **Partitions** tab shows that messages are written to both partitions:

   ![Partitions of the orders_partitioned topic in {{ ydb-ui-name }}](_assets/flink-examples-partitioning.png)

To let {{ ydb-short-name }} choose the partition, set the `sink.partitioner` option to `round-robin` or `random-group`. The strategies are described in [Distribution Across Partitions](reference.md#partitioning) in the reference.

## Reprocessing Messages from a DLQ {#read-delay}

Messages that a job failed to process because of a temporary error, such as an unavailable external service, can be written to a separate topic: a dead letter queue (DLQ). A reprocessing job reads the DLQ with the delay set by the `properties.reader.read-delay.ms` option and returns the messages to the `orders` topic.

1. Create the DLQ topic:

   ```yql
   CREATE TOPIC `orders_dlq` (
       CONSUMER retry
   );
   ```

1. Create a table with a 5-minute read delay and start the job:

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

1. Write a message to the DLQ:

   ```sql
   INSERT INTO orders_dlq VALUES
       (1001, 1, 10.00, CURRENT_TIMESTAMP);
   ```

   The message appears in the `orders` topic about 5 minutes after it is written to the DLQ.

1. In {{ ydb-ui-name }}, the message is shown on the **Data** tab of the `orders` topic:

   ![The message from the DLQ in the orders topic in {{ ydb-ui-name }}](_assets/flink-examples-dlq.png)
