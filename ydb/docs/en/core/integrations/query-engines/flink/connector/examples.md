# Examples of Using the {{ ydb-short-name }} Connector for Apache Flink

The examples show typical scenarios of working with {{ ydb-short-name }} topics in Flink SQL: stream filtering, working with message metadata, copying messages between databases, distributing messages across partitions, and delayed reprocessing. The connector options are described in the [reference](reference.md).

Flink SQL queries are run in the [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/) on an Apache Flink cluster with the connector installed and checkpoints enabled: `SET 'execution.checkpointing.interval' = '10 s';`. YQL queries are run in {{ ydb-ui-name }}. All examples except copying between databases use the local `/local` database at `localhost:2136`. How to prepare such an environment is described in the [quickstart](quickstart.md). At parallelism 1, each job needs one TaskManager slot. The `SHOW JOBS;` command lists the jobs, and you can stop a job you no longer need with the `STOP JOB '<job_id>';` command.

## Stream Filtering {#filter}

The job reads orders from the `orders` topic, keeps only paid orders (`status = 'paid'`), and writes their numbers and amounts to the `paid_orders` topic. The example requires the `orders` topic with orders in JSON format, for example, the ones written in the [quickstart](quickstart.md).

1. In {{ ydb-ui-name }}, add the `paid_filter` consumer for the filtering job to the `orders` topic, and create the `paid_orders` topic with the `checker` consumer for checking the result. A new consumer starts reading from the earliest available message, so the job also processes the orders written before it started.

   ```yql
   ALTER TOPIC `orders` ADD CONSUMER paid_filter;

   CREATE TOPIC `paid_orders` (
       CONSUMER checker
   );
   ```

1. In the SQL Client, create the tables for reading `orders` and writing `paid_orders`, and start the job:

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

   The `orders_source` table declares only the order fields it needs: the JSON format skips message fields that are not in the table.

1. Check the result with the [{{ ydb-short-name }} CLI](../../../../reference/ydb-cli/install.md). The [topic read](../../../../reference/ydb-cli/topic-read.md) command reads the `paid_orders` topic on behalf of the `checker` consumer, prints one message per line, and waits for new messages until you press Ctrl+C:

   ```bash
   {{ ydb-cli }} -e grpc://localhost:2136 -d /local topic read paid_orders \
     --consumer checker \
     --format newline-delimited \
     --wait
   ```

   The output contains only paid orders. The command does not commit the position of the `checker` consumer, so it prints the same messages when run again.

On failure, the job is restored from the last completed checkpoint and writes the orders read after it once more, so duplicates are possible in `paid_orders`. The recipients of this topic must handle them, for example, by discarding repeats by `order_id`. The reason why the connector does not provide the exactly-once guarantee is described in [Features and Limitations](index.md#limitations).

## Message Metadata {#metadata}

Besides the body, a topic message contains system fields, such as the creation time and the time it was written to the server, and custom metadata: key-value pairs set by the sender. The example writes orders with the creation time and custom metadata, and then reads them together with the system fields. Different tables are used for writing and reading, because the sets of metadata columns for writing and reading differ.

1. In {{ ydb-ui-name }}, create the `orders_meta` topic with the `meta_reader` consumer by running the `CREATE TOPIC orders_meta (CONSUMER meta_reader);` query.

1. In the SQL Client, create the table for writing and write two orders to the topic:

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

   The `headers` column sets the custom metadata: the [MAP](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#value-construction-functions) constructor creates a map of string keys to byte values, and [CAST](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#type-conversion-functions) converts a string to bytes in UTF-8. The `msg_timestamp` column sets the message creation time, here the current time. If you omit this column, the {{ ydb-short-name }} Java SDK uses the current time when it creates the message.

1. Create the table for reading and run the query:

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

   The `message_meta['source']` expression [gets](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#value-access-functions) the value by key, and `CAST(... AS STRING)` converts the bytes back to a string. When reading, the creation time and the write time have the `TIMESTAMP(3)` type and contain time in UTC. The other system fields, such as the partition number and the producer ID, are listed in the [reference](reference.md#metadata).

## Copying Messages Between Databases {#copy}

The job copies messages from a topic of one {{ ydb-short-name }} database to a topic of another database, including a database on another cluster, for example, when migrating between clusters. The message body is passed without parsing in the [raw](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/raw/) format: a table with this format contains one physical column of the `BYTES` type. Custom metadata and the creation time are copied through metadata columns.

Before starting, add a consumer for this job to the source topic with the [ALTER TOPIC ... ADD CONSUMER](../../../../yql/reference/syntax/alter-topic.md#add-consumer) query, and create the target topic with the [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md) query. Then run the following in the SQL Client:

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

Where:

- `<source_endpoint>`: the endpoint of the source database without the protocol, for example, `localhost:2136`;
- `<source_database>`: the path to the source database, for example, `/local`;
- `<source_topic>`: the path to the source topic, for example, `orders`;
- `<consumer>`: the source topic consumer dedicated to this job, for example, `orders_mirror`;
- `<target_endpoint>`: the endpoint of the target database without the protocol, for example, `ydb.example.com:2135`;
- `<target_database>`: the path to the target database, for example, `/Root/analytics`;
- `<target_topic>`: the path to the target topic, for example, `orders_copy`.

When reading, the creation time has the `TIMESTAMP(3)` type and contains time in UTC, while the `timestamp` column for writing expects an absolute point in time of the `TIMESTAMP_LTZ(3)` type. The `CAST` function interprets `TIMESTAMP` in the [session time zone](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/timezone/), so the `SET 'table.local-time-zone' = 'UTC'` command is needed to copy the creation time without a shift.

The source receives the message body already decompressed, and the sink compresses it with the codec from the `codec` option, so the codec in the target topic does not depend on the codec in the source topic. Messages receive new offsets in the target topic. Their original sequence numbers are not copied. The partition, producer ID, and message group depend on the sink [partitioning strategy](reference.md#partitioning). Both tables use the authentication method from the `credentials` option, by default a token from the `YDB_TOKEN` environment variable, which is the same for the whole job. If the databases need different tokens, set the `'credentials' = 'options-oauth'` and `'token'` options for each table. If a database accepts only secure connections, add the `'protocol' = 'grpcs'` option to the table. For more information, see [Authentication](reference.md#authentication) in the reference.

## Distribution Across Partitions {#partitioning}

The partitioning strategy chooses a partition for a sink subtask, not for an individual message. With the `fixed` strategy, which is used by default, each subtask writes to one partition, so with sink parallelism 1, all messages go to one topic partition.

To make messages go to all partitions, set the sink parallelism equal to the number of topic partitions. For example, for a topic with two partitions, add the following line to the `WITH` clause of the table the job writes to:

```sql
'sink.parallelism' = '2'
```

Each of the two sink subtasks writes to its own partition, and Apache Flink distributes records between the subtasks. The job takes two TaskManager slots. In {{ ydb-ui-name }}, the End offset values on the Partitions tab of the topic show that messages are written to both partitions. If {{ ydb-short-name }} should choose the partition, set the `sink.partitioner` option to `round-robin` or `random-group`. The differences between the strategies are described in [Distribution Across Partitions](reference.md#partitioning) in the reference.

## Delayed Reprocessing {#read-delay}

A dead letter queue (DLQ) stores messages that could not be processed the first time, for example, orders for which an external service was temporarily unavailable. A reprocessing job reads the DLQ topic and returns the messages to the main stream. To delay each batch until 5 minutes after its first message was created, add the following line to the `WITH` clause of the table that reads the DLQ:

```sql
'properties.reader.read-delay.ms' = '300000'
```

For example, if the first message was created at 12:00 and the second at 12:03, the source can pass both messages to the job as early as 12:05. If 5 minutes have already elapsed when the source receives the batch, it does not wait. You can set the creation time when writing to the DLQ using the `timestamp` metadata column, as in the [Message Metadata](#metadata) example. For details on what happens when the job restarts, see [Delayed Reading](reference.md#read-delay).
