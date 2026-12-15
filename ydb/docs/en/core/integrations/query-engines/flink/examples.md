# Examples of Using the {{ ydb-short-name }} Connector for Apache Flink

The examples show typical scenarios of working with {{ ydb-short-name }} topics in Flink SQL on the stream of orders from the [quickstart](quickstart.md): stream filtering, working with message metadata, moving messages to another database, distributing messages across partitions, and delayed reading. The options are described in the [reference](reference.md), and how the connector works is described in the [overview](index.md).

The examples use the environment from the quickstart: the local `/local` database, the `orders` topic, the `orders_gen`, `orders`, and `orders_read` tables, and the running writing job. YQL queries are run in {{ ydb-ui-name }}, and Flink SQL queries are run in the Flink SQL Client with checkpoints enabled. Flink SQL tables are stored in the memory of the SQL Client session, so after restarting the SQL Client, run `SET 'execution.checkpointing.interval' = '10 s';` again and create the tables from steps [5](quickstart.md#write-orders) and [6](quickstart.md#read-orders) of the quickstart.

Each job takes a TaskManager slot, and if there are no free slots, a new job does not start. The `SHOW JOBS;` command lists the jobs, and you can stop a job you no longer need with the `STOP JOB '<job_id>';` command. For more information, see the [SQL Client documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/#terminating-a-job).

## Stream Filtering {#filter}

The job reads orders from the `orders` topic, keeps only paid orders (`status = 'paid'`), and writes them to the `paid_orders` topic. The example shows how a job that reads and writes topics at the same time behaves: when read positions are committed and why duplicates are possible in the output topic.

1. In {{ ydb-ui-name }}, add the `paid_filter` consumer for the filtering job to the `orders` topic, and create the `paid_orders` topic with the `checker` consumer for checking the result:

   ```yql
   ALTER TOPIC `orders` ADD CONSUMER paid_filter;

   CREATE TOPIC `paid_orders` (
       CONSUMER checker
   );
   ```

   A new consumer starts reading from the earliest available message, so the job also processes the orders written before it started.

1. In the SQL Client, create the tables for reading `orders` and writing `paid_orders`, and start the job:

   ```sql
   CREATE TABLE orders_source (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3)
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
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'paid_orders',
       'format' = 'json',
       'sink.delivery-guarantee' = 'at-least-once'
   );

   INSERT INTO paid_orders
   SELECT *
   FROM orders_source
   WHERE status = 'paid';
   ```

   The `'sink.delivery-guarantee' = 'at-least-once'` value matches the default value and is specified to show where the delivery guarantee is set.

1. Check the result with the [{{ ydb-short-name }} CLI](../../../reference/ydb-cli/install.md). The [topic read](../../../reference/ydb-cli/topic-read.md) command reads the `paid_orders` topic on behalf of the `checker` consumer, prints one message per line, and waits for new messages until you press Ctrl+C:

   ```bash
   {{ ydb-cli }} -e grpc://localhost:2136 -d /local topic read paid_orders \
     --consumer checker \
     --format newline-delimited \
     --wait
   ```

   The output contains only orders with the `paid` status. By default, the command does not commit the position of the `checker` consumer, so it prints the same messages when you run it again.

The filtering job works as follows:

- at each checkpoint, the source saves the read positions of the `orders` partitions to the job state, and the sink waits until the server acknowledges all messages sent to `paid_orders`;
- after the checkpoint is complete, the connector commits the positions to the `paid_filter` consumer;
- on failure, the job is restored from the last completed checkpoint. The source reads the messages received after this checkpoint again, and the sink writes the corresponding paid orders once more.

Therefore, duplicates are possible in `paid_orders`, and the recipients of this topic must handle them, for example, by discarding repeats by `order_id`. The reason why the connector does not provide the exactly-once guarantee is described in [Limitations](index.md#limitations).

## Message Metadata and Creation Time {#metadata}

In addition to the body, a topic message contains metadata: the creation time and the time it was written to the server, the [producer ID](../../../concepts/datamodel/topic.md#producer-id), the message group, the [sequence number](../../../concepts/datamodel/topic.md#seqno), and [message metadata](../../../reference/ydb-sdk/topic.md#messagemeta), that is, arbitrary key-value pairs. The creation time and message metadata are set by the sender, and the other values are assigned by the sink or the server. The example writes orders with the creation time and message metadata, then reads the metadata and calculates the delivery delay: the time between the creation of a message and its write to the server.

Different tables are used for writing and reading: the sets of metadata for writing and reading differ, and read-only metadata columns are declared with the `VIRTUAL` keyword and do not take part in writing.

1. In {{ ydb-ui-name }}, create the `orders_meta` topic with the `meta_reader` consumer:

   ```yql
   CREATE TOPIC `orders_meta` (
       CONSUMER meta_reader
   );
   ```

1. In the SQL Client, create the table for writing and start the job:

   ```sql
   CREATE TABLE orders_meta_sink (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3),
       headers MAP<STRING, BYTES> METADATA,
       msg_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp'
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_meta',
       'format' = 'json'
   );

   INSERT INTO orders_meta_sink
   SELECT
       order_id,
       user_id,
       amount,
       CASE status_code
           WHEN 0 THEN 'created'
           WHEN 1 THEN 'paid'
           ELSE 'cancelled'
       END AS status,
       event_time,
       MAP['source', CAST('flink-generator' AS BYTES)] AS headers,
       event_time AS msg_timestamp
   FROM orders_gen;
   ```

   Metadata columns for writing:

   - `headers`: message metadata as a map of string keys to byte values. The [MAP](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#value-construction-functions) constructor creates a map, and [CAST](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#type-conversion-functions) converts a string to bytes in UTF-8 encoding. The sink skips pairs with a `NULL` key or value;
   - `msg_timestamp`: the message creation time. Here, it is the `event_time` order generation time. If the column is not set, the creation time is the moment the message is sent.

   The job uses a new instance of the `orders_gen` generator, so the order numbers in `orders_meta` start from 1 again.

1. Create the table for reading and run the query:

   ```sql
   CREATE TABLE orders_meta_source (
       order_id BIGINT,
       status STRING,
       message_meta MAP<STRING, BYTES> METADATA VIRTUAL,
       created_at TIMESTAMP(3) METADATA VIRTUAL,
       written_at TIMESTAMP(3) METADATA VIRTUAL,
       producer_id STRING METADATA VIRTUAL,
       message_group STRING METADATA VIRTUAL,
       seq_no BIGINT METADATA VIRTUAL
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
       status,
       CAST(message_meta['source'] AS STRING) AS source_header,
       created_at,
       written_at,
       TIMESTAMPDIFF(SECOND, created_at, written_at) AS delivery_delay_sec,
       producer_id,
       message_group,
       seq_no
   FROM orders_meta_source;
   ```

   The reading table declares only some of the order fields: the JSON format skips message fields that are not in the table. The `message_meta['source']` expression [extracts](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#value-access-functions) the value by key, and `CAST(... AS STRING)` converts the bytes back to a string. The [TIMESTAMPDIFF](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#temporal-functions) function calculates the difference between the creation time and the write time in seconds.

When reading, the creation time and the write time have the `TIMESTAMP(3)` type and contain time in UTC. When writing, the creation time is set with the `TIMESTAMP_LTZ(3)` type, that is, as an absolute point in time, so it does not depend on the session time zone.

The `producer_id`, `message_group`, and `seq_no` values are assigned when writing and depend on the partitioning strategy. With the `fixed` strategy, which is used by default, the sink writes without a producer ID. For more information, see the [Distribution Across Partitions](#partitioning) example.

## Moving Messages to Another Database {#transfer}

The job copies messages from a topic of one {{ ydb-short-name }} database to a topic of another database, including a database on another cluster, without parsing the message body. Such moving is needed, for example, when migrating between clusters. Unlike a [transfer](../../../concepts/transfer.md), which loads messages from a topic into a table, the job copies messages from a topic to a topic.

The message body is passed unchanged in the [raw](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/raw/) format: a table with this format contains one physical column of the `BYTES` type with the message body. Message metadata and the creation time are moved through metadata columns.

Before starting, add a consumer to the source topic and create the target topic, as in the [previous examples](#filter). Then run the following in the SQL Client:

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

When reading, the creation time has the `TIMESTAMP(3)` type and contains time in UTC, while the `timestamp` column for writing expects an absolute point in time of the `TIMESTAMP_LTZ(3)` type. The `CAST` function interprets `TIMESTAMP` in the [session time zone](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/timezone/), so the `SET 'table.local-time-zone' = 'UTC'` command is needed to move the creation time without a shift.

The source receives the message body already decompressed, and the sink compresses it with the codec from the `codec` option (`gzip` by default). Therefore, the message codec in the target topic does not depend on the codec in the source topic.

Both tables use the authentication method from the `credentials` option. The default value `default-oauth` takes the token from the `YDB_TOKEN` environment variable, which is the same for the whole job. If the databases need different tokens, set a token for each table with the `'credentials' = 'options-oauth'` and `'token'` options, or plug in a [custom authentication method](reference.md#custom-auth). If a database accepts only secure connections, add the `'protocol' = 'grpcs'` option to the table. For more information, see [Authentication](reference.md#authentication) in the reference.

The job moves the message body, message metadata, and creation time. The following is not moved:

- the producer ID and message group: the sink writes with the values assigned by its partitioning strategy;
- partition numbers: the partition in the target topic is chosen by the sink partitioning strategy, so messages from different source partitions can end up in one partition;
- offsets and sequence numbers: the target topic assigns them anew.

## Distribution Across Partitions {#partitioning}

The partitioning strategy determines which topic partition a message goes to and in what order messages are stored in the partition. The strategy is set by the `sink.partitioner` option. It chooses a partition once for each sink subtask when the subtask starts writing, not for each message.

| `sink.partitioner` value | How the partition is chosen | Message order |
| --- | --- | --- |
| `fixed` (default) | The subtask with number `i` writes to the partition with number `i mod N` in the list of topic partitions, where `N` is the number of partitions. If there are fewer subtasks than partitions, some partitions receive no messages. If there are more subtasks, several subtasks write to one partition | Messages of one subtask are stored in the partition in the order they were sent |
| `round-robin` | {{ ydb-short-name }} chooses the partition for each write session. After reconnecting, a subtask can write to another partition | The order is preserved within one write session |
| `random-group` | When it starts writing, a subtask gets a random producer ID, which is also the message group. {{ ydb-short-name }} binds the ID to a partition on first use | Messages with the same producer ID are stored in one partition in the order they were sent. After a restart, the subtask gets a new ID and can write to another partition |
| Fully qualified class name | The partition is chosen by a custom class that extends `YdbTopicPartitioner` | Depends on the implementation |

The `fixed` and `round-robin` strategies write without a producer ID, that is, in the [no-deduplication mode](../../../concepts/datamodel/topic.md#no-dedup): such writing is faster, but the server does not discard repeated messages. The `random-group` strategy creates a new producer ID every time a subtask starts. It is recommended to have no more than 100,000 producer IDs per partition over 14 days (see [Sources](../../../concepts/datamodel/topic.md#producer-id)), so with frequent job restarts, the number of IDs grows quickly.

Distribution by key value is not supported in the current version of the connector: the strategy chooses a partition for a subtask, not for an individual message.

### Writing to Multiple Partitions {#multiple-partitions}

With the `fixed` strategy, messages go to all topic partitions if the sink parallelism equals the number of partitions. In {{ ydb-ui-name }}, create the `orders_balanced` topic with two partitions:

```yql
CREATE TOPIC `orders_balanced` WITH (
    min_active_partitions = 2
);
```

In the SQL Client, create a table with sink parallelism 2 and start writing:

```sql
CREATE TABLE orders_balanced (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(10, 2),
    status_code INT,
    event_time TIMESTAMP_LTZ(3)
) WITH (
    'connector' = 'ydb-topic',
    'endpoint' = 'localhost:2136',
    'database' = '/local',
    'topic' = 'orders_balanced',
    'format' = 'json',
    'sink.parallelism' = '2'
);

INSERT INTO orders_balanced
SELECT * FROM orders_gen;
```

The `sink.parallelism` option sets the number of sink subtasks. Each of the two subtasks writes to its own partition, and Apache Flink distributes records between the subtasks. The job takes two TaskManager slots. In {{ ydb-ui-name }}, the Partitions tab of the `orders_balanced` topic shows that both partitions contain messages.

### Custom Strategy {#custom-partitioner}

To make a subtask write with a constant producer ID that does not change on restart, implement a custom strategy. The class extends `YdbTopicPartitioner` and overrides its methods:

- `open(int parallelInstanceId, int parallelInstances, long[] partitions)`: called once when the subtask starts writing. The arguments are the subtask number, the number of subtasks, and the topic partition numbers;
- `partitionId()`: the number of the partition the subtask writes to, or `null` if the partition is chosen by {{ ydb-short-name }};
- `producerId()` and `groupId()`: the producer ID and the message group, or `null`. The values of these methods must match.

An example of a strategy that assigns each subtask a producer ID based on its number:

```java
package com.example;

import tech.ydb.flink.connector.topic.sink.partitioners.YdbTopicPartitioner;

public class StableProducerPartitioner extends YdbTopicPartitioner {
    private String producerId;

    @Override
    public void open(int parallelInstanceId, int parallelInstances, long[] partitions) {
        producerId = "orders-writer-" + parallelInstanceId;
    }

    @Override
    public String producerId() {
        return producerId;
    }

    @Override
    public String groupId() {
        return producerId;
    }
}
```

After a restart, the subtask writes with the same producer ID, so its messages keep going to the same partition, and the order of the subtask messages is preserved. The server discards a message as a duplicate if its sequence number is not greater than the one already written with the same producer ID, so do not use the same IDs in different jobs that write to one topic. In the example, the `orders-writer-` prefix serves this purpose.

The class must have a public constructor without arguments. To plug in the strategy:

1. Compile the class with the `tech.ydb.flink:flink-connector-ydb` dependency and package it into a JAR file.
1. Put the JAR file into the `${FLINK_HOME}/lib` directory and restart the Apache Flink cluster.
1. Specify the fully qualified class name in the table option: `'sink.partitioner' = 'com.example.StableProducerPartitioner'`.

## Delayed Reading {#read-delay}

A dead letter queue (DLQ) stores messages that could not be processed the first time, for example, orders for which an external service was temporarily unavailable. It makes sense to start reprocessing not immediately, but some time after a message gets into the DLQ. The `properties.reader.read-delay.ms` option delays reading: the source passes a message to the job no earlier than the specified number of milliseconds after the message creation time.

In the example, the DLQ is the `orders_dlq` topic, and the job returns orders from it to the `orders` topic after 5 minutes.

1. In {{ ydb-ui-name }}, create the `orders_dlq` topic with the `dlq_retry` consumer:

   ```yql
   CREATE TOPIC `orders_dlq` (
       CONSUMER dlq_retry
   );
   ```

1. In the SQL Client, create the DLQ table with a read delay of 300,000 ms (5 minutes) and start the reprocessing job:

   ```sql
   CREATE TABLE orders_dlq (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_dlq',
       'consumer' = 'dlq_retry',
       'format' = 'json',
       'properties.reader.read-delay.ms' = '300000'
   );

   INSERT INTO orders
   SELECT * FROM orders_dlq;
   ```

1. Write a test order to the DLQ:

   ```sql
   INSERT INTO orders_dlq VALUES (100001, 42, 99.90, 'paid', CURRENT_TIMESTAMP);
   ```

   The read options of the `orders_dlq` table are not used when writing. In about 5 minutes, order `100001` appears in the `orders` topic. You can check this with the `SELECT * FROM orders_read WHERE order_id = 100001;` query.

The delay works as follows:

- the delay is counted from the message creation time, not from the moment of reading. If more than the specified time has passed since the message was created, the source passes it to the job immediately. If messages are written to the DLQ by an Apache Flink job, the creation time can be set with the `timestamp` metadata column, as in the [Message Metadata and Creation Time](#metadata) example;
- for each batch of messages received from the server, the source waits according to the creation time of the first message in the batch. The other messages of the batch can reach the job before their own delay expires;
- the value `-1` (the default) disables the delay. The value `0` and values less than `-1` are invalid and cause an error when reading starts;
- while the source is waiting, the messages do not reach the job. They do not get into the job state, and read positions for them are not committed to the consumer;
- if the job restarts while waiting, the source reads these messages again and counts the delay from their creation time again, so the total waiting time does not increase.

The delay guarantees that a message is not passed to the job before its time, but does not guarantee the exact delivery time: if the job lags behind, the message arrives later.
