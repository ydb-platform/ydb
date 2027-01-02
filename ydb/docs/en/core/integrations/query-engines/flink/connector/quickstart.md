# Quickstart with Flink Connector {{ ydb-short-name }}

In this guide, you will start {{ ydb-short-name }} and Apache Flink, create a topic, write data to it with an Apache Flink job, and read the data back.

You need Docker and Java 11 or later.

## 1. Start {{ ydb-short-name }} {#start-ydb}

Start {{ ydb-short-name }} in Docker by following the instructions in [Quickstart](../../../../quickstart.md#install). The `/local` database will be available at `localhost:2136`, and [{{ ydb-ui-name }}](../../../../reference/ydb-ui/index.md) at [localhost:8765](http://localhost:8765).

## 2. Create a Topic {#create-topic}

Create a topic in {{ ydb-ui-name }} with the [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md) query:

```yql
CREATE TOPIC `orders` (
    CONSUMER flink_quickstart
);
```

## 3. Install Apache Flink and the Connector {#install-flink}

1. Download and unpack Apache Flink 1.20 by following the [instructions](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/local_installation/#downloading-flink). Run the commands in the following steps from the distribution directory.

1. Put the `flink-connector-ydb-<version>-all.jar` file into the `lib` directory. You can download the file from Maven Central or build it from source, see [Compatibility and Installation](index.md#installation).

1. In the `conf/config.yaml` file, increase the number of TaskManager [slots](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/#task-slots-and-resources):

   ```yaml
   taskmanager:
     numberOfTaskSlots: 4
   ```

## 4. Start Apache Flink {#start-flink}

1. Start the Apache Flink cluster:

   ```bash
   ./bin/start-cluster.sh
   ```

1. Start the [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/):

   ```bash
   ./bin/sql-client.sh
   ```

1. Enable [checkpoints](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/). The connector commits read positions to the [consumer](../../../../concepts/datamodel/topic.md#consumer) only on checkpoints.

   ```sql
   SET 'execution.checkpointing.interval' = '10 s';
   ```

## 5. Write Data to the Topic {#write}

1. Create a [datagen](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/datagen/) source:

   ```sql
   CREATE TABLE orders_gen (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'datagen',
       'rows-per-second' = '50',
       'number-of-rows' = '1000',
       'fields.order_id.kind' = 'sequence',
       'fields.order_id.start' = '1',
       'fields.order_id.end' = '1000',
       'fields.user_id.min' = '1',
       'fields.user_id.max' = '100',
       'fields.amount.min' = '1',
       'fields.amount.max' = '1000'
   );
   ```

1. Create a Flink SQL table for the topic. The table options are described in the [reference](reference.md#options):

   ```sql
   CREATE TABLE orders (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders',
       'consumer' = 'flink_quickstart',
       'format' = 'json'
   );
   ```

1. Start the job:

   ```sql
   INSERT INTO orders
   SELECT * FROM orders_gen;
   ```

1. Monitor the job in the Apache Flink web UI at [localhost:8081](http://localhost:8081). The job writes 1000 messages and finishes.

   ![The write job in the Apache Flink web UI](_assets/flink-quickstart-write-job.png)

## 6. Read Data from the Topic {#read}

1. Enable the `tableau` [result mode](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/#sql-client-result-modes) and start reading:

   ```sql
   SET 'sql-client.execution.result-mode' = 'tableau';
   SELECT * FROM orders;
   ```

   The SQL Client prints the written rows and keeps waiting for new messages:

   ```text
   +----+----------------------+----------------------+--------------+-------------------------+
   | op |             order_id |              user_id |       amount |              event_time |
   +----+----------------------+----------------------+--------------+-------------------------+
   | +I |                    1 |                   82 |       579.14 | 2026-12-20 13:01:25.524 |
   | +I |                    2 |                   97 |       134.55 | 2026-12-20 13:01:25.526 |
   | +I |                    3 |                   36 |       258.18 | 2026-12-20 13:01:25.526 |
   | +I |                    4 |                   55 |       580.41 | 2026-12-20 13:01:25.526 |
   | +I |                    5 |                    7 |       916.31 | 2026-12-20 13:01:25.526 |
   ...
   ```

   To stop reading, press Ctrl+C.

1. In {{ ydb-ui-name }}, the messages are shown on the **Data** tab of the `orders` topic:

   ![Topic messages in {{ ydb-ui-name }}](_assets/flink-quickstart-topic-data.png)

## What's Next {#whats-next}

- [Examples](examples.md): stream filtering, reading message metadata, building ODS from the raw layer, distribution across partitions, and reprocessing from a DLQ;
- [Reference](reference.md): connector options, message metadata, authentication, and metrics;
- [Overview](index.md): connector installation, features, and limitations.
