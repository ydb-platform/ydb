# Quickstart with the {{ ydb-short-name }} Connector for Apache Flink

In this guide, you will start a local {{ ydb-short-name }} database and an Apache Flink cluster, create the `orders` topic, and run a job in the Flink SQL Client that writes generated orders in JSON format to the topic. Then you will read the written messages together with the partition number, offset, and write time. Each order contains the `order_id`, `user_id`, `amount`, `status`, and `event_time` fields. The same stream of orders is used in the [examples](examples.md).

To complete the steps, you need Docker and Java 11 or later. You can check the Java version with the `java -version` command.

## 1. Start {{ ydb-short-name }} {#start-ydb}

Start a local {{ ydb-short-name }} database in Docker by following the instructions in [Quickstart](../../../../quickstart.md#install), on the Docker tab. Once {{ ydb-short-name }} is running:

- the database accepts connections at `localhost:2136`, and the database path is `/local`;
- [{{ ydb-ui-name }}](../../../../reference/ydb-ui/index.md) is available at [localhost:8765](http://localhost:8765).

If you already have a {{ ydb-short-name }} database, you can skip this step. In this case, in the following steps, specify its [endpoint](../../../../concepts/connect.md#endpoint) without the protocol in the `endpoint` option and its [path](../../../../concepts/connect.md#database) in the `database` option, and configure [authentication](reference.md#authentication).

## 2. Create a Topic {#create-topic}

Create the `orders` topic with two partitions and the `flink_quickstart` consumer, on behalf of which the job will read the topic. Open {{ ydb-ui-name }}, select the `/local` database, enter the query, and click the run button:

```yql
CREATE TOPIC `orders` (
    CONSUMER flink_quickstart
) WITH (
    min_active_partitions = 2
);
```

The `min_active_partitions` parameter sets the number of topic partitions. Other topic and consumer parameters are described in [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md).

## 3. Install Apache Flink and the Connector {#install-flink}

1. Download and unpack Apache Flink 1.20 by following the instructions in the [Apache Flink documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/local_installation/#downloading-flink). Below, the directory of the unpacked distribution is called `${FLINK_HOME}`, and the commands in the following steps are run from it.

1. Put the connector JAR file `flink-connector-ydb-<version>-all.jar` into the `${FLINK_HOME}/lib` directory. You can download the file from Maven Central or build it from source as described in [Compatibility and Installation](index.md#installation).

1. Increase the number of TaskManager slots. Each job with parallelism 1 takes one slot, and in this guide two jobs run at the same time: writing and reading. By default, the TaskManager has one slot. Open the `${FLINK_HOME}/conf/config.yaml` file and, in the `taskmanager` section, set the `numberOfTaskSlots` parameter to `4` so that there are enough slots for the [examples](examples.md) as well. The file fragment after the change:

   ```yaml
   taskmanager:
     numberOfTaskSlots: 4
   ```

## 4. Start the Apache Flink Cluster and SQL Client {#start-flink}

1. Start the Apache Flink cluster:

   ```bash
   ./bin/start-cluster.sh
   ```

   The Apache Flink web UI will be available at [localhost:8081](http://localhost:8081).

1. Start the [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/):

   ```bash
   ./bin/sql-client.sh
   ```

1. Enable checkpoints with a 10-second interval:

   ```sql
   SET 'execution.checkpointing.interval' = '10 s';
   ```

   Without checkpoints, the sink does not guarantee delivery, and the source does not commit read positions to the consumer. For more information, see [Read Positions and Recovery](reference.md#offsets).

## 5. Write Orders to the Topic {#write-orders}

1. Create the `orders_gen` table that generates orders:

   ```sql
   CREATE TABLE orders_gen (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status_code INT,
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'datagen',
       'rows-per-second' = '5',
       'fields.order_id.kind' = 'sequence',
       'fields.order_id.start' = '1',
       'fields.order_id.end' = '100000',
       'fields.user_id.min' = '1',
       'fields.user_id.max' = '100',
       'fields.amount.min' = '1',
       'fields.amount.max' = '1000',
       'fields.status_code.min' = '0',
       'fields.status_code.max' = '2'
   );
   ```

   The [datagen](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/datagen/) connector generates 5 orders per second. The `order_id` order numbers go in sequence from 1 to 100,000, `user_id`, `amount`, and `status_code` take random values from the specified ranges, and `event_time` equals the current time. Because of the number sequence, the source is bounded: the writing job finishes after 100,000 orders, in about 5.5 hours.

1. Create the `orders` table that describes the topic:

   ```sql
   CREATE TABLE orders (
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
       'format' = 'json'
   );
   ```

   Table options:

   - `endpoint`: the database address in the `host:port` format, without the protocol;
   - `database`: the database path;
   - `topic`: the topic path relative to the database;
   - `format`: the message body format, here [JSON](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/json/).

   Authentication is set by the `credentials` option. By default, the connector takes the token from the `YDB_TOKEN` environment variable, and the local database from step 1 does not need a token. Other options are described in the [reference](reference.md#options).

1. Start the job that writes orders to the topic:

   ```sql
   INSERT INTO orders
   SELECT
       order_id,
       user_id,
       amount,
       CASE status_code
           WHEN 0 THEN 'created'
           WHEN 1 THEN 'paid'
           ELSE 'cancelled'
       END AS status,
       event_time
   FROM orders_gen;
   ```

   The [CASE](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#conditional-functions) expression turns the status code into the order status: `created`, `paid`, or `cancelled`. The SQL Client submits the job to the cluster and prints its ID. The query runs asynchronously: the job keeps running in the cluster, and the SQL Client is ready to accept the next commands.

   With parallelism 1, all messages go to one partition: the `fixed` strategy, which is used by default, sends the messages of one subtask to one partition. The [Distribution Across Partitions](examples.md#partitioning) example shows how to distribute messages across partitions.

## 6. Read Messages from the Topic {#read-orders}

1. Create the `orders_read` table that reads the topic on behalf of the `flink_quickstart` consumer:

   ```sql
   CREATE TABLE orders_read (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3),
       partition_id BIGINT METADATA FROM 'partition' VIRTUAL,
       msg_offset BIGINT METADATA FROM 'offset' VIRTUAL,
       written_at TIMESTAMP(3) METADATA VIRTUAL
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders',
       'consumer' = 'flink_quickstart',
       'format' = 'json'
   );
   ```

   In addition to the order fields, the table contains [metadata columns](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/create/#columns): values that the connector takes from the message properties rather than from the message body. The `METADATA FROM` clause specifies the metadata key if the column name differs from the key, and `VIRTUAL` means that the column is read-only. The columns of this table:

   - `partition_id`: the partition number;
   - `msg_offset`: the message offset in the partition;
   - `written_at`: the time the message was written to the server, in UTC.

   The full list of metadata is given in the [reference](reference.md#metadata).

1. Switch the SQL Client to the mode that prints the result directly in the terminal and start reading:

   ```sql
   SET 'sql-client.execution.result-mode' = 'tableau';
   SELECT * FROM orders_read;
   ```

   In `tableau` mode, the SQL Client prints rows in the terminal. With the settings in this example, rows become visible after the corresponding checkpoint completes. The `SELECT` query starts a separate job in the cluster, which takes the second TaskManager slot. The `event_time` values are shown in the time zone of the SQL Client session, and the `written_at` values in UTC.

## 7. Check the Result {#check-results}

While the reading job is running, check the result in the web UIs:

- in the Apache Flink web UI at [localhost:8081](http://localhost:8081), the list of running jobs shows the writing and reading jobs. On the job page, the Checkpoints tab shows the completed checkpoints;
- in {{ ydb-ui-name }} at [localhost:8765](http://localhost:8765), open the `orders` topic in the `/local` database. On the Partitions tab, select the `flink_quickstart` consumer: for each partition, you can see the end offset (End offset) and the position committed by the consumer (Committed offset). The consumer position in the partition the writing job writes to grows after the reading job reads new messages and successfully commits the position after a completed checkpoint.

To stop reading, press Ctrl+C in the SQL Client: the SQL Client stops the reading job and returns to the command prompt. The writing job keeps running.

You have written a stream of orders to a {{ ydb-short-name }} topic and read it with the connector.

## Stopping the Environment {#stop}

If you plan to go through the [examples](examples.md), do not stop the environment: they use the Apache Flink cluster, the local database, and the `orders` topic from this guide.

To stop the environment:

1. Exit the SQL Client with the `QUIT;` command and stop the Apache Flink cluster:

   ```bash
   ./bin/stop-cluster.sh
   ```

1. Stop the {{ ydb-short-name }} container as described in [Stop the cluster](../../../../quickstart.md#stop).

## What's Next {#whats-next}

- [Examples](examples.md): stream filtering, message metadata, copying messages between databases, distribution across partitions, and delayed reprocessing;
- [Reference](reference.md): `ydb-topic` table options, message metadata, read positions, delivery guarantees, the DataStream API, authentication, and metrics;
- [Overview](index.md): connector installation, features, and limitations.
