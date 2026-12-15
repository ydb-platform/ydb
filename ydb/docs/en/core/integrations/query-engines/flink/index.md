# {{ ydb-short-name }} Connector for Apache Flink

[Apache Flink](https://flink.apache.org) is an open-source distributed engine for stream data processing. A data processing program running in Apache Flink is called a job. The {{ ydb-short-name }} connector for Apache Flink is a Java library that lets jobs read messages from {{ ydb-short-name }} [topics](../../../concepts/datamodel/topic.md) and write messages to them. A topic stores unstructured messages and delivers them to recipients, like an Apache Kafka topic. In Flink SQL, a topic is described as a table with the `ydb-topic` connector, and the DataStream API provides the `YdbTopicSource` source and the `YdbTopicSink` sink for it.

The connector source code is available on [GitHub](https://github.com/ydb-platform/ydb-flink).

The connector documentation consists of the following articles:

- [Overview](index.md): connector capabilities, installation, and how it works;
- [Quickstart](quickstart.md): a step-by-step launch of the first job that writes orders to a topic, and reading the written messages;
- [Examples](examples.md): stream filtering, working with message metadata, moving messages to another database, distribution across partitions, and delayed reading;
- [Reference](reference.md): `ydb-topic` table options, message metadata, the DataStream API, authentication, metrics, and extension points.

## Capabilities {#features}

The connector lets you:

- read messages from a topic in Flink SQL and DataStream API jobs. For more information, see [Reading from a Topic](#reading);
- write messages to a topic with the at-least-once delivery guarantee. For more information, see [Writing to a Topic](#writing);
- commit read positions to the topic consumer after each completed [checkpoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) (a consistent snapshot of the job state) and resume reading from the job state after a restart. For more information, see [Read Positions and Recovery](#offsets);
- get message metadata in Flink SQL: the partition number, offset, creation and write time, producer ID, message group, and message metadata, and set the creation time and message metadata when writing. For more information, see [Message Metadata](reference.md#metadata) in the reference;
- choose a strategy for distributing messages across partitions, including a custom one. For more information, see [Distribution Across Partitions](#partitioning);
- delay reading messages by a specified time, for example when reprocessing messages from a dead letter queue (DLQ). For more information, see the [Delayed Reading](examples.md#read-delay) example;
- limit the read and write rate. For more information, see [Reading](reference.md#reading-options) and [Writing](reference.md#writing-options) in the reference;
- monitor the source and the sink with Apache Flink metrics. For more information, see [Metrics](reference.md#metrics) in the reference.

## Compatibility and Installation {#installation}

{% note info %}

The connector works with Apache Flink 1.20 and requires Java 11 or later.

{% endnote %}

The connector is published to Maven Central with the `tech.ydb.flink:flink-connector-ydb` coordinates. To use the connector in job code, add a dependency with the `all` classifier to your project. In the examples below, the connector version is set by a build property: `ydb.flink.version` for Maven and `ydbFlinkVersion` for Gradle. Set the property to the latest version from the [Maven Central](https://central.sonatype.com/artifact/tech.ydb.flink/flink-connector-ydb) page.

{% list tabs %}

- Maven

  ```xml
  <dependency>
      <groupId>tech.ydb.flink</groupId>
      <artifactId>flink-connector-ydb</artifactId>
      <version>${ydb.flink.version}</version>
      <classifier>all</classifier>
  </dependency>
  ```

- Gradle

  ```kotlin
  implementation("tech.ydb.flink:flink-connector-ydb:$ydbFlinkVersion:all")
  ```

{% endlist %}

To use the connector in the [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/), download the JAR file with the `all` classifier (`flink-connector-ydb-<version>-all.jar`) from the Maven Central page or [build it from source](#build). Put the file into the `${FLINK_HOME}/lib` directory of the Apache Flink distribution and restart the Apache Flink cluster: JAR files from this directory are loaded when the JobManager and TaskManager start.

### JAR File Variants {#jar-variants}

The connector is published in two variants:

- the JAR file with the `all` classifier contains the connector together with the dependencies it needs at runtime, including the {{ ydb-short-name }} Java SDK and gRPC. The `io.grpc` and `com.fasterxml` packages in it are relocated to the `tech.ydb.flink.connector.topic.shaded` package, so they do not conflict with other versions of gRPC and Jackson in the Apache Flink cluster and in the job code. Use this variant for installation into `${FLINK_HOME}/lib` and for job dependencies;
- the regular JAR file without a classifier contains only the connector classes. It is intended for builds that resolve the connector dependencies from Maven metadata (POM).

### Building from Source {#build}

The build requires an installed JDK 11: it uses a Java toolchain and does not download a JDK automatically. To check which JDKs are available to Gradle, run `./gradlew -q javaToolchains` in the repository directory.

Clone the repository and run the build:

```bash
git clone https://github.com/ydb-platform/ydb-flink.git
cd ydb-flink
./gradlew build
```

The build runs the unit tests and puts the connector JAR files into the `flink-connector-ydb/build/libs/` directory, including `flink-connector-ydb-<version>-all.jar`.

## Choosing an Integration Method {#choosing-integration}

This connector is not the only way to work with {{ ydb-short-name }} topics from Apache Flink, and some tasks can be solved inside {{ ydb-short-name }} without an Apache Flink cluster. Choose a method based on your task:

| Method | When to use | Specifics |
| --- | --- | --- |
| {{ ydb-short-name }} connector for Apache Flink | Apache Flink jobs read or write {{ ydb-short-name }} topics, and the processing requires Apache Flink capabilities: state, windows, joining streams, calls to external systems | Read positions are committed to the topic consumer. {{ ydb-short-name }} message metadata is available: producer ID, message group, message metadata. The `gzip` and `zstd` compression codecs are supported |
| Apache Flink connector for Apache Kafka over the [Kafka API](../../../reference/kafka-api/index.md) | You already have jobs with the [Kafka connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/) that need to be moved to {{ ydb-short-name }} without code changes, or you need Kafka connector capabilities that this connector lacks | The [Kafka API limitations](../../../reference/kafka-api/constraints.md) apply: for example, message compression is not supported, and topics with autopartitioning are not available |
| [Transfer](../../../concepts/transfer.md) | Messages from a topic need to be loaded into a {{ ydb-short-name }} table with a transformation in YQL | Runs inside the database, no Apache Flink cluster is needed. The target table is in the same database where the transfer is created |
| [Streaming queries](../../../concepts/streaming-query/index.md) | A stream from a topic needs to be processed continuously in YQL, with the result written to a topic or a table | Run inside {{ ydb-short-name }}, no Apache Flink cluster is needed. The [streaming query limitations](../../../concepts/streaming-query/streaming-query.md#limitations) apply: for example, `JOIN` of two streams is not supported |

## Reading from a Topic {#reading}

To read a topic, describe it in Flink SQL as a table with the `ydb-topic` connector and run `SELECT` on it, or create a `YdbTopicSource` source in the DataStream API. The table defines the database connection, the topic path, the consumer, and the message format. The full list of options is given in the [reference](reference.md#options).

The source reads the topic on behalf of the [consumer](../../../concepts/datamodel/topic.md#consumer) whose name is set by the `consumer` option. The connector does not create the consumer, so add it before starting the job using [ALTER TOPIC ... ADD CONSUMER](../../../yql/reference/syntax/alter-topic.md#add-consumer) or the [topic consumer add](../../../reference/ydb-cli/topic-consumer-add.md) command. The [scheme describe](../../../reference/ydb-cli/commands/scheme-describe.md) command lists the consumers of a topic.

The message body is parsed by the Apache Flink format set by the `format` option, for example `json` or `raw`. The list of formats is given in the [Apache Flink documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/). Message metadata, such as the partition number and offset, is available in Flink SQL as [metadata columns](reference.md#read-metadata).

Each topic [partition](../../../concepts/datamodel/topic.md#partitioning) becomes a separate unit of work (split) of the source. Partitions are distributed among the source [subtasks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#sub-task), that is, parallel instances of the operator. Each partition is read by one subtask, so the messages of a partition enter the job in the order they were written. If the source parallelism is greater than the number of partitions, the extra subtasks get no partitions and stay idle. In Flink SQL, the source parallelism is set by the `scan.parallelism` option; by default, the job parallelism is used.

The source periodically checks whether new partitions have appeared in the topic, for example after the number of topic partitions was increased. The check interval is set by the `scan.topic-partition-discovery.interval` option and defaults to 5 minutes. The value `0` disables the check. The source starts reading discovered partitions from the position committed to the consumer.

The source is always unbounded: a reading job does not finish when the messages in the topic run out, but waits for new messages.

## Read Positions and Recovery {#offsets}

A [read position](../../../concepts/datamodel/topic.md#consumer-offset) shows up to which message of a partition the consumer has already processed data. The connector stores read positions in two places: in the Apache Flink job state and in the topic consumer.

At each checkpoint, the source saves the read positions of its partitions to the job state. When the checkpoint is complete, the connector commits these positions to the topic consumer. The commit request is sent asynchronously, and the job does not wait for the server response. The committed position shows the reading lag and determines where a job started without state begins reading.

A commit error does not stop the job: the connector writes it to the log and, if the request could not be sent, increments the `commitsFailed` counter (see [Metrics](reference.md#source-metrics)). A failed commit is not retried: the next completed checkpoint commits a newer position.

The connector does not commit a position if it is equal to or less than the position already committed to the consumer. In the second case, the connector writes an error to the log: this usually means that another job or application uses the same consumer. Therefore, give each job its own consumer.

If checkpoints are not enabled, the connector does not commit positions. The consumer stays at its previous position, and after a restart the job reads the same messages again. You can enable checkpoints with the `execution.checkpointing.interval` Apache Flink configuration option.

The behavior on restart depends on whether the job starts with state:

- when restoring from a checkpoint or a [savepoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/), the source continues reading from the positions in the job state. Before opening a read session, the connector writes these positions to the consumer, so the consumer position can move backward, for example when restoring from an old savepoint. Messages read after that checkpoint are read again;
- if a position from the state points to messages that have already been deleted after the [retention period](../../../concepts/datamodel/topic.md#retention-time) expired, reading starts from the first available message of the partition, and an error with the number of skipped messages is written to the log;
- if a position from the state is greater than the end of the partition, for example because the topic was recreated or the state comes from another database, the connector writes an error to the log and reads the partition from the position committed to the consumer;
- when starting without state, the source reads from the position committed to the consumer. If no position is committed, reading starts from the earliest available message or from the moment set by the `read_from` consumer parameter (see [CREATE TOPIC](../../../yql/reference/syntax/create-topic.md)).

If during recovery the connector fails to get the consumer description or to write a position to it, the job fails and is restarted according to the Apache Flink [restart strategy](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/task_failure_recovery/).

When the source discovers new partitions, it recreates the read session. The partitions that were already being read continue from their current position, so their messages are not read again.

## Writing to a Topic {#writing}

To write messages to a topic, run `INSERT INTO` on a table with the `ydb-topic` connector or use the `YdbTopicSink` sink in the DataStream API. Each table row becomes one message. The message body is produced by the format from the `format` option, and the creation time and message metadata can be set with the `timestamp` and `headers` [metadata columns](reference.md#write-metadata). If the creation time is not set, the Flink SQL sink uses the time the message is sent.

The sink compresses messages with the codec from the `codec` option, `gzip` by default. If the topic has a list of supported [codecs](../../../concepts/datamodel/topic.md#message-codec), the sink codec must be in this list; otherwise, the server terminates the write session with an error.

### Delivery Guarantees {#delivery-guarantees}

The delivery guarantee is set by the `sink.delivery-guarantee` option:

- `at-least-once` (the default in Flink SQL): at each checkpoint, the sink waits until the server acknowledges all sent messages, and only then the checkpoint completes. After a failure, messages are not lost, but messages sent after the last completed checkpoint can be written again;
- `none`: the sink provides no delivery guarantees. On failures, messages can be lost or written again.

The at-least-once guarantee applies only when checkpoints are enabled. In the DataStream API, the default guarantee is `NONE`, so set it explicitly (see [Sink](reference.md#datastream-sink)). The exactly-once guarantee is not supported; the reason is described in [Limitations](#limitations).

If the server returns a write error, the sink reports it when sending the next message or at the next checkpoint. The job fails and is restarted according to the Apache Flink restart strategy.

### Distribution Across Partitions {#partitioning}

The partition for messages is chosen by the partitioner set by the `sink.partitioner` option. The partitioner chooses a partition once for each sink subtask when it starts writing, not for each message:

- `fixed` (the default): the subtask with number `i` writes to the partition with number `i mod N` in the list of topic partitions, where `N` is the number of partitions;
- `round-robin`: {{ ydb-short-name }} chooses the partition for each write session;
- `random-group`: the subtask writes with a random [producer ID](../../../concepts/datamodel/topic.md#producer-id), which {{ ydb-short-name }} binds to one of the partitions;
- the fully qualified name of a custom class that extends `YdbTopicPartitioner`.

The `fixed` and `round-robin` strategies write without a producer ID, that is, in the [no-deduplication mode](../../../concepts/datamodel/topic.md#no-dedup). Message order and the choice of a strategy are covered in detail in the [Distribution Across Partitions](examples.md#partitioning) example.

## Limitations {#limitations}

The current version of the connector has the following limitations:

- the connector works only with topics. It is built on the {{ ydb-short-name }} topic API and does not read or write tables. To work with {{ ydb-short-name }} tables, use the [JDBC driver](../../../reference/languages-and-apis/jdbc-driver/index.md);
- only Apache Flink 1.20 is supported: the connector is built and tested against the API of this version;
- the source is always unbounded, so a reading job does not finish on its own after it reads all messages;
- the source does not support startup modes, such as reading from the end of the topic or from a specified point in time: it starts reading from the position in the job state or in the consumer. To read a topic from a different position, create a new consumer with the `read_from` parameter or move the consumer position with the [topic consumer offset commit](../../../reference/ydb-cli/topic-consumer-offset-commit.md) command;
- the source in the DataStream API reads only one topic: the connector reader does not support several topics in one read session;
- the sink does not distribute messages across partitions by key, because the partitioner chooses a partition once per subtask, not for each message;
- the sink does not support the exactly-once guarantee. It writes messages outside {{ ydb-short-name }} transactions, so a message acknowledged by the server cannot be undone when the job rolls back to a checkpoint. The `exactly-once` value of the `sink.delivery-guarantee` option causes a validation error when an `INSERT INTO` query is started.

## What's Next {#whats-next}

- [Quickstart](quickstart.md): a step-by-step launch of the first job with a local {{ ydb-short-name }} database;
- [Examples](examples.md): typical scenarios of reading and writing topics;
- [Reference](reference.md): `ydb-topic` table options, message metadata, the DataStream API, and metrics;
- [Topics](../../../concepts/datamodel/topic.md): how {{ ydb-short-name }} topics, partitions, and consumers work.
