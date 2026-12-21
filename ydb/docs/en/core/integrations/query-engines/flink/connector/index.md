# Flink Connector {{ ydb-short-name }}

Flink Connector {{ ydb-short-name }} is designed for stream processing. It supports continuous reading of messages from {{ ydb-short-name }} [topics](../../../../concepts/datamodel/topic.md) and writing to them. [Flink SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/overview/) uses the `ydb-topic` connector, and the [DataStream API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/) uses the `YdbTopicSource` source and the `YdbTopicSink` sink.

The connector source code is available on [GitHub](https://github.com/ydb-platform/ydb-flink).

The connector documentation consists of the following articles:

- [Overview](index.md): connector features, installation, and how the connector works;
- [Quickstart](quickstart.md): a step-by-step launch of the first [job](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#flink-job) that writes messages to a topic and reads them;
- [Examples](examples.md): stream filtering, reading message metadata, building ODS from the raw layer, distribution across partitions, and reprocessing from a DLQ;
- [Reference](reference.md): connector options, message metadata, authentication, and metrics.

## Features {#features}

- reading and writing topics in Flink SQL and the DataStream API. The basic scenario is described in the [quickstart](quickstart.md);
- access to message system fields and user metadata in Flink SQL. For more information, see [Message Metadata](reference.md#metadata);
- committing read positions to the [consumer](../../../../concepts/datamodel/topic.md#consumer) after each [checkpoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/). For more information, see [Read Positions](#offsets);
- the at-least-once delivery guarantee for writing. For more information, see [Delivery Guarantees](reference.md#delivery-guarantees);
- discovery of new partitions while the job is running. For more information, see [Reading from a Topic](reference.md#reading);
- message compression with the `gzip`, `zstd`, and `lzop` codecs when writing and reading of compressed messages. For more information, see [Writing](reference.md#writing-options);
- strategies for distributing messages across partitions, including custom ones. For more information, see [Distribution Across Partitions](#partitioning);
- automatic creation of a topic before writing if it does not exist. For more information, see [Topic Preparation](reference.md#topic-prepare-strategy);
- delayed reading, for example, for reprocessing messages through a DLQ. For more information, see [Delayed Reading](reference.md#read-delay);
- read and write rate limits. For more information, see [Reading](reference.md#reading-options) and [Writing](reference.md#writing-options);
- source and sink metrics. For more information, see [Metrics](reference.md#metrics).

## Compatibility and Installation {#installation}

{% note info %}

The connector requires Java 11 or later and targets Apache Flink 1.20.

{% endnote %}

To use the connector in the code of a job, add the dependency to your project:

{% list tabs %}

- Maven

  ```xml
  <dependency>
      <groupId>tech.ydb.flink</groupId>
      <artifactId>flink-connector-ydb</artifactId>
      <version>${connectorVersion}</version>
      <classifier>all</classifier>
  </dependency>
  ```

- Gradle

  ```kotlin
  implementation("tech.ydb.flink:flink-connector-ydb:$connectorVersion:all")
  ```

{% endlist %}

Where:

- `connectorVersion`: the latest connector version from the [Maven Central](https://central.sonatype.com/artifact/tech.ydb.flink/flink-connector-ydb) page.

The `all` classifier selects a JAR file that contains all the connector dependencies except for the Apache Flink libraries.

To use the connector in the [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/), [build it from source](https://github.com/ydb-platform/ydb-flink#build) or download it from the [Maven repository](https://central.sonatype.com/artifact/tech.ydb.flink/flink-connector-ydb). After building or downloading, put `flink-connector-ydb-<version>-all.jar` into the `${FLINK_HOME}/lib` directory.

## Working with Topics {#topics}

A {{ ydb-short-name }} topic consists of [partitions](../../../../concepts/datamodel/topic.md#partitioning). The read position is stored by a [consumer](../../../../concepts/datamodel/topic.md#consumer): for each partition, the consumer remembers the offset of the next unread message.

Topic partitions are distributed among source [subtasks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#sub-task). Each partition is read by one subtask, so the write order is preserved within a partition. If there are more subtasks than partitions, the extra ones stay idle, so do not set the source parallelism higher than the number of partitions.

The sink turns each table row or stream element into a separate message. Sink subtasks write to the topic in parallel, and the partition for each of them is determined by the [distribution strategy](#partitioning).

### Message Format {#formats}

The message body is parsed and produced by the Apache Flink [format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) set by the `format` option, for example `json` or `raw`. The partition number, offset, write time, and other system fields, as well as the message user metadata, are available in Flink SQL as separate columns. The list of fields is given in the [reference](reference.md#metadata). For a sample query, see [Reading Message Metadata](examples.md#metadata).

When writing, the connector compresses messages with the codec set by the `codec` option. The topic must support the selected [codec](../../../../concepts/datamodel/topic.md#message-codec).

### Distribution Across Partitions {#partitioning}

The partition for writing is determined by the strategy set by the `sink.partitioner` option. The default is `fixed`; `round-robin`, `random-group`, and a custom implementation are also available. The strategies are described in the [reference](reference.md#partitioning).

### Read Positions {#offsets}

The source works on behalf of the consumer set by the `consumer` option. The connector does not create the consumer, so add it before starting the job, for example with [ALTER TOPIC ... ADD CONSUMER](../../../../yql/reference/syntax/alter-topic.md#add-consumer). The [scheme describe](../../../../reference/ydb-cli/commands/scheme-describe.md) command lists the consumers of a topic.

Every time the job starts, including recovery from a [checkpoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) or a [savepoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/), the source starts from the positions committed to the consumer. If there are no positions, the source starts from the earliest available message or from the moment set by the `read_from` consumer setting.

After each completed checkpoint, the source asynchronously commits the current positions to the consumer. If the commit fails, the job keeps running, and the source sends the current positions after the next checkpoint. When the job restarts, it processes the messages received after the last commit again. Sending commit requests is reflected in the [source metrics](reference.md#source-metrics) `commitsSucceeded` and `commitsFailed`. For more information, see [Read Positions](reference.md#offsets) in the reference.

## Features and Limitations {#limitations}

Keep the following in mind when working with the connector:

- the source is unbounded: a reading job does not finish when the topic runs out of messages, but waits for new ones;
- the sink provides the at-least-once delivery guarantee if checkpoints are enabled: after a failure, messages are not lost, but can be written again. For more information, see [Delivery Guarantees](reference.md#delivery-guarantees);
- the sink does not distribute messages by key itself. Apache Flink distributes records among the sink subtasks, and with the `fixed` strategy each subtask always writes to the same partition. So records with the same key end up in one partition if the stream is partitioned by key before the sink, for example with `keyBy` in the DataStream API.

## What's Next {#whats-next}

- [Quickstart](quickstart.md): a step-by-step launch of the first job with the connector;
- [Topics](../../../../concepts/datamodel/topic.md): partitions, consumers, and read positions in {{ ydb-short-name }};
- [Reference](reference.md): connector options, message metadata, authentication, and metrics.
