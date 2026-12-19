# {{ ydb-short-name }} Connector for Apache Flink

The {{ ydb-short-name }} connector for Apache Flink lets you read messages from {{ ydb-short-name }} [topics](../../../../concepts/datamodel/topic.md) and write messages to topics. In Flink SQL, use the `ydb-topic` connector; in the DataStream API, use the `YdbTopicSource` and `YdbTopicSink` classes.

In Flink SQL, a topic is described as a table: a `SELECT` query reads messages from it, and `INSERT INTO` writes messages to the topic. The message body is parsed and produced by an Apache Flink [format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/), for example `json` or `raw`, and message system fields, such as the partition number and offset, are available as metadata columns. The table options are described in the [reference](reference.md#options).

The connector source code is available on [GitHub](https://github.com/ydb-platform/ydb-flink). Other ways to work with {{ ydb-short-name }} from Apache Flink, including the Kafka API, are described in [Apache Flink](../index.md).

## Compatibility and Installation {#installation}

The connector targets Apache Flink 1.20 and requires at least Java 11. If you use a later Java version, check its [compatibility with Apache Flink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/java_compatibility/).

To use the connector in the code of an Apache Flink [job](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#flink-job), add the `tech.ydb.flink:flink-connector-ydb` dependency with the `all` classifier to your project. This JAR file contains the connector and its dependencies except for the Apache Flink libraries. [Add those libraries to your project separately](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/configuration/overview/). In the examples below, the connector version is set by a build property: `ydb.flink.version` for Maven and `ydbFlinkVersion` for Gradle. Set the property to the latest version from the [Maven Central](https://central.sonatype.com/artifact/tech.ydb.flink/flink-connector-ydb) page.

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

To use the connector in the [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/), download `flink-connector-ydb-<version>-all.jar` from the Maven Central page or [build it from source](#build). Put the file into the `${FLINK_HOME}/lib` directory of the Apache Flink distribution and restart the Apache Flink cluster: JAR files from this directory are loaded when the JobManager and TaskManager start. If the connector is not installed, a query to a table with the `ydb-topic` connector fails with an error whose text starts with `Could not find any factory for identifier 'ydb-topic'`. An example of installing the connector on a local cluster is given in the [quickstart](quickstart.md).

### Building from Source {#build}

The build requires JDK 11: it uses a Java toolchain and does not download a JDK automatically. Clone the repository and run the build:

```bash
git clone https://github.com/ydb-platform/ydb-flink.git
cd ydb-flink
./gradlew build
```

The build runs the unit tests and puts `flink-connector-ydb-<version>-all.jar` into the `flink-connector-ydb/build/libs/` directory. If Gradle does not find JDK 11, list the JDKs available to it with `./gradlew -q javaToolchains`.

## Features and Limitations {#limitations}

Keep the following in mind when working with the connector:

- the source is unbounded: a reading job does not finish when the messages in the topic run out, but waits for new messages;
- the source reads the topic on behalf of the [consumer](../../../../concepts/datamodel/topic.md#consumer) set by the `consumer` option. The connector does not create the consumer, so add it before starting the job, for example with [ALTER TOPIC ... ADD CONSUMER](../../../../yql/reference/syntax/alter-topic.md#add-consumer). The [scheme describe](../../../../reference/ydb-cli/commands/scheme-describe.md) command lists the consumers of a topic;
- by default, after each completed [checkpoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/), the connector sends a request to commit read positions for the consumer. When restoring from a checkpoint or a savepoint, the source continues reading from the positions in the job state, and when starting without state, from the position committed to the consumer. For more information, see [Read Positions and Recovery](reference.md#offsets);
- the sink provides the at-least-once delivery guarantee if checkpoints are enabled: after a failure, messages are not lost, but can be written again. In Flink SQL, this guarantee applies by default, while in the DataStream API you need to set it explicitly, because the default there is `NONE`. For more information, see [Delivery Guarantees](reference.md#delivery-guarantees);
- the sink does not support the exactly-once guarantee: it writes messages outside {{ ydb-short-name }} transactions, so a message acknowledged by the server cannot be undone when the job rolls back to a checkpoint;
- the sink chooses a partition once for each subtask, not for each message, so distributing messages across partitions by key is not supported. For more information, see [Distribution Across Partitions](reference.md#partitioning);
- the source in the DataStream API reads only one topic: the connector reader does not support several topics in one read session.
