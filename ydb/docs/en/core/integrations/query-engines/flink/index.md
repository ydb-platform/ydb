# Apache Flink

[Apache Flink](https://flink.apache.org) is an open-source distributed system for stateful processing of data streams. It processes both bounded streams, such as records from a file, and unbounded streams, such as events from a topic. Data processing programs in Apache Flink are called jobs.

Apache Flink jobs can access {{ ydb-short-name }} topics through the {{ ydb-short-name }} connector or the Kafka API and work with tables through the JDBC driver.

## {{ ydb-short-name }} Connector for Apache Flink {#connector}

The [{{ ydb-short-name }} connector for Apache Flink](connector/index.md) reads messages from and writes messages to {{ ydb-short-name }} [topics](../../../concepts/datamodel/topic.md) through the topic API. Flink SQL uses tables with the `ydb-topic` connector, while the DataStream API uses the `YdbTopicSource` and `YdbTopicSink` classes.

The connector provides access to message metadata and supports `gzip` and `zstd` compression. By default, after a [checkpoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) completes, the connector sends a request to commit read positions for the topic [consumer](../../../concepts/datamodel/topic.md#consumer). For a step-by-step example, see the [quickstart](connector/quickstart.md).

## Kafka API {#kafka-api}

The standard Apache Flink [Kafka connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/) connects to {{ ydb-short-name }} topics through the [Kafka API](../../../reference/kafka-api/index.md). This method suits jobs that already use the Kafka connector.

In this case, the [Kafka API constraints](../../../reference/kafka-api/constraints.md) apply: for example, message compression and topics with autopartitioning are not supported. Job examples are given on the Flink tabs in [Kafka API usage examples](../../../reference/kafka-api/examples.md).

## JDBC Driver {#jdbc}

To read from and write to {{ ydb-short-name }} tables, use the {{ ydb-short-name }} [JDBC driver](../../../reference/languages-and-apis/jdbc-driver/index.md) directly in your job’s Java code. In Apache Flink 1.20, {{ ydb-short-name }} is not on the [list of databases supported by the Flink SQL JDBC connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/jdbc/).

## Choosing an Integration Method {#choosing-integration}

Choose an integration method based on your task:

| Task | Method |
| --- | --- |
| Read and write {{ ydb-short-name }} topics in Flink SQL or DataStream API jobs | [{{ ydb-short-name }} connector for Apache Flink](connector/index.md) |
| Connect jobs that already use the Apache Flink Kafka connector to {{ ydb-short-name }} topics | [Kafka API](../../../reference/kafka-api/index.md) |
| Access {{ ydb-short-name }} tables from Java code in a Flink job | [JDBC driver](../../../reference/languages-and-apis/jdbc-driver/index.md) |
