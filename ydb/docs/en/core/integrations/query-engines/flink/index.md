# Apache Flink

[Apache Flink](https://flink.apache.org) is a framework and distributed processing engine for stateful computations over unbounded and bounded data streams. Flink has been designed to run in all common cluster environments, perform computations at in-memory speed and at any scale.

Apache Flink [jobs](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#flink-job) can work with [topics](../../../concepts/datamodel/topic.md) in two ways: using Flink Connector {{ ydb-short-name }} or through the Kafka API.

## Flink Connector {{ ydb-short-name }} {#connector}

[Flink Connector {{ ydb-short-name }}](connector/index.md) works through the [topic API](../../../reference/ydb-sdk/topic.md) and supports [Flink SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/overview/) and the [DataStream API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/). The connector is under active development and aims to provide deeper integration with {{ ydb-short-name }} than the Kafka API.

The connector features and installation are described in the [overview](connector/index.md), and a step-by-step example is given in the [quickstart](connector/quickstart.md).

## Kafka API {#kafka-api}

{{ ydb-short-name }} supports the [Kafka API](../../../reference/kafka-api/index.md), so you can connect to topics with the standard Apache Flink [Kafka connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/). In this case, the [Kafka API constraints](../../../reference/kafka-api/constraints.md) apply: for example, message compression and topics with autopartitioning are not supported. Job code for this case is given on the Flink tabs in [Kafka API usage examples](../../../reference/kafka-api/examples.md).
