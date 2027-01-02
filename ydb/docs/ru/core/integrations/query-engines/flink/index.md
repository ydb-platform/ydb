# Apache Flink

[Apache Flink](https://flink.apache.org) является фреймворком и распределённым движком для вычислений с сохранением состояния над неограниченными и ограниченными потоками данных. Flink спроектирован для работы во всех распространённых кластерных окружениях и выполняет вычисления со скоростью обработки в оперативной памяти и в любом масштабе.

[Джобы](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#flink-job) Apache Flink могут работать с [топиками](../../../concepts/datamodel/topic.md) двумя способами: с помощью Flink Connector {{ ydb-short-name }} или через Kafka API.

## Flink Connector {{ ydb-short-name }} {#connector}

[Flink Connector {{ ydb-short-name }}](connector/index.md) работает через [API топиков](../../../reference/ydb-sdk/topic.md) и поддерживает [Flink SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/overview/) и [DataStream API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/). Коннектор активно развивается и нацелен на более глубокую интеграцию с {{ ydb-short-name }}, чем Kafka API.

Возможности и установка коннектора описаны в [обзоре](connector/index.md), пошаговый пример приведён в [быстром старте](connector/quickstart.md).

## Kafka API {#kafka-api}

{{ ydb-short-name }} поддерживает [Kafka API](../../../reference/kafka-api/index.md), поэтому к топикам можно подключиться стандартным [Kafka-коннектором](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/) Apache Flink. При этом действуют [ограничения Kafka API](../../../reference/kafka-api/constraints.md): например, не поддерживаются сжатие сообщений и топики с автопартиционированием. Код джоб для этого случая приведён на вкладках Flink в статье [Примеры чтения и записи по Kafka API](../../../reference/kafka-api/examples.md).
