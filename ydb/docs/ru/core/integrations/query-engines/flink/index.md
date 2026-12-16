# Apache Flink

[Apache Flink](https://flink.apache.org) представляет собой распределённую систему с открытым исходным кодом для обработки потоков данных с сохранением состояния. Flink обрабатывает как ограниченные потоки (записи из файла), так и неограниченные (события из топика). Программы обработки данных в Apache Flink называются джобами (jobs).

Для работы с топиками {{ ydb-short-name }} из джоб Apache Flink используйте коннектор {{ ydb-short-name }} или Kafka API. Для работы с таблицами подходит JDBC-драйвер.

## Коннектор {{ ydb-short-name }} для Apache Flink {#connector}

[Коннектор {{ ydb-short-name }} для Apache Flink](connector/index.md) использует API [топиков](../../../concepts/datamodel/topic.md) {{ ydb-short-name }} для чтения и записи сообщений. В Apache Flink SQL для этого используют таблицы с коннектором `ydb-topic`, а в DataStream API применяют классы `YdbTopicSource` и `YdbTopicSink`.

Коннектор даёт доступ к метаданным сообщений и поддерживает сжатие кодеками `gzip` и `zstd`. По умолчанию после завершения [чекпоинта](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) коннектор отправляет запрос на фиксацию позиций чтения в [читателе](../../../concepts/datamodel/topic.md#consumer) топика. Пошаговый пример приведён в [быстром старте](connector/quickstart.md).

## Kafka API {#kafka-api}

Стандартный [Kafka-коннектор](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/) Apache Flink подключается к топикам {{ ydb-short-name }} через [Kafka API](../../../reference/kafka-api/index.md). Этот способ подходит для джоб, которые уже используют Kafka-коннектор.

При этом действуют [ограничения Kafka API](../../../reference/kafka-api/constraints.md): например, не поддерживаются сжатие сообщений и топики с автопартиционированием. Примеры джоб приведены на вкладках Flink в статье [Примеры чтения и записи по Kafka API](../../../reference/kafka-api/examples.md).

## JDBC-драйвер {#jdbc}

Для чтения и записи данных в таблицах {{ ydb-short-name }} используйте [JDBC-драйвер](../../../reference/languages-and-apis/jdbc-driver/index.md) {{ ydb-short-name }} в Java-коде джобы. В Apache Flink 1.20 {{ ydb-short-name }} не входит в [список СУБД, которые поддерживает JDBC-коннектор Flink SQL](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/jdbc/).

## Выбор способа интеграции {#choosing-integration}

Выберите способ интеграции в зависимости от задачи:

| Задача | Способ |
| --- | --- |
| Работать с топиками {{ ydb-short-name }} через Flink SQL или DataStream API | [Коннектор {{ ydb-short-name }} для Apache Flink](connector/index.md) |
| Подключить к топикам {{ ydb-short-name }} джобы, которые уже используют Kafka-коннектор Apache Flink | [Kafka API](../../../reference/kafka-api/index.md) |
| Работать с таблицами {{ ydb-short-name }} из Java-кода джобы | [JDBC-драйвер](../../../reference/languages-and-apis/jdbc-driver/index.md) |
