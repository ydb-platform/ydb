# Справочник коннектора {{ ydb-short-name }} для Apache Flink

В статье описаны параметры таблицы с коннектором `ydb-topic` в Flink SQL, метаданные сообщений, API для DataStream, способы аутентификации, метрики и точки расширения коннектора. Принципы работы коннектора описаны в [обзоре](index.md), готовые сценарии приведены в [примерах](examples.md).

## Параметры таблицы {#options}

Параметры задаются в секции `WITH` оператора `CREATE TABLE` Flink SQL. Одну таблицу можно использовать и для чтения, и для записи: параметры чтения не влияют на запись, и наоборот.

- [Подключение](#connection-options);
- [Аутентификация](#auth-options);
- [Чтение](#reading-options);
- [Запись](#writing-options);
- [Несколько инсталляций {{ ydb-short-name }}](#dynamic-options).

### Подключение {#connection-options}

| Параметр | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `connector` | String | Нет | Обязательный. Значение `ydb-topic` |
| `endpoint` | String | Нет | Обязательный. [Эндпоинт](../../../concepts/connect.md#endpoint) базы данных в формате `хост:порт`, без протокола и пути к базе данных, например `localhost:2136` |
| `database` | String | Нет | Обязательный. [Путь к базе данных](../../../concepts/connect.md#database), например `/local` |
| `protocol` | Enum | `grpc` | Протокол подключения: `grpc` без шифрования или `grpcs` с TLS. Подробнее в разделе [Защищённое соединение](#tls) |
| `topic` | String | Нет | Обязательный. Путь к топику относительно базы данных, например `orders` |
| `format` | String | Нет | Обязательный. [Формат](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) Apache Flink для тела сообщения, например `json` или `raw`. Параметры формата задаются с префиксом формата, например `json.ignore-parse-errors` |

### Аутентификация {#auth-options}

| Параметр | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `credentials` | String | `default-oauth` | Способ аутентификации: `default-oauth` берёт токен из переменной окружения `YDB_TOKEN`, `options-oauth` берёт токен из параметра `token`. Другие значения обрабатывает [собственный поставщик учётных данных](#custom-auth) |
| `token` | String | Нет | Токен для способа `options-oauth` |

Способы аутентификации подробно описаны в разделе [Аутентификация](#authentication).

### Чтение {#reading-options}

| Параметр | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `consumer` | String | Нет | Обязательный для чтения. Имя [читателя](../../../concepts/datamodel/topic.md#consumer) топика. Коннектор не создаёт читателя |
| `scan.topic-partition-discovery.interval` | Duration | `5 min` | Интервал проверки новых партиций топика. Значение `0` отключает проверку |
| `scan.parallelism` | Integer | Нет | Параллелизм источника. По умолчанию используется параллелизм джобы |
| `properties.reader.read-delay.ms` | Long | `-1` | Задержка чтения в миллисекундах от времени создания сообщения. Значение `-1` отключает задержку, значения `0` и меньше `-1` недопустимы. Подробнее в примере [Отложенное чтение](examples.md#read-delay) |
| `properties.reader.local-rate-limit` | Integer | Нет | Ограничение скорости чтения для каждой подзадачи источника, сообщений в секунду. Значение должно быть не меньше 1. Нельзя задавать вместе с `properties.reader.global-rate-limit` |
| `properties.reader.global-rate-limit` | Integer | Нет | Ограничение скорости чтения для всех подзадач источника вместе, сообщений в секунду. Ограничение одной подзадачи равно значению, делённому на параллелизм источника, но не меньше 1 |
| `properties.reader.max-memory-usage` | Long | `25000000` | Ограничение объёма данных в байтах, которые читатель получил от сервера, но источник ещё не обработал. Учитываются сжатые данные, поэтому распакованные сообщения занимают в памяти больше |
| `properties.reader.grpc-thread-limit` | Integer | См. описание | Размер пула потоков клиента {{ ydb-short-name }} в каждой подзадаче источника. По умолчанию `4 × max(C / S, 1)`, где `S` равно числу слотов TaskManager (`taskmanager.numberOfTaskSlots`), а `C` равно числу процессоров, доступных JVM, или `cluster.io-pool.size / 4`, если этот параметр конфигурации Apache Flink задан |
| `properties.register.reader.metrics` | Boolean | `true` | Регистрировать метрики группы `YdbTopicReader`. Подробнее в разделе [Метрики источника](#source-metrics) |

### Запись {#writing-options}

| Параметр | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `sink.delivery-guarantee` | Enum | `at-least-once` | Гарантия доставки: `at-least-once` или `none`. Подробнее в разделе [Гарантии доставки](index.md#delivery-guarantees) |
| `sink.partitioner` | String | `fixed` | Стратегия распределения сообщений по партициям: `fixed`, `round-robin`, `random-group` или полное имя класса, унаследованного от `YdbTopicPartitioner`. Подробнее в примере [Распределение по партициям](examples.md#partitioning) |
| `sink.parallelism` | Integer | Нет | Параллелизм приёмника. По умолчанию используется параллелизм джобы |
| `codec` | Enum | `gzip` | [Кодек](../../../concepts/datamodel/topic.md#message-codec) сжатия сообщений: `raw`, `gzip` или `zstd`. Если у топика задан список поддерживаемых кодеков, кодек должен входить в этот список |
| `writer.max-send-buffer-memory-size` | Long | `20971520` | Максимальный объём в байтах сообщений, которые отправлены, но ещё не подтверждены сервером |
| `writer.max-send-buffer-message-count` | Integer | `100000` | Максимальное число сообщений, которые отправлены, но ещё не подтверждены сервером |
| `writer.rate-limit.bytes-per-second` | Long | Нет | Ограничение скорости записи для каждой подзадачи приёмника, байт в секунду. Учитывается размер сообщений до сжатия. Ограничение действует, если значение больше 0 |
| `topic-prepare-strategy` | String | `noop` | Подготовка топика перед записью: `noop` ничего не делает, `ydb-autocreate` создаёт топик, если его нет. Подробнее в разделе [Подготовка топика](#topic-prepare-strategy) |
| `properties.writer.grpc-thread-limit` | Integer | См. описание | Размер пула потоков клиента {{ ydb-short-name }} в каждой подзадаче приёмника. По умолчанию `max(P / 2, 2)`, где `P` равно числу процессоров, доступных JVM |
| `properties.register.producer.metrics` | Boolean | `true` | Регистрировать метрики группы `YdbTopicProducer`. Подробнее в разделе [Метрики приёмника](#sink-metrics) |

Если буфер отправки заполнен, приёмник повторяет отправку сообщения до пяти раз с нарастающей паузой. Если место в буфере так и не освободилось, джоба завершается с ошибкой.

### Несколько инсталляций {{ ydb-short-name }} {#dynamic-options}

| Параметр | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `dynamic` | Boolean | `false` | Включает режим, в котором параметр `topic` задаёт идентификатор потока, а не путь к топику |
| `metadata-service-name` | String | Нет | Имя сервиса метаданных, который сопоставляет идентификатор потока с топиками |

В этом режиме один поток данных может соответствовать топикам в нескольких инсталляциях {{ ydb-short-name }}, а сопоставление выполняет сервис метаданных. Коннектор не содержит готового сервиса метаданных: приложение предоставляет его через интерфейс `YdbTopicMetadataServiceFactory`, см. [Сервис метаданных](#metadata-service).

### Параметры с префиксом properties {#properties}

Параметры, имена которых начинаются с `properties.`, коннектор передаёт читателю и приёмнику без префикса: например, `properties.reader.read-delay.ms` становится параметром `reader.read-delay.ms`. Apache Flink не проверяет имена таких параметров, поэтому параметр с опечаткой в имени не вызывает ошибку, а просто не применяется. С этим префиксом также задаются параметры [собственного поставщика учётных данных](#custom-auth).

## Метаданные сообщений {#metadata}

Метаданные сообщения доступны в Flink SQL как [столбцы метаданных](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/create/#columns). Столбец объявляется с ключевым словом `METADATA`. Если имя столбца отличается от ключа метаданных, ключ указывается в конструкции `METADATA FROM '<ключ>'`. Тип столбца может отличаться от типа ключа, если Apache Flink может явно привести один тип к другому.

Набор ключей при чтении и при записи различается. Столбцы метаданных, которые можно только читать, объявляйте с ключевым словом `VIRTUAL`: такие столбцы не участвуют в записи, и таблицу можно использовать как приёмник. Таблица со столбцами `headers` или `timestamp` подходит только для записи, потому что эти ключи нельзя прочитать.

### Метаданные при чтении {#read-metadata}

| Ключ | Тип | Описание |
| --- | --- | --- |
| `topic` | `STRING NOT NULL` | Путь к топику |
| `partition` | `BIGINT NOT NULL` | Номер партиции |
| `offset` | `BIGINT NOT NULL` | [Смещение](../../../concepts/datamodel/topic.md#offset) сообщения в партиции |
| `created_at` | `TIMESTAMP(3) NOT NULL` | Время создания сообщения в UTC, которое задал отправитель |
| `written_at` | `TIMESTAMP(3) NOT NULL` | Время записи сообщения на сервер в UTC |
| `producer_id` | `STRING NOT NULL` | [Идентификатор источника](../../../concepts/datamodel/topic.md#producer-id) |
| `message_group` | `STRING NOT NULL` | Группа сообщений |
| `seq_no` | `BIGINT NOT NULL` | [Порядковый номер](../../../concepts/datamodel/topic.md#seqno) сообщения |
| `message_meta` | `MAP<STRING, BYTES> NOT NULL` | [Метаданные сообщения](../../../reference/ydb-sdk/topic.md#messagemeta): пары ключ-значение, которые задал отправитель |
| `session_id` | `BIGINT NOT NULL` | Идентификатор сессии чтения партиции, который назначил сервер |
| `endpoint` | `STRING NOT NULL` | Значение параметра `endpoint` таблицы |

### Метаданные при записи {#write-metadata}

| Ключ | Тип | Описание |
| --- | --- | --- |
| `headers` | `MAP<STRING, BYTES>` | Метаданные сообщения. Пары с ключом или значением `NULL` не записываются |
| `timestamp` | `TIMESTAMP_LTZ(3)` | Время создания сообщения. Если столбец не задан или содержит `NULL`, временем создания становится момент отправки сообщения |

Примеры работы с метаданными приведены в разделах [Метаданные и время создания сообщений](examples.md#metadata) и [Перенос сообщений в другую базу данных](examples.md#transfer).

## DataStream API {#datastream}

В DataStream API коннектор предоставляет источник `YdbTopicSource` и приёмник `YdbTopicSink`. Их создают построители (builders), которые возвращают методы `YdbTopicSource.builder()` и `YdbTopicSink.builder()`.

Пример джобы, которая читает строки из топика `orders` и записывает их в топик `orders_copy` локальной базы данных из [быстрого старта](quickstart.md):

```java
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import tech.ydb.auth.NopAuthProvider;
import tech.ydb.flink.connector.topic.sink.YdbTopicMessageSerializationSchema;
import tech.ydb.flink.connector.topic.sink.YdbTopicSink;
import tech.ydb.flink.connector.topic.source.YdbTopicSource;

public class CopyOrdersJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);

        YdbTopicSource<String> source = YdbTopicSource.<String>builder()
                .setEndpoint("localhost:2136")
                .setDatabase("/local")
                .setTopic("orders")
                .setConsumer("copy_job")
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        YdbTopicSink<String> sink = YdbTopicSink.<String>builder()
                .setEndpoint("localhost:2136")
                .setDatabase("/local")
                .setTopic("orders_copy")
                .setAuthRpcProvider(() -> NopAuthProvider.INSTANCE)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(YdbTopicMessageSerializationSchema.<String>builder()
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();

        DataStream<String> orders = env.fromSource(source, WatermarkStrategy.noWatermarks(), "orders");
        orders.sinkTo(sink);

        env.execute("Copy orders");
    }
}
```

Перед запуском создайте топик `orders_copy` и добавьте в топик `orders` читателя `copy_job`. Джоба использует анонимный доступ, как и локальная база данных. Код джобы собирается с зависимостью из раздела [Совместимость и установка](index.md#installation).

### Источник {#datastream-source}

Методы построителя `YdbTopicSource.builder()`:

| Метод | Описание |
| --- | --- |
| `setEndpoint(String)` | Обязательный. Эндпоинт базы данных в формате `хост:порт` |
| `setDatabase(String)` | Обязательный. Путь к базе данных. Повторный вызов приводит к ошибке |
| `setProtocol(YdbTopicConnectorOptions.Protocol)` | Протокол подключения: `GRPC` (по умолчанию) или `GRPCS` |
| `setTopic(String)` | Обязательный, если не вызван `setPartitions`. Путь к топику |
| `setPartitions(Set<YdbTopicPartition>)` | Читать только перечисленные партиции |
| `setConsumer(String)` | Обязательный. Имя читателя топика |
| `setValueOnlyDeserializer(DeserializationSchema<OUT>)` | Преобразует тело сообщения в запись потока |
| `setDeserializer(YdbTopicRecordDeserializationSchema<OUT>)` | Преобразует сообщение целиком. Метод `deserialize(Message, Collector<OUT>)` получает сообщение {{ ydb-short-name }} Java SDK вместе с метаданными |
| `setAuthProvider(SerializableSupplier<AuthRpcProvider<? super GrpcAuthRpc>>)` | Поставщик учётных данных. По умолчанию используется анонимный доступ |
| `setProperty(String, String)`, `setProperties(Properties)` | Параметры чтения без префикса `properties.`, например `reader.read-delay.ms` |

Нужно задать либо `setValueOnlyDeserializer`, либо `setDeserializer`. Источник читает один топик: методы `setTopics` принимают несколько топиков, но в текущей версии коннектора чтение нескольких топиков завершается ошибкой.

### Приёмник {#datastream-sink}

Методы построителя `YdbTopicSink.builder()`:

| Метод | Описание |
| --- | --- |
| `setEndpoint(String)` | Обязательный. Эндпоинт базы данных в формате `хост:порт` |
| `setDatabase(String)` | Обязательный. Путь к базе данных. Повторный вызов приводит к ошибке |
| `setProtocol(YdbTopicConnectorOptions.Protocol)` | Протокол подключения: `GRPC` (по умолчанию) или `GRPCS` |
| `setTopic(String)` | Обязательный. Путь к топику |
| `setRecordSerializer(YdbTopicMessageSerializationSchema<IN>)` | Обязательный. Преобразует запись потока в сообщение |
| `setAuthRpcProvider(SerializableSupplier<AuthRpcProvider<? super GrpcAuthRpc>>)` | Обязательный. Поставщик учётных данных. Для анонимного доступа передайте `() -> NopAuthProvider.INSTANCE` |
| `setDeliveryGuarantee(DeliveryGuarantee)` | Гарантия доставки: `NONE` (по умолчанию) или `AT_LEAST_ONCE`. Значение `EXACTLY_ONCE` приводит к ошибке |
| `setPartitioner(YdbTopicPartitioner)` | Стратегия распределения по партициям. По умолчанию `fixed` |
| `setWriterConfig(YdbTopicWriterConfig)` | Параметры записи |
| `setTopicPrepareStrategy(TopicPrepareStrategy)` | Подготовка топика перед записью. По умолчанию топик не подготавливается |
| `setProperty(String, String)`, `setYdbTopicProducerConfig(Properties)` | Параметры записи без префикса `properties.`, например `writer.grpc-thread-limit` |

В отличие от Flink SQL, в DataStream API гарантия доставки по умолчанию `NONE`, поэтому для гарантии at-least-once вызовите `setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)`.

Тело сообщения формирует `YdbTopicMessageSerializationSchema`. Построитель `YdbTopicMessageSerializationSchema.builder()` принимает:

- `setValueSerializationSchema(SerializationSchema)`: обязательный, преобразует запись потока в тело сообщения;
- `setCreatedTimestampExtractor(YdbTopicCreateTimestampExtractor)`: вычисляет время создания сообщения по записи и её временной метке Apache Flink. По умолчанию временем создания становится [временная метка записи](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/time/) (event time), а если её нет, момент отправки сообщения.

Параметры записи, которые в Flink SQL задаются параметрами `codec` и `writer.*`, в DataStream API задаёт объект `YdbTopicWriterConfig`, который передаётся в метод `setWriterConfig`. Фрагмент кода, который создаёт такой объект:

```java
YdbTopicWriterConfig writerConfig = YdbTopicWriterConfig.builder()
        .setCodec(Codec.ZSTD)
        .setMaxSendBufferMemorySize(20_971_520L)
        .setMaxSendBufferMessageCount(100_000)
        .setRateLimitBytesPerSecond(1_048_576L)
        .build();
```

Класс `Codec` находится в пакете `tech.ydb.topic.description` {{ ydb-short-name }} Java SDK. Значения по умолчанию совпадают с параметрами Flink SQL из раздела [Запись](#writing-options).

## Аутентификация {#authentication}

Способ аутентификации в Flink SQL задаёт параметр `credentials`. В DataStream API поставщик учётных данных передаётся методами `setAuthProvider` источника и `setAuthRpcProvider` приёмника. Способы аутентификации в {{ ydb-short-name }} описаны в разделе [Аутентификация](../../../security/authentication.md).

### Токен из переменной окружения {#auth-env}

Способ `default-oauth` используется по умолчанию: коннектор берёт токен из переменной окружения `YDB_TOKEN` процессов JobManager и TaskManager. Задайте переменную до запуска кластера Apache Flink, например экспортируйте её в терминале перед командой `./bin/start-cluster.sh`. Если переменная не задана, коннектор подключается без токена, то есть анонимно.

Получить токен для профиля {{ ydb-short-name }} CLI можно командой [auth get-token](../../../reference/ydb-cli/auth-get-token.md). Коннектор читает переменную один раз при подключении и не обновляет токен, поэтому для токенов с ограниченным сроком действия используйте [собственный поставщик учётных данных](#custom-auth), который обновляет токен.

### Токен в параметрах таблицы {#auth-options-oauth}

Со способом `options-oauth` токен задаётся параметром `token` таблицы. Этот способ нужен, если таблицам одной джобы требуются разные токены, например при переносе сообщений между базами данных.

### Собственный поставщик учётных данных {#custom-auth}

Для других способов аутентификации реализуйте интерфейс `YdbCredentialsProvider` и зарегистрируйте реализацию через механизм [ServiceLoader](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/util/ServiceLoader.html). Интерфейс содержит методы:

- `supportsCredentials(String credentials)`: возвращает `true`, если поставщик обрабатывает указанное значение параметра `credentials`;
- `init(String credentials, ReadableConfig options)`: получает значение `credentials` и параметры таблицы при планировании запроса. Параметры с префиксом `properties.` поставщик получает без префикса;
- `get()`: возвращает объект `AuthRpcProvider` {{ ydb-short-name }} Java SDK. Метод вызывается на JobManager и TaskManager, поэтому поставщик должен быть сериализуемым.

Пример поставщика, который выполняет аутентификацию по [логину и паролю](../../../security/authentication.md#static-credentials) с помощью класса `StaticCredentials` из {{ ydb-short-name }} Java SDK:

```java
package com.example;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.ReadableConfig;
import tech.ydb.auth.AuthRpcProvider;
import tech.ydb.core.auth.StaticCredentials;
import tech.ydb.core.impl.auth.GrpcAuthRpc;
import tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider;

public class StaticCredentialsProvider implements YdbCredentialsProvider {
    private static final ConfigOption<String> USER =
            ConfigOptions.key("static.user").stringType().noDefaultValue();
    private static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("static.password").stringType().noDefaultValue();

    private String user;
    private String password;

    @Override
    public boolean supportsCredentials(String credentials) {
        return "static".equals(credentials);
    }

    @Override
    public void init(String credentials, ReadableConfig options) {
        user = options.get(USER);
        password = options.get(PASSWORD);
    }

    @Override
    public AuthRpcProvider<? super GrpcAuthRpc> get() {
        return new StaticCredentials(user, password);
    }
}
```

Чтобы подключить поставщик:

1. Добавьте в JAR-файл с классом файл `META-INF/services/tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` с полным именем класса, в примере `com.example.StaticCredentialsProvider`.
1. Поместите JAR-файл в каталог `${FLINK_HOME}/lib` и перезапустите кластер Apache Flink.
1. Укажите в таблице `'credentials' = 'static'` и передайте логин и пароль параметрами `properties.static.user` и `properties.static.password`.

Если ни один поставщик не обрабатывает значение `credentials`, запрос завершается ошибкой `No YDB credentials provider found`. Если таких поставщиков несколько, запрос также завершается ошибкой.

### Защищённое соединение {#tls}

С параметром `'protocol' = 'grpcs'` коннектор подключается по TLS. Сертификат сервера проверяется по доверенным сертификатам JVM и сертификатам, встроенным в {{ ydb-short-name }} Java SDK. Указать собственный сертификат центра сертификации в параметрах коннектора нельзя, поэтому, если сертификат сервера выпущен собственным центром сертификации, добавьте его сертификат в хранилище доверенных сертификатов JVM на JobManager и TaskManager.

## Метрики {#metrics}

Коннектор регистрирует метрики в [системе метрик Apache Flink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/). Метрики доступны в веб-интерфейсе Apache Flink и через настроенные репортеры метрик.

### Метрики источника {#source-metrics}

Метрики источника находятся в группе `YdbTopicSourceReader` группы метрик оператора:

| Метрика | Тип | Описание |
| --- | --- | --- |
| `commitsSucceeded` | Counter | Число чекпоинтов, для которых запросы на фиксацию позиций отправлены без ошибок. Ответ сервера не учитывается |
| `commitsFailed` | Counter | Число чекпоинтов, для которых запросы на фиксацию позиций не удалось отправить. Ошибки, которые вернул сервер, записываются только в журнал |
| `topic.<топик>.partition.<партиция>.currentOffset` | Gauge | Смещение последнего сообщения партиции, полученного источником |
| `topic.<топик>.partition.<партиция>.committedOffset` | Gauge | Последняя позиция партиции, отправленная на фиксацию в читателе |

Если параметр `properties.register.reader.metrics` не равен `false`, в подгруппе `YdbTopicReader` регистрируются метрики читателя:

| Метрика | Тип | Описание |
| --- | --- | --- |
| `receivedByteTotal` | Gauge | Объём данных в байтах, полученных от сервера |
| `messagesInBuffer` | Gauge | Число сообщений, которые получены от сервера, но ещё не переданы в джобу |
| `lastMessageReceivedTimestampMs` | Gauge | Время последнего получения сообщений источником, Unix-время в миллисекундах |

### Метрики приёмника {#sink-metrics}

Если параметр `properties.register.producer.metrics` не равен `false`, метрики приёмника регистрируются в группе `YdbTopicProducer`:

| Метрика | Тип | Описание |
| --- | --- | --- |
| `pendingAcksCount` | Gauge | Число отправленных сообщений, которые сервер ещё не подтвердил |
| `pendingBytes` | Gauge | Объём в байтах отправленных сообщений, которые сервер ещё не подтвердил |
| `outgoingByteTotal` | Gauge | Объём отправленных данных в байтах |
| `outgoingMessagesTotal` | Gauge | Число отправленных сообщений |
| `rateLimitWaitNanosTotal` | Gauge | Суммарное время ожидания из-за ограничения скорости записи, в наносекундах |
| `rateLimitWaitEventsTotal` | Gauge | Число ожиданий из-за ограничения скорости записи |

## Точки расширения {#extension-points}

Коннектор позволяет заменить часть своего поведения собственными реализациями. Стратегию распределения по партициям коннектор находит по имени класса. Поставщики учётных данных, стратегии подготовки топика и фабрики сервиса метаданных регистрируются через механизм ServiceLoader: JAR-файл с реализацией содержит файл `META-INF/services/<полное имя интерфейса>` со списком классов реализации. JAR-файл помещается в каталог `${FLINK_HOME}/lib`.

### Стратегия распределения по партициям {#partitioner}

Абстрактный класс `tech.ydb.flink.connector.topic.sink.partitioners.YdbTopicPartitioner` выбирает партицию, идентификатор источника и группу сообщений для подзадачи приёмника. В Flink SQL реализация указывается полным именем класса в параметре `sink.partitioner`, в DataStream API передаётся в метод `setPartitioner`. Пример реализации приведён в разделе [Собственная стратегия](examples.md#custom-partitioner).

### Подготовка топика {#topic-prepare-strategy}

Интерфейс `tech.ydb.flink.connector.topic.service.TopicPrepareStrategy` подготавливает топик перед записью: каждая подзадача приёмника вызывает метод `prepareTopic` при запуске. Имя стратегии, по которому её выбирает параметр `topic-prepare-strategy`, возвращает метод `getName()`. Встроенные стратегии:

- `noop` (по умолчанию): ничего не делает, топик должен существовать;
- `ydb-autocreate`: если топика нет, создаёт его с настройками по умолчанию, то есть с одной партицией и без читателей. Если топик уже существует, ничего не делает. Если описание топика не удалось получить по другой причине, например из-за нехватки прав, джоба завершается с ошибкой.

### Поставщик учётных данных {#credentials-provider}

Интерфейс `tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` добавляет способы аутентификации, которые выбираются параметром `credentials`. Подробнее в разделе [Собственный поставщик учётных данных](#custom-auth).

### Сервис метаданных {#metadata-service}

Интерфейс `tech.ydb.flink.connector.topic.dynamic.metadata.YdbTopicMetadataServiceFactory` создаёт сервис метаданных для режима с несколькими инсталляциями {{ ydb-short-name }} (параметр `dynamic`). Имя фабрики, по которому её выбирает параметр `metadata-service-name`, возвращает метод `getName()`. Готовой реализации в коннекторе нет.
