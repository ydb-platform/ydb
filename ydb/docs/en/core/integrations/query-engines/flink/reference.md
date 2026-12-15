# {{ ydb-short-name }} Connector for Apache Flink Reference

This article describes the options of a table with the `ydb-topic` connector in Flink SQL, message metadata, the DataStream API, authentication methods, metrics, and extension points of the connector. How the connector works is described in the [overview](index.md), and ready-made scenarios are given in the [examples](examples.md).

## Table Options {#options}

Options are set in the `WITH` clause of the Flink SQL `CREATE TABLE` statement. One table can be used for both reading and writing: read options do not affect writing, and vice versa.

- [Connection](#connection-options);
- [Authentication](#auth-options);
- [Reading](#reading-options);
- [Writing](#writing-options);
- [Multiple {{ ydb-short-name }} Installations](#dynamic-options).

### Connection {#connection-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `connector` | String | None | Required. The `ydb-topic` value |
| `endpoint` | String | None | Required. The database [endpoint](../../../concepts/connect.md#endpoint) in the `host:port` format, without the protocol and the database path, for example, `localhost:2136` |
| `database` | String | None | Required. The [database path](../../../concepts/connect.md#database), for example, `/local` |
| `protocol` | Enum | `grpc` | The connection protocol: `grpc` without encryption or `grpcs` with TLS. For more information, see [Secure Connection](#tls) |
| `topic` | String | None | Required. The topic path relative to the database, for example, `orders` |
| `format` | String | None | Required. The Apache Flink [format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) of the message body, for example, `json` or `raw`. Format options are set with the format prefix, for example, `json.ignore-parse-errors` |

### Authentication {#auth-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `credentials` | String | `default-oauth` | The authentication method: `default-oauth` takes the token from the `YDB_TOKEN` environment variable, and `options-oauth` takes the token from the `token` option. Other values are handled by a [custom credentials provider](#custom-auth) |
| `token` | String | None | The token for the `options-oauth` method |

Authentication methods are described in detail in [Authentication](#authentication).

### Reading {#reading-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `consumer` | String | None | Required for reading. The name of the topic [consumer](../../../concepts/datamodel/topic.md#consumer). The connector does not create the consumer |
| `scan.topic-partition-discovery.interval` | Duration | `5 min` | The interval for checking for new topic partitions. The value `0` disables the check |
| `scan.parallelism` | Integer | None | The source parallelism. By default, the job parallelism is used |
| `properties.reader.read-delay.ms` | Long | `-1` | The read delay in milliseconds from the message creation time. The value `-1` disables the delay; the value `0` and values less than `-1` are invalid. For more information, see the [Delayed Reading](examples.md#read-delay) example |
| `properties.reader.local-rate-limit` | Integer | None | The read rate limit for each source subtask, in messages per second. The value must be at least 1. Cannot be set together with `properties.reader.global-rate-limit` |
| `properties.reader.global-rate-limit` | Integer | None | The read rate limit for all source subtasks together, in messages per second. The limit of one subtask equals the value divided by the source parallelism, but not less than 1 |
| `properties.reader.max-memory-usage` | Long | `25000000` | The limit on the amount of data in bytes that the reader has received from the server but the source has not processed yet. Compressed data is counted, so decompressed messages take more memory |
| `properties.reader.grpc-thread-limit` | Integer | See the description | The thread pool size of the {{ ydb-short-name }} client in each source subtask. The default is `4 × max(C / S, 1)`, where `S` is the number of TaskManager slots (`taskmanager.numberOfTaskSlots`), and `C` is the number of processors available to the JVM, or `cluster.io-pool.size / 4` if this Apache Flink configuration option is set |
| `properties.register.reader.metrics` | Boolean | `true` | Register the metrics of the `YdbTopicReader` group. For more information, see [Source Metrics](#source-metrics) |

### Writing {#writing-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `sink.delivery-guarantee` | Enum | `at-least-once` | The delivery guarantee: `at-least-once` or `none`. For more information, see [Delivery Guarantees](index.md#delivery-guarantees) |
| `sink.partitioner` | String | `fixed` | The strategy for distributing messages across partitions: `fixed`, `round-robin`, `random-group`, or the fully qualified name of a class that extends `YdbTopicPartitioner`. For more information, see the [Distribution Across Partitions](examples.md#partitioning) example |
| `sink.parallelism` | Integer | None | The sink parallelism. By default, the job parallelism is used |
| `codec` | Enum | `gzip` | The message compression [codec](../../../concepts/datamodel/topic.md#message-codec): `raw`, `gzip`, or `zstd`. If the topic has a list of supported codecs, the codec must be in this list |
| `writer.max-send-buffer-memory-size` | Long | `20971520` | The maximum size in bytes of messages that have been sent but not yet acknowledged by the server |
| `writer.max-send-buffer-message-count` | Integer | `100000` | The maximum number of messages that have been sent but not yet acknowledged by the server |
| `writer.rate-limit.bytes-per-second` | Long | None | The write rate limit for each sink subtask, in bytes per second. The size of messages before compression is counted. The limit applies if the value is greater than 0 |
| `topic-prepare-strategy` | String | `noop` | Topic preparation before writing: `noop` does nothing, and `ydb-autocreate` creates the topic if it does not exist. For more information, see [Topic Preparation](#topic-prepare-strategy) |
| `properties.writer.grpc-thread-limit` | Integer | See the description | The thread pool size of the {{ ydb-short-name }} client in each sink subtask. The default is `max(P / 2, 2)`, where `P` is the number of processors available to the JVM |
| `properties.register.producer.metrics` | Boolean | `true` | Register the metrics of the `YdbTopicProducer` group. For more information, see [Sink Metrics](#sink-metrics) |

If the send buffer is full, the sink retries sending the message up to five times with an increasing pause. If no space becomes available in the buffer, the job fails.

### Multiple {{ ydb-short-name }} Installations {#dynamic-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `dynamic` | Boolean | `false` | Enables the mode in which the `topic` option sets a stream ID rather than a topic path |
| `metadata-service-name` | String | None | The name of the metadata service that maps the stream ID to topics |

In this mode, one data stream can correspond to topics in several {{ ydb-short-name }} installations, and the mapping is performed by the metadata service. The connector does not include a ready-made metadata service: the application provides it through the `YdbTopicMetadataServiceFactory` interface, see [Metadata Service](#metadata-service).

### Options with the properties Prefix {#properties}

The connector passes options whose names start with `properties.` to the reader and the sink without the prefix: for example, `properties.reader.read-delay.ms` becomes the `reader.read-delay.ms` option. Apache Flink does not validate the names of such options, so an option with a typo in its name does not cause an error but is simply not applied. The options of a [custom credentials provider](#custom-auth) are also set with this prefix.

## Message Metadata {#metadata}

Message metadata is available in Flink SQL as [metadata columns](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/create/#columns). A column is declared with the `METADATA` keyword. If the column name differs from the metadata key, the key is specified in the `METADATA FROM '<key>'` clause. The column type can differ from the key type if Apache Flink can explicitly cast one type to the other.

The sets of keys for reading and writing differ. Declare read-only metadata columns with the `VIRTUAL` keyword: such columns do not take part in writing, and the table can be used as a sink. A table with the `headers` or `timestamp` columns is suitable only for writing, because these keys cannot be read.

### Metadata for Reading {#read-metadata}

| Key | Type | Description |
| --- | --- | --- |
| `topic` | `STRING NOT NULL` | The topic path |
| `partition` | `BIGINT NOT NULL` | The partition number |
| `offset` | `BIGINT NOT NULL` | The message [offset](../../../concepts/datamodel/topic.md#offset) in the partition |
| `created_at` | `TIMESTAMP(3) NOT NULL` | The message creation time in UTC set by the sender |
| `written_at` | `TIMESTAMP(3) NOT NULL` | The time the message was written to the server, in UTC |
| `producer_id` | `STRING NOT NULL` | The [producer ID](../../../concepts/datamodel/topic.md#producer-id) |
| `message_group` | `STRING NOT NULL` | The message group |
| `seq_no` | `BIGINT NOT NULL` | The message [sequence number](../../../concepts/datamodel/topic.md#seqno) |
| `message_meta` | `MAP<STRING, BYTES> NOT NULL` | [Message metadata](../../../reference/ydb-sdk/topic.md#messagemeta): key-value pairs set by the sender |
| `session_id` | `BIGINT NOT NULL` | The ID of the partition read session assigned by the server |
| `endpoint` | `STRING NOT NULL` | The value of the `endpoint` table option |

### Metadata for Writing {#write-metadata}

| Key | Type | Description |
| --- | --- | --- |
| `headers` | `MAP<STRING, BYTES>` | Message metadata. Pairs with a `NULL` key or value are not written |
| `timestamp` | `TIMESTAMP_LTZ(3)` | The message creation time. If the column is not set or contains `NULL`, the creation time is the moment the message is sent |

Examples of working with metadata are given in [Message Metadata and Creation Time](examples.md#metadata) and [Moving Messages to Another Database](examples.md#transfer).

## DataStream API {#datastream}

In the DataStream API, the connector provides the `YdbTopicSource` source and the `YdbTopicSink` sink. They are created by builders returned by the `YdbTopicSource.builder()` and `YdbTopicSink.builder()` methods.

An example of a job that reads strings from the `orders` topic and writes them to the `orders_copy` topic of the local database from the [quickstart](quickstart.md):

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

Before starting, create the `orders_copy` topic and add the `copy_job` consumer to the `orders` topic. The job uses anonymous access, as the local database does. The job code is built with the dependency from [Compatibility and Installation](index.md#installation).

### Source {#datastream-source}

Methods of the `YdbTopicSource.builder()` builder:

| Method | Description |
| --- | --- |
| `setEndpoint(String)` | Required. The database endpoint in the `host:port` format |
| `setDatabase(String)` | Required. The database path. Calling it again causes an error |
| `setProtocol(YdbTopicConnectorOptions.Protocol)` | The connection protocol: `GRPC` (default) or `GRPCS` |
| `setTopic(String)` | Required if `setPartitions` is not called. The topic path |
| `setPartitions(Set<YdbTopicPartition>)` | Read only the listed partitions |
| `setConsumer(String)` | Required. The name of the topic consumer |
| `setValueOnlyDeserializer(DeserializationSchema<OUT>)` | Converts the message body into a stream record |
| `setDeserializer(YdbTopicRecordDeserializationSchema<OUT>)` | Converts the whole message. The `deserialize(Message, Collector<OUT>)` method receives a {{ ydb-short-name }} Java SDK message together with its metadata |
| `setAuthProvider(SerializableSupplier<AuthRpcProvider<? super GrpcAuthRpc>>)` | The credentials provider. By default, anonymous access is used |
| `setProperty(String, String)`, `setProperties(Properties)` | Read options without the `properties.` prefix, for example, `reader.read-delay.ms` |

You must set either `setValueOnlyDeserializer` or `setDeserializer`. The source reads one topic: the `setTopics` methods accept several topics, but in the current version of the connector, reading several topics fails with an error.

### Sink {#datastream-sink}

Methods of the `YdbTopicSink.builder()` builder:

| Method | Description |
| --- | --- |
| `setEndpoint(String)` | Required. The database endpoint in the `host:port` format |
| `setDatabase(String)` | Required. The database path. Calling it again causes an error |
| `setProtocol(YdbTopicConnectorOptions.Protocol)` | The connection protocol: `GRPC` (default) or `GRPCS` |
| `setTopic(String)` | Required. The topic path |
| `setRecordSerializer(YdbTopicMessageSerializationSchema<IN>)` | Required. Converts a stream record into a message |
| `setAuthRpcProvider(SerializableSupplier<AuthRpcProvider<? super GrpcAuthRpc>>)` | Required. The credentials provider. For anonymous access, pass `() -> NopAuthProvider.INSTANCE` |
| `setDeliveryGuarantee(DeliveryGuarantee)` | The delivery guarantee: `NONE` (default) or `AT_LEAST_ONCE`. The `EXACTLY_ONCE` value causes an error |
| `setPartitioner(YdbTopicPartitioner)` | The partitioning strategy. The default is `fixed` |
| `setWriterConfig(YdbTopicWriterConfig)` | Write options |
| `setTopicPrepareStrategy(TopicPrepareStrategy)` | Topic preparation before writing. By default, the topic is not prepared |
| `setProperty(String, String)`, `setYdbTopicProducerConfig(Properties)` | Write options without the `properties.` prefix, for example, `writer.grpc-thread-limit` |

Unlike in Flink SQL, the default delivery guarantee in the DataStream API is `NONE`, so for the at-least-once guarantee, call `setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)`.

The message body is produced by `YdbTopicMessageSerializationSchema`. The `YdbTopicMessageSerializationSchema.builder()` builder accepts:

- `setValueSerializationSchema(SerializationSchema)`: required, converts a stream record into the message body;
- `setCreatedTimestampExtractor(YdbTopicCreateTimestampExtractor)`: calculates the message creation time from the record and its Apache Flink timestamp. By default, the creation time is the [record timestamp](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/time/) (event time), or the moment the message is sent if the record has no timestamp.

The write options that Flink SQL sets with the `codec` and `writer.*` options are set in the DataStream API by the `YdbTopicWriterConfig` object, which is passed to the `setWriterConfig` method. A code fragment that creates such an object:

```java
YdbTopicWriterConfig writerConfig = YdbTopicWriterConfig.builder()
        .setCodec(Codec.ZSTD)
        .setMaxSendBufferMemorySize(20_971_520L)
        .setMaxSendBufferMessageCount(100_000)
        .setRateLimitBytesPerSecond(1_048_576L)
        .build();
```

The `Codec` class is in the `tech.ydb.topic.description` package of the {{ ydb-short-name }} Java SDK. The default values match the Flink SQL options from [Writing](#writing-options).

## Authentication {#authentication}

In Flink SQL, the authentication method is set by the `credentials` option. In the DataStream API, the credentials provider is passed with the `setAuthProvider` method of the source and the `setAuthRpcProvider` method of the sink. Authentication methods in {{ ydb-short-name }} are described in [Authentication](../../../security/authentication.md).

### Token from an Environment Variable {#auth-env}

The `default-oauth` method is used by default: the connector takes the token from the `YDB_TOKEN` environment variable of the JobManager and TaskManager processes. Set the variable before starting the Apache Flink cluster, for example, export it in the terminal before running the `./bin/start-cluster.sh` command. If the variable is not set, the connector connects without a token, that is, anonymously.

You can get a token for a {{ ydb-short-name }} CLI profile with the `auth get-token` command (see the [list of {{ ydb-short-name }} CLI commands](../../../reference/ydb-cli/commands.md)). The connector reads the variable once when connecting and does not refresh the token, so for tokens with a limited lifetime, use a [custom credentials provider](#custom-auth) that refreshes the token.

### Token in Table Options {#auth-options-oauth}

With the `options-oauth` method, the token is set by the `token` table option. This method is needed if tables of one job require different tokens, for example, when moving messages between databases.

### Custom Credentials Provider {#custom-auth}

For other authentication methods, implement the `YdbCredentialsProvider` interface and register the implementation through the [ServiceLoader](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/util/ServiceLoader.html) mechanism. The interface contains the following methods:

- `supportsCredentials(String credentials)`: returns `true` if the provider handles the specified value of the `credentials` option;
- `init(String credentials, ReadableConfig options)`: receives the `credentials` value and the table options when the query is planned. The provider receives the options with the `properties.` prefix without the prefix;
- `get()`: returns the {{ ydb-short-name }} Java SDK `AuthRpcProvider` object. The method is called on the JobManager and TaskManager, so the provider must be serializable.

An example of a provider that authenticates with a [login and password](../../../security/authentication.md#static-credentials) using the `StaticCredentials` class from the {{ ydb-short-name }} Java SDK:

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

To plug in the provider:

1. Add the `META-INF/services/tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` file with the fully qualified class name, `com.example.StaticCredentialsProvider` in the example, to the JAR file with the class.
1. Put the JAR file into the `${FLINK_HOME}/lib` directory and restart the Apache Flink cluster.
1. Specify `'credentials' = 'static'` in the table and pass the login and password with the `properties.static.user` and `properties.static.password` options.

If no provider handles the `credentials` value, the query fails with the `No YDB credentials provider found` error. If there are several such providers, the query also fails.

### Secure Connection {#tls}

With the `'protocol' = 'grpcs'` option, the connector connects over TLS. The server certificate is verified against the JVM trusted certificates and the certificates built into the {{ ydb-short-name }} Java SDK. You cannot specify a custom certificate authority certificate in the connector options, so if the server certificate is issued by a custom certificate authority, add the certificate of this authority to the JVM truststore on the JobManager and TaskManager.

## Metrics {#metrics}

The connector registers metrics in the [Apache Flink metric system](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/). The metrics are available in the Apache Flink web UI and through the configured metric reporters.

### Source Metrics {#source-metrics}

Source metrics are in the `YdbTopicSourceReader` group of the operator metric group:

| Metric | Type | Description |
| --- | --- | --- |
| `commitsSucceeded` | Counter | The number of checkpoints for which position commit requests were sent without errors. The server response is not taken into account |
| `commitsFailed` | Counter | The number of checkpoints for which position commit requests could not be sent. Errors returned by the server are only written to the log |
| `topic.<topic>.partition.<partition>.currentOffset` | Gauge | The offset of the last partition message received by the source |
| `topic.<topic>.partition.<partition>.committedOffset` | Gauge | The last partition position sent for commit to the consumer |

If the `properties.register.reader.metrics` option is not `false`, the reader metrics are registered in the `YdbTopicReader` subgroup:

| Metric | Type | Description |
| --- | --- | --- |
| `receivedByteTotal` | Gauge | The amount of data in bytes received from the server |
| `messagesInBuffer` | Gauge | The number of messages received from the server but not yet passed to the job |
| `lastMessageReceivedTimestampMs` | Gauge | The time when the source last received messages, as Unix time in milliseconds |

### Sink Metrics {#sink-metrics}

If the `properties.register.producer.metrics` option is not `false`, the sink metrics are registered in the `YdbTopicProducer` group:

| Metric | Type | Description |
| --- | --- | --- |
| `pendingAcksCount` | Gauge | The number of sent messages that the server has not acknowledged yet |
| `pendingBytes` | Gauge | The size in bytes of sent messages that the server has not acknowledged yet |
| `outgoingByteTotal` | Gauge | The amount of sent data in bytes |
| `outgoingMessagesTotal` | Gauge | The number of sent messages |
| `rateLimitWaitNanosTotal` | Gauge | The total time spent waiting because of the write rate limit, in nanoseconds |
| `rateLimitWaitEventsTotal` | Gauge | The number of waits caused by the write rate limit |

## Extension Points {#extension-points}

The connector lets you replace part of its behavior with custom implementations. The connector finds the partitioning strategy by class name. Credentials providers, topic preparation strategies, and metadata service factories are registered through the ServiceLoader mechanism: the JAR file with the implementation contains the `META-INF/services/<fully qualified interface name>` file with a list of implementation classes. The JAR file is put into the `${FLINK_HOME}/lib` directory.

### Partitioning Strategy {#partitioner}

The `tech.ydb.flink.connector.topic.sink.partitioners.YdbTopicPartitioner` abstract class chooses the partition, producer ID, and message group for a sink subtask. In Flink SQL, the implementation is specified by the fully qualified class name in the `sink.partitioner` option, and in the DataStream API, it is passed to the `setPartitioner` method. An example implementation is given in [Custom Strategy](examples.md#custom-partitioner).

### Topic Preparation {#topic-prepare-strategy}

The `tech.ydb.flink.connector.topic.service.TopicPrepareStrategy` interface prepares the topic before writing: each sink subtask calls the `prepareTopic` method on startup. The `getName()` method returns the strategy name, by which the `topic-prepare-strategy` option selects the strategy. Built-in strategies:

- `noop` (default): does nothing, so the topic must exist;
- `ydb-autocreate`: if the topic does not exist, creates it with the default settings, that is, with one partition and no consumers. If the topic already exists, does nothing. If the topic description could not be obtained for another reason, for example, because of insufficient permissions, the job fails.

### Credentials Provider {#credentials-provider}

The `tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` interface adds authentication methods that are selected by the `credentials` option. For more information, see [Custom Credentials Provider](#custom-auth).

### Metadata Service {#metadata-service}

The `tech.ydb.flink.connector.topic.dynamic.metadata.YdbTopicMetadataServiceFactory` interface creates a metadata service for the mode with several {{ ydb-short-name }} installations (the `dynamic` option). The `getName()` method returns the factory name, by which the `metadata-service-name` option selects the factory. The connector has no ready-made implementation.
