# {{ ydb-short-name }} Connector for Apache Flink Reference

This article describes the `ydb-topic` table options in Flink SQL, message metadata, reading and writing topics, the DataStream API, authentication, metrics, and extension points of the connector.

## Table Options {#options}

Options are set in the `WITH` clause of the Flink SQL `CREATE TABLE` statement. One table can be used for both reading and writing: read options do not affect writing, and vice versa.

### Connection {#connection-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `connector` | String | None | Required. The `ydb-topic` value |
| `endpoint` | String | None | Required. The database [endpoint](../../../../concepts/connect.md#endpoint) in the `host:port` format, without the protocol and the database path, for example, `localhost:2136` |
| `database` | String | None | Required. The [database path](../../../../concepts/connect.md#database), for example, `/local` |
| `protocol` | Enum | `grpc` | The connection protocol: `grpc` without encryption or `grpcs` with TLS. For more information, see [Secure Connection](#tls) |
| `topic` | String | None | Required. The topic path relative to the database, for example, `orders` |
| `format` | String | None | Required. The Apache Flink [format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) of the message body, for example, `json` or `raw`. Format options are set with the format prefix, for example, `json.ignore-parse-errors` |
| `credentials` | String | `default-oauth` | The authentication method: `default-oauth`, `options-oauth`, or a value handled by a custom credentials provider. For more information, see [Authentication](#authentication) |
| `token` | String | None | The token for the `options-oauth` method |

### Reading {#reading-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `consumer` | String | None | Required for reading. The name of the topic [consumer](../../../../concepts/datamodel/topic.md#consumer). The connector does not create the consumer |
| `scan.topic-partition-discovery.interval` | Duration | `5 min` | The interval for checking for new topic partitions. The value `0` disables the check |
| `scan.parallelism` | Integer | None | The source parallelism. By default, the job parallelism is used |
| `properties.reader.read-delay.ms` | Long | `-1` | The read delay in milliseconds from the message creation time. The value `-1` disables the delay; the value `0` and values less than `-1` are invalid. The delay applies to a batch of messages; for more information, see [Delayed Reading](#read-delay) |
| `properties.reader.local-rate-limit` | Integer | None | The read rate limit for each source subtask, in messages per second. The value must be at least 1. Cannot be set together with `properties.reader.global-rate-limit` |
| `properties.reader.global-rate-limit` | Integer | None | The read rate limit for all source subtasks together, in messages per second. The limit of one subtask equals the value divided by the source parallelism, but not less than 1 |
| `properties.reader.max-memory-usage` | Long | `25000000` | The limit on the amount of data in bytes that the reader has received from the server but the source has not processed yet. Compressed data is counted, so decompressed messages take more memory |
| `properties.reader.grpc-thread-limit` | Integer | Computed | The thread pool size of the {{ ydb-short-name }} client in each source subtask. By default, it is computed from the number of processors available to the JVM and the number of TaskManager slots. Set the value explicitly to limit the number of threads on a TaskManager that runs many subtasks |
| `properties.register.reader.metrics` | Boolean | `true` | Register the metrics of the `YdbTopicReader` group. For more information, see [Source Metrics](#source-metrics) |

### Writing {#writing-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `sink.delivery-guarantee` | Enum | `at-least-once` | The delivery guarantee: `at-least-once` or `none`. For more information, see [Delivery Guarantees](#delivery-guarantees) |
| `sink.partitioner` | String | `fixed` | The strategy for distributing messages across partitions: `fixed`, `round-robin`, `random-group`, or the fully qualified name of a class that extends `YdbTopicPartitioner`. For more information, see [Distribution Across Partitions](#partitioning) |
| `sink.parallelism` | Integer | None | The sink parallelism. By default, the job parallelism is used |
| `codec` | Enum | `gzip` | The message compression [codec](../../../../concepts/datamodel/topic.md#message-codec): `raw`, `gzip`, or `zstd`. If the topic has a list of supported codecs, the codec must be in this list; otherwise, the server terminates the write session with an error |
| `writer.max-send-buffer-memory-size` | Long | `20971520` | The maximum size of the send buffer in bytes. Both data waiting for compression and compressed messages not yet acknowledged by the server are counted |
| `writer.max-send-buffer-message-count` | Integer | `100000` | The maximum number of messages that the sink has passed for writing but the server has not acknowledged yet |
| `writer.rate-limit.bytes-per-second` | Long | None | The write rate limit for each sink subtask, in bytes per second. The size of messages before compression is counted. The limit applies if the value is greater than 0 |
| `topic-prepare-strategy` | String | `noop` | Topic preparation before writing: `noop` does nothing, and `ydb-autocreate` creates the topic if it does not exist. For more information, see [Topic Preparation](#topic-prepare-strategy) |
| `properties.writer.grpc-thread-limit` | Integer | Computed | The thread pool size of the {{ ydb-short-name }} client in each sink subtask. By default, it is computed from the number of processors available to the JVM. Set the value explicitly to limit the number of threads on a TaskManager that runs many subtasks |
| `properties.register.producer.metrics` | Boolean | `true` | Register the metrics of the `YdbTopicProducer` group. For more information, see [Sink Metrics](#sink-metrics) |

If the send buffer is full, the sink retries sending the message up to five times with an increasing pause. If no space becomes available in the buffer, the job fails.

The connector passes options whose names start with `properties.` to the reader and the sink without the prefix: for example, `properties.reader.read-delay.ms` becomes the `reader.read-delay.ms` option. Apache Flink does not validate the names of such options, so an option with a typo in its name does not cause an error but is simply not applied.

## Message Metadata {#metadata}

Besides the body, a topic message contains system fields, such as the partition number, offset, and write time, and custom metadata: key-value pairs set by the sender. In Flink SQL, they are available as [metadata columns](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/create/#columns). A column is declared with the `METADATA` keyword. If the column name differs from the metadata key, the key is specified in the `METADATA FROM '<key>'` clause. The column type can differ from the key type if Apache Flink can explicitly cast one type to the other. The sets of keys for reading and writing differ. Declare read-only metadata columns with the `VIRTUAL` keyword: such columns do not take part in writing, and the table can be used as a sink. A table with the `headers` or `timestamp` columns is suitable only for writing, because these keys cannot be read. Examples are given in [Message Metadata](examples.md#metadata) and [Copying Messages Between Databases](examples.md#copy).

### Metadata for Reading {#read-metadata}

| Key | Type | Description |
| --- | --- | --- |
| `topic` | `STRING NOT NULL` | The topic path |
| `partition` | `BIGINT NOT NULL` | The partition number |
| `offset` | `BIGINT NOT NULL` | The message [offset](../../../../concepts/datamodel/topic.md#offset) in the partition |
| `created_at` | `TIMESTAMP(3) NOT NULL` | The message creation time in UTC set by the sender |
| `written_at` | `TIMESTAMP(3) NOT NULL` | The time the message was written to the server, in UTC |
| `producer_id` | `STRING NOT NULL` | The [producer ID](../../../../concepts/datamodel/topic.md#producer-id) |
| `message_group` | `STRING NOT NULL` | The message group |
| `seq_no` | `BIGINT NOT NULL` | The message [sequence number](../../../../concepts/datamodel/topic.md#seqno) |
| `message_meta` | `MAP<STRING, BYTES> NOT NULL` | The custom [message metadata](../../../../reference/ydb-sdk/topic.md#messagemeta) |
| `session_id` | `BIGINT NOT NULL` | The ID of the partition read session assigned by the server |
| `endpoint` | `STRING NOT NULL` | The value of the `endpoint` table option |

### Metadata for Writing {#write-metadata}

| Key | Type | Description |
| --- | --- | --- |
| `headers` | `MAP<STRING, BYTES>` | The custom message metadata. Pairs with a `NULL` key or value are not written |
| `timestamp` | `TIMESTAMP_LTZ(3)` | The message creation time. If the column is not set or contains `NULL`, the SDK uses the current time when it creates the message |

## Reading from a Topic {#reading}

Each topic [partition](../../../../concepts/datamodel/topic.md#partitioning) becomes a separate unit of work (split) of the source. Partitions are distributed among the source [subtasks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#sub-task), that is, parallel instances of the operator. Each partition is read by one subtask, so the messages of a partition enter the job in the order they were written. If the source parallelism is greater than the number of partitions, the extra subtasks stay idle. The source checks for new partitions every five minutes; the interval is set by the `scan.topic-partition-discovery.interval` option. When the source discovers new partitions, it recreates the read session: it reads the new partitions from the position committed to the consumer and continues reading the other partitions from their current position, without reading them again.

### Read Positions and Recovery {#offsets}

The [read position](../../../../concepts/datamodel/topic.md#consumer-offset) in a partition is the offset of the next message to read. For example, after processing the message at offset `42`, the source saves position `43`. At each [checkpoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/), the source saves the positions in the job state. When the checkpoint completes, the source sends the commit requests asynchronously. You can use the committed position to estimate consumer lag.

If a commit fails, the job continues running. The source sends the current position when the next checkpoint completes. It skips positions at or below the committed position. If the new position is lower than the committed position, the connector logs an error. Check whether another application or job uses the same consumer. Use a separate consumer for each job.

The starting position depends on whether the job has saved state.

- When the job starts without state, the source reads from the position committed to the consumer. If no position is committed, reading starts from the earliest available message or from the time set by the `read_from` consumer option (see [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md)). Without checkpoints, the source does not commit its progress and may read the same messages again after a restart. To enable checkpointing, set `execution.checkpointing.interval` in the Apache Flink configuration.
- When the job recovers from a checkpoint or a [savepoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/), the source uses the position from the job state. If it differs from the committed position, the connector commits it to the consumer before opening a read session. Restoring an old savepoint can move the position backward. The source reads messages again starting at that position.

If the saved position points to messages deleted after the [retention period](../../../../concepts/datamodel/topic.md#retention-time) expired, reading starts from the first available message. The connector logs an error with the number of skipped messages. If the position is beyond the end of the partition, for example, because the topic was recreated, the connector logs an error and uses the consumer position. If the saved offset is zero, the source also starts at the consumer position. In older snapshots, zero could indicate that the source had not received any messages yet.

If during recovery the connector fails to get the consumer description or to write a position to it, the job fails and is restarted according to the Apache Flink [restart strategy](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/task_failure_recovery/).

The connector has no option for setting the starting position. To read a topic from a different position, create a new consumer with the `read_from` option or move the consumer position with the [topic consumer offset commit](../../../../reference/ydb-cli/topic-consumer-offset-commit.md) command. Then start the job without restoring its state.

### Delayed Reading {#read-delay}

The `properties.reader.read-delay.ms` option delays passing messages to the job, for example, when reprocessing messages from a dead letter queue (DLQ). The delay is counted from the message creation time and applies to a batch of messages received from the server: the source waits until the specified time has passed since the creation of the first message of the batch and passes the whole batch to the job. The other messages of the batch can enter the job before their own delay expires. If the job lags behind, messages arrive later than the specified time. While the source waits, the messages do not enter the job state, and read positions are not committed for them. If the job restarts during the wait, the source reads these messages again and counts the delay from their creation time again. An example is given in [Delayed Reprocessing](examples.md#read-delay).

## Writing to a Topic {#writing}

Each table row or stream record becomes one message. The message body is produced by the format from the `format` option, and the creation time and custom metadata are set by [metadata columns](#write-metadata).

### Delivery Guarantees {#delivery-guarantees}

The delivery guarantee is set by the `sink.delivery-guarantee` option:

- `at-least-once` (the default in Flink SQL): at each checkpoint, the sink waits until the server acknowledges all sent messages, and only then the checkpoint completes. After a failure, messages are not lost, but messages sent after the last completed checkpoint can be written again;
- `none`: the sink provides no delivery guarantees. On failures, messages can be lost or written again.

The at-least-once guarantee applies only when checkpoints are enabled. In the DataStream API, the default guarantee is `NONE`. The exactly-once guarantee is not supported; the reason is described in [Features and Limitations](index.md#limitations). The `exactly-once` value causes a validation error when an `INSERT INTO` query is started. If the server returns a write error, the sink reports it when sending the next message or at the next checkpoint. The job fails and is restarted according to the Apache Flink restart strategy.

### Distribution Across Partitions {#partitioning}

The partition is chosen by the strategy from the `sink.partitioner` option. The strategy chooses a partition once for each sink subtask when it starts writing, not for each message, so distribution by key value is not supported:

- `fixed` (the default): the subtask with number `i` writes to the partition with number `i mod N` in the list of topic partitions, where `N` is the number of partitions. If there are fewer subtasks than partitions, some partitions receive no messages;
- `round-robin`: {{ ydb-short-name }} chooses the partition for each write session. After reconnecting, a subtask can write to a different partition;
- `random-group`: when it starts writing, the subtask gets a random [producer ID](../../../../concepts/datamodel/topic.md#producer-id), which is also the message group, and {{ ydb-short-name }} binds it to one of the partitions. After a restart, the subtask gets a new ID and can write to a different partition;
- the fully qualified name of a custom class that extends `YdbTopicPartitioner` (see [Partitioning Strategy](#partitioner)).

The `fixed` and `round-robin` strategies write without a producer ID, that is, in the [no-deduplication mode](../../../../concepts/datamodel/topic.md#no-dedup): the server does not order messages and does not discard duplicates. The `random-group` strategy creates a new producer ID each time a subtask starts. It is recommended to have no more than 100,000 producer IDs per partition within 14 days, so keep track of their number if the job restarts often.

## DataStream API {#datastream}

An example of a job that reads strings from the `orders` topic of the local database from the [quickstart](quickstart.md) and writes them to the `orders_copy` topic. To build it, you need an Apache Flink 1.20 job project with the `flink-streaming-java` and `flink-connector-base` dependencies (see [Project Configuration](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/configuration/overview/) in the Apache Flink documentation) and the connector dependency from [Compatibility and Installation](index.md#installation). Before starting, create the `orders_copy` topic with the [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md) query and add the `copy_job` consumer to the `orders` topic with the [ALTER TOPIC ... ADD CONSUMER](../../../../yql/reference/syntax/alter-topic.md#add-consumer) query.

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

`SimpleStringSchema` converts the message body to a string and back, `fromSource` adds the source to the job without [watermarks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/time/), and `sinkTo` sends the stream to the sink. The structure of a job is described in the [DataStream API guide](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/). The job connects without authentication: the source uses anonymous access by default, and the sink is given the anonymous credentials provider `NopAuthProvider`.

### Source {#datastream-source}

| `YdbTopicSource.builder()` method | Description |
| --- | --- |
| `setEndpoint(String)`, `setDatabase(String)`, `setProtocol(YdbTopicConnectorOptions.Protocol)` | Connection: the endpoint in the `host:port` format, the database path, and the `GRPC` (default) or `GRPCS` protocol. The endpoint and the path are required |
| `setTopic(String)` or `setPartitions(Set<YdbTopicPartition>)` | One of the methods is required. The topic path, or the list of partitions if you need to read only them |
| `setConsumer(String)` | Required. The name of the topic consumer |
| `setValueOnlyDeserializer(DeserializationSchema<OUT>)` or `setDeserializer(YdbTopicRecordDeserializationSchema<OUT>)` | One of the methods is required. The first one converts the message body into a stream record, and the second one converts the whole message: the `deserialize(Message, Collector<OUT>)` method receives a {{ ydb-short-name }} Java SDK message together with its system fields and custom metadata |
| `setAuthProvider(SerializableSupplier<AuthRpcProvider<? super GrpcAuthRpc>>)` | The credentials provider. By default, anonymous access is used |
| `setProperty(String, String)`, `setProperties(Properties)` | Read options without the `properties.` prefix, for example, `reader.read-delay.ms` |

The source assigns each record an Apache Flink timestamp equal to the message creation time. The source reads one topic: the `setTopics` methods accept several topics, but reading several topics fails with an error, because the connector reader supports one topic per read session.

### Sink {#datastream-sink}

| `YdbTopicSink.builder()` method | Description |
| --- | --- |
| `setEndpoint(String)`, `setDatabase(String)`, `setProtocol(YdbTopicConnectorOptions.Protocol)` | Connection: the endpoint in the `host:port` format, the database path, and the `GRPC` (default) or `GRPCS` protocol. The endpoint and the path are required |
| `setTopic(String)` | Required. The topic path |
| `setRecordSerializer(YdbTopicMessageSerializationSchema<IN>)` | Required. Converts a stream record into a message. The object is created by the `YdbTopicMessageSerializationSchema.builder()` builder: the `setValueSerializationSchema` method sets how a record is converted into the message body, and the optional `setCreatedTimestampExtractor` method calculates the message creation time from the record and its timestamp. By default, the connector uses the record timestamp in milliseconds if it is greater than zero and less than `Long.MAX_VALUE`. Otherwise, the SDK uses the current time when it creates the message |
| `setAuthRpcProvider(SerializableSupplier<AuthRpcProvider<? super GrpcAuthRpc>>)` | Required. The credentials provider. For anonymous access, pass `() -> NopAuthProvider.INSTANCE` |
| `setDeliveryGuarantee(DeliveryGuarantee)` | The delivery guarantee: `NONE` (default) or `AT_LEAST_ONCE`. The `EXACTLY_ONCE` value causes an error |
| `setPartitioner(YdbTopicPartitioner)` | The partitioning strategy. The default is `fixed` |
| `setWriterConfig(YdbTopicWriterConfig)` | The options that Flink SQL sets with `codec` and `writer.*`. The object is created by the `YdbTopicWriterConfig.builder()` builder with the `setCodec`, `setMaxSendBufferMemorySize`, `setMaxSendBufferMessageCount`, and `setRateLimitBytesPerSecond` methods. The default values match Flink SQL. The `Codec` class is in the `tech.ydb.topic.description` package of the {{ ydb-short-name }} Java SDK |
| `setTopicPrepareStrategy(TopicPrepareStrategy)` | Topic preparation before writing. By default, the topic is not prepared |
| `setProperty(String, String)`, `setYdbTopicProducerConfig(Properties)` | Write options without the `properties.` prefix, for example, `writer.grpc-thread-limit` |

## Authentication {#authentication}

In Flink SQL, the authentication method is set by the `credentials` option. In the DataStream API, the credentials provider is passed with the `setAuthProvider` method of the source and the `setAuthRpcProvider` method of the sink. Authentication methods in {{ ydb-short-name }} are described in [Authentication](../../../../security/authentication.md).

The `default-oauth` method is used by default: the connector takes the token from the `YDB_TOKEN` environment variable of the JobManager and TaskManager processes. Set the variable before starting the Apache Flink cluster, for example, export it in the terminal before running the `./bin/start-cluster.sh` command. If the variable is not set, the connector connects without a token, that is, anonymously. You can get a token for a {{ ydb-short-name }} CLI profile with the `auth get-token` command (see the [list of {{ ydb-short-name }} CLI commands](../../../../reference/ydb-cli/commands.md)). The connector reads the variable once when connecting and does not refresh the token, so for tokens with a limited lifetime, use a [custom credentials provider](#custom-auth). With the `options-oauth` method, the token is set by the `token` table option. This method is needed if tables of one job require different tokens, for example, when copying messages between databases.

### Custom Credentials Provider {#custom-auth}

For other authentication methods, implement the `tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` interface:

- `supportsCredentials(String credentials)`: returns `true` if the provider handles the specified value of the `credentials` option;
- `init(String credentials, ReadableConfig options)`: receives the `credentials` value and the table options when the query is planned. The provider receives the options with the `properties.` prefix without the prefix;
- `get()`: returns the {{ ydb-short-name }} Java SDK `AuthRpcProvider` object, for example, `StaticCredentials` for authentication with a [login and password](../../../../security/authentication.md#static-credentials). The method is called on the JobManager and TaskManager, so the provider must be serializable.

To register the provider, add the `META-INF/services/tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` file with the fully qualified class name to the JAR file with the implementation, put the JAR file into the `${FLINK_HOME}/lib` directory, and restart the Apache Flink cluster. If no provider handles the `credentials` value, the query fails with the `No YDB credentials provider found` error. If there are several such providers, the query also fails.

### Secure Connection {#tls}

With the `'protocol' = 'grpcs'` option, the connector connects over TLS. The server certificate is verified against the JVM trusted certificates and the certificates built into the {{ ydb-short-name }} Java SDK. You cannot specify a custom certificate authority certificate in the connector options, so if the server certificate is issued by a custom certificate authority, add the certificate of this authority to the JVM truststore on the JobManager and TaskManager.

## Metrics {#metrics}

The connector registers metrics in the [Apache Flink metric system](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/). The metrics are available in the Apache Flink web UI and through the configured metric reporters.

### Source Metrics {#source-metrics}

Source metrics are in the `YdbTopicSourceReader` group of the operator metric group. The metrics of the `YdbTopicReader` subgroup are registered if the `properties.register.reader.metrics` option is not `false`.

| Metric | Type | Description |
| --- | --- | --- |
| `commitsSucceeded` | Counter | The number of checkpoints for which the connector sent or skipped commit requests without errors. This counter does not track server responses |
| `commitsFailed` | Counter | The number of checkpoints for which the connector failed to prepare or send commit requests. This counter does not track server responses |
| `topic.<topic>.partition.<partition>.currentOffset` | Gauge | The offset of the last partition message received by the source |
| `topic.<topic>.partition.<partition>.committedOffset` | Gauge | The partition position in the last checkpoint counted by `commitsSucceeded`. It may differ from the consumer position |
| `YdbTopicReader.receivedByteTotal` | Gauge | The amount of data in bytes received from the server |
| `YdbTopicReader.messagesInBuffer` | Gauge | The number of messages received from the server but not yet passed to the job |
| `YdbTopicReader.lastMessageReceivedTimestampMs` | Gauge | The time when the source last received messages, as Unix time in milliseconds |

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

The connector finds the partitioning strategy by class name. Topic preparation strategies, metadata service factories, and credentials providers are registered through the [ServiceLoader](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/util/ServiceLoader.html) mechanism: the JAR file with the implementation contains the `META-INF/services/<fully qualified interface name>` file with a list of implementation classes. The JAR file with the implementation is put into the `${FLINK_HOME}/lib` directory.

### Partitioning Strategy {#partitioner}

The `tech.ydb.flink.connector.topic.sink.partitioners.YdbTopicPartitioner` abstract class chooses the partition, producer ID, and message group for a sink subtask. In Flink SQL, the fully qualified name of the implementation class is specified in the `sink.partitioner` option; in the DataStream API, an instance of the class is passed to the `setPartitioner` method. Flink SQL requires a public no-argument constructor. You can override the following methods.

- `open(int parallelInstanceId, int parallelInstances, long[] partitions)`: called once when the subtask starts writing. The arguments are the subtask number, the number of subtasks, and the topic partition numbers;
- `partitionId()`: the partition number, or `null` if {{ ydb-short-name }} chooses the partition;
- `producerId()` and `groupId()`: the producer ID and the message group, or `null`. These methods must return the same value.

### Topic Preparation {#topic-prepare-strategy}

The `tech.ydb.flink.connector.topic.service.TopicPrepareStrategy` interface prepares the topic before writing: each sink subtask calls the `prepareTopic` method on startup. The `getName()` method returns the strategy name, by which the `topic-prepare-strategy` option selects the strategy. Built-in strategies:

- `noop` (default): does nothing, so the topic must exist;
- `ydb-autocreate`: if the topic does not exist, creates it with the default settings, that is, with one partition and no consumers. If the topic already exists, does nothing. If the topic description could not be obtained for another reason, for example, because of insufficient permissions, the job fails.

### Metadata Service {#metadata-service}

The `'dynamic' = 'true'` table option enables the mode in which the `topic` option sets a data stream ID rather than a topic path. One stream can correspond to topics in several {{ ydb-short-name }} installations, and the mapping is performed by the metadata service. The service is created by a factory that implements the `tech.ydb.flink.connector.topic.dynamic.metadata.YdbTopicMetadataServiceFactory` interface. The `getName()` method returns the factory name, by which the `metadata-service-name` option selects the factory. The connector has no ready-made implementation.
