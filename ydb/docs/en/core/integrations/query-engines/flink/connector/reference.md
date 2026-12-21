# Flink Connector {{ ydb-short-name }} Reference

This article describes the `ydb-topic` table options in Flink SQL, message metadata, reading and writing topics, authentication, metrics, and extension points of the connector.

## Table Options {#options}

Options are set in the `WITH` clause of the Flink SQL `CREATE TABLE` statement. One table can be used for both reading and writing: read options do not affect writing, and vice versa.

### Connection {#connection-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `connector` | String | None | Required. The `ydb-topic` value |
| `endpoint` | String | None | Required. The database [endpoint](../../../../concepts/connect.md#endpoint) in the `host:port` format, without the protocol and the database path, for example, `localhost:2136` |
| `database` | String | None | Required. The [database path](../../../../concepts/connect.md#database), for example, `/local` |
| `protocol` | Enum | `grpc` | The connection protocol: `grpc` without encryption or `grpcs` with TLS |
| `topic` | String | None | Required. The topic path relative to the database, for example, `orders` |
| `format` | String | None | Required. The Apache Flink [format](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) of the message body, for example, `json` or `raw`. Format options are set with the format prefix, for example, `json.ignore-parse-errors` |
| `credentials` | String | `default-oauth` | The authentication method. `default-oauth` takes the token from the `YDB_TOKEN` environment variable, `options-oauth` from the `token` option. Other values are handled by a custom credentials provider. For more information, see [Authentication](#authentication) |
| `token` | String | None | The token for the `options-oauth` method |

### Reading {#reading-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `consumer` | String | None | Required for reading. The name of the topic [consumer](../../../../concepts/datamodel/topic.md#consumer) |
| `scan.topic-partition-discovery.interval` | Duration | `5 min` | The interval for checking for new topic partitions. The value `0` disables the check |
| `scan.parallelism` | Integer | None | The source parallelism. By default, the job parallelism is used |
| `properties.reader.read-delay.ms` | Long | `-1` | The read delay in milliseconds from the message creation time. The value `-1` disables the delay. For more information, see [Delayed Reading](#read-delay) |
| `properties.reader.local-rate-limit` | Integer | None | The read rate limit for each source [subtask](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#sub-task), in messages per second. The value must be at least 1 |
| `properties.reader.global-rate-limit` | Integer | None | The read rate limit for all source subtasks together, in messages per second. The limit of one subtask equals the value divided by the source parallelism, but not less than 1 |
| `properties.reader.max-memory-usage` | Long | `25000000` | The limit on the amount of data in bytes that the reader has received from the server but the source has not processed yet. Compressed data is counted, so decompressed messages take more memory |
| `properties.reader.grpc-thread-limit` | Integer | Computed | The thread pool size of the {{ ydb-short-name }} client in each source subtask. By default, it is computed from the number of processors available to the JVM and the number of [TaskManager](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#flink-taskmanager) slots |
| `properties.register.reader.metrics` | Boolean | `true` | Register the metrics of the `YdbTopicReader` group. For more information, see [Source Metrics](#source-metrics) |

### Writing {#writing-options}

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `sink.partitioner` | String | `fixed` | The strategy for distributing messages across partitions: `fixed`, `round-robin`, `random-group`, or the fully qualified name of a class that extends `YdbTopicPartitioner`. For more information, see [Distribution Across Partitions](#partitioning) |
| `sink.parallelism` | Integer | None | The sink parallelism. By default, the job parallelism is used |
| `codec` | Enum | `gzip` | The message compression [codec](../../../../concepts/datamodel/topic.md#message-codec): `raw`, `gzip`, `lzop`, or `zstd`. The topic must support the selected codec; otherwise, the server terminates the write session with an error |
| `writer.max-send-buffer-memory-size` | Long | `20971520` | The maximum size of the send buffer in bytes. Both data waiting for compression and compressed messages not yet acknowledged by the server are counted |
| `writer.max-send-buffer-message-count` | Integer | `100000` | The maximum number of messages that the sink has passed for writing but the server has not acknowledged yet |
| `writer.rate-limit.bytes-per-second` | Long | None | The write rate limit for each sink subtask, in bytes per second. The size of messages before compression is counted. The limit applies if the value is greater than 0 |
| `topic-prepare-strategy` | String | `noop` | Topic preparation before writing: `noop` does nothing, and `ydb-autocreate` creates the topic if it does not exist. For more information, see [Topic Preparation](#topic-prepare-strategy) |
| `properties.writer.grpc-thread-limit` | Integer | Computed | The thread pool size of the {{ ydb-short-name }} client in each sink subtask. By default, it is computed from the number of processors available to the JVM |
| `properties.register.producer.metrics` | Boolean | `true` | Register the metrics of the `YdbTopicProducer` group. For more information, see [Sink Metrics](#sink-metrics) |

The connector passes options whose names start with `properties.` to the reader and the sink without the prefix: for example, `properties.reader.read-delay.ms` becomes the `reader.read-delay.ms` option. Apache Flink does not validate the names of such options, so an option with a typo in its name does not cause an error but is simply not applied.

## Message Metadata {#metadata}

Besides the body, a topic message contains system fields, such as the partition number, offset, and write time, and custom metadata: key-value pairs set by the sender. In Flink SQL, they are available as [metadata columns](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/create/#columns). A column is declared with the `METADATA` keyword. If the column name differs from the metadata key, the key is specified in the `METADATA FROM '<key>'` clause. The column type can differ from the key type if Apache Flink can explicitly cast one type to the other. The sets of keys for reading and writing differ. Declare read-only metadata columns with the `VIRTUAL` keyword: such columns do not take part in writing, and the table can be used as a sink. A table with the `headers` or `timestamp` columns is suitable only for writing, because these keys cannot be read. Examples are given in [Reading Message Metadata](examples.md#metadata) and [Building ODS from Raw Messages](examples.md#raw-to-ods).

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

Topic [partitions](../../../../concepts/datamodel/topic.md#partitioning) are distributed among the source [subtasks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#sub-task), that is, parallel instances of the operator. Each partition is read by one subtask, so its messages arrive in the job in the order they were written. If the source parallelism is greater than the number of partitions, the extra subtasks stay idle. The source checks for new partitions every five minutes; the interval is set by the `scan.topic-partition-discovery.interval` option. When a subtask receives a new partition, it recreates its read session. The new session starts from the positions committed to the consumer, so the job processes again the messages that the subtask received after the last commit.

### Read Positions {#offsets}

The [read position](../../../../concepts/datamodel/topic.md#consumer-offset) in a partition is the offset of the next message to read. For example, after processing the message at offset `42`, the position is `43`. The source commits positions to the consumer asynchronously after each [checkpoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) completes. You can use the committed position to estimate consumer lag.

If a commit fails, the job keeps running, and the source sends the current positions after the next checkpoint. If a position has not changed, the source skips the commit.

Every time the job starts, the source starts from the positions committed to the consumer. This also applies to recovery from a checkpoint or a [savepoint](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/): positions from the job state are not used, so reading does not go back to the moment the snapshot was taken. If there are no positions, the source starts from the earliest available message or from the time set by the `read_from` consumer option. The consumer options are described in [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md).

The connector has no option for setting the starting position. To read a topic from a different point, stop the job and move the consumer position with the [topic consumer offset commit](../../../../reference/ydb-cli/topic-consumer-offset-commit.md) command, or set the `consumer` option to a new consumer created with `read_from`.

### Delayed Reading {#read-delay}

The `properties.reader.read-delay.ms` option delays passing messages to the job. This is useful, for example, for reprocessing from a dead letter queue (DLQ). An example is given in [Reprocessing Messages from a DLQ](examples.md#read-delay).

## Writing to a Topic {#writing}

Each table row or stream element becomes a separate message. The message body is produced by the format from the `format` option, and the creation time and custom metadata are set by the columns described in [Metadata for Writing](#write-metadata).

### Delivery Guarantees {#delivery-guarantees}

The sink provides the at-least-once delivery guarantee: a checkpoint completes only after the server acknowledges all messages sent by the sink. After a failure, messages are not lost, but everything the sink sent after the last completed checkpoint can be written again. The guarantee applies only when checkpoints are enabled.

### Distribution Across Partitions {#partitioning}

The partition is chosen by the strategy from the `sink.partitioner` option. The choice is made once for a sink subtask when it starts writing, not for each message:

- `fixed` (the default): the subtask with number `i` writes to the partition at index `i mod N` in the list of topic partitions, where `N` is the number of partitions. If there are fewer than `N` subtasks, some partitions receive no messages;
- `round-robin`: {{ ydb-short-name }} chooses the partition for each write session. After reconnecting, a subtask can write to a different partition;
- `random-group`: when it starts writing, the subtask gets a random [producer ID](../../../../concepts/datamodel/topic.md#producer-id), which is also the message group, and {{ ydb-short-name }} binds it to one of the partitions. After a restart, the subtask gets a new ID and can write to a different partition;
- the fully qualified name of a custom class that extends `YdbTopicPartitioner`. For more information, see [Partitioning Strategy](#partitioner).

The `fixed` and `round-robin` strategies write without a producer ID, that is, in the [no-deduplication mode](../../../../concepts/datamodel/topic.md#no-dedup): the server does not order messages and does not discard duplicates. The `random-group` strategy creates a new producer ID each time a subtask starts.

## Authentication {#authentication}

In Flink SQL, the authentication method is set by the `credentials` option. In the DataStream API, the credentials provider is passed with the `setAuthProvider` method of the source and sink builders. Authentication methods in {{ ydb-short-name }} are described in [Authentication](../../../../security/authentication.md).

The `default-oauth` method is used by default: the connector takes the token from the `YDB_TOKEN` environment variable of the JobManager and TaskManager processes. Set the variable before starting the Apache Flink cluster, for example, export it in the terminal before running the `./bin/start-cluster.sh` command. If the variable is not set, the connector connects without a token, that is, anonymously. You can get a token for a {{ ydb-short-name }} CLI profile with the `auth get-token` command (see the [list of {{ ydb-short-name }} CLI commands](../../../../reference/ydb-cli/commands.md)). The connector reads the variable once when connecting, so for tokens with a limited lifetime, use a [custom credentials provider](#custom-auth). With the `options-oauth` method, the token is set by the `token` table option. This method is needed if tables of one job require different tokens, for example, when copying messages between databases.

## Metrics {#metrics}

The connector publishes metrics through the standard Apache Flink [metrics mechanism](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/). They are available in the web UI and through the configured reporters.

### Source Metrics {#source-metrics}

Source metrics are in the `YdbTopicSourceReader` group inside the operator group. The metrics of the `YdbTopicReader` subgroup are registered if the `properties.register.reader.metrics` option is not `false`.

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

The connector finds the partitioning strategy by class name. Topic preparation strategies, metadata service factories, and credentials providers are registered through the [ServiceLoader](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/util/ServiceLoader.html) mechanism: the implementation JAR contains the `META-INF/services/<fully qualified interface name>` file with a list of classes. Such a JAR is put into the `${FLINK_HOME}/lib` directory.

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

The `'dynamic' = 'true'` value enables the mode in which the `topic` option sets a data stream ID rather than a topic path. One stream can correspond to topics in several {{ ydb-short-name }} installations, and the mapping is performed by the metadata service. The service is created by a factory that implements the `tech.ydb.flink.connector.topic.dynamic.metadata.YdbTopicMetadataServiceFactory` interface. The `getName()` method returns the factory name, by which the `metadata-service-name` option selects the factory. The connector has no ready-made implementation.

### Credentials Provider {#custom-auth}

For other authentication methods, implement the `tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` interface:

- `supportsCredentials(String credentials)`: returns `true` if the provider handles the specified value of the `credentials` option;
- `init(String credentials, ReadableConfig options)`: receives the `credentials` value and the table options when the query is planned. The provider receives the options with the `properties.` prefix without the prefix;
- `get()`: returns the {{ ydb-short-name }} Java SDK `AuthRpcProvider` object, for example, `StaticCredentials` for authentication with a [login and password](../../../../security/authentication.md#static-credentials). The method is called on the JobManager and TaskManager, so the provider must be serializable.

The fully qualified class name of the provider is specified in the `META-INF/services/tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` file. After adding the JAR to the `${FLINK_HOME}/lib` directory, restart the Apache Flink cluster.
