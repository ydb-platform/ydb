* Added `TChangefeedDescription::WithPartitioningMode` to choose whether the topic of a changefeed is partitioned by a key hash or by primary key ranges of the table. `GetPartitioningMode` reports `KeyRange` for an existing changefeed that uses it.

## v3.32.0

* Fixed a deadlock when a Topic ACK handler releases the last producer reference. Write session event handlers and `WaitEvent` subscribers can now release the session during notification.

* Fixed an unnecessary copy of typed rows in `TTableClient::BulkUpsert` when retries are enabled and the rows use the arena supplied in `TBulkUpsertSettings`.

* Fixed `ExecuteQuery` losing the Arrow schema, record batches and truncation flag when combining result parts.

* Fixed a deadlock when a session wait timed out and its callback called `GetSession` on the same `TQueryClient`.

* Added `TExportToS3Settings::Region`, sent as the export's S3 signing region and filled from the export metadata.

* Fixed `TCmsClient::RemoveDatabase` reporting `Unknown database` after successfully removing the database used for the connection.

## v3.31.0

* Added `TWriteSessionSettings::WriterName`. Write sessions and producers with a non-empty writer name export `ydb.topic.writer.sending.messages`, `ydb.topic.writer.sending.bytes`, `ydb.topic.writer.written.messages` and `ydb.topic.writer.session.errors` through the driver's metric registry, labeled with `topic` and `writer.name`. `sending.bytes` counts uncompressed message bodies and is published only when the registry's counters implement `NMetrics::IDeltaCounter`. With a metric registry, a writer name must be unique among the registry's named writers that are not closed: a write session with invalid settings or a taken name closes with `BAD_REQUEST` and exports nothing, `CreateProducer` with a taken name throws `TContractViolation`, and the name is free again when the write session or producer is closed or destroyed. A producer counts its partition-inactive retries and its terminal stop in `session.errors`, not the retries of its internal sessions; federated write sessions export no writer metrics.

* Write sessions and producers with a non-empty writer name export `ydb.topic.writer.buffer.used.bytes`, `ydb.topic.writer.buffer.wait.duration` and, when the registry implements `NMetrics::IObservableGaugeRegistry`, the observable gauge `ydb.topic.writer.buffer.limit.bytes`, labeled with `topic` and `writer.name`. The limit is `MaxMemoryUsage` for a write session and half of it for a producer. `buffer.used.bytes` is the admission budget in use: 0 for an idle writer, and it can exceed the limit, because admission checks the budget before it adds the message. For a write session, a `buffer.wait.duration` sample runs from the first withheld continuation token to the next issued token and is recorded with the next admitted message; a withheld period that ends without a later write is not recorded. For a producer, the sample is the sum of the blocking `Write`'s backoff sleeps before admission. A write admitted without waiting records no sample. A closed writer takes its share of `buffer.used.bytes` back and stops reporting `buffer.limit.bytes`.

* Write sessions and producers with a non-empty writer name export `ydb.topic.writer.message.ack.duration` and, when the registry implements `NMetrics::IObservableGaugeRegistry`, the observable gauge `ydb.topic.writer.sending.oldest_age`, labeled with `topic` and `writer.name`. `message.ack.duration` is one sample per acknowledged message, in seconds from its first send to its acknowledgement; a retry or a reconnect does not restart it, and a message that the writer closes without an acknowledgement gives no sample. For a producer it runs from the first hand-off of the message to a partition session until the producer completes the message in write order. `sending.oldest_age` is the age in seconds of the oldest message the writer accepted and has not finished, unsent messages included, and 0 for an idle writer; a closed writer releases it.

* Write sessions with a non-empty writer name export `ydb.topic.writer.message.processing.duration` (one sample per message, from admission until its compressed block is ready to send) and `ydb.topic.writer.compression.duration` (one sample per codec call over a block) when the writer's codec is not RAW, in seconds, labeled with `topic`, `writer.name`, `codec` and `outcome`. A codec call that throws is recorded with `outcome=error` and `error.type=compression_error`, for the call and for each message of its block. Messages written with `WriteEncoded` are not measured, and producers do not export these histograms.

* Added two UpDownCounters and one ObservableGauge for named Topic readers: `ydb.topic.reader.local_buffer.messages`, `ydb.topic.reader.credit_balance_bytes` and `ydb.topic.reader.local_buffer.message_age.max`.

* Added `NMetrics::IObservableGaugeRegistry` and `NMetrics::IObservableGauge`. A metric registry that also implements `IObservableGaugeRegistry` gets the Topic Reader observable gauges `ydb.topic.reader.partition_session.count` and `ydb.topic.reader.commit_offset.lag.max` per topic. `ObservableGauge()` returns null when the registry cannot observe gauges, and the SDK does not ask it again; it throws on a transient failure, which the SDK retries. The OpenTelemetry plugin and the buffered registry implement the interface. The SDK observes points only for topics with active partition assignments; the OpenTelemetry plugin reports one 0 when such a series stops. With cumulative temporality opentelemetry-cpp 1.30.0 keeps exporting a stopped series (as 0) for the lifetime of the meter provider, so reader names or topics that change within a process add series up to the cardinality limit (2000 per gauge by default), beyond which the stopped series fold into one `otel.metric.overflow` point; delta temporality exports only current points.

* Added draft `NMaintenance::TMaintenanceClient` to list cluster nodes and manage maintenance tasks, including locks, drain and cordon actions.

* Added `TReadSessionEvent::TEndPartitionSessionEvent::GetChildPartitionKeyRanges()` to expose child key ranges after a split or merge.

* Added Topic reader histograms `ydb.topic.reader.compression.duration` and `ydb.topic.reader.message.processing.duration` in seconds, labelled with `codec`, `outcome` and, on failure, `error.type`, recorded for messages the reader decompresses (a codec other than RAW, `Decompress(true)`) and published when `TReadSessionSettings::ReaderName` is set and the driver has a metric registry.

* Fixed PersQueue dropping the `_write_mode` attribute when copying topic settings into `CreateTopic` and `AlterTopic` requests.

* Added database removal and resource discovery to `TCmsClient`. Create and alter settings now support storage changes, quotas, and idempotency keys, and database status reports resource issues.

* Added `TListEndpointsResult::GetSelfLocation()` to expose the location of the node that handled discovery.

* Added draft `TRunningState::GetIssues()`: warnings of a running replication, such as degraded schema sync.

* Added draft `TBridgeClient::SetBackupCredentials()` to install or rotate the S3 keys for a backup pile.

* Added draft `TTabletClient::RestartTablet()` and `TTabletClient::ExecuteTabletMiniKQL()` for tablet administration. With `DryRun(true)`, the server only compiles the MiniKQL program; it does not execute it or return a result.

* Fixed `TValueParser` losing the variant index and payload when opening an optional variant.

* The C++ SDK now reports `SkipChecksumValidation` in the S3 import response metadata when the server returns the setting as `true`. `SkipChecksumValidation(true)` also skips table checksum validation for S3 and filesystem imports.

## v3.30.0

* Added Topic reader counters `ydb.topic.reader.received.bytes` and `ydb.topic.reader.session.errors` for named readers, and `NMetrics::IDeltaCounter`, an `ICounter` whose `Add(delta)` is one operation for any delta. `received.bytes` is published only when the registry's counters implement `IDeltaCounter` (the OpenTelemetry plugin's do); with other registries the SDK requests that counter once and never increments it. `ICounter` is unchanged.

* Added `TReadSessionEvent::TDataReceivedEvent::GetLogicalMessagesCount()`: the number of logical messages in a data event. It equals `GetMessagesCount()` for decompressed messages and is the sum of the batch sizes when reading with `Decompress(false)`.

* Added Topic reader metrics `ydb.topic.reader.received.messages`, `ydb.topic.reader.delivered.messages`, `ydb.topic.reader.commit.queued` and `ydb.topic.reader.commit.acknowledged`, published when `TReadSessionSettings::ReaderName` is set and the driver has a metric registry. Non-empty reader names must be unique per metric registry until the owning read session is destroyed; a duplicate closes the new session with `BAD_REQUEST`.

* Added `TDriverConfig::SetGrpcChannelCloseTimeout()` to cancel discovery-routed RPCs after the SDK applies an address removal. The default `TDuration::Max()` disables cancellation. A canceled RPC returns `CLIENT_CANCELLED`, which ends even an idempotent `RetryOperation`.

* Added draft replication item checksum status and retained comparison history.

* Added `TSchemeEntry::Version`, the database schema version, set only for a database.

* Fixed the C++ SDK dropping literal defaults when copying table schemas.

* Added pile types, counts of backup members awaiting configuration, and virtual group provisioning details to the draft `TBridgeClient` results.

* Added `TOperationRequestSettings::Labels`/`AddLabel()`, sent as `operation_params.labels`; the server treats the `uid` label as an idempotency key for long-running operations.

* Endpoint discovery automatically long polls when the server returns a snapshot hash. The default deadline is one minute. After repeated poll failures, the SDK falls back to periodic refreshes and backs off before probing again.

* Fixed a Topic producer teardown deadlock after a terminal `DescribePartition` error.

* Fixed a Topic producer teardown deadlock after a terminal `StreamWrite` error.

## v3.28.0

* Fixed Topic producers to retry temporary overloads within the configured limits and reroute writes from inactive partitions.

* Fixed endpoint pessimization percentages so unhealthy endpoint pools trigger discovery correctly, including pools with more than 100 endpoints.

* Added draft `TTabletClient::ReassignTablets()` and `TReassignTabletsOperation`, with progress available through `TOperationClient::Get()`.

* Added `TOperation::HasMetadata()` to check whether operation metadata is available.

* Fixed node-startup config fetches omitting their seed-node marker when no requestor hosts are supplied.

* Added optional `ClientTimeout` and `Deadline` settings to `TOperationClient::Get()` without cancelling the server operation or changing defaults.

* Fixed driver shutdown blocking while closed Topic or PersQueue read sessions remain alive.

* Added support for tablet reassignment operation IDs.

## v3.27.0

* Fixed static login credentials failing permanently when the initial Login operation returns a transient service error.

* Added draft `TBridgeClient::Rollback()` to roll a cluster converted into a bridged one back to ordinary mode, and `TBridgeClient::GetRollbackStatus()` to show the progress of the rollback.

* Topic and PersQueue writers now schedule RAW and pre-encoded messages on the configured compression executor, reducing request construction on the caller thread.

* Added optional `TReplicationDescription::GetTransactions()` to report assigned global-consistency replication transactions and versions pending transaction-ID assignment.

* Added `TGetClusterStateSettings::IncludePileConnectivity()` and `TGetClusterStateResult::GetPileConnectivity()` for optional bridge static-node connectivity reports.
* Added `TGetClusterStateSettings::IncludeUnbridgedStatus()` and `TGetClusterStateResult::GetUnbridgedStatus()` to report node configuration when the cluster has no bridge state.

* Added `TUpdateClusterStateSettings::ExpectedGeneration()` to apply a bridge cluster state update only if the cluster state still has the given generation.
* Added draft bridge synchronization APIs for pile, database, and group diagnostics.

* Fixed Topic write-session path handling: paths starting with `/` remain absolute, and relative database names are left for server-side resolution.

* Added draft `TBridgeClient::SetDatabaseBridgeMode()` to atomically change a database's bridge mode. `TSetDatabaseBridgeModeSettings::RetainPileName()` selects the pile to retain when disabling bridge mode.

* Fixed PersQueue topic settings losing replication-consumer and consumer-offset-mirroring attributes when copied from DescribeTopic into CreateTopic or AlterTopic settings.

* Fixed Topic producer retries touching the producer after it was destroyed. Write sessions keep a snapshot of the retry policy and no longer read producer settings from the gRPC thread.

* Supported Topic read sessions counting replication control messages as data offsets, which could block commits after an offset gap.

* Fixed a Topic read session crash (Panic in `OnUserRetrievedEvent`) when an unrecoverable stream read error tore down the session while data events were still queued for delivery; the teardown now releases the accounting for undelivered events exactly once.

## v3.26.0

* Federated topic read sessions now follow federation membership. After the initial discovery, databases that join the federation are read and databases that leave it are dropped; partition sessions of a dropped database get `TPartitionSessionClosedEvent` with the `ConnectionLost` reason. A listed database that becomes unavailable keeps its subsession. The refresh period is `TFederatedTopicClientSettings::FederationDiscoveryInterval` (30 seconds by default).

* Fixed Query session shutdown racing with session pool return.

* Added `TConvertToBridgeSettings::SkipStoragePoolConversion()` to leave existing storage pools and their groups non-bridged when converting a cluster into a bridged one.

## v3.25.0

* Added recognition of Solomon volumes in Scheme API results and a draft `NKeyValue::TKeyValueClient::DropVolume()` method.

* Added `TExecuteQueryIterator::Cancel()` to explicitly cancel a query response stream, including a pending read.

* Added `TBridgeClient::RemovePile()` to remove a DISCONNECTED pile from a bridged cluster along with its data.

* Added `TBridgeClient::AddPile()` to add an INACTIVE pile to a bridged cluster, and `TGetClusterStateResult::GetPendingPileOperation()`.

* Added `TBridgeClient::ConvertToBridge()` to convert a non-bridged cluster into a bridged one with a single pile, and `TGetClusterStateResult::IsConversionInProgress()`.

* Fixed Topic and PersQueue write-session memory accounting to include queued data protobufs until transport completion.

* Fixed table and query sessions being reused after commit or rollback errors that require closing the session.

* Fixed async credentials acquisition for unary and streaming RPCs and Topic/PersQueue write sessions; the SDK now uses the token returned by `GetAuthInfoAsync()` without a second synchronous lookup.

* Fixed a thread leak in topic and PersQueue write sessions: asynchronous compression no longer keeps the client thread pool alive until process exit.

## v3.24.0

* Added `NValueHelpers::Embedding` to create FloatVector `Bytes` query parameters from numeric ranges.

* Topic and PersQueue writers now respect the driver's outbound gRPC message size limit when batching writes.

* Added a draft UDF client (`client/draft/ydb_udf.h`) with manifest-based uploads, separate module type/code kind, per-platform compile state and optional timestamps, and incremental `UploadModuleFromFile` on a dedicated I/O executor. Upload futures include the final gRPC status.

* Added an optional S3 object key prefix to TTL eviction settings for column tables.

* Added `TTopicClient::ResetOffset` / `TResetOffsetSettings` to rewind a consumer's committed offsets on all topic partitions.

* Added OIDC/OAuth authentication via `NOidc::CreateOidcProviderFactory`, supporting static access tokens, Client Credentials Grant, and Device Authorization Grant, with token refresh and interfaces for token caching and interactive sign-in.

* Added `Float16` and `BFloat16` vector index types.

## v3.23.0

* Added optional `TRetryOperationSettings::StopToken` for cooperative cancellation between retry attempts.

* Added `EQ_HEIGHT_HISTOGRAM` to `EMultiColumnStatisticsType`.

## v3.22.0

* Added `IWriteSession::Flush` to asynchronously wait until all previously accepted topic writes are acknowledged.

* Fixed query parameters with incomplete types being sent to the server; the parameter builder now reports the error locally.

* Added the initial process-wide SDK runtime infrastructure. Driver cancellation and callback accounting are now isolated per driver, without changing public APIs or resource-sharing behavior.

## v3.21.1

* Fix read session close deadlock in topic sdk.

## v3.21.0

* Fixed Query SDK `CreateSession` metrics being recorded when reusing a session from the pool.

* Added `TQueryClient::DeleteSession` to explicitly delete a query session by session id.

* Driver now supports async credentials initialisation: the first request is delayed until they are ready.

* Added a flag to support deferred session creation(when client timeout exceeded, the session is created in the backgroud)

* Added a distributed lock primitive based on the coordination service, which implements basic_lockable concept.

## v3.20.0

* Added automatic retries for unary methods of table and query clients(ExecuteQuery, ExecuteScript, BulkUpsert, ReadRows).

* Implemented native ranges(TRowRange) and iterators over both streaming query results and TResultSet.

## v3.19.0

* Added metric buffer for batched metric writes to reduce OpenTelemetry hot-path overhead.

* Added a helper to detect specific issue codes within a TStatus (including nested sub-issues) and introduces the CONSTRAINT_VIOLATION issue code constant, intended to make it easier for SDK users to detect primary key / unique index conflicts.

* Added `PartitionWriteSpeedMessagesPerSecond` and `PartitionWriteBurstMessages` to topic create/alter settings and corresponding getters in `TTopicDescription`.

## v3.18.0

* Fixed self thread join core dump in IAM credentials provider

* Fixed some data races in Producer (concurrent access to `PartitionsIndex`)

* Added interface for export of metrics and spans, supported plugin for OpenTelemetry

* Supported gRPC compression option on client side

## v3.17.0

* Added support of describe for scheme objects with type 'secret' via new TSecretClient

* Added support for METRICS_LEVEL for the CreateTable/AlterTable requests.

* Added support for the new alter table compact action in TableClient and compaction operation in OperationClient in SDK

## v3.16.0

* Added support for the new inverted index type: JSON, intended to speed up queries on Json or JsonDocument columns.

* Fixed partition session id conflict

* Fixed hanging in PQ read session

## v3.15.0

* EXPERIMENTAL! Added `IProducer` interface to the SDK. This interface is used to write messages to a topic.
  Each message can be associated with a partitioning key, which is used to determine the partition to which the message will be written.

* Added gRPC load balancing policy option for `TDriver`. Default policy: `round_robin`.

* Added index_population_mode support in ImportFs

* Fixed a race condition in topic read session

* Fixed a bug where TTableClient destructor could hang indefinitely

## v3.14.0

* EXPERIMENTAL! Added direct read option for topic read session

* Added GetEndpoint for driver config

* Supported more connection string variants

* Removed fulltext index layout

* Supported TCP_NODELAY option for grpc sockets

* Supported access levels in whoami

* EXPERIMENTAL! Supported keyed write session for topics

* Supported PartitionMaxInFlightBytes for topic read session

## v3.13.0

* Removed the `layout` field from `FulltextIndexSettings` and replaced it with separate index types in `TableIndexDescription`.
  `layout` was a preliminary version of API, actual YDB release 26-1 uses separate index types, so please note that creating
  full text indexes via gRPC won't work with previous versions of SDK.

* Fixed infinite connect in blocking write topic session

* EXPERIMENTAL! Supported fulltext index

* Added deadline propagation

* Supported Message Level Parallelism in topics

* Supported ExportToFs and ImportFromFs

* Fixed bug with keep alive interval

* Added GetDatabase for driver

* Supported encryption settings for ExportFs

* Supported include index data for export and import

* Supported API for assigning vectors to multiple clusters in vector index

* Supported exclude_regexps in export/import API
