#pragma once

// Single source of truth for all observability identifiers (metric names,
// metric attributes/labels, span names, span attribute keys, etc.).
//
// Anything user-visible in traces or metrics is intentionally a `constexpr`
// constant in this header so we don't accidentally diverge between the metric
// emitter and the test that asserts on the same name.

#include <string_view>

namespace NYdb::inline Dev::NObservability {

// SDK build-info chain versions. Bump these when the corresponding
// observability integration changes incompatibly.
inline constexpr std::string_view kTracingChainVersion = "0.1.0";
inline constexpr std::string_view kMetricsChainVersion = "0.2.0";

// ---------------------------------------------------------------------------
// OTel Semconv attribute keys shared between span attributes and metric labels.
// ---------------------------------------------------------------------------
namespace AttrKey {

inline constexpr std::string_view kDbSystemName         = "db.system.name";
inline constexpr std::string_view kDbNamespace          = "db.namespace";
inline constexpr std::string_view kDbOperationName      = "db.operation.name";
inline constexpr std::string_view kDbResponseStatusCode = "db.response.status_code";
inline constexpr std::string_view kServerAddress        = "server.address";
inline constexpr std::string_view kServerPort           = "server.port";

} // namespace AttrKey

// ---------------------------------------------------------------------------
// Tracing: instrumentation scope.
// ---------------------------------------------------------------------------
namespace Tracer {

inline constexpr std::string_view kSdkName = "ydb-cpp-sdk";

} // namespace Tracer

// ---------------------------------------------------------------------------
// Tracing: span names.
// ---------------------------------------------------------------------------
namespace SpanName {

inline constexpr std::string_view kRetryRoot    = "RunWithRetry";
inline constexpr std::string_view kRetryAttempt = "Try";

} // namespace SpanName

// ---------------------------------------------------------------------------
// Tracing: span attribute keys (and a few well-known values).
// Kept as plain strings (not enums) to mirror OTel Semconv exactly.
// ---------------------------------------------------------------------------
namespace SpanAttr {

using AttrKey::kDbSystemName;
using AttrKey::kDbNamespace;
using AttrKey::kDbOperationName;
using AttrKey::kDbResponseStatusCode;
using AttrKey::kServerAddress;
using AttrKey::kServerPort;

inline constexpr std::string_view kNetworkPeerAddress  = "network.peer.address";
inline constexpr std::string_view kNetworkPeerPort     = "network.peer.port";

inline constexpr std::string_view kErrorType           = "error.type";

inline constexpr std::string_view kExceptionType       = "exception.type";
inline constexpr std::string_view kExceptionMessage    = "exception.message";
inline constexpr std::string_view kExceptionStacktrace = "exception.stacktrace";

inline constexpr std::string_view kYdbClientApi        = "ydb.client.api";
inline constexpr std::string_view kYdbNodeId           = "ydb.node.id";
inline constexpr std::string_view kYdbNodeDc           = "ydb.node.dc";
inline constexpr std::string_view kYdbRetryCount       = "ydb.retry.count";
inline constexpr std::string_view kYdbRetryAttempt     = "ydb.retry.attempt";
inline constexpr std::string_view kYdbRetryBackoffMs   = "ydb.retry.backoff_ms";

} // namespace SpanAttr

namespace SpanEvent {

inline constexpr std::string_view kException = "exception";

} // namespace SpanEvent

namespace SpanValue {

// db.system.name value for YDB.
inline constexpr std::string_view kDbSystemYdb = "ydb";
// ydb.client.api fallback when the caller did not set a client type.
inline constexpr std::string_view kClientApiUnspecified = "Unspecified";

} // namespace SpanValue

// ---------------------------------------------------------------------------
// Metrics: instrumentation scope.
// ---------------------------------------------------------------------------
namespace Meter {

inline constexpr std::string_view kSdkName = "ydb-cpp-sdk";

} // namespace Meter

// ---------------------------------------------------------------------------
// Metrics: instrument names.
// ---------------------------------------------------------------------------
namespace MetricName {

// Operation-level instruments (per RPC attempt).
inline constexpr std::string_view kOperationDuration          = "ydb.client.operation.duration";
inline constexpr std::string_view kOperationFailed            = "ydb.client.operation.failed";

// Session-pool namespaces. The leaf names below are appended to one of these.
inline constexpr std::string_view kSessionPrefixQuery         = "ydb.query.session";
inline constexpr std::string_view kSessionPrefixTable         = "ydb.table.session";
inline constexpr std::string_view kSessionPrefixGeneric       = "ydb.session";

// Leaf names for session-pool metrics (combined as "<prefix>.<leaf>").
inline constexpr std::string_view kSessionLeafCount           = "count";
inline constexpr std::string_view kSessionLeafClosed          = "closed";
inline constexpr std::string_view kSessionLeafCreateTime      = "create_time";
inline constexpr std::string_view kSessionLeafPendingRequests = "pending_requests";
inline constexpr std::string_view kSessionLeafTimeouts        = "timeouts";
inline constexpr std::string_view kSessionLeafMin             = "min";
inline constexpr std::string_view kSessionLeafMax             = "max";

// Tag suffixes for the session-pool namespaces.
inline constexpr std::string_view kSessionTagPoolNameSuffix   = "pool.name";
inline constexpr std::string_view kSessionTagStateSuffix      = "state";

// Topic reader instruments.
inline constexpr std::string_view kTopicReaderReceivedMessages      = "ydb.topic.reader.received.messages";
inline constexpr std::string_view kTopicReaderDeliveredMessages     = "ydb.topic.reader.delivered.messages";
inline constexpr std::string_view kTopicReaderCommitQueued          = "ydb.topic.reader.commit.queued";
inline constexpr std::string_view kTopicReaderCommitAcknowledged    = "ydb.topic.reader.commit.acknowledged";
inline constexpr std::string_view kTopicReaderPartitionSessionCount = "ydb.topic.reader.partition_session.count";
inline constexpr std::string_view kTopicReaderCommitOffsetLagMax    = "ydb.topic.reader.commit_offset.lag.max";

inline constexpr std::string_view kTopicReaderLocalBufferMessages = "ydb.topic.reader.local_buffer.messages";
inline constexpr std::string_view kTopicReaderLocalBufferMessageAgeMax = "ydb.topic.reader.local_buffer.message_age.max";
inline constexpr std::string_view kTopicReaderCreditBalanceBytes = "ydb.topic.reader.credit_balance_bytes";

inline constexpr std::string_view kTopicReaderCompressionDuration = "ydb.topic.reader.compression.duration";
inline constexpr std::string_view kTopicReaderMessageProcessingDuration = "ydb.topic.reader.message.processing.duration";

inline constexpr std::string_view kTopicReaderReceivedBytes = "ydb.topic.reader.received.bytes";
inline constexpr std::string_view kTopicReaderSessionErrors = "ydb.topic.reader.session.errors";

// Topic writer instruments.
inline constexpr std::string_view kTopicWriterSendingMessages = "ydb.topic.writer.sending.messages";
inline constexpr std::string_view kTopicWriterSendingBytes    = "ydb.topic.writer.sending.bytes";
inline constexpr std::string_view kTopicWriterWrittenMessages = "ydb.topic.writer.written.messages";
inline constexpr std::string_view kTopicWriterSessionErrors   = "ydb.topic.writer.session.errors";
inline constexpr std::string_view kTopicWriterBufferUsedBytes    = "ydb.topic.writer.buffer.used.bytes";
inline constexpr std::string_view kTopicWriterBufferLimitBytes   = "ydb.topic.writer.buffer.limit.bytes";
inline constexpr std::string_view kTopicWriterBufferWaitDuration = "ydb.topic.writer.buffer.wait.duration";
inline constexpr std::string_view kTopicWriterMessageAckDuration = "ydb.topic.writer.message.ack.duration";
inline constexpr std::string_view kTopicWriterSendingOldestAge    = "ydb.topic.writer.sending.oldest_age";
inline constexpr std::string_view kTopicWriterCompressionDuration = "ydb.topic.writer.compression.duration";
inline constexpr std::string_view kTopicWriterMessageProcessingDuration = "ydb.topic.writer.message.processing.duration";

} // namespace MetricName

// ---------------------------------------------------------------------------
// Metrics: instrument descriptions.
// ---------------------------------------------------------------------------
namespace MetricDescription {

inline constexpr std::string_view kTopicReaderReceivedMessages =
    "The number of messages accepted by the SDK for an active partition session.";
inline constexpr std::string_view kTopicReaderDeliveredMessages =
    "The number of messages delivered by the SDK to application code.";
inline constexpr std::string_view kTopicReaderCommitQueued =
    "The number of messages in commit ranges accepted by the SDK.";
inline constexpr std::string_view kTopicReaderCommitAcknowledged =
    "The number of messages in commit ranges completed by successful acknowledgements.";
inline constexpr std::string_view kTopicReaderCommitOffsetLagMax =
    "Maximum current offset distance between a Topic commit request end and its acknowledged committed offset across active partition sessions.";
inline constexpr std::string_view kTopicReaderPartitionSessionCount =
    "Current number of partition sessions assigned to the reader, including sessions awaiting start confirmation or graceful release; terminal readers contribute zero.";

inline constexpr std::string_view kTopicReaderLocalBufferMessages =
    "Current number of logical messages across all topics owned by the Reader and not yet delivered to the application.";
inline constexpr std::string_view kTopicReaderLocalBufferMessageAgeMax =
    "Current age in seconds of the oldest logical message across all topics owned by the Reader and not yet delivered to the application.";
inline constexpr std::string_view kTopicReaderCreditBalanceBytes =
    "Reader-wide signed sum of requested bytes minus received bytes for active Topic read streams.";

inline constexpr std::string_view kTopicReaderCompressionDuration =
    "Elapsed seconds inside one Topic codec decompression call, excluding SDK queue wait and all work before and after the codec call.";
inline constexpr std::string_view kTopicReaderMessageProcessingDuration =
    "Seconds from SDK receipt to readiness for each prepared Topic message that required decompression.";

inline constexpr std::string_view kTopicReaderReceivedBytes =
    "The number of bytes reported by received Topic read responses.";
inline constexpr std::string_view kTopicReaderSessionErrors =
    "The number of Topic reader stream errors that lead to recovery or termination.";

inline constexpr std::string_view kTopicWriterSendingMessages = "Messages accepted by the Topic writer";
inline constexpr std::string_view kTopicWriterSendingBytes = "Uncompressed body bytes accepted by the Topic writer";
inline constexpr std::string_view kTopicWriterWrittenMessages = "Messages acknowledged by the Topic writer";
inline constexpr std::string_view kTopicWriterSessionErrors = "Topic writer session errors by recovery decision";
inline constexpr std::string_view kTopicWriterBufferUsedBytes = "Buffer budget bytes in use by the Topic writer";
inline constexpr std::string_view kTopicWriterBufferLimitBytes = "Buffer budget limit of the Topic writer";
inline constexpr std::string_view kTopicWriterBufferWaitDuration =
    "Time an admitted Topic writer message waited for buffer space";
inline constexpr std::string_view kTopicWriterMessageAckDuration =
    "Time from the first send of a Topic writer message to its acknowledgement";
inline constexpr std::string_view kTopicWriterSendingOldestAge =
    "Age of the oldest message accepted by the Topic writer and not yet acknowledged";
inline constexpr std::string_view kTopicWriterMessageProcessingDuration =
    "Seconds from Topic writer admission until the message's compressed block is ready to send or its codec call fails, for each message written with Write when the writer's codec is not RAW.";
inline constexpr std::string_view kTopicWriterCompressionDuration =
    "Seconds inside one Topic writer codec call, excluding compression executor queue wait.";

} // namespace MetricDescription

// ---------------------------------------------------------------------------
// Metrics: instrument units (UCUM / Semconv recommended forms).
// ---------------------------------------------------------------------------
namespace MetricUnit {

inline constexpr std::string_view kSeconds   = "s";
inline constexpr std::string_view kOperation = "{operation}";
inline constexpr std::string_view kRequest   = "{request}";
inline constexpr std::string_view kTimeout   = "{timeout}";
inline constexpr std::string_view kSession   = "{session}";
inline constexpr std::string_view kMessage   = "{message}";
inline constexpr std::string_view kOffset    = "{offset}";

inline constexpr std::string_view kBytes = "By";
inline constexpr std::string_view kError = "{error}";

} // namespace MetricUnit

// ---------------------------------------------------------------------------
// Metrics: shared label keys (same Semconv strings as SpanAttr / AttrKey).
// ---------------------------------------------------------------------------
namespace MetricLabel {

using AttrKey::kDbSystemName;
using AttrKey::kDbNamespace;
using AttrKey::kDbOperationName;
using AttrKey::kDbResponseStatusCode;
using AttrKey::kServerAddress;
using AttrKey::kServerPort;

// Topic metric labels.
inline constexpr std::string_view kEndpoint   = "endpoint";
inline constexpr std::string_view kDatabase   = "database";
inline constexpr std::string_view kTopic      = "topic";
inline constexpr std::string_view kConsumer   = "consumer";
inline constexpr std::string_view kReaderName = "reader.name";
inline constexpr std::string_view kWriterName = "writer.name";

inline constexpr std::string_view kCodec = "codec";
inline constexpr std::string_view kOutcome = "outcome";
using SpanAttr::kErrorType;

inline constexpr std::string_view kRetryDecision = "retry_decision";
inline constexpr std::string_view kStatusCode = "status_code";

} // namespace MetricLabel

// ---------------------------------------------------------------------------
// Metrics: shared label values / pool states.
// ---------------------------------------------------------------------------
namespace MetricValue {

// `db.system.name` value used by all SDK-emitted metrics.
inline constexpr std::string_view kDbSystemYdb = "ydb";

// Possible values for the `<prefix>.state` label on `<prefix>.count`.
inline constexpr std::string_view kSessionStateIdle = "idle";
inline constexpr std::string_view kSessionStateUsed = "used";

} // namespace MetricValue

} // namespace NYdb::inline Dev::NObservability
