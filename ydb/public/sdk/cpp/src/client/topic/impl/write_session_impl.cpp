#include "write_session_impl.h"

#include "deferred_publication_ack_tracker.h"
#include "topic_path.h"

#include <ydb/public/sdk/cpp/src/client/topic/common/log_lazy.h>
#include <ydb/public/sdk/cpp/src/client/topic/common/trace_lazy.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/common.h>

#include <library/cpp/string_utils/url/url.h>

#include <google/protobuf/util/time_util.h>

#include <util/generic/store_policy.h>
#include <util/generic/utility.h>
#include <util/generic/yexception.h>
#include <util/stream/buffer.h>
#include <util/generic/guid.h>

template <>
void Out<NYdb::NTopic::TTransactionId>(IOutputStream& s, const NYdb::NTopic::TTransactionId& v)
{
    s << "{" << v.SessionId << ", " << v.TxId << "}";
}

namespace NYdb::inline Dev::NTopic {

const TDuration UPDATE_TOKEN_PERIOD = TDuration::Hours(1);
// Error code from file ydb/public/api/protos/persqueue_error_codes_v1.proto
const uint64_t WRITE_ERROR_PARTITION_INACTIVE = 500029;

namespace {

using TTxId = std::pair<std::string_view, std::string_view>;

constexpr std::string_view MESSAGE_ATTRIBUTE_KEY = "__key";

std::optional<std::string> GetMessageKey(const std::vector<std::pair<std::string, std::string>>& messageMeta) {
    for (const auto& [key, value] : messageMeta) {
        if (key == MESSAGE_ATTRIBUTE_KEY) {
            return value;
        }
    }

    return std::nullopt;
}

bool ValidateWriteSessionSettings(const TWriteSessionSettings& settings, NYdb::NIssue::TIssues& issues) {
    if (!settings.BatchInnerCodec_.has_value()) {
        return true;
    }

    if (settings.Codec_ != ECodec::KAFKA_BATCH) {
        issues.AddIssue("BatchInnerCodec can be set only when Codec is KAFKA_BATCH.");
        return false;
    }

    const ECodec innerCodec = *settings.BatchInnerCodec_;
    if (innerCodec != ECodec::GZIP && innerCodec != ECodec::ZSTD) {
        issues.AddIssue("BatchInnerCodec supports only GZIP and ZSTD when Codec is KAFKA_BATCH.");
        return false;
    }

    return true;
}
using TTxIdOpt = std::optional<TTxId>;

TTxIdOpt GetTransactionId(const Ydb::Topic::StreamWriteMessage_WriteRequest& request)
{
    Y_ABORT_UNLESS(request.messages_size());

    if (!request.has_tx()) {
        return std::nullopt;
    }

    const Ydb::Topic::TransactionIdentity& tx = request.tx();
    return TTxId(tx.session(), tx.id());
}

void SetWriteContext(
    Ydb::Topic::StreamWriteMessage_WriteRequest& writeRequest,
    const TWriteContext& writeContext)
{
    if (auto* deferred = std::get_if<TDeferredPublication>(&writeContext)) {
        auto* proto = writeRequest.mutable_deferred_publish();
        proto->set_int_publication_id(deferred->IntPublicationId);
        if (deferred->ExtPublicationId) {
            proto->set_ext_publication_id(TStringType{*deferred->ExtPublicationId});
        }
        return;
    }

    if (auto* tx = std::get_if<TTransactionId>(&writeContext)) {
        writeRequest.mutable_tx()->set_id(tx->TxId);
        writeRequest.mutable_tx()->set_session(tx->SessionId);
    }
}

NYdb::NIssue::TIssues ValidateDeferredPublicationMessage(const TWriteMessage& message)
{
    if (!message.DeferredPublication_) {
        return {};
    }

    NYdb::NIssue::TIssues issues;
    if (message.GetTxPtr()) {
        issues.AddIssue("deferred_publish is incompatible with transaction");
    }
    if (message.DeferredPublication_->IntPublicationId == 0) {
        issues.AddIssue("int_publication_id must be greater than zero");
    }
    // On Write, ext_publication_id is informational for the server (omit, "" or any string).
    // Only enforce MaxExtPublicationIdLength so a huge value cannot DoS the request path.
    // BeginPublication separately requires a non-empty ext id as the client-chosen key.
    if (message.DeferredPublication_->ExtPublicationId
        && message.DeferredPublication_->ExtPublicationId->size()
            > TDeferredPublication::MaxExtPublicationIdLength)
    {
        issues.AddIssue("ext_publication_id is too long");
    }
    return issues;
}

TTxIdOpt GetTransactionId(const TWriteContext& writeContext)
{
    if (auto* tx = std::get_if<TTransactionId>(&writeContext)) {
        return TTxId(tx->SessionId, tx->TxId);
    }
    return std::nullopt;
}

bool DeferredPublishIdentityChanged(
    const Ydb::Topic::StreamWriteMessage_WriteRequest& writeRequest,
    const TWriteContext& messageContext)
{
    const auto* messageDeferred = std::get_if<TDeferredPublication>(&messageContext);
    if (!writeRequest.has_deferred_publish()) {
        return messageDeferred != nullptr;
    }
    if (!messageDeferred) {
        return true;
    }

    const auto& requestDeferred = writeRequest.deferred_publish();
    if (requestDeferred.int_publication_id() != messageDeferred->IntPublicationId) {
        return true;
    }

    const bool requestHasExt = requestDeferred.has_ext_publication_id();
    const bool messageHasExt = messageDeferred->ExtPublicationId.has_value();
    if (requestHasExt != messageHasExt) {
        return true;
    }
    return requestHasExt
        && requestDeferred.ext_publication_id() != *messageDeferred->ExtPublicationId;
}

std::optional<TTransactionId> MakeTransactionId(const TTransactionBase* tx)
{
    if (!tx) {
        return std::nullopt;
    }

    return TTransactionId{tx->GetSessionId(), tx->GetId()};
}

}

namespace NCompressionDetails {
    std::unique_ptr<IOutputStream> CreateCoder(ECodec codec, TBuffer& result, int quality);
}

namespace NCompressionDetails {
    std::unique_ptr<IOutputStream> CreateCoder(ECodec codec, TBuffer& result, int quality);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TWriteSessionImpl

struct TWriteSessionImpl::TPendingWrites {
    decltype(Txs) Transactions;
    decltype(WrittenInDeferred) Deferred;
    decltype(OriginalMessagesToSend) Queued;
    decltype(SentOriginalMessages) Sent;

    NYdbGrpc::IQueueClientContextPtr Describe, Connect, Timeout, Delay, Client;
    IProcessor::TPtr Processor;

    void CancelTransport();
    void Cancel();
};

struct TWriteSessionImpl::TCloseNotification {
    std::shared_ptr<TWriteSessionEventsQueue> Queue;
    NThreading::TPromise<uint64_t> InitSeqNo;
    TSessionClosedEvent Event;
    TWaiter Waiter;
    TPendingWrites Pending;
    std::optional<uint64_t> InitialSeqNo;

    void Deliver() {
        // Cancellation subscribers can wait on this very waiter or destroy the session.
        Pending.CancelTransport();
        Waiter.Signal();
        // An init response can have claimed success but not yet run its action.
        if (InitialSeqNo) {
            InitSeqNo.TrySetValue(*InitialSeqNo);
        } else {
            InitSeqNo.SetException("session closed");
        }
        Pending.Cancel();
        Queue->NotifyClosed(Event);
    }
};

TWriteSessionImpl::TWriteSessionImpl(
        const TWriteSessionSettings& settings,
         std::shared_ptr<TTopicClient::TImpl> client,
         std::shared_ptr<TGRpcConnectionsImpl> connections,
         TDbDriverStatePtr dbDriverState,
         bool closeOnInactivePartition)
    : Settings(settings)
    , CloseOnInactivePartition(closeOnInactivePartition)
    , Client(std::move(client))
    , Connections(std::move(connections))
    , DbDriverState(std::move(dbDriverState))
    , MaxBlockMessageCount(Settings.BatchFlushMessageCount_)
    , InitSeqNoPromise(NThreading::NewPromise<uint64_t>())
    , WakeupInterval(
            Settings.BatchFlushInterval_ != TDuration::Zero() ?
                std::min(Settings.BatchFlushInterval_ / 5, TDuration::MilliSeconds(100))
                :
                TDuration::MilliSeconds(100)
    )
{
    if (!Settings.RetryPolicy_) {
        Settings.RetryPolicy_ = IRetryPolicy::GetDefaultPolicy();
    }
    if (Settings.Counters_.has_value()) {
        Counters = *Settings.Counters_;
    } else {
        Counters = MakeIntrusive<TWriterCounters>(new ::NMonitoring::TDynamicCounters());
    }
}

void TWriteSessionImpl::Start(const TDuration& delay) {
    Y_ABORT_UNLESS(SelfContext);

    if (!EventsQueue) {
        // The pin owns SDK state; RunHandler admits and drains actual invocations,
        // not executor submissions, without holding the context borrow in user code.
#define WRAP_HANDLER(type, handler, ...)                                                                    \
        if (auto h = Settings.EventHandlers_.handler##_) {                                                  \
            Settings.EventHandlers_.handler([ctx = SelfContext, h = std::move(h)](__VA_ARGS__ type& ev){    \
                if (auto self = ctx->Pin()) {                                                               \
                    self->EventsQueue->RunHandler([&] { h(ev); });                                              \
                }                                                                                           \
            });                                                                                             \
        }
        WRAP_HANDLER(TWriteSessionEvent::TAcksEvent, AcksHandler);
        WRAP_HANDLER(TWriteSessionEvent::TReadyToAcceptEvent, ReadyToAcceptHandler);
        WRAP_HANDLER(TSessionClosedEvent, SessionClosedHandler, const);
        WRAP_HANDLER(TWriteSessionEvent::TEvent, CommonHandler);
#undef WRAP_HANDLER

        EventsQueue = std::make_shared<TWriteSessionEventsQueue>(Settings);
    }

    if (!Started) {
        NYdb::NIssue::TIssues issues;
        if (!ValidateWriteSessionSettings(Settings, issues)) {
            WithActions([&](TActions& actions) {
                CloseImpl(actions, EStatus::BAD_REQUEST,
                    MakeIssueWithSubIssues("Invalid write session settings", issues));
            });
            return;
        }

        WithActions([&](TActions& actions) { HandleWakeUpImpl(actions); });
        InitWriter();
    }
    bool connectDirect = false;
    WithActions([&](TActions& actions) {
        ++ConnectionAttemptsDone;
        Started = true;
        if (Settings.DirectWriteToPartition_ && (Settings.PartitionId_.has_value() || DirectWriteToPartitionId.has_value())) {
            PreferredPartitionLocation = {};
            connectDirect = true;
            ConnectToPreferredPartitionLocation(actions, delay);
        }
    });
    if (!connectDirect) {
        Connect(delay);
    }
}

bool IsInactivePartitionError(EStatus status, const NIssue::TIssues& issues) {
    if (status != EStatus::OVERLOADED) {
        return false;
    }

    const std::function<bool(const NIssue::TIssue&, uint16_t)> keepLooking =
        [](const NIssue::TIssue& issue, uint16_t) {
            return issue.GetCode() != WRITE_ERROR_PARTITION_INACTIVE;
        };
    for (const auto& issue : issues) {
        if (!NIssue::WalkThroughIssues(issue, false, keepLooking)) {
            return true;
        }
    }
    return false;
}

// Returns true if we need to switch to another DirectWriteToPartitionId.
bool NeedToSwitchPartition(const TPlainStatus& status) {
    switch (status.Status) {
    // Server statuses:
    case EStatus::OVERLOADED:
        // In general OVERLOADED is temporary, but it's also returned on partition split/merge,
        // in which case we need to switch to another partition.
        for (auto const& issue : status.Issues) {
            if (issue.IssueCode == WRITE_ERROR_PARTITION_INACTIVE) {
                return true;
            }
        }
    case EStatus::UNAUTHORIZED:
    case EStatus::SUCCESS:
    case EStatus::UNAVAILABLE:
    case EStatus::SESSION_EXPIRED:
    case EStatus::CANCELLED:
    case EStatus::UNDETERMINED:
    case EStatus::SESSION_BUSY:
    case EStatus::TIMEOUT:

    // Client statuses:
    case EStatus::TRANSPORT_UNAVAILABLE:
    case EStatus::CLIENT_RESOURCE_EXHAUSTED:
    case EStatus::CLIENT_DEADLINE_EXCEEDED:
    case EStatus::CLIENT_INTERNAL_ERROR:
    case EStatus::CLIENT_OUT_OF_RANGE:
    case EStatus::CLIENT_LIMITS_REACHED:
    case EStatus::CLIENT_DISCOVERY_FAILED:
        return false;
    default:
        return true;
    }
}

TWriteSessionImpl::THandleResult TWriteSessionImpl::RestartImpl(const TPlainStatus& status) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    TRACE_LAZY(DbDriverState->Log, "Error",
        TRACE_KV("status", status.Status));

    THandleResult result;
    if (Aborting.load()) {
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session is aborting and will not restart");
        return result;
    }
    const bool writeOverloaded = CloseOnInactivePartition && status.Status == EStatus::OVERLOADED &&
        SessionEstablished && !SentOriginalMessages.empty();
    SessionEstablished = false;

    // Keep DirectWriteToPartitionId value on temporary errors.
    if (DirectWriteToPartitionId.has_value() && NeedToSwitchPartition(status)) {
        TRACE_LAZY(DbDriverState->Log, "ClearDirectWriteToPartitionId");
        DirectWriteToPartitionId.reset();
        // We need to clear PreferredPartitionLocation here, because in Start,
        // with both Settings.PartitionId_ and DirectWriteToPartitionId undefined,
        // Connect is called, and PreferredPartitionLocation is used there to fill in the reqSettings.
        PreferredPartitionLocation = {};
    }

    TMaybe<TDuration> nextDelay;
    // Close a producer's direct session so the producer can refresh its partition routing.
    if (!CloseOnInactivePartition || !IsInactivePartitionError(status.Status, status.Issues)) {
        if (!RetryState) {
            RetryState = Settings.RetryPolicy_->CreateRetryState();
        }
        nextDelay = RetryState->GetNextRetryDelay(status.Status);
    }

    if (nextDelay) {
        KeepRetryStateUntilAck = KeepRetryStateUntilAck || writeOverloaded;
        result.StartDelay = *nextDelay;
        result.DoRestart = true;
        LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Got error. " << status.ToDebugString());
        LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Write session will restart in " << result.StartDelay);
        ResetForRetryImpl();
    } else {
        LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl() << "Got error. " << status.ToDebugString());
        LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl() << "Write session will not restart after a fatal error");
        result.DoStop = true;
    }
    return result;
}

std::string FullTopicPath(const std::string& dbPath, std::string_view topic) {
    if (!dbPath.starts_with('/') || topic.starts_with('/')) {
        return std::string(topic);
    }
    std::string full;
    full.reserve(dbPath.size() + 1 + topic.size());
    full.append(dbPath);
    if (!full.ends_with('/')) {
        full.push_back('/');
    }
    full.append(topic);
    return full;
}

void TWriteSessionImpl::ConnectToPreferredPartitionLocation(TActions& actions, const TDuration& delay)
{
    Y_ABORT_UNLESS(Lock.IsLocked());
    Y_ABORT_UNLESS(Settings.DirectWriteToPartition_ && (Settings.PartitionId_.has_value() || DirectWriteToPartitionId.has_value()));

    if (Aborting.load()) {
        return;
    }

    auto partition_id = Settings.PartitionId_.has_value() ? *Settings.PartitionId_ : *DirectWriteToPartitionId;

    LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Get partition location async, partition " << partition_id << ", delay " << delay );

    NYdbGrpc::IQueueClientContextPtr prevDescribePartitionContext;
    NYdbGrpc::IQueueClientContextPtr describePartitionContext = Client->CreateContext();

    if (!describePartitionContext) {
        CloseOnDriverStopImpl(actions);
        return;
    }

    ++ConnectionGeneration;

    prevDescribePartitionContext = std::exchange(DescribePartitionContext, describePartitionContext);
    Y_ASSERT(DescribePartitionContext);
    actions.emplace_back([ctx = std::move(prevDescribePartitionContext)]() mutable { Cancel(ctx); });

    Ydb::Topic::DescribePartitionRequest request;
    // Currently, the whole topic path needs to be sent in the DescribePartitionRequest.
    request.set_path(FullTopicPath(DbDriverState->Database, Settings.Path_));
    request.set_partition_id(partition_id);
    request.set_include_location(true);

    TRACE_LAZY(DbDriverState->Log, "DescribePartitionRequest",
        TRACE_KV("path", request.path()),
        TRACE_KV("partition_id", request.partition_id()));

    auto extractor = [cbContext = SelfContext, context = describePartitionContext](Ydb::Topic::DescribePartitionResponse* response, TPlainStatus status) mutable {
        Ydb::Topic::DescribePartitionResult result;
        if (response)
            response->operation().result().UnpackTo(&result);

        TStatus st = status.Status == EStatus::SUCCESS ? MakeErrorFromProto(response->operation()) : std::move(status);
        if (auto self = cbContext->Pin()) {
            self->OnDescribePartition(st, result, context);
        }
    };

    auto callback = [req = std::move(request), extr = std::move(extractor),
                     connections = std::shared_ptr<TGRpcConnectionsImpl>(Connections), dbState = DbDriverState,
                     context = describePartitionContext, prefix = std::string(LogPrefixImpl()),
                     partId = partition_id]() mutable {
        LOG_LAZY(dbState->Log, TLOG_DEBUG, prefix + " Getting partition location, partition " + ToString(partId));
        connections->Run<Ydb::Topic::V1::TopicService, Ydb::Topic::DescribePartitionRequest, Ydb::Topic::DescribePartitionResponse>(
            std::move(req),
            std::move(extr),
            &Ydb::Topic::V1::TopicService::Stub::AsyncDescribePartition,
            dbState,
            {},
            context);
    };

    actions.emplace_back([connections = Connections, callback = std::move(callback), delay]() mutable {
        connections->ScheduleDelayedTask(std::move(callback), TDeadline::SafeDurationCast(delay));
    });
}

void TWriteSessionImpl::OnDescribePartition(
    const TStatus& status, const Ydb::Topic::DescribePartitionResult& proto,
    const NYdbGrpc::IQueueClientContextPtr& describePartitionContext) {
    const Ydb::Topic::DescribeTopicResult_PartitionInfo& partition = proto.partition();
    THandleResult handleResult;
    std::optional<TEndpointKey> preferredEndpoint;

    with_lock(Lock) {
        LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Got PartitionLocation response. Status " << status.GetStatus() << ", proto:\n" << proto.DebugString());

        if (DescribePartitionContext == describePartitionContext) {
            DescribePartitionContext = nullptr;
        } else {
            return;
        }

        TRACE_LAZY(DbDriverState->Log, "DescribePartitionResponse",
            TRACE_KV("partition_id", partition.partition_id()),
            TRACE_KV("active", partition.active()),
            TRACE_KV("pl_node_id", partition.partition_location().node_id()),
            TRACE_KV("pl_generation", partition.partition_location().generation()));
        std::optional<TPlainStatus> error;
        if (!status.IsSuccess()) {
            if (status.GetStatus() == EStatus::CLIENT_CALL_UNIMPLEMENTED) {
                Settings.DirectWriteToPartition_ = false;
                error.emplace(EStatus::UNAVAILABLE,
                    MakeIssueWithSubIssues("The server does not support direct write, fallback to in-direct write", status.GetIssues()));
            } else {
                error.emplace(status.GetStatus(), MakeIssueWithSubIssues("Failed to get partition location", status.GetIssues()));
            }
        } else if ((Settings.PartitionId_ && partition.partition_id() != *Settings.PartitionId_) ||
                   !partition.has_partition_location() || partition.partition_location().node_id() == 0 ||
                   partition.partition_location().generation() == 0) {
            error.emplace(EStatus::INTERNAL_ERROR, "Wrong partition location");
        } else {
            preferredEndpoint = GetPreferredEndpointImpl(partition.partition_id(), partition.partition_location().node_id());
            if (preferredEndpoint) {
                PreferredPartitionLocation = {*preferredEndpoint, partition.partition_location().generation()};
            } else {
                error.emplace(EStatus::UNAVAILABLE, "Partition preferred endpoint is not found");
            }
        }
        if (error) {
            (*Counters->Errors)++;
            handleResult = RestartImpl(*error);
            if (handleResult.DoStop) {
                handleResult.Close = PrepareCloseImpl(TSessionClosedEvent(error->Status, std::move(error->Issues)));
            }
        }
    }

    if (!preferredEndpoint) {
        ProcessHandleResult(handleResult);
        return;
    }

    TRACE_LAZY(DbDriverState->Log, "PreferredPartitionLocation",
        TRACE_KV("Endpoint", preferredEndpoint->Endpoint),
        TRACE_KV("NodeId", preferredEndpoint->NodeId),
        TRACE_KV("Generation", partition.partition_location().generation()));

    Connect(TDuration::Zero());
}

std::optional<TEndpointKey> TWriteSessionImpl::GetPreferredEndpointImpl(ui32 partitionId, uint64_t partitionNodeId) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    TEndpointKey preferredEndpoint{"", partitionNodeId};

    bool nodeIsKnown = (bool)DbDriverState->EndpointPool.GetEndpoint(preferredEndpoint, true);
    if (nodeIsKnown)
    {
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "GetPreferredEndpoint: partitionId " << partitionId << ", partitionNodeId " << partitionNodeId << " exists in the endpoint pool.");
        return preferredEndpoint;
    }
    else
    {
        LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl() << "GetPreferredEndpoint: partitionId " << partitionId << ", nodeId " << partitionNodeId << " does not exist in the endpoint pool.");
        DbDriverState->RefreshDiscovery();
        return {};
    }
}

std::string GenerateProducerId() {
    return CreateGuidAsString();
}

void TWriteSessionImpl::InitWriter() { // No Lock, very initial start - no race yet as well.
    if (!Settings.DeduplicationEnabled_.has_value()) {
        // Deduplication settings not provided - will enable deduplication if ProducerId or MessageGroupId is provided.
        Settings.DeduplicationEnabled_ = !Settings.ProducerId_.empty() || !Settings.MessageGroupId_.empty();
    } else if (*Settings.DeduplicationEnabled_) {
        // Deduplication explicitly enabled.

        // If both are provided, will validate they are equal in the check below.
        if (Settings.ProducerId_.empty()) {
            if (Settings.MessageGroupId_.empty()) {
                // Both ProducerId and MessageGroupId are empty, will generate random string and use it
                Settings.MessageGroupId(GenerateProducerId());
            }
            // MessageGroupId is non-empty (either provided by user of generated above) and ProducerId is empty, copy value there.
            Settings.ProducerId(Settings.MessageGroupId_);
        } else if (Settings.MessageGroupId_.empty()) {
            // MessageGroupId is empty, copy ProducerId value.
            Settings.MessageGroupId(Settings.ProducerId_);
        }
    } else {
        // Deduplication explicitly disabled, ProducerId & MessageGroupId must be empty.
        if (!Settings.ProducerId_.empty() || !Settings.MessageGroupId_.empty()) {
            std::lock_guard guard(Lock);
            LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl()
                    << "ProducerId or MessageGroupId is not empty when deduplication is switched off");
            ThrowFatalError("Explicitly disabled deduplication conflicts with non-empty ProducerId or MessageGroupId");
        }
    }
    if (!Settings.ProducerId_.empty() && !Settings.MessageGroupId_.empty() && Settings.ProducerId_ != Settings.MessageGroupId_) {
            std::lock_guard guard(Lock);
            LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl()
                    << "ProducerId and MessageGroupId mismatch");
            ThrowFatalError("ProducerId != MessageGroupId scenario is currently not supported");
    }
    CompressionExecutor = Settings.CompressionExecutor_;

    Settings.CompressionExecutor_->Start();
    Settings.EventHandlers_.HandlersExecutor_->Start();
}

// Client method
NThreading::TFuture<uint64_t> TWriteSessionImpl::GetInitSeqNo() {
    std::lock_guard guard(Lock);
    if (!Settings.DeduplicationEnabled_.value_or(true)) {
        LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl() << "GetInitSeqNo called with deduplication disabled");
        ThrowFatalError("Cannot call GetInitSeqNo when deduplication is disabled");
    }
    if (Settings.ValidateSeqNo_) {
        if (AutoSeqNoMode.has_value() && *AutoSeqNoMode) {
            LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl() << "Cannot call GetInitSeqNo in Auto SeqNo mode");
            ThrowFatalError("Cannot call GetInitSeqNo in Auto SeqNo mode");
        } else {
            AutoSeqNoMode = false;
        }
    }
    return InitSeqNoPromise.GetFuture();
}

std::string DebugString(const TWriteSessionEvent::TEvent& event) {
    return std::visit([](const auto& ev) { return ev.DebugString(); }, event);
}

// Client method
std::optional<TWriteSessionEvent::TEvent> TWriteSessionImpl::GetEvent(bool block) {
    return EventsQueue->GetEvent(block);
}

// Client method
std::vector<TWriteSessionEvent::TEvent> TWriteSessionImpl::GetEvents(bool block, std::optional<size_t> maxEventsCount) {
    return EventsQueue->GetEvents(block, maxEventsCount);
}

uint64_t TWriteSessionImpl::GetIdImpl(uint64_t seqNo) {
    Y_ABORT_UNLESS(AutoSeqNoMode.has_value());
    Y_ABORT_UNLESS(!*AutoSeqNoMode || InitSeqNo.has_value() && seqNo > *InitSeqNo);
    return *AutoSeqNoMode ? seqNo - *InitSeqNo : seqNo;
}

uint64_t TWriteSessionImpl::GetSeqNoImpl(uint64_t id) {
    Y_ABORT_UNLESS(AutoSeqNoMode.has_value());
    Y_ABORT_UNLESS(InitSeqNo.has_value());
    return *AutoSeqNoMode ? id + *InitSeqNo : id;

}

uint64_t TWriteSessionImpl::GetNextIdImpl(const std::optional<uint64_t>& seqNo) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    uint64_t id = ++NextId;
    if (!AutoSeqNoMode.has_value()) {
        AutoSeqNoMode = !seqNo.has_value();
    }
    if (seqNo.has_value()) {
        if (!Settings.DeduplicationEnabled_.value_or(true)) {
            LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl() << "SeqNo is provided on write when deduplication is disabled");
            ThrowFatalError("Cannot provide SeqNo on Write() when deduplication is disabled");
        }
        if (*AutoSeqNoMode) {
            LOG_LAZY(DbDriverState->Log,
                TLOG_ERR,
                LogPrefixImpl() << "Cannot call write() with defined SeqNo on WriteSession running in auto-seqNo mode"
            );
            ThrowFatalError(
                "Cannot call write() with defined SeqNo on WriteSession running in auto-seqNo mode"
            );
        } else {
            id = *seqNo;
        }
    } else if (!(*AutoSeqNoMode)) {
        LOG_LAZY(DbDriverState->Log,
            TLOG_ERR,
            LogPrefixImpl() << "Cannot call write() without defined SeqNo on WriteSession running in manual-seqNo mode"
        );
        ThrowFatalError(
            "Cannot call write() without defined SeqNo on WriteSession running in manual-seqNo mode"
        );
    }
    return id;
}

void TWriteSessionImpl::ProcessHandleResult(THandleResult& result) {
    if (result.DoRestart) {
        Start(result.StartDelay);
    } else if (auto notification = std::move(result.Close)) {
        notification->Deliver();
    }
}

NThreading::TFuture<void> TWriteSessionImpl::WaitEvent() {
    return EventsQueue->WaitEvent();
}

NThreading::TFuture<bool> TWriteSessionImpl::Flush() {
    NThreading::TFuture<bool> result;
    WithActions([&](TActions& actions) {
        if (Aborting) {
            result = NThreading::MakeFuture(false);
            return;
        }
        if (!CurrentBatch.Empty()) {
            WriteBatchImpl(actions);
        }
        TOriginalMessage* message = nullptr;
        if (!OriginalMessagesToSend.empty()) {
            message = &OriginalMessagesToSend.back();
        } else if (!SentOriginalMessages.empty()) {
            message = &SentOriginalMessages.back();
        }
        if (message) {
            if (!message->FlushPromise.Initialized()) {
                message->FlushPromise = NThreading::NewPromise<bool>();
            }
            result = message->FlushPromise.GetFuture();
        } else {
            result = NThreading::MakeFuture(!Aborting.load());
        }
    });
    PostSendTask();
    return result;
}

void TWriteSessionImpl::OnTxWriteImpl(TTransactionBase& tx, const TTransactionId& txId, ui64 seqNo) {
    Y_ABORT_UNLESS(Lock.IsLocked());
    auto txInfo = GetOrCreateTxInfo(txId);
    {
        std::lock_guard guard(txInfo->Lock);
        if (txInfo->CommitCalled && txInfo->WriteCount == txInfo->AckCount) {
            ythrow TContractViolation("Changes are no longer accepted");
        }
        ++txInfo->WriteCount;
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG,
                 LogPrefixImpl() << "OnWrite: seqNo=" << seqNo << ", txId=" << txId << ", WriteCount=" << txInfo->WriteCount << ", AckCount=" << txInfo->AckCount);
        if (txInfo->Subscribed) {
            return;
        }
        txInfo->AllAcksReceived = NThreading::NewPromise<TStatus>();
    }

    // Reserve this write before exposing the callback. Even inline registration
    // can only return the pending future: this write cannot yet be acknowledged.
    auto callback = [ctx = SelfContext, txId, txInfo] {
        bool complete;
        {
            std::lock_guard guard(txInfo->Lock);
            Y_ABORT_UNLESS(!txInfo->CommitCalled);
            txInfo->CommitCalled = true;
            complete = txInfo->WriteCount == txInfo->AckCount;
        }
        if (complete) {
            if (auto self = ctx->Pin()) {
                self->DeleteTx(txId);
            }
            txInfo->AllAcksReceived.SetValue(MakeCommitTransactionSuccess());
        }
        return txInfo->AllAcksReceived.GetFuture();
    };
    try {
        tx.AddPrecommitCallback(std::move(callback));
    } catch (...) {
        Txs.erase(txId);
        throw;
    }
    txInfo->Subscribed = true; // guarded by the writer lock
}

void TWriteSessionImpl::TrySignalAllAcksReceived(TActions& actions, ui64 seqNo)
{
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (auto deferredIt = WrittenInDeferred.find(seqNo); deferredIt != WrittenInDeferred.end()) {
        auto& deferred = deferredIt->second;
        ui64 writeCount = 0;
        ui64 ackCount = 0;
        if (deferred.AckState) {
            NThreading::TPromise<TStatus> completion;
            std::tie(writeCount, ackCount) = deferred.AckState->PrepareAck(completion);
            if (completion.Initialized()) {
                actions.emplace_back([completion]() mutable { completion.TrySetValue(MakeCommitTransactionSuccess()); });
            }
        }
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG,
                 MakeOnAckDeferredLogMessage(seqNo, deferred, writeCount, ackCount));
        Y_ABORT_UNLESS(deferred.UnackedCount > 0);
        if (--deferred.UnackedCount == 0) {
            WrittenInDeferred.erase(deferredIt);
        }
        return;
    }

    auto p = WrittenInTx.find(seqNo);
    if (p == WrittenInTx.end()) {
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG,
                 MakeOnAckPlainLogMessage(seqNo));
        return;
    }

    const TTransactionId& txId = p->second;
    TTransactionInfoPtr txInfo = GetOrCreateTxInfo(txId);

    with_lock(txInfo->Lock) {
        ++txInfo->AckCount;

        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG,
                 MakeOnAckTxLogMessage(seqNo, txId, txInfo->WriteCount, txInfo->AckCount));

        if (txInfo->CommitCalled && (txInfo->WriteCount == txInfo->AckCount)) {
            Txs.erase(txId);
            actions.emplace_back([txInfo] { txInfo->AllAcksReceived.SetValue(MakeCommitTransactionSuccess()); });
        }
    }
}

auto TWriteSessionImpl::GetOrCreateTxInfo(const TTransactionId& txId) -> TTransactionInfoPtr
{
    auto p = Txs.find(txId);
    if (p == Txs.end()) {
        TTransactionInfoPtr& txInfo = Txs[txId];
        txInfo = std::make_shared<TTransactionInfo>();
        txInfo->Subscribed = false;
        txInfo->CommitCalled = false;
        p = Txs.find(txId);
    }
    return p->second;
}

void TWriteSessionImpl::DeleteTx(const TTransactionId& txId)
{
    with_lock (Lock) {
        Txs.erase(txId);
    }
}

void TWriteSessionImpl::WriteInternal(TContinuationToken&&, TWriteMessage&& message) {
    auto issues = ValidateDeferredPublicationMessage(message);
    if (!issues.Empty()) {
        WithActions([&](TActions& actions) { CloseImpl(actions, EStatus::BAD_REQUEST, std::move(issues)); });
        return;
    }

    TInstant createdAtValue = message.CreateTimestamp_.value_or(TInstant::Now());
    bool readyToAccept = false;
    size_t bufferSize = message.Data.size();
    TWriteContext writeContext = std::monostate{};
    // After ValidateDeferredPublicationMessage: neither Tx nor DeferredPublication is set, or exactly one of them.
    if (message.DeferredPublication_) {
        writeContext = std::move(*message.DeferredPublication_);
    } else if (auto tx = MakeTransactionId(message.GetTxPtr())) {
        writeContext = std::move(*tx);
    }
    WithActions([&](TActions& actions) {
        if (Aborting) {
            return;
        }
        if (!CurrentBatch.Empty()
            && CurrentBatch.Messages.front().WriteContext != writeContext) {
            WriteBatchImpl(actions);
            if (Aborting) {
                return;
            }
        }

        const auto previousMode = AutoSeqNoMode;
        ui64 seqNo = GetNextIdImpl(message.SeqNo_);

        if (auto* tx = std::get_if<TTransactionId>(&writeContext)) {
            try {
                OnTxWriteImpl(*message.GetTxPtr(), *tx, seqNo);
            } catch (...) {
                --NextId;
                AutoSeqNoMode = previousMode;
                throw;
            }
            WrittenInTx[seqNo] = *tx;
        } else if (auto* deferred = std::get_if<TDeferredPublication>(&writeContext)) {
            auto& ackState = TDeferredPublication::TAccess::AckState(*deferred);
            if (!ackState->TryOnWrite()) {
                CloseImpl(actions, EStatus::BAD_REQUEST, {NIssue::TIssue(
                    "Write after Publish/Cancel is not allowed for this deferred publication")});
                return;
            }
            auto& inFlight = WrittenInDeferred[seqNo];
            if (!inFlight.AckState) {
                inFlight.AckState = ackState;
                inFlight.IntPublicationId = deferred->IntPublicationId;
                inFlight.ExtPublicationId = deferred->ExtPublicationId;
            }
            ++inFlight.UnackedCount;
            LOG_LAZY(DbDriverState->Log, TLOG_DEBUG,
                     LogPrefixImpl() << "OnWrite: seqNo=" << seqNo
                                     << ", intPublicationId=" << deferred->IntPublicationId
                                     << ", UnackedCount=" << inFlight.UnackedCount);
        }

        CurrentBatch.Add(
                seqNo, createdAtValue, message.Data, message.Codec, message.OriginalSize,
                message.MessageMeta_,
                std::move(writeContext)
        );

        ContinuationTokenIssued = false;
        OnMemoryUsageChangedImpl(static_cast<i64>(bufferSize));
        readyToAccept = TryIssueContinuationTokenImpl();
        FlushWriteIfRequiredImpl(actions);
    });
    PostSendTask();
    if (readyToAccept) {
        EventsQueue->PushEvent(TWriteSessionEvent::TReadyToAcceptEvent{IssueContinuationToken()});
    }
}

// Client method.
void TWriteSessionImpl::Write(TContinuationToken&& token, TWriteMessage&& message) {
    WriteInternal(std::move(token), std::move(message));
}

// Client method.
void TWriteSessionImpl::WriteEncoded(TContinuationToken&& token, TWriteMessage&& message)
{
    WriteInternal(std::move(token), std::move(message));
}

TWriteSessionImpl::THandleResult TWriteSessionImpl::OnErrorImpl(NYdb::TPlainStatus&& status) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    (*Counters->Errors)++;
    auto result = RestartImpl(status);
    if (result.DoStop) {
        result.Close = PrepareCloseImpl(TSessionClosedEvent(std::move(status)));
    }
    return result;
}

// No lock
void TWriteSessionImpl::Connect(const TDuration& delay) {
    NYdbGrpc::IQueueClientContextPtr prevConnectContext;
    NYdbGrpc::IQueueClientContextPtr prevConnectTimeoutContext;
    NYdbGrpc::IQueueClientContextPtr prevConnectDelayContext;
    NYdbGrpc::IQueueClientContextPtr connectContext = nullptr;
    NYdbGrpc::IQueueClientContextPtr connectDelayContext = nullptr;
    NYdbGrpc::IQueueClientContextPtr connectTimeoutContext = nullptr;
    TRpcRequestSettings reqSettings;
    std::shared_ptr<IWriteSessionConnectionProcessorFactory> connectionFactory;

    // Callbacks
    std::function<void(TPlainStatus&&, typename IProcessor::TPtr&&)> connectCallback;
    std::function<void(bool)> connectTimeoutCallback;

    WithActions([&](TActions& actions) {
        if (Aborting) {
            return;
        }

        LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Start write session. Will connect to nodeId: " << PreferredPartitionLocation.Endpoint.NodeId);

        ++ConnectionGeneration;

        // Always probe the root, like persqueue DoConnect. Reusing a live
        // ClientContext and checking only IsCancelled() races with
        // TDriverScope::Cancel(): RootContext_ is already gone (CreateContext
        // is null) while this session's context is not cancelled yet.
        auto clientContext = Client->CreateContext();
        if (!clientContext) {
            CloseOnDriverStopImpl(actions);
            return;
        }

        ServerMessage = std::make_shared<TServerMessage>();

        connectionFactory = Client->CreateWriteSessionConnectionProcessorFactory();
        ConnectionFactory = connectionFactory;

        connectContext = clientContext->CreateContext();
        if (delay)
            connectDelayContext = clientContext->CreateContext();
        connectTimeoutContext = clientContext->CreateContext();

        const bool missingDelayContext = delay && !connectDelayContext;
        if (!connectContext || !connectTimeoutContext || missingDelayContext) {
            // The new children were never installed. Release them before their
            // parent, then let normal close tear down the previously active transport.
            actions.emplace_back([connect = std::move(connectContext), delay = std::move(connectDelayContext),
                                  timeout = std::move(connectTimeoutContext), client = std::move(clientContext)]() mutable {
                Cancel(connect);
                Cancel(delay);
                Cancel(timeout);
                connect.reset();
                delay.reset();
                timeout.reset();
                Cancel(client);
            });
            CloseOnDriverStopImpl(actions);
            return;
        }

        // Previous operations contexts.

        auto prevClientContext = std::exchange(ClientContext, std::move(clientContext));
        prevConnectContext = std::exchange(ConnectContext, connectContext);
        prevConnectTimeoutContext = std::exchange(ConnectTimeoutContext, connectTimeoutContext);
        prevConnectDelayContext = std::exchange(ConnectDelayContext, connectDelayContext);

        // Cancel previous operations.
        actions.emplace_back([connect = std::move(prevConnectContext), delay = std::move(prevConnectDelayContext),
                              timeout = std::move(prevConnectTimeoutContext), client = std::move(prevClientContext),
                              processor = std::move(Processor)]() mutable {
            Cancel(connect);
            Cancel(delay);
            Cancel(timeout);
            if (processor) {
                processor->Cancel();
                processor = nullptr;
            }
            connect.reset();
            delay.reset();
            timeout.reset();
            Cancel(client);
        });

        reqSettings = TRpcRequestSettings::Make(Settings, PreferredPartitionLocation.Endpoint);

        connectCallback = [cbContext = SelfContext,
                           connectContext = connectContext](TPlainStatus&& st, typename IProcessor::TPtr&& processor) {
            if (auto self = cbContext->Pin()) {
                self->OnConnect(std::move(st), std::move(processor), connectContext);
            }
        };

        connectTimeoutCallback = [cbContext = SelfContext, connectTimeoutContext = connectTimeoutContext](bool ok) {
            if (ok) {
                if (auto self = cbContext->Pin()) {
                    self->OnConnectTimeout(connectTimeoutContext);
                }
            }
        };
    });
    if (!connectCallback) {
        return;
    }
    connectionFactory->CreateProcessor(
            std::move(connectCallback),
            reqSettings,
            std::move(connectContext),
            Settings.ConnectTimeout_,
            std::move(connectTimeoutContext),
            std::move(connectTimeoutCallback),
            delay,
            std::move(connectDelayContext)
    );
}

// RPC callback.
void TWriteSessionImpl::OnConnectTimeout(const NYdbGrpc::IQueueClientContextPtr& connectTimeoutContext) {
    THandleResult handleResult;
    WithActions([&](TActions& actions) {
        LOG_LAZY(DbDriverState->Log, TLOG_ERR, LogPrefixImpl() << "Write session: connect timeout");
        if (ConnectTimeoutContext == connectTimeoutContext) {
            actions.emplace_back([ctx = std::move(ConnectContext)]() mutable { Cancel(ctx); });
            ConnectTimeoutContext = nullptr;
            ConnectDelayContext = nullptr;
        } else {
            return;
        }
        TStringBuilder description;
        description << "Failed to establish connection to server. Attempts done: " << ConnectionAttemptsDone;
        handleResult = RestartImpl(TPlainStatus(EStatus::TIMEOUT, description));
        if (handleResult.DoStop) {
            handleResult.Close = PrepareCloseImpl(TSessionClosedEvent(TPlainStatus(EStatus::TIMEOUT, description)));
        }
    });
    ProcessHandleResult(handleResult);
}

// RPC callback.
void TWriteSessionImpl::OnConnect(
        TPlainStatus&& st, typename IProcessor::TPtr&& processor, const NYdbGrpc::IQueueClientContextPtr& connectContext
) {
    std::optional<size_t> readGeneration;
    THandleResult handleResult;
    WithActions([&](TActions& actions) {
        if (ConnectContext == connectContext) {
            actions.emplace_back([ctx = std::move(ConnectTimeoutContext)]() mutable { Cancel(ctx); });
            ConnectContext = nullptr;
            ConnectDelayContext = nullptr;

            if (st.Ok()) {
                Processor = std::move(processor);
                InitImpl(actions);
                readGeneration = ConnectionGeneration;
            }
        } else {
            return;
        }
        if (!st.Ok()) {
            handleResult = RestartImpl(st);
            if (handleResult.DoStop) {
                handleResult.Close = PrepareCloseImpl(TSessionClosedEvent(
                        st.Status,
                        MakeIssueWithSubIssues(
                                TStringBuilder() << "Failed to establish connection to server \"" << st.Endpoint
                                                 << "\". Attempts done: " << ConnectionAttemptsDone,
                                st.Issues
                        )
                ));
            }
        }
    });
    if (readGeneration) {
        ReadFromProcessor(*readGeneration);
    }
    ProcessHandleResult(handleResult);
}

// Produce init request for session.
void TWriteSessionImpl::InitImpl(TActions& actions) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    TClientMessage req;
    auto* init = req.mutable_init_request();
    init->set_path(TStringType{Settings.Path_});
    init->set_producer_id(TStringType{Settings.ProducerId_});

   if (Settings.DirectWriteToPartition_ && (Settings.PartitionId_.has_value() || DirectWriteToPartitionId.has_value())) {
        auto partition_id = Settings.PartitionId_.has_value() ? *Settings.PartitionId_ : *DirectWriteToPartitionId;
        auto* p = init->mutable_partition_with_generation();
        p->set_partition_id(partition_id);
        p->set_generation(PreferredPartitionLocation.Generation);
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: direct write to partition: " << partition_id << ", generation " << PreferredPartitionLocation.Generation);
    } else if (Settings.PartitionId_.has_value()) {
        init->set_partition_id(*Settings.PartitionId_);
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: write to partition: " << *Settings.PartitionId_);
    } else {
        init->set_message_group_id(TStringType{Settings.MessageGroupId_});
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: write to message_group: " << Settings.MessageGroupId_);
    }

    for (const auto& attr : Settings.Meta_.Fields) {
        (*init->mutable_write_session_meta())[attr.first] = attr.second;
    }

    LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: send init request: "<< req.ShortDebugString());

    TRACE_LAZY(DbDriverState->Log, "InitRequest",
        TRACE_KV_IF(init->partitioning_case() == Ydb::Topic::StreamWriteMessage_InitRequest::kPartitionId, "partition_id", init->partition_id()),
        TRACE_IF(init->partitioning_case() == Ydb::Topic::StreamWriteMessage_InitRequest::kPartitionWithGeneration,
            TRACE_KV("pwg_partition_id", init->partition_with_generation().partition_id()),
            TRACE_KV("pwg_generation", init->partition_with_generation().generation())
        ));

    WriteToProcessorImpl(actions, std::move(req));
}

// Submit under Lock so requests cannot overtake each other.
void TWriteSessionImpl::WriteToProcessorImpl(TActions& actions, TWriteSessionImpl::TClientMessage&& req,
                                             size_t requestMemoryUsage) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (Aborting) {
        return;
    }
    Y_ASSERT(Processor);
    // Keep Write submissions in state-lock order. An already stopped processor can
    // call back from Write itself: arm the continuation only after unlocking.
    auto completion = NThreading::NewPromise<NYdbGrpc::TGrpcStatus>();
    actions.emplace_back([future = completion.GetFuture(), ctx = SelfContext,
                          generation = ConnectionGeneration, requestMemoryUsage] {
        future.Subscribe([ctx, generation, requestMemoryUsage](const auto& result) {
            auto status = result.GetValue();
            const bool success = status.Ok();
            auto complete = [ctx, generation, requestMemoryUsage, status = std::move(status)](bool ok) mutable {
                if (ok) {
                    if (auto self = ctx->Pin()) {
                        if (requestMemoryUsage) {
                            self->OnWriteRequestDone(requestMemoryUsage);
                        } else {
                            self->OnWriteDone(std::move(status), generation);
                        }
                    }
                }
            };
            if (success) {
                complete(true);
            } else if (auto self = ctx->Pin()) {
                self->Connections->ScheduleCallback(TDuration::Zero(), std::move(complete));
            }
        });
    });
    OnMemoryUsageChangedImpl(static_cast<i64>(requestMemoryUsage));
    Processor->Write(std::move(req), [completion](NYdbGrpc::TGrpcStatus&& status) mutable {
        completion.SetValue(std::move(status));
    });
}

void TWriteSessionImpl::ReadFromProcessor(size_t generation) {
    IProcessor::TPtr prc;
    std::shared_ptr<TServerMessage> message;
    std::function<void(NYdbGrpc::TGrpcStatus&&)> callback;
    {
        std::lock_guard guard(Lock);
        if (Aborting || generation != ConnectionGeneration) {
            return;
        }
        prc = Processor;
        message = ServerMessage;
        callback = [cbContext = SelfContext,
                    connectionGeneration = generation,
                    processor = prc,
                    serverMessage = message]
                    (NYdbGrpc::TGrpcStatus&& grpcStatus) {
            if (auto self = cbContext->Pin()) {
                self->OnReadDone(std::move(grpcStatus), connectionGeneration);
            }
        };
    }
    prc->Read(message.get(), std::move(callback));
}

void TWriteSessionImpl::OnWriteDone(NYdbGrpc::TGrpcStatus&& status, size_t connectionGeneration) {
    THandleResult handleResult;
    {
        std::lock_guard guard(Lock);
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: OnWriteDone " << status.ToDebugString());
        if (connectionGeneration != ConnectionGeneration) {
            return; // Message from previous connection. Ignore.
        }
        if (Aborting) {
            return;
        }
        if(!status.Ok()) {
            handleResult = OnErrorImpl(status);
        }
    }
    ProcessHandleResult(handleResult);
}

void TWriteSessionImpl::OnWriteRequestDone(size_t requestMemoryUsage) {
    bool readyToAccept = false;
    {
        std::lock_guard guard(Lock);
        OnMemoryUsageChangedImpl(-static_cast<i64>(requestMemoryUsage));
        readyToAccept = TryIssueContinuationTokenImpl();
    }
    if (readyToAccept) {
        EventsQueue->PushEvent(TWriteSessionEvent::TReadyToAcceptEvent{IssueContinuationToken()});
    }
}

bool TWriteSessionImpl::TryIssueContinuationTokenImpl() {
    Y_ABORT_UNLESS(Lock.IsLocked());
    if (Aborting || ContinuationTokenIssued || MemoryUsage > Settings.MaxMemoryUsage_) {
        return false;
    }
    ContinuationTokenIssued = true;
    return true;
}

void TWriteSessionImpl::OnReadDone(
    NYdbGrpc::TGrpcStatus&& grpcStatus, size_t connectionGeneration) {
    TProcessSrvMessageResult processResult;
    bool accepted = false;
    WithActions([&](TActions& actions) {
        LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: OnReadDone " << grpcStatus.ToDebugString());
        UpdateTimedCountersImpl();
        if (connectionGeneration != ConnectionGeneration) {
            return; // Message from previous connection. Ignore.
        }
        accepted = true;
        if (!grpcStatus.Ok()) {
            processResult.Error.emplace(grpcStatus);
        } else if (IsErrorMessage(*ServerMessage)) {
            processResult.Error = MakeErrorFromProto(*ServerMessage);
        } else {
            processResult = ProcessServerMessageImpl(actions);
        }
        if (processResult.Error) {
            processResult.HandleResult = RestartImpl(*processResult.Error);
            if (processResult.HandleResult.DoStop) {
                processResult.HandleResult.Close = PrepareCloseImpl(TSessionClosedEvent(std::move(*processResult.Error)));
            }
        }
    });
    if (!accepted) {
        return;
    }
    for (auto& event : processResult.Events) {
        EventsQueue->PushEvent(std::move(event));
    }

    if (!processResult.Error) {
        ReadFromProcessor(connectionGeneration);
    }
    ProcessHandleResult(processResult.HandleResult);
}

TStringBuilder TWriteSessionImpl::LogPrefixImpl() const {
    Y_ABORT_UNLESS(Lock.IsLocked());

    TStringBuilder ret;
    ret << " TraceId [" << Settings.TraceId_ << "] ";
    ret << " SessionId [" << SessionId << "] ";

    if (Settings.PartitionId_.has_value() || DirectWriteToPartitionId.has_value()) {
        auto partition_id = Settings.PartitionId_.has_value() ? *Settings.PartitionId_ : *DirectWriteToPartitionId;
        ret << " PartitionId [" << partition_id << "] ";
        if (Settings.DirectWriteToPartition_) {
            ret << " Generation [" << PreferredPartitionLocation.Generation << "] ";
        }
    } else {
        ret << " MessageGroupId [" << Settings.MessageGroupId_ << "] ";
    }

    return ret;
}

TString TWriteSessionImpl::MakeOnAckPlainLogMessage(ui64 seqNo) const {
    return TStringBuilder() << LogPrefixImpl() << "OnAck: seqNo=" << seqNo;
}

TString TWriteSessionImpl::MakeOnAckTxLogMessage(
    ui64 seqNo,
    const TTransactionId& txId,
    ui64 writeCount,
    ui64 ackCount) const
{
    return TStringBuilder()
        << LogPrefixImpl() << "OnAck: seqNo=" << seqNo
        << ", txId=" << txId
        << ", WriteCount=" << writeCount
        << ", AckCount=" << ackCount;
}

TString TWriteSessionImpl::MakeOnAckDeferredLogMessage(
    ui64 seqNo,
    const TDeferredInFlightWrite& deferred,
    ui64 writeCount,
    ui64 ackCount) const
{
    TStringBuilder log;
    log << LogPrefixImpl() << "OnAck: seqNo=" << seqNo
        << ", int_publication_id=" << deferred.IntPublicationId;
    if (deferred.ExtPublicationId) {
        log << ", ext_publication_id=" << *deferred.ExtPublicationId;
    }
    log << ", WriteCount=" << writeCount << ", AckCount=" << ackCount;
    return std::move(log);
}

template<>
void TPrintable<TWriteSessionEvent::TAcksEvent>::DebugString(TStringBuilder& res, bool) const {
    const auto* self = static_cast<const TWriteSessionEvent::TAcksEvent*>(this);
    res << "AcksEvent:";
    for (auto& ack : self->Acks) {
        res << " { seqNo : " << ack.SeqNo << ", State : " << ack.State;
        if (ack.Details) {
            res << ", offset : " << ack.Details->Offset << ", partitionId : " << ack.Details->PartitionId;
        }
        res << " }";
    }
    if (!self->Acks.empty() && self->Acks.back().Stat) {
        auto& stat = self->Acks.back().Stat;
        res << " write stat: Write time " << stat->WriteTime
            << " minimal time in partition queue " << stat->MinTimeInPartitionQueue
            << " maximal time in partition queue " << stat->MaxTimeInPartitionQueue
            << " partition quoted time " << stat->PartitionQuotedTime
            << " topic quoted time " << stat->TopicQuotedTime;
    }
}

template<>
void TPrintable<TWriteSessionEvent::TReadyToAcceptEvent>::DebugString(TStringBuilder& res, bool) const {
    res << "ReadyToAcceptEvent";
}

TWriteSessionImpl::TProcessSrvMessageResult TWriteSessionImpl::ProcessServerMessageImpl(TActions& actions) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    TProcessSrvMessageResult result;
    switch (ServerMessage->server_message_case()) {
        case TServerMessage::SERVER_MESSAGE_NOT_SET: {
            SessionEstablished = false;
            (*Counters->Errors)++;
            result.Error = TPlainStatus{static_cast<EStatus>(ServerMessage->status()),
                                       {NIssue::TIssue{ServerMessage->DebugString()}}};
            break;
        }
        case TServerMessage::kInitResponse: {
            const auto& initResponse = ServerMessage->init_response();
            LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Write session established. Init response: " << initResponse.ShortDebugString());
            TRACE_LAZY(DbDriverState->Log, "InitResponse",
                TRACE_KV("partition_id", initResponse.partition_id()),
                TRACE_KV("session_id", initResponse.session_id()),
                TRACE_KV("is_batching_supported", initResponse.is_batching_supported()));
            SessionId = initResponse.session_id();
            BatchingSupported = initResponse.is_batching_supported();

            auto prevDirectWriteToPartitionId = DirectWriteToPartitionId;
            if (Settings.DirectWriteToPartition_ && !Settings.PartitionId_.has_value()) {
                LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: set DirectWriteToPartitionId " << initResponse.partition_id());
                DirectWriteToPartitionId = initResponse.partition_id();
            }
            PartitionId = initResponse.partition_id();

            uint64_t newLastSeqNo = initResponse.last_seq_no();
            if (!Settings.DeduplicationEnabled_.value_or(true)) {
                newLastSeqNo = 0;
            }
            if (!InitSeqNo.has_value()) {
                InitSeqNo = newLastSeqNo;
            }

            if (!KeepRetryStateUntilAck) {
                OnErrorResolved();
            }

            if (Settings.DirectWriteToPartition_ && DirectWriteToPartitionId.has_value() && !prevDirectWriteToPartitionId.has_value()) {
                result.HandleResult.DoRestart = true;
                result.HandleResult.StartDelay = TDuration::Zero();
                break;
            }

            SessionEstablished = true;
            LastCountersUpdateTs = TInstant::Now();
            SessionStartedTs = TInstant::Now();

            if (!FirstTokenSent) {
                // Publish the polling event before seqno subscribers can call GetEvent;
                // signal its waiter or post its handler only after the seqno is ready.
                actions.emplace_back([this, seqNo = *InitSeqNo] {
                    auto ready = EventsQueue->PrepareEvent(TWriteSessionEvent::TReadyToAcceptEvent{IssueContinuationToken()});
                    try {
                        InitSeqNoPromise.TrySetValue(seqNo);
                    } catch (...) {
                        // A throwing subscriber must not strand an admitted handler or waiter.
                        EventsQueue->Notify(std::move(ready));
                        throw;
                    }
                    EventsQueue->Notify(std::move(ready));
                });
                FirstTokenSent = true;
                ContinuationTokenIssued = true;
            }
            // Kickstart send after session reestablishment
            SendImpl(actions);
            break;
        }
        case TServerMessage::kWriteResponse: {
            TWriteSessionEvent::TAcksEvent acksEvent;
            const auto& batchWriteResponse = ServerMessage->write_response();
            LOG_LAZY(DbDriverState->Log,
                TLOG_DEBUG,
                LogPrefixImpl() << "Write session got write response: " << batchWriteResponse.ShortDebugString()
            );
            TWriteStat::TPtr writeStat = new TWriteStat{};
            const auto& stat = batchWriteResponse.write_statistics();

            auto durationConv = [](const ::google::protobuf::Duration& dur) {
                return TDuration::MilliSeconds(::google::protobuf::util::TimeUtil::DurationToMilliseconds(dur));
            };

            writeStat->WriteTime = durationConv(stat.persisting_time());
            writeStat->MinTimeInPartitionQueue = durationConv(stat.min_queue_wait_time());
            writeStat->MaxTimeInPartitionQueue = durationConv(stat.max_queue_wait_time());
            writeStat->PartitionQuotedTime = durationConv(stat.partition_quota_wait_time());
            writeStat->TopicQuotedTime = durationConv(stat.topic_quota_wait_time());

            for (const auto& ack : batchWriteResponse.acks()) {
                const uint64_t firstMsgId = GetIdImpl(ack.seq_no());

                size_t ackCount = 1;
                if (!SentPackedMessage.empty() && SentPackedMessage.front().Offset == firstMsgId) {
                    ackCount = SentPackedMessage.front().MessageCount;
                }

                Y_ABORT_UNLESS(ack.has_written() || ack.has_skipped() || ack.has_written_in_tx());

                TWriteSessionEvent::TWriteAck::EEventState msgWriteStatus;
                if (ack.has_written_in_tx()) {
                    msgWriteStatus = TWriteSessionEvent::TWriteAck::EES_WRITTEN_IN_TX;
                } else if (ack.has_written()) {
                    msgWriteStatus = TWriteSessionEvent::TWriteAck::EES_WRITTEN;
                } else {
                    msgWriteStatus =
                        (ack.skipped().reason() == Ydb::Topic::StreamWriteMessage_WriteResponse_WriteAck_Skipped_Reason::StreamWriteMessage_WriteResponse_WriteAck_Skipped_Reason_REASON_ALREADY_WRITTEN)
                        ? TWriteSessionEvent::TWriteAck::EES_ALREADY_WRITTEN
                        : TWriteSessionEvent::TWriteAck::EES_DISCARDED;
                }

                const uint64_t baseOffset = ack.has_written() ? ack.written().offset() : 0;

                for (size_t i = 0; i < ackCount; ++i) {
                    const uint64_t msgId = firstMsgId + i;
                    TrySignalAllAcksReceived(actions, msgId);

                    acksEvent.Acks.push_back(TWriteSessionEvent::TWriteAck{
                        msgId,
                        msgWriteStatus,
                        TWriteSessionEvent::TWriteAck::TWrittenMessageDetails {
                            baseOffset + i,
                            PartitionId,
                        },
                        writeStat,
                    });
                }

                if (CleanupOnAcknowledgedImpl(actions, firstMsgId)) {
                    result.Events.emplace_back(TWriteSessionEvent::TReadyToAcceptEvent{IssueContinuationToken()});
                }
            }
            if (KeepRetryStateUntilAck && !acksEvent.Acks.empty()) {
                OnErrorResolved();
            }
            //EventsQueue->PushEvent(std::move(acksEvent));
            result.Events.emplace_back(std::move(acksEvent));
            break;
        }
        case TServerMessage::kUpdateTokenResponse: {
            UpdateTokenInProgress = false;
            LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: token updated successfully");
            UpdateTokenIfNeededImpl(actions);
            break;
        }
    }
    return result;
}

bool TWriteSessionImpl::CleanupOnAcknowledgedImpl(TActions& actions, uint64_t id) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    bool result = false;
    LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: acknoledged message " << id);
    UpdateTimedCountersImpl();
    const auto& sentFront = SentOriginalMessages.front();
    uint64_t size = 0;
    uint64_t compressedSize = 0;
    size_t packedMessageCount = 1;
    if(!SentPackedMessage.empty() && SentPackedMessage.front().Offset == id) {
        const auto& front = SentPackedMessage.front();
        const ui64 memoryToRelease = front.Compressed ? front.Data.size() : front.OriginalMemoryUsage;
        OnMemoryUsageChangedImpl(-static_cast<i64>(memoryToRelease));
        result = TryIssueContinuationTokenImpl();
        packedMessageCount = front.MessageCount;
        if (front.Compressed) {
            compressedSize = front.Data.size();
        } else {
            size = front.OriginalSize;
        }

        (*Counters->MessagesWritten) += front.MessageCount;
        (*Counters->MessagesInflight) -= front.MessageCount;
        (*Counters->BytesWritten) += front.OriginalSize;

        SentPackedMessage.pop();
    } else {
        size = sentFront.Size;
        (*Counters->BytesWritten) += sentFront.Size;
        (*Counters->MessagesWritten)++;
        (*Counters->MessagesInflight)--;
    }

    (*Counters->BytesInflightCompressed) -= compressedSize;
    (*Counters->BytesWrittenCompressed) += compressedSize;
    (*Counters->BytesInflightUncompressed) -= size;

    Y_ABORT_UNLESS(Counters->BytesInflightCompressed->Val() >= 0);
    Y_ABORT_UNLESS(Counters->BytesInflightUncompressed->Val() >= 0);

    for (size_t i = 0; i < packedMessageCount; ++i) {
        Y_ABORT_UNLESS(!SentOriginalMessages.empty());
        auto& message = SentOriginalMessages.front();
        Y_ABORT_UNLESS(message.Id == id + i);
        WrittenInTx.erase(message.Id);
        if (auto complete = message.TakeFlushCompletion(true)) {
            actions.emplace_back(std::move(complete));
        }
        SentOriginalMessages.pop();
    }

    return result;
}

TMemoryUsageChange TWriteSessionImpl::OnMemoryUsageChangedImpl(i64 diff) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (diff != 0) {
        UpdateTimedCountersImpl();
    }

    bool wasOk = MemoryUsage <= Settings.MaxMemoryUsage_;
    //if (diff < 0) {
    //    Y_ABORT_UNLESS(MemoryUsage >= static_cast<size_t>(std::abs(diff)));
    //}
    if (diff >= 0) {
        MemoryUsage += static_cast<size_t>(diff);
    } else {
        const size_t dec = static_cast<size_t>(-diff);
        Y_ABORT_UNLESS(MemoryUsage >= dec);
        MemoryUsage -= dec;
    }
    (*Counters->BytesInflightTotal) = MemoryUsage;
    
    bool nowOk = MemoryUsage <= Settings.MaxMemoryUsage_;
    if (wasOk != nowOk) {
        if (wasOk) {
            LOG_LAZY(DbDriverState->Log,
                TLOG_DEBUG,
                LogPrefixImpl() << "Estimated memory usage " << MemoryUsage
                    << "[B] reached maximum (" << Settings.MaxMemoryUsage_ << "[B])"
            );
        }
        else {
            LOG_LAZY(DbDriverState->Log,
                TLOG_DEBUG,
                LogPrefixImpl() << "Estimated memory usage got back to normal " << MemoryUsage << "[B]"
            );
        }
    }
    return {wasOk, nowOk};
}

TBuffer CompressBuffer(std::shared_ptr<TTopicClient::TImpl> client, std::vector<std::string_view>& data, ECodec codec, i32 level) {
    TBuffer result;
    Y_UNUSED(client);
    std::unique_ptr<IOutputStream> coder = TCodecMap::GetTheCodecMap().GetOrThrow((ui32)codec)->CreateCoder(result, level);
    for (auto& buffer : data) {
        coder->Write(buffer.data(), buffer.size());
    }
    coder->Finish();
    return result;
}

// Prepare a block in sequence order; an executor may run its callback inline.
void TWriteSessionImpl::CompressImpl(TActions& actions, TBlock&& block_) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (Aborting) {
        return;
    }
    Y_ABORT_UNLESS(block_.Valid);

    const i64 baseSequence = static_cast<i64>(GetSeqNoImpl(block_.Offset));
    std::shared_ptr<TBlock> blockPtr(std::make_shared<TBlock>());
    blockPtr->Move(block_);
    // Client owns CompressionExecutor. Capturing it here keeps that pool alive until this
    // task finishes on a pool thread, and destroying the pool from its own thread leaves the
    // sibling workers unjoined (YDBBUGS-957).
    auto compress = [codec = Settings.Codec_,
                     batchInnerCodec = Settings.BatchInnerCodec_,
                     level = Settings.CompressionLevel_,
                     baseSequence, blockPtr]() mutable {
        Y_ABORT_UNLESS(!blockPtr->Compressed);

        const ICodec* codecImpl = TCodecMap::GetTheCodecMap().GetOrThrow(static_cast<ui32>(codec));
        TWriteBlockCompression compression{
            .Codec = codec,
            .Payloads = blockPtr->OriginalDataRefs,
            .CreatedAt = blockPtr->CreatedAt,
            .MessageKeys = blockPtr->MessageKeys,
            .Data = blockPtr->Data,
            .CodecID = blockPtr->CodecID,
            .Compressed = blockPtr->Compressed,
            .BaseSequence = baseSequence,
            .BatchInnerCodec = batchInnerCodec,
            .CompressionLevel = level,
        };
        codecImpl->CompressWriteBlock(compression);
    };
    if (!CompressionExecutor->IsAsync()) {
        CompressionExecutor->Post(std::move(compress));
        OnCompressedImpl(actions, std::move(*blockPtr));
        if (TryIssueContinuationTokenImpl()) {
            actions.emplace_back([this] { EventsQueue->PushEvent(TWriteSessionEvent::TReadyToAcceptEvent{IssueContinuationToken()}); });
        }
        return;
    }
    actions.emplace_back([this, task = [ctx = SelfContext, blockPtr, compress = std::move(compress)]() mutable {
        compress();
        if (auto self = ctx->Pin()) {
            self->OnCompressed(std::move(*blockPtr));
        }
    }]() mutable { CompressionExecutor->Post(std::move(task)); });
}

void TWriteSessionImpl::OnCompressed(TBlock&& block) {
    bool ready = false;
    WithActions([&](TActions& actions) {
        if (!Aborting) {
            OnCompressedImpl(actions, std::move(block));
            ready = TryIssueContinuationTokenImpl();
        }
    });
    if (ready) {
        EventsQueue->PushEvent(TWriteSessionEvent::TReadyToAcceptEvent{IssueContinuationToken()});
    }
}

TMemoryUsageChange TWriteSessionImpl::OnCompressedImpl(TActions& actions, TBlock&& block) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    UpdateTimedCountersImpl();
    Y_ABORT_UNLESS(block.Valid);

    TMemoryUsageChange memoryUsage{MemoryUsage <= Settings.MaxMemoryUsage_, MemoryUsage <= Settings.MaxMemoryUsage_};
    if (block.Compressed) {
        memoryUsage = OnMemoryUsageChangedImpl(static_cast<i64>(block.Data.size()) - static_cast<i64>(block.OriginalMemoryUsage));
        (*Counters->BytesInflightUncompressed) -= block.OriginalSize;
        (*Counters->BytesInflightCompressed) += block.Data.size();
    }

    PackedMessagesToSend.emplace(std::move(block));

    if (!CompressionExecutor->IsAsync()) {
        SendImpl(actions);
    } else {
        ScheduleSendImpl();
        actions.emplace_back([this] { PostSendTask(); });
    }
    return memoryUsage;
}

// Set SessionEstablished = false and bring back "sent" messages to proper queues
void TWriteSessionImpl::ResetForRetryImpl() {
    Y_ABORT_UNLESS(Lock.IsLocked());

    SessionEstablished = false;
    const size_t totalPackedMessages = PackedMessagesToSend.size() + SentPackedMessage.size();
    const size_t totalOriginalMessages = OriginalMessagesToSend.size() + SentOriginalMessages.size();
    while (!SentPackedMessage.empty()) {
        PackedMessagesToSend.emplace(std::move(SentPackedMessage.front()));
        SentPackedMessage.pop();
    }
    uint64_t minId = PackedMessagesToSend.empty() ? NextId + 1 : PackedMessagesToSend.top().Offset;
    std::deque<TOriginalMessage> freshOriginalMessagesToSend;
    OriginalMessagesToSend.swap(freshOriginalMessagesToSend);
    while (!SentOriginalMessages.empty()) {
        OriginalMessagesToSend.emplace_back(std::move(SentOriginalMessages.front()));
        SentOriginalMessages.pop();
    }
    while (!freshOriginalMessagesToSend.empty()) {
        OriginalMessagesToSend.emplace_back(std::move(freshOriginalMessagesToSend.front()));
        freshOriginalMessagesToSend.pop_front();
    }
    if (!OriginalMessagesToSend.empty() && OriginalMessagesToSend.front().Id < minId)
        minId = OriginalMessagesToSend.front().Id;
    Y_ABORT_UNLESS(PackedMessagesToSend.size() == totalPackedMessages);
    Y_ABORT_UNLESS(OriginalMessagesToSend.size() == totalOriginalMessages);
}

// Called from client Write() methods
void TWriteSessionImpl::FlushWriteIfRequiredImpl(TActions& actions) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (!CurrentBatch.Empty() && !CurrentBatch.FlushRequested) {
        MessagesAcquired += static_cast<uint64_t>(CurrentBatch.Acquire());
        if (TInstant::Now() - CurrentBatch.StartedAt >= Settings.BatchFlushInterval_
            || (Settings.BatchFlushSizeBytes_.has_value()
                && (Settings.BatchFlushSizeBytes_.value() == 0
                    || CurrentBatch.CurrentSize >= Settings.BatchFlushSizeBytes_.value()))
            || CurrentBatch.CurrentSize >= MaxBlockSize
            || CurrentBatch.Messages.size() >= MaxBlockMessageCount
            || CurrentBatch.HasCodec()
        ) {
            WriteBatchImpl(actions);
            return;
        }
    }
}

size_t TWriteSessionImpl::WriteBatchImpl(TActions& actions) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    LOG_LAZY(DbDriverState->Log,
        TLOG_DEBUG,
        LogPrefixImpl() << "Write " << CurrentBatch.Messages.size() << " messages with Id from "
            << CurrentBatch.Messages.begin()->Id << " to " << CurrentBatch.Messages.back().Id
    );

    Y_ABORT_UNLESS(CurrentBatch.Messages.size() <= MaxBlockMessageCount);

    while (!CurrentBatch.Acquired) {
        if (!CurrentBatch.Acquire()) {
            break;
        }
    }

    // TBuffer::Append in Acquire() may reallocate the batch buffer, invalidating
    // DataRefs of previously acquired messages. Payloads are laid out in the buffer
    // contiguously in message order, so re-base all refs onto the final buffer.
    {
        size_t dataOffset = 0;
        for (auto& message : CurrentBatch.Messages) {
            Y_ABORT_UNLESS(dataOffset + message.DataRef.size() <= CurrentBatch.Data.size());
            message.DataRef = std::string_view(CurrentBatch.Data.data() + dataOffset, message.DataRef.size());
            dataOffset += message.DataRef.size();
        }
    }

    const bool skipCompression = Settings.Codec_ == ECodec::RAW || CurrentBatch.HasCodec();
    // Preserve ordering before adding a duplicate or decreasing manual sequence number.
    if (!OriginalMessagesToSend.empty()
        && CurrentBatch.Messages.front().Id <= OriginalMessagesToSend.back().Id) {
        SendImpl(actions);
        if (Aborting) {
            return 0;
        }
    }
    if (!skipCompression && Settings.CompressionExecutor_->IsAsync()) {
        MessagesAcquired += static_cast<uint64_t>(CurrentBatch.Acquire());
    }

    size_t size = 0;
    for (size_t i = 0; i != CurrentBatch.Messages.size();) {
        TBlock block{};
        for (; block.OriginalSize < MaxBlockSize && i != CurrentBatch.Messages.size(); ++i) {
            auto& currMessage = CurrentBatch.Messages[i];

            // If MaxBlockSize or MaxBlockMessageCount values are ever changed from infinity and 1 correspondingly,
            // create a new block, if the existing one is non-empty AND (adding another message will overflow it OR
            //                                                           its codec is different from the codec of the next message).

            auto id = currMessage.Id;
            auto createTs = currMessage.CreatedAt;

            if (!block.MessageCount) {
                block.Offset = id;
            }

            block.MessageCount += 1;
            const auto& datum = currMessage.DataRef;
            block.OriginalSize += datum.size();
            block.OriginalMemoryUsage += datum.size();
            block.OriginalDataRefs.emplace_back(datum);
            block.CreatedAt.emplace_back(createTs);
            block.MessageKeys.emplace_back(GetMessageKey(currMessage.MessageMeta));
            if (CurrentBatch.Messages[i].Codec.has_value()) {
                Y_ABORT_UNLESS(CurrentBatch.Messages.size() == 1);
                block.CodecID = static_cast<ui32>(*currMessage.Codec);
                block.OriginalSize = currMessage.OriginalSize;
                block.Compressed = true;
            }
            size += datum.size();
            UpdateTimedCountersImpl();
            if (block.Compressed) {
                (*Counters->BytesInflightCompressed) += datum.size();
            } else {
                (*Counters->BytesInflightUncompressed) += datum.size();
            }
            (*Counters->MessagesInflight)++;
            if (!currMessage.MessageMeta.empty()) {
                OriginalMessagesToSend.emplace_back(id, createTs, datum.size(),
                                               std::move(currMessage.MessageMeta),
                                               std::move(currMessage.WriteContext));
            } else {
                OriginalMessagesToSend.emplace_back(id, createTs, datum.size(),
                                               std::move(currMessage.WriteContext));
            }
        }

        block.Data = std::move(CurrentBatch.Data);

        if (skipCompression) {
            PackedMessagesToSend.emplace(std::move(block));
        } else {
            CompressImpl(actions, std::move(block));
        }
    }
    CurrentBatch.Reset();
    if (skipCompression) {
        ScheduleSendImpl();
    }
    return size;
}

namespace NGrpc = NWriteSessionGrpc;

bool TWriteSessionImpl::IsReadyToSendNextImpl() const {
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (!SessionEstablished) {
        return false;
    }
    if (Aborting)
        return false;
    if (PackedMessagesToSend.empty()) {
        return false;
    }
    Y_ABORT_UNLESS(!OriginalMessagesToSend.empty(), "There are packed messages but no original messages");
    Y_ABORT_UNLESS(OriginalMessagesToSend.front().Id <= PackedMessagesToSend.top().Offset, "Lost original message(s)");

    return PackedMessagesToSend.top().Offset == OriginalMessagesToSend.front().Id;
}


void TWriteSessionImpl::UpdateTokenIfNeededImpl(TActions& actions) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: try to update token");

    auto credentialsProvider = DbDriverState->GetCredentialsProvider();
    if (!credentialsProvider || UpdateTokenInProgress || !SessionEstablished || Aborting) {
        return;
    }

    auto future = credentialsProvider->GetAuthInfoAsync();
    if (future.IsReady()) {
        // A ready token must still be written before the data request.
        UpdateTokenImpl(actions, future);
        return;
    }
    UpdateTokenInProgress = true;
    actions.emplace_back([this, ctx = SelfContext, future] {
        try {
            future.Subscribe([ctx](const auto& ready) {
                if (auto self = ctx->Pin()) {
                    try {
                        self->Connections->ScheduleCallback(TDuration::Zero(), [ctx, ready](bool ok) {
                            if (auto self = ctx->Pin()) {
                                if (ok) {
                                    self->WithActions([&](TActions& actions) { self->UpdateTokenImpl(actions, ready); });
                                } else {
                                    self->UpdateTokenInProgress = false;
                                }
                            }
                        });
                    } catch (...) {
                        self->UpdateTokenInProgress = false;
                    }
                }
            });
        } catch (...) {
            UpdateTokenInProgress = false;
        }
    });
}

void TWriteSessionImpl::UpdateTokenImpl(TActions& actions, const NThreading::TFuture<std::string>& future) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    UpdateTokenInProgress = false;
    if (!SessionEstablished || Aborting) {
        return;
    }

    std::string token;
    try {
        token = future.GetValue();
    } catch (...) {
        CloseImpl(actions, EStatus::CLIENT_UNAUTHENTICATED, {NIssue::TIssue(CurrentExceptionMessage())});
        return;
    }
    if (token == PrevToken) {
        return;
    }

    LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: updating token");

    UpdateTokenInProgress = true;
    PrevToken = token;

    TClientMessage clientMessage;
    clientMessage.mutable_update_token_request()->set_token(TStringType{token});
    Processor->Write(std::move(clientMessage));
}

bool TWriteSessionImpl::TxIsChanged(const Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest) const
{
    Y_ABORT_UNLESS(writeRequest);

    if (!writeRequest->messages_size()) {
        return false;
    }

    Y_ABORT_UNLESS(!OriginalMessagesToSend.empty());

    return GetTransactionId(*writeRequest) != GetTransactionId(OriginalMessagesToSend.front().WriteContext);
}

bool TWriteSessionImpl::DeferredPublishIsChanged(const Ydb::Topic::StreamWriteMessage_WriteRequest& writeRequest) const
{
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (!writeRequest.messages_size()) {
        return false;
    }

    Y_ABORT_UNLESS(!OriginalMessagesToSend.empty());

    return DeferredPublishIdentityChanged(
        writeRequest,
        OriginalMessagesToSend.front().WriteContext);
}

void TWriteSessionImpl::SendBatchBlock(
        const TBlock& block,
        Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest)
{
    Y_ABORT_UNLESS(Lock.IsLocked());
    Y_ABORT_UNLESS(writeRequest);
    Y_ABORT_UNLESS(block.MessageCount > 1);

    if (!BatchingSupported) {
        ThrowFatalError("Server does not support messages batching");
    }

    Y_ABORT_UNLESS(!OriginalMessagesToSend.empty());
    std::vector<TOriginalMessage> batchMessages;
    batchMessages.reserve(block.MessageCount);
    for (size_t i = 0; i < block.MessageCount; ++i) {
        Y_ABORT_UNLESS(!OriginalMessagesToSend.empty());
        batchMessages.emplace_back(std::move(OriginalMessagesToSend.front()));
        OriginalMessagesToSend.pop_front();
    }

    const auto& firstMessage = batchMessages.front();
    if (writeRequest->messages_size() == 0) {
        SetWriteContext(*writeRequest, firstMessage.WriteContext);
    }
    auto* msgData = writeRequest->add_messages();

    msgData->set_seq_no(static_cast<i64>(GetSeqNoImpl(batchMessages.back().Id)));
    *msgData->mutable_created_at() =
        ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(firstMessage.CreatedAt.MilliSeconds());

    for (auto& [k, v] : firstMessage.MessageMeta) {
        auto* pair = msgData->add_metadata_items();
        pair->set_key(TStringType{k});
        pair->set_value(TStringType{v});
    }
    for (size_t i = 1; i < batchMessages.size(); ++i) {
        for (auto& [k, v] : batchMessages[i].MessageMeta) {
            if (k != NGrpc::PARTITION_KEY_META_KEY) {
                continue;
            }
            auto* pair = msgData->add_metadata_items();
            pair->set_key(TStringType{k});
            pair->set_value(TStringType{v});
        }
    }

    msgData->set_uncompressed_size(static_cast<i64>(block.OriginalSize));
    msgData->set_data(block.Data.data(), block.Data.size());

    for (auto& message : batchMessages) {
        SentOriginalMessages.emplace(std::move(message));
    }
}

void TWriteSessionImpl::SendStandardBlock(
        const TBlock& block,
        Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest)
{
    Y_ABORT_UNLESS(Lock.IsLocked());
    Y_ABORT_UNLESS(writeRequest);
    Y_ABORT_UNLESS(block.MessageCount == 1);

    for (size_t i = 0; i != block.MessageCount; ++i) {
        Y_ABORT_UNLESS(!OriginalMessagesToSend.empty());

        auto& message = OriginalMessagesToSend.front();
        if (writeRequest->messages_size() == 0) {
            SetWriteContext(*writeRequest, message.WriteContext);
        }
        auto* msgData = writeRequest->add_messages();

        msgData->set_seq_no(GetSeqNoImpl(message.Id));
        *msgData->mutable_created_at() =
            ::google::protobuf::util::TimeUtil::MillisecondsToTimestamp(message.CreatedAt.MilliSeconds());

        for (auto& [k, v] : message.MessageMeta) {
            auto* pair = msgData->add_metadata_items();
            pair->set_key(TStringType{k});
            pair->set_value(TStringType{v});
        }
        SentOriginalMessages.emplace(std::move(message));
        OriginalMessagesToSend.pop_front();

        msgData->set_uncompressed_size(block.OriginalSize);
        if (block.Compressed) {
            msgData->set_data(block.Data.data(), block.Data.size());
        } else {
            for (auto& buffer : block.OriginalDataRefs) {
                msgData->set_data(buffer.data(), buffer.size());
            }
        }
    }
}

void TWriteSessionImpl::ScheduleSendImpl() {
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (SendImplScheduled) {
        return;
    }

    PendingSendTask = [cbContext = SelfContext] {
        if (auto self = cbContext->Pin()) {
            self->WithActions([&](TActions& actions) {
                self->SendImplScheduled = false;
                self->SendImpl(actions);
            });
        }
    };
    SendImplScheduled = true;
}

void TWriteSessionImpl::PostSendTask() {
    IExecutor::TFunction task;
    {
        std::lock_guard guard(Lock);
        task.swap(PendingSendTask);
    }
    if (task) {
        CompressionExecutor->Post(std::move(task));
    }
}

void TWriteSessionImpl::SendImpl(TActions& actions) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    // Split ready blocks into requests bounded by the driver's outbound limit.
    while (IsReadyToSendNextImpl()) {
        TClientMessage clientMessage;
        auto* writeRequest = clientMessage.mutable_write_request();

        ui32 prevCodec = 0;

        NGrpc::TRequestSizeLimiter sizeLimiter(2, NGrpc::GetMaxGrpcMessageSize(*Connections));

        // Send blocks while we can without messages reordering.
        while (IsReadyToSendNextImpl()) {
            const auto& block = PackedMessagesToSend.top();
            Y_ABORT_UNLESS(block.Valid);
            if (writeRequest->messages_size() > 0 && prevCodec != block.CodecID) {
                break;
            }
            if (TxIsChanged(writeRequest)) {
                break;
            }
            if (DeferredPublishIsChanged(*writeRequest)) {
                break;
            }

            const size_t blockSize = NGrpc::EstimateTopicWriteRequestBlockSize(block, OriginalMessagesToSend, sizeLimiter.Empty());
            if (!sizeLimiter.CanAdd(blockSize)) {
                break;
            }

            prevCodec = block.CodecID;
            writeRequest->set_codec(static_cast<i32>(block.CodecID));

            const bool sendAsBatchBlock = block.MessageCount > 1;

            if (sendAsBatchBlock) {
                SendBatchBlock(block, writeRequest);
            } else {
                SendStandardBlock(block, writeRequest);
            }

            TBlock moveBlock;
            moveBlock.Move(block);
            SentPackedMessage.emplace(std::move(moveBlock));
            PackedMessagesToSend.pop();
            sizeLimiter.Add(blockSize);
        }
        UpdateTokenIfNeededImpl(actions);
        LOG_LAZY(DbDriverState->Log,
            TLOG_DEBUG,
            LogPrefixImpl() << "Send " << writeRequest->messages_size() << " message(s) ("
                << OriginalMessagesToSend.size() << " left), first sequence number is "
                << writeRequest->messages(0).seq_no()
        );
        const size_t requestMemoryUsage = clientMessage.SpaceUsedLong();
        WriteToProcessorImpl(actions, std::move(clientMessage), requestMemoryUsage);
    }
}

// Client method, no Lock
bool TWriteSessionImpl::Close(TDuration closeTimeout) {
    if (Aborting || EventsQueue->IsClosed()) {
        return false;
    }
    WithActions([&](TActions& actions) {
        LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Write session: close. Timeout " << closeTimeout);
        // Messages buffered in CurrentBatch are not yet in OriginalMessagesToSend,
        // so the wait loop below would not see them. Flush them to avoid losing
        // a partially filled batch on close.
        if (!Aborting && !CurrentBatch.Empty()) {
            WriteBatchImpl(actions);
        }
    });
    PostSendTask();
    auto startTime = TInstant::Now();
    auto remaining = closeTimeout;
    bool ready;
    std::shared_ptr<TCloseNotification> notification;
    while (remaining > TDuration::Zero()) {
        {
            std::lock_guard guard(Lock);
            if (Aborting || (OriginalMessagesToSend.empty() && SentOriginalMessages.empty())) {
                break;
            }
        }
        remaining = closeTimeout - (TInstant::Now() - startTime);
        Sleep(Min(TDuration::MilliSeconds(100), remaining));
    }
    {
        std::lock_guard guard(Lock);
        // A transport failure may already have published the terminal event.
        if (EventsQueue->IsClosed()) {
            return false;
        }
        ready = !Aborting && OriginalMessagesToSend.empty() && SentOriginalMessages.empty();
        notification = PrepareCloseImpl(TSessionClosedEvent(EStatus::SUCCESS, NYdb::NIssue::TIssues{}));
        if (ready) {
            LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Write session: gracefully shut down, all writes complete");
        } else {
            LOG_LAZY(DbDriverState->Log, TLOG_WARNING, LogPrefixImpl() << "Write session: could not confirm all writes in time or session aborted, perform hard shutdown");
        }
    }
    notification->Deliver();
    return ready;
}

void TWriteSessionImpl::HandleWakeUpImpl(TActions& actions) {
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (Aborting.load()) {
        return;
    }
    FlushWriteIfRequiredImpl(actions);
    SendImpl(actions);
    auto callback = [cbContext = SelfContext] (bool ok)
    {
        if (!ok) {
            return;
        }
        if (auto self = cbContext->Pin()) {
            self->WithActions([&](TActions& actions) { self->HandleWakeUpImpl(actions); });
            self->PostSendTask();
        }
    };
    if (TInstant::Now() - LastTokenUpdate > UPDATE_TOKEN_PERIOD) {
        LastTokenUpdate = TInstant::Now();
        UpdateTokenIfNeededImpl(actions);
    }

    const auto flushAfter = CurrentBatch.StartedAt == TInstant::Zero()
        ? WakeupInterval
        : WakeupInterval - Min(Now() - CurrentBatch.StartedAt, WakeupInterval);
    actions.emplace_back([this, flushAfter, callback = std::move(callback)]() mutable {
        Connections->ScheduleCallback(flushAfter, std::move(callback));
    });
}

void TWriteSessionImpl::UpdateTimedCountersImpl() {
    Y_ABORT_UNLESS(Lock.IsLocked());

    auto now = TInstant::Now();
    auto delta = (now - LastCountersUpdateTs).MilliSeconds();
    double percent = 100.0 / Settings.MaxMemoryUsage_;

    Counters->TotalBytesInflightUsageByTime->Collect(*Counters->BytesInflightTotal * percent, delta);
    Counters->UncompressedBytesInflightUsageByTime->Collect(*Counters->BytesInflightUncompressed * percent, delta);
    Counters->CompressedBytesInflightUsageByTime->Collect(*Counters->BytesInflightCompressed * percent, delta);

    *Counters->CurrentSessionLifetimeMs = (TInstant::Now() - SessionStartedTs).MilliSeconds();
    LastCountersUpdateTs = now;
    if (LastCountersLogTs == TInstant::Zero() || TInstant::Now() - LastCountersLogTs > TDuration::Seconds(60)) {
        LastCountersLogTs = TInstant::Now();

#define LOG_COUNTER(counter)                                            \
    << " " Y_STRINGIZE(counter) ": "                                    \
    << Counters->counter->Val()                                        \
        /**/

        LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl()
            << "Counters: {"
            LOG_COUNTER(Errors)
            LOG_COUNTER(CurrentSessionLifetimeMs)
            LOG_COUNTER(BytesWritten)
            LOG_COUNTER(MessagesWritten)
            LOG_COUNTER(BytesWrittenCompressed)
            LOG_COUNTER(BytesInflightUncompressed)
            LOG_COUNTER(BytesInflightCompressed)
            LOG_COUNTER(BytesInflightTotal)
            LOG_COUNTER(MessagesInflight)
            << " }"
        );

#undef LOG_COUNTER
    }
}

auto TWriteSessionImpl::AbortImpl() -> TPendingWrites {
    Y_ABORT_UNLESS(Lock.IsLocked());

    if (Aborting.exchange(1)) {
        return {};
    }
    LOG_LAZY(DbDriverState->Log, TLOG_DEBUG, LogPrefixImpl() << "Write session: aborting");
    ++ConnectionGeneration;
    return {std::move(Txs), std::move(WrittenInDeferred),
            std::move(OriginalMessagesToSend), std::move(SentOriginalMessages),
            std::move(DescribePartitionContext), std::move(ConnectContext),
            std::move(ConnectTimeoutContext), std::move(ConnectDelayContext),
            std::move(ClientContext), std::move(Processor)};
}

void TWriteSessionImpl::CloseOnDriverStopImpl(TActions& actions) {
    CloseImpl(actions, EStatus::CLIENT_CANCELLED, {NIssue::TIssue("Client is stopped")});
}

void TWriteSessionImpl::TPendingWrites::CancelTransport() {
    NYdb::NTopic::Cancel(Describe);
    NYdb::NTopic::Cancel(Connect);
    NYdb::NTopic::Cancel(Timeout);
    NYdb::NTopic::Cancel(Delay);
    if (Processor) {
        Processor->Cancel();
        Processor = nullptr;
    }
    Describe.reset();
    Connect.reset();
    Timeout.reset();
    Delay.reset();
    NYdb::NTopic::Cancel(Client);
    Client.reset();
}

void TWriteSessionImpl::TPendingWrites::Cancel() {
    // Both counts are frozen once the session has stopped accepting writes and acks.
    for (const auto& [_, txInfo] : Transactions) {
        if (txInfo->WriteCount != txInfo->AckCount) {
            txInfo->AllAcksReceived.SetValue(MakeSessionExpiredError());
        }
    }
    std::unordered_map<std::shared_ptr<TDeferredPublicationAckState>, ui64> unackedByState;
    for (const auto& [_, deferred] : Deferred) {
        if (deferred.AckState) {
            unackedByState[deferred.AckState] += deferred.UnackedCount;
        }
    }
    for (const auto& [state, unackedCount] : unackedByState) {
        state->OnUnackedAbort(unackedCount);
    }
    for (auto& message : Queued) {
        if (auto complete = message.TakeFlushCompletion(false)) {
            complete();
        }
    }
    while (!Sent.empty()) {
        if (auto complete = Sent.front().TakeFlushCompletion(false)) {
            complete();
        }
        Sent.pop();
    }
}

std::shared_ptr<TWriteSessionImpl::TCloseNotification> TWriteSessionImpl::PrepareCloseImpl(TSessionClosedEvent event) {
    Y_ABORT_UNLESS(Lock.IsLocked());
    if (EventsQueue->IsClosed()) {
        return {};
    }
    LOG_LAZY(DbDriverState->Log, TLOG_INFO, LogPrefixImpl() << "Write session will now close");
    auto waiter = EventsQueue->PrepareClose(event);
    return std::make_shared<TCloseNotification>(TCloseNotification{
        EventsQueue, InitSeqNoPromise, std::move(event), std::move(waiter), AbortImpl(), InitSeqNo});
}

void TWriteSessionImpl::CloseImpl(TActions& actions, EStatus code, NYdb::NIssue::TIssues&& issues) {
    if (auto notification = PrepareCloseImpl(TSessionClosedEvent(code, std::move(issues)))) {
        actions.emplace_back([notification = std::move(notification)] { notification->Deliver(); });
    }
}

TWriteSessionImpl::~TWriteSessionImpl() {
    WithActions([&](TActions& actions) {
        if (EventsQueue && !Aborting) {
            CloseImpl(actions, EStatus::SUCCESS, {});
        }
    });
}

} // namespace NYdb::NTopic
