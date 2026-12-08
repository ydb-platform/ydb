#pragma once

#include "transaction.h"
#include "deferred_publication_ack_tracker.h"
#include "writer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/topic/common/callback_context.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/common.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/topic_impl.h>

#include <util/generic/buffer.h>
#include <util/generic/intrlist.h>

#include <variant>

namespace NYdb::inline Dev::NTopic {

bool IsInactivePartitionError(EStatus status, const NIssue::TIssues& issues);

class TWriteSessionEventsQueue: public TBaseSessionEventsQueue<TWriteSessionSettings, TWriteSessionEvent::TEvent, TSessionClosedEvent, IExecutor> {
    using TParent = TBaseSessionEventsQueue<TWriteSessionSettings, TWriteSessionEvent::TEvent, TSessionClosedEvent, IExecutor>;

public:
    TWriteSessionEventsQueue(const TWriteSessionSettings& settings)
    : TParent(settings)
    {}

    void PushEvent(TEventInfo eventInfo) {
        if (Closed || ApplyHandler(eventInfo)) {
            return;
        }

        TWaiter waiter;
        {
            std::lock_guard guard(Mutex);
            Events.emplace(std::move(eventInfo));
            waiter = PopWaiterImpl();
        }
        waiter.Signal(); // Does nothing if waiter is empty.
    }

    std::optional<TEvent> GetEvent(bool block = false) {
        std::optional<TEventInfo> eventInfo;
        {
            std::lock_guard<std::mutex> guard(Mutex);
            if (block) {
                WaitEventsImpl();
            }
            if (HasEventsImpl()) {
                eventInfo = GetEventImpl();
            } else {
                return std::nullopt;
            }
        }
        eventInfo->OnUserRetrievedEvent();
        return std::move(eventInfo->Event);
    }

    std::vector<TEvent> GetEvents(bool block = false, std::optional<size_t> maxEventsCount = std::nullopt) {
        std::vector<TEventInfo> eventInfos;
        {
            std::lock_guard guard(Mutex);
            if (block) {
                WaitEventsImpl();
            }
            eventInfos.reserve(Min(Events.size() + CloseEvent.has_value(), maxEventsCount ? *maxEventsCount : std::numeric_limits<size_t>::max()));
            while (!Events.empty()) {
                eventInfos.emplace_back(GetEventImpl());
                if (maxEventsCount && eventInfos.size() >= *maxEventsCount) {
                    break;
                }
            }
            if (CloseEvent && Events.empty() && (!maxEventsCount || eventInfos.size() < *maxEventsCount)) {
                eventInfos.push_back({*CloseEvent});
            }
        }

        std::vector<TEvent> result;
        result.reserve(eventInfos.size());
        for (TEventInfo& eventInfo : eventInfos) {
            eventInfo.OnUserRetrievedEvent();
            result.emplace_back(std::move(eventInfo.Event));
        }
        return result;
    }

    TWaiter PrepareClose(const TSessionClosedEvent& event) {
        std::lock_guard guard(Mutex);
        CloseEvent = event;
        Closed = true;
        return TWaiter(Waiter.ExtractPromise(), this);
    }

    void NotifyClosed(const TSessionClosedEvent& event) {
        TEventInfo info(event);
        ApplyHandler(info);
    }

    void Close(const TSessionClosedEvent& event) {
        auto waiter = PrepareClose(event);
        NotifyClosed(event);
        waiter.Signal();
    }

private:
    struct THandlersVisitor : public TParent::TBaseHandlersVisitor {
        using TParent::TBaseHandlersVisitor::TBaseHandlersVisitor;

#define DECLARE_HANDLER(type, handler, answer)                      \
        bool operator()(type&) {                                    \
            if (this->PushHandler<type>(                            \
                std::move(TParent::TBaseHandlersVisitor::Event),    \
                this->Settings.EventHandlers_.handler,              \
                this->Settings.EventHandlers_.CommonHandler_)) {    \
                return answer;                                      \
            }                                                       \
            return false;                                           \
        }                                                           \
        /**/
        DECLARE_HANDLER(TWriteSessionEvent::TAcksEvent, AcksHandler_, true);
        DECLARE_HANDLER(TWriteSessionEvent::TReadyToAcceptEvent, ReadyToAcceptHandler_, true);
        DECLARE_HANDLER(TSessionClosedEvent, SessionClosedHandler_, false); // Not applied

#undef DECLARE_HANDLER
        bool Visit() {
            return std::visit(*this, Event);
        }
    };

    bool ApplyHandler(TEventInfo& eventInfo) {
        THandlersVisitor visitor(Settings, eventInfo.Event);
        return visitor.Visit();
    }

    TEventInfo GetEventImpl() { // Assumes that we're under lock and that the event queue has events.
        Y_ASSERT(HasEventsImpl());
        if (!Events.empty()) {
            TEventInfo event = std::move(Events.front());
            Events.pop();
            RenewWaiterImpl();
            return event;
        }
        Y_ASSERT(CloseEvent);
        return {*CloseEvent};
    }
};

struct TMemoryUsageChange {
    bool WasOk; //!< MemoryUsage <= Config.MaxMemoryUsage_ before update
    bool NowOk; //!< Same, only after update
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TWriteSessionImpl

// WriteRequest.write_context is a oneof: either tx or deferred_publish, never both.
using TWriteContext = std::variant<std::monostate, TTransactionId, TDeferredPublication>;

class TWriteSessionImpl : public TContinuationTokenIssuer,
                          public TEnableSelfContext<TWriteSessionImpl> {
private:
    friend class TWriteSession;
    friend class TSimpleBlockingWriteSession;
    friend struct TProducerRetryPolicyTestHelper;
    friend struct TWriteSessionMetricsTestHelper;
    friend struct TBlockingWriterBufferMetricsTestHelper;

private:
    using TClientMessage = Ydb::Topic::StreamWriteMessage::FromClient;
    using TServerMessage = Ydb::Topic::StreamWriteMessage::FromServer;
    using IWriteSessionConnectionProcessorFactory =
            TTopicClient::TImpl::IWriteSessionConnectionProcessorFactory;
    using IProcessor = IWriteSessionConnectionProcessorFactory::IProcessor;

    struct TMessage {
        uint64_t Id;
        TInstant CreatedAt;
        std::string_view DataRef;
        std::optional<ECodec> Codec;
        ui32 OriginalSize; // only for coded messages
        std::vector<std::pair<std::string, std::string>> MessageMeta;
        TWriteContext WriteContext;
        TWriterMessageMetricsPtr Metrics;

        TMessage(uint64_t id, const TInstant& createdAt, std::string_view data, std::optional<ECodec> codec,
                 ui32 originalSize, const std::vector<std::pair<std::string, std::string>>& messageMeta,
                 TWriteContext&& writeContext, TWriterMessageMetricsPtr metrics)
            : Id(id)
            , CreatedAt(createdAt)
            , DataRef(data)
            , Codec(codec)
            , OriginalSize(originalSize)
            , MessageMeta(messageMeta)
            , WriteContext(std::move(writeContext))
            , Metrics(std::move(metrics))
        {}
    };

    struct TMessageBatch {
        TBuffer Data;
        std::vector<TMessage> Messages;
        uint64_t CurrentSize = 0;
        TInstant StartedAt = TInstant::Zero();
        bool Acquired = false;
        bool FlushRequested = false;

        void Add(uint64_t id, const TInstant& createdAt, std::string_view data, std::optional<ECodec> codec, ui32 originalSize,
                 const std::vector<std::pair<std::string, std::string>>& messageMeta,
                 TWriteContext&& writeContext, TWriterMessageMetricsPtr metrics) {
            if (StartedAt == TInstant::Zero())
                StartedAt = TInstant::Now();
            CurrentSize += codec ? originalSize : data.size();
            Messages.emplace_back(id, createdAt, data, codec, originalSize, messageMeta, std::move(writeContext), std::move(metrics));
            Acquired = false;
        }

        bool HasCodec() const {
            return Messages.empty() ? false : Messages.front().Codec.has_value();
        }

        bool Acquire() {
            if (Acquired || Messages.empty())
                return false;
            auto currSize = Data.size();
            Data.Append(Messages.back().DataRef.data(), Messages.back().DataRef.size());
            Messages.back().DataRef = std::string_view(Data.data() + currSize, Data.size() - currSize);
            Acquired = true;
            return true;
        }

        bool Empty() const noexcept {
            return CurrentSize == 0 && Messages.empty();
        }

        void Reset() {
            StartedAt = TInstant::Zero();
            Messages.clear();
            Data.Clear();
            Acquired = false;
            CurrentSize = 0;
            FlushRequested = false;
        }
    };

    struct TBlock {
        size_t Offset = 0; //!< First message sequence number in the block
        size_t MessageCount = 0;
        size_t PartNumber = 0;
        size_t OriginalSize = 0;
        size_t OriginalMemoryUsage = 0;
        ui32 CodecID = static_cast<ui32>(ECodec::RAW);
        mutable std::vector<std::string_view> OriginalDataRefs;
        mutable std::vector<TInstant> CreatedAt;
        mutable std::vector<std::optional<std::string>> MessageKeys;
        mutable TBuffer Data;
        bool Compressed = false;
        mutable bool Valid = true;

        TBlock& operator=(TBlock&&) = default;
        TBlock(TBlock&&) = default;
        TBlock() = default;

        //For taking ownership by copying from const object, f.e. lambda -> std::function, priority_queue
        void Move(const TBlock& rhs) {
            Offset = rhs.Offset;
            MessageCount = rhs.MessageCount;
            PartNumber = rhs.PartNumber;
            OriginalSize = rhs.OriginalSize;
            OriginalMemoryUsage = rhs.OriginalMemoryUsage;
            CodecID = rhs.CodecID;
            OriginalDataRefs.swap(rhs.OriginalDataRefs);
            CreatedAt.swap(rhs.CreatedAt);
            MessageKeys.swap(rhs.MessageKeys);
            Data.Swap(rhs.Data);
            Compressed = rhs.Compressed;

            rhs.Data.Clear();
            rhs.OriginalDataRefs.clear();
            rhs.CreatedAt.clear();
            rhs.MessageKeys.clear();
        }
    };

    struct TOriginalMessage {
        uint64_t Id;
        TInstant CreatedAt;
        size_t Size;
        std::vector<std::pair<std::string, std::string>> MessageMeta;
        TWriteContext WriteContext;
        TWriterMessageMetricsPtr Metrics;
        NThreading::TPromise<bool> FlushPromise;
        std::shared_ptr<TGRpcConnectionsImpl> FlushPromiseConnections;
        bool ConfirmableOnTransport = true;

        TOriginalMessage(const uint64_t id, const TInstant createdAt, const size_t size,
                         TWriteContext&& writeContext = std::monostate{})
            : Id(id)
            , CreatedAt(createdAt)
            , Size(size)
            , WriteContext(std::move(writeContext))
        {}

        TOriginalMessage(const uint64_t id, const TInstant createdAt, const size_t size,
                         std::vector<std::pair<std::string, std::string>>&& messageMeta,
                         TWriteContext&& writeContext = std::monostate{})
            : Id(id)
            , CreatedAt(createdAt)
            , Size(size)
            , MessageMeta(std::move(messageMeta))
            , WriteContext(std::move(writeContext))
        {}

        TOriginalMessage(TOriginalMessage&&) noexcept = default;
        TOriginalMessage& operator=(TOriginalMessage&&) noexcept = default;

        ~TOriginalMessage() {
            CompleteFlush(true);
        }

        void InitFlushPromise(const std::shared_ptr<TGRpcConnectionsImpl>& connections) {
            FlushPromise = NThreading::NewPromise<bool>();
            FlushPromiseConnections = connections;
        }

        void CompleteFlush(bool value) noexcept {
            if (!FlushPromise.Initialized()) {
                return;
            }

            NThreading::TPromise<bool> promise;
            FlushPromise.Swap(promise);
            auto connections = std::move(FlushPromiseConnections);
            connections->PostToResponseQueue([promise = std::move(promise), value]() mutable {
                promise.TrySetValue(value);
            });
        }
    };

    //! Block comparer, makes block with smallest offset (first sequence number) appear on top of the PackedMessagesToSend priority queue
    struct Greater {
        bool operator() (const TBlock& lhs, const TBlock& rhs) {
            return lhs.Offset > rhs.Offset;
        }
    };

    struct THandleResult {
        bool DoRestart = false;
        TDuration StartDelay = TDuration::Zero();
        bool DoStop = false;
        bool DoSetSeqNo = false;
    };
    struct TProcessSrvMessageResult {
        THandleResult HandleResult;
        std::optional<uint64_t> InitSeqNo;
        std::vector<TWriteSessionEvent::TEvent> Events;
        bool Ok = true;
    };

    struct TPartitionLocation {
        TEndpointKey Endpoint;
        i64 Generation;
    };

    struct TTransactionInfo {
        TSpinLock Lock;
        bool Subscribed = false;
        NThreading::TPromise<TStatus> AllAcksReceived;
        bool CommitCalled = false;
        ui64 WriteCount = 0;
        ui64 AckCount = 0;
    };

    using TTransactionInfoPtr = std::shared_ptr<TTransactionInfo>;

    struct TDeferredInFlightWrite {
        std::shared_ptr<TDeferredPublicationAckState> AckState;
        uint64_t IntPublicationId = 0;
        std::optional<std::string> ExtPublicationId;
        // Number of StreamWrite acks still expected for this seqNo (duplicate seqNo => > 1).
        ui64 UnackedCount = 0;
    };

    struct TPendingWrites;
    struct TCloseNotification;

    THandleResult OnErrorImpl(NYdb::TPlainStatus&& status, std::optional<EStatus> underlyingStatus = std::nullopt);

public:
    TWriteSessionImpl(const TWriteSessionSettings& settings,
            std::shared_ptr<TTopicClient::TImpl> client,
            std::shared_ptr<TGRpcConnectionsImpl> connections,
            TDbDriverStatePtr dbDriverState,
            bool closeOnInactivePartition,
            std::shared_ptr<TWriterMetrics> writerMetrics,
            bool producerSubsession);

    std::optional<TWriteSessionEvent::TEvent> GetEvent(bool block = false);
    std::vector<TWriteSessionEvent::TEvent> GetEvents(bool block = false,
                                                  std::optional<size_t> maxEventsCount = std::nullopt);
    NThreading::TFuture<uint64_t> GetInitSeqNo();
    NThreading::TFuture<bool> Flush();

    void Write(TContinuationToken&& continuationToken, TWriteMessage&& message);

    void Write(TContinuationToken&&, std::string_view, std::optional<uint64_t> seqNo = std::nullopt,
               std::optional<TInstant> createTimestamp = std::nullopt) {
        Y_UNUSED(seqNo);
        Y_UNUSED(createTimestamp);
        Y_ABORT("Do not use this method");
    };

    void WriteEncoded(TContinuationToken&& continuationToken, TWriteMessage&& message);

    void WriteEncoded(TContinuationToken&&, std::string_view, ECodec, ui32,
                      std::optional<uint64_t> seqNo = std::nullopt, std::optional<TInstant> createTimestamp = std::nullopt) {
        Y_UNUSED(seqNo);
        Y_UNUSED(createTimestamp);
        Y_ABORT("Do not use this method");
    }


    NThreading::TFuture<void> WaitEvent();

    // Empty maybe - block till all work is done. Otherwise block at most at closeTimeout duration.
    bool Close(TDuration closeTimeout = TDuration::Max());

    TWriterCounters::TPtr GetCounters() {Y_ABORT("Unimplemented"); } //ToDo - unimplemented;

    bool IsDeferredPublicationRejected() const noexcept {
        return DeferredPublicationRejected.load(std::memory_order_relaxed);
    }

    const TWriteSessionSettings& GetSettings() const {
        return Settings;
    }

    ~TWriteSessionImpl(); // will not call close - destroy everything without acks

private:

    TStringBuilder LogPrefixImpl() const;

    TString MakeOnAckPlainLogMessage(ui64 seqNo) const;
    TString MakeOnAckTxLogMessage(ui64 seqNo, const TTransactionId& txId, ui64 writeCount, ui64 ackCount) const;
    TString MakeOnAckDeferredLogMessage(
        ui64 seqNo,
        const TDeferredInFlightWrite& deferred,
        ui64 writeCount,
        ui64 ackCount) const;

    void UpdateTokenIfNeededImpl();
    void UpdateTokenImpl(const NThreading::TFuture<std::string>& future);

    void WriteInternal(TContinuationToken&& continuationToken, TWriteMessage&& message,
                       TWriterMessageMetricsPtr messageMetrics = {},
                       TWriterMetrics::TWaitStart bufferWaitStart = {});

    struct TBufferWaiter : TIntrusiveListItem<TBufferWaiter> {
        explicit TBufferWaiter(TWriteSessionImpl& session) noexcept;
        ~TBufferWaiter();
        void Begin();
        TWriterMetrics::TWaitStart TakeStart();

        TWriteSessionImpl& Session;
        bool Armed = false;
        TWriterMetrics::TWaitStart StartedAt; // Protected by BufferWaitersLock when armed.
    };

    void UpdateBufferWaitersImpl();
    void MarkDeferredPublicationRejection();
    void FlushWriteIfRequiredImpl();
    size_t WriteBatchImpl();
    void Start(const TDuration& delay);
    void InitWriter();

    void OnConnect(TPlainStatus&& st, typename IProcessor::TPtr&& processor,
                const NYdbGrpc::IQueueClientContextPtr& connectContext);
    void OnConnectTimeout(const NYdbGrpc::IQueueClientContextPtr& connectTimeoutContext);
    void ResetForRetryImpl();
    TWriterMetrics::ERetryDecision PublishPendingRetryErrorImpl(TWriterMetrics::ERetryDecision decision);
    THandleResult RestartImpl(const TPlainStatus& status,
                              std::optional<TWriterMetrics::EErrorType> errorType = std::nullopt,
                              std::optional<EStatus> underlyingStatus = std::nullopt,
                              std::optional<size_t> errorGeneration = std::nullopt,
                              bool recordMetrics = true);
    void Connect(const TDuration& delay);
    void InitImpl();
    void ReadFromProcessor(); // Assumes that we're under lock.
    // Assumes that we're under lock. firstNewMessage indexes the first
    // original record appended to the sent queue for this request.
    void WriteToProcessorImpl(TClientMessage&& req, size_t requestMemoryUsage = 0,
        std::optional<size_t> firstNewMessage = {});
    void OnReadDone(NYdbGrpc::TGrpcStatus&& grpcStatus, size_t connectionGeneration);
    void FinishRead(TPlainStatus&& errorStatus, TProcessSrvMessageResult& result, size_t connectionGeneration);
    void OnWriteDone(NYdbGrpc::TGrpcStatus&& status, size_t connectionGeneration);
    void OnWriteRequestDone(size_t requestMemoryUsage);
    bool TryIssueContinuationTokenImpl();
    TProcessSrvMessageResult ProcessServerMessageImpl(TWriterMetrics::TWaitStart receivedAt);
    TMemoryUsageChange OnMemoryUsageChangedImpl(i64 diff);
    TBuffer CompressBufferImpl(std::vector<std::string_view>& data, ECodec codec, i32 level);
    void CompressImpl(TBlock&& block);
    void OnCompressed(TBlock&& block, bool isSyncCompression=false);
    TMemoryUsageChange OnCompressedImpl(TBlock&& block);

    //std::string GetDebugIdentity() const;
    TClientMessage GetInitClientMessage();
    bool CleanupOnAcknowledgedImpl(uint64_t id, TWriterMetrics::TWaitStart receivedAt,
        TWriterMetrics::TAckBatch& ackBatch);
    bool IsReadyToSendNextImpl() const;
    uint64_t GetNextIdImpl(const std::optional<uint64_t>& seqNo);
    uint64_t GetSeqNoImpl(uint64_t id);
    uint64_t GetIdImpl(uint64_t seqNo);
    void ScheduleSendImpl();
    void PostSendTask();
    void SendImpl();
    void SendBatchBlock(const TBlock& block, Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest);
    void SendStandardBlock(const TBlock& block, Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest);
    void CloseWriterGauges() noexcept;
    [[nodiscard]] TPendingWrites AbortImpl();
    void DeactivateWriterGauges() noexcept;
    void CloseImpl(EStatus statusCode, NYdb::NIssue::TIssues&& issues);
    void CloseImpl(EStatus statusCode, const std::string& message);
    void CloseImpl(TPlainStatus&& status);

    void OnErrorResolved() {
        RetryState = nullptr;
        KeepRetryStateUntilAck = false;
    }
    void CheckHandleResultImpl(THandleResult& result);
    void ProcessHandleResult(THandleResult& result);
    void HandleWakeUpImpl();
    void UpdateTimedCountersImpl();

    void ConnectToPreferredPartitionLocation(const TDuration& delay);
    std::optional<TCloseNotification> OnDescribePartition(
        const TStatus& status, const Ydb::Topic::DescribePartitionResult& proto,
        const NYdbGrpc::IQueueClientContextPtr& describePartitionContext);

    std::optional<TEndpointKey> GetPreferredEndpointImpl(ui32 partitionId, uint64_t partitionNodeId);

    bool TxIsChanged(const Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest) const;
    bool DeferredPublishIsChanged(const Ydb::Topic::StreamWriteMessage_WriteRequest& writeRequest) const;

    void TrySubscribeOnTransactionCommit(TTransactionBase* tx);
    TTransactionInfoPtr GetOrCreateTxInfo(const TTransactionId& txId);
    void TrySignalAllAcksReceived(ui64 seqNo);
    void DeleteTx(const TTransactionId& txId);

private:
    TWriteSessionSettings Settings;
    const bool CloseOnInactivePartition;
    const bool ProducerSubsession;
    const std::shared_ptr<TWriterMetrics> WriterMetrics;
    TWriterBufferMetrics BufferMetrics;
    std::atomic_bool DeferredPublicationRejected = false;
    std::shared_ptr<TTopicClient::TImpl> Client;
    std::shared_ptr<TGRpcConnectionsImpl> Connections;

    std::shared_ptr<IWriteSessionConnectionProcessorFactory> ConnectionFactory;
    TDbDriverStatePtr DbDriverState;
    std::string PrevToken;
    std::atomic_bool UpdateTokenInProgress = false;
    TInstant LastTokenUpdate = TInstant::Zero();
    std::shared_ptr<TWriteSessionEventsQueue> EventsQueue;
    NYdbGrpc::IQueueClientContextPtr ClientContext; // Common client context.
    NYdbGrpc::IQueueClientContextPtr ConnectContext;
    NYdbGrpc::IQueueClientContextPtr ConnectTimeoutContext;
    NYdbGrpc::IQueueClientContextPtr ConnectDelayContext;
    NYdbGrpc::IQueueClientContextPtr DescribePartitionContext;
    struct TRetryError {
        size_t ConnectionGeneration;
        EStatus Status;
        std::optional<TWriterMetrics::EErrorType> Type;
        std::shared_ptr<NYdbGrpc::TRequestStart> Start;
    };
    size_t ConnectionGeneration = 0;
    std::optional<TRetryError> PendingRetryError;
    size_t ConnectionAttemptsDone = 0;
    TAdaptiveLock Lock;
    IProcessor::TPtr Processor;
    IRetryPolicy::IRetryState::TPtr RetryState;
    bool KeepRetryStateUntilAck = false;
    std::shared_ptr<TServerMessage> ServerMessage; // Server message to write server response to.

    std::string SessionId;
    IExecutor::TPtr CompressionExecutor;
    size_t MemoryUsage = 0; //!< Estimated amount of memory used
    bool FirstTokenSent = false;
    // Queuing a protobuf can exceed the limit while a token is still outstanding.
    bool ContinuationTokenIssued = false;
    // A token wait must be able to time out while Lock is held, for example
    // by synchronous compression. Only token wait bookkeeping uses this lock.
    std::mutex BufferWaitersLock;
    bool WaitingForBufferSpace = false;
    TIntrusiveList<TBufferWaiter> BufferWaiters;

    TMessageBatch CurrentBatch;

    std::deque<TOriginalMessage> OriginalMessagesToSend;
    std::priority_queue<TBlock, std::vector<TBlock>, Greater> PackedMessagesToSend;
    //! Messages that are sent but yet not acknowledged
    std::deque<TOriginalMessage> SentOriginalMessages;
    std::queue<TBlock> SentPackedMessage;

    const size_t MaxBlockSize = std::numeric_limits<size_t>::max();
    const size_t MaxBlockMessageCount;
    bool Connected = false;
    bool Started = false;
    std::atomic<bool> SendImplScheduled = false;
    IExecutor::TFunction PendingSendTask;
    std::atomic<int> Aborting = 0;
    bool SessionEstablished = false;
    bool BatchingSupported = false;
    ui32 PartitionId = 0;
    TPartitionLocation PreferredPartitionLocation = {};
    uint64_t NextId = 0;
    std::optional<uint64_t> InitSeqNo;
    std::optional<bool> AutoSeqNoMode;

    NThreading::TPromise<uint64_t> InitSeqNoPromise;
    std::atomic<TWriterMetrics::TClock::time_point> InitSeqNoReceivedAt{};
    bool InitSeqNoSetDone = false;
    TInstant SessionStartedTs;
    TInstant LastCountersUpdateTs = TInstant::Zero();
    TInstant LastCountersLogTs;
    TWriterCounters::TPtr Counters;
    TDuration WakeupInterval;

    // Set by the write session, if Settings.DirectWriteToPartition is true and Settings.PartitionId is unset. Otherwise ignored.
    std::optional<uint64_t> DirectWriteToPartitionId;
protected:
    uint64_t MessagesAcquired = 0;

    std::unordered_map<TTransactionId, TTransactionInfoPtr, THash<TTransactionId>> Txs;
    std::unordered_map<ui64, TTransactionId> WrittenInTx; // SeqNo -> TxId
    std::unordered_map<ui64, TDeferredInFlightWrite> WrittenInDeferred; // SeqNo -> deferred write meta (+ UnackedCount)
};

} // namespace NYdb::NTopic
