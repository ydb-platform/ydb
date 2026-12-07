#pragma once

#include "transaction.h"
#include "deferred_publication_ack_tracker.h"

#include <ydb/public/sdk/cpp/src/client/topic/common/callback_context.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/common.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/topic_impl.h>

#include <util/generic/buffer.h>
#include <util/generic/scope.h>

#include <condition_variable>
#include <exception>
#include <set>
#include <thread>
#include <variant>

namespace NYdb::inline Dev::NTopic {

bool IsInactivePartitionError(EStatus status, const NIssue::TIssues& issues);

class TWriteSessionEventsQueue: public TBaseSessionEventsQueue<TWriteSessionSettings, TWriteSessionEvent::TEvent, TSessionClosedEvent, IExecutor> {
    using TParent = TBaseSessionEventsQueue<TWriteSessionSettings, TWriteSessionEvent::TEvent, TSessionClosedEvent, IExecutor>;

public:
    TWriteSessionEventsQueue(const TWriteSessionSettings& settings)
    : TParent(settings)
    {}

    template<class F>
    void RunHandler(F&& invoke) {
        std::unique_lock lock(Mutex);
        if (HandlersStopped) {
            return;
        }
        auto active = ActiveHandlers.insert(std::this_thread::get_id());
        lock.unlock();
        Y_SCOPE_EXIT(this, active) {
            std::lock_guard guard(Mutex);
            ActiveHandlers.erase(active);
            if (HandlersStopped && ActiveHandlers.empty()) {
                HandlersDrained.notify_one();
            }
        };
        invoke();
    }

    void StopHandlers() {
        std::unique_lock lock(Mutex);
        HandlersStopped = true;
        // A peer may need this handler to return. All admitted handlers retain
        // their implementation pin independently of the public session.
        if (!ActiveHandlers.contains(std::this_thread::get_id())) {
            HandlersDrained.wait(lock, [this] { return ActiveHandlers.empty(); });
        }
    }

    struct TNotification {
        TWaiter Waiter;
        IExecutor::TFunction Handler;
    };

    TNotification PrepareEvent(TEventInfo eventInfo) {
        if (Closed) {
            return {};
        }
        auto handler = MakeHandler(eventInfo);
        std::lock_guard guard(Mutex);
        if (Closed) {
            return {};
        }
        if (handler) {
            ++PostingHandlers;
            return {{}, std::move(handler)};
        }
        Events.emplace(std::move(eventInfo));
        return {PopWaiterImpl(), {}};
    }

    void Notify(TNotification notification) {
        if (!notification.Handler) {
            notification.Waiter.Signal();
            return;
        }
        try {
            Settings.EventHandlers_.HandlersExecutor_->Post(std::move(notification.Handler));
        } catch (...) {
            FinishHandlerPost();
            throw;
        }
        FinishHandlerPost();
    }

    void PushEvent(TEventInfo eventInfo) {
        Notify(PrepareEvent(std::move(eventInfo)));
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
        auto handler = MakeHandler(info);
        if (!handler) {
            return;
        }
        {
            std::lock_guard guard(Mutex);
            if (PostingHandlers) {
                PendingCloseHandler = std::move(handler);
                return;
            }
        }
        Settings.EventHandlers_.HandlersExecutor_->Post(std::move(handler));
    }

    void Signal() override {
        if (Closed) {
            CondVar.notify_all();
        } else {
            TParent::Signal();
        }
    }

private:
    struct THandlersVisitor : public TParent::TBaseHandlersVisitor {
        using TParent::TBaseHandlersVisitor::TBaseHandlersVisitor;

        void Post(const IExecutor::TPtr&, IExecutor::TFunction&& f) override {
            Handler = std::move(f);
        }

#define DECLARE_HANDLER(type, handler)                                              \
        void operator()(type&) {                                                    \
            PushHandler<type>(std::move(Event), Settings.EventHandlers_.handler,    \
                              Settings.EventHandlers_.CommonHandler_);              \
        }
        DECLARE_HANDLER(TWriteSessionEvent::TAcksEvent, AcksHandler_);
        DECLARE_HANDLER(TWriteSessionEvent::TReadyToAcceptEvent, ReadyToAcceptHandler_);
        DECLARE_HANDLER(TSessionClosedEvent, SessionClosedHandler_);
#undef DECLARE_HANDLER

        IExecutor::TFunction Handler;
    };

    IExecutor::TFunction MakeHandler(TEventInfo& eventInfo) {
        THandlersVisitor visitor(Settings, eventInfo.Event);
        std::visit(visitor, eventInfo.Event);
        return std::move(visitor.Handler);
    }

    // Close must submit its handler after every previously admitted Post, without
    // waiting for an inline handler that may itself be calling Close.
    void FinishHandlerPost() {
        IExecutor::TFunction close;
        {
            std::lock_guard guard(Mutex);
            if (--PostingHandlers == 0) {
                close.swap(PendingCloseHandler);
            }
        }
        if (close) {
            Settings.EventHandlers_.HandlersExecutor_->Post(std::move(close));
        }
    }

    std::multiset<std::thread::id> ActiveHandlers;
    std::condition_variable HandlersDrained;
    bool HandlersStopped = false;
    size_t PostingHandlers = 0;
    IExecutor::TFunction PendingCloseHandler;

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

        TMessage(uint64_t id, const TInstant& createdAt, std::string_view data, std::optional<ECodec> codec = {},
                 ui32 originalSize = 0, const std::vector<std::pair<std::string, std::string>>& messageMeta = {},
                 TWriteContext&& writeContext = std::monostate{})
            : Id(id)
            , CreatedAt(createdAt)
            , DataRef(data)
            , Codec(codec)
            , OriginalSize(originalSize)
            , MessageMeta(messageMeta)
            , WriteContext(std::move(writeContext))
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
                 TWriteContext&& writeContext = std::monostate{}) {
            if (StartedAt == TInstant::Zero())
                StartedAt = TInstant::Now();
            CurrentSize += codec ? originalSize : data.size();
            Messages.emplace_back(id, createdAt, data, codec, originalSize, messageMeta, std::move(writeContext));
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
        NThreading::TPromise<bool> FlushPromise;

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

        IExecutor::TFunction TakeFlushCompletion(bool value) {
            if (!FlushPromise.Initialized()) {
                return {};
            }
            return [promise = std::move(FlushPromise), value]() mutable { promise.TrySetValue(value); };
        }
    };

    //! Block comparer, makes block with smallest offset (first sequence number) appear on top of the PackedMessagesToSend priority queue
    struct Greater {
        bool operator() (const TBlock& lhs, const TBlock& rhs) {
            return lhs.Offset > rhs.Offset;
        }
    };

    using TActions = std::vector<IExecutor::TFunction>;

    template <class F>
    void WithActions(F&& prepare) {
        TActions actions;
        std::exception_ptr error;
        try {
            std::lock_guard guard(Lock);
            prepare(actions);
        } catch (...) {
            error = std::current_exception();
        }
        // Earlier mutations may already have committed a write or detached a
        // promise. Run their completions even if a later operation threw.
        for (auto& action : actions) {
            auto run = std::move(action); // drop its captures before the next notification
            try {
                run();
            } catch (...) {
                if (!error) {
                    error = std::current_exception();
                }
            }
        }
        if (error) {
            std::rethrow_exception(error);
        }
    }

    struct TCloseNotification;
    struct THandleResult {
        bool DoRestart = false;
        TDuration StartDelay = TDuration::Zero();
        bool DoStop = false;
        std::shared_ptr<TCloseNotification> Close;
    };
    struct TProcessSrvMessageResult {
        THandleResult HandleResult;
        std::vector<TWriteSessionEvent::TEvent> Events;
        std::optional<TPlainStatus> Error;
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

    THandleResult OnErrorImpl(NYdb::TPlainStatus&& status);

public:
    TWriteSessionImpl(const TWriteSessionSettings& settings,
            std::shared_ptr<TTopicClient::TImpl> client,
            std::shared_ptr<TGRpcConnectionsImpl> connections,
            TDbDriverStatePtr dbDriverState,
            bool closeOnInactivePartition);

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

    void UpdateTokenIfNeededImpl(TActions& actions);
    void UpdateTokenImpl(TActions& actions, const NThreading::TFuture<std::string>& future);

    void WriteInternal(TContinuationToken&& continuationToken, TWriteMessage&& message);

    void FlushWriteIfRequiredImpl(TActions& actions);
    size_t WriteBatchImpl(TActions& actions);
    void Start(const TDuration& delay);
    void InitWriter();

    void OnConnect(TPlainStatus&& st, typename IProcessor::TPtr&& processor,
                const NYdbGrpc::IQueueClientContextPtr& connectContext);
    void OnConnectTimeout(const NYdbGrpc::IQueueClientContextPtr& connectTimeoutContext);
    void ResetForRetryImpl();
    THandleResult RestartImpl(const TPlainStatus& status);
    void Connect(const TDuration& delay);
    void InitImpl(TActions& actions);
    void ReadFromProcessor(size_t generation);
    void WriteToProcessorImpl(TActions& actions, TClientMessage&& req, size_t requestMemoryUsage = 0); // Assumes that we're under lock.
    void OnReadDone(NYdbGrpc::TGrpcStatus&& grpcStatus, size_t connectionGeneration);
    void OnWriteDone(NYdbGrpc::TGrpcStatus&& status, size_t connectionGeneration);
    void OnWriteRequestDone(size_t requestMemoryUsage);
    bool TryIssueContinuationTokenImpl();
    TProcessSrvMessageResult ProcessServerMessageImpl(TActions& actions);
    TMemoryUsageChange OnMemoryUsageChangedImpl(i64 diff);
    TBuffer CompressBufferImpl(std::vector<std::string_view>& data, ECodec codec, i32 level);
    void CompressImpl(TActions& actions, TBlock&& block);
    void OnCompressed(TBlock&& block);
    TMemoryUsageChange OnCompressedImpl(TActions& actions, TBlock&& block);

    //std::string GetDebugIdentity() const;
    TClientMessage GetInitClientMessage();
    bool CleanupOnAcknowledgedImpl(TActions& actions, uint64_t id);
    bool IsReadyToSendNextImpl() const;
    uint64_t GetNextIdImpl(const std::optional<uint64_t>& seqNo);
    uint64_t GetSeqNoImpl(uint64_t id);
    uint64_t GetIdImpl(uint64_t seqNo);
    void ScheduleSendImpl();
    void PostSendTask();
    void SendImpl(TActions& actions);
    void SendBatchBlock(const TBlock& block, Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest);
    void SendStandardBlock(const TBlock& block, Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest);
    [[nodiscard]] TPendingWrites AbortImpl();
    void CloseOnDriverStopImpl(TActions& actions);
    std::shared_ptr<TCloseNotification> PrepareCloseImpl(TSessionClosedEvent event);
    void CloseImpl(TActions& actions, EStatus statusCode, NYdb::NIssue::TIssues&& issues);

    void OnErrorResolved() {
        RetryState = nullptr;
        KeepRetryStateUntilAck = false;
    }
    void ProcessHandleResult(THandleResult& result);
    void HandleWakeUpImpl(TActions& actions);
    void UpdateTimedCountersImpl();

    void ConnectToPreferredPartitionLocation(TActions& actions, const TDuration& delay);
    void OnDescribePartition(
        const TStatus& status, const Ydb::Topic::DescribePartitionResult& proto,
        const NYdbGrpc::IQueueClientContextPtr& describePartitionContext);

    std::optional<TEndpointKey> GetPreferredEndpointImpl(ui32 partitionId, uint64_t partitionNodeId);

    bool TxIsChanged(const Ydb::Topic::StreamWriteMessage_WriteRequest* writeRequest) const;
    bool DeferredPublishIsChanged(const Ydb::Topic::StreamWriteMessage_WriteRequest& writeRequest) const;

    void OnTxWriteImpl(TTransactionBase& tx, const TTransactionId& txId, ui64 seqNo);
    TTransactionInfoPtr GetOrCreateTxInfo(const TTransactionId& txId);
    void TrySignalAllAcksReceived(TActions& actions, ui64 seqNo);
    void DeleteTx(const TTransactionId& txId);

private:
    TWriteSessionSettings Settings;
    const bool CloseOnInactivePartition;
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
    size_t ConnectionGeneration = 0;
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

    TMessageBatch CurrentBatch;

    std::deque<TOriginalMessage> OriginalMessagesToSend;
    std::priority_queue<TBlock, std::vector<TBlock>, Greater> PackedMessagesToSend;
    //! Messages that are sent but yet not acknowledged
    std::queue<TOriginalMessage> SentOriginalMessages;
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
