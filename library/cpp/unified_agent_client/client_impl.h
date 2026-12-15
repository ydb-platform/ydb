#pragma once

#include <library/cpp/unified_agent_client/atomic_throttlers.h>
#include <library/cpp/unified_agent_client/client.h>
#include <library/cpp/unified_agent_client/client_proto_weighing.h>
#include <library/cpp/unified_agent_client/counters.h>
#include <library/cpp/unified_agent_client/logger.h>
#include <library/cpp/unified_agent_client/variant.h>
#include <library/cpp/unified_agent_client/proto/unified_agent.grpc.pb.h>
#include <library/cpp/unified_agent_client/grpc_io.h>

#include <contrib/libs/grpc/include/grpcpp/support/status.h>

#include <library/cpp/logger/global/global.h>

#include <util/generic/deque.h>
#include <util/system/mutex.h>

namespace NUnifiedAgent::NPrivate {
    class TClientSession;
    class TGrpcCall;
    class TForkProtector;

    class TClient: public IClient {
    public:
        explicit TClient(const TClientParameters& parameters, std::shared_ptr<TForkProtector> forkProtector);

        ~TClient() override;

        TClientSessionPtr CreateSession(const TSessionParameters& parameters) override;

        void StartTracing(ELogPriority logPriority) override;

        void FinishTracing() override;

        inline const TIntrusivePtr<TClientCounters>& GetCounters() const noexcept {
            return Counters;
        }

        inline NUnifiedAgentProto::UnifiedAgentService::Stub& GetStub() noexcept {
            return *Stub;
        }

        TScopeLogger CreateSessionLogger();

        inline const TClientParameters& GetParameters() const noexcept {
            return Parameters;
        }

        inline grpc::CompletionQueue& GetCompletionQueue() noexcept {
            return ActiveCompletionQueue->GetCompletionQueue();
        }

        void RegisterSession(TClientSession* session);

        void UnregisterSession(TClientSession* session);

        void PreFork();

        void PostForkParent();

        void PostForkChild();

        void EnsureStarted();

    private:
        void EnsureStartedNoLock();

        void EnsureStoppedNoLock();

    private:
        const TClientParameters Parameters;
        std::shared_ptr<TForkProtector> ForkProtector;
        TIntrusivePtr<TClientCounters> Counters;
        TLog Log;
        TLogger MainLogger;
        TScopeLogger Logger;
        std::shared_ptr<grpc::Channel> Channel;
        std::unique_ptr<NUnifiedAgentProto::UnifiedAgentService::Stub> Stub;
        THolder<TGrpcCompletionQueueHost> ActiveCompletionQueue;
        std::atomic<size_t> SessionLogLabel;
        TVector<TClientSession*> ActiveSessions;
        bool Started;
        bool Destroyed;
        TAdaptiveLock Lock;
        static std::atomic<ui64> Id;
    };

    class TForkProtector {
    public:
        TForkProtector();

        void Register(TClient& client);

        void Unregister(TClient& client);

        static std::shared_ptr<TForkProtector> Get(bool createIfNotExists);

    private:
        static void PreFork();

        static void PostForkParent();

        static void PostForkChild();

    private:
        TVector<TClient*> Clients;
        grpc::internal::GrpcLibrary GrpcInitializer;
        bool Enabled;
        TAdaptiveLock Lock;

        static std::weak_ptr<TForkProtector> Instance;
        static TMutex InstanceLock;
        static bool SubscribedToForks;
    };

    class TClientSession: public IClientSession {
    public:
        TClientSession(const TIntrusivePtr<TClient>& client, const TSessionParameters& parameters);

        ~TClientSession();

        void Send(TClientMessage&& message) override;

        NThreading::TFuture<void> CloseAsync(TInstant deadline) override;

        inline TClient& GetClient() noexcept {
            return *Client;
        }

        inline TScopeLogger& GetLogger() noexcept {
            return Logger;
        }

        inline TClientSessionCounters& GetCounters() noexcept {
            return *Counters;
        }

        inline TAsyncJoiner& GetAsyncJoiner() noexcept {
            return AsyncJoiner;
        }

        void PrepareInitializeRequest(NUnifiedAgentProto::Request& target);

        void PrepareWriteBatchRequest(NUnifiedAgentProto::Request& target);

        void Acknowledge(ui64 seqNo);

        void OnGrpcCallInitialized(const TString& sessionId, ui64 lastSeqNo, const TFMaybe<ui32>& protocolVersion,
            TString bindingToken);

        void OnGrpcCallFinished(const grpc::Status& finishStatus);

        NThreading::TFuture<void> PreFork();

        void PostForkParent();

        void PostForkChild();

        friend class TGrpcCall;

    private:
        enum class EPollingStatus {
            Active,
            Inactive
        };

        struct TCloseRequestedEvent {
            TInstant Deadline;
        };

        struct TMessageReceivedEvent {
            TClientMessage Message;
            size_t Size;
        };

        struct TPurgeWriteQueueStats {
            size_t PurgedMessages{};
            size_t PurgedBytes{};
        };

        using TEvent = std::variant<TCloseRequestedEvent, TMessageReceivedEvent>;

    public:
        struct TPendingMessage {
            TClientMessage Message;
            size_t Size;
            bool Skipped;
            // Pipelined writes may fail before earlier records are acknowledged.
            unsigned Rejections = 0;
            size_t LargestRejectedAdvertisement = 0;
        };

        struct TReceiveLimit {
            // Retry intact, try compaction, then probe before dropping.
            // Reserve one further attempt for a newly advertised larger limit.
            static constexpr unsigned NormalAttempts = 3;
            static constexpr unsigned MaxAttempts = NormalAttempts + 1;

            size_t Bytes = Max<size_t>();
            size_t BatchBytes = Max<size_t>();
            size_t RetryBytes = Max<size_t>();
            ui64 RetrySeqNo = 0;
            bool Confirmed = false;
            bool Changed = false;

            bool CanProbe(const TPendingMessage& message) const {
                const bool larger = Changed && Bytes != Max<size_t>() && Bytes > message.LargestRejectedAdvertisement;
                return message.Rejections < (larger ? MaxAttempts : NormalAttempts);
            }

            bool ShouldCompact(const TPendingMessage& message) const {
                // Revalidate rejected records once on a replacement stream.
                // New arrivals share the confirmed limit on that stream.
                return Confirmed && (!Changed || !message.Rejections || !CanProbe(message));
            }

            void Update(TFMaybe<size_t> value, ui64 firstSeqNo, bool newSession = false) {
                // A stale advertisement can split a batch, but must not
                // shorten a record on a stream without an advertised limit.
                BatchBytes = value.GetOrElse(BatchBytes);
                const auto advertised = value.GetOrElse(Max<size_t>());
                if (RetrySeqNo < firstSeqNo) {
                    *this = {.Bytes = advertised, .BatchBytes = BatchBytes};
                    return;
                }
                Changed = newSession || advertised != Bytes;
                Bytes = advertised;
            }

            void StartProbe(ui64 seqNo) {
                // Earlier writes may still be awaiting an ACK. Charge a
                // rejection to the record we actually tried over the limit.
                RetrySeqNo = seqNo;
                RetryBytes = Max<size_t>();
            }

            bool ObserveRejection(const grpc::Status& status, ui64 firstSeqNo);
        };

        class TRequestBuilder {
        public:
            struct TAddResult;

        public:
            TRequestBuilder(NUnifiedAgentProto::Request &target, size_t RequestPayloadLimitBytes, TReceiveLimit receiveLimit);

            TAddResult TryAddMessage(const TPendingMessage& message, size_t seqNo);

            void ResetCounters();

            inline size_t GetSerializedRequestSize() const {
                return SerializedRequestSize;
            }

            inline size_t GetSerializedRequestLimit() const {
                return SerializedRequestLimit;
            }

            inline size_t GetRequestPayloadSize() const {
                return RequestPayloadSize;
            }

        public:
            struct TAddResult {
                bool LimitExceeded;
                size_t NewRequestPayloadSize;  // == actual value, if !LimitExceeded
                size_t NewSerializedRequestSize;  // == actual value, if !LimitExceeded
                TString FormatError{};
            };

        private:
            size_t SinglePayloadLimit(NPW::TStringField& payload, size_t size);

            struct TMetaItemBuilder {
                size_t ItemIndex;
                size_t ValueIndex{0};
            };

        private:
            NUnifiedAgentProto::Request& Target;
            TFMaybe<NPW::TRequest> PwTarget;
            THashMap<TString, TMetaItemBuilder> MetaItems;
            size_t RequestPayloadSize;
            size_t RequestPayloadLimitBytes;
            size_t SerializedRequestSize;
            TReceiveLimit ReceiveLimit;
            size_t SerializedRequestLimit;
            bool CountersInvalid;
        };

    private:
        void MakeGrpcCall();

        void TouchGrpcCallActivity();

        void ScheduleGrpcCallWatchdog();

        void CheckGrpcCallInactivity();

        void DoClose();

        void BeginClose(TInstant deadline);

        void Poll();

        TPurgeWriteQueueStats PurgeWriteQueue();

        void DoStart();

    private:
        TAsyncJoiner AsyncJoiner;
        TIntrusivePtr<TClient> Client;
        TFMaybe<TString> OriginalSessionId;
        TFMaybe<TString> SessionId;
        TFMaybe<ui32> NegotiatedProtocol;
        TString SessionBindingToken;
        TFMaybe<THashMap<TString, TString>> Meta;
        TScopeLogger Logger;
        bool CloseStarted;
        bool ForcedCloseStarted;
        bool Closed;
        bool ForkInProgressLocal;
        bool Started;
        NThreading::TPromise<void> ClosePromise;
        TIntrusivePtr<TGrpcCall> ActiveGrpcCall;
        TDeque<TPendingMessage> WriteQueue;
        size_t TrimmedCount;
        size_t NextIndex;
        TFMaybe<ui64> AckSeqNo;
        TInstant PollerLastEventTimestamp;
        TIntrusivePtr<TClientSessionCounters> Counters;
        THolder<TGrpcTimer> MakeGrpcCallTimer;
        THolder<TGrpcTimer> ForceCloseTimer;
        THolder<TGrpcTimer> PollTimer;
        THolder<TGrpcTimer> GrpcCallWatchdogTimer;
        ui64 GrpcInflightMessages;
        ui64 GrpcInflightBytes;
        std::atomic<ui64> LastGrpcCallActivityUsec;

        std::atomic<size_t> InflightBytes;
        bool CloseRequested;
        size_t EventsBatchSize;
        EPollingStatus PollingStatus;
        THolder<TGrpcNotification> EventNotification;
        bool EventNotificationTriggered;
        TVector<TEvent> EventsBatch;
        TVector<TEvent> SecondaryEventsBatch;
        std::atomic<bool> ForkInProgress;
        TAdaptiveLock Lock;
        size_t MaxInflightBytes;
        TReceiveLimit ReceiveLimit;
        // Per-session throttler for max inflight error logging.
        // Must be per-session (not static) to ensure each session can log
        // independently during test iterations where sessions are created/destroyed rapidly.
        AtomicOneSecondThrottler InflightErrorThrottler;
    };

    class TGrpcCall final: public TAtomicRefCount<TGrpcCall> {
    public:
        explicit TGrpcCall(TClientSession& session);

        void Start();

        ~TGrpcCall();

        void BeginClose(bool force);

        void Poison();

        void NotifyMessageAdded();

        inline bool Initialized() const {
            return Initialized_;
        }

        inline bool ReuseSessions() const {
            return ReuseSessions_;
        }

    private:
        void EndAccept(EIOStatus status);

        void EndRead(EIOStatus status);

        void EndWrite(EIOStatus status);

        void EndFinish(EIOStatus status);

        void EndWritesDone(EIOStatus);

        void ScheduleWrite();

        void BeginWritesDone();

        bool CheckHasError(EIOStatus status, const char* method);

        void SetError(const TString& error);

        void EnsureFinishStarted();

        void BeginRead();

        void BeginWrite();

        void ScheduleFinishOnError();

    private:
        TClientSession& Session;
        TAsyncJoinerToken AsyncJoinerToken;
        THolder<IIOCallback> AcceptTag;
        THolder<IIOCallback> ReadTag;
        THolder<IIOCallback> WriteTag;
        THolder<IIOCallback> WritesDoneTag;
        THolder<IIOCallback> FinishTag;
        TScopeLogger Logger;
        bool AcceptPending;
        bool Initialized_;
        bool ReadPending;
        bool ReadsDone;
        bool WritePending;
        bool WritesBlocked;
        bool WritesDonePending;
        bool WritesDone;
        bool ErrorOccured;
        bool FinishRequested;
        bool FinishStarted;
        bool FinishDone;
        bool Cancelled;
        bool Poisoned;
        bool PoisonPillSent;
        bool ReuseSessions_;
        grpc::Status FinishStatus;
        grpc::ClientContext ClientContext;
        std::unique_ptr<grpc::ClientAsyncReaderWriter<NUnifiedAgentProto::Request, NUnifiedAgentProto::Response>> ReaderWriter;
        NUnifiedAgentProto::Request Request;
        NUnifiedAgentProto::Response Response;
    };
}
