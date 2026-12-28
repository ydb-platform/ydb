#pragma once

#include "defs.h"
#include "resolved_value.h"

#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/blob_depot/s3_router_events.h>
#include <ydb/core/blob_depot/wakeup_timer.h>
#include <ydb/core/control/lib/immediate_control_board_wrapper.h>
#include <ydb/core/protos/blob_depot_config.pb.h>
#include <ydb/core/util/backoff.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/wilson_ids/wilson.h>

#include <list>

namespace NKikimr::NBlobDepot {

#define ENUMERATE_INCOMING_EVENTS(XX) \
        XX(EvPut) \
        XX(EvGet) \
        XX(EvBlock) \
        XX(EvGetBlock) \
        XX(EvDiscover) \
        XX(EvRange) \
        XX(EvCollectGarbage) \
        XX(EvStatus) \
        XX(EvPatch) \
        XX(EvAssimilate) \
        XX(EvCheckIntegrity) \
        // END

    class TBlobDepotAgent;

    struct TRequestContext {
        virtual ~TRequestContext() = default;

        template<typename T>
        T& Obtain() {
            T *sp = static_cast<T*>(this);
            Y_DEBUG_ABORT_UNLESS(sp && sp == dynamic_cast<T*>(this));
            return *sp;
        }

        using TPtr = std::shared_ptr<TRequestContext>;
    };

    struct TTabletDisconnected {};
    struct TBridgeGenerationCheck : TRequestContext {};

    struct TS3PutResult {
        std::optional<TString> Error;
        bool SlowDown = false;
        bool MayArriveLate = false;
    };

    struct TKeyResolved {
        struct TSuccess {
            const TResolvedValue *Value;
        };
        struct TError {
            TString ErrorReason;
        };
        std::variant<TSuccess, TError> Outcome;

        TKeyResolved(const TResolvedValue *value)
            : Outcome(TSuccess{value})
        {}

        static constexpr struct TResolutionError {} ResolutionError{};

        TKeyResolved(TResolutionError, TString errorReason)
            : Outcome(TError{std::move(errorReason)})
        {}

        bool Error() const { return std::holds_alternative<TError>(Outcome); }
        bool Success() const { return std::holds_alternative<TSuccess>(Outcome); }
        const TResolvedValue *GetResolvedValue() const { return std::get<TSuccess>(Outcome).Value; }
        TString GetErrorReason() const { return std::get<TError>(Outcome).ErrorReason; }

        void Output(IOutputStream& s) const {
            if (auto *success = std::get_if<TSuccess>(&Outcome)) {
                s << (success->Value ? success->Value->ToString() : "<no data>");
            } else if (auto *error = std::get_if<TError>(&Outcome)) {
                s << "Error# '" << EscapeC(error->ErrorReason) << '\'';
            } else {
                Y_ABORT();
            }
        }

        TString ToString() const {
            TStringStream s;
            Output(s);
            return s.Str();
        }
    };

    class TRequestSender;

    struct TRequestInFlight
        : TIntrusiveListItem<TRequestInFlight>
        , TNonCopyable
    {
        using TCancelCallback = std::function<void()>;

        const ui64 Id;
        TRequestSender* const Sender = {};
        TRequestContext::TPtr Context;
        TCancelCallback CancelCallback;
        const bool ToBlobDepotTablet = {};

        TRequestInFlight(ui64 id)
            : Id(id)
        {}

        TRequestInFlight(ui64 id, TRequestSender *sender, TRequestContext::TPtr context, TCancelCallback cancelCallback,
                bool toBlobDepotTablet);

        struct THash {
            size_t operator ()(const TRequestInFlight& x) const { return std::hash<ui64>()(x.Id); }
        };

        friend bool operator ==(const TRequestInFlight& x, const TRequestInFlight& y) {
            return x.Id == y.Id;
        }
    };

    class TRequestSender {
        TIntrusiveList<TRequestInFlight> RequestsInFlight;

    protected:
        TBlobDepotAgent& Agent;

        friend class TBlobDepotAgent;
        std::set<std::weak_ptr<TEvBlobStorage::TExecutionRelay>, std::owner_less<std::weak_ptr<TEvBlobStorage::TExecutionRelay>>> SubrequestRelays;

    public:
        using TResponse = std::variant<
            // internal events
            TTabletDisconnected,
            TKeyResolved,
            TS3PutResult,

            // tablet responses
            TEvBlobDepot::TEvRegisterAgentResult*,
            TEvBlobDepot::TEvAllocateIdsResult*,
            TEvBlobDepot::TEvHotWriteCreditResult*,
            TEvBlobDepot::TEvBlockResult*,
            TEvBlobDepot::TEvQueryBlocksResult*,
            TEvBlobDepot::TEvCollectGarbageResult*,
            TEvBlobDepot::TEvCommitBlobSeqResult*,
            TEvBlobDepot::TEvBridgeScanResult*,
            TEvBlobDepot::TEvResolveResult*,
            TEvBlobDepot::TEvPrepareWriteS3Result*,

            // underlying DS proxy responses
            TEvBlobStorage::TEvGetResult*,
            TEvBlobStorage::TEvPutResult*,
            TEvBlobStorage::TEvCheckIntegrityResult*
        >;

        static TString ToString(const TResponse& response);

    public:
        TRequestSender(TBlobDepotAgent& agent);
        virtual ~TRequestSender();
        void ClearRequestsInFlight();
        void OnRequestComplete(TRequestInFlight& requestInFlight, TResponse response,
            std::shared_ptr<TEvBlobStorage::TExecutionRelay> executionRelay);

    protected:
        virtual void ProcessResponse(ui64 id, TRequestContext::TPtr context, TResponse response) = 0;

    private:
        friend struct TRequestInFlight;
        void RegisterRequestInFlight(TRequestInFlight *requestInFlight);
    };

    struct TReadOutcome {
        struct TOk {
            TRope Data;
        };
        struct TNodata {
        };
        struct TError {
            NKikimrProto::EReplyStatus Status;
            TString ErrorReason;
        };
        std::variant<TOk, TNodata, TError> Value;

        TString ToString() const {
            return std::visit(TOverloaded{
                [](const TOk& value) {
                    return TStringBuilder() << "{Ok Data.size# " << value.Data.size() << "}";
                },
                [](const TNodata& /*value*/) {
                    return TStringBuilder() << "{Nodata}";
                },
                [](const TError& value) {
                    return TStringBuilder() << "{Error Status# " << NKikimrProto::EReplyStatus_Name(value.Status)
                        << " ErrorReason# " << value.ErrorReason.Quote() << "}";
                }
            }, Value);
        }
    };

    struct TCheckOutcome {
        std::unique_ptr<TEvBlobStorage::TEvCheckIntegrityResult> Result;

        TString ToString() const {
            return TStringBuilder() << "{Result# " << (Result ? Result->ToString() : "") << "}";
        }
    };

    struct TPendingEventExpiration {
        TMonotonic Time;
        bool AtRequestDeadline;

        static TPendingEventExpiration Calculate(TMonotonic queueLimit, TInstant requestDeadline,
            TInstant wallNow, TMonotonic monotonicNow);
    };

    class TBlobDepotAgent
        : public TActorBootstrapped<TBlobDepotAgent>
        , public TRequestSender
    {
        const ui32 VirtualGroupId;
        TActorId ProxyId;
        const ui64 AgentInstanceId;
        ui64 TabletId = Max<ui64>();
        TActorId PipeId;
        TActorId PipeServerId;
        bool IsConnected = false; // tablet registration has completed on this pipe
        ui64 ConnectionInstance = 0;

        NMonitoring::TDynamicCounterPtr AgentCounters;

        NMonitoring::TDynamicCounters::TCounterPtr ModeConnectPending;
        NMonitoring::TDynamicCounters::TCounterPtr ModeRegistering;
        NMonitoring::TDynamicCounters::TCounterPtr ModeConnected;

        NMonitoring::TDynamicCounters::TCounterPtr PendingEventQueueItems;
        NMonitoring::TDynamicCounters::TCounterPtr PendingEventQueueBytes;

        THashMap<ui32, NMonitoring::TDynamicCounters::TCounterPtr> RequestsReceived;
        THashMap<ui32, NMonitoring::THistogramPtr> SuccessResponseTime;
        THashMap<ui32, NMonitoring::THistogramPtr> ErrorResponseTime;

        NMonitoring::TDynamicCounters::TCounterPtr S3GetBytesOk;
        NMonitoring::TDynamicCounters::TCounterPtr S3GetsOk;
        NMonitoring::TDynamicCounters::TCounterPtr S3GetsError;
        NMonitoring::TDynamicCounters::TCounterPtr S3GetsSlowDown;
        NMonitoring::TDynamicCounters::TCounterPtr S3GetThrottleActivations;
        NMonitoring::TDynamicCounters::TCounterPtr S3GetsInFlightCounter;
        NMonitoring::TDynamicCounters::TCounterPtr S3GetsMaxInFlightCounter;
        NMonitoring::TDynamicCounters::TCounterPtr S3GetsPendingQueueSizeCounter;
        NMonitoring::TDynamicCounters::TCounterPtr S3PutBytesOk;
        NMonitoring::TDynamicCounters::TCounterPtr S3PutsOk;
        NMonitoring::TDynamicCounters::TCounterPtr S3PutsError;
        NMonitoring::TDynamicCounters::TCounterPtr S3PutsSlowDown;
        NMonitoring::TDynamicCounters::TCounterPtr S3PutsInFlightCounter;

        NMonitoring::TDynamicCounterPtr S3Counters;
        THashMap<std::pair<TString, int>, NMonitoring::TDynamicCounters::TCounterPtr> S3HttpErrorCounters;

        NMonitoring::TDynamicCounters::TCounterPtr AllocateIdFailures;
        NMonitoring::TDynamicCounters::TCounterPtr PendingEventQueueOverflows;
        NMonitoring::TDynamicCounters::TCounterPtr PendingEventQueueTimeouts;

        enum class EMode {
            None,
            ConnectPending,
            Registering,
            Connected
        };

        EMode Mode = EMode::None;

        bool IsWaitingForS3Router() const {
            return IsConnected && Mode == EMode::Registering;
        }

        void SwitchMode(EMode mode);

    private:
        struct TEvPrivate {
            enum {
                EvQueryWatchdog = EventSpaceBegin(TEvents::ES_PRIVATE),
                EvProcessPendingEvent,
                EvPendingEventQueueWatchdog,
                EvPushMetrics,
                EvS3GetThrottleWakeup,
                EvS3Result,
                EvReturnIdleHotWriteCredits,
            };
        };

    public:
        TString LogId;

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BLOB_DEPOT_AGENT_ACTOR;
        }

        TBlobDepotAgent(ui32 virtualGroupId, TIntrusivePtr<TBlobStorageGroupInfo> info, TActorId proxyId);
        ~TBlobDepotAgent();

        void Bootstrap();

#define FORWARD_STORAGE_PROXY(TYPE) fFunc(TEvBlobStorage::TYPE, HandleStorageProxy);
        void StateFunc(STFUNC_SIG) {
            STRICT_STFUNC_BODY(
                cFunc(TEvents::TSystem::Poison, PassAway);
                hFunc(TEvBlobStorage::TEvConfigureProxy, Handle);

                hFunc(TEvTabletPipe::TEvClientConnected, Handle);
                hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);

                hFunc(TEvBlobDepot::TEvPushNotify, Handle);

                hFunc(TEvBlobDepot::TEvRegisterAgentResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvAllocateIdsResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvHotWriteCreditResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvBlockResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvQueryBlocksResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvCollectGarbageResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvCommitBlobSeqResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvBridgeScanResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvResolveResult, HandleTabletResponse);
                hFunc(TEvBlobDepot::TEvPrepareWriteS3Result, HandleTabletResponse);
                hFunc(NStorage::TEvNodeWardenBlobDepotS3RouterReady, Handle);

                hFunc(TEvBlobStorage::TEvGetResult, HandleOtherResponse);
                hFunc(TEvBlobStorage::TEvPutResult, HandleOtherResponse);
                hFunc(TEvBlobStorage::TEvCheckIntegrityResult, HandleOtherResponse);

                ENUMERATE_INCOMING_EVENTS(FORWARD_STORAGE_PROXY)

                hFunc(TEvBlobStorage::TEvBunchOfEvents, Handle);
                cFunc(TEvPrivate::EvProcessPendingEvent, HandleProcessPendingEvent);
                fFunc(TEvPrivate::EvPendingEventQueueWatchdog, HandlePendingEventQueueWatchdog);

                fFunc(TEvPrivate::EvQueryWatchdog, HandleQueryWatchdog);

                cFunc(TEvPrivate::EvPushMetrics, HandlePushMetrics);

                fFunc(TEvPrivate::EvS3Result, HandleS3Result);
                cFunc(TEvPrivate::EvS3GetThrottleWakeup, HandleS3GetThrottleWakeup);
                cFunc(TEvPrivate::EvReturnIdleHotWriteCredits, ReturnIdleHotWriteCredits);
            )

            DeletePendingQueries.Clear();
        }
#undef FORWARD_STORAGE_PROXY

        bool IsRecommissioning() const {
            return Recommissioning || (GroupInfo &&
                GroupInfo->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING);
        }

        void PassAway() override {
            if (IsRecommissioning()) {
                // NodeWarden installs the replacement service before retiring this agent.
                const auto proxy = TActivationContext::ActorSystem()->LookupLocalService(MakeBlobStorageProxyID(VirtualGroupId));
                if (proxy && proxy != SelfId()) {
                    ForwardPendingEvents();
                }
            }
            ClearPendingEventQueue("BlobDepot agent destroyed");
            // Destruction releases outstanding subrequests. Normal PUT error cleanup can also issue
            // new tablet requests, so shutdown only needs to send each client's terminal reply.
            for (auto& query : ExecutingQueries) {
                query.SendErrorResponse(NKikimrProto::ERROR, "BlobDepot agent destroyed");
            }
            if (AgentCounters) {
                GetServiceCounters(AppData()->Counters, "blob_depot_agent")->RemoveSubgroup("group", ::ToString(VirtualGroupId));
            }
            NTabletPipe::CloseAndForgetClient(SelfId(), PipeId);
            ReleaseS3Wrapper();
            if (ProxyId) {
                Send(ProxyId, new TEvents::TEvPoison);
            }
            TActor::PassAway();
        }

        void ReleaseS3Wrapper() {
            if (!S3RouterGeneration) {
                return;
            }
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()),
                NActors::NewEvent<NStorage::TEvNodeWardenReleaseBlobDepotS3Router>(TabletId, std::exchange(S3RouterGeneration, 0)));
            S3WrapperId = {};
        }

        void Handle(TEvBlobStorage::TEvConfigureProxy::TPtr ev) {
            bool done = false;
            if (const auto& id = ev->Get()->PhysicalProxyId) {
                Y_ABORT_UNLESS(!ProxyId);
                ProxyId = id;
            }
            GroupInfo = ev->Get()->Info;
            if (const auto& info = GroupInfo) {
                Y_ABORT_UNLESS(info->BlobDepotId);
                if (TabletId != *info->BlobDepotId) {
                    ReleaseS3Wrapper();
                    TabletId = *info->BlobDepotId;
                    LogId = TStringBuilder() << '{' << TabletId << '@' << VirtualGroupId << '}';
                    if (TabletId && TabletId != Max<ui64>()) {
                        ConnectToBlobDepot();
                    }
                }
                // decommitted group has lost its physical part, the proxy has nothing to serve anymore; group's VDisk
                // count can't tell this, as bridge proxy group has no VDisks of its own even before decommission ends
                done = info->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE;
            }
            if (ProxyId) {
                // the proxy gets the configuration even when it is going to be stopped, to pass us requests it has queued
                // while being unconfigured
                TActivationContext::Send(ev->Forward(ProxyId));
                if (done) {
                    TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, std::exchange(ProxyId, {}), {},
                        nullptr, 0));
                }
            }
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Request/response delivery logic

        using TRequestsInFlight = std::unordered_set<TRequestInFlight, TRequestInFlight::THash>;

        ui64 NextTabletRequestId = 1;
        TRequestsInFlight TabletRequestInFlight;
        ui64 NextOtherRequestId = 1;
        TRequestsInFlight OtherRequestInFlight;

        void RegisterRequest(ui64 id, TRequestSender *sender, TRequestContext::TPtr context,
            TRequestInFlight::TCancelCallback cancelCallback, bool toBlobDepotTablet,
            std::shared_ptr<TEvBlobStorage::TExecutionRelay> executionRelay = nullptr);

        template<typename TEvent>
        void HandleTabletResponse(TAutoPtr<TEventHandle<TEvent>> ev);

        template<typename TEvent>
        void HandleOtherResponse(TAutoPtr<TEventHandle<TEvent>> ev);

        TRequestsInFlight::node_type ExtractRequest(ui64 id, TRequestsInFlight& map);
        void OnRequestComplete(ui64 id, TRequestSender::TResponse response, TRequestsInFlight& map,
            std::shared_ptr<TEvBlobStorage::TExecutionRelay> executionRelay = nullptr);
        void DropTabletRequest(ui64 id);
        void TakeOverS3Preparation(ui64 requestId);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        struct TAllocateIdsContext : TRequestContext {
            NKikimrBlobDepot::TChannelKind::E ChannelKind;

            TAllocateIdsContext(NKikimrBlobDepot::TChannelKind::E channelKind)
                : ChannelKind(channelKind)
            {}
        };

        struct THotWriteCreditContext : TRequestContext {
            explicit THotWriteCreditContext(ui64 queryId)
                : QueryId(queryId)
            {}

            const ui64 QueryId;
        };

        TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
        bool ManagedBridgeChild = false;
        bool Recommissioning = false;
        std::unique_ptr<TEvBlobDepot::TEvPushNotifyResult> PendingRecommissionAck;
        NKikimrBlobDepot::ERecommissionAdmission RecommissionAdmission = NKikimrBlobDepot::RECOMMISSION_OPEN;
        ui32 BlobDepotGeneration = 0;
        std::optional<ui32> DecommitGroupId;
        NKikimrBlobStorage::TPDiskSpaceColor::E SpaceColor = {};
        float ApproximateFreeSpaceShare = 0.0f;

        // Channel -> highest step the tablet reclaimed in BlobDepotGeneration while we were disconnected. Cleared
        // when registration changes that generation. An id at or below this step is void: the tablet may already
        // have collected the blob, so a query still holding one must fail instead of committing it.
        THashMap<ui8, ui32> ExpiredSteps;

        bool IsBlobSeqIdExpired(const TBlobSeqId& blobSeqId) const {
            const auto it = ExpiredSteps.find(blobSeqId.Channel);
            return it != ExpiredSteps.end()
                && blobSeqId.Generation == BlobDepotGeneration
                && blobSeqId.Step <= it->second;
        }

        std::optional<NKikimrBlobDepot::TS3BackendSettings> S3BackendSettings;
        // Workers keep their concrete router for the lifetime of each physical request.
        TActorId S3WrapperId;
        ui32 S3RouterGeneration = 0;
        TString S3BasePath;

        void InitS3(const TString& name);
        void Handle(NStorage::TEvNodeWardenBlobDepotS3RouterReady::TPtr ev);

        void Handle(TEvTabletPipe::TEvClientConnected::TPtr ev);
        void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr ev);
        void SetupCounters();
        void ConnectToBlobDepot();
        void OnConnect();
        void OnDisconnect();

        void ProcessResponse(ui64 id, TRequestContext::TPtr context, TResponse response) override;
        void Handle(TRequestContext::TPtr context, NKikimrBlobDepot::TEvRegisterAgentResult& msg);
        void Handle(TRequestContext::TPtr context, NKikimrBlobDepot::TEvAllocateIdsResult& msg);
        void Handle(TRequestContext::TPtr context, NKikimrBlobDepot::TEvHotWriteCreditResult& msg);

        template<typename T, typename = typename TEvBlobDepot::TEventFor<T>::Type>
        ui64 Issue(T msg, TRequestSender *sender, TRequestContext::TPtr context, NWilson::TTraceId traceId = {});

        ui64 Issue(std::unique_ptr<IEventBase> ev, TRequestSender *sender, TRequestContext::TPtr context,
            NWilson::TTraceId traceId = {});

        void Handle(TEvBlobDepot::TEvPushNotify::TPtr ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        struct TExecutingQueries {};
        struct TPendingBlockChecks {};
        struct TPendingId {};
        struct TPendingHotWriteCredit {};

        class TQuery
            : public TIntrusiveListItem<TQuery, TExecutingQueries>
            , public TIntrusiveListItem<TQuery, TPendingBlockChecks>
            , public TIntrusiveListItem<TQuery, TPendingId>
            , public TIntrusiveListItem<TQuery, TPendingHotWriteCredit>
            , public TRequestSender
        {
        protected:
            TIntrusivePtr<TBlobStorageGroupInfo> EncryptionInfo;
            std::unique_ptr<IEventHandle> Event; // original query event
            size_t ChargedBytes = 0;
            const TMonotonic Received;
            const ui64 QueryId;
            mutable TString QueryIdString;
            const TMonotonic StartTime;
            TInstant Deadline;
            TMonotonic DeadlineMonotonic;
            std::multimap<TMonotonic, TQuery*>::iterator QueryWatchdogMapIter;
            NLog::EPriority WatchdogPriority = NLog::PRI_WARN;
            bool Destroyed = false;
            bool SkipBridgeAccountingForSubrequests = false;
            std::shared_ptr<TEvBlobStorage::TExecutionRelay> ExecutionRelay;
            std::unique_ptr<IEventBase> PendingBridgeRead;
            bool CheckLocalBridgeGeneration();
            void IssueGenerationCheck();
            void SendSuccess(std::unique_ptr<IEventBase> response);
            void ReleaseCharge(size_t bytes);
            ui32 BlockChecksRemain = 3;
            NWilson::TSpan Span;

            static constexpr TDuration WatchdogDuration = TDuration::Seconds(10);

        public:
            TQuery(TBlobDepotAgent& agent, std::unique_ptr<IEventHandle> event, TMonotonic received);
            virtual ~TQuery();

            std::optional<ui32> GetBridgeGroupGeneration() const;
            TRope CryptPayload(const TRope& buffer, TLogoBlobID id, ui32 offset) const;
            bool TryCharge(size_t bytes);
            void Start();
            void HandleGenerationCheck(const NKikimrBlobDepot::TEvBridgeScanResult& result);
            ui32 RacingGeneration = 0;
            ui64 GetQueryNumber() const { return QueryId; }
            TInstant GetDeadline() const { return Deadline; }
            void LimitHotWriteCreditWait();
            ui64 HotWriteCreditNeeded = 0;
            bool HotWriteCreditFailOnSlowDown = false;
            virtual void OnHotWriteCredit() { Y_ABORT(); }

            void CheckQueryExecutionTime(TMonotonic now);
            bool CheckDeadline(TMonotonic now);
            void SetResolveParameters(NKikimrBlobDepot::TEvResolve& resolve,
                NKikimrBlobStorage::TDataKind::E dataKind) const;

            void EndWithError(NKikimrProto::EReplyStatus status, const TString& errorReason,
                bool isTabletStorageInfoVersionObsolete = false, ui32 actualGeneration = 0);
            void SendErrorResponse(NKikimrProto::EReplyStatus status, const TString& errorReason,
                bool isTabletStorageInfoVersionObsolete = false, ui32 actualGeneration = 0);
            void EndWithSuccess(std::unique_ptr<IEventBase> response);
            TString GetName() const;
            TString GetQueryId() const;
            bool ShouldSkipBridgeAccountingForSubrequests() const {
                return SkipBridgeAccountingForSubrequests;
            }
            virtual ui64 GetTabletId() const { return 0; }
            virtual void Initiate() = 0;

            virtual void OnUpdateBlock() {}
            virtual void OnBlockConfirmed(ui32 /*blockedGeneration*/) { Y_ABORT(); }
            virtual void OnRead(ui64 /*tag*/, TReadOutcome&& /*outcome*/) {}
            virtual void OnIdAllocated(bool /*success*/, const TString& /*errorReason*/) {}
            virtual void OnDestroy(bool /*success*/) {}
            virtual void OnCheckIntegrity(TCheckOutcome&& /*outcome*/) {}

            NKikimrProto::EReplyStatus CheckBlockForTablet(ui64 tabletId, ui32 generation);
            void ConfirmBlock(ui64 tabletId);
            ui32 GetKnownBlock(ui64 tabletId) const;

            using TFinishCallback = std::function<void(NKikimrProto::EReplyStatus, TString, const char*)>;
            void IssueReadS3(const TString& key, ui32 offset, ui32 len, TFinishCallback finish, ui64 readId);

            void LimitDeadline(TMonotonic deadline);
            void LimitS3Deadline(TInstant callerDeadline);
            void IssueWriteS3(TString&& key, TRope&& buffer, TLogoBlobID id, TS3Locator locator);

        protected: // reading logic
            struct TReadContext;
            struct TReadArg {
                TResolvedValue Value;
                NKikimrBlobStorage::EGetHandleClass GetHandleClass;
                bool MustRestoreFirst = false;
                ui64 Offset = 0;
                ui64 Size = 0;
                ui64 Tag = 0;
                std::optional<TEvBlobStorage::TEvGet::TReaderTabletData> ReaderTabletData;
                TString Key; // the key we are reading -- this is used for retries when we are getting NODATA
                NKikimrBlobStorage::TDataKind::E DataKind = NKikimrBlobStorage::TDataKind::USER;
            };
            struct TCheckContext;

            enum class EMissingMapping { Changed, KeyGone, Unreliable, Current };
            using TMissingMappingResult = std::variant<EMissingMapping, TReadOutcome::TError>;
            TMissingMappingResult RefreshMissingMapping(TReadArg& arg, const NKikimrBlobDepot::TEvResolveResult& record);
            NKikimrBlobDepot::TEvResolve MakeMissingDataResolve(const TReadArg& arg) const;
            bool IssueRead(TReadArg&& arg, TString& error);
            void RetryReadAfterMissing(TReadContext& context, TString locator);
            void HandleGetResult(const TRequestContext::TPtr& context, TEvBlobStorage::TEvGetResult& msg);
            void HandleResolveResult(const TRequestContext::TPtr& context, TEvBlobDepot::TEvResolveResult& msg);
            void HandleResolveDisconnected(const TRequestContext::TPtr& context);

            void IssueCheckIntegrity(TReadArg&& arg);
            void HandleCheckIntegrityResult(const TRequestContext::TPtr& context, TEvBlobStorage::TEvCheckIntegrityResult& msg);
            void HandleCheckIntegrityS3Result(TCheckContext& checkContext, const TString& key,
                NKikimrProto::EReplyStatus status, const char *error);
            void OnCheckIntegrityPartDone(TCheckContext& checkContext);
            void HandleCheckIntegrityResolveResult(const TRequestContext::TPtr& context, TEvBlobDepot::TEvResolveResult& msg);

        public:
            struct TDeleter {
                static void Destroy(TQuery *query) { delete query; }
            };

        private:
            void DoDestroy();
        };

        ui64 HotWriteCreditEpoch = 0;
        ui64 HotWriteCreditAvailable = 0;
        bool SupportsHotWriteCreditRefill = false;
        bool HotWriteCreditInFlight = false;
        bool HotWriteCreditReturnScheduled = false;
        TIntrusiveList<TQuery, TPendingHotWriteCredit> QueriesWaitingForHotWriteCredit;

        bool ReserveHotWriteCredit(TQuery *query, ui64 bytes, bool failOnSlowDown);
        bool RemoveHotWriteCreditWaiter(TQuery *query);
        void ProcessHotWriteCreditQueue();
        void ScheduleReturnIdleHotWriteCredits();
        void ReturnIdleHotWriteCredits();
        void ReturnHotWriteCredits();

        template<typename TEvent>
        class TBlobStorageQuery : public TQuery {
        public:
            TBlobStorageQuery(TBlobDepotAgent& agent, std::unique_ptr<IEventHandle> event, TMonotonic received)
                : TQuery(agent, std::move(event), received)
                , Request(*Event->Get<TEvent>())
            {
                ExecutionRelay = std::move(Request.ExecutionRelay);
                SkipBridgeAccountingForSubrequests = Request.IsProxySubrequest ||
                    (ExecutionRelay && ExecutionRelay->BridgeProxyPoolCounters);
            }

        protected:
            TEvent& Request;
        };

        struct TPendingEvent;
        using TPendingEventQueue = std::list<TPendingEvent>;
        using TPendingEventExpirations = std::multimap<TMonotonic, TPendingEventQueue::iterator>;

        struct TPendingEvent {
            std::unique_ptr<IEventHandle> Event;
            size_t Size;
            TMonotonic Received;
            bool ExpiresAtRequestDeadline;
            TPendingEventExpirations::iterator ExpirationIt;
        };

        TPendingEventQueue PendingEventQ;
        // Dispatch stays FIFO, while deadlines can expire in a different order.
        TPendingEventExpirations PendingEventExpirations;
        TWakeupTimer PendingEventQueueTimer;
        // Queued events and executing queries share one budget, including their S3 read requests.
        size_t RequestBytes = 0;
        static constexpr size_t MaxRequestBytes = 32'000'000;
        static constexpr TDuration EventExpirationTime = TDuration::Seconds(60);
        // A query cancellation can unlink pending reads during agent destruction.
        std::list<ui64> PendingS3Reads;
        std::multimap<TMonotonic, TQuery*> QueryWatchdogMap;
        TWakeupTimer QueryWatchdogTimer;
        TIntrusiveListWithAutoDelete<TQuery, TQuery::TDeleter, TExecutingQueries> ExecutingQueries;
        TIntrusiveListWithAutoDelete<TQuery, TQuery::TDeleter, TExecutingQueries> DeletePendingQueries;
        bool ProcessPendingEventInFlight = false;

        template<ui32 EventType> TQuery *CreateQuery(std::unique_ptr<IEventHandle> ev, TMonotonic received);
        void HandleStorageProxy(TAutoPtr<IEventHandle> ev);

        bool CanReadWhileDraining(IEventHandle& ev) const;
        void HandlePendingEvent();
        void ForwardPendingEvents();
        void HandleProcessPendingEvent();
        TPendingEvent ExtractPendingEvent(TPendingEventQueue::iterator it);
        void ExpirePendingEvent(TPendingEventQueue::iterator it);
        void ClearPendingEventQueue(const TString& reason);
        void ProcessStorageEvent(std::unique_ptr<IEventHandle> ev, TMonotonic received, size_t size);
        void SchedulePendingEventQueueWatchdog();
        void HandlePendingEventQueueWatchdog(const TAutoPtr<IEventHandle>& ev);
        void Handle(TEvBlobStorage::TEvBunchOfEvents::TPtr ev);
        void ScheduleQueryWatchdog();
        void HandleQueryWatchdog(const TAutoPtr<IEventHandle>& ev);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        struct TChannelKind
            : NBlobDepot::TChannelKind
        {
            const NKikimrBlobDepot::TChannelKind::E Kind;

            bool IdAllocInFlight = false;

            THashMap<ui8, TGivenIdRange> GivenIdRangePerChannel;
            ui32 NumAvailableItems = 0;

            std::set<TBlobSeqId> WritesInFlight;

            TIntrusiveList<TQuery, TPendingId> QueriesWaitingForId;

            TChannelKind(NKikimrBlobDepot::TChannelKind::E kind)
                : Kind(kind)
            {}

            void IssueGivenIdRange(const NKikimrBlobDepot::TGivenIdRange& proto);
            ui32 GetNumAvailableItems() const;
            std::optional<TBlobSeqId> Allocate(TBlobDepotAgent& agent);
            std::tuple<TLogoBlobID, ui32> MakeBlobId(TBlobDepotAgent& agent, const TBlobSeqId& blobSeqId, EBlobType type,
                    ui32 part, ui32 size) const;
            void Trim(ui8 channel, ui32 generation, ui32 invalidatedStep);
            void RebuildHeap();

            void EnqueueQueryWaitingForId(TQuery *query);
            void ProcessQueriesWaitingForId(bool success, const TString& errorReason = {});
        };

        THashMap<NKikimrBlobDepot::TChannelKind::E, TChannelKind> ChannelKinds;
        THashMap<ui8, TChannelKind*> ChannelToKind;

        void IssueAllocateIdsIfNeeded(TChannelKind& kind);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // DS proxy interaction

        void SendToProxy(ui32 groupId, std::unique_ptr<IEventBase> event, TQuery *query,
            TRequestContext::TPtr context, NWilson::TTraceId traceId = {});

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Blocks

        class TBlocksManager;
        std::unique_ptr<TBlocksManager> BlocksManagerPtr;
        TBlocksManager& BlocksManager;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Blob mapping cache

        class TBlobMappingCache;
        std::shared_ptr<TBlobMappingCache> BlobMappingCachePtr;
        TBlobMappingCache& BlobMappingCache;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Status flags

        TStorageStatusFlags GetStorageStatusFlags() const;
        float GetApproximateFreeSpaceShare() const;

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Logging

        TString PrettyKey(const TString& key) const {
            if (VirtualGroupId) {
                return TLogoBlobID::FromBinary(key).ToString();
            } else {
                return EscapeC(key);
            }
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // S3 read throttling
        //
        // All agent-issued S3 GETs flow through this gate. On SlowDown/TooManyRequests we drop the concurrency cap
        // to 1, arm an exponential backoff, and queue further reads until the cooldown elapses; successes gradually
        // restore the cap. Throttling is per-agent because GETs are issued from the agent without any tablet
        // round-trip, so there is no central place to gate them.

        static constexpr ui32 SuccessesPerGetConcurrencyStepUp = 3;
        static constexpr ui32 MaxS3GetSlowDownRetries = 100;

        TControlWrapper S3MaxGetsInFlight = 32;
        ui32 MaxS3GetsInFlight() const { return S3ControlLimit(S3MaxGetsInFlight); }

        void ApplyMaxS3GetsInFlight() {
            if (ClampToS3ControlLimit(CurrentMaxS3GetsInFlight, S3MaxGetsInFlight) && S3GetsMaxInFlightCounter) {
                *S3GetsMaxInFlightCounter = CurrentMaxS3GetsInFlight;
            }
        }

        struct TS3Read : TRequestContext, std::enable_shared_from_this<TS3Read> {
            ui64 RequestId;
            TMonotonic Deadline;
            ui64 ConnectionInstance;
            std::optional<std::list<ui64>::iterator> Queued;
            TString Key;
            ui32 Offset;
            ui32 Len;
            TQuery::TFinishCallback Finish;
            ui64 ReadId;
            TActorId ReplyActorId;
            ui32 SlowDownRetries = 0;
            NWilson::TSpan Span;

            void Complete(NKikimrProto::EReplyStatus status, TString data, const char *error) {
                if (Span) {
                    if (status == NKikimrProto::OK) {
                        Span.EndOk();
                    } else {
                        Span.EndError(error ? error : "");
                    }
                }

                Finish(status, std::move(data), error);
            }
        };

        TBackoff S3GetBackoff{TDuration::MilliSeconds(100), TDuration::Seconds(60)};
        TMonotonic S3GetThrottleUntil;
        bool S3GetWakeupScheduled = false;
        ui32 CurrentMaxS3GetsInFlight = 32;
        ui32 ConsecutiveSuccessfulGetBatches = 0;
        ui32 S3GetsInFlight = 0;
        ui32 S3PutsInFlight = 0;


        struct TEvS3Result;
        class TS3ReplyActor;
        enum class ES3Operation { Read, Write };
        void HandleS3Result(TAutoPtr<IEventHandle> ev);
        void HandleS3ReadResult(ui64 id, IEventHandle& result);
        void HandleS3WriteResult(ui64 id, IEventHandle& result);
        void IssueOrEnqueueS3Read(TS3Read& read);
        void DispatchS3Read(TS3Read& read);
        void NotifyS3GetSlowDown();
        void OnS3GetCompleted(bool success);
        void RunPendingS3ReadsIfPossible();
        void RetirePendingS3Reads();
        void HandleS3GetThrottleWakeup();

        void IncS3HttpErrorCounter(const TString& operation, int httpCode);

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Metrics

        ui64 BytesRead = 0;
        ui64 BytesWritten = 0;
        ui64 LastBytesRead = 0;
        ui64 LastBytesWritten = 0;

        void HandlePushMetrics();
    };

} // NKikimr::NBlobDepot
