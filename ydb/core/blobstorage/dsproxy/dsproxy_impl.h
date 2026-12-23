#pragma once

#include "defs.h"
#include "dsproxy.h"
#include "dsproxy_test_helpers.h"

#include <ydb/core/blobstorage/base/utility.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>

namespace NKikimr {

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TBlobStorageGroupProxy
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

static constexpr TDuration UpdateResponsivenessTimeout = TDuration::MilliSeconds(500);
static constexpr TDuration ResponsivenessTrackerWindow = TDuration::Seconds(5);
static constexpr ui32 ResponsivenessTrackerMaxQueue = 10000; // number of stat series items per single VDisk
static constexpr TDuration DeadlineCheckInterval = TDuration::Seconds(1);

class TBlobStorageGroupProxy : public TActorBootstrapped<TBlobStorageGroupProxy> {
    enum {
        EvUpdateResponsiveness = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
        EvUpdateGroupStat,
        EvStopBatchingPutRequests,
        EvStopBatchingGetRequests,
        EvConfigureQueryTimeout,
        EvEstablishingSessionTimeout,
        Ev5min,
        EvCheckDeadlines,
    };

    struct TEvUpdateResponsiveness : TEventLocal<TEvUpdateResponsiveness, EvUpdateResponsiveness> {};
    struct TEvUpdateGroupStat : TEventLocal<TEvUpdateGroupStat, EvUpdateGroupStat> {};
    struct TEvStopBatchingPutRequests : TEventLocal<TEvStopBatchingPutRequests, EvStopBatchingPutRequests> {};
    struct TEvStopBatchingGetRequests : TEventLocal<TEvStopBatchingGetRequests, EvStopBatchingGetRequests> {};
    struct TEvConfigureQueryTimeout : TEventLocal<TEvConfigureQueryTimeout, EvConfigureQueryTimeout> {};
    struct TEvEstablishingSessionTimeout : TEventLocal<TEvEstablishingSessionTimeout, EvEstablishingSessionTimeout> {};
    struct TEvCheckDeadlines : TEventLocal<TEvCheckDeadlines, EvCheckDeadlines> {
        ui64 Generation;

        explicit TEvCheckDeadlines(ui64 generation)
            : Generation(generation)
        {}
    };

    template <typename TEventPtr>
    struct TBatchedQueue {
        TBatchedVec<TEventPtr> Queue;
        ui64 Bytes = 0;
    };

    using TBatchedPutQueue = TBatchedQueue<TEvBlobStorage::TEvPut::TPtr>;

    struct TPutBatchedBucket {
        NKikimrBlobStorage::EPutHandleClass HandleClass;
        TEvBlobStorage::TEvPut::ETactic Tactic;
        bool ReduceInterpileTraffic;

        TPutBatchedBucket(NKikimrBlobStorage::EPutHandleClass handleClass, TEvBlobStorage::TEvPut::ETactic tactic,
                bool reduceInterpileTraffic)
            : HandleClass(handleClass)
            , Tactic(tactic)
            , ReduceInterpileTraffic(reduceInterpileTraffic)
        {
            Y_ABORT_UNLESS(NKikimrBlobStorage::EPutHandleClass_MIN <= handleClass &&
                    NKikimrBlobStorage::EPutHandleClass_MAX >= handleClass, "incorrect PutHandleClass");
            Y_ABORT_UNLESS(0 <= tactic && tactic < TEvBlobStorage::TEvPut::TacticCount, "incorrect PutTactic");
        }
    };

    static std::atomic<TMonotonic> ThrottlingTimestamp;
    const TGroupId GroupId;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    std::shared_ptr<TBlobStorageGroupInfo::TTopology> Topology;
    TIntrusivePtr<TDsProxyNodeMon> NodeMon;
    TIntrusivePtr<TStoragePoolCounters> StoragePoolCounters;
    TIntrusivePtr<TGroupSessions> Sessions;
    TDeque<std::unique_ptr<IEventHandle>> InitQueue;
    std::multimap<TInstant, TActorId> DeadlineMap;
    THashMap<TActorId, std::multimap<TInstant, TActorId>::iterator, TActorId::THash> ActiveRequests;
    TMonotonic LastRequestActivity;
    bool IsDormant = false;
    bool DeadlineChecksStarted = false;
    ui64 DeadlineCheckGeneration = 0;
    ui64 UnconfiguredBufferSize = 0;
    const bool IsEjected;
    bool ForceWaitAllDrives;
    bool UseActorSystemTimeInBSQueue;
    bool IsLimitedKeyless = false;
    bool IsFullMonitoring = false; // current state of monitoring
    bool IsBlobDepotProxy = false;
    ui32 MinHugeBlobInBytes = 0;

    TActorId MonActor;
    TIntrusivePtr<TBlobStorageGroupProxyMon> Mon;
    TBSProxyContextPtr BSProxyCtx;

    TString ErrorDescription;
    TString ExtraLogInfo; // is empty or ends with a space

    // node layout -- obtained with bootstrap
    TNodeLayoutInfoPtr NodeLayoutInfo = nullptr;

    TDiskResponsivenessTracker ResponsivenessTracker = {ResponsivenessTrackerMaxQueue, ResponsivenessTrackerWindow};
    TDiskResponsivenessTracker::TPerDiskStatsPtr PerDiskStats = MakeIntrusive<TDiskResponsivenessTracker::TPerDiskStats>();

    TEvStopBatchingPutRequests::TPtr StopPutBatchingEvent;
    ui64 BatchedPutRequestCount = 0;

    static constexpr ui64 PutHandleClassCount = NKikimrBlobStorage::EPutHandleClass_MAX + 1;
    static_assert(NKikimrBlobStorage::EPutHandleClass_MIN == 1); // counting from one
    static_assert(PutHandleClassCount < 10);
    static constexpr ui64 PutTacticCount = TEvBlobStorage::TEvPut::TacticCount;
    static_assert(PutTacticCount <= 10);

    TBatchedPutQueue BatchedPuts[PutHandleClassCount][PutTacticCount][2];
    static constexpr ui64 PutBatchedBucketCount = PutHandleClassCount * PutTacticCount * 2;
    TStackVec<TPutBatchedBucket, PutBatchedBucketCount> PutBatchedBucketQueue;
    THashSet<TLogoBlobID> BatchedPutIds;

    TEvStopBatchingGetRequests::TPtr StopGetBatchingEvent;
    ui64 BatchedGetRequestCount = 0;

    static constexpr ui64 GetHandleClassCount = NKikimrBlobStorage::EGetHandleClass_MAX + 1;
    static_assert(NKikimrBlobStorage::EGetHandleClass_MIN == 1); // counting from one

    TBatchedQueue<TEvBlobStorage::TEvGet::TPtr> BatchedGets[GetHandleClassCount];
    TStackVec<NKikimrBlobStorage::EGetHandleClass, GetHandleClassCount> GetBatchedBucketQueue;

    TInstant EstablishingSessionStartTime;

    const TDuration MuteDuration = TDuration::Seconds(5);
    TLogPriorityMuteChecker<NLog::PRI_INFO, NLog::PRI_DEBUG> EstablishingSessionsPutMuteChecker;
    TLogPriorityMuteChecker<NLog::PRI_INFO, NLog::PRI_DEBUG> ErrorStateMuteChecker;
    TLogPriorityMuteChecker<NLog::PRI_CRIT, NLog::PRI_DEBUG> InvalidGroupIdMuteChecker;

    bool HasInvalidGroupId() const { return GroupId.GetRawId() == Max<ui32>(); }
    void ProcessInitQueue();

    TBlobStorageProxyControlWrappers Controls;

    TAccelerationParams GetAccelerationParams();

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Enable monitoring

    // Create monitoring and ensure all counters if needed
    void EnsureMonitoring(bool fullIfPossible);

    template<typename TEvent>
    void IncMonEvent(const TEvent *ev) {
        if (!Mon) {
           return;
        }
        if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvPut>) {
            Mon->CountPutEvent(ev->Buffer.size());
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGet>) {
            Mon->EventGet->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvBlock>) {
            Mon->EventBlock->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGetBlock>) {
            Mon->EventGetBlock->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvDiscover>) {
            Mon->EventDiscover->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvRange>) {
            Mon->EventRange->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbage>) {
            Mon->EventCollectGarbage->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvStatus>) {
            Mon->EventStatus->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvPatch>) {
            Mon->EventPatch->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvAssimilate>) {
            Mon->EventAssimilate->Inc();
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvCheckIntegrity>) {
            Mon->EventCheckIntegrity->Inc();
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Unconfigured state

    TEvEstablishingSessionTimeout *EstablishingSessionsTimeoutEv = nullptr;
    TEvConfigureQueryTimeout *ConfigureQueryTimeoutEv = nullptr;
    bool InEstablishingSessionsTimeout = false, InEstablishingSessionsTimeout5min = false;
    bool InUnconfiguredTimeout = false, InUnconfiguredTimeout5min = false;
    ui64 Cookie5min = 0;

    void Handle5min(TAutoPtr<IEventHandle> ev);
    void ClearTimeoutCounters();

    void SetStateEstablishingSessions();
    void SetStateEstablishingSessionsTimeout();
    void SetStateUnconfigured();
    void SetStateUnconfiguredTimeout();
    void SetStateWork();

    std::optional<TBlobStorageGroupInfo::EEncryptionMode> EncryptionMode;
    std::optional<TBlobStorageGroupInfo::ELifeCyclePhase> LifeCyclePhase;
    std::optional<ui64> GroupKeyNonce;
    std::optional<TCypherKey> CypherKey;

    void Handle(TEvBlobStorage::TEvConfigureProxy::TPtr ev);
    void ApplyGroupInfo(TIntrusivePtr<TBlobStorageGroupInfo>&& info, TNodeLayoutInfoPtr nodeLayoutInfo,
        TIntrusivePtr<TStoragePoolCounters>&& counters);

    void WakeupUnconfigured(TEvConfigureQueryTimeout::TPtr ev);

    enum class EUnconfiguredStateReason : ui8 {
        UnknownGroup = 0,
        GenerationChanged,
    };
    static TString UnconfiguredStateReasonStr(EUnconfiguredStateReason reason);

    EUnconfiguredStateReason UnconfiguredStateReason;
    TMonotonic UnconfiguredStateTs = TMonotonic::Zero();

   ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Establishing Sessions state

    ui32 NumUnconnectedDisks = Max<ui32>();

    void SwitchToWorkWhenGoodToGo();
    void WakeupEstablishingSessions(TEvEstablishingSessionTimeout::TPtr ev);
    void Handle(TEvProxyQueueState::TPtr& ev);

    TMonotonic EstablishingSessionsStateTs = TMonotonic::Zero();

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Put to init queue

    // The request was sent to the group's service id before the bridge proxy of the inline pile was put in front of us
    // (requests of the bridge proxy have ForceGroupGeneration set); it has to be routed by the actor in front of the
    // group whatever state we are in, as the inline pile may stay unreachable while other piles serve the group. It is
    // sent to the service id again, not to the bridge proxy: the BlobDepot agent of the group being decommitted is in
    // front of the bridge proxy then, and the bridge proxy may be gone already (e.g. the group is being deleted), so that
    // node warden answers the request.
    template<typename TPtr>
    bool ResendToGroupService(TPtr& ev) {
        // Public requests can have reached us before node warden installed the agent. Its private requests
        // are addressed directly to the proxy, including unpinned reads during forward decommission.
        // PUT restarts arrive as a bunch with no recipient on the individual requests.
        const bool publicRequest = IsBlobDepotProxy && (!ev->Recipient || ev->Recipient.IsService());
        if ((!InlinePileBridgeProxyId && !publicRequest) || ev->Get()->ForceGroupGeneration) {
            return false;
        }
        const TActorId serviceId = MakeBlobStorageProxyID(GroupId);
        if (TActivationContext::ActorSystem()->LookupLocalService(serviceId) == SelfId()) {
            Y_DEBUG_ABORT("Inner DS proxy still owns the service id of GroupId# %" PRIu32, GroupId.GetRawId());
            return false; // it would come back to us
        }
        const TActorId sender = ev->Sender;
        const ui64 cookie = ev->Cookie;
        NWilson::TTraceId traceId = std::move(ev->TraceId);
        TActivationContext::Send(CreateEventForBSProxy(sender, serviceId, ev->Release().Release(), cookie,
            std::move(traceId)));
        return true;
    }

    template<typename TEvent>
    void HandleEnqueue(TAutoPtr<TEventHandle<TEvent>> ev) {
        if (ResendToGroupService(ev)) {
            return;
        }
        YDB_LOG_DEBUG_COMP(NKikimrServices::BS_PROXY, "Dump group, handleEnqueue, marker",
            {"group", GroupId},
            {"handleEnqueue", ev->Get()->Print(false)},
            {"marker", "DSP17"});
        if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGet>) {
            LWTRACK(DSProxyGetEnqueue, ev->Get()->Orbit);
        } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvPut>) {
            LWTRACK(DSProxyPutEnqueue, ev->Get()->Orbit);
        }
        UnconfiguredBufferSize += ev->Get()->CalculateSize();
        InitQueue.emplace_back(ev.Release());
        if (UnconfiguredBufferSize > UnconfiguredBufferSizeLimit && InitQueue.size() > 1) {
            YDB_LOG_ERROR_COMP(NKikimrServices::BS_PROXY, ">, dropping the queue",
                {"group", GroupId},
                {"unconfiguredBufferSize", UnconfiguredBufferSize},
                {"unconfiguredBufferSizeLimit", UnconfiguredBufferSizeLimit},
                {"size", (ui64)InitQueue.size()},
                {"marker", "DSP08"});
            if (CurrentStateFunc() == &TThis::StateUnconfigured) {
                ErrorDescription = TStringBuilder() << "Too many requests while waiting for configuration (DSPE2)."
                        << " GroupId# " << GroupId
                        << " UnconfiguredStateTs# " << UnconfiguredStateTs
                        << " UnconfiguredStateReason " << UnconfiguredStateReasonStr(UnconfiguredStateReason);
                SetStateUnconfiguredTimeout();
            } else if (CurrentStateFunc() == &TThis::StateEstablishingSessions) {
                ErrorDescription = TStringBuilder() << "Too many requests while establishing sessions (DSPE5)."
                        << " GroupId# " << GroupId
                        << " EstablishingSessionsStateTs# " << EstablishingSessionsStateTs;
                SetStateEstablishingSessionsTimeout();
            }
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Normal state

    template<typename TEventPtr>
    void EnableWilsonTracing(TEventPtr &ev, TAtomic &sampleRate) {
        if (!ev->TraceId) {
            const ui64 rate = AtomicGet(sampleRate);
            if (rate) {
                const ui64 num = RandomNumber<ui64>(1000000); // in range [0, 1000000)
                if (num < rate) {
                    ev->TraceId = NWilson::TTraceId::NewTraceIdThrottled(15, Max<ui32>(), ThrottlingTimestamp,
                        TMonotonic::Now(), TDuration::Seconds(1));
                }
            }
        }
    }

    TMaybe<TGroupStat::EKind> PutHandleClassToGroupStatKind(NKikimrBlobStorage::EPutHandleClass handleClass) {
        switch (handleClass) {
        case NKikimrBlobStorage::TabletLog:
            return TGroupStat::EKind::PUT_TABLET_LOG;

        case NKikimrBlobStorage::UserData:
            return TGroupStat::EKind::PUT_USER_DATA;

        default:
            return {};
        }
    }

    void ProcessBatchedPutRequests(TBatchedPutQueue &batchedPuts, NKikimrBlobStorage::EPutHandleClass handleClass,
        TEvBlobStorage::TEvPut::ETactic tactic, bool reduceInterpileTraffic);
    void Handle(TEvStopBatchingPutRequests::TPtr& ev);
    void Handle(TEvStopBatchingGetRequests::TPtr& ev);

    // todo: in-fly tracking for cancelation and
    void PushRequest(IActor *actor, TInstant deadline);
    void Handle(TEvCheckDeadlines::TPtr& ev);
    void ScheduleDeadlineCheck();
    void HandleRequestActivity();
    bool CanEnterDormant() const;
    void SetDormant(bool isDormant);
    void HandleNormal(TEvBlobStorage::TEvGet::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvGetBlock::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvPut::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvBlock::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvPatch::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvDiscover::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvRange::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvCollectGarbage::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvStatus::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvAssimilate::TPtr &ev);
    void HandleNormal(TEvBlobStorage::TEvCheckIntegrity::TPtr &ev);
    void Handle(TEvBlobStorage::TEvBunchOfEvents::TPtr ev);
    void Handle(TEvDeathNote::TPtr ev);
    void Handle(TEvGetQueuesInfo::TPtr ev);
    void Handle(TEvExplicitMultiPut::TPtr ev);

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Error state

    NLog::EPriority CheckPriorityForErrorState() {
        TInstant now = TActivationContext::Now();
        if (HasInvalidGroupId()) {
            return InvalidGroupIdMuteChecker.Register(now, MuteDuration);
        } else {
            return ErrorStateMuteChecker.Register(now, MuteDuration);
        }
    }

    template<typename TEvent>
    void HandleError(TAutoPtr<TEventHandle<TEvent>> ev) {
        if (ResendToGroupService(ev)) {
            return; // other piles may serve it
        }
        bool full = false;
        if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvBlock> || std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbage>) {
            full = ev->Get()->IsMonitored;
        }
        EnsureMonitoring(full);
        IncMonEvent(ev->Get());
        SendErrorResponse(ev);
    }

    template<typename TEvent>
    void SendErrorResponse(const TAutoPtr<TEventHandle<TEvent>>& ev) {
        const NKikimrProto::EReplyStatus status = (!IsEjected || HasInvalidGroupId())
            ? NKikimrProto::ERROR
            : NKikimrProto::NO_GROUP;
        auto response = ev->Get()->MakeErrorResponse(status, ErrorDescription, GroupId);
        SetExecutionRelay(*response, std::move(ev->Get()->ExecutionRelay));
        NActors::NLog::EPriority priority = CheckPriorityForErrorState();
        YDB_LOG_COMP(priority, NKikimrServices::BS_PROXY, "HandleError",
            {"extraLogInfo", ExtraLogInfo},
            {"group", GroupId},
            {"ev", ev->Get()->Print(false)},
            {"response", response->Print(false)},
            {"marker", "DSP31"});
        Send(ev->Sender, response.release(), 0, ev->Cookie);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // All states

    void PassAway() override;

    void Handle(TEvTimeStats::TPtr& ev);
    void Handle(TEvRequestProxySessionsState::TPtr &ev);

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BS_PROXY_ACTOR;
    }

    TBlobStorageGroupProxy(TIntrusivePtr<TBlobStorageGroupInfo>&& info, TNodeLayoutInfoPtr nodeLayoutInfo,
        bool forceWaitAllDrives, TIntrusivePtr<TDsProxyNodeMon> &nodeMon,
        TIntrusivePtr<TStoragePoolCounters>&& storagePoolCounters, const TBlobStorageProxyParameters& params);

    TBlobStorageGroupProxy(ui32 groupId, bool isEjected, TIntrusivePtr<TDsProxyNodeMon> &nodeMon,
        const TBlobStorageProxyParameters& params);

    void Bootstrap();

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Configuration process

    void HandleUpdateResponsiveness();
    void ScheduleUpdateResponsiveness();

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // Group statistics

    const TDuration GroupStatUpdateInterval = TDuration::Seconds(10);
    bool GroupStatUpdatesStarted = false;
    bool GroupStatUpdateScheduled = false;
    TGroupStat Stat;

    void HandleUpdateGroupStat();
    void ScheduleUpdateGroupStat();
    void Handle(TEvLatencyReport::TPtr& ev);

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // State functions

    STRICT_STFUNC(StateCommon,
        hFunc(TEvStopBatchingPutRequests, Handle);
        hFunc(TEvStopBatchingGetRequests, Handle);
        hFunc(TEvDeathNote, Handle);
        hFunc(TEvRequestProxySessionsState, Handle);
        hFunc(TEvBlobStorage::TEvBunchOfEvents, Handle);
        hFunc(TEvTimeStats, Handle);
        cFunc(TEvents::TSystem::Poison, PassAway);
        hFunc(TEvBlobStorage::TEvConfigureProxy, Handle);
        hFunc(TEvProxyQueueState, Handle);
        cFunc(EvUpdateResponsiveness, HandleUpdateResponsiveness);
        cFunc(EvUpdateGroupStat, HandleUpdateGroupStat);
        hFunc(TEvLatencyReport, Handle);
        IgnoreFunc(TEvConfigureQueryTimeout);
        IgnoreFunc(TEvEstablishingSessionTimeout);
        fFunc(Ev5min, Handle5min);
        hFunc(TEvCheckDeadlines, Handle);
        hFunc(TEvGetQueuesInfo, Handle);
        hFunc(TEvExplicitMultiPut, Handle);
    )

#define REQUEST_HFUNC(EVENT, HANDLER) \
    case EVENT::EventType: { \
        typename EVENT::TPtr *x = reinterpret_cast<typename EVENT::TPtr*>(&ev); \
        HandleRequestActivity(); \
        HANDLER(*x); \
        break; \
    }

#define HANDLE_EVENTS(HANDLER) \
    REQUEST_HFUNC(TEvBlobStorage::TEvPut, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvGet, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvGetBlock, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvBlock, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvDiscover, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvRange, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvCollectGarbage, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvStatus, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvPatch, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvAssimilate, HANDLER); \
    REQUEST_HFUNC(TEvBlobStorage::TEvCheckIntegrity, HANDLER); \
    /**/

    STFUNC(StateUnconfigured) {
        switch (ev->GetTypeRewrite()) {
            HANDLE_EVENTS(HandleEnqueue);
            hFunc(TEvConfigureQueryTimeout, WakeupUnconfigured);
            default: return StateCommon(ev);
        }
    }

    STFUNC(StateUnconfiguredTimeout) {
        switch (ev->GetTypeRewrite()) {
            HANDLE_EVENTS(HandleError);
            default: return StateUnconfigured(ev);
        }
    }

    template<bool Timeout, typename TPtr>
    void HandleEstablishingSessions(TPtr& ev) {
        if constexpr (std::is_same_v<TPtr, TEvBlobStorage::TEvGet::TPtr>) {
            // A physical part can be reconstructed without a quorum of ordinary DSProxy queues.
            // The scheduler admits the read on its own queues. We still need a configured group and a cost model.
            if (ev->Get()->ReplicationQueues && Info && Sessions && Sessions->GroupQueues->CostModel &&
                    Info->CheckQuorumForConfiguredGroup(~TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology()))) {
                return HandleWork(ev);
            }
        }
        if constexpr (Timeout) {
            HandleError(ev);
        } else {
            HandleEnqueue(ev);
        }
    }

    STFUNC(StateEstablishingSessions) {
        switch (ev->GetTypeRewrite()) {
            HANDLE_EVENTS(HandleEstablishingSessions<false>);
            hFunc(TEvEstablishingSessionTimeout, WakeupEstablishingSessions);
            default: return StateCommon(ev);
        }
    }

    STFUNC(StateEstablishingSessionsTimeout) {
        switch (ev->GetTypeRewrite()) {
            HANDLE_EVENTS(HandleEstablishingSessions<true>);
            default: return StateEstablishingSessions(ev);
        }
    }

    template<typename TPtr>
    void HandleWork(TPtr& ev) {
        if (ResendToGroupService(ev)) {
            return;
        }
        if constexpr (requires { ev->Get()->WriteSource; }) {
            if (const auto& msg = *ev->Get(); msg.WriteSource == TWriteSource::BlobDepotRestore &&
                    (!msg.ForceGroupGeneration || Info->DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING)) {
                ErrorDescription = "restore requires a pinned recommissioning group";
                return HandleError(ev);
            }
        }
        HandleNormal(ev);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HANDLE_EVENTS(HandleWork);
            default: return StateCommon(ev);
        }
    }

    STFUNC(StateEjected) {
        switch (ev->GetTypeRewrite()) {
            HANDLE_EVENTS(HandleError);
            default: return StateCommon(ev);
        }
    }

    TActorId BridgeProxyId;
    TActorId InlinePileBridgeProxyId; // bridge proxy in front of us when we serve the inline pile of the group

    STFUNC(StateForward) {
        switch (ev->GetTypeRewrite()) {
            case TEvents::TSystem::Poison:
                PassAway();
                [[fallthrough]];
            case TEvBlobStorage::EvConfigureProxy:
            case TEvBlobStorage::EvPut:
            case TEvBlobStorage::EvGet:
            case TEvBlobStorage::EvGetBlock:
            case TEvBlobStorage::EvBlock:
            case TEvBlobStorage::EvDiscover:
            case TEvBlobStorage::EvRange:
            case TEvBlobStorage::EvCollectGarbage:
            case TEvBlobStorage::EvStatus:
            case TEvBlobStorage::EvPatch:
            case TEvBlobStorage::EvAssimilate:
            case TEvBlobStorage::EvCheckIntegrity:
            case TEvBlobStorage::EvBunchOfEvents:
                TActivationContext::Send(IEventHandle::Forward(ev, BridgeProxyId));
                break;
        }
    }
};

}
