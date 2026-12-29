#pragma once

#include "defs.h"
#include "dsproxy_mon.h"
#include "dsproxy_responsiveness.h"
#include "log_acc.h"
#include "group_sessions.h"

#include <ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/storagepoolmon/storagepool_counters.h>
#include <ydb/core/blobstorage/vdisk/ingress/blobstorage_ingress.h>
#include <ydb/core/blobstorage/base/batched_vec.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/base/dsproxy_events.h>
#include <ydb/core/blobstorage/base/transparent.h>
#include <ydb/core/blobstorage/backpressure/queue_backpressure_client.h>
#include <ydb/core/blobstorage/common/immediate_control_defaults.h>
#include <ydb/core/retro_tracing_impl/spans/lazy_retro_span.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/group_stat.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <util/generic/hash_set.h>

namespace NKikimr {

LWTRACE_USING(BLOBSTORAGE_PROVIDER);

constexpr ui32 TypicalPartsInBlob = 6;
constexpr ui32 TypicalDisksInSubring = 8;

constexpr ui32 MaxBatchedPutSize = 64 * 1024 - 512 - 5; // (MinHugeBlobInBytes - 1 - TDiskBlob::HugeBlobOverhead) for ssd and nvme

const TDuration ProxyConfigurationTimeout = TDuration::Seconds(10);
const ui64 UnconfiguredBufferSizeLimit = 32 << 20;

const TDuration ProxyEstablishSessionsTimeout = TDuration::Seconds(5);

const TDuration DsMinimumDelayBetweenPutWakeups = TDuration::Seconds(1);
const TDuration DsMaximumDelayBetweenPutWakeups = TDuration::Seconds(60);

const ui64 BufferSizeThreshold = 1 << 20;

const bool IsHandoffAccelerationEnabled = false;

const bool IsEarlyRequestAbortEnabled = false;
const bool IngressAsAReasonForErrorEnabled = false;

const ui32 BeginRequestSize = 10;
const ui32 MaxRequestSize = 1000;

const ui32 MaskSizeBits = 32;

constexpr bool WithMovingPatchRequestToStaticNode = true;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Common types
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct TDiskDelayPrediction {
    ui64 PredictedNs;
    ui32 DiskIdx;

    bool operator<(const TDiskDelayPrediction& other) const {
        return PredictedNs > other.PredictedNs;
    }
};

using TDiskDelayPredictions = TStackVec<TDiskDelayPrediction, TypicalDisksInSubring>;

struct TGroupLatencyReport {
    TMaybe<TGroupStat::EKind> Kind;
    std::array<ui8, MaxBatchedPutRequests> Buckets{};
    ui8 Count = 0;

    void Add(TDuration sample) {
        static_assert(NumGroupStatBuckets - 1 <= Max<ui8>());
        static_assert(MaxBatchedPutRequests <= Max<ui8>());
        Y_ABORT_UNLESS(Count < Buckets.size());
        Buckets[Count++] = TLatencyHistogram::GetBucket(sample);
    }

    void ApplyTo(TGroupStat& stat, TInstant now) const {
        stat.UpdateBuckets(*Kind, {Buckets.data(), Count}, now);
    }
};

struct TEvDeathNote : public TEventLocal<TEvDeathNote, TEvBlobStorage::EvDeathNote> {
    TStackVec<std::pair<TDiskResponsivenessTracker::TDiskId, TDuration>, 16> Responsiveness;
    TGroupLatencyReport Latency;

    TEvDeathNote(const TStackVec<std::pair<TDiskResponsivenessTracker::TDiskId, TDuration>, 16> &responsiveness,
            const TGroupLatencyReport& latency)
        : Responsiveness(responsiveness)
        , Latency(latency)
    {}
};

struct TEvAbortOperation : public TEventLocal<TEvAbortOperation, TEvBlobStorage::EvAbortOperation>
{};

struct TEvLatencyReport : public TEventLocal<TEvLatencyReport, TEvBlobStorage::EvLatencyReport> {
    TGroupLatencyReport Latency;

    explicit TEvLatencyReport(const TGroupLatencyReport& latency)
        : Latency(latency)
    {}
};

inline TStoragePoolCounters::EHandleClass HandleClassToHandleClass(NKikimrBlobStorage::EGetHandleClass handleClass) {
    switch (handleClass) {
        case NKikimrBlobStorage::FastRead:
            return TStoragePoolCounters::EHandleClass::HcGetFast;
        case NKikimrBlobStorage::AsyncRead:
            return TStoragePoolCounters::EHandleClass::HcGetAsync;
        case NKikimrBlobStorage::Discover:
            return TStoragePoolCounters::EHandleClass::HcGetDiscover;
        case NKikimrBlobStorage::LowRead:
            return TStoragePoolCounters::EHandleClass::HcGetLow;
    }
    return TStoragePoolCounters::EHandleClass::HcCount;
}

inline TStoragePoolCounters::EHandleClass HandleClassToHandleClass(NKikimrBlobStorage::EPutHandleClass handleClass) {
    switch (handleClass) {
        case NKikimrBlobStorage::TabletLog:
            return TStoragePoolCounters::EHandleClass::HcPutTabletLog;
        case NKikimrBlobStorage::UserData:
            return TStoragePoolCounters::EHandleClass::HcPutUserData;
        case NKikimrBlobStorage::AsyncBlob:
            return TStoragePoolCounters::EHandleClass::HcPutAsync;
    }
    return TStoragePoolCounters::EHandleClass::HcCount;
}

NActors::NLog::EPriority PriorityForStatusOutbound(NKikimrProto::EReplyStatus status);
NActors::NLog::EPriority PriorityForStatusResult(NKikimrProto::EReplyStatus status);
NActors::NLog::EPriority PriorityForStatusInbound(NKikimrProto::EReplyStatus status);

#define DSPROXY_ENUM_DISK_EVENTS(XX) \
    XX(TEvBlobStorage::TEvVMovedPatch) \
    XX(TEvBlobStorage::TEvVPatchStart) \
    XX(TEvBlobStorage::TEvVPatchDiff) \
    XX(TEvBlobStorage::TEvVPatchXorDiff) \
    XX(TEvBlobStorage::TEvVPut) \
    XX(TEvBlobStorage::TEvVMultiPut) \
    XX(TEvBlobStorage::TEvVGet) \
    XX(TEvBlobStorage::TEvVBlock) \
    XX(TEvBlobStorage::TEvVGetBlock) \
    XX(TEvBlobStorage::TEvVCollectGarbage) \
    XX(TEvBlobStorage::TEvVGetBarrier) \
    XX(TEvBlobStorage::TEvVStatus) \
    XX(TEvBlobStorage::TEvVAssimilate) \
//

inline void SetExecutionRelay(IEventBase& ev, std::shared_ptr<TEvBlobStorage::TExecutionRelay> executionRelay) {
    switch (const ui32 type = ev.Type()) {
#define XX(T) \
        case T::EventType: \
            static_cast<T&>(ev).ExecutionRelay = std::move(executionRelay); \
            break; \
        case T##Result::EventType: \
            static_cast<T##Result&>(ev).ExecutionRelay = std::move(executionRelay); \
            break; \
        //

        DSPROXY_ENUM_EVENTS(XX)
#undef XX

        default:
            Y_ABORT("unexpected event Type# 0x%08" PRIx32, type);
    }
}

struct TAccelerationParams {
    double SlowDiskThreshold = DefaultSlowDiskThreshold;
    double PredictedDelayMultiplier = DefaultPredictedDelayMultiplier;
    ui32 MaxNumOfSlowDisks = DefaultMaxNumOfSlowDisks;
    bool EnableStickyGetAcceleration = DefaultEnableStickyGetAcceleration;
};

class TBlobStorageGroupRequestActor : public TActor<TBlobStorageGroupRequestActor> {
public:
    template<typename TEv>
    struct TCommonParameters {
        TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
        TIntrusivePtr<TGroupQueues> GroupQueues;
        TIntrusivePtr<TBlobStorageGroupProxyMon> Mon;
        TActorId Source = TActorId{};
        ui64 Cookie = 0;
        TMonotonic Now;
        TIntrusivePtr<TStoragePoolCounters>& StoragePoolCounters;
        ui32 RestartCounter;
        NWilson::TTraceId TraceId = {};
        TEv* Event = nullptr;
        std::shared_ptr<TEvBlobStorage::TExecutionRelay> ExecutionRelay = nullptr;

        bool LogAccEnabled = false;
        TMaybe<TGroupStat::EKind> LatencyQueueKind = {};

        std::optional<ui32> ForceGroupGeneration; // work only with this specific group generation and nothing else
        bool DoSendDeathNote = true; // unschedules DSProxy timeout on termination, be careful with disabling

        bool EnableStorageRetroTraceGeneration = false;
        bool EnableStorageRetroTraceCollectionSlowRequests = false;
        bool EnableChecksumCalcAndValidationOnDsProxy = false;

        std::optional<TMessageRelevanceWatcher> ExternalRelevanceWatcher = std::nullopt;
    };

    struct TTypeSpecificParameters {
        NKikimrServices::EServiceKikimr LogComponent;
        const char* Name;
        NKikimrServices::TActivity::EType Activity;
    };

public:
    // The batched put path builds the actor out of a queue of events instead of a single one and
    // leaves Event unset; each of those events keeps its own kind, so the request-wide one is never
    // consulted there.
    template<typename TEv>
    static NKikimrBlobStorage::TDataKind::E DataKindOf(const TEv *ev) {
        return ev ? ev->DataKind : NKikimrBlobStorage::TDataKind::USER;
    }

    template<typename TGroupRequestParameters>
    TBlobStorageGroupRequestActor(TGroupRequestParameters& params)
        : TActor(&TThis::InitialStateFunc, params.TypeSpecific.Activity)
        , Info(std::move(params.Common.GroupInfo))
        , GroupQueues(std::move(params.Common.GroupQueues))
        , Mon(std::move(params.Common.Mon))
        , PoolCounters(params.Common.StoragePoolCounters)
        , LogCtx(params.TypeSpecific.LogComponent, params.Common.LogAccEnabled)
        , ParentSpan(TWilson::BlobStorage, std::move(params.Common.TraceId), params.TypeSpecific.Name)
        , RestartCounter(params.Common.RestartCounter)
        , DataKind(DataKindOf(params.Common.Event))
        , IsProxySubrequest(params.Common.Event && params.Common.Event->IsProxySubrequest)
        , CostModel(GroupQueues->CostModel)
        , RequestStartTime(params.Common.Now)
        , Source(params.Common.Source)
        , Cookie(params.Common.Cookie)
        , RelevanceOwner(std::make_shared<TMessageRelevanceTracker>())
        , ExternalRelevanceWatcher(std::move(params.Common.ExternalRelevanceWatcher))
        , Latency{params.Common.LatencyQueueKind}
        , RacingDomains(&Info->GetTopology())
        , ExecutionRelay(std::move(params.Common.ExecutionRelay))
        , ForceGroupGeneration(params.Common.ForceGroupGeneration)
        , DoSendDeathNote(params.Common.DoSendDeathNote)
        , EnableStorageRetroTraceCollectionSlowRequests(params.Common.EnableStorageRetroTraceCollectionSlowRequests)
    {
        if (NWilson::TSpan* parentWilsonSpan = ParentSpan.GetWilsonSpanPtr()) {
            const NWilson::TTraceId& parentTraceId = ParentSpan.GetTraceId();
            Span = NWilson::TSpan(TWilson::BlobStorage, NWilson::TTraceId::NewTraceId(parentTraceId.GetVerbosity(),
                    parentTraceId.GetTimeToLive()), params.TypeSpecific.Name);
            parentWilsonSpan->Link(Span.GetTraceId());

            // if for extra safety
            if (NWilson::TSpan* wilsonSpan = Span.GetWilsonSpanPtr()) {
                wilsonSpan->Attribute("GroupId", Info->GroupID.GetRawId());
                wilsonSpan->Attribute("RestartCounter", RestartCounter);
                wilsonSpan->Attribute("database", AppData()->TenantName);
                wilsonSpan->Attribute("storagePool", Info->GetStoragePoolName());
                params.Common.Event->ToSpan(*wilsonSpan);
            }
        } else if (ParentSpan.GetRetroSpanPtr()) {
            const NWilson::TTraceId& parentTraceId = ParentSpan.GetTraceId();
            Span = TLazyRetroSpan(TWilson::BlobStorage, NWilson::TTraceId::NewTraceId(TWilson::BlobStorage,
                    parentTraceId.GetTimeToLive(), true), "DSProxy.Retro");
        } else if (params.Common.EnableStorageRetroTraceGeneration) {
            Span = TLazyRetroSpan(TWilson::BlobStorage, NWilson::TTraceId::NewTraceId(TWilson::BlobStorage, Max<ui32>(), true),
                    "DSProxy.Retro");
        }

        Y_ABORT_UNLESS(CostModel);
    }

    virtual ~TBlobStorageGroupRequestActor() = default;

    bool BootstrapCheck();

    virtual void Bootstrap() = 0;
    virtual void ReplyAndDie(NKikimrProto::EReplyStatus status) = 0;
    virtual std::unique_ptr<IEventBase> RestartQuery(ui32 counter) = 0;
    virtual ERequestType GetRequestType() const = 0;
    virtual ::NMonitoring::TDynamicCounters::TCounterPtr& GetActiveCounter() const = 0;

    void Registered(TActorSystem *as, const TActorId& parentId) override;

    STFUNC(InitialStateFunc);

    void BootstrapImpl();

    void CountEvent(IEventBase *ev, ui32 type) const;

    void CountPut(ui32 bufferBytes);

    TActorId GetVDiskActorId(const TVDiskIdShort &shortId) const;

    bool CheckForTermErrors(bool suppressCommonErrors, const NProtoBuf::Message& record, ui32 type,
        NKikimrProto::EReplyStatus status, TVDiskID vdiskId, const NKikimrBlobStorage::TGroupInfo *group,
        bool& setErrorAndPostpone, bool& setRaceToError);
    bool ProcessEvent(TAutoPtr<IEventHandle>& ev, bool suppressCommonErrors = false);

    void SendToQueue(std::unique_ptr<IEventBase> event, ui64 cookie, bool timeStatsEnabled = false,
        const TReplicationQueues* replicationQueues = nullptr);

    void ProcessReplyFromQueue(IEventBase *ev);

    static TLogoBlobID GetBlobId(TEvBlobStorage::TEvVPut& ev);
    static TLogoBlobID GetBlobId(TEvBlobStorage::TEvVMultiPut& ev);
    static TLogoBlobID GetBlobId(TEvBlobStorage::TEvVMovedPatch& ev);
    static TLogoBlobID GetBlobId(TEvBlobStorage::TEvVPatchStart& ev);
    static TLogoBlobID GetBlobId(TEvBlobStorage::TEvVPatchDiff& ev);

    template<typename TEvent>
    void SendToProxy(std::unique_ptr<TEvent> event, ui64 cookie = 0, NWilson::TTraceId traceId = {}) {
        if constexpr (std::is_base_of_v<TEvBlobStorage::TEvRequestCommon, TEvent>) {
            event->IsProxySubrequest = true;
            event->ForceGroupGeneration = ForceGroupGeneration;
            event->DataKind = DataKind;
        }
        Send(ProxyActorId, event.release(), 0, cookie, std::move(traceId));
    }

    void SendResponseAndDie(std::unique_ptr<IEventBase>&& ev, TBlobStorageGroupProxyTimeStats *timeStats, TActorId source, ui64 cookie);
    void SendResponseAndDie(std::unique_ptr<IEventBase>&& ev, TBlobStorageGroupProxyTimeStats *timeStats = nullptr);

    void SendLatencyReport();
    void PassAway() override;

    void SendResponse(std::unique_ptr<IEventBase>&& ev, TBlobStorageGroupProxyTimeStats *timeStats, TActorId source,
        ui64 cookie, bool term = true);
    void SendResponse(std::unique_ptr<IEventBase>&& ev, TBlobStorageGroupProxyTimeStats *timeStats = nullptr);

    static double GetStartTime(const NKikimrBlobStorage::TTimestamps& timestamps);
    static double GetTotalTimeMs(const NKikimrBlobStorage::TTimestamps& timestamps);
    static double GetVDiskTimeMs(const NKikimrBlobStorage::TTimestamps& timestamps);

    bool CancelIfIrrelevant();
    bool CheckForExternalCancellation() const;

private:
    void CheckPostponedQueue();
    void SampleRecoveryEpochs(NKikimrBlobStorage::EVDiskQueueId queueId);
    void CompareRecoveryEpoch(const IEventBase& ev);

protected:
    const TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TIntrusivePtr<TGroupQueues> GroupQueues;
    TIntrusivePtr<TBlobStorageGroupProxyMon> Mon;
    TIntrusivePtr<TStoragePoolCounters> PoolCounters;
    TLogContext LogCtx;
    TLazyRetroSpan ParentSpan;
    TLazyRetroSpan Span;
    TStackVec<std::pair<TDiskResponsivenessTracker::TDiskId, TDuration>, 16> Responsiveness;
    TString ErrorReason;
    TMaybe<TStoragePoolCounters::EHandleClass> RequestHandleClass;
    ui32 RequestBytes = 0;
    ui32 GeneratedSubrequests = 0;
    ui32 GeneratedSubrequestBytes = 0;
    bool Dead = false;
    const ui32 RestartCounter = 0;
    // Admission hint of the request being served; it has to reach every write this request makes on
    // its own -- notably the parts a MustRestoreFirst read rewrites -- and every internal request it
    // spawns on the way there.
    const NKikimrBlobStorage::TDataKind::E DataKind = NKikimrBlobStorage::TDataKind::USER;
    const bool IsProxySubrequest;
    std::shared_ptr<const TCostModel> CostModel;
    const TMonotonic RequestStartTime;
    THashMap<ui32, TActorId> NodeSubscriptions;
    bool TrackRecoveryEpochs = false; // set by the requests that combine replies of several VDisks to confirm durability
    // The replies received before the last mismatch can be relied on only if their VDisks have still had the data after it.
    ui32 NumRecoveryEpochMismatches = 0;

private:
    const TActorId Source;
    const ui64 Cookie;
    TMessageRelevanceOwner RelevanceOwner;
    std::optional<TMessageRelevanceWatcher> ExternalRelevanceWatcher;
    ui32 RequestsInFlight = 0;
    // Per order number, as known before sending the first request, or as received with the last mismatching reply.
    TStackVec<ui64, TypicalDisksInSubring> RecoveryEpochs;
    std::unique_ptr<IEventBase> Response;
    TGroupLatencyReport Latency;
    THPTimer Timer;
    std::deque<std::unique_ptr<IEventHandle>> PostponedQ;
    TBlobStorageGroupInfo::TGroupFailDomains RacingDomains; // a set of domains we've received RACE from
    TActorId ProxyActorId;
    std::shared_ptr<TEvBlobStorage::TExecutionRelay> ExecutionRelay;
    bool ExecutionRelayUsed = false;
    bool FirstResponse = true;
    std::optional<ui32> ForceGroupGeneration;
    ui32 RacingGeneration = 0;
    bool DoSendDeathNote;

protected:
    const bool EnableStorageRetroTraceCollectionSlowRequests = false;

    // the request has raced with the group of this generation somewhere else (e.g. in the remote pile it was sent to)
    void AccountRacingGeneration(ui32 generation) {
        RacingGeneration = Max(RacingGeneration, generation);
    }
};

void Encrypt(char *destination, const char *source, size_t shift, size_t sizeBytes, const TLogoBlobID &id,
        const TBlobStorageGroupInfo &info);

void EncryptInplace(TRope& rope, ui32 offset, ui32 size, const TLogoBlobID& id, const TBlobStorageGroupInfo& info);

void Decrypt(char *destination, const char *source, size_t shift, size_t sizeBytes, const TLogoBlobID &id,
        const TBlobStorageGroupInfo &info);
void DecryptInplace(TRope& rope, ui32 offset, ui32 shift, ui32 size, const TLogoBlobID& id, const TBlobStorageGroupInfo& info);

struct TBlobStorageGroupRangeParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvRange> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_RANGE,
        .Name = "DSProxy.Range",
        .Activity = NKikimrServices::TActivity::BS_GROUP_RANGE,
    };
};
IActor* CreateBlobStorageGroupRangeRequest(TBlobStorageGroupRangeParameters params);

struct TMirror3dcPutOptions {
    bool EnableRequestMod3x3ForMinLatency = false;
    bool Enable3Plus3ForMinLatency = false;
};

struct TBlobStorageGroupPutParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvPut> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_PUT,
        .Name = "DSProxy.Put",
        .Activity = NKikimrServices::TActivity::BS_PROXY_PUT_ACTOR,
    };
    bool TimeStatsEnabled;
    TDiskResponsivenessTracker::TPerDiskStatsPtr Stats;
    TMirror3dcPutOptions Mirror3dcPutOptions;
    TAccelerationParams AccelerationParams;
    TDuration LongRequestThreshold;
    TDuration MaxTimeout = TDuration::Seconds(60);
};
IActor* CreateBlobStorageGroupPutRequest(TBlobStorageGroupPutParameters params);

struct TBlobStorageGroupMultiPutParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvPut> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_PUT,
        .Name = "DSProxy.Put",
        .Activity = NKikimrServices::TActivity::BS_PROXY_PUT_ACTOR,
    };

    TBatchedVec<TEvBlobStorage::TEvPut::TPtr>& Events;
    bool TimeStatsEnabled;
    TDiskResponsivenessTracker::TPerDiskStatsPtr Stats;
    NKikimrBlobStorage::EPutHandleClass HandleClass;
    TEvBlobStorage::TEvPut::ETactic Tactic;
    TMirror3dcPutOptions Mirror3dcPutOptions;
    TAccelerationParams AccelerationParams;
    TDuration LongRequestThreshold;
    TDuration MaxTimeout = TDuration::Seconds(60);
    bool ReduceInterpileTraffic;

    static ui32 CalculateRestartCounter(TBatchedVec<TEvBlobStorage::TEvPut::TPtr>& events) {
        ui32 maxRestarts = 0;
        for (const auto& ev : events) {
            maxRestarts = std::max(maxRestarts, ev->Get()->RestartCounter);
        }
        return maxRestarts;
    }
};
IActor* CreateBlobStorageGroupPutRequest(TBlobStorageGroupMultiPutParameters params);

struct TBlobStorageGroupGetParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvGet> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_GET,
        .Name = "DSProxy.Get",
        .Activity = NKikimrServices::TActivity::BS_PROXY_GET_ACTOR,
    };
    TNodeLayoutInfoPtr NodeLayout;
    TAccelerationParams AccelerationParams;
    TDuration LongRequestThreshold;
};
IActor* CreateBlobStorageGroupGetRequest(TBlobStorageGroupGetParameters params);

struct TBlobStorageGroupPatchParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvPatch> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_PATCH,
        .Name = "DSProxy.Patch",
        .Activity = NKikimrServices::TActivity::BS_PROXY_PATCH_ACTOR,
    };

    bool UseVPatch = false;
    bool EnableVPatchForTesting = false;
};
IActor* CreateBlobStorageGroupPatchRequest(TBlobStorageGroupPatchParameters params);

struct TBlobStorageGroupMultiGetParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvGet> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_MULTIGET,
        .Name = "DSProxy.MultiGet",
        .Activity = NKikimrServices::TActivity::BS_PROXY_MULTIGET_ACTOR,
    };
    bool UseVPatch = false;
};
IActor* CreateBlobStorageGroupMultiGetRequest(TBlobStorageGroupMultiGetParameters params);

struct TBlobStorageGroupRestoreGetParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvGet> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_INDEXRESTOREGET,
        .Name = "DSProxy.IndexRestoreGet",
        .Activity = NKikimrServices::TActivity::BS_PROXY_INDEXRESTOREGET_ACTOR,
    };
};
IActor* CreateBlobStorageGroupIndexRestoreGetRequest(TBlobStorageGroupRestoreGetParameters params);

struct TBlobStorageGroupCheckIntegrityParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvCheckIntegrity> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_CHECKINTEGRITY,
        .Name = "DSProxy.CheckIntegrity",
        .Activity = NKikimrServices::TActivity::BS_PROXY_CHECKINTEGRITY_ACTOR,
    };
};
IActor* CreateBlobStorageGroupCheckIntegrityRequest(TBlobStorageGroupCheckIntegrityParameters params);

struct TBlobStorageGroupDiscoverParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvDiscover> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_DISCOVER,
        .Name = "DSProxy.Discover",
        .Activity = NKikimrServices::TActivity::BS_GROUP_DISCOVER,
    };
};
IActor* CreateBlobStorageGroupDiscoverRequest(TBlobStorageGroupDiscoverParameters params);
IActor* CreateBlobStorageGroupMirror3dcDiscoverRequest(TBlobStorageGroupDiscoverParameters params);
IActor* CreateBlobStorageGroupMirror3of4DiscoverRequest(TBlobStorageGroupDiscoverParameters params);

struct TBlobStorageGroupCollectGarbageParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvCollectGarbage> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_COLLECT,
        .Name = "DSProxy.CollectGarbage",
        .Activity = NKikimrServices::TActivity::BS_GROUP_COLLECT_GARBAGE,
    };
};
IActor* CreateBlobStorageGroupCollectGarbageRequest(TBlobStorageGroupCollectGarbageParameters params);

struct TBlobStorageGroupMultiCollectParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvCollectGarbage> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_MULTICOLLECT,
        .Name = "DSProxy.MultiCollect",
        .Activity = NKikimrServices::TActivity::BS_PROXY_MULTICOLLECT_ACTOR,
    };
};
IActor* CreateBlobStorageGroupMultiCollectRequest(TBlobStorageGroupMultiCollectParameters params);

struct TBlobStorageGroupBlockParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvBlock> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_BLOCK,
        .Name = "DSProxy.Block",
        .Activity = NKikimrServices::TActivity::BS_GROUP_BLOCK,
    };
};
IActor* CreateBlobStorageGroupBlockRequest(TBlobStorageGroupBlockParameters params);

struct TBlobStorageGroupGetBlockParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvGetBlock> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_GETBLOCK,
        .Name = "DSProxy.GetBlock",
        .Activity = NKikimrServices::TActivity::BS_GROUP_GETBLOCK,
    };
};
IActor* CreateBlobStorageGroupGetBlockRequest(TBlobStorageGroupGetBlockParameters params);

struct TBlobStorageGroupStatusParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvStatus> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_STATUS,
        .Name = "DSProxy.Status",
        .Activity = NKikimrServices::TActivity::BS_PROXY_STATUS_ACTOR,
    };
};
IActor* CreateBlobStorageGroupStatusRequest(TBlobStorageGroupStatusParameters params);

struct TBlobStorageGroupAssimilateParameters {
    TBlobStorageGroupRequestActor::TCommonParameters<TEvBlobStorage::TEvAssimilate> Common;
    TBlobStorageGroupRequestActor::TTypeSpecificParameters TypeSpecific = {
        .LogComponent = NKikimrServices::BS_PROXY_ASSIMILATE,
        .Name = "DSProxy.Assimilate",
        .Activity = NKikimrServices::TActivity::BS_GROUP_ASSIMILATE,
    };
};
IActor* CreateBlobStorageGroupAssimilateRequest(TBlobStorageGroupAssimilateParameters params);

IActor* CreateBlobStorageGroupEjectedProxy(ui32 groupId, TIntrusivePtr<TDsProxyNodeMon> &nodeMon,
    const TControlWrapper& dormantTimeoutMinutes = DormantTimeoutDefaultControl);

struct TBlobStorageProxyControlWrappers {
    TMemorizableControlWrapper EnablePutBatching;
    TMemorizableControlWrapper EnableVPatch;

    TMemorizableControlWrapper LongRequestThresholdMs = LongRequestThresholdDefaultControl;
    TMemorizableControlWrapper MaxPutTimeoutSeconds = MaxPutTimeoutDefaultControl;
    TMemorizableControlWrapper DormantTimeoutMinutes = DormantTimeoutDefaultControl;

    TMemorizableControlWrapper EnableStorageRetroTraceGeneration = EnableStorageRetroTraceGenerationDefaultControl;
    TMemorizableControlWrapper EnableStorageRetroTraceCollectionSlowRequests =
            EnableStorageRetroTraceCollectionSlowRequestsDefaultControl;
    TMemorizableControlWrapper EnableChecksumCalcAndValidationOnDsProxy =
            EnableChecksumCalcAndValidationOnDsProxyDefaultControl;

#define DEVICE_TYPE_SEPECIFIC_MEMORIZABLE_CONTROLS(prefix)              \
    TMemorizableControlWrapper prefix = prefix##DefaultControl;         \
    TMemorizableControlWrapper prefix##HDD = prefix##DefaultControl;    \
    TMemorizableControlWrapper prefix##SSD = prefix##DefaultControl

    // Acceleration parameters
    DEVICE_TYPE_SEPECIFIC_MEMORIZABLE_CONTROLS(SlowDiskThreshold);
    DEVICE_TYPE_SEPECIFIC_MEMORIZABLE_CONTROLS(PredictedDelayMultiplier);
    DEVICE_TYPE_SEPECIFIC_MEMORIZABLE_CONTROLS(MaxNumOfSlowDisks);
    TMemorizableControlWrapper EnableStickyGetAcceleration = EnableStickyGetAccelerationDefaultControl;

#undef DEVICE_TYPE_SEPECIFIC_MEMORIZABLE_CONTROLS

};

struct TBlobStorageProxyParameters {
    bool UseActorSystemTimeInBSQueue = false;

    TBlobStorageProxyControlWrappers Controls;
};

IActor* CreateBlobStorageGroupProxyConfigured(TIntrusivePtr<TBlobStorageGroupInfo>&& info, TNodeLayoutInfoPtr nodeLayoutInfo,
    bool forceWaitAllDrives, TIntrusivePtr<TDsProxyNodeMon> &nodeMon,
    TIntrusivePtr<TStoragePoolCounters>&& storagePoolCounters, const TBlobStorageProxyParameters& params);

IActor* CreateBlobStorageGroupProxyUnconfigured(ui32 groupId, TIntrusivePtr<TDsProxyNodeMon> &nodeMon,
    const TBlobStorageProxyParameters& params);

}//NKikimr
