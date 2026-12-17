#pragma once

#include "hive.h"
#include "metrics.h"
#include "event_history.h"

namespace NKikimr {
namespace NHive {

struct TNodeInfo;
struct TLeaderTabletInfo;
struct TFollowerTabletInfo;

struct TCounters {
    TVector<ui64> Simple;
    TVector<i64> SimpleDelta;
    TVector<ui64> Cumulative;
    TVector<ui64> CumulativeDelta;

    void UpdateCounters(const NKikimrTabletCountersAggregator::TTabletCounters& counters) {
        {
            size_t size = counters.SimpleCountersSize();
            Simple.resize(size);
            SimpleDelta.resize(size);
            for (size_t i = 0; i < size; ++i) {
                ui64 newValue = counters.GetSimpleCounters(i);
                i64 deltaValue = newValue - Simple[i];
                Simple[i] = newValue;
                SimpleDelta[i] = deltaValue;
            }
        }
        {
            size_t size = counters.CumulativeCountersSize();
            Cumulative.resize(Max(size, Cumulative.size()), 0);
            CumulativeDelta.resize(Max(size, CumulativeDelta.size()), 0);
            for (size_t i = 0; i < size; ++i) {
                ui64 newValue = counters.GetCumulativeCounters(i);
                ui64 deltaValue = Cumulative[i] <= newValue ? newValue - Cumulative[i] : newValue;
                Cumulative[i] = newValue;
                CumulativeDelta[i] = deltaValue;
            }
        }
    }

    void UpdateCounters(const TCounters& counters) {
        {
            size_t size = counters.Simple.size();
            Simple.resize(size);
            SimpleDelta.resize(size);
            for (size_t i = 0; i < size; ++i) {
                i64 deltaValue = counters.SimpleDelta[i];
                Simple[i] += deltaValue;
                SimpleDelta[i] = deltaValue;
            }
        }
        {
            size_t size = counters.CumulativeDelta.size();
            Cumulative.resize(Max(size, Cumulative.size()), 0);
            CumulativeDelta.resize(Max(size, CumulativeDelta.size()), 0);
            for (size_t i = 0; i < size; ++i) {
                ui64 deltaValue = counters.CumulativeDelta[i];
                Cumulative[i] += deltaValue;
                CumulativeDelta[i] = deltaValue;
            }
        }
    }
};

struct TTabletCountersInfo {
    TCounters ExecutorCounters;
    TCounters AppCounters;

    void UpdateCounters(const NKikimrTabletCountersAggregator::TTabletCountersInfo& countersInfo) {
        if (countersInfo.HasExecutorCounters())
            ExecutorCounters.UpdateCounters(countersInfo.GetExecutorCounters());
        if (countersInfo.HasAppCounters())
            AppCounters.UpdateCounters(countersInfo.GetAppCounters());
    }
};

struct TTabletDebugState {
    ui32 NodesDead = 0;
    ui32 NodesDown = 0;
    ui32 NodesNotAllowed = 0;
    ui32 NodesInDatacentersNotAllowed = 0;
    bool LeaderNotRunning = false;
    ui32 NodesWithLeaderNotLocal = 0;
    ui32 NodesWithoutDomain = 0;
    ui32 NodesFilledWithDatacenterFollowers = 0;
    ui32 NodesWithoutResources = 0;
    ui32 NodesWithSomeoneFromOurFamily = 0;
    ui32 NodesWithoutLocation = 0;
};

struct TTabletInfo {
    friend class TTxMonEvent_TabletInfo;
public:
    using EVolatileState = NKikimrHive::ETabletVolatileState;
    using EBalancerPolicy = NKikimrHive::EBalancerPolicy;

    enum class ETabletRole {
        Leader,
        Follower
    };

    // A running node keeps these frequently scanned fields together. When a
    // tablet stops or moves, the same state is carried back to the tablet.
    struct TPlacementState {
        TTabletInfo* Tablet = nullptr;
        TInstant LastDecision;
        EBalancerPolicy Policy = EBalancerPolicy::POLICY_BALANCE;
        ui32 RunId = 0;
        ui16 Counted = 0;
        bool Eligible = false;

        ui16 MarkCounted(ui32 runId, ui16 mask) {
            if (RunId < runId) {
                RunId = runId;
                Counted = mask;
                return mask;
            }
            const ui16 added = mask & ~Counted;
            Counted |= mask;
            return added;
        }
    };

protected:
    EVolatileState VolatileState;
    ETabletRole TabletRole;
    TInstant VolatileStateChangeTime;
    TPlacementState DetachedPlacement;
    TPlacementState* RunningPlacement = nullptr;
    friend struct TNodeInfo;

public:
    static TString EVolatileStateName(EVolatileState value) {
        switch(value) {
        case EVolatileState::TABLET_VOLATILE_STATE_UNKNOWN: return "Unknown";
        case EVolatileState::TABLET_VOLATILE_STATE_STOPPED: return "Stopped";
        case EVolatileState::TABLET_VOLATILE_STATE_BOOTING: return "Booting";
        case EVolatileState::TABLET_VOLATILE_STATE_STARTING: return "Starting";
        case EVolatileState::TABLET_VOLATILE_STATE_RUNNING: return "Running";
        case EVolatileState::_TABLET_VOLATILE_STATE_BLOCKED: return "Blocked";
        default: return Sprintf("%d", static_cast<int>(value));
        }
    }

    static TString ETabletRoleName(ETabletRole value) {
        switch(value) {
        case ETabletRole::Leader: return "Leader";
        case ETabletRole::Follower: return "Follower";
        default: return Sprintf("%d", static_cast<int>(value));
        }
    }

    TInstant GetVolatileStateChangeTime() const {
        return VolatileStateChangeTime;
    }

    bool IsAllowedByBalancerPolicy() const; // balancer policy allows moves and the tablet type is not in the ignore list
    bool IsInBalancerCooldown(TInstant now) const; // moved by the balancer too recently

    // Return the subset of requested counters first observed by this run.
    const TPlacementState& GetPlacementState() const {
        return RunningPlacement ? *RunningPlacement : DetachedPlacement;
    }

    TPlacementState& GetPlacementState() {
        return RunningPlacement ? *RunningPlacement : DetachedPlacement;
    }

    ui16 MarkCountedByBalancerRun(ui32 runId, ui16 mask) {
        return GetPlacementState().MarkCounted(runId, mask);
    }

    void MakeBalancerDecision(TInstant now) {
        GetPlacementState().LastDecision = now;
    }

    THive& Hive;
    TNodeId PreferredNodeId;
    TNodeId NodeId;
    TNodeInfo* Node;
    TNodeId LastNodeId;
    TTabletCountersInfo Counters;
    // The tablet is counted in TNodeInfo::DataCenterBalanceTablets of its node, see THive::IsTabletCountedForDataCenterBalance
    bool CountedForDataCenterBalance = false;
    NKikimrHive::TTabletStatistics Statistics;

    TString GetLogPrefix() const;

protected:
    TMetrics ResourceValues; // current values of various metrics
    ui64 ProtoMetricsRevision = 0;
    ui64 PersistedProtoMetricsRevision = 0;
    // Both columns use the Hive's monotonic revision sequence. Execute submits all outstanding columns.
    ui64 LastSubmittedMetricsRevision = 0;
    void MarkProtoMetricsDirty();
    // Zero after commit, otherwise a revision unique across tablet incarnations in this Hive.
    ui64 AggregatesRevision;
    void MarkAggregatesDirty(ui8 columns = AllAggregateColumns);
    ui8 PendingAggregateColumns = AllAggregateColumns;
    TTabletMetricsAggregates ResourceMetricsAggregates;
    TResourceNormalizedValues ResourceNormalizedValues;
    // Estimated share of the node's total usage caused by this tablet, including load it causes
    // indirectly in shared pools. Only ever changed through SetUsageImpact, which keeps the owning
    // node's HighImpactTablets in sync.
    double UsageImpact = 0;

public:
    TVector<TActorId> ActorsToNotify; // ...OnCreation persistent
    TVector<TActorId> ActorsToNotifyOnRestart; // volatile
    double Weight;
    mutable TString BootState;
    // diagnostics only: newest events of this tablet, constructed on the first event, see THive::RecordTabletEvent
    mutable TEventHistory EventHistory;
    TInstant PostponedStart;
    bool IsBackup = false;
    TNodeId FailedNodeId = 0; // last time we tried to start the tablet, we failed on this node
    TInstant BootTime;
    ui64 BootAttemptId = 0;
    TNodeFilter NodeFilter;
    bool InWaitQueue = false;
    bool UpdateMetricsEnqueued = false;

    TTabletInfo(ETabletRole role, THive& hive);
    TTabletInfo(const TTabletInfo&) = delete;
    TTabletInfo(TTabletInfo&&) = delete;
    TTabletInfo& operator =(const TTabletInfo&) = delete;
    TTabletInfo& operator =(TTabletInfo&&) = delete;

    bool operator ==(const TTabletInfo& tablet) const {
        return this == &tablet;
    }

    EVolatileState GetVolatileState() const {
        return VolatileState;
    }

    bool IsLeader() const {
        return TabletRole == ETabletRole::Leader;
    }

    bool IsFollower() const {
        return TabletRole == ETabletRole::Follower;
    }

    const TLeaderTabletInfo& GetLeader() const;
    TLeaderTabletInfo& GetLeader();
    TLeaderTabletInfo& AsLeader();
    const TLeaderTabletInfo& AsLeader() const;
    TFollowerTabletInfo& AsFollower();
    const TFollowerTabletInfo& AsFollower() const;
    std::pair<TTabletId, TFollowerId> GetFullTabletId() const;
    TFullObjectId GetObjectId() const;
    TTabletTypes::EType GetTabletType() const;
    TString ToString() const;
    TString StateString() const;
    TString FamilyString() const;
    void ChangeVolatileState(EVolatileState state);

    bool IsReadyToWork() const;
    bool IsReadyToBoot() const;
    bool IsReadyToStart(TInstant now) const;
    bool IsStarting() const;
    bool IsStartingOnNode(TNodeId nodeId) const;
    bool IsRunning() const;
    bool IsBooting() const;
    bool IsAlive() const;
    bool CanBeAlive() const; // IsAlive() + <Unknown>

    bool IsPresentOnLocal(const TActorId& local) const;
    bool IsStopped() const;
    bool InitiateBoot(TNodeId node = 0);
    // reason describes who/what initiated the transition, see THive::RecordTabletEvent
    bool BecomeStarting(TNodeId nodeId, EHiveEventReason reason);
    bool BecomeRunning(TNodeId nodeId, EHiveEventReason reason);
    bool BecomeStopped(EHiveEventReason reason);

    TNodeInfo* GetNode() const;
    TActorId GetLocal() const;
    void SendStopTablet(TSideEffects& sideEffects);
    void SendStopTablet(const TActorId& local, TSideEffects& sideEffects);
    bool InitiateStop(TSideEffects& sideEffects, EHiveEventReason reason, bool forMove = false);

    void BecomeUnknown(TNodeInfo* node);
    bool Kick();
    const TVector<i64>& GetTabletAllowedMetricIds() const;
    static bool HasAllowedMetric(const TVector<i64>& allowedMetricIds, EResourceToBalance resource);
    bool HasAllowedMetric(EResourceToBalance resource) const;
    bool HasMetric(EResourceToBalance resource) const;

    double GetUsageImpact() const {
        return UsageImpact;
    }

    void SetUsageImpact(double usageImpact);

    // A tablet whose indirect load is large enough that the balancer should isolate it rather than
    // shuffle it around like an ordinary tablet.
    bool IsHighImpact() const;

    // A high-impact tablet that accounts for most of its node's usage. Moving it elsewhere would only
    // relocate the load, so the balancer leaves it alone and drains the rest of the node instead.
    bool IsPinnedToNode() const;

    void UpdateResourceUsage(const NKikimrTabletBase::TMetrics& metrics);
    // Named resources describe the current incarnation of the tablet: on restart the work follows the tablet,
    // but its values become an estimate until the new incarnation reports them
    void CarryOverNamedResources();
    void DropExpiredNamedResourceEstimates();
    TResourceRawValues GetResourceCurrentValues() const;
    TResourceRawValues GetResourceMaximumValues() const;
    i64 GetCounterValue() const;
    void FilterRawValues(TResourceRawValues& values) const;
    void FilterRawValues(TResourceNormalizedValues& values) const;
    void ActualizeCounter();

    template <typename ResourcesType>
    static double GetUsage(const ResourcesType& current, const ResourcesType& maximum, EResourceToBalance resource = EResourceToBalance::ComputeResources) {
        auto normValues = NormalizeRawValues(current, maximum);
        return ExtractResourceUsage(normValues, resource);
    }

    template <typename ResourceTypes>
    static auto ExtractResourceUsage(const ResourceTypes& values, EResourceToBalance resource = EResourceToBalance::ComputeResources) {
        switch (resource) {
        case EResourceToBalance::CPU: return std::get<NMetrics::EResource::CPU>(values);
        case EResourceToBalance::Memory: return std::get<NMetrics::EResource::Memory>(values);
        case EResourceToBalance::Network: return std::get<NMetrics::EResource::Network>(values);
        case EResourceToBalance::Counter: return std::get<NMetrics::EResource::Counter>(values);
        case EResourceToBalance::ComputeResources: return max(values);
        }
    }

    void UpdateWeight() {
        TResourceRawValues current = GetResourceCurrentValues();
        TResourceRawValues maximum = GetResourceMaximumValues();
        FilterRawValues(current);
        FilterRawValues(maximum);

        ResourceNormalizedValues = NormalizeRawValues(current, maximum);
        Weight = ExtractResourceUsage(ResourceNormalizedValues);
    }

    double GetWeight(EResourceToBalance resourceToBalance) const {
        return ExtractResourceUsage(ResourceNormalizedValues, resourceToBalance);
    }

    void PostponeStart(TInstant nextStart) {
        PostponedStart = nextStart;
    }

    const TNodeFilter& GetNodeFilter() const;
    bool InitiateStart(TNodeInfo* node);

    const TMetrics& GetResourceValues() const {
        return ResourceValues;
    }

    bool IsProtoMetricsDirty() const {
        return ProtoMetricsRevision != PersistedProtoMetricsRevision;
    }

    ui64 GetProtoMetricsRevision() const {
        return ProtoMetricsRevision;
    }

    ui64 GetUnsubmittedProtoMetricsRevision() const {
        return IsProtoMetricsDirty() && ProtoMetricsRevision > LastSubmittedMetricsRevision ? ProtoMetricsRevision : 0;
    }

    enum EAggregateColumn : ui8 {
        CpuColumn = 1,
        MemoryColumn = 2,
        NetworkColumn = 4,
        AllAggregateColumns = CpuColumn | MemoryColumn | NetworkColumn,
    };

    ui8 GetPendingAggregateColumns() const {
        return PendingAggregateColumns;
    }

    ui64 GetUnsubmittedAggregatesRevision() const {
        return AggregatesRevision > LastSubmittedMetricsRevision ? AggregatesRevision : 0;
    }

    void MarkMetricsSubmitted(ui64 protoRevision, ui64 aggregatesRevision) {
        LastSubmittedMetricsRevision = std::max(protoRevision, aggregatesRevision);
        if (aggregatesRevision && aggregatesRevision == AggregatesRevision) {
            PendingAggregateColumns = 0;
        }
    }

    void ConfirmProtoMetricsPersistence(ui64 revision) {
        if (ProtoMetricsRevision == revision) {
            PersistedProtoMetricsRevision = revision;
        }
    }

    void InitTabletMetrics() {
        UpdateResourceUsage({});
    }

    const TTabletMetricsAggregates& GetResourceMetricsAggregates() const {
        return ResourceMetricsAggregates;
    }

    ui64 GetAggregatesRevision() const {
        return AggregatesRevision;
    }

    void ConfirmAggregatesPersistence(ui64 revision) {
        if (AggregatesRevision == revision) {
            AggregatesRevision = 0;
        }
    }

    TTabletMetricsAggregates& MutableResourceMetricsAggregates() {
        MarkAggregatesDirty();
        return ResourceMetricsAggregates;
    }

    // ONLY for use in unit tests
    TMetrics& GetMutableResourceValues() {
        MarkProtoMetricsDirty();
        return ResourceValues;
    }

    void AddRestartTimestamp(TInstant now);
    void ActualizeTabletStatistics(TInstant now);
    ui64 GetRestartsPerPeriod(TInstant barrier) const;
    bool RestartsOften() const;

    bool HasCounter() {
        return std::get<NMetrics::EResource::Counter>(GetResourceCurrentValues()) > 0;
    }

    void NotifyOnRestart(const TString& status, TSideEffects& sideEffects);

private:
    void ChangeNode(TNodeId nodeId);
};


} // NHive
} // NKikimr
