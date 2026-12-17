#pragma once

#include "hive.h"
#include "tablet_info.h"
#include "event_history.h"

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <util/generic/intrlist.h>

#include <memory>

namespace NKikimr {
namespace NHive {

struct TTabletInfo;

struct TSegmentNodesTag {};
struct TNodeInfo: public TIntrusiveListItem<TNodeInfo, TSegmentNodesTag> {
    enum class EVolatileState {
        Unknown,
        Disconnected,
        Connecting,
        Connected,
        Disconnecting,
    };

    static TString EVolatileStateName(EVolatileState value) {
        switch(value) {
        case EVolatileState::Unknown: return "Unknown";
        case EVolatileState::Disconnected: return "Disconnected";
        case EVolatileState::Connecting: return "Connecting";
        case EVolatileState::Connected: return "Connected";
        case EVolatileState::Disconnecting: return "Disconnecting";
        default: return Sprintf("%d", static_cast<int>(value));
        }
    }

protected:
    EVolatileState VolatileState;

public:
    static const ui64 MAX_TABLET_COUNT_DEFAULT_VALUE;

    struct TTabletAvailabilityInfo {
        NKikimrLocal::TTabletAvailability FromLocal;
        ui64 EffectiveMaxCount;
        bool IsSet;

        TTabletAvailabilityInfo(const NKikimrLocal::TTabletAvailability& availability) : FromLocal(availability)
                                                                                       , EffectiveMaxCount(availability.GetMaxCount())
                                                                                       , IsSet(EffectiveMaxCount != MAX_TABLET_COUNT_DEFAULT_VALUE)
        {
        }

        void UpdateRestriction(ui64 restriction) {
            EffectiveMaxCount = std::min(FromLocal.GetMaxCount(), restriction);
            IsSet = true;
        }

        void RemoveRestriction() {
            EffectiveMaxCount = FromLocal.GetMaxCount();
            IsSet = (EffectiveMaxCount != MAX_TABLET_COUNT_DEFAULT_VALUE);
        }
    };

    struct TLastScheduledTablet {
        TFullTabletId TabletId;
        NMetrics::TFastRiseAverageValue<double, 20> UsageSince;
        double UsageBefore;
        double PriorImpact; // estimate carried over from before the move, acts as a floor until this measurement completes
    };

    THive& Hive;
    TNodeId Id;
    TActorId Local;
    NKikimrLocal::TLocalCapabilities Capabilities;
    bool Down;
    bool Freeze;
    bool Drain;
    bool BecomeUpOnRestart = false;
    TVector<TActorId> DrainInitiators;
    TDrainSettings DrainSettings;
    std::unordered_map<TTabletInfo::EVolatileState, std::unordered_set<TTabletInfo*>> Tablets;
    std::unordered_map<TTabletTypes::EType, std::unordered_set<TTabletInfo*>> TabletsRunningByType;
    std::unordered_map<TFullObjectId, std::unordered_set<TTabletInfo*>> TabletsOfObject;
    // Number of alive tablets counted when balancing tablets between data centers, see THive::CheckDataCenterBalance
    ui64 DataCenterBalanceTablets = 0;
    // Resource-draining tablets with a high UsageImpact. Expected to hold zero or one elements
    std::unordered_set<TTabletInfo*> HighImpactTablets;
    std::vector<TFullTabletId> FrozenTablets;
    TResourceRawValues ResourceValues; // accumulated resources from tablet metrics
    TResourceRawValues ResourceTotalValues; // actual used resources from the node (should be greater or equal one above)
    NMetrics::TAverageValue<TResourceRawValues, 20> AveragedResourceTotalValues;
    double NodeTotalUsage = 0;
    NMetrics::TFastRiseAverageValue<double, 20> AveragedNodeTotalUsage;
    NMetrics::TAverageValue<double, 20> AveragedNodeTotalCpuUsage;
    TResourceRawValues ResourceMaximumValues;
    TNamedResourceValues NamedResourceValues; // accumulated named resources from tablet metrics
    THashMap<TString, ui64> NamedResourceMaximum; // capacities of named resources reported by the node
    TInstant StartTime;
    TNodeLocation Location;
    bool LocationAcquired;
    std::unordered_map<TTabletTypes::EType, TTabletAvailabilityInfo> TabletAvailability;
    std::unordered_map<TTabletTypes::EType, ui64> TabletAvailabilityRestrictions;
    TVector<TSubDomainKey> ServicedDomains;
    TVector<TSubDomainKey> LastSeenServicedDomains;
    TVector<TActorId> PipeServers;
    THashSet<TLeaderTabletInfo*> LockedTablets;
    mutable TInstant LastResourceChangeReaction;
    NKikimrHive::TNodeStatistics Statistics;
    bool DeletionScheduled = false;
    TString Name;
    ui64 DrainSeqNo = 0;
    std::optional<TLastScheduledTablet> LastScheduledTablet; // remembered for a limited time
    TBridgePileId BridgePileId;
    THiveDrain* DrainActor = nullptr;
    // diagnostics only: newest events of this node, constructed on the first event, see THive::RecordNodeEvent
    TEventHistory EventHistory;

    struct TCounters {
        using TCounterPtr = ::NMonitoring::TDynamicCounters::TCounterPtr;

        TIntrusivePtr<::NMonitoring::TDynamicCounters> Parent;

        // THive::GetStats, take part in the decision whether to start a balancer and which one.
        TCounterPtr BalanceUsagePercent; // Node usage as THive::GetStats sees it: max{TabletsUsage* over all resources, fast rising average TotalNodeUsage reported by Local}. Its min/max over nodes are BalanceUsageMin/BalanceUsageMax, used to decide whether to start the emergency balancer.
        TCounterPtr TabletsUsageCpuPercent; // Normalized tablets CPU usage. Its scatter over nodes is used to decide whether to trigger the balancer.
        TCounterPtr TabletsUsageMemPercent; // Normalized tablets memory usage. Its scatter over nodes is used to decide whether to trigger the balancer.
        TCounterPtr TabletsUsageNetPercent; // Normalized tablets network usage. Its scatter over nodes is used to decide whether to trigger the balancer.
        TCounterPtr TabletsUsageCtr; // Number of tablets without CPU, memory and network usage (not normalized, because the denominator is too big). Its scatter over nodes is used to decide whether to trigger the balancer.

        // GetNodeUsage(resource): node ordering and move expediency inside a balancer run.
        TCounterPtr NodeUsageAvgComputeResourcesPercent; // Max{NodeUsageAvg* over all resources (Ctr is normalized here), fast rising average TotalNodeUsage reported by Local}. TotalNodeUsage is calculated by Local as: max{pool usage among monitored pools (System,User,IC by default), node memory usage over memory limit (if the limit is known)}.
        // NodeUsageAvg*: normalized max{tablets usage, average TotalResourceUsage reported by Local}, see GetResourceCurrentValues.
        TCounterPtr NodeUsageAvgCpuPercent; // Normalized node CPU usage.
        TCounterPtr NodeUsageAvgMemPercent; // Normalized node memory usage.
        TCounterPtr NodeUsageAvgNetPercent; // Normalized node network usage.
        TCounterPtr NodeUsageAvgCtr; // Number of tablets without CPU, memory and network usage (not normalized, because the denominator is too big). Local doesn't report it, so it equals TabletsUsageCtr.

        TCounterPtr NodeTabletsRunning;
        TCounterPtr NodeTabletsStarting;
        std::array<TCounterPtr, BootClassCount> BootInFlight;
        std::array<TCounterPtr, BootClassCount> BootStarted;
        TCounterPtr TabletsMovedToNode;
        TCounterPtr TabletsMovedFromNode;
    };
    std::unique_ptr<TCounters> Counters;

    void CreateCounters(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& hiveGroup); // no-op when present
    void DropCounters(); // removes the node subgroup, no-op when absent
    void UpdateCounters(); // no-op when absent

    TNodeInfo(TNodeId nodeId, THive& hive);
    TNodeInfo(const TNodeInfo&) = delete;
    TNodeInfo(TNodeInfo&&) = delete;
    TNodeInfo& operator =(const TNodeInfo&) = delete;
    TNodeInfo& operator =(TNodeInfo&&) = delete;

    ~TNodeInfo() {
        DropCounters(); // the counters belong to the node's process, a Hive that stops or moves must not leave them behind
    }

    TString GetLogPrefix() const;

    EVolatileState GetVolatileState() const {
        return VolatileState;
    }

    void ChangeVolatileState(EVolatileState state);
    bool OnTabletChangeVolatileState(TTabletInfo* tablet, TTabletInfo::EVolatileState newState);
    void UpdateResourceValues(const TTabletInfo* tablet, const TMetrics& before, const TMetrics& after);
    void UpdateHighImpactTablet(TTabletInfo* tablet);
    void UpdateUsageImpacts(NIceDb::TNiceDb& db);

    // Largest UsageImpact among the node's high-impact tablets, ignoring `exclude` if given.
    // Used as a floor on the node's expected usage, see GetNodeUsageForTablet.
    double GetMaxTabletImpact(const TTabletInfo* exclude = nullptr) const;

    // The tablet, if any, that accounts for most of this node's usage and is therefore not moved
    // by the balancer. Diagnostics only.
    const TTabletInfo* GetPinnedTablet() const;

    std::array<ui32, BootClassCount> StartingByClass{};

    ui32 GetTabletsScheduled() const {
        auto it = Tablets.find(TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_STARTING);
        if (it != Tablets.end())
            return it->second.size();
        return 0;
    }

    ui32 GetTabletsTotal() const {
        ui32 totalSize = 0;
        for (const auto& t : Tablets) {
            totalSize += t.second.size();
        }
        return totalSize;
    }

    ui32 GetTabletsRunning() const {
        auto it = Tablets.find(TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_RUNNING);
        if (it != Tablets.end())
            return it->second.size();
        return 0;
    }

    ui32 GetTabletNeighboursCount(const TTabletInfo& tablet) const {
        auto it = TabletsOfObject.find(tablet.GetObjectId());
        if (it != TabletsOfObject.end()) {
            auto count = it->second.size();
            if (tablet.IsPresentOnLocal(Local)) {
                --count;
            }
            return count;
        } else {
            return 0;
        }
    }

    bool IsUnknown() const {
        return VolatileState == EVolatileState::Unknown;
    }

    bool IsAlive() const {
        return VolatileState == EVolatileState::Connected && (bool)Local;
    }

    bool IsRegistered() const {
        return VolatileState == EVolatileState::Connecting || VolatileState == EVolatileState::Connected;
    }

    TNodeId GetId() const {
        return Id;
    }

    bool MatchesFilter(const TNodeFilter& filter, TTabletDebugState* debugState = nullptr, bool checkPile = true) const;
    bool IsAllowedToRunTablet(TTabletDebugState* debugState = nullptr) const;
    bool IsAllowedToRunTablet(const TTabletInfo& tablet, TTabletDebugState* debugState = nullptr) const;

    enum class ETabletFit {
        Rejected,
        Fits,
        FitsAboveMoveThreshold,
    };

    ETabletFit GetTabletFit(const TTabletInfo& tablet, TTabletDebugState* debugState = nullptr) const;
    i32 GetPriorityForTablet(const TTabletInfo& tablet, TDataCenterPriority& dcPriority) const;
    ui64 GetMaxTabletsScheduled() const;
    ui64 GetMaxCountForTabletType(TTabletTypes::EType tabletType) const;
    void SetTabletAvailabilityRestriction(TTabletTypes::EType tabletType, ui64 maxCount);
    // Cycles restricted -> default -> explicitly allowed (overriding DefaultTabletLimit).
    // Explicit allow is stored as a MAX_TABLET_COUNT_DEFAULT_VALUE restriction, so it survives node re-registration.
    // Types not present in TabletAvailability are never explicitly allowed, their restriction is just removed.
    // Returns true if the type is now explicitly allowed.
    bool ResetTabletAvailabilityRestriction(TTabletTypes::EType tabletType);

    bool IsAbleToScheduleTablet() const {
        return GetTabletsScheduled() < GetMaxTabletsScheduled();
    }

    bool IsDisconnecting() const {
        return VolatileState == EVolatileState::Disconnecting;
    }

    bool IsDisconnected() const {
        return VolatileState == EVolatileState::Disconnected;
    }

    bool IsOverloaded() const;

    TString DumpTablets() const {
        TStringStream stream;
        for (const auto& t : Tablets) {
            stream << TTabletInfo::EVolatileStateName(t.first) << ":\n";
            for (const auto& j : t.second) {
                stream << j->ToString() << " " << TTabletInfo::EVolatileStateName(j->GetVolatileState()) << '\n';
            }
        }
        return stream.Str();
    }

    bool BecomeConnecting() {
        if (VolatileState != EVolatileState::Connecting) {
            ChangeVolatileState(EVolatileState::Connecting);
            return true;
        } else {
            return false;
        }
    }

    bool BecomeConnected();

    bool BecomeDisconnected() {
        if (VolatileState != EVolatileState::Disconnected) {
            TVector<TTabletInfo*> TabletsToRestart;
            for (const auto& t : Tablets) {
                for (const auto& j : t.second) {
                    TabletsToRestart.push_back(j);
                }
            }
            for (const auto& t : TabletsToRestart) {
                t->BecomeStopped(EHiveEventReason::NodeDisconnected);
            }
            Y_ABORT_UNLESS(GetTabletsTotal() == 0, "%s", DumpTablets().data());
            Local = TActorId();
            DropCounters(); // a node that is not alive is not balanced, do not show its stale values
            ChangeVolatileState(EVolatileState::Disconnected);
            for (TTabletInfo* tablet : TabletsToRestart) {
                if (tablet->IsReadyToBoot()) {
                    tablet->InitiateBoot();
                }
            }
            return true;
        }
        return false;
    }

    bool BecomeDisconnecting() {
        if (VolatileState == EVolatileState::Connected) {
            ChangeVolatileState(EVolatileState::Disconnecting);
            return true;
        } else {
            return false;
        }
    }

    bool CanBeDeleted(TInstant now) const;
    void RegisterInDomains();
    void DeregisterInDomains();
    void Ping(bool sendSettings = false, bool sendCapabilities = false);
    void SendReconnect(const TActorId& local);
    // reason and details describe who/what initiated the change, see THive::RecordNodeEvent
    void SetDown(bool down, EHiveEventReason reason, TString details = {});
    void SetFreeze(bool freeze, EHiveEventReason reason, TString details = {});
    void SetLocation(const TNodeLocation& location, EHiveEventReason reason);
    void UpdateResourceMaximum(const NKikimrTabletBase::TMetrics& metrics);

    // Max{tablets usage, average TotalResourceUsage reported by Local} per resource. Local values are used only after the average is stable.
    TResourceRawValues GetResourceCurrentValues() const;

    const TResourceRawValues& GetResourceMaximumValues() const {
        return ResourceMaximumValues;
    }

    // includeNamed adds the balanced named resources of the tablet: they rank nodes for the tablet,
    // but must not make a node unable to run it, as a full queue only means the work has to wait
    double GetNodeUsageForTablet(const TTabletInfo& tablet, bool neighbourPenalty = true, bool includeNamed = false) const;
    // The highest usage among the balanced named resources of the tablet if it runs on this node, 0 if none
    double GetNamedUsageForTablet(const TTabletInfo& tablet) const;
    double GetNodeUsage(EResourceToBalance resource = EResourceToBalance::ComputeResources) const;
    double GetNodeUsage(const TResourceNormalizedValues& normValues,
                        EResourceToBalance resource = EResourceToBalance::ComputeResources) const;

    // Capacity of the named resource: reported by the node or the default from config
    std::optional<ui64> GetNamedResourceMaximum(const TString& name) const;
    // Normalized usage of the named resource with `extra` added to the node's value,
    // nullopt when capacity of the resource on the node is unknown
    std::optional<double> GetNamedResourceUsage(const TString& name, ui64 extra = 0) const;

    ui64 GetTabletsRunningByType(TTabletTypes::EType tabletType) const;

    TResourceRawValues GetResourceInitialMaximumValues();
    TResourceRawValues GetStDevResourceValues();

    TDuration GetUptime() const {
        return TInstant::Now() - StartTime;
    }

    TString DebugServicedDomains() const {
        return TStringBuilder() << ServicedDomains;
    }

    const TSubDomainKey& GetServicedDomain() const {
        if (!ServicedDomains.empty()) {
            return ServicedDomains.front();
        }
        if (!LastSeenServicedDomains.empty()) {
            return LastSeenServicedDomains.front();
        }
        return InvalidSubDomainKey;
    }

    void UpdateResourceTotalUsage(const NKikimrHive::TEvTabletMetrics& metrics, NIceDb::TNiceDb& db);
    void ActualizeNodeStatistics(TInstant now);
    ui64 GetRestartsPerPeriod(TInstant barrier = {}) const;

    TDataCenterId GetDataCenter() const {
        return Location.GetDataCenterId();
    }

    // For balancing, only nodes in the same "segment" are compared
    // This function defines which parameters are used to define segments
    TSegmentId GetSegment() const {
        return std::forward_as_tuple(GetServicedDomain(), BridgePileId);
    }
};

} // NHive
} // NKikimr
