#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

const ui64 TNodeInfo::MAX_TABLET_COUNT_DEFAULT_VALUE = NKikimrLocal::TTabletAvailability().GetMaxCount();

TNodeInfo::TNodeInfo(TNodeId nodeId, THive& hive)
    : VolatileState(EVolatileState::Unknown)
    , Hive(hive)
    , Id(nodeId)
    , Down(false)
    , Freeze(false)
    , Drain(false)
    , ResourceValues()
    , ResourceTotalValues()
    , ResourceMaximumValues(GetResourceInitialMaximumValues())
    , StartTime(TInstant::MicroSeconds(0))
    , Location()
    , LocationAcquired(false)
{}

void TNodeInfo::ChangeVolatileState(EVolatileState state) {
    YDB_LOG_WARN("TNodeInfo::ChangeVolatileState changing volatile state",
        {"logPrefix", GetLogPrefix()},
        {"nodeId", Id},
        {"resourceValues", ResourceValues},
        {"volatileState", EVolatileStateName(VolatileState)},
        {"newVolatileState", EVolatileStateName(state)});

    if (VolatileState != state) {
        if (VolatileState == EVolatileState::Connected) {
            --Hive.AliveNodes;
        } else if (state == EVolatileState::Connected) {
            ++Hive.AliveNodes;
        }
    }

    if (state == EVolatileState::Connected) {
        switch (VolatileState) {
        case EVolatileState::Unknown:
        case EVolatileState::Disconnected:
        case EVolatileState::Connecting:
            RegisterInDomains();
            break;

        default:
            break;
        };
    }

    if (state == EVolatileState::Disconnected) {
        switch (VolatileState) {
        case EVolatileState::Connected:
        case EVolatileState::Disconnecting:
            DeregisterInDomains();
            break;

        default:
            break;
        };
    }

    VolatileState = state;
}

bool TNodeInfo::OnTabletChangeVolatileState(TTabletInfo* tablet, TTabletInfo::EVolatileState newState) {
    if (Freeze) {
        tablet->PreferredNodeId = Id;
        FrozenTablets.push_back(tablet->GetFullTabletId());
    }
    TTabletInfo::EVolatileState oldState = tablet->GetVolatileState();
    if (IsResourceDrainingState(oldState)) {
        if (Tablets[oldState].erase(tablet) != 0) {
            if (oldState == TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_RUNNING) {
                auto* slot = tablet->RunningPlacement;
                Y_ABORT_UNLESS(slot && slot->Tablet == tablet);
                tablet->DetachedPlacement = *slot;
                tablet->DetachedPlacement.Tablet = nullptr;
                tablet->RunningPlacement = nullptr;
                if (slot != &RunningPlacement.back()) {
                    *slot = RunningPlacement.back();
                    slot->Tablet->RunningPlacement = slot;
                }
                RunningPlacement.pop_back();
            }
            UpdateResourceValues(tablet, tablet->GetResourceValues(), {});
            if (!IsResourceDrainingState(newState)) {
                LastScheduledTablet.reset();
            }
        } else {
            if (oldState != newState) {
                YDB_LOG_WARN("TNodeInfo::OnTabletChangeVolatileState failed to remove tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"nodeId", Id},
                    {"tablet", tablet->ToString()},
                    {"oldVolatileState", TTabletInfo::EVolatileStateName(oldState)});
            }
        }
    }
    if (IsAliveState(oldState)) {
        TabletsRunningByType[tablet->GetTabletType()].erase(tablet);
        TabletsOfObject[tablet->GetObjectId()].erase(tablet);
        Hive.UpdateCounterTabletsAlive(-1);
        Hive.UpdateDomainTabletsAlive(tablet->GetLeader().ObjectDomain, -1, GetServicedDomain());
        if (tablet->HasCounter() && tablet->IsLeader()) {
            Hive.UpdateObjectCount(tablet->AsLeader(), *this, -1);
        }
        if (std::exchange(tablet->CountedForDataCenterBalance, false)) {
            --DataCenterBalanceTablets;
        }
    }
    if (IsResourceDrainingState(newState)) {
        if (Tablets[newState].insert(tablet).second) {
            if (newState == TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_RUNNING) {
                Y_ABORT_UNLESS(!tablet->RunningPlacement);
                auto& slot = RunningPlacement.emplace_back(tablet->DetachedPlacement);
                slot.Tablet = tablet;
                tablet->RunningPlacement = &slot;
            }
            UpdateResourceValues(tablet, {}, tablet->GetResourceValues());
            if (!IsResourceDrainingState(oldState)) {
                LastScheduledTablet = {
                    .TabletId = tablet->GetFullTabletId(),
                    .UsageBefore = NodeTotalUsage,
                    .PriorImpact = tablet->GetUsageImpact(),
                };
            }
        } else {
            YDB_LOG_WARN("TNodeInfo::OnTabletChangeVolatileState failed to insert tablet",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", Id},
                {"tablet", tablet->ToString()},
                {"newVolatileState", TTabletInfo::EVolatileStateName(newState)});
        }
        UpdateHighImpactTablet(tablet);
    } else {
        HighImpactTablets.erase(tablet);
    }
    if (IsAliveState(newState)) {
        TabletsRunningByType[tablet->GetTabletType()].emplace(tablet);
        TabletsOfObject[tablet->GetObjectId()].emplace(tablet);
        Hive.UpdateCounterTabletsAlive(+1);
        Hive.UpdateDomainTabletsAlive(tablet->GetLeader().ObjectDomain, +1, GetServicedDomain());
        if (tablet->HasCounter() && tablet->IsLeader()) {
            Hive.UpdateObjectCount(tablet->AsLeader(), *this, +1);
        }
        if (Hive.IsTabletCountedForDataCenterBalance(*tablet)) {
            tablet->CountedForDataCenterBalance = true;
            ++DataCenterBalanceTablets;
        }
    }
    return true;
}

void TNodeInfo::UpdateHighImpactTablet(TTabletInfo* tablet) {
    if (tablet->IsHighImpact()) {
        HighImpactTablets.insert(tablet);
    } else {
        HighImpactTablets.erase(tablet);
    }
}

double TNodeInfo::GetMaxTabletImpact(const TTabletInfo* exclude) const {
    double result = 0;
    for (const TTabletInfo* tablet : HighImpactTablets) {
        if (tablet != exclude) {
            result = std::max(result, tablet->GetUsageImpact());
        }
    }
    return result;
}

const TTabletInfo* TNodeInfo::GetPinnedTablet() const {
    for (const TTabletInfo* tablet : HighImpactTablets) {
        if (tablet->IsPinnedToNode()) {
            return tablet;
        }
    }
    return nullptr;
}

void TNodeInfo::UpdateResourceValues(const TTabletInfo* tablet, const TMetrics& before, const TMetrics& after) {
    TResourceRawValues delta = ResourceRawValuesFromMetrics(after) - ResourceRawValuesFromMetrics(before);
    const auto oldResourceValues = ResourceValues;
    ResourceValues += delta;
    if (!before.NamedResources.Empty() || !after.NamedResources.Empty()) {
        NamedResourceValues.Subtract(before.NamedResources);
        NamedResourceValues.Add(after.NamedResources);
    }
    TResourceNormalizedValues normalizedDelta{};
    if (ResourceValues != oldResourceValues) {
        normalizedDelta = NormalizeRawValues(ResourceValues, ResourceMaximumValues)
            - NormalizeRawValues(oldResourceValues, ResourceMaximumValues);
    }
    YDB_LOG_TRACE("TNodeInfo::UpdateResourceValues updated resource values",
        {"logPrefix", GetLogPrefix()},
        {"nodeId", Id},
        {"oldResourceValues", oldResourceValues},
        {"resourceValues", ResourceValues});
    Hive.UpdateTotalResourceValues(this, tablet, before, after, ResourceValues - oldResourceValues, normalizedDelta);
}

bool TNodeInfo::MatchesFilter(const TNodeFilter& filter, TTabletDebugState* debugState, bool checkPile) const {
    const auto& effectiveAllowedDomains = filter.GetEffectiveAllowedDomains();
    bool result = false;

    for (const auto& candidate : effectiveAllowedDomains) {
        result = std::find(ServicedDomains.begin(),
                           ServicedDomains.end(),
                           candidate) != ServicedDomains.end();
        if (result) {
            break;
        }
    }

    if (!result) {
        if (debugState) {
            debugState->NodesWithoutDomain++;
        }
        return false;
    }

    const auto& allowedNodes = filter.AllowedNodes;

    if (!allowedNodes.empty()
            && std::find(allowedNodes.begin(), allowedNodes.end(), Id) == allowedNodes.end()) {
        if (debugState) {
            debugState->NodesNotAllowed++;
        }
        return false;
    }

    if (!filter.IsAllowedDataCenter(GetDataCenter())) {
        if (debugState) {
            debugState->NodesInDatacentersNotAllowed++;
        }
        return false;
    }

    // a filter not bound to a tablet type (e.g. a balancer's target filter) does not check the tablet limits
    if (filter.TabletType != TTabletTypes::TypeInvalid) {
        ui64 maxCount = GetMaxCountForTabletType(filter.TabletType);
        if (maxCount == 0) {
            return false;
        }
    }

    if ((checkPile && Hive.BridgeInfo) || filter.BackupPileId) {
        if (!filter.IsAllowedPile(BridgePileId)) {
            return false;
        }
    }

    return true;
}

bool TNodeInfo::IsAllowedToRunTablet(TTabletDebugState* debugState) const {
    if (Down) {
        if (debugState) {
            debugState->NodesDown++;
        }
        return false;
    }

    if (!LocationAcquired) {
        if (debugState) {
            debugState->NodesWithoutLocation++;
        }
        return false;
    }
    return true;
}

bool TNodeInfo::IsAllowedToRunTablet(const TTabletInfo& tablet, TTabletDebugState* debugState) const {
    if (!IsAllowedToRunTablet(debugState)) {
        return false;
    }

    if (!MatchesFilter(tablet.GetNodeFilter(), debugState)) {
        return false;
    }

    if (tablet.IsFollower() && tablet.AsFollower().FollowerGroup.LocalNodeOnly) {
        const TLeaderTabletInfo& leader = tablet.GetLeader();
        if (!leader.IsRunning()) {
            if (debugState) {
                debugState->LeaderNotRunning = true;
            }
            return false;
        }
        if (leader.NodeId != Id) {
            if (debugState) {
                debugState->NodesWithLeaderNotLocal++;
            }
            return false;
        }
    }

    return true;
}

i32 TNodeInfo::GetPriorityForTablet(const TTabletInfo& tablet, TDataCenterPriority& dcPriority, TInstant now) const {
    i32 priority = 0;

    auto it = TabletAvailability.find(tablet.GetTabletType());
    if (it != TabletAvailability.end()) {
        priority = it->second.FromLocal.GetPriority();
    }

    if (tablet.FailedNodeId == Id) {
        --priority;
    }

    priority += dcPriority[GetDataCenter()];
    const auto& restarts = Statistics.GetRestartTimestamp();
    if (!restarts.empty()
        && now < TInstant::MilliSeconds(*restarts.rbegin()) + Hive.GetNodeRestartPenaltyCooldown()
        && GetRestartsPerPeriod(now - Hive.GetNodeRestartWatchPeriod()) >= Hive.GetNodeRestartsForPenalty()) {
        --priority;
    }

    return priority;
}

TNodeInfo::ETabletFit TNodeInfo::GetTabletFit(const TTabletInfo& tablet, TTabletDebugState* debugState) const {
    if (tablet.IsPresentOnLocal(Local)) {
        return IsOverloaded() && tablet.HasAllowedMetric(EResourceToBalance::ComputeResources)
            ? ETabletFit::Rejected : ETabletFit::Fits;
    }
    if (tablet.IsLeader()) {
        const TLeaderTabletInfo& leader = tablet.AsLeader();
        if (leader.IsFollowerPromotableOnNode(Id)) {
            return ETabletFit::Fits;
        }
    }
//            const TLeaderTabletInfo& leader = tablet.GetLeader();
//            if (!leader.Followers.empty()) {
//                if (leader.IsSomeoneAliveOnNode(Id)) {
//                    return false;
//                }
//            }
    if (tablet.IsFollower()) {
        const TFollowerTabletInfo& follower = tablet.AsFollower();
        const TFollowerGroup& followerGroup = follower.FollowerGroup;
        const TLeaderTabletInfo& leader = follower.LeaderTablet;
        if (followerGroup.RequireDifferentNodes) {
            if (leader.IsSomeoneAliveOnNode(Id)) {
                if (debugState) {
                    debugState->NodesWithSomeoneFromOurFamily++;
                }
                return ETabletFit::Rejected;
            }
        }
    }

    {
        auto tabletType = tablet.GetTabletType();
        ui64 maxCount = GetMaxCountForTabletType(tabletType);
        if (maxCount != MAX_TABLET_COUNT_DEFAULT_VALUE) {
            ui64 currentCount = GetTabletsRunningByType(tabletType);
            if (currentCount >= maxCount) {
                if (debugState) {
                    debugState->NodesWithoutResources++;
                }
                return ETabletFit::Rejected;
            }
        }
    }

    TResourceRawValues maximumResources = GetResourceMaximumValues() * Hive.GetResourceOvercommitment();
    TResourceRawValues allocatedResources = GetResourceCurrentValues() + tablet.GetResourceCurrentValues();
    auto cmp = piecewise_compare(allocatedResources, maximumResources);
    // only check memory because it's the only resource we can actually run out of
    if (std::get<NMetrics::EResource::Memory>(cmp) != std::partial_ordering::less) {
        if (debugState) {
            debugState->NodesWithoutResources++;
        }
        return ETabletFit::Rejected;
    }

    if (tablet.IsAlive() &&
        ((IsOverloaded() && tablet.HasAllowedMetric(EResourceToBalance::ComputeResources)) ||
         GetNodeUsageForTablet(tablet, false) > Hive.GetMaxNodeUsageToKick())) {
        if (debugState) {
            debugState->NodesWithoutResources++;
        }
        return ETabletFit::FitsAboveMoveThreshold;
    }

    return ETabletFit::Fits;
}

ui64 TNodeInfo::GetMaxTabletsScheduled() const {
    return Hive.GetMaxTabletsScheduled();
}

ui64 TNodeInfo::GetMaxCountForTabletType(TTabletTypes::EType tabletType) const {
    ui64 maxCount = 0;
    const TTabletAvailabilityInfo* availabilityInfo = nullptr;
    if (!TabletAvailability.empty()) {
        auto itTabletAvailability = TabletAvailability.find(tabletType);
        if (itTabletAvailability == TabletAvailability.end()) {
            return 0;
        } else {
            availabilityInfo = &itTabletAvailability->second;
            maxCount = availabilityInfo->EffectiveMaxCount;
        }
    }
    if (availabilityInfo && !availabilityInfo->IsSet) {
        const std::unordered_map<TTabletTypes::EType, NKikimrConfig::THiveTabletLimit>& tabletLimit = Hive.GetTabletLimit();
        auto itTabletLimit = tabletLimit.find(tabletType);
        if (itTabletLimit != tabletLimit.end()) {
            maxCount = itTabletLimit->second.GetMaxCount();
        }
    }
    return maxCount;
}

void TNodeInfo::SetTabletAvailabilityRestriction(TTabletTypes::EType tabletType, ui64 maxCount) {
    TabletAvailabilityRestrictions[tabletType] = maxCount;
    auto it = TabletAvailability.find(tabletType);
    if (it != TabletAvailability.end()) {
        it->second.UpdateRestriction(maxCount);
    }
}

bool TNodeInfo::ResetTabletAvailabilityRestriction(TTabletTypes::EType tabletType) {
    auto itRestriction = TabletAvailabilityRestrictions.find(tabletType);
    auto itAvailability = TabletAvailability.find(tabletType);
    bool hasRealRestriction = itRestriction != TabletAvailabilityRestrictions.end()
        && itRestriction->second != MAX_TABLET_COUNT_DEFAULT_VALUE;
    if (hasRealRestriction || itAvailability == TabletAvailability.end()) {
        if (itRestriction != TabletAvailabilityRestrictions.end()) {
            TabletAvailabilityRestrictions.erase(itRestriction);
        }
        if (itAvailability != TabletAvailability.end()) {
            itAvailability->second.RemoveRestriction();
        }
        return false;
    }
    SetTabletAvailabilityRestriction(tabletType, MAX_TABLET_COUNT_DEFAULT_VALUE);
    return true;
}

bool TNodeInfo::IsOverloaded() const {
    auto maxValues = GetResourceMaximumValues() * Hive.GetResourceOvercommitment();
    auto normValues = NormalizeRawValues(GetResourceCurrentValues(), maxValues);
    return GetNodeUsage(normValues) >= Hive.GetMaxNodeUsageToKick();
}

bool TNodeInfo::BecomeConnected() {
    if (VolatileState == EVolatileState::Connected) {
        return true;
    }
    if (VolatileState == EVolatileState::Connecting) {
        Y_ABORT_UNLESS((bool)Local);
        ChangeVolatileState(EVolatileState::Connected);
        StartTime = DEPRECATED_NOW;
        return true;
    } else {
        return false;
    }
}

void TNodeInfo::RegisterInDomains() {
    Hive.DomainsView.RegisterNode(*this);
}

void TNodeInfo::DeregisterInDomains() {
    Hive.DomainsView.DeregisterNode(*this);
    Hive.RemoveNodeFromSegments(this);
    LastSeenServicedDomains = std::move(ServicedDomains); // clear ServicedDomains
    Hive.UpdateNodeSegments(this);
}

void TNodeInfo::Ping(bool sendSettings, bool sendCapabilities) {
    Y_ABORT_UNLESS((bool)Local);
    YDB_LOG_DEBUG("TNodeInfo::Ping queueing ping",
        {"logPrefix", GetLogPrefix()},
        {"nodeId", Id},
        {"local", Local},
        {"sendSettings", sendSettings},
        {"sendCapabilities", sendCapabilities});
    Hive.QueuePing({.Local = Local, .SendSettings = sendSettings, .SendCapabilities = sendCapabilities});
}

void TNodeInfo::SendReconnect(const TActorId& local) {
    YDB_LOG_DEBUG("TNodeInfo::SendReconnect sending reconnect",
        {"logPrefix", GetLogPrefix()},
        {"nodeId", Id},
        {"local", local});
    Hive.SendReconnect(local);
}

void TNodeInfo::SetDown(bool down, EHiveEventReason reason, TString details) {
    const bool becameUp = Down && !down;
    if (Down != down) {
        Hive.RecordNodeEvent(*this, down ? EHiveEventType::Down : EHiveEventType::Up, reason, std::move(details));
    }
    Hive.UpdateCounterNodesDown(static_cast<i64>(down) - static_cast<i64>(Down));
    Down = down;
    if (Down) {
        Hive.ObjectDistributions.RemoveNode(*this);
    } else {
        Hive.ObjectDistributions.AddNode(*this);
        Hive.ProcessWaitQueue();
        if (becameUp && Hive.BridgeInfo) {
            // a pile drain may have been waiting for a node in an allowed pile to move the tablets to; the nodes
            // of a draining pile are left out, as a pile drain brings its own nodes back up when it ends
            const auto* pile = Hive.FindPile(BridgePileId);
            if (!(pile && pile->Drain) && TNodeFilter(Hive).IsAllowedPile(BridgePileId)) {
                Hive.ProcessPileDrains();
            }
        }
    }
}

void TNodeInfo::SetFreeze(bool freeze, EHiveEventReason reason, TString details) {
    if (Freeze != freeze) {
        Hive.RecordNodeEvent(*this, freeze ? EHiveEventType::Frozen : EHiveEventType::Unfrozen, reason,
            TStringBuilder() << details << (details.empty() ? "" : " ") << "tablets=" << (freeze ? GetTabletsTotal() : FrozenTablets.size()));
    }
    Hive.UpdateCounterNodesFrozen(static_cast<i64>(freeze) - static_cast<i64>(Freeze));
    Freeze = freeze;
    if (Freeze) {
        for (const auto& [state, tablets] : Tablets) {
            FrozenTablets.reserve(FrozenTablets.size() + tablets.size());
            for (auto* tablet : tablets) {
                FrozenTablets.push_back(tablet->GetFullTabletId());
                tablet->PreferredNodeId = Id;
            }
        }
    } else {
        for (auto tabletId : FrozenTablets) {
            auto tablet = Hive.FindTablet(tabletId);
            if (tablet) {
                tablet->PreferredNodeId = 0;
            }
        }
        FrozenTablets.clear();
        Hive.ProcessWaitQueue();
    }
}

// Local emits queue capacities in name order. Fall back to the full replacement for
// unordered or duplicate names so the last occurrence in a report still wins.
static bool TryUpdateNamedCapacities(THashMap<TString, ui64>& current,
                                     const NKikimrTabletBase::TMetrics& metrics) {
    if (current.size() != static_cast<size_t>(metrics.NamedResourcesSize())) {
        return false;
    }
    const TString* previous = nullptr;
    for (const auto& resource : metrics.GetNamedResources()) {
        const auto& name = resource.GetName();
        if (previous && *previous >= name) {
            return false;
        }
        auto it = current.find(name);
        if (it == current.end()) {
            return false;
        }
        it->second = resource.GetValue();
        previous = &name;
    }
    return true;
}

void TNodeInfo::UpdateResourceMaximum(const NKikimrTabletBase::TMetrics& metrics) {
    const auto previousMaximum = ResourceMaximumValues;
    if (metrics.HasCPU()) {
        std::get<NMetrics::EResource::CPU>(ResourceMaximumValues) = metrics.GetCPU();
    }
    if (metrics.HasMemory()) {
        std::get<NMetrics::EResource::Memory>(ResourceMaximumValues) = metrics.GetMemory();
    }
    if (metrics.HasNetwork()) {
        std::get<NMetrics::EResource::Network>(ResourceMaximumValues) = metrics.GetNetwork();
    }
    // node reports the complete set of its named resource capacities every time
    if (!TryUpdateNamedCapacities(NamedResourceMaximum, metrics)) {
        NamedResourceMaximum.clear();
        for (const auto& resource : metrics.GetNamedResources()) {
            NamedResourceMaximum[resource.GetName()] = resource.GetValue();
            Hive.RegisterNamedResource(resource.GetName());
        }
    }
    TResourceNormalizedValues delta{};
    if (previousMaximum != ResourceMaximumValues) {
        delta = NormalizeRawValues(ResourceValues, ResourceMaximumValues)
            - NormalizeRawValues(ResourceValues, previousMaximum);
    }
    // A report also drives Hive's periodic reaction to resource changes.
    Hive.UpdateTotalResourceValues(nullptr, nullptr, {}, {}, {}, delta);
}

double TNodeInfo::GetNodeUsageForTablet(const TTabletInfo& tablet, bool neighbourPenalty, bool includeNamed) const {
    // what it would like when tablet will run on this node?
    auto maximum = GetResourceMaximumValues();
    TResourceRawValues nodeValues = GetResourceCurrentValues();
    TResourceRawValues tabletValues = tablet.GetResourceCurrentValues();
    if (Hive.GetUseTabletUsageEstimate()) {
        auto estimateUsageValues = cast_like(maximum * tablet.GetUsageImpact(), tabletValues);
        tabletValues = piecewise_max(tabletValues, estimateUsageValues);
    }
    tablet.FilterRawValues(nodeValues);
    tablet.FilterRawValues(tabletValues);
    bool alreadyHere = tablet.IsPresentOnLocal(Local);
    auto current = alreadyHere ? nodeValues : nodeValues + tabletValues;
    // basically, this is: return max(a / b);
    double usage = TTabletInfo::GetUsage(current, maximum);
    double reserved = GetMaxTabletImpact(&tablet);
    if (reserved > 0 && Hive.GetUseTabletUsageEstimate()) {
        if (!alreadyHere) {
            reserved += TTabletInfo::GetUsage(tabletValues, maximum);
        }
        usage = std::max(usage, reserved);
    }
    if (includeNamed) {
        usage = std::max(usage, GetNamedUsageForTablet(tablet));
    }
    if (Hive.GetSpreadNeighbours() && usage < 1 && neighbourPenalty) {
        auto neighbours = GetTabletNeighboursCount(tablet);
        if (neighbours > 0) {
            auto remain = 1 - usage;
            auto cost = remain / (neighbours + 1);
            usage += cost * neighbours; // n / (n + 1)
        }
    }
    return usage;
}

double TNodeInfo::GetNamedUsageForTablet(const TTabletInfo& tablet) const {
    const bool alreadyHere = tablet.IsPresentOnLocal(Local);
    double usage = 0;
    for (const auto& v : tablet.GetResourceValues().NamedResources) {
        if (!Hive.GetNamedResourceSettings(v.Name).IsBalanced()) {
            continue;
        }
        if (auto namedUsage = GetNamedResourceUsage(v.Name, alreadyHere ? 0 : v.Value)) {
            usage = std::max(usage, *namedUsage);
        }
    }
    return usage;
}

double TNodeInfo::GetNodeUsage(const TResourceNormalizedValues& normValues, EResourceToBalance resource) const {
    double usage = TTabletInfo::ExtractResourceUsage(normValues, resource);
    if (resource == EResourceToBalance::ComputeResources && AveragedNodeTotalUsage.IsValueStable()) {
        usage = std::max(usage, AveragedNodeTotalUsage.GetValue());
    }
    return usage;
}

std::optional<ui64> TNodeInfo::GetNamedResourceMaximum(const TString& name) const {
    auto it = NamedResourceMaximum.find(name);
    if (it != NamedResourceMaximum.end()) {
        return it->second;
    }
    return Hive.GetNamedResourceSettings(name).DefaultMaximum;
}

std::optional<double> TNodeInfo::GetNamedResourceUsage(const TString& name, ui64 extra) const {
    auto maximum = GetNamedResourceMaximum(name);
    if (!maximum) {
        return std::nullopt;
    }
    return static_cast<double>(NamedResourceValues.GetValue(name) + extra) / std::max<ui64>(*maximum, 1);
}

double TNodeInfo::GetNodeUsage(EResourceToBalance resource) const {
    auto normValues = NormalizeRawValues(GetResourceCurrentValues(), GetResourceMaximumValues());
    return GetNodeUsage(normValues, resource);
}

ui64 TNodeInfo::GetTabletsRunningByType(TTabletTypes::EType tabletType) const {
    auto itRunningByType = TabletsRunningByType.find(tabletType);
    if (itRunningByType != TabletsRunningByType.end()) {
        return itRunningByType->second.size();
    }
    return 0;
}

TResourceRawValues TNodeInfo::GetResourceInitialMaximumValues() {
    return Hive.GetResourceInitialMaximumValues();
}

TResourceRawValues TNodeInfo::GetStDevResourceValues() {
    TVector<TResourceRawValues> values;
    const std::unordered_set<TTabletInfo*>& runningTablets = Tablets[TTabletInfo::EVolatileState::TABLET_VOLATILE_STATE_RUNNING];
    values.reserve(runningTablets.size());
    for (const TTabletInfo* tablet : runningTablets) {
        values.push_back(tablet->GetResourceCurrentValues());
    }
    return GetStDev(values);
}

bool TNodeInfo::CanBeDeleted(TInstant now) const {
    TInstant lastAlive(TInstant::MilliSeconds(Statistics.GetLastAliveTimestamp()));
    if (lastAlive) {
        return (IsDisconnected() || IsUnknown())
                && !Local
                && GetTabletsTotal() == 0
                && LockedTablets.empty()
                && !Freeze
                && (lastAlive + Hive.GetNodeDeletePeriod() < now);
    } else {
        return (IsDisconnected() || IsUnknown()) && !Local && GetTabletsTotal() == 0 && LockedTablets.empty() && !Freeze;
    }
}

void TNodeInfo::UpdateUsageImpacts(NIceDb::TNiceDb& db) {
    // Simple logic: a tablet's usage impact cannot be bigger than total node usage
    // We need this because we try not to move high-impact tablets, so we need a way to lower the estimate w/o moving the tablet
    // If a low-impact tablet became high-impact, we will move it and notice it then
    std::vector<TTabletInfo*> overestimated;
    for (TTabletInfo* tablet : HighImpactTablets) {
        if (tablet->GetUsageImpact() > NodeTotalUsage) {
            overestimated.push_back(tablet);
        }
    }
    for (TTabletInfo* tablet : overestimated) {
        tablet->SetUsageImpact(NodeTotalUsage); // updates HighImpactTablets, hence the copy above
        db.Table<Schema::Metrics>().Key(tablet->GetFullTabletId()).Update<Schema::Metrics::UsageImpact>(NodeTotalUsage);
    }
}

void TNodeInfo::UpdateResourceTotalUsage(const NKikimrHive::TEvTabletMetrics& metrics, NIceDb::TNiceDb& db) {
    if (metrics.HasTotalResourceUsage()) {
        AveragedResourceTotalValues.Push(ResourceRawValuesFromMetrics(metrics.GetTotalResourceUsage()));
        ResourceTotalValues = AveragedResourceTotalValues.GetValue();
    }
    if (metrics.HasTotalNodeUsage()) {
        AveragedNodeTotalUsage.Push(metrics.GetTotalNodeUsage());
        if (LastScheduledTablet) {
            // we kept enough stats for this tablet once Push reports a shrink
            bool measurementComplete = LastScheduledTablet->UsageSince.Push(metrics.GetTotalNodeUsage());
            double measured = LastScheduledTablet->UsageSince.GetValue() - LastScheduledTablet->UsageBefore;
            measured = std::max<double>(measured, 0);
            // Until the measurement completes, the estimate carried over from the previous node acts as a
            // floor, so a tablet already known to be heavy is not treated as free while its load ramps up
            // here. Once it completes we take the measurement as is, so a tablet that got lighter can
            // correct downwards.
            double usageImpact = measurementComplete ? measured : std::max(measured, LastScheduledTablet->PriorImpact);
            auto* tablet = Hive.FindTablet(LastScheduledTablet->TabletId);
            if (tablet) {
                YDB_LOG_DEBUG("TNodeInfo::UpdateResourceTotalUsage estimated tablet usage impact on node",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletId", LastScheduledTablet->TabletId},
                    {"nodeId", Id},
                    {"usageImpact", usageImpact});
                tablet->SetUsageImpact(usageImpact);
                db.Table<Schema::Metrics>().Key(LastScheduledTablet->TabletId).Update<Schema::Metrics::UsageImpact>(usageImpact);
            }
            if (measurementComplete) {
                LastScheduledTablet.reset();
            }
        }
        NodeTotalUsage = AveragedNodeTotalUsage.GetValue();
        if (!LastScheduledTablet) {
            UpdateUsageImpacts(db);
        }
    }
    if (metrics.HasTotalNodeCpuUsage()) {
        AveragedNodeTotalCpuUsage.Push(metrics.GetTotalNodeCpuUsage());
    }
}

TResourceRawValues TNodeInfo::GetResourceCurrentValues() const {
    if (AveragedResourceTotalValues.IsValueStable()) {
        return piecewise_max(ResourceValues, ResourceTotalValues);
    } else {
        return ResourceValues;
    }
}

void TNodeInfo::ActualizeNodeStatistics(TInstant now) {
    if (Statistics.RestartTimestampSize() == 0) {
        return;
    }
    TInstant barierTime = now - Hive.GetNodeRestartWatchPeriod();
    Hive.ActualizeRestartStatistics(*Statistics.MutableRestartTimestamp(), barierTime.MilliSeconds());
}

ui64 TNodeInfo::GetRestartsPerPeriod(TInstant barrier) const {
    return Hive.GetRestartsPerPeriod(Statistics.GetRestartTimestamp(), barrier.MilliSeconds());
}

void TNodeInfo::SetLocation(const TNodeLocation& location, EHiveEventReason reason) {
    // Location arrives both from Local (RegisterNode) and from NameService and the two may differ in minor details,
    // so only a data center change is reported: that is what affects tablet placement
    if (LocationAcquired && Location.GetDataCenterId() != location.GetDataCenterId()) {
        Hive.RecordNodeEvent(*this, EHiveEventType::LocationChanged, reason,
            TStringBuilder() << "from=" << GetLocationString(Location) << " to=" << GetLocationString(location));
    }
    Location = location;
    LocationAcquired = true;
}

void TNodeInfo::CreateCounters(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& hiveGroup) {
    if (Counters) {
        return;
    }
    Counters = std::make_unique<TCounters>();
    TCounters& c = *Counters;
    c.Parent = hiveGroup;
    auto group = hiveGroup->GetSubgroup("peer_node_id", ToString(Id));
    auto counter = [&group](const char* name, bool derivative = false) {
        return group->GetCounter(name, derivative);
    };
    c.BalanceUsagePercent = counter("BalanceUsagePercent");
    c.TabletsUsageCpuPercent = counter("TabletsUsageCpuPercent");
    c.TabletsUsageMemPercent = counter("TabletsUsageMemPercent");
    c.TabletsUsageNetPercent = counter("TabletsUsageNetPercent");
    c.TabletsUsageCtr = counter("TabletsUsageCtr");
    c.NodeUsageAvgComputeResourcesPercent = counter("NodeUsageAvgComputeResourcesPercent");
    c.NodeUsageAvgCpuPercent = counter("NodeUsageAvgCpuPercent");
    c.NodeUsageAvgMemPercent = counter("NodeUsageAvgMemPercent");
    c.NodeUsageAvgNetPercent = counter("NodeUsageAvgNetPercent");
    c.NodeUsageAvgCtr = counter("NodeUsageAvgCtr");
    c.NodeTabletsRunning = counter("NodeTabletsRunning");
    c.NodeTabletsStarting = counter("NodeTabletsStarting");
    c.TabletsMovedToNode = counter("TabletsMovedToNode", true);
    c.TabletsMovedFromNode = counter("TabletsMovedFromNode", true);
}

void TNodeInfo::DropCounters() {
    if (Counters) {
        Counters->Parent->RemoveSubgroup("peer_node_id", ToString(Id));
        Counters.reset();
    }
}

void TNodeInfo::UpdateCounters() {
    if (!Counters) {
        return;
    }
    using namespace NMetrics;
    TCounters& c = *Counters;
    const TResourceRawValues maximum = GetResourceMaximumValues();
    // as THive::GetStats sees this node
    const TResourceNormalizedValues normalizedResValues = NormalizeRawValues(ResourceValues, maximum);
    c.BalanceUsagePercent->Set(GetNodeUsage(normalizedResValues) * 100);
    c.TabletsUsageCpuPercent->Set(std::get<EResource::CPU>(normalizedResValues) * 100);
    c.TabletsUsageMemPercent->Set(std::get<EResource::Memory>(normalizedResValues) * 100);
    c.TabletsUsageNetPercent->Set(std::get<EResource::Network>(normalizedResValues) * 100);
    c.TabletsUsageCtr->Set(std::get<EResource::Counter>(ResourceValues));
    // as the balancer sees this node when it orders nodes and checks a move
    c.NodeUsageAvgComputeResourcesPercent->Set(GetNodeUsage(EResourceToBalance::ComputeResources) * 100);
    c.NodeUsageAvgCpuPercent->Set(GetNodeUsage(EResourceToBalance::CPU) * 100);
    c.NodeUsageAvgMemPercent->Set(GetNodeUsage(EResourceToBalance::Memory) * 100);
    c.NodeUsageAvgNetPercent->Set(GetNodeUsage(EResourceToBalance::Network) * 100);
    c.NodeUsageAvgCtr->Set(std::get<NMetrics::EResource::Counter>(GetResourceCurrentValues()));
    c.NodeTabletsRunning->Set(GetTabletsRunning());
    c.NodeTabletsStarting->Set(GetTabletsScheduled());
}

TString TNodeInfo::GetLogPrefix() const {
    return Hive.GetLogPrefix();
}

} // NHive
} // NKikimr
