#include "hive_impl.h"
#include "hive_log.h"
#include "tablet_info.h"
#include "node_info.h"
#include "leader_tablet_info.h"
#include "follower_tablet_info.h"

#include <algorithm>
#include <google/protobuf/unknown_field_set.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

namespace {

bool SameThroughputRecord(
        const NKikimrTabletBase::TThroughputRecord& lhs,
        const NKikimrTabletBase::TThroughputRecord& rhs)
{
    if (lhs.GetThroughput() != rhs.GetThroughput()
            || lhs.GetGroupID() != rhs.GetGroupID()
            || lhs.GetChannel() != rhs.GetChannel()
            || lhs.HasThroughput() != rhs.HasThroughput()
            || lhs.HasGroupID() != rhs.HasGroupID()
            || lhs.HasChannel() != rhs.HasChannel())
    {
        return false;
    }

    static const auto* reflection = lhs.GetReflection();
    if (reflection->GetUnknownFields(lhs).field_count() == 0
            && reflection->GetUnknownFields(rhs).field_count() == 0)
    {
        return true;
    }

    return lhs.SerializeAsString() == rhs.SerializeAsString();
}

template <typename TRecords>
bool SameThroughputRecords(
        const TVector<NKikimrTabletBase::TThroughputRecord>& stored,
        const TRecords& incoming)
{
    return stored.size() == size_t(incoming.size())
        && std::equal(stored.begin(), stored.end(), incoming.begin(), SameThroughputRecord);
}

} // anonymous namespace

void TTabletInfo::MarkProtoMetricsDirty() {
    ProtoMetricsRevision = Hive.AllocateMetricsRevision();
}

void TTabletInfo::MarkAggregatesDirty() {
    AggregatesRevision = Hive.AllocateMetricsRevision();
}

TTabletInfo::TTabletInfo(ETabletRole role, THive& hive)
    : VolatileState(EVolatileState::TABLET_VOLATILE_STATE_UNKNOWN)
    , TabletRole(role)
    , VolatileStateChangeTime()
    , LastBalancerDecisionTime()
    , Hive(hive)
    , PreferredNodeId(0)
    , NodeId(0)
    , Node(nullptr)
    , LastNodeId(0)
    , ResourceValues()
    , AggregatesRevision(Hive.AllocateMetricsRevision())
    , ResourceMetricsAggregates(Hive.GetDefaultResourceMetricsAggregates())
    , Weight(0)
    , BalancerPolicy(EBalancerPolicy::POLICY_BALANCE)
    , NodeFilter(hive)
{}

const TLeaderTabletInfo& TTabletInfo::GetLeader() const {
    if (IsLeader()) {
        return AsLeader();
    } else {
        return AsFollower().LeaderTablet;
    }
}

TLeaderTabletInfo& TTabletInfo::GetLeader() {
    if (IsLeader()) {
        return AsLeader();
    } else {
        return AsFollower().LeaderTablet;
    }
}

TLeaderTabletInfo& TTabletInfo::AsLeader() {
    Y_ABORT_UNLESS(TabletRole == ETabletRole::Leader);
    return static_cast<TLeaderTabletInfo&>(*this);
}

const TLeaderTabletInfo& TTabletInfo::AsLeader() const {
    Y_ABORT_UNLESS(TabletRole == ETabletRole::Leader);
    return static_cast<const TLeaderTabletInfo&>(*this);
}

TFollowerTabletInfo& TTabletInfo::AsFollower() {
    Y_ABORT_UNLESS(TabletRole == ETabletRole::Follower);
    return static_cast<TFollowerTabletInfo&>(*this);
}

const TFollowerTabletInfo& TTabletInfo::AsFollower() const {
    Y_ABORT_UNLESS(TabletRole == ETabletRole::Follower);
    return static_cast<const TFollowerTabletInfo&>(*this);
}

std::pair<TTabletId, TFollowerId> TTabletInfo::GetFullTabletId() const {
    if (IsLeader()) {
        return { GetLeader().Id, 0 };
    } else {
        return { GetLeader().Id, AsFollower().Id };
    }
}

TFullObjectId TTabletInfo::GetObjectId() const {
    return GetLeader().ObjectId;
}

TTabletTypes::EType TTabletInfo::GetTabletType() const {
    return GetLeader().Type;
}

TString TTabletInfo::ToString() const {
    const TLeaderTabletInfo& leader = GetLeader();
    TStringBuilder str;
    str << TTabletTypes::TypeToStr(leader.Type) << '.' << leader.Id << '.' << ETabletRoleName(TabletRole);
    if (IsFollower()) {
        const TFollowerTabletInfo& follower(AsFollower());
        str << '.' << follower.Id;
    } else {
        str << '.' << leader.KnownGeneration;
    }
    return str;
}

TString TTabletInfo::StateString() const {
    TStringBuilder state;
    state << EVolatileStateName(VolatileState);
    if (Node != nullptr) {
        state << " on node " << Node->Id;
    }
    return state;
}

TString TTabletInfo::FamilyString() const {
    TStringBuilder family;
    const TLeaderTabletInfo& leader = GetLeader();
    family << '{';
    family << leader.ToString() << ' ' << leader.StateString();
    for (const TFollowerTabletInfo& follower : leader.Followers) {
        family << ", " << follower.ToString() << ' ' << follower.StateString();
    }
    family << '}';
    return family;
}

void TTabletInfo::ChangeVolatileState(EVolatileState state) {
    if (BootAttemptId && state != EVolatileState::TABLET_VOLATILE_STATE_STARTING) {
        Hive.ClearBootAttempt(*this);
    }
    if (VolatileState == state) {
        if (Node != nullptr) {
            YDB_LOG_DEBUG("TTabletInfo::ChangeVolatileState volatile state unchanged",
                {"logPrefix", GetLogPrefix()},
                {"tablet", ToString()},
                {"volatileState", EVolatileStateName(VolatileState)},
                {"nodeId", Node->Id});
        } else {
            YDB_LOG_DEBUG("TTabletInfo::ChangeVolatileState volatile state unchanged",
                {"logPrefix", GetLogPrefix()},
                {"tablet", ToString()},
                {"volatileState", EVolatileStateName(VolatileState)});
        }
    } else {
        if (Node != nullptr) {
            YDB_LOG_DEBUG("TTabletInfo::ChangeVolatileState changing volatile state",
                {"logPrefix", GetLogPrefix()},
                {"tablet", ToString()},
                {"volatileState", EVolatileStateName(VolatileState)},
                {"newVolatileState", EVolatileStateName(state)},
                {"nodeId", Node->Id});
        } else {
            YDB_LOG_DEBUG("TTabletInfo::ChangeVolatileState changing volatile state",
                {"logPrefix", GetLogPrefix()},
                {"tablet", ToString()},
                {"volatileState", EVolatileStateName(VolatileState)},
                {"newVolatileState", EVolatileStateName(state)});
        }
    }
    if (Node != nullptr) {
        if (StartingClass && state != EVolatileState::TABLET_VOLATILE_STATE_STARTING) {
            --Hive.StartingByClass[*StartingClass];
            --Node->StartingByClass[*StartingClass];
            if (Node->Counters) {
                Node->Counters->BootInFlight[*StartingClass]->Set(Node->StartingByClass[*StartingClass]);
            }
            if (*StartingClass == RestartBootClass && state == EVolatileState::TABLET_VOLATILE_STATE_RUNNING
                    && !GetLeader().IsLockedToActor() && !GetLeader().InitialBootPending && Hive.TabletCounters) {
                Hive.TabletCounters->Cumulative()[COUNTER_BOOT_RESTART_READY].Increment(1);
            }
            StartingClass.reset();
            if (!Hive.BootQueuesEmpty()) {
                Hive.ProcessBootQueue();
            }
        }
        if (!StartingClass && state == EVolatileState::TABLET_VOLATILE_STATE_STARTING) {
            StartingClass = Hive.BootClass(*this);
            ++Hive.StartingByClass[*StartingClass];
            ++Node->StartingByClass[*StartingClass];
            if (Node->Counters) {
                Node->Counters->BootInFlight[*StartingClass]->Set(Node->StartingByClass[*StartingClass]);
                Node->Counters->BootStarted[*StartingClass]->Inc();
            }
        }
        Node->OnTabletChangeVolatileState(this, state);
    }
    VolatileState = state;
    VolatileStateChangeTime = TActivationContext::Now();
}

bool TTabletInfo::IsReadyToWork() const {
    if (IsLeader()) {
        return AsLeader().IsReadyToWork();
    }
    return true;
}

bool TTabletInfo::IsReadyToBoot() const {
    return IsReadyToWork() && NodeId == 0 && VolatileState == EVolatileState::TABLET_VOLATILE_STATE_STOPPED;
}

bool TTabletInfo::IsReadyToStart(TInstant now) const {
    if (IsFollower()) {
        if (!GetLeader().IsRunning()) {
            return false;
        }
    }
    return IsReadyToWork() && NodeId == 0 && VolatileState == EVolatileState::TABLET_VOLATILE_STATE_BOOTING && now >= PostponedStart;
}

bool TTabletInfo::IsStarting() const {
    return IsReadyToWork() && NodeId == 0 && VolatileState == EVolatileState::TABLET_VOLATILE_STATE_STARTING;
}

bool TTabletInfo::IsStartingOnNode(TNodeId nodeId) const {
    return IsStarting() && Node != nullptr && Node->Id == nodeId;
}

bool TTabletInfo::IsRunning() const {
    return IsReadyToWork() && Node != nullptr && VolatileState == EVolatileState::TABLET_VOLATILE_STATE_RUNNING;
}

bool TTabletInfo::IsBooting() const {
    return IsReadyToWork() && VolatileState == EVolatileState::TABLET_VOLATILE_STATE_BOOTING;
}

bool TTabletInfo::IsAlive() const {
    return IsReadyToWork() &&
            Node != nullptr &&
            (VolatileState == EVolatileState::TABLET_VOLATILE_STATE_STARTING
             || VolatileState == EVolatileState::TABLET_VOLATILE_STATE_RUNNING);
}

bool TTabletInfo::CanBeAlive() const {
    return IsReadyToWork() &&
            Node != nullptr &&
            (VolatileState == EVolatileState::TABLET_VOLATILE_STATE_STARTING
             || VolatileState == EVolatileState::TABLET_VOLATILE_STATE_RUNNING
             || VolatileState == EVolatileState::TABLET_VOLATILE_STATE_UNKNOWN); // KIKIMR-12558
}

bool TTabletInfo::IsPresentOnLocal(const TActorId& local) const {
    return Node != nullptr
            && Node->Local == local
            && (VolatileState == EVolatileState::TABLET_VOLATILE_STATE_STARTING
                || VolatileState == EVolatileState::TABLET_VOLATILE_STATE_RUNNING
                || VolatileState == EVolatileState::TABLET_VOLATILE_STATE_UNKNOWN); // KIKIMR-3712
}

bool TTabletInfo::IsStopped() const {
    return VolatileState == EVolatileState::TABLET_VOLATILE_STATE_STOPPED;
}

bool TTabletInfo::IsAllowedByBalancerPolicy() const {
    return (BalancerPolicy == EBalancerPolicy::POLICY_BALANCE)
            && !Hive.IsInBalancerIgnoreList(GetTabletType());
}

bool TTabletInfo::IsInBalancerCooldown(TInstant now) const {
    return now - LastBalancerDecisionTime <= Hive.GetTabletKickCooldownPeriod();
}

void TTabletInfo::SetUsageImpact(double usageImpact) {
    UsageImpact = usageImpact;
    if (Node != nullptr && IsResourceDrainingState(VolatileState)) {
        Node->UpdateHighImpactTablet(this);
    }
}

bool TTabletInfo::IsHighImpact() const {
    return Hive.GetUseTabletUsageEstimate() && UsageImpact >= Hive.GetTabletImpactToPin();
}

bool TTabletInfo::IsPinnedToNode() const {
    return IsHighImpact()
            && Node != nullptr
            && UsageImpact >= Hive.GetTabletImpactShareToPin() * Node->GetNodeUsage();
}

bool TTabletInfo::InitiateBoot(TNodeId node) {
    if (!IsStopped()) {
        return false;
    }
    if (IsFollower()) {
        auto& suggestion = AsFollower().SuggestedNodeAfterInitialBoot;
        if (GetLeader().InitialBootPending) {
            // The follower can only start after the leader. Keep its placement hint
            // until ConfirmInitialBoot admits the followers to the recovery queue.
            if (node) {
                suggestion = node;
            }
            return false;
        }
        const auto deferred = std::exchange(suggestion, 0);
        if (!node) {
            node = deferred;
        }
    }
    ChangeVolatileState(EVolatileState::TABLET_VOLATILE_STATE_BOOTING);
    Hive.AddToBootQueue(this, node);
    Hive.ProcessBootQueue();
    return true;
}

TActorId TTabletInfo::GetLocal() const {
    TActorId local;
    TNodeInfo* node = GetNode();
    if (node != nullptr) {
        local = node->Local;
    }
    return local;
}

TNodeInfo* TTabletInfo::GetNode() const {
    TNodeInfo* node = Node;
    if (node == nullptr && NodeId != 0) {
        node = Hive.FindNode(NodeId);
    }
    return node;
}

bool TTabletInfo::InitiateStop(TSideEffects& sideEffects, EHiveEventReason reason, bool forMove) {
    TNodeInfo* node = GetNode();
    TActorId local;
    if (node != nullptr) {
        local = node->Local;
    }
    if (BecomeStopped(reason)) {
        if (Hive.GetEnableFastTabletMove() && node != nullptr && !node->Freeze && forMove) {
            // we only do it when we are moving from one node to another
            LastNodeId = node->Id;
        } else {
            SendStopTablet(local, sideEffects);
            LastNodeId = 0;
        }
        if (IsLeader()) {
            for (TFollowerTabletInfo& follower : AsLeader().Followers) {
                if (follower.FollowerGroup.LocalNodeOnly) {
                    follower.InitiateStop(sideEffects, reason, forMove);
                }
            }
        }
        return true;
    } else {
        return false;
    }
}

void TTabletInfo::ChangeNode(TNodeId nodeId) {
    if (Node != nullptr) {
        if (Node->Id == nodeId) {
            return;
        }
        // Detach the old node while NodeId still describes its placement.
        ChangeVolatileState(EVolatileState::TABLET_VOLATILE_STATE_STOPPED);
    }
    Node = Hive.FindNode(nodeId);
    Y_ABORT_UNLESS(Node != nullptr);
}

bool TTabletInfo::BecomeStarting(TNodeId nodeId, EHiveEventReason reason) {
    if (VolatileState != EVolatileState::TABLET_VOLATILE_STATE_STARTING
            || (Node != nullptr && Node->Id != nodeId)) {
        ChangeNode(nodeId);
        ChangeVolatileState(EVolatileState::TABLET_VOLATILE_STATE_STARTING);
        Hive.RecordTabletEvent(*this, EHiveEventType::Starting, reason, TStringBuilder() << "node=" << nodeId);
        return true;
    }
    return false;
}

bool TTabletInfo::BecomeRunning(TNodeId nodeId, EHiveEventReason reason) {
    if (VolatileState != EVolatileState::TABLET_VOLATILE_STATE_RUNNING
            || NodeId != nodeId
            || (Node != nullptr && Node->Id != nodeId))
    {
        PreferredNodeId = 0;
        Y_ABORT_UNLESS(nodeId != 0);
        ChangeNode(nodeId);
        NodeId = nodeId;
        ChangeVolatileState(EVolatileState::TABLET_VOLATILE_STATE_RUNNING);
        Hive.RecordTabletEvent(*this, EHiveEventType::Running, reason, TStringBuilder() << "node=" << nodeId);
        return true;
    }
    return false;
}

bool TTabletInfo::BecomeStopped(EHiveEventReason reason) {
    if (VolatileState != EVolatileState::TABLET_VOLATILE_STATE_STOPPED) {
        if (Node == nullptr && NodeId != 0) {
            Node = Hive.FindNode(NodeId);
            Y_ABORT_UNLESS(Node != nullptr);
        }
        const TNodeId previousNodeId = Node != nullptr ? Node->Id : NodeId;
        const EVolatileState previousState = VolatileState;
        ChangeVolatileState(EVolatileState::TABLET_VOLATILE_STATE_STOPPED);
        BootState.clear();
        // Freeze affinity is maintained by OnTabletChangeVolatileState.
        NodeId = 0;
        Node = nullptr;
        Hive.RecordTabletEvent(*this, EHiveEventType::Stopped, reason,
            TStringBuilder() << "node=" << previousNodeId << " previousState=" << EVolatileStateName(previousState));
        return true;
    } else {
        return false;
    }
}

void TTabletInfo::BecomeUnknown(TNodeInfo* node) {
    Y_ABORT_UNLESS(Node == nullptr || node == Node);
    Node = node;
    ChangeVolatileState(EVolatileState::TABLET_VOLATILE_STATE_UNKNOWN);
}

bool TTabletInfo::Kick() {
    if (IsAlive()) {
        Hive.KickTablet(*this);
        return true;
    } else {
        return false;
    }
}

const TVector<i64>& TTabletInfo::GetTabletAllowedMetricIds() const {
    return Hive.GetTabletTypeAllowedMetricIds(GetLeader().Type);
}

bool TTabletInfo::HasAllowedMetric(const TVector<i64>& allowedMetricIds, EResourceToBalance resource) {
    switch (resource) {
        case EResourceToBalance::ComputeResources: {
            auto isComputeMetric = [](i64 metricId) {
                return metricId == NKikimrTabletBase::TMetrics::kCPUFieldNumber ||
                       metricId == NKikimrTabletBase::TMetrics::kMemoryFieldNumber ||
                       metricId == NKikimrTabletBase::TMetrics::kNetworkFieldNumber;
            };
            return AnyOf(allowedMetricIds.begin(), allowedMetricIds.end(), isComputeMetric);
        }
        case EResourceToBalance::Counter:
            return true;
        case EResourceToBalance::CPU:
            return Find(allowedMetricIds, NKikimrTabletBase::TMetrics::kCPUFieldNumber) != allowedMetricIds.end();
        case EResourceToBalance::Memory:
            return Find(allowedMetricIds, NKikimrTabletBase::TMetrics::kMemoryFieldNumber) != allowedMetricIds.end();
        case EResourceToBalance::Network:
            return Find(allowedMetricIds, NKikimrTabletBase::TMetrics::kNetworkFieldNumber) != allowedMetricIds.end();
    }
}

bool TTabletInfo::HasAllowedMetric(EResourceToBalance resource) const {
    return HasAllowedMetric(GetTabletAllowedMetricIds(), resource);
}

bool TTabletInfo::HasMetric(EResourceToBalance resource) const {
    if (!HasAllowedMetric(resource)) {
        return false;
    }
    return ExtractResourceUsage(GetResourceCurrentValues(), resource) > 0;
}

void TTabletInfo::UpdateResourceUsage(const NKikimrTabletBase::TMetrics& metrics) {
    TInstant now = TActivationContext::Now();
    const TVector<i64>& allowedMetricIds(GetTabletAllowedMetricIds());
    // Resource accounting only needs scalars and named resources, so keep group vectors empty.
    const TMetrics before = {
        .CPU = ResourceValues.CPU,
        .Memory = ResourceValues.Memory,
        .Network = ResourceValues.Network,
        .Counter = ResourceValues.Counter,
        .Storage = ResourceValues.Storage,
        .GroupReadThroughput = {},
        .GroupWriteThroughput = {},
        .ReadThroughput = ResourceValues.ReadThroughput,
        .WriteThroughput = ResourceValues.WriteThroughput,
        .GroupReadIops = {},
        .GroupWriteIops = {},
        .ReadIops = ResourceValues.ReadIops,
        .WriteIops = ResourceValues.WriteIops,
        .NamedResources = ResourceValues.NamedResources,
    };
    auto maximum = GetResourceMaximumValues();
    bool groupsChanged = false;
    bool aggregatesChanged = false;
    if (HasAllowedMetric(allowedMetricIds, EResourceToBalance::CPU)) {
        if (metrics.HasCPU()) {
            if (metrics.GetCPU() > static_cast<ui64>(std::get<NMetrics::EResource::CPU>(maximum))) {
                YDB_LOG_WARN("Ignoring too high CPU metric for tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"cpu", metrics.GetCPU()},
                    {"maxCpu", std::get<NMetrics::EResource::CPU>(maximum)},
                    {"tablet", ToString()});
            } else {
                aggregatesChanged |= ResourceMetricsAggregates.MaximumCPU.SetValue(metrics.GetCPU(), now);
            }
        } else {
            aggregatesChanged |= ResourceMetricsAggregates.MaximumCPU.AdvanceTime(now);
        }
        ResourceValues.CPU = ResourceMetricsAggregates.MaximumCPU.GetValue();
    }
    if (HasAllowedMetric(allowedMetricIds, EResourceToBalance::Memory)) {
        if (metrics.HasMemory()) {
            if (metrics.GetMemory() > static_cast<ui64>(std::get<NMetrics::EResource::Memory>(maximum))) {
                YDB_LOG_WARN("Ignoring too high Memory metric for tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"memory", metrics.GetMemory()},
                    {"maxMemory", std::get<NMetrics::EResource::Memory>(maximum)},
                    {"tablet", ToString()});
            } else {
                aggregatesChanged |= ResourceMetricsAggregates.MaximumMemory.SetValue(metrics.GetMemory(), now);
            }
        } else {
            aggregatesChanged |= ResourceMetricsAggregates.MaximumMemory.AdvanceTime(now);
        }
        ResourceValues.Memory = ResourceMetricsAggregates.MaximumMemory.GetValue();
    }
    if (HasAllowedMetric(allowedMetricIds, EResourceToBalance::Network)) {
        if (metrics.HasNetwork()) {
            if (metrics.GetNetwork() > static_cast<ui64>(std::get<NMetrics::EResource::Network>(maximum))) {
                YDB_LOG_WARN("Ignoring too high Network metric for tablet",
                    {"logPrefix", GetLogPrefix()},
                    {"network", metrics.GetNetwork()},
                    {"maxNetwork", std::get<NMetrics::EResource::Network>(maximum)},
                    {"tablet", ToString()});
            } else {
                aggregatesChanged |= ResourceMetricsAggregates.MaximumNetwork.SetValue(metrics.GetNetwork(), now);
            }
        } else {
            aggregatesChanged |= ResourceMetricsAggregates.MaximumNetwork.AdvanceTime(now);
        }
        ResourceValues.Network = ResourceMetricsAggregates.MaximumNetwork.GetValue();
    }
    if (aggregatesChanged) {
        MarkAggregatesDirty();
    }
    if (metrics.HasStorage()) {
        ResourceValues.Storage = metrics.GetStorage();
    }
    if (metrics.HasReadThroughput()) {
        ResourceValues.ReadThroughput = metrics.GetReadThroughput();
    }
    if (metrics.HasWriteThroughput()) {
        ResourceValues.WriteThroughput = metrics.GetWriteThroughput();
    }
    if (metrics.GroupReadThroughputSize() > 0) {
        const auto& records = metrics.GetGroupReadThroughput();
        if (IsProtoMetricsDirty() || !SameThroughputRecords(ResourceValues.GroupReadThroughput, records)) {
            ResourceValues.GroupReadThroughput.assign(records.begin(), records.end());
            groupsChanged = true;
        }
    }
    if (metrics.GroupWriteThroughputSize() > 0) {
        const auto& records = metrics.GetGroupWriteThroughput();
        if (IsProtoMetricsDirty() || !SameThroughputRecords(ResourceValues.GroupWriteThroughput, records)) {
            ResourceValues.GroupWriteThroughput.assign(records.begin(), records.end());
            groupsChanged = true;
        }
    }
    bool namedEstimatesLoaded = false;
    for (const auto& resource : metrics.GetNamedResources()) {
        // instantaneous values, no windowed maximum: e.g. queue usage must disappear as soon as the work is done.
        // Estimate deadline is present only in metrics persisted by Hive itself.
        ResourceValues.NamedResources.Set(resource.GetName(), resource.GetValue(), resource.GetTransferable(),
            TInstant::MilliSeconds(resource.GetEstimateDeadline()));
        namedEstimatesLoaded |= resource.HasEstimateDeadline();
        if (resource.GetValue() != 0) {
            Hive.RegisterNamedResource(resource.GetName());
        }
    }
    ResourceValues.NamedResources.DropExpiredEstimates(now);
    if (namedEstimatesLoaded) {
        if (TInstant deadline = ResourceValues.NamedResources.GetEarliestEstimateDeadline()) {
            Hive.ScheduleNamedResourceEstimatesCheck(GetFullTabletId(), deadline);
        }
    }
    i64 counterBefore = ResourceValues.Counter;
    ActualizeCounter();
    i64 counterAfter = ResourceValues.Counter;
    const auto& after = ResourceValues;
    if (groupsChanged || before.CPU != after.CPU || before.Memory != after.Memory
            || before.Network != after.Network || before.Storage != after.Storage
            || before.ReadThroughput != after.ReadThroughput
            || before.WriteThroughput != after.WriteThroughput
            || before.ReadIops != after.ReadIops || before.WriteIops != after.WriteIops
            || before.NamedResources != after.NamedResources) {
        MarkProtoMetricsDirty();
    }
    if (Node != nullptr) {
        if (IsResourceDrainingState(VolatileState)) {
            Node->UpdateResourceValues(this, before, after);
        }
        if (IsAliveState(VolatileState)) {
            i64 deltaCounter = counterAfter - counterBefore;
            if (deltaCounter != 0 && IsLeader()) {
                Hive.UpdateObjectCount(AsLeader(), *Node, deltaCounter);
            }
        }
    }
}

void TTabletInfo::CarryOverNamedResources() {
    if (ResourceValues.NamedResources.Empty()) {
        return;
    }
    auto before = ResourceValues;
    const TInstant deadline = TActivationContext::Now() + NAMED_RESOURCE_ESTIMATE_TIMEOUT;
    if (!ResourceValues.NamedResources.CarryOverAsEstimate(deadline)) {
        return;
    }
    MarkProtoMetricsDirty();
    if (Node != nullptr && IsResourceDrainingState(VolatileState)) {
        Node->UpdateResourceValues(this, before, ResourceValues);
    }
    Hive.EnqueueUpdateMetrics(this);
    if (!ResourceValues.NamedResources.Empty()) {
        Hive.ScheduleNamedResourceEstimatesCheck(GetFullTabletId(), deadline);
    }
}

void TTabletInfo::DropExpiredNamedResourceEstimates() {
    auto before = ResourceValues;
    if (!ResourceValues.NamedResources.DropExpiredEstimates(TActivationContext::Now())) {
        return;
    }
    MarkProtoMetricsDirty();
    if (Node != nullptr && IsResourceDrainingState(VolatileState)) {
        Node->UpdateResourceValues(this, before, ResourceValues);
    }
    Hive.EnqueueUpdateMetrics(this);
}

TResourceRawValues TTabletInfo::GetResourceCurrentValues() const {
    return ResourceRawValuesFromMetrics(ResourceValues);
}

TResourceRawValues TTabletInfo::GetResourceMaximumValues() const {
    if (Node != nullptr) {
        return Node->GetResourceMaximumValues();
    } else {
        return Hive.GetResourceInitialMaximumValues();
    }
}

i64 TTabletInfo::GetCounterValue() const {
    const auto& allowedMetricIds = GetTabletAllowedMetricIds();
    if (HasAllowedMetric(allowedMetricIds, EResourceToBalance::CPU)
        && (ResourceMetricsAggregates.MaximumCPU.GetAllTimeMaximum() > 0
        || ResourceValues.CPU > 0)) {
        return 0;
    }
    if (HasAllowedMetric(allowedMetricIds, EResourceToBalance::Memory)
        && (ResourceMetricsAggregates.MaximumMemory.GetAllTimeMaximum() > 0
        || ResourceValues.Memory > 0)) {
        return 0;
    }
    if (HasAllowedMetric(allowedMetricIds, EResourceToBalance::Network)
        && (ResourceMetricsAggregates.MaximumNetwork.GetAllTimeMaximum() > 0
        || ResourceValues.Network > 0)) {
        return 0;
    }
    return 1;
}

void TTabletInfo::FilterRawValues(TResourceRawValues& values) const {
    const auto& metrics(ResourceValues);
    const TVector<i64>& allowedMetricIds = GetTabletAllowedMetricIds();
    if (metrics.Counter == 0) {
        std::get<NMetrics::EResource::Counter>(values) = 0;
    }
    if (!HasAllowedMetric(allowedMetricIds, EResourceToBalance::CPU) || !THive::IsValidMetricsCPU(metrics)) {
        std::get<NMetrics::EResource::CPU>(values) = 0;
    }
    if (!HasAllowedMetric(allowedMetricIds, EResourceToBalance::Memory) || !THive::IsValidMetricsMemory(metrics)) {
        std::get<NMetrics::EResource::Memory>(values) = 0;
    }
    if (!HasAllowedMetric(allowedMetricIds, EResourceToBalance::Network) || !THive::IsValidMetricsNetwork(metrics)) {
        std::get<NMetrics::EResource::Network>(values) = 0;
    }
}

void TTabletInfo::FilterRawValues(TResourceNormalizedValues& values) const {
    const auto& metrics(ResourceValues);
    const TVector<i64>& allowedMetricIds = GetTabletAllowedMetricIds();
    if (metrics.Counter == 0) {
        std::get<NMetrics::EResource::Counter>(values) = 0;
    }
    if (!HasAllowedMetric(allowedMetricIds, EResourceToBalance::CPU) || !THive::IsValidMetricsCPU(metrics)) {
        std::get<NMetrics::EResource::CPU>(values) = 0;
    }
    if (!HasAllowedMetric(allowedMetricIds, EResourceToBalance::Memory) || !THive::IsValidMetricsMemory(metrics)) {
        std::get<NMetrics::EResource::Memory>(values) = 0;
    }
    if (!HasAllowedMetric(allowedMetricIds, EResourceToBalance::Network) || !THive::IsValidMetricsNetwork(metrics)) {
        std::get<NMetrics::EResource::Network>(values) = 0;
    }
}

void TTabletInfo::ActualizeCounter() {
    // Counter is recomputed on load and does not require its own checkpoint.
    ResourceValues.Counter = GetCounterValue();
}

const TNodeFilter& TTabletInfo::GetNodeFilter() const {
    return NodeFilter;
}

bool TTabletInfo::InitiateStart(TNodeInfo* node) {
    if (BecomeStarting(node->Id, EHiveEventReason::BootQueue)) {
        CarryOverNamedResources();
        PostponedStart = {};
        Hive.ExecuteStartTablet(GetFullTabletId(), node->Local);
        return true;
    }
    return false;
}

void TTabletInfo::SendStopTablet(TSideEffects& sideEffects) {
    TActorId local = GetLocal();
    if (local) {
        SendStopTablet(local, sideEffects);
    }
}

void TTabletInfo::SendStopTablet(const TActorId& local, TSideEffects& sideEffects) {
    if (local) {
        TFullTabletId tabletId = GetFullTabletId();
        ui32 gen = 0;
        if (IsLeader()) {
            gen = AsLeader().KnownGeneration;
        }
        YDB_LOG_DEBUG("Sending TEvLocal::TEvStopTablet to node",
            {"logPrefix", GetLogPrefix()},
            {"tablet", ToString()},
            {"gen", gen},
            {"localNodeId", local.NodeId()});
        sideEffects.Send(local, new TEvLocal::TEvStopTablet(tabletId, gen));
    }
}

TString TTabletInfo::GetLogPrefix() const {
    return Hive.GetLogPrefix();
}

void TTabletInfo::AddRestartTimestamp(TInstant now) {
    Statistics.AddRestartTimestamp(now.MilliSeconds());
    ActualizeTabletStatistics(now);
}

void TTabletInfo::ActualizeTabletStatistics(TInstant now) {
    TInstant barierTime = now - Hive.GetTabletRestartWatchPeriod();
    Hive.ActualizeRestartStatistics(*Statistics.MutableRestartTimestamp(), barierTime.MilliSeconds());
}

ui64 TTabletInfo::GetRestartsPerPeriod(TInstant barrier) const {
    return Hive.GetRestartsPerPeriod(Statistics.GetRestartTimestamp(), barrier.MilliSeconds());
}

bool TTabletInfo::RestartsOften() const {
    // Statistics.RestartTimestamp is a repeated proto field that gets trimmed
    // upon each update of tablet metrics (or restart).
    // If its current size is >= RestartsMaxCount, it means the tablet was restarting
    // often at the time of last update, and thus deserves low booting priority
    return Statistics.RestartTimestampSize() >= Hive.GetTabletRestartsMaxCount();
}

void TTabletInfo::NotifyOnRestart(const TString& status, TSideEffects& sideEffects) {
    for (auto actorId : ActorsToNotifyOnRestart) {
        sideEffects.Send(actorId, new TEvPrivate::TEvRestartComplete(GetFullTabletId(), status));
    }
    ActorsToNotifyOnRestart.clear();
}

} // NHive
} // NKikimr
