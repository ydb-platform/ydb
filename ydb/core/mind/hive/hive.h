#pragma once
#include <bitset>
#include <ranges>

#include <util/generic/queue.h>
#include <util/random/random.h>
#include <util/system/type_name.h>

#include <ydb/core/base/hive.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/blobstorage_common.h>
#include <ydb/core/base/subdomain.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/protos/counters_hive.pb.h>
#include <ydb/core/tablet/tablet_exception.h>
#include <ydb/core/tablet/tablet_responsiveness_pinger.h>
#include <ydb/core/scheme/scheme_types_defs.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/tablet/tablet_pipe_client_cache.h>
#include <ydb/core/tablet/pipe_tracker.h>
#include <ydb/core/tablet/tablet_impl.h>

#include <ydb/core/tablet_flat/flat_executor_counters.h>

#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/hfunc.h>

#include <ydb/core/tablet/tablet_metrics.h>

#include <util/stream/format.h>

#include "named_resources.h"
#include "outgoing_requests.h"

namespace NKikimr {
namespace NHive {

using NTabletFlatExecutor::TTabletExecutedFlat;
using NTabletFlatExecutor::TTransactionContext;
using NTabletFlatExecutor::TExecutorCounters;

using TTabletId = ui64;
using TTabletCategoryId = ui64;
using TNodeId = ui32;
using TDataCenterId = TString;
using TFollowerId = ui32;
using TFollowerGroupId = ui32;
using TStorageGroupId = ui32;
using TFullTabletId = std::pair<TTabletId, TFollowerId>;
using TObjectId = ui64; // schema object id, used to organize tablets of the same schema object
using TOwnerId = ui64;
using TFullObjectId = std::pair<TOwnerId, TObjectId>;
using TResourceRawValues = std::tuple<i64, i64, i64, i64>; // CPU, Memory, Network, Counter
using TResourceNormalizedValues = std::tuple<double, double, double, double>;
using TOwnerIdxType = NScheme::TPairUi64Ui64;
using TSubActorId = ui64; // = LocalId part of TActorId
using TDataCenterPriority = std::unordered_map<TDataCenterId, i32>;
using TSegmentId = std::tuple<TSubDomainKey, TBridgePileId>;

static constexpr std::size_t MAX_TABLET_CHANNELS = 256;

enum class ETabletState : ui64 {
    Unknown = 0,
    GroupAssignment = 50,
    StoppingInGroupAssignment = 98,
    Stopping = 99,
    Stopped = 100,
    ReadyToWork = 200,
    BlockStorage,   // blob storage block request for previous group of 0 channel
    Deleting,
};

TString ETabletStateName(ETabletState value);

enum class EFollowerStrategy : ui32 {
    Unknown,
    Backup,
    Read,
};

TString EFollowerStrategyName(EFollowerStrategy value);

enum class EBalancerType {
    Manual,
    Scatter,
    ScatterCounter,
    ScatterCPU,
    ScatterMemory,
    ScatterNetwork,
    Emergency,
    SpreadNeighbours,
    Storage,
    ScatterNamed, // balancing of a named resource, see TBalancerSettings::NamedResource
    ScatterDataCenter, // balancing of tablet counts between data centers, see THive::CheckDataCenterBalance

    Last = ScatterDataCenter,
};

constexpr std::size_t EBalancerTypeSize = static_cast<std::size_t>(EBalancerType::Last) + 1;

TString EBalancerTypeName(EBalancerType value);

enum class EResourceToBalance {
    ComputeResources,
    Counter,
    CPU,
    Memory,
    Network,
};

EResourceToBalance ToResourceToBalance(NMetrics::EResource resource);
TString EResourceToBalanceName(EResourceToBalance value);

enum class EGroupState {
    Active,
    Inactive,
};

struct ISubActor {
    const TInstant StartTime;

    virtual void Cleanup() = 0;

    virtual TString GetDescription() const {
        return TypeName(*this);
    }

    virtual TSubActorId GetId() const = 0;

    ISubActor() : StartTime(TActivationContext::Now()) {}
};


struct TCompleteNotifications {
    struct TNotification {
        THolder<IEventHandle> Event;
        TDuration Delay;

        TNotification(IEventHandle* event, TDuration delay = {})
            : Event(event)
            , Delay(delay)
        {
        }

        TString ToString() const {
            return TStringBuilder() << Event->Type << " " << Event.Get()->Recipient << " " << Event->ToString();
        }
    };

    TVector<TNotification> Notifications;
    TActorId SelfID;

    void Reset(const TActorId& selfId) {
        Notifications.clear();
        SelfID = selfId;
    }

    void Send(THolder<IEventHandle> event) {
        Notifications.emplace_back(event.Release());
    }

    void Send(const TActorId& recipient, IEventBase* ev, ui32 flags = 0, ui64 cookie = 0) {
        Y_ABORT_UNLESS(!!SelfID);
        Notifications.emplace_back(IEventHandle::Create(recipient, SelfID, ev, flags, cookie));
    }

    void Schedule(TDuration duration, IEventBase* ev, ui32 flags = 0, ui64 cookie = 0) {
        Y_ABORT_UNLESS(!!SelfID);
        Notifications.emplace_back(IEventHandle::Create(SelfID, {}, ev, flags, cookie), duration);
    }

    size_t size() const {
        return Notifications.size();
    }

    void Send(const TActorContext&) {
        for (auto& notification : Notifications) {
            if (notification.Delay) {
                TActivationContext::Schedule(notification.Delay, std::move(notification.Event));
            } else {
                TActivationContext::Send(std::move(notification.Event));
            }
        }
        Notifications.clear();
    }

    TStructuredMessage ToStructuredMessage() const {
        return YDB_LOG_CREATE_MESSAGE({"notifications", Notifications});
    }
};

struct TCompleteActions {
    struct TActorAction {
        std::unique_ptr<IActor> Actor;
        std::optional<TStructuredMessage> Description;

        TActorAction(IActor* actor, TStructuredMessage description)
            : Actor(actor)
            , Description(description)
        {
        }

        TActorAction(IActor* actor)
            : Actor(actor)
        {
        }

        TString ToString() const {
            return TypeName(*Actor.get());
        }
    };

    std::vector<TActorAction> Actors;
    std::vector<std::function<void()>> Callbacks;

    void Reset() {
        Actors.clear();
        Callbacks.clear();
    }

    void Register(IActor* actor) {
        Actors.emplace_back(actor);
    }

    void RegisterAndTrack(IActor* actor, TStructuredMessage description) {
        Actors.emplace_back(actor, std::move(description));
    }

    void Callback(std::function<void()> callback) {
        Callbacks.emplace_back(std::move(callback));
    }

    void Run(const TActorContext& ctx, TRequests& requests) {
        for (auto& callback : Callbacks) {
            callback();
        }
        Callbacks.clear();
        for (auto& action : Actors) {
            auto actorId = ctx.Register(action.Actor.release());
            if (action.Description) {
                requests.AddRequest(std::move(*action.Description), actorId);
            }
        }
        Actors.clear();
    }

    TStructuredMessage ToStructuredMessage() const {
        return YDB_LOG_CREATE_MESSAGE({"actors", Actors}, {"callbacksCount", Callbacks.size()});
    }
};

struct TSideEffects : TCompleteNotifications, TCompleteActions {
    void Reset(const TActorId& selfId) {
        TCompleteActions::Reset();
        TCompleteNotifications::Reset(selfId);
    }

    void Complete(const TActorContext& ctx, TRequests& requests) {
        TCompleteActions::Run(ctx, requests);
        TCompleteNotifications::Send(ctx);
    }

    TStructuredMessage ToStructuredMessage() const {
        auto message = TCompleteNotifications::ToStructuredMessage();
        return message.AppendMessage(TCompleteActions::ToStructuredMessage());
    }
};

struct IReassignCallback {
    virtual IEventBase* MakeEvent(ui64 tabletsDone) = 0;

    // Cancellation is opt-in: internal callers must not receive a completion event.
    virtual IEventBase* MakeCancelledEvent(ui64) { return nullptr; }

    virtual ~IReassignCallback() = default;
};

struct IMoveDataCallback {
    virtual IEventBase* MakeEvent(bool success, ui64 tabletsDone) = 0;

    // Cancellation is opt-in: internal callers must not receive a completion event.
    virtual IEventBase* MakeCancelledEvent(ui64) { return nullptr; }

    virtual ~IMoveDataCallback() = default;
};

TResourceNormalizedValues NormalizeRawValues(const TResourceRawValues& values, const TResourceRawValues& maximum);
NMetrics::EResource GetDominantResourceType(const TResourceRawValues& values, const TResourceRawValues& maximum);
NMetrics::EResource GetDominantResourceType(const TResourceNormalizedValues& normValues);

// We calculate resource standard deviation to eliminate pointless tablet moves
// Because counter is by default normalized by 1 000 000, a single tablet move
// might have a very small effect on overall deviation. We must not let numerical
// error be larger than the effect, so we use a more stable algorithm for computing the sum:
// https://en.wikipedia.org/wiki/Kahan_summation_algorithm
template<std::ranges::range TRange>
std::ranges::range_value_t<TRange> StableSum(const TRange& values) {
    using TValue = std::ranges::range_value_t<TRange>;
    TValue sum{};
    TValue correction{};
    for (const auto& x : values) {
        TValue y = x - correction;
        TValue tmp = sum + y;
        correction = (tmp - sum) - y;
        sum = tmp;
    }
    return sum;
}

template <typename... ResourceTypes>
inline std::tuple<ResourceTypes...> GetStDev(const TVector<std::tuple<ResourceTypes...>>& values) {
    std::tuple<ResourceTypes...> sum;
    if (values.empty())
        return sum;
    sum = StableSum(values);
    auto mean = sum / values.size();
    auto quadraticDev = [&] (const std::tuple<ResourceTypes...>& value) {
        auto diff = value - mean;
        return diff * diff;
    };
    sum = StableSum(values | std::views::transform(quadraticDev));
    auto div = sum / values.size();
    auto st_dev = sqrt(div);
    return tuple_cast<ResourceTypes...>::cast(st_dev);
}

// calls callback for the items of a TSimpleRingBuffer starting from the newest one, at most maxCount of them
template <typename TBuffer, typename TCallback>
static void ForEachNewestFirst(const TBuffer& buffer, size_t maxCount, TCallback&& callback) {
    size_t count = 0;
    for (size_t i = buffer.TotalSize(); i > buffer.FirstIndex() && count < maxCount; --i, ++count) {
        callback(buffer[i - 1]);
    }
}

extern const std::unordered_map<TTabletTypes::EType, TString> TABLET_TYPE_SHORT_NAMES;

extern const std::unordered_map<TString, TTabletTypes::EType> TABLET_TYPE_BY_SHORT_NAME;

class THive;

class THiveDrain;

struct THiveSharedSettings {
    NKikimrConfig::THiveConfig CurrentConfig;

    NKikimrConfig::THiveConfig::EHiveStorageBalanceStrategy GetStorageBalanceStrategy() const {
        return CurrentConfig.GetStorageBalanceStrategy();
    }

    NKikimrConfig::THiveConfig::EHiveStorageSelectStrategy GetStorageSelectStrategy() const {
        return CurrentConfig.GetStorageSelectStrategy();
    }

    NKikimrConfig::THiveConfig::EHiveTabletBalanceStrategy GetTabletBalanceStrategy() const {
        return CurrentConfig.GetTabletBalanceStrategy();
    }

    NKikimrConfig::THiveConfig::EHiveNodeBalanceStrategy GetNodeBalanceStrategy() const {
        return CurrentConfig.GetNodeBalanceStrategy();
    }

    NKikimrConfig::THiveConfig::EHiveNodeSelectStrategy GetNodeSelectStrategy() const {
        return CurrentConfig.GetNodeSelectStrategy();
    }

    double GetStorageOvercommit() const {
        return CurrentConfig.GetStorageOvercommit();
    }

    bool GetStorageSafeMode() const {
        return CurrentConfig.GetStorageSafeMode();
    }

    TDuration GetStoragePoolFreshPeriod() const {
        return TDuration::MilliSeconds(CurrentConfig.GetStoragePoolFreshPeriod());
    }

    double GetMinGroupUsageToBalance() const {
        return CurrentConfig.GetMinGroupUsageToBalance();
    }
};

using TDrainTarget = std::variant<TNodeId, TBridgePileId>;

enum class ENodeOverloadPolicy {
    RespectMoveThreshold,
    AllowAsFallback,
};

struct TDrainSettings {
    bool Persist = true;
    NKikimrHive::EDrainDownPolicy DownPolicy = NKikimrHive::EDrainDownPolicy::DRAIN_POLICY_KEEP_DOWN_UNTIL_RESTART;
    ui32 DrainInFlight = 0;
    bool Forward = true;
    ENodeOverloadPolicy OverloadPolicy = ENodeOverloadPolicy::RespectMoveThreshold;
};

struct TNodeFilter {
    TVector<TSubDomainKey> AllowedDomains;
    TVector<TNodeId> AllowedNodes;
    NKikimrHive::TDataCentersGroup AllowedDataCenters;
    TSubDomainKey ObjectDomain;
    TTabletTypes::EType TabletType = TTabletTypes::TypeInvalid;
    bool MustBePrimaryPile = true;
    TBridgePileId BackupPileId;
    ui64 BackupPileAddedGeneration = 0;

    const THive* Hive;

    explicit TNodeFilter(const THive& hive);

    TArrayRef<const TSubDomainKey> GetEffectiveAllowedDomains() const;

    bool IsAllowedDataCenter(TDataCenterId dc) const;

    bool IsAllowedPile(TBridgePileId pile) const;
};

struct TBalancerSettings {
    EBalancerType Type = EBalancerType::Manual;
    int MaxMovements = 0;
    bool RecheckOnFinish = false;
    ui64 MaxInFlight = 1;
    const std::vector<TNodeId> FilterNodeIds = {};
    EResourceToBalance ResourceToBalance = EResourceToBalance::ComputeResources;
    std::optional<TFullObjectId> FilterObjectId;
    // When set, the balancer moves tablets to even out usage of this named resource
    // (FilterNodeIds are the source nodes), ResourceToBalance is ignored
    TString NamedResource;
    // When set, tablets are moved only to the nodes matching it, in addition to their own filters
    std::optional<TNodeFilter> TargetNodeFilter;
    // why this balancer was started, for the log: a short constant kind and the numbers behind the decision
    TString Trigger = "manual";
    TString TriggerDetails;
};

// Why a balancer that would have been started was not, see THive::LogBalancerNotStarted
enum class EBalancerSuppressReason {
    PreviousRunNoMovements, // the same balancer type ran last and found nothing to move
    AnotherBalancerRunning,
    SubActorActivity,       // drain, fill or another sub-actor is working
};

TString EBalancerSuppressReasonName(EBalancerSuppressReason value);

// What one balancer run looked at and why it did or did not move tablets
struct TBalancerRunStats {
    // Per-tablet outcomes. The balancer walks the nodes again after every move, so Raw sums all passes:
    // a tablet seen in three passes is counted three times. Unique counts a tablet at most once per counter,
    // see THiveBalancer::CountTablet.
    struct TTabletCounters {
        ui64 TabletsOnNodes = 0;        // running tablets on the considered nodes
        ui64 TabletsEligible = 0;       // of them, candidates for a move
        ui64 SkippedPolicy = 0;         // balancer policy forbids or the tablet type is in the ignore list
        ui64 SkippedDataCenterBalance = 0; // tablet is excluded from data center balancing
        ui64 SkippedCooldown = 0;       // moved by the balancer recently
        ui64 SkippedNoMetric = 0;       // no metric of the balanced resource
        ui64 SkippedPinned = 0;         // the tablet is the reason of its node's load
        ui64 SkippedObjectFilter = 0;   // not the object being spread
        ui64 TabletsExamined = 0;       // eligible tablets for which a target node was searched
        ui64 RejectedNoNode = 0;        // no node could run the tablet
        ui64 RejectedNotEnoughResources = 0;
        ui64 RejectedTooManyStarting = 0;
        ui64 RejectedSameNode = 0;      // the best node is the current one
        ui64 RejectedNotExpedient = 0;  // a move would not improve the balance
    };

    // bit positions in TTabletInfo::BalancerRunCounted, one per TTabletCounters field
    enum class ETabletCounter : ui8 {
        TabletsOnNodes,
        TabletsEligible,
        SkippedPolicy,
        SkippedDataCenterBalance,
        SkippedCooldown,
        SkippedNoMetric,
        SkippedPinned,
        SkippedObjectFilter,
        TabletsExamined,
        RejectedNoNode,
        RejectedNotEnoughResources,
        RejectedTooManyStarting,
        RejectedSameNode,
        RejectedNotExpedient,
    };

    TInstant StartTime;
    TInstant EndTime;
    ui64 Passes = 0;
    ui64 NodesConsidered = 0;       // summed over all passes
    TTabletCounters Raw;
    TTabletCounters Unique;
    ui64 Movements = 0;
    TString EndReason;              // what ended the run: max movements, all tablets examined, timeout, stop
};

struct TStorageBalancerSettings {
    ui64 NumReassigns;
    ui64 MaxInFlight = 1;
    TString StoragePool;
};

struct TBalancerStats {
    ui64 TotalRuns = 0;
    ui64 TotalMovements = 0;
    bool IsRunningNow = false;
    ui64 CurrentMovements = 0;
    ui64 CurrentMaxMovements = 0;
    TInstant LastRunTimestamp;
    ui64 LastRunMovements = 0;
    TBalancerRunStats LastRun;
};

struct TFollowerUpdates {
    enum class EAction {
        Create,
        Update,
        Delete,
    };

    struct TUpdate {
        EAction Action;
        TFullTabletId TabletId;
        TFollowerGroupId GroupId;
        TDataCenterId DataCenter;
    };

    std::deque<TUpdate> Updates;

    bool Empty() const {
        return Updates.empty();
    }

    void Create(TFullTabletId leaderTablet, TFollowerGroupId group, TDataCenterId dc) {
        Updates.emplace_back(EAction::Create, leaderTablet, group, dc);
    }

    void Update(TFullTabletId tablet, TDataCenterId dc) {
        Updates.emplace_back(EAction::Update, tablet, 0, dc);
    }

    void Delete(TFullTabletId tablet, TFollowerGroupId group, TDataCenterId dc) {
        Updates.emplace_back(EAction::Delete, tablet, group, dc);
    }

    TUpdate Pop() {
        TUpdate update = Updates.front();
        Updates.pop_front();
        return update;
    }
};

// same as NKikimrTabletBase::TMetrics, except not a protobuf - for lighter operations
struct TMetrics {
    ui64 CPU = 0;
    ui64 Memory = 0;
    ui64 Network = 0;
    ui64 Counter = 0;
    ui64 Storage = 0;
    TVector<NKikimrTabletBase::TThroughputRecord> GroupReadThroughput;
    TVector<NKikimrTabletBase::TThroughputRecord> GroupWriteThroughput;
    ui64 ReadThroughput = 0;
    ui64 WriteThroughput = 0;
    TVector<NKikimrTabletBase::TIopsRecord> GroupReadIops;
    TVector<NKikimrTabletBase::TIopsRecord> GroupWriteIops;
    ui64 ReadIops = 0;
    ui64 WriteIops = 0;
    TNamedResourceValues NamedResources;

    TMetrics& operator+=(const TMetrics& other);

    void ToProto(NKikimrTabletBase::TMetrics* proto) const;
};

struct TReassignOperation {
    TTabletId TabletId;
    TVector<ui32> TabletChannels;
    TVector<ui32> ForcedGroups;
    bool Async;
    ui32 SourceGroupId = 0;
    TString SourceStoragePool;

    // Returns false when no queued channel still matches the source selector.
    bool FilterChannels(const TTabletStorageInfo& storage);

    TReassignOperation(TTabletId tablet,
                       const TVector<ui32>& channels = {},
                       const TVector<ui32>& groups = {},
                       bool async = false)
        : TabletId(tablet)
        , TabletChannels(channels)
        , ForcedGroups(groups)
        , Async(async)
    {}

    auto* ToEvent() const {
        return new TEvHive::TEvReassignTablet(TabletId, TabletChannels, ForcedGroups, Async);
    }

    auto ToRecord() const {
        TEvHive::TEvReassignTablet event(TabletId, TabletChannels, ForcedGroups, Async);
        return std::move(event.Record);
    }
};

TFullTabletId ToFullTabletId(TTabletId tabletId);

} // NHive
} // NKikimr
