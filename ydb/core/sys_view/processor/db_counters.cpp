#include "processor_impl.h"

#include <ydb/core/sys_view/service/db_counters_codec.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/grpc_services/counters/counters.h>
#include <ydb/core/grpc_services/counters/proxy_counters.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/tablet/detailed_metrics/memory_tags.h>
#include <ydb/core/tablet/labeled_db_counters.h>
#include <ydb/core/tablet/labeled_counters_merger.h>
#include <ydb/core/tablet_flat/flat_executor_counters.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::SYSTEM_VIEWS

namespace NKikimr {
namespace NSysView {

struct TAggregateIncrementalSum {
    static void Apply(NKikimrSysView::TDbCounters* dst, const NKikimrSysView::TDbCounters& src) {
        TAggregateCumulative<false>::Apply(dst, src);
    }
};

struct TAggregateIncrementalMax {
    static void Apply(NKikimrSysView::TDbCounters* /*dst*/, const NKikimrSysView::TDbCounters& /*src*/) {
    }
};

struct TAggregateStatefulSum {
    static void Apply(NKikimrSysView::TDbCounters* dst, const NKikimrSysView::TDbCounters& src) {
        TAggregateSimple<false>::Apply(dst, src);
    }
};

struct TAggregateStatefulMax {
    static void Apply(NKikimrSysView::TDbCounters* dst, const NKikimrSysView::TDbCounters& src) {
        TAggregateSimple<true>::Apply(dst, src);
        TAggregateCumulative<true>::Apply(dst, src);
    }
};

static void SwapSimpleCounters(NKikimrSysView::TDbCounters* dst, NKikimrSysView::TDbCounters& src) {
    dst->MutableSimple()->Swap(src.MutableSimple());
};

static void SwapMaxCounters(NKikimrSysView::TDbCounters* dst, NKikimrSysView::TDbCounters& src) {
    SwapSimpleCounters(dst, src);
    dst->MutableCumulative()->Swap(src.MutableCumulative());
    dst->SetCumulativeCount(src.GetCumulativeCount());
};

static void SwapLabeledCounters(NKikimrLabeledCounters::TTabletLabeledCounters* dst, NKikimrLabeledCounters::TTabletLabeledCounters& src) {
    dst->MutableLabeledCounter()->Swap(src.MutableLabeledCounter());
};

static void ResetLabeledCounters(NKikimrLabeledCounters::TTabletLabeledCounters* dst) {
    auto labeledSize = dst->LabeledCounterSize();
    auto* to = dst->MutableLabeledCounter();
    for (size_t i = 0; i < labeledSize; ++i) {
        auto& counter = (*to)[i];
        TLabeledCounterOptions::ECounterType type(counter.GetType());
        TLabeledCounterOptions::EAggregateFunc aggrFunc(counter.GetAggregateFunc());
        const bool switchResetValue = (type == TLabeledCounterOptions::CT_TIMELAG);
        switch (aggrFunc) {
            case TLabeledCounterOptions::EAF_MIN:
                if (switchResetValue) {
                    counter.SetValue(0);
                } else {
                    counter.SetValue(std::numeric_limits<ui64>::max());
                }
                break;
            case TLabeledCounterOptions::EAF_MAX:
                if (switchResetValue) {
                    counter.SetValue(std::numeric_limits<ui64>::max());
                } else {
                    counter.SetValue(0);
                }
                break;
            case TLabeledCounterOptions::EAF_SUM:
                counter.SetValue(0);
                break;
            default:
                Y_ABORT("bad aggrFunc value");
        }
    }
}

template <typename TAggrSum, typename TAggrMax>
static void AggregateCounters(NKikimr::NSysView::TDbServiceCounters* dst,
    const NKikimrSysView::TDbServiceCounters& src)
{
    if (src.HasMain()) {
        TAggrSum::Apply(dst->Proto().MutableMain(), src.GetMain());
    }

    for (const auto& srcTablet : src.GetTabletCounters()) {
        auto* dstTablet = dst->FindOrAddTabletCounters(srcTablet.GetType());
        TAggrSum::Apply(dstTablet->MutableExecutorCounters(), srcTablet.GetExecutorCounters());
        TAggrSum::Apply(dstTablet->MutableAppCounters(), srcTablet.GetAppCounters());
        TAggrMax::Apply(dstTablet->MutableMaxExecutorCounters(), srcTablet.GetMaxExecutorCounters());
        TAggrMax::Apply(dstTablet->MutableMaxAppCounters(), srcTablet.GetMaxAppCounters());
    }

    for (const auto& srcReq : src.GetGRpcCounters()) {
        auto* dstReq = dst->FindOrAddGRpcCounters(srcReq.GetGRpcService(), srcReq.GetGRpcRequest());
        TAggrSum::Apply(dstReq->MutableRequestCounters(), srcReq.GetRequestCounters());
    }

    if (src.HasGRpcProxyCounters()) {
        TAggrSum::Apply(dst->Proto().MutableGRpcProxyCounters()->MutableRequestCounters(),
            src.GetGRpcProxyCounters().GetRequestCounters());
    }

    for (const auto& srcReq : src.GetLabeledCounters()) {
        auto* dstReq = dst->FindOrAddLabeledCounters(srcReq.GetAggregatedPerTablets().GetGroup());
        if (dstReq->GetAggregatedPerTablets().GetLabeledCounter().size() <
            srcReq.GetAggregatedPerTablets().GetLabeledCounter().size()) {
            const ui32 n = srcReq.GetAggregatedPerTablets().GetLabeledCounter().size() -
                    dstReq->GetAggregatedPerTablets().GetLabeledCounter().size();
            for (ui32 i = 0; i < n; ++i) {
                dstReq->MutableAggregatedPerTablets()->AddLabeledCounter();
            }
        }

        for (int i = 0; i < srcReq.GetAggregatedPerTablets().GetLabeledCounter().size(); ++i) {
            const auto& srcCounter = srcReq.GetAggregatedPerTablets().GetLabeledCounter(i);
            auto* trgCounter = dstReq->MutableAggregatedPerTablets()->MutableLabeledCounter(i);
            NKikimr::TMerger::MergeOne(srcCounter, *trgCounter);
        }
    }
}

static void AggregateIncrementalCounters(NKikimr::NSysView::TDbServiceCounters* dst,
    const NKikimrSysView::TDbServiceCounters& src)
{
    AggregateCounters<TAggregateIncrementalSum, TAggregateIncrementalMax>(dst, src);
}

static void AggregateStatefulCounters(NKikimr::NSysView::TDbServiceCounters* dst,
    const NKikimrSysView::TDbServiceCounters& src)
{
    AggregateCounters<TAggregateStatefulSum, TAggregateStatefulMax>(dst, src);
}

static void SwapStatefulCounters(NKikimr::NSysView::TDbServiceCounters* dst,
    NKikimrSysView::TDbServiceCounters& src)
{
    if (src.HasMain()) {
        SwapSimpleCounters(dst->Proto().MutableMain(), *src.MutableMain());
    }

    for (auto& srcTablet : *src.MutableTabletCounters()) {
        auto* dstTablet = dst->FindOrAddTabletCounters(srcTablet.GetType());
        SwapSimpleCounters(dstTablet->MutableExecutorCounters(), *srcTablet.MutableExecutorCounters());
        SwapSimpleCounters(dstTablet->MutableAppCounters(), *srcTablet.MutableAppCounters());
        SwapMaxCounters(dstTablet->MutableMaxExecutorCounters(), *srcTablet.MutableMaxExecutorCounters());
        SwapMaxCounters(dstTablet->MutableMaxAppCounters(), *srcTablet.MutableMaxAppCounters());
    }

    for (auto& srcReq : *src.MutableGRpcCounters()) {
        auto* dstReq = dst->FindOrAddGRpcCounters(srcReq.GetGRpcService(), srcReq.GetGRpcRequest());
        SwapSimpleCounters(dstReq->MutableRequestCounters(), *srcReq.MutableRequestCounters());
    }

    for (auto& srcReq : *src.MutableLabeledCounters()) {
        auto* dstReq = dst->FindOrAddLabeledCounters(srcReq.GetAggregatedPerTablets().GetGroup());
        SwapLabeledCounters(dstReq->MutableAggregatedPerTablets(), *srcReq.MutableAggregatedPerTablets());
    }
}

static void ResetStatefulCounters(NKikimrSysView::TDbServiceCounters* dst) {
    if (dst->HasMain()) {
        ResetSimpleCounters(dst->MutableMain());
    }
    for (auto& dstTablet : *dst->MutableTabletCounters()) {
        ResetSimpleCounters(dstTablet.MutableExecutorCounters());
        ResetSimpleCounters(dstTablet.MutableAppCounters());
        ResetMaxCounters(dstTablet.MutableMaxExecutorCounters());
        ResetMaxCounters(dstTablet.MutableMaxAppCounters());
    }
    for (auto& dstReq : *dst->MutableGRpcCounters()) {
        ResetSimpleCounters(dstReq.MutableRequestCounters());
    }
    for (auto& dstReq : *dst->MutableLabeledCounters()) {
        ResetLabeledCounters(dstReq.MutableAggregatedPerTablets());
    }
}

void TSysViewProcessor::SendNavigate() {
    if (!Database) {
        ScheduleSendNavigate();
        return;
    }

    using TNavigate = NSchemeCache::TSchemeCacheNavigate;
    auto request = MakeHolder<TNavigate>();
    request->DatabaseName = Database;
    request->ResultSet.push_back({});

    auto& entry = request->ResultSet.back();
    entry.Path = SplitPath(Database);
    entry.Operation = TNavigate::EOp::OpPath;
    entry.RequestType = TNavigate::TEntry::ERequestType::ByPath;
    entry.RedirectRequired = false;

    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
}

TIntrusivePtr<IDbCounters> TSysViewProcessor::CreateCountersForService(
    NKikimrSysView::EDbCountersService service)
{
    TIntrusivePtr<IDbCounters> result;
    switch (service) {
    case NKikimrSysView::KQP: {
        auto group = InternalGroups["kqp_serverless"];
        Y_ABORT_UNLESS(group);
        result = MakeIntrusive<NKqp::TKqpDbCounters>(ExternalGroup, group);
        break;
    }
    case NKikimrSysView::TABLETS: {
        auto group = InternalGroups["tablets_serverless"];
        Y_ABORT_UNLESS(group);
        THolder<TTabletCountersBase> executorCounters(new NTabletFlatExecutor::TExecutorCounters);
        result = CreateTabletDbCounters(ExternalGroup, group, std::move(executorCounters), FollowerTabletsGroup);
        break;
    }
    case NKikimrSysView::TABLETS_FOLLOWERS: {
        THolder<TTabletCountersBase> executorCounters(new NTabletFlatExecutor::TExecutorCounters);
        result = CreateTabletDbCounters(nullptr, FollowerTabletsGroup, std::move(executorCounters));
        break;
    }
    case NKikimrSysView::GRPC: {
        auto group = InternalGroups["grpc_serverless"];
        Y_ABORT_UNLESS(group);
        result = NGRpcService::CreateGRpcDbCounters(ExternalGroup, group);
        break;
    }
    case NKikimrSysView::GRPC_PROXY: {
        auto group = InternalGroups["grpc_serverless"];
        Y_ABORT_UNLESS(group);
        result = NGRpcService::CreateGRpcProxyDbCounters(ExternalGroup, group);
        break;
    }
    case NKikimrSysView::LABELED: {
        result = NKikimr::CreateLabeledDbCounters(LabeledGroup);
        break;
    }
    default:
        break;
    }

    if (result) {
        Counters[service] = result;
    }
    return result;
}

void TSysViewProcessor::AttachExternalCounters() {
    // The navigate result handler runs whenever either EnableDbCounters or
    // EnableDataShardDetailedMetrics is set, so the gate has to live here.
    if (!Database || !AppData()->FeatureFlags.GetEnableDbCounters()) {
        return;
    }

    GetServiceCounters(AppData()->Counters, "ydb_serverless", false)
        ->GetSubgroup("database", Database)
        ->GetSubgroup("cloud_id", CloudId)
        ->GetSubgroup("folder_id", FolderId)
        ->GetSubgroup("database_id", DatabaseId)
        ->RegisterSubgroup("host", "", ExternalGroup);

    GetServiceCounters(AppData()->Counters, "labeled_serverless", false)
        ->GetSubgroup("database", Database)
        ->GetSubgroup("cloud_id", CloudId)
        ->GetSubgroup("folder_id", FolderId)
        ->GetSubgroup("database_id", DatabaseId)
        ->RegisterSubgroup("host", "", LabeledGroup);
}

void TSysViewProcessor::AttachInternalCounters() {
    if (!Database || !AppData()->FeatureFlags.GetEnableDbCounters()) {
        return;
    }

    for (const auto& [name, group] : InternalGroups) {
        GetServiceCounters(AppData()->Counters, name, false)
            ->GetSubgroup("database", Database)
            ->RegisterSubgroup("host", "", group);
    }
}

void TSysViewProcessor::DetachExternalCounters() {
    if (!Database || !AppData()->FeatureFlags.GetEnableDbCounters()) {
        return;
    }

    GetServiceCounters(AppData()->Counters, "ydb_serverless", false)
        ->RemoveSubgroup("database", Database);

    GetServiceCounters(AppData()->Counters, "labeled_serverless", false)
        ->RemoveSubgroup("database", Database);
}

void TSysViewProcessor::DetachInternalCounters() {
    if (!Database || !AppData()->FeatureFlags.GetEnableDbCounters()) {
        return;
    }

    for (const auto& [name, group] : InternalGroups) {
        GetServiceCounters(AppData()->Counters, name, false)
            ->RemoveSubgroup("database", Database);
    }
}

void TSysViewProcessor::AttachDetailedCounters() {
    if (!Database || !AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics()) {
        return;
    }

    NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::ProcessorMemoryTag());
    const auto chain = MakeDetailedCountersChain();
    auto group = GetServiceCounters(AppData()->Counters, "ydb_detailed", false);
    for (size_t i = 0; i + 1 < chain.size(); ++i) {
        group = group->GetSubgroup(chain[i].first, chain[i].second);
    }
    group->RegisterSubgroup(chain.back().first, chain.back().second, DetailedGroup);
    if (DetailedAggregator) {
        // The budget counts the new prefix labels at once, not on the next tick
        SetDetailedOutputLimit();
    }
}

void TSysViewProcessor::DetachDetailedCounters() {
    if (!Database || !AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics()) {
        return;
    }

    NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::ProcessorMemoryTag());
    GetServiceCounters(AppData()->Counters, "ydb_detailed", false)
        ->RemoveSubgroupChain(MakeDetailedCountersChain());
}

NDetailedMetrics::TSubgroupPath TSysViewProcessor::MakeDetailedCountersChain() const {
    NDetailedMetrics::TSubgroupPath chain{{"host", ""}};
    if (MonitoringProjectId) {
        chain.emplace_back("monitoring_project_id", MonitoringProjectId);
    }
    chain.emplace_back("database", Database);
    return chain;
}

void TSysViewProcessor::SetDetailedOutputLimit() {
    DetailedAggregator->SetOutputLimit(DetailedMetricsMaxNodeOutputBytes, MakeDetailedCountersChain());
}

TProcessorDatabaseMetricsAggregator* TSysViewProcessor::GetDetailedAggregator() {
    // The same two conditions AttachDetailedCounters() checks: with the flag off there
    // is nothing to publish into, and without a database the target group is not scoped
    // yet. Gating here rather than at the call site keeps every caller honest - the
    // request handler runs whenever EITHER flag is on, so an ungated aggregator would
    // be built and fed on a plain db counters deployment.
    if (!DetailedAggregator && Database && AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics()) {
        NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::ProcessorMemoryTag());
        // One budget per scrape endpoint: the node's ydb_detailed group
        DetailedAggregator = CreateProcessorDatabaseMetricsAggregator(DetailedGroup, Database,
            GetServiceCounters(AppData()->Counters, "ydb_detailed", false));
        SetDetailedOutputLimit();
    }
    return DetailedAggregator.Get();
}

void TSysViewProcessor::Handle(TEvSysView::TEvSendDbCountersRequest::TPtr& ev) {
    if (!AppData()->FeatureFlags.GetEnableDbCounters() && !AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics()) {
        return;
    }

    auto& record = ev->Get()->Record;
    auto nodeId = record.GetNodeId();

    auto& state = NodeCountersStates[nodeId];
    state.FreshCount = 0;

    if (state.Generation == record.GetGeneration()) {
        YDB_LOG_DEBUG("Handle TEvSysView::TEvSendDbCountersRequest: duplicate generation, sending ack",
            {"tabletId", TabletID()},
            {"nodeId", nodeId},
            {"generation", record.GetGeneration()});

        auto response = MakeHolder<TEvSysView::TEvSendDbCountersResponse>();
        response->Record.SetDatabase(Database);
        response->Record.SetGeneration(state.Generation);
        Send(ev->Sender, std::move(response));
        return;
    }

    state.Generation = record.GetGeneration();

    std::unordered_set<NKikimrSysView::EDbCountersService> incomingServicesSet;

    // Followers ride their own field, see sys_view.proto
    for (auto& serviceCounters : *record.MutableFollowerServiceCounters()) {
        if (serviceCounters.HasService()) { // an enum value this processor lacks would read as KQP
            record.MutableServiceCounters()->Add(std::move(serviceCounters));
        }
    }

    for (auto& serviceCounters : *record.MutableServiceCounters()) {
        auto service = serviceCounters.GetService();
        incomingServicesSet.insert(service);

        auto& simpleState = state.Simple[service];
        simpleState.Clear();
        SwapStatefulCounters(&simpleState, *serviceCounters.MutableCounters());

        auto& aggrState = AggregatedCountersState[service];
        AggregateIncrementalCounters(&aggrState, serviceCounters.GetCounters());
    }

    for (auto it = state.Simple.begin(); it != state.Simple.end(); ) {
        if (incomingServicesSet.find(it->first) == incomingServicesSet.end()) {
            it = state.Simple.erase(it);
        } else {
            ++it;
        }
    }

    if (auto* aggregator = GetDetailedAggregator()) {
        bool hasLeaderRole = false;
        bool hasFollowerRole = false;
        for (const auto& roleCounters : record.GetDetailedCounters()) {
            const auto service = roleCounters.GetService();
            // The aggregator keys a node's contributions by {nodeId, isFollowerRole} and
            // replaces that set wholesale, so at most one entry per role may arrive. Only
            // TABLETS and TABLETS_FOLLOWERS register detailed counters today
            // (ydb/core/tablet/tablet_counters_aggregator.cpp), and the sender keys them by
            // service, so each role appears at most once. A new service on this channel has
            // to update this assert in the same change.
            Y_ABORT_UNLESS(service == NKikimrSysView::TABLETS || service == NKikimrSysView::TABLETS_FOLLOWERS,
                "unexpected detailed counters service %d from node %" PRIu64,
                static_cast<int>(service), static_cast<ui64>(nodeId));
            const bool isFollower = service == NKikimrSysView::TABLETS_FOLLOWERS;
            if (isFollower) {
                hasFollowerRole = true;
            } else {
                hasLeaderRole = true;
            }
            aggregator->ApplyFromNode(nodeId, isFollower, roleCounters.GetTables());
        }
        // An empty table list for a role the node stayed silent about retires whatever it
        // last reported for that role.
        if (!hasLeaderRole) {
            aggregator->ApplyFromNode(nodeId, /* isFollowerRole = */ false, {});
        }
        if (!hasFollowerRole) {
            aggregator->ApplyFromNode(nodeId, /* isFollowerRole = */ true, {});
        }
    }

    YDB_LOG_DEBUG("Handle TEvSysView::TEvSendDbCountersRequest: applying counters from node",
        {"tabletId", TabletID()},
        {"nodeId", nodeId},
        {"generation", state.Generation},
        {"serviceCount", incomingServicesSet.size()},
        {"detailedRoleCount", record.DetailedCountersSize()},
        {"recordByteSize", record.ByteSize()});

    auto response = MakeHolder<TEvSysView::TEvSendDbCountersResponse>();
    response->Record.SetDatabase(Database);
    response->Record.SetGeneration(state.Generation);
    Send(ev->Sender, std::move(response));
}

void TSysViewProcessor::Handle(TEvSysView::TEvSendDbLabeledCountersRequest::TPtr& ev) {
    if (!AppData()->FeatureFlags.GetEnableDbCounters()) {
        return;
    }

    auto& record = ev->Get()->Record;
    auto nodeId = record.GetNodeId();

    auto& state = NodeLabeledCountersStates[nodeId];
    state.FreshCount = 0;

    if (state.Generation == record.GetGeneration()) {
        YDB_LOG_DEBUG("Handle TEvSysView::TEvSendDbLabeledCountersRequest: duplicate generation, sending ack",
            {"tabletId", TabletID()},
            {"nodeId", nodeId},
            {"generation", record.GetGeneration()});

        auto response = MakeHolder<TEvSysView::TEvSendDbLabeledCountersResponse>();
        response->Record.SetDatabase(Database);
        response->Record.SetGeneration(state.Generation);
        Send(ev->Sender, std::move(response));
        return;
    }

    state.Generation = record.GetGeneration();

    std::unordered_set<NKikimrSysView::EDbCountersService> incomingServicesSet;

    for (auto& serviceCounters : *record.MutableServiceCounters()) {
        const auto service = serviceCounters.GetService();
        incomingServicesSet.insert(service);

        auto& simpleState = state.Simple[service];
        simpleState.Clear();
        SwapStatefulCounters(&simpleState, *serviceCounters.MutableCounters());
    }

    for (auto it = state.Simple.begin(); it != state.Simple.end(); ) {
        if (incomingServicesSet.find(it->first) == incomingServicesSet.end()) {
            it = state.Simple.erase(it);
        } else {
            ++it;
        }
    }

    auto& currentGroups = NodeLabeledGroups[nodeId];
    TLabeledGroups previousGroups;
    previousGroups.swap(currentGroups);
    for (const auto& [service, counters] : state.Simple) {
        for (const auto& group : counters.Proto().GetLabeledCounters()) {
            currentGroups[service].insert(group.GetAggregatedPerTablets().GetGroup());
        }
    }

    for (auto& [service, removedGroups] : previousGroups) {
        if (const auto current = currentGroups.find(service); current != currentGroups.end()) {
            for (const auto& group : current->second) {
                removedGroups.erase(group);
            }
        }
        if (removedGroups.empty()) {
            continue;
        }
        for (const auto& [otherNode, otherGroups] : NodeLabeledGroups) {
            if (otherNode == nodeId) {
                continue;
            }
            if (const auto other = otherGroups.find(service); other != otherGroups.end()) {
                for (auto it = removedGroups.begin(); it != removedGroups.end();) {
                    if (other->second.contains(*it)) {
                        removedGroups.erase(it++);
                    } else {
                        ++it;
                    }
                }
            }
        }
        if (!removedGroups.empty()) {
            if (auto aggregated = AggregatedLabeledState.find(service); aggregated != AggregatedLabeledState.end()) {
                aggregated->second.RemoveLabeledCounters(removedGroups);
            }
        }
    }
    if (currentGroups.empty()) {
        NodeLabeledGroups.erase(nodeId);
    }

    YDB_LOG_DEBUG("Handle TEvSysView::TEvSendDbLabeledCountersRequest: applying labeled counters from node",
        {"tabletId", TabletID()},
        {"nodeId", nodeId},
        {"generation", state.Generation},
        {"recordByteSize", record.ByteSize()});

    auto response = MakeHolder<TEvSysView::TEvSendDbLabeledCountersResponse>();
    response->Record.SetDatabase(Database);
    response->Record.SetGeneration(state.Generation);
    Send(ev->Sender, std::move(response));
}

void TSysViewProcessor::Handle(TEvPrivate::TEvApplyCounters::TPtr&) {
    for (auto& [_, counters] : AggregatedCountersState) {
        ResetStatefulCounters(&counters.Proto());
    }

    for (auto it = NodeCountersStates.begin(); it != NodeCountersStates.end(); ) {
        auto& state = it->second;
        if (state.FreshCount > 1) {
            if (auto* aggregator = DetailedAggregator.Get()) {
                aggregator->DropNode(it->first);
            }
            it = NodeCountersStates.erase(it);
            continue;
        }
        ++state.FreshCount;
        for (const auto& [service, counters] : state.Simple) {
            AggregateStatefulCounters(&AggregatedCountersState[service], counters.Proto());
        }
        ++it;
    }
    auto apply = [this](auto service, auto& aggrCounters) {
        TIntrusivePtr<IDbCounters> counters;
        if (auto it = Counters.find(service); it != Counters.end()) {
            counters = it->second;
        } else {
            counters = CreateCountersForService(service);
        }
        if (counters) {
            counters->FromProto(aggrCounters);
        }
    };
    // TABLETS maps the follower group into ydb_serverless, so the followers go first
    if (auto it = AggregatedCountersState.find(NKikimrSysView::TABLETS_FOLLOWERS); it != AggregatedCountersState.end()) {
        apply(it->first, it->second);
    }
    for (auto& [service, aggrCounters] : AggregatedCountersState) {
        if (service != NKikimrSysView::TABLETS_FOLLOWERS) {
            apply(service, aggrCounters);
        }
    }

    if (auto* aggregator = DetailedAggregator.Get()) {
        // Picks up ICB changes
        SetDetailedOutputLimit();
        aggregator->RecalculateAllCounters();
    }

    YDB_LOG_DEBUG("Handle TEvPrivate::TEvApplyCounters: applying aggregated counters",
        {"tabletId", TabletID()},
        {"serviceCount", AggregatedCountersState.size()});

    ScheduleApplyCounters();
}

void TSysViewProcessor::Handle(TEvPrivate::TEvApplyLabeledCounters::TPtr&) {
    for (auto& [_, counters] : AggregatedLabeledState) {
        ResetStatefulCounters(&counters.Proto());
    }

    for (auto it = NodeLabeledCountersStates.begin(); it != NodeLabeledCountersStates.end(); ) {
        auto& state = it->second;
        if (state.FreshCount > 1) {
            it = NodeLabeledCountersStates.erase(it);
            continue;
        }
        ++state.FreshCount;
        for (const auto& [service, counters] : state.Simple) {
            AggregateStatefulCounters(&AggregatedLabeledState[service], counters.Proto());
        }
        ++it;
    }

    for (auto& [service, aggrCounters] : AggregatedLabeledState) {
        TIntrusivePtr<IDbCounters> counters;
        if (auto it = Counters.find(service); it != Counters.end()) {
            counters = it->second;
        } else {
            counters = CreateCountersForService(service);
        }
        if (!counters) {
            continue;
        }
        counters->FromProto(aggrCounters);
    }

    YDB_LOG_DEBUG("Handle TEvPrivate::TEvApplyLabeledCounters: applying aggregated labeled counters",
        {"tabletId", TabletID()},
        {"serviceCount", AggregatedLabeledState.size()});

    ScheduleApplyLabeledCounters();
}

void TSysViewProcessor::Handle(TEvPrivate::TEvSendNavigate::TPtr&) {
    SendNavigate();
}

void TSysViewProcessor::Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
    using TNavigate = NSchemeCache::TSchemeCacheNavigate;

    THolder<TNavigate> request(ev->Get()->Request.Release());
    if (request->ResultSet.size() != 1) {
        YDB_LOG_CRIT("Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult: unexpected result set size",
            {"tabletId", TabletID()},
            {"resultSetSize", request->ResultSet.size()});
        ScheduleSendNavigate();
        return;
    }

    auto& entry = request->ResultSet.back();

    if (entry.Status != TNavigate::EStatus::Ok) {
        YDB_LOG_WARN("Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult: navigation failed",
            {"tabletId", TabletID()},
            {"status", entry.Status});
        ScheduleSendNavigate();
        return;
    }

    TString cloudId, folderId, databaseId, monitoringProjectId;
    for (const auto& [key, value] : entry.Attributes) {
        if (key == "cloud_id") {
            cloudId = value;
        } else if (key == "folder_id") {
            folderId = value;
        } else if (key == "database_id") {
            databaseId = value;
        } else if (key == "monitoring_project_id") {
            monitoringProjectId = value;
        }
    }

    CloudId = cloudId;
    FolderId = folderId;
    DatabaseId = databaseId;
    MonitoringProjectId = monitoringProjectId;

    AttachExternalCounters();
    AttachInternalCounters();
    AttachDetailedCounters();

    Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(entry.TableId.PathId));

    YDB_LOG_DEBUG("Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult: database attributes resolved",
        {"tabletId", TabletID()},
        {"database", Database},
        {"pathId", entry.TableId.PathId},
        {"cloudId", CloudId},
        {"folderId", FolderId},
        {"databaseId", DatabaseId},
        {"monitoringProjectId", MonitoringProjectId});
}

void TSysViewProcessor::Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev) {
    const auto& describeResult  = ev->Get()->Result;

    TString path = describeResult->GetPath();
    if (path != Database) {
        YDB_LOG_WARN("Handle TEvTxProxySchemeCache::TEvWatchNotifyUpdated: path mismatch",
            {"tabletId", TabletID()},
            {"expectedDatabase", Database},
            {"path", path});
        return;
    }

    const auto& pathDescription = describeResult->GetPathDescription();
    const auto& userAttrs = pathDescription.GetUserAttributes();

    TString cloudId, folderId, databaseId, monitoringProjectId;
    for (const auto& attr : userAttrs) {
        if (attr.GetKey() == "cloud_id") {
            cloudId = attr.GetValue();
        } else if (attr.GetKey() == "folder_id") {
            folderId = attr.GetValue();
        } else if (attr.GetKey() == "database_id") {
            databaseId = attr.GetValue();
        } else if (attr.GetKey() == "monitoring_project_id") {
            monitoringProjectId = attr.GetValue();
        }
    }

    YDB_LOG_DEBUG("Handle TEvTxProxySchemeCache::TEvWatchNotifyUpdated: database attributes updated",
        {"tabletId", TabletID()},
        {"database", Database},
        {"cloudId", cloudId},
        {"folderId", folderId},
        {"databaseId", databaseId},
        {"monitoringProjectId", monitoringProjectId});

    if (cloudId != CloudId || folderId != FolderId || databaseId != DatabaseId) {
        DetachExternalCounters();
        CloudId = cloudId;
        FolderId = folderId;
        DatabaseId = databaseId;
        AttachExternalCounters();
    }

    if (monitoringProjectId != MonitoringProjectId) {
        DetachDetailedCounters();
        MonitoringProjectId = monitoringProjectId;
        AttachDetailedCounters();
    }
}

void TSysViewProcessor::Handle(TEvTxProxySchemeCache::TEvWatchNotifyDeleted::TPtr& ev) {
    Y_UNUSED(ev);
}

} // NSysView
} // NKikimr
