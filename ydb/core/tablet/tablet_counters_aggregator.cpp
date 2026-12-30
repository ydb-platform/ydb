#include "tablet_counters_aggregator.h"
#include "tablet_counters_app.h"
#include "labeled_counters_merger.h"
#include "detailed_metrics/memory_tags.h"
#include "detailed_metrics/node_database_metrics_aggregator.h"
#include "detailed_metrics/ydb_metrics_aggregator.h"
#include "detailed_metrics/ydb_metrics_mapper.h"
#include "private/aggregated_counters.h"
#include "private/aggregated_tablet_counters.h"
#include "private/labeled_db_counters.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/core/mon/mon.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <library/cpp/time_provider/time_provider.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/path.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/sys_view/service/db_counters.h>
#include <ydb/core/sys_view/service/sysview_service.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/util/wildcard.h>
#include <ydb/library/actors/interconnect/subscription_manager.h>
#include <ydb/core/persqueue/public/metrics/metrics.h>
#include <ydb/library/persqueue/topic_parser/topic_parser.h>

#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/monlib/dynamic_counters/encode.h>

#include <algorithm>
#include <optional>
#include <tuple>

#include <util/generic/xrange.h>
#include <util/string/vector.h>
#include <util/string/split.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TABLET_AGGREGATOR

#ifdef _darwin_
#pragma GCC diagnostic ignored "-Wformat"
#endif

////////////////////////////////////////////
namespace NKikimr {

const ui32 WAKEUP_TIMEOUT_SECONDS = 4;
constexpr TDuration DETAILED_REREGISTER_TIMEOUT = TDuration::Seconds(60);

constexpr TDuration DATABASE_PATH_RESOLVE_TIMEOUT = TDuration::Seconds(10);

TStringBuf GetHistogramAggregateSimpleName(TStringBuf name) {
    TStringBuf buffer(name);
    if (buffer.SkipPrefix("HIST(")) {
        return buffer.Before(')');
    }
    return TStringBuf();
}

bool IsHistogramAggregateSimpleName(TStringBuf name) {
    return !GetHistogramAggregateSimpleName(name).empty();
}

TTabletLabeledCountersResponseContext::TTabletLabeledCountersResponseContext(NKikimrLabeledCounters::TEvTabletLabeledCountersResponse& response)
    : Response(response)
{}

ui32 TTabletLabeledCountersResponseContext::GetNameId(TStringBuf name) {
    auto it = NamesToId.find(name);
    if (it != NamesToId.end()) {
        return it->second;
    }
    Response.AddCounterNames(TString(name));
    ui32 id = Response.CounterNamesSize() - 1;
    NamesToId[name] = id;
    return id;
}

TActorId MakeTabletCountersAggregatorID(ui32 node, bool follower) {
    if (!follower) {
        char x[12] = {'t','a','b','l','c','o','u','n','t','a','g','g'};
        return TActorId(node, TStringBuf(x, 12));
    } else {
        char x[12] ={'s','l','a','v','c','o','u','n','t','a','g','g'};
        return TActorId(node, TStringBuf(x, 12));
    }
}

namespace {

////////////////////////////////////////////
// Detailed metrics (the private per node counter tree)

const TString DETAILED_METRICS_RAW_GROUP = "ydb_detailed_raw";

// TEvTabletSetTableInfo::MetricsLevel is a plain ui32 (to keep the event free of the
// schemeshard proto header), carrying the raw values of the schemeshard proto enum;
// these asserts guard against the two silently drifting apart
static_assert(static_cast<ui32>(TDetailedMetricsSettings::MetricsLevelUnspecified) ==
    NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelUnspecified);
static_assert(static_cast<ui32>(TDetailedMetricsSettings::MetricsLevelDisabled) ==
    NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled);
static_assert(static_cast<ui32>(TDetailedMetricsSettings::MetricsLevelTable) ==
    NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable);
static_assert(static_cast<ui32>(TDetailedMetricsSettings::MetricsLevelPartition) ==
    NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition);

bool IsCollectedMetricsLevel(EDetailedMetricsLevel level) {
    switch (level) {
        case TDetailedMetricsSettings::MetricsLevelTable:
        case TDetailedMetricsSettings::MetricsLevelPartition:
            return true;

        case TDetailedMetricsSettings::MetricsLevelUnspecified:
        case TDetailedMetricsSettings::MetricsLevelDisabled:
            return false;
    }

    return false;
}

/**
 * Order two reports of the SAME table path by which table they identify. A table
 * recreated at a path restarts SchemaVersion low, so the PathId comes first and the
 * SchemaVersion only breaks ties within one PathId.
 *
 * assumes a path is only ever recreated by the SAME schemeshard, which hands
 * out strictly increasing LocalPathIds. TPathId orders by (OwnerId, LocalPathId), so a
 * path served by another schemeshard with a lower OwnerId would order backwards. Not
 * reachable within one subdomain.
 */
bool IsOlderThan(const TDetailedMetricsTableInfo& lhs, const TDetailedMetricsTableInfo& rhs) {
    return std::tie(lhs.TableId, lhs.SchemaVersion) < std::tie(rhs.TableId, rhs.SchemaVersion);
}

::NMonitoring::TDynamicCounterPtr GetDetailedMetricsRawGroup(
    ::NMonitoring::TDynamicCounterPtr countersRoot, const TActorContext& ctx)
{
    NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::NodeMemoryTag());
    static TMutex lock;
    TGuard<TMutex> guard(lock);

    auto group = countersRoot->FindSubgroup("counters", DETAILED_METRICS_RAW_GROUP);
    if (!group) {
        group = MakeIntrusive<::NMonitoring::TDynamicCounters>(
            ::NMonitoring::TCountableBase::EVisibility::Private);
        countersRoot->RegisterSubgroup("counters", DETAILED_METRICS_RAW_GROUP, group);

        YDB_LOG_INFO_CTX(ctx, "Created the private root group of the detailed metrics counter tree");
    }

    return group;
}

} // namespace <anonymous>

////////////////////////////////////////////
class TTabletMon {
public:
    //
    TTabletMon(::NMonitoring::TDynamicCounterPtr counters, bool isFollower, TActorId dbWatcherActorId,
            bool dbCountersEnabled, bool detailedMetricsEnabled, const TActorContext& ctx)
        : Counters(GetServiceCounters(counters, isFollower ? "followers" : "tablets"))
        // Keep per-node type=all counters available for cluster aggregation.
        , AllTypes(MakeIntrusive<TTabletCountersForTabletType>(Counters.Get(), "type", "all", true /* memOnly */))
        , IsFollower(isFollower)
        , DbWatcherActorId(dbWatcherActorId)
        , DbCountersEnabled(dbCountersEnabled)
        , DetailedMetricsEnabled(detailedMetricsEnabled)
    {
        if (!IsFollower) {
            // Only the leader actor writes "ydb"; it maps the follower actor's group too
            YdbCounters = MakeIntrusive<TYdbTabletCounters>(
                GetServiceCounters(counters, "ydb"),         // target
                GetServiceCounters(counters, "tablets"),     // source: leaders, same group as Counters
                GetServiceCounters(counters, "followers"));  // source: followers
        }

        if (DetailedMetricsEnabled) {
            DetailedMetricsGroup = GetDetailedMetricsRawGroup(counters, ctx);
        }
    }

    void SetTableInfo(const TEvTabletCounters::TEvTabletSetTableInfo& msg, const TActorContext& ctx) {
        if (!DetailedMetricsEnabled) {
            return;
        }

        NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::NodeMemoryTag());

        // Register a watch the first time this database is seen, so the detailed
        // metrics of its tables are reclaimed on database removal even when the
        // db counters feature is off. TDbWatcherActor dedupes by path
        // id (sys_view/service/db_counters.cpp), so the "inserted" check here is not
        // load-bearing for correctness, only for cutting one event every 5s per tablet.
        auto [itDb, inserted] = DetailedMetricsByPathId.try_emplace(msg.TenantPathId);
        if (inserted && DbWatcherActorId) {
            ctx.Send(DbWatcherActorId, new NSysView::TEvSysView::TEvWatchDatabase(msg.TenantPathId));
        }

        auto& db = itDb->second;

        const TDetailedMetricsTableInfo info{
            .TableId = msg.TableId,
            .TablePath = msg.TablePath,
            .SchemaVersion = msg.SchemaVersion,
            .MetricsLevel = static_cast<EDetailedMetricsLevel>(msg.MetricsLevel),
        };

        TString previousTablePath;
        bool hadPreviousContribution = false;
        if (auto itTablet = db.TabletContributions.find(msg.TabletID); itTablet != db.TabletContributions.end()) {
            if (auto itFollower = itTablet->second.find(msg.FollowerId); itFollower != itTablet->second.end()) {
                hadPreviousContribution = true;
                previousTablePath = itFollower->second.TablePath;
            }
        }

        db.TabletContributions[msg.TabletID][msg.FollowerId] = info;

        // Promote into the per-path "latest known identity" only when this report carries a
        // strictly newer identity (TableId / SchemaVersion). A level-only change (ALTER
        // DATABASE ... TABLES_METRICS_LEVEL bumps neither) is a per-contribution concern,
        // handled through TabletContributions. See TDetailedMetricsForDb::LatestByPath.
        auto [itLatest, latestInserted] = db.LatestByPath.try_emplace(info.TablePath, info);
        if (!latestInserted && IsOlderThan(itLatest->second, info)) {
            itLatest->second = info;

            TVector<std::pair<ui64, ui32>> stale;
            for (const auto& [tabletId, byFollower] : db.TabletContributions) {
                for (const auto& [followerId, contribution] : byFollower) {
                    if (contribution.TablePath == info.TablePath && IsOlderThan(contribution, info)) {
                        stale.emplace_back(tabletId, followerId);
                    }
                }
            }

            for (const auto& [tabletId, followerId] : stale) {
                if (db.Aggregator) {
                    db.Aggregator->ForgetTablet(tabletId, followerId);
                }

                auto itTablet = db.TabletContributions.find(tabletId);
                itTablet->second.erase(followerId);
                if (itTablet->second.empty()) {
                    db.TabletContributions.erase(itTablet);
                }
            }
        }

        if (hadPreviousContribution && previousTablePath != info.TablePath) {
            if (db.Aggregator) {
                db.Aggregator->ForgetTablet(msg.TabletID, msg.FollowerId);
            }

            DropUnreportedPath(db, previousTablePath);
        }

        // Fires once per tablet every 5s, hence TRACE
        YDB_LOG_TRACE_CTX(ctx, "Remembered the identity of the table reported by the tablet",
            {"tabletId", msg.TabletID},
            {"followerId", msg.FollowerId},
            {"tablePath", msg.TablePath},
            {"schemaVersion", msg.SchemaVersion},
            {"metricsLevel", msg.MetricsLevel});
    }

    void ApplyDetailedMetrics(ui64 tabletId, ui32 followerId, TTabletTypes::EType tabletType,
        TPathId tenantPathId, const TTabletCountersBase* executorCounters,
        const TTabletCountersBase* appCounters, const TActorContext& ctx)
    {
        if (!DetailedMetricsEnabled) {
            return;
        }

        NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::NodeMemoryTag());

        if (!tenantPathId || !executorCounters || !appCounters) {
            // Logged on every round of the counters of every tablet, hence TRACE
            YDB_LOG_TRACE_CTX(ctx, "Skipping the detailed metrics of the tablet",
                {"tabletId", tabletId},
                {"tenantPathId", tenantPathId.ToString()},
                {"hasExecutorCounters", executorCounters != nullptr},
                {"hasAppCounters", appCounters != nullptr});
            return;
        }

        auto itDb = DetailedMetricsByPathId.find(tenantPathId);
        if (itDb == DetailedMetricsByPathId.end()) {
            // An identity event (TEvTabletSetTableInfo) always creates the database entry
            // first, so no entry means nothing is known to attribute these counters to yet
            return;
        }
        auto& db = itDb->second;

        auto itTablet = db.TabletContributions.find(tabletId);
        const TDetailedMetricsTableInfo* table = nullptr;
        if (itTablet != db.TabletContributions.end()) {
            auto itFollower = itTablet->second.find(followerId);
            if (itFollower != itTablet->second.end()) {
                table = &itFollower->second;
            }
        }
        if (!table) {
            YDB_LOG_TRACE_CTX(ctx, "Skipping the counters of a tablet with no known table",
                {"tabletId", tabletId},
                {"followerId", followerId});
            return;
        }

        auto itLatest = db.LatestByPath.find(table->TablePath);
        Y_DEBUG_ABORT_UNLESS(itLatest != db.LatestByPath.end());
        if (itLatest == db.LatestByPath.end()) {
            return;
        }
        if (IsOlderThan(*table, itLatest->second)) {
            if (db.Aggregator) {
                db.Aggregator->ForgetTablet(tabletId, followerId);
            }

            YDB_LOG_TRACE_CTX(ctx, "Skipping a stale report of a table recreated at this path",
                {"tabletId", tabletId},
                {"followerId", followerId},
                {"tablePath", table->TablePath},
                {"schemaVersion", table->SchemaVersion});
            return;
        }

        const EDetailedMetricsLevel metricsLevel = table->MetricsLevel;

        if (!IsCollectedMetricsLevel(metricsLevel)) {
            // The table stopped collecting: withdraw what this tablet published before
            // the level dropped
            if (db.Aggregator) {
                db.Aggregator->ForgetTablet(tabletId, followerId);
            }

            YDB_LOG_TRACE_CTX(ctx, "Skipping the detailed metrics of the table",
                {"tabletId", tabletId},
                {"tablePath", table->TablePath},
                {"metricsLevel", static_cast<ui32>(metricsLevel)});
            return;
        }

        if (!db.Aggregator) {
            if (!db.DatabasePath) {
                RequestDatabasePath(tenantPathId, db, ctx);
                return;
            }

            CreateDetailedMetricsAggregator(db, ctx);
        }

        db.Aggregator->AddCounters(table->TablePath, metricsLevel, tabletId, followerId, tabletType,
            *executorCounters, *appCounters, ctx.Now());
    }

    void ResolveDatabasePath(NSchemeCache::TSchemeCacheNavigate* navigate, const TActorContext& ctx) {
        NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::NodeMemoryTag());
        for (const auto& entry : navigate->ResultSet) {
            const auto pathId = entry.TableId.PathId;

            auto it = DetailedMetricsByPathId.find(pathId);
            if (it == DetailedMetricsByPathId.end()) {
                continue;
            }

            auto& db = it->second;

            // Let the next round of the counters request the path again
            db.DatabasePathRequestedAt = TInstant::Zero();

            if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
                YDB_LOG_WARN_CTX(ctx, "Failed to resolve the database path of the detailed metrics",
                    {"pathId", pathId.ToString()},
                    {"status", static_cast<ui32>(entry.Status)});
                continue;
            }

            db.DatabasePath = CanonizePath(entry.Path);
            // A late duplicate reply must not replace a live aggregator
            if (!db.Aggregator) {
                CreateDetailedMetricsAggregator(db, ctx);
            }
        }
    }

    // Re-announce every live aggregator to the SysView Service. Idempotent: the service
    // overwrites by (database, service) key. Driven from the wakeup heartbeat, so a
    // restarted service picks the registrations back up without asking for them.
    void ReRegisterDetailedMetricsAggregators(const TActorContext& ctx) {
        for (const auto& [pathId, db] : DetailedMetricsByPathId) {
            if (db.Aggregator) {
                SendDetailedMetricsRegistration(db.DatabasePath, db.Aggregator, ctx);
            }
        }
    }

    void Apply(ui64 tabletId, ui32 followerId, TTabletTypes::EType tabletType, TPathId tenantPathId,
        const TTabletCountersBase* executorCounters, const TTabletCountersBase* appCounters,
        const TActorContext& ctx)
    {
        AllTypes->Apply(tabletId, followerId, executorCounters, nullptr, tabletType);
        //
        auto typeCounters = GetOrAddCountersByTabletType(tabletType, CountersByTabletType, Counters);
        if (typeCounters) {
            typeCounters->Apply(tabletId, followerId, executorCounters, appCounters, tabletType);
        }
        //
        if (DbCountersEnabled && tenantPathId) {
            auto dbCounters = GetDbCounters(tenantPathId, ctx);
            if (dbCounters) {
                auto* limitedAppCounters = GetOrAddLimitedAppCounters(tabletType);
                dbCounters->Apply(tabletId, followerId, executorCounters, appCounters, tabletType, limitedAppCounters);
            }
        }

        //
        auto& quietStats = QuietTabletCounters[tabletId];

        if (executorCounters) {
            if (quietStats.first == nullptr)
                quietStats.first = new TTabletCountersBase();
            quietStats.first->Populate(*executorCounters);
        }

        if (appCounters) {
            if (quietStats.second == nullptr)
                quietStats.second = new TTabletCountersBase();
            quietStats.second->Populate(*appCounters);
        }
    }

    void ApplyLabeledCounters(ui64 tabletId, TTabletTypes::EType tabletType, const TTabletLabeledCountersBase* labeledCounters) {

        auto iterTabletType = LabeledCountersByTabletTypeAndGroup.find(std::make_pair(tabletType, labeledCounters->GetGroup()));

        if (labeledCounters->GetDrop() ) {
            if (iterTabletType != LabeledCountersByTabletTypeAndGroup.end()) {
                LabeledCountersByTabletTypeAndGroup.erase(iterTabletType);
            }
            return;
        }

        if (iterTabletType == LabeledCountersByTabletTypeAndGroup.end()) {
            TString tabletTypeStr = TTabletTypes::TypeToStr(tabletType);
            TString groupNames;
            TVector<TString> rr;
            StringSplitter(labeledCounters->GetGroup()).Split('/').SkipEmpty().Collect(&rr); // TODO: change here to "|"
            for (ui32 i = 0; i < rr.size(); ++i) {
                if (i > 0)
                    groupNames += '/';
                groupNames += labeledCounters->GetGroupName(i);
            }
            iterTabletType = LabeledCountersByTabletTypeAndGroup.emplace(
                                            std::make_pair(tabletType, labeledCounters->GetGroup()),
                                            new NPrivate::TAggregatedLabeledCounters(
                                                labeledCounters->GetCounters().Size(),
                                                labeledCounters->GetAggrFuncs(),
                                                labeledCounters->GetNames(),
                                                labeledCounters->GetTypes(), groupNames)
                        ).first;

        }

        for (ui32 i = 0, e = labeledCounters->GetCounters().Size(); i < e; ++i) {
            if(!strlen(labeledCounters->GetCounterName(i)))
                continue;
            const ui64& value = labeledCounters->GetCounters()[i].Get();
            const ui64& id = labeledCounters->GetIds()[i].Get();
            iterTabletType->second->SetValue(tabletId, i, value, id);
        }
    }

    void ApplyLabeledDbCounters(const TString& dbName, ui64 tabletId,
                                const TTabletLabeledCountersBase* labeledCounters, const TActorContext& ctx) {
        auto iterDbLabeled = GetLabeledDbCounters(dbName, ctx);
        iterDbLabeled->Apply(tabletId, labeledCounters);
    }

    void ForgetLabeledCounters(ui64 tabletId, TTabletTypes::EType tabletType) {
        for (auto iter = LabeledDbCounters.begin(); iter != LabeledDbCounters.end(); ++iter) {
            iter->second->ForgetTablet(tabletId);
        }
        // and from all labeledCounters that could have this tablet
        auto iterTabletTypeAndGroup =
                LabeledCountersByTabletTypeAndGroup.lower_bound(std::make_pair(tabletType, TString()));
        for (; iterTabletTypeAndGroup != LabeledCountersByTabletTypeAndGroup.end() &&
               iterTabletTypeAndGroup->first.first == tabletType; ) {
            bool empty = iterTabletTypeAndGroup->second->ForgetTablet(tabletId);
            if (empty) {
                iterTabletTypeAndGroup = LabeledCountersByTabletTypeAndGroup.erase(iterTabletTypeAndGroup);
            } else {
                ++iterTabletTypeAndGroup;
            }
        }
    }

    void ForgetTablet(ui64 tabletId, TTabletTypes::EType tabletType, TPathId tenantPathId, ui32 followerId) {
        AllTypes->Forget(tabletId, followerId);
        // and now erase from every other path
        auto iterTabletType = CountersByTabletType.find(tabletType);
        if (iterTabletType != CountersByTabletType.end()) {
            iterTabletType->second->Forget(tabletId, followerId);
        }
        // from db counters
        if (auto itPath = CountersByPathId.find(tenantPathId); itPath != CountersByPathId.end()) {
            itPath->second->Forget(tabletId, followerId, tabletType);
        }
        ForgetTabletDetailedMetrics(tabletId, followerId, tenantPathId);

        ForgetLabeledCounters(tabletId, tabletType);

        QuietTabletCounters.erase(tabletId);

        TString tabletIdStr = Sprintf("%" PRIu64, tabletId);
        Counters->RemoveSubgroup("tabletid", tabletIdStr.data());
    }

    void Query(const NKikimrTabletCountersAggregator::TEvTabletCountersRequest& request, NKikimrTabletCountersAggregator::TEvTabletCountersResponse& response) {
        TVector<ui64> tabletIds(request.GetTabletIds().begin(), request.GetTabletIds().end());
        if (tabletIds.empty()) {
            for (const auto& pr : QuietTabletCounters) {
                auto& countersInfo = *response.AddCountersInfo();
                countersInfo.SetTabletId(pr.first);
                if (pr.second.first) { // executor counters
                    auto& executorCounters = *countersInfo.MutableExecutorCounters();
                    const auto& simple = pr.second.first->Simple();
                    for (ui32 i = 0; i < simple.Size(); ++i) {
                        executorCounters.AddSimpleCounters(simple[i].Get());
                    }
                    const auto& cumulative = pr.second.first->Cumulative();
                    for (ui32 i = 0; i < cumulative.Size(); ++i) {
                        executorCounters.AddCumulativeCounters(cumulative[i].Get());
                    }
                }
                if (pr.second.second) { // app counters
                    auto& appCounters = *countersInfo.MutableAppCounters();
                    const auto& simple = pr.second.second->Simple();
                    for (ui32 i = 0; i < simple.Size(); ++i) {
                        appCounters.AddSimpleCounters(simple[i].Get());
                    }
                    const auto& cumulative = pr.second.second->Cumulative();
                    for (ui32 i = 0; i < cumulative.Size(); ++i) {
                        appCounters.AddCumulativeCounters(cumulative[i].Get());
                    }
                }
            }
        } else {
            for (ui64 tabletId : tabletIds) {
                auto it = QuietTabletCounters.find(tabletId);
                if (it != QuietTabletCounters.end()) {
                    auto& countersInfo = *response.AddCountersInfo();
                    countersInfo.SetTabletId(it->first);
                    if (it->second.first) { // executor counters
                        auto& executorCounters = *countersInfo.MutableExecutorCounters();
                        const auto& simple = it->second.first->Simple();
                        for (ui32 i = 0; i < simple.Size(); ++i) {
                            executorCounters.AddSimpleCounters(simple[i].Get());
                        }
                        const auto& cumulative = it->second.first->Cumulative();
                        for (ui32 i = 0; i < cumulative.Size(); ++i) {
                            executorCounters.AddCumulativeCounters(cumulative[i].Get());
                        }
                    }
                    if (it->second.second) { // app counters
                        auto& appCounters = *countersInfo.MutableAppCounters();
                        const auto& simple = it->second.second->Simple();
                        for (ui32 i = 0; i < simple.Size(); ++i) {
                            appCounters.AddSimpleCounters(simple[i].Get());
                        }
                        const auto& cumulative = it->second.second->Cumulative();
                        for (ui32 i = 0; i < cumulative.Size(); ++i) {
                            appCounters.AddCumulativeCounters(cumulative[i].Get());
                        }
                    }
                }
            }
        }
    }

    void QueryLabeledCounters(const NKikimrLabeledCounters::TEvTabletLabeledCountersRequest& request, NKikimrLabeledCounters::TEvTabletLabeledCountersResponse& response, const TActorContext& ctx) {

        YDB_LOG_INFO_CTX(ctx, "Received labeled counters request",
            {"requestVersion", request.GetVersion()});

        TString group = request.HasGroup() ? request.GetGroup() : "";
        TTabletTypes::EType tabletType = request.GetTabletType();
        ui32 cc = 0;

        if (request.GetVersion() == 1) {
            auto iter = LabeledCountersByTabletTypeAndGroup.lower_bound(std::make_pair(tabletType, group));
            for (; iter != LabeledCountersByTabletTypeAndGroup.end() && iter->first.first == tabletType &&
                    (group.empty() || iter->first.second == group); ++iter) {

                ui32 s = 0, e = iter->second->Size();
                if (request.HasLabeledCounterId()) {
                    s = request.GetLabeledCounterId();
                    e = s + 1;
                }
                if (s >= iter->second->Size())
                    continue;
                auto labeledCountersByGroup = response.AddLabeledCountersByGroup();

                iter->second->FillGetRequestV1(labeledCountersByGroup, iter->first.second, s, e);
                ++cc;
            }
        } else if (request.GetVersion() >= 2) {
            TTabletLabeledCountersResponseContext context(response);
            auto iter = LabeledCountersByTabletTypeAndGroup.lower_bound({tabletType, TString()});
            for (; iter != LabeledCountersByTabletTypeAndGroup.end()
                   && iter->first.first == tabletType; ++iter) {
                if (group.empty() || IsMatchesWildcards(iter->first.second, group)) {
                    iter->second->FillGetRequestV2(&context, iter->first.second);
                }
                ++cc;
            }
        }
        YDB_LOG_INFO_CTX(ctx, "Request processed",
            {"groupsProcessed", cc});
    }

    void RecalcAll() {
        AllTypes->RecalcAll();
        for (auto& [_, counters] : CountersByTabletType) {
            counters->RecalcAll();
        }

        for (auto& [_, db] : DetailedMetricsByPathId) {
            if (db.Aggregator) {
                db.Aggregator->RecalculateAllCounters();
            }
        }

        if (YdbCounters) {
            auto hasSchemeshard = (bool)FindCountersByTabletType(
                TTabletTypes::SchemeShard, CountersByTabletType);
            bool hasColumnShard = static_cast<bool>(FindCountersByTabletType(TTabletTypes::ColumnShard, CountersByTabletType));
            YdbCounters->Initialize(Counters, hasSchemeshard, hasColumnShard);
            YdbCounters->Transform();
        }
    }

    void RemoveTabletsByPathId(TPathId pathId, const TActorContext& ctx) {
        CountersByPathId.erase(pathId);
        RemoveDetailedMetricsByPathId(pathId, ctx);
    }

    void RemoveTabletsByDbPath(const TString& dbPath) {
        LabeledDbCounters.erase(dbPath);
    }

    TVector<NPrivate::TTabletCounterValue> Find(const TString& name) const {
        TVector<NPrivate::TTabletCounterValue> results;
        for (auto [_, counters] : CountersByTabletType) {
            counters->Find(name, results);
        }

        return results;
    }

private:
    // subgroups
    class TTabletCountersForTabletType : public TThrRefBase {
    public:
        //
        TTabletCountersForTabletType(::NMonitoring::TDynamicCounters* owner, const char* category, const char* name,
                bool memOnly = false)
            : TabletCountersSection(owner->GetSubgroup(category, name))
            , TabletExecutorCountersSection(TabletCountersSection->GetSubgroup("category", "executor"))
            , TabletAppCountersSection(TabletCountersSection->GetSubgroup("category", "app"))
            , TabletExecutorCounters(TabletExecutorCountersSection, ::NMonitoring::TCountableBase::EVisibility::Public, memOnly)
            , TabletAppCounters(TabletAppCountersSection, ::NMonitoring::TCountableBase::EVisibility::Public, memOnly)
        {}

        void Apply(ui64 tabletId, ui32 followerId,
            const TTabletCountersBase* executorCounters,
            const TTabletCountersBase* appCounters,
            TTabletTypes::EType tabletType,
            const TTabletCountersBase* limitedAppCounters = {})
        {
            Y_ABORT_UNLESS(executorCounters);

            const TInstant now = NActors::TActivationContext::Now();

            if (executorCounters) {
                if (!TabletExecutorCounters.IsInitialized) {
                    TabletExecutorCounters.Initialize(executorCounters);
                }
                TabletExecutorCounters.Apply(tabletId, executorCounters, tabletType, now, followerId);
            }

            if (appCounters) {
                if (!TabletAppCounters.IsInitialized) {
                    TabletAppCounters.Initialize(limitedAppCounters ? limitedAppCounters : appCounters);
                }
                TabletAppCounters.Apply(tabletId, appCounters, tabletType, now, followerId);
            }
        }

        void Forget(ui64 tabletId, ui32 followerId) {
            if (TabletExecutorCounters.IsInitialized) {
                TabletExecutorCounters.Forget(tabletId, followerId);
            }
            if (TabletAppCounters.IsInitialized) {
                TabletAppCounters.Forget(tabletId, followerId);
            }
        }

        void RecalcAll() {
            if (TabletExecutorCounters.IsInitialized) {
                TabletExecutorCounters.RecalcAll();
            }
            if (TabletAppCounters.IsInitialized) {
                TabletAppCounters.RecalcAll();
            }
        }

        // db counters

        bool IsInitialized() const {
            return TabletExecutorCounters.IsInitialized;
        }

        void Initialize(const TTabletCountersBase* executorCounters, const TTabletCountersBase* appCounters) {
            Y_ABORT_UNLESS(executorCounters);

            if (!TabletExecutorCounters.IsInitialized) {
                TabletExecutorCounters.Initialize(executorCounters);
            }

            if (appCounters && !TabletAppCounters.IsInitialized) {
                TabletAppCounters.Initialize(appCounters);
            }
        }

        void ToProto(NKikimrSysView::TDbTabletCounters& tabletCounters) {
            if (TabletExecutorCounters.IsInitialized) {
                TabletExecutorCounters.RecalcAll();
                TabletExecutorCounters.ToProto(*tabletCounters.MutableExecutorCounters(),
                    *tabletCounters.MutableMaxExecutorCounters());
            }
            if (TabletAppCounters.IsInitialized) {
                TabletAppCounters.RecalcAll();
                TabletAppCounters.ToProto(*tabletCounters.MutableAppCounters(),
                    *tabletCounters.MutableMaxAppCounters());
            }
        }

        void FromProto(NKikimrSysView::TDbTabletCounters& tabletCounters) {
            if (TabletExecutorCounters.IsInitialized) {
                TabletExecutorCounters.FromProto(*tabletCounters.MutableExecutorCounters(),
                    *tabletCounters.MutableMaxExecutorCounters());
            }
            if (TabletAppCounters.IsInitialized) {
                TabletAppCounters.FromProto(*tabletCounters.MutableAppCounters(),
                    *tabletCounters.MutableMaxAppCounters());
            }
        }

        bool Find(const TString& name, TVector<NPrivate::TTabletCounterValue>& results) const {
            return TabletExecutorCounters.Find(name, results)
                || TabletAppCounters.Find(name, results);
        }

    private:
        //
        ::NMonitoring::TDynamicCounterPtr TabletCountersSection;

        ::NMonitoring::TDynamicCounterPtr TabletExecutorCountersSection;
        ::NMonitoring::TDynamicCounterPtr TabletAppCountersSection;

        NPrivate::TAggregatedTabletCounters TabletExecutorCounters;
        NPrivate::TAggregatedTabletCounters TabletAppCounters;
    };

    using TTabletCountersForTabletTypePtr = TIntrusivePtr<TTabletCountersForTabletType>;
    typedef TMap<TTabletTypes::EType, TTabletCountersForTabletTypePtr> TCountersByTabletType;

    static TTabletCountersForTabletTypePtr FindCountersByTabletType(
        TTabletTypes::EType tabletType,
        TCountersByTabletType& countersByTabletType)
    {
        auto iterTabletType = countersByTabletType.find(tabletType);
        if (iterTabletType != countersByTabletType.end()) {
            return iterTabletType->second;
        }
        return {};
    }

    static TTabletCountersForTabletTypePtr GetOrAddCountersByTabletType(
        TTabletTypes::EType tabletType,
        TCountersByTabletType& countersByTabletType,
        ::NMonitoring::TDynamicCounterPtr counters)
    {
        auto typeCounters = FindCountersByTabletType(tabletType, countersByTabletType);
        if (!typeCounters) {
            TString tabletTypeStr = TTabletTypes::TypeToStr(tabletType);
            typeCounters = new TTabletCountersForTabletType(
                counters.Get(), "type", tabletTypeStr.data());
            countersByTabletType.emplace(tabletType, typeCounters);
        }
        return typeCounters;
    }

    const TTabletCountersBase* GetOrAddLimitedAppCounters(TTabletTypes::EType tabletType) {
        if (auto it = LimitedAppCounters.find(tabletType); it != LimitedAppCounters.end()) {
            return it->second.Get();
        }
        auto appCounters = CreateAppCountersByTabletType(tabletType);
        return LimitedAppCounters.emplace(tabletType, std::move(appCounters)).first->second.Get();
    }

    class TYdbTabletCounters : public TThrRefBase {
        using TCounterPtr = ::NMonitoring::TDynamicCounters::TCounterPtr;
        using THistogramPtr = NMonitoring::THistogramPtr;

    private:
        /**
         * The mappers from internal DataShard metrics, one per role, each into a detached group;
         * the aggregator sums them into the public metrics (table.datashard.*).
         */
        TVector<TYdbMetricsMapperPtr> DatashardYdbMetricsMappers;
        TYdbMetricsAggregatorPtr DatashardYdbMetricsAggregator;

        TCounterPtr ColumnShardScanRows_;
        TCounterPtr ColumnShardScanBytes_;
        TCounterPtr ColumnShardWriteRows_;
        TCounterPtr ColumnShardWriteBytes_;
        TCounterPtr ColumnShardBulkUpsertRows_;
        TCounterPtr ColumnShardBulkUpsertBytes_;
        TCounterPtr ColumnShardEraseRows_;
        TCounterPtr ColumnShardEraseBytes_;
        TCounterPtr ResourcesStorageUsedBytes;
        TCounterPtr ResourcesStorageUsedBytesOnSsd;
        TCounterPtr ResourcesStorageUsedBytesOnHdd;
        TCounterPtr ResourcesStorageLimitBytes;
        TCounterPtr ResourcesStorageLimitBytesOnSsd;
        TCounterPtr ResourcesStorageLimitBytesOnHdd;
        TCounterPtr ResourcesStorageTableUsedBytes;
        TCounterPtr ResourcesStorageTableUsedBytesOnSsd;
        TCounterPtr ResourcesStorageTableUsedBytesOnHdd;
        TCounterPtr ResourcesStorageTopicUsedBytes;
        TCounterPtr ResourcesStreamUsedShards;
        TCounterPtr ResourcesStreamLimitShards;
        //TCounterPtr ResourcesStreamUsedShardsPercents;
        TCounterPtr ResourcesStreamReservedThroughput;
        TCounterPtr ResourcesStreamReservedStorage;
        TCounterPtr ResourcesStreamReservedStorageLimit;

        TCounterPtr ColumnShardScannedBytes_;
        TCounterPtr ColumnShardScannedRows_;
        TCounterPtr ColumnShardOperationsRowsWritten_;
        TCounterPtr ColumnShardOperationsBytesWritten_;
        TCounterPtr ColumnShardOperationsBulkRowsWritten_;
        TCounterPtr ColumnShardOperationsBulkBytesWritten_;
        TCounterPtr ColumnShardErasedBytes_;
        TCounterPtr ColumnShardErasedRows_;

        TCounterPtr KeyValueRecordBytes;
        TCounterPtr DiskSpaceTablesTotalBytes;
        TCounterPtr DiskSpaceTablesTotalBytesOnSsd;
        TCounterPtr DiskSpaceTablesTotalBytesOnHdd;
        TCounterPtr DiskSpaceTopicsTotalBytes;
        TCounterPtr DiskSpaceSoftQuotaBytes;
        TCounterPtr DiskSpaceSoftQuotaBytesOnSsd;
        TCounterPtr DiskSpaceSoftQuotaBytesOnHdd;

        TCounterPtr StreamShardsCount;
        TCounterPtr StreamShardsQuota;
        TCounterPtr StreamReservedThroughput;
        TCounterPtr StreamReservedStorage;
        TCounterPtr StreamReservedStorageLimit;


    public:
        TYdbTabletCounters(
            ::NMonitoring::TDynamicCounterPtr ydbGroup,
            ::NMonitoring::TDynamicCounterPtr tabletGroup,
            ::NMonitoring::TDynamicCounterPtr followerGroup
        )
            : DatashardYdbMetricsAggregator(
                CreateYdbMetricsAggregatorByTabletType(
                    TTabletTypes::DataShard,
                    ydbGroup
                )
            )
        {
            // A mapper assigns its targets, so two roles cannot share one group
            auto addRole = [&](const TString& id, ::NMonitoring::TDynamicCounterPtr source, bool isFollower) {
                auto mapped = MakeIntrusive<::NMonitoring::TDynamicCounters>();
                DatashardYdbMetricsMappers.push_back(CreateYdbMetricsMapperByTabletType(
                    TTabletTypes::DataShard, mapped, source, EYdbMetricNameScope::Aggregate, isFollower));
                DatashardYdbMetricsAggregator->AddSourceCountersGroup(id, mapped, isFollower);
            };
            addRole("leaders", tabletGroup, false);
            if (followerGroup) {
                addRole("followers", followerGroup, true);
            }

            ColumnShardScanRows_ = ydbGroup->GetNamedCounter("name",
                "table.columnshard.scan.rows", true);
            ColumnShardScanBytes_ = ydbGroup->GetNamedCounter("name",
                "table.columnshard.scan.bytes", true);
            ColumnShardWriteRows_ = ydbGroup->GetNamedCounter("name",
                "table.columnshard.write.rows", true);
            ColumnShardWriteBytes_ = ydbGroup->GetNamedCounter("name",
                "table.columnshard.write.bytes", true);
            ColumnShardBulkUpsertRows_ = ydbGroup->GetNamedCounter("name",
                "table.columnshard.bulk_upsert.rows", true);
            ColumnShardBulkUpsertBytes_ = ydbGroup->GetNamedCounter("name",
                "table.columnshard.bulk_upsert.bytes", true);
            ColumnShardEraseRows_ = ydbGroup->GetNamedCounter("name",
                "table.columnshard.erase.rows", true);
            ColumnShardEraseBytes_ = ydbGroup->GetNamedCounter("name",
                "table.columnshard.erase.bytes", true);

            ResourcesStorageUsedBytes = ydbGroup->GetNamedCounter("name",
                "resources.storage.used_bytes", false);
            ResourcesStorageUsedBytesOnSsd = ydbGroup->GetNamedCounter("name",
                "resources.storage.used_bytes.ssd", false);
            ResourcesStorageUsedBytesOnHdd = ydbGroup->GetNamedCounter("name",
                "resources.storage.used_bytes.hdd", false);
            ResourcesStorageLimitBytes = ydbGroup->GetNamedCounter("name",
                "resources.storage.limit_bytes", false);
            ResourcesStorageLimitBytesOnSsd = ydbGroup->GetNamedCounter("name",
                "resources.storage.limit_bytes.ssd", false);
            ResourcesStorageLimitBytesOnHdd = ydbGroup->GetNamedCounter("name",
                "resources.storage.limit_bytes.hdd", false);
            ResourcesStorageTableUsedBytes = ydbGroup->GetNamedCounter("name",
                "resources.storage.table.used_bytes", false);
            ResourcesStorageTableUsedBytesOnSsd = ydbGroup->GetNamedCounter("name",
                "resources.storage.table.used_bytes.ssd", false);
            ResourcesStorageTableUsedBytesOnHdd = ydbGroup->GetNamedCounter("name",
                "resources.storage.table.used_bytes.hdd", false);
            ResourcesStorageTopicUsedBytes = ydbGroup->GetNamedCounter("name",
                "resources.storage.topic.used_bytes", false);

            ResourcesStreamUsedShards = ydbGroup->GetNamedCounter("name",
                "resources.stream.used_shards", false);
            ResourcesStreamLimitShards = ydbGroup->GetNamedCounter("name",
                "resources.stream.limit_shards", false);

            //ResourcesStreamUsedShardsPercents = ydbGroup->GetNamedCounter("name",
            //    "resources.stream.used_shards_percents", false);

            ResourcesStreamReservedThroughput = ydbGroup->GetNamedCounter("name",
                "resources.stream.throughput.limit_bytes_per_second", false);

            ResourcesStreamReservedStorage = ydbGroup->GetNamedCounter("name",
                "resources.stream.storage.reserved_bytes", false);

            ResourcesStreamReservedStorageLimit = ydbGroup->GetNamedCounter("name",
                "resources.stream.storage.limit_bytes", false);
        };

        void Initialize(::NMonitoring::TDynamicCounterPtr counters, bool hasSchemeshard, bool hasColumnShard) {
            if (hasColumnShard && !ColumnShardScannedBytes_) {
                auto columnshardGroup = counters->GetSubgroup("type", "ColumnShard");
                auto appGroup = columnshardGroup->GetSubgroup("category", "app");

                ColumnShardScannedBytes_ = appGroup->GetCounter("ColumnShard/ScannedBytes");
                ColumnShardScannedRows_ = appGroup->GetCounter("ColumnShard/ScannedRows");
                ColumnShardOperationsRowsWritten_ = appGroup->GetCounter("ColumnShard/OperationsRowsWritten");
                ColumnShardOperationsBytesWritten_ = appGroup->GetCounter("ColumnShard/OperationsBytesWritten");
                ColumnShardOperationsBulkRowsWritten_ = appGroup->GetCounter("ColumnShard/OperationsBulkRowsWritten");
                ColumnShardOperationsBulkBytesWritten_ = appGroup->GetCounter("ColumnShard/OperationsBulkBytesWritten");
                ColumnShardErasedBytes_ = appGroup->GetCounter("ColumnShard/BytesErased");
                ColumnShardErasedRows_ = appGroup->GetCounter("ColumnShard/RowsErased");
            }

            if (!KeyValueRecordBytes) {
                // PersQueue also exposes KV counters, but its storage is accounted for by SchemeShard.
                if (const ::NMonitoring::TDynamicCounterPtr keyValue = counters->FindSubgroup("type", "KeyValue")) {
                    KeyValueRecordBytes = keyValue->GetSubgroup("category", "app")->FindCounter("SUM(KV/RecordBytes)");
                }
            }

            if (hasSchemeshard && !DiskSpaceTablesTotalBytes) {
                auto schemeshardGroup = counters->GetSubgroup("type", "SchemeShard");
                auto appGroup = schemeshardGroup->GetSubgroup("category", "app");

                DiskSpaceTablesTotalBytes = appGroup->GetCounter("SUM(SchemeShard/DiskSpaceTablesTotalBytes)");
                DiskSpaceTablesTotalBytesOnSsd = appGroup->GetCounter("SUM(SchemeShard/DiskSpaceTablesTotalBytesOnSsd)");
                DiskSpaceTablesTotalBytesOnHdd = appGroup->GetCounter("SUM(SchemeShard/DiskSpaceTablesTotalBytesOnHdd)");
                DiskSpaceTopicsTotalBytes = appGroup->GetCounter("SUM(SchemeShard/DiskSpaceTopicsTotalBytes)");
                DiskSpaceSoftQuotaBytes = appGroup->GetCounter("SUM(SchemeShard/DiskSpaceSoftQuotaBytes)");
                DiskSpaceSoftQuotaBytesOnSsd = appGroup->GetCounter("SUM(SchemeShard/DiskSpaceSoftQuotaBytesOnSsd)");
                DiskSpaceSoftQuotaBytesOnHdd = appGroup->GetCounter("SUM(SchemeShard/DiskSpaceSoftQuotaBytesOnHdd)");

                StreamShardsCount = appGroup->GetCounter("SUM(SchemeShard/StreamShardsCount)");
                StreamShardsQuota = appGroup->GetCounter("SUM(SchemeShard/StreamShardsQuota)");
                StreamReservedThroughput = appGroup->GetCounter("SUM(SchemeShard/StreamReservedThroughput)");
                StreamReservedStorage = appGroup->GetCounter("SUM(SchemeShard/StreamReservedStorage)");
                StreamReservedStorageLimit = appGroup->GetCounter("SUM(SchemeShard/StreamReservedStorageQuota)");
            }
        }

        void Transform() {
            for (auto& mapper : DatashardYdbMetricsMappers) {
                mapper->TransferCounterValues();
            }
            DatashardYdbMetricsAggregator->RecalculateAllTargetCounters();

            if (ColumnShardScannedBytes_) {
                ColumnShardScanRows_->Set(ColumnShardScannedRows_->Val());
                ColumnShardScanBytes_->Set(ColumnShardScannedBytes_->Val());
                ColumnShardWriteRows_->Set(ColumnShardOperationsRowsWritten_->Val());
                ColumnShardWriteBytes_->Set(ColumnShardOperationsBytesWritten_->Val());
                ColumnShardBulkUpsertRows_->Set(ColumnShardOperationsBulkRowsWritten_->Val());
                ColumnShardBulkUpsertBytes_->Set(ColumnShardOperationsBulkBytesWritten_->Val());
                ColumnShardEraseRows_->Set(ColumnShardErasedRows_->Val());
                ColumnShardEraseBytes_->Set(ColumnShardErasedBytes_->Val());
            }

            ::NMonitoring::TCounterForPtr::TValueBase storageUsedBytes = 0;
            if (DiskSpaceTablesTotalBytes) {
                ResourcesStorageLimitBytes->Set(DiskSpaceSoftQuotaBytes->Val());
                ResourcesStorageLimitBytesOnSsd->Set(DiskSpaceSoftQuotaBytesOnSsd->Val());
                ResourcesStorageLimitBytesOnHdd->Set(DiskSpaceSoftQuotaBytesOnHdd->Val());
                ResourcesStorageTableUsedBytes->Set(DiskSpaceTablesTotalBytes->Val());
                ResourcesStorageTableUsedBytesOnSsd->Set(DiskSpaceTablesTotalBytesOnSsd->Val());
                ResourcesStorageTableUsedBytesOnHdd->Set(DiskSpaceTablesTotalBytesOnHdd->Val());
                ResourcesStorageTopicUsedBytes->Set(DiskSpaceTopicsTotalBytes->Val());

                storageUsedBytes = ResourcesStorageTableUsedBytes->Val();
                if (AppData()->FeatureFlags.GetEnableTopicDiskSubDomainQuota()) {
                    storageUsedBytes += ResourcesStorageTopicUsedBytes->Val();
                }
                ResourcesStorageUsedBytesOnSsd->Set(ResourcesStorageTableUsedBytesOnSsd->Val());
                ResourcesStorageUsedBytesOnHdd->Set(ResourcesStorageTableUsedBytesOnHdd->Val());

                auto quota = StreamShardsQuota->Val();
                ResourcesStreamUsedShards->Set(StreamShardsCount->Val());
                ResourcesStreamLimitShards->Set(quota);
                /*if (quota > 0) {
                    ResourcesStreamUsedShardsPercents->Set(StreamShardsCount->Val() * 100.0 / (quota + 0.0));
                } else {
                    ResourcesStreamUsedShardsPercents->Set(0.0);
                }*/

                ResourcesStreamReservedThroughput->Set(StreamReservedThroughput->Val());
                ResourcesStreamReservedStorage->Set(StreamReservedStorage->Val());
                ResourcesStreamReservedStorageLimit->Set(StreamReservedStorageLimit->Val());
            }

            // KV leaders may run on nodes without a SchemeShard. RecordBytes has no media breakdown.
            if (KeyValueRecordBytes) {
                storageUsedBytes += KeyValueRecordBytes->Val();
            }
            ResourcesStorageUsedBytes->Set(storageUsedBytes);
        }
    };

    using TYdbTabletCountersPtr = TIntrusivePtr<TYdbTabletCounters>;

public:
    class TTabletCountersForDb : public NSysView::IDbCounters {
    public:
        TTabletCountersForDb()
            : SolomonCounters(new ::NMonitoring::TDynamicCounters)
        {}

        TTabletCountersForDb(::NMonitoring::TDynamicCounterPtr externalGroup,
            ::NMonitoring::TDynamicCounterPtr internalGroup,
            THolder<TTabletCountersBase> executorCounters,
            ::NMonitoring::TDynamicCounterPtr followerGroup)
            : SolomonCounters(internalGroup)
            , ExecutorCounters(std::move(executorCounters))
        {
            if (externalGroup) { // null for TABLETS_FOLLOWERS: TABLETS maps both roles
                YdbCounters = MakeIntrusive<TYdbTabletCounters>(externalGroup, internalGroup, followerGroup);
            }
        }

        void ToProto(NKikimr::NSysView::TDbServiceCounters& counters) override {
            for (auto& bucket : CountersByTabletType.Buckets) {
                TWriteGuard guard(bucket.GetLock());
                for (auto& [type, tabletCounters] : bucket.GetMap()) {
                    auto* proto = counters.FindOrAddTabletCounters(type);
                    tabletCounters->ToProto(*proto);
                }
            }
        }

        void FromProto(NKikimr::NSysView::TDbServiceCounters& counters) override {
            for (auto& proto : *counters.Proto().MutableTabletCounters()) {
                auto type = proto.GetType();
                auto tabletCounters = GetOrAddCounters(type);
                if (tabletCounters) {
                    if (!tabletCounters->IsInitialized()) {
                        Y_ABORT_UNLESS(ExecutorCounters.Get());
                        auto appCounters = CreateAppCountersByTabletType(type);
                        tabletCounters->Initialize(ExecutorCounters.Get(), appCounters.Get());
                    }
                    tabletCounters->FromProto(proto);
                }
            }
            if (YdbCounters) {
                auto hasSchemeshard = (bool)GetCounters(TTabletTypes::SchemeShard);
                auto hasColumnshard = static_cast<bool>(GetCounters(TTabletTypes::ColumnShard));
                YdbCounters->Initialize(SolomonCounters, hasSchemeshard, hasColumnshard);
                YdbCounters->Transform();
            }
        }

        void Apply(ui64 tabletId, ui32 followerId, const TTabletCountersBase* executorCounters,
            const TTabletCountersBase* appCounters, TTabletTypes::EType type,
            const TTabletCountersBase* limitedAppCounters)
        {
            auto allTypes = GetOrAddCounters(TTabletTypes::Unknown);
            {
                TWriteGuard guard(CountersByTabletType.GetBucketForKey(TTabletTypes::Unknown).GetLock());
                allTypes->Apply(tabletId, followerId, executorCounters, nullptr, type);
            }
            auto typeCounters = GetOrAddCounters(type);
            {
                TWriteGuard guard(CountersByTabletType.GetBucketForKey(type).GetLock());
                typeCounters->Apply(tabletId, followerId, executorCounters, appCounters, type, limitedAppCounters);
            }
        }

        void Forget(ui64 tabletId, ui32 followerId, TTabletTypes::EType type) {
            auto allTypes = GetCounters(TTabletTypes::Unknown);
            if (allTypes) {
                TWriteGuard guard(CountersByTabletType.GetBucketForKey(TTabletTypes::Unknown).GetLock());
                allTypes->Forget(tabletId, followerId);
            }
            auto typeCounters = GetCounters(type);
            if (typeCounters) {
                TWriteGuard guard(CountersByTabletType.GetBucketForKey(type).GetLock());
                typeCounters->Forget(tabletId, followerId);
            }
        }

        void RecalcAll() {
            for (auto& bucket : CountersByTabletType.Buckets) {
                TWriteGuard guard(bucket.GetLock());
                for (auto& [_, tabletCounters] : bucket.GetMap()) {
                    tabletCounters->RecalcAll();
                }
            }
        }

    private:
        TTabletCountersForTabletTypePtr GetCounters(TTabletTypes::EType tabletType) {
            TTabletCountersForTabletTypePtr res;
            CountersByTabletType.Get(tabletType, res);
            return res;
        }

        TTabletCountersForTabletTypePtr GetOrAddCounters(TTabletTypes::EType tabletType) {
            auto res = GetCounters(tabletType);
            if (res) {
                return res;
            }
            res = CountersByTabletType.InsertIfAbsentWithInit(tabletType, [this, tabletType] {
                TString type = (tabletType == TTabletTypes::Unknown) ?
                    "all" : TTabletTypes::TypeToStr(tabletType);
                return MakeIntrusive<TTabletCountersForTabletType>(
                    SolomonCounters.Get(), "type", type.data());
            });
            return res;
        }

    private:
        ::NMonitoring::TDynamicCounterPtr SolomonCounters;
        THolder<TTabletCountersBase> ExecutorCounters;

        TConcurrentRWHashMap<TTabletTypes::EType, TTabletCountersForTabletTypePtr, 16> CountersByTabletType;

        TYdbTabletCountersPtr YdbCounters;
    };

    class TTabletsDbWatcherCallback : public NKikimr::NSysView::TDbWatcherCallback {
        TActorSystem* ActorSystem = {};
        bool Follower = false;

    public:
        TTabletsDbWatcherCallback(TActorSystem* actorSystem, bool follower)
            : ActorSystem(actorSystem)
            , Follower(follower)
        {}

        void OnDatabaseRemoved(const TString& dbPath, TPathId pathId) override {
            auto evRemove = MakeHolder<TEvTabletCounters::TEvRemoveDatabase>(dbPath, pathId);
            auto aggregator = MakeTabletCountersAggregatorID(ActorSystem->NodeId, Follower);
            ActorSystem->Send(aggregator, evRemove.Release());
        }
    };

private:
    TIntrusivePtr<TTabletCountersForDb> GetDbCounters(TPathId pathId, const TActorContext& ctx) {
        auto it = CountersByPathId.find(pathId);
        if (it != CountersByPathId.end()) {
            return it->second;
        }

        auto dbCounters = MakeIntrusive<TTabletMon::TTabletCountersForDb>();
        CountersByPathId[pathId] = dbCounters;

        auto evRegister = MakeHolder<NSysView::TEvSysView::TEvRegisterDbCounters>(
            IsFollower ? NKikimrSysView::TABLETS_FOLLOWERS : NKikimrSysView::TABLETS, pathId, dbCounters);
        ctx.Send(NSysView::MakeSysViewServiceID(ctx.SelfID.NodeId()), evRegister.Release());

        if (DbWatcherActorId) {
            auto evWatch = MakeHolder<NSysView::TEvSysView::TEvWatchDatabase>(pathId);
            ctx.Send(DbWatcherActorId, evWatch.Release());
        }

        return dbCounters;
    }

    NPrivate::TDbLabeledCounters::TPtr GetLabeledDbCounters(const TString& dbName, const TActorContext& ctx) {
        auto it = LabeledDbCounters.find(dbName);
        if (it != LabeledDbCounters.end()) {
            return it->second;
        }

        auto dbCounters = MakeIntrusive<NPrivate::TDbLabeledCounters>();
        LabeledDbCounters[dbName] = dbCounters;

        auto evRegister = MakeHolder<NSysView::TEvSysView::TEvRegisterDbCounters>(
            NKikimrSysView::LABELED, dbName, dbCounters);
        ctx.Send(NSysView::MakeSysViewServiceID(ctx.SelfID.NodeId()), evRegister.Release());

        if (DbWatcherActorId) {
            auto evWatch = MakeHolder<NSysView::TEvSysView::TEvWatchDatabase>(dbName);
            ctx.Send(DbWatcherActorId, evWatch.Release());
        }

        return dbCounters;
    }

private:
    ////////////////////////////////////////////
    // Detailed metrics

    struct TDetailedMetricsForDb {
        TString DatabasePath;

        TInstant DatabasePathRequestedAt;

        TNodeDatabaseMetricsAggregatorPtr Aggregator;

        THashMap<ui64, THashMap<ui32, TDetailedMetricsTableInfo>> TabletContributions;

        /**
         * The newest identity (STRICTLY by (TableId, SchemaVersion); a tie changes
         * nothing here) seen at each table path on this node for this database — the
         * authoritative answer to "which table lives at this path right now", kept
         * separately from TabletContributions because a table dropped and recreated at
         * the same path leaves its old tablets still reporting for a few more rounds,
         * each carrying its own (by then stale) idea of the identity. See
         * SetTableInfo() (where this is promoted) and ApplyDetailedMetrics() (where a
         * stale tablet is rejected against it).
         *
         * @note MetricsLevel is NOT part of the ordering: ALTER DATABASE ...
         *       TABLES_METRICS_LEVEL bumps neither TableId nor SchemaVersion, and a
         *       level change is a per-CONTRIBUTION concern (TabletContributions,
         *       read fresh by ApplyDetailedMetrics on every report), not a
         *       per-path one. This map answers "which table", not "at which level".
         */
        THashMap<TString, TDetailedMetricsTableInfo> LatestByPath;
    };

    void RequestDatabasePath(TPathId tenantPathId, TDetailedMetricsForDb& db, const TActorContext& ctx) {
        const TInstant now = ctx.Now();
        if (db.DatabasePathRequestedAt && db.DatabasePathRequestedAt + DATABASE_PATH_RESOLVE_TIMEOUT > now) {
            return;
        }

        if (db.DatabasePathRequestedAt) {
            YDB_LOG_WARN_CTX(ctx, "Retrying the database path resolve of the detailed metrics: no reply to the previous request",
                {"pathId", tenantPathId.ToString()});
        }

        db.DatabasePathRequestedAt = now;

        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        auto request = MakeHolder<TNavigate>();

        if (const auto& domain = AppData(ctx)->DomainsInfo->Domain) {
            request->DatabaseName = domain->Name;
        }

        request->ResultSet.push_back({});

        auto& entry = request->ResultSet.back();
        entry.TableId.PathId = tenantPathId;
        entry.Operation = TNavigate::EOp::OpPath;
        entry.RequestType = TNavigate::TEntry::ERequestType::ByTableId;
        entry.RedirectRequired = false;

        ctx.Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request));
    }

    void SendDetailedMetricsRegistration(const TString& databasePath,
        TIntrusivePtr<NSysView::IDbDetailedCounters> aggregator, const TActorContext& ctx) {
        NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::NodeMemoryTag());
        ctx.Send(NSysView::MakeSysViewServiceID(ctx.SelfID.NodeId()),
            new NSysView::TEvSysView::TEvRegisterDbDetailedCounters(
                databasePath,
                IsFollower ? NKikimrSysView::TABLETS_FOLLOWERS : NKikimrSysView::TABLETS,
                aggregator));
    }

    void CreateDetailedMetricsAggregator(TDetailedMetricsForDb& db, const TActorContext& ctx) {
        db.Aggregator = CreateNodeDatabaseMetricsAggregator(
            DetailedMetricsGroup,
            db.DatabasePath,
            IsFollower
        );

        YDB_LOG_INFO_CTX(ctx, "Created the detailed metrics aggregator of the database",
            {"databasePath", db.DatabasePath});

        SendDetailedMetricsRegistration(db.DatabasePath, db.Aggregator, ctx);
    }

    void ResetDetailedMetricsAggregator(TPathId pathId, TDetailedMetricsForDb& db, const TActorContext& ctx) {
        if (!db.Aggregator) {
            return;
        }

        NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::NodeMemoryTag());

        // Unregister from the SysView Service before dropping the aggregator
        ctx.Send(NSysView::MakeSysViewServiceID(ctx.SelfID.NodeId()),
            new NSysView::TEvSysView::TEvUnregisterDbDetailedCounters(
                db.DatabasePath,
                IsFollower ? NKikimrSysView::TABLETS_FOLLOWERS : NKikimrSysView::TABLETS));

        for (const auto& [tabletId, byFollower] : db.TabletContributions) {
            for (const auto& [followerId, _] : byFollower) {
                db.Aggregator->ForgetTablet(tabletId, followerId);
            }
        }

        db.TabletContributions.clear();
        db.LatestByPath.clear();
        db.Aggregator = nullptr;

        YDB_LOG_INFO_CTX(ctx, "Dropped the detailed metrics aggregator of the database",
            {"databasePath", db.DatabasePath},
            {"pathId", pathId.ToString()});
    }

    /**
     * Erase db.LatestByPath[path] once no tablet contribution at that path is left, so
     * that a rename or a table drop does not leave a stale "latest identity" wedging
     * that path for the rest of the database's lifetime.
     *
     * O(tablets), but only on a tablet forget or a rename, assumed less often than
     * reports — if this is an issue, mirroring TabletContributions' shape by path is
     * the way to fix it.
     */
    void DropUnreportedPath(TDetailedMetricsForDb& db, const TString& path) {
        const bool stillReported = std::any_of(
            db.TabletContributions.begin(), db.TabletContributions.end(),
            [&path](const auto& tabletContribution) {
                const auto& byFollower = tabletContribution.second;
                return std::any_of(byFollower.begin(), byFollower.end(),
                    [&path](const auto& followerContribution) {
                        return followerContribution.second.TablePath == path;
                    });
            });

        if (!stillReported) {
            db.LatestByPath.erase(path);
        }
    }

    void ForgetTabletDetailedMetrics(ui64 tabletId, ui32 followerId, TPathId tenantPathId) {
        auto itDb = DetailedMetricsByPathId.find(tenantPathId);
        if (itDb == DetailedMetricsByPathId.end()) {
            return;
        }

        auto& db = itDb->second;

        auto itTablet = db.TabletContributions.find(tabletId);
        if (itTablet == db.TabletContributions.end()) {
            return;
        }

        auto itFollower = itTablet->second.find(followerId);
        if (itFollower == itTablet->second.end()) {
            return;
        }

        NProfiling::TMemoryTagScope memoryScope(NDetailedMetrics::NodeMemoryTag());

        // Captured before erasing: DropUnreportedPath needs it once the contribution
        // itself is gone
        const TString path = itFollower->second.TablePath;

        itTablet->second.erase(itFollower);

        if (db.Aggregator) {
            db.Aggregator->ForgetTablet(tabletId, followerId);
        }

        if (itTablet->second.empty()) {
            db.TabletContributions.erase(itTablet);
        }

        DropUnreportedPath(db, path);
    }

    void RemoveDetailedMetricsByPathId(TPathId pathId, const TActorContext& ctx) {
        auto it = DetailedMetricsByPathId.find(pathId);
        if (it == DetailedMetricsByPathId.end()) {
            return;
        }

        ResetDetailedMetricsAggregator(pathId, it->second, ctx);
        DetailedMetricsByPathId.erase(it);
    }

private:
    ::NMonitoring::TDynamicCounterPtr Counters;
    TTabletCountersForTabletTypePtr AllTypes;
    bool IsFollower = false;

    typedef THashMap<TPathId, TIntrusivePtr<TTabletCountersForDb>> TCountersByPathId;
    typedef TMap<TTabletTypes::EType, THolder<TTabletCountersBase>> TAppCountersByTabletType;
    typedef THashMap<TString, TIntrusivePtr<NPrivate::TDbLabeledCounters>> TLabeledCountersByDbPath;
    typedef TMap<std::pair<TTabletTypes::EType, TString>, TAutoPtr<NPrivate::TAggregatedLabeledCounters>> TLabeledCountersByTabletTypeAndGroup;
    typedef THashMap<ui64, std::pair<TAutoPtr<TTabletCountersBase>, TAutoPtr<TTabletCountersBase>>> TQuietTabletCounters;

    TCountersByTabletType CountersByTabletType;
    TCountersByPathId CountersByPathId;
    TActorId DbWatcherActorId;
    TAppCountersByTabletType LimitedAppCounters; // without txs
    TYdbTabletCountersPtr YdbCounters;
    TLabeledCountersByDbPath LabeledDbCounters;
    TLabeledCountersByTabletTypeAndGroup LabeledCountersByTabletTypeAndGroup;
    TQuietTabletCounters QuietTabletCounters;

    bool DbCountersEnabled = false;
    bool DetailedMetricsEnabled = false;

    ::NMonitoring::TDynamicCounterPtr DetailedMetricsGroup;

    THashMap<TPathId, TDetailedMetricsForDb> DetailedMetricsByPathId;
};


TIntrusivePtr<NSysView::IDbCounters> CreateTabletDbCounters(
    ::NMonitoring::TDynamicCounterPtr externalGroup,
    ::NMonitoring::TDynamicCounterPtr internalGroup,
    THolder<TTabletCountersBase> executorCounters,
    ::NMonitoring::TDynamicCounterPtr followerGroup)
{
    return MakeIntrusive<TTabletMon::TTabletCountersForDb>(
        externalGroup, internalGroup, std::move(executorCounters), followerGroup);
}

////////////////////////////////////////////
/// The TTabletCountersAggregatorActor class
////////////////////////////////////////////
class TTabletCountersAggregatorActor : public TActorBootstrapped<TTabletCountersAggregatorActor> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_COUNTERS_AGGREGATOR;
    }

    //
    TTabletCountersAggregatorActor(bool follower);
    virtual ~TTabletCountersAggregatorActor();

    //
    void Bootstrap(const TActorContext &ctx);

    //
    STFUNC(StateWork);

private:
    //
    void HandleWork(TEvTabletCounters::TEvTabletAddCounters::TPtr &ev, const TActorContext &ctx);
    void HandleWork(TEvTabletCounters::TEvTabletCountersForgetTablet::TPtr &ev, const TActorContext &ctx);
    void HandleWork(TEvTabletCounters::TEvTabletLabeledCountersForgetTablet::TPtr &ev, const TActorContext &ctx);
    void HandleWork(TEvTabletCounters::TEvTabletCountersRequest::TPtr &ev, const TActorContext &ctx);
    void HandleWork(TEvTabletCounters::TEvTabletAddLabeledCounters::TPtr &ev, const TActorContext &ctx);
    void HandleWork(TEvTabletCounters::TEvTabletLabeledCountersRequest::TPtr &ev, const TActorContext &ctx);
    void HandleWork(TEvTabletCounters::TEvTabletLabeledCountersResponse::TPtr &ev, const TActorContext &ctx);//from cluster aggregator
    void HandleWork(NMon::TEvHttpInfo::TPtr& ev, const TActorContext &ctx);
    void HandleWakeup(const TActorContext &ctx);
    void HandleWork(TEvTabletCounters::TEvRemoveDatabase::TPtr& ev, const TActorContext& ctx);
    void HandleWork(TEvTabletCounters::TEvTabletSetTableInfo::TPtr& ev, const TActorContext& ctx);
    void HandleWork(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx);

    TString RenderSearch(const TStringBuf relPath, const TString& name) const;

    //
    TAutoPtr<TTabletMon> TabletMon;
    TActorId DbWatcherActorId;
    THashMap<TActorId, std::pair<TActorId, TAutoPtr<NMon::TEvHttpInfo>>> HttpRequestHandlers;
    THashSet<ui32> TabletTypeOfReceivedLabeledCounters;
    bool Follower;
    TInstant LastDetailedReRegister;
};

////////////////////////////////////////////
/// The TTabletCountersAggregatorActor class
////////////////////////////////////////////
TTabletCountersAggregatorActor::TTabletCountersAggregatorActor(bool follower)
    : Follower(follower)
{}

////////////////////////////////////////////
TTabletCountersAggregatorActor::~TTabletCountersAggregatorActor()
{}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::Bootstrap(const TActorContext &ctx) {
    Become(&TThis::StateWork);

    TAppData* appData = AppData(ctx);
    Y_ABORT_UNLESS(!TabletMon);

    // GetEnableDbCounters gates the per-database counters of either role (a
    // SysView feature); the watcher actor itself is also needed by the detailed
    // metrics of EITHER role, so the two features no longer share DbWatcherActorId as
    // a single implicit feature gate (see the DbCountersEnabled member of TTabletMon).
    const bool dbCountersEnabled = appData->FeatureFlags.GetEnableDbCounters();
    const bool detailedMetricsEnabled = appData->FeatureFlags.GetEnableDataShardDetailedMetrics();

    if (dbCountersEnabled || detailedMetricsEnabled) {
        auto callback = MakeIntrusive<TTabletMon::TTabletsDbWatcherCallback>(ctx.ActorSystem(), Follower);
        DbWatcherActorId = ctx.Register(NSysView::CreateDbWatcherActor(callback));
    }

    TabletMon = new TTabletMon(appData->Counters, Follower, DbWatcherActorId,
        dbCountersEnabled, detailedMetricsEnabled, ctx);
    auto mon = appData->Mon;
    if (mon) {
        if (!Follower)
            mon->RegisterActorPage(nullptr, "labeledcounters", "Labeled Counters", false, TActivationContext::ActorSystem(), SelfId(), false);
        else
            mon->RegisterActorPage(nullptr, "followercounters", "Follower Counters", false, TActivationContext::ActorSystem(), SelfId(), false);
        if (!Follower) {
            auto* actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
            mon->RegisterActorPage(actorsMonPage, "tablet_counters_aggregator", "Tablet Counters Aggregator",
                false, TActivationContext::ActorSystem(), SelfId(), false);
        }
    }

    ctx.Schedule(TDuration::Seconds(WAKEUP_TIMEOUT_SECONDS), new TEvents::TEvWakeup());
}


////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvTabletAddCounters::TPtr &ev, const TActorContext &ctx) {
    TEvTabletCounters::TEvTabletAddCounters* msg = ev->Get();
    TabletMon->Apply(msg->TabletID, msg->FollowerId, msg->TabletType, msg->TenantPathId, msg->ExecutorCounters.Get(), msg->AppCounters.Get(), ctx);
    TabletMon->ApplyDetailedMetrics(msg->TabletID, msg->FollowerId, msg->TabletType,
        msg->TenantPathId, msg->ExecutorCounters.Get(), msg->AppCounters.Get(), ctx);
}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWork(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr &ev, const TActorContext &ctx) {
    TabletMon->ResolveDatabasePath(ev->Get()->Request.Get(), ctx);
}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvTabletAddLabeledCounters::TPtr &ev, const TActorContext &ctx) {
    TEvTabletCounters::TEvTabletAddLabeledCounters* msg = ev->Get();
    YDB_LOG_DEBUG_CTX(ctx, "Received labeled counters",
        {"databasePath", msg->LabeledCounters.Get()->GetDatabasePath()},
        {"group", msg->LabeledCounters.Get()->GetGroup()},
        {"tabletTypeLabel", (msg->TabletType == TTabletTypes::PersQueue ? "PQ" : "other")});
    if (msg->LabeledCounters.Get()->GetDatabasePath()) {
        if (msg->TabletType == TTabletTypes::PersQueue) {
            YDB_LOG_DEBUG_CTX(ctx, "Applying labeled counters from database",
                {"databasePath", msg->LabeledCounters.Get()->GetDatabasePath()},
                {"tabletId", msg->TabletID});
            TabletMon->ApplyLabeledDbCounters(msg->LabeledCounters.Get()->GetDatabasePath().GetRef(), msg->TabletID, msg->LabeledCounters.Get(), ctx);
        } else {
            YDB_LOG_ERROR_CTX(ctx, "Labeled counters from unsupported tablet type",
                {"tabletType", msg->TabletType},
                {"databasePath", msg->LabeledCounters.Get()->GetDatabasePath()},
                {"tabletId", msg->TabletID});
            return;
        }
    } else {
        TabletMon->ApplyLabeledCounters(msg->TabletID, msg->TabletType, msg->LabeledCounters.Get());
    }

    TabletTypeOfReceivedLabeledCounters.insert(msg->TabletType);
}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvTabletCountersForgetTablet::TPtr &ev, const TActorContext &ctx) {
    Y_UNUSED(ctx);
    TEvTabletCounters::TEvTabletCountersForgetTablet* msg = ev->Get();
    TabletMon->ForgetTablet(msg->TabletID, msg->TabletType, msg->TenantPathId, msg->FollowerId);
}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvTabletLabeledCountersForgetTablet::TPtr &ev, const TActorContext &ctx) {
    Y_UNUSED(ctx);
    const auto* msg = ev->Get();
    TabletMon->ForgetLabeledCounters(msg->TabletID, msg->TabletType);
}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvTabletCountersRequest::TPtr &ev, const TActorContext &ctx) {
    TEvTabletCounters::TEvTabletCountersRequest* msg = ev->Get();
    TAutoPtr<TEvTabletCounters::TEvTabletCountersResponse> resp = new TEvTabletCounters::TEvTabletCountersResponse();
    TabletMon->Query(msg->Record, resp->Record);
    ctx.Send(ev->Sender, resp.Release(), 0, ev->Cookie);
}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvTabletLabeledCountersRequest::TPtr &ev, const TActorContext &ctx) {
    TEvTabletCounters::TEvTabletLabeledCountersRequest* msg = ev->Get();
    TAutoPtr<TEvTabletCounters::TEvTabletLabeledCountersResponse> resp = new TEvTabletCounters::TEvTabletLabeledCountersResponse();
    TabletMon->QueryLabeledCounters(msg->Record, resp->Record, ctx);
    ctx.Send(ev->Sender, resp.Release(), 0, ev->Cookie);
}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvTabletLabeledCountersResponse::TPtr &ev, const TActorContext &ctx) {
    auto& response = ev->Get()->Record;

    auto it = HttpRequestHandlers.find(ev->Sender);
    if (it == HttpRequestHandlers.end())
        return;
    TString html;
    TStringOutput oss(html);
    ::NMonitoring::TDynamicCounters counters;
    const auto& params = it->second.second->Request.GetParams();
    TString reqTabletType = params.Get("type");

    auto mainGroup = counters.GetSubgroup("user_counters", reqTabletType);

    bool parsePQTopic = params.Has("parse_pq");
    ui32 version = 0;
    if (parsePQTopic) {
        TryFromString(params.Get("parse_pq"), version);
    }

    for (ui32 i = 0; i < response.LabeledCountersByGroupSize(); ++i) {
        const auto ucByGroup = response.GetLabeledCountersByGroup(i);
        TVector<TString> groups;
        TVector<TString> groupNames;
        Y_ABORT_UNLESS(ucByGroup.GetDelimiter() == "/");
        StringSplitter(ucByGroup.GetGroup()).Split('/').SkipEmpty().Collect(&groups);

        if (parsePQTopic) {
            bool skip = false;
            for (ui32 j = 0; j < groups.size(); ++j) {
                if (groups[j] == "total") {
                    skip = true;
                    break;
                }
            }
            if (skip)
                continue;
        }

        StringSplitter(ucByGroup.GetGroupNames()).Split('/').SkipEmpty().Collect(&groupNames);
        Y_ABORT_UNLESS(groups.size() == groupNames.size(), "%s and %s", ucByGroup.GetGroup().c_str(), ucByGroup.GetGroupNames().c_str());
        auto group = mainGroup;
        for (ui32 j = 0; j < groups.size(); ++j) {
            if (parsePQTopic) {
                groupNames[j] = TString(1, toupper(groupNames[j][0])) + groupNames[j].substr(1);
                if (groupNames[j] == "Topic") {
                    if (NPersQueue::CorrectName(groups[j])) {
                        TString dc = to_title(TString{NPersQueue::GetDC(groups[j])});
                        TString producer = NPersQueue::GetProducer(groups[j]);
                        TString topic = NPersQueue::GetRealTopic(groups[j]);
                        group = group->GetSubgroup("OriginDC", dc);
                        if (version > 1) {
                            topic = NPersQueue::GetTopicPath(groups[j]);
                            producer = NPersQueue::GetAccount(groups[j]);
                            group = group->GetSubgroup("Account", producer);
                            group = group->GetSubgroup("TopicPath", topic);
                        } else {
                            group = group->GetSubgroup("Producer", producer);
                            group = group->GetSubgroup("Topic", topic);
                        }
                    } else {
                        if (version > 1) {
                            group = group->GetSubgroup("OriginDC", "unknown");
                            group = group->GetSubgroup("Account", "unknown");
                            group = group->GetSubgroup("TopicPath", groups[j]);
                        } else {
                            group = group->GetSubgroup("OriginDC", "unknown");
                            group = group->GetSubgroup("Producer", "unknown");
                            group = group->GetSubgroup("Topic", groups[j]);
                        }
                    }
                    continue;
                }
                if (groupNames[j] == "Client") {
                    group = group->GetSubgroup("ConsumerPath", NPQ::MetricsConsumerName(groups[j]));
                    continue;
                }
            }
            group = group->GetSubgroup(groupNames[j], groups[j]);
        }
        for (ui32 j = 0; j < ucByGroup.LabeledCounterSize(); ++j) {
            const auto& uc = ucByGroup.GetLabeledCounter(j);
            bool deriv = (uc.GetType() == TLabeledCounterOptions::CT_DERIV);
            TString counterName = uc.GetName();
            if (parsePQTopic && counterName.StartsWith("PQ/")) {
                counterName = counterName.substr(3);
            }
            *group->GetCounter(counterName, deriv).Get() = uc.GetValue();
        }
    }

    bool json = params.Has("json");
    bool spack = params.Has("spack");
    if (json) {
        oss << NMonitoring::HTTPOKJSON;
        auto encoder = NMonitoring::CreateEncoder(&oss, NMonitoring::EFormat::JSON);
        counters.Accept(TString(), TString(), *encoder);
    } else if (spack) {
        oss.Write(NMonitoring::HTTPOKSPACK);
        auto encoder = NMonitoring::CreateEncoder(&oss, NMonitoring::EFormat::SPACK);
        counters.Accept(TString(), TString(), *encoder);
    } else {
        counters.OutputHtml(oss);
    }
    oss.Flush();
    ctx.Send(it->second.first, new NMon::TEvHttpInfoRes(html, 0, (json || spack) ? NMon::TEvHttpInfoRes::Custom : NMon::TEvHttpInfoRes::Html));
    HttpRequestHandlers.erase(it);
}


////////////////////////////////////////////
void TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvRemoveDatabase::TPtr& ev, const TActorContext& ctx) {
    TabletMon->RemoveTabletsByPathId(ev->Get()->PathId, ctx);
    TabletMon->RemoveTabletsByDbPath(ev->Get()->DbPath);
}

////////////////////////////////////////////
void TTabletCountersAggregatorActor::HandleWork(TEvTabletCounters::TEvTabletSetTableInfo::TPtr& ev, const TActorContext& ctx) {
    TabletMon->SetTableInfo(*ev->Get(), ctx);
}

////////////////////////////////////////////
TString TTabletCountersAggregatorActor::RenderSearch(const TStringBuf relPath, const TString& name) const {
    TStringStream str;

    HTML(str) {
        const bool isIndex = !relPath || relPath == "/";

        DIV_CLASS("page-header") {
            TAG(TH3) {
                str << "Counter search";
            }
        }

        DIV_CLASS("alert alert-info") {
            UL_CLASS("list-unstyled") {
                LI() {
                    str << "The search is performed by certain types of counters:";
                    UL() {
                        LI() { str << "Simple."; }
                        LI() { str << "Cumulative."; }
                    }
                }
                LI() { str << "The search stops when the first match for each tablet type is found. It is recommended to specify the full name of the counter."; }
                LI() { str << "The instantaneous values of the counter are displayed."; }
            }
        }

        FORM_CLASS("form-horizontal") {
            DIV_CLASS("form-group") {
                LABEL_CLASS_FOR("col-sm-2 control-label", "name") {
                    str << "Counter name";
                }
                DIV_CLASS("col-sm-8") {
                    str << "<input type='text' id='name' name='name' class='form-control' placeholder='DataShard/TxCompleteLag' value='" << name << "'>";
                }
                DIV_CLASS("col-sm-2") {
                    const auto action = isIndex ? "tablet_counters_aggregator/search" : "";
                    str << "<button type='submit' formaction='" << action << "' class='btn btn-primary'>"
                        << "Find"
                    << "</button>";
                }
            }
        }

        if (!isIndex && name) {
            TABLE_CLASS("table table-sortable") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() { str << "#"; }
                        TABLEH() { str << "Name"; }
                        TABLEH() { str << "Tablet ID"; }
                        TABLEH() { str << "Value"; }
                    }
                }
                TABLEBODY() {
                    int i = 1;
                    for (const auto& x : TabletMon->Find(name)) {
                        TABLER() {
                            TABLED() { str << i++; }
                            TABLED() { str << x.Name; }
                            TABLED() { str << "<a href='../../tablets?TabletID=" << x.TabletId << "'>" << x.TabletId << "</a>"; }
                            TABLED() { str << x.Value; }
                        }
                    }
                }
            }
        }
    }

    return str.Str();
}

void TTabletCountersAggregatorActor::HandleWork(NMon::TEvHttpInfo::TPtr &ev, const TActorContext &ctx) {
    const auto& request = ev->Get()->Request;
    const auto& params = request.GetParams();

    if (request.GetPath().StartsWith("/actors/tablet_counters_aggregator")) {
        return (void)ctx.Send(ev->Sender, new NMon::TEvHttpInfoRes(RenderSearch(request.GetPathInfo(), params.Get("name"))));
    }

    TString reqTabletType = params.Get("type");
    ui32 workers = 0;
    TryFromString(params.Get("workers"), workers);
    for (ui32 tabletType = 0; tabletType < TTabletTypes::UserTypeStart; ++tabletType) {
        if (!NKikimrTabletBase::TTabletTypes::EType_IsValid(tabletType))
            continue;
        TString tabletTypeStr = TTabletTypes::TypeToStr((TTabletTypes::EType)tabletType);
        if (tabletTypeStr == reqTabletType) {
            TActorId handler = CreateClusterLabeledCountersAggregator(ctx.SelfID, (TTabletTypes::EType)tabletType, ctx, 1, "", workers);
            HttpRequestHandlers.insert(std::make_pair(handler, std::make_pair(ev->Sender, ev->Release())));
            return;
        }
    }
    // reaching this point means that this tablet type is unknown, response with nothing
    TString html;
    for (const auto& tabletType: TabletTypeOfReceivedLabeledCounters) {
        TString tabletTypeStr = TTabletTypes::TypeToStr((TTabletTypes::EType)tabletType);
        html += "<a href=\"?type=" + tabletTypeStr + "\">" + tabletTypeStr + " labeled counters</a><br>";
        html += "<a href=\"?type=" + tabletTypeStr + "&json=1\">" + tabletTypeStr + " labeled counters as json</a><br>";
        html += "<a href=\"?type=" + tabletTypeStr + "&spack=1\">" + tabletTypeStr + " labeled counters as spack</a><br>";
    }
    ctx.Send(ev->Sender, new NMon::TEvHttpInfoRes(html));
}

////////////////////////////////////////////
void
TTabletCountersAggregatorActor::HandleWakeup(const TActorContext &ctx) {

    TabletMon->RecalcAll();

    // The SysView Service holds its detailed counters registrations in memory only, so a
    // restart of that actor would otherwise silently stop detailed counters for every
    // database on this node. Re-announcing is idempotent - the service overwrites by
    // (database, service) key - so a coarse heartbeat is enough to heal it.
    const TInstant now = ctx.Now();
    if (now - LastDetailedReRegister >= DETAILED_REREGISTER_TIMEOUT) {
        LastDetailedReRegister = now;
        TabletMon->ReRegisterDetailedMetricsAggregators(ctx);
    }

    ctx.Schedule(TDuration::Seconds(WAKEUP_TIMEOUT_SECONDS), new TEvents::TEvWakeup());
}

////////////////////////////////////////////
/// public state functions
////////////////////////////////////////////
STFUNC(TTabletCountersAggregatorActor::StateWork) {
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvTabletCounters::TEvTabletAddCounters, HandleWork);
        HFunc(TEvTabletCounters::TEvTabletCountersForgetTablet, HandleWork);
        HFunc(TEvTabletCounters::TEvTabletLabeledCountersForgetTablet, HandleWork);
        HFunc(TEvTabletCounters::TEvTabletCountersRequest, HandleWork);
        HFunc(TEvTabletCounters::TEvTabletAddLabeledCounters, HandleWork);
        HFunc(TEvTabletCounters::TEvTabletLabeledCountersRequest, HandleWork);
        HFunc(TEvTabletCounters::TEvTabletLabeledCountersResponse, HandleWork); //from cluster aggregator, for http requests
        HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleWork);
        HFunc(TEvTabletCounters::TEvRemoveDatabase, HandleWork);
        HFunc(TEvTabletCounters::TEvTabletSetTableInfo, HandleWork);
        HFunc(NMon::TEvHttpInfo, HandleWork);
        CFunc(TEvents::TSystem::Wakeup, HandleWakeup);

        // HFunc(TEvents::TEvPoisonPill, Handle); // we do not need PoisonPill for the actor
    }
}

////////////////////////////////////////////

static ui32 AGGREGATOR_TIMEOUT_SECONDS = 60;

IActor*
CreateTabletCountersAggregator(bool follower) {
    return new TTabletCountersAggregatorActor(follower);
}

void TabletCountersForgetTablet(ui64 tabletId, TTabletTypes::EType tabletType, TPathId tenantPathId, bool follower, TActorIdentity identity, ui32 followerId) {
    const TActorId countersAggregator = MakeTabletCountersAggregatorID(identity.NodeId(), follower);
    identity.Send(countersAggregator, new TEvTabletCounters::TEvTabletCountersForgetTablet(tabletId, tabletType, tenantPathId, followerId));
}

///////////////////////////////////////////

TString ReplaceDelimiter(const TString& groups) {
    TString res;
    for (const auto& c : groups) {
        if (c == '|') {
            res += '/';
        } else {
            res += c;
        }
    }
    return res;
}

void PreProcessResponse(TEvTabletCounters::TEvTabletLabeledCountersResponse* response) {
    auto& record = response->Record;
    for (auto & lc : (*record.MutableLabeledCountersByGroup())) {
        if (lc.GetDelimiter() == "/") continue;
        if (lc.GetDelimiter() == "|") { //convert
            TString group = ReplaceDelimiter(lc.GetGroup());
            lc.SetGroup(group);
            if (lc.HasGroupNames()) {
                TString groupNames = ReplaceDelimiter(lc.GetGroupNames());
                lc.SetGroupNames(groupNames);
            }
        }
        lc.SetDelimiter("/");
    }
}

class TClusterLabeledCountersAggregatorActorV1 : public TActorBootstrapped<TClusterLabeledCountersAggregatorActorV1> {
private:
    using TBase = TActorBootstrapped<TClusterLabeledCountersAggregatorActorV1>;
    TActorId Initiator;
    TTabletTypes::EType TabletType;
    ui32 NodesRequested;
    ui32 NodesReceived;
    THashMap<ui32, TAutoPtr<TEvTabletCounters::TEvTabletLabeledCountersResponse>> PerNodeResponse;
    ui32 NumWorkers;
    ui32 WorkerId;
    std::optional<NActors::NInterconnect::TSubscriptionManager> SessionSubscriptions;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_COUNTERS_AGGREGATOR;
    }

    //
    TClusterLabeledCountersAggregatorActorV1(const TActorId& parentActor, const TTabletTypes::EType tabletType, ui32 numWorkers = 0, ui32 workerId = 0)
        : Initiator(parentActor)
        , TabletType(tabletType)
        , NodesRequested(0)
        , NodesReceived(0)
        , NumWorkers(numWorkers)
        , WorkerId(workerId) //if NumWorkers is zero, then WorkerId is treat as desired number of workers
    {
    }

    void SendRequest(ui32 nodeId, const TActorContext &ctx) {
        TActorId aggregatorServiceId = MakeTabletCountersAggregatorID(nodeId);
        TAutoPtr<TEvTabletCounters::TEvTabletLabeledCountersRequest> request(new TEvTabletCounters::TEvTabletLabeledCountersRequest());
        request->Record.SetTabletType(TabletType);
        request->Record.SetVersion(1);
        ui32 flags = IEventHandle::FlagTrackDelivery;
        if (nodeId != ctx.SelfID.NodeId()) {
            SessionSubscriptions->Arm(nodeId, TActivationContext::InterconnectProxy(nodeId));
            flags |= IEventHandle::FlagSubscribeOnSession;
        }
        ctx.Send(aggregatorServiceId, request.Release(), flags, nodeId);
        YDB_LOG_INFO_CTX(ctx, "Sent request to node",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});
        ++NodesRequested;
    }

    void Bootstrap(const TActorContext& ctx) {
        SessionSubscriptions.emplace(TActorIdentity(ctx.SelfID));
        if (NumWorkers > 0) {
            const TActorId nameserviceId = GetNameserviceActorId();
            ctx.Send(nameserviceId, new TEvInterconnect::TEvListNodes());
            TBase::Become(&TThis::StateRequestedBrowse);
            ctx.Schedule(TDuration::Seconds(AGGREGATOR_TIMEOUT_SECONDS), new TEvents::TEvWakeup());
            YDB_LOG_INFO_CTX(ctx, "Started cluster aggregation request v1",
                {"initiator", Initiator},
                {"selfId", ctx.SelfID},
                {"workerId", WorkerId});
        } else {
            YDB_LOG_INFO_CTX(ctx, "Spawning worker actors v1",
                {"selfId", ctx.SelfID});
            for (ui32 i = 0; i < WorkerId; ++i) {
                ctx.Register(new TClusterLabeledCountersAggregatorActorV1(ctx.SelfID, TabletType, WorkerId, i));
            }
            NodesRequested = WorkerId;
            TBase::Become(&TThis::StateRequested);
        }
    }

    STFUNC(StateRequestedBrowse) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvInterconnect::TEvNodesInfo, HandleBrowse);
            CFunc(TEvents::TSystem::Wakeup, HandleTimeout);
        }
    }

    STFUNC(StateRequested) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTabletCounters::TEvTabletLabeledCountersResponse, HandleResponse);
            HFunc(TEvents::TEvUndelivered, Undelivered);
            HFunc(TEvInterconnect::TEvNodeConnected, Connected);
            HFunc(TEvInterconnect::TEvNodeDisconnected, Disconnected);
            CFunc(TEvents::TSystem::Wakeup, HandleTimeout);
        }
    }

    void HandleBrowse(TEvInterconnect::TEvNodesInfo::TPtr &ev, const TActorContext &ctx) {
        const TEvInterconnect::TEvNodesInfo* nodesInfo = ev->Get();
        Y_ABORT_UNLESS(!nodesInfo->Nodes.empty());
        ui32 i = 0;
        for (const auto& ni : nodesInfo->Nodes) {
            ++i;
            if (i % NumWorkers == WorkerId) {
                SendRequest(ni.NodeId, ctx);
            }
        }
        if (NodesRequested > 0) {
            TBase::Become(&TThis::StateRequested);
        } else {
            ReplyAndDie(ctx);
        }
    }

    void Undelivered(TEvents::TEvUndelivered::TPtr &ev, const TActorContext &ctx) {
        ui32 nodeId = ev.Get()->Cookie;
        YDB_LOG_INFO_CTX(ctx, "Request undelivered to node",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});
        if (SessionSubscriptions->IsSubscribed(nodeId)) {
            SessionSubscriptions->Unsubscribe(nodeId);
        }
        if (PerNodeResponse.emplace(nodeId, nullptr).second) {
            NodeResponseReceived(ctx);
        }
    }

    void Connected(TEvInterconnect::TEvNodeConnected::TPtr &ev, const TActorContext&) {
        SessionSubscriptions->Handle(ev);
    }

    void Disconnected(TEvInterconnect::TEvNodeDisconnected::TPtr &ev, const TActorContext &ctx) {
        ui32 nodeId = ev->Get()->NodeId;
        YDB_LOG_INFO_CTX(ctx, "Node disconnected",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});
        SessionSubscriptions->Handle(ev);
        if (PerNodeResponse.emplace(nodeId, nullptr).second) {
            NodeResponseReceived(ctx);
        }
    }

    void HandleResponse(TEvTabletCounters::TEvTabletLabeledCountersResponse::TPtr &ev, const TActorContext &ctx) {
        ui64 nodeId = ev.Get()->Cookie;
        YDB_LOG_INFO_CTX(ctx, "Received response from node",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});
        if (SessionSubscriptions->IsSubscribed(nodeId)) {
            SessionSubscriptions->Unsubscribe(nodeId);
        }
        PreProcessResponse(ev->Get());
        PerNodeResponse[nodeId] = ev->Release();
        NodeResponseReceived(ctx);
    }

    void NodeResponseReceived(const TActorContext &ctx) {
        ++NodesReceived;
        if (NodesReceived >= NodesRequested) {
            ReplyAndDie(ctx);
        }
    }

    void HandleTimeout(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Aggregation request timed out");
        ReplyAndDie(ctx);
    }

    void ReplyAndDie(const TActorContext& ctx) {
        TAutoPtr<TEvTabletCounters::TEvTabletLabeledCountersResponse> response(new TEvTabletCounters::TEvTabletLabeledCountersResponse);

        YDB_LOG_INFO_CTX(ctx, "All node responses received, sending reply",
            {"selfId", ctx.SelfID});

        TVector<ui8> types;
        TVector<ui8> aggrFuncs;
        TVector<const char*> names;
        ui32 metaInfoCount = 0;
        THashMap<TString, TAutoPtr<TTabletLabeledCountersBase>> groupsToLabeledCounter;
        THashMap<TString, std::pair<ui32,ui32>> startPos;
        THashMap<TString, TString> groupToNames;
        for (auto& resp : PerNodeResponse) {
            if (!resp.second)
                continue;
            for (ui32 i = 0; i < resp.second->Record.LabeledCountersByGroupSize(); ++i) {
                const auto& labeledCounterByGroup = resp.second->Record.GetLabeledCountersByGroup(i);
                const TString& group = labeledCounterByGroup.GetGroup();
                if (startPos.find(group) != startPos.end())
                    continue;
                ui32 count = labeledCounterByGroup.LabeledCounterSize();
                for (ui32 j = 0; j < count; ++j) {
                    const auto& labeledCounter = labeledCounterByGroup.GetLabeledCounter(j);
                    names.push_back(labeledCounter.GetName().c_str());
                    aggrFuncs.push_back(labeledCounter.GetAggregateFunc());
                    types.push_back(labeledCounter.GetType());
                }
                startPos[group] = std::make_pair(metaInfoCount, count);
                groupToNames[group] = labeledCounterByGroup.GetGroupNames();
                metaInfoCount += count;
            }
        }
        for (auto& resp : PerNodeResponse) {
            if (!resp.second)
                continue;
            // TODO: labeledCounterByGroup must have as key group + groupToNames[group] -
            // in case of aggregation (changing group to total/total/total)
            // keys may be equal for different metrics types
            for (ui32 i = 0; i < resp.second->Record.LabeledCountersByGroupSize(); ++i) {
                const auto& labeledCounterByGroup = resp.second->Record.GetLabeledCountersByGroup(i);
                const TString& originalGroup = labeledCounterByGroup.GetGroup();
                ui32 count = Min<ui32>(startPos[originalGroup].second, labeledCounterByGroup.LabeledCounterSize());
                ui32 sp = startPos[originalGroup].first;
                TAutoPtr<TTabletLabeledCountersBase> labeledCounters(
                    new TTabletLabeledCountersBase(count, names.begin() + sp, types.begin() + sp,
                                                   aggrFuncs.begin() + sp, originalGroup, nullptr, 0));
                for (ui32 j = 0; j < count; ++j) {
                    const auto& labeledCounter = labeledCounterByGroup.GetLabeledCounter(j);
                    labeledCounters->GetCounters()[j] = labeledCounter.GetValue();
                    labeledCounters->GetIds()[j] = labeledCounter.GetId();
                }

                TVector<TString> aggrGroups;
                TVector<TString> groupParts, groupParts2;
                StringSplitter(originalGroup).Split('/').SkipEmpty().Collect(&groupParts);
                Y_ABORT_UNLESS(groupParts.size() > 0);
                groupParts2 = groupParts;
                ui32 changePos = groupParts.size();
                TString group = originalGroup;
                do { //repors for user/topic  user/total; total;total
                    auto& aggr = groupsToLabeledCounter[group];
                    groupToNames[group] = groupToNames[originalGroup];
                    if (aggr == nullptr) {
                        aggr = new TTabletLabeledCountersBase(*labeledCounters);
                    } else {
                        aggr->AggregateWith(*labeledCounters);
                    }
                    if (changePos > 0) {
                        --changePos;
                        groupParts[changePos] = "total";
                        group = "";
                        for (auto& g: groupParts) {
                            if (!group.empty()) group += '/';
                            group += g;
                        }
                    } else
                        break;
                } while (true);
                for (changePos = 0; changePos + 1 < groupParts.size(); ++changePos) {
                    groupParts2[changePos] = "total";
                    group = "";
                    for (auto& g: groupParts2) {
                        if (!group.empty()) group += '/';
                        group += g;
                    }
                    auto& aggr = groupsToLabeledCounter[group];
                    groupToNames[group] = groupToNames[originalGroup];
                    if (aggr == nullptr) {
                        aggr = new TTabletLabeledCountersBase(*labeledCounters);
                    } else {
                        aggr->AggregateWith(*labeledCounters);
                    }
                }

            }
            response->Record.AddNodes(resp.first);
        }
        ui32 numGroups = 0, numCounters = 0;
        for (auto& g : groupsToLabeledCounter) {
            auto& labeledCounterByGroup = *response->Record.AddLabeledCountersByGroup();
            labeledCounterByGroup.SetGroup(g.first);
            labeledCounterByGroup.SetGroupNames(groupToNames[g.first]);
            labeledCounterByGroup.SetDelimiter("/"); //TODO: change to "|"
            ++numGroups;
            for (ui32 i = 0; i < g.second->GetCounters().Size(); ++i) {
                if (g.second->GetTypes()[i] == TLabeledCounterOptions::CT_TIMELAG && g.second->GetCounters()[i].Get() == Max<i64>()) { //this means no data, do not report it
                    continue;
                }
                ++numCounters;
                auto& labeledCounter = *labeledCounterByGroup.AddLabeledCounter();
                switch(g.second->GetTypes()[i]) {
                    case TLabeledCounterOptions::CT_SIMPLE:
                    case TLabeledCounterOptions::CT_DERIV:
                        labeledCounter.SetValue(g.second->GetCounters()[i].Get());
                        break;
                    case TLabeledCounterOptions::CT_TIMELAG: {
                        ui64 milliSeconds = TAppData::TimeProvider->Now().MilliSeconds();
                        labeledCounter.SetValue(milliSeconds > g.second->GetCounters()[i].Get() ? milliSeconds - g.second->GetCounters()[i].Get() : 0);
                        break;
                        }
                    default:
                        Y_ABORT("unknown type");
                }
                labeledCounter.SetAggregateFunc(NKikimr::TLabeledCounterOptions::EAggregateFunc(g.second->GetAggrFuncs()[i]));
                labeledCounter.SetType(NKikimr::TLabeledCounterOptions::ECounterType(g.second->GetTypes()[i]));
                labeledCounter.SetId(g.second->GetIds()[i].Get());
                labeledCounter.SetName(g.second->GetCounterName(i));
            }
        }
        YDB_LOG_INFO_CTX(ctx, "Request processed",
            {"numGroups", numGroups},
            {"numCounters", numCounters},
            {"selfId", ctx.SelfID},
            {"initiator", Initiator});
        ui64 cookie = NumWorkers ? WorkerId : 0;
        ctx.Send(Initiator, response.Release(), 0, cookie);
        TBase::Die(ctx);
    }
};


class TClusterLabeledCountersAggregatorActorV2 : public TActorBootstrapped<TClusterLabeledCountersAggregatorActorV2> {
protected:
    using TBase = TActorBootstrapped<TClusterLabeledCountersAggregatorActorV2>;
    THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse> Response;
    TTabletLabeledCountersResponseContext ResponseContext;
    TActorId Initiator;
    TTabletTypes::EType TabletType;
    ui32 NodesRequested;
    ui32 NodesReceived;
    THashMap<ui32, THolder<TEvTabletCounters::TEvTabletLabeledCountersResponse>> PerNodeResponse;
    TString Group;
    ui32 NumWorkers;
    ui32 WorkerId;
    std::optional<NActors::NInterconnect::TSubscriptionManager> SessionSubscriptions;

    TMerger Merger;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_COUNTERS_AGGREGATOR;
    }

    TClusterLabeledCountersAggregatorActorV2(const TActorId& parentActor, const TTabletTypes::EType tabletType,
                                             const TString& group, ui32 numWorkers = 0, ui32 workerId = 0)
        : Response(new TEvTabletCounters::TEvTabletLabeledCountersResponse())
        , ResponseContext(Response->Record)
        , Initiator(parentActor)
        , TabletType(tabletType)
        , NodesRequested(0)
        , NodesReceived(0)
        , Group(group)
        , NumWorkers(numWorkers)
        , WorkerId(workerId)
        , Merger(Response, ResponseContext)
    {}

    void SendRequest(ui32 nodeId, const TActorContext &ctx) {
        TActorId aggregatorServiceId = MakeTabletCountersAggregatorID(nodeId);
        TAutoPtr<TEvTabletCounters::TEvTabletLabeledCountersRequest> request(new TEvTabletCounters::TEvTabletLabeledCountersRequest());
        request->Record.SetVersion(2);
        request->Record.SetTabletType(TabletType);
        if (!Group.empty()) {
            request->Record.SetGroup(Group);
        }
        // TODO: what if it's empty
        ui32 flags = IEventHandle::FlagTrackDelivery;
        if (nodeId != ctx.SelfID.NodeId()) {
            SessionSubscriptions->Arm(nodeId, TActivationContext::InterconnectProxy(nodeId));
            flags |= IEventHandle::FlagSubscribeOnSession;
        }
        ctx.Send(aggregatorServiceId, request.Release(), flags, nodeId);
        YDB_LOG_INFO_CTX(ctx, "Sent request to node",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});
        ++NodesRequested;
    }

    void Bootstrap(const TActorContext& ctx) {
        SessionSubscriptions.emplace(TActorIdentity(ctx.SelfID));
        if (NumWorkers > 0) {
            const TActorId nameserviceId = GetNameserviceActorId();
            ctx.Send(nameserviceId, new TEvInterconnect::TEvListNodes());
            TBase::Become(&TThis::StateRequestedBrowse);
            ctx.Schedule(TDuration::Seconds(AGGREGATOR_TIMEOUT_SECONDS), new TEvents::TEvWakeup());
            YDB_LOG_INFO_CTX(ctx, "Started cluster aggregation request v2",
                {"initiator", Initiator},
                {"selfId", ctx.SelfID},
                {"workerId", WorkerId});
        } else {
            YDB_LOG_INFO_CTX(ctx, "Spawning worker actors v2",
                {"selfId", ctx.SelfID});
            for (ui32 i = 0; i < WorkerId; ++i) {
                ctx.Register(new TClusterLabeledCountersAggregatorActorV2(ctx.SelfID, TabletType, Group, WorkerId, i));
            }
            NodesRequested = WorkerId;
            TBase::Become(&TThis::StateRequested);
        }
    }

    STFUNC(StateRequestedBrowse) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvInterconnect::TEvNodesInfo, HandleBrowse);
            CFunc(TEvents::TSystem::Wakeup, HandleTimeout);
        }
    }

    STFUNC(StateRequested) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTabletCounters::TEvTabletLabeledCountersResponse, HandleResponse);
            HFunc(TEvents::TEvUndelivered, Undelivered);
            HFunc(TEvInterconnect::TEvNodeConnected, Connected);
            HFunc(TEvInterconnect::TEvNodeDisconnected, Disconnected);
            CFunc(TEvents::TSystem::Wakeup, HandleTimeout);
        }
    }

    void HandleBrowse(TEvInterconnect::TEvNodesInfo::TPtr &ev, const TActorContext &ctx) {
        const TEvInterconnect::TEvNodesInfo* nodesInfo = ev->Get();
        Y_ABORT_UNLESS(!nodesInfo->Nodes.empty());
        ui32 i = 0;
        for (const auto& ni : nodesInfo->Nodes) {
            ++i;
            if (i % NumWorkers == WorkerId) {
                SendRequest(ni.NodeId, ctx);
            }
        }
        if (NodesRequested > 0) {
            TBase::Become(&TThis::StateRequested);
        } else {
            ReplyAndDie(ctx);
        }
    }

    void Undelivered(TEvents::TEvUndelivered::TPtr &ev, const TActorContext &ctx) {
        ui32 nodeId = ev.Get()->Cookie;
        YDB_LOG_INFO_CTX(ctx, "Request undelivered to node",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});
        if (SessionSubscriptions->IsSubscribed(nodeId)) {
            SessionSubscriptions->Unsubscribe(nodeId);
        }
        if (PerNodeResponse.emplace(nodeId, nullptr).second) {
            NodeResponseReceived(ctx);
        }
    }

    void Connected(TEvInterconnect::TEvNodeConnected::TPtr &ev, const TActorContext&) {
        SessionSubscriptions->Handle(ev);
    }

    void Disconnected(TEvInterconnect::TEvNodeDisconnected::TPtr &ev, const TActorContext &ctx) {
        ui32 nodeId = ev->Get()->NodeId;
        YDB_LOG_INFO_CTX(ctx, "Node disconnected",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});
        SessionSubscriptions->Handle(ev);
        if (PerNodeResponse.emplace(nodeId, nullptr).second) {
            NodeResponseReceived(ctx);
        }
    }

    void HandleResponse(TEvTabletCounters::TEvTabletLabeledCountersResponse::TPtr &ev, const TActorContext &ctx) {
        ui64 nodeId = ev.Get()->Cookie;
        YDB_LOG_INFO_CTX(ctx, "Received response from node",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});
        if (SessionSubscriptions->IsSubscribed(nodeId)) {
            SessionSubscriptions->Unsubscribe(nodeId);
        }
        PreProcessResponse(ev->Get());

        auto [it, emplaced] = PerNodeResponse.emplace(nodeId, ev->Release().Release());
        YDB_LOG_INFO_CTX(ctx, "Merged response from node",
            {"nodeId", nodeId},
            {"selfId", ctx.SelfID});

        if (emplaced) {
            Merger.Merge(it->second->Record);
            NodeResponseReceived(ctx);
        }
    }

    void NodeResponseReceived(const TActorContext &ctx) {
        ++NodesReceived;
        if (NodesReceived >= NodesRequested) {
            ReplyAndDie(ctx);
        }
    }

    void HandleTimeout(const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Aggregation request timed out");
        ReplyAndDie(ctx);
    }

    virtual void ReplyAndDie(const TActorContext& ctx) {
        YDB_LOG_INFO_CTX(ctx, "Request processed",
            {"selfId", ctx.SelfID},
            {"initiator", Initiator});
        ui64 cookie = NumWorkers ? WorkerId : 0;
        ctx.Send(Initiator, Response.Release(), 0, cookie);
        TBase::Die(ctx);
    }
};

class TClusterLabeledCountersAggregatorActorV3 : public TClusterLabeledCountersAggregatorActorV2 {
public:
    TClusterLabeledCountersAggregatorActorV3(const TActorId& parentActor, const TTabletTypes::EType tabletType,
                                             const TString& group, ui32 numWorkers = 0, ui32 workerId = 0)
            : TClusterLabeledCountersAggregatorActorV2(parentActor, tabletType, group, numWorkers, workerId)
    {}

    void ReplyAndDie(const TActorContext& ctx) override {
        YDB_LOG_INFO_CTX(ctx, "Request processed",
            {"selfId", ctx.SelfID},
            {"initiator", Initiator});
        ui64 cookie = NumWorkers ? WorkerId : 0;
        for (auto& counters : *Response->Record.MutableLabeledCountersByGroup()) {
            TVector<TString> groups;
            StringSplitter(counters.GetGroup()).SplitByString(counters.GetDelimiter()).SkipEmpty().Collect(&groups);
            TStringBuf ff;
            TString topic = "";
            TString dc = "";
            TString res;
            if (groups.size() == 1) { //topic case
                ff = groups[0];
            } else if (groups.size() == 3) { //client important topic
                res = NPQ::MetricsConsumerName(groups[0]) + "|" + groups[1] + "|";
                ff = groups[2];
            } else {
                continue;
            }
            if (ff.empty())
                continue;
            TStringBuf tmp(ff.NextTok('.'));
            if (tmp != "rt3")
                continue;
            dc = TString(ff.NextTok("--"));
            if (dc.empty())
                continue;
            if (ff.empty())
                continue;
            topic = NPersQueue::ConvertOldTopicName(TString(ff));
            res += topic + "|" + dc;
            counters.SetGroup(res);
            counters.SetDelimiter("|");
        }
        ctx.Send(Initiator, Response.Release(), 0, cookie);
        TBase::Die(ctx);
    }
};

IActor* CreateClusterLabeledCountersAggregatorActor(const TActorId& parentActor,
    TTabletTypes::EType tabletType, ui32 version, const TString& group, const ui32 totalWorkersCount) {
    const auto numWorkers = totalWorkersCount == 0 ? 1 : 0;
    switch (version) {
    case 1:
        return new TClusterLabeledCountersAggregatorActorV1(parentActor, tabletType, numWorkers,
                                                            totalWorkersCount);
    case 2:
        return new TClusterLabeledCountersAggregatorActorV2(parentActor, tabletType, group, numWorkers,
                                                            totalWorkersCount);
    case 3:
        return new TClusterLabeledCountersAggregatorActorV3(parentActor, tabletType, group, numWorkers,
                                                            totalWorkersCount);
    }
    return nullptr;
}


TActorId CreateClusterLabeledCountersAggregator(const TActorId& parentActor, TTabletTypes::EType tabletType, const TActorContext& ctx, ui32 version, const TString& group, const ui32 totalWorkersCount) {
    return ctx.Register(CreateClusterLabeledCountersAggregatorActor(parentActor, tabletType, version, group, totalWorkersCount), TMailboxType::HTSwap, AppData(ctx)->BatchPoolId);
}

} // namespace NKikimr
