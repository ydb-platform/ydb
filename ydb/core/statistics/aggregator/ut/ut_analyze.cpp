#include <ydb/core/statistics/ut_common/ut_common.h>
#include <ydb/core/statistics/aggregator/aggregator_impl.h>
#include <ydb/core/statistics/aggregator/analyze_scan_budget.h>

#include <ydb/library/testlib/helpers.h>
#include <ydb/library/actors/testlib/test_runtime.h>

#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/scheme_board/events_internal.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>

#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/statistics/service/service.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <util/generic/algorithm.h>
#include <util/string/cast.h>

#include <deque>

namespace NKikimr {
namespace NStat {

struct TStatisticsAggregatorTestAccess {
    using TTraversalTick = TStatisticsAggregator::TEvPrivate::TEvScheduleTraversal;
    using TDeadlineTick = TStatisticsAggregator::TEvPrivate::TEvAnalyzeDeadline;
    using TTraversalWakeup = TStatisticsAggregator::TEvPrivate::TEvScheduleForceTraversal;
    using TAnalyzeCountersTick = TStatisticsAggregator::TEvPrivate::TEvReportAnalyzeCounters;
    using TCleanupTick = TStatisticsAggregator::TEvPrivate::TEvCleanupTick;

    static bool IsCleanupIdle(TTestActorRuntime& runtime, TActorId actorId) {
        const auto* aggregator = dynamic_cast<const TStatisticsAggregator*>(runtime.FindActor(actorId));
        return aggregator && aggregator->CleanupTickScheduled && !aggregator->CleanupPass;
    }
};

namespace {

void CheckTableSummaryRowCount(TTestActorRuntime& runtime, const TPathId& pathId, ui64 expected) {
    auto responses = GetStatistics(runtime, pathId, EStatType::TABLE_SUMMARY, {std::nullopt});
    UNIT_ASSERT_VALUES_EQUAL(responses.size(), 1);
    UNIT_ASSERT_C(responses[0].Success, "TABLE_SUMMARY was not saved");
    UNIT_ASSERT(responses[0].TableSummary.Data);
    UNIT_ASSERT_VALUES_EQUAL(responses[0].TableSummary.Data->GetRowCount(), expected);
}

TTableInfo ResolveRowTable(TTestActorRuntime& runtime, const TString& path) {
    TTableInfo tableInfo;
    tableInfo.Path = path;
    tableInfo.PathId = ResolvePathId(runtime, path, &tableInfo.DomainKey, &tableInfo.SaTabletId);
    return tableInfo;
}

void WaitForAggregatorCommit(TTestActorRuntime& runtime, ui64 tabletId) {
    NTabletFlatScheme::TSchemeChanges scheme;
    TString error;
    UNIT_ASSERT_VALUES_EQUAL_C(
        LocalSchemeTx(runtime, tabletId, "", /*dryRun=*/true, scheme, error),
        NKikimrProto::OK, error);
}

void RunStatisticsCleanupPass(TTestActorRuntime& runtime, ui64 tabletId, TDuration advance = TDuration::Minutes(5)) {
    const auto actorId = ResolveTablet(runtime, tabletId);
    auto idle = [&] { return TStatisticsAggregatorTestAccess::IsCleanupIdle(runtime, actorId); };
    runtime.WaitFor("cleanup timer scheduled", idle);
    bool tick = false;
    auto ticks = runtime.AddObserver<TStatisticsAggregatorTestAccess::TCleanupTick>([&](const auto& ev) {
        tick |= ev->GetRecipientRewrite() == actorId;
    });
    runtime.AdvanceCurrentTime(advance + TDuration::Seconds(1));
    runtime.WaitFor("cleanup pass finished", [&] { return tick && idle(); }, TDuration::Seconds(30));
}

void InsertOrphanedColumnStatistics(TTestActorRuntime& runtime, TPathId path, ui32 count = 1) {
    std::vector<TStatisticsItem> rows;
    for (ui32 i = 0; i < count; ++i) {
        rows.emplace_back(2 + i, EStatType::SIMPLE_COLUMN, "old");
    }
    const auto sender = runtime.AllocateEdgeActor();
    runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database", path, std::move(rows)));
    const auto reply = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
    UNIT_ASSERT_C(reply->Get()->Success, reply->Get()->Issues.ToString());
}

void CheckTraversalSchedulerRate(TTestActorRuntime& runtime, ui64 tabletId, bool started = true) {
    const auto aggregator = ResolveTablet(runtime, tabletId);
    size_t ticks = 0;
    auto observer = runtime.AddObserver<TStatisticsAggregatorTestAccess::TTraversalTick>([&](auto& ev) {
        if (ev->GetRecipientRewrite() == aggregator) {
            ++ticks;
        }
    });
    const auto startedAt = runtime.GetCurrentTime();
    runtime.SimulateSleep(TDuration::Seconds(5));
    const auto elapsed = runtime.GetCurrentTime() - startedAt;
    if (started) {
        UNIT_ASSERT_GT(ticks, 0);
        UNIT_ASSERT_C(ticks <= elapsed.Seconds() + 1,
            "Expected one periodic traversal chain, got " << ticks << " ticks in " << elapsed);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(ticks, 0);
    }
}

void SetAggregatorStatisticsConfig(TTestEnv& env, ui64 tabletId, bool enabled, bool background,
        std::optional<ui32> tableLimit = {}, std::optional<bool> collectPrimaryKeyHistogram = {}) {
    auto& runtime = *env.GetServer().GetRuntime();
    const auto& settings = env.GetServer().GetSettings();
    auto request = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
    auto* config = request->Record.MutableConfig();
    *config->MutableFeatureFlags() = settings.FeatureFlags;
    config->MutableFeatureFlags()->SetEnableColumnStatistics(enabled);
    *config->MutableStatisticsConfig() = settings.AppConfig->GetStatisticsConfig();
    config->MutableStatisticsConfig()->SetEnableBackgroundColumnStatsCollection(background);
    if (tableLimit) {
        config->MutableStatisticsConfig()->SetAnalyzeMaxTablesInFlight(*tableLimit);
    }
    if (collectPrimaryKeyHistogram) {
        config->MutableStatisticsConfig()->SetAnalyzeCollectPrimaryKeyHistogram(*collectPrimaryKeyHistogram);
    }
    const auto sender = runtime.AllocateEdgeActor();
    runtime.SendToPipe(tabletId, sender, request.release());
    UNIT_ASSERT(runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender));
}

} // namespace

Y_UNIT_TEST_SUITE(AnalyzeStatistics) {

    Y_UNIT_TEST(AnalyzePendingCountersCoalesceStatisticsReports) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        ui64 tabletId = 0;
        ResolvePathId(runtime, "/Root/Database", nullptr, &tabletId);
        UNIT_ASSERT(tabletId);
        const auto aggregator = ResolveTablet(runtime, tabletId);
        const auto nodeIndex = aggregator.NodeId() - runtime.GetFirstNodeId();
        using TTick = TStatisticsAggregatorTestAccess::TAnalyzeCountersTick;
        std::deque<TTick::TPtr> ticks;
        bool allowTick = false;
        // Scheduled events have no sender, which TBlockEvents' logging expects.
        auto observer = runtime.AddObserver<TTick>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == aggregator) {
                if (allowTick) {
                    allowTick = false;
                } else {
                    ticks.emplace_back(std::move(ev));
                }
            }
        });
        auto unblockTick = [&] {
            allowTick = true;
            runtime.Send(ticks.front().Release(), nodeIndex, true);
            ticks.pop_front();
        };
        runtime.WaitFor("periodic ANALYZE counter report", [&] { return !ticks.empty(); });

        auto pendingCounter = GetServiceCounters(runtime.GetAppData(nodeIndex).Counters, "statistics")
            ->GetSubgroup("subsystem", "background_analyze")
            ->GetSubgroup("status", "pending")->FindCounter("BackgroundAnalyze");
        UNIT_ASSERT(pendingCounter);
        *pendingCounter = 100;

        const auto sender = runtime.AllocateEdgeActor();
        const auto pipe = runtime.ConnectToPipe(tabletId, sender, 0, GetPipeConfigWithRetries());
        constexpr ui64 schemeShardId = 123;
        for (ui64 tables = 1; tables <= 3; ++tables) {
            NKikimrStat::TSchemeShardStats stats;
            stats.SetAreAllStatsFull(true);
            for (ui64 table = 1; table <= tables; ++table) {
                auto* entry = stats.AddEntries();
                entry->MutablePathId()->SetOwnerId(schemeShardId);
                entry->MutablePathId()->SetLocalId(table);
                entry->SetIsColumnTable(true);
                entry->SetAreStatsFull(true);
                entry->SetRowCount(1);
            }
            auto report = std::make_unique<TEvStatistics::TEvSchemeShardStats>();
            report->Record.SetSchemeShardId(schemeShardId);
            UNIT_ASSERT(stats.SerializeToString(report->Record.MutableStats()));
            runtime.SendToPipe(pipe, sender, report.release());
        }
        runtime.SendToPipe(pipe, sender, new TEvTablet::TEvGetCounters());
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(sender));
        WaitForAggregatorCommit(runtime, tabletId);
        runtime.SimulateSleep(TDuration::Seconds(2));

        // A burst of committed reports must not recompute the gauge until the
        // single periodic event is allowed to run.
        UNIT_ASSERT_VALUES_EQUAL(pendingCounter->Val(), 100);
        UNIT_ASSERT_VALUES_EQUAL(ticks.size(), 1);
        unblockTick();
        runtime.WaitFor("coalesced ANALYZE pending counter", [&] { return pendingCounter->Val() == 3; });
        runtime.WaitFor("next periodic ANALYZE counter report", [&] { return !ticks.empty(); });

        auto request = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        auto* config = request->Record.MutableConfig();
        *config->MutableFeatureFlags() = env.GetServer().GetSettings().FeatureFlags;
        config->MutableFeatureFlags()->SetEnableColumnStatistics(false);
        config->MutableFeatureFlags()->SetEnableBackgroundAnalyzeChangeRatio(false);
        *config->MutableStatisticsConfig() = env.GetServer().GetSettings().AppConfig->GetStatisticsConfig();
        runtime.SendToPipe(tabletId, sender, request.release());
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender));
        UNIT_ASSERT_VALUES_EQUAL(pendingCounter->Val(), 3);

        // Reporting remains active when the column-statistics scheduler stops,
        // and a disabled change-ratio feature clears the pending gauge.
        unblockTick();
        runtime.WaitFor("disabled ANALYZE pending counter", [&] { return pendingCounter->Val() == 0; });
        runtime.WaitFor("ANALYZE counter timer with column statistics disabled", [&] { return !ticks.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(ticks.size(), 1);
    }

    Y_UNIT_TEST(MigratedTableUsesReportingSchemeShard) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            auto* config = settings.AppConfig->MutableStatisticsConfig();
            config->SetBackgroundAnalyzeChangeRatioThresholdPercent(20);
            config->SetAnalyzeColumnTableWholeTableScanMaxBytes(1024);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        constexpr ui64 tenant = 123;
        // This aggregator only receives the migrated table from the tenant SchemeShard.
        TBlockEvents<TEvStatistics::TEvSchemeShardStats> automaticReports(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetSchemeShardId() != tenant;
        });
        CreateDatabase(env, "Database");
        const auto table = PrepareTable(env, "Database", "Table", true);
        const auto aggregator = ResolveTablet(runtime, table.SaTabletId);
        const auto nodeIndex = aggregator.NodeId() - runtime.GetFirstNodeId();
        const auto counters = GetServiceCounters(runtime.GetAppData(nodeIndex).Counters, "statistics")
            ->GetSubgroup("subsystem", "background_analyze");
        const auto pending = counters->GetSubgroup("status", "pending")->GetCounter("BackgroundAnalyze");
        const auto completed = counters->GetSubgroup("status", "completed")->GetCounter("BackgroundAnalyze", true);
        UNIT_ASSERT_VALUES_UNEQUAL(tenant, table.PathId.OwnerId);

        auto sendReport = [&](ui64 updates, ui64 bytes) {
            NKikimrStat::TSchemeShardStats stats;
            stats.SetAreAllStatsFull(true);
            auto* entry = stats.AddEntries();
            entry->MutablePathId()->SetOwnerId(table.PathId.OwnerId);
            entry->MutablePathId()->SetLocalId(table.PathId.LocalPathId);
            entry->SetIsColumnTable(true);
            entry->SetAreStatsFull(true);
            entry->SetRowCount(1000);
            entry->SetRowUpdates(updates);
            entry->SetBytesSize(bytes);
            auto report = std::make_unique<TEvStatistics::TEvSchemeShardStats>();
            report->Record.SetSchemeShardId(tenant);
            UNIT_ASSERT(stats.SerializeToString(report->Record.MutableStats()));
            runtime.SendToPipe(table.SaTabletId, sender, report.release());
        };
        auto waitPending = [&](i64 count) {
            runtime.WaitFor("pending background ANALYZE count", [&] { return pending->Val() == count; },
                TDuration::Seconds(30));
        };

        sendReport(1000, 2048);
        waitPending(1);
        Analyze(runtime, table.SaTabletId, {table.PathId}, "take-baseline", "/Root/Database");
        waitPending(0);

        // The explicit ANALYZE set the baseline to 1000 updates. A 19.9% change stays fresh.
        sendReport(1199, 512);
        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, true);
        CheckTraversalSchedulerRate(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(pending->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(completed->Val(), 0);

        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, false);
        sendReport(1200, 512);
        waitPending(1);
        // Recovery must use the persisted reporting SchemeShard and snapshot before any new report.
        RebootTablet(runtime, table.SaTabletId, sender);
        WaitForAggregatorCommit(runtime, table.SaTabletId);

        // The tenant reports 512 bytes, so the background traversal can scan the whole
        // table. A missing size would submit a scan pinned to a shard's node.
        size_t wholeScans = 0;
        auto scans = runtime.AddObserver<TEvAnalyzeScanBudget::TEvSubmit>([&](auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->NodeId, 0);
            ++wholeScans;
        });
        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, true);
        runtime.WaitFor("change-triggered ANALYZE of migrated table", [&] { return completed->Val() >= 1; },
            TDuration::Seconds(30));
        UNIT_ASSERT_GT(wholeScans, 0);
        waitPending(0);
        CheckTraversalSchedulerRate(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(completed->Val(), 1);
    }

    Y_UNIT_TEST_TWIN(Analyze, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        ValidateStatistics(runtime, tableInfo.PathId);
    }

    Y_UNIT_TEST_TWIN(AnalyzeMultiColumnStatistics, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareMultiColumnTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        CheckMultiColumnStatisticsProbes(env, runtime, tableInfo.PathId, {2, 3});
    }

    Y_UNIT_TEST_TWIN(AnalyzeEqHeightHistogram, ColumnShard) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            auto* cfg = settings.AppConfig->MutableStatisticsConfig();
            cfg->SetAnalyzeCollectPrimaryKeyHistogram(true);
            if constexpr (ColumnShard) {
                cfg->SetAnalyzeColumnTableWholeTableScanMaxBytes(0);
            } else {
                cfg->SetAnalyzeRowTableWholeTableScanMaxBytes(0);
            }
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareMultiColumnTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        // Auto-PK over Key. DataShard: exact (PARTITION_AT_KEYS). ColumnShard: within 2N/(f·B).
        const bool optionalKey = !ColumnShard;
        std::vector<TString> sourceKeys;
        sourceKeys.reserve(ColumnTableRowsNumber);
        for (ui64 i = 0; i < ColumnTableRowsNumber; ++i) {
            sourceKeys.push_back(MakeUint64PresortKey(i, optionalKey));
        }
        std::vector<TEqHeightHistogramProbe> probes;
        if (optionalKey) {
            probes.push_back({MakeNullPresortKey(), 0});
        }
        probes.push_back({MakeUint64PresortKey(ColumnTableRowsNumber - 1, optionalKey), ColumnTableRowsNumber});
        probes.push_back({MakeUint64PresortKey(ColumnTableRowsNumber, optionalKey), ColumnTableRowsNumber});
        CheckEqHeightHistogram(runtime, tableInfo.PathId, {1},
            ColumnTableRowsNumber,
            /*expectedMinBuckets=*/4,
            probes,
            ColumnShard ? std::optional<bool>() : std::optional<bool>(true),
            sourceKeys,
            ColumnShard ? std::optional<ui64>(EqHeightDesignRankErrorBound()) : std::nullopt);
    }

    Y_UNIT_TEST_TWIN(AnalyzeMultiColumnEqHeightHistogram, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareMultiColumnEqHeightTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        std::vector<TString> sourceKeys;
        sourceKeys.reserve(ColumnTableRowsNumber);
        constexpr bool optionalValues = true; // Value1/Value2 are nullable on both table types.
        for (ui64 i = 0; i < ColumnTableRowsNumber; ++i) {
            sourceKeys.push_back(MakeStringTuplePresortKey(
                {ToString(i % 10), ToString(i % 20)}, optionalValues));
        }
        std::vector<TEqHeightHistogramProbe> probes = {
            {MakeNullStringTuplePresortKey(2), 0},
            {MakeStringTuplePresortKey({"zz", "zz"}, optionalValues), ColumnTableRowsNumber},
        };
        CheckEqHeightHistogram(runtime, tableInfo.PathId, {2, 3},
            ColumnTableRowsNumber,
            /*expectedMinBuckets=*/1,
            probes,
            /*requireExact=*/std::nullopt,
            sourceKeys,
            EqHeightDesignRankErrorBound());
    }

    Y_UNIT_TEST_TWIN(AnalyzeAfterAddStatisticsWithStaleSchema, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = PrepareTable(env, "Database", "Table", ColumnShard);

        // Prime the aggregator node's cache before adding the statistic.
        const auto sender = runtime.AllocateEdgeActor(1);
        const auto navigate = [&] {
            using TNavigate = NSchemeCache::TSchemeCacheNavigate;
            auto request = std::make_unique<TNavigate>();
            request->DatabaseName = "/Root/Database";
            auto& entry = request->ResultSet.emplace_back();
            entry.TableId = table.PathId;
            entry.RequestType = TNavigate::TEntry::ERequestType::ByTableId;
            entry.Operation = TNavigate::OpTable;
            runtime.Send(MakeSchemeCacheID(), sender,
                new TEvTxProxySchemeCache::TEvNavigateKeySet(request.release()), 1);
            auto response = runtime.GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(sender);
            const auto& result = response->Get()->Request->ResultSet.front();
            UNIT_ASSERT_VALUES_EQUAL(result.Status, TNavigate::EStatus::Ok);
            return result.MultiColumnStatistics.size();
        };
        UNIT_ASSERT_VALUES_EQUAL(navigate(), 0);

        // Let ALTER finish, but delay its notification to the aggregator's cache.
        TBlockEvents<TSchemeBoardEvents::TEvNotifyUpdate> updates(runtime, [&](auto& ev) {
            return ev->Get()->PathId == table.PathId
                && ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(1);
        });
        ExecuteYqlScript(env, R"(
            ALTER TABLE `/Root/Database/Table`
            ADD STATISTICS stat1 ON (Value) WITH (EQ_HEIGHT_HISTOGRAM);
        )");
        UNIT_ASSERT_VALUES_EQUAL(navigate(), 0);

        // A synchronized navigation must receive the pending notification before
        // its sync response, as it would without our artificial delivery delay.
        auto sync = runtime.AddObserver<NSchemeBoard::NInternalEvents::TEvSyncVersionRequest>([&](auto& ev) {
            const auto& record = ev->Get()->Record;
            const TPathId pathId(record.GetPathOwnerId(), record.GetLocalPathId());
            if (ev->Sender.NodeId() == runtime.GetNodeId(1)
                && (pathId == table.PathId || record.GetPath() == table.Path)) {
                updates.Stop().Unblock();
            }
        });

        Analyze(runtime, table.SaTabletId, {table.PathId});
        updates.Stop().Unblock();
        CheckEqHeightHistogram(runtime, table.PathId, {2}, ColumnTableRowsNumber, 1);
    }

    Y_UNIT_TEST_TWIN(AnalyzeAfterAlteringTableStatistics, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);

        const auto navigateStatistics = [&](ui32 nodeIndex) {
            using TNavigate = NSchemeCache::TSchemeCacheNavigate;
            auto request = std::make_unique<TNavigate>();
            request->DatabaseName = "/Root/Database";
            auto& entry = request->ResultSet.emplace_back();
            entry.TableId = tableInfo.PathId;
            entry.RequestType = TNavigate::TEntry::ERequestType::ByTableId;
            entry.Operation = TNavigate::OpTable;
            entry.SyncVersion = true;
            const auto sender = runtime.AllocateEdgeActor(nodeIndex);
            runtime.Send(MakeSchemeCacheID(), sender,
                new TEvTxProxySchemeCache::TEvNavigateKeySet(request.release()), nodeIndex);
            const auto response = runtime.GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(sender);
            UNIT_ASSERT(response);
            const auto& entries = response->Get()->Request->ResultSet;
            UNIT_ASSERT_VALUES_EQUAL(entries.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(entries[0].Status, TNavigate::EStatus::Ok);
            return entries[0].MultiColumnStatistics;
        };

        // Warm both the query node's cache and the aggregator node's cache before ALTER.
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            UNIT_ASSERT(navigateStatistics(nodeIndex).empty());
        }

        ExecuteYqlScript(env, R"(
            ALTER TABLE `/Root/Database/Table`
            ADD STATISTICS multi_stat ON (Key, Value) WITH (EQ_HEIGHT_HISTOGRAM);
        )");
        ExecuteYqlScript(env, "ANALYZE `/Root/Database/Table`;");

        CheckEqHeightHistogram(runtime, tableInfo.PathId, {1, 2}, ColumnTableRowsNumber, 1);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", tableInfo.PathId,
            EStatType::EQ_HEIGHT_HISTOGRAM, "1,2"), 1);
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const auto statistics = navigateStatistics(nodeIndex);
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetName(), "multi_stat");
        }

        ExecuteYqlScript(env, "ALTER TABLE `/Root/Database/Table` DROP STATISTICS multi_stat;");
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            UNIT_ASSERT_C(navigateStatistics(nodeIndex).empty(), "Dropped statistics remain in the scheme cache");
        }

        ExecuteYqlScript(env, R"(
            ALTER TABLE `/Root/Database/Table`
            ADD STATISTICS multi_stat ON (Value, Key) WITH (EQ_HEIGHT_HISTOGRAM);
        )");
        ExecuteYqlScript(env, "ANALYZE `/Root/Database/Table`;");

        CheckEqHeightHistogram(runtime, tableInfo.PathId, {2, 1}, ColumnTableRowsNumber, 1);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", tableInfo.PathId,
            EStatType::EQ_HEIGHT_HISTOGRAM, "2,1"), 1);
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const auto statistics = navigateStatistics(nodeIndex);
            UNIT_ASSERT_VALUES_EQUAL(statistics.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetName(), "multi_stat");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].ColumnNamesSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumnNames(0), "Value");
            UNIT_ASSERT_VALUES_EQUAL(statistics[0].GetColumnNames(1), "Key");
        }
    }

    Y_UNIT_TEST_TWIN(AnalyzeEqHeightHistogramDeclaredPkDedup, ColumnShard) {
        // Declared WITH (EQ_HEIGHT_HISTOGRAM) on the PK plus the auto-PK config
        // must produce exactly one stored histogram (the declared descriptor wins).
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.AppConfig->MutableStatisticsConfig()->SetAnalyzeCollectPrimaryKeyHistogram(true);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareDeclaredPkEqHeightTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        const bool optionalKey = !ColumnShard;
        std::vector<TString> sourceKeys;
        sourceKeys.reserve(ColumnTableRowsNumber);
        for (ui64 i = 0; i < ColumnTableRowsNumber; ++i) {
            sourceKeys.push_back(MakeUint64PresortKey(i, optionalKey));
        }
        CheckEqHeightHistogram(runtime, tableInfo.PathId, {1},
            ColumnTableRowsNumber,
            /*expectedMinBuckets=*/4,
            std::nullopt,
            ColumnShard ? std::optional<bool>() : std::optional<bool>(true),
            sourceKeys,
            ColumnShard ? std::optional<ui64>(EqHeightDesignRankErrorBound()) : std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(
            CountStatisticsV2Rows(env, "Database", tableInfo.PathId, EStatType::EQ_HEIGHT_HISTOGRAM, "1"),
            1);
    }

    Y_UNIT_TEST_TWIN(AnalyzeEqHeightHistogramCompositePk, ColumnShard) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.AppConfig->MutableStatisticsConfig()->SetAnalyzeCollectPrimaryKeyHistogram(true);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareCompositePkTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        const bool optionalKey = !ColumnShard;
        std::vector<TString> sourceKeys;
        sourceKeys.reserve(ColumnTableRowsNumber);
        for (ui64 i = 0; i < ColumnTableRowsNumber; ++i) {
            sourceKeys.push_back(MakeUint64StringPresortKey(i, ToString(i % 10), optionalKey));
        }
        CheckEqHeightHistogram(runtime, tableInfo.PathId, {1, 2},
            ColumnTableRowsNumber,
            /*expectedMinBuckets=*/4,
            std::nullopt,
            ColumnShard ? std::optional<bool>() : std::optional<bool>(true),
            sourceKeys,
            ColumnShard ? std::optional<ui64>(EqHeightDesignRankErrorBound()) : std::nullopt);
    }

    Y_UNIT_TEST_TWIN(AnalyzeEqHeightHistogramJsonRejectedAtDdl, ColumnShard) {
        // Declared EQ_HEIGHT_HISTOGRAM on Json must fail at CREATE, not at ANALYZE.
        TTestEnv env(1, 1);
        CreateDatabase(env, "Database");

        const char* script = ColumnShard
            ? R"(
                CREATE TABLE `Root/Database/Table` (
                    Key Uint64 NOT NULL,
                    Js Json,
                    PRIMARY KEY (Key),
                    STATISTICS js_hist ON (Js) WITH (EQ_HEIGHT_HISTOGRAM)
                )
                PARTITION BY HASH(Key)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);
            )"
            : R"(
                CREATE TABLE `Root/Database/Table` (
                    Key Uint64,
                    Js Json,
                    PRIMARY KEY (Key),
                    STATISTICS js_hist ON (Js) WITH (EQ_HEIGHT_HISTOGRAM)
                )
                WITH ( UNIFORM_PARTITIONS = 4 );
            )";

        auto status = ExecuteYqlScript(env, script, /*mustSucceed=*/false);
        UNIT_ASSERT_VALUES_UNEQUAL_C(status, Ydb::StatusIds::SUCCESS,
            "EQ_HEIGHT_HISTOGRAM on Json must be rejected at DDL");
    }

    Y_UNIT_TEST_TWIN(AnalyzeEqHeightHistogramJsonColumnOk, ColumnShard) {
        // A Json column on the table must not prevent ANALYZE or a histogram
        // over a different, encodable column.
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");

        if constexpr (ColumnShard) {
            ExecuteYqlScript(env, R"(
                CREATE TABLE `Root/Database/Table` (
                    Key Uint64 NOT NULL,
                    Js Json,
                    Value String,
                    PRIMARY KEY (Key),
                    STATISTICS val_hist ON (Value) WITH (EQ_HEIGHT_HISTOGRAM)
                )
                PARTITION BY HASH(Key)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);
            )");
            runtime.SimulateSleep(TDuration::Seconds(1));
        } else {
            ExecuteYqlScript(env, R"(
                CREATE TABLE `Root/Database/Table` (
                    Key Uint64,
                    Js Json,
                    Value String,
                    PRIMARY KEY (Key),
                    STATISTICS val_hist ON (Value) WITH (EQ_HEIGHT_HISTOGRAM)
                )
                WITH ( UNIFORM_PARTITIONS = 4 );
            )");
        }

        TTableInfo tableInfo;
        tableInfo.Path = "/Root/Database/Table";
        tableInfo.PathId = ResolvePathId(
            runtime, tableInfo.Path, &tableInfo.DomainKey, &tableInfo.SaTabletId);

        InsertDataIntoTable(env, "Database", "Table", ColumnTableRowsNumber, {
            {
                .Name = "Js",
                .TypeId = NScheme::NTypeIds::Json,
                .AddValue = [](ui64 /*key*/, Ydb::Value& row) {
                    row.add_items()->set_text_value("{}");
                },
            },
            {
                .Name = "Value",
                .TypeId = NScheme::NTypeIds::String,
                .AddValue = [](ui64 key, Ydb::Value& row) {
                    row.add_items()->set_bytes_value(ToString(key % 10));
                },
            },
        });

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        auto responses = GetStatisticsMultiColumn(
            runtime, tableInfo.PathId, EStatType::EQ_HEIGHT_HISTOGRAM, {3});
        UNIT_ASSERT_VALUES_EQUAL(responses.size(), 1);
        UNIT_ASSERT(responses[0].Success);
        UNIT_ASSERT(responses[0].EqHeightHistogram.Data);
    }

    Y_UNIT_TEST_TWIN(AnalyzeEqHeightHistogramConfigOff, ColumnShard) {
        // When AnalyzeCollectPrimaryKeyHistogram is false (the default),
        // the auto-PK eq-height histogram must NOT be collected.
        TTestEnv env(1, 1); // default: AnalyzeCollectPrimaryKeyHistogram = false
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareMultiColumnTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        // The PK eq-height histogram should not be present.
        // GetStatistics for EQ_HEIGHT_HISTOGRAM on the PK column (tag 1) should
        // return an empty response (no histogram stored), which is indicated by
        // Success = false (see CheckCountMinSketch for the same convention).
        auto responses = GetStatisticsMultiColumn(runtime, tableInfo.PathId, EStatType::EQ_HEIGHT_HISTOGRAM, {1});
        UNIT_ASSERT_VALUES_EQUAL(responses.size(), 1);
        for (const auto& resp : responses) {
            UNIT_ASSERT_C(!resp.Success,
                          "EQ_HEIGHT_HISTOGRAM should not be collected when "
                          "AnalyzeCollectPrimaryKeyHistogram is false");
            UNIT_ASSERT_C(!resp.EqHeightHistogram.Data,
                          "EQ_HEIGHT_HISTOGRAM should not be collected when "
                          "AnalyzeCollectPrimaryKeyHistogram is false");
        }
    }

    Y_UNIT_TEST_TWIN(AnalyzeEmptyTableEqHeightHistogram, ColumnShard) {
        // With AnalyzeCollectPrimaryKeyHistogram enabled, an empty table
        // should produce no eq-height histogram: Finalize() returns nullopt
        // when TotalCount == 0, so no histogram is stored.
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.AppConfig->MutableStatisticsConfig()->SetAnalyzeCollectPrimaryKeyHistogram(true);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = CreateEmptyTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        // No eq-height histogram should be stored for an empty table.
        auto responses = GetStatisticsMultiColumn(runtime, tableInfo.PathId, EStatType::EQ_HEIGHT_HISTOGRAM, {1});
        UNIT_ASSERT_VALUES_EQUAL(responses.size(), 1);
        for (const auto& resp : responses) {
            UNIT_ASSERT_C(!resp.Success,
                          "EQ_HEIGHT_HISTOGRAM should not be collected for an empty table");
            UNIT_ASSERT_C(!resp.EqHeightHistogram.Data,
                          "EQ_HEIGHT_HISTOGRAM should not be collected for an empty table");
        }
    }

    Y_UNIT_TEST_TWIN(AnalyzeEqHeightHistogramWithoutWith, ColumnShard) {
        // STATISTICS without WITH: collect CMS and EQ_HEIGHT (auto-PK off).
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareMultiColumnAllTypesTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        CheckMultiColumnStatisticsProbes(env, runtime, tableInfo.PathId, {2, 3});

        std::vector<TString> sourceKeys;
        sourceKeys.reserve(ColumnTableRowsNumber);
        constexpr bool optionalValues = true;
        for (ui64 i = 0; i < ColumnTableRowsNumber; ++i) {
            sourceKeys.push_back(MakeStringTuplePresortKey(
                {ToString(i % 10), ToString(i % 20)}, optionalValues));
        }
        std::vector<TEqHeightHistogramProbe> probes = {
            {MakeNullStringTuplePresortKey(2), 0},
            {MakeStringTuplePresortKey({"zz", "zz"}, optionalValues), ColumnTableRowsNumber},
        };
        CheckEqHeightHistogram(runtime, tableInfo.PathId, {2, 3},
            ColumnTableRowsNumber,
            /*expectedMinBuckets=*/1,
            probes,
            /*requireExact=*/std::nullopt,
            sourceKeys,
            EqHeightDesignRankErrorBound());
    }

    Y_UNIT_TEST_TWIN(AnalyzeEqHeightHistogramWithoutWithOnPk, ColumnShard) {
        // STATISTICS on PK with no WITH, auto-PK off: still collect the PK histogram.
        TTestEnv env(1, 1); // AnalyzeCollectPrimaryKeyHistogram = false
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareDeclaredPkAllTypesTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        const bool optionalKey = !ColumnShard;
        std::vector<TString> sourceKeys;
        sourceKeys.reserve(ColumnTableRowsNumber);
        for (ui64 i = 0; i < ColumnTableRowsNumber; ++i) {
            sourceKeys.push_back(MakeUint64PresortKey(i, optionalKey));
        }
        CheckEqHeightHistogram(runtime, tableInfo.PathId, {1},
            ColumnTableRowsNumber,
            /*expectedMinBuckets=*/4,
            std::nullopt,
            ColumnShard ? std::optional<bool>() : std::optional<bool>(true),
            sourceKeys,
            ColumnShard ? std::optional<ui64>(EqHeightDesignRankErrorBound()) : std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(
            CountStatisticsV2Rows(env, "Database", tableInfo.PathId, EStatType::EQ_HEIGHT_HISTOGRAM, "1"),
            1);
    }

    Y_UNIT_TEST_TWIN(AnalyzeTwoTables, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table1 = PrepareTable(env, "Database", "Table1", ColumnShard);
        const auto table2 = PrepareTable(env, "Database", "Table2", ColumnShard);

        Analyze(runtime, table1.SaTabletId, {table1.PathId, table2.PathId});

        ValidateStatistics(runtime, table1.PathId);
        ValidateStatistics(runtime, table2.PathId);
    }

    Y_UNIT_TEST_TWIN(AnalyzeEmptyTable, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = CreateEmptyTable(env, "Database", "Table", ColumnShard);

        for (size_t i = 0; i < 10; ++i) {
            Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId}, TStringBuilder() << "operation" << i);
        }
        CheckTraversalSchedulerRate(runtime, tableInfo.SaTabletId);

        // An empty table produces no statistics.
        std::vector<TCountMinSketchProbes> expected = {
            { .Tag = 1, .Probes = std::nullopt },
            { .Tag = 2, .Probes = std::nullopt },
        };
        CheckCountMinSketch(runtime, tableInfo.PathId, expected);
    }

    Y_UNIT_TEST_TWIN(AnalyzeServerless, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Shared", 1, true);
        CreateServerlessDatabase(env, "Database", "/Root/Shared");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId}, "operationId", "/Root/Database");

        ValidateStatistics(runtime, tableInfo.PathId);
    }

    Y_UNIT_TEST_TWIN(AnalyzeUsesBatchPool, ColumnShard) {
        TTestEnv env(1, 1, ColumnShard, [](Tests::TServerSettings& settings) {
            if constexpr (ColumnShard) {
                using TExecutor = NKikimrConfig::TActorSystemConfig::TExecutor;
                auto& actorSystemConfig = *settings.AppConfig->MutableActorSystemConfig();
                actorSystemConfig.ClearExecutor();

                const auto addPool = [&](const TString& name, const TExecutor::EType type) {
                    auto& executor = *actorSystemConfig.AddExecutor();
                    executor.SetType(type);
                    executor.SetName(name);
                    executor.SetThreads(1);
                    if (type == TExecutor::BASIC) {
                        executor.SetSpinThreshold(1);
                    }
                };

                addPool("System", TExecutor::BASIC);
                actorSystemConfig.SetSysExecutor(0);
                addPool("User", TExecutor::BASIC);
                actorSystemConfig.SetUserExecutor(1);
                addPool("Batch", TExecutor::BASIC);
                actorSystemConfig.SetBatchExecutor(2);
                addPool("IO", TExecutor::IO);
                actorSystemConfig.SetIoExecutor(3);
            }
        });
        auto& runtime = *env.GetServer().GetRuntime();
        if (ColumnShard) {
            for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
                UNIT_ASSERT_VALUES_UNEQUAL(
                    runtime.GetAppData(nodeIndex).UserPoolId, runtime.GetAppData(nodeIndex).BatchPoolId);
            }
        }
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);

        size_t taskRequests = 0;
        auto tasksObserver = runtime.AddObserver<NKqp::TEvKqpNode::TEvStartKqpTasksRequest>([&](auto& ev) {
            UNIT_ASSERT(ev->Get()->Record.GetUseBatchPool());
            ++taskRequests;
        });
        size_t scans = 0;
        auto scansObserver = runtime.AddObserver<TEvDataShard::TEvKqpScan>([&](auto& ev) {
            UNIT_ASSERT(ev->Get()->Record.GetUseBatchPool());
            ++scans;
        });

        const auto getReceivedConveyorTasks = [&](const ui32 poolId) {
            ui64 result = 0;
            for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
                auto counters = runtime.GetAppData(nodeIndex).Counters
                    ->GetSubgroup("actor_system_pool_id", ::ToString(poolId))
                    ->GetSubgroup("module_id", "COMPOSITE_CONVEYOR");
                if (const auto histogram = counters->FindHistogram("Histogram/ReceiveTask/Duration/Us")) {
                    const auto snapshot = histogram->Snapshot();
                    for (size_t i = 0; i < snapshot->Count(); ++i) {
                        result += snapshot->Value(i);
                    }
                }
            }
            return result;
        };
        const ui32 batchPoolId = runtime.GetAppData().BatchPoolId;
        const ui64 batchTasksBeforeAnalyze = ColumnShard ? getReceivedConveyorTasks(batchPoolId) : 0;

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});

        if (ColumnShard) {
            UNIT_ASSERT_GT(getReceivedConveyorTasks(batchPoolId), batchTasksBeforeAnalyze);
        } else {
            UNIT_ASSERT_GT(taskRequests, 0);
            UNIT_ASSERT_GT(scans, 0);
        }
    }

    Y_UNIT_TEST_TWIN(QueryDoesNotUseBatchPool, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        PrepareTable(env, "Database", "Table", ColumnShard);

        size_t scans = 0;
        auto scansObserver = runtime.AddObserver<TEvDataShard::TEvKqpScan>([&](auto& ev) {
            UNIT_ASSERT(!ev->Get()->Record.GetUseBatchPool());
            ++scans;
        });
        THashSet<TActorId> userConveyorServices;
        THashSet<TActorId> batchConveyorServices;
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            const auto nodeId = runtime.GetNodeId(nodeIndex);
            userConveyorServices.emplace(NConveyorComposite::TServiceOperator::MakeServiceId(nodeId, false));
            batchConveyorServices.emplace(NConveyorComposite::TServiceOperator::MakeServiceId(nodeId, true));
        }
        THashSet<ui64> userScanProcesses;
        THashSet<ui64> batchScanProcesses;
        auto conveyorProcessesObserver = runtime.AddObserver<NConveyorComposite::TEvExecution::TEvRegisterProcess>([&](auto& ev) {
            if (ev->Get()->GetCategory() != NConveyorComposite::ESpecialTaskCategory::Scan) {
                return;
            }
            if (userConveyorServices.contains(ev->Recipient)) {
                userScanProcesses.emplace(ev->Get()->GetInternalProcessId());
            } else if (batchConveyorServices.contains(ev->Recipient)) {
                batchScanProcesses.emplace(ev->Get()->GetInternalProcessId());
            }
        });
        size_t userScanTasks = 0;
        size_t batchScanTasks = 0;
        auto conveyorTasksObserver = runtime.AddObserver<NConveyorComposite::TEvExecution::TEvNewTask>([&](auto& ev) {
            if (ev->Get()->GetCategory() != NConveyorComposite::ESpecialTaskCategory::Scan) {
                return;
            }
            if (userScanProcesses.contains(ev->Get()->GetInternalProcessId())) {
                UNIT_ASSERT(userConveyorServices.contains(ev->Recipient));
                ++userScanTasks;
            } else if (batchScanProcesses.contains(ev->Get()->GetInternalProcessId())) {
                UNIT_ASSERT(batchConveyorServices.contains(ev->Recipient));
                ++batchScanTasks;
            }
        });

        ExecuteYqlScript(env, "SELECT COUNT(*) FROM `Root/Database/Table`;");

        UNIT_ASSERT_GT(scans, 0);
        if (ColumnShard) {
            UNIT_ASSERT_GT(userScanProcesses.size(), 0);
            UNIT_ASSERT_GT(userScanTasks, 0);
            UNIT_ASSERT_VALUES_EQUAL(batchScanProcesses.size(), 0);
            UNIT_ASSERT_VALUES_EQUAL(batchScanTasks, 0);
        }
    }

    Y_UNIT_TEST_TWIN(AnalyzeSpecificColumns, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);

        Analyze(runtime, tableInfo.SaTabletId, {{tableInfo.PathId, {1, 2}}});

        ValidateStatistics(runtime, tableInfo.PathId);
    }

    Y_UNIT_TEST_TWIN(AnalyzeStatus, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        TBlockEvents<TEvStatistics::TEvSaveStatisticsQueryResponse> block(runtime);
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);

        const TString operationId = "operationId";
        AnalyzeStatus(runtime, sender, tableInfo.SaTabletId, operationId, NKikimrStat::TEvAnalyzeStatusResponse::STATUS_NO_OPERATION);

        auto analyzeRequest = MakeAnalyzeRequest({{tableInfo.PathId, {1, 2}}}, operationId);
        runtime.SendToPipe(tableInfo.SaTabletId, sender, analyzeRequest.release());

        runtime.WaitFor("TEvSaveStatisticsQueryResponse", [&]{ return block.size(); });

        AnalyzeStatus(runtime, sender, tableInfo.SaTabletId, operationId, NKikimrStat::TEvAnalyzeStatusResponse::STATUS_IN_PROGRESS);

        // Check EvRemoteHttpInfo
        {
            auto httpRequest = std::make_unique<NActors::NMon::TEvRemoteHttpInfo>("/app?");
            runtime.SendToPipe(tableInfo.SaTabletId, sender, httpRequest.release(), 0, {});
            auto httpResponse = runtime.GrabEdgeEventRethrow<NActors::NMon::TEvRemoteHttpInfoRes>(sender);
            TString body = httpResponse->Get()->Html;
            Cerr << body << Endl;
            UNIT_ASSERT(body.size() > 500);
            UNIT_ASSERT(body.Contains("ForceTraversals: 1"));
        }

        SetAggregatorStatisticsConfig(env, tableInfo.SaTabletId, false, false);
        const auto aggregator = ResolveTablet(runtime, tableInfo.SaTabletId);
        size_t wakeups = 0;
        auto observer = runtime.AddObserver<TStatisticsAggregatorTestAccess::TTraversalWakeup>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == aggregator) {
                ++wakeups;
            }
        });
        block.Stop().Unblock();

        auto analyzeResponse = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender, TDuration::Seconds(30));
        UNIT_ASSERT(analyzeResponse);
        UNIT_ASSERT_VALUES_EQUAL(analyzeResponse->Get()->Record.GetOperationId(), operationId);
        UNIT_ASSERT_VALUES_EQUAL(analyzeResponse->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);

        AnalyzeStatus(runtime, sender, tableInfo.SaTabletId, operationId, NKikimrStat::TEvAnalyzeStatusResponse::STATUS_NO_OPERATION);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(wakeups, 0);
    }

    Y_UNIT_TEST_TWIN(AnalyzeSameOperationId, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);
        auto sender = runtime.AllocateEdgeActor();
        const TString operationId = "operationId";

        TBlockEvents<TEvStatistics::TEvSaveStatisticsQueryResponse> block(runtime);

        auto tabletPipe = runtime.ConnectToPipe(tableInfo.SaTabletId, sender, 0, {});

        auto analyzeRequest1 = MakeAnalyzeRequest({tableInfo.PathId}, operationId);
        runtime.SendToPipe(tabletPipe, sender, analyzeRequest1.release());

        runtime.WaitFor("TEvSaveStatisticsQueryResponse", [&]{ return block.size(); });

        for (size_t i = 0; i < 10; ++i) {
            runtime.SendToPipe(tabletPipe, sender, MakeAnalyzeRequest({tableInfo.PathId}, operationId).release());
        }
        WaitForAggregatorCommit(runtime, tableInfo.SaTabletId);

        block.Unblock();
        block.Stop();

        auto response1 = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender);
        UNIT_ASSERT(response1);
        UNIT_ASSERT_VALUES_EQUAL(response1->Get()->Record.GetOperationId(), operationId);
        UNIT_ASSERT_VALUES_EQUAL(response1->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
        CheckTraversalSchedulerRate(runtime, tableInfo.SaTabletId);

        auto response2 = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender, TDuration::Seconds(5));
        UNIT_ASSERT(!response2);

        // Terminal retries must not rescan.
        size_t results = 0;
        auto observer = runtime.AddObserver<TEvStatistics::TEvAnalyzeActorResult>([&](auto&) { ++results; });
        runtime.SendToPipe(tabletPipe, sender, MakeAnalyzeRequest({tableInfo.PathId}, operationId).release());
        const auto replay = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(replay->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
        CheckTraversalSchedulerRate(runtime, tableInfo.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(results, 0);
    }

    Y_UNIT_TEST_TWIN(AnalyzeCompletionStartsQueuedWork, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto first = CreateEmptyTable(env, "Database", "First", ColumnShard);
        const auto second = CreateEmptyTable(env, "Database", "Second", ColumnShard);
        const auto queued = CreateEmptyTable(env, "Database", "Queued", ColumnShard);
        WaitForSchemeShardStatsUpdate(runtime, first.PathId.OwnerId, true);
        const auto aggregator = ResolveTablet(runtime, first.SaTabletId);
        TBlockEvents<TEvStatistics::TEvAnalyzeActorResult> firstResult(runtime, [&](auto& ev) {
            return ev->GetRecipientRewrite() == aggregator && ev->Get()->Final;
        });
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(first.SaTabletId, sender,
            MakeAnalyzeRequest({first.PathId, second.PathId}, "operationA", "/Root/Database").release());
        runtime.WaitFor("first traversal result", [&] { return !firstResult.empty(); }, TDuration::Seconds(30));

        auto ticks = runtime.AddObserver<TStatisticsAggregatorTestAccess::TTraversalTick>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == aggregator) {
                ev.Reset();
            }
        });

        // Only A's completion may start B.
        TBlockEvents<TStatisticsAggregatorTestAccess::TTraversalWakeup> wakeup(runtime, [&](auto& ev) {
            return ev->GetRecipientRewrite() == aggregator;
        });
        runtime.SendToPipe(first.SaTabletId, sender,
            MakeAnalyzeRequest({queued.PathId}, "operationB", "/Root/Database").release());
        runtime.WaitFor("submission wakeup", [&] { return !wakeup.empty(); }, TDuration::Seconds(30));
        wakeup.Stop();
        UNIT_ASSERT_VALUES_EQUAL(
            TestGetAnalyzeOp(runtime, first.SaTabletId, "/Root/Database", "operationB").GetAnalyzeOperation().GetState(),
            Ydb::Table::AnalyzeState::STATE_ENQUEUED);

        firstResult.Stop().Unblock();
        for (const TString operationId : {"operationA", "operationB"}) {
            const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(
                sender, TDuration::Seconds(30));
            UNIT_ASSERT_C(response, "Queued traversal did not complete while periodic ticks were held");
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetOperationId(), operationId);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
        }
        CheckTableSummaryRowCount(runtime, queued.PathId, 0);
        CheckTableSummaryRowCount(runtime, second.PathId, 0);
    }

    Y_UNIT_TEST_TWIN(ParallelAnalyzeSkipsBusyPaths, ColumnShard) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.AppConfig->MutableStatisticsConfig()->SetAnalyzeMaxTablesInFlight(1);
            settings.FeatureFlags.SetEnableBackgroundAnalyzeChangeRatio(false);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto a = CreateEmptyTable(env, "Database", "A", ColumnShard);
        const auto b = CreateEmptyTable(env, "Database", "B", ColumnShard);
        const auto c = CreateEmptyTable(env, "Database", "C", ColumnShard);
        WaitForSchemeShardStatsUpdate(runtime, a.PathId.OwnerId, true);
        const auto sender = runtime.AllocateEdgeActor();
        const auto pipe = runtime.ConnectToPipe(a.SaTabletId, sender, 0, GetPipeConfigWithRetries());
        const auto submit = [&](const TTableInfo& table, const TString& id) {
            runtime.SendToPipe(pipe, sender, MakeAnalyzeRequest({table.PathId}, id, "/Root/Database").release());
        };
        const auto state = [&](const TString& id) {
            return TestGetAnalyzeOp(runtime, a.SaTabletId, "/Root/Database", id).GetAnalyzeOperation().GetState();
        };

        TBlockEvents<TEvStatistics::TEvAnalyzeActorResult> results(runtime, [](auto& ev) {
            return ev->Get()->Final;
        });
        submit(a, "firstA");
        runtime.WaitFor("first table", [&] { return results.size() == 1; }, TDuration::Seconds(30));
        submit(a, "secondA");
        submit(b, "firstB");
        submit(c, "firstC");
        runtime.SendToPipe(pipe, sender, new TEvTablet::TEvGetCounters());
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(sender));
        UNIT_ASSERT_VALUES_EQUAL(state("firstB"), Ydb::Table::AnalyzeState::STATE_ENQUEUED);
        SetAggregatorStatisticsConfig(env, a.SaTabletId, true, false, 2);
        runtime.WaitFor("second table bypassed busy A", [&] { return results.size() == 2; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(state("firstA"), Ydb::Table::AnalyzeState::STATE_IN_PROGRESS);
        UNIT_ASSERT_VALUES_EQUAL(state("secondA"), Ydb::Table::AnalyzeState::STATE_ENQUEUED);
        UNIT_ASSERT_VALUES_EQUAL(state("firstB"), Ydb::Table::AnalyzeState::STATE_IN_PROGRESS);
        UNIT_ASSERT_VALUES_EQUAL(state("firstC"), Ydb::Table::AnalyzeState::STATE_ENQUEUED);

        TestCancelAnalyzeOp(runtime, a.SaTabletId, "/Root/Database", "firstB", Ydb::StatusIds::SUCCESS);
        runtime.WaitFor("C acquired the cancelled slot", [&] { return results.size() == 3; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(state("firstA"), Ydb::Table::AnalyzeState::STATE_IN_PROGRESS);
        UNIT_ASSERT_VALUES_EQUAL(state("secondA"), Ydb::Table::AnalyzeState::STATE_ENQUEUED);
        UNIT_ASSERT_VALUES_EQUAL(state("firstB"), Ydb::Table::AnalyzeState::STATE_CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(state("firstC"), Ydb::Table::AnalyzeState::STATE_IN_PROGRESS);

        results.Stop().Unblock();
        THashSet<TString> replied;
        for (size_t i = 0; i < 4; ++i) {
            const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender, TDuration::Seconds(30));
            UNIT_ASSERT(response);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT(replied.insert(record.GetOperationId()).second);
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), record.GetOperationId() == "firstB"
                ? NKikimrStat::TEvAnalyzeResponse::STATUS_CANCELLED : NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
        }
        CheckTableSummaryRowCount(runtime, a.PathId, 0);
        CheckTableSummaryRowCount(runtime, c.PathId, 0);

        // The periodic scheduler should pick up a fresh table while B is in its cancellation cooldown.
        const auto fresh = CreateEmptyTable(env, "Database", "Fresh", ColumnShard);
        THashSet<TPathId> background;
        auto progress = runtime.AddObserver<TEvStatistics::TEvAnalyzeActorProgress>([&](auto& ev) {
            if (ev->Get()->OperationId.empty()) {
                background.insert(ev->Get()->PathId);
            }
        });
        SetAggregatorStatisticsConfig(env, a.SaTabletId, true, true, 2);
        runtime.WaitFor("background scan of the fresh table", [&] { return background.contains(fresh.PathId); },
            TDuration::Seconds(30));
        CheckTraversalSchedulerRate(runtime, a.SaTabletId);
        UNIT_ASSERT(!background.contains(b.PathId));
    }

    Y_UNIT_TEST_QUAD(ParallelAnalyzeResumesTablesAfterReboot, ColumnShard, LowerLimit) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.AppConfig->MutableStatisticsConfig()->SetAnalyzeMaxTablesInFlight(2);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto a = CreateEmptyTable(env, "Database", "A", ColumnShard);
        const auto b = CreateEmptyTable(env, "Database", "B", ColumnShard);
        WaitForSchemeShardStatsUpdate(runtime, a.PathId.OwnerId, true);
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeAnalyzeRequest({a.PathId, b.PathId}, "both", "/Root/Database");
        request->Record.MutableTables(0)->SetPath(a.Path);
        request->Record.MutableTables(1)->SetPath(b.Path);
        TBlockEvents<TEvStatistics::TEvAnalyzeActorResult> results(runtime, [](auto& ev) {
            return ev->Get()->Final;
        });
        runtime.SendToPipe(a.SaTabletId, sender, request.release());
        runtime.WaitFor("two active tables in one operation", [&] { return results.size() == 2; }, TDuration::Seconds(30));

        if constexpr (LowerLimit) {
            const auto aggregator = ResolveTablet(runtime, a.SaTabletId);
            bool delivered = false;
            auto updates = runtime.AddObserver<NConsole::TEvConsole::TEvConfigNotificationRequest>([&](const auto& ev) {
                const auto& stats = ev->Get()->Record.GetConfig().GetStatisticsConfig();
                if (ev->GetRecipientRewrite() == aggregator && stats.HasAnalyzeMaxTablesInFlight()
                        && stats.GetAnalyzeMaxTablesInFlight() == 1) {
                    delivered = true;
                }
            });
            auto configure = std::make_unique<NConsole::TEvConsole::TEvConfigureRequest>();
            auto* item = configure->Record.AddActions()->MutableAddConfigItem()->MutableConfigItem();
            item->SetKind(NKikimrConsole::TConfigItem::StatisticsConfigItem);
            item->MutableUsageScope()->MutableTenantAndNodeTypeFilter();
            auto* stats = item->MutableConfig()->MutableStatisticsConfig();
            *stats = env.GetSettings()->AppConfig->GetStatisticsConfig();
            stats->SetAnalyzeMaxTablesInFlight(1);
            runtime.SendToPipe(MakeConsoleID(), sender, configure.release());
            const auto response = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigureResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS,
                response->Get()->Record.ShortDebugString());
            runtime.WaitFor("lower table limit delivered", [&] { return delivered; }, TDuration::Seconds(30));
        }
        WaitForAggregatorCommit(runtime, a.SaTabletId);
        RebootTablet(runtime, a.SaTabletId, runtime.AllocateEdgeActor());
        // The pre-reboot results are still held, so only the recovered tables can produce new results.
        const size_t recovered = LowerLimit ? 1 : 2;
        runtime.WaitFor("recovered active tables", [&] { return results.size() >= 2 + recovered; }, TDuration::Seconds(30));
        const auto op = TestGetAnalyzeOp(runtime, a.SaTabletId, "/Root/Database", "both").GetAnalyzeOperation();
        UNIT_ASSERT_VALUES_EQUAL(op.GetState(), Ydb::Table::AnalyzeState::STATE_IN_PROGRESS);
        UNIT_ASSERT_VALUES_EQUAL(op.InProgressPathsSize(), recovered);

        results.Stop().Unblock();
        const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender, TDuration::Seconds(30));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetOperationId(), "both");
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
        const auto done = TestGetAnalyzeOp(runtime, a.SaTabletId, "/Root/Database", "both").GetAnalyzeOperation();
        UNIT_ASSERT_VALUES_EQUAL(done.DonePathsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(done.GetProgress(), 100.0f);
        CheckTableSummaryRowCount(runtime, a.PathId, 0);
        CheckTableSummaryRowCount(runtime, b.PathId, 0);
    }

    Y_UNIT_TEST_TWIN(ParallelBackgroundAnalyzeGivesQueuedUsersPriority, ColumnShard) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            auto* config = settings.AppConfig->MutableStatisticsConfig();
            config->SetAnalyzeMaxTablesInFlight(2);
            config->SetBaseStatsSendInitialDelaySeconds(3);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const TVector<TTableInfo> tables{
            CreateEmptyTable(env, "Database", "A", ColumnShard),
            CreateEmptyTable(env, "Database", "B", ColumnShard),
            CreateEmptyTable(env, "Database", "C", ColumnShard),
            CreateEmptyTable(env, "Database", "D", ColumnShard)};
        const auto tabletId = tables.front().SaTabletId;
        WaitForSchemeShardStatsUpdate(runtime, tables.front().PathId.OwnerId, true);
        const auto aggregator = ResolveTablet(runtime, tabletId);
        THashMap<TActorId, TPathId> paths;
        THashMap<TActorId, TString> operations;
        auto progress = runtime.AddObserver<TEvStatistics::TEvAnalyzeActorProgress>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == aggregator) {
                paths[ev->Sender] = ev->Get()->PathId;
                operations[ev->Sender] = ev->Get()->OperationId;
            }
        });
        TBlockEvents<TEvStatistics::TEvAnalyzeActorResult> results(runtime, [&](auto& ev) {
            return ev->GetRecipientRewrite() == aggregator && ev->Get()->Final;
        });
        SetAggregatorStatisticsConfig(env, tabletId, true, true);
        runtime.WaitFor("two background traversals", [&] { return results.size() == 2; }, TDuration::Seconds(30));
        const TPathId first = paths.at(results.front()->Sender);
        const TPathId second = paths.at(results.back()->Sender);
        UNIT_ASSERT_UNEQUAL(first, second);
        UNIT_ASSERT(operations.at(results.front()->Sender).empty());
        UNIT_ASSERT(operations.at(results.back()->Sender).empty());
        const auto eligible = FindIf(tables, [&](const auto& table) {
            return table.PathId != first && table.PathId != second;
        });
        UNIT_ASSERT(eligible != tables.end());

        // Hold completion/submit wakeups so the next periodic tick chooses
        // between the queued user request and other overdue background tables.
        auto wakeups = runtime.AddObserver<TStatisticsAggregatorTestAccess::TTraversalWakeup>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == aggregator) {
                ev.Reset();
            }
        });
        const auto sender = runtime.AllocateEdgeActor();
        const auto pipe = runtime.ConnectToPipe(tabletId, sender, 0, GetPipeConfigWithRetries());
        runtime.SendToPipe(pipe, sender, MakeAnalyzeRequest({eligible->PathId}, "user", "/Root/Database").release());
        runtime.SendToPipe(pipe, sender, new TEvTablet::TEvGetCounters());
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(sender));
        UNIT_ASSERT_VALUES_EQUAL(TestGetAnalyzeOp(runtime, tabletId, "/Root/Database", "user").GetAnalyzeOperation().GetState(),
            Ydb::Table::AnalyzeState::STATE_ENQUEUED);

        results.Unblock(1);
        runtime.WaitFor("queued table starts before background", [&] { return results.size() == 2; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(operations.at(results.back()->Sender), "user");
        UNIT_ASSERT_VALUES_EQUAL(paths.at(results.back()->Sender), eligible->PathId);
        results.Stop().Unblock();
        const auto user = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender, TDuration::Seconds(30));
        UNIT_ASSERT(user);
        UNIT_ASSERT_VALUES_EQUAL(user->Get()->Record.GetOperationId(), "user");
        UNIT_ASSERT_VALUES_EQUAL(user->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
    }

    Y_UNIT_TEST_TWIN(AnalyzeBackgroundFailuresWaitForPeriodicTick, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = PrepareTable(env, "Database", "Table", ColumnShard);
        // Keep the table stale after failed scans.
        WaitForRowCount(runtime, 0, table.PathId, ColumnTableRowsNumber);
        const auto aggregator = ResolveTablet(runtime, table.SaTabletId);
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvStatistics::TEvAnalyzeActorResult> results(runtime, [&](auto& ev) {
            return ev->GetRecipientRewrite() == aggregator && ev->Get()->Final;
        });
        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, true);

        for (bool queuedAnalyze : {false, true}) {
            runtime.WaitFor("background traversal result", [&] { return !results.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
            using TTraversalTick = TStatisticsAggregatorTestAccess::TTraversalTick;
            TTraversalTick::TPtr tick;
            auto ticks = runtime.AddObserver<TTraversalTick>([&](auto& ev) {
                if (ev->GetRecipientRewrite() == aggregator) {
                    UNIT_ASSERT(!tick);
                    tick = std::move(ev);
                }
            });
            runtime.WaitFor("periodic traversal tick", [&] { return bool(tick); }, TDuration::Seconds(30));

            if (queuedAnalyze) {
                // Drop the submission wakeup to isolate the completion wakeup.
                TBlockEvents<TStatisticsAggregatorTestAccess::TTraversalWakeup> wakeup(runtime, [&](auto& ev) {
                    return ev->GetRecipientRewrite() == aggregator;
                });
                runtime.SendToPipe(table.SaTabletId, sender,
                    MakeAnalyzeRequest({table.PathId}, "operation", "/Root/Database").release());
                runtime.WaitFor("submission wakeup", [&] { return !wakeup.empty(); }, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(
                    TestGetAnalyzeOp(runtime, table.SaTabletId, "/Root/Database", "operation").GetAnalyzeOperation().GetState(),
                    Ydb::Table::AnalyzeState::STATE_ENQUEUED);
            }

            auto& result = *results.front()->Get();
            UNIT_ASSERT_C(result.Status == TEvStatistics::TEvAnalyzeActorResult::EStatus::Success,
                result.Issues.ToString());
            result.Status = TEvStatistics::TEvAnalyzeActorResult::EStatus::InternalError;
            result.Issues.AddIssue(NYql::TIssue("Injected background scan failure"));
            if (queuedAnalyze) {
                results.Stop();
            }
            results.Unblock();

            if (queuedAnalyze) {
                const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(
                    sender, TDuration::Seconds(30));
                UNIT_ASSERT_C(response, "Queued ANALYZE did not advance after a failed background traversal");
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetOperationId(), "operation");
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
                CheckTableSummaryRowCount(runtime, table.PathId, ColumnTableRowsNumber);
            } else {
                runtime.SimulateSleep(TDuration::Seconds(5));
                UNIT_ASSERT_C(results.empty(), "Failed background traversal retried while periodic ticks were held");
                ticks.Remove();
                runtime.Send(tick.Release(), aggregator.NodeId() - runtime.GetFirstNodeId(), true);
            }
        }
    }

    Y_UNIT_TEST_TWIN(TraversalSchedulerStartsOnceAfterEnable, ColumnShard) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.FeatureFlags.SetEnableColumnStatistics(false);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = CreateEmptyTable(env, "Database", "Table", ColumnShard);
        CheckTraversalSchedulerRate(runtime, table.SaTabletId, /*started=*/false);

        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, false);
        CheckTraversalSchedulerRate(runtime, table.SaTabletId);
        for (size_t i = 0; i < 3; ++i) {
            SetAggregatorStatisticsConfig(env, table.SaTabletId, false, false);
            SetAggregatorStatisticsConfig(env, table.SaTabletId, true, false);
        }
        CheckTraversalSchedulerRate(runtime, table.SaTabletId);

        SetAggregatorStatisticsConfig(env, table.SaTabletId, false, false);
        // Let the pending tick stop the periodic chain.
        runtime.SimulateSleep(TDuration::Seconds(2));
        CheckTraversalSchedulerRate(runtime, table.SaTabletId, /*started=*/false);

        const auto sender = runtime.AllocateEdgeActor();
        for (double sampleRate : {1.0, 0.5}) {
            auto request = MakeAnalyzeRequest({table.PathId}, "disabledOperation");
            request->Record.MutableTables(0)->SetSampleRate(sampleRate);
            runtime.SendToPipe(table.SaTabletId, sender, request.release());
            const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender, TDuration::Seconds(5));
            UNIT_ASSERT(response);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetOperationId(), "disabledOperation");
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_ERROR);
            NYql::TIssues issues;
            NYql::IssuesFromMessage(record.GetIssues(), issues);
            UNIT_ASSERT_C(issues.ToString().Contains("Column statistics are disabled"), issues.ToString());
        }

        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, false);
        CheckTraversalSchedulerRate(runtime, table.SaTabletId);
        Analyze(runtime, table.SaTabletId, {table.PathId});
    }

    Y_UNIT_TEST_TWIN(AnalyzeMultiOperationId, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);
        auto sender = runtime.AllocateEdgeActor();

        auto GetOperationId = [] (size_t i) { return TStringBuilder() << "operationId" << i; };

        TBlockEvents<TEvStatistics::TEvSaveStatisticsQueryResponse> block(runtime);

        const size_t numEvents = 10;

        auto tabletPipe = runtime.ConnectToPipe(tableInfo.SaTabletId, sender, 0, {});

        for (size_t i = 0; i < numEvents; ++i) {
            auto analyzeRequest = MakeAnalyzeRequest({tableInfo.PathId}, GetOperationId(i));
            runtime.SendToPipe(tabletPipe, sender, analyzeRequest.release());
        }

        block.Unblock();
        block.Stop();

        for (size_t i = 0; i < numEvents; ++i) {
            auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender);
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetOperationId(), GetOperationId(i));
        }
    }

    Y_UNIT_TEST(RecoverDroppedBackgroundTable) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = CreateEmptyTable(env, "Database", "Table", false);
        Analyze(runtime, table.SaTabletId, {table.PathId}, "baseline");
        const auto oldAggregator = ResolveTablet(runtime, table.SaTabletId);
        TBlockEvents<TEvStatistics::TEvAnalyzeActorResult> results(runtime, [&](auto& ev) {
            return ev->GetRecipientRewrite() == oldAggregator && ev->Get()->Final;
        });
        runtime.AdvanceCurrentTime(TDuration::Days(2));
        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, true);
        runtime.WaitFor("background traversal awaiting completion", [&] { return !results.empty(); });

        DropTable(env, "Database", "Table");
        bool removed = false;
        auto reports = runtime.AddObserver<TEvStatistics::TEvSchemeShardStats>([&](auto& ev) {
            if (ev->Get()->Record.GetSchemeShardId() == table.PathId.OwnerId) {
                NKikimrStat::TSchemeShardStats stats;
                if (stats.ParseFromString(ev->Get()->Record.GetStats())) {
                    removed = !AnyOf(stats.GetEntries(), [&](const auto& entry) {
                        return TPathId::FromProto(entry.GetPathId()) == table.PathId;
                    });
                }
            }
        });
        runtime.WaitFor("dropped table to leave SchemeShard statistics", [&] { return removed; });
        WaitForAggregatorCommit(runtime, table.SaTabletId);
        RebootTablet(runtime, table.SaTabletId, runtime.AllocateEdgeActor());
        const auto aggregator = ResolveTablet(runtime, table.SaTabletId);
        size_t deletes = 0;
        auto deleted = runtime.AddObserver<TEvStatistics::TEvDeleteStatisticsQueryResponse>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == aggregator && ev->Get()->Success) {
                ++deletes;
            }
        });
        // The startup configuration disables background collection. The pending path must survive it.
        runtime.SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(deletes, 0);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::TABLE_SUMMARY, ""), 1);
        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, true);
        runtime.WaitFor("cleanup of the recovered dropped table", [&] { return deletes != 0; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::TABLE_SUMMARY, ""), 0);
    }

    Y_UNIT_TEST(RecoveryExpiresAnalyzeBeforeResumingWork) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = CreateEmptyTable(env, "Database", "Table", false);
        const auto oldAggregator = ResolveTablet(runtime, table.SaTabletId);
        const auto sender = runtime.AllocateEdgeActor();
        size_t admissions = 0;
        auto wakeups = runtime.AddObserver<TStatisticsAggregatorTestAccess::TTraversalWakeup>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == oldAggregator) {
                ++admissions;
            }
        });
        TBlockEvents<TEvStatistics::TEvAnalyzeActorResult> results(runtime, [&](auto& ev) {
            return ev->GetRecipientRewrite() == oldAggregator && ev->Get()->Final;
        });
        runtime.SendToPipe(table.SaTabletId, sender,
            MakeAnalyzeRequest({table.PathId}, "active", "/Root/Database").release());
        runtime.WaitFor("active traversal", [&] { return !results.empty(); });
        runtime.SendToPipe(table.SaTabletId, sender,
            MakeAnalyzeRequest({table.PathId}, "queued", "/Root/Database").release());
        // Each submission schedules a traversal in TTxAnalyze::Complete, after its commit.
        runtime.WaitFor("both submissions committed", [&] { return admissions == 2; }, TDuration::Seconds(30));
        AnalyzeStatus(runtime, sender, table.SaTabletId, "queued", NKikimrStat::TEvAnalyzeStatusResponse::STATUS_ENQUEUED);

        // Hold periodic deadline checks so only startup can fail these operations.
        auto ticks = runtime.AddObserver<TStatisticsAggregatorTestAccess::TDeadlineTick>([](auto& ev) { ev.Reset(); });
        size_t restarted = 0;
        auto progress = runtime.AddObserver<TEvStatistics::TEvAnalyzeActorProgress>([&](auto& ev) {
            if (ev->GetRecipientRewrite() != oldAggregator && ev->Get()->PathId == table.PathId) {
                ++restarted;
            }
        });
        runtime.AdvanceCurrentTime(TDuration::Days(2));
        RebootTablet(runtime, table.SaTabletId, runtime.AllocateEdgeActor());
        THashSet<TString> failed;
        for (size_t i = 0; i < 2; ++i) {
            auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender, TDuration::Seconds(30));
            UNIT_ASSERT(response);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_ERROR);
            NYql::TIssues issues;
            NYql::IssuesFromMessage(record.GetIssues(), issues);
            UNIT_ASSERT_C(issues.ToString().Contains("deadline exceeded"), issues.ToString());
            failed.insert(record.GetOperationId());
        }
        UNIT_ASSERT(failed.contains("active") && failed.contains("queued"));
        runtime.SimulateSleep(TDuration::Seconds(2));
        UNIT_ASSERT_VALUES_EQUAL(restarted, 0);
        for (const auto& id : failed) {
            UNIT_ASSERT_VALUES_EQUAL(TestGetAnalyzeOp(runtime, table.SaTabletId, "/Root/Database", id)
                .GetAnalyzeOperation().GetState(), Ydb::Table::AnalyzeState::STATE_FAILED);
        }
    }

    Y_UNIT_TEST_TWIN(AnalyzeDeadline, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);
        auto sender = runtime.AllocateEdgeActor();

        size_t finals = 0;
        TActorId saId;
        auto resultWatch = runtime.AddObserver<TEvStatistics::TEvAnalyzeActorResult>(
            [&](auto& ev) {
                saId = ev->GetRecipientRewrite();
                if (ev->Get()->Final) {
                    ++finals;
                }
            });
        Y_UNUSED(resultWatch);

        TBlockEvents<TEvStatistics::TEvSaveStatisticsQueryResponse> block(runtime,
            [&](auto& ev) {
                return saId && ev->GetRecipientRewrite() == saId;
            });

        auto analyzeRequest = MakeAnalyzeRequest({tableInfo.PathId});
        runtime.SendToPipe(tableInfo.SaTabletId, sender, analyzeRequest.release());

        runtime.WaitFor("op1 collected", [&]{ return finals >= 1 && !block.empty(); });
        const size_t op1Saves = block.size();

        // Expire only the first operation.
        runtime.AdvanceCurrentTime(TDuration::Hours(23));
        runtime.SendToPipe(tableInfo.SaTabletId, sender,
            MakeAnalyzeRequest({tableInfo.PathId}, "operationId2").release());
        WaitForAggregatorCommit(runtime, tableInfo.SaTabletId);
        runtime.AdvanceCurrentTime(TDuration::Hours(2));

        auto analyzeResponse = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(
            sender, TDuration::Seconds(30));
        UNIT_ASSERT(analyzeResponse);
        const auto& record = analyzeResponse->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetOperationId(), "operationId");
        UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_ERROR);
        UNIT_ASSERT(!record.GetIssues().empty());

        runtime.WaitFor("op2 collected", [&]{ return finals >= 2 && block.size() > op1Saves; });

        // Releasing only op1's blocked saves must not complete op2.
        // Stop blocking first so a stale-triggered follow-up save can finish.
        block.Stop();
        block.Unblock(op1Saves);
        auto staleResponse = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(
            sender, TDuration::Seconds(3));
        UNIT_ASSERT(!staleResponse);

        block.Unblock();
        auto response2 = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(
            sender, TDuration::Seconds(30));
        UNIT_ASSERT(response2);
        UNIT_ASSERT_VALUES_EQUAL(response2->Get()->Record.GetOperationId(), "operationId2");
        UNIT_ASSERT_VALUES_EQUAL(
            response2->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
    }

    Y_UNIT_TEST_TWIN(AnalyzeCancel, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);
        auto sender = runtime.AllocateEdgeActor();

        size_t finalResultsCount = 0;
        auto observer = runtime.AddObserver<TEvStatistics::TEvAnalyzeActorResult>([&](auto& ev) {
            if (ev->Get()->Final) {
                ++finalResultsCount;
            }
        });

        TBlockEvents<TEvDataShard::TEvKqpScan> block(runtime);

        auto analyzeRequest = MakeAnalyzeRequest({tableInfo.PathId});
        auto operationId = analyzeRequest->Record.GetOperationId();
        runtime.SendToPipe(tableInfo.SaTabletId, sender, analyzeRequest.release());

        runtime.WaitFor("TEvKqpScan", [&]{ return !block.empty(); });

        const auto sender2 = runtime.AllocateEdgeActor();
        runtime.SendToPipe(tableInfo.SaTabletId, sender2,
            MakeAnalyzeRequest({tableInfo.PathId}, "operationId2").release());
        WaitForAggregatorCommit(runtime, tableInfo.SaTabletId);

        auto cancelRequest = MakeHolder<TEvStatistics::TEvAnalyzeCancel>();
        cancelRequest->Record.SetOperationId(operationId);
        runtime.SendToPipe(tableInfo.SaTabletId, sender, cancelRequest.Release());

        auto analyzeResponse = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender);
        const auto& record = analyzeResponse->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetOperationId(), "operationId");
        UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_CANCELLED);
        block.Unblock();
        block.Stop();

        const auto response2 = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender2);
        UNIT_ASSERT_VALUES_EQUAL(response2->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);

        // Make sure that only 1 AnalyzeActor successfully finished.
        UNIT_ASSERT_VALUES_EQUAL(finalResultsCount, 1);
    }

    Y_UNIT_TEST_TWIN(AnalyzeRebootSa, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);
        auto sender = runtime.AllocateEdgeActor();
        const TString operationId = "operationId";

        size_t finalResultsCount = 0;
        auto observer = runtime.AddObserver<TEvStatistics::TEvAnalyzeActorResult>([&](auto& ev) {
            if (ev->Get()->Final) {
                ++finalResultsCount;
            }
        });

        TBlockEvents<TEvDataShard::TEvKqpScan> block(runtime);

        auto analyzeRequest1 = MakeAnalyzeRequest({tableInfo.PathId}, operationId);
        runtime.SendToPipe(tableInfo.SaTabletId, sender, analyzeRequest1.release());

        runtime.WaitFor("TEvKqpScan", [&]{ return !block.empty(); });

        // The scan may start before its operation commits.
        WaitForAggregatorCommit(runtime, tableInfo.SaTabletId);
        RebootTablet(runtime, tableInfo.SaTabletId, sender);

        // After restart, the operation must still appear as IN_PROGRESS, not ENQUEUED.
        AnalyzeStatus(runtime, sender, tableInfo.SaTabletId, operationId,
            NKikimrStat::TEvAnalyzeStatusResponse::STATUS_IN_PROGRESS);

        block.Unblock();
        block.Stop();

        // Make sure that new operations can be performed
        auto analyzeRequest2 = MakeAnalyzeRequest({tableInfo.PathId}, "operationId2");
        auto sender2 = runtime.AllocateEdgeActor();
        runtime.SendToPipe(tableInfo.SaTabletId, sender2, analyzeRequest2.release());
        runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender2);

        // A retry of the recovered operation receives its terminal status.
        auto analyzeRequest3 = MakeAnalyzeRequest({tableInfo.PathId}, operationId);
        runtime.SendToPipe(tableInfo.SaTabletId, sender, analyzeRequest3.release());
        runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender);

        // Check that AnalyzeActor on the initial tablet instance got cancelled and
        // only 2 AnalyzeActors successfully finished.
        UNIT_ASSERT_VALUES_EQUAL(finalResultsCount, 2);

        ValidateStatistics(runtime, tableInfo.PathId);
        CheckTraversalSchedulerRate(runtime, tableInfo.SaTabletId);
    }

    Y_UNIT_TEST_TWIN(AnalyzeAbsentFromSchemeShardSnapshot, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();

        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);

        // A new table is missing from SchemeShard snapshots until the next report.
        // ANALYZE must still succeed.
        bool omitted = false;
        auto hideTable = runtime.AddObserver<TEvStatistics::TEvSchemeShardStats>([&](auto& ev) {
            NKikimrStat::TSchemeShardStats statRecord;
            if (!statRecord.ParseFromString(ev->Get()->Record.GetStats())) {
                return;
            }
            NKikimrStat::TSchemeShardStats filtered;
            if (statRecord.HasAreAllStatsFull()) {
                filtered.SetAreAllStatsFull(statRecord.GetAreAllStatsFull());
            }
            bool omittedThisTable = false;
            for (const auto& entry : statRecord.GetEntries()) {
                if (TPathId::FromProto(entry.GetPathId()) == tableInfo.PathId) {
                    omittedThisTable = true;
                    continue;
                }
                *filtered.AddEntries() = entry;
            }
            if (!omittedThisTable) {
                return;
            }
            TString stats;
            UNIT_ASSERT(filtered.SerializeToString(&stats));
            ev->Get()->Record.SetStats(stats);
            omitted = true;
        });
        Y_UNUSED(hideTable);
        runtime.WaitFor("SchemeShard stats without the analyzed table", [&]{ return omitted; });

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});
        ValidateStatistics(runtime, tableInfo.PathId);
    }

    Y_UNIT_TEST_TWIN(AnalyzeDroppedColumnFencesCancelledSave, PeriodicCleanup) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.AppConfig->MutableStatisticsConfig()->SetEnableBackgroundColumnStatsCollection(false);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = CreateEmptyTable(env, "Database", "Table", /*columnShard=*/false);
        WaitForSchemeShardStatsUpdate(runtime, table.PathId.OwnerId);
        const auto sender = runtime.AllocateEdgeActor();
        if (PeriodicCleanup) {
            RunStatisticsCleanupPass(runtime, table.SaTabletId);
            // Hold the save for less than KQP's transaction idle timeout.
            runtime.AdvanceCurrentTime(TDuration::Minutes(4));
        }

        // Hold the first save before it can publish the table summary or advance the fence.
        TBlockEvents<NKqp::TEvKqp::TEvQueryRequest> oldWrite(runtime, [](const auto& ev) {
            return ev->Get()->GetQuery().Contains("DECLARE $attempt AS String");
        });
        runtime.SendToPipe(table.SaTabletId, sender,
            MakeAnalyzeRequest({table.PathId}, "old", "/Root/Database").release());
        runtime.WaitFor("old ANALYZE write", [&] { return !oldWrite.empty(); }, TDuration::Seconds(30));
        oldWrite.Stop();
        TestCancelAnalyzeOp(runtime, table.SaTabletId, "/Root/Database", "old", Ydb::StatusIds::SUCCESS);

        ExecuteYqlScript(env, "ALTER TABLE `/Root/Database/Table` DROP COLUMN `Value`;");
        if (PeriodicCleanup) {
            RunStatisticsCleanupPass(runtime, table.SaTabletId, TDuration::Minutes(1));
        } else {
            Analyze(runtime, table.SaTabletId, {{table.PathId, {2}}}, "dropped-column", "/Root/Database");
        }

        // The old transaction can abort on the new fence. Wait for the retry actor's final reply.
        const auto aggregator = ResolveTablet(runtime, table.SaTabletId);
        bool writeFinished = false;
        auto oldReply = runtime.AddObserver<TEvStatistics::TEvSaveStatisticsQueryResponse>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == aggregator && ev->Get()->PathId == table.PathId) {
                UNIT_ASSERT_C(ev->Get()->Success, ev->Get()->Issues.ToString());
                writeFinished = true;
            }
        });
        oldWrite.Unblock();
        runtime.WaitFor("cancelled ANALYZE write to finish", [&] { return writeFinished; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::TABLE_SUMMARY, ""), 0);
    }

    Y_UNIT_TEST_TWIN(CleanupIdleDroppedTableAfterRecreate, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto old = CreateEmptyTable(env, "Database", "Table", ColumnShard);
        Analyze(runtime, old.SaTabletId, {old.PathId}, "original-table");
        RunStatisticsCleanupPass(runtime, old.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", old.PathId, EStatType::TABLE_SUMMARY, ""), 1);

        DropTable(env, "Database", "Table");
        const auto replacement = CreateEmptyTable(env, "Database", "Table", ColumnShard);
        UNIT_ASSERT_UNEQUAL(old.PathId, replacement.PathId);
        Analyze(runtime, replacement.SaTabletId, {replacement.PathId}, "replacement-table");
        RunStatisticsCleanupPass(runtime, replacement.SaTabletId);

        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", old.PathId, EStatType::TABLE_SUMMARY, ""), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", replacement.PathId, EStatType::TABLE_SUMMARY, ""), 1);
    }

    Y_UNIT_TEST(CleanupIsolatesServerlessTablesWithSameLocalPathId) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Shared", 1, true);
        CreateServerlessDatabase(env, "Tenant1", "/Root/Shared");
        CreateServerlessDatabase(env, "Tenant2", "/Root/Shared");
        const auto first = CreateEmptyTable(env, "Tenant1", "Table", false);
        const auto second = CreateEmptyTable(env, "Tenant2", "Table", false);
        UNIT_ASSERT_VALUES_EQUAL(first.SaTabletId, second.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(first.PathId.LocalPathId, second.PathId.LocalPathId);
        UNIT_ASSERT_UNEQUAL(first.PathId.OwnerId, second.PathId.OwnerId);

        Analyze(runtime, first.SaTabletId, {first.PathId}, "first", "/Root/Tenant1");
        Analyze(runtime, second.SaTabletId, {second.PathId}, "second", "/Root/Tenant2");
        RunStatisticsCleanupPass(runtime, first.SaTabletId);
        auto summaries = [&](TPathId path) {
            return CountStatisticsV2Rows(env, "Shared", path, EStatType::TABLE_SUMMARY, "");
        };
        UNIT_ASSERT_VALUES_EQUAL(summaries(first.PathId), 1);
        UNIT_ASSERT_VALUES_EQUAL(summaries(second.PathId), 1);

        DropTable(env, "Tenant1", "Table");
        RunStatisticsCleanupPass(runtime, first.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(summaries(first.PathId), 0);
        UNIT_ASSERT_VALUES_EQUAL(summaries(second.PathId), 1);
    }

    Y_UNIT_TEST(CleanupKeepsPrimaryKeyHistogramAfterCollectionDisabled) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = PrepareCompositePkTable(env, "Database", "Table", false);
        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, false, {}, true);
        Analyze(runtime, table.SaTabletId, {table.PathId});
        auto histogramCount = [&] {
            return CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::EQ_HEIGHT_HISTOGRAM, "1,2");
        };
        UNIT_ASSERT_VALUES_EQUAL(histogramCount(), 1);

        SetAggregatorStatisticsConfig(env, table.SaTabletId, true, false, {}, false);
        RebootTablet(runtime, table.SaTabletId, runtime.AllocateEdgeActor());
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(histogramCount(), 1);
    }

    Y_UNIT_TEST_TWIN(CleanupDroppedStatisticAndColumn, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = PrepareMultiColumnEqHeightTable(env, "Database", "Table", ColumnShard);
        auto alter = [&](TStringBuf operation) {
            ExecuteYqlScript(env, TStringBuilder() << "ALTER TABLE `/Root/Database/Table` " << operation << ";");
        };
        alter("ADD STATISTICS reversed ON (Value2, Value1) WITH (COUNT_MIN_SKETCH)");
        Analyze(runtime, table.SaTabletId, {table.PathId});
        auto count = [&](EStatType type, TString tags) {
            return CountStatisticsV2Rows(env, "Database", table.PathId, type, tags);
        };
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::EQ_HEIGHT_HISTOGRAM, "2,3"), 1);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::SIMPLE_COLUMN, "3"), 1);

        // Both definitions own the existing histogram for the same ordered pair of tags.
        alter("ADD STATISTICS second_histogram ON (Value1, Value2) WITH (EQ_HEIGHT_HISTOGRAM)");
        alter("DROP STATISTICS multi_stat");
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::EQ_HEIGHT_HISTOGRAM, "2,3"), 1);

        alter("DROP STATISTICS second_histogram");
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::EQ_HEIGHT_HISTOGRAM, "2,3"), 0);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::SIMPLE_COLUMN, "3"), 1);

        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::COUNT_MIN_SKETCH, "3,2"), 1);
        alter("DROP COLUMN Value2");
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::SIMPLE_COLUMN, "3"), 0);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::COUNT_MIN_SKETCH, "3"), 0);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::COUNT_MIN_SKETCH, "3,2"), 0);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::SIMPLE_COLUMN, "2"), 1);
        UNIT_ASSERT_VALUES_EQUAL(count(EStatType::TABLE_SUMMARY, ""), 1);
    }

    Y_UNIT_TEST(CleanupResolvesTablesFromDeletedSchemeShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto moved = PrepareTable(env, "Database", "Moved", false);
        const auto dropped = CreateEmptyTable(env, "Database", "Dropped", false);
        Analyze(runtime, moved.SaTabletId, {moved.PathId, dropped.PathId});
        DropTable(env, "Database", "Dropped");
        ExecuteYqlScript(env, "ALTER TABLE `/Root/Database/Moved` DROP COLUMN Value;");
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", moved.PathId, EStatType::SIMPLE_COLUMN, "2"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", dropped.PathId, EStatType::TABLE_SUMMARY, ""), 1);

        // Both paths were last reported by a SchemeShard that has since been deleted.
        constexpr ui64 formerManager = 123;
        TBlockEvents<TEvStatistics::TEvSchemeShardStats> automaticReports(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetSchemeShardId() != formerManager;
        });
        NKikimrStat::TSchemeShardStats stats;
        for (auto path : {moved.PathId, dropped.PathId}) {
            path.ToProto(stats.AddEntries()->MutablePathId());
        }
        auto report = std::make_unique<TEvStatistics::TEvSchemeShardStats>();
        report->Record.SetSchemeShardId(formerManager);
        UNIT_ASSERT(stats.SerializeToString(report->Record.MutableStats()));
        const auto aggregator = ResolveTablet(runtime, moved.SaTabletId);
        const auto nodeIndex = aggregator.NodeId() - runtime.GetFirstNodeId();
        runtime.Send(aggregator, runtime.AllocateEdgeActor(nodeIndex), report.release(), nodeIndex);
        WaitForAggregatorCommit(runtime, moved.SaTabletId);

        size_t requests = 0;
        auto deleted = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            if (ev->Get()->TabletId == formerManager) {
                ++requests;
                runtime.Send(ev->Sender, ev->GetRecipientRewrite(),
                    new TEvPipeCache::TEvDeliveryProblem(formerManager, false, true, true),
                    ev->Sender.NodeId() - runtime.GetFirstNodeId(), true);
                ev.Reset();
            }
        });
        RunStatisticsCleanupPass(runtime, moved.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(requests, 1);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", dropped.PathId, EStatType::TABLE_SUMMARY, ""), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", moved.PathId, EStatType::SIMPLE_COLUMN, "2"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", moved.PathId, EStatType::TABLE_SUMMARY, ""), 1);
    }

    Y_UNIT_TEST(CleanupRunsBetweenQueuedAnalyzes) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = PrepareTable(env, "Database", "Table", false);
        Analyze(runtime, table.SaTabletId, {table.PathId}, "baseline");
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        ExecuteYqlScript(env, "ALTER TABLE `/Root/Database/Table` DROP COLUMN Value;");
        auto obsoleteRows = [&] {
            return CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::SIMPLE_COLUMN, "2");
        };
        const auto aggregator = ResolveTablet(runtime, table.SaTabletId);
        const auto sender = runtime.AllocateEdgeActor();
        TBlockEvents<TEvStatistics::TEvAnalyzeActorResult> results(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == aggregator && ev->Get()->Final;
        });
        auto submit = [&](TString id) {
            runtime.SendToPipe(table.SaTabletId, sender, MakeAnalyzeRequest({table.PathId}, id, "/Root/Database").release());
        };
        submit("active");
        runtime.WaitFor("active ANALYZE at completion", [&] { return !results.empty(); });
        submit("queued");
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        AnalyzeStatus(runtime, sender, table.SaTabletId, "queued", NKikimrStat::TEvAnalyzeStatusResponse::STATUS_ENQUEUED);
        UNIT_ASSERT_VALUES_EQUAL(obsoleteRows(), 1);

        results.Unblock(1);
        runtime.WaitFor("queued ANALYZE at completion", [&] { return !results.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(obsoleteRows(), 0);
        results.Stop().Unblock();
        for (const TString id : {"active", "queued"}) {
            const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender, TDuration::Seconds(30));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetOperationId(), id);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
        }
    }

    Y_UNIT_TEST_TWIN(CleanupRecoversInterruptedSchemaCheck, Disable) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = PrepareTable(env, "Database", "Table", false);
        Analyze(runtime, table.SaTabletId, {table.PathId});
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        ExecuteYqlScript(env, "ALTER TABLE `/Root/Database/Table` DROP COLUMN Value;");

        const auto previous = ResolveTablet(runtime, table.SaTabletId);
        TBlockEvents<TEvStatisticsCleanupDescribeResult> pending(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == previous && ev->Get()->PathId == table.PathId;
        });
        runtime.AdvanceCurrentTime(TDuration::Minutes(5) + TDuration::Seconds(1));
        runtime.WaitFor("schema check for changed table", [&] { return !pending.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::SIMPLE_COLUMN, "2"), 1);
        if (Disable) {
            SetAggregatorStatisticsConfig(env, table.SaTabletId, false, false);
            pending.Stop().Unblock();
            runtime.SimulateSleep(TDuration::Seconds(2));
            UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::SIMPLE_COLUMN, "2"), 1);
            SetAggregatorStatisticsConfig(env, table.SaTabletId, true, false);
        } else {
            RebootTablet(runtime, table.SaTabletId, runtime.AllocateEdgeActor());
            pending.Stop().Unblock();
        }
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::SIMPLE_COLUMN, "2"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", table.PathId, EStatType::SIMPLE_COLUMN, "1"), 1);
    }

    Y_UNIT_TEST(CleanupDiscoversOrphanedStatisticsAtStartupAndAfterLateWrite) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto dropped = CreateEmptyTable(env, "Database", "Dropped", false);
        const auto live = CreateEmptyTable(env, "Database", "Live", false);
        UNIT_ASSERT_VALUES_EQUAL(dropped.PathId.OwnerId, live.PathId.OwnerId);
        UNIT_ASSERT_LT(dropped.PathId.LocalPathId, live.PathId.LocalPathId);
        Analyze(runtime, live.SaTabletId, {live.PathId});
        DropTable(env, "Database", "Dropped");
        ExecuteYqlScript(env, "ALTER TABLE `/Root/Database/Live` DROP COLUMN Value;");
        auto orphanCount = [&](TPathId path) {
            return CountStatisticsV2Rows(env, "Database", path, EStatType::SIMPLE_COLUMN, "2");
        };
        InsertOrphanedColumnStatistics(runtime, dropped.PathId);
        // Fill the highest path's page with obsolete columns. The dropped path is discovered on the next page.
        InsertOrphanedColumnStatistics(runtime, live.PathId, StatisticsKeysPageSize);
        UNIT_ASSERT_VALUES_EQUAL(orphanCount(dropped.PathId), 1);
        UNIT_ASSERT_VALUES_EQUAL(orphanCount(live.PathId), 1);
        RebootTablet(runtime, live.SaTabletId, runtime.AllocateEdgeActor());
        const auto aggregator = ResolveTablet(runtime, live.SaTabletId);
        auto idle = [&] { return TStatisticsAggregatorTestAccess::IsCleanupIdle(runtime, aggregator); };
        runtime.WaitFor("startup cleanup scheduled", idle);
        TBlockEvents<TEvReadStatisticsKeysResponse> nextPage(runtime, [&](const auto& ev) {
            const auto& paths = ev->Get()->Paths;
            return ev->GetRecipientRewrite() == aggregator && Find(paths, dropped.PathId) != paths.end();
        });
        runtime.AdvanceCurrentTime(TDuration::Minutes(5) + TDuration::Seconds(1));
        runtime.WaitFor("second startup discovery page", [&] { return !nextPage.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(orphanCount(live.PathId), 0);
        nextPage.Stop().Unblock();
        runtime.WaitFor("startup cleanup complete", idle, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(orphanCount(dropped.PathId), 0);

        // A pre-fencing writer commits after both paths have been checked.
        for (const auto path : {dropped.PathId, live.PathId}) {
            InsertOrphanedColumnStatistics(runtime, path);
        }
        RunStatisticsCleanupPass(runtime, live.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(orphanCount(dropped.PathId), 1);
        UNIT_ASSERT_VALUES_EQUAL(orphanCount(live.PathId), 1);

        RunStatisticsCleanupPass(runtime, live.SaTabletId, TDuration::Hours(1));
        UNIT_ASSERT_VALUES_EQUAL(orphanCount(dropped.PathId), 0);
        UNIT_ASSERT_VALUES_EQUAL(orphanCount(live.PathId), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", live.PathId, EStatType::TABLE_SUMMARY, ""), 1);
    }

    Y_UNIT_TEST(CleanupSkipsUnchangedDatabase) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table = CreateEmptyTable(env, "Database", "Table", false);
        Analyze(runtime, table.SaTabletId, {table.PathId});
        RunStatisticsCleanupPass(runtime, table.SaTabletId);

        const auto aggregator = ResolveTablet(runtime, table.SaTabletId);
        size_t roots = 0;
        size_t tables = 0;
        std::optional<ECleanupDescribeStatus> rootStatus;
        auto describes = runtime.AddObserver<TEvStatisticsCleanupDescribeResult>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() != aggregator) {
                return;
            }
            auto& result = *ev->Get();
            if (result.Status == ECleanupDescribeStatus::Root) {
                ++roots;
                if (rootStatus) {
                    result.Status = *rootStatus;
                    result.DatabaseSchemaVersion.reset();
                }
            } else {
                UNIT_ASSERT_VALUES_EQUAL(result.PathId, table.PathId);
                ++tables;
            }
        });
        auto reads = runtime.AddObserver<TEvReadStatisticsKeysResponse>([&](const auto& ev) {
            if (rootStatus != ECleanupDescribeStatus::Root) {
                UNIT_ASSERT_C(ev->GetRecipientRewrite() != aggregator, "Idle cleanup read statistics keys");
            }
        });
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_GT(roots, 0);
        UNIT_ASSERT_VALUES_EQUAL(tables, 0);
        rootStatus = ECleanupDescribeStatus::Unavailable;
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_VALUES_EQUAL(tables, 0);
        // Older SchemeShards successfully describe their root without a database version.
        rootStatus = ECleanupDescribeStatus::Root;
        RunStatisticsCleanupPass(runtime, table.SaTabletId);
        UNIT_ASSERT_GT(tables, 0);
    }

    Y_UNIT_TEST_TWIN(DropTableNavigateError, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();

        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);

        const std::pair<EStatType, TString> storedKeys[] = {
            {EStatType::TABLE_SUMMARY, ""},
            {EStatType::SIMPLE_COLUMN, "1"},
            {EStatType::SIMPLE_COLUMN, "2"},
            {EStatType::COUNT_MIN_SKETCH, "2"},
        };

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId}, "whilePresent");
        CheckCountMinSketch(runtime, tableInfo.PathId, {
            {.Tag = 1, .Probes = std::nullopt},
            {.Tag = 2, .Probes = {{{"1", ColumnTableRowsNumber / 10}, {"2", ColumnTableRowsNumber / 10}, {"10", 0}}}},
        });
        for (const auto& [statType, columnTags] : storedKeys) {
            UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(
                env, "Database", tableInfo.PathId, statType, columnTags), 1);
        }

        DropTable(env, "Database", "Table");

        auto result = Analyze(
            runtime, tableInfo.SaTabletId, {tableInfo.PathId},
            "operationId", {}, NKikimrStat::TEvAnalyzeResponse::STATUS_ERROR);

        NYql::TIssues issues;
        NYql::IssuesFromMessage(result.GetIssues(), issues);
        UNIT_ASSERT_C(issues.ToString().Contains("Could not find table"), issues.ToString());
        for (const auto& [statType, columnTags] : storedKeys) {
            UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(
                env, "Database", tableInfo.PathId, statType, columnTags), 0);
        }

        std::vector<TCountMinSketchProbes> expected = {
            { .Tag = 1, .Probes = std::nullopt },
            { .Tag = 2, .Probes = std::nullopt },
        };
        CheckCountMinSketch(runtime, tableInfo.PathId, expected);
    }

    Y_UNIT_TEST_TWIN(TrickyTableAndColumnNames, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");

        if constexpr (ColumnShard) {
            ExecuteYqlScript(env, R"(
                CREATE TABLE `Root/Database/test\\Test\`test`(
                    key Uint64 NOT NULL,
                    `val-Val` Uint32,
                    PRIMARY KEY (key)
                )
                PARTITION BY HASH(key)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4);
            )");
        } else {
            ExecuteYqlScript(env, R"(
                CREATE TABLE `Root/Database/test\\Test\`test`(
                    key Uint32,
                    `val-Val` Uint32,
                    PRIMARY KEY (key)
                );
            )");
        }

        ui64 saTabletId = 0;
        auto pathId = ResolvePathId(runtime, R"(/Root/Database/test\Test`test)", nullptr, &saTabletId);
        // Check that ANALYZE succeeds with tricky table and column names.
        auto result = Analyze(runtime, saTabletId, {pathId}, "operationId");
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);
    }

    Y_UNIT_TEST_TWIN(DeleteForceTraversalUsesCorrectKey, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto table1 = PrepareTable(env, "Database", "Table1", ColumnShard);
        const auto table2 = PrepareTable(env, "Database", "Table2", ColumnShard);

        auto sender1 = runtime.AllocateEdgeActor();
        auto sender2 = runtime.AllocateEdgeActor();
        auto sender3 = runtime.AllocateEdgeActor();

        TBlockEvents<TEvStatistics::TEvSaveStatisticsQueryResponse> block(runtime);

        auto req1 = MakeAnalyzeRequest({table1.PathId}, "op1");
        runtime.SendToPipe(table1.SaTabletId, sender1, req1.release());
        runtime.WaitFor("TEvSaveStatisticsQueryResponse", [&]{ return block.size() > 0; });

        // Re-send from different sender triggers delete of the queued operation
        auto req2 = MakeAnalyzeRequest({table2.PathId}, "op2");
        runtime.SendToPipe(table1.SaTabletId, sender2, req2.release());
        auto req3 = MakeAnalyzeRequest({table2.PathId}, "op2");
        runtime.SendToPipe(table1.SaTabletId, sender3, req3.release());

        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        RebootTablet(runtime, table1.SaTabletId, sender1);

        block.Unblock();
        block.Stop();

        runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender3);

        // Replacing the queued op2 must preserve the active op1, which resumes
        // after reboot and completes before op2 acquires the single slot.
        const auto op1 = TestGetAnalyzeOp(runtime, table1.SaTabletId, "", "op1");
        UNIT_ASSERT_VALUES_EQUAL(op1.GetAnalyzeOperation().GetState(), Ydb::Table::AnalyzeState::STATE_DONE);
    }

    Y_UNIT_TEST_TWIN(AnalyzeRebootShard, ColumnShard) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto tableInfo = PrepareTable(env, "Database", "Table", ColumnShard);
        auto sender = runtime.AllocateEdgeActor();

        TBlockEvents<TEvDataShard::TEvKqpScan> block(runtime);

        auto analyzeRequest = MakeAnalyzeRequest({tableInfo.PathId});
        runtime.SendToPipe(tableInfo.SaTabletId, sender, analyzeRequest.release());

        runtime.WaitFor("TEvKqpScan", [&]{ return !block.empty(); });
        RebootTablet(runtime, tableInfo.ShardIds[0], sender);
        block.Unblock();
        block.Stop();

        auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvAnalyzeResponse>(sender);
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrStat::TEvAnalyzeResponse::STATUS_SUCCESS);

        ValidateStatistics(runtime, tableInfo.PathId);
    }

    Y_UNIT_TEST(AnalyzeRangeScanCountsNullKeys) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.AppConfig->MutableStatisticsConfig()->SetAnalyzeRowTableWholeTableScanMaxBytes(0);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        ExecuteYqlScript(env, R"(
            CREATE TABLE `Root/Database/Table` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (PARTITION_AT_KEYS = (10));
        )");
        ExecuteYqlScript(env, R"(
            UPSERT INTO `Root/Database/Table` (Key, Value) VALUES
                (NULL, "null"),
                (1, "one"),
                (11, "eleven");
        )");

        const auto tableInfo = ResolveRowTable(runtime, "/Root/Database/Table");
        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});
        CheckTableSummaryRowCount(runtime, tableInfo.PathId, 3);
    }

    Y_UNIT_TEST(AnalyzePgKeyFallsBackToWholeTableScan) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.SetEnableTablePgTypes(true);
            settings.AppConfig->MutableFeatureFlags()->SetEnableTablePgTypes(true);
            settings.AppConfig->MutableStatisticsConfig()->SetAnalyzeRowTableWholeTableScanMaxBytes(0);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        auto setDisablePgCompatibility = [&](bool disabled) {
            for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
                auto& appData = runtime.GetAppData(node);
                NKikimrConfig::TFeatureFlags flags = appData.FeatureFlags;
                flags.SetDisablePgCompatibility(disabled);
                appData.UpdateRuntimeFlags(flags);
            }
        };
        setDisablePgCompatibility(false);
        ExecuteYqlScript(env, R"(
            CREATE TABLE `Root/Database/Table` (
                Key pgint8,
                Value String,
                PRIMARY KEY (Key)
            );
        )");
        ExecuteYqlScript(env, R"(
            UPSERT INTO `Root/Database/Table` (Key, Value) VALUES
                (1pb, "one"),
                (2pb, "two");
        )");

        const auto tableInfo = ResolveRowTable(runtime, "/Root/Database/Table");
        setDisablePgCompatibility(true);

        env.RunInThreadPool([&] {
            NYdb::NTable::TTableClient client(env.GetDriver());
            auto stream = client.StreamExecuteScanQuery("SELECT Key FROM `/Root/Database/Table`;").GetValueSync();
            UNIT_ASSERT_C(stream.IsSuccess(), stream.GetIssues().ToString());
            const auto result = stream.ReadNext().GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::UNSUPPORTED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "PostgreSQL compatibility is disabled");
        });

        bool sawAnalyzeCompilation = false;
        const auto observeCompile = runtime.AddObserver<NKqp::NPrivateEvents::TEvCompileRequest>([&](auto& ev) {
            const auto& request = *ev->Get();
            if (request.Query && request.Query->Settings().IsAnalyze && request.Query->Text().Contains("/Root/Database/Table")) {
                UNIT_ASSERT(!request.DisablePgCompatibility.value_or(true));
                sawAnalyzeCompilation = true;
            }
        });

        Analyze(runtime, tableInfo.SaTabletId, {tableInfo.PathId});
        UNIT_ASSERT(sawAnalyzeCompilation);
        CheckTableSummaryRowCount(runtime, tableInfo.PathId, 2);

        const auto stats = GetStatistics(runtime, tableInfo.PathId, EStatType::SIMPLE_COLUMN, {1u});
        UNIT_ASSERT_VALUES_EQUAL(stats.size(), 1);
        UNIT_ASSERT(stats[0].Success && stats[0].SimpleColumn.Data);
        UNIT_ASSERT_VALUES_EQUAL(stats[0].SimpleColumn.Data->GetTypeId(), NScheme::NTypeIds::Pg);
        UNIT_ASSERT_VALUES_EQUAL(stats[0].SimpleColumn.Data->GetCount(), 2);
    }
}

} // NStat
} // NKikimr
