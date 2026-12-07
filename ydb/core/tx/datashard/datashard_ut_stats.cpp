#include "conflicts_cache.h"
#include "datashard_active_transaction.h"
#include "datashard_ut_common_kqp.h"
#include <ydb/core/tablet_flat/shared_cache_counters.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers_flags_n.h>  // for Y_UNIT_TEST_FLAGS_N
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/tablet_flat/test/libs/table/test_make.h>
#include <ydb/core/testlib/actors/block_events.h>

namespace NKikimr {

using namespace NKikimr::NDataShard;
using namespace NKikimr::NDataShard::NKqpHelpers;
using namespace NSchemeShard;
using namespace Tests;

namespace {
    void UpsertRows(TServer::TPtr server, TActorId sender, ui32 keyFrom = 0, ui32 keyTo = 2000) {
        TString query = "UPSERT INTO `/Root/table-1` (key, value) VALUES ";
        for (auto key : xrange(keyFrom, keyTo)) {
            if (key != keyFrom)
                query += ", ";
            query += "(" + ToString(key) + ", " + ToString(key) + ") ";
        }
        ExecSQL(server, sender, query);
    }

    std::function<bool(const NKikimrTableStats::TTableStats& stats)> HasPartCountCondition(ui64 count) {
        return [count](const NKikimrTableStats::TTableStats& stats) {
            return stats.GetPartCount() >= count;
        };
    }

    std::function<bool(const NKikimrTableStats::TTableStats& stats)> HasRowCountCondition(ui64 count) {
        return [count](const NKikimrTableStats::TTableStats& stats) {
            return stats.GetRowCount() >= count;
        };
    }

    std::function<bool(const NKikimrTableStats::TTableStats& stats)> HasSchemaChangesCondition() {
        Cerr << "waiting for schema changes" << Endl;
        return [](const NKikimrTableStats::TTableStats& stats) {
            return stats.GetHasSchemaChanges();
        };
    }

    std::function<bool(const NKikimrTableStats::TTableStats& stats)> DoesNotHaveSchemaChangesCondition() {
        Cerr << "waiting for no schema changes" << Endl;
        return [](const NKikimrTableStats::TTableStats& stats) {
            return !stats.GetHasSchemaChanges();
        };
    }
}

Y_UNIT_TEST_SUITE(DataShardStats) {

    NKikimrTableStats::TTableStats GetTableStats(TTestActorRuntime& runtime, ui64 tabletId, ui64 tableId) {
        auto sender = runtime.AllocateEdgeActor();
        auto request = MakeHolder<TEvDataShard::TEvGetTableStats>(tableId);
        runtime.SendToPipe(tabletId, sender, request.Release(), 0, GetPipeConfigWithRetries());

        auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetTableStatsResult>(sender);
        return ev->Get()->Record.GetTableStats();
    }

    TVector<std::pair<ui64, ui64>> ReadHistogram(NKikimrTableStats::THistogram histogram) {
        TVector<std::pair<ui64, ui64>> result;
        for (auto b : histogram.GetBuckets()) {
            TSerializedCellVec key(b.GetKey());
            auto keyValue = key.GetCells()[0].AsValue<ui32>();
            result.push_back({keyValue, b.GetValue()});
        }
        return result;
    }

    Y_UNIT_TEST(OneChannelStatsCorrect) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();
        bool bTreeIndex = runtime.GetAppData().FeatureFlags.GetEnableLocalDBBtreeIndex();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        ui64 shard1 = shards.at(0);

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 1), (2, 2), (3, 3)");

        {
            Cerr << "... waiting for stats after upsert" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetDataSize(), 728);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetIndexSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetImmediateTxCompleted(), 1);
        }

        CompactTable(runtime, shard1, tableId1, false);

        {
            Cerr << "... waiting for stats after compaction" << Endl;
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(1));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetDataSize(), 65);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetIndexSize(), bTreeIndex ? 0 : 54);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().TierStatsSize(), 0);

            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetChannel(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetDataSize(), 65);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetIndexSize(), bTreeIndex ? 0 : 54);
        }

        Upsert(runtime, sender, shard1, tableId1, TShardedTableOptions().Columns_, 1, 100, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        {
            Cerr << "... waiting for stats after write" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 4);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetImmediateTxCompleted(), 2);
        }
    }

    Y_UNIT_TEST(MultipleChannelsStatsCorrect) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .AddStoragePool("ssd")
            .AddStoragePool("hdd");

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();
        bool bTreeIndex = runtime.GetAppData().FeatureFlags.GetEnableLocalDBBtreeIndex();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto opts = TShardedTableOptions()
            .Columns({{"key", "Uint32", true, false}, {"value", "Uint32", false, false}, {"value2", "Uint32", false, false, "hdd"}})
            .Families({{.Name = "default", .LogPoolKind = "ssd", .SysLogPoolKind = "ssd", .DataPoolKind = "ssd"}, {.Name = "hdd", .DataPoolKind = "hdd"}});
        CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto shard1 = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value, value2) VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3)");

        {
            Cerr << "... waiting for stats after upsert" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetDataSize(), 800);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetIndexSize(), 0);
        }

        CompactTable(runtime, shard1, tableId1, false);

        {
            Cerr << "... waiting for stats after compaction" << Endl;
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(1));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetDataSize(), 115);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetIndexSize(), bTreeIndex ? 0 : 82);

            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetChannel(), 1); // ssd
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetDataSize(), 65);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetIndexSize(), bTreeIndex ? 0 : 82);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[1].GetChannel(), 2); // hdd
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[1].GetDataSize(), 50);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[1].GetIndexSize(), 0);
        }
    }

    Y_UNIT_TEST_FLAGS_N(HistogramStatsCorrect, bool EnableDataShardSplitHistogramSorting, bool EnableDataShardSplitKeySelection, bool EnableDataShardSplitHistogramOmission) {
        const auto gDbStatsDataSizeResolutionBefore = NDataShard::gDbStatsDataSizeResolution;
        const auto gDbStatsRowCountResolutionBefore = NDataShard::gDbStatsRowCountResolution;
        NDataShard::gDbStatsDataSizeResolution = 1; // by page stats
        NDataShard::gDbStatsRowCountResolution = 1;

        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableDataShardSplitHistogramSorting(EnableDataShardSplitHistogramSorting)
            .SetEnableDataShardSplitKeySelection(EnableDataShardSplitKeySelection)
            .SetEnableDataShardSplitHistogramOmission(EnableDataShardSplitHistogramOmission)
        ;
        serverSettings.AppConfig->MutableDataShardConfig()->SetStatsReportIntervalSeconds(1);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();
        bool bTreeIndex = runtime.GetAppData().FeatureFlags.GetEnableLocalDBBtreeIndex();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        CreateShardedTable(server, sender, "/Root", "table-1", 1);
        const auto shard1 = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");

        UpsertRows(server, sender);

        {
            Cerr << "... waiting for stats after upsert" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 2000);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetDataSize(), 212096);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetIndexSize(), 0);
        }

        CompactTable(runtime, shard1, tableId1, false);

        {
            Cerr << "... waiting for stats after compaction" << Endl;
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(1));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 2000);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetDataSize(), 30100);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetIndexSize(), bTreeIndex ? 233 : 138);

            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetChannel(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetDataSize(), 30100);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetIndexSize(), bTreeIndex ? 233 : 138);
        }

        {
            auto stats = GetTableStats(runtime, shard1, tableId1.PathId.LocalPathId);

            if (EnableDataShardSplitHistogramOmission) {
                UNIT_ASSERT_VALUES_EQUAL(stats.HasDataSizeHistogram(), false);
            } else {
                auto dataSizeHistogram = ReadHistogram(stats.GetDataSizeHistogram());
                TVector<std::pair<ui64, ui64>> expectedDataSizeHistogram = {{475, 7145}, {950, 14290}, {1425, 21435}, {1900, 28580}};
                UNIT_ASSERT_VALUES_EQUAL(expectedDataSizeHistogram, dataSizeHistogram);
            }

            UNIT_ASSERT_VALUES_EQUAL(EnableDataShardSplitKeySelection || EnableDataShardSplitHistogramOmission, stats.HasSplitBySizeSuggestedKey());

            auto rowCountHistogram = ReadHistogram(stats.GetRowCountHistogram());
            TVector<std::pair<ui64, ui64>> expectedRowCountHistogram = {{475, 475}, {950, 950}, {1425, 1425}, {1900, 1900}};
            UNIT_ASSERT_VALUES_EQUAL(expectedRowCountHistogram, rowCountHistogram);
        }

        NDataShard::gDbStatsDataSizeResolution = gDbStatsDataSizeResolutionBefore;
        NDataShard::gDbStatsRowCountResolution = gDbStatsRowCountResolutionBefore;
    }

    Y_UNIT_TEST(BlobsStatsCorrect) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .AddStoragePool("ssd")
            .AddStoragePool("hdd")
            .AddStoragePool("ext");

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();
        bool bTreeIndex = runtime.GetAppData().FeatureFlags.GetEnableLocalDBBtreeIndex();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "String", false, false},
                {"value2", "String", false, false, "hdd"}})
            .Families({
                {.Name = "default", .LogPoolKind = "ssd", .SysLogPoolKind = "ssd", .DataPoolKind = "ssd",
                    .ExternalPoolKind = "ext", .DataThreshold = 100u, .ExternalThreshold = 200u},
                {.Name = "hdd", .DataPoolKind = "hdd"}});
        CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto shard1 = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");

        TString smallValue(150, 'S');
        TString largeValue(1500, 'L');
        ExecSQL(server, sender, (TString)"UPSERT INTO `/Root/table-1` (key, value, value2) VALUES " +
            "(1, \"AAA\", \"AAA\"), " +
            "(2, \"" + smallValue + "\", \"BBB\"), " +
            "(3, \"CCC\", \"" + smallValue + "\"), " +
            "(4, \"" + largeValue + "\", \"BBB\"), " +
            "(5, \"CCC\", \"" + largeValue + "\")");

        {
            Cerr << "... waiting for stats after upsert" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 5);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetDataSize(), 4312);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetIndexSize(), 0);
        }

        CompactTable(runtime, shard1, tableId1, false);

        {
            Cerr << "... waiting for stats after compaction" << Endl;
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(1));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 5);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetDataSize(), 3555);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetIndexSize(), bTreeIndex ? 0 : 82);

            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels().size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetChannel(), 1); // ssd
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetDataSize(), 440); // two small values
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[0].GetIndexSize(), bTreeIndex ? 0 : 82);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[2].GetChannel(), 3); // hdd
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[2].GetDataSize(), 99);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[2].GetIndexSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[1].GetChannel(), 2); // ext
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[1].GetDataSize(), 3016); // two large values
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetChannels()[1].GetIndexSize(), 0);
        }
    }

    Y_UNIT_TEST(SharedCacheGarbage) {
        using namespace NSharedCache;
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "String", true, false}});
        CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto shard1 = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");

        const int batches = 10;
        const int batchItems = 10;
        for (auto batch : xrange(batches)) {
            TString query = "UPSERT INTO `/Root/table-1` (key, value) VALUES ";
            for (auto item = 0; item < batchItems; item++) {
                if (item != 0)
                    query += ", ";
                query += "(0, \"" + TString(7000, 'x') + ToString(batch * batchItems + item) + "\") ";
            }
            Cerr << query << Endl << Endl;
            ExecSQL(server, sender, query);
            CompactTable(runtime, shard1, tableId1, false);

            Cerr << "... waiting for stats after compaction" << Endl;
            auto stats = WaitTableStats(runtime, shard1, HasRowCountCondition((batch + 1) * batchItems));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), (batch + 1) * batchItems);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 1);
        }

        // each batch ~70KB, ~700KB in total
        auto counters = MakeHolder<TSharedPageCacheCounters>(GetServiceCounters(runtime.GetDynamicCounters(), "tablets")->GetSubgroup("type", "S_CACHE"));
        Cerr << "ActiveBytes = " << counters->ActiveBytes->Val() << " PassiveBytes = " << counters->PassiveBytes->Val() << Endl;
        UNIT_ASSERT_LE(counters->Owners->Val(), 2);
        UNIT_ASSERT_LE(counters->PageCollectionOwners->Val(), 2);
    }

    Y_UNIT_TEST(CollectStatsForSeveralParts) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);
        serverSettings.AppConfig->MutableDataShardConfig()
            ->SetStatsReportIntervalSeconds(0);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NLog::PRI_TRACE);

        InitRoot(server, sender);

        NLocalDb::TCompactionPolicyPtr policy = NLocalDb::CreateDefaultUserTablePolicy();
        policy->InMemForceStepsToSnapshot = 1;

        for (auto& gen : policy->Generations) {
            gen.ExtraCompactionPercent = 0;
            gen.ExtraCompactionMinSize = 100;
            gen.ExtraCompactionExpPercent = 0;
            gen.ExtraCompactionExpMaxSize = 0;
            gen.UpliftPartSize = 0;
        }

        auto opts = TShardedTableOptions()
            .Columns({
                {"key", "Uint32", true, false},
                {"value", "Uint32", true, false}})
            .Policy(policy.Get());

        TDisableDataShardLogBatching disableDataShardLogBatching;
        CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto shard1 = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 1), (2, 2), (3, 3)");
        {
            Cerr << "... waiting for stats" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 3);
        }

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (5, 5), (6, 6), (7, 7), (8, 8)");
        {
            Cerr << "... waiting for stats" << Endl;
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(2));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 7);
        }

        runtime.SimulateSleep(TDuration::Seconds(1));
        // a compaction should have happened
        {
            Cerr << "... waiting for stats" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 7);
        }
    }

    Y_UNIT_TEST(NoData) {
        const auto gDbStatsDataSizeResolutionBefore = NDataShard::gDbStatsDataSizeResolution;
        const auto gDbStatsRowCountResolutionBefore = NDataShard::gDbStatsRowCountResolution;
        NDataShard::gDbStatsDataSizeResolution = 1; // by page stats
        NDataShard::gDbStatsRowCountResolution = 1;

        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        const auto shard1 = GetTableShards(server, sender, "/Root/table-1").at(0);

        UpsertRows(server, sender);

        TBlockEvents<NSharedCache::TEvResult> block(runtime, [&](const NSharedCache::TEvResult::TPtr& event) {
            return runtime.FindActorName(event->GetRecipientRewrite()) == "DATASHARD_STATS_BUILDER";
        });

        CompactTable(runtime, shard1, tableId1, false);

        runtime.WaitFor("blocked read", [&]{ return block.size(); }, TDuration::Seconds(10));

        block.Stop().Unblock();

        {
            Cerr << "Waiting stats.." << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_GT(stats.GetTableStats().GetIndexSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetPartCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 2000);
        }

        NDataShard::gDbStatsDataSizeResolution = gDbStatsDataSizeResolutionBefore;
        NDataShard::gDbStatsRowCountResolution = gDbStatsRowCountResolutionBefore;
    }

    Y_UNIT_TEST(Follower) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableForceFollowers(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        //runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        // runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1",
            TShardedTableOptions()
                .Followers(3));
        ui64 shard1 = shards.at(0);

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 1), (2, 2);");

        {
            Cerr << "... waiting leader stats" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowUpdates(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 2);
        }

        {
            auto selectResult = KqpSimpleStaleRoExec(runtime, "SELECT * FROM `/Root/table-1`", "/Root");
            TString expectedSelectResult =
                "{ items { uint32_value: 1 } items { uint32_value: 1 } }, "
                "{ items { uint32_value: 2 } items { uint32_value: 2 } }";
            UNIT_ASSERT_VALUES_EQUAL(selectResult, expectedSelectResult);
        }

        {
            Cerr << "... waiting for follower stats" << Endl;
            auto stats = WaitTableFollowerStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_GE(stats.GetFollowerId(), 1);
            UNIT_ASSERT_LE(stats.GetFollowerId(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRangeReadRows(), 2);
        }
    }

    Y_UNIT_TEST(Tli) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        const ui64 lockTxId = 1011121314;
        i64 txId = 100;
        TShardedTableOptions opts;
        auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", opts);
        ui64 shard1 = shards.at(0);

        auto [tablesMap, ownerId] = GetTablesByPathId(server, shard1);
        const auto& userTable = tablesMap.at(tableId1.PathId);
        const auto& description = userTable.GetDescription();

        {
            Cerr << "... UPSERT" << Endl;
            UpsertOneKeyValue(runtime, sender, shard1, tableId1, opts.Columns_, 1, 1, txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        {
            Cerr << "... waiting for UPSERT stats" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowUpdates(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowCount(), 1);
        }

        {
            Cerr << "... Read and set lock" << Endl;
            auto request1 = GetBaseReadRequest(tableId1, description, 1);
            request1->Record.SetLockTxId(lockTxId);
            AddKeyQuery(*request1, {1});

            auto readResult1 = SendRead(server, shard1, request1.release(), sender);

            UNIT_ASSERT_VALUES_EQUAL(readResult1->Record.TxLocksSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(readResult1->Record.BrokenTxLocksSize(), 0);
        }

        {
            Cerr << "... waiting for SELECT stats" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowReads(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetLocksAcquired(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetLocksBroken(), 0);
        }

        {
            Cerr << "... UPSERT and break lock" << Endl;
            UpsertOneKeyValue(runtime, sender, shard1, tableId1, opts.Columns_, 1, 101, ++txId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        }

        {
            Cerr << "... Read and check broken lock" << Endl;
            auto request2 = GetBaseReadRequest(tableId1, description, 1);
            request2->Record.SetLockTxId(lockTxId);
            AddKeyQuery(*request2, {1});

            auto readResult2 = SendRead(server, shard1, request2.release(), sender);

            UNIT_ASSERT_VALUES_EQUAL(readResult2->Record.TxLocksSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(readResult2->Record.BrokenTxLocksSize(), 1);
        }

        {
            Cerr << "... waiting for SELECT stats with broken locks" << Endl;
            auto stats = WaitTableStats(runtime, shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetDatashardId(), shard1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetRowReads(), 2);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetLocksAcquired(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetLocksBroken(), 1);
        }
    }

    Y_UNIT_TEST(HasSchemaChanges_BTreeIndex) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        ui64 shard1 = shards.at(0);

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 1), (2, 2), (3, 3)");

        CompactTable(runtime, shard1, tableId1, false);
        {
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(1));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetHasSchemaChanges(), false);
        }

        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        WaitTableStats(runtime, shard1, HasSchemaChangesCondition());
        CompactTable(runtime, shard1, tableId1, false);
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());

        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        // turn off doesn't trigger compaction:
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());
        // even after restart:
        RebootTablet(runtime, shard1, sender);
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());
    }

    Y_UNIT_TEST(HasSchemaChanges_ByKeyFilter) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        ui64 shard1 = shards.at(0);

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 1), (2, 2), (3, 3)");

        CompactTable(runtime, shard1, tableId1, false);

        {
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(1));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetHasSchemaChanges(), false);
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetByKeyFilterSize(), 0);
        }

        WaitTxNotification(server, sender,
            AsyncSetEnableFilterByKey(server, "/Root", "table-1", true));
        {
            auto stats = WaitTableStats(runtime, shard1, HasSchemaChangesCondition());
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetByKeyFilterSize(), 0);
        }
        CompactTable(runtime, shard1, tableId1, false);
        {
            auto stats = WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());
            UNIT_ASSERT_GT(stats.GetTableStats().GetByKeyFilterSize(), 0);
        }

        WaitTxNotification(server, sender,
            AsyncSetEnableFilterByKey(server, "/Root", "table-1", false));
        {
            auto stats = WaitTableStats(runtime, shard1, HasSchemaChangesCondition());
            UNIT_ASSERT_GT(stats.GetTableStats().GetByKeyFilterSize(), 0);
        }
        CompactTable(runtime, shard1, tableId1, false);
        {
            auto stats = WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetByKeyFilterSize(), 0);
        }
    }

    Y_UNIT_TEST(HasSchemaChanges_Columns) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        ui64 shard1 = shards.at(0);

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 1), (2, 2), (3, 3)");

        CompactTable(runtime, shard1, tableId1, false);

        {
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(1));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetHasSchemaChanges(), false);
        }

        WaitTxNotification(server, sender,
            AsyncAlterAddExtraColumn(server, "/Root", "table-1"));
        WaitTableStats(runtime, shard1, HasSchemaChangesCondition());
        CompactTable(runtime, shard1, tableId1, false);
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());

        WaitTxNotification(server, sender,
            AsyncAlterDropColumn(server, "/Root", "table-1", "extra"));
        WaitTableStats(runtime, shard1, HasSchemaChangesCondition());
        CompactTable(runtime, shard1, tableId1, false);
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());
    }

    Y_UNIT_TEST(HasSchemaChanges_Families) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            .AddStoragePool("ssd")
            .AddStoragePool("hdd");

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::TABLET_STATS_BUILDER, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto opts = TShardedTableOptions()
            .Columns({{"key", "Uint32", true, false}, {"value", "Uint32", false, false}, {"value2", "Uint32", false, false}})
            .Families({{.Name = "default", .LogPoolKind = "ssd", .SysLogPoolKind = "ssd", .DataPoolKind = "ssd"}});
        CreateShardedTable(server, sender, "/Root", "table-1", opts);
        const auto shard1 = GetTableShards(server, sender, "/Root/table-1").at(0);
        const auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");

        ExecSQL(server, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 1), (2, 2), (3, 3)");

        WaitTxNotification(server, sender,
            AsyncAlterAddExtraColumn(server, "/Root", "table-1"));

        CompactTable(runtime, shard1, tableId1, false);
        {
            auto stats = WaitTableStats(runtime, shard1, HasPartCountCondition(1));
            UNIT_ASSERT_VALUES_EQUAL(stats.GetTableStats().GetHasSchemaChanges(), false);
        }

        WaitTxNotification(server, sender,
            AsyncSetColumnFamily(server, "/Root", "table-1", "value2", {.Name = "hdd", .DataPoolKind = "hdd"}));
        WaitTableStats(runtime, shard1, HasSchemaChangesCondition());
        CompactTable(runtime, shard1, tableId1, false);
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());

        WaitTxNotification(server, sender,
            AsyncSetColumnFamily(server, "/Root", "table-1", "extra", {.Name = "hdd", .DataPoolKind = "hdd"}));
        WaitTableStats(runtime, shard1, HasSchemaChangesCondition());
        CompactTable(runtime, shard1, tableId1, false);
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());

        WaitTxNotification(server, sender,
            AsyncSetColumnFamily(server, "/Root", "table-1", "extra", {.Name = "default", .DataPoolKind = "ssd"}));
        WaitTableStats(runtime, shard1, HasSchemaChangesCondition());
        CompactTable(runtime, shard1, tableId1, false);
        WaitTableStats(runtime, shard1, DoesNotHaveSchemaChangesCondition());
    }

    Y_UNIT_TEST(BackupTableStatsReportInterval) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, sender);

        auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", 1);

        // Create a backup copy table
        {
            auto senderCopy = runtime.AllocateEdgeActor();
            ui64 txId = AsyncCreateCopyTable(
                server, senderCopy, "/Root", "table-2", "/Root/table-1", /*isBackup=*/true);
            WaitTxNotification(server, senderCopy, txId);
        }
        auto tableId2 = ResolveTableId(server, sender, "/Root/table-2");

        std::unordered_map<TLocalPathId, size_t> tableToStatsCount;
        auto observerFunc = [&](auto& ev) {
            const NKikimrTxDataShard::TEvPeriodicTableStats& record = ev->Get()->Record;
            ++tableToStatsCount[record.GetTableLocalId()];
        };
        auto observer = runtime.AddObserver<TEvDataShard::TEvPeriodicTableStats>(observerFunc);

        runtime.WaitFor("First stats event", [&]{ return !tableToStatsCount.empty(); });
        runtime.SimulateSleep(TDuration::Seconds(45));
        // Once every 10 seconds
        UNIT_ASSERT_GE(tableToStatsCount[tableId1.PathId.LocalPathId], 4);
        UNIT_ASSERT_LE(tableToStatsCount[tableId1.PathId.LocalPathId], 5);
        // Once every 30 seconds
        UNIT_ASSERT_GE(tableToStatsCount[tableId2.PathId.LocalPathId], 1);
        UNIT_ASSERT_LE(tableToStatsCount[tableId2.PathId.LocalPathId], 2);
    }

    /**
     * Send the EvGetTableStats message to the given tablet
     * and wait for the EvGetTableStatsResult message to come back.
     *
     * @param[in] runtime The test runtime
     * @param[in] senderActorId The ID of the actor to use for sending messages
     * @param[in] tabletId The ID of the tablet to send the message to
     * @param[in] tableId The ID of the table to send the message to
     * @param[in] collectKeySample If true, request the key sample to be collected
     * @param[in] toFollower If true, send the message to the follower (the leader otherwise)
     *
     * @return The corresponding EvGetTableStatsResult response message
     */
    NKikimrTxDataShard::TEvGetTableStatsResult SendEvTableStats(
        TTestActorRuntime& runtime,
        TActorId senderActorId,
        ui64 tabletId,
        ui64 tableId,
        bool collectKeySample,
        bool toFollower
    ) {
        Cerr << "TEST Sending the EvGetTableStats message to the tablet " << tabletId
            << ", tableId=" << tableId
            << ", collectKeySample=" << collectKeySample
            << ", toFollower=" << toFollower
            << Endl;

        auto request = MakeHolder<TEvDataShard::TEvGetTableStats>(tableId);
        request->Record.SetCollectKeySample(collectKeySample);

        auto pipeConfig = GetPipeConfigWithRetries();
        pipeConfig.ForceFollower = toFollower;

        runtime.SendToPipe(tabletId, senderActorId, request.Release(), 0, pipeConfig);
        auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetTableStatsResult>(senderActorId);

        Cerr << "TEST Received the TEvGetTableStatsResult response from the tablet " << tabletId
            << ", tableId=" << tableId
            << ", collectKeySample=" << collectKeySample
            << ", toFollower=" << toFollower
            << Endl
            << ev->Get()->Record.DebugString()
            << Endl;

        return ev->Get()->Record;
    }

    /**
     * Execute a number of tests, which verify the key sample collection logic
     * in DataShard by sending various EvGetTableStats messages to the tablet
     * leader/follower and verifying the responses in EvGetTableStatsResult.
     *
     * @param[in] testFollower If true, use the follower for testing (the leader otherwise)
     */
    void VerifyKeySampleCollection(bool testFollower, bool EnableDataShardSplitHistogramSorting, bool EnableDataShardSplitKeySelection) {
        const ui64 followerId = (testFollower) ? 1 : 0;

        const ui32 expectedSplitProtocolVersion = [&]() {
            if (EnableDataShardSplitKeySelection) {
                return 2;
            } else if (EnableDataShardSplitHistogramSorting) {
                return 1;
            } else {
                return 0;
            }
        }();

        // Create a table with a single follower
        Cerr << "TEST Creating a sample table" << Endl;

        auto serverSettings = TServerSettings(TPortManager().GetPort(2134))
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableForceFollowers(true)
            .SetEnableDataShardSplitHistogramSorting(EnableDataShardSplitHistogramSorting)
            .SetEnableDataShardSplitKeySelection(EnableDataShardSplitKeySelection)
            .SetEnableDataShardSplitHistogramOmission(false)
        ;

        auto datashardConfig = serverSettings.AppConfig->MutableDataShardConfig();

        const ui32 collectionMinInterval = 5;
        const ui32 collectionMaxInterval = 30;
        const ui32 collectionValidInterval = 15;

        datashardConfig->SetKeyAccessSampleCollectionMinIntervalSeconds(collectionMinInterval);
        datashardConfig->SetKeyAccessSampleCollectionMaxIntervalSeconds(collectionMaxInterval);
        datashardConfig->SetKeyAccessSampleValidityIntervalSeconds(collectionValidInterval);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *(server->GetRuntime());
        auto senderActorId = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, senderActorId);

        auto [shards, tableId] = CreateShardedTable(
            server,
            senderActorId,
            "/Root",
            "table-1",
            TShardedTableOptions()
                .Followers(1)
        );

        const auto shardId = shards.at(0);

        // Populate it with some fake data
        Cerr << "TEST Populating the table with test data" << Endl;
        UpsertRows(server, senderActorId, 1, 100);

        // Before the key sample collection is active, send some reads
        // for some keys - they should be ignored in subsequent key samples.
        // NOTE: also a follower will not be initialized until the first read
        {
            auto result = KqpSimpleExec(
                runtime,
                (
                    "SELECT key FROM `/Root/table-1` "
                    "WHERE (key = 2) OR (key = 4) OR (key = 6) "
                    "ORDER BY key ASC"
                ),
                testFollower /* staleRo */,
                "/Root"
            );

            UNIT_ASSERT_VALUES_EQUAL(
                result,
                (
                    "{ items { uint32_value: 2 } }, "
                    "{ items { uint32_value: 4 } }, "
                    "{ items { uint32_value: 6 } }"
                )
            );
        }

        // Wait for some time to make sure the average CPU values become ready
        runtime.SimulateSleep(TDuration::Seconds(20));

        // TEST 1: Send EvGetTableStats before the key sample collection is active
        //         without requesting a key sample.
        //
        // EXPECTED RESULT: No key sample in the EvGetTableStatsResult response
        //                  because the collection is not active yet
        {
            const TString msg = (
                "TEST 1: EvGetTableStats(collectKeySample=false) "
                "before starting the key sample collection"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                false /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);
            UNIT_ASSERT_C(result.GetTableStats().HasCPUWithKeys(), msg);
            UNIT_ASSERT_C(result.GetTableStats().HasCPUWithoutKeys(), msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTableStats().GetCPUWithKeys(), 0, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasKeyAccessSample(), false, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasSplitByLoadSuggestedKey(), false, msg);
        }

        // TEST 2: Send EvGetTableStats with the collectKeySample flag set to activate
        //         the collection of the key access statistics.
        //
        // EXPECTED RESULT: No key sample in the EvGetTableStatsResult response
        //                  because the collection has not been running long enough
        const auto collectionStartTime = runtime.GetCurrentTime();

        {
            const TString msg = (
                "TEST 2: EvGetTableStats(collectKeySample=true) "
                "to activate the key collection"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                true /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);
            UNIT_ASSERT_C(result.GetTableStats().HasCPUWithKeys(), msg);
            UNIT_ASSERT_C(result.GetTableStats().HasCPUWithoutKeys(), msg);

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasKeyAccessSample(), false, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasSplitByLoadSuggestedKey(), false, msg);
        }

        // Send some additional reads for new keys - they should be captured
        // in the key access sample, but only after the minimal collection times has passed
        {
            auto result = KqpSimpleExec(
                runtime,
                (
                    "SELECT key FROM `/Root/table-1` "
                    "WHERE (key = 12) OR (key = 14) OR (key = 16) "
                    "ORDER BY key ASC"
                ),
                testFollower /* staleRo */,
                "/Root"
            );

            UNIT_ASSERT_VALUES_EQUAL(
                result,
                (
                    "{ items { uint32_value: 12 } }, "
                    "{ items { uint32_value: 14 } }, "
                    "{ items { uint32_value: 16 } }"
                )
            );
        }

        // TEST 3: Send EvGetTableStats before the minimal collection time has passed.
        //
        // EXPECTED RESULT: No key sample in the EvGetTableStatsResult response
        //                  because the collection has not been running long enough
        {
            const TString msg = (
                "TEST 3: EvGetTableStats(collectKeySample=false) "
                "before the min collection time"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                false /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasKeyAccessSample(), false, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasSplitByLoadSuggestedKey(), false, msg);
        }

        // Wait for the collection statistics to be accumulated
        //
        // NOTE: This is exactly min interval + 1 seconds from the moment
        //       the key collection was started to ignore the time
        //       spent on executing the above SELECT queries
        runtime.SimulateSleep(
            TDuration::Seconds(collectionMinInterval + 1)
                - (runtime.GetCurrentTime() - collectionStartTime)
        );

        // TEST 4: Send EvGetTableStats after the minimal collection time has passed.
        //
        // EXPECTED RESULT: The key sample in the EvGetTableStatsResult response
        //                  should be populated because the collection has been running
        //                  for longer than the minimal collection time
        {
            const TString msg = (
                "TEST 4: EvGetTableStats(collectKeySample=false) "
                "after the min collection time"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                false /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);

            const auto keyAccessSample = ReadHistogram(result.GetTableStats().GetKeyAccessSample());
            const TVector<std::pair<ui64, ui64>> expectedKeyAccessSample = {
                {12, 1},
                {14, 1},
                {16, 1},
            };

            UNIT_ASSERT_VALUES_EQUAL_C(keyAccessSample, expectedKeyAccessSample, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasSplitByLoadSuggestedKey(), EnableDataShardSplitKeySelection, msg);
        }

        // TEST 5: Send EvGetTableStats with the collectKeySample flag set to extend
        //         the collection of the key access statistics.
        //
        // EXPECTED RESULT: The key sample in the EvGetTableStatsResult response
        //                  should be populated because the collection has been running
        //                  for longer than the minimal collection time
        const auto collectionExtendTime = runtime.GetCurrentTime();

        {
            const TString msg = (
                "TEST 5: EvGetTableStats(collectKeySample=true) "
                "to extend the duration of the key collection"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                true /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);

            const auto keyAccessSample = ReadHistogram(result.GetTableStats().GetKeyAccessSample());
            const TVector<std::pair<ui64, ui64>> expectedKeyAccessSample = {
                {12, 1},
                {14, 1},
                {16, 1},
            };

            UNIT_ASSERT_VALUES_EQUAL_C(keyAccessSample, expectedKeyAccessSample, msg);
        }

        // TEST 6: Send EvGetTableStats after extending the duration of the key collection
        //
        // EXPECTED RESULT: The key sample in the EvGetTableStatsResult response
        //                  should be populated because the collection has been running
        //                  for longer than the minimal collection time
        {
            const TString msg = (
                "TEST 6: EvGetTableStats(collectKeySample=false) "
                "after extending the duration of the key collection"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                false /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);

            const auto keyAccessSample = ReadHistogram(result.GetTableStats().GetKeyAccessSample());
            const TVector<std::pair<ui64, ui64>> expectedKeyAccessSample = {
                {12, 1},
                {14, 1},
                {16, 1},
            };

            UNIT_ASSERT_VALUES_EQUAL_C(keyAccessSample, expectedKeyAccessSample, msg);
        }

        // Wait for the initial key collection period to expire but before
        // the extended period completes
        //
        // NOTE: This is exactly max interval + 6 seconds from the moment
        //       the key collection was started to ignore the time
        //       spent on executing the above SELECT queries.
        //       6 seconds are needed because the collection expiration is handled
        //       by the periodic task working in DataShard, which runs every 5 seconds
        runtime.SimulateSleep(
            TDuration::Seconds(collectionMaxInterval + 6)
                - (runtime.GetCurrentTime() - collectionStartTime)
        );

        // Send some additional reads for new keys - they should be captured
        // in the key access sample, but only if the key collection was extended
        {
            auto result = KqpSimpleExec(
                runtime,
                (
                    "SELECT key FROM `/Root/table-1` "
                    "WHERE (key = 22) OR (key = 24) OR (key = 26) "
                    "ORDER BY key ASC"
                ),
                testFollower /* staleRo */,
                "/Root"
            );

            UNIT_ASSERT_VALUES_EQUAL(
                result,
                (
                    "{ items { uint32_value: 22 } }, "
                    "{ items { uint32_value: 24 } }, "
                    "{ items { uint32_value: 26 } }"
                )
            );
        }

        // TEST 7: Send EvGetTableStats after the initial collection expires
        //
        // EXPECTED RESULT: The key sample in the EvGetTableStatsResult response
        //                  should be populated because the collection has been extended
        {
            const TString msg = (
                "TEST 7: EvGetTableStats(collectKeySample=false) "
                "after the initial collection period expires"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                false /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);

            const auto keyAccessSample = ReadHistogram(result.GetTableStats().GetKeyAccessSample());
            const TVector<std::pair<ui64, ui64>> expectedKeyAccessSample = {
                {12, 1},
                {14, 1},
                {16, 1},
                {22, 1},
                {24, 1},
                {26, 1},
            };

            UNIT_ASSERT_VALUES_EQUAL_C(keyAccessSample, expectedKeyAccessSample, msg);
        }

        // Wait for the extended key collection period to expire
        //
        // NOTE: This is exactly max interval + 6 seconds from the moment
        //       the key collection was extended to ignore the time
        //       spent on executing the above SELECT queries.
        //       6 seconds are needed because the collection expiration is handled
        //       by the periodic task working in DataShard, which runs every 5 seconds
        runtime.SimulateSleep(
            TDuration::Seconds(collectionMaxInterval + 6)
                - (runtime.GetCurrentTime() - collectionExtendTime)
        );

        // Send some additional reads for new keys - they should not be captured
        // in the key access sample because the collection has already been stopped
        {
            auto result = KqpSimpleExec(
                runtime,
                (
                    "SELECT key FROM `/Root/table-1` "
                    "WHERE (key = 32) OR (key = 34) OR (key = 36) "
                    "ORDER BY key ASC"
                ),
                testFollower /* staleRo */,
                "/Root"
            );

            UNIT_ASSERT_VALUES_EQUAL(
                result,
                (
                    "{ items { uint32_value: 32 } }, "
                    "{ items { uint32_value: 34 } }, "
                    "{ items { uint32_value: 36 } }"
                )
            );
        }

        // TEST 8: Send EvGetTableStats after the extended collection expires
        //
        // EXPECTED RESULT: The key sample in the EvGetTableStatsResult response
        //                  should be populated because the collected key sample
        //                  is still valid
        {
            const TString msg = (
                "TEST 8: EvGetTableStats(collectKeySample=false) "
                "after the extended collection period expires"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                false /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);

            const auto keyAccessSample = ReadHistogram(result.GetTableStats().GetKeyAccessSample());
            const TVector<std::pair<ui64, ui64>> expectedKeyAccessSample = {
                {12, 1},
                {14, 1},
                {16, 1},
                {22, 1},
                {24, 1},
                {26, 1},
            };

            UNIT_ASSERT_VALUES_EQUAL_C(keyAccessSample, expectedKeyAccessSample, msg);
        }

        // Wait for the collected key sample to become invalid
        runtime.SimulateSleep(TDuration::Seconds(collectionValidInterval + 1));

        // Send some additional reads for new keys - they should not be captured
        // in the key access sample because the collection has already been stopped
        {
            auto result = KqpSimpleExec(
                runtime,
                (
                    "SELECT key FROM `/Root/table-1` "
                    "WHERE (key = 42) OR (key = 44) OR (key = 46) "
                    "ORDER BY key ASC"
                ),
                testFollower /* staleRo */,
                "/Root"
            );

            UNIT_ASSERT_VALUES_EQUAL(
                result,
                (
                    "{ items { uint32_value: 42 } }, "
                    "{ items { uint32_value: 44 } }, "
                    "{ items { uint32_value: 46 } }"
                )
            );
        }

        // TEST 9: Send EvGetTableStats after the collected key sample becomes invalid
        //
        // EXPECTED RESULT: No key sample in the EvGetTableStatsResult response
        //                  because the collection is not active and the collected
        //                  key sample has already expired
        {
            const TString msg = (
                "TEST 9: EvGetTableStats(collectKeySample=false) "
                "after the collected key sample becomes invalid"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                false /* collectKeySample */,
                testFollower
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetTabletMetrics().GetCPU(), 0, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasKeyAccessSample(), false, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetTableStats().HasSplitByLoadSuggestedKey(), false, msg);
        }
    }

    /**
     * Verify that the key sample collection works correctly for the leader.
     */
    Y_UNIT_TEST_FLAGS_N(CollectKeySampleLeader, bool EnableDataShardSplitHistogramSorting, bool EnableDataShardSplitKeySelection) {
        VerifyKeySampleCollection(false /* testFollower */, EnableDataShardSplitHistogramSorting, EnableDataShardSplitKeySelection);
    }

    /**
     * Verify that the key sample collection works correctly for the follower.
     */
    Y_UNIT_TEST_FLAGS_N(CollectKeySampleFollower, bool EnableDataShardSplitHistogramSorting, bool EnableDataShardSplitKeySelection) {
        VerifyKeySampleCollection(true /* testFollower */, EnableDataShardSplitHistogramSorting, EnableDataShardSplitKeySelection);
    }

    // Verify that TableStats.SplitByLoadSuggestedKey is set but empty when split boundary can't be selected from the data.
    Y_UNIT_TEST_FLAGS_N(SplitByLoadSuggestedKeyIsEmptyOnNotEnoughData, bool Follower, bool EnableDataShardSplitHistogramOmission) {
        const ui64 followerId = (Follower ? 1 : 0);

        const ui32 collectionMinInterval = 5;
        const ui32 collectionMaxInterval = 30;
        const ui32 collectionValidInterval = 15;

        auto serverSettings = TServerSettings(TPortManager().GetPort(2134))
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableForceFollowers(true)
            .SetEnableDataShardSplitHistogramSorting(true)
            .SetEnableDataShardSplitKeySelection(true)
            .SetEnableDataShardSplitHistogramOmission(EnableDataShardSplitHistogramOmission)
        ;

        const ui32 expectedSplitProtocolVersion = (EnableDataShardSplitHistogramOmission ? 3 : 2);

        {
            auto datashardConfig = serverSettings.AppConfig->MutableDataShardConfig();
            datashardConfig->SetKeyAccessSampleCollectionMinIntervalSeconds(collectionMinInterval);
            datashardConfig->SetKeyAccessSampleCollectionMaxIntervalSeconds(collectionMaxInterval);
            datashardConfig->SetKeyAccessSampleValidityIntervalSeconds(collectionValidInterval);
        }

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *(server->GetRuntime());
        auto senderActorId = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, senderActorId);

        // Create a table with a single follower
        Cerr << "TEST Creating a sample table" << Endl;

        auto [shards, tableId] = CreateShardedTable(
            server,
            senderActorId,
            "/Root",
            "table-1",
            TShardedTableOptions()
                .Followers(1)
        );

        const auto shardId = shards.at(0);

        // Populate it with some fake data
        Cerr << "TEST Populating the table with test data" << Endl;
        UpsertRows(server, senderActorId, 1, 100);

        auto readSingleKey = [&](ui32 key) {
            for (auto i : xrange(3)) {
                Y_UNUSED(i);
                auto result = KqpSimpleExec(
                    runtime,
                    Sprintf("SELECT key FROM `/Root/table-1` WHERE (key = %u)", key),
                    Follower /* staleRo */,
                    "/Root"
                );

                UNIT_ASSERT_VALUES_EQUAL(
                    result,
                    Sprintf("{ items { uint32_value: %u } }", key)
                );
            }
        };

        if (Follower) {
            Cerr << "TEST Read the follower to initialize" << Endl;
            // Read from the follower to make it know the table it serves.
            readSingleKey(10);
        }

        // Send EvGetTableStats with the collectKeySample flag set to activate
        // the collection of the key access statistics.
        //
        // EXPECTED RESULT: No suggested split key in the EvGetTableStatsResult response
        // because the collection has not been running long enough
        const auto collectionStartTime = runtime.GetCurrentTime();

        {
            const TString msg = (
                "TEST EvGetTableStats(collectKeySample=true) "
                "to activate the key collection"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                true /* collectKeySample */,
                Follower /* toFollower */
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);

            const auto& tableStats = result.GetTableStats();
            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasKeyAccessSample(), false, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasSplitByLoadSuggestedKey(), false, msg);
        }

        // Send reads for a single key -- they should be captured in the key access sample.
        readSingleKey(12);

        // Wait for the collection statistics to be accumulated
        //
        // NOTE: This is exactly min interval + 1 seconds from the moment
        // the key collection was started to ignore the time
        // spent on executing the above SELECT queries
        runtime.SimulateSleep(
            TDuration::Seconds(collectionMinInterval + 1)
                - (runtime.GetCurrentTime() - collectionStartTime)
        );

        // Send EvGetTableStats after the minimal collection time has passed.
        //
        // EXPECTED RESULT: The key access sample in the EvGetTableStatsResult response
        // is populated, split key present but is empty as it can't be selected
        // from a single key access histogram.
        {
            const TString msg = (
                "TEST EvGetTableStats(collectKeySample=false) "
                "after first key reads"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                true /* collectKeySample */,
                Follower /* toFollower */
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);

            const auto& tableStats = result.GetTableStats();
            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasKeyAccessSample(), !EnableDataShardSplitHistogramOmission, msg);
            if (!EnableDataShardSplitHistogramOmission) {
                const auto keyAccessSample = ReadHistogram(tableStats.GetKeyAccessSample());
                const TVector<std::pair<ui64, ui64>> expectedKeyAccessSample = {
                    {12, 3},
                };
                UNIT_ASSERT_VALUES_EQUAL_C(keyAccessSample, expectedKeyAccessSample, msg);
            }

            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasSplitByLoadSuggestedKey(), true, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.GetSplitByLoadSuggestedKey().empty(), true, msg);
        }

        // Send additional reads for a second single key.
        readSingleKey(14);

        // Send EvGetTableStats to get updated stats, stats collection is still active.
        //
        // EXPECTED RESULT: The key access sample in the EvGetTableStatsResult response
        // is updated, split key present but is empty as it still can't be selected
        // from a two key access histogram.
        {
            const TString msg = (
                "TEST EvGetTableStats(collectKeySample=false) "
                "after second key reads"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                true /* collectKeySample */,
                Follower /* toFollower */
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);

            const auto& tableStats = result.GetTableStats();
            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasKeyAccessSample(), !EnableDataShardSplitHistogramOmission, msg);
            if (!EnableDataShardSplitHistogramOmission) {
                const auto keyAccessSample = ReadHistogram(tableStats.GetKeyAccessSample());
                const TVector<std::pair<ui64, ui64>> expectedKeyAccessSample = {
                    {12, 3},
                    {14, 3},
                };
                UNIT_ASSERT_VALUES_EQUAL_C(keyAccessSample, expectedKeyAccessSample, msg);
            }

            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasSplitByLoadSuggestedKey(), true, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.GetSplitByLoadSuggestedKey().empty(), true, msg);
        }

        // Send additional reads for a third single key.
        readSingleKey(16);

        // Send EvGetTableStats to get updated stats, stats collection is still active.
        //
        // EXPECTED RESULT: The key access sample in the EvGetTableStatsResult response
        // is updated, split key present and is non empty as 3 entries is enough to
        // select a split key from.
        {
            const TString msg = (
                "TEST EvGetTableStats(collectKeySample=false) "
                "after third key reads"
            );

            Cerr << msg << Endl;

            auto result = SendEvTableStats(
                runtime,
                senderActorId,
                shardId,
                tableId.PathId.LocalPathId,
                true /* collectKeySample */,
                Follower /* toFollower */
            );

            UNIT_ASSERT_VALUES_EQUAL_C(result.GetFollowerId(), followerId, msg);

            const auto& tableStats = result.GetTableStats();
            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.GetSplitProtocolVersion(), expectedSplitProtocolVersion, msg);

            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasKeyAccessSample(), !EnableDataShardSplitHistogramOmission, msg);
            if (!EnableDataShardSplitHistogramOmission) {
                const auto keyAccessSample = ReadHistogram(tableStats.GetKeyAccessSample());
                const TVector<std::pair<ui64, ui64>> expectedKeyAccessSample = {
                    {12, 3},
                    {14, 3},
                    {16, 3},
                };
                UNIT_ASSERT_VALUES_EQUAL_C(keyAccessSample, expectedKeyAccessSample, msg);
            }

            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasSplitByLoadSuggestedKey(), true, msg);
            UNIT_ASSERT_VALUES_EQUAL_C(tableStats.GetSplitByLoadSuggestedKey().empty(), false, msg);
        }
    }

    /**
     * Execute the test, which verifies that the EvGetInfoRequest message
     * is handled correctly by the DataShard leader/follower.
     *
     * @param[in] testFollower If true, use the follower for testing (the leader otherwise)
     */
    void VerifyGetInfo(bool testFollower) {
        const ui64 followerId = (testFollower) ? 1 : 0;

        // Create a table with a single follower
        Cerr << "TEST Creating a sample table" << Endl;

        auto serverSettings = TServerSettings(TPortManager().GetPort(2134))
            .SetDomainName("Root")
            .SetUseRealThreads(false)
            .SetEnableForceFollowers(true);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *(server->GetRuntime());
        auto senderActorId = runtime.AllocateEdgeActor();

        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);

        InitRoot(server, senderActorId);

        auto [shards, tableId] = CreateShardedTable(
            server,
            senderActorId,
            "/Root",
            "table-1",
            TShardedTableOptions()
                .Followers(1)
        );

        const auto shardId = shards.at(0);

        // Send TEvGetInfoRequest to the given leader/follower
        Cerr << "TEST: Sending TEvGetInfoRequest to followerId " << followerId << Endl;

        auto pipeConfig = GetPipeConfigWithRetries();
        pipeConfig.ForceFollower = testFollower;

        runtime.SendToPipe(
            shardId,
            senderActorId,
            new TEvDataShard::TEvGetInfoRequest(),
            0,
            pipeConfig
        );

        auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetInfoResponse>(senderActorId);

        Cerr << "TEST Received the TEvGetInfoResponse response from the tablet " << shardId
            << ", useFollower=" << testFollower
            << Endl
            << ev->Get()->Record.DebugString()
            << Endl;

        UNIT_ASSERT(ev->Get()->Record.GetTabletInfo().HasFollowerId());
        UNIT_ASSERT_EQUAL(ev->Get()->Record.GetTabletInfo().GetFollowerId(), followerId);
    }

    /**
     * Verify that the EvGetInfoRequest message is handled correctly by the leader.
     */
    Y_UNIT_TEST(GetInfoLeader) {
        VerifyGetInfo(false /* testFollower */);
    }

    /**
     * Verify that the EvGetInfoRequest message is handled correctly by the follower.
     */
    Y_UNIT_TEST(GetInfoFollower) {
        VerifyGetInfo(true /* testFollower */);
    }

    /**
     * Send the EvGetTableStats message to the leader and return the reported table stats.
     *
     * Verifies that CPUWithKeys and CPUWithoutKeys are reported if and only if
     * the total CPU usage is reported, so that schemeshard can tell
     * "not measured yet" from "no load of operations with keys".
     *
     * @param[in] expectReady If true, the CPU usage must be already measured
     */
    NKikimrTableStats::TTableStats GetCpuUsageStats(
        TTestActorRuntime& runtime,
        TActorId sender,
        ui64 shardId,
        ui64 tableId,
        const TString& label,
        bool expectReady = true
    ) {
        auto result = SendEvTableStats(runtime, sender, shardId, tableId, false /* collectKeySample */, false /* toFollower */);
        const auto& tableStats = result.GetTableStats();
        const bool hasCpu = result.GetTabletMetrics().HasCPU();

        UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasCPUWithKeys(), hasCpu, label);
        UNIT_ASSERT_VALUES_EQUAL_C(tableStats.HasCPUWithoutKeys(), hasCpu, label);
        if (hasCpu) {
            UNIT_ASSERT_VALUES_EQUAL_C(
                result.GetTabletMetrics().GetCPU(),
                tableStats.GetCPUWithKeys() + tableStats.GetCPUWithoutKeys(),
                label);
        }
        if (expectReady) {
            UNIT_ASSERT_C(hasCpu, label);
        }

        Cerr << "TEST " << label
            << ": CPU=" << result.GetTabletMetrics().GetCPU()
            << ", CPUWithKeys=" << tableStats.GetCPUWithKeys()
            << ", CPUWithoutKeys=" << tableStats.GetCPUWithoutKeys()
            << Endl;

        return tableStats;
    }

    /**
     * Upload rows with keys [firstKey, lastKey] directly via the raw EvUploadRowsRequest
     * protocol (TTxUploadRows), bypassing KQP/TxProxy entirely.
     */
    void UploadRows(
        TServer::TPtr server,
        TActorId sender,
        ui64 shardId,
        const TString& tableName,
        ui32 firstKey,
        ui32 lastKey,
        ui32 rowsPerRequest
    ) {
        auto& runtime = *server->GetRuntime();

        auto [tables, ownerId] = GetTables(server, shardId);
        const auto& userTable = tables.at(tableName);
        const auto& description = userTable.GetDescription();

        std::set<ui32> keyColumnIds(
            description.GetKeyColumnIds().begin(),
            description.GetKeyColumnIds().end()
        );

        for (ui32 chunkStart = firstKey; chunkStart <= lastKey; chunkStart += rowsPerRequest) {
            auto request = std::make_unique<TEvDataShard::TEvUploadRowsRequest>();
            auto& record = request->Record;
            record.SetTableId(userTable.GetPathId());

            auto& rowScheme = *record.MutableRowScheme();
            for (const auto& column : description.GetColumns()) {
                if (!keyColumnIds.contains(column.GetId())) {
                    rowScheme.AddValueColumnIds(column.GetId());
                }
            }
            for (auto columnId : keyColumnIds) {
                rowScheme.AddKeyColumnIds(columnId);
            }

            const ui32 chunkEnd = std::min(chunkStart + rowsPerRequest, lastKey + 1);
            for (ui32 key = chunkStart; key < chunkEnd; ++key) {
                TVector<TCell> keyCells(keyColumnIds.size(), TCell::Make(key));
                TVector<TCell> valueCells(description.ColumnsSize() - keyColumnIds.size(), TCell::Make(key));

                auto& row = *record.AddRows();
                row.SetKeyColumns(TSerializedCellVec::Serialize(keyCells));
                row.SetValueColumns(TSerializedCellVec::Serialize(valueCells));
            }

            runtime.SendToPipe(shardId, sender, request.release(), 0, GetPipeConfigWithRetries());

            auto ev = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), 0);
        }
    }

    /**
     * Verify that UPSERT and SELECT contribute to CPUWithKeys and that the
     * measured load decays toward the idle baseline once user requests stop.
     */
    Y_UNIT_TEST(CpuUsageAttributedToKeyedOperations) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        const auto shardId = shards.at(0);

        auto sampleStats = [&](const TString& label) {
            return GetCpuUsageStats(runtime, sender, shardId, tableId.PathId.LocalPathId, label);
        };

        // Right after the start the total CPU usage is not measured yet,
        // so the split one must not be reported either.
        GetCpuUsageStats(runtime, sender, shardId, tableId.PathId.LocalPathId, "right after start", false /* expectReady */);

        // Let the shard settle down (past the first decaying-average window)
        // before taking the initial, mostly idle sample.
        runtime.SimulateSleep(TDuration::Seconds(20));
        auto idleBefore = sampleStats("idle before any load");

        // A plain UPSERT is a keyed write (goes through TTxWrite/TTxProposeTransactionBase
        // with HasUserTableKeys()).
        UpsertRows(server, sender, 1, 500);
        runtime.SimulateSleep(TDuration::Seconds(20));
        auto afterWrite = sampleStats("after a keyed UPSERT");

        UNIT_ASSERT_GT(afterWrite.GetCPUWithKeys(), idleBefore.GetCPUWithKeys());
        UNIT_ASSERT_GT(afterWrite.GetCPUWithKeys(), afterWrite.GetCPUWithoutKeys());

        // A plain SELECT by key range is a keyed read (goes through the read
        // iterator: TTxReadViaPipeline/TTxReadContinue).
        auto selectResult = KqpSimpleExec(
            runtime,
            "SELECT COUNT(*) FROM `/Root/table-1` WHERE key >= 1 AND key <= 500"
        );
        Y_UNUSED(selectResult);
        runtime.SimulateSleep(TDuration::Seconds(20));
        auto afterRead = sampleStats("after a keyed SELECT");

        UNIT_ASSERT_GT(afterRead.GetCPUWithKeys(), afterRead.GetCPUWithoutKeys());

        runtime.SimulateSleep(TDuration::Seconds(60));
        auto idleAfter = sampleStats("idle after the load stopped");

        UNIT_ASSERT_LT(idleAfter.GetCPUWithKeys(), afterRead.GetCPUWithKeys());
    }

    Y_UNIT_TEST(DeferredWriteConflictsAreKeyedOperations) {
        TConflictsCache::TTxFindWriteConflicts tx(nullptr, 1);
        const NTabletFlatExecutor::ITransaction& transaction = tx;
        UNIT_ASSERT(transaction.IsKeyedOperation());
    }

    Y_UNIT_TEST(DistributedEraseKeepsCpuClassificationAfterUnloadingKeys) {
        for (bool hasKeys : {false, true}) {
            TActiveTransaction tx(TBasicOpInfo(EOperationKind::DistributedErase, 0, 0, TInstant::Zero(), 1));
            UNIT_ASSERT(tx.HasUserTableKeys()); // the payload is not loaded yet

            NKikimrTxDataShard::TDistributedEraseTransaction body;
            auto* rows = body.MutableEraseRowsRequest();
            rows->SetTableId(1);
            rows->AddKeyColumnIds(1);
            if (hasKeys) {
                rows->AddKeyColumns(TSerializedCellVec::Serialize({TCell::Make(ui32(1))}));
            }
            tx.SetTxBody(body.SerializeAsString());
            UNIT_ASSERT(tx.BuildDistributedEraseTx());
            UNIT_ASSERT_VALUES_EQUAL(tx.HasUserTableKeys(), hasKeys);

            tx.ClearTxBody();
            tx.ClearDistributedEraseTx();
            UNIT_ASSERT_VALUES_EQUAL(tx.HasUserTableKeys(), hasKeys);
        }
    }

    /**
     * Verify that direct BulkUpsert requests with row keys contribute to CPUWithKeys.
     */
    Y_UNIT_TEST(BulkUpsertIsKeyedOperation) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        const auto shardId = shards.at(0);

        auto sampleStats = [&](const TString& label) {
            return GetCpuUsageStats(runtime, sender, shardId, tableId.PathId.LocalPathId, label);
        };

        runtime.SimulateSleep(TDuration::Seconds(20));
        auto idleBefore = sampleStats("idle before any load");

        // Each TTxUploadRows commit is very cheap (no query engine, no locks,
        // no distributed transaction machinery), so a large number of rows,
        // split into many separate requests/commits, is needed for its keyed
        // CPU to reliably stand out above the constant-rate keyless background
        // bookkeeping tick (see TDataShard::CollectCpuUsage) accumulated over
        // the same sampling window.
        UploadRows(server, sender, shardId, "table-1", 1, 50'000, 1000);

        runtime.SimulateSleep(TDuration::Seconds(20));
        auto afterBulkUpsert = sampleStats("after a BulkUpsert (TTxUploadRows)");

        UNIT_ASSERT_GT(afterBulkUpsert.GetCPUWithKeys(), idleBefore.GetCPUWithKeys());
        UNIT_ASSERT_GT(afterBulkUpsert.GetCPUWithKeys(), afterBulkUpsert.GetCPUWithoutKeys());
    }

    /**
     * Verify that a rollback of locks without user operations (the way KQP removes
     * locks of read-only transactions) is counted as an operation without keys,
     * even though it accesses keys of the system locks table.
     */
    Y_UNIT_TEST(LockRollbackIsKeylessOperation) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        const auto shardId = shards.at(0);

        auto sampleStats = [&](const TString& label) {
            return GetCpuUsageStats(runtime, sender, shardId, tableId.PathId.LocalPathId, label);
        };

        runtime.SimulateSleep(TDuration::Seconds(20));
        auto idleBefore = sampleStats("idle before any load");

        // Each rollback is cheap, so many of them are needed to stand out above
        // the background bookkeeping (see TDataShard::CollectCpuUsage)
        const ui64 rollbackCount = 1000;
        for (ui64 i = 0; i < rollbackCount; ++i) {
            auto request = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            auto& kqpLocks = *request->Record.MutableLocks();
            kqpLocks.SetOp(NKikimrDataEvents::TKqpLocks::Rollback);

            auto& lock = *kqpLocks.AddLocks();
            lock.SetLockId(1000 + i);
            lock.SetDataShard(shardId);
            lock.SetGeneration(1);
            lock.SetCounter(1);
            lock.SetSchemeShard(tableId.PathId.OwnerId);
            lock.SetPathId(tableId.PathId.LocalPathId);

            Write(runtime, sender, shardId, std::move(request), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }

        runtime.SimulateSleep(TDuration::Seconds(20));
        auto afterRollbacks = sampleStats("after lock rollbacks");

        UNIT_ASSERT_GT(afterRollbacks.GetCPUWithoutKeys(), idleBefore.GetCPUWithoutKeys());
        UNIT_ASSERT_GT(afterRollbacks.GetCPUWithoutKeys(), afterRollbacks.GetCPUWithKeys());
    }

    /**
     * Verify that a read which waits for a conflicting planned transaction, and then
     * is executed by TTxProgressTransaction, is counted as an operation with keys.
     */
    Y_UNIT_TEST(ReadWaitingForDependenciesIsKeyedOperation) {
        TPortManager pm;
        TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false)
            // We need to block transactions with readsets
            .SetEnableDataShardVolatileTransactions(false);

        TServer::TPtr server = new TServer(serverSettings);
        auto& runtime = *server->GetRuntime();
        auto sender = runtime.AllocateEdgeActor();

        InitRoot(server, sender);

        auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
        CreateShardedTable(server, sender, "/Root", "table-2", 1);
        const auto shardId = shards.at(0);
        const auto shardActor = ResolveTablet(runtime, shardId);

        auto sampleStats = [&](const TString& label) {
            return GetCpuUsageStats(runtime, sender, shardId, tableId.PathId.LocalPathId, label);
        };

        // Keep each read small enough to be executed by a single transaction
        const ui32 rowCount = 5000;
        UploadRows(server, sender, shardId, "table-1", 1, rowCount, 1000);
        ExecSQL(server, sender, "UPSERT INTO `/Root/table-2` (key, value) VALUES (1, 10), (2, 20), (3, 30);");

        // Let CPU usage of the load above decay
        runtime.SimulateSleep(TDuration::Seconds(60));
        sampleStats("idle before reads");

        // Block a distributed transaction writing to table-1 until it gets a readset
        ui64 blockedStep = 0;
        std::vector<TEvTxProcessing::TEvReadSet::TPtr> readSets;
        auto captureReadSets = runtime.AddObserver<TEvTxProcessing::TEvReadSet>([&](TEvTxProcessing::TEvReadSet::TPtr& ev) {
            if (ev->GetRecipientRewrite() == shardActor) {
                Cerr << "... captured readset for " << ev->GetRecipientRewrite() << Endl;
                blockedStep = ev->Get()->Record.GetStep();
                readSets.push_back(std::move(ev));
            }
        });

        auto upsertFuture = KqpSimpleSend(runtime, R"(
            UPSERT INTO `/Root/table-1` SELECT * FROM `/Root/table-2`;
        )");

        WaitFor(runtime, [&]{ return readSets.size() > 0; }, "readset");
        captureReadSets.Remove();

        // Reads at the blocked step must wait for the blocked transaction,
        // so most of their work is done after it completes
        const ui32 readCount = 20;
        const auto description = GetTables(server, shardId).first.at("table-1").GetDescription();
        for (ui32 readId = 1; readId <= readCount; ++readId) {
            auto request = GetBaseReadRequest(tableId, description, readId, NKikimrDataEvents::FORMAT_ARROW, TRowVersion(blockedStep, Max<ui64>()));
            AddFullRangeQuery(*request);
            SendReadAsync(server, shardId, request.release(), sender);
        }

        UNIT_ASSERT(!WaitReadResult(server, TDuration::MilliSeconds(100)));

        for (auto& ev : readSets) {
            runtime.Send(ev.Release(), 0, true);
        }
        readSets.clear();

        UNIT_ASSERT_VALUES_EQUAL(FormatResult(AwaitResponse(runtime, std::move(upsertFuture))), "<empty>");

        ui32 finishedReads = 0;
        while (finishedReads < readCount) {
            auto result = WaitReadResult(server);
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
            if (result->Record.GetFinished()) {
                ++finishedReads;
            }
        }

        runtime.SimulateSleep(TDuration::Seconds(20));
        auto afterReads = sampleStats("after reads waiting for dependencies");

        UNIT_ASSERT_GT(afterReads.GetCPUWithKeys(), afterReads.GetCPUWithoutKeys());
    }
}

}
