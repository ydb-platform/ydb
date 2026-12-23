#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>

#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/client/flat_ut_client.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include "ydb_common_ut.h"

#include <util/thread/factory.h>

#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>

using namespace NYdb;
using namespace NYdb::NTable;

namespace {
    constexpr int PopulatedKeysPerWorker = 100;

    class TTableSplitTestServer : public TKikimrWithGrpcAndRootSchema {
    public:
        explicit TTableSplitTestServer(NKikimrConfig::TAppConfig appConfig = {})
            : TKikimrWithGrpcAndRootSchema(std::move(appConfig), {}, {}, false, nullptr,
                [](NKikimr::Tests::TServerSettings& settings) {
                    settings.SetLoggerInitializer([](NKikimr::TTestActorRuntime& runtime) {
                        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_DEBUG);
                    });
                })
        {}
    };
}

void CreateTestTable(NYdb::NTable::TTableClient& client, const TString& name) {
    auto sessionResult = client.CreateSession().ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL(sessionResult.GetStatus(), EStatus::SUCCESS);
    auto session = sessionResult.GetSession();

    {
        auto query = TStringBuilder() << R"(
        --!syntax_v1
        CREATE TABLE `)" << name << R"(` (
            NameHash Uint32,
            Name Utf8,
            Version Uint32,
            `Timestamp` Int64,
            Data String,
            PRIMARY KEY (NameHash, Name)
        );)";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();

        Cerr << result.GetIssues().ToString();
        UNIT_ASSERT_VALUES_EQUAL(result.IsTransportError(), false);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
    }
}

void SetAutoSplitByLoad(NYdb::NTable::TTableClient& client, const TString& tableName, bool enabled) {
    auto sessionResult = client.CreateSession().ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL(sessionResult.GetStatus(), EStatus::SUCCESS);
    auto session = sessionResult.GetSession();

    {
        auto query = TStringBuilder()
                << "--!syntax_v1\n"
                << "ALTER TABLE `" << tableName << "` "
                << "SET AUTO_PARTITIONING_BY_LOAD "
                << (enabled ? "ENABLED" : "DISABLED") << ";";
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();

        Cerr << result.GetIssues().ToString();
        UNIT_ASSERT_VALUES_EQUAL(result.IsTransportError(), false);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
    }
}

void RunQueryInLoop(NYdb::NTable::TTableClient& client, TString query, int keyCount, TAtomic& enough, TString namePrefix, bool requireSuccess = false) {
    auto sessionResult = client.CreateSession().ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL(sessionResult.GetStatus(), EStatus::SUCCESS);
    auto session = sessionResult.GetSession();

    TExecDataQuerySettings querySettings;
    querySettings.KeepInQueryCache(true);

    for (int key = 0 ; key < keyCount && !AtomicGet(enough); ++key) {
        TString name = namePrefix + ToString(key);

        auto paramsBuilder = client.GetParamsBuilder();
        auto params = paramsBuilder
                .AddParam("$name_hash")
                    .Uint32(MurmurHash<ui32>(name.data(), name.size()))
                    .Build()
                .AddParam("$name")
                    .Utf8(name)
                    .Build()
                .AddParam("$version")
                    .Uint32(key%5)
                    .Build()
                .AddParam("$timestamp")
                    .Int64(key%10)
                    .Build()
            .Build();

        auto result = session.ExecuteDataQuery(
                    query,
                    TTxControl::BeginTx().CommitTx(),
                    std::move(params),
                    querySettings)
                .ExtractValueSync();

        if (!result.IsSuccess() && result.GetStatus() != NYdb::EStatus::OVERLOADED) {
            TString err = result.GetIssues().ToString();
            Cerr << result.GetStatus() << ": " << err << Endl;
        }
        UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
        if (requireSuccess) {
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }
};

// Batch populated point lookups so that each child remains busy after a split.
// A single lookup per RPC spreads too little DataShard work over the new shards.
void RunPopulatedReadsInLoop(NYdb::NTable::TTableClient& client, const TString& query,
        TAtomic& enough, const TString& namePrefix) {
    auto sessionResult = client.CreateSession().ExtractValueSync();
    UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
    auto session = sessionResult.GetSession();

    auto paramsBuilder = client.GetParamsBuilder();
    auto& keys = paramsBuilder.AddParam("$keys").BeginList();
    for (int key = 0; key < PopulatedKeysPerWorker; ++key) {
        const TString name = namePrefix + ToString(key);
        keys.AddListItem().BeginStruct()
            .AddMember("NameHash").Uint32(MurmurHash<ui32>(name.data(), name.size()))
            .AddMember("Name").Utf8(name)
            .EndStruct();
    }
    keys.EndList().Build();
    const auto params = paramsBuilder.Build();
    const auto settings = TExecDataQuerySettings().KeepInQueryCache(true);

    for (int iteration = 0; iteration < 100000 && !AtomicGet(enough); ++iteration) {
        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), params, settings)
            .ExtractValueSync();
        if (result.GetStatus() == EStatus::OVERLOADED) {
            continue;
        }
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), PopulatedKeysPerWorker);
    }
}

Y_UNIT_TEST_SUITE(YdbTableSplit) {
    void DoTestSplitByLoad(TKikimrWithGrpcAndRootSchema& server, TString query, bool populatedBatchReads = false, size_t minSplits = 1) {
        NYdb::TDriver driver(TDriverConfig().SetEndpoint(TStringBuilder() << "localhost:" << server.GetPort()));
        NYdb::NTable::TTableClient client(driver);
        NFlatTests::TFlatMsgBusClient oldClient(server.ServerSettings->Port);

        CreateTestTable(client, "/Root/Foo");

        if (populatedBatchReads) {
            IThreadFactory* pool = SystemThreadFactory();

            TAtomic enough = 0;

            TVector<TAutoPtr<IThreadFactory::IThread>> threads;
            threads.resize(10);
            for (size_t i = 0; i < threads.size(); i++) {
                TString namePrefix = ToString(i) + "_";
                TString upsertQuery = R"(
                    DECLARE $name_hash AS Uint32;
                    DECLARE $name AS Utf8;
                    DECLARE $version AS Uint32;
                    DECLARE $timestamp AS Int64;

                    UPSERT INTO `/Root/Foo` (NameHash, Name, Version, Timestamp)
                    VALUES ($name_hash, $name, $version, $timestamp);
                )";
                threads[i] = pool->Run([&client, upsertQuery, &enough, namePrefix]() {
                    RunQueryInLoop(client, upsertQuery, PopulatedKeysPerWorker, enough, namePrefix, /* requireSuccess */ true);
                });
            }
            for (size_t i = 0; i < threads.size(); i++) {
                threads[i]->Join();
            }
            Cerr << "Table filled with data" << Endl;
        }

        SetAutoSplitByLoad(client, "/Root/Foo", true);

        size_t shardsBefore = oldClient.GetTablePartitions("/Root/Foo").size();
        Cerr << "Table has " << shardsBefore << " shards" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(shardsBefore, 1);

        server.Server_->GetRuntime()->GetAppData().DataShardConfig.SetStatsReportIntervalSeconds(0);
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_INFO);

        // Set low CPU usage threshold for robustness
        auto& icb = *server.Server_->GetRuntime()->GetAppData().Icb;
        TControlBoard::SetValue(5, icb.SchemeShardControls.FastSplitCpuPercentageThreshold);
//        TControlBoard::SetValue(1, icb.SchemeShardControls.SplitByLoadEnabled);
        TControlBoard::SetValue(1, icb.DataShardControls.CpuUsageReportThresholdPercent);
        TControlBoard::SetValue(3, icb.DataShardControls.CpuUsageReportIntervalSeconds);

        TAtomic enough = 0;
        TAtomic finished = 0;

        IThreadFactory* pool = SystemThreadFactory();

        TVector<TAutoPtr<IThreadFactory::IThread>> threads;
        threads.resize(10);
        for (size_t i = 0; i < threads.size(); i++) {
            TString namePrefix = ToString(i) + "_";
            threads[i] = pool->Run([&client, &query, &enough, namePrefix, &finished, populatedBatchReads]() {
                if (populatedBatchReads) {
                    RunPopulatedReadsInLoop(client, query, enough, namePrefix);
                } else {
                    RunQueryInLoop(client, query, 100000, enough, namePrefix);
                }
                AtomicIncrement(finished);
            });
        }

        // Wait for split to happen
        while (AtomicGet(finished) < (i64)threads.size()) {
            size_t shardsAfter = oldClient.GetTablePartitions("/Root/Foo").size();
            if (shardsAfter >= shardsBefore + minSplits) {
                AtomicSet(enough, 1);
                break;
            }
            Sleep(TDuration::Seconds(1));
        }

        for (size_t i = 0; i < threads.size(); i++) {
            threads[i]->Join();
        }

        int retries = 5;
        size_t shardsAfter = 0;
        for (;retries > 0; --retries) {
            shardsAfter = oldClient.GetTablePartitions("/Root/Foo").size();
            if (shardsAfter >= shardsBefore + minSplits) {
                break;
            }
            Sleep(TDuration::Seconds(1));
        }
        Cerr << "Table has " << shardsAfter << " shards" << Endl;
        UNIT_ASSERT_C(shardsAfter >= shardsBefore + minSplits, "Table didn't split!!11 O_O");
    }

    Y_UNIT_TEST(SplitByLoadWithReads) {
        TString query =
                "DECLARE $name_hash AS Uint32;\n"
                "DECLARE $name AS Utf8;\n"
                "DECLARE $version AS Uint32;\n"
                "DECLARE $timestamp AS Int64;\n\n"
                "SELECT * FROM `/Root/Foo` \n"
                "WHERE NameHash = $name_hash AND Name = $name";

        TTableSplitTestServer server;
        DoTestSplitByLoad(server, query);
    }

    Y_UNIT_TEST(SplitByLoadWithReadsMultipleSplitsWithData) {
        TString query = R"(
            DECLARE $keys AS List<Struct<NameHash: Uint32, Name: Utf8>>;
            SELECT t.* FROM AS_TABLE($keys) AS k
            INNER JOIN `/Root/Foo` AS t
            ON t.NameHash = k.NameHash AND t.Name = k.Name;
        )";

        NKikimrConfig::TAppConfig appConfig;
        TTableSplitTestServer server(appConfig);
        DoTestSplitByLoad(server, query, /* populated batch reads */ true, /* at least two splits */ 2);
    }

    Y_UNIT_TEST(SplitByLoadWithUpdates) {
        TString query =
                "DECLARE $name_hash AS Uint32;\n"
                "DECLARE $name AS Utf8;\n"
                "DECLARE $version AS Uint32;\n"
                "DECLARE $timestamp AS Int64;\n\n"
                "UPSERT INTO `/Root/Foo` (NameHash, Name, Version, Timestamp) "
                "  VALUES ($name_hash, $name, $version, $timestamp);";

        TTableSplitTestServer server;
        DoTestSplitByLoad(server, query);
    }

    Y_UNIT_TEST(SplitByLoadWithDeletes) {
        TString query =
                "DECLARE $name_hash AS Uint32;\n"
                "DECLARE $name AS Utf8;\n"
                "DECLARE $version AS Uint32;\n"
                "DECLARE $timestamp AS Int64;\n\n"
                "DELETE FROM `/Root/Foo` \n"
                "WHERE NameHash = $name_hash AND Name = $name";

        TTableSplitTestServer server;
        DoTestSplitByLoad(server, query);
    }

    Y_UNIT_TEST(SplitByLoadWithNonEmptyRangeReads) {
        TTableSplitTestServer server;

        NYdb::TDriver driver(TDriverConfig().SetEndpoint(TStringBuilder() << "localhost:" << server.GetPort()));
        NYdb::NTable::TTableClient client(driver);
        NFlatTests::TFlatMsgBusClient oldClient(server.ServerSettings->Port);

        CreateTestTable(client, "/Root/Foo");

        // Fill the table with some data
        {
            TString upsertQuery =
                    "DECLARE $name_hash AS Uint32;\n"
                    "DECLARE $name AS Utf8;\n"
                    "DECLARE $version AS Uint32;\n"
                    "DECLARE $timestamp AS Int64;\n\n"
                    "UPSERT INTO `/Root/Foo` (NameHash, Name, Version, Timestamp) "
                    "  VALUES ($name_hash, $name, $version, $timestamp);";

            TAtomic enough = 0;
            RunQueryInLoop(client, upsertQuery, 2000, enough, "");
        }

        SetAutoSplitByLoad(client, "/Root/Foo", true);

        // Set low CPU usage threshold for robustness
        auto& icb = *server.Server_->GetRuntime()->GetAppData().Icb;
        TControlBoard::SetValue(5, icb.SchemeShardControls.FastSplitCpuPercentageThreshold);
        TControlBoard::SetValue(1, icb.DataShardControls.CpuUsageReportThresholdPercent);
        TControlBoard::SetValue(3, icb.DataShardControls.CpuUsageReportIntervalSeconds);

        size_t shardsBefore = oldClient.GetTablePartitions("/Root/Foo").size();
        Cerr << "Table has " << shardsBefore << " shards" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(shardsBefore, 1);

        server.Server_->GetRuntime()->GetAppData().DataShardConfig.SetStatsReportIntervalSeconds(0);
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_INFO);

        TString rangeQuery =
                "DECLARE $name_hash AS Uint32;\n"
                "DECLARE $name AS Utf8;\n"
                "DECLARE $version AS Uint32;\n"
                "DECLARE $timestamp AS Int64;\n\n"
                "SELECT count(*) FROM `/Root/Foo` \n"
                "WHERE NameHash = $name_hash;";

        TAtomic enough = 0;
        TAtomic finished = 0;

        IThreadFactory* pool = SystemThreadFactory();

        TVector<TAutoPtr<IThreadFactory::IThread>> threads;
        threads.resize(10);
        for (size_t i = 0; i < threads.size(); i++) {
            threads[i] = pool->Run([&client, &rangeQuery, &enough, &finished]() {
                for (int i = 0; i < 10; ++i) {
                    RunQueryInLoop(client, rangeQuery, 2000, enough, "");
                }
                AtomicIncrement(finished);
            });
        }

        // Wait for split to happen
        while (AtomicGet(finished) < (i64)threads.size()) {
            size_t shardsAfter = oldClient.GetTablePartitions("/Root/Foo").size();
            if (shardsAfter > shardsBefore) {
                AtomicSet(enough, 1);
                break;
            }
            Sleep(TDuration::Seconds(1));
        }

        for (size_t i = 0; i < threads.size(); i++) {
            threads[i]->Join();
        }

        int retries = 5;
        size_t shardsAfter = 0;
        for (;retries > 0; --retries) {
            shardsAfter = oldClient.GetTablePartitions("/Root/Foo").size();
            if (shardsAfter > shardsBefore) {
                break;
            }
            Sleep(TDuration::Seconds(1));
        }
        Cerr << "Table has " << shardsAfter << " shards" << Endl;
        UNIT_ASSERT_C(shardsAfter > shardsBefore, "Table didn't split!!11 O_O");
    }

    // Allows to adjust the time
    class TTestTimeProvider : public ITimeProvider {
        TIntrusivePtr<ITimeProvider> RealProvider;
        TAtomic Shift;

    public:
        explicit TTestTimeProvider(TIntrusivePtr<ITimeProvider> realProvider)
            : RealProvider(realProvider)
            , Shift(0)
        {}

        TInstant Now() override {
            return RealProvider->Now() + TDuration::MicroSeconds(AtomicGet(Shift));
        }

        void AddShift(TDuration delta) {
            AtomicAdd(Shift, delta.MicroSeconds());
        }
    };

    Y_UNIT_TEST(MergeByNoLoadAfterSplit) {
        // Create test table and read many rows and trigger split
        TString query =
                "DECLARE $name_hash AS Uint32;\n"
                "DECLARE $name AS Utf8;\n"
                "DECLARE $version AS Uint32;\n"
                "DECLARE $timestamp AS Int64;\n\n"
                "SELECT * FROM `/Root/Foo` \n"
                "WHERE NameHash = $name_hash AND Name = $name";

        TIntrusivePtr<ITimeProvider> originalTimeProvider = NKikimr::TAppData::TimeProvider;
        TIntrusivePtr<TTestTimeProvider> testTimeProvider = new TTestTimeProvider(originalTimeProvider);
        NKikimr::TAppData::TimeProvider = testTimeProvider;

        NKikimrConfig::TAppConfig appConfig;
        TTableSplitTestServer server(appConfig);

        auto& icb = *server.Server_->GetRuntime()->GetAppData().Icb;
        // Set min uptime before merge by load to 10h
        TControlBoard::SetValue(4*3600, icb.SchemeShardControls.MergeByLoadMinUptimeSec);
        TControlBoard::SetValue(10*3600, icb.SchemeShardControls.MergeByLoadMinLowLoadDurationSec);

        Cerr << "Triggering split by load" << Endl;
        DoTestSplitByLoad(server, query);

        // Set split threshold very high and run some more load on new shards
        TControlBoard::SetValue(110, icb.SchemeShardControls.FastSplitCpuPercentageThreshold);

        Cerr << "Loading new shards" << Endl;
        {
            NYdb::TDriver driver(TDriverConfig().SetEndpoint(TStringBuilder() << "localhost:" << server.GetPort()));
            NYdb::NTable::TTableClient client(driver);
            TInstant startTime = testTimeProvider->Now();
            while (testTimeProvider->Now() < startTime + TDuration::Seconds(20)) {
                TAtomic enough = 0;
                RunQueryInLoop(client, query, 1000, enough, "");
            }
        }

        // Set split threshold at 10% so that merge can be trigger after high load goes away
        TControlBoard::SetValue(10, icb.SchemeShardControls.FastSplitCpuPercentageThreshold);

        // Stop all load an see how many partitions the table has
        NFlatTests::TFlatMsgBusClient oldClient(server.ServerSettings->Port);
        size_t shardsBefore = oldClient.GetTablePartitions("/Root/Foo").size();
        Cerr << "Table has " << shardsBefore << " shards" << Endl;
        UNIT_ASSERT_VALUES_UNEQUAL(shardsBefore, 1);

        // Fast forward time a bit multiple time and check that merge doesn't happen
        /*
        for (int i = 0; i < 7; ++i) {
            Cerr << "Fast forward 1h" << Endl;
            testTimeProvider->AddShift(TDuration::Hours(1));
            Sleep(TDuration::Seconds(3));
            UNIT_ASSERT_VALUES_EQUAL(oldClient.GetTablePartitions("/Root/Foo").size(), shardsBefore);
        }*/

        Cerr << "Fast forward > 10h to trigger the merge" << Endl;
        testTimeProvider->AddShift(TDuration::Hours(16));

        // Wait for merge to happen
        size_t shardsAfter = shardsBefore;
        for (int i = 0; i < 20; ++i) {
            size_t shardsAfter = oldClient.GetTablePartitions("/Root/Foo").size();
            if (shardsAfter < shardsBefore) {
                return;
            }
            Sleep(TDuration::Seconds(5));
        }
        UNIT_ASSERT_C(shardsAfter < shardsBefore, "Merge didn't happen!!11 O_O");
    }

    Y_UNIT_TEST(RenameTablesAndSplit) {
        // KIKIMR-14636

        NDataShard::gDbStatsDataSizeResolution = 10;
        NDataShard::gDbStatsRowCountResolution = 10;

        TIntrusivePtr<ITimeProvider> originalTimeProvider = NKikimr::TAppData::TimeProvider;
        TIntrusivePtr<TTestTimeProvider> testTimeProvider = new TTestTimeProvider(originalTimeProvider);
        NKikimr::TAppData::TimeProvider = testTimeProvider;

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableResourcePools(true);
        appConfig.MutableDataShardConfig()->SetStatsReportIntervalSeconds(2);

        TTableSplitTestServer server(appConfig);
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::GRPC_SERVER, NActors::NLog::PRI_NOTICE);
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_PROXY, NActors::NLog::PRI_NOTICE);

        auto connection = NYdb::TDriver(
            TDriverConfig()
                .SetEndpoint(TStringBuilder() << "localhost:" << server.GetPort()));

        NYdb::NTable::TTableClient client(connection);

        auto sessionResult = client.CreateSession().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(sessionResult.GetStatus(), EStatus::SUCCESS);
        auto session = sessionResult.GetSession();

        {
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            CREATE TABLE `/Root/Dir/Foo` (
                NameHash Uint32,
                Name Utf8,
                Version Uint32,
                `Timestamp` Int64,
                Data String,
                PRIMARY KEY (NameHash, Name)
            ) WITH ( UNIFORM_PARTITIONS = 2 );)";
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();

            Cerr << result.GetIssues().ToString();
            UNIT_ASSERT_VALUES_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        { // prepare for split
            auto query = TStringBuilder() << R"(
            --!syntax_v1
            ALTER TABLE  `/Root/Dir/Foo`
            SET (
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 10
            );)";

            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();

            Cerr << result.GetIssues().ToString();
            UNIT_ASSERT_VALUES_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        ui64 partitions = 2;
        do { // wait until merge
            Cerr << "Fast forward 1m" << Endl;
            testTimeProvider->AddShift(TDuration::Minutes(2));
            Sleep(TDuration::Seconds(3));

            auto result = session.DescribeTable("/Root/Dir/Foo", NYdb::NTable::TDescribeTableSettings().WithTableStatistics(true)).ExtractValueSync();
            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            partitions = result.GetTableDescription().GetPartitionsCount();
            Cerr << "partitions " << partitions << Endl;

        } while (partitions == 2);

        { //rename
            auto result = session.RenameTables({{"/Root/Dir/Foo", "/Root/Dir/Bar"}}).ExtractValueSync();
            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        { // add data for triger split
            int key = 0;
            for (int i = 0 ; i < 100; ++i) {
                TValueBuilder rows;
                rows.BeginList();
                for (int j = 0; j < 500; ++j) {
                    key += 1;
                    TString name = "key " + ToString(key);

                    rows.AddListItem()
                        .BeginStruct()
                            .AddMember("NameHash").Uint32(MurmurHash<ui32>(name.data(), name.size()))
                            .AddMember("Name").Utf8(name)
                            .AddMember("Version").Uint32(key%5)
                            .AddMember("Timestamp").Int64(key%10)
                        .EndStruct();
                }
                rows.EndList();

                auto result = client.BulkUpsert("/Root/Dir/Bar", rows.Build()).ExtractValueSync();

                if (!result.IsSuccess() && result.GetStatus() != NYdb::EStatus::OVERLOADED) {
                    TString err = result.GetIssues().ToString();
                    Cerr << result.GetStatus() << ": " << err << Endl;
                }
                UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            }
        }

        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_DEBUG);

        partitions = 1;
        do { // wait until split
            Cerr << "Fast forward 1m" << Endl;
            testTimeProvider->AddShift(TDuration::Minutes(1));
            Sleep(TDuration::Seconds(3));

            auto result = session.DescribeTable("/Root/Dir/Bar", NYdb::NTable::TDescribeTableSettings().WithTableStatistics(true)).ExtractValueSync();
            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            partitions = result.GetTableDescription().GetPartitionsCount();
            Cerr << "partitions " << partitions << Endl;

        } while (partitions == 1);


        { // fail if shema has been broken
            TString readQuery =
                    "SELECT * FROM `/Root/Dir/Bar`;";

            TExecDataQuerySettings querySettings;
            querySettings.KeepInQueryCache(true);

            auto result = session.ExecuteDataQuery(
                        readQuery,
                        TTxControl::BeginTx().CommitTx(),
                        querySettings)
                    .ExtractValueSync();

            if (!result.IsSuccess() && result.GetStatus() != NYdb::EStatus::OVERLOADED) {
                TString err = result.GetIssues().ToString();
                Cerr << result.GetStatus() << ": " << err << Endl;
            }
            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        {
            auto asyncDescDir = NYdb::NScheme::TSchemeClient(connection).ListDirectory("/Root/Dir");
            asyncDescDir.Wait();
            const auto& val = asyncDescDir.GetValue();
            auto entry = val.GetEntry();
            UNIT_ASSERT_EQUAL(entry.Name, "Dir");
            UNIT_ASSERT_EQUAL(entry.Type, NYdb::NScheme::ESchemeEntryType::Directory);

            auto children = val.GetChildren();
            UNIT_ASSERT_VALUES_EQUAL(children.size(), 1);
            for (const auto& child: children) {
                UNIT_ASSERT_EQUAL(child.Type, NYdb::NScheme::ESchemeEntryType::Table);

                auto result = session.DropTable(TStringBuilder() << "Root/Dir" << "/" <<  child.Name).ExtractValueSync();
                UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
                UNIT_ASSERT_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetStatus());
            }
        }
    }
}
