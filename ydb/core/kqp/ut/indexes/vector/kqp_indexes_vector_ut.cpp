#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/client/minikql_compile/mkql_compile_service.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/gateway/kqp_metadata_loader.h>
#include <ydb/core/kqp/host/kqp_host_impl.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/datashard_impl.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/public/sdk/cpp/adapters/issue/issue.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <yql/essentials/core/services/mounts/yql_mounts.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>

#include <library/cpp/json/json_reader.h>

#include <util/string/printf.h>

#include <algorithm>
#include <format>
#include <unordered_set>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

Y_UNIT_TEST_SUITE(KqpVectorIndexes) {

    constexpr int F_NULLABLE        = 1 << 0;
    constexpr int F_COVERING        = 1 << 1;
    constexpr int F_UNDERSCORE_DATA = 1 << 2;
    constexpr int F_BIT_VECTOR      = 1 << 3;
    constexpr int F_NON_PARTITIONED = 1 << 4;
    constexpr int F_RETURNING       = 1 << 5;
    constexpr int F_SIMILARITY      = 1 << 6;
    constexpr int F_OVERLAP         = 1 << 7;

    NYdb::NTable::TDataQueryResult ExecuteDataQuery(TSession& session, const TString& query) {
        const auto txSettings = TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx();
        return session.ExecuteDataQuery(query, txSettings,
            TExecDataQuerySettings().KeepInQueryCache(true).CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
    }

    TEvKqp::IVectorIndexLevelsCachePtr GetVectorIndexLevelsCache(TTestActorRuntime& runtime) {
        auto edge = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeKqpProxyID(runtime.GetNodeId(0)), edge,
            NActors::NewEvent<TEvKqp::TEvGetVectorIndexLevelsCacheRequest>()));
        auto response = runtime.GrabEdgeEventRethrow<TEvKqp::TEvGetVectorIndexLevelsCacheResponse>(edge);
        return response->Get()->CachePtr;
    }

    void WaitForLevelCacheGrowth(TTestActorRuntime& runtime) {
        auto cache = GetVectorIndexLevelsCache(runtime);
        UNIT_ASSERT(cache);
        runtime.WaitFor("level cache growth", [cache] { return cache->MaxBytes() > 0; });
    }

    std::vector<i64> DoPositiveQueryVectorIndex(TSession& session, TTxSettings txSettings, const TString& query, int flags = 0) {
        {
            auto result = session.ExplainDataQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(),
                "Failed to explain: `" << query << "` with " << result.GetIssues().ToString());

            if (flags & F_COVERING) {
                // Check that the query doesn't use main table
                NJson::TJsonValue plan;
                NJson::ReadJsonTree(result.GetPlan(), &plan, true);
                UNIT_ASSERT(ValidatePlanNodeIds(plan));
                auto mainTableAccess = CountPlanNodesByKv(plan, "Table", "TestTable");
                UNIT_ASSERT_VALUES_EQUAL(mainTableAccess, 0);
            }
        }
        {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(txSettings).CommitTx()
            ).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(),
                "Failed to execute: `" << query << "` with " << result.GetIssues().ToString());

            std::vector<i64> r;
            auto sets = result.GetResultSets();
            for (const auto& set : sets) {
                TResultSetParser parser{set};
                while (parser.TryNextRow()) {
                    auto value = parser.GetValue("pk");
                    UNIT_ASSERT_C(value.GetProto().has_int64_value(), value.GetProto().ShortUtf8DebugString());
                    r.push_back(value.GetProto().int64_value());
                }
            }
            return r;
        }
    }

    void DoPositiveQueriesVectorIndex(TSession& session, TTxSettings txSettings, const TString& mainQuery, const TString& indexQuery, int flags = 0) {
        auto toStr = [](const auto& rs) -> TString {
            TStringBuilder b;
            for (const auto& r : rs) {
                b << r << ", ";
            }
            return b;
        };
        auto mainResults = DoPositiveQueryVectorIndex(session, txSettings, mainQuery);
        absl::c_sort(mainResults);
        UNIT_ASSERT_EQUAL_C(mainResults.size(), 3, toStr(mainResults));
        UNIT_ASSERT_C(std::unique(mainResults.begin(), mainResults.end()) == mainResults.end(), toStr(mainResults));

        auto indexResults = DoPositiveQueryVectorIndex(session, txSettings, indexQuery, flags);
        absl::c_sort(indexResults);
        UNIT_ASSERT_EQUAL_C(indexResults.size(), 3, toStr(indexResults));
        UNIT_ASSERT_C(std::unique(indexResults.begin(), indexResults.end()) == indexResults.end(), toStr(indexResults));

        UNIT_ASSERT_VALUES_EQUAL(mainResults, indexResults);
    }

    void DoPositiveQueriesVectorIndexOrderBy(
        TSession& session,
        TTxSettings txSettings,
        std::string_view function,
        std::string_view direction,
        std::string_view left,
        std::string_view right,
        int flags = 0
    ) {
        constexpr std::string_view uint8Target = "$target = \"\x67\x71\x02\";";
        constexpr std::string_view bitTarget = "$target = \"\x3F\x02\x0A\";";
        const std::string_view target = flags & F_BIT_VECTOR ? bitTarget : uint8Target;
        std::string metric = std::format("Knn::{}({}, {})", function, left, right);
        // no metric in result
        {
            const TString plainQuery(Q1_(std::format(R"({}
                SELECT * FROM `/Root/TestTable`
                ORDER BY {} {}
                LIMIT 3;
            )", target, metric, direction)));
            const TString indexQuery(Q1_(std::format(R"(
                pragma ydb.KMeansTreeSearchTopSize = "3";
                {}
                SELECT * FROM `/Root/TestTable` VIEW index
                ORDER BY {} {}
                LIMIT 3;
            )", target, metric, direction)));
            DoPositiveQueriesVectorIndex(session, txSettings, plainQuery, indexQuery, flags);
        }
        // metric in result
        {
            const TString plainQuery(Q1_(std::format(R"({}
                SELECT {}, `/Root/TestTable`.* FROM `/Root/TestTable`
                ORDER BY {} {}
                LIMIT 3;
            )", target, metric, metric, direction)));
            const TString indexQuery(Q1_(std::format(R"({}
                pragma ydb.KMeansTreeSearchTopSize = "2";
                SELECT {}, `/Root/TestTable`.* FROM `/Root/TestTable` VIEW index
                ORDER BY {} {}
                LIMIT 3;
            )", target, metric, metric, direction)));
            DoPositiveQueriesVectorIndex(session, txSettings, plainQuery, indexQuery, flags);
        }
        // metric as result
        {
            const TString plainQuery(Q1_(std::format(R"({}
                SELECT {} AS m, `/Root/TestTable`.* FROM `/Root/TestTable`
                ORDER BY m {}
                LIMIT 3;
            )", target, metric, direction)));
            const TString indexQuery(Q1_(std::format(R"(
                pragma ydb.KMeansTreeSearchTopSize = "1";
                {}
                SELECT {} AS m, `/Root/TestTable`.* FROM `/Root/TestTable` VIEW index
                ORDER BY m {}
                LIMIT 3;
            )", target, metric, direction)));
            DoPositiveQueriesVectorIndex(session, txSettings, plainQuery, indexQuery, flags);
        }
    }

    void DoPositiveQueriesVectorIndexOrderBy(
        TSession& session,
        TTxSettings txSettings,
        std::string_view function,
        std::string_view direction,
        int flags = 0) {
        // target is left, member is right
        DoPositiveQueriesVectorIndexOrderBy(session, txSettings, function, direction, "$target", "emb", flags);
        // target is right, member is left
        DoPositiveQueriesVectorIndexOrderBy(session, txSettings, function, direction, "emb", "$target", flags);
    }

    void DoPositiveQueriesVectorIndexOrderByCosine(
        TSession& session,
        int flags = 0,
        TTxSettings txSettings = TTxSettings::SerializableRW()) {
        // distance, default direction
        DoPositiveQueriesVectorIndexOrderBy(session, txSettings, "CosineDistance", "", flags);
        // distance, asc direction
        DoPositiveQueriesVectorIndexOrderBy(session, txSettings, "CosineDistance", "ASC", flags);
        // similarity, desc direction
        DoPositiveQueriesVectorIndexOrderBy(session, txSettings, "CosineSimilarity", "DESC", flags);
    }

    TSession DoOnlyCreateTableForVectorIndex(TTableClient& db, int flags = 0) {
        const char* dataCol = flags & F_UNDERSCORE_DATA ? "___data" : "data";
        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            auto tableBuilder = db.GetTableBuilder();
            if (flags & F_NULLABLE) {
                tableBuilder
                    .AddNullableColumn("pk", EPrimitiveType::Int64)
                    .AddNullableColumn("emb", EPrimitiveType::String)
                    .AddNullableColumn(dataCol, EPrimitiveType::String);
            } else {
                tableBuilder
                    .AddNonNullableColumn("pk", EPrimitiveType::Int64)
                    .AddNonNullableColumn("emb", EPrimitiveType::String)
                    .AddNonNullableColumn(dataCol, EPrimitiveType::String);
            }
            tableBuilder.SetPrimaryKeyColumns({"pk"});
            if (!(flags & F_NON_PARTITIONED)) {
                tableBuilder.BeginPartitioningSettings()
                    .SetMinPartitionsCount(3)
                .EndPartitioningSettings();
                auto partitions = TExplicitPartitions{}
                    .AppendSplitPoints(TValueBuilder{}.BeginTuple().AddElement().OptionalInt64(4).EndTuple().Build())
                    .AppendSplitPoints(TValueBuilder{}.BeginTuple().AddElement().OptionalInt64(6).EndTuple().Build());
                tableBuilder.SetPartitionAtKeys(partitions);
            }
            auto result = session.CreateTable("/Root/TestTable", tableBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        return session;
    }

    void DoTruncateTable(TSession& session) {
        const TString truncateTable(Q_(R"(
            TRUNCATE TABLE `/Root/TestTable`;
        )"));

        auto result = session.ExecuteSchemeQuery(truncateTable).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    bool IsTableEmpty(TSession& session, const TString& tablePath) {
        TString query = Sprintf(R"(
            SELECT COUNT(*) FROM `%s`;
        )"
        , tablePath.c_str());

        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        auto count = parser.ColumnParser(0).GetUint64();
        return count == 0;
    }

    void DoOnlyUpsertValuesIntoTable(TSession& session, int flags = 0) {
        const char* dataCol = flags & F_UNDERSCORE_DATA ? "___data" : "data";
        const TString query1 = TStringBuilder()
            << "UPSERT INTO `/Root/TestTable` (pk, emb, " << dataCol << ") VALUES "
            << "(0, \"\x03\x30\x02\", \"0\"),"
                "(1, \"\x13\x31\x02\", \"1\"),"
                "(2, \"\x23\x32\x02\", \"2\"),"
                "(3, \"\x53\x33\x02\", \"3\"),"
                "(4, \"\x43\x34\x02\", \"4\"),"
                "(5, \"\x50\x60\x02\", \"5\"),"
                "(6, \"\x61\x11\x02\", \"6\"),"
                "(7, \"\x12\x62\x02\", \"7\"),"
                "(8, \"\x75\x76\x02\", \"8\"),"
                "(9, \"\x76\x76\x02\", \"9\");";

        auto result = session.ExecuteDataQuery(Q_(query1), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
            .ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    TSession DoCreateTableForVectorIndex(TTableClient& db, int flags = 0) {
        auto session = DoOnlyCreateTableForVectorIndex(db, flags);
        DoOnlyUpsertValuesIntoTable(session, flags);
        return session;
    }

    void DoCreateVectorIndex(TSession& session, int flags = 0) {
        // Add an index
        const TString createIndex(Q_(Sprintf(R"(
            ALTER TABLE `/Root/TestTable`
                ADD INDEX index1
                GLOBAL USING vector_kmeans_tree
                ON (emb)%s
                WITH (similarity=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2%s);
            )", (flags & F_COVERING) ? ((flags & F_UNDERSCORE_DATA) ? " COVER (___data, emb)" : " COVER (data, emb)") : "",
            (flags & F_OVERLAP) ? ", overlap_clusters=2" : "")));

        auto result = session.ExecuteSchemeQuery(createIndex).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    TSession DoCreateTableAndVectorIndex(TTableClient& db, int flags = 0) {
        auto session = DoCreateTableForVectorIndex(db, flags);
        DoCreateVectorIndex(session, flags);
        return session;
    }

    Y_UNIT_TEST_TWIN(ScanQueryRetainsVectorIndexSnapshot, Hnsw) {
        auto settings = TKikimrSettings().SetUseRealThreads(false).SetEnableHnswIndex(Hnsw);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(true);
        TKikimrRunner kikimr(settings);
        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        auto& config = runtime.GetAppData(0).DataShardConfig;
        config.SetKeepSnapshotTimeout(1000);
        config.SetCleanupSnapshotPeriod(100);

        auto db = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return DoOnlyCreateTableForVectorIndex(db, F_NON_PARTITIONED); });
        const auto execute = [&](const TString& query) {
            auto result = runtime.WaitFuture(session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        execute(R"(
            UPSERT INTO `/Root/TestTable` (pk, emb, data) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "first"),
                (2, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"), "second");
        )");
        const auto index = runtime.WaitFuture(session.ExecuteSchemeQuery(TStringBuilder()
            << "ALTER TABLE `/Root/TestTable` ADD INDEX index1 GLOBAL USING "
            << (Hnsw ? "hnsw" : "vector_kmeans_tree") << " ON (emb) WITH ("
            << "similarity=cosine, vector_type=\"float\", vector_dimension=2, levels=1, clusters=2"
            << (Hnsw ? ", min_rows=1" : "") << ");"));
        UNIT_ASSERT_C(index.IsSuccess(), index.GetIssues().ToString());
        const TString query = R"(
            SELECT pk FROM `/Root/TestTable` VIEW index1
            ORDER BY Knn::CosineDistance(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1;
        )";
        CompareYson("[[1]]", FormatResultSetYson(execute(query).GetResultSet(0)));

        const auto sender = runtime.AllocateEdgeActor();
        const auto postingShards = GetTableShards(&server, sender, "/Root/TestTable/index1/indexImplPostingTable");
        const auto mainShards = GetTableShards(&server, sender, "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(mainShards.size(), 1u);
        TBlockEvents<TEvPipeCache::TEvForward> blocked(runtime, [&](const auto& ev) {
            const auto* forward = ev->Get();
            return IsIn(postingShards, forward->TabletId) && forward->Ev->Type() == TEvDataShard::TEvRead::EventType;
        });
        auto scan = db.StreamExecuteScanQuery(query);
        runtime.WaitFor("vector posting read", [&] { return !blocked.empty(); }, TDuration::Seconds(30));
        blocked.Stop();
        const auto* forward = blocked.front()->Get();
        const auto* read = static_cast<const TEvDataShard::TEvRead*>(forward->Ev.Get());
        const auto& snapshot = read->Record.GetSnapshot();
        const TRowVersion version(snapshot.GetStep(), snapshot.GetTxId());
        UNIT_ASSERT(version);
        const auto shardFor = [&](ui64 id) {
            auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, id)));
            UNIT_ASSERT(shard);
            return shard;
        };
        const auto* posting = shardFor(forward->TabletId);
        const auto* main = shardFor(mainShards.front());
        execute("DELETE FROM `/Root/TestTable`;");
        CompareYson("[]", FormatResultSetYson(execute(query).GetResultSet(0)));
        // A non-covering KMeans search also needs its original snapshot for the main-table lookup.
        runtime.WaitFor("posting and main shard MVCC cleanup", [&] {
            return posting->GetSnapshotManager().GetLowWatermark() > version &&
                   main->GetSnapshotManager().GetLowWatermark() > version;
        }, TDuration::Seconds(30));
        blocked.Unblock();

        auto it = runtime.WaitFuture(scan);
        CompareYson("[[1]]", kikimr.RunCall([&] { return StreamResultToYson(it); }));
    }

    Y_UNIT_TEST_QUAD(VectorIndexAutoupdate, Prefixed, EnableIndexStreamWrite) {
        for (const auto autoupdate : {std::optional<bool>(), std::make_optional(true), std::make_optional(false)}) {
            auto settings = TKikimrSettings().SetEnableRebuildIndex(true);
            settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);
            TKikimrRunner kikimr(settings);
            auto db = kikimr.GetTableClient();
            auto session = DoCreateTableForVectorIndex(db);
            const TString createIndex = TStringBuilder() << R"(
                ALTER TABLE `/Root/TestTable` ADD INDEX index1
                GLOBAL USING vector_kmeans_tree ON ()" << (Prefixed ? "data, emb" : "emb") << R"()
                COVER (emb) WITH (similarity=cosine, vector_type="uint8", vector_dimension=2,
                    levels=2, clusters=2)" << (autoupdate.has_value()
                        ? TStringBuilder() << ", autoupdate=" << (*autoupdate ? "true" : "false")
                        : TString()) << ");";
            auto result = session.ExecuteSchemeQuery(createIndex).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            result = session.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/TestTable` ADD INDEX by_data GLOBAL ON (data);
            )").ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            auto checkSettings = [&](std::optional<bool> expected) {
                auto description = session.DescribeTable("/Root/TestTable").ExtractValueSync();
                UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
                bool found = false;
                for (const auto& index : description.GetTableDescription().GetIndexDescriptions()) {
                    if (index.GetIndexName() == "index1") {
                        found = true;
                        UNIT_ASSERT_EQUAL(std::get<TKMeansTreeSettings>(index.GetIndexSettings()).AutoUpdate, expected);
                    }
                }
                UNIT_ASSERT(found);
            };
            checkSettings(autoupdate);

            const TString postingPath = "/Root/TestTable/index1/indexImplPostingTable";
            const TString originalPosting = ReadTableToYson(session, postingPath);
            UNIT_ASSERT_STRINGS_UNEQUAL(originalPosting, "[]");
            const TString levelPath = "/Root/TestTable/index1/indexImplLevelTable";
            const TString originalLevel = ReadTableToYson(session, levelPath);
            TString previousPosting = originalPosting;
            TString previousMain = ReadTableToYson(session, "/Root/TestTable");
            TString previousSecondary = ReadTableToYson(session, "/Root/TestTable/by_data/indexImplTable");

            for (const TString& query : {
                     R"(UPSERT INTO `/Root/TestTable` (pk, emb, data) VALUES (10, "\x03\x30\x02", "10"))",
                     R"(INSERT INTO `/Root/TestTable` (pk, emb, data) VALUES (11, "\x03\x30\x02", "11"))",
                     R"(UPDATE `/Root/TestTable` SET emb="\x76\x76\x02", data="updated" WHERE pk=0)",
                     R"(UPSERT INTO `/Root/TestTable` (pk, emb, data) VALUES (1, "\x76\x76\x02", "upserted"))",
                     R"(REPLACE INTO `/Root/TestTable` (pk, emb, data) VALUES (2, "\x76\x76\x02", "replaced"))",
                     R"(UPDATE `/Root/TestTable` ON (pk, emb, data) VALUES (5, "\x03\x30\x02", "update-on"))",
                     R"(DELETE FROM `/Root/TestTable` WHERE pk=3)",
                     R"(DELETE FROM `/Root/TestTable` ON (pk) VALUES (4))"}) {
                auto write = ExecuteDataQuery(session, query + " RETURNING pk;");
                UNIT_ASSERT_C(write.IsSuccess(), query << ": " << write.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(write.GetResultSet(0).RowsCount(), 1);

                TString main = ReadTableToYson(session, "/Root/TestTable");
                UNIT_ASSERT_STRINGS_UNEQUAL(main, previousMain);
                previousMain = std::move(main);
                TString secondary = ReadTableToYson(session, "/Root/TestTable/by_data/indexImplTable");
                UNIT_ASSERT_STRINGS_UNEQUAL(secondary, previousSecondary);
                previousSecondary = std::move(secondary);
                TString posting = ReadTableToYson(session, postingPath);
                if (autoupdate.value_or(true)) {
                    UNIT_ASSERT_STRINGS_UNEQUAL(posting, previousPosting);
                } else {
                    UNIT_ASSERT_STRINGS_EQUAL(posting, originalPosting);
                    UNIT_ASSERT_STRINGS_EQUAL(ReadTableToYson(session, levelPath), originalLevel);
                }
                previousPosting = std::move(posting);
            }

            // A frozen index remains searchable and serves its stored embeddings.
            const TString searchQuery = TStringBuilder() << R"(
                SELECT pk, emb FROM `/Root/TestTable` VIEW index1
            )" << (Prefixed ? "WHERE data=\"6\"" : "") << R"(
                ORDER BY Knn::CosineDistance(emb, "\x03\x30\x02") LIMIT 1;
            )";
            auto search = ExecuteDataQuery(session, searchQuery);
            UNIT_ASSERT_C(search.IsSuccess(), search.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(search.GetResultSet(0).RowsCount(), 1);

            if (!autoupdate.value_or(true)) {
                result = session.ExecuteSchemeQuery(R"(
                    ALTER TABLE `/Root/TestTable` REBUILD INDEX index1;
                )").ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                checkSettings(false);
                TString rebuilt = ReadTableToYson(session, postingPath);
                UNIT_ASSERT_STRINGS_UNEQUAL(rebuilt, originalPosting);
                auto write = ExecuteDataQuery(session, R"(
                    UPDATE `/Root/TestTable` SET emb="\x03\x30\x02", data="after-rebuild" WHERE pk=0;
                )");
                UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
                UNIT_ASSERT_STRINGS_EQUAL(ReadTableToYson(session, postingPath), rebuilt);

                result = session.ExecuteSchemeQuery(R"(
                    ALTER TABLE `/Root/TestTable` REBUILD INDEX index1 WITH (autoupdate=true);
                )").ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                checkSettings(true);
                rebuilt = ReadTableToYson(session, postingPath);
                write = ExecuteDataQuery(session, R"(
                    UPDATE `/Root/TestTable` SET emb="\x76\x76\x02", data="autoupdate-restored" WHERE pk=0;
                )");
                UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
                UNIT_ASSERT_STRINGS_UNEQUAL(ReadTableToYson(session, postingPath), rebuilt);
            }
        }
    }

    Y_UNIT_TEST(VectorIndexAutoupdateCreateTable) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                pk Int64 NOT NULL, emb String, PRIMARY KEY (pk),
                INDEX index1 GLOBAL USING vector_kmeans_tree ON (emb)
                WITH (similarity=cosine, vector_type="uint8", vector_dimension=2,
                      levels=1, clusters=2, autoupdate=false)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/TestTable` (pk, emb) VALUES (0, "\x03\x30\x02");
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        UNIT_ASSERT(!IsTableEmpty(session, "/Root/TestTable"));
        UNIT_ASSERT(IsTableEmpty(session, "/Root/TestTable/index1/indexImplPostingTable"));
    }

    std::vector<ui64> ReadPostingParents(TSession& session, const TString& postingTablePath, i64 pk) {
        const TString query = TStringBuilder()
            << "SELECT __ydb_parent FROM `" << postingTablePath << "` "
            << "WHERE pk=" << pk << " "
            << "ORDER BY __ydb_parent;";

        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        std::vector<ui64> parents;
        TResultSetParser parser(result.GetResultSet(0));
        while (parser.TryNextRow()) {
            parents.push_back(parser.ColumnParser(0).GetUint64());
        }
        return parents;
    }

    ui64 CountPostingRowsWithEmbedding(TSession& session, const TString& postingTablePath, i64 pk, TStringBuf embedding) {
        const TString query = TStringBuilder()
            << "SELECT COUNT(*) FROM `" << postingTablePath << "` "
            << "WHERE pk=" << pk << " AND emb=\"" << embedding << "\";";

        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        return parser.ColumnParser(0).GetUint64();
    }

    TSession DoCreateTableForVectorIndexWithBitQuantization(TTableClient& db, int flags = 0) {
        auto session = DoOnlyCreateTableForVectorIndex(db, flags);
        {
            const TString query1 = TStringBuilder()
                << "UPSERT INTO `/Root/TestTable` (pk, emb, data) VALUES "
                << "(1, Untag(Knn::ToBinaryStringBit([1.f, 0.f, 0.f, 0.f, 0.f, 0.f]), \"BitVector\"), \"1\"),"
                    "(2, Untag(Knn::ToBinaryStringBit([1.f, 1.f, 0.f, 0.f, 0.f, 0.f]), \"BitVector\"), \"2\"),"
                    "(3, Untag(Knn::ToBinaryStringBit([1.f, 1.f, 1.f, 0.f, 0.f, 0.f]), \"BitVector\"), \"3\"),"
                    "(4, Untag(Knn::ToBinaryStringBit([1.f, 1.f, 1.f, 1.f, 0.f, 0.f]), \"BitVector\"), \"4\"),"
                    "(5, Untag(Knn::ToBinaryStringBit([1.f, 1.f, 1.f, 1.f, 1.f, 0.f]), \"BitVector\"), \"5\"),"
                    "(6, Untag(Knn::ToBinaryStringBit([1.f, 1.f, 1.f, 1.f, 1.f, 1.f]), \"BitVector\"), \"6\");";

            auto result = session.ExecuteDataQuery(Q_(query1), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        return session;
    }

    void DoCheckOverlap(TSession& session, const TString& indexName) {
        // Check number of rows in the posting table (should be 2x input rows)
        {
            const TString query1(Q_(Sprintf(R"(
                SELECT COUNT(*), COUNT(DISTINCT pk) FROM `/Root/TestTable/%s/indexImplPostingTable`;
            )", indexName.c_str())));
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[20u;10u]]");
        }

        // Check that a select query without main table PK columns works
        // (it didn't because UniqueColumns filtering pushdown requires PK columns in the result)
        {
            const TString query1(Q1_(Sprintf(R"(
                pragma ydb.KMeansTreeSearchTopSize = "1";
                $target = "\x67\x71\x02";
                SELECT data FROM `/Root/TestTable` VIEW %s
                ORDER BY Knn::CosineDistance(emb, $target)
                LIMIT 3;
            )", indexName.c_str())));

            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(),
                "Failed to execute: `" << query1 << "` with " << result.GetIssues().ToString());
        }
    }

    // Test that vector index queries work when selecting only non-PK columns
    Y_UNIT_TEST_QUAD(VectorIndexSelectWithoutPkColumns, Overlap, EnableIndexStreamWrite) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        const int flags = (Overlap ? F_OVERLAP : 0);
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        // Query selecting only 'data' column (not PK columns)
        {
            const TString query1(Q1_(R"(
                pragma ydb.KMeansTreeSearchTopSize = "1";
                $target = "\x67\x71\x02";
                SELECT data FROM `/Root/TestTable` VIEW index1
                ORDER BY Knn::CosineDistance(emb, $target)
                LIMIT 3;
            )"));

            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(),
                "Failed to execute: `" << query1 << "` with " << result.GetIssues().ToString());
        }
    }

    void DoTestOrderByCosine(ui32 indexLevels, int flags, std::optional<bool> enableIndexStreamWrite = std::nullopt) {
        // Run the same scenario through both the legacy StreamLookup lowering and the specialized
        // vector search actor (TableServiceConfig.EnableVectorSearchActor), so both read paths are
        // verified identically against the same brute-force ground truth.
        for (bool enableVectorSearchActor : {false, true}) {
            Cerr << "DoTestOrderByCosine: indexLevels=" << indexLevels << " flags=" << flags
                 << " enableVectorSearchActor=" << enableVectorSearchActor << Endl;

            NKikimrConfig::TFeatureFlags featureFlags;
            auto setting = NKikimrKqp::TKqpSetting();
            auto serverSettings = TKikimrSettings()
                .SetFeatureFlags(featureFlags)
                .SetKqpSettings({setting});
            if (enableIndexStreamWrite) {
                serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(*enableIndexStreamWrite);
            }
            serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);

            TKikimrRunner kikimr(serverSettings);
            kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
            kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

            auto db = kikimr.GetTableClient();
            auto session = DoCreateTableForVectorIndex(db, flags);
            {
                const TString createIndex(Q_(Sprintf(R"(
                    ALTER TABLE `/Root/TestTable`
                        ADD INDEX index
                        GLOBAL USING vector_kmeans_tree
                        ON (emb)%s
                        WITH (%s=cosine, vector_type="uint8", vector_dimension=2, levels=%d, clusters=2%s);
                    )",
                    (flags & F_COVERING ? " COVER (data, emb)" : ""),
                    (flags & F_SIMILARITY ? "similarity" : "distance"),
                    indexLevels,
                    (flags & F_OVERLAP ? ", overlap_clusters=2" : ""))));

                auto result = session.ExecuteSchemeQuery(createIndex)
                              .ExtractValueSync();

                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }
            {
                auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
                const auto& indexes = result.GetTableDescription().GetIndexDescriptions();
                UNIT_ASSERT_EQUAL(indexes.size(), 1);
                UNIT_ASSERT_EQUAL(indexes[0].GetIndexName(), "index");
                UNIT_ASSERT_EQUAL(indexes[0].GetIndexColumns(), std::vector<std::string>{"emb"});
                if (flags & F_COVERING) {
                    std::vector<std::string> indexDataColumns{"data", "emb"};
                    UNIT_ASSERT_EQUAL(indexes[0].GetDataColumns(), indexDataColumns);
                }
                const auto& settings = std::get<TKMeansTreeSettings>(indexes[0].GetIndexSettings());
                UNIT_ASSERT_EQUAL(settings.Settings.Metric, flags & F_SIMILARITY
                    ? NYdb::NTable::TVectorIndexSettings::EMetric::CosineSimilarity
                    : NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance);
                UNIT_ASSERT_EQUAL(settings.Settings.VectorType, NYdb::NTable::TVectorIndexSettings::EVectorType::Uint8);
                UNIT_ASSERT_EQUAL(settings.Settings.VectorDimension, 2);
                UNIT_ASSERT_EQUAL(settings.Levels, indexLevels);
                UNIT_ASSERT_EQUAL(settings.Clusters, 2);
                UNIT_ASSERT_EQUAL(settings.OverlapClusters, (flags & F_OVERLAP) ? 2 : 0);
                UNIT_ASSERT_EQUAL(settings.OverlapRatio, 0);
            }

            if (flags & F_OVERLAP) {
                DoCheckOverlap(session, "index");
            }

            DoPositiveQueriesVectorIndexOrderByCosine(session, flags);

            {
                const TString dropIndex(Q_("ALTER TABLE `/Root/TestTable` DROP INDEX index"));
                auto result = session.ExecuteSchemeQuery(dropIndex).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }
        }
    }

    Y_UNIT_TEST_QUAD(OrderByCosineLevel1, Nullable, UseSimilarity) {
        DoTestOrderByCosine(1, (Nullable ? F_NULLABLE : 0) | (UseSimilarity ? F_SIMILARITY : 0));
    }

    Y_UNIT_TEST_QUAD(OrderByCosineLevel1WithOverlap, Nullable, Covered) {
        DoTestOrderByCosine(1, F_OVERLAP | (Nullable ? F_NULLABLE : 0) | (Covered ? F_COVERING : 0));
    }

    Y_UNIT_TEST_QUAD(OrderByCosineLevel2, Nullable, UseSimilarity) {
        DoTestOrderByCosine(2, (Nullable ? F_NULLABLE : 0) | (UseSimilarity ? F_SIMILARITY : 0));
    }

    Y_UNIT_TEST_QUAD(OrderByCosineLevel2WithCover, Nullable, EnableIndexStreamWrite) {
        DoTestOrderByCosine(2, (Nullable ? F_NULLABLE : 0) | F_COVERING, EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(OrderByCosineLevel2WithOverlap, Nullable, Covered) {
        DoTestOrderByCosine(2, F_OVERLAP | (Nullable ? F_NULLABLE : 0) | (Covered ? F_COVERING : 0));
    }

    Y_UNIT_TEST_QUAD(OrderByCosineOnlyVectorCovered, Nullable, Overlap) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableForVectorIndex(db, (Nullable ? F_NULLABLE : 0));
        {
            const TString createIndex(Q_(Sprintf(R"(
                ALTER TABLE `/Root/TestTable`
                    ADD INDEX index
                    GLOBAL USING vector_kmeans_tree
                    ON (emb) COVER (emb)
                    WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2%s);
                )", (Overlap ? ", overlap_clusters=2" : ""))));
            auto result = session.ExecuteSchemeQuery(createIndex).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
            const auto& indexes = result.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_EQUAL(indexes.size(), 1);
            UNIT_ASSERT_EQUAL(indexes[0].GetIndexName(), "index");
            UNIT_ASSERT_EQUAL(indexes[0].GetIndexColumns(), std::vector<std::string>{"emb"});
            UNIT_ASSERT_EQUAL(indexes[0].GetDataColumns(), std::vector<std::string>{"emb"});
        }

        // Check without F_COVERING here because data column is not covered and query still accesses the main table
        DoPositiveQueriesVectorIndexOrderByCosine(session, 0);
    }

    Y_UNIT_TEST_TWIN(OrderByCosineDistanceNotNullableLevel3, EnableIndexStreamWrite) {
        DoTestOrderByCosine(3, 0, EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_TWIN(OrderByCosineDistanceNotNullableLevel3WithOverlap, EnableIndexStreamWrite) {
        DoTestOrderByCosine(3, F_OVERLAP, EnableIndexStreamWrite);
    }

    void DoTestVectorIndexPlanShape(int flags, bool enableVectorSearchActor) {
        // Assert the compiled read plan changes with EnableVectorSearchActor: when on, the
        // vector ORDER BY ... LIMIT is lowered into the specialized TKqpCnVectorSearch connection
        // (rendered as a "VectorSearch" plan node); when off, it falls back to the legacy
        // StreamLookup chain (rendered as "TableLookup" nodes) and no VectorSearch node appears.
        auto serverSettings = TKikimrSettings().SetKqpSettings({NKikimrKqp::TKqpSetting()});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);

        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        const TString query(Q1_(R"(
            $target = "\x67\x71\x02";
            SELECT pk, data FROM `/Root/TestTable` VIEW index1
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 3;
        )"));

        auto result = session.ExplainDataQuery(query).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        const auto vectorSearchNodes = CountPlanNodesByKv(plan, "Node Type", "VectorSearch");
        const auto tableLookupNodes = CountPlanNodesByKv(plan, "Node Type", "TableLookup");
        const auto mainTableAccess = CountPlanNodesByKv(plan, "Table", "TestTable");

        if (enableVectorSearchActor) {
            // Exactly one specialized vector search node, no legacy lookup chain.
            UNIT_ASSERT_VALUES_EQUAL_C(vectorSearchNodes, 1, result.GetPlan());
            UNIT_ASSERT_VALUES_EQUAL_C(tableLookupNodes, 0, result.GetPlan());
            // Covering index is served entirely from the posting table: no main-table read.
            // Non-covering index still needs the main table for the `data` column.
            if (flags & F_COVERING) {
                UNIT_ASSERT_VALUES_EQUAL_C(mainTableAccess, 0, result.GetPlan());
            } else {
                UNIT_ASSERT_C(mainTableAccess > 0, result.GetPlan());
            }
        } else {
            // Legacy path: no vector search node, the read goes through the StreamLookup chain.
            UNIT_ASSERT_VALUES_EQUAL_C(vectorSearchNodes, 0, result.GetPlan());
            UNIT_ASSERT_C(tableLookupNodes > 0, result.GetPlan());
        }

        if (!enableVectorSearchActor) {
            return;
        }

        // Selecting only key columns: the embedding is still read (the actor ranks on it) and a
        // non-covering index does not store it in the posting table, so the main table is read
        // after all. Regression guard: the plan used to derive "covering" from the index key and
        // data columns, which counts the embedding as covered, and hid that read.
        const TString keyOnlyQuery(Q1_(R"(
            $target = "\x67\x71\x02";
            SELECT pk FROM `/Root/TestTable` VIEW index1
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 3;
        )"));

        auto keyOnlyResult = session.ExplainDataQuery(keyOnlyQuery).ExtractValueSync();
        UNIT_ASSERT_C(keyOnlyResult.IsSuccess(), keyOnlyResult.GetIssues().ToString());

        NJson::TJsonValue keyOnlyPlan;
        NJson::ReadJsonTree(keyOnlyResult.GetPlan(), &keyOnlyPlan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(keyOnlyPlan));

        const auto keyOnlyMainTableAccess = CountPlanNodesByKv(keyOnlyPlan, "Table", "TestTable");
        if (flags & F_COVERING) {
            UNIT_ASSERT_VALUES_EQUAL_C(keyOnlyMainTableAccess, 0, keyOnlyResult.GetPlan());
        } else {
            UNIT_ASSERT_C(keyOnlyMainTableAccess > 0, keyOnlyResult.GetPlan());
        }
    }

    Y_UNIT_TEST_TWIN(VectorIndexPlanShape, EnableVectorSearchActor) {
        DoTestVectorIndexPlanShape(0, EnableVectorSearchActor);
    }

    Y_UNIT_TEST_TWIN(VectorIndexPlanShapeCovered, EnableVectorSearchActor) {
        DoTestVectorIndexPlanShape(F_COVERING, EnableVectorSearchActor);
    }

    void DoTestBadFormat(bool onBuild, bool streamWrite) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(streamWrite);

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        auto db = kikimr.GetTableClient();

        auto session = db.CreateSession().GetValueSync().GetSession();

        {
            const TString createTableSql(R"(
                --!syntax_v1
                CREATE TABLE TestVector2 (id Uint64, embedding String, PRIMARY KEY (id))
                WITH (PARTITION_AT_KEYS = (100));
            )");
            auto result = session.ExecuteSchemeQuery(createTableSql).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto create = [&](bool expectOk, ui8 bad) {
            const TString createIndex(Q_(R"(
                ALTER TABLE `/Root/TestVector2` ADD INDEX idx_vector_3_200 GLOBAL USING vector_kmeans_tree
                ON (embedding) WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=3, clusters=2);
            )"));
            auto result = session.ExecuteSchemeQuery(createIndex).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess() == expectOk, result.GetIssues().ToString());
            if (!expectOk) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), Sprintf("Invalid vector format byte, got %02x, expected 02", bad));
            }
        };

        TVector<TString> badValues = { "1", "40", "abcd", "02\\x81" };
        TVector<ui8> badByte = { 0x31, 0x30, 0x64, 0x81 };
        auto exec = [&](const TString query1) {
            auto result = session.ExecuteDataQuery(Q_(query1), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        if (onBuild) {
            for (size_t i = 0; i < badValues.size(); i++) {
                auto& bad = badValues[i];
                TStringBuilder query1;
                // One bad value + all good values for each partition
                // "" and null in the beginning to check their skip
                exec(Sprintf(
                    R"(UPSERT INTO TestVector2 (id, embedding) VALUES
                    (1, ""), (2, null), (3, "%s"), (4, "%s"), (5, "%s"),
                    (10, "00\x02"), (11, "01\x02"), (12, "10\x02"), (13, "11\x02"),
                    (100, ""), (101, null), (102, "%s"), (103, "%s"), (104, "%s"),
                    (105, "00\x02"), (106, "01\x02"), (107, "10\x02"), (108, "11\x02"))",
                    bad.c_str(), bad.c_str(), bad.c_str(),
                    bad.c_str(), bad.c_str(), bad.c_str()
                ));
                create(false, badByte[i]);
            }
        } else {
            create(true, 0);
            // Add all bad and good values once
            TStringBuilder query1;
            query1 << "UPSERT INTO TestVector2 (id, embedding) VALUES (1, \"\"), (2, null)";
            for (size_t i = 0; i < badValues.size(); i++) {
                query1 << Sprintf(", (%zu, \"%s\")", 10+i, badValues[i].c_str());
            }
            query1 << R"(, (20, "00\x02"), (21, "01\x02"), (22, "10\x02"), (23, "11\x02"))";
            exec(query1);
        }
    }

    Y_UNIT_TEST(BadFormat) {
        DoTestBadFormat(false, false);
    }

    Y_UNIT_TEST(BadFormatWithStreamWrite) {
        DoTestBadFormat(false, true);
    }

    Y_UNIT_TEST(BadFormatOnBuild) {
        DoTestBadFormat(true, false);
    }

    Y_UNIT_TEST_QUAD(OrderByCosineLevel1WithBitQuantization, Nullable, Overlap) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        const int flags = F_BIT_VECTOR | (Nullable ? F_NULLABLE : 0);
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableForVectorIndexWithBitQuantization(db, flags);
        {
            const TString createIndex(Q_(Sprintf(R"(
                ALTER TABLE `/Root/TestTable`
                    ADD INDEX index
                    GLOBAL USING vector_kmeans_tree
                    ON (emb)
                    WITH (similarity=cosine, vector_type="bit", vector_dimension=6, levels=1, clusters=2%s);
            )", Overlap ? ", overlap_clusters=2" : "")));

            auto result = session.ExecuteSchemeQuery(createIndex)
                          .ExtractValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto result = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
            const auto& indexes = result.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_EQUAL(indexes.size(), 1);
            UNIT_ASSERT_EQUAL(indexes[0].GetIndexName(), "index");
            UNIT_ASSERT_EQUAL(indexes[0].GetIndexColumns(), std::vector<std::string>{"emb"});
            const auto& settings = std::get<TKMeansTreeSettings>(indexes[0].GetIndexSettings());
            UNIT_ASSERT_EQUAL(settings.Settings.Metric, NYdb::NTable::TVectorIndexSettings::EMetric::CosineSimilarity);
            UNIT_ASSERT_EQUAL(settings.Settings.VectorType, NYdb::NTable::TVectorIndexSettings::EVectorType::Bit);
            UNIT_ASSERT_EQUAL(settings.Settings.VectorDimension, 6);
            UNIT_ASSERT_EQUAL(settings.Levels, 1);
            UNIT_ASSERT_EQUAL(settings.Clusters, 2);
        }
        DoPositiveQueriesVectorIndexOrderByCosine(session, flags);

        if (flags & F_OVERLAP) {
            DoCheckOverlap(session, "index");
        }
    }

    Y_UNIT_TEST_TWIN(OrderByNoUnwrap, EnableIndexStreamWrite) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        const int flags = F_NULLABLE;
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        {
            const TString query1(Q1_(R"(
                pragma ydb.KMeansTreeSearchTopSize = "1";
                $TargetEmbedding = String::HexDecode("677102");
                SELECT * FROM `/Root/TestTable` VIEW index1
                ORDER BY Knn::CosineDistance(emb, $TargetEmbedding)
                LIMIT 3;
            )"));

            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(),
                "Failed to execute: `" << query1 << "` with " << result.GetIssues().ToString());
        }

        {
            const TString query1(Q1_(R"(
                pragma ydb.KMeansTreeSearchTopSize = "1";
                $TargetEmbedding = (SELECT emb FROM `/Root/TestTable` WHERE pk=9);
                SELECT * FROM `/Root/TestTable` VIEW index1
                ORDER BY Knn::CosineDistance(emb, $TargetEmbedding)
                LIMIT 3;
            )"));

            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(),
                "Failed to execute: `" << query1 << "` with " << result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(OrderByCosineParametricLimit) {
        // LIMIT (top-K) passed as a query parameter rather than a literal must be honored by
        // both the legacy StreamLookup lowering and the new vector search actor. Regression
        // guard: the read actor used to silently compile TopK=0 for a non-literal LIMIT, which
        // made it return an empty result set.
        for (bool enableVectorSearchActor : {false, true}) {
            NKikimrConfig::TFeatureFlags featureFlags;
            auto setting = NKikimrKqp::TKqpSetting();
            auto serverSettings = TKikimrSettings()
                .SetFeatureFlags(featureFlags)
                .SetKqpSettings({setting});
            serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);

            TKikimrRunner kikimr(serverSettings);
            auto db = kikimr.GetTableClient();
            auto session = DoCreateTableAndVectorIndex(db);

            const TString query(Q1_(R"(
                pragma ydb.KMeansTreeSearchTopSize = "1";
                DECLARE $topK AS Uint64;
                $target = "\x67\x71\x02";
                SELECT pk FROM `/Root/TestTable` VIEW index1
                ORDER BY Knn::CosineDistance(emb, $target)
                LIMIT $topK;
            )"));

            // topK=0 is only reachable through a parameter (a literal LIMIT 0 is folded away):
            // the result must be empty rather than an error, so the actor must not push a
            // VectorTopK with limit 0 down into the datashard, which rejects it.
            for (ui64 topK : {ui64(3), ui64(0)}) {
                auto params = TParamsBuilder()
                    .AddParam("$topK").Uint64(topK).Build()
                    .Build();

                auto result = session.ExecuteDataQuery(
                    query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), params)
                    .ExtractValueSync();
                const TString ctx = TStringBuilder()
                    << "enableVectorSearchActor=" << enableVectorSearchActor << " topK=" << topK;
                UNIT_ASSERT_C(result.IsSuccess(), ctx << ": " << result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSet(0).RowsCount(), topK, ctx);
            }
        }
    }

    Y_UNIT_TEST(OrderByCosineExpressionLimit) {
        // A LIMIT (top-K) that is an arbitrary expression rather than a bare literal or
        // parameter must be honored by both the legacy StreamLookup lowering and the new
        // vector search actor. Regression guard: the actor path only knew how to encode a
        // literal or a query parameter in the physical TopK value, so any other expression
        // (e.g. `$topK + 1`) failed to compile.
        for (bool enableVectorSearchActor : {false, true}) {
            NKikimrConfig::TFeatureFlags featureFlags;
            auto setting = NKikimrKqp::TKqpSetting();
            auto serverSettings = TKikimrSettings()
                .SetFeatureFlags(featureFlags)
                .SetKqpSettings({setting});
            serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);

            TKikimrRunner kikimr(serverSettings);
            auto db = kikimr.GetTableClient();
            auto session = DoCreateTableAndVectorIndex(db);

            const TString query(Q1_(R"(
                pragma ydb.KMeansTreeSearchTopSize = "1";
                DECLARE $topK AS Uint64;
                $target = "\x67\x71\x02";
                SELECT pk FROM `/Root/TestTable` VIEW index1
                ORDER BY Knn::CosineDistance(emb, $target)
                LIMIT ($topK + 1);
            )"));

            for (ui64 topK : {ui64(2), ui64(0)}) {
                auto params = TParamsBuilder()
                    .AddParam("$topK").Uint64(topK).Build()
                    .Build();

                auto result = session.ExecuteDataQuery(
                    query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(), params)
                    .ExtractValueSync();
                const TString ctx = TStringBuilder()
                    << "enableVectorSearchActor=" << enableVectorSearchActor << " topK=" << topK;
                UNIT_ASSERT_C(result.IsSuccess(), ctx << ": " << result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSet(0).RowsCount(), topK + 1, ctx);
            }
        }
    }

    Y_UNIT_TEST(CachedVectorSearchSnapshotIncludesIndexTables) {
        auto settings = TKikimrSettings().SetUseRealThreads(false).SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableSnapshotsLocking(true);
        settings.FeatureFlags.SetEnableDataShardSnapshotLocking(true);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableVectorSearchActor(true);
        config->SetEnableReadCommittedIsolation(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.GetTableClient();
        kikimr.RunCall([&] { DoCreateTableAndVectorIndex(db); });

        const auto sender = runtime.AllocateEdgeActor();
        THashMap<TPathId, TString> expectedTables;
        for (const char* path : {"/Root/TestTable", "/Root/TestTable/index1/indexImplLevelTable",
                "/Root/TestTable/index1/indexImplPostingTable"}) {
            const auto info = Navigate(runtime, sender, path, NSchemeCache::TSchemeCacheNavigate::EOp::OpTable);
            const auto& id = info->ResultSet.at(0).TableId.PathId;
            UNIT_ASSERT_C(id, path);
            expectedTables.emplace(id, path);
        }
        UNIT_ASSERT_VALUES_EQUAL(expectedTables.size(), 3);

        auto queryClient = kikimr.GetQueryClient();
        auto session = runtime.WaitFuture(queryClient.GetSession()).GetSession();
        const auto search = [&] {
            return runtime.WaitFuture(session.ExecuteQuery(R"(
                SELECT pk FROM `/Root/TestTable` VIEW index1
                ORDER BY Knn::CosineDistance(emb, "\x75\x76\x02") LIMIT 1;
            )", NQuery::TTxControl::BeginTx(NQuery::TTxSettings::ReadCommittedRW()).CommitTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)));
        };
        auto warm = search();
        UNIT_ASSERT_C(warm.IsSuccess(), warm.GetIssues().ToString());

        TVector<TVector<TTableId>> scopes;
        auto observer = runtime.AddObserver<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>(
            [&](const auto& ev) { scopes.push_back(ev->Get()->TableIds); });
        auto result = search();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson("[[8]]", FormatResultSetYson(result.GetResultSet(0)));
        UNIT_ASSERT(result.GetStats());
        UNIT_ASSERT(TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache());
        UNIT_ASSERT_C(!scopes.empty(), "Cached vector search did not acquire a snapshot");
        for (const auto& ids : scopes) {
            // An empty scope retains this snapshot for every table.
            if (!ids.empty()) {
                for (const auto& [id, path] : expectedTables) {
                    UNIT_ASSERT_C(AnyOf(ids, [&](const TTableId& table) { return table.PathId == id; }),
                        "Snapshot does not retain " << path);
                }
            }
        }
    }

    void DoTestVectorIndexInconsistentOnlineRO(int flags, bool enableVectorSearchActor) {
        // Inconsistent online RO takes neither an MVCC snapshot nor a lock, so the reads
        // must carry AllowInconsistentReads. Regression guard: the vector search actor did
        // not pass it on, and the read actor failed the query with UNAVAILABLE.
        auto serverSettings = TKikimrSettings().SetKqpSettings({NKikimrKqp::TKqpSetting()});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);

        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        auto result = session.ExecuteDataQuery(Q1_(R"(
            $target = "\x67\x71\x02";
            SELECT pk FROM `/Root/TestTable` VIEW index1
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 3;
        )"), TTxControl::BeginTx(TTxSettings::OnlineRO(
            TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 3);
    }

    Y_UNIT_TEST_TWIN(VectorIndexInconsistentOnlineRO, EnableVectorSearchActor) {
        DoTestVectorIndexInconsistentOnlineRO(0, EnableVectorSearchActor);
    }

    Y_UNIT_TEST_TWIN(VectorIndexInconsistentOnlineROCovered, EnableVectorSearchActor) {
        DoTestVectorIndexInconsistentOnlineRO(F_COVERING, EnableVectorSearchActor);
    }

    void DoTestVectorIndexReadsOwnUncommittedWrite(int flags, bool enableVectorSearchActor) {
        // A vector search must observe writes made earlier in the same transaction: the write
        // is a deferred effect, so the search has to force a flush before reading. Regression
        // guard: the vector search connection used to be treated as pass-through by
        // HasUncommittedChangesRead, so the search silently read the pre-write snapshot.
        auto serverSettings = TKikimrSettings().SetKqpSettings({NKikimrKqp::TKqpSetting()});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);

        TKikimrRunner kikimr(serverSettings);
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        auto beginResult = session.ExecuteDataQuery(Q_(R"(
            UPSERT INTO `/Root/TestTable` (pk, emb, data) VALUES (100, "\x67\x71\x02", "100");
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        UNIT_ASSERT_C(beginResult.IsSuccess(), beginResult.GetIssues().ToString());
        auto tx = beginResult.GetTransaction();
        UNIT_ASSERT(tx);

        // The upserted row's embedding equals the target, so it is the single nearest row.
        auto result = session.ExecuteDataQuery(Q1_(R"(
            $target = "\x67\x71\x02";
            SELECT pk FROM `/Root/TestTable` VIEW index1
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 1;
        )"), TTxControl::Tx(*tx).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.GetValue("pk").GetProto().int64_value(), 100);
        UNIT_ASSERT(!parser.TryNextRow());
    }

    Y_UNIT_TEST_TWIN(VectorIndexReadsOwnUncommittedWrite, EnableVectorSearchActor) {
        DoTestVectorIndexReadsOwnUncommittedWrite(0, EnableVectorSearchActor);
    }

    Y_UNIT_TEST_TWIN(VectorIndexReadsOwnUncommittedWriteCovered, EnableVectorSearchActor) {
        DoTestVectorIndexReadsOwnUncommittedWrite(F_COVERING, EnableVectorSearchActor);
    }

    Y_UNIT_TEST_TWIN(BuildIndexTimesAndUser, EnableIndexStreamWrite) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(serverSettings);

        auto now = TInstant::Now();

        auto driver = NYdb::TDriver(NYdb::TDriverConfig()
            .SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root")
            .SetAuthToken("root@builtin"));
        auto db = NYdb::NTable::TTableClient(driver);
        auto session = DoCreateTableForVectorIndex(db);
        {
            const TString createIndex(Q_(R"(
                ALTER TABLE `/Root/TestTable`
                    ADD INDEX index
                    GLOBAL USING vector_kmeans_tree
                    ON (emb)
                    WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
            )"));

            auto result = session.ExecuteSchemeQuery(createIndex)
                          .ExtractValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            NYdb::NOperation::TOperationClient client(kikimr.GetDriver());
            auto list = client.List<NYdb::NTable::TBuildIndexOperation>().ExtractValueSync();
            UNIT_ASSERT_EQUAL(list.GetList().size(), 1);
            auto & op = list.GetList()[0];
            UNIT_ASSERT_EQUAL(op.Status().GetStatus(), NYdb::EStatus::SUCCESS);
            UNIT_ASSERT(op.CreateTime() >= TInstant::Seconds(now.Seconds()));
            UNIT_ASSERT(op.EndTime() >= op.CreateTime());
            UNIT_ASSERT_EQUAL(op.CreatedBy(), "root@builtin");
        }
    }

    Y_UNIT_TEST_TWIN(VectorIndexNoBulkUpsert, EnableIndexStreamWrite) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        const int flags = F_NULLABLE;
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        const TString originalPostingTable = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");

        // BulkUpsert to the table with index should fail
        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            rows.AddListItem()
                .BeginStruct()
                .AddMember("pk").Int64(11)
                .AddMember("emb").String("\x77\x77\x02")
                .AddMember("data").String("43")
                .EndStruct();
            rows.EndList();
            auto result = db.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
            auto issues = result.GetIssues().ToString();
            UNIT_ASSERT_C(result.GetStatus() == EStatus::SCHEME_ERROR, result.GetStatus());
            UNIT_ASSERT_C(issues.contains("Only async-indexed tables are supported by BulkUpsert"), issues);
        }

        const TString postingTable1_bulk = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");
        UNIT_ASSERT_STRINGS_EQUAL(originalPostingTable, postingTable1_bulk);
    }

    void DoTestVectorIndexDelete(const TString& deleteQuery, int flags, std::optional<bool> enableIndexStreamWrite = std::nullopt) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        if (enableIndexStreamWrite) {
            serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(*enableIndexStreamWrite);
        }
        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        flags |= F_NULLABLE;
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        {
            auto result = session.ExecuteDataQuery(deleteQuery, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            if (flags & F_RETURNING) {
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[[\"9\"];[\"vv\\2\"];[9]]]");
            }
        }

        // Check that PK 9 is not present in the posting table
        {
            const TString query1(Q_(R"(
                SELECT COUNT(*) FROM `/Root/TestTable/index1/indexImplPostingTable`
                WHERE pk=9;
            )"));
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[0u]]");
        }
    }

    Y_UNIT_TEST_QUAD(VectorIndexDeletePk, Covered, Overlap) {
        // DELETE WHERE from the table with index should succeed
        DoTestVectorIndexDelete(Q_(R"(DELETE FROM `/Root/TestTable` WHERE pk=9;)"),
            (Covered ? F_COVERING : 0) | (Overlap ? F_OVERLAP : 0));
    }

    Y_UNIT_TEST_QUAD(VectorIndexDeleteFilter, Covered, EnableIndexStreamWrite) {
        // DELETE WHERE with non-PK filter from the table with index should succeed
        DoTestVectorIndexDelete(Q_(R"(DELETE FROM `/Root/TestTable` WHERE data="9";)"), (Covered ? F_COVERING : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexDeleteOn, Covered, EnableIndexStreamWrite) {
        // DELETE ON from the table with index should succeed too (it uses a different code path)
        DoTestVectorIndexDelete(Q_(R"(DELETE FROM `/Root/TestTable` ON SELECT 9 AS `pk`;)"), (Covered ? F_COVERING : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexDeletePkReturning, Covered, Overlap) {
        // DELETE WHERE from the table with index should succeed
        DoTestVectorIndexDelete(Q_(R"(DELETE FROM `/Root/TestTable` WHERE pk=9 RETURNING data, emb, pk;)"),
            F_RETURNING | (Covered ? F_COVERING : 0) | (Overlap ? F_OVERLAP : 0));
    }

    Y_UNIT_TEST_QUAD(VectorIndexDeleteFilterReturning, Covered, EnableIndexStreamWrite) {
        // DELETE WHERE with non-PK filter from the table with index should succeed
        DoTestVectorIndexDelete(Q_(R"(DELETE FROM `/Root/TestTable` WHERE data="9" RETURNING data, emb, pk;)"), F_RETURNING | (Covered ? F_COVERING : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexDeleteOnReturning, Covered, EnableIndexStreamWrite) {
        // DELETE ON from the table with index should succeed too (it uses a different code path)
        DoTestVectorIndexDelete(Q_(R"(DELETE FROM `/Root/TestTable` ON SELECT 9 AS `pk` RETURNING data, emb, pk;)"), F_RETURNING | (Covered ? F_COVERING : 0), EnableIndexStreamWrite);
    }

    void DoTestVectorIndexInsert(int flags) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        flags |= F_NULLABLE;
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        const TString originalPostingTable = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");

        // Insert to the table with index should succeed
        {
            TString query1(Q_(R"(
                INSERT INTO `/Root/TestTable` (pk, emb, data) VALUES
                (10, "\x11\x62\x02", "10"),
                (11, "\x75\x77\x02", "11")
            )"));
            query1 += (flags & F_RETURNING ? " RETURNING data, emb, pk;" : ";");

            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            if (flags & F_RETURNING) {
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[[\"10\"];[\"\\021b\\2\"];[10]];[[\"11\"];[\"uw\\2\"];[11]]]");
            }
        }

        // Index is updated
        const TString postingTable1_ins = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");
        UNIT_ASSERT_STRINGS_UNEQUAL(originalPostingTable, postingTable1_ins);

        // Check that PK 7 and 10 are now in the same cluster
        // Check that PK 8 and 11 are now in the same cluster
        {
            const TString query1(Q_(R"(
                SELECT COUNT(DISTINCT __ydb_parent) FROM `/Root/TestTable/index1/indexImplPostingTable`
                WHERE pk IN (7, 10)
                UNION ALL
                SELECT COUNT(DISTINCT __ydb_parent) FROM `/Root/TestTable/index1/indexImplPostingTable`
                WHERE pk IN (8, 11)
                ;
            )"));
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)),
                (flags & F_OVERLAP ? "[[2u];[2u]]" : "[[1u];[1u]]"));
        }
    }

    Y_UNIT_TEST_QUAD(VectorIndexInsert, Returning, Covered) {
        DoTestVectorIndexInsert((Returning ? F_RETURNING : 0) | (Covered ? F_COVERING : 0));
    }

    Y_UNIT_TEST_QUAD(VectorIndexInsertWithOverlap, Returning, Covered) {
        DoTestVectorIndexInsert(F_OVERLAP | (Returning ? F_RETURNING : 0) | (Covered ? F_COVERING : 0));
    }

    void DoTestVectorIndexUpdateNoChange(int flags, std::optional<bool> enableIndexStreamWrite = std::nullopt) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        if (enableIndexStreamWrite) {
            serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(*enableIndexStreamWrite);
        }

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        flags |= F_NULLABLE;
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        TString orig = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");

        // Update to the table with index should succeed (but embedding does not change)
        {
            const TString query1(Q_(flags & F_UNDERSCORE_DATA
                ? "UPDATE `/Root/TestTable` SET `___data`=\"20\" WHERE `pk`=9;"
                : "UPDATE `/Root/TestTable` SET `data`=\"20\" WHERE `pk`=9;"
            ));

            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
        }

        const TString updated = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");
        if (flags & F_COVERING) {
            SubstGlobal(orig, "\"9\"", "\"20\"");
        }
        UNIT_ASSERT_STRINGS_EQUAL(orig, updated);
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpdateNoChange, Overlap, EnableIndexStreamWrite) {
        DoTestVectorIndexUpdateNoChange((Overlap ? F_OVERLAP : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpdateNoChangeCovered, Overlap, EnableIndexStreamWrite) {
        DoTestVectorIndexUpdateNoChange(F_COVERING | (Overlap ? F_OVERLAP : 0), EnableIndexStreamWrite);
    }

    // Similar to VectorIndexUpdateNoChange, but data column is named ___data to make it appear before __ydb_parent in struct types
    Y_UNIT_TEST_QUAD(VectorIndexUpdateColumnOrder, Overlap, EnableIndexStreamWrite) {
        DoTestVectorIndexUpdateNoChange(F_COVERING | F_UNDERSCORE_DATA | (Overlap ? F_OVERLAP : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpdateNoClusterChange, Covered, Overlap) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        const int flags = F_NULLABLE | (Covered ? F_COVERING : 0) | (Overlap ? F_OVERLAP : 0);
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        static constexpr TStringBuf PostingTablePath = "/Root/TestTable/index1/indexImplPostingTable";
        static constexpr TStringBuf UpdatedEmbedding = "\x76\x75\x02";

        TString orig;
        std::vector<ui64> origParents;
        if (Overlap) {
            origParents = ReadPostingParents(session, TString(PostingTablePath), 9);
        } else {
            orig = ReadTablePartToYson(session, TString(PostingTablePath));
        }

        // Update to the table with index should succeed (embedding changes, but the cluster does not)
        {
            const TString query1(Q_(R"(
                UPDATE `/Root/TestTable` SET `emb`="\x76\x75\x02" WHERE `pk`=9;
            )"));

            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
        }

        if (Overlap) {
            const auto updatedParents = ReadPostingParents(session, TString(PostingTablePath), 9);
            UNIT_ASSERT_VALUES_EQUAL(origParents.size(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(updatedParents.size(), origParents.size());
            UNIT_ASSERT_C(std::any_of(updatedParents.begin(), updatedParents.end(), [&](ui64 parent) {
                return std::find(origParents.begin(), origParents.end(), parent) != origParents.end();
            }), "pk=9 lost all overlap cluster assignments after update");

            if (Covered) {
                UNIT_ASSERT_VALUES_EQUAL(
                    CountPostingRowsWithEmbedding(session, TString(PostingTablePath), 9, UpdatedEmbedding),
                    updatedParents.size());
            }
        } else {
            const TString updated = ReadTablePartToYson(session, TString(PostingTablePath));
            if (Covered) {
                SubstGlobal(orig, "\"\x76\x76\\2\"", "\"\x76\x75\\2\"");
            }
            UNIT_ASSERT_STRINGS_EQUAL(orig, updated);
        }
    }

    void DoTestVectorIndexUpdateClusterChange(const TString& updateQuery, int flags, std::optional<bool> enableIndexStreamWrite = std::nullopt) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        if (enableIndexStreamWrite) {
            serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(*enableIndexStreamWrite);
        }
        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        flags |= F_NULLABLE;
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        const TString orig = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");

        // Update/upsert to the table with index should succeed (and the cluster should change)
        {
            auto result = session.ExecuteDataQuery(updateQuery, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            if (flags & F_RETURNING) {
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[[\"9\"];[\"\\0031\\2\"];[9]]]");
            }
        }

        const TString updated = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");
        UNIT_ASSERT_STRINGS_UNEQUAL(orig, updated);

        // Check that PK 9 and 0 are now in the same cluster
        {
            const TString query1(Q_(R"(
                SELECT COUNT(DISTINCT __ydb_parent) FROM `/Root/TestTable/index1/indexImplPostingTable`
                WHERE pk IN (0, 9);
            )"));
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)),
                (flags & F_OVERLAP ? "[[2u]]" : "[[1u]]"));
        }
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpdatePkClusterChange, Covered, Overlap) {
        DoTestVectorIndexUpdateClusterChange(Q_(R"(UPDATE `/Root/TestTable` SET `emb`="\x03\x31\x02" WHERE `pk`=9;)"),
            (Covered ? F_COVERING : 0) | (Overlap ? F_OVERLAP : 0));
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpdateFilterClusterChange, Covered, EnableIndexStreamWrite) {
        DoTestVectorIndexUpdateClusterChange(Q_(R"(UPDATE `/Root/TestTable` SET `emb`="\x03\x31\x02" WHERE `data`="9";)"),
            (Covered ? F_COVERING : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpsertClusterChange, Covered, EnableIndexStreamWrite) {
        DoTestVectorIndexUpdateClusterChange(Q_(R"(UPSERT INTO `/Root/TestTable` (`pk`, `emb`, `data`) VALUES (9, "\x03\x31\x02", "9");)"),
            (Covered ? F_COVERING : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpdatePkClusterChangeReturning, Covered, Overlap) {
        DoTestVectorIndexUpdateClusterChange(Q_(R"(UPDATE `/Root/TestTable` SET `emb`="\x03\x31\x02" WHERE `pk`=9 RETURNING `data`, `emb`, `pk`;)"),
            F_RETURNING | (Covered ? F_COVERING : 0) | (Overlap ? F_OVERLAP : 0));
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpdateFilterClusterChangeReturning, Covered, EnableIndexStreamWrite) {
        DoTestVectorIndexUpdateClusterChange(Q_(R"(UPDATE `/Root/TestTable` SET `emb`="\x03\x31\x02" WHERE `data`="9" RETURNING `data`, `emb`, `pk`;)"),
            F_RETURNING | (Covered ? F_COVERING : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpsertClusterChangeReturning, Covered, EnableIndexStreamWrite) {
        DoTestVectorIndexUpdateClusterChange(Q_(R"(UPSERT INTO `/Root/TestTable` (`pk`, `emb`, `data`) VALUES (9, "\x03\x31\x02", "9") RETURNING `data`, `emb`, `pk`;)"),
            F_RETURNING | (Covered ? F_COVERING : 0), EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_QUAD(VectorIndexUpdateClosesReadIterators, Covered, Overlap) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        const int flags = F_NULLABLE | (Covered ? F_COVERING : 0) | (Overlap ? F_OVERLAP : 0);
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableAndVectorIndex(db, flags);

        // Update that changes the cluster (triggers VectorResolveActor to read level table)
        {
            const TString query(Q_(R"(UPDATE `/Root/TestTable` SET `emb`="\x03\x31\x02" WHERE `pk`=9;)"));
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        // Do a second update to exercise a different code path (insert new row)
        {
            const TString query(Q_(R"(
                UPSERT INTO `/Root/TestTable` (`pk`, `emb`, `data`) VALUES (20, "\x11\x62\x02", "20");
            )"));
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        // Check that all read iterators are closed at the data shard side.
        WaitForZeroReadIterators(kikimr.GetTestServer(), "/Root/TestTable/index1/indexImplLevelTable");

        // Also check that KqpReadActors spawned by VectorResolveActor are destroyed.
        {
            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
            int wait = 10;
            auto count = counters.ReadActorsCount->Val();
            while (count != 0 && wait > 0) {
                wait--;
                Sleep(TDuration::Seconds(1));
                count = counters.ReadActorsCount->Val();
            }
            UNIT_ASSERT_VALUES_EQUAL_C(count, 0, "KqpReadActors are not destroyed");
        }
    }

    Y_UNIT_TEST(VectorIndexUpdateDestroyReadActorNoRace) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            // SetUseRealThreads(false) is required to capture events (!) but then you have to do kikimr.RunCall() for everything
            .SetUseRealThreads(false)
            .SetKqpSettings({setting});
        TKikimrRunner kikimr(serverSettings);

        const int flags = 0;
        kikimr.RunCall([&] {
            auto db = kikimr.GetTableClient();
            DoCreateTableAndVectorIndex(db, flags);
        });

        auto runtime = kikimr.GetTestServer().GetRuntime();
        TVector<TAutoPtr<IEventHandle>> poisonEvents;
        auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvents::TEvPoison::EventType &&
                runtime->FindActorName(ev->GetRecipientRewrite()) == "KQP_SOURCE_READ_ACTOR") {
                // Postpone poison events
                poisonEvents.emplace_back(ev.Release());
                return true;
            }
            return false;
        };
        runtime->SetEventFilter(captureEvents);

        // Update that changes the cluster (triggers VectorResolveActor to read level table)
        {
            const TString query(Q_(R"(UPDATE `/Root/TestTable` SET `emb`="\x03\x31\x02" WHERE `pk`=9;)"));
            auto result = kikimr.RunCall([&] {
                auto db = kikimr.GetTableClient();
                auto session = db.CreateSession().GetValueSync().GetSession();
                return session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT(result.IsSuccess());
        }

        // Now send poisonEvents
        // Actual code doesn't send them but the previous version did;
        // When they were here they triggered Use-after-free caught by ASan.
        // The check is left here as a regression test.
        runtime->SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&) {
            return false;
        });
        for (auto& ev: poisonEvents) {
            runtime->Send(ev.Release());
        }
        poisonEvents.clear();

        // Check that KqpReadActors spawned by VectorResolveActor are destroyed.
        {
            NKqp::TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
            int wait = 10;
            auto count = counters.ReadActorsCount->Val();
            while (count != 0 && wait > 0) {
                wait--;
                runtime->SimulateSleep(TDuration::Seconds(1));
                count = counters.ReadActorsCount->Val();
            }
            UNIT_ASSERT_VALUES_EQUAL_C(count, 0, "KqpReadActors are not destroyed");
        }
    }

    // First index level build is processed differently when table has 1 and >1 partitions so we check both cases
    Y_UNIT_TEST_QUAD(EmptyVectorIndexUpdate, Partitioned, Overlap) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        const int flags = (Partitioned ? 0 : F_NON_PARTITIONED) | (Overlap ? F_OVERLAP : 0);
        auto db = kikimr.GetTableClient();
        auto session = DoOnlyCreateTableForVectorIndex(db, flags);
        DoCreateVectorIndex(session, flags);

        // Check that the index has a stub cluster hierarchy but the posting table is empty
        const TString level = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplLevelTable");
        UNIT_ASSERT_VALUES_EQUAL(level, "[[[0u];[1u];[\"\\0\\0\\2\"]];[[1u];[9223372036854775810u];[\"\\0\\0\\2\"]]]");
        const TString posting = ReadTablePartToYson(session, "/Root/TestTable/index1/indexImplPostingTable");
        UNIT_ASSERT_VALUES_EQUAL(posting, "[]");

        // Insert to the table with index should succeed
        {
            TString query1(Q_(R"(
                INSERT INTO `/Root/TestTable` (pk, emb, data) VALUES
                (10, "\x11\x62\x02", "10");
            )"));

            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
        }

        // Posting table should be updated
        {
            const TString query1(Q_(R"(
                SELECT COUNT(*) FROM `/Root/TestTable/index1/indexImplPostingTable`;
            )"));
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1u]]");
        }

        // The added vector should be found successfully
        {
            const TString query1(Q_(R"(
                SELECT pk FROM `/Root/TestTable`
                VIEW index1
                ORDER BY Knn::CosineDistance(emb, "AA\x02")
            )"));
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[10]]");
        }
    }

    Y_UNIT_TEST_TWIN(CoveredVectorIndexWithFollowers, StaleRO) {
        const TString mainTableName = "/Root/TestTable";
        const TString levelTableName = "/Root/TestTable/index/indexImplLevelTable";
        const TString postingTableName = "/Root/TestTable/index/indexImplPostingTable";
        std::vector<TString> tableNames = {
            mainTableName,
            levelTableName,
            postingTableName
        };

        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableAccessToIndexImplTables(true);
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetEnableForceFollowers(true)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        //kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        //kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        const int flags = F_COVERING;
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableForVectorIndex(db, flags);
        {
            const TString createIndex(Q_(R"(
                ALTER TABLE `/Root/TestTable`
                    ADD INDEX index
                    GLOBAL USING vector_kmeans_tree
                    ON (emb) COVER (emb, data)
                    WITH (similarity=cosine, vector_type="uint8", vector_dimension=2, levels=1, clusters=2);
            )"));

            auto result = session.ExecuteSchemeQuery(createIndex)
                          .ExtractValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto setFollowers = [&session](const TString& tableName) {
            const TString alterTable(Q_(Sprintf(R"(
                ALTER TABLE `%s` SET (READ_REPLICAS_SETTINGS = "PER_AZ:3");
            )", tableName.c_str())));

            auto result = session.ExecuteSchemeQuery(alterTable).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        auto checkFollowerDescription = [&session](const TString& tableName) {
            auto result = session.DescribeTable(tableName).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

            const auto& table = result.GetTableDescription();
            UNIT_ASSERT(table.GetReadReplicasSettings()->GetMode() == NYdb::NTable::TReadReplicasSettings::EMode::PerAz);
            UNIT_ASSERT_VALUES_EQUAL(table.GetReadReplicasSettings()->GetReadReplicasCount(), 3);
        };

        for (const TString& tableName: tableNames) {
            setFollowers(tableName);
            checkFollowerDescription(tableName);
        }

        DoPositiveQueriesVectorIndexOrderByCosine(session, flags, StaleRO ? TTxSettings::StaleRO() : TTxSettings::SerializableRW());

        if (StaleRO) {
            // from leader - should NOT read
            CheckTableReads(session, postingTableName, false, false);
            // from followers - should read
            CheckTableReads(session, postingTableName, true, true);
        } else {
            // from leader - should read
            CheckTableReads(session, postingTableName, false, true);
            // from followers - should NOT read
            CheckTableReads(session, postingTableName, true, false);
        }

        if (StaleRO) {
            CheckTableReads(session, levelTableName, false, false);
            CheckTableReads(session, levelTableName, true, true);
        } else {
            CheckTableReads(session, levelTableName, false, true);
            CheckTableReads(session, levelTableName, true, false);
        }

        // Etalon reads from main table
        CheckTableReads(session, mainTableName, false, true);
        CheckTableReads(session, mainTableName, true, false);
    }

    Y_UNIT_TEST_TWIN(OrderByReject, EnableIndexStreamWrite) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            .SetKqpSettings({setting});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableForVectorIndex(db);

        for (const auto & check: TVector<TVector<const char*>>({
            {"distance=cosine", "Knn::CosineDistance(emb, 'abc') DESC", "Knn::CosineSimilarity(emb, ...) DESC or Knn::CosineDistance(emb, ...) ASC"},
            {"distance=cosine", "Knn::CosineSimilarity(emb, 'abc') ASC", "Knn::CosineSimilarity(emb, ...) DESC or Knn::CosineDistance(emb, ...) ASC"},
            {"similarity=cosine", "Knn::CosineDistance(emb, 'abc') DESC", "Knn::CosineSimilarity(emb, ...) DESC or Knn::CosineDistance(emb, ...) ASC"},
            {"similarity=cosine", "Knn::CosineSimilarity(emb, 'abc') ASC", "Knn::CosineSimilarity(emb, ...) DESC or Knn::CosineDistance(emb, ...) ASC"},
            {"similarity=inner_product", "Knn::InnerProductSimilarity(emb, 'abc') ASC", "Knn::InnerProductSimilarity(emb, ...) DESC"},
            {"distance=manhattan", "Knn::ManhattanDistance(emb, 'abc') DESC", "Knn::ManhattanDistance(emb, ...) ASC"},
            {"distance=euclidean", "Knn::EuclideanDistance(emb, 'abc') DESC", "Knn::EuclideanDistance(emb, ...) ASC"},
        }))
        {
            const TString createIndex(Q_(Sprintf(R"(
                ALTER TABLE `/Root/TestTable`
                    ADD INDEX index
                    GLOBAL USING vector_kmeans_tree
                    ON (emb)
                    WITH (%s, vector_type="uint8", vector_dimension=2, levels=1, clusters=2);
            )", check[0])));
            auto result = session.ExecuteSchemeQuery(createIndex).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            const TString selectQuery(Q1_(Sprintf(R"(
                SELECT * FROM `/Root/TestTable`
                VIEW index ORDER BY %s
            )", check[1])));
            result = ExecuteDataQuery(session, selectQuery);
            UNIT_ASSERT_C(HasIssue(NYdb::NAdapters::ToYqlIssues(result.GetIssues()), NYql::TIssuesIds::KIKIMR_WRONG_INDEX_USAGE,
                [&](const NYql::TIssue& issue) {
                    return issue.GetMessage().Contains("sorting must contain distance: " + TString(check[2]));
                }), result.GetIssues().ToString());
            UNIT_ASSERT(!result.IsSuccess());

            session = db.CreateSession().GetValueSync().GetSession();
            const TString dropIndex(Q_("ALTER TABLE `/Root/TestTable` DROP INDEX index"));
            result = session.ExecuteSchemeQuery(dropIndex).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(VectorResolveDuplicateEvent, EnableIndexStreamWrite) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags)
            // SetUseRealThreads(false) is required to capture events (!) but then you have to do kikimr.RunCall() for everything
            .SetUseRealThreads(false)
            .SetKqpSettings({setting});
        serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        const int flags = F_NULLABLE;
        kikimr.RunCall([&] {
            auto db = kikimr.GetTableClient();
            DoCreateTableAndVectorIndex(db, flags);
        });

        int capturedCount = 0;
        auto runtime = kikimr.GetTestServer().GetRuntime();
        auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NYql::NDq::IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived::EventType &&
                runtime->FindActorName(ev->GetRecipientRewrite()) == "NKikimr::NKqp::TKqpVectorResolveActor") {
                capturedCount++;
                if (capturedCount == 3) {
                    // Add a duplicate event (checking issue #27095)
                    auto dup = NActors::NewEvent<NYql::NDq::IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived>(
                        ev->Get<NYql::NDq::IDqComputeActorAsyncInput::TEvNewAsyncInputDataArrived>()->InputIndex);
                    runtime->Send(IEventHandle::Create(ev->Recipient, ev->Sender, dup));
                }
            }
            return false;
        };
        runtime->SetEventFilter(captureEvents);

        // Insert to the table with index should succeed
        {
            TString query1(Q_(R"(
                INSERT INTO `/Root/TestTable` (pk, emb, data) VALUES
                (10, "\x11\x62\x02", "10"),
                (11, "\x77\x75\x02", "11")
            )"));

            auto result = kikimr.RunCall([&] {
                auto db = kikimr.GetTableClient();
                auto session = db.CreateSession().GetValueSync().GetSession();
                return session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT(result.IsSuccess());
        }
    }

    TVector<TEvStateStorage::TEvInfo::TFollowerInfo> ResolveFollowers(TTestActorRuntime & runtime, ui64 tabletId, ui32 nodeIndex) {
        auto sender = runtime.AllocateEdgeActor(nodeIndex);
        runtime.Send(IEventHandle::Create(MakeStateStorageProxyID(), sender,
            NActors::NewEvent<TEvStateStorage::TEvLookup>(tabletId, 0)),
            nodeIndex, true);
        auto ev = runtime.GrabEdgeEventRethrow<TEvStateStorage::TEvInfo>(sender);
        Y_ABORT_UNLESS(ev->Get()->Status == NKikimrProto::OK, "Failed to resolve tablet %" PRIu64, tabletId);
        return std::move(ev->Get()->Followers);
    }

    Y_UNIT_TEST(KMeansFollowerRetryKeepsSnapshot) {
        auto settings = TKikimrSettings().SetUseRealThreads(false).SetEnableForceFollowers(true)
            .SetEnableHnswIndex(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(true);
        TKikimrRunner kikimr(settings);
        Tests::TServer::TPtr server(&kikimr.GetTestServer());
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        auto client = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto scheme = [&](const TString& query) {
            const auto result = runtime.WaitFuture(session.ExecuteSchemeQuery(query));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        const auto write = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] { return ExecuteDataQuery(session, query); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE Vectors (pk Int64 NOT NULL, emb String, PRIMARY KEY (pk));");
        write(R"(
            UPSERT INTO Vectors (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([10.0f, 0.0f]), "FloatVector"));
        )");
        scheme(R"(
            ALTER TABLE Vectors ADD INDEX idx GLOBAL USING vector_kmeans_tree ON (emb) COVER (emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2);
        )");

        const TString posting = "/Root/Vectors/idx/indexImplPostingTable";
        const auto getParents = [&](i64 key) {
            return kikimr.RunCall([&] { return ReadPostingParents(session, posting, key); });
        };
        const auto parents1 = getParents(1);
        const auto parents2 = getParents(2);
        UNIT_ASSERT_VALUES_EQUAL(parents1.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(parents2.size(), 1u);
        UNIT_ASSERT_UNEQUAL(parents1.front(), parents2.front());
        const bool secondShardHasKey2 = parents1.front() < parents2.front();
        const i64 movedKey = secondShardHasKey2 ? 2 : 1;

        auto shards = GetTableShards(server, sender, posting);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
        SetSplitMergePartCountLimit(&runtime, -1);
        TVector<NKikimrMiniKQL::TValue> boundary(1);
        boundary.front().SetUint64(Max(parents1.front(), parents2.front()));
        WaitTxNotification(server, sender, AsyncSplitTable(server, sender, posting, shards.front(), std::move(boundary)));
        shards = GetTableShards(server, sender, posting);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
        scheme("ALTER TABLE `" + posting + "` SET (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT=2, READ_REPLICAS_SETTINGS='PER_AZ:1');");
        scheme("ALTER TABLE `/Root/Vectors/idx/indexImplLevelTable` SET (READ_REPLICAS_SETTINGS='PER_AZ:1');");
        runtime.SimulateSleep(TDuration::Seconds(2));

        const auto postingFollower = [&](ui64 tablet) {
            const auto followers = ResolveFollowers(runtime, tablet, 0);
            UNIT_ASSERT_VALUES_EQUAL(followers.size(), 1u);
            return followers.front().FollowerTablet;
        };
        const auto firstFollower = postingFollower(shards.front());
        const auto secondFollower = postingFollower(shards.back());

        std::optional<TRowVersion> firstSnapshot;
        const auto firstResults = runtime.AddObserver<TEvDataShard::TEvReadResult>([&](auto& ev) {
            if (ev->Sender == firstFollower && !firstSnapshot) {
                const auto& result = ev->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->GetRowsCount(), 1u);
                UNIT_ASSERT(result.HasSnapshot());
                firstSnapshot.emplace(result.GetSnapshot().GetStep(), result.GetSnapshot().GetTxId());
            }
        });
        TBlockEvents<TEvPipeCache::TEvForward> secondRead(runtime, [&](const auto& ev) {
            const auto& forward = *ev->Get();
            const auto* read = dynamic_cast<const TEvDataShard::TEvRead*>(forward.Ev.Get());
            return forward.TabletId == shards.back() && read && read->Record.HasVectorTopK();
        });
        auto search = client.ExecuteQuery(R"(
            PRAGMA ydb.KMeansTreeSearchTopSize = '2';
            SELECT pk FROM Vectors VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f])) LIMIT 2;
        )", NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx(),
            NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full));
        runtime.WaitFor("the first posting reply and the pending second read", [&] {
            return (firstSnapshot.has_value() && !secondRead.empty()) || search.HasValue();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_C(!search.HasValue(), search.GetValue().GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(secondRead.size(), 1u);
        const auto reader = secondRead.front()->Sender;
        const auto pipeCache = secondRead.front()->GetRecipientRewrite();
        UNIT_ASSERT_VALUES_EQUAL(pipeCache, runtime.GetLocalServiceId(MakePipePerNodeCacheID(true), 0));

        // Move the unread row into the cluster whose reply the search already received.
        write(TStringBuilder() << "UPSERT INTO Vectors (pk, emb) VALUES (" << movedKey
            << ", Untag(Knn::ToBinaryStringFloat([" << (secondShardHasKey2 ? "0.0f" : "10.0f")
            << ", 0.0f]), \"FloatVector\"));");
        UNIT_ASSERT_VALUES_EQUAL(getParents(movedKey), secondShardHasKey2 ? parents1 : parents2);

        // Check what an unpinned retry would see. A read also refreshes the
        // follower's in-memory read edge from its replicated metadata.
        runtime.SimulateSleep(TDuration::Seconds(2));
        const auto* request = static_cast<const TEvDataShard::TEvRead*>(secondRead.front()->Get()->Ev.Get());
        UNIT_ASSERT(!request->Record.HasSnapshot());
        auto probe = MakeHolder<TEvDataShard::TEvRead>();
        probe->Record.CopyFrom(request->Record);
        probe->Ranges = request->Ranges;
        runtime.Send(secondFollower, sender, probe.Release(), 0, true);
        const auto latest = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvReadResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(latest->Get()->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(latest->Get()->Record.GetFinished());
        UNIT_ASSERT_VALUES_EQUAL(latest->Get()->GetRowsCount(), 0u);

        std::optional<TRowVersion> retrySnapshot;
        const auto retryReads = runtime.AddObserver<TEvDataShard::TEvRead>([&](auto& ev) {
            if (ev->Sender == reader && ev->GetRecipientRewrite() == secondFollower) {
                const auto& read = ev->Get()->Record;
                if (read.HasSnapshot()) {
                    retrySnapshot.emplace(read.GetSnapshot().GetStep(), read.GetSnapshot().GetTxId());
                }
            }
        });
        secondRead.Stop();
        runtime.SendAsync(new IEventHandle(reader, pipeCache, new TEvPipeCache::TEvDeliveryProblem(shards.back(), true)));
        const auto result = runtime.WaitFuture(search);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[1];[2]]");
        UNIT_ASSERT(retrySnapshot);
        UNIT_ASSERT_VALUES_EQUAL(*retrySnapshot, *firstSnapshot);
    }

    void TestVectorSearchPushdown(bool Covered, bool Followers, bool omitIndexOwner = false, bool enableVectorSearchActor = true) {
        auto setting = NKikimrKqp::TKqpSetting();
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->MutableResourceManager()->SetKqpLevelCacheMaxSizeBytes(300_MB);
        appConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(enableVectorSearchActor);

        auto serverSettings = TKikimrSettings(appConfig)
            // SetUseRealThreads(false) is required to capture events (!) but then you have to do kikimr.RunCall() for everything
            .SetUseRealThreads(false)
            .SetEnableForceFollowers(Followers)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        auto runtime = kikimr.GetTestServer().GetRuntime();
        runtime->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);

        const int flags = F_NULLABLE | (Covered ? F_COVERING : 0);
        kikimr.RunCall([&] {
            auto db = kikimr.GetTableClient();
            auto session = DoCreateTableAndVectorIndex(db, flags);

            if (Followers) {
                std::vector<TString> tableNames = {
                    "/Root/TestTable",
                    "/Root/TestTable/index1/indexImplLevelTable",
                    "/Root/TestTable/index1/indexImplPostingTable"
                };
                for (const TString& tableName: tableNames) {
                    const TString alterTable(Q_(Sprintf(R"(
                        ALTER TABLE `%s` SET (READ_REPLICAS_SETTINGS = "PER_AZ:3");
                    )", tableName.c_str())));
                    auto result = session.ExecuteSchemeQuery(alterTable).ExtractValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                }
            }
        });

        constexpr static ui32 levelType = 1, postingType = 2, mainType = 3;
        constexpr static ui32 followerTypeFlag = 8;
        THashMap<TActorId, ui32> actorTypes;
        auto resolveActors = [&](const char* tableName, ui32 type) {
            auto shards = GetTableShards(&kikimr.GetTestServer(), runtime->AllocateEdgeActor(), tableName);
            for (auto shardId: shards) {
                auto actorId = ResolveTablet(*runtime, shardId);
                actorTypes[actorId] = type;
                if (Followers) {
                    auto followers = ResolveFollowers(*runtime, shardId, 0);
                    for (const auto& followerInfo: followers) {
                        actorTypes[followerInfo.FollowerTablet] = type | followerTypeFlag;
                    }
                }
            }
        };
        resolveActors("/Root/TestTable/index1/indexImplLevelTable", levelType);
        resolveActors("/Root/TestTable/index1/indexImplPostingTable", postingType);
        resolveActors("/Root/TestTable", mainType);

        ui32 ownersCleared = 0;
        auto legacyMetadata = runtime->AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(
            [&](TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
                if (!omitIndexOwner) { return; }
                for (auto& entry : ev->Get()->Request->ResultSet) {
                    for (auto& index : entry.Indexes) {
                        if (index.GetName() == "index1") {
                            index.ClearPathOwnerId();
                            ++ownersCleared;
                        }
                    }
                }
            });
        ui32 vectorReads = 0;
        auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType) {
                ui32 shardType = actorTypes[ev->GetRecipientRewrite()];
                bool isFollower = (shardType & followerTypeFlag);
                shardType = shardType & ~followerTypeFlag;
                auto & read = ev->Get<TEvDataShard::TEvRead>()->Record;
                if (!enableVectorSearchActor) {
                    if (read.HasVectorTopK()) {
                        ++vectorReads;
                        const auto& topK = read.GetVectorTopK();
                        UNIT_ASSERT_VALUES_EQUAL(topK.GetHnswIndexId().GetOwnerId(), read.GetTableId().GetOwnerId());
                        UNIT_ASSERT_GT(topK.GetHnswIndexId().GetLocalId(), 0u);
                        UNIT_ASSERT_VALUES_EQUAL(topK.GetTargetVector(), "\x67\x71\x02");
                    }
                    return false;
                }
                // Check that level & posting are read from followers
                UNIT_ASSERT(isFollower == (Followers && (shardType == levelType || shardType == postingType)));
                if (shardType == levelType) {
                    // Level table reads do full scan for caching (VectorTopK cleared by cache layer)
                    UNIT_ASSERT(!read.HasVectorTopK());
                } else if (shardType == (Covered ? mainType : postingType)) {
                    // Non-covering index does topK on main table, covering does it on posting
                    UNIT_ASSERT(!read.HasVectorTopK());
                } else {
                    UNIT_ASSERT(shardType != 0);
                    UNIT_ASSERT(read.HasVectorTopK());
                    const auto& topK = read.GetVectorTopK();
                    ++vectorReads;
                    // This fixture uses a KMeans index. The vector search actor
                    // sets graph settings only on HNSW posting reads.
                    UNIT_ASSERT(!topK.HasHnswIndexId());
                    UNIT_ASSERT(!topK.HasHnswEfSearch());
                    // Check that target and limit are pushed down
                    UNIT_ASSERT(topK.GetTargetVector() == "\x67\x71\x02");
                    if (shardType == (Covered ? postingType : mainType)) {
                        // Equal to LIMIT
                        UNIT_ASSERT(topK.GetLimit() == 3);
                    }
                }
            }
            return false;
        };
        runtime->SetEventFilter(captureEvents);

        {
            TString query1(Q_(R"(
                pragma ydb.KMeansTreeSearchTopSize = "2";
                $TargetEmbedding = String::HexDecode("677102");
                SELECT * FROM `/Root/TestTable`
                VIEW index1 ORDER BY Knn::CosineDistance(emb, $TargetEmbedding)
                LIMIT 3
            )"));

            auto result = kikimr.RunCall([&] {
                auto db = kikimr.GetTableClient();
                auto session = db.CreateSession().GetValueSync().GetSession();
                return session.ExecuteDataQuery(query1, TTxControl::BeginTx(
                    Followers ? TTxSettings::StaleRO() : TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 3u);
        }
        UNIT_ASSERT_GT(vectorReads, 0u);
        if (omitIndexOwner) { UNIT_ASSERT_GT(ownersCleared, 0u); }
    }

    Y_UNIT_TEST_QUAD(VectorSearchPushdown, Covered, Followers) {
        TestVectorSearchPushdown(Covered, Followers);
    }

    Y_UNIT_TEST_TWIN(VectorSearchPushdownWithoutIndexOwner, EnableVectorSearchActor) {
        TestVectorSearchPushdown(true, false, true, EnableVectorSearchActor);
    }

    Y_UNIT_TEST_QUAD(VectorIndexTruncateTable, Covered, Overlap) {
        NKikimrConfig::TFeatureFlags featureFlags;
        auto serverSettings = TKikimrSettings().SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_TRACE);

        const int flags = F_NULLABLE | (Covered ? F_COVERING : 0) | (Overlap ? F_OVERLAP : 0);
        auto db = kikimr.GetTableClient();
        auto session = DoCreateTableForVectorIndex(db, flags);

        {
            const TString createIndex(Q_(Sprintf(R"(
                ALTER TABLE `/Root/TestTable`
                    ADD INDEX index
                    GLOBAL USING vector_kmeans_tree
                    ON (emb)%s
                    WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=1, clusters=2%s);
                )",
                (flags & F_COVERING ? " COVER (data, emb)" : ""),
                (flags & F_OVERLAP ? ", overlap_clusters=2" : ""))));

            auto result = session.ExecuteSchemeQuery(createIndex)
                            .ExtractValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        DoPositiveQueriesVectorIndexOrderByCosine(session);

        UNIT_ASSERT(!IsTableEmpty(session, "/Root/TestTable"));
        UNIT_ASSERT(!IsTableEmpty(session, "/Root/TestTable/index/indexImplPostingTable"));
        UNIT_ASSERT(!IsTableEmpty(session, "/Root/TestTable/index/indexImplLevelTable"));
        DoTruncateTable(session);
        UNIT_ASSERT(IsTableEmpty(session, "/Root/TestTable"));
        UNIT_ASSERT(IsTableEmpty(session, "/Root/TestTable/index/indexImplPostingTable"));
        UNIT_ASSERT(!IsTableEmpty(session, "/Root/TestTable/index/indexImplLevelTable"));

        DoOnlyUpsertValuesIntoTable(session);
        DoPositiveQueriesVectorIndexOrderByCosine(session);
    }

    void DoTestCustomParallel(const TString& createIndex, std::optional<bool> enableIndexStreamWrite = std::nullopt) {
        auto serverSettings = TKikimrSettings()
            // SetUseRealThreads(false) is required to capture events (!) but then you have to do kikimr.RunCall() for everything
            .SetUseRealThreads(false);
        if (enableIndexStreamWrite) {
            serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(*enableIndexStreamWrite);
        }

        TKikimrRunner kikimr(serverSettings);
        auto runtime = kikimr.GetTestServer().GetRuntime();

        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return DoOnlyCreateTableForVectorIndex(db); });

        ui32 capturedParallel = 0;
        auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSchemeShard::TEvIndexBuilder::TEvCreateRequest::EventType) {
                capturedParallel = ev->Get<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>()
                    ->Record.GetSettings().max_shards_in_flight();
            }
            return false;
        };
        runtime->SetEventFilter(captureEvents);

        auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(Q_(createIndex)).ExtractValueSync(); });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(capturedParallel, 2);
    }

    Y_UNIT_TEST_TWIN(VectorIndexBuildCustomParallel, EnableIndexStreamWrite) {
        DoTestCustomParallel(R"(
            ALTER TABLE `/Root/TestTable`
                ADD INDEX index1
                GLOBAL USING vector_kmeans_tree
                ON (emb)
                WITH (similarity=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2, parallel=2);
        )", EnableIndexStreamWrite);
    }

    Y_UNIT_TEST_TWIN(VectorIndexRebuildCustomParallel, EnableIndexStreamWrite) {
        auto serverSettings = TKikimrSettings()
            .SetEnableRebuildIndex(true)
            .SetUseRealThreads(false);
        if (EnableIndexStreamWrite) {
            serverSettings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        }

        TKikimrRunner kikimr(serverSettings);
        auto runtime = kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return DoOnlyCreateTableForVectorIndex(db); });

        auto result = kikimr.RunCall([&] {
            return session.ExecuteSchemeQuery(Q_(R"(
                ALTER TABLE `/Root/TestTable`
                    ADD INDEX index1
                    GLOBAL USING vector_kmeans_tree
                    ON (emb)
                    WITH (similarity=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
            )")).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        ui32 capturedParallel = 0;
        auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSchemeShard::TEvIndexBuilder::TEvCreateRequest::EventType) {
                capturedParallel = ev->Get<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>()
                    ->Record.GetSettings().max_shards_in_flight();
            }
            return false;
        };
        runtime->SetEventFilter(captureEvents);

        result = kikimr.RunCall([&] {
            return session.ExecuteSchemeQuery(Q_(R"(
                ALTER TABLE `/Root/TestTable`
                    REBUILD INDEX index1
                    WITH (levels=2, clusters=2, parallel=2);
            )")).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(capturedParallel, 2);
    }

    Y_UNIT_TEST_QUAD(VectorIndexRebuildAllowsQueries, EnableIndexStreamWrite, Covering) {
        auto settings = TKikimrSettings()
            .SetEnableRebuildIndex(true)
            .SetUseRealThreads(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return DoCreateTableAndVectorIndex(db, Covering ? F_COVERING : 0); });
        auto rebuildSession = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });

        const TString query = R"(
            SELECT pk, data FROM `/Root/TestTable` VIEW index1
            ORDER BY Knn::CosineDistance(emb, "\x03\x30\x02") LIMIT 1;
        )";
        TString expected = "[[0;\"0\"]]";
        auto checkQuery = [&](bool retryOnSchemaChange = false) {
            auto result = kikimr.RunCall([&] { return ExecuteDataQuery(session, query); });
            if (retryOnSchemaChange && result.GetStatus() == EStatus::ABORTED) {
                // Replacing an index invalidates cached query plans, as with a normal index move.
                result = kikimr.RunCall([&] { return ExecuteDataQuery(session, query); });
            }
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
        };
        checkQuery();

        TBlockEvents<TEvDataShard::TEvSampleKRequest> sampleBlocker(runtime);
        TBlockEvents<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> moveBlocker(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpMoveIndex;
        });
        auto rebuild = kikimr.RunInThreadPool([&] {
            return rebuildSession.ExecuteSchemeQuery(R"(
                ALTER TABLE `/Root/TestTable` REBUILD INDEX index1 WITH (levels=2, clusters=3);
            )").ExtractValueSync();
        });
        runtime.WaitFor("rebuild sampling", [&] { return !sampleBlocker.empty(); });
        checkQuery(true);
        kikimr.RunCall([&] { DoOnlyUpsertValuesIntoTable(session); });
        checkQuery();

        sampleBlocker.Stop().Unblock();
        runtime.WaitFor("rebuild replacement", [&] { return !moveBlocker.empty(); });
        checkQuery(true);
        // Vector builds use a snapshot. Once finalized, both indexes must receive writes
        // until the replacement transaction switches the public name to the new index.
        const auto update = kikimr.RunCall([&] {
            return ExecuteDataQuery(session, "UPDATE `/Root/TestTable` SET data = 'updated' WHERE pk = 0;");
        });
        UNIT_ASSERT_C(update.IsSuccess(), update.GetIssues().ToString());
        expected = "[[0;\"updated\"]]";
        checkQuery();

        moveBlocker.Stop().Unblock();
        const auto result = runtime.WaitFuture(rebuild);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        checkQuery(true);
    }

    Y_UNIT_TEST_TWIN(SecondaryIndexBuildCustomParallel, EnableIndexStreamWrite) {
        DoTestCustomParallel(R"(
            ALTER TABLE `/Root/TestTable`
                ADD INDEX index1
                GLOBAL ON (emb)
                WITH (parallel=2);
        )", EnableIndexStreamWrite);
    }

    Y_UNIT_TEST(VectorIndexLevelTableCache) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->MutableResourceManager()->SetKqpLevelCacheMaxSizeBytes(300_MB);

        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings(appConfig)
            // SetUseRealThreads(false) is required to capture events
            .SetUseRealThreads(false)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        auto runtime = kikimr.GetTestServer().GetRuntime();

        const int flags = F_NULLABLE;
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return DoCreateTableAndVectorIndex(db, flags); });

        // Resolve level table shards to track reads
        constexpr ui32 levelType = 1, postingType = 2, mainType = 3;
        THashMap<TActorId, ui32> actorTypes;
        auto resolveActors = [&](const char* tableName, ui32 type) {
            auto shards = GetTableShards(&kikimr.GetTestServer(), runtime->AllocateEdgeActor(), tableName);
            for (auto shardId: shards) {
                auto actorId = ResolveTablet(*runtime, shardId);
                actorTypes[actorId] = type;
            }
        };
        resolveActors("/Root/TestTable/index1/indexImplLevelTable", levelType);
        resolveActors("/Root/TestTable/index1/indexImplPostingTable", postingType);
        resolveActors("/Root/TestTable", mainType);

        // Counter for level table reads
        std::atomic<int> levelTableReadCount{0};
        std::atomic<int> postingTableReadCount{0};

        auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType) {
                ui32 shardType = actorTypes[ev->GetRecipientRewrite()];
                if (shardType == levelType) {
                    levelTableReadCount++;
                } else if (shardType == postingType) {
                    postingTableReadCount++;
                }
            }
            return false;
        };
        runtime->SetEventFilter(captureEvents);

        const TString query1(Q_(R"(
            pragma ydb.KMeansTreeSearchTopSize = "2";
            $TargetEmbedding = String::HexDecode("677102");
            SELECT * FROM `/Root/TestTable`
            VIEW index1 ORDER BY Knn::CosineDistance(emb, $TargetEmbedding)
            LIMIT 3
        )"));

        // First query - should read from level table
        {
            levelTableReadCount = 0;
            postingTableReadCount = 0;

            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            // First query should read from level table
            UNIT_ASSERT_C(levelTableReadCount.load() > 0,
                "First query should read from level table, but read count is " << levelTableReadCount.load());
            Cerr << "First query: level table reads = " << levelTableReadCount.load()
                 << ", posting table reads = " << postingTableReadCount.load() << Endl;
        }

        int firstLevelReads = levelTableReadCount.load();

        // The first put only requested cache capacity; wait for the first batch to be allocated,
        // then run one more query to actually populate the cache.
        WaitForLevelCacheGrowth(*runtime);
        {
            levelTableReadCount = 0;
            postingTableReadCount = 0;

            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_C(levelTableReadCount.load() > 0,
                "Query after cache growth should read from level table and populate the cache");
        }

        // Second query with the same target - should NOT read from level table (cached)
        {
            levelTableReadCount = 0;
            postingTableReadCount = 0;

            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            Cerr << "Second query: level table reads = " << levelTableReadCount.load()
                 << ", posting table reads = " << postingTableReadCount.load() << Endl;

            // Second query should NOT read from level table (cached)
            UNIT_ASSERT_C(levelTableReadCount.load() == 0,
                "Second query should use cached level table data, but level table read count is "
                << levelTableReadCount.load() << " (first query had " << firstLevelReads << ")");
        }

        // Third query - should still use cache
        {
            levelTableReadCount = 0;
            postingTableReadCount = 0;

            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            Cerr << "Third query: level table reads = " << levelTableReadCount.load()
                 << ", posting table reads = " << postingTableReadCount.load() << Endl;

            // Third query should NOT read from level table (still cached)
            UNIT_ASSERT_C(levelTableReadCount.load() == 0,
                "Third query should use cached level table data, but level table read count is "
                << levelTableReadCount.load());
        }
    }

    Y_UNIT_TEST(VectorIndexLevelTableCacheAllPages) {
        // The data shard may split a single level table read into several pages.
        // The stream lookup worker must put rows from every page into the level cache,
        // otherwise a cache hit returns only a part of the level table and the KMeans
        // search silently probes fewer clusters than it should.
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->MutableResourceManager()->SetKqpLevelCacheMaxSizeBytes(300_MB);
        // Force the KMeans tree lookups to be executed by stream lookup workers,
        // which are the ones filling the level table cache.
        appConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(false);

        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings(appConfig)
            // SetUseRealThreads(false) is required to capture events
            .SetUseRealThreads(false)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        auto runtime = kikimr.GetTestServer().GetRuntime();

        const int flags = F_NULLABLE;
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return DoCreateTableAndVectorIndex(db, flags); });

        const TString levelTablePath = "/Root/TestTable/index1/indexImplLevelTable";
        THashMap<TActorId, bool> levelShards;
        for (auto shardId : GetTableShards(&kikimr.GetTestServer(), runtime->AllocateEdgeActor(), levelTablePath)) {
            levelShards[ResolveTablet(*runtime, shardId)] = true;
        }
        UNIT_ASSERT(!levelShards.empty());

        int levelTableReadCount = 0;
        int levelTablePartialResults = 0;
        std::optional<TPathId> levelPathId;
        std::unordered_set<TString> cachedKeys;
        // Read ids are only unique per lookup actor, so they are keyed by the shard actor.
        THashMap<TActorId, std::unordered_set<ui64>> levelReadIds;

        auto readObserver = runtime->AddObserver<TEvDataShard::TEvRead>(
            [&](TEvDataShard::TEvRead::TPtr& ev) {
                if (!levelShards[ev->GetRecipientRewrite()]) {
                    return;
                }
                levelTableReadCount++;
                levelReadIds[ev->GetRecipientRewrite()].insert(ev->Get()->Record.GetReadId());
                const auto& record = ev->Get()->Record;
                if (!levelPathId) {
                    levelPathId.emplace(record.GetTableId().GetOwnerId(), record.GetTableId().GetTableId());
                }
                for (const auto& tableRange : ev->Get()->Ranges) {
                    const auto cells = tableRange.From.GetCells();
                    if (!cells.empty()) {
                        cachedKeys.insert(TSerializedCellVec::Serialize({cells[0]}));
                    }
                }
                // Force the data shard to send level table rows page by page
                ev->Get()->Record.SetMaxRowsInResult(1);
            });

        auto resultObserver = runtime->AddObserver<TEvDataShard::TEvReadResult>(
            [&](TEvDataShard::TEvReadResult::TPtr& ev) {
                auto it = levelReadIds.find(ev->Sender);
                if (it == levelReadIds.end() || !it->second.contains(ev->Get()->Record.GetReadId())) {
                    return;
                }
                if (!ev->Get()->Record.GetFinished() &&
                    ev->Get()->Record.GetRowCount() > 0) {
                    levelTablePartialResults++;
                }
            });

        // All rows of the table are requested, so an incomplete cached level table
        // makes the search probe fewer clusters and return fewer (or other) rows.
        const TString query(Q_(R"(
            pragma ydb.KMeansTreeSearchTopSize = "10";
            $TargetEmbedding = String::HexDecode("677102");
            SELECT * FROM `/Root/TestTable`
            VIEW index1 ORDER BY Knn::CosineDistance(emb, $TargetEmbedding)
            LIMIT 10
        )"));

        auto getLevelsCache = [&]() {
            return GetVectorIndexLevelsCache(*runtime);
        };

        auto runQuery = [&]() {
            levelTableReadCount = 0;
            levelTablePartialResults = 0;
            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            std::vector<i64> pks;
            TResultSetParser parser{result.GetResultSet(0)};
            while (parser.TryNextRow()) {
                pks.push_back(parser.GetValue("pk").GetProto().int64_value());
            }
            std::sort(pks.begin(), pks.end());
            Cerr << "level table reads: " << levelTableReadCount
                 << ", partial results: " << levelTablePartialResults
                 << ", rows: " << pks.size() << Endl;
            return pks;
        };

        std::vector<i64> firstPks;
        {
            firstPks = runQuery();
            UNIT_ASSERT_C(levelTableReadCount > 0,
                "First query should read from level table, but read count is " << levelTableReadCount);
            UNIT_ASSERT_C(levelTablePartialResults > 0,
                "The test did not manage to split level table reads into several pages");
            UNIT_ASSERT_VALUES_EQUAL_C(firstPks.size(), 10u,
                "First query should return all rows of the table");

            UNIT_ASSERT(levelPathId.has_value());
            UNIT_ASSERT(!cachedKeys.empty());

            // The first query's put only requested cache capacity. Wait for the first batch,
            // then run one more query to populate the cache.
            WaitForLevelCacheGrowth(*runtime);
            auto filledPks = runQuery();
            UNIT_ASSERT_C(levelTableReadCount > 0,
                "Query after cache growth should read from level table and populate the cache");
            UNIT_ASSERT(filledPks == firstPks);

            auto cache = getLevelsCache();
            UNIT_ASSERT(cache);
            UNIT_ASSERT_C(cache->Size() > 0, "Level cache should contain entries after the cache is populated");
            for (const TString& key : cachedKeys) {
                auto data = cache->Get(*levelPathId, key);
                UNIT_ASSERT_C(data, "Expected level table parent to be cached");
                UNIT_ASSERT(!data->BatchRows.empty());
                bool first = true;
                ui64 prevId = 0;
                for (const auto& row : data->BatchRows) {
                    UNIT_ASSERT_VALUES_EQUAL(row.size(), 2u);
                    ui64 id = row[0].AsValue<ui64>();
                    if (!first) {
                        UNIT_ASSERT_C(id >= prevId,
                            "Cached level table rows must be sorted by cluster id: "
                            << prevId << " > " << id);
                    }
                    prevId = id;
                    first = false;
                }
            }
        }

        {
            auto secondPks = runQuery();
            UNIT_ASSERT_C(levelTableReadCount == 0,
                "Second query should use cached level table data, but level table read count is "
                << levelTableReadCount);
            UNIT_ASSERT_C(secondPks == firstPks,
                "Cache hit should return the same rows as the cache miss: got "
                << secondPks.size() << " rows, expected " << firstPks.size());
        }
    }

    Y_UNIT_TEST(VectorIndexLevelTableCacheAcrossSnapshots) {
        // Test that level table cache works across different snapshots
        // Level tables are immutable after index creation, so cache should hit
        // regardless of snapshot changes

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->MutableResourceManager()->SetKqpLevelCacheMaxSizeBytes(300_MB);
        auto setting = NKikimrKqp::TKqpSetting();
        auto serverSettings = TKikimrSettings(appConfig)
            .SetUseRealThreads(false)
            .SetKqpSettings({setting});

        TKikimrRunner kikimr(serverSettings);
        auto runtime = kikimr.GetTestServer().GetRuntime();

        const int flags = F_NULLABLE;
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return DoCreateTableAndVectorIndex(db, flags); });

        // Resolve level table shards to track reads
        constexpr ui32 levelType = 1;
        THashMap<TActorId, ui32> actorTypes;
        auto shards = GetTableShards(&kikimr.GetTestServer(), runtime->AllocateEdgeActor(),
            "/Root/TestTable/index1/indexImplLevelTable");
        for (auto shardId: shards) {
            auto actorId = ResolveTablet(*runtime, shardId);
            actorTypes[actorId] = levelType;
        }

        std::atomic<int> levelTableReadCount{0};
        auto captureEvents = [&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType) {
                if (actorTypes[ev->GetRecipientRewrite()] == levelType) {
                    levelTableReadCount++;
                }
            }
            return false;
        };
        runtime->SetEventFilter(captureEvents);

        const TString query(Q_(R"(
            pragma ydb.KMeansTreeSearchTopSize = "2";
            $TargetEmbedding = String::HexDecode("677102");
            SELECT * FROM `/Root/TestTable`
            VIEW index1 ORDER BY Knn::CosineDistance(emb, $TargetEmbedding)
            LIMIT 3
        )"));

        // First query - should read from level table (cache miss)
        {
            levelTableReadCount = 0;
            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_C(levelTableReadCount.load() > 0,
                "First query should read from level table, got " << levelTableReadCount.load());
            Cerr << "Query 1 (first session tx): level reads = " << levelTableReadCount.load() << Endl;
        }

        // The first put only requested cache capacity; wait for allocation and populate the cache.
        WaitForLevelCacheGrowth(*runtime);
        {
            levelTableReadCount = 0;
            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_C(levelTableReadCount.load() > 0,
                "Query after cache growth should read from level table and populate the cache");
        }

        // Second query in NEW TRANSACTION (different snapshot!) - should still hit cache
        // because level tables are immutable
        {
            levelTableReadCount = 0;
            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            Cerr << "Query 2 (new tx, different snapshot): level reads = " << levelTableReadCount.load() << Endl;
            UNIT_ASSERT_C(levelTableReadCount.load() == 0,
                "Second query should use cache despite different snapshot, got " << levelTableReadCount.load());
        }

        // Third query in yet another transaction - should still use cache
        {
            levelTableReadCount = 0;
            auto result = kikimr.RunCall([&] {
                return session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            Cerr << "Query 3 (another new tx): level reads = " << levelTableReadCount.load() << Endl;
            UNIT_ASSERT_C(levelTableReadCount.load() == 0,
                "Third query should use cache, got " << levelTableReadCount.load());
        }

        // Create a NEW session (completely different connection) - should still hit cache
        auto session2 = kikimr.RunCall([&] {
            return db.CreateSession().GetValueSync().GetSession();
        });
        {
            levelTableReadCount = 0;
            auto result = kikimr.RunCall([&] {
                return session2.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            Cerr << "Query 4 (new session): level reads = " << levelTableReadCount.load() << Endl;
            UNIT_ASSERT_C(levelTableReadCount.load() == 0,
                "Query from new session should use cache, got " << levelTableReadCount.load());
        }
    }

    Y_UNIT_TEST_TWIN(HalfVectorIndex, BFloat16) {
        auto kikimr = TKikimrRunner{TKikimrSettings{}.SetWithSampleTables(false)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString type = BFloat16 ? "BFloat16" : "Float16";
        const TString sqlType = BFloat16 ? "bfloat16" : "float16";
        auto status = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TestTable` (pk Int64 NOT NULL, emb String, PRIMARY KEY (pk));
        )").ExtractValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

        TStringBuilder insert;
        insert << "UPSERT INTO `/Root/TestTable` (pk, emb) VALUES ";
        for (ui32 i = 0; i < 8; ++i) {
            if (i) {
                insert << ", ";
            }
            insert << "(" << i << ", Untag(Knn::ToBinaryString" << type
                << "([" << (static_cast<float>(i) / 4 - 0.9375f) << "f, 0.25f]), \"" << type << "Vector\"))";
        }
        auto inserted = ExecuteDataQuery(session, insert);
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());

        for (bool autoDetect : {false, true}) {
            TStringBuilder ddl;
            ddl << "ALTER TABLE `/Root/TestTable` ADD INDEX vector_idx GLOBAL USING vector_kmeans_tree ON (emb) "
                << "WITH (distance=euclidean, levels=2, clusters=2";
            if (!autoDetect) {
                ddl << ", vector_type=" << sqlType << ", vector_dimension=2";
            }
            ddl << ");";
            status = session.ExecuteSchemeQuery(ddl).ExtractValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto described = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
            const auto indexes = described.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 1);
            const auto& settings = std::get<TKMeansTreeSettings>(indexes.front().GetIndexSettings()).Settings;
            UNIT_ASSERT_VALUES_EQUAL(settings.VectorType, BFloat16
                ? TVectorIndexSettings::EVectorType::BFloat16 : TVectorIndexSettings::EVectorType::Float16);
            UNIT_ASSERT_VALUES_EQUAL(settings.VectorDimension, 2);

            auto qSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto shown = qSession.ExecuteQuery("SHOW CREATE TABLE `/Root/TestTable`;", NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(shown.IsSuccess(), shown.GetIssues().ToString());
            TResultSetParser parser(shown.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_STRING_CONTAINS(parser.ColumnParser(0).GetOptionalUtf8().value_or(""),
                TStringBuilder() << "vector_type = '" << sqlType << "'");

            const TString target = TStringBuilder() << "$target = Knn::ToBinaryString" << type << "([0.3125f, 0.25f]);\n";
            const TString order = " ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 3;";
            const TString plainQuery = target + "SELECT pk FROM `/Root/TestTable`" + order;
            const TString indexQuery = TStringBuilder() << "PRAGMA ydb.KMeansTreeSearchTopSize = \"4\";\n"
                << target << "SELECT pk FROM `/Root/TestTable` VIEW vector_idx" << order;
            DoPositiveQueriesVectorIndex(session, TTxSettings::SerializableRW(), plainQuery, indexQuery);

            status = session.ExecuteSchemeQuery("ALTER TABLE `/Root/TestTable` DROP INDEX vector_idx;").ExtractValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_QUAD(Int4VectorIndex, Signed, Prefixed) {
        auto kikimr = TKikimrRunner{TKikimrSettings{}.SetWithSampleTables(false)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString type = Signed ? "Int4" : "Uint4";
        const TString suffix = Signed ? "t" : "ut";
        const int targetCoord = Signed ? -8 : 0;
        const TString sqlType = Signed ? "int4" : "uint4";
        auto status = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                pk Int64 NOT NULL, bucket Uint32 NOT NULL, emb String, PRIMARY KEY (pk));
        )").ExtractValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

        TStringBuilder insert;
        insert << "UPSERT INTO `/Root/TestTable` (pk, bucket, emb) VALUES ";
        for (ui32 bucket = 1; bucket <= (Prefixed ? 2u : 1u); ++bucket) {
            for (ui32 i = 0; i < 8; ++i) {
                if (bucket != 1 || i != 0) {
                    insert << ", ";
                }
                insert << "(" << (bucket * 100 + i) << ", " << bucket << "u, Untag(Knn::ToBinaryString" << type
                    << "([" << (Signed ? static_cast<int>(i) - 4 : static_cast<int>(i) + 1) << suffix << ", 2" << suffix << ", 1" << suffix << "]), \"" << type << "Vector\"))";
            }
        }
        auto inserted = ExecuteDataQuery(session, insert);
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());

        for (bool autoDetect : {false, true}) {
            TStringBuilder ddl;
            ddl << "ALTER TABLE `/Root/TestTable` ADD INDEX vector_idx GLOBAL USING vector_kmeans_tree ON ("
                << (Prefixed ? "bucket, " : "") << "emb) WITH (distance=euclidean, levels=2, clusters=2";
            if (!autoDetect) {
                ddl << ", vector_type=" << sqlType << ", vector_dimension=3";
            }
            ddl << ");";
            status = session.ExecuteSchemeQuery(ddl).ExtractValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto described = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
            const auto indexes = described.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 1);
            const auto& settings = std::get<TKMeansTreeSettings>(indexes.front().GetIndexSettings()).Settings;
            UNIT_ASSERT_VALUES_EQUAL(settings.VectorType, Signed
                ? TVectorIndexSettings::EVectorType::Int4 : TVectorIndexSettings::EVectorType::Uint4);
            UNIT_ASSERT_VALUES_EQUAL(settings.VectorDimension, 3);

            auto qSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto shown = qSession.ExecuteQuery("SHOW CREATE TABLE `/Root/TestTable`;", NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(shown.IsSuccess(), shown.GetIssues().ToString());
            TResultSetParser parser(shown.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_STRING_CONTAINS(parser.ColumnParser(0).GetOptionalUtf8().value_or(""),
                TStringBuilder() << "vector_type = '" << sqlType << "'");

            const TString target = TStringBuilder() << "$target = Knn::ToBinaryString" << type << "([" << targetCoord << suffix << ", 2" << suffix << ", 1" << suffix << "]);\n";
            const TString order = TStringBuilder() << (Prefixed ? " WHERE bucket = 1u" : "")
                << " ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 3;";
            const TString plainQuery = target + "SELECT pk FROM `/Root/TestTable`" + order;
            const TString indexQuery = TStringBuilder() << "PRAGMA ydb.KMeansTreeSearchTopSize = \"4\";\n"
                << target << "SELECT pk FROM `/Root/TestTable` VIEW vector_idx" << order;
            DoPositiveQueriesVectorIndex(session, TTxSettings::SerializableRW(), plainQuery, indexQuery);

            // Exercise writes after the populated-table index build, then check
            // that removing the closest vector is reflected by indexed search.
            const TString upsert = TStringBuilder() << "UPSERT INTO `/Root/TestTable` (pk, bucket, emb) VALUES "
                << "(100, 1u, Untag(Knn::ToBinaryString" << type << "([" << targetCoord << suffix << ", 2" << suffix << ", 1" << suffix << "]), \"" << type << "Vector\"));";
            inserted = ExecuteDataQuery(session, upsert);
            UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
            DoPositiveQueriesVectorIndex(session, TTxSettings::SerializableRW(), plainQuery, indexQuery);
            inserted = ExecuteDataQuery(session, "DELETE FROM `/Root/TestTable` WHERE pk = 100;");
            UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
            DoPositiveQueriesVectorIndex(session, TTxSettings::SerializableRW(), plainQuery, indexQuery);

            status = session.ExecuteSchemeQuery("ALTER TABLE `/Root/TestTable` DROP INDEX vector_idx;").ExtractValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_QUAD(Float8VectorIndex, E5M2, Prefixed) {
        auto kikimr = TKikimrRunner{TKikimrSettings{}.SetWithSampleTables(false)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const TString type = E5M2 ? "Float8E5M2" : "Float8E4M3";
        const TString sqlType = E5M2 ? "float8_e5m2" : "float8_e4m3";
        auto status = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                pk Int64 NOT NULL, bucket Uint32 NOT NULL, emb String, PRIMARY KEY (pk));
        )").ExtractValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

        TStringBuilder insert;
        insert << "UPSERT INTO `/Root/TestTable` (pk, bucket, emb) VALUES ";
        for (ui32 bucket = 1; bucket <= (Prefixed ? 2u : 1u); ++bucket) {
            for (ui32 i = 0; i < 8; ++i) {
                if (bucket != 1 || i != 0) {
                    insert << ", ";
                }
                insert << "(" << (bucket * 100 + i) << ", " << bucket << "u, Untag(Knn::ToBinaryString" << type
                    << "([" << Sprintf("%.2f", static_cast<double>(i) / 4 - 1.0) << "f, 0.25f]), \"" << type << "Vector\"))";
            }
        }
        auto inserted = ExecuteDataQuery(session, insert);
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());

        for (bool autoDetect : {false, true}) {
            TStringBuilder ddl;
            ddl << "ALTER TABLE `/Root/TestTable` ADD INDEX vector_idx GLOBAL USING vector_kmeans_tree ON ("
                << (Prefixed ? "bucket, " : "") << "emb) WITH (distance=euclidean, levels=2, clusters=2";
            if (!autoDetect) {
                ddl << ", vector_type=" << sqlType << ", vector_dimension=2";
            }
            ddl << ");";
            status = session.ExecuteSchemeQuery(ddl).ExtractValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto described = session.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
            const auto indexes = described.GetTableDescription().GetIndexDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 1);
            const auto& settings = std::get<TKMeansTreeSettings>(indexes.front().GetIndexSettings()).Settings;
            UNIT_ASSERT_VALUES_EQUAL(settings.VectorType, E5M2
                ? TVectorIndexSettings::EVectorType::Float8E5M2 : TVectorIndexSettings::EVectorType::Float8E4M3);
            UNIT_ASSERT_VALUES_EQUAL(settings.VectorDimension, 2);

            auto qSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
            auto shown = qSession.ExecuteQuery("SHOW CREATE TABLE `/Root/TestTable`;", NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(shown.IsSuccess(), shown.GetIssues().ToString());
            TResultSetParser parser(shown.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_STRING_CONTAINS(parser.ColumnParser(0).GetOptionalUtf8().value_or(""),
                TStringBuilder() << "vector_type = '" << sqlType << "'");

            const TString target = TStringBuilder() << "$target = Knn::ToBinaryString" << type << "([0.3125f, 0.25f]);\n";
            const TString order = TStringBuilder() << (Prefixed ? " WHERE bucket = 1u" : "")
                << " ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 3;";
            const TString plainQuery = target + "SELECT pk FROM `/Root/TestTable`" + order;
            const TString indexQuery = TStringBuilder() << "PRAGMA ydb.KMeansTreeSearchTopSize = \"4\";\n"
                << target << "SELECT pk FROM `/Root/TestTable` VIEW vector_idx" << order;
            DoPositiveQueriesVectorIndex(session, TTxSettings::SerializableRW(), plainQuery, indexQuery);

            // Exercise writes after the populated-table index build, then check
            // that removing the closest vector is reflected by indexed search.
            const TString upsert = TStringBuilder() << "UPSERT INTO `/Root/TestTable` (pk, bucket, emb) VALUES "
                << "(100, 1u, Untag(Knn::ToBinaryString" << type << "([0.3125f, 0.25f]), \"" << type << "Vector\"));";
            inserted = ExecuteDataQuery(session, upsert);
            UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
            DoPositiveQueriesVectorIndex(session, TTxSettings::SerializableRW(), plainQuery, indexQuery);
            inserted = ExecuteDataQuery(session, "DELETE FROM `/Root/TestTable` WHERE pk = 100;");
            UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
            DoPositiveQueriesVectorIndex(session, TTxSettings::SerializableRW(), plainQuery, indexQuery);

            status = session.ExecuteSchemeQuery("ALTER TABLE `/Root/TestTable` DROP INDEX vector_idx;").ExtractValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(TtlWithVectorIndex) {
        auto kikimr = TKikimrRunner{TKikimrSettings{}.SetWithSampleTables(false)};
        auto db = kikimr.GetQueryClient();

        auto expectSuccess = [&](const std::string& query) {
            auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        expectSuccess(R"(
            CREATE TABLE TestTable (
                Key Uint64,
                Text String,
                Stamp Timestamp,
                INDEX vector_idx GLOBAL USING vector_kmeans_tree ON (Text)
                    WITH (similarity=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2),
                PRIMARY KEY (Key)
            ) WITH (TTL = Interval("PT1H") ON Stamp);
        )");

        expectSuccess(R"(ALTER TABLE TestTable SET (TTL = Interval("PT2H") ON Stamp);)");

        expectSuccess(R"(ALTER TABLE TestTable DROP INDEX vector_idx;)");

        expectSuccess(R"(
            ALTER TABLE TestTable ADD INDEX vector_idx2
                GLOBAL USING vector_kmeans_tree ON (Text)
                    WITH (similarity=cosine, vector_type="uint8", vector_dimension=2, levels=2, clusters=2);
        )");

        expectSuccess(R"(ALTER TABLE TestTable DROP INDEX vector_idx2;)");
    }

    Y_UNIT_TEST_TWIN(RoundingNoEmptyClusters, Partitioned) {
        NSchemeShard::gVectorIndexSeed = 1337;
        NKikimrConfig::TFeatureFlags featureFlags;
        auto serverSettings = TKikimrSettings()
            .SetFeatureFlags(featureFlags);
        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_TRACE);

        auto db = kikimr.GetTableClient();
        auto session = DoOnlyCreateTableForVectorIndex(db, Partitioned ? 0 : F_NON_PARTITIONED);
        {
            const TString query1 = TStringBuilder()
                << "UPSERT INTO `/Root/TestTable` (pk, emb, data) VALUES "
                   "(6,  Untag(Knn::ToBinaryStringFloat([10000000.f, 10000001.f]), \"FloatVector\"), \"6\"),"
                   "(7,  Untag(Knn::ToBinaryStringFloat([10000000.f, 10000000.f]), \"FloatVector\"), \"7\"),"
                   "(8,  Untag(Knn::ToBinaryStringFloat([10000000.f,  9999999.f]), \"FloatVector\"), \"8\"),"
                   "(9,  Untag(Knn::ToBinaryStringFloat([10000000.f, 10000001.f]), \"FloatVector\"), \"9\"),"
                   "(10, Untag(Knn::ToBinaryStringFloat([10000000.f, 10000002.f]), \"FloatVector\"), \"10\"),"
                   "(11, Untag(Knn::ToBinaryStringFloat([10000000.f, 10000002.f]), \"FloatVector\"), \"11\");";
            auto result = session.ExecuteDataQuery(Q_(query1), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            const TString createIndex(Q_(R"(
                ALTER TABLE `/Root/TestTable`
                    ADD INDEX index1
                    GLOBAL USING vector_kmeans_tree
                    ON (emb)
                    WITH (similarity=cosine, vector_type="float", vector_dimension=2, levels=1, clusters=2);
                )"));
            auto result = session.ExecuteSchemeQuery(createIndex).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        {
            const TString query1(Q_(R"(
                SELECT l.* FROM `/Root/TestTable/index1/indexImplLevelTable` AS l
                LEFT JOIN `/Root/TestTable/index1/indexImplPostingTable` AS p ON p.__ydb_parent=l.__ydb_id
                WHERE p.__ydb_parent IS NULL
            )"));
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[]");
        }

        // Everything should collapse into the same cluster.
        {
            const TString query1(Q_(R"(
                SELECT COUNT(*) FROM `/Root/TestTable/index1/indexImplLevelTable`
                UNION ALL
                SELECT COUNT(DISTINCT __ydb_parent) FROM `/Root/TestTable/index1/indexImplPostingTable`
            )"));
            auto result = session.ExecuteDataQuery(query1, TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx())
                .ExtractValueSync();
            UNIT_ASSERT(result.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1u];[1u]]");
        }
    }
}

}
}
