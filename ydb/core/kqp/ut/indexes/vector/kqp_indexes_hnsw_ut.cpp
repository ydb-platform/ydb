#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/datashard_impl.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/string/subst.h>

#include <format>

namespace NKikimr::NKqp {
using namespace NYdb;
using namespace NYdb::NTable;

namespace {
TDataQueryResult ExecuteDataQuery(TSession& session, const TString& query) {
    return session.ExecuteDataQuery(query,
        TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx(),
        TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
}
} // namespace

Y_UNIT_TEST_SUITE(KqpHnswIndexes) {
    Y_UNIT_TEST(HnswMetadataRoundTrip) {
        NKikimrSchemeOp::TIndexDescription index;
        index.SetName("vidx");
        index.SetType(NKikimrSchemeOp::EIndexTypeGlobalHnsw);
        index.SetState(NKikimrSchemeOp::EIndexStateReady);
        index.SetPathOwnerId(42);
        index.SetLocalPathId(99);
        index.SetSchemaVersion(7);
        index.AddKeyColumnNames("embedding");
        index.AddDataColumnNames("payload");
        auto& settings = *index.MutableHnswIndexDescription()->MutableSettings();
        settings.set_levels(1);
        settings.set_clusters(2);
        settings.mutable_settings()->set_metric(Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT);
        settings.mutable_settings()->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        settings.mutable_settings()->set_vector_dimension(2);
        settings.mutable_settings()->set_m(24);
        settings.mutable_settings()->set_ef_construction(100);
        settings.mutable_settings()->set_min_rows(1);
        settings.mutable_settings()->set_delta_rows(5);
        const NYql::TIndexDescription metadata(index);
        const auto& actual = std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(metadata.SpecializedIndexDescription);
        UNIT_ASSERT_VALUES_EQUAL(actual.GetSettings().SerializeAsString(), settings.SerializeAsString());
        NKikimrKqp::TIndexDescriptionProto serialized;
        metadata.ToMessage(&serialized);
        const NYql::TIndexDescription restored(&serialized);
        UNIT_ASSERT(restored.Type == NYql::TIndexDescription::EType::GlobalSyncHnsw);
        UNIT_ASSERT_VALUES_EQUAL(restored.PathOwnerId, 42u);
        UNIT_ASSERT_VALUES_EQUAL(restored.LocalPathId, 99u);
        UNIT_ASSERT_VALUES_EQUAL(restored.SchemaVersion, 7u);
        UNIT_ASSERT(restored.KeyColumns == metadata.KeyColumns);
        UNIT_ASSERT(restored.DataColumns == metadata.DataColumns);
        UNIT_ASSERT_VALUES_EQUAL(std::get<NKikimrKqp::TVectorIndexKmeansTreeDescription>(
            restored.SpecializedIndexDescription).GetSettings().SerializeAsString(), settings.SerializeAsString());
    }

    Y_UNIT_TEST_TWIN(HnswRejectsMOne, OnlineBuild) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        if (OnlineBuild) {
            const auto create = session.ExecuteSchemeQuery(
                "CREATE TABLE `/Root/HnswMOne` (pk Uint64 NOT NULL, emb String, PRIMARY KEY(pk));").ExtractValueSync();
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        }
        const TString definition = "INDEX idx GLOBAL USING hnsw ON (emb) "
            "WITH (distance=euclidean, vector_type=float, vector_dimension=2, clusters=1, levels=1, M=1)";
        const TString query = OnlineBuild
            ? "ALTER TABLE `/Root/HnswMOne` ADD " + definition + ";"
            : "CREATE TABLE `/Root/HnswMOne` (pk Uint64 NOT NULL, emb String, PRIMARY KEY(pk), " + definition + ");";
        const auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), "M=1 was accepted");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "between 2 and 100");
    }

    Y_UNIT_TEST_TWIN(HnswMultipleIndexesMaintainIndependentEmbeddings, EnableVectorSearchActor) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableVectorSearchActor(EnableVectorSearchActor);
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto created = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswMultiple` (
                pk Uint64 NOT NULL, image String, text String, PRIMARY KEY(pk),
                INDEX image_idx GLOBAL USING hnsw ON (image)
                    WITH (distance=cosine, vector_type=float, vector_dimension=2,
                          levels=1, clusters=1, min_rows=1, M=16),
                INDEX text_idx GLOBAL USING hnsw ON (text)
                    WITH (similarity=inner_product, vector_type=float, vector_dimension=2,
                          levels=1, clusters=1, min_rows=1, M=24));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto write = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return ExecuteDataQuery(session, sql); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto check = [&](const TString& index, const TString& score, ui64 expected) {
            const TString posting = "/Root/HnswMultiple/" + index + "/indexImplPostingTable";
            const TString expectedYson = TStringBuilder() << "[[" << expected << "u]]";
            for (ui32 attempt = 0; attempt < 30; ++attempt) {
                const auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(
                    "$q = Knn::ToBinaryStringFloat([1.0f, 0.0f]); SELECT pk FROM `/Root/HnswMultiple` VIEW "
                        + index + " ORDER BY " + score + " LIMIT 1;",
                    TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                    TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), expectedYson);
                ui64 readRows = 0;
                for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                    for (const auto& access : phase.table_access()) {
                        if (access.name() == posting) {
                            readRows += access.reads().rows();
                        }
                    }
                }
                if (readRows == 1) {
                    return;
                }
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_FAIL("HNSW index did not become ready: " << index);
        };
        const TString imageScore = "Knn::CosineDistance(image, $q)";
        const TString textScore = "Knn::InnerProductSimilarity(text, $q) DESC";
        write(R"(
            INSERT INTO `/Root/HnswMultiple` (pk, image, text) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"),
                     Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector")),
                (2u, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"),
                     Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector")),
                (3u, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"),
                     Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )");
        check("image_idx", imageScore, 1);
        check("text_idx", textScore, 2);
        write(R"(
            UPSERT INTO `/Root/HnswMultiple` (pk, image, text) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"),
                     Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
            UPSERT INTO `/Root/HnswMultiple` (pk, image) VALUES
                (2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )");
        check("image_idx", imageScore, 2);
        check("text_idx", textScore, 1);
        write("DELETE FROM `/Root/HnswMultiple` WHERE pk = 1u;");
        check("image_idx", imageScore, 2);
        check("text_idx", textScore, 2);
    }

    Y_UNIT_TEST_TWIN(HnswFullRangeUsesCachedSettings, Parameterized) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        auto scheme = [&](const TString& query) {
            const auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswFullRange` (
                pk Int64 NOT NULL,
                emb String,
                PRIMARY KEY (pk)
            );
        )"));
        const auto write = ExecuteDataQuery(session, Q_(R"(
            UPSERT INTO `/Root/HnswFullRange` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
        )"));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswFullRange`
                ADD INDEX index GLOBAL USING hnsw ON (emb)
                WITH (similarity=inner_product, vector_type="float", vector_dimension=2,
                      levels=1, clusters=2, min_rows=1);
        )"));

        // Like the benchmark, search the posting table directly. Its query
        // requests auto-detected dimensions and omits the graph's tuning.
        const TString target = Parameterized
            ? "DECLARE $q AS List<Float>; $target = Knn::ToBinaryStringFloat($q);"
            : "$target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);";
        const TString query = target + Q_(R"(
            SELECT pk FROM `/Root/HnswFullRange/index/indexImplPostingTable`
            ORDER BY Knn::InnerProductSimilarity(emb, $target) DESC LIMIT 1;
        )");
        auto params = db.GetParamsBuilder();
        if (Parameterized) {
            params.AddParam("$q").BeginList()
                .AddListItem().Float(1.0f)
                .AddListItem().Float(0.0f)
                .EndList().Build();
        }
        const auto values = params.Build();
        const auto settings = TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic);
        ui32 cacheHits = 0;
        const auto deadline = TInstant::Now() + TDuration::Seconds(10);
        while (cacheHits < 2 && TInstant::Now() < deadline) {
            const auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::OnlineRO(
                    TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx(),
                values, settings).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[3]]");
            ui64 rows = 0;
            for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                for (const auto& access : phase.table_access()) {
                    rows += access.reads().rows();
                }
            }
            if (rows == 1) {
                ++cacheHits;
            } else {
                Sleep(TDuration::MilliSeconds(100));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(cacheHits, 2);

        // SnapshotRW takes read locks, so it must retain the exact scan path
        // while preserving its old result across a concurrent write.
        auto snapshot = session.ExecuteDataQuery(query,
            TTxControl::BeginTx(TTxSettings::SnapshotRW()),
            values, settings).ExtractValueSync();
        UNIT_ASSERT_C(snapshot.IsSuccess(), snapshot.GetIssues().ToString());
        const auto tx = snapshot.GetTransaction();
        UNIT_ASSERT(tx);
        auto writer = db.CreateSession().GetValueSync().GetSession();
        const auto update = ExecuteDataQuery(writer, Q_(R"(
            UPSERT INTO `/Root/HnswFullRange` (pk, emb) VALUES
                (3, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"));
        UNIT_ASSERT_C(update.IsSuccess(), update.GetIssues().ToString());
        snapshot = session.ExecuteDataQuery(query, TTxControl::Tx(*tx).CommitTx(),
            values, settings).ExtractValueSync();
        UNIT_ASSERT_C(snapshot.IsSuccess(), snapshot.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(snapshot.GetResultSet(0)), "[[3]]");
        AssertTableReads(snapshot, "/Root/HnswFullRange/index/indexImplPostingTable", 3);
    }

    Y_UNIT_TEST_TWIN(HnswIndexViewSkipsClusterTraversal, EnableVectorSearchActor) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(EnableVectorSearchActor);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)
            .SetUseRealThreads(false)};
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(query).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE `/Root/HnswView` (pk Uint64 NOT NULL, emb String, PRIMARY KEY (pk));");
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, Q_(R"(
            $rows = ListMap(ListFromRange(0ul, 128ul), ($key) -> {
                RETURN AsStruct($key AS pk,
                    Untag(Knn::ToBinaryStringFloat([
                        IF($key < 64ul, -1000.0f, 1000.0f), Unwrap(CAST($key % 64ul AS Float))
                    ]), "FloatVector") AS emb);
            });
            UPSERT INTO `/Root/HnswView` SELECT * FROM AS_TABLE($rows);
        )")); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswView` ADD INDEX vidx GLOBAL USING hnsw ON (emb)
            WITH (distance=euclidean, vector_type="float", vector_dimension=2,
                  levels=1, clusters=2, min_rows=1, M=24, ef_construction=100,
                  delta_rows=5);
        )"));
        const auto description = kikimr.RunCall([&] {
            return session.DescribeTable("/Root/HnswView").ExtractValueSync();
        });
        UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
        const auto indexes = description.GetTableDescription().GetIndexDescriptions();
        UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 1u);
        const auto& index = indexes.front();
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexType(), EIndexType::GlobalHnsw);
        const auto& vectorSettings = std::get<TKMeansTreeSettings>(index.GetIndexSettings()).Settings;
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.MinRows, 1u);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.M, 24u);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.EfConstruction, 100u);
        UNIT_ASSERT_VALUES_EQUAL(vectorSettings.DeltaRows, 5u);
        const auto show = kikimr.RunCall([&] {
            return kikimr.GetQueryClient().ExecuteQuery("SHOW CREATE TABLE `/Root/HnswView`;",
                NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(show.IsSuccess(), show.GetIssues().ToString());
        TResultSetParser createParser(show.GetResultSet(0));
        UNIT_ASSERT(createParser.TryNextRow());
        const TString createText = createParser.ColumnParser(0).GetOptionalUtf8().value_or("");
        UNIT_ASSERT_STRING_CONTAINS(createText, "USING hnsw");
        UNIT_ASSERT_STRING_CONTAINS(createText, "min_rows = 1");
        UNIT_ASSERT_STRING_CONTAINS(createText, "M = 24");
        UNIT_ASSERT_STRING_CONTAINS(createText, "ef_construction = 100");
        UNIT_ASSERT_STRING_CONTAINS(createText, "delta_rows = 5");
        UNIT_ASSERT(!createText.Contains("hnsw_search_candidates"));

        const TString posting = "/Root/HnswView/vidx/indexImplPostingTable";
        ui32 expectedEfSearch = 15;
        ui64 vectorReads = 0;
        TVector<std::pair<ui32, ui32>> observedEfSearch;
        auto observer = runtime->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType) {
                const auto& read = ev->Get<TEvDataShard::TEvRead>()->Record;
                if (read.HasVectorTopK()) {
                    observedEfSearch.emplace_back(read.GetVectorTopK().GetHnswEfSearch(), expectedEfSearch);
                    ++vectorReads;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime->SetObserverFunc(observer); };
        // A query override must reach the shard without changing later defaults.
        for (const bool positive : {false, true, false}) {
            expectedEfSearch = positive ? 50 : 15;
            const ui64 readsBefore = vectorReads;
            const TString query = TStringBuilder()
                << (positive ? "PRAGMA ydb.HNSWEfSearch = \"50\"; " : "")
                << "PRAGMA ydb.KMeansTreeSearchTopSize = \"1\"; "
                << "$q = Knn::ToBinaryStringFloat([" << (positive ? "1000.0f" : "-1000.0f") << ", 32.0f]); "
                << "SELECT pk FROM `/Root/HnswView` VIEW vidx "
                << "ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;";
            bool accelerated = false;
            for (ui32 attempt = 0; attempt < 30; ++attempt) {
                const auto result = kikimr.RunCall([&] {
                    return session.ExecuteDataQuery(query,
                        TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                        TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
                });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), positive ? "[[96u]]" : "[[32u]]");
                ui64 rowsRead = 0;
                for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                    for (const auto& access : phase.table_access()) {
                        UNIT_ASSERT_C(!access.name().EndsWith("/indexImplLevelTable"),
                            "hnsw VIEW must not traverse k-means clusters");
                        if (access.name() == posting) {
                            rowsRead += access.reads().rows();
                        }
                    }
                }
                if (rowsRead == 1) {
                    accelerated = true;
                    break;
                }
                runtime->SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_ASSERT_C(accelerated, "VIEW vidx did not use its partition-local HNSW graph");
            UNIT_ASSERT_GT(vectorReads, readsBefore);
        }
        expectedEfSearch = 75;
        const ui64 readsBefore = vectorReads;
        const auto direct = kikimr.RunCall([&] {
            return session.ExecuteDataQuery(Q_(R"(
                PRAGMA ydb.HNSWEfSearch = "75";
                $q = Knn::ToBinaryStringFloat([1000.0f, 32.0f]);
                SELECT pk FROM `/Root/HnswView/vidx/indexImplPostingTable`
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            )"), TTxControl::BeginTx(TTxSettings::StaleRO()).CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(direct.IsSuccess(), direct.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(direct.GetResultSet(0)), "[[96u]]");
        UNIT_ASSERT_GT(vectorReads, readsBefore);
        for (const auto& [actual, expected] : observedEfSearch) {
            UNIT_ASSERT_VALUES_EQUAL(actual, expected);
        }
    }

    Y_UNIT_TEST_TWIN(HnswAutomaticRoutingSettings, Prefixed) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetEnableRebuildIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(sql).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(R"(
            CREATE TABLE `/Root/HnswAutomatic` (
                pk Int64 NOT NULL, prefix Uint32, emb String, PRIMARY KEY(pk));
        )");
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswAutomatic` (pk, prefix, emb) VALUES
                (1, 1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, 1u, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector")),
                (3, 2u, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(TStringBuilder() << "ALTER TABLE `/Root/HnswAutomatic` ADD INDEX idx GLOBAL USING hnsw ON ("
            << (Prefixed ? "prefix, emb" : "emb") << ") WITH (distance=cosine, vector_type=float, vector_dimension=2, min_rows=1);");
        auto checkSettings = [&](const TString& table) {
            const auto result = kikimr.RunCall([&] { return session.DescribeTable(table).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& proto = NYdb::TProtoAccessor::GetProto(result.GetTableDescription());
            UNIT_ASSERT_VALUES_EQUAL(proto.indexes_size(), 1);
            const auto& settings = proto.indexes(0).global_hnsw_index().vector_settings();
            UNIT_ASSERT_VALUES_EQUAL(settings.levels(), 1);
            UNIT_ASSERT_VALUES_EQUAL(settings.clusters(), 1);
            UNIT_ASSERT(!settings.adaptive_clusters());
        };
        checkSettings("/Root/HnswAutomatic");
        const auto query = kikimr.RunCall([&] { return session.ExecuteDataQuery(TStringBuilder()
            << "$q = Knn::ToBinaryStringFloat([1.0f, 0.0f]); SELECT pk FROM `/Root/HnswAutomatic` VIEW idx "
            << (Prefixed ? "WHERE prefix=1u " : "")
            << "ORDER BY Knn::CosineDistance(emb, $q) LIMIT 1;",
            TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
        UNIT_ASSERT_C(query.IsSuccess(), query.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(query.GetResultSet(0)), "[[1]]");
        scheme("ALTER TABLE `/Root/HnswAutomatic` REBUILD INDEX idx WITH (clusters=1);");
        checkSettings("/Root/HnswAutomatic");
        scheme(R"(
            CREATE TABLE `/Root/HnswAutomaticEmpty` (
                pk Int64 NOT NULL, emb String, PRIMARY KEY(pk),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=cosine, vector_type=float, vector_dimension=2));
        )");
        checkSettings("/Root/HnswAutomaticEmpty");
    }

    Y_UNIT_TEST_TWIN(HnswFeatureFlagCreation, Enabled) {
        NKikimrConfig::TFeatureFlags defaults;
        UNIT_ASSERT(!defaults.GetEnableHnswIndex());
        auto settings = TKikimrSettings();
        if (Enabled) {
            settings.SetEnableHnswIndex(true);
        }
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto check = [&](const auto& status) {
            UNIT_ASSERT_VALUES_EQUAL_C(status.IsSuccess(), Enabled, status.GetIssues().ToString());
            if (!Enabled) {
                UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "EnableHnswIndex");
            }
        };
        check(session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswInlineFlag` (
                id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                INDEX vidx GLOBAL USING hnsw ON (emb)
                    WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2)
            );
        )").ExtractValueSync());
        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswAlterFlag` (id Uint64 NOT NULL, emb String, PRIMARY KEY(id));
            CREATE TABLE `/Root/KmeansFlag` (
                id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                INDEX vidx GLOBAL USING vector_kmeans_tree ON (emb)
                    WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        check(session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswAlterFlag` ADD INDEX vidx GLOBAL USING hnsw ON (emb)
                WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2);
        )").ExtractValueSync());
    }

    Y_UNIT_TEST(HnswRejectsColumnStorage) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetQueryClient();
        const auto execute = [&](const TString& query) {
            return db.ExecuteQuery(query, NQuery::TTxControl::NoTx()).ExtractValueSync();
        };
        const auto checkRejected = [](const auto& result) {
            UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "HNSW indexes require STORE = ROW");
        };

        checkRejected(execute(R"(
            CREATE TABLE `/Root/HnswColumnStorage` (
                id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                INDEX vidx GLOBAL USING hnsw ON (emb)
                    WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2)
            ) WITH (STORE = COLUMN);
        )"));

        const auto created = execute(R"(
            CREATE TABLE `/Root/HnswColumnStorage` (
                id Uint64 NOT NULL, emb String, PRIMARY KEY(id)
            ) WITH (STORE = COLUMN);
        )");
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        checkRejected(execute(R"(
            ALTER TABLE `/Root/HnswColumnStorage` ADD INDEX vidx GLOBAL USING hnsw ON (emb)
                WITH (distance=cosine, vector_type=float, vector_dimension=2, levels=1, clusters=2);
        )"));
    }

    Y_UNIT_TEST(HnswFeatureFlagExistingIndex) {
        NKikimrConfig::TAppConfig config;
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswFlagExisting` (id Uint64 NOT NULL, emb String, PRIMARY KEY(id));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswFlagExisting` (id, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 5.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto added = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswFlagExisting` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (similarity=inner_product, vector_type=float, vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(added.IsSuccess(), added.GetIssues().ToString());
        TString expected = "[[3u]]";
        auto read = [&] {
            const auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
                $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
                SELECT id FROM `/Root/HnswFlagExisting` VIEW idx
                ORDER BY Knn::InnerProductSimilarity(emb, $q) DESC LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), expected);
            return result;
        };
        const TString posting = "/Root/HnswFlagExisting/idx/indexImplPostingTable";
        bool ready = false;
        for (ui32 attempt = 0; attempt < 30; ++attempt) {
            const auto result = read();
            ui64 rowsRead = 0;
            for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                for (const auto& access : phase.table_access()) {
                    if (access.name() == posting) {
                        rowsRead += access.reads().rows();
                    }
                }
            }
            if (rowsRead == 1) {
                ready = true;
                break;
            }
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_C(ready, "HNSW graph did not become ready before disabling the feature");
        NKikimrConfig::TAppConfig update;
        update.MutableFeatureFlags()->SetEnableHnswIndex(false);
        update.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).UpdateRuntimeFlags(update.GetFeatureFlags());
            const auto sender = runtime.AllocateEdgeActor(node);
            for (const auto service : {MakeKqpProxyID(runtime.GetNodeId(node)), MakeKqpCompileServiceID(runtime.GetNodeId(node))}) {
                auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
                *request->Record.MutableConfig() = update;
                runtime.Send(service, sender, request.Release());
                UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender, TDuration::Seconds(10)));
            }
        }
        const auto sender = runtime.AllocateEdgeActor();
        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *request->Record.MutableConfig() = update;
        runtime.SendToPipe(Tests::SchemeRoot, sender, request.Release());
        UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender, TDuration::Seconds(10)));
        AssertTableReads(read(), posting, 3);
        const auto writeDisabled = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswFlagExisting` (id, emb) VALUES
                (4, Untag(Knn::ToBinaryStringFloat([4.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(writeDisabled.IsSuccess(), writeDisabled.GetIssues().ToString());
        expected = "[[4u]]";
        AssertTableReads(read(), posting, 4);
        const auto rebuild = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/HnswFlagExisting` REBUILD INDEX idx;").ExtractValueSync(); });
        UNIT_ASSERT_C(!rebuild.IsSuccess(), "HNSW rebuild was accepted with the feature disabled");
        UNIT_ASSERT_STRING_CONTAINS(rebuild.GetIssues().ToString(), "EnableHnswIndex");
        AssertTableReads(read(), posting, 4);
        const auto drop = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(
            "ALTER TABLE `/Root/HnswFlagExisting` DROP INDEX idx;").ExtractValueSync(); });
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());
    }

    Y_UNIT_TEST(HnswEfSearchPragmaValidation) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        for (const TString& value : {"0", "1001", "-1", "invalid"}) {
            const auto result = session.ExplainDataQuery(
                "PRAGMA ydb.HNSWEfSearch = \"" + value + "\"; SELECT 1;").ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), value);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "HNSWEfSearch");
        }
        for (const TString& value : {"1", "15", "1000"}) {
            const auto result = session.ExplainDataQuery(
                "PRAGMA ydb.HNSWEfSearch = \"" + value + "\"; SELECT 1;").ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(HnswCacheTracksLeaderWrites) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto execute = [&](const TString& query) {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        auto scheme = [&](const TString& query) {
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswWrites` (
                pk Int64 NOT NULL,
                emb String,
                PRIMARY KEY (pk)
            );
        )"));
        execute(Q_(R"(
            UPSERT INTO `/Root/HnswWrites` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([0.0f, -1.0f]), "FloatVector"));
        )"));
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswWrites`
                ADD INDEX index
                GLOBAL USING hnsw
                ON (emb)
                WITH (similarity=cosine, vector_type="float", vector_dimension=2,
                      levels=1, clusters=2, min_rows=1);
        )"));

        const TString search(Q_(R"(
            $target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswWrites` VIEW index
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 1;
        )"));
        auto nearest = [&] {
            auto result = session.ExecuteDataQuery(search,
                TTxControl::BeginTx(TTxSettings::OnlineRO(
                    TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return NYdb::FormatResultSetYson(result.GetResultSet(0));
        };

        // Exercise the eagerly-built graph before updating it through normal
        // DataShard writes.
        nearest();
        nearest();

        execute(Q_(R"(
            UPSERT INTO `/Root/HnswWrites` (pk, emb) VALUES
                (4, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"));
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[4]]");

        execute(Q_(R"(
            UPSERT INTO `/Root/HnswWrites` (pk, emb) VALUES
                (4, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"));
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[2]]");

        execute(Q_(R"(DELETE FROM `/Root/HnswWrites` WHERE pk = 2;)"));
        UNIT_ASSERT_UNEQUAL(nearest(), "[[2]]");

        execute(Q_(R"(
            UPSERT INTO `/Root/HnswWrites` (pk, emb) VALUES
                (1, NULL),
                (3, "malformed");
        )"));
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[4]]");
    }

    Y_UNIT_TEST_TWIN(HnswMvccPendingCommitAndRollback, Commit) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto reader = db.CreateSession().GetValueSync().GetSession();
        auto writer = db.CreateSession().GetValueSync().GetSession();
        auto scheme = [&](const TString& query) {
            auto result = reader.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswPending` (pk Int64 NOT NULL, emb String, PRIMARY KEY (pk));
        )"));
        auto initial = reader.ExecuteDataQuery(Q_(R"(
            UPSERT INTO `/Root/HnswPending` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(initial.IsSuccess(), initial.GetIssues().ToString());
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswPending` ADD INDEX index GLOBAL USING hnsw ON (emb)
                WITH (similarity=cosine, vector_type="float", vector_dimension=2,
                    levels=1, clusters=2, min_rows=1,
                    delta_rows=1000);
        )"));
        const TString search(Q_(R"(
            $target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswPending` VIEW index
                ORDER BY Knn::CosineDistance(emb, $target) LIMIT 1;
        )"));
        auto nearest = [&] {
            auto result = reader.ExecuteDataQuery(search,
                TTxControl::BeginTx(TTxSettings::OnlineRO(
                    TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return NYdb::FormatResultSetYson(result.GetResultSet(0));
        };
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[1]]");
        auto pending = writer.ExecuteDataQuery(Q_(R"(
            UPSERT INTO `/Root/HnswPending` (pk, emb) VALUES
                (3, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"), TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
        UNIT_ASSERT_C(pending.IsSuccess(), pending.GetIssues().ToString());
        auto tx = pending.GetTransaction();
        UNIT_ASSERT(tx);
        UNIT_ASSERT_VALUES_EQUAL(nearest(), "[[1]]");
        // Own writes use the transaction-aware table path until ANN conflict
        // observation supports this context.
        auto own = writer.ExecuteDataQuery(search, TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(own.IsSuccess(), own.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(own.GetResultSet(0)), "[[3]]");
        if (Commit) {
            const auto result = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        } else {
            const auto result = tx->Rollback().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        UNIT_ASSERT_VALUES_EQUAL(nearest(), Commit ? "[[3]]" : "[[1]]");
    }

    Y_UNIT_TEST(HnswSnapshotConsistencyAcrossWrites) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto snapshotSession = db.CreateSession().GetValueSync().GetSession();
        auto headSession = db.CreateSession().GetValueSync().GetSession();

        auto scheme = [&](const TString& query) {
            auto result = headSession.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto head = [&](const TString& query) {
            auto result = headSession.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };

        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswMvcc` (
                pk Int64 NOT NULL,
                emb String,
                PRIMARY KEY (pk)
            );
        )"));
        head(Q_(R"(
            UPSERT INTO `/Root/HnswMvcc` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"));
        scheme(Q_(R"(
            ALTER TABLE `/Root/HnswMvcc`
                ADD INDEX index
                GLOBAL USING hnsw
                ON (emb)
                WITH (similarity=cosine, vector_type="float", vector_dimension=2,
                      levels=1, clusters=2, min_rows=1);
        )"));

        const TString search(Q_(R"(
            $target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswMvcc` VIEW index
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 1;
        )"));
        auto oldResult = snapshotSession.ExecuteDataQuery(search,
            TTxControl::BeginTx(TTxSettings::SnapshotRW())).ExtractValueSync();
        UNIT_ASSERT_C(oldResult.IsSuccess(), oldResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(oldResult.GetResultSet(0)), "[[1]]");
        auto snapshot = oldResult.GetTransaction();
        UNIT_ASSERT(snapshot);

        head(Q_(R"(
            UPSERT INTO `/Root/HnswMvcc` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"));
        auto headResult = headSession.ExecuteDataQuery(search,
            TTxControl::BeginTx(TTxSettings::OnlineRO(
                TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(headResult.IsSuccess(), headResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(headResult.GetResultSet(0)), "[[2]]");

        oldResult = snapshotSession.ExecuteDataQuery(search,
            TTxControl::Tx(*snapshot).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(oldResult.IsSuccess(), oldResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(oldResult.GetResultSet(0)), "[[1]]");
    }

    void TestHnswFallback(ui64 cacheBytes, ui64 minRows) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(cacheBytes);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(cacheBytes);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto scheme = [&](const TString& query) {
            auto result = session.ExecuteSchemeQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto execute = [&](const TString& query) {
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };

        scheme(Q_(R"(
            CREATE TABLE `/Root/HnswFallback` (
                pk Int64 NOT NULL,
                emb String,
                PRIMARY KEY (pk)
            );
        )"));
        execute(Q_(R"(
            UPSERT INTO `/Root/HnswFallback` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([-1.0f, 0.0f]), "FloatVector"));
        )"));
        scheme(Q1_(std::format(R"(
            ALTER TABLE `/Root/HnswFallback`
                ADD INDEX index
                GLOBAL USING hnsw
                ON (emb)
                WITH (similarity=cosine, vector_type="float", vector_dimension=2,
                      levels=1, clusters=2, min_rows={});
        )", minRows)));

        const TString search(Q_(R"(
            $target = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswFallback` VIEW index
            ORDER BY Knn::CosineDistance(emb, $target)
            LIMIT 1;
        )"));
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            auto result = session.ExecuteDataQuery(search,
                TTxControl::BeginTx(TTxSettings::OnlineRO(
                    TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1]]");
        }
    }

    Y_UNIT_TEST(HnswFallbackBelowMinRows) {
        TestHnswFallback(64_MB, 3);
    }

    Y_UNIT_TEST(HnswFallbackWithCacheDisabled) {
        TestHnswFallback(0, 1);
    }

    Y_UNIT_TEST(HnswFallbackWithInsufficientMemory) {
        TestHnswFallback(1, 1);
    }

    Y_UNIT_TEST_TWIN(HnswEmptyIndexCreatesSingleCluster, Inline) {
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableAccessToIndexImplTables(true);
        flags.SetEnableHnswIndex(true);
        TKikimrRunner kikimr{TKikimrSettings().SetFeatureFlags(flags)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto scheme = [&](const TString& sql) {
            const auto result = session.ExecuteSchemeQuery(sql).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        if (Inline) {
            scheme(R"(
                CREATE TABLE EmptyHnsw (
                    id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                    INDEX idx GLOBAL USING hnsw ON (emb)
                        WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4)
                );
            )");
        } else {
            scheme("CREATE TABLE EmptyHnsw (id Uint64 NOT NULL, emb String, PRIMARY KEY(id));");
            scheme(R"(
                ALTER TABLE EmptyHnsw ADD INDEX idx GLOBAL USING hnsw ON (emb)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4);
            )");
        }

        const auto empty = ExecuteDataQuery(session, R"(
            SELECT __ydb_parent, __ydb_id FROM `/Root/EmptyHnsw/idx/indexImplLevelTable`;
            SELECT COUNT(*) FROM `/Root/EmptyHnsw/idx/indexImplPostingTable`;
        )");
        UNIT_ASSERT_C(empty.IsSuccess(), empty.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(empty.GetResultSet(0)), "[[0u;9223372036854775809u]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(empty.GetResultSet(1)), "[[0u]]");

        const auto inserted = ExecuteDataQuery(session, R"(
            UPSERT INTO EmptyHnsw (id, emb) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )");
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
        const auto found = ExecuteDataQuery(session, R"(
            SELECT __ydb_parent, id FROM `/Root/EmptyHnsw/idx/indexImplPostingTable`;
            SELECT id FROM EmptyHnsw VIEW idx
                ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) LIMIT 1;
        )");
        UNIT_ASSERT_C(found.IsSuccess(), found.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(found.GetResultSet(0)), "[[9223372036854775809u;1u]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(found.GetResultSet(1)), "[[1u]]");
    }

    Y_UNIT_TEST(HnswLegacyInlineIndexRoutesWithoutCentroid) {
        NKikimrConfig::TFeatureFlags flags;
        flags.SetEnableAccessToIndexImplTables(true);
        flags.SetEnableHnswIndex(true);
        TKikimrRunner kikimr{TKikimrSettings().SetFeatureFlags(flags).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto session = kikimr.RunCall([&] {
            return kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        });

        // Reproduce the SchemeShard request emitted before inline centroid seeding.
        bool seedOmitted = false;
        const auto observer = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }
            NKikimrTxDataShard::TFlatSchemeTransaction schemeTx;
            if (schemeTx.ParseFromString(record.GetTxBody()) && schemeTx.HasInitialHnswCentroid()) {
                schemeTx.ClearInitialHnswCentroid();
                record.SetTxBody(schemeTx.SerializeAsString());
                seedOmitted = true;
            }
        });
        const auto created = kikimr.RunCall([&] {
            return session.ExecuteSchemeQuery(R"(
                CREATE TABLE LegacyHnsw (
                    id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                    INDEX idx GLOBAL USING hnsw ON (emb)
                        WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4)
                );
            )").ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        UNIT_ASSERT(seedOmitted);

        const auto result = kikimr.RunCall([&] {
            return ExecuteDataQuery(session, R"(
                SELECT COUNT(*) FROM `/Root/LegacyHnsw/idx/indexImplLevelTable`;
                UPSERT INTO LegacyHnsw (id, emb) VALUES
                    (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                    (2u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector")),
                    (3u, ""),
                    (4u, NULL);
                DELETE FROM LegacyHnsw WHERE id = 1u;
                SELECT __ydb_parent, id FROM `/Root/LegacyHnsw/idx/indexImplPostingTable`;
            )");
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[0u]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(1)), "[[9223372036854775809u;2u]]");
    }

    Y_UNIT_TEST_TWIN(HnswInlineIndexMaintainsEmbeddings, Covered) {
        NKikimrConfig::TAppConfig config;
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswInlineDml` (
                pk Int64 NOT NULL, emb String, payload String, PRIMARY KEY(pk),
                INDEX idx GLOBAL USING hnsw ON (emb) )" << (Covered ? "COVER (payload) " : "") << R"(
                WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                    levels=1, clusters=1, min_rows=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto write = [&](const TString& sql) {
            const auto result = ExecuteDataQuery(session, sql);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto check = [&](i64 key, const TString& payload) {
            const auto result = session.ExecuteDataQuery(R"(
                $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
                SELECT pk, payload FROM `/Root/HnswInlineDml` VIEW idx
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            TResultSetParser rows(result.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("pk").GetInt64(), key);
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("payload").GetOptionalString().value(), payload);
            UNIT_ASSERT(!rows.TryNextRow());
        };
        write(R"(
            INSERT INTO `/Root/HnswInlineDml` (pk, emb, payload) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "one"),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"), "two")
            RETURNING pk;
        )");
        check(1, "one");
        write(R"(
            UPDATE `/Root/HnswInlineDml` SET emb=Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector")
            WHERE pk=1;
            UPDATE `/Root/HnswInlineDml` SET payload="updated" WHERE pk=2;
        )");
        check(2, "updated");
        write(R"(
            REPLACE INTO `/Root/HnswInlineDml` (pk, emb, payload) VALUES
                (2, Untag(Knn::ToBinaryStringFloat([9.0f, 0.0f]), "FloatVector"), "replaced");
        )");
        check(1, "one");
        write(R"(
            UPSERT INTO `/Root/HnswInlineDml` (pk, emb, payload) VALUES
                (3, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "three");
        )");
        check(3, "three");
        write("DELETE FROM `/Root/HnswInlineDml` WHERE pk=3;");
        check(1, "one");
        write("UPDATE `/Root/HnswInlineDml` SET emb=NULL WHERE pk=1;");
        check(2, "replaced");
    }

    Y_UNIT_TEST_QUAD(HnswFilteredSearchAppliesLimitAfterWhere, EnableVectorSearchActor, CacheEnabled) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableVectorSearchActor(EnableVectorSearchActor);
        config.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(CacheEnabled ? 64_MB : 0);
        config.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(CacheEnabled ? 64_MB : 0);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto created = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswFiltered` (
                id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id),
                INDEX plain GLOBAL USING hnsw ON (emb)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, min_rows=1),
                INDEX covered GLOBAL USING hnsw ON (emb) COVER (active)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, min_rows=1));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto written = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswFiltered` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.5f, 0.0f]), "FloatVector"), false),
                (2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), true),
                (3u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"), true),
                (4u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), NULL);
        )"); });
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        for (const TString index : {"plain", "covered"}) {
            const auto posting = Navigate(runtime, runtime.AllocateEdgeActor(),
                "/Root/HnswFiltered/" + index + "/indexImplPostingTable",
                NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown)->ResultSet.at(0).TableId.PathId.LocalPathId;
            ui32 postingReads = 0;
            bool expectPushdown = true;
            auto observer = runtime.AddObserver<TEvDataShard::TEvRead>([&](auto& ev) {
                const auto& read = ev->Get()->Record;
                if (read.GetTableId().GetTableId() == posting) {
                    ++postingReads;
                    UNIT_ASSERT_VALUES_EQUAL(read.HasVectorTopK(), expectPushdown);
                }
            });
            auto read = [&](const TString& projection, const TString& predicate, ui32 limit, bool alias = false) {
                const TString query = TStringBuilder() << "$q = Knn::ToBinaryStringFloat([0.0f, 0.0f]); SELECT "
                    << projection << " FROM `/Root/HnswFiltered` VIEW " << index
                    << (predicate.empty() ? "" : TString(" WHERE ") + predicate)
                    << " ORDER BY " << (alias ? "distance" : "Knn::EuclideanDistance(emb, $q)")
                    << " LIMIT " << limit << ";";
                auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(query,
                    TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                    TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                return result;
            };
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "", 1).GetResultSet(0)), "[[4u]]");
            UNIT_ASSERT(postingReads > 0);
            if (CacheEnabled) {
                bool ready = false;
                for (ui32 attempt = 0; attempt < 30; ++attempt) {
                    const auto result = read("id", "", 1);
                    ui64 rows = 0;
                    for (const auto& phase : NYdb::TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
                        for (const auto& access : phase.table_access()) {
                            if (access.name().EndsWith("/indexImplPostingTable")) {
                                rows += access.reads().rows();
                            }
                        }
                    }
                    if (rows == 1) {
                        ready = true;
                        break;
                    }
                    runtime.SimulateSleep(TDuration::Seconds(1));
                }
                UNIT_ASSERT_C(ready, "HNSW graph did not become ready for " << index);
            }
            expectPushdown = false;
            postingReads = 0;
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "active", 1).GetResultSet(0)), "[[2u]]");
            UNIT_ASSERT(postingReads > 0);
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "active", 3).GetResultSet(0)), "[[2u];[3u]]");
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "active AND id > 10u", 1).GetResultSet(0)), "[]");
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read("id", "active", 0).GetResultSet(0)), "[]");
            const auto projected = read("id, Knn::EuclideanDistance(emb, $q) AS distance", "active AND id >= 2u", 1, true);
            TResultSetParser parser(projected.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("id").GetUint64(), 2u);
            UNIT_ASSERT(!parser.TryNextRow());
        }
    }

    Y_UNIT_TEST_TWIN(HnswFilteredSearchDeduplicatesOverlappingPostings, Covered) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswOverlapFiltered` (id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id));
        )").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto written = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswOverlapFiltered` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), false),
                (2u, Untag(Knn::ToBinaryStringFloat([10.0f, 0.0f]), "FloatVector"), true),
                (3u, Untag(Knn::ToBinaryStringFloat([100.0f, 0.0f]), "FloatVector"), true);
        )");
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        result = session.ExecuteSchemeQuery(TStringBuilder()
            << "ALTER TABLE `/Root/HnswOverlapFiltered` ADD INDEX idx GLOBAL USING hnsw ON (emb) "
            << (Covered ? "COVER (active) " : "")
            << "WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2, overlap_clusters=2);").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto count = ExecuteDataQuery(session,
            "SELECT COUNT(*) AS n FROM `/Root/HnswOverlapFiltered/idx/indexImplPostingTable`;");
        UNIT_ASSERT_C(count.IsSuccess(), count.GetIssues().ToString());
        TResultSetParser counts(count.GetResultSet(0));
        UNIT_ASSERT(counts.TryNextRow());
        UNIT_ASSERT_GT(counts.ColumnParser("n").GetUint64(), 3u);
        const auto read = ExecuteDataQuery(session, R"(
            $q = Knn::ToBinaryStringFloat([0.0f, 0.0f]);
            SELECT id FROM `/Root/HnswOverlapFiltered` VIEW idx WHERE active
            ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 3;
        )");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read.GetResultSet(0)), "[[2u];[3u]]");
    }

    Y_UNIT_TEST_QUAD(HnswFilteredSearchKeepsFrozenEmbedding, Covered, Overlap) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswFrozenFilter` (id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswFrozenFilter` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), true),
                (2u, Untag(Knn::ToBinaryStringFloat([10.0f, 0.0f]), "FloatVector"), true);
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        created = session.ExecuteSchemeQuery(TStringBuilder()
            << "ALTER TABLE `/Root/HnswFrozenFilter` ADD INDEX idx GLOBAL USING hnsw ON (emb) "
            << (Covered ? "COVER (active) " : "")
            << "WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters="
            << (Overlap ? 2 : 1) << ", overlap_clusters=" << (Overlap ? 2 : 1) << ", autoupdate=false);").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        write = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswFrozenFilter` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([20.0f, 0.0f]), "FloatVector"), true),
                (3u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), true);
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto read = ExecuteDataQuery(session, R"(
            $q = Knn::ToBinaryStringFloat([0.0f, 0.0f]);
            SELECT id FROM `/Root/HnswFrozenFilter` VIEW idx WHERE active
            ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            SELECT id FROM `/Root/HnswFrozenFilter` VIEW idx WHERE active
            ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 3;
            SELECT id, Knn::EuclideanDistance(emb, $q) AS distance
            FROM `/Root/HnswFrozenFilter` VIEW idx WHERE active ORDER BY distance LIMIT 1;
        )");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), "[[1u]]");
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(1)), "[[1u];[2u]]");
        TResultSetParser rows(read.GetResultSet(2));
        UNIT_ASSERT(rows.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("id").GetUint64(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("distance").GetOptionalFloat().value(), 0.0f);
        UNIT_ASSERT(!rows.TryNextRow());
    }

    Y_UNIT_TEST(HnswHybridRankPreservesNullableKey) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetQueryClient();
        const auto ddl = db.ExecuteQuery(R"(
            CREATE TABLE HybridNullable (
                id Uint64, a String, b String, PRIMARY KEY(id),
                INDEX idx_a GLOBAL USING hnsw ON (a)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1),
                INDEX idx_b GLOBAL USING hnsw ON (b)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1)
            );
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        const auto write = db.ExecuteQuery(R"(
            $near = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
            $far = Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector");
            UPSERT INTO HybridNullable (id, a, b) VALUES (NULL, $near, $near), (1u, $far, $far);
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto result = db.ExecuteQuery(R"(
            $near = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
            SELECT id FROM HybridNullable
            ORDER BY HybridRank(
                Knn::EuclideanDistance(a, $near),
                Knn::EuclideanDistance(b, $near),
                ($ranks) -> {
                    RETURN 1.0 / (60 + COALESCE($ranks[0], 100000)) +
                           1.0 / (60 + COALESCE($ranks[1], 100000));
                } AS RankLambda)
            LIMIT 1;
        )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[#]]");
    }

    Y_UNIT_TEST(HnswChecksProjectedEmbeddingAndMappedTarget) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto ddl = session.ExecuteSchemeQuery(R"(
            CREATE TABLE Projected (
                id Uint64 NOT NULL, emb String NOT NULL, other_emb String NOT NULL, tag String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb) COVER (other_emb, tag)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            $near = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
            $far = Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector");
            $near3 = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f, 0.0f]), "FloatVector");
            $far3 = Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f, 0.0f]), "FloatVector");
            UPSERT INTO Projected (id, emb, other_emb, tag)
                VALUES (1u, $near, $far3, "present"), (2u, $far, $near3, NULL);
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto projected = ExecuteDataQuery(session, R"(
            SELECT id FROM (SELECT id, other_emb AS emb FROM Projected VIEW idx)
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f, 0.0f])) LIMIT 1;
        )");
        UNIT_ASSERT_C(projected.IsSuccess(), projected.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(projected.GetResultSet(0)), "[[2u]]");

        const auto guarded = ExecuteDataQuery(session, R"(
            $target = Knn::ToBinaryStringFloat([0.0f, 0.0f]);
            $score = ($embedding, $present) -> {
                RETURN YQL::FlatMap($present, ($tag) -> { RETURN Knn::EuclideanDistance($embedding, $target); });
            };
            SELECT id FROM Projected VIEW idx
            ORDER BY $score(emb, tag) LIMIT 1;
        )");
        UNIT_ASSERT_C(guarded.IsSuccess(), guarded.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(guarded.GetResultSet(0)), "[[2u]]");

        auto params = kikimr.GetTableClient().GetParamsBuilder();
        params.AddParam("$coords").BeginOptional().BeginList()
            .AddListItem().Float(0.0f).AddListItem().Float(0.0f).EndList().EndOptional().Build();
        const auto queryParams = params.Build();
        const auto mapped = session.ExecuteDataQuery(R"(
            DECLARE $coords AS List<Float>?;
            SELECT id FROM Projected VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat($coords)) LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), queryParams).ExtractValueSync();
        UNIT_ASSERT_C(mapped.IsSuccess(), mapped.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(mapped.GetResultSet(0)), "[[1u]]");

        const auto filtered = session.ExecuteDataQuery(R"(
            DECLARE $coords AS List<Float>?;
            SELECT id FROM Projected VIEW idx WHERE tag IS NOT NULL
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat($coords)) LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), queryParams).ExtractValueSync();
        UNIT_ASSERT_C(filtered.IsSuccess(), filtered.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(filtered.GetResultSet(0)), "[[1u]]");
    }

    Y_UNIT_TEST(HnswTopKAfterFlatten) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto ddl = session.ExecuteSchemeQuery(R"(
            CREATE TABLE Flattened (
                id Uint64 NOT NULL, emb String NOT NULL, payload String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb) COVER (payload)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            INSERT INTO Flattened (id, emb, payload) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), NULL),
                (2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "kept");
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto result = ExecuteDataQuery(session, R"(
            SELECT id FROM Flattened VIEW idx FLATTEN LIST BY (IF(payload IS NULL, ListCreate(Uint64), AsList(id)) AS item)
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f])) LIMIT 1;
        )");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[[2u]]");
    }

    Y_UNIT_TEST(HnswFrozenSearchSkipsDeletedWinners) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto ddl = session.ExecuteSchemeQuery(R"(
            CREATE TABLE Frozen (id Uint64 NOT NULL, emb String, payload String, PRIMARY KEY(id));
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO Frozen (id, emb, payload) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), "deleted"),
                (2u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), "kept");
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        ddl = session.ExecuteSchemeQuery(R"(
            ALTER TABLE Frozen ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, autoupdate=false);
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        write = ExecuteDataQuery(session, "DELETE FROM Frozen WHERE id = 1u;");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto read = ExecuteDataQuery(session, R"(
            PRAGMA ydb.EnableOrderPreservingLookupJoin = "true";
            SELECT id, payload FROM Frozen VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f])) LIMIT 1;
        )");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), R"([[2u;["kept"]]])");
        const auto partitions = ExecuteDataQuery(session, R"(
            PRAGMA kikimr.EnableSystemColumns = "true";
            SELECT _yql_partition_id FROM Frozen VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, Knn::ToBinaryStringFloat([0.0f, 0.0f])) LIMIT 1;
            SELECT _yql_partition_id FROM Frozen WHERE id = 2u;
        )");
        UNIT_ASSERT_C(partitions.IsSuccess(), partitions.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(partitions.GetResultSet(0)),
            FormatResultSetYson(partitions.GetResultSet(1)));
    }

    Y_UNIT_TEST_TWIN(HnswFilteredSearchKeepsNullableKeysAndCoveredValues, Frozen) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto schema = [&](const TString& sql) {
            const auto result = session.ExecuteSchemeQuery(sql).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        schema(R"(
            CREATE TABLE `/Root/HnswNullableFilter` (
                id Uint64, emb String, active Bool, note String, PRIMARY KEY(id));
        )");
        auto written = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswNullableFilter` (id, emb, active, note) VALUES
                (NULL, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), true, "old"),
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"), true, "other");
        )");
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        schema(TStringBuilder() << R"(
            ALTER TABLE `/Root/HnswNullableFilter` ADD INDEX idx GLOBAL USING hnsw ON (emb) COVER (active)
            WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, autoupdate=)"
            << (Frozen ? "false" : "true") << ");");
        if (Frozen) {
            written = ExecuteDataQuery(session, R"(
                UPDATE `/Root/HnswNullableFilter` SET active=false, emb=NULL, note="updated" WHERE id IS NULL;
            )");
            UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        }
        for (const TString projection : {"id", "id, note"}) {
            const auto read = ExecuteDataQuery(session, TStringBuilder()
                << "$q = Knn::ToBinaryStringFloat([0.0f, 0.0f]); SELECT " << projection
                << " FROM `/Root/HnswNullableFilter` VIEW idx WHERE active"
                << " ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            TResultSetParser rows(read.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT(!rows.ColumnParser("id").GetOptionalUint64());
            if (projection == "id, note") {
                UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("note").GetOptionalString().value(), Frozen ? "updated" : "old");
            }
            if (projection == "id, note" && !Frozen) {
                UNIT_ASSERT(read.GetStats());
                ui64 mainRows = 0;
                for (const auto& phase : NYdb::TProtoAccessor::GetProto(*read.GetStats()).query_phases()) {
                    for (const auto& access : phase.table_access()) {
                        if (access.name() == "/Root/HnswNullableFilter") {
                            mainRows += access.reads().rows();
                        }
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(mainRows, 1u);
            }
            UNIT_ASSERT(!rows.TryNextRow());
        }
        if (Frozen) {
            const auto unfiltered = ExecuteDataQuery(session, R"(
                $q = Knn::ToBinaryStringFloat([0.0f, 0.0f]);
                SELECT active, note FROM `/Root/HnswNullableFilter` VIEW idx
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            )");
            UNIT_ASSERT_C(unfiltered.IsSuccess(), unfiltered.GetIssues().ToString());
            TResultSetParser rows(unfiltered.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("active").GetOptionalBool().value(), true);
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("note").GetOptionalString().value(), "updated");
            UNIT_ASSERT(!rows.TryNextRow());
        }
    }

    Y_UNIT_TEST(HnswFilteredSearchSupportsRowDependentTarget) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswRowTarget` (
                id Uint64 NOT NULL, emb String NOT NULL, other_emb String NOT NULL, active Bool, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto result = ExecuteDataQuery(session, R"(
            $zero = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
            $one = Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector");
            UPSERT INTO `/Root/HnswRowTarget` (id, emb, other_emb, active) VALUES
                (1u, $zero, $one, true), (2u, $one, $one, true);
        )");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        for (const TString where : {"", " WHERE active"}) {
            const auto read = ExecuteDataQuery(session, TStringBuilder()
                << "SELECT id FROM `/Root/HnswRowTarget` VIEW idx" << where
                << " ORDER BY Knn::EuclideanDistance(emb, other_emb) LIMIT 1;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), "[[2u]]");
        }
    }

    Y_UNIT_TEST(HnswSearchRanksEmbeddingAgainstItself) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto ddl = session.ExecuteSchemeQuery(R"(
            CREATE TABLE SelfRank (
                id Uint64 NOT NULL, emb String NOT NULL, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (similarity=inner_product, vector_type=float, vector_dimension=2, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO SelfRank (id, emb) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"));
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto read = ExecuteDataQuery(session, R"(
            SELECT id FROM SelfRank VIEW idx ORDER BY Knn::InnerProductSimilarity(emb, emb) DESC LIMIT 1;
        )");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(read.GetResultSet(0)), "[[2u]]");
    }

    Y_UNIT_TEST_QUAD(HnswFilteredSearchValidatesTarget, Covered, Parameterized) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswFilteredTarget` (id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb) )" << (Covered ? "COVER (active) " : "") << R"(
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto written = ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswFilteredTarget` (id, emb, active) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector"), true);
        )");
        UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
        auto read = [&](ui32 dimensions, const TString& predicate, ui32 limit = 1) {
            TString query = Parameterized ? "DECLARE $coordinates AS List<Float>; " : "";
            query += "$q = Knn::ToBinaryStringFloat(";
            if (Parameterized) {
                query += "$coordinates";
            } else {
                query += "[0.0f";
                for (ui32 i = 1; i < dimensions; ++i) {
                    query += ", 0.0f";
                }
                query += "]";
            }
            query += TStringBuilder() << "); SELECT id FROM `/Root/HnswFilteredTarget` VIEW idx WHERE "
                << predicate << " ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT " << limit << ";";
            auto params = db.GetParamsBuilder();
            if (Parameterized) {
                auto& list = params.AddParam("$coordinates").BeginList();
                for (ui32 i = 0; i < dimensions; ++i) {
                    list.AddListItem().Float(0.0f);
                }
                list.EndList().Build();
            }
            return session.ExecuteDataQuery(query, TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
                params.Build()).ExtractValueSync();
        };
        auto valid = read(2, "active");
        UNIT_ASSERT_C(valid.IsSuccess(), valid.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(valid.GetResultSet(0)), "[[1u]]");
        for (const ui32 dimensions : {1u, 3u}) {
            for (const TString predicate : {"active", "active AND id > 10u"}) {
                const auto invalid = read(dimensions, predicate);
                UNIT_ASSERT_VALUES_EQUAL_C(invalid.GetStatus(), EStatus::BAD_REQUEST,
                    "dimensions=" << dimensions << ", predicate=" << predicate << ": " << invalid.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Target vector has invalid format");
            }
        }
        const auto zero = read(3, "active", 0);
        UNIT_ASSERT_C(zero.IsSuccess(), zero.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(zero.GetResultSet(0)), "[]");
        auto emptyTargetParams = db.GetParamsBuilder();
        emptyTargetParams.AddParam("$target").OptionalString(std::string{}).Build();
        auto nullTargetParams = db.GetParamsBuilder();
        nullTargetParams.AddParam("$target").EmptyOptional(EPrimitiveType::String).Build();
        for (const auto& params : {nullTargetParams.Build(), emptyTargetParams.Build()}) {
            const auto result = session.ExecuteDataQuery(R"(
                DECLARE $target AS String?;
                SELECT id FROM `/Root/HnswFilteredTarget` VIEW idx WHERE active
                ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), params,
                TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), "[]");
            UNIT_ASSERT(result.GetStats());
            const auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
            for (const auto& phase : stats.query_phases()) {
                for (const auto& access : phase.table_access()) {
                    UNIT_ASSERT_VALUES_EQUAL_C(access.reads().rows(), 0, access.name());
                }
            }
        }
        for (const TString& target : {TString("\x01\x00\x02", 3), TString("invalid")}) {
            const auto params = db.GetParamsBuilder().AddParam("$target").String(target).Build().Build();
            const auto invalid = session.ExecuteDataQuery(R"(
                DECLARE $target AS String;
                SELECT id FROM `/Root/HnswFilteredTarget` VIEW idx WHERE active
                ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), params).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(invalid.GetStatus(), EStatus::BAD_REQUEST, invalid.GetIssues().ToString());
        }
        const auto unfilteredInvalid = ExecuteDataQuery(session, R"(
            SELECT id FROM `/Root/HnswFilteredTarget` VIEW idx
            ORDER BY Knn::EuclideanDistance(emb, "invalid") LIMIT 1;
        )");
        UNIT_ASSERT_VALUES_EQUAL_C(unfilteredInvalid.GetStatus(), EStatus::BAD_REQUEST,
            unfilteredInvalid.GetIssues().ToString());
        const auto deleted = ExecuteDataQuery(session, "DELETE FROM `/Root/HnswFilteredTarget`;");
        UNIT_ASSERT_C(deleted.IsSuccess(), deleted.GetIssues().ToString());
        const auto emptyInvalid = read(3, "active");
        UNIT_ASSERT_VALUES_EQUAL_C(emptyInvalid.GetStatus(), EStatus::BAD_REQUEST, emptyInvalid.GetIssues().ToString());
    }

    Y_UNIT_TEST(HnswFilteredSearchRejectsMalformedPackedTargets) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE PackedTarget (
                id Uint64 NOT NULL, emb String, active Bool, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb) COVER (active)
                    WITH (distance=euclidean, vector_type=uint4, vector_dimension=1, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const auto read = [&](const std::string& target, ui64 limit) {
            auto params = db.GetParamsBuilder();
            params.AddParam("$target").String(target).Build();
            params.AddParam("$limit").Uint64(limit).Build();
            return session.ExecuteDataQuery(R"(
                DECLARE $target AS String;
                DECLARE $limit AS Uint64;
                SELECT id FROM PackedTarget VIEW idx WHERE active
                ORDER BY Knn::EuclideanDistance(emb, $target) LIMIT $limit;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(), params.Build()).ExtractValueSync();
        };
        // A single UINT4 coordinate has one padding nibble followed by the format byte.
        const auto valid = read(std::string("\x01\x01\x08", 3), 1);
        UNIT_ASSERT_C(valid.IsSuccess(), valid.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(valid.GetResultSet(0)), "[]");
        for (const auto& malformed : {std::string("\x11\x01\x08", 3), std::string("\x01\x02\x08", 3)}) {
            const auto invalid = read(malformed, 1);
            UNIT_ASSERT_VALUES_EQUAL_C(invalid.GetStatus(), EStatus::BAD_REQUEST, invalid.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Invalid packed 4-bit vector payload or padding");
        }
    }

    Y_UNIT_TEST_TWIN(HnswShowCreatePreservesAdaptiveClusters, Adaptive) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswAdaptiveOriginal` (id Uint64 NOT NULL, tenant Uint32, emb String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (tenant, emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4,
                    adaptive_clusters=)" << (Adaptive ? "true" : "false") << "));").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto shown = kikimr.GetQueryClient().ExecuteQuery("SHOW CREATE TABLE `/Root/HnswAdaptiveOriginal`;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(shown.IsSuccess(), shown.GetIssues().ToString());
        TResultSetParser parser(shown.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        TString ddl = parser.ColumnParser(0).GetOptionalUtf8().value();
        UNIT_ASSERT_STRING_CONTAINS(ddl, "adaptive_clusters");
        SubstGlobal(ddl, "HnswAdaptiveOriginal", "HnswAdaptiveReplay");
        const auto replayed = session.ExecuteSchemeQuery(ddl).ExtractValueSync();
        UNIT_ASSERT_C(replayed.IsSuccess(), replayed.GetIssues().ToString());
        for (const TString name : {"HnswAdaptiveOriginal", "HnswAdaptiveReplay"}) {
            const auto described = session.DescribeTable("/Root/" + name).ExtractValueSync();
            UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
            const auto& proto = NYdb::TProtoAccessor::GetProto(described.GetTableDescription());
            UNIT_ASSERT_VALUES_EQUAL(proto.indexes_size(), 1);
            const auto& settings = proto.indexes(0).global_hnsw_index().vector_settings();
            UNIT_ASSERT(settings.has_adaptive_clusters());
            UNIT_ASSERT_VALUES_EQUAL(settings.adaptive_clusters(), Adaptive);
        }
    }

    Y_UNIT_TEST_QUAD(HnswInsertAllowsMissingCoveredColumns, StreamWrite, Prefixed) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamWrite);
        TKikimrRunner kikimr{TKikimrSettings(config).SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswMissingCover` (
                id Uint64 NOT NULL, tenant Uint32, emb String, payload String, note String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON ()" << (Prefixed ? "tenant, emb" : "emb") << R"() COVER (payload, note)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=1, min_rows=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto first = ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswMissingCover` (id, tenant, emb) VALUES
                (1u, 7u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")) RETURNING id;
        )");
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        const auto second = ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswMissingCover` (id, tenant, emb, note) VALUES
                (2u, 7u, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"), "kept");
        )");
        UNIT_ASSERT_C(second.IsSuccess(), second.GetIssues().ToString());
        const auto missingKeys = ExecuteDataQuery(session, R"(
            INSERT INTO `/Root/HnswMissingCover` (id) VALUES (3u);
            SELECT id, emb FROM `/Root/HnswMissingCover` WHERE id = 3u;
        )");
        UNIT_ASSERT_C(missingKeys.IsSuccess(), missingKeys.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(missingKeys.GetResultSet(0)), "[[3u;#]]");
        for (const TString table : {"/Root/HnswMissingCover", "/Root/HnswMissingCover/idx/indexImplPostingTable"}) {
            const auto read = ExecuteDataQuery(session, "SELECT id, payload, note FROM `" + table + "` WHERE id < 3u ORDER BY id;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            TResultSetParser rows(read.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("id").GetUint64(), 1u);
            UNIT_ASSERT(!rows.ColumnParser("payload").GetOptionalString());
            UNIT_ASSERT(!rows.ColumnParser("note").GetOptionalString());
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("id").GetUint64(), 2u);
            UNIT_ASSERT(!rows.ColumnParser("payload").GetOptionalString());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("note").GetOptionalString().value(), "kept");
            UNIT_ASSERT(!rows.TryNextRow());
        }
    }

    Y_UNIT_TEST_TWIN(HnswShowCreatePreservesAutoupdate, AutoUpdate) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/HnswFrozenOriginal` (id Uint64 NOT NULL, emb String, PRIMARY KEY(id),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                    levels=1, clusters=1, min_rows=1, autoupdate=)" << (AutoUpdate ? "true" : "false") << "));").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto shown = kikimr.GetQueryClient().ExecuteQuery("SHOW CREATE TABLE `/Root/HnswFrozenOriginal`;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(shown.IsSuccess(), shown.GetIssues().ToString());
        TResultSetParser parser(shown.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        TString ddl = parser.ColumnParser(0).GetOptionalUtf8().value();
        UNIT_ASSERT_STRING_CONTAINS(ddl, "autoupdate");
        SubstGlobal(ddl, "HnswFrozenOriginal", "HnswFrozenReplay");
        const auto replayed = session.ExecuteSchemeQuery(ddl).ExtractValueSync();
        UNIT_ASSERT_C(replayed.IsSuccess(), replayed.GetIssues().ToString());
        for (const TString name : {"HnswFrozenOriginal", "HnswFrozenReplay"}) {
            const auto written = ExecuteDataQuery(session, "$v = Knn::ToBinaryStringFloat([1.0f, 0.0f]); INSERT INTO `/Root/"
                + name + "` (id, emb) VALUES (1u, Untag($v, \"FloatVector\"));");
            UNIT_ASSERT_C(written.IsSuccess(), written.GetIssues().ToString());
            const auto read = ExecuteDataQuery(session,
                "SELECT COUNT(*) AS n FROM `/Root/" + name + "/idx/indexImplPostingTable`;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            TResultSetParser rows(read.GetResultSet(0));
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser("n").GetUint64(), AutoUpdate ? 1u : 0u);
        }
    }

    Y_UNIT_TEST_TWIN(HnswBuildReadinessTimeoutSurvivesRestart, DisableFeature) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        appConfig.MutableSchemeShardConfig()->SetHnswIndexBuildWaitTimeoutSeconds(30);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswTimeout` (pk Int64 NOT NULL, emb String, PRIMARY KEY(pk));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswTimeout` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        ui64 probes = 0;
        ui64 schemeShardId = 0;
        ui64 buildId = 0;
        TActorId postingActor;
        const auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvGetTableStatsResult::EventType) {
                auto& record = ev->Get<TEvDataShard::TEvGetTableStatsResult>()->Record;
                if (record.GetHnswIndexBuildId()) {
                    buildId = record.GetHnswIndexBuildId();
                    schemeShardId = record.GetTableOwnerId();
                    if (!record.GetFollowerId()
                            && dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ev->Sender))) {
                        postingActor = ev->Sender;
                    }
                    ++probes;
                    record.SetHnswBuildInProgress(true);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };
        auto build = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswTimeout` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (similarity=cosine, vector_type=float, vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )");
        runtime.WaitFor("readiness probe", [&] { return probes != 0; });
        runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT(!build.HasValue());
        const auto sender = runtime.AllocateEdgeActor();
        if (DisableFeature) {
            runtime.GetAppData().FeatureFlags.SetEnableHnswIndex(false);
        }
        RebootTablet(runtime, schemeShardId, sender);
        runtime.SimulateSleep(TDuration::Seconds(15));
        runtime.SendToPipe(schemeShardId, sender,
            new NSchemeShard::TEvIndexBuilder::TEvGetRequest("/Root", buildId));
        const auto response = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvGetResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        runtime.WaitFuture(build);
        auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(postingActor));
        UNIT_ASSERT(shard);
        UNIT_ASSERT_VALUES_EQUAL(shard->GetUserTables().begin()->second->HnswInitialBuildId, 0);
    }

    Y_UNIT_TEST_TWIN(HnswBuildProgressWithLegacyShardOrRejectedSplit, LegacyShard) {
        TCapturedLog log;
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetUseRealThreads(false).SetLogCapture(log)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        if (!LegacyShard) {
            SetSplitMergePartCountLimit(&runtime, 0);
        }
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE HnswProbe (pk Uint64 NOT NULL, emb String, PRIMARY KEY(pk));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO HnswProbe (pk, emb) VALUES
                (1u, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2u, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        bool hold = true;
        bool startRequested = false;
        bool releaseRequested = false;
        bool simulateLegacy = LegacyShard;
        TActorId postingActor;
        TActorId replyTo;
        TAutoPtr<IEventHandle> heldReply;
        const auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvDataShard::TEvGetTableStats::EventType) {
                auto& req = ev->Get<TEvDataShard::TEvGetTableStats>()->Record;
                if (req.HasHnswProbeRound()) {
                    replyTo = ev->Sender;
                    startRequested |= req.GetHnswStartBuild();
                    releaseRequested |= req.GetHnswReleaseBuild();
                    if (simulateLegacy) {
                        // Pass only the fields that a pre-upgrade DataShard understands.
                        req.ClearHnswIndexBuildId();
                        req.ClearHnswProbeRound();
                        req.ClearHnswStartBuild();
                        req.ClearHnswReleaseBuild();
                    }
                }
            } else if (ev->GetTypeRewrite() == NSchemeShard::TEvIndexBuilder::TEvCheckHnswBuildGate::EventType) {
                if (simulateLegacy) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                postingActor = ev->Sender;
            } else if (ev->GetTypeRewrite() == TEvDataShard::TEvGetTableStatsResult::EventType && ev->Recipient == replyTo) {
                auto& rec = ev->Get<TEvDataShard::TEvGetTableStatsResult>()->Record;
                if (LegacyShard) {
                    postingActor = ev->Sender;
                    UNIT_ASSERT(!rec.HasHnswIndexBuildId() && !rec.HasHnswProbeRound());
                    rec.ClearShardState();
                    rec.SetFullStatsReady(false);
                    if (hold) {
                        if (!heldReply) {
                            heldReply = ev.Release();
                        }
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                } else if (hold) {
                    rec.SetHnswStatsFresh(false);
                } else if (rec.GetHnswStatsFresh() && rec.GetFullStatsReady()) {
                    auto* stats = rec.MutableTableStats();
                    stats->SetDataSize(3_GB);
                    stats->SetSplitProtocolVersion(3);
                    stats->SetSplitBySizeSuggestedKey(TSerializedCellVec::Serialize(
                        {TCell::Make(NTableIndex::NKMeans::SetPostingParentFlag(2))}));
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };

        auto build = session.ExecuteSchemeQuery(R"(
            ALTER TABLE HnswProbe ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2, min_rows=1);
        )");
        const auto sender = runtime.AllocateEdgeActor();
        if (LegacyShard) {
            runtime.WaitFor("legacy stats reply", [&] { return bool(heldReply); }, TDuration::Seconds(60));
            const auto& rec = heldReply->Get<TEvDataShard::TEvGetTableStatsResult>()->Record;
            auto ordinary = MakeHolder<TEvDataShard::TEvGetTableStatsResult>();
            ordinary->Record = rec;
            runtime.SendToPipe(rec.GetTableOwnerId(), sender, ordinary.Release());
            runtime.SimulateSleep(TDuration::Seconds(20));
            UNIT_ASSERT_C(!startRequested, "An unrelated stats reply advanced partition planning");
            hold = false;
            runtime.Send(heldReply.Release());
        } else {
            runtime.WaitFor("posting stats request", [&] { return bool(replyTo); }, TDuration::Seconds(60));
            // Let the periodic partition stats reach SchemeShard before proposing the split.
            runtime.SimulateSleep(TDuration::Seconds(60));
            hold = false;
        }
        runtime.WaitFor("completed index build", [&] { return build.HasValue(); }, TDuration::Seconds(90));
        const auto result = build.ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(startRequested && releaseRequested);
        if (LegacyShard) {
            auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(postingActor));
            UNIT_ASSERT(shard);
            const ui64 tableId = shard->GetUserTables().begin()->first;
            const ui64 tabletId = shard->TabletID();
            const auto& table = *shard->GetUserTables().at(tableId);
            UNIT_ASSERT(table.HnswInitialBuildId);
            const auto deadline = table.HnswInitialBuildDeadline;
            simulateLegacy = false;
            postingActor = {};
            RebootTablet(runtime, tabletId, sender);
            runtime.WaitFor("orphaned HNSW build gate cleared", [&] {
                if (!postingActor) {
                    return false;
                }
                const auto* restarted = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(postingActor));
                return restarted && !restarted->GetUserTables().at(tableId)->HnswInitialBuildId;
            }, TDuration::Seconds(60));
            UNIT_ASSERT(runtime.GetCurrentTime() < deadline);

            RebootTablet(runtime, tabletId, sender);
            runtime.SendToPipe(tabletId, sender, new TEvDataShard::TEvGetTableStats(tableId));
            const auto stats = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetTableStatsResult>(sender);
            const auto* restarted = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(stats->Sender));
            UNIT_ASSERT(restarted);
            UNIT_ASSERT_VALUES_EQUAL(restarted->GetUserTables().at(tableId)->HnswInitialBuildId, 0);
        } else {
            UNIT_ASSERT_STRING_CONTAINS(log.Snapshot(), "too many src parts");
            UNIT_ASSERT_VALUES_EQUAL(GetTableShards(&kikimr.GetTestServer(), sender,
                "/Root/HnswProbe/idx/indexImplPostingTable").size(), 1u);
        }
    }

    Y_UNIT_TEST_TWIN(HnswBuildWaitsForPostingShards, Split) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true).SetNeedsStatsCollectors(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.SetLogPriority(NKikimrServices::BUILD_INDEX, NActors::NLog::PRI_NOTICE);
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NActors::NLog::PRI_NOTICE);
        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_NOTICE);
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto buildSession = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswBuildWait` (pk Int64 NOT NULL, emb String, PRIMARY KEY(pk));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswBuildWait` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 5.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        bool holdStatus = true;
        bool holdBuildResults = Split;
        ui64 probes = 0;
        ui64 schemeShardId = 0;
        ui64 buildId = 0;
        bool sawDisabledStats = false;
        ui64 forceSplitTablet = 0;
        ui64 forceSplitParent = 0;
        bool holdChildStatistics = Split;
        THashSet<ui64> childProbes;
        ui64 lastProbeRound = 0;
        ui32 staleFinishedReplies = 0;
        NKikimrTxDataShard::TEvGetTableStatsResult staleReply;
        TVector<TAutoPtr<IEventHandle>> buildResults;
        const auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction::EventType) {
                auto& record = ev->Get<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>()->Record;
                for (auto& tx : *record.MutableTransaction()) {
                    if (tx.HasInitiateIndexBuild() && tx.GetInitiateIndexBuild().GetIndex().GetName() == "idx") {
                        auto* index = tx.MutableInitiateIndexBuild()->MutableIndex();
                        index->ClearIndexImplTableDescriptions();
                        index->AddIndexImplTableDescriptions(); // level table
                        auto* config = index->AddIndexImplTableDescriptions()->MutablePartitionConfig();
                        if (!Split) {
                            config->SetDisableStatisticsCalculation(true);
                        } else {
                            // The fake 3 GB parent below has only three rows.
                            // Keep its split children from auto-merging while
                            // the test holds their statistics and graph results.
                            auto* policy = config->MutablePartitioningPolicy();
                            policy->SetSizeToSplit(2_GB);
                            policy->SetMinPartitionsCount(0);
                        }
                    }
                }
            } else if (!Split && ev->GetTypeRewrite() == TEvDataShard::TEvProposeTransaction::EventType) {
                auto& record = ev->Get<TEvDataShard::TEvProposeTransaction>()->Record;
                if (record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME) {
                    NKikimrTxDataShard::TFlatSchemeTransaction tx;
                    UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
                    if (tx.HasAlterTable() && tx.GetAlterTable().HasLocalHnswIndex()) {
                        tx.MutableAlterTable()->MutablePartitionConfig()->SetDisableStatisticsCalculation(true);
                        UNIT_ASSERT(tx.SerializeToString(record.MutableTxBody()));
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvDataShard::TEvGetTableStatsResult::EventType) {
                auto& record = ev->Get<TEvDataShard::TEvGetTableStatsResult>()->Record;
                if (record.HasHnswIndexBuildId()) {
                    ++probes;
                    if (!staleReply.HasHnswIndexBuildId() && !record.GetFollowerId()) {
                        staleReply = record;
                    }
                    lastProbeRound = Max(lastProbeRound, record.GetHnswProbeRound());
                    schemeShardId = record.GetTableOwnerId();
                    buildId = record.GetHnswIndexBuildId();
                    sawDisabledStats |= !record.GetFollowerId() && record.GetHnswStatisticsDisabled();
                    if (Split && holdStatus && !forceSplitTablet && !record.GetFollowerId()) {
                        // Hold partition planning before graph authorization.
                        // Lazy reads and tablet restarts must honor this gate too.
                        record.SetHnswStatsFresh(false);
                    }
                    if (holdChildStatistics && forceSplitTablet && record.GetDatashardId() != forceSplitTablet
                            && !record.GetFollowerId()) {
                        childProbes.insert(record.GetDatashardId());
                        record.SetHnswStatsFresh(false);
                    }
                    if (Split && !holdBuildResults && record.GetHnswBuildFinished() && !record.GetFollowerId()) {
                        // Ongoing writes need not leave a globally quiet stats
                        // snapshot after the planned graphs are installed.
                        record.SetHnswStatsFresh(false);
                        ++staleFinishedReplies;
                    }
                    if (holdStatus) {
                        record.SetHnswBuildInProgress(true);
                    }
                    if (forceSplitTablet && record.GetDatashardId() == forceSplitTablet && !record.GetFollowerId()
                            && record.GetFullStatsReady() && record.GetHnswStatsFresh()) {
                        // Model the large posting shard from the regression:
                        // its data is published, but a size split is pending.
                        record.SetHnswBuildInProgress(false);
                        auto* stats = record.MutableTableStats();
                        stats->SetDataSize(3_GB);
                        stats->SetSplitProtocolVersion(3);
                        stats->SetSplitBySizeSuggestedKey(TSerializedCellVec::Serialize(
                            TVector<TCell>{TCell::Make(forceSplitParent)}));
                        holdStatus = false;
                    }
                }
            } else if (holdBuildResults && ev->GetTypeRewrite() == NDataShard::TDataShard::HnswIndexBuildResultEvent) {
                buildResults.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };
        auto build = kikimr.RunInThreadPool([&] { return buildSession.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswBuildWait` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (similarity=inner_product, vector_type="float", vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )").ExtractValueSync(); });
        runtime.WaitFor("HNSW readiness probe", [&] { return probes > 0; }, TDuration::Seconds(60));
        if (!Split) {
            UNIT_ASSERT_C(sawDisabledStats, "Fixture did not disable posting-table statistics");
        }
        runtime.SimulateSleep(TDuration::Seconds(6));
        UNIT_ASSERT_C(!build.HasValue(), "Index build completed before its posting shards were ready");

        const TString posting = "/Root/HnswBuildWait/idx/indexImplPostingTable";
        const auto sender = runtime.AllocateEdgeActor();
        auto shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
        if (Split) {
            runtime.SimulateSleep(TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
            UNIT_ASSERT_C(buildResults.empty(), "Oversized parent constructed a graph before partition planning finished");
            RebootTablet(runtime, shards.front(), sender);
            runtime.SimulateSleep(TDuration::Seconds(10));
            const auto read = kikimr.RunCall([&] {
                return session.ExecuteDataQuery("SELECT pk FROM `" + posting + "` "
                    "ORDER BY Knn::InnerProductSimilarity(emb, Knn::ToBinaryStringFloat([1.0f, 0.0f])) DESC LIMIT 1;",
                    TTxControl::BeginTx(TTxSettings::OnlineRO(TTxOnlineSettings().AllowInconsistentReads(true))).CommitTx())
                    .ExtractValueSync();
            });
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            const auto parents = kikimr.RunCall([&] { return ExecuteDataQuery(session,
                "SELECT DISTINCT __ydb_parent FROM `" + posting + "` ORDER BY __ydb_parent;"); });
            UNIT_ASSERT_C(parents.IsSuccess(), parents.GetIssues().ToString());
            TResultSetParser parser(parents.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_C(buildResults.empty(), "Restart/read bypassed deferred initial graph construction");
            forceSplitTablet = shards.front();
            forceSplitParent = parser.ColumnParser(0).GetUint64();
            runtime.WaitFor("split children waiting for statistics", [&] { return childProbes.size() == 2; },
                TDuration::Seconds(60));
            runtime.SimulateSleep(TDuration::Seconds(10));
            UNIT_ASSERT_C(buildResults.empty(), "Split children constructed graphs before their size statistics were ready");
            holdChildStatistics = false;
            runtime.WaitFor("split-child HNSW builders", [&] { return buildResults.size() == 2; }, TDuration::Seconds(60));
            shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);
            holdStatus = false;
        }
        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_C(!build.HasValue(), "Index build ignored unfinished replacement-shard builders before restart");
        auto getState = [&] {
            runtime.SendToPipe(schemeShardId, sender, new NSchemeShard::TEvIndexBuilder::TEvGetRequest("/Root", buildId));
            const auto response = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvGetResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            return response->Get()->Record.GetIndexBuild().GetState();
        };
        {
            const auto previousProbes = probes;
            const auto previousRound = lastProbeRound;
            RebootTablet(runtime, schemeShardId, sender);
            runtime.WaitFor("HNSW readiness after SchemeShard restart", [&] {
                return probes > previousProbes && lastProbeRound > previousRound;
            },
                TDuration::Seconds(60));
        }
        // A delayed, completed reply from before restart cannot authorize
        // construction or release the durable operation in a later round.
        staleReply.SetHnswBuildInProgress(false);
        staleReply.SetHnswBuildFinished(true);
        staleReply.SetHnswBuildReleased(true);
        auto stale = MakeHolder<TEvDataShard::TEvGetTableStatsResult>(
            staleReply.GetDatashardId(), staleReply.GetTableOwnerId(), staleReply.GetTableLocalId());
        stale->Record = staleReply;
        runtime.SendToPipe(schemeShardId, sender, stale.Release());
        runtime.SimulateSleep(TDuration::Seconds(10));
        // Restart can terminate the waiting SQL RPC. The durable operation
        // must nevertheless remain pending until the shard work completes.
        UNIT_ASSERT_VALUES_EQUAL(getState(), Ydb::Table::IndexBuildState::STATE_APPLYING);
        if (Split) {
            const auto writeDuringBuild = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
                UPSERT INTO `/Root/HnswBuildWait` (pk, emb) VALUES
                    (4, Untag(Knn::ToBinaryStringFloat([0.0f, 10.0f]), "FloatVector"));
            )"); });
            UNIT_ASSERT_C(writeDuringBuild.IsSuccess(), writeDuringBuild.GetIssues().ToString());
        }
        holdStatus = false;
        holdBuildResults = false;
        for (auto& event : buildResults) {
            runtime.Send(event.Release());
        }
        for (ui32 attempt = 0; attempt < 30 && getState() != Ydb::Table::IndexBuildState::STATE_DONE; ++attempt) {
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL(getState(), Ydb::Table::IndexBuildState::STATE_DONE);
        if (Split) {
            UNIT_ASSERT_C(staleFinishedReplies, "Fixture did not exercise changing statistics after graph construction");
        }
        runtime.WaitFuture(build);
        // Size-based merges may change the layout again while graphs build.
        shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
        const auto query = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
            $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswBuildWait` VIEW idx
            ORDER BY Knn::InnerProductSimilarity(emb, $q) DESC LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx(),
            TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
        UNIT_ASSERT_C(query.IsSuccess(), query.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(query.GetResultSet(0)), "[[3]]");
        AssertTableReads(query, posting, shards.size());
        if (Split) {
            const auto recent = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
                $q = Knn::ToBinaryStringFloat([0.0f, 1.0f]);
                SELECT pk FROM `/Root/HnswBuildWait` VIEW idx
                ORDER BY Knn::InnerProductSimilarity(emb, $q) DESC LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_C(recent.IsSuccess(), recent.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(recent.GetResultSet(0)), "[[4]]");
        }
    }

    Y_UNIT_TEST(HnswUnsupportedVectorTypeUsesExactScan) {
        TKikimrRunner kikimr{TKikimrSettings().SetEnableHnswIndex(true)};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswUint8` (
                pk Int64 NOT NULL, emb String, PRIMARY KEY(pk),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (similarity=inner_product, vector_type=uint8, vector_dimension=2, levels=1, clusters=1));
        )").ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const auto write = ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswUint8` (pk, emb) VALUES (1, "\x01\x00\x02"), (2, "\x00\x01\x02");
        )");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        const auto result = session.ExecuteDataQuery(R"(
            SELECT pk FROM `/Root/HnswUint8` VIEW idx
            ORDER BY Knn::InnerProductSimilarity(emb, "\x01\x00\x02") DESC LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::SnapshotRO()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1]]");
    }

}

Y_UNIT_TEST_SUITE(KqpHnswReplicaReadiness) {
    Y_UNIT_TEST(HnswReadsUseMultipleFollowersAndKeepPipeCacheAffinity) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetEnableForceFollowers(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().ExtractValueSync().GetSession(); });
        auto scheme = [&](TString sql) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(sql).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme(R"(
            CREATE TABLE `/Root/HnswRouting` (pk Int64 NOT NULL, emb String, PRIMARY KEY(pk),
                INDEX idx GLOBAL USING hnsw ON (emb)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                      levels=1, clusters=1, min_rows=1));
        )");
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswRouting` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(R"(
            ALTER TABLE `/Root/HnswRouting/idx/indexImplPostingTable`
                SET (READ_REPLICAS_SETTINGS = "PER_AZ:3");
        )");

        THashSet<TActorId> cacheActors;
        for (ui32 i = 0; i < VectorReadFollowerPipeCacheCount; ++i) {
            const auto actor = runtime.GetLocalServiceId(MakeVectorReadFollowerPipeCacheID(i));
            UNIT_ASSERT(actor);
            UNIT_ASSERT(cacheActors.insert(actor).second);
        }
        const auto leaderCache = runtime.GetLocalServiceId(MakePipePerNodeCacheID(false));
        THashMap<TActorId, TActorId> selected;
        THashSet<TActorId> usedCaches;
        THashSet<ui32> usedFollowers;
        TActorId retriedReader;
        ui32 forwardsOnRetriedReader = 0;
        ui32 cancelsOnRetriedReader = 0;
        bool unlinkedRetriedReader = false;
        bool staleRead = true;
        auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPipeCache::TEvForward::EventType) {
                const auto& forward = *ev->Get<TEvPipeCache::TEvForward>();
                const auto cache = ev->GetRecipientRewrite();
                if (const auto* read = dynamic_cast<TEvDataShard::TEvRead*>(forward.Ev.Get());
                        read && read->Record.HasVectorTopK()) {
                    const auto [it, inserted] = selected.emplace(ev->Sender, cache);
                    UNIT_ASSERT(inserted || it->second == cache);
                    if (!staleRead) {
                        UNIT_ASSERT_VALUES_EQUAL(cache, leaderCache);
                    } else {
                        UNIT_ASSERT(cacheActors.contains(cache));
                        usedCaches.insert(cache);
                        if (!retriedReader) {
                            retriedReader = ev->Sender;
                            ++forwardsOnRetriedReader;
                            runtime.Send(new IEventHandle(retriedReader, cache,
                                new TEvPipeCache::TEvDeliveryProblem(forward.TabletId, true)));
                            return TTestActorRuntime::EEventAction::DROP;
                        }
                        if (ev->Sender == retriedReader) {
                            ++forwardsOnRetriedReader;
                            UNIT_ASSERT(forward.Options.Subscribe);
                        }
                    }
                } else if (const auto it = selected.find(ev->Sender); it != selected.end()) {
                    UNIT_ASSERT_VALUES_EQUAL(cache, it->second);
                    if (ev->Sender == retriedReader && forward.Ev->Type() == TEvDataShard::TEvReadCancel::EventType) {
                        ++cancelsOnRetriedReader;
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvPipeCache::TEvUnlink::EventType) {
                if (const auto it = selected.find(ev->Sender); it != selected.end()) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->GetRecipientRewrite(), it->second);
                    unlinkedRetriedReader |= ev->Sender == retriedReader;
                }
            } else if (staleRead && ev->GetTypeRewrite() == TEvDataShard::TEvRead::EventType
                    && ev->Get<TEvDataShard::TEvRead>()->Record.HasVectorTopK()) {
                const auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ev->GetRecipientRewrite()));
                UNIT_ASSERT(shard && shard->IsFollower());
                usedFollowers.insert(shard->FollowerId());
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };

        auto search = [&](const TTxSettings& tx) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
                $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
                SELECT pk FROM `/Root/HnswRouting/idx/indexImplPostingTable`
                ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 1;
            )", TTxControl::BeginTx(tx).CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)), "[[1]]");
        };
        for (ui32 i = 0; i < 48 && usedFollowers.size() < 2; ++i) {
            search(TTxSettings::StaleRO());
        }
        UNIT_ASSERT_GE(usedCaches.size(), 2);
        UNIT_ASSERT_GE(usedFollowers.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(forwardsOnRetriedReader, 2);
        UNIT_ASSERT_GE(cancelsOnRetriedReader, 1);
        runtime.WaitFor("retried reader to unlink from its cache", [&] { return unlinkedRetriedReader; });

        staleRead = false;
        const size_t reads = selected.size();
        search(TTxSettings::SnapshotRO());
        UNIT_ASSERT_GT(selected.size(), reads);
    }

    void CheckInitialBuildReplicaReadiness(bool reboot, bool expire, bool disable) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        appConfig.MutableSchemeShardConfig()->SetHnswIndexBuildWaitTimeoutSeconds(expire ? 30 : 120);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetEnableForceFollowers(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto create = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/HnswInitialReplicas` (pk Int64 NOT NULL, emb String, PRIMARY KEY(pk));
        )").ExtractValueSync(); });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswInitialReplicas` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        TVector<TAutoPtr<IEventHandle>> held;
        ui64 owner = 0, buildId = 0;
        ui64 round = 0;
        auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvIndexBuilder::TEvCreateRequest::EventType) {
                auto* index = event->Get<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>()->Record.MutableSettings()->mutable_index();
                index->mutable_global_hnsw_index()->mutable_posting_table_settings()
                    ->mutable_read_replicas_settings()->set_per_az_read_replicas_count(1);
            } else if (event->GetTypeRewrite() == NDataShard::TEvHnswCache::TEvSnapshotRequest::EventType) {
                owner = event->Get<NDataShard::TEvHnswCache::TEvSnapshotRequest>()->Record.GetTableOwnerId();
            } else if (event->GetTypeRewrite() == NSchemeShard::TEvPrivate::TEvHnswReplicaStatus::EventType) {
                const auto& result = *event->Get<NSchemeShard::TEvPrivate::TEvHnswReplicaStatus>();
                if (result.IndexBuild) {
                    buildId = result.Record.GetOperationTxId();
                    round = result.Record.GetRound();
                }
            } else if (event->GetTypeRewrite() == NDataShard::TEvHnswCache::TEvAcquired::EventType
                    && event->Get<NDataShard::TEvHnswCache::TEvAcquired>()->Graph) {
                auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(event->Recipient));
                if (shard && shard->IsFollower()) {
                    held.push_back(event.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };
        auto build = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswInitialReplicas` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (similarity=cosine, vector_type=float, vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )");
        runtime.WaitFor("initial build replica readiness barrier", [&] { return owner && buildId && round && !held.empty(); });
        runtime.SimulateSleep(TDuration::Seconds(expire ? 20 : 2));
        UNIT_ASSERT_C(!build.HasValue(), "Build completed before a configured follower installed its graph");
        if (disable) {
            for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
                runtime.GetAppData(node).FeatureFlags.SetEnableHnswIndex(false);
            }
        }
        const auto sender = runtime.AllocateEdgeActor();
        auto state = [&] {
            runtime.SendToPipe(owner, sender, new NSchemeShard::TEvIndexBuilder::TEvGetRequest("/Root", buildId));
            const auto result = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvGetResponse>(sender);
            return result->Get()->Record.GetIndexBuild().GetState();
        };
        if (reboot) {
            RebootTablet(runtime, owner, sender);
        }
        if (expire) {
            runtime.SimulateSleep(TDuration::Seconds(15));
            UNIT_ASSERT_VALUES_EQUAL(state(), Ydb::Table::IndexBuildState::STATE_DONE);
        } else {
            runtime.SimulateSleep(TDuration::Seconds(2));
            // A restart may close the SQL caller's pipe. Verify the durable
            // operation independently of that transport-level result.
            UNIT_ASSERT_VALUES_EQUAL(state(), Ydb::Table::IndexBuildState::STATE_APPLYING);
            runtime.SetObserverFunc(observer);
            for (auto& event : held) {
                const auto node = event->GetRecipientRewrite().NodeId() - runtime.GetNodeId(0);
                runtime.Send(event.Release(), node);
            }
            held.clear();
        }
        for (ui32 attempt = 0; attempt < 30 && state() != Ydb::Table::IndexBuildState::STATE_DONE; ++attempt) {
            runtime.SimulateSleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL(state(), Ydb::Table::IndexBuildState::STATE_DONE);
        const auto result = runtime.WaitFuture(build);
        if (reboot) {
            UNIT_ASSERT_C(result.IsSuccess() || result.GetIssues().ToString().find("Connection to tablet was lost") != std::string::npos,
                result.GetIssues().ToString());
        } else {
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(HnswInitialBuildWaitsForReplicaBootstrap, Reboot) {
        CheckInitialBuildReplicaReadiness(Reboot, false, false);
    }

    Y_UNIT_TEST_TWIN(HnswInitialBuildReadinessDeadlineSurvivesRestart, DisableFeature) {
        CheckInitialBuildReplicaReadiness(true, true, DisableFeature);
    }


    Y_UNIT_TEST_QUAD(HnswReplicaAlterDownloadsAndSharesGraphs, SplitDuringWait, MultipleAZs) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNodeCount(MultipleAZs ? 3 : 1).SetNeedsStatsCollectors(true).SetEnableForceFollowers(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto writer = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(sql).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE `/Root/HnswDownload` (pk Int64 NOT NULL, emb String, PRIMARY KEY(pk));");
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswDownload` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector")),
                (2, Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(R"(
            ALTER TABLE `/Root/HnswDownload` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (similarity=inner_product, vector_type=float, vector_dimension=2,
                  levels=1, clusters=2, min_rows=1, delta_rows=1);
        )");
        TVector<TAutoPtr<IEventHandle>> held;
        THashMap<TString, TActorId> delayedReplicaByGeneration;
        bool releaseGraphs = false;
        THashMap<TString, std::shared_ptr<NDataShard::THnswIndex>> generations;
        ui32 acquisitions = 0;
        THashMap<ui64, TMap<ui32, THashSet<TActorId>>> readyFollowers;
        THashMap<TString, ui32> downloads;
        bool hideFollower = false;
        const ui32 followers = MultipleAZs ? 9 : 3;
        const TString posting = "/Root/HnswDownload/idx/indexImplPostingTable";
        const auto sender = runtime.AllocateEdgeActor();
        auto shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        const auto leader = ResolveTablet(runtime, shards.front());
        runtime.WaitFor("leader HNSW graph before changing replica settings", [&] {
            const auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(leader));
            if (!shard || shard->GetUserTables().empty()) {
                return false;
            }
            const auto& table = *shard->GetUserTables().begin()->second;
            if (table.HnswIndexes.empty()) {
                return false;
            }
            const auto stats = shard->GetHnswIndexStats(table.LocalTid, table.HnswIndexes.begin()->first);
            return stats && stats->Ready;
        });
        ui64 localBuilds = 0, leaderBuilds = 0;
        const auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NDataShard::TEvHnswCache::TEvAcquired::EventType) {
                const auto& result = *ev->Get<NDataShard::TEvHnswCache::TEvAcquired>();
                if (result.Graph) {
                    auto [it, inserted] = generations.emplace(TStringBuilder() << result.Key << ":node:" << ev->Recipient.NodeId(), result.Graph);
                    UNIT_ASSERT(inserted || it->second->SharesGraphWith(*result.Graph));
                    ++acquisitions;
                    auto [delayed, first] = delayedReplicaByGeneration.emplace(result.Key, ev->Recipient);
                    Y_UNUSED(first);
                    if (!releaseGraphs && delayed->second == ev->Recipient) {
                        held.push_back(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
            } else if (ev->GetTypeRewrite() == NDataShard::TEvHnswCache::TEvStatusResponse::EventType) {
                const auto& status = ev->Get<NDataShard::TEvHnswCache::TEvStatusResponse>()->Record;
                if (status.GetFollowerId() && status.GetReady())
                    readyFollowers[status.GetTabletId()][status.GetLeaderGeneration()].insert(ev->Sender);
            } else if (ev->GetTypeRewrite() == NDataShard::TEvHnswCache::TEvChunkRequest::EventType) {
                const auto& request = ev->Get<NDataShard::TEvHnswCache::TEvChunkRequest>()->Record;
                if (request.GetKey().find(":journal:") == TString::npos && request.GetOffset() == 0)
                    ++downloads[TStringBuilder() << request.GetKey() << ":node:" << ev->Sender.NodeId()];
            } else if (hideFollower && ev->GetTypeRewrite() == TEvStateStorage::TEvInfo::EventType) {
                auto& info = *ev->Get<TEvStateStorage::TEvInfo>();
                if (info.Followers.size() == followers)
                    info.Followers.pop_back();
            } else if (ev->GetTypeRewrite() == NDataShard::TDataShard::HnswIndexBuildResultEvent) {
                const auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ev->Recipient));
                if (shard && shard->IsFollower())
                    ++localBuilds;
                else if (shard)
                    ++leaderBuilds;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };
        auto alter = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/HnswDownload/idx/indexImplPostingTable`
            SET (READ_REPLICAS_SETTINGS = "PER_AZ:3");
        )");
        runtime.WaitFor("follower graph acquisition", [&] { return !held.empty() && acquisitions >= followers; });
        runtime.SimulateSleep(TDuration::Seconds(5));
        UNIT_ASSERT_C(!alter.HasValue(), TStringBuilder() << "ALTER completed while a follower had no graph: "
            << (alter.HasValue() ? alter.GetValueSync().GetIssues().ToString() : std::string()));
        UNIT_ASSERT_VALUES_EQUAL_C(leaderBuilds, 0, "Replica placement rebuilt the leader's compatible graph");
        if (MultipleAZs && !SplitDuringWait) {
            const auto previous = acquisitions;
            RebootTablet(runtime, shards.front(), sender);
            runtime.WaitFor("follower downloads after leader restart", [&] {
                return acquisitions >= previous + followers;
            });
            UNIT_ASSERT_C(!alter.HasValue(), "ALTER ignored an unfinished replacement incarnation");
        }
        hideFollower = SplitDuringWait;
        const auto duringTransfer = kikimr.RunCall([&] { return ExecuteDataQuery(writer, R"(
            UPSERT INTO `/Root/HnswDownload` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([3.0f, 0.0f]), "FloatVector"));
            DELETE FROM `/Root/HnswDownload` WHERE pk = 2;
        )"); });
        UNIT_ASSERT_C(duringTransfer.IsSuccess(), duringTransfer.GetIssues().ToString());
        const auto uncommitted = kikimr.RunCall([&] { return writer.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/HnswDownload` (pk, emb) VALUES
                (99, Untag(Knn::ToBinaryStringFloat([1000.0f, 0.0f]), "FloatVector"));
        )", TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync(); });
        UNIT_ASSERT_C(uncommitted.IsSuccess(), uncommitted.GetIssues().ToString());
        auto transaction = *uncommitted.GetTransaction();
        const auto rollback = kikimr.RunCall([&] { return transaction.Rollback().ExtractValueSync(); });
        UNIT_ASSERT_C(rollback.IsSuccess(), rollback.GetIssues().ToString());
        if (SplitDuringWait) {
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
            // Wait for the source shard's finalized statistics before splitting.
            runtime.SimulateSleep(TDuration::Seconds(60));
            const auto status = kikimr.RunCall([&] {
                return kikimr.GetTestClient().SplitTable(posting, shards.front(), ui64(2));
            });
            UNIT_ASSERT_VALUES_EQUAL(status, NMsgBusProxy::MSTATUS_OK);
            shards = GetTableShards(&kikimr.GetTestServer(), sender, posting);
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        }
        hideFollower = true;
        releaseGraphs = true;
        for (auto& event : held) {
            const ui32 nodeIndex = event->GetRecipientRewrite().NodeId() - runtime.GetNodeId(0);
            runtime.Send(event.Release(), nodeIndex);
        }
        held.clear();
        runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_C(!alter.HasValue(), "ALTER accepted a topology missing a configured follower");
        hideFollower = false;
        const auto result = runtime.WaitFuture(alter);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        for (const auto shard : shards) {
            const auto& incarnations = readyFollowers[shard];
            UNIT_ASSERT(!incarnations.empty());
            UNIT_ASSERT_VALUES_EQUAL(incarnations.rbegin()->second.size(), followers);
        }
        UNIT_ASSERT_VALUES_EQUAL(localBuilds, 0);
        if (MultipleAZs && !SplitDuringWait) {
            UNIT_ASSERT_GE(downloads.size(), 2);
            for (const auto& [_, count] : downloads)
                UNIT_ASSERT_VALUES_EQUAL(count, 1);
        }
        for (auto it = generations.begin(); it != generations.end(); ++it) {
            for (auto other = std::next(it); other != generations.end(); ++other)
                UNIT_ASSERT(!it->second->SharesGraphWith(*other->second));
        }
        const auto read = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
            $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
            SELECT pk FROM `/Root/HnswDownload/idx/indexImplPostingTable`
            ORDER BY Knn::InnerProductSimilarity(emb, $q) DESC LIMIT 1;
        )", TTxControl::BeginTx(TTxSettings::StaleRO()).CommitTx(),
            TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).ExtractValueSync(); });
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read.GetResultSet(0)), "[[3]]");
        AssertTableReads(read, "/Root/HnswDownload/idx/indexImplPostingTable", 1);

        if (!MultipleAZs && !SplitDuringWait) {
            runtime.SimulateSleep(TDuration::Seconds(5));
            const auto buildsBeforeReplicaChanges = leaderBuilds;
            for (ui32 count : {1u, 2u, 1u}) {
                readyFollowers.clear();
                scheme(TStringBuilder() << "ALTER TABLE `" << posting
                    << "` SET (READ_REPLICAS_SETTINGS = \"PER_AZ:" << count << "\");");
                UNIT_ASSERT(!readyFollowers[shards.front()].empty());
                UNIT_ASSERT_VALUES_EQUAL(readyFollowers[shards.front()].rbegin()->second.size(), count);
                UNIT_ASSERT_VALUES_EQUAL_C(leaderBuilds, buildsBeforeReplicaChanges,
                    "Replica-count changes rebuilt the leader graph");
            }
        }
        runtime.SimulateSleep(TDuration::Seconds(5));
        const auto beforeRefresh = acquisitions;
        const ui32 activeFollowers = !MultipleAZs && !SplitDuringWait ? 1u : followers;
        const auto update = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswDownload` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([100.0f, 0.0f]), "FloatVector")),
                (3, Untag(Knn::ToBinaryStringFloat([4.0f, 0.0f]), "FloatVector")),
                (4, Untag(Knn::ToBinaryStringFloat([5.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(update.IsSuccess(), update.GetIssues().ToString());
        runtime.WaitFor("followers acquiring the leader's replacement graph", [&] {
            return acquisitions >= beforeRefresh + activeFollowers;
        });
        runtime.SimulateSleep(TDuration::Seconds(5));
        for (ui32 i = 0; i < 16; ++i) {
            const auto current = kikimr.RunCall([&] { return session.ExecuteDataQuery(R"(
                $q = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
                SELECT pk FROM `/Root/HnswDownload/idx/indexImplPostingTable`
                ORDER BY Knn::InnerProductSimilarity(emb, $q) DESC LIMIT 1;
            )", TTxControl::BeginTx(TTxSettings::StaleRO()).CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_C(current.IsSuccess(), current.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(current.GetResultSet(0)), "[[1]]");
        }
        UNIT_ASSERT_VALUES_EQUAL(localBuilds, 0);
    }


    Y_UNIT_TEST_TWIN(HnswReplicaAlterTimeoutSurvivesRestart, Reboot) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMinBytes(64_MB);
        appConfig.MutableMemoryControllerConfig()->SetSharedCacheMaxBytes(64_MB);
        appConfig.MutableSchemeShardConfig()->SetHnswIndexBuildWaitTimeoutSeconds(30);
        TKikimrRunner kikimr{TKikimrSettings(appConfig).SetEnableHnswIndex(true)
            .SetNeedsStatsCollectors(true).SetEnableForceFollowers(true).SetUseRealThreads(false)};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(sql).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE `/Root/HnswReplicaTimeout` (pk Int64 NOT NULL, emb String, PRIMARY KEY(pk));");
        const auto write = kikimr.RunCall([&] { return ExecuteDataQuery(session, R"(
            UPSERT INTO `/Root/HnswReplicaTimeout` (pk, emb) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f]), "FloatVector"));
        )"); });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(R"(
            ALTER TABLE `/Root/HnswReplicaTimeout` ADD INDEX idx GLOBAL USING hnsw ON (emb)
            WITH (distance=euclidean, vector_type=float, vector_dimension=2,
                  levels=1, clusters=2, min_rows=1);
        )");
        ui64 owner = 0, txId = 0;
        const auto observer = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NDataShard::TEvHnswCache::TEvSnapshotRequest::EventType)
                owner = ev->Get<NDataShard::TEvHnswCache::TEvSnapshotRequest>()->Record.GetTableOwnerId();
            if (ev->GetTypeRewrite() == NSchemeShard::TEvPrivate::TEvHnswReplicaStatus::EventType)
                txId = ev->Get<NSchemeShard::TEvPrivate::TEvHnswReplicaStatus>()->Record.GetOperationTxId();
            if (ev->GetTypeRewrite() == NDataShard::TEvHnswCache::TEvSnapshotResponse::EventType)
                return TTestActorRuntime::EEventAction::DROP;
            return TTestActorRuntime::EEventAction::PROCESS;
        });
        Y_DEFER { runtime.SetObserverFunc(observer); };
        const auto sql = R"(
            ALTER TABLE `/Root/HnswReplicaTimeout/idx/indexImplPostingTable`
            SET (READ_REPLICAS_SETTINGS = "PER_AZ:1");
        )";
        auto alter = session.ExecuteSchemeQuery(sql);
        runtime.WaitFor("replica readiness operation", [&] { return owner && txId; });
        runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT(!alter.HasValue());
        const auto sender = runtime.AllocateEdgeActor();
        if (Reboot) {
            RebootTablet(runtime, owner, sender);
        }
        runtime.SimulateSleep(TDuration::Seconds(15));
        auto checkFailure = [&] {
            runtime.SendToPipe(owner, sender, new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(txId));
            const auto result = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), Ydb::StatusIds::UNAVAILABLE);
            UNIT_ASSERT_STRING_CONTAINS(result->Get()->Record.GetError(), "settings were applied");
        };
        checkFailure();
        if (Reboot) {
            RebootTablet(runtime, owner, sender);
            checkFailure();
        }
        const auto result = runtime.WaitFuture(alter);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::UNAVAILABLE);
        if (!Reboot) {
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "settings were applied");
        }

        const auto originalTxId = txId;
        auto retry = session.ExecuteSchemeQuery(sql);
        runtime.WaitFor("identical replica settings retry to probe readiness", [&] {
            return txId != originalTxId || retry.HasValue();
        });
        UNIT_ASSERT(!retry.HasValue());
        runtime.SimulateSleep(TDuration::Seconds(35));
        const auto retried = runtime.WaitFuture(retry);
        UNIT_ASSERT_VALUES_EQUAL(retried.GetStatus(), NYdb::EStatus::UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(retried.GetIssues().ToString(), "settings were applied");
    }


}

} // namespace NKikimr::NKqp
