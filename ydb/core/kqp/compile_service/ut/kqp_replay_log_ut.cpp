#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/common/kqp_replay_test_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/opt/rbo/kqp_replay_statistics.h>
#include <yql/essentials/core/histogram/eq_height_histogram_reader.h>
#include <yql/essentials/core/yql_type_annotation.h>
#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/protos/kqp_replay.pb.h>
#include <ydb/core/protos/kqp_tablemetadata.pb.h>

#include <ydb/library/aclib/aclib.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/string/escape.h>

namespace NKikimr::NKqp {

namespace {

void CompileQuery(TTestActorRuntime& runtime, const TString& sql,
                  std::shared_ptr<const TKqpQueryId::TParameterTypes> types = nullptr,
                  TGUCSettings::TPtr guc = std::make_shared<TGUCSettings>()) {
    const ui32 nodeIdx = 0;
    auto edgeActor = runtime.AllocateEdgeActor(nodeIdx);
    auto compileService = MakeKqpCompileServiceID(runtime.GetNodeId(nodeIdx));

    TKqpQuerySettings querySettings(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
    TKqpQueryId queryId(
        TString(DefaultKikimrPublicClusterName),
        "/Root",
        /*databaseId*/ "",
        /*userSid*/ "root@builtin",
        sql,
        querySettings,
        std::move(types),
        *guc);

    TIntrusiveConstPtr<NACLib::TUserToken> userToken = new NACLib::TUserToken("root@builtin", {});

    runtime.Send(IEventHandle::Create(
        compileService,
        edgeActor,
        NActors::NewEvent<TEvKqp::TEvCompileRequest>(
            userToken,
            /*clientAddress*/ "",
            /*uid*/ Nothing(),
            TMaybe<TKqpQueryId>(std::move(queryId)),
            /*keepInCache*/ false,
            /*isQueryActionPrepare*/ false,
            /*deadline*/ TInstant::Max(),
            /*dbCounters*/ nullptr,
            std::move(guc),
            /*applicationName*/ Nothing(),
            /*intrestedInResult*/ std::make_shared<std::atomic<bool>>(true),
            MakeIntrusive<TUserRequestContext>("replay-log-ut", "/Root", "replay-log-ut-session"))));

    // Huge timeout below is set just in case – no such waiting is expected
    const auto ev = runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(edgeActor, TDuration::Seconds(30));
    UNIT_ASSERT_C(ev, "Compile request timed out: " + sql);
    UNIT_ASSERT_C(ev->Get()->CompileResult, "CompileResult is null: " + sql);
}

void ExecuteSchemeQuery(TKikimrRunner& kikimr, const TString& query) {
    kikimr.RunCall([&] {
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return true;
    });
}

void PrepareDataQuery(TKikimrRunner& kikimr, const TString& query) {
    kikimr.RunCall([&] {
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.PrepareDataQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return true;
    });
}

void ExecuteQueryWithParams(TKikimrRunner& kikimr, const TString& query, const NYdb::TParams& params) {
    kikimr.RunCall([&] {
        auto result = kikimr.GetQueryClient()
            .ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params)
            .GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        return true;
    });
}

} // namespace

Y_UNIT_TEST_SUITE(KqpReplayLog) {
    Y_UNIT_TEST_TWIN(LegacyJsonReplayMessage, ExplicitV1) {
        auto collected = std::make_shared<TVector<TString>>();
        TKikimrSettings settings;
        settings.SetUseRealThreads(false);
        settings.SetWithSampleTables(false);
        settings.SetQueryReplayBackendFactory(std::make_shared<NTest::TTestQueryReplayBackendFactory>(collected));
        if (ExplicitV1) {
            settings.AppConfig.MutableTableServiceConfig()->SetQueryReplayVersion(NKikimrConfig::TTableServiceConfig::V1);
        }

        const TString sql = "DECLARE $id AS Int32;\nSELECT id FROM t WHERE id = $id;";
        auto types = std::make_shared<TKqpQueryId::TParameterTypes>();
        (*types)["$id"].set_type_id(Ydb::Type::INT32);
        auto guc = std::make_shared<TGUCSettings>();
        guc->Setup({{"ydb_user", "replay_test"}});
        {
            TKikimrRunner kikimr(settings);
            ExecuteSchemeQuery(kikimr, "CREATE TABLE t (id Int32, PRIMARY KEY(id))");
            CompileQuery(*kikimr.GetTestServer().GetRuntime(), sql, types, guc);
        }

        for (const auto& message : *collected) {
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(message, &json));
            if (json["query_text"].GetStringSafe() != EscapeC(sql)) {
                continue;
            }

            // Check the original wire types as well as values. In particular, table_metadata
            // is a string containing a JSON array, while parameter types and GUCs are objects.
            UNIT_ASSERT_VALUES_EQUAL(json.GetMapSafe().size(), 13);
            UNIT_ASSERT_VALUES_EQUAL(json["version"].GetStringSafe(), "1.0");
            UNIT_ASSERT(!json["query_id"].GetStringSafe().empty());
            UNIT_ASSERT(FromString<ui64>(json["created_at"].GetStringSafe()) > 0);
            UNIT_ASSERT_VALUES_EQUAL(json["query_syntax"].GetStringSafe(), "1");
            UNIT_ASSERT_VALUES_EQUAL(json["query_database"].GetStringSafe(), "/Root");
            UNIT_ASSERT_VALUES_EQUAL(json["query_cluster"].GetStringSafe(), DefaultKikimrPublicClusterName);
            UNIT_ASSERT_VALUES_EQUAL(json["query_type"].GetStringSafe(), "QUERY_TYPE_SQL_GENERIC_QUERY");
            UNIT_ASSERT(!json["query_plan"].GetStringSafe().empty());
            UNIT_ASSERT_VALUES_EQUAL(json["query_parameter_types"].GetMapSafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["query_parameter_types"]["$id"].GetStringSafe(),
                Base64Encode(types->at("$id").SerializeAsString()));
            const auto& gucJson = json["guc_settings"];
            UNIT_ASSERT_VALUES_EQUAL(gucJson.GetMapSafe().size(), 3);
            for (const auto* key : {"settings", "session_settings", "rollback_settings"}) {
                UNIT_ASSERT_VALUES_EQUAL(gucJson[key]["ydb_user"].GetStringSafe(), "replay_test");
            }

            UNIT_ASSERT_VALUES_EQUAL(json["table_meta_serialization_type"].GetUIntegerSafe(), 1);
            NJson::TJsonValue tables;
            UNIT_ASSERT(NJson::ReadJsonTree(json["table_metadata"].GetStringSafe(), &tables));
            UNIT_ASSERT_VALUES_EQUAL(tables.GetArraySafe().size(), 1);
            NKikimrKqp::TKqpTableMetadataProto table;
            UNIT_ASSERT(table.ParseFromString(Base64StrictDecode(tables.GetArraySafe().front().GetStringSafe())));
            UNIT_ASSERT_VALUES_EQUAL(table.GetName(), "/Root/t");
            UNIT_ASSERT_VALUES_EQUAL(table.ColumnsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(table.GetColumns(0).GetName(), "id");
            return;
        }
        UNIT_FAIL("Missing legacy capture for " << sql);
    }

    Y_UNIT_TEST_TWIN(OptimizerInputs, NewRbo) {
        auto collected = std::make_shared<TVector<TString>>();
        TKikimrSettings settings;
        settings.SetUseRealThreads(false);
        settings.SetWithSampleTables(false);
        settings.SetQueryReplayBackendFactory(std::make_shared<NTest::TTestQueryReplayBackendFactory>(collected));
        settings.AppConfig.MutableFeatureFlags()->SetEnableColumnStatistics(true);
        auto& service = *settings.AppConfig.MutableTableServiceConfig();
        service.SetQueryReplayVersion(NKikimrConfig::TTableServiceConfig::V2);
        service.SetEnableNewRBO(NewRbo);
        DisableRowTableDmlFallbacks(service);
        auto& spilling = settings.KqpSettings.emplace_back();
        spilling.SetName("_KqpEnableSpilling");
        spilling.SetValue("true");
        auto& overrides = settings.KqpSettings.emplace_back();
        overrides.SetName("OptOverrideStatistics");
        overrides.SetValue(R"({"/Root/t":{"n_rows":123,"byte_size":4567},"/Root/unrelated":{"n_rows":9}})");

        const TString sql = "SELECT id FROM t WHERE a = 1 AND b = 2 ORDER BY id LIMIT 2";
        {
            TKikimrRunner kikimr(settings);
            ExecuteSchemeQuery(kikimr, R"(
                CREATE TABLE t (
                    id Int32, a Int32, b Int32,
                    INDEX by_a GLOBAL ON (a),
                    INDEX by_b GLOBAL ON (b),
                    PRIMARY KEY(id)
                )
            )");
            CompileQuery(*kikimr.GetTestServer().GetRuntime(), sql);
        }
        for (const auto& message : *collected) {
            NKikimrKqp::TQueryReplay replay;
            UNIT_ASSERT(replay.ParseFromString(message));
            if (replay.GetQueryText() != sql) {
                continue;
            }
            UNIT_ASSERT(replay.HasFeatureFlags() && replay.GetFeatureFlags().GetEnableColumnStatistics());
            UNIT_ASSERT(replay.HasTableServiceConfig());
            UNIT_ASSERT_VALUES_EQUAL(replay.GetTableServiceConfig().GetEnableNewRBO(), NewRbo);
            UNIT_ASSERT(!replay.GetTableServiceConfig().GetEnableFallbackOnRowTables());
            UNIT_ASSERT(replay.GetKqpEnableSpilling());
            UNIT_ASSERT_VALUES_EQUAL(replay.HasColumnStatistics(), NewRbo);
            if (NewRbo) {
                UNIT_ASSERT_VALUES_EQUAL(replay.GetNewRboTableInputs().size(), 1);
                const auto& inputs = replay.GetNewRboTableInputs().at("/Root/t");
                UNIT_ASSERT_VALUES_EQUAL(inputs.GetOverrideRows(), 123);
                UNIT_ASSERT_VALUES_EQUAL(inputs.GetOverrideBytes(), 4567);
                UNIT_ASSERT(AnyOf(replay.GetNewRboRuleFirings(), [](const auto& firing) {
                    return firing.GetStageName() == "Logical rewrites II"
                        && firing.GetRuleName() == "Push limit into sort operator";
                }));

                const auto& stats = replay.GetColumnStatistics();
                UNIT_ASSERT_VALUES_EQUAL(stats.GetFormatVersion(), 1);
                const auto& requests = stats.GetTables().at("/Root/t");
                UNIT_ASSERT_VALUES_EQUAL(requests.RequestedCountMinSketchSize(), 2);
                UNIT_ASSERT_VALUES_EQUAL(requests.RequestedSimpleColumnSize(), 2);

                UNIT_ASSERT(replay.TableMetadataSize());
                const auto& table = replay.GetTableMetadata(0);
                UNIT_ASSERT_VALUES_EQUAL(table.IndexesSize(), 2);
                UNIT_ASSERT_VALUES_EQUAL(table.SecondaryGlobalIndexMetadataSize(), 2);
                THashSet<TString> paths;
                for (const auto& index : table.GetSecondaryGlobalIndexMetadata()) {
                    paths.insert(index.GetName());
                    UNIT_ASSERT_VALUES_EQUAL(index.ColumnsSize(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(index.KeyColunmNamesSize(), 2);
                    UNIT_ASSERT(index.HasRecordsCount() && index.HasDataSize() && index.HasStatsLoaded());
                }
                UNIT_ASSERT(paths.contains("/Root/t/by_a/indexImplTable"));
                UNIT_ASSERT(paths.contains("/Root/t/by_b/indexImplTable"));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(replay.NewRboRuleFiringsSize(), 0);
            }
            return;
        }
        UNIT_FAIL("Missing capture for " << sql);
    }

    Y_UNIT_TEST(ReplayStatisticsRoundTrip) {
        NYql::TTypeAnnotationContext input;
        TReplayHistograms histograms;
        const TString index = "/Root/t/by_a/indexImplTable";
        for (const TString& path : TVector<TString>{"/Root/t", index}) {
            auto& stats = input.ColumnStatisticsByTableName[path];
            stats = MakeIntrusive<NYql::TOptimizerStatistics::TColumnStatMap>();
            auto& column = stats->Data["a"];
            column.Type = "Int32";
            column.HyperLogLog = path == index ? 17.0 : 0.0;
            column.NumUniqueVals = 123;
            column.CountMinSketch.reset(TCountMinSketch::Create());
            column.CountMinSketch->Count("v", 1);
            auto histogram = std::make_shared<TEqWidthHistogram>(2, EHistogramValueType::Int32);
            histogram->InitializeBuckets(i32{0}, i32{10});
            histogram->AddElement(i32{3});
            if (path == index) {
                histogram->AddElement(i32{7});
            }
            column.EqWidthHistogramEstimator = MakeHistogramEstimator(histogram, &histograms);

            auto& tuple = stats->MultiData[NYql::MakeMultiColumnKey({"a", "id"})];
            tuple.Columns = {"a", "id"};
            tuple.Types = {"Int32", "Uint64"};
            tuple.CountMinSketch = column.CountMinSketch;
            TEqHeightHistogramResult result;
            result.SetNumBuckets(1);
            result.SetTotalCount(5);
            auto* bucket = result.AddBuckets();
            bucket->SetUpperBound("x");
            bucket->SetCumulativeCount(5);
            tuple.EqHeightHistogram = std::make_shared<TEqHeightHistogram>(result);
        }

        NKikimrKqp::TReplayColumnStatistics encoded, decoded;
        SaveReplayStatistics(input, encoded, histograms);
        UNIT_ASSERT(decoded.ParseFromString(encoded.SerializeAsString()));
        NYql::TTypeAnnotationContext output;
        TReplayHistograms restored;
        RestoreReplayStatistics(decoded, output, &restored);
        NKikimrKqp::TReplayColumnStatistics recaptured;
        SaveReplayStatistics(output, recaptured, restored);
        for (const auto& [path, original] : input.ColumnStatisticsByTableName) {
            const auto& stats = *output.ColumnStatisticsByTableName.at(path);
            const auto& column = stats.Data.at("a");
            UNIT_ASSERT_VALUES_EQUAL(column.Type, "Int32");
            UNIT_ASSERT(column.HyperLogLog == original->Data.at("a").HyperLogLog);
            UNIT_ASSERT(column.NumUniqueVals == 123);
            UNIT_ASSERT_VALUES_EQUAL(column.CountMinSketch->Probe("v", 1), 1);
            UNIT_ASSERT(column.EqWidthHistogramEstimator);
            UNIT_ASSERT_VALUES_EQUAL(column.EqWidthHistogramEstimator->EstimateLessOrEqual<i32>(11), path == index ? 2 : 1);
            UNIT_ASSERT_VALUES_EQUAL(recaptured.GetTables().at(path).GetColumns().at("a").GetEqWidthHistogram(),
                                     encoded.GetTables().at(path).GetColumns().at("a").GetEqWidthHistogram());
            const auto& tuple = stats.MultiData.at(NYql::MakeMultiColumnKey({"a", "id"}));
            UNIT_ASSERT_VALUES_EQUAL(tuple.Types.at(1), "Uint64");
            UNIT_ASSERT_VALUES_EQUAL(tuple.CountMinSketch->Probe("v", 1), 1);
            UNIT_ASSERT_VALUES_EQUAL(tuple.EqHeightHistogram->EstimateLessOrEqual("x"), 5);
        }
        (*(*decoded.MutableTables())[index].MutableColumns())["a"].SetCountMinSketch("bad");
        UNIT_ASSERT_EXCEPTION_CONTAINS(RestoreReplayStatistics(decoded, output), yexception, "Truncated replay sketch");
    }

    Y_UNIT_TEST_TWIN(SensitiveQueriesAreNotWrittenToReplayLog, CompileCacheV2) {
        auto collected = std::make_shared<TVector<TString>>();
        auto replayFactory = std::make_shared<NTest::TTestQueryReplayBackendFactory>(collected);

        const TString secretValue = "secret-value-rand-value-mf83ezDr7";

        const TString createTableQuery = "CREATE TABLE t (id Int32, PRIMARY KEY(id))";
        const TString createSecretQuery = TStringBuilder()
            << "CREATE SECRET s WITH (VALUE = '" << secretValue << "')";
        const TString alterSecretQuery = TStringBuilder()
            << "ALTER SECRET s WITH (VALUE = '" << secretValue << "')";
        const TString createSecretParamQuery = R"(
            DECLARE $value AS Utf8;
            CREATE SECRET s_param WITH (value = $value);
        )";
        const TString alterSecretParamQuery = R"(
            DECLARE $value AS Utf8;
            ALTER SECRET s_param WITH (value = $value);
        )";
        const TString selectQuery = "SELECT id FROM t";

        {
            TKikimrSettings settings;
            settings.SetUseRealThreads(false);
            settings.SetQueryReplayBackendFactory(replayFactory);
            settings.AppConfig.MutableTableServiceConfig()->SetQueryReplayVersion(NKikimrConfig::TTableServiceConfig::V2);
            settings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);

            TKikimrRunner kikimr(settings);
            auto& runtime = *kikimr.GetTestServer().GetRuntime();

            ExecuteSchemeQuery(kikimr, createTableQuery);
            CompileQuery(runtime, createTableQuery);
            PrepareDataQuery(kikimr, selectQuery);

            CompileQuery(runtime, createSecretQuery);
            ExecuteSchemeQuery(kikimr, createSecretQuery);
            CompileQuery(runtime, alterSecretQuery);
            ExecuteSchemeQuery(kikimr, alterSecretQuery);

            ExecuteQueryWithParams(
                kikimr,
                createSecretParamQuery,
                NYdb::TParamsBuilder().AddParam("$value").Utf8(secretValue).Build().Build());
            ExecuteQueryWithParams(
                kikimr,
                alterSecretParamQuery,
                NYdb::TParamsBuilder().AddParam("$value").Utf8(secretValue).Build().Build());
        }

        bool sawCreate = false;
        bool sawSelect = false;
        for (const auto& message : *collected) {
            NKikimrKqp::TQueryReplay replay;
            UNIT_ASSERT(replay.ParseFromString(message));
            UNIT_ASSERT(replay.GetFormatVersion() == NKikimrKqp::TQueryReplay::V2);
            UNIT_ASSERT(!message.Contains(secretValue));
            UNIT_ASSERT(!replay.GetQueryText().Contains("SECRET"));
            sawCreate |= replay.GetQueryText().Contains(createTableQuery);
            if (replay.GetQueryText().Contains(selectQuery)) {
                sawSelect = true;
                UNIT_ASSERT(replay.TableMetadataSize() > 0);
                UNIT_ASSERT(replay.HasQueryPlan());
            }
        }
        UNIT_ASSERT(sawCreate);
        UNIT_ASSERT(sawSelect);
    }
}

} // namespace NKikimr::NKqp
