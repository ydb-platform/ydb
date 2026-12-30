#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_scripting.h>

#include <type_traits>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

Y_UNIT_TEST_SUITE(KqpPragma) {
    Y_UNIT_TEST_TWIN(RboFallbackIssueFiltering, SdkIssues) {
        using TIssue = std::conditional_t<SdkIssues, NYdb::NIssue::TIssue, NYql::TIssue>;
        using TIssues = std::conditional_t<SdkIssues, NYdb::NIssue::TIssues, NYql::TIssues>;
        using TSeverity = decltype(TIssue().GetSeverity());

        TIssue fallback("Compilation with the new RBO failed: unsupported query");
        fallback.SetCode(NYql::DEFAULT_ERROR, static_cast<TSeverity>(NYql::TSeverityIds::S_INFO));
        UNIT_ASSERT(IssuesWithoutRboFallback(TIssues{fallback}).Empty());

        TIssue wrapper("Execution");
        wrapper.SetCode(NYql::TIssuesIds::CORE_EXEC, static_cast<TSeverity>(NYql::TSeverityIds::S_INFO));
        wrapper.AddSubIssue(MakeIntrusive<TIssue>(fallback));
        UNIT_ASSERT(IssuesWithoutRboFallback(TIssues{wrapper}).Empty());
        UNIT_ASSERT_VALUES_EQUAL(wrapper.GetSubIssues().size(), 1);

        TIssue warning("An unrelated warning");
        warning.SetCode(1108, static_cast<TSeverity>(NYql::TSeverityIds::S_WARNING));
        wrapper.AddSubIssue(MakeIntrusive<TIssue>(warning));
        TIssue expected;
        expected.CopyWithoutSubIssues(wrapper);
        expected.AddSubIssue(MakeIntrusive<TIssue>(warning));
        UNIT_ASSERT_VALUES_EQUAL(IssuesWithoutRboFallback(TIssues{wrapper}).ToString(), TIssues{expected}.ToString());
        UNIT_ASSERT_VALUES_EQUAL(wrapper.GetSubIssues().size(), 2);

        // Matching text at warning/error severity is not a fallback notification.
        for (const auto severity : {NYql::TSeverityIds::S_WARNING, NYql::TSeverityIds::S_ERROR}) {
            fallback.SetCode(NYql::DEFAULT_ERROR, static_cast<TSeverity>(severity));
            UNIT_ASSERT_VALUES_EQUAL(IssuesWithoutRboFallback(TIssues{fallback}).ToString(), TIssues{fallback}.ToString());
        }

        TIssue info("An unrelated informational diagnostic");
        info.SetCode(NYql::DEFAULT_ERROR, static_cast<TSeverity>(NYql::TSeverityIds::S_INFO));
        UNIT_ASSERT_VALUES_EQUAL(IssuesWithoutRboFallback(TIssues{info}).ToString(), TIssues{info}.ToString());
    }

    Y_UNIT_TEST(Auth) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q_(R"(
            PRAGMA kikimr.Auth = "default_kikimr";
            SELECT * FROM `/Root/KeyValue` WHERE Key = 1;
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::GENERIC_ERROR);
        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_PRAGMA_NOT_SUPPORTED));
    }

    Y_UNIT_TEST(ResetPerQuery) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(R"(
            PRAGMA kikimr.EnableSystemColumns = "true";

            SELECT COUNT(_yql_partition_id) FROM `/Root/KeyValue` WHERE Key = 1;
        )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT(result.IsSuccess());
        CompareYson(R"([[1u]])", FormatResultSetYson(result.GetResultSet(0)));

        result = session.ExecuteDataQuery(R"(
            SELECT COUNT(_yql_partition_id) FROM `/Root/KeyValue` WHERE Key = 1;
        )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::GENERIC_ERROR);
        UNIT_ASSERT(HasIssue(result.GetIssues(), NYql::TIssuesIds::CORE_TYPE_ANN));
    }

    Y_UNIT_TEST_TWIN(WindowFunctionsV2Override, NewRbo) {
        for (const bool serviceDefault : {false, true}) {
            auto appConfig = RowTableJoinPlanConfig(NewRbo);
            appConfig.MutableTableServiceConfig()->SetEnableWindowFunctionsV2(serviceDefault);

            TKikimrRunner kikimr(appConfig);
            auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

            const auto usesV2Plan = [&](TMaybe<bool> pragmaValue) {
                TStringBuilder query;
                query << "--!syntax_v1\n";
                if (pragmaValue) {
                    query << "PRAGMA ydb.WindowFunctionsV2 = \""
                          << (*pragmaValue ? "true" : "false") << "\";\n";
                }
                if (NewRbo) {
                    // Ordered windows use WideSort in both modes. A full partition SUM changes plans.
                    query << "SELECT Key, SUM(Data) OVER (PARTITION BY Text) AS total FROM `/Root/EightShard`;";
                } else {
                    query << "SELECT Key, Text,\n"
                          << "    row_number() OVER (PARTITION BY Text ORDER BY Key) AS rn\n"
                          << "FROM `/Root/EightShard`\n"
                          << "WHERE Text = 'Value2';\n";
                }

                auto result = session.ExplainDataQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                const TString ast{result.GetAst()};
                const bool hasV2 = NewRbo
                    ? ast.Contains("DqPhyHashCombine") && ast.Contains("BlockHashJoinCore")
                    : ast.Contains("WideSort") && ast.Contains("Chopper");
                const bool hasV1 = NewRbo ? ast.Contains("WideChopper") && ast.Contains("Fold1") : ast.Contains("SqueezeToDict");
                UNIT_ASSERT_C(hasV2 != hasV1, ast);
                return hasV2;
            };

            UNIT_ASSERT_VALUES_EQUAL(usesV2Plan(Nothing()), serviceDefault);
            UNIT_ASSERT_VALUES_EQUAL(usesV2Plan(!serviceDefault), !serviceDefault);
            UNIT_ASSERT_VALUES_EQUAL(usesV2Plan(Nothing()), serviceDefault);
        }
    }

    Y_UNIT_TEST(NewRboPhysicalStagePeepholeOverride) {
        for (const bool serviceDefault : {false, true}) {
            NKikimrConfig::TAppConfig appConfig;
            auto* tableServiceConfig = appConfig.MutableTableServiceConfig();
            tableServiceConfig->SetEnableNewRBO(true);
            tableServiceConfig->SetEnableFallbackToYqlOptimizer(false);
            // Exercise NewRBO's peephole setting on row tables.
            tableServiceConfig->SetEnableFallbackOnRowTables(false);
            if (!serviceDefault) {
                tableServiceConfig->SetEnableNewRBOPhysicalStagePeephole(false);
            }

            TKikimrSettings settings(appConfig);
            settings.SetWithSampleTables(false);
            TKikimrRunner kikimr(settings);
            kikimr.GetTestClient().CreateTable("/Root", R"(
                Name: "PragmaTable"
                Columns { Name: "Key", Type: "Uint64" }
                Columns { Name: "Value", Type: "Uint64" }
                KeyColumnNames: ["Key"]
                UniformPartitionsCount: 2
            )");
            auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

            const auto hasWideChannels = [&](TMaybe<bool> pragmaValue) {
                TStringBuilder query;
                if (pragmaValue) {
                    query << "PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = \""
                          << (*pragmaValue ? "true" : "false") << "\";\n";
                }
                query << "SELECT COUNT(*) FROM `/Root/PragmaTable`;";

                auto result = session.ExplainDataQuery(query).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                return TString(result.GetAst()).Contains("_wide_channels");
            };

            UNIT_ASSERT_VALUES_EQUAL(hasWideChannels(Nothing()), serviceDefault);
            UNIT_ASSERT_VALUES_EQUAL(hasWideChannels(!serviceDefault), !serviceDefault);
            UNIT_ASSERT_VALUES_EQUAL(hasWideChannels(Nothing()), serviceDefault);
        }
    }

    Y_UNIT_TEST_TWIN(NewRboPhysicalStagePeepholeUnionAll, Peephole) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        // Exercise NewRBO's peephole setting on row tables in both variants.
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto scheme = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t_repro` (k Uint64 NOT NULL, PRIMARY KEY(k));
        )").GetValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());
        auto rows = TValueBuilder().BeginList()
            .AddListItem().BeginStruct().AddMember("k").Uint64(1).EndStruct()
            .AddListItem().BeginStruct().AddMember("k").Uint64(2).EndStruct()
            .EndList().Build();
        auto upsert = kikimr.GetTableClient().BulkUpsert("/Root/t_repro", std::move(rows)).GetValueSync();
        UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());

        const TString pragma = TStringBuilder()
            << "PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = \""
            << (Peephole ? "true" : "false") << "\";\n";
        const TString source = R"(
            ((SELECT k FROM `/Root/t_repro`) UNION ALL (SELECT k FROM `/Root/t_repro`))
        )";
        for (const auto& [projection, expected] : TVector<std::pair<TString, TString>>{
            {"*", R"([[1u];[1u];[2u];[2u]])"},
            {"COUNT(*) AS cnt", R"([[4u]])"},
        }) {
            const TString query = pragma + "SELECT " + projection + " FROM " + source + ";";
            auto result = session.ExecuteDataQuery(
                query, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)));

            auto queryResult = kikimr.GetQueryClient().ExecuteQuery(
                query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
            CompareYsonUnordered(expected, FormatResultSetYson(queryResult.GetResultSet(0)));
        }
    }

    Y_UNIT_TEST(OrderedColumns) {
        TKikimrRunner kikimr;
        NYdb::NScripting::TScriptingClient client(kikimr.GetDriver());

        auto result = client.ExecuteYqlScript(R"(
            --!syntax_v1
            CREATE TABLE `/Root/NewTable` (
                Column3 Uint32,
                Column2 Uint32,
                Column1 Uint32,
                PRIMARY KEY (Column1)
            );
            COMMIT;

            INSERT INTO `/Root/NewTable` (Column1, Column2, Column3) VALUES (1, 2, 3);
            COMMIT;

            PRAGMA OrderedColumns;
            SELECT * FROM `/Root/NewTable`;
        )").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[3u];[2u];[1u]]
        ])", FormatResultSetYson(result.GetResultSet(0)));
    }

    Y_UNIT_TEST(Warning) {
        TKikimrRunner kikimr;
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(Q1_(R"(
            PRAGMA Warning("disable", "1108");

            SELECT * FROM `/Root/KeyValue` WHERE Key IN (1, 2);
        )"), TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_C(IssuesWithoutRboFallback(result.GetIssues()).Empty(), result.GetIssues().ToString());
    }

    Y_UNIT_TEST(MatchRecognizeWithTimeOrderRecoverer) {
        TKikimrSettings settings;
        settings.AppConfig.MutableQueryServiceConfig()->SetEnableMatchRecognize(true);

        TKikimrRunner kikimr(settings);
        NYdb::NScripting::TScriptingClient client(kikimr.GetDriver());

        auto result = client.ExecuteYqlScript(R"(
            PRAGMA FeatureR010="prototype";

            CREATE TABLE `/Root/NewTable` (
                dt Uint64,
                value String,
                PRIMARY KEY (dt)
            );
            COMMIT;

            INSERT INTO `/Root/NewTable` (dt, value) VALUES 
                (1, 'value1'), (2, 'value2'), (3, 'value3'), (4, 'value4');
            COMMIT;
            
            SELECT * FROM (SELECT dt, value FROM `/Root/NewTable`)
                MATCH_RECOGNIZE(
                    ORDER BY CAST(dt as Timestamp)
                    MEASURES
                        LAST(V1.dt) as v1,
                        LAST(V4.dt) as v4
                    ONE ROW PER MATCH
                    PATTERN (V1 V* V4)
                    DEFINE 
                        V1 as V1.value = "value1",
                        V as True,
                        V4 as V4.value = "value4" 
                );
        )").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([
            [[1u];[4u]];
        ])", FormatResultSetYson(result.GetResultSet(0)));
    }

    Y_UNIT_TEST(MatchRecognizeWithoutTimeOrderRecoverer) {
        TKikimrSettings settings;
        settings.AppConfig.MutableQueryServiceConfig()->SetEnableMatchRecognize(true);

        TKikimrRunner kikimr(settings);
        NYdb::NScripting::TScriptingClient client(kikimr.GetDriver());

        auto result = client.ExecuteYqlScript(R"(
            PRAGMA FeatureR010="prototype";
            PRAGMA config.flags("MatchRecognizeStream", "disable");

            CREATE TABLE `/Root/NewTable` (
                dt Uint64,
                value String,
                PRIMARY KEY (dt)
            );
            COMMIT;

            INSERT INTO `/Root/NewTable` (dt, value) VALUES 
                (1, 'value1'), (2, 'value2'), (3, 'value3'), (4, 'value4');
            COMMIT;

            SELECT * FROM (SELECT dt, value FROM `/Root/NewTable`)
                MATCH_RECOGNIZE(
                    ORDER BY CAST(dt as Timestamp)
                    MEASURES
                        LAST(V1.dt) as v1,
                        LAST(V4.dt) as v4
                    ONE ROW PER MATCH
                    PATTERN (V1 V* V4)
                    DEFINE 
                        V1 as V1.value = "value1",
                        V as True,
                        V4 as V4.value = "value4" 
                );
        )").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([
            [[1u];[4u]];
        ])", FormatResultSetYson(result.GetResultSet(0)));
    }

    Y_UNIT_TEST(DecimalCommonTypeConversionMode) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetQueryClient();

        auto result = client.ExecuteQuery(R"(
            PRAGMA config.flags("DecimalCommonTypeConversionMode", "with_common_type_fixup");
            SELECT Decimal("1.234", 4, 3) + Decimal("1234567.89", 9, 2);
        )", NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser(0).GetDecimal().ToString(), "1234569.124");
        UNIT_ASSERT(!parser.TryNextRow());
    }
}

} // namspace NKqp
} // namespace NKikimr
