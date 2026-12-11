#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;

Y_UNIT_TEST_SUITE(KqpRboCompatibility) {
    Y_UNIT_TEST_TWIN(SafeCastOptionalResults, PhysicalStagePeephole) {
        for (bool compilerOptimizations : {false, true}) {
            NKikimrConfig::TAppConfig appConfig;
            appConfig.MutableTableServiceConfig()->SetEnableCompilerOptimizations(compilerOptimizations);
            appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
            appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
            appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
            appConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(PhysicalStagePeephole);
            TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

            const auto params = TParamsBuilder()
                .AddParam("$rows")
                    .BeginList()
                        .AddListItem().BeginStruct()
                            .AddMember("value").Decimal(TDecimalValue("42", 7, 0))
                            .AddMember("number").Int32(42)
                            .AddMember("text").String("42")
                            .AddMember("nullable").OptionalInt32(42)
                        .EndStruct()
                        .AddListItem().BeginStruct()
                            .AddMember("value").Decimal(TDecimalValue("42", 7, 0))
                            .AddMember("number").Int32(-7)
                            .AddMember("text").String("invalid")
                            .AddMember("nullable").OptionalInt32(std::nullopt)
                        .EndStruct()
                    .EndList()
                .Build()
                .Build();
            const auto result = kikimr.GetQueryClient().ExecuteQuery(R"(
                DECLARE $rows AS List<Struct<value:Decimal(7,0),number:Int32,text:String,nullable:Int32?>>;
                SELECT
                    CAST(value AS Decimal(7,0)?) AS value,
                    CAST(number AS Decimal(7,0)?) AS numeric_decimal,
                    CAST(number AS String?) AS numeric_string,
                    CAST(text AS Decimal(7,0)?) AS parsed_decimal,
                    CAST(value AS Decimal(7,0)??) AS nested_decimal,
                    CAST(nullable AS String??) AS nested_string
                FROM AS_TABLE($rows) ORDER BY number DESC;
            )", NQuery::TTxControl::NoTx(), params).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& resultSet = result.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);
            const TVector<TString> types = {"Decimal(7,0)?", "Decimal(7,0)?", "String?",
                "Decimal(7,0)?", "Decimal(7,0)??", "String??"};
            for (size_t column = 0; column < types.size(); ++column) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.GetColumnsMeta()[column].Type.ToString(), types[column]);
            }
            TResultSetParser parser(resultSet);
            for (const bool present : {true, false}) {
                UNIT_ASSERT(parser.TryNextRow());
                const auto value = parser.ColumnParser(0).GetOptionalDecimal();
                UNIT_ASSERT(value);
                UNIT_ASSERT_VALUES_EQUAL(value->ToString(), "42");
                const auto numeric = parser.ColumnParser(1).GetOptionalDecimal();
                UNIT_ASSERT(numeric);
                UNIT_ASSERT_VALUES_EQUAL(numeric->ToString(), present ? "42" : "-7");
                const auto text = parser.ColumnParser(2).GetOptionalString();
                UNIT_ASSERT(text);
                UNIT_ASSERT_VALUES_EQUAL(*text, present ? "42" : "-7");
                const auto parsed = parser.ColumnParser(3).GetOptionalDecimal();
                UNIT_ASSERT_VALUES_EQUAL(parsed.has_value(), present);
                if (parsed) {
                    UNIT_ASSERT_VALUES_EQUAL(parsed->ToString(), "42");
                }
                auto& nestedDecimal = parser.ColumnParser(4);
                nestedDecimal.OpenOptional();
                UNIT_ASSERT(!nestedDecimal.IsNull());
                const auto decimal = nestedDecimal.GetOptionalDecimal();
                UNIT_ASSERT(decimal);
                UNIT_ASSERT_VALUES_EQUAL(decimal->ToString(), "42");
                auto& nestedString = parser.ColumnParser(5);
                nestedString.OpenOptional();
                UNIT_ASSERT(!nestedString.IsNull());
                const auto string = nestedString.GetOptionalString();
                UNIT_ASSERT_VALUES_EQUAL(string.has_value(), present);
                if (string) {
                    UNIT_ASSERT_VALUES_EQUAL(*string, "42");
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(ManyJoinsWithDecimalRanges, CompilerOptimizations) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableCompilerOptimizations(CompilerOptimizations);
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

        // Filtering each joined table by a non-nullable decimal key produces
        // optional casts in the read ranges.
        constexpr ui32 JoinCount = 90;
        TStringBuilder schema;
        for (ui32 i = 0; i <= JoinCount; ++i) {
            schema << "CREATE TABLE `/Root/t" << i << "` ("
                << "scope Decimal(7,0) NOT NULL, key Uint64 NOT NULL, value String,"
                << "PRIMARY KEY (scope, key));\n";
        }
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto created = session.ExecuteSchemeQuery(schema).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        TStringBuilder query;
        query << "SELECT t0.key";
        for (ui32 i = 1; i <= JoinCount; ++i) {
            query << ", t" << i << ".value AS value" << i;
        }
        query << " FROM `/Root/t0` AS t0\n";
        for (ui32 i = 1; i <= JoinCount; ++i) {
            query << "LEFT JOIN (SELECT key, value FROM `/Root/t" << i
                << "` WHERE scope = CAST('0' AS Decimal(7,0))) AS t" << i
                << " ON t0.key = t" << i << ".key\n";
        }
        const auto counters = TKqpCounters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters).GetKqpCounters();
        const auto successes = counters->GetCounter("Compilation/NewRBO/Success");
        const auto failures = counters->GetCounter("Compilation/NewRBO/Failed");
        const auto successesBefore = successes->Val();
        const auto failuresBefore = failures->Val();
        const auto result = kikimr.GetQueryClient().ExecuteQuery(query, NQuery::TTxControl::NoTx(),
            NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats() && result.GetStats()->GetPlan());
        UNIT_ASSERT(!result.GetStats()->GetPlan()->empty());
        UNIT_ASSERT_VALUES_EQUAL(successes->Val(), successesBefore + 1);
        UNIT_ASSERT_VALUES_EQUAL(failures->Val(), failuresBefore);
    }
}

} // namespace
} // namespace NKikimr::NKqp
