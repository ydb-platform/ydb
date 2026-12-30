#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/counters/kqp_counters.h>

#include <util/system/fs.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {

TKikimrSettings AppSettings(const TCapturedLog& logStream, const NKikimrConfig::TAppConfig& appConfig) {
    TKikimrSettings serverSettings(appConfig);
    serverSettings.LogCapture = logStream;

    return serverSettings;
}

void FillTableWithData(NQuery::TQueryClient& db, ui64 numRows=300) {
    for (ui32 i = 0; i < numRows; ++i) {
        auto result = db.ExecuteQuery(Sprintf(R"(
            --!syntax_v1
            REPLACE INTO `/Root/KeyValue` (Key, Value) VALUES (%d, "%s")
        )", i, TString(200000 + i, 'a' + (i % 26)).c_str()), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }
}

void RunTestForQuery(const std::string& query, const std::string& expectedLog, bool enabledLogs,
                     const NKikimrConfig::TAppConfig& appConfig = {}) {
    TCapturedLog logsStream;
    {
        Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;
        TKikimrRunner kikimr(AppSettings(logsStream, appConfig));

        if (enabledLogs) {
            kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_TASKS_RUNNER, NActors::NLog::PRI_DEBUG);
        }

        auto db = kikimr.GetQueryClient();

        FillTableWithData(db);

        auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
        auto planres = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
        Cerr << planres.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(planres.GetStatus(), EStatus::SUCCESS, planres.GetIssues().ToString());

        Cerr << planres.GetStats()->GetAst() << Endl;

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TString output = FormatResultSetYson(result.GetResultSet(0));
        Cout << output << Endl;
    }

    TStringStream input(logsStream.Snapshot());
    bool hasExpectedLog = false;
    TString line;
    while (input.ReadLine(line)) {
        if (line.Contains(expectedLog)) {
            hasExpectedLog = true;
            break;
        }
    }
    UNIT_ASSERT(hasExpectedLog == enabledLogs);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(KqpScanLogs) {

Y_UNIT_TEST_TWIN(WideCombine, EnabledLogs) {
    auto query = R"(
        --!syntax_v1
        select count(t.Key) from `/Root/KeyValue` as t group by t.Value
    )";

    RunTestForQuery(query, "[DqHashCombine]", EnabledLogs);
}

Y_UNIT_TEST_QUAD(GraceJoin, EnabledLogs, NewRbo) {
    auto query = R"(
        --!syntax_v1
        PRAGMA ydb.CostBasedOptimizationLevel='0';
        PRAGMA ydb.HashJoinMode='graceandself';
        select t1.Key, t1.Value, t2.Key, t2.Value
        from `/Root/KeyValue` as t1 full join `/Root/KeyValue` as t2 on t1.Value = t2.Value
        order by t1.Value
    )";

    RunTestForQuery(query, NewRbo ? "[BlockHashJoin]" : "[GraceJoin]", EnabledLogs, RowTableJoinPlanConfig(NewRbo));
}

Y_UNIT_TEST(ReadDecimalWithTraceLogs) {
    TKikimrRunner kikimr;
    kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPUTE, NActors::NLog::PRI_TRACE);

    auto db = kikimr.GetQueryClient();

    auto result = db.ExecuteQuery(R"(
        CREATE TABLE `/Root/DecimalTable` (
            Key Uint64 NOT NULL,
            Value Decimal(22, 2),
            PRIMARY KEY (Key)
        );
    )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    result = db.ExecuteQuery(R"(
        UPSERT INTO `/Root/DecimalTable` (Key, Value) VALUES (1u, CAST("1.25" AS Decimal(22, 2)));
    )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    result = db.ExecuteQuery(R"(
        SELECT Value FROM `/Root/DecimalTable`;
    )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson(R"([[["1.25"]]])", FormatResultSetYson(result.GetResultSet(0)));
}


} // suite

} // namespace NKqp
} // namespace NKikimr
