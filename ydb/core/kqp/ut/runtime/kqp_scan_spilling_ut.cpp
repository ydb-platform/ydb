#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/counters/kqp_counters.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <util/folder/dirut.h>
#include <util/system/fs.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;


namespace {

NKikimrConfig::TAppConfig AppCfg() {
    NKikimrConfig::TAppConfig appCfg;

    auto* ts = appCfg.MutableTableServiceConfig();
    ts->SetEnableQueryServiceSpilling(true);

    auto* rm = ts->MutableResourceManager();

    rm->SetChannelBufferSize(50);
    rm->SetMinChannelBufferSize(50);
    rm->SetMkqlLightProgramMemoryLimit(100 << 20);
    rm->SetMkqlHeavyProgramMemoryLimit(100 << 20);

    auto* spilling = appCfg.MutableTableServiceConfig()->MutableSpillingServiceConfig()->MutableLocalFileConfig();
    spilling->SetEnable(true);
    spilling->SetRoot("./spilling/");
    MakeDirIfNotExist("./spilling");

    return appCfg;
}

NKikimrConfig::TAppConfig AppCfgLowComputeLimits(double reasonableTreshold, bool enableSpilling=true, bool limitFileSize=false) {
    NKikimrConfig::TAppConfig appCfg;

    auto* ts = appCfg.MutableTableServiceConfig();
    ts->SetEnableQueryServiceSpilling(enableSpilling);
    ts->SetEnableSpillingInHashJoinShuffleConnections(false);

    auto* rm = ts->MutableResourceManager();
    rm->SetMkqlLightProgramMemoryLimit(100);
    rm->SetMkqlHeavyProgramMemoryLimit(300);
    rm->SetSpillingPercent(reasonableTreshold);

    auto* spilling = ts->MutableSpillingServiceConfig()->MutableLocalFileConfig();

    spilling->SetEnable(enableSpilling);
    spilling->SetRoot("./spilling/");
    MakeDirIfNotExist("./spilling");
    if (limitFileSize) {
        spilling->SetMaxTotalSize(1);
    }

    return appCfg;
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

constexpr auto SimpleGraceJoinWithSpillingQuery = R"(
        --!syntax_v1
        PRAGMA ydb.EnableSpillingNodes="GraceJoin";
        PRAGMA ydb.CostBasedOptimizationLevel='0';
        PRAGMA ydb.HashJoinMode='graceandself';
        select t1.Key, t1.Value, t2.Key, t2.Value
        from `/Root/KeyValue` as t1 full join `/Root/KeyValue` as t2 on t1.Value = t2.Value
        order by t1.Value
    )";

constexpr auto SimpleWideSortWithSpillingQuery = R"(
        --!syntax_v1
        PRAGMA ydb.EnableSpillingNodes="WideSort";
        SELECT Key, Value,
            ROW_NUMBER() OVER (PARTITION BY Key ORDER BY Value) as rn
        FROM `/Root/KeyValue`
        ORDER BY Key, Value
    )";

void FillTableWithManyRows(TKikimrRunner& kikimr, ui64 numRows=2000, ui64 valueSize=10000) {
    auto client = kikimr.GetTableClient();
    const ui64 batchSize = 500;
    for (ui64 batch = 0; batch < numRows; batch += batchSize) {
        auto rowsBuilder = NYdb::TValueBuilder();
        rowsBuilder.BeginList();
        for (ui64 i = batch; i < batch + batchSize && i < numRows; ++i) {
            rowsBuilder.AddListItem()
                .BeginStruct()
                .AddMember("Key")
                    .OptionalUint64(i)
                .AddMember("Value")
                    .OptionalString(TString(valueSize, 'a' + (i % 26)))
                .EndStruct();
        }
        rowsBuilder.EndList();
        auto result = client.BulkUpsert("/Root/KeyValue", rowsBuilder.Build()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(KqpScanSpilling) {

Y_UNIT_TEST(SpillingPragmaParseError) {
    Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;
    TKikimrRunner kikimr(AppCfg());

    auto db = kikimr.GetQueryClient();
    auto query = R"(
        --!syntax_v1
        PRAGMA ydb.EnableSpillingNodes="GraceJoin1";
        select t1.Key, t1.Value, t2.Key, t2.Value
        from `/Root/KeyValue` as t1 full join `/Root/KeyValue` as t2 on t1.Value = t2.Value
        order by t1.Value
    )";

    auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
    auto planres = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(planres.GetStatus(), EStatus::GENERIC_ERROR, planres.GetIssues().ToString());
}

Y_UNIT_TEST_QUAD(SpillingInRuntimeNodes, EnabledSpilling, EnableComputeSchedulerMemory) {
    double reasonableTreshold = EnabledSpilling ? 0.01 : 100;
    Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;
    auto appCfg = AppCfgLowComputeLimits(reasonableTreshold);
    appCfg.MutableFeatureFlags()->SetEnableComputeSchedulerMemory(EnableComputeSchedulerMemory);
    TKikimrRunner kikimr(appCfg);

    auto db = kikimr.GetQueryClient();

    FillTableWithData(db);

    auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
    auto planres = db.ExecuteQuery(SimpleGraceJoinWithSpillingQuery, NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(planres.GetStatus(), EStatus::SUCCESS, planres.GetIssues().ToString());

    Cerr << planres.GetStats()->GetAst() << Endl;

    auto result = db.ExecuteQuery(SimpleGraceJoinWithSpillingQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
    if (EnabledSpilling) {
        UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() > 0);
        UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() > 0);
    } else {
        UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() == 0);
        UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() == 0);
    }
}

Y_UNIT_TEST(AggregateListDistinctSpilling) {
    auto config = AppCfgLowComputeLimits(0.001);
    config.MutableTableServiceConfig()->SetEnableNewRBO(false);
    TKikimrRunner kikimr(config);
    auto db = kikimr.GetQueryClient();
    const auto write = db.ExecuteQuery(R"(
        REPLACE INTO `/Root/KeyValue` (Key, Value) VALUES (3u, "One"), (4u, NULL)
    )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
    UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

    TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
    const auto writes = counters.ComputeSpilling.WriteBlobs->Val();
    const auto reads = counters.ComputeSpilling.ReadBlobs->Val();
    const auto result = db.ExecuteQuery(R"(
        PRAGMA ydb.UseDqHashCombine = "true";
        PRAGMA ydb.UseDqHashAggregate = "true";
        PRAGMA ydb.OptUseFinalizeByKey = "true";
        SELECT ListSort(AGGREGATE_LIST_DISTINCT(Value)), COUNT(*),
               ListLength(AGGREGATE_LIST_DISTINCT((Value, Key))),
               ListLength(AGGREGATE_LIST_DISTINCT(IF(Key > 7u, Value))),
               ListSort(AGGREGATE_LIST_DISTINCT(COALESCE(CAST(Value AS Utf8), "One"u)))
        FROM `/Root/KeyValue` GROUP BY (Key < 10u) AS k
    )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    CompareYson(R"([[["One";"Two"];4u;4u;0u;["One";"Two"]]])", FormatResultSetYson(result.GetResultSet(0)));
    UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() > writes);
    UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() > reads);
}

Y_UNIT_TEST_TWIN(HandleErrorsCorrectly, EnableComputeSchedulerMemory) {
    Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;
    auto appCfg = AppCfgLowComputeLimits(0.01, true, true);
    appCfg.MutableFeatureFlags()->SetEnableComputeSchedulerMemory(EnableComputeSchedulerMemory);
    TKikimrRunner kikimr(appCfg);

    auto db = kikimr.GetQueryClient();

    FillTableWithData(db);

    auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
    auto planres = db.ExecuteQuery(SimpleGraceJoinWithSpillingQuery, NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(planres.GetStatus(), EStatus::SUCCESS, planres.GetIssues().ToString());

    Cerr << planres.GetStats()->GetAst() << Endl;

    auto result = db.ExecuteQuery(SimpleGraceJoinWithSpillingQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
    const auto errorMsg = result.GetIssues().ToString();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::INTERNAL_ERROR, errorMsg);

    const auto spillingPrefix = "[Compute spilling]";
    const auto pos = errorMsg.find(spillingPrefix);
    UNIT_ASSERT_VALUES_UNEQUAL_C(pos, std::string::npos, "Spilling prefix not found in error message");
}

Y_UNIT_TEST(SelfJoinQueryService) {
    Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;

    NYql::NDq::GetDqExecutionSettingsForTests().FlowControl.MaxOutputChunkSize = 20;
    NYql::NDq::GetDqExecutionSettingsForTests().FlowControl.InFlightBytesOvercommit = 1;

    Y_DEFER {
        NYql::NDq::GetDqExecutionSettingsForTests().Reset();
    };

    TKikimrRunner kikimr(AppCfg());

    auto db = kikimr.GetQueryClient();

    for (ui32 i = 0; i < 10; ++i) {
        auto result = db.ExecuteQuery(Sprintf(R"(
            --!syntax_v1
            REPLACE INTO `/Root/KeyValue` (Key, Value) VALUES (%d, "%s")
        )", i, TString(20, 'a' + i).c_str()), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    auto query = R"(
        --!syntax_v1
        PRAGMA ydb.CostBasedOptimizationLevel='0';
        PRAGMA ydb.DqChannelVersion='1';
        select t1.Key, t1.Value, t2.Key, t2.Value
        from `/Root/KeyValue` as t1 join `/Root/KeyValue` as t2 on t1.Value = t2.Value
        order by t1.Key
    )";

    auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
    auto planres = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(planres.GetStatus(), EStatus::SUCCESS, planres.GetIssues().ToString());

    Cerr << planres.GetStats()->GetAst() << Endl;

    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    CompareYson(R"([
        [[0u];["aaaaaaaaaaaaaaaaaaaa"];[0u];["aaaaaaaaaaaaaaaaaaaa"]];
        [[1u];["bbbbbbbbbbbbbbbbbbbb"];[1u];["bbbbbbbbbbbbbbbbbbbb"]];
        [[2u];["cccccccccccccccccccc"];[2u];["cccccccccccccccccccc"]];
        [[3u];["dddddddddddddddddddd"];[3u];["dddddddddddddddddddd"]];
        [[4u];["eeeeeeeeeeeeeeeeeeee"];[4u];["eeeeeeeeeeeeeeeeeeee"]];
        [[5u];["ffffffffffffffffffff"];[5u];["ffffffffffffffffffff"]];
        [[6u];["gggggggggggggggggggg"];[6u];["gggggggggggggggggggg"]];
        [[7u];["hhhhhhhhhhhhhhhhhhhh"];[7u];["hhhhhhhhhhhhhhhhhhhh"]];
        [[8u];["iiiiiiiiiiiiiiiiiiii"];[8u];["iiiiiiiiiiiiiiiiiiii"]];
        [[9u];["jjjjjjjjjjjjjjjjjjjj"];[9u];["jjjjjjjjjjjjjjjjjjjj"]]
    ])", FormatResultSetYson(result.GetResultSet(0)));

    TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
    UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() + counters.ChannelSpilling.WriteBlobs->Val() > 0);
    UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() + counters.ChannelSpilling.ReadBlobs->Val() > 0);
}

Y_UNIT_TEST(SelfJoin) {
    Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;

    NYql::NDq::GetDqExecutionSettingsForTests().FlowControl.MaxOutputChunkSize = 20;
    NYql::NDq::GetDqExecutionSettingsForTests().FlowControl.InFlightBytesOvercommit = 1;

    Y_DEFER {
        NYql::NDq::GetDqExecutionSettingsForTests().Reset();
    };

    TKikimrRunner kikimr(AppCfg());
    kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPUTE, NActors::NLog::PRI_DEBUG);
    kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_BLOBS_STORAGE, NActors::NLog::PRI_DEBUG);

    auto db = kikimr.GetTableClient();

    auto session = db.CreateSession().GetValueSync().GetSession();

    for (ui32 i = 0; i < 10; ++i) {
        auto result = session.ExecuteDataQuery(Sprintf(R"(
            --!syntax_v1
            REPLACE INTO `/Root/KeyValue` (Key, Value) VALUES (%d, "%s")
        )", i, TString(20, 'a' + i).c_str()), TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    auto query = R"(
        --!syntax_v1
        PRAGMA ydb.CostBasedOptimizationLevel='0';
        PRAGMA ydb.DqChannelVersion='1';
        select t1.Key, t1.Value, t2.Key, t2.Value
        from `/Root/KeyValue` as t1 join `/Root/KeyValue` as t2 on t1.Key = t2.Key
        order by t1.Key
    )";

    auto it = db.StreamExecuteScanQuery(query).GetValueSync();

    UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
    CompareYson(R"([
        [[0u];["aaaaaaaaaaaaaaaaaaaa"];[0u];["aaaaaaaaaaaaaaaaaaaa"]];
        [[1u];["bbbbbbbbbbbbbbbbbbbb"];[1u];["bbbbbbbbbbbbbbbbbbbb"]];
        [[2u];["cccccccccccccccccccc"];[2u];["cccccccccccccccccccc"]];
        [[3u];["dddddddddddddddddddd"];[3u];["dddddddddddddddddddd"]];
        [[4u];["eeeeeeeeeeeeeeeeeeee"];[4u];["eeeeeeeeeeeeeeeeeeee"]];
        [[5u];["ffffffffffffffffffff"];[5u];["ffffffffffffffffffff"]];
        [[6u];["gggggggggggggggggggg"];[6u];["gggggggggggggggggggg"]];
        [[7u];["hhhhhhhhhhhhhhhhhhhh"];[7u];["hhhhhhhhhhhhhhhhhhhh"]];
        [[8u];["iiiiiiiiiiiiiiiiiiii"];[8u];["iiiiiiiiiiiiiiiiiiii"]];
        [[9u];["jjjjjjjjjjjjjjjjjjjj"];[9u];["jjjjjjjjjjjjjjjjjjjj"]]
    ])", StreamResultToYson(it));

    TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
    UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() + counters.ChannelSpilling.WriteBlobs->Val() > 0);
    UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() + counters.ChannelSpilling.ReadBlobs->Val() > 0);
}

Y_UNIT_TEST(WideSortSpillingPragmaParsed) {
    Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;
    auto appCfg = AppCfg();
    appCfg.MutableTableServiceConfig()->SetEnableWindowFunctionsV2(true);
    TKikimrRunner kikimr(appCfg);

    auto db = kikimr.GetQueryClient();

    // Verify that the WideSort pragma is accepted without errors
    auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
    auto planres = db.ExecuteQuery(SimpleWideSortWithSpillingQuery, NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(planres.GetStatus(), EStatus::SUCCESS, planres.GetIssues().ToString());
}

Y_UNIT_TEST(WideSortSpillingPragmaParseError) {
    Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;
    TKikimrRunner kikimr(AppCfg());

    auto db = kikimr.GetQueryClient();
    auto query = R"(
        --!syntax_v1
        PRAGMA ydb.EnableSpillingNodes="WideSort1";
        select Key, Value
        from `/Root/KeyValue`
        order by Value
    )";

    auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
    auto planres = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(planres.GetStatus(), EStatus::GENERIC_ERROR, planres.GetIssues().ToString());
}

Y_UNIT_TEST_QUAD(WideSortSpillingInRuntimeNodes, EnabledSpilling, EnableComputeSchedulerMemory) {
    double reasonableTreshold = EnabledSpilling ? 0.01 : 100;
    Cerr << "cwd: " << NFs::CurrentWorkingDirectory() << Endl;
    auto appCfg = AppCfgLowComputeLimits(reasonableTreshold);
    appCfg.MutableTableServiceConfig()->SetEnableWindowFunctionsV2(true);
    appCfg.MutableFeatureFlags()->SetEnableComputeSchedulerMemory(EnableComputeSchedulerMemory);
    TKikimrRunner kikimr(appCfg);

    auto db = kikimr.GetQueryClient();

    FillTableWithManyRows(kikimr, 2000);

    {
        auto explainMode = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
        auto planres = db.ExecuteQuery(SimpleWideSortWithSpillingQuery, NYdb::NQuery::TTxControl::NoTx(), explainMode).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(planres.GetStatus(), EStatus::SUCCESS, planres.GetIssues().ToString());
        auto ast = planres.GetStats()->GetAst();
        UNIT_ASSERT_C(ast, "AST is not available");
        Cerr << "WideSort spilling AST: " << *ast << Endl;
        UNIT_ASSERT_C(ast->find("WideSort") != std::string::npos, "WideSort node not found in AST");
    }

    auto result = db.ExecuteQuery(SimpleWideSortWithSpillingQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), NYdb::NQuery::TExecuteQuerySettings()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
    if (EnabledSpilling) {
        UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() > 0);
        UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() > 0);
    } else {
        UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() == 0);
        UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() == 0);
    }
}

} // suite

} // namespace NKqp
} // namespace NKikimr
