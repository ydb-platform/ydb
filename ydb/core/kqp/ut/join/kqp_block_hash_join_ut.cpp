
#include <counters/kqp_counters.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <util/folder/dirut.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;
NKikimrConfig::TAppConfig AppCfgLowComputeLimits(double reasonableTreshold, bool enableSpilling=true, bool limitFileSize=false) {
    NKikimrConfig::TAppConfig appCfg;
    auto* entry = appCfg.MutableLogConfig()->AddEntry();
    appCfg.mutable_tableserviceconfig()->mutable_resourcemanager()->set_verbosememorylimitexception(true);
    entry->SetComponent(NKikimrServices::EServiceKikimr_Name(NKikimrServices::EServiceKikimr::KQP_TASKS_RUNNER));
    entry->SetLevel(NActors::NLog::PRI_DEBUG);

    auto* ts = appCfg.MutableTableServiceConfig();
    ts->SetEnableQueryServiceSpilling(enableSpilling);
    ts->SetEnableSpillingInHashJoinShuffleConnections(false);

    auto* rm = ts->MutableResourceManager();
    rm->SetMkqlLightProgramMemoryLimit(100);
    rm->SetMkqlHeavyProgramMemoryLimit(300);
    rm->SetSpillingPercent(reasonableTreshold);

    auto* spilling = ts->MutableSpillingServiceConfig()->MutableLocalFileConfig();

    spilling->SetRoot("./spilling/");
    MakeDirIfNotExist("./spilling");
    if (limitFileSize) {
        spilling->SetMaxTotalSize(1);
    }

    return appCfg;
}


// Runs the spilling join under the given resource manager spilling threshold and checks whether the compute
// spilling counters moved. With enableOperatorMemoryQuota the compute actors bind the operator memory quota
// (RFC dq_memory_quota_20) for the graph; nothing consumes it until the operator side lands, so the outcome
// must be the same.
void RunSpillingCase(double spillingPercent, bool expectSpilling, bool enableOperatorMemoryQuota = false) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig = AppCfgLowComputeLimits(spillingPercent);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->MutableResourceManager()->SetEnableOperatorMemoryQuota(enableOperatorMemoryQuota);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }
        int duplicates = 20;
        for (ui32 i = 0; i < 300; ++i) {
            auto str = TString(200000, 'a' + (i / duplicates));
            auto result = queryClient.ExecuteQuery(Sprintf(R"(
                --!syntax_v1
                INSERT INTO `/Root/left_table` (id, data) VALUES (%d, "%s");
                INSERT INTO `/Root/right_table` (id, data) VALUES (%d, "%s");
            )", i, str.data(), i, str.data()), NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }


        {

            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e9)
                        Bytes(L # 10e12)
                        Bytes(R # 10e11)
                        ';
                
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.*
                FROM `left_table` AS L
                INNER JOIN `right_table` AS R
                ON L.data = R.data;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;
            auto explainResult = queryClient.ExecuteQuery(
                joinQuery, 
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            Cout << "AST (UseBlockHashJoin=true): " << ast << Endl;

            UNIT_ASSERT_C(ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "AST should contain BlockHashJoin when enabled! Actual AST: " << ast);

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            auto expectedRowsCount = 300*duplicates;
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), expectedRowsCount);

            TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
            if (expectSpilling) {
                UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() > 0);
                UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() > 0);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(counters.ComputeSpilling.WriteBlobs->Val(), 0);
            }

        }
}

Y_UNIT_TEST_SUITE(KqpBlockHashJoin) {
    Y_UNIT_TEST(Spilling) {
        // the negative memory availability of the resource manager drives the join to spill
        RunSpillingCase(0.01, /* expectSpilling = */ true);
    }

    Y_UNIT_TEST(NoSpillingAtHighPercent) {
        // the availability never turns negative below the spilling threshold: no spilling
        RunSpillingCase(100, /* expectSpilling = */ false);
    }

    Y_UNIT_TEST(SpillingWithOperatorMemoryQuota) {
        // smoke test of the flag plumbing: config -> compute actor factory -> memory limits -> the quota bound
        // around every execution; the join still spills exactly as without the flag
        RunSpillingCase(0.01, /* expectSpilling = */ true, /* enableOperatorMemoryQuota = */ true);
    }
    Y_UNIT_TEST_TWIN(BlockHashJoinTest, UseBlockHashJoin) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/left_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3");

                    INSERT INTO `/Root/right_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3");
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {

            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e9)
                        Bytes(L # 10e12)
                        Bytes(R # 10e11)
                    ';
            )";
	    TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"" + TString(UseBlockHashJoin ? "true" : "false") + "\";";
            TString select = R"(
                SELECT L.*
                FROM `left_table` AS L
                INNER JOIN `right_table` AS R
                ON L.id = R.id AND L.data = R.data;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            auto expectedRowsCount = 3;
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), expectedRowsCount);

            auto explainResult = queryClient.ExecuteQuery(
                joinQuery, 
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            Cout << "AST (UseBlockHashJoin=" << (UseBlockHashJoin ? "true" : "false") << "): " << ast << Endl;

            if (UseBlockHashJoin) {
                UNIT_ASSERT_C(ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                    TStringBuilder() << "AST should contain BlockHashJoin when enabled! Actual AST: " << ast);
            } else {
                UNIT_ASSERT_C(!ast.Contains("BlockHashJoin") && !ast.Contains("DqBlockHashJoin"),
                    TStringBuilder() << "AST should NOT contain BlockHashJoin when disabled! Actual AST: " << ast);
            }
        }
    }

    Y_UNIT_TEST(BlockHashJoinLeftJoin) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/left_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3"),
                        (4, "4");

                    INSERT INTO `/Root/right_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3");
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e9)
                        Bytes(L # 10e12)
                        Bytes(R # 10e11)
                    ';
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.id AS left_id, L.data AS left_data, R.id AS right_id, R.data AS right_data
                FROM `left_table` AS L
                LEFT JOIN `right_table` AS R
                ON L.id = R.id AND L.data = R.data
                ORDER BY left_id;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 4);

            TResultSetParser parser(resultSet);
            
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("left_id").GetInt32(), 1);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("left_data").GetString(), "1");
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("right_id").GetOptionalInt32().value(), 1);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("right_data").GetOptionalString().value(), "1");

            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("left_id").GetInt32(), 2);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("left_data").GetString(), "2");
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("right_id").GetOptionalInt32().value(), 2);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("right_data").GetOptionalString().value(), "2");

            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("left_id").GetInt32(), 3);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("left_data").GetString(), "3");
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("right_id").GetOptionalInt32().value(), 3);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("right_data").GetOptionalString().value(), "3");

            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("left_id").GetInt32(), 4);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("left_data").GetString(), "4");
            UNIT_ASSERT(!parser.ColumnParser("right_id").GetOptionalInt32().has_value());
            UNIT_ASSERT(!parser.ColumnParser("right_data").GetOptionalString().has_value());

            auto explainResult = queryClient.ExecuteQuery(
                joinQuery, 
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            Cout << "AST (LEFT JOIN): " << ast << Endl;

            UNIT_ASSERT_C(ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "AST should contain BlockHashJoin. Actual AST: " << ast);
        }
    }

    Y_UNIT_TEST(BlockHashJoinLeftJoinBuildLeftSide) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/left_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3"),
                        (4, "4");

                    INSERT INTO `/Root/right_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3");
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e11)
                        Bytes(L # 10e12)
                        Bytes(R # 10e13)
                    ';
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.id AS left_id, L.data AS left_data, R.id AS right_id, R.data AS right_data
                FROM `left_table` AS L
                LEFT JOIN `right_table` AS R
                ON L.id = R.id AND L.data = R.data
                ORDER BY left_id;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 4);

            auto explainResult = queryClient.ExecuteQuery(
                joinQuery,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            Cout << "AST (LEFT JOIN, small left side -> build left): " << ast << Endl;

            UNIT_ASSERT_C(ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "AST should contain BlockHashJoin. Actual AST: " << ast);
            UNIT_ASSERT_C(ast.Contains(R"('('"BuildSide" '"Left")"),
                TStringBuilder() << "AST should contain the BuildSide=Left. Actual AST: " << ast);
        }
    }

    Y_UNIT_TEST(BlockHashJoinLeftSemiJoin) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/left_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3"),
                        (4, "4");

                    INSERT INTO `/Root/right_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3");
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e9)
                        Bytes(L # 10e12)
                        Bytes(R # 10e11)
                    ';
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.id AS id, L.data AS data
                FROM `left_table` AS L
                LEFT SEMI JOIN `right_table` AS R
                ON L.id = R.id AND L.data = R.data
                ORDER BY id;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 3);

            TResultSetParser parser(resultSet);
            
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("id").GetInt32(), 1);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("data").GetString(), "1");

            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("id").GetInt32(), 2);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("data").GetString(), "2");

            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("id").GetInt32(), 3);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("data").GetString(), "3");

            auto explainResult = queryClient.ExecuteQuery(
                joinQuery, 
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            Cout << "AST (LEFT SEMI JOIN): " << ast << Endl;

            UNIT_ASSERT_C(ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "AST should contain BlockHashJoin. Actual AST: " << ast);
        }
    }

    Y_UNIT_TEST(BlockHashJoinLeftOnlyJoin) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id, data)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/left_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3"),
                        (4, "4");

                    INSERT INTO `/Root/right_table` (id, data) VALUES
                        (1, "1"),
                        (2, "2"),
                        (3, "3");
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e9)
                        Bytes(L # 10e12)
                        Bytes(R # 10e11)
                    ';
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.id AS id, L.data AS data
                FROM `left_table` AS L
                LEFT ONLY JOIN `right_table` AS R
                ON L.id = R.id AND L.data = R.data
                ORDER BY id;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);

            TResultSetParser parser(resultSet);
            
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("id").GetInt32(), 4);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("data").GetString(), "4");

            auto explainResult = queryClient.ExecuteQuery(
                joinQuery, 
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            Cout << "AST (LEFT ONLY JOIN): " << ast << Endl;

            UNIT_ASSERT_C(ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "AST should contain BlockHashJoin. Actual AST: " << ast);
        }
    }

    Y_UNIT_TEST(BlockHashJoinLeftJoinNullCount) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        value Int32 NOT NULL,
                        PRIMARY KEY (id)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        value Int32 NOT NULL,
                        PRIMARY KEY (id)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/left_table` (id, value) VALUES
                        (1, 10),
                        (2, 20),
                        (3, 30),
                        (4, 40),
                        (5, 50);

                    INSERT INTO `/Root/right_table` (id, value) VALUES
                        (1, 100),
                        (3, 300);
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e9)
                        Bytes(L # 10e12)
                        Bytes(R # 10e11)
                    ';
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.id AS left_id, L.value AS left_value, R.id AS right_id, R.value AS right_value
                FROM `left_table` AS L
                LEFT JOIN `right_table` AS R
                ON L.id = R.id
                ORDER BY left_id;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 5);

            TResultSetParser parser(resultSet);
            ui32 nullCount = 0;
            ui32 nonNullCount = 0;
            
            while (parser.TryNextRow()) {
                auto rightId = parser.ColumnParser("right_id").GetOptionalInt32();
                auto rightValue = parser.ColumnParser("right_value").GetOptionalInt32();
                
                if (rightId.has_value()) {
                    nonNullCount++;
                    UNIT_ASSERT_C(rightValue.has_value(), "right_value should also be present when right_id is present");
                } else {
                    nullCount++;
                    UNIT_ASSERT_C(!rightValue.has_value(), "right_value should also be NULL when right_id is NULL");
                }
            }
            
            // 3 left rows without matching right rows (ids: 2, 4, 5)
            UNIT_ASSERT_VALUES_EQUAL_C(nullCount, 3, 
                TStringBuilder() << "Expected 3 NULL rows, got " << nullCount);
            // 2 left rows with matching right rows (ids: 1, 3)
            UNIT_ASSERT_VALUES_EQUAL_C(nonNullCount, 2,
                TStringBuilder() << "Expected 2 non-NULL rows, got " << nonNullCount);

            auto explainResult = queryClient.ExecuteQuery(
                joinQuery, 
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            UNIT_ASSERT_C(ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "AST should contain BlockHashJoin! Actual AST: " << ast);
        }
    }

    Y_UNIT_TEST(FullJoinFallbackToGraceJoin) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        data String NOT NULL,
                        PRIMARY KEY (id)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/left_table` (id, data) VALUES
                        (1, "a"),
                        (2, "b"),
                        (3, "c");

                    INSERT INTO `/Root/right_table` (id, data) VALUES
                        (2, "x"),
                        (3, "y"),
                        (4, "z");
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e9)
                        Bytes(L # 10e12)
                        Bytes(R # 10e11)
                    ';
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.id AS left_id, L.data AS left_data, R.id AS right_id, R.data AS right_data
                FROM `left_table` AS L
                FULL JOIN `right_table` AS R
                ON L.id = R.id
                ORDER BY left_id, right_id;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 4);

            TResultSetParser parser(resultSet);

            ui32 leftOnlyCount = 0;
            ui32 rightOnlyCount = 0;
            ui32 matchedCount = 0;

            while (parser.TryNextRow()) {
                auto leftId = parser.ColumnParser("left_id").GetOptionalInt32();
                auto leftData = parser.ColumnParser("left_data").GetOptionalString();
                auto rightId = parser.ColumnParser("right_id").GetOptionalInt32();
                auto rightData = parser.ColumnParser("right_data").GetOptionalString();

                if (leftId.has_value() && !rightId.has_value()) {
                    leftOnlyCount++;
                    UNIT_ASSERT_VALUES_EQUAL(*leftId, 1);
                    UNIT_ASSERT_VALUES_EQUAL(*leftData, "a");
                } else if (!leftId.has_value() && rightId.has_value()) {
                    rightOnlyCount++;
                    UNIT_ASSERT_VALUES_EQUAL(*rightId, 4);
                    UNIT_ASSERT_VALUES_EQUAL(*rightData, "z");
                } else {
                    matchedCount++;
                    UNIT_ASSERT(leftId.has_value() && rightId.has_value());
                    UNIT_ASSERT_VALUES_EQUAL(*leftId, *rightId);
                }
            }

            UNIT_ASSERT_VALUES_EQUAL_C(leftOnlyCount, 1, "Expected 1 left-only row (id=1)");
            UNIT_ASSERT_VALUES_EQUAL_C(rightOnlyCount, 1, "Expected 1 right-only row (id=4)");
            UNIT_ASSERT_VALUES_EQUAL_C(matchedCount, 2, "Expected 2 matched rows (id=2,3)");

            auto explainResult = queryClient.ExecuteQuery(
                joinQuery, 
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            Cout << "AST (FULL JOIN with UseBlockHashJoin=true): " << ast << Endl;

            UNIT_ASSERT_C(ast.Contains("GraceJoin"),
                TStringBuilder() << "FULL JOIN should fall back to GraceJoin. Actual AST: " << ast);
            UNIT_ASSERT_C(!ast.Contains("BlockHashJoin") && !ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "FULL JOIN should NOT use BlockHashJoin. Actual AST: " << ast);
        }
    }

    Y_UNIT_TEST(UnsupportedTypeFallbackToScalarHashJoin) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        settings.AppConfig.MutableTableServiceConfig()->SetUseBlockHashJoin(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/left_table` (
                        id Int32 NOT NULL,
                        PRIMARY KEY (id)
                    );

                    CREATE TABLE `/Root/right_table` (
                        id Int32 NOT NULL,
                        PRIMARY KEY (id)
                    );
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/left_table` (id) VALUES (1), (2);
                    INSERT INTO `/Root/right_table` (id) VALUES (2), (3);
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        // AsList stays under the join: ON uses it, and a table column cannot be List
        const TString joinQuery = R"(
            PRAGMA TablePathPrefix='/Root';
            PRAGMA ydb.UseBlockHashJoin = 'true';
            PRAGMA ydb.HashJoinMode = 'grace';
            PRAGMA ydb.CostBasedOptimizationLevel = '0';

            SELECT L.id AS left_id, R.id AS right_id
            FROM (SELECT id, AsList(id) AS items FROM `left_table`) AS L
            INNER JOIN (SELECT id, AsList(id) AS items FROM `right_table`) AS R
            ON L.id = R.id AND L.items = R.items
            ORDER BY left_id;
        )";

        auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(status.GetResultSets()[0].RowsCount(), 1);

        auto explainResult = queryClient.ExecuteQuery(
            joinQuery,
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
        ).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

        auto astOpt = explainResult.GetStats()->GetAst();
        UNIT_ASSERT(astOpt.has_value());
        TString ast = TString(*astOpt);
        Cout << "AST (unsupported List payload): " << ast << Endl;

        UNIT_ASSERT_C(ast.Contains("ScalarHashJoin"),
            TStringBuilder() << "Unsupported column type should fall back to ScalarHashJoin. Actual AST: " << ast);
        UNIT_ASSERT_C(!ast.Contains("GraceJoin"),
            TStringBuilder() << "Unsupported column type should NOT fall back to GraceJoin. Actual AST: " << ast);
        UNIT_ASSERT_C(!ast.Contains("BlockHashJoin") && !ast.Contains("DqBlockHashJoin"),
            TStringBuilder() << "Unsupported column type should NOT use BlockHashJoin. Actual AST: " << ast);
    }

    Y_UNIT_TEST(BlockHashJoinWithTypeRemapping) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/table_int64` (
                        id Int64 NOT NULL,
                        value String NOT NULL,
                        PRIMARY KEY (id)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/table_int32` (
                        id Int32 NOT NULL,
                        value String NOT NULL,
                        PRIMARY KEY (id)
                    )
                    WITH (STORE = COLUMN);
                )",  NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/table_int64` (id, value) VALUES
                        (1, "one"),
                        (2, "two"),
                        (3, "three"),
                        (4, "four");

                    INSERT INTO `/Root/table_int32` (id, value) VALUES
                        (1, "uno"),
                        (2, "dos"),
                        (3, "tres");
                )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                        Rows(L # 10e10)
                        Rows(R # 10e9)
                        Bytes(L # 10e12)
                        Bytes(R # 10e11)
                    ';
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.id, L.value, R.value AS right_value
                FROM `table_int64` AS L
                INNER JOIN `table_int32` AS R
                ON L.id = R.id;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            UNIT_ASSERT_VALUES_EQUAL_C(resultSet.RowsCount(), 3, 
                TStringBuilder() << "Expected 3 rows, got " << resultSet.RowsCount());

            TResultSetParser parser(resultSet);
            std::set<int64_t> seenIds;
            while (parser.TryNextRow()) {
                auto id = parser.ColumnParser(0).GetInt64();
                seenIds.insert(id);
                UNIT_ASSERT_C(id >= 1 && id <= 3, TStringBuilder() << "Unexpected id: " << id);
            }
            UNIT_ASSERT_VALUES_EQUAL(seenIds.size(), 3);

            auto explainResult = queryClient.ExecuteQuery(
                joinQuery, 
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            TString ast = TString(*astOpt);
            Cout << "AST (TypeRemapping): " << ast << Endl;
            UNIT_ASSERT_C(ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "AST should contain BlockHashJoin! Actual AST: " << ast);
        }

        {
            TString hints = R"(
                PRAGMA TablePathPrefix='/Root';
                PRAGMA ydb.OptimizerHints=
                    '
                    Rows(L # 10e10)
                    Rows(R # 10e9)
                    Bytes(L # 10e12)
                    Bytes(R # 10e11)
                    ';
            )";
            TString blocks = "PRAGMA ydb.UseBlockHashJoin = \"true\";\n\n";
            TString select = R"(
                SELECT L.id, L.value, R.value AS right_value
                FROM `table_int64` AS L
                LEFT JOIN `table_int32` AS R
                ON L.id = R.id;
            )";

            TString joinQuery = TStringBuilder() << hints << blocks << select;

            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();

            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());

            auto resultSet = status.GetResultSets()[0];
            UNIT_ASSERT_VALUES_EQUAL_C(resultSet.RowsCount(), 4, 
                TStringBuilder() << "Expected 4 rows (all left rows), got " << resultSet.RowsCount());

            TResultSetParser parser(resultSet);
            ui32 matchedRows = 0;
            ui32 unmatchedRows = 0;
            while (parser.TryNextRow()) {
                auto id = parser.ColumnParser(0).GetInt64();
                auto rightValue = parser.ColumnParser(2).GetOptionalString();
                
                if (rightValue.has_value()) {
                    matchedRows++;
                    UNIT_ASSERT_C(id >= 1 && id <= 3, TStringBuilder() << "Matched row has unexpected id: " << id);
                } else {
                    unmatchedRows++;
                    UNIT_ASSERT_VALUES_EQUAL_C(id, 4, "Unmatched row should have id=4");
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(matchedRows, 3);
            UNIT_ASSERT_VALUES_EQUAL(unmatchedRows, 1);
        }
    }

    Y_UNIT_TEST(BlockHashJoinNullableKeyMatchesGraceJoin) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/bhjoin_opt_l` (
                        id Int32 NOT NULL,
                        jk Int32,
                        payload String NOT NULL,
                        PRIMARY KEY (id)
                    )
                    WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/bhjoin_opt_r` (
                        id Int32 NOT NULL,
                        jk Int32 NOT NULL,
                        payload String NOT NULL,
                        PRIMARY KEY (id)
                    )
                    WITH (STORE = COLUMN);
                )",
                NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/bhjoin_opt_l` (id, jk, payload) VALUES
                        (1, 10, "L1"),
                        (2, NULL, "L2-null-key"),
                        (3, 20, "L3");

                    INSERT INTO `/Root/bhjoin_opt_r` (id, jk, payload) VALUES
                        (1, 10, "R1"),
                        (2, 20, "R2");
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        TString hints = R"(
            PRAGMA TablePathPrefix='/Root';
            PRAGMA ydb.OptimizerHints=
                '
                    Rows(L # 10e10)
                    Rows(R # 10e9)
                    Bytes(L # 10e12)
                    Bytes(R # 10e11)
                ';
        )";
        TString select = R"(
            SELECT L.id AS lid, R.id AS rid, L.payload AS lp, R.payload AS rp
            FROM `bhjoin_opt_l` AS L
            INNER JOIN `bhjoin_opt_r` AS R
            ON L.jk = R.jk
            ORDER BY lid, rid;
        )";

        auto runWithBlockJoin = [&](bool useBlockHashJoin) {
            TString blocks = TStringBuilder()
                << "PRAGMA ydb.UseBlockHashJoin = \""
                << (useBlockHashJoin ? "true" : "false")
                << "\";\n\n";
            TString joinQuery = TStringBuilder() << hints << blocks << select;
            auto status = queryClient.ExecuteQuery(joinQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
            return status.GetResultSets()[0];
        };

        auto rsGrace = runWithBlockJoin(false);
        auto rsBlock = runWithBlockJoin(true);

        UNIT_ASSERT_VALUES_EQUAL(rsGrace.RowsCount(), rsBlock.RowsCount());
        UNIT_ASSERT_VALUES_EQUAL_C(rsGrace.RowsCount(), 2,
            "INNER JOIN must drop the left row with NULL join key and return two matches");

        auto parsePairs = [](const NYdb::TResultSet& rs) {
            std::set<std::pair<i32, i32>> pairs;
            TResultSetParser parser(rs);
            while (parser.TryNextRow()) {
                pairs.emplace(
                    parser.ColumnParser("lid").GetInt32(),
                    parser.ColumnParser("rid").GetInt32());
            }
            return pairs;
        };

        const auto pairsGrace = parsePairs(rsGrace);
        const auto pairsBlock = parsePairs(rsBlock);
        UNIT_ASSERT_C(
            pairsGrace == pairsBlock,
            TStringBuilder() << "Block hash join and grace join must return the same (lid, rid) pairs"
        );

        auto explainAst = [&](bool useBlockHashJoin) -> TString {
            TString blocks = TStringBuilder()
                << "PRAGMA ydb.UseBlockHashJoin = \""
                << (useBlockHashJoin ? "true" : "false")
                << "\";\n\n";
            TString joinQuery = TStringBuilder() << hints << blocks << select;
            auto explainResult = queryClient.ExecuteQuery(
                joinQuery,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(
                explainResult.GetStatus(),
                EStatus::SUCCESS,
                explainResult.GetIssues().ToString()
            );
            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            return TString(*astOpt);
        };

        const TString astBlock = explainAst(true);
        const TString astGrace = explainAst(false);

        Cout << "AST (UseBlockHashJoin=true): " << astBlock << Endl;
        Cout << "AST (UseBlockHashJoin=false): " << astGrace << Endl;

        UNIT_ASSERT_C(
            astBlock.Contains("BlockHashJoin") || astBlock.Contains("DqBlockHashJoin"),
            TStringBuilder() << "Expected BlockHashJoin in plan when enabled. AST: " << astBlock
        );
        UNIT_ASSERT_C(
            !astBlock.Contains("FilterNullMembers"),
            TStringBuilder() << "BlockHashJoin plan must not contain FilterNullMembers on the join remap path. AST: "
                << astBlock
        );

        UNIT_ASSERT_C(
            astGrace.Contains("GraceJoin"),
            TStringBuilder() << "Expected GraceJoin in plan when block hash is disabled. AST: " << astGrace
        );
        UNIT_ASSERT_C(
            !astGrace.Contains("BlockHashJoin") && !astGrace.Contains("DqBlockHashJoin"),
            TStringBuilder() << "Grace plan must not use BlockHashJoin. AST: " << astGrace
        );
        UNIT_ASSERT_C(
            astGrace.Contains("FilterNullMembers"),
            TStringBuilder() << "GraceJoin plan should keep FilterNullMembers for nullable join-key alignment. AST: "
                << astGrace
        );
    }

    Y_UNIT_TEST(BlockJoinsDuplicateKeyColumns) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        auto* ts = settings.AppConfig.MutableTableServiceConfig();
        ts->SetEnableNewRBO(false);
        ts->SetAllowOlapDataQuery(true);
        ts->SetEnableOlapSink(true);
        ts->SetUseBlockHashJoin(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/t1` (
                        a Int64 NOT NULL,
                        b Int64 NOT NULL,
                        PRIMARY KEY (a)
                    ) WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/t2` (
                        a Int64 NOT NULL,
                        PRIMARY KEY (a)
                    ) WITH (STORE = COLUMN);
                )",
                NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/t1` (a, b) VALUES (0, 0), (1, 1), (2, 2);
                    INSERT INTO `/Root/t2` (a) VALUES (0), (1), (2);
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        const TString query = R"(
            PRAGMA ydb.CostBasedOptimizationLevel = '0';
            PRAGMA ydb.HashJoinMode = 'grace';
            PRAGMA ydb.UseBlockHashJoin = 'true';
            SELECT t1.a, t2.a
            FROM `/Root/t1` AS t1
            INNER JOIN `/Root/t2` AS t2 ON t1.a = t2.a AND t1.b = t2.a
            ORDER BY t1.a;
        )";

        {
            auto explain = queryClient.ExecuteQuery(
                query,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explain.GetStatus(), EStatus::SUCCESS, explain.GetIssues().ToString());
            auto astOpt = explain.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            const TString ast(*astOpt);
            UNIT_ASSERT_C(
                ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "Expected BlockHashJoin. AST: " << ast
            );
        }

        auto result = queryClient.ExecuteQuery(
            query,
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()
        ).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(
            FormatResultSetYson(result.GetResultSet(0)),
            R"([[0;0];[1;1];[2;2]])"
        );
    }

    Y_UNIT_TEST(RegressionCountStarOverJoin) {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        auto* ts = settings.AppConfig.MutableTableServiceConfig();
        ts->SetEnableNewRBO(true);
        ts->SetEnableFallbackToYqlOptimizer(true);
        ts->SetAllowOlapDataQuery(true);
        ts->SetEnableOlapSink(true);
        ts->SetUseBlockHashJoin(true);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    CREATE TABLE `/Root/count_target` (
                        a Int64 NOT NULL,
                        PRIMARY KEY (a)
                    ) WITH (STORE = COLUMN);

                    CREATE TABLE `/Root/count_source` (
                        a Int64 NOT NULL,
                        PRIMARY KEY (a)
                    ) WITH (STORE = COLUMN);
                )",
                NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }
        {
            auto status = queryClient.ExecuteQuery(
                R"(
                    INSERT INTO `/Root/count_target` (a) VALUES (0), (1), (2), (3);
                    INSERT INTO `/Root/count_source` (a) VALUES (1), (2), (3), (4);
                )",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        const TString query = R"(
            PRAGMA ydb.CostBasedOptimizationLevel = '0';
            PRAGMA ydb.HashJoinMode = 'grace';
            PRAGMA ydb.UseBlockHashJoin = 'true';
            SELECT COUNT(*)
            FROM `/Root/count_target` AS t
            INNER JOIN `/Root/count_source` AS s ON t.a = s.a;
        )";

        {
            auto explain = queryClient.ExecuteQuery(
                query,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explain.GetStatus(), EStatus::SUCCESS, explain.GetIssues().ToString());
            auto astOpt = explain.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            const TString ast(*astOpt);
            UNIT_ASSERT_C(
                ast.Contains("BlockHashJoin") || ast.Contains("DqBlockHashJoin"),
                TStringBuilder() << "Expected BlockHashJoin. AST: " << ast
            );
        }

        auto result = queryClient.ExecuteQuery(
            query,
            NYdb::NQuery::TTxControl::NoTx()
        ).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(
            FormatResultSetYson(result.GetResultSet(0)),
            R"([[3u]])"
        );
    }
}

} // namespace NKqp
} // namespace NKikimr
