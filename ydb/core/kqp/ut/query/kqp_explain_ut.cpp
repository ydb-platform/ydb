#include <cmath>
#include <functional>
#include <vector>

#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/common/kqp_olap_plan_helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/lib/scheme_types/scheme_type_id.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <util/folder/dirut.h>

#include <functional>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {
void CreateSampleTables(TKikimrRunner& kikimr) {
    kikimr.GetTestClient().CreateTable("/Root", R"(
        Name: "FourShard"
        Columns { Name: "Key", Type: "Uint64" }
        Columns { Name: "Value1", Type: "String" }
        Columns { Name: "Value2", Type: "String" }
        KeyColumnNames: ["Key"],
        SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 100 } } } }
        SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 200 } } } }
        SplitBoundary { KeyPrefix { Tuple { Optional { Uint64: 300 } } } }
    )");

    TTableClient tableClient{kikimr.GetDriver()};
    auto session = tableClient.CreateSession().GetValueSync().GetSession();

    auto result = session.ExecuteDataQuery(R"(
        REPLACE INTO `/Root/FourShard` (Key, Value1, Value2) VALUES
            (1u,   "Value-001",  "1"),
            (2u,   "Value-002",  "2"),
            (101u, "Value-101",  "101"),
            (102u, "Value-102",  "102"),
            (201u, "Value-201",  "201"),
            (202u, "Value-202",  "202"),
            (301u, "Value-301",  "301"),
            (302u, "Value-302",  "302")
    )", TTxControl::BeginTx().CommitTx()).GetValueSync();

    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

    AssertSuccessResult(session.ExecuteSchemeQuery(R"(
        --!syntax_v1

        CREATE TABLE `/Root/test_table_idx_idx` (
            str_field String,
            complex_field Uint64,
            id Uint64,
            PRIMARY KEY (str_field, complex_field)
        );

        CREATE TABLE `/Root/test_table_idx` (
            id Uint64,
            complex_field Uint64,
            str_field String,
            Value String,
            PRIMARY KEY (id)
        );
    )").GetValueSync());

    session.Close();
}

void CheckCountJoinPlan(const NJson::TJsonValue& plan, bool newRbo) {
    auto join = FindPlanNodeByKv(plan, "Node Type",
        newRbo ? "Aggregate-Map-Join" : "Aggregate-InnerJoin (ScalarHash)-Filter-TableFullScan-Filter");
    UNIT_ASSERT_C(join.IsDefined(), plan);
    if (newRbo) {
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(join, "Name", "InnerJoin (BlockHash)"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(join, "Node Type", "HashShuffle"), 2);
    }
    auto left = FindPlanNodeByKv(join, "Table", "EightShard");
    UNIT_ASSERT(left.IsDefined());
    auto right = FindPlanNodeByKv(join, "Table", "KeyValue");
    UNIT_ASSERT(right.IsDefined());
}

void CheckSharedKeyValueScan(const NJson::TJsonValue& plan, ui32 references) {
    // The first consumer embeds the scan. The remaining consumers refer to it by name.
    UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plan, "Path", "/Root/KeyValue"), 1);
    const auto names = FindPlanNodes(plan["Plan"], "Subplan Name");
    UNIT_ASSERT_VALUES_EQUAL(names.size(), 1);
    const auto& name = names.front().GetStringSafe();
    UNIT_ASSERT_C(name.StartsWith("CTE "), name);
    UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plan, "CTE Name", name.substr(4)), references);
}

std::vector<NJson::TJsonValue> ExplainOlapSsaFunctions(const TString& query) {
    NKikimrConfig::TAppConfig app;
    app.MutableTableServiceConfig()->SetEnableNewRBO(false);
    TKikimrRunner kikimr(TKikimrSettings(app).SetWithSampleTables(false));
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    auto create = session.ExecuteSchemeQuery(R"(
        CREATE TABLE `/Root/OlapTable` (Key Int32 NOT NULL, Value Timestamp, PRIMARY KEY (Key))
        PARTITION BY HASH(Key) WITH (STORE = COLUMN);
    )").GetValueSync();
    UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

    TStreamExecScanQuerySettings settings;
    settings.Explain(true);
    auto explain = db.StreamExecuteScanQuery(query, settings).GetValueSync();
    UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
    const auto result = CollectStreamResult(explain);
    UNIT_ASSERT(result.PlanJson);
    NJson::TJsonValue plan;
    UNIT_ASSERT(NJson::ReadJsonTree(*result.PlanJson, &plan, true));

    std::vector<NJson::TJsonValue> functions;
    for (const auto& program : FindPlanNodes(plan, "SsaProgram")) {
        NJson::TJsonValue ssa;
        UNIT_ASSERT_C(NJson::ReadJsonTree(program.GetStringRobust(), &ssa, true), program);
        const auto nodes = FindPlanNodes(ssa, "Function");
        functions.insert(functions.end(), nodes.begin(), nodes.end());
    }
    UNIT_ASSERT_C(!functions.empty(), plan);
    return functions;
}

}

Y_UNIT_TEST_SUITE(KqpExplain) {

    Y_UNIT_TEST_TWIN(Explain, NewRbo) {
        auto kikimr = DefaultKikimrRunner({}, RowTablePlanConfig(NewRbo));
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT count(*) FROM `/Root/EightShard` AS t JOIN `/Root/KeyValue` AS kv ON t.Data = kv.Key;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);

        Cerr << *res.PlanJson << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        CheckCountJoinPlan(plan, NewRbo);
    }

    Y_UNIT_TEST_TWIN(ExplainStream, NewRbo) {
        auto kikimr = DefaultKikimrRunner({}, RowTablePlanConfig(NewRbo));
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT count(*) FROM `/Root/EightShard` AS t JOIN `/Root/KeyValue` AS kv ON t.Data = kv.Key;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);

        Cerr << *res.PlanJson << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        CheckCountJoinPlan(plan, NewRbo);
    }

    Y_UNIT_TEST(ExplainScanQueryWithParams) {
        auto kikimr = DefaultKikimrRunner();
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            --SELECT count(*) FROM `/Root/EightShard` AS t JOIN `/Root/KeyValue` AS kv ON t.Data = kv.Key;
            DECLARE $value as Utf8;
            SELECT $value as value;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(AggGroupLimit, NewRbo) {
        auto kikimr = DefaultKikimrRunner({}, RowTablePlanConfig(NewRbo));
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT min(Message), max(Message) FROM `/Root/Logs` WHERE Ts > 1 and Ts <= 4 or App="ydb" GROUP BY App;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto read = FindPlanNodeByKv(plan, "Node Type", "Aggregate-Filter-TableFullScan");
        UNIT_ASSERT(read.IsDefined());
        if (NewRbo) {
            auto scan = FindPlanNodeByKv(read, "Name", "TableFullScan");
            UNIT_ASSERT_VALUES_EQUAL(scan["Table"].GetStringSafe(), "Logs");
        } else {
            auto tables = read.GetMapSafe().at("Tables").GetArraySafe();
            UNIT_ASSERT(tables[0].GetStringSafe() == "Logs");
        }
        auto shuffle = FindPlanNodeByKv(plan, "Node Type", "HashShuffle");
        UNIT_ASSERT(shuffle.IsDefined());
        auto& columns = shuffle.GetMapSafe().at("KeyColumns").GetArraySafe();
        UNIT_ASSERT(!columns.empty());
        UNIT_ASSERT_VALUES_EQUAL(columns[0].GetStringSafe(), NewRbo ? "/Root/Logs.App" : "App");
        auto aggregate = FindPlanNodeByKv(read, "Name", "Aggregate");
        UNIT_ASSERT(aggregate.IsDefined());
        if (NewRbo) {
            const auto& groupBy = aggregate["GroupBy"].GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL(groupBy.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(groupBy[0].GetStringSafe(), "/Root/Logs.App");
            const auto& functions = aggregate["Aggregation"].GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL(functions.size(), 2);
            THashSet<TString> names;
            for (const auto& function : functions) {
                names.insert(function["Function"].GetStringSafe());
                const auto& args = function["Arguments"].GetArraySafe();
                UNIT_ASSERT_VALUES_EQUAL(args.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(args[0].GetStringSafe(), "/Root/Logs.Message");
            }
            UNIT_ASSERT(names.contains("min") && names.contains("max"));
        } else {
            UNIT_ASSERT(aggregate.GetMapSafe().at("GroupBy").GetStringSafe() == "item.App");
            UNIT_ASSERT(aggregate.GetMapSafe().at("Aggregation").GetStringSafe() == "{MAX(item.Message),MIN(item.Message)}");
        }
    }

    Y_UNIT_TEST_TWIN(LegacyAggregationEstimates, ColumnStore) {
        NKikimrConfig::TAppConfig app;
        app.MutableTableServiceConfig()->SetEnableNewRBO(false);

        NKikimrKqp::TKqpSetting statistics;
        statistics.SetName("OptOverrideStatistics");
        statistics.SetValue(R"({"/Root/Input": {"n_rows": 2000, "byte_size": 48000}})");
        TKikimrRunner kikimr(TKikimrSettings(app).SetWithSampleTables(false).SetKqpSettings({statistics}));
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        AssertSuccessResult(tableSession.ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE `/Root/Input` (
                id Uint64 NOT NULL,
                key Uint64,
                value Uint64,
                PRIMARY KEY (id)
            )
        )" << (ColumnStore ? "WITH (STORE = COLUMN);" : ";")).GetValueSync());

        auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (bool yqlSelect : {false, true}) {
            TVector<TString> queries = {
                "SELECT COUNT(*), SUM(value) FROM `/Root/Input`;",
                "SELECT key, COUNT(*), SUM(value) FROM `/Root/Input` GROUP BY key;",
                "SELECT key, COUNT(DISTINCT value) FROM `/Root/Input` GROUP BY key;"
            };
            if (yqlSelect) {
                queries.push_back(R"(
                SELECT l.key, COUNT(*) FROM `/Root/Input` AS l
                WHERE EXISTS (
                    SELECT * FROM `/Root/Input` AS r
                    WHERE r.key = l.key AND r.value != l.value
                ) AND NOT EXISTS (
                    SELECT * FROM `/Root/Input` AS r
                    WHERE r.key = l.key AND r.value != l.value AND r.id > r.value
                )
                GROUP BY l.key;
                )");
            }
            for (ui32 cboLevel : {0, 4}) {
                for (const auto& query : queries) {
                    const TString queryText = TStringBuilder()
                        << "PRAGMA ydb.CostBasedOptimizationLevel = '" << cboLevel << "';\n"
                        << (yqlSelect ? "PRAGMA YqlSelect = 'force';\n" : "") << query;
                    Cerr << queryText << Endl;
                    auto result = session.ExecuteQuery(queryText, NQuery::TTxControl::NoTx(),
                        NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                    UNIT_ASSERT(result.GetStats());
                    UNIT_ASSERT(result.GetStats()->GetPlan());

                    NJson::TJsonValue plan;
                    NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
                    Cerr << plan << Endl;
                    for (const auto* planName : {"Plan", "SimplifiedPlan"}) {
                        ui32 aggregates = 0;
                        for (const auto& operators : FindPlanNodes(plan.GetMapSafe().at(planName), "Operators")) {
                            for (const auto& op : operators.GetArraySafe()) {
                                if (op["Name"] != "Aggregate" && op["Name"] != "PartitionByKey") {
                                    continue;
                                }
                                ++aggregates;
                                for (const auto* estimate : {"E-Rows", "E-Size", "E-Cost"}) {
                                    if (cboLevel == 0) {
                                        UNIT_ASSERT_C(!op.Has(estimate), op);
                                    } else {
                                        UNIT_ASSERT_C(op[estimate].IsString(), op);
                                        double value = 0;
                                        UNIT_ASSERT_C(TryFromString(op[estimate].GetStringSafe(), value), op);
                                        UNIT_ASSERT_C(std::isfinite(value) && value >= 0, op);
                                    }
                                }
                            }
                        }
                        UNIT_ASSERT_C(aggregates > 0, plan);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(ComplexJoin) {
        auto kikimr = DefaultKikimrRunner();
        CreateSampleTables(kikimr);
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            $join = (
                SELECT l.Key as Key, l.Text as Text, l.Data as Data, r.Value1 as Value1, r.Value2 as Value2
                FROM `/Root/EightShard` AS l JOIN `/Root/FourShard` AS r ON l.Key = r.Key
            );
            SELECT Key, COUNT(*) AS Cnt
            FROM $join
            WHERE Cast(Data As Int64) < (Key - 100) and Value1 != 'Value-101'
            GROUP BY Key
            UNION ALL
            (SELECT Key FROM `/Root/KeyValue` ORDER BY Key LIMIT 1)
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);

        Cout << *res.PlanJson << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto join = FindPlanNodeByKv(
            plan,
            "Node Type",
            "Aggregate-InnerJoin (ScalarHash)-Filter-TableFullScan-Filter"
        );

        UNIT_ASSERT(join.IsDefined());
        auto left = FindPlanNodeByKv(join, "Table", "EightShard");
        UNIT_ASSERT(left.IsDefined());
        auto right = FindPlanNodeByKv(join, "Table", "FourShard");
        UNIT_ASSERT(right.IsDefined());
    }

    Y_UNIT_TEST(PrecomputeRange) {
        auto kikimr = DefaultKikimrRunner();
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT * FROM `/Root/EightShard` WHERE Key BETWEEN 149 + 1 AND 266 ORDER BY Data LIMIT 4;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto node = FindPlanNodeByKv(plan, "Node Type", "TopSort-TableRangesScan");
        if (!node.IsDefined()) {
            node = FindPlanNodeByKv(plan, "Node Type", "TopSort-TableRangeScan");
        }
        UNIT_ASSERT(node.IsDefined());

        auto operators = node.GetMapSafe().at("Operators").GetArraySafe();
        if (operators[1].GetMapSafe().at("Name") == "TableRangesScan") {
            auto& readRanges = operators[1].GetMapSafe().at("ReadRanges").GetArraySafe();
            UNIT_ASSERT(readRanges[0] == "Key [150, 266]");
        } else {
            UNIT_ASSERT(operators[1].GetMapSafe().at("Name") == "TableRangeScan");
        }
    }

    Y_UNIT_TEST_TWIN(CompoundKeyRange, NewRbo) {
        auto kikimr = DefaultKikimrRunner({}, RowTablePlanConfig(NewRbo));
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT * FROM `/Root/Logs` WHERE App = "new_app_1" AND Host < "xyz" AND Ts = (42+7) Limit 10;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto read = FindPlanNodeByKv(plan, "Node Type", "Limit-TableRangeScan");
        size_t operatorsCount = 2;
        size_t lookupMember = 1;
        if (!read.IsDefined()) {
            read = FindPlanNodeByKv(plan, "Node Type", "Limit-Filter-TableRangeScan");
            operatorsCount = 3;
            lookupMember = 2;
        }
        auto& operators = read.GetMapSafe().at("Operators").GetArraySafe();
        UNIT_ASSERT(operators.size() == operatorsCount);

        auto& rangeRead = operators[lookupMember].GetMapSafe();
        UNIT_ASSERT(rangeRead.at("Name") == "TableRangeScan");
        if (NewRbo) {
            const auto& ranges = rangeRead.at("ReadRanges").GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(ranges[0].GetStringSafe(),
                R"range(({App: "new_app_1", Ts: 49, Host: NULL}, {App: "new_app_1", Ts: 49, Host: "xyz"}))range");
        } else {
            UNIT_ASSERT_VALUES_EQUAL(rangeRead.at("ReadRange").GetArraySafe()[0], "App (new_app_1)");
        }
    }

    Y_UNIT_TEST(SortStage) {
        auto kikimr = DefaultKikimrRunner();
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT * FROM `/Root/EightShard` WHERE Key BETWEEN 150 AND 266 ORDER BY Text;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto scanSort = FindPlanNodeByKv(plan, "Node Type", "Sort-TableRangeScan");
        if (!scanSort.IsDefined()) {
            scanSort = FindPlanNodeByKv(plan, "Node Type", "Sort-Filter-TableRangeScan");
        }
        UNIT_ASSERT(scanSort.IsDefined());
    }

    Y_UNIT_TEST(LimitOffset) {
        auto kikimr = DefaultKikimrRunner();
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT * FROM `/Root/EightShard` ORDER BY Text LIMIT 10 OFFSET 15;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto limit = FindPlanNodeByKv(plan, "Limit", "10");
        UNIT_ASSERT(limit.IsDefined());
        auto offset = FindPlanNodeByKv(plan, "Offset", "15");
        UNIT_ASSERT(offset.IsDefined());
    }

    Y_UNIT_TEST_TWIN(SelfJoin3xSameLabels, NewRbo) {
        auto app = RowTablePlanConfig(NewRbo);
        app.MutableTableServiceConfig()->SetEnableKqpScanQuerySourceRead(true);

        TKikimrRunner kikimr(app);
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            $foo = (
                SELECT t1.Key AS Key
                FROM `/Root/KeyValue` AS t1
                JOIN `/Root/KeyValue` AS t2
                ON t1.Key = t2.Key
                GROUP BY t1.Key
            );
            SELECT t1.Key AS Key
            FROM $foo AS Foo
            JOIN `/Root/KeyValue` AS t1
            ON t1.Key = Foo.Key
            ORDER BY Key
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        if (NewRbo) {
            CheckSharedKeyValueScan(plan, 2);
            UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plan, "Name", "InnerJoin (BlockHash)"), 2);
            UNIT_ASSERT(FindPlanNodeByKv(plan, "Node Type", "Sort-Join").IsDefined());
            UNIT_ASSERT(FindPlanNodeByKv(plan, "Node Type", "Aggregate-Join").IsDefined());
            return;
        }

        auto join1 = FindPlanNodeByKv(plan, "Node Type", "Sort-InnerJoin (ScalarHash)-Filter-Filter");
        UNIT_ASSERT(join1.IsDefined());
        auto join2 = FindPlanNodeByKv(plan, "Node Type", "Aggregate-InnerJoin (ScalarHash)-Filter-Filter");
        UNIT_ASSERT(join2.IsDefined());
    }

    Y_UNIT_TEST(PureExpr) {
        NKikimrConfig::TAppConfig app;
        // ConstantExpr is produced by legacy compile-time literal execution.
        app.MutableTableServiceConfig()->SetEnableNewRBO(false);
        auto kikimr = DefaultKikimrRunner({}, app);
        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT 1,2,3 UNION ALL SELECT 4,5,6;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto constExpr = FindPlanNodeByKv(plan, "Node Type", "ConstantExpr");
        UNIT_ASSERT(constExpr.IsDefined());
    }

    Y_UNIT_TEST_TWIN(MultiUsedStage, NewRbo) {
        auto appCfg = RowTablePlanConfig(NewRbo);
        auto* spilling = appCfg.MutableTableServiceConfig()->MutableSpillingServiceConfig()->MutableLocalFileConfig();
        spilling->SetEnable(true);
        spilling->SetRoot("./spilling/");
        MakeDirIfNotExist("./spilling");
        auto kikimr = DefaultKikimrRunner({}, appCfg);

        auto db = kikimr.GetTableClient();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto it = db.StreamExecuteScanQuery(R"(
            select count(*) from `/Root/KeyValue` AS t1 join `/Root/KeyValue` AS t2 on t1.Key = t2.Key;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        if (NewRbo) {
            CheckSharedKeyValueScan(plan, 1);
            UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plan, "Name", "InnerJoin (BlockHash)"), 1);
            return;
        }

        bool containCte = false;
        auto& plans = plan.GetMapSafe().at("Plan").GetMapSafe().at("Plans");
        for (auto& planNode : plans.GetArraySafe()) {
            auto& planMap = planNode.GetMapSafe();
            if (planMap.contains("Subplan Name") && planMap["Subplan Name"].GetStringSafe().Contains("CTE")) {
                containCte = true;
                break;
            }
        }

        UNIT_ASSERT(containCte);
    }

    Y_UNIT_TEST(SqlIn) {
        auto kikimr = DefaultKikimrRunner();
        CreateSampleTables(kikimr);

        TStreamExecScanQuerySettings settings;
        settings.Explain(true);
        auto db = kikimr.GetTableClient();

        auto query = R"(
                SELECT Key, Value FROM `/Root/KeyValue` WHERE Key IN (1, 2, 3, 42)
                ORDER BY Key
            )";

        auto it = db.StreamExecuteScanQuery(query, settings).GetValueSync();
        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);
        Cerr << *res.PlanJson;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto unionNode = FindPlanNodeByKv(plan, "Node Type", "Sort-Union");
        if (unionNode.IsDefined()) {
            UNIT_ASSERT_EQUAL(unionNode.GetMap().at("Plans").GetArraySafe().size(), 4);
        } else {
            UNIT_ASSERT(FindPlanNodeByKv(plan, "Node Type", "Merge").IsDefined());
        }
    }

    Y_UNIT_TEST(ExplainDataQuery) {
        TKikimrSettings settings;
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExplainDataQuery(R"(
            SELECT Key, Value FROM `/Root/KeyValue` WHERE Key IN (1, 2, 3, 42) ORDER BY Key;
            SELECT Key, Value FROM `/Root/KeyValue` WHERE Key IN (1, 2, 3, 4*2) ORDER BY Key;
            SELECT count(distinct Value) FROM `/Root/KeyValue` WHERE Key > 20 and Key <= 120;
            SELECT count(distinct Value) FROM `/Root/KeyValue`;
            SELECT count(distinct Value) FROM `/Root/KeyValue` WHERE Key >= 10;
        )").ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        Cerr << "Plan " << result.GetPlan() << Endl;

        auto node = FindPlanNodeByKv(plan, "Name", "TableRangeScan");
        UNIT_ASSERT_EQUAL(node.GetMapSafe().at("Table").GetStringSafe(), "KeyValue");
        node = FindPlanNodeByKv(plan, "Name", "TableFullScan");
        UNIT_ASSERT_EQUAL(node.GetMapSafe().at("Table").GetStringSafe(), "KeyValue");

        node = FindPlanNodeByKv(plan, "Node Type", "TableLookup");
        if (node.IsDefined()) {
            UNIT_ASSERT_EQUAL(node.GetMapSafe().at("Table").GetStringSafe(), "KeyValue");
        }
    }

    Y_UNIT_TEST(FewEffects) {
        TKikimrSettings settings;
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/EightShard` SET Data=Data+1;
            UPDATE `/Root/EightShard` SET Data=Data-1 WHERE Key In (100,200,300);
            DELETE FROM `/Root/EightShard` WHERE Key > 350;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        Cerr << plan << Endl;

        auto upsertsCount = CountPlanNodesByKv(plan, "Name", "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(upsertsCount, 2);

        auto deletesCount = CountPlanNodesByKv(plan, "Name", "Delete");
        UNIT_ASSERT_VALUES_EQUAL(deletesCount, 1);

        auto fullScansCount = CountPlanNodesByKv(plan, "Node Type", "TableFullScan");
        UNIT_ASSERT_VALUES_EQUAL(fullScansCount, 1);

        auto rangeScansCount = CountPlanNodesByKv(plan, "Node Type", "TableRangeScan");
        UNIT_ASSERT_VALUES_EQUAL(rangeScansCount, 2);

        /* check tables section */
        const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
        UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/EightShard");

        THashMap<TString, int> counter;
        auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
            for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                ++counter[op.GetMapSafe().at("type").GetStringSafe()];
            }
        };

        countOperationsByType("reads");
        countOperationsByType("writes");

        UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], upsertsCount);
        UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], deletesCount);
        UNIT_ASSERT_VALUES_EQUAL(counter["FullScan"], fullScansCount);
        UNIT_ASSERT_VALUES_EQUAL(counter["Scan"], rangeScansCount);
    }

    Y_UNIT_TEST(ExplainDataQueryWithParams) {
        auto kikimr = DefaultKikimrRunner();
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExplainDataQuery(R"(
            DECLARE $value as Utf8;
            SELECT $value as value;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto result2 = session.ExplainDataQuery(R"(
            DECLARE $value as Utf8;
            SELECT $value as value;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result2.GetStatus(), EStatus::SUCCESS, result2.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(FullOuterJoin, NewRbo) {
        auto kikimr = DefaultKikimrRunner({}, RowTablePlanConfig(NewRbo));
        CreateSampleTables(kikimr);

        TStreamExecScanQuerySettings settings;
        settings.Explain(true);
        auto db = kikimr.GetTableClient();

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT l.Key, l.Text, l.Data, r.Value1, r.Value2
            FROM `/Root/EightShard` AS l FULL OUTER JOIN `/Root/FourShard` AS r
            ON l.Key = r.Key
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto join = FindPlanNodeByKv(plan, "Node Type", NewRbo ? "Join" : "FullJoin (Dict)");
        UNIT_ASSERT_C(join.IsDefined(), plan);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(join, "Name", NewRbo ? "FullJoin (BlockHash)" : "FullJoin (Dict)"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(join, "Node Type", "HashShuffle"), 2);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(join, "Table", "EightShard"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(join, "Table", "FourShard"), 1);
    }

    Y_UNIT_TEST(ReadTableRangesFullScan) {
        auto kikimr = DefaultKikimrRunner();
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);
        auto db = kikimr.GetTableClient();

        auto session = db.CreateSession().GetValueSync().GetSession();

        auto res = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TwoKeys` (
                Key1 Int32,
                Key2 Int32,
                Value Int32,
                PRIMARY KEY (Key1, Key2)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

        auto result = session.ExecuteDataQuery(R"(
            REPLACE INTO `TwoKeys` (Key1, Key2, Value) VALUES
                (1, 1, 1),
                (2, 1, 2),
                (3, 2, 3),
                (4, 2, 4),
                (1000, 100, 5),
                (1001, 101, 6),
                (1002, 102, 7),
                (1003, 103, 8);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        TVector<std::pair<TString, TVector<TString>>> testData = {
            {
                "SELECT * FROM `/Root/TwoKeys`;",
                {"TableFullScan", "Collect-TableFullScan"}
            },
            {
                "SELECT * FROM `/Root/TwoKeys` WHERE Key2 > 101;",
                {"Filter-TableFullScan"}
            }
        };

        for (auto& data: testData) {
            auto it = db.StreamExecuteScanQuery(data.first, settings).GetValueSync();

            auto res = CollectStreamResult(it);
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            UNIT_ASSERT(res.PlanJson);

            Cerr << *res.PlanJson << Endl;

            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*res.PlanJson, &plan, true);
            UNIT_ASSERT(ValidatePlanNodeIds(plan));

            auto read = FindPlanNodeByKv(plan, "Node Type", data.second[0]);
            if (!read.IsDefined()) {
                size_t i = 1;
                while (!read.IsDefined() && i < data.second.size()) {
                    read = FindPlanNodeByKv(plan, "Node Type", data.second[i]);
                }
            }
            UNIT_ASSERT(read.IsDefined());

            auto rangesKeys = FindPlanNodeByKv(plan, "ReadRangesKeys", "[]");
            UNIT_ASSERT(!rangesKeys.IsDefined());

            auto expected = FindPlanNodeByKv(plan, "ReadRangesExpectedSize", "");
            UNIT_ASSERT(!expected.IsDefined());
        }
    }

    Y_UNIT_TEST(ReadTableRanges) {
        auto kikimr = DefaultKikimrRunner();
        CreateSampleTables(kikimr);

        TStreamExecScanQuerySettings settings;
        settings.Explain(true);
        auto db = kikimr.GetTableClient();

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT * FROM `/Root/KeyValue`
            WHERE Key >= 2000 OR Key < 99 + 1;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);

        Cerr << *res.PlanJson << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto read = FindPlanNodeByKv(plan, "Node Type", "TableRangeScan");
        if (!read.IsDefined()) {
            read = FindPlanNodeByKv(plan, "Name", "TableRangeScan");
        }
        UNIT_ASSERT(read.IsDefined());
        auto keys = FindPlanNodeByKv(plan, "ReadRangesKeys", "[\"Key\"]");
        UNIT_ASSERT(keys.IsDefined());
        auto count = FindPlanNodeByKv(plan, "ReadRangesExpectedSize", "2");
        UNIT_ASSERT(count.IsDefined());
    }

    Y_UNIT_TEST_TWIN(Predicates, NewRbo) {
        auto kikimr = DefaultKikimrRunner({}, RowTablePlanConfig(NewRbo));
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto res = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TwoKeys` (
                Key1 Int32,
                Key2 Int32,
                Value Int64,
                PRIMARY KEY (Key1, Key2)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

        auto result = session.ExecuteDataQuery(R"(
            REPLACE INTO `TwoKeys` (Key1, Key2, Value) VALUES
                (1, 1, 1),
                (2, 1, 2),
                (3, 2, 3),
                (4, 2, 4),
                (1000, 100, 5),
                (1001, 101, 6),
                (1002, 102, 7),
                (1003, 103, 8);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const TString prefix = NewRbo ? "`/Root/TwoKeys`." : "item.";
        const TString castKey = NewRbo ? "CAST(" + prefix + "Key2 AS Int64?)" : prefix + "Key2";
        TVector<std::pair<TString, TString>> testData = {
            {
                "SELECT * FROM `/Root/TwoKeys` WHERE Value > 5 And Value <= 10",
                prefix + "Value > 5 AND " + prefix + "Value <= 10"
            },
            {
                "SELECT * FROM `/Root/TwoKeys` WHERE Key2 < 100 Or Value == 5",
                prefix + "Key2 < 100 OR " + prefix + (NewRbo ? "Value = 5" : "Value == 5")
            },
            {
                "SELECT * FROM `/Root/TwoKeys` WHERE Key2 < 100 And Key2 >= 10 And Value != 5",
                prefix + "Key2 < 100 AND " + prefix + "Key2 >= 10 AND " + prefix + "Value != 5"
            },
            {
                "SELECT * FROM `/Root/TwoKeys` WHERE Key2 < 10 Or Cast(Key2 As Int64) < Value",
                prefix + "Key2 < 10 OR " + castKey + " < " + prefix + "Value"
            }
        };

        for (const auto& [query, predicate] : testData) {
            auto it = db.StreamExecuteScanQuery(query, settings).GetValueSync();
            auto res = CollectStreamResult(it);

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            UNIT_ASSERT(res.PlanJson);

            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*res.PlanJson, &plan, true);
            UNIT_ASSERT(ValidatePlanNodeIds(plan));

            auto filter = FindPlanNodeByKv(plan, "Name", "Filter");
            UNIT_ASSERT(filter.IsDefined());
            UNIT_ASSERT_C(filter.GetMapSafe().at("Predicate") == predicate,
                          TStringBuilder() << "For query: " << query
                          << " expected predicate: " << predicate
                          << " but received: " << filter.GetMapSafe().at("Predicate"));
        }
    }

    Y_UNIT_TEST_TWIN(MergeConnection, NewRbo) {
        auto kikimr = DefaultKikimrRunner({}, RowTablePlanConfig(NewRbo));
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto db = kikimr.GetTableClient();

        auto it = db.StreamExecuteScanQuery(R"(
            SELECT * FROM `/Root/KeyValue` ORDER BY Key;
        )", settings).GetValueSync();

        auto res = CollectStreamResult(it);
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(res.PlanJson);

        Cerr << res.PlanJson << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*res.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto merge = FindPlanNodeByKv(
            plan,
            "Node Type",
            "Merge"
        );
        UNIT_ASSERT(merge.IsDefined());
        const auto& sortColumns = merge.GetMapSafe().at("SortColumns").GetArraySafe();
        UNIT_ASSERT(sortColumns.size() == 1);
        if (NewRbo) {
            UNIT_ASSERT_VALUES_EQUAL(sortColumns[0]["Column"].GetStringSafe(), "/Root/KeyValue.Key");
            UNIT_ASSERT(sortColumns[0]["Ascending"].GetBooleanSafe());
        } else {
            UNIT_ASSERT(sortColumns.at(0) == "Key (Asc)");
        }
    }

    Y_UNIT_TEST_TWIN(SsaProgramInJsonPlan, NewRbo) {
        NKikimrConfig::TAppConfig app;
        app.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        app.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        TKikimrRunner kikimr(TKikimrSettings(app).SetWithSampleTables(false));
        TStreamExecScanQuerySettings settings;
        settings.Explain(true);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto res = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/OlapTable` (
                Key Int32 NOT NULL,
                Value Int64,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(Key)
            WITH (STORE = COLUMN);
        )").GetValueSync();
        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());

        TString query = "SELECT * FROM `/Root/OlapTable` WHERE Value > 0;";
        auto it = db.StreamExecuteScanQuery(query, settings).GetValueSync();
        auto streamRes = CollectStreamResult(it);

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        UNIT_ASSERT(streamRes.PlanJson);

        Cerr << streamRes.PlanJson.GetOrElse("NO_PLAN") << Endl;
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*streamRes.PlanJson, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        if (NewRbo) {
            const auto read = GetRboOlapRead(plan, "/Root/OlapTable");
            UNIT_ASSERT_VALUES_EQUAL(read["Name"].GetStringSafe(), "TableFullScan");
            UNIT_ASSERT_VALUES_EQUAL(read["ReadColumns"].GetArraySafe().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(read["ReadColumns"][0].GetStringSafe(), "Key");
            UNIT_ASSERT_VALUES_EQUAL(read["ReadColumns"][1].GetStringSafe(), "Value");
            UNIT_ASSERT_VALUES_EQUAL(read["Predicate"].GetStringSafe(), "`/Root/OlapTable`.Value > 0");
            const TOlapPhysicalPlan physical(TString(streamRes.QueryStats->Getquery_ast()));
            UNIT_ASSERT_C(physical.FindInProcess("KqpOlapFilter"), *streamRes.PlanJson);
            return;
        }

        auto readNode = FindPlanNodeByKv(plan, "Node Type", "Filter-TableFullScan");
        UNIT_ASSERT(readNode.IsDefined());

        auto& operators = readNode.GetMapSafe().at("Operators").GetArraySafe();
        for (auto& op : operators) {
            if (op.GetMapSafe().at("Name") == "TableFullScan") {
                UNIT_ASSERT(op.GetMapSafe().at("SsaProgram").IsDefined());
            }
        }
    }

    Y_UNIT_TEST(SsaBinaryKernelArgumentTypes) {
        const auto functions = ExplainOlapSsaFunctions(
            R"(SELECT Key FROM `/Root/OlapTable` WHERE Value < Date("2025-01-01");)");
        bool found = false;
        for (const auto& function : functions) {
            if (!function.Has("Arguments")) {
                continue;
            }
            const auto& arguments = function["Arguments"].GetArraySafe();
            if (arguments.size() != 2 || !arguments[1].Has("YqlDataTypeId")
                || arguments[1]["YqlDataTypeId"].GetUIntegerRobust() != NScheme::NTypeIds::Date) {
                continue;
            }
            UNIT_ASSERT_C(arguments[0].Has("YqlDataTypeId"), function);
            UNIT_ASSERT_VALUES_EQUAL(arguments[0]["YqlDataTypeId"].GetUIntegerRobust(), NScheme::NTypeIds::Timestamp);
            found = true;
        }
        UNIT_ASSERT_C(found, "Timestamp < Date comparison not found in SSA program");
    }

    Y_UNIT_TEST(SsaTernaryKernelArgumentTypes) {
        const auto functions = ExplainOlapSsaFunctions(R"(
            SELECT Key FROM `/Root/OlapTable`
            WHERE IF(Value < Date("2025-01-01"),
                Value > Timestamp("2024-01-01T00:00:00Z"),
                Value = Timestamp("2026-01-01T00:00:00Z"));
        )");
        bool found = false;
        for (const auto& function : functions) {
            if (!function.Has("Arguments")) {
                continue;
            }
            const auto& arguments = function["Arguments"].GetArraySafe();
            if (arguments.size() != 3) {
                continue;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(arguments[0]["YqlDataTypeId"].GetUIntegerRobust(), NScheme::NTypeIds::Bool, function);
            UNIT_ASSERT_VALUES_EQUAL_C(arguments[1]["YqlDataTypeId"].GetUIntegerRobust(), NScheme::NTypeIds::Bool, function);
            UNIT_ASSERT_VALUES_EQUAL_C(arguments[2]["YqlDataTypeId"].GetUIntegerRobust(), NScheme::NTypeIds::Bool, function);
            found = true;
        }
        UNIT_ASSERT_C(found, "IF function not found in SSA program");
    }

    Y_UNIT_TEST(SsaUnaryKernelArgumentType) {
        const auto functions = ExplainOlapSsaFunctions(R"(
            SELECT Key FROM `/Root/OlapTable`
            WHERE NOT (Value < Date("2025-01-01") AND Value > Timestamp("2024-01-01T00:00:00Z"));
        )");
        bool found = false;
        for (const auto& function : functions) {
            if (!function.Has("KernelIdx") || !function.Has("Arguments")) {
                continue;
            }
            const auto& arguments = function["Arguments"].GetArraySafe();
            if (arguments.size() != 1) {
                continue;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(arguments[0]["YqlDataTypeId"].GetUIntegerRobust(), NScheme::NTypeIds::Bool, function);
            found = true;
        }
        UNIT_ASSERT_C(found, "unary YQL kernel not found in SSA program");
    }

    Y_UNIT_TEST(IdxFullscan) {
        TKikimrSettings settings;
        settings.SetDomainRoot(KikimrDefaultUtDomainRoot);

        TKikimrRunner kikimr(settings);
        CreateSampleTables(kikimr);

        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto res = session.ExplainDataQuery(R"(
            SELECT t.*
            FROM
               (SELECT * FROM `/Root/test_table_idx_idx`
               WHERE `str_field` is NULL
               ) as idx
            INNER JOIN
               `/Root/test_table_idx` AS t
            USING (`id`)
        )").GetValueSync();

        UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
        auto strPlan = res.GetPlan();
        UNIT_ASSERT(!strPlan.empty());

        Cerr << strPlan << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(strPlan, &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        auto fullscan = FindPlanNodeByKv(
            plan,
            "Name",
            "TableFullScan"
       );
        UNIT_ASSERT(!fullscan.IsDefined());
    }

    Y_UNIT_TEST(MultiJoinCteLinks) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableKqpDataQueryStreamIdxLookupJoin(false);
        TKikimrRunner kikimr{settings};
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExplainDataQuery(R"(
            select * from `/Root/KeyValue` as kv
                inner join `/Root/EightShard` as es on kv.Key == es.Key;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        Cerr << result.GetPlan() << Endl;
        Cout << result.GetPlan() << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);

        auto cteLink0 = FindPlanNodeByKv(
            plan,
            "CTE Name",
            "precompute_0_0"
        );
        UNIT_ASSERT(cteLink0.IsDefined());

        auto cteLink1 = FindPlanNodeByKv(
            plan,
            "Subplan Name",
            "CTE precompute_0_0"
        );

        UNIT_ASSERT(cteLink1.IsDefined());
    }

    Y_UNIT_TEST_TWIN(CreateTableAs, Stats) {
        auto kikimrSettings = TKikimrSettings().SetWithSampleTables(false).SetEnableTempTables(true);
        kikimrSettings.AppConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        TKikimrRunner kikimr(kikimrSettings);
        auto client = kikimr.GetQueryClient();

        {
            auto result = client.ExecuteQuery( R"(
                CREATE TABLE `/Root/Source` (
                    Col1 Uint64 NOT NULL,
                    Col2 Int32,
                    PRIMARY KEY (Col1)
                )
                WITH (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10);
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto result = client.ExecuteQuery( R"(
                SELECT * FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto settings = NYdb::NQuery::TExecuteQuerySettings()
            .ExecMode(NYdb::NQuery::EExecMode::Explain);
        if (Stats) {
            settings.StatsMode(NYdb::NQuery::EStatsMode::Full);
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `/Root/Destination` (
                    PRIMARY KEY (Col1)
                )
                WITH (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT * FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(result.GetResultSets().empty());

            UNIT_ASSERT(result.GetStats());
            UNIT_ASSERT(result.GetStats()->GetPlan());

            Cerr << "PLAN::" << *result.GetStats()->GetPlan() << Endl;

            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
            UNIT_ASSERT(ValidatePlanNodeIds(plan));

            auto sink = FindPlanNodeByKv(
                plan,
                "Name",
                "FillTable"
            );

            UNIT_ASSERT(sink.IsDefined());

            UNIT_ASSERT_VALUES_EQUAL(sink["SinkType"], "KqpTableSink");
            UNIT_ASSERT_VALUES_EQUAL(sink["Path"], "/Root/Destination");
            UNIT_ASSERT_VALUES_EQUAL(sink["Table"], "Destination");
        }

        {
            auto result = client.ExecuteQuery(R"(
                CREATE TABLE `test/Destination2` (
                    PRIMARY KEY (Col1)
                )
                WITH (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT * FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(result.GetResultSets().empty());

            UNIT_ASSERT(result.GetStats());
            UNIT_ASSERT(result.GetStats()->GetPlan());

            Cerr << "PLAN::" << *result.GetStats()->GetPlan() << Endl;

            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
            UNIT_ASSERT(ValidatePlanNodeIds(plan));

            auto sink = FindPlanNodeByKv(
                plan,
                "Name",
                "FillTable"
            );

            UNIT_ASSERT(sink.IsDefined());

            UNIT_ASSERT_VALUES_EQUAL(sink["SinkType"], "KqpTableSink");
            UNIT_ASSERT_VALUES_EQUAL(sink["Path"], "/Root/test/Destination2");
            UNIT_ASSERT_VALUES_EQUAL(sink["Table"], "test/Destination2");
        }

        {
            auto result = client.ExecuteQuery(R"(
                PRAGMA TablePathPrefix("/Root/test");

                CREATE TABLE `test2/Destination3` (
                    PRIMARY KEY (Col1)
                )
                WITH (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 4)
                AS SELECT * FROM `/Root/Source`;
            )", NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(result.GetResultSets().empty());

            UNIT_ASSERT(result.GetStats());
            UNIT_ASSERT(result.GetStats()->GetPlan());

            Cerr << "PLAN::" << *result.GetStats()->GetPlan() << Endl;

            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
            UNIT_ASSERT(ValidatePlanNodeIds(plan));

            auto sink = FindPlanNodeByKv(
                plan,
                "Name",
                "FillTable"
            );

            UNIT_ASSERT(sink.IsDefined());

            UNIT_ASSERT_VALUES_EQUAL(sink["SinkType"], "KqpTableSink");
            UNIT_ASSERT_VALUES_EQUAL(sink["Path"], "/Root/test/test2/Destination3");
            UNIT_ASSERT_VALUES_EQUAL(sink["Table"], "test/test2/Destination3");
        }
    }

    Y_UNIT_TEST_TWIN(UpdateConditional, UseStreamIndex) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/EightShard` SET Data=Data+1 WHERE Data > 0;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));
        NJson::WriteJson(&Cerr, &plan, true);

        auto upsertsCount = CountPlanNodesByKv(plan, "Name", "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(upsertsCount, 1);

        auto fullScansCount = CountPlanNodesByKv(plan, "Node Type", "TableFullScan");
        UNIT_ASSERT_VALUES_EQUAL(fullScansCount, 1);

        /* check tables section */
        const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
        UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/EightShard");

        THashMap<TString, int> counter;
        auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
            for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                ++counter[op.GetMapSafe().at("type").GetStringSafe()];
            }
        };

        countOperationsByType("reads");
        countOperationsByType("writes");

        UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], upsertsCount);
        UNIT_ASSERT_VALUES_EQUAL(counter["FullScan"], fullScansCount);
        UNIT_ASSERT_VALUES_EQUAL(counter["Lookup"], 0);
    }

    Y_UNIT_TEST(UpdateConditionalKey) {
        TKikimrSettings settings;
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/EightShard` SET Data=Data-1 WHERE Key In (100,200,300);
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        Cerr << plan << Endl;

        auto upsertsCount = CountPlanNodesByKv(plan, "Name", "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(upsertsCount, 1);

        auto rangeScansCount = CountPlanNodesByKv(plan, "Node Type", "TableRangeScan");
        UNIT_ASSERT_VALUES_EQUAL(rangeScansCount, 1);

        /* check tables section */
        const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
        UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/EightShard");

        THashMap<TString, int> counter;
        auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
            for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                ++counter[op.GetMapSafe().at("type").GetStringSafe()];
            }
        };

        countOperationsByType("reads");
        countOperationsByType("writes");

        UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], upsertsCount);
        UNIT_ASSERT_VALUES_EQUAL(counter["Scan"], rangeScansCount);
    }

    Y_UNIT_TEST(UpdateOn) {
        TKikimrSettings settings;
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/EightShard` ON SELECT 100 AS Key, 0 AS Data;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        Cerr << plan << Endl;

        auto updatesCount = CountPlanNodesByKv(plan, "Name", "Update");
        UNIT_ASSERT_VALUES_EQUAL(updatesCount, 1);

        auto lookupCount = CountPlanNodesByKv(plan, "Node Type", "TableLookup");
        UNIT_ASSERT_VALUES_EQUAL(lookupCount, 0);

        /* check tables section */
        const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
        UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/EightShard");

        THashMap<TString, int> counter;
        auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
            for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                ++counter[op.GetMapSafe().at("type").GetStringSafe()];
            }
        };

        countOperationsByType("writes");

        UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpdate"], updatesCount);
        UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 0);
        UNIT_ASSERT_VALUES_EQUAL(counter["Lookup"], lookupCount);
    }

    Y_UNIT_TEST(UpsertWithReturningPlan) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            --!syntax_v1

            CREATE TABLE `/Root/ReturningDst` (Key Uint64, Value String, PRIMARY KEY (Key));
            CREATE TABLE `/Root/ReturningSrc` (Key Uint64, Value String, PRIMARY KEY (Key));
        )").GetValueSync());

        auto explain = [&](const TString& query) {
            auto result = session.ExplainDataQuery(query).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            NJson::TJsonValue plan;
            NJson::ReadJsonTree(result.GetPlan(), &plan, true);
            UNIT_ASSERT(ValidatePlanNodeIds(plan));

            Cerr << plan << Endl;
            return plan;
        };

        auto plainPlan = explain(R"(
            UPSERT INTO `/Root/ReturningDst` SELECT * FROM `/Root/ReturningSrc`;
        )");
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plainPlan, "Node Type", "Sink"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plainPlan, "Node Type", "ReturningSink"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plainPlan, "Node Type", "ResultSet"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plainPlan, "Name", "Upsert"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(plainPlan, "Node Type", "TableFullScan"), 1);

        const auto& plainSimplified = plainPlan.GetMapSafe().at("SimplifiedPlan");
        auto plainSimplifiedUpsert = FindPlanNodeByKv(plainSimplified, "Node Type", "Upsert");
        UNIT_ASSERT(plainSimplifiedUpsert.IsDefined());
        UNIT_ASSERT(plainSimplifiedUpsert.GetMapSafe().contains("Plans"));

        auto returningPlanJson = explain(R"(
            UPSERT INTO `/Root/ReturningDst` SELECT * FROM `/Root/ReturningSrc` RETURNING *;
        )");

        const auto& returningPlan = returningPlanJson.GetMapSafe().at("Plan");
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(returningPlanJson, "Node Type", "Sink"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(returningPlanJson, "Node Type", "ReturningSink"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(returningPlanJson, "Name", "Upsert"), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountPlanNodesByKv(returningPlanJson, "Node Type", "TableFullScan"), 1);

        // The plan must end with a clean ResultSet node whose direct child is the sink stage
        // (instead of a combined "ResultSet-Sink" node and a stray empty CTE reference).
        auto resultSet = FindPlanNodeByKv(returningPlan, "Node Type", "ResultSet");
        UNIT_ASSERT(resultSet.IsDefined());
        const auto& resultSetPlans = resultSet.GetMapSafe().at("Plans").GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(resultSetPlans.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resultSetPlans[0].GetMapSafe().at("Node Type").GetStringSafe(), "ReturningSink");

        bool hasEmptyNodeType = false;
        bool hasCteName = false;
        std::function<void(const NJson::TJsonValue&)> scan = [&](const NJson::TJsonValue& node) {
            const auto& map = node.GetMapSafe();
            if (map.contains("Node Type") && map.at("Node Type").GetStringSafe().empty()) {
                hasEmptyNodeType = true;
            }
            if (map.contains("CTE Name")) {
                hasCteName = true;
            }
            if (map.contains("Plans")) {
                for (const auto& subplan : map.at("Plans").GetArraySafe()) {
                    scan(subplan);
                }
            }
        };
        scan(returningPlan);
        UNIT_ASSERT(!hasEmptyNodeType);
        UNIT_ASSERT(!hasCteName);

        // The simplified plan (operator tree) must keep the reads connected under the sink.
        const auto& simplified = returningPlanJson.GetMapSafe().at("SimplifiedPlan");
        auto simplifiedUpsert = FindPlanNodeByKv(simplified, "Node Type", "Upsert");
        UNIT_ASSERT(simplifiedUpsert.IsDefined());
        UNIT_ASSERT(simplifiedUpsert.GetMapSafe().contains("Plans"));

        session.Close();
    }

    Y_UNIT_TEST_TWIN(UpdateSecondaryConditional, UseStreamIndex) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        CreateSampleTablesWithIndex(session);

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/SecondaryKeys` SET Fk=Fk+1 WHERE Value != "test";
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        NJson::WriteJson(&Cerr, &plan, true);

        auto upsertsCount = CountPlanNodesByKv(plan, "Name", "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(upsertsCount, (UseStreamIndex ? 1 : 2));

        auto deletesCount = CountPlanNodesByKv(plan, "Name", "Delete");
        UNIT_ASSERT_VALUES_EQUAL(deletesCount, (UseStreamIndex ? 0 : 1));

        auto fullScansCount = CountPlanNodesByKv(plan, "Node Type", "TableFullScan");
        UNIT_ASSERT_VALUES_EQUAL(fullScansCount, 1);

        /* check tables section */
        {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("reads");
            countOperationsByType("writes");

            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["FullScan"], fullScansCount);
            UNIT_ASSERT_VALUES_EQUAL(counter["Lookup"], 0);
        }

        {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[1].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys/Index/indexImplTable");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("writes");

            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], 1);
        }
    }

    Y_UNIT_TEST_TWIN(UpdateSecondaryConditionalPrimaryKey, UseStreamIndex) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/SecondaryKeys` SET Fk=Fk+1 WHERE Key IN (1, 2, 3);
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));
        NJson::WriteJson(&Cerr, &plan, true);

        auto upsertsCount = CountPlanNodesByKv(plan, "Name", "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(upsertsCount, (UseStreamIndex ? 1 : 2));

        auto deletesCount = CountPlanNodesByKv(plan, "Name", "Delete");
        UNIT_ASSERT_VALUES_EQUAL(deletesCount, (UseStreamIndex ? 0 : 1));

        auto fullScansCount = CountPlanNodesByKv(plan, "Node Type", "TableRangeScan");
        UNIT_ASSERT_VALUES_EQUAL(fullScansCount, 1);

        /* check tables section */
        {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("reads");
            countOperationsByType("writes");

            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpdate"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["Scan"], fullScansCount);
            UNIT_ASSERT_VALUES_EQUAL(counter["Lookup"], 0);
        }

        {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[1].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys/Index/indexImplTable");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("writes");

            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], 1);
        }
    }

    Y_UNIT_TEST_TWIN(UpdateSecondaryConditionalSecondaryKey, UseStreamIndex) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/SecondaryKeys` SET Fk=Fk+1 WHERE Fk IN (1, 2, 3);
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        Cerr << plan << Endl;

        auto upsertsCount = CountPlanNodesByKv(plan, "Name", "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(upsertsCount, (UseStreamIndex ? 1 : 2));

        auto updatesCount = CountPlanNodesByKv(plan, "Name", "Update");
        UNIT_ASSERT_VALUES_EQUAL(updatesCount, 0);

        auto deletesCount = CountPlanNodesByKv(plan, "Name", "Delete");
        UNIT_ASSERT_VALUES_EQUAL(deletesCount, (UseStreamIndex ? 0 : 1));

        auto fullScansCount = CountPlanNodesByKv(plan, "Node Type", "TableRangeScan");
        UNIT_ASSERT_VALUES_EQUAL(fullScansCount, 1);

        /* check tables section */
        {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("writes");

            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpdate"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], 0);
        }

        if (!UseStreamIndex) {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[1].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys/Index/indexImplTable");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("reads");
            if (!UseStreamIndex) {
                countOperationsByType("writes");
            }
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], UseStreamIndex ? 0 : 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], UseStreamIndex ? 0 : 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["Scan"], fullScansCount);
        }
    }

    Y_UNIT_TEST_TWIN(UpdateOnSecondary, UseStreamIndex) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(UseStreamIndex);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/SecondaryKeys` ON SELECT 100 AS Key, 100 AS Fk, "test" AS Value;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));
        NJson::WriteJson(&Cerr, &plan, true);

        auto updatesCount = CountPlanNodesByKv(plan, "Name", "Update");
        UNIT_ASSERT_VALUES_EQUAL(updatesCount, 0); // Rows have beed read already, so it's better to use upsert.

        auto upsertsCount = CountPlanNodesByKv(plan, "Name", "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(upsertsCount, (UseStreamIndex ? 1 : 2));

        auto deletesCount = CountPlanNodesByKv(plan, "Name", "Delete");
        UNIT_ASSERT_VALUES_EQUAL(deletesCount, (UseStreamIndex ? 0 : 1));

        auto lookupCount = CountPlanNodesByKv(plan, "Node Type", "TableLookup");
        UNIT_ASSERT_VALUES_EQUAL(lookupCount, (UseStreamIndex ? 0 : 1));

        /* check tables section */
        {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("reads");
            countOperationsByType("writes");

            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpdate"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["Lookup"], 1);
        }

        {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[1].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys/Index/indexImplTable");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("writes");

            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpdate"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["Lookup"], 0);
        }
    }

    Y_UNIT_TEST(UpdateOnSecondaryWithoutSecondaryKey) {
        TKikimrSettings settings;
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();
        CreateSampleTablesWithIndex(session);

        auto result = session.ExplainDataQuery(R"(
            UPDATE `/Root/SecondaryKeys` ON SELECT 100 AS Key, "test" AS Value;
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        Cerr << plan << Endl;

        auto updatesCount = CountPlanNodesByKv(plan, "Name", "Update");
        UNIT_ASSERT_VALUES_EQUAL(updatesCount, 1);

        auto upsertsCount = CountPlanNodesByKv(plan, "Name", "Upsert");
        UNIT_ASSERT_VALUES_EQUAL(upsertsCount, 0);

        auto deletesCount = CountPlanNodesByKv(plan, "Name", "Delete");
        UNIT_ASSERT_VALUES_EQUAL(deletesCount, 0);

        auto lookupCount = CountPlanNodesByKv(plan, "Node Type", "TableLookup");
        UNIT_ASSERT_VALUES_EQUAL(lookupCount, 0);

        /* check tables section */
        {
            const auto& tableInfo = plan.GetMapSafe().at("tables").GetArraySafe()[0].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL(tableInfo.at("name"), "/Root/SecondaryKeys");

            THashMap<TString, int> counter;
            auto countOperationsByType = [&tableInfo, &counter](const auto& type) {
                for (const auto& op : tableInfo.at(type).GetArraySafe()) {
                    ++counter[op.GetMapSafe().at("type").GetStringSafe()];
                }
            };

            countOperationsByType("writes");

            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpsert"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiUpdate"], 1);
            UNIT_ASSERT_VALUES_EQUAL(counter["MultiErase"], 0);
            UNIT_ASSERT_VALUES_EQUAL(counter["Lookup"], lookupCount);
        }

        UNIT_ASSERT_VALUES_EQUAL(plan.GetMapSafe().at("tables").GetArraySafe().size(), 1);
    }

    Y_UNIT_TEST_TWIN(ExplainQueryWithUndeclaredParams, NewRbo) {
        auto kikimr = DefaultKikimrRunner({}, RowTablePlanConfig(NewRbo));
        auto db = kikimr.GetQueryClient();

        auto params = TParamsBuilder()
            .AddParam("$min_key")
                .Uint64(10)
                .Build()
            .AddParam("$max_key")
                .Uint64(100)
                .Build()
            .Build();

        auto result = db.ExecuteQuery(
            R"(
                SELECT * FROM `/Root/KeyValue` WHERE Key >= $min_key AND Key <= $max_key;
            )",
            NYdb::NQuery::TTxControl::NoTx(),
            params,
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
        ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto plan = result.GetStats()->GetPlan();
        UNIT_ASSERT(plan);
        Cerr << *plan << Endl;

        NJson::TJsonValue planJson;
        NJson::ReadJsonTree(*plan, &planJson, true);
        UNIT_ASSERT(ValidatePlanNodeIds(planJson));

        auto range = NewRbo
            ? FindPlanNodeByKv(planJson, "ReadRanges", R"(["[{Key: $min_key}, {Key: $max_key}]"])")
            : FindPlanNodeByKv(planJson, "ReadRange", R"(["Key [$min_key, $max_key]"])");
        UNIT_ASSERT_C(range.IsDefined(), "Expected an inclusive range with both parameter references");
    }

    Y_UNIT_TEST(ExplainUpsertWithUndeclaredParamsNoSideEffects) {
        auto kikimr = DefaultKikimrRunner();
        auto db = kikimr.GetQueryClient();

        auto readTable = [&]() {
            auto result = db.ExecuteQuery(
                R"(SELECT Key, Value FROM `/Root/KeyValue` ORDER BY Key;)",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            return FormatResultSetYson(result.GetResultSet(0));
        };

        auto dataBefore = readTable();

        auto params = TParamsBuilder()
            .AddParam("$key")
                .Uint64(999)
                .Build()
            .AddParam("$value")
                .String("ExplainShouldNotInsertThis")
                .Build()
            .Build();

        auto explainResult = db.ExecuteQuery(
            R"(UPSERT INTO `/Root/KeyValue` (Key, Value) VALUES ($key, $value);)",
            NYdb::NQuery::TTxControl::NoTx(),
            params,
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
        ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

        auto plan = explainResult.GetStats()->GetPlan();
        UNIT_ASSERT(plan);
        Cerr << *plan << Endl;

        NJson::TJsonValue planJson;
        NJson::ReadJsonTree(*plan, &planJson, true);
        UNIT_ASSERT(ValidatePlanNodeIds(planJson));

        auto upsert = FindPlanNodeByKv(planJson, "Name", "Upsert");
        UNIT_ASSERT_C(upsert.IsDefined(), "Expected Upsert node in explain plan");

        auto dataAfter = readTable();
        UNIT_ASSERT_VALUES_EQUAL_C(dataBefore, dataAfter,
            "EXPLAIN should not modify data, but table contents changed");
    }

    Y_UNIT_TEST(UpsertWithIndex) {
        TKikimrSettings settings;
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto tableBuilder = db.GetTableBuilder();
        tableBuilder
            .AddNullableColumn("Key", EPrimitiveType::String)
            .AddNullableColumn("IndexedCol", EPrimitiveType::String)
            .AddNullableColumn("Value", EPrimitiveType::String);
        tableBuilder.SetPrimaryKeyColumns(std::vector<std::string>{"Key"});
        tableBuilder.AddSecondaryIndex("Idx", std::vector<std::string>{"IndexedCol"});
        auto result = session.CreateTable("/Root/TestTable", tableBuilder.Build()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();
        auto explainResult = querySession.ExecuteQuery(
            Q1_(R"(
                UPSERT INTO `/Root/TestTable` (Key, IndexedCol, Value) VALUES
                ("k1", "idx1", "val1");
            )"),
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
        ).ExtractValueSync();
        UNIT_ASSERT_C(explainResult.IsSuccess(), explainResult.GetIssues().ToString());
        UNIT_ASSERT(explainResult.GetStats().has_value());

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*explainResult.GetStats()->GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        Cerr << WriteJson(plan, /*formatOutput*/ true, /*sortkeys*/ false, /*validateUtf8*/ true) << Endl;

        
    }

    void UpsertSelectCommonSubexpressionReturningImpl(const std::function<void(const std::string&)>& testQuery) {
        static const std::vector<std::string> queries = {
            R"(
                DECLARE $key AS Int32;
                
                $cnt = SELECT COUNT(*)
                    FROM `/Root/test`
                    WHERE `col1` = $key;

                SELECT * FROM $cnt;

                $data = SELECT 0 AS `col1`, 0 AS `col2`;
                
                UPSERT INTO `/Root/test`
                    SELECT *
                    FROM $data
                    WHERE $cnt = 0
                    RETURNING `col1`, `col2`;
            )",
            R"(
                DECLARE $key AS Int32;
                
                $cnt = SELECT COUNT(*)
                    FROM `/Root/test`
                    WHERE `col1` = $key;

                $data = SELECT 0 AS `col1`, 0 AS `col2`;
                
                UPSERT INTO `/Root/test`
                    SELECT *
                    FROM $data
                    WHERE $cnt = 0
                    RETURNING `col1`, `col2`;

                SELECT * FROM $cnt;
            )",
            R"(
                DECLARE $key AS Int32;

                SELECT `col1`, `col2`
                    FROM `/Root/test`
                    WHERE `col1` = $key;
        
                $cnt = SELECT COUNT(*)
                    FROM `/Root/test`
                    WHERE `col1` = $key;

                $data = SELECT 0 AS `col1`, 0 AS `col2`;
                
                UPSERT INTO `/Root/test`
                    SELECT *
                    FROM $data
                    WHERE $cnt = 0
                    RETURNING `col1`, `col2`;
            )",
            R"(
                DECLARE $key AS Int32;
        
                $cnt = SELECT COUNT(*)
                    FROM `/Root/test`
                    WHERE `col1` = $key;

                $data = SELECT 0 AS `col1`, 0 AS `col2`;
                
                UPSERT INTO `/Root/test`
                    SELECT *
                    FROM $data
                    WHERE $cnt = 0
                    RETURNING `col1`, `col2`;

                SELECT `col1`, `col2`
                    FROM `/Root/test`
                    WHERE `col1` = $key;
            )"
        };

        for (const auto& query : queries) {
            testQuery(query);
        }
    }

    Y_UNIT_TEST(UpsertSelectCommonSubexpressionReturningTableClient) {
        TKikimrSettings settings;
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto createTable = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/test` (
                col1 Int32,
                col2 Int32,
                PRIMARY KEY (col1)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(createTable.GetStatus(), EStatus::SUCCESS, createTable.GetIssues().ToString());

        UpsertSelectCommonSubexpressionReturningImpl([&](const std::string& queryText) {
            auto result = session.ExplainDataQuery(queryText).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            NJson::TJsonValue plan;
            NJson::ReadJsonTree(result.GetPlan(), &plan, true);
            UNIT_ASSERT(ValidatePlanNodeIds(plan));

            Cerr << result.GetPlan() << Endl;
        });
    }

    Y_UNIT_TEST(UpsertSelectCommonSubexpressionReturningQueryClient) {
        TKikimrSettings settings;
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto createTable = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/test` (
                col1 Int32,
                col2 Int32,
                PRIMARY KEY (col1)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(createTable.GetStatus(), EStatus::SUCCESS, createTable.GetIssues().ToString());

        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();

        UpsertSelectCommonSubexpressionReturningImpl([&](const std::string& queryText) {
            auto result = querySession.ExecuteQuery(
                queryText,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT(result.GetStats().has_value());

            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
            UNIT_ASSERT(ValidatePlanNodeIds(plan));

            Cerr << *result.GetStats()->GetPlan() << Endl;
        });
    }
}

} // namespace NKqp
} // namespace NKikimr


