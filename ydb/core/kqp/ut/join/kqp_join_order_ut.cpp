#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/lib/ydb_cli/common/format.h>

#include <util/string/printf.h>
#include <util/string/join.h>

#include <algorithm>
#include <fstream>
#include <regex>
#include <set>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

TString GetStatic(const TString& filePath) {
    TString fullPath = SRC_("data/" + filePath);

    std::ifstream file(fullPath);

    if (!file.is_open()) {
        throw std::runtime_error("can't open + " + fullPath + " " + std::filesystem::current_path());
    }

    std::stringstream buffer;
    buffer << file.rdbuf();

    return buffer.str();
}

void CreateTables(NYdb::NQuery::TSession session, const TString& schemaPath, bool useColumnStore) {
    std::string query = GetStatic(schemaPath);

    if (useColumnStore) {
        std::regex pattern(R"(CREATE TABLE [^\(]+ \([^;]*\))", std::regex::multiline);
        query = std::regex_replace(query, pattern, "$& WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 16);");
    }

    auto res = session.ExecuteQuery(TString(query), NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
    res.GetIssues().PrintTo(Cerr);
    UNIT_ASSERT(res.IsSuccess());
}

void CreateView(NYdb::NQuery::TSession session, const TString& viewPath) {
    std::string query = GetStatic(viewPath);
    auto res = session.ExecuteQuery(TString(query), NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
    res.GetIssues().PrintTo(Cerr);
    UNIT_ASSERT(res.IsSuccess());
}

TString GetPrettyJSON(const NJson::TJsonValue& json) {
    TStringStream ss;
    NJsonWriter::TBuf writer;
    writer.SetIndentSpaces(2);
    writer.WriteJsonValue(&json);
    writer.FlushTo(&ss); ss << Endl;
    return ss.Str();
}

/*
 * A basic join order test. We define 5 tables sharing the same
 * key attribute and construct various full clique join queries
 */
static void CreateSampleTable(NYdb::NQuery::TSession session, bool useColumnStore) {
    CreateTables(session, "schema/rstuv.sql", useColumnStore);

    CreateTables(session, "schema/tpch.sql", useColumnStore);

    CreateTables(session, "schema/tpcds.sql", useColumnStore);

    CreateTables(session, "schema/tpcc.sql", useColumnStore);

    CreateTables(session, "schema/lookupbug.sql", useColumnStore);

    CreateTables(session, "schema/sortings.sql", useColumnStore);

    CreateTables(session, "schema/const_folding.sql", useColumnStore);


    {
        CreateTables(session, "schema/different_join_predicate_key_types.sql", false /* olap params are already set in schema */);
        const TString upsert =
        R"(
            UPSERT INTO t1 (id1) VALUES (1);
            UPSERT INTO t2 (id2, t1_id1) VALUES (1, 1);
            UPSERT INTO t3 (id3) VALUES (1);
        )";
        auto result =
            session.ExecuteQuery(
                upsert,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Execute)
            ).ExtractValueSync();

        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
    }

    CreateView(session, "view/tpch_random_join_view.sql");
}

struct TExecuteParams {
    bool RemoveLimitOperator = false;
    bool EnableSeparationComputeActorsFromRead = true;
};

static TKikimrRunner GetKikimrWithJoinSettings(
    bool useStreamLookupJoin = false,
    TString stats = "",
    bool useCBO = true,
    const TExecuteParams& params = {}
){
    TVector<NKikimrKqp::TKqpSetting> settings;

    NKikimrKqp::TKqpSetting setting;

    if (stats != "") {
        setting.SetName("OptOverrideStatistics");
        setting.SetValue(stats);
        settings.push_back(setting);
    }

    NKikimrConfig::TAppConfig appConfig;
    // These tests assert join plans and optimizer statistics produced by the legacy optimizer.
    appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
    appConfig.MutableTableServiceConfig()->SetEnableKqpDataQueryStreamIdxLookupJoin(useStreamLookupJoin);
    appConfig.MutableTableServiceConfig()->SetEnableOrderOptimizaionFSM(true);
    appConfig.MutableTableServiceConfig()->SetCompileTimeoutMs(TDuration::Minutes(10).MilliSeconds());
    if (!useCBO) {
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(0);
    } else {
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
    }
    TKikimrSettings serverSettings(appConfig);
    serverSettings.FeatureFlags.SetEnableSeparationComputeActorsFromRead(params.EnableSeparationComputeActorsFromRead);
    serverSettings.SetKqpSettings(settings);

    serverSettings.SetNodeCount(1);
    #if defined(_asan_enabled_)
        serverSettings.SetNodeCount(1);
    #endif

    serverSettings.WithSampleTables = false;

    return TKikimrRunner(serverSettings);
}

void Replace(std::string& s, const std::string& from, const std::string& to) {
    size_t pos = 0;
    while ((pos = s.find(from, pos)) != std::string::npos) {
        s.replace(pos, from.size(), to);
        pos += to.size();
    }
}

void PrintPlan(const TString& plan) {
    Cout << plan << Endl;
    NYdb::NConsoleClient::TQueryPlanPrinter queryPlanPrinter(NYdb::NConsoleClient::EDataFormat::PrettyTable, true, Cout, 0);
    queryPlanPrinter.Print(plan);

    std::string joinOrder = GetJoinOrder(plan).GetStringRobust();

    Cout << "JoinOrder: " << joinOrder << Endl;
    std::replace(joinOrder.begin(), joinOrder.end(), '[', '(');
    std::replace(joinOrder.begin(), joinOrder.end(), ']', ')');
    std::replace(joinOrder.begin(), joinOrder.end(), ',', ' ');
    joinOrder.erase(std::remove(joinOrder.begin(), joinOrder.end(), '\"'), joinOrder.end());
    joinOrder.erase(std::remove(joinOrder.begin(), joinOrder.end(), '\\'), joinOrder.end());


    size_t pos;
    std::string tpcdsTablePrefix = "test/ds/";
    while ((pos = joinOrder.find(tpcdsTablePrefix)) != std::string::npos) {
        joinOrder.erase(pos, tpcdsTablePrefix.length());
    }

    Cout << "JoinOrder" << joinOrder << Endl;
}

void CollectHashShuffleDescriptions(const NJson::TJsonValue& planNode, TVector<TString>& hashShuffles) {
    if (!planNode.IsMap()) {
        return;
    }

    const auto& planMap = planNode.GetMapSafe();
    if (auto nodeType = planMap.find("Node Type");
            nodeType != planMap.end() && nodeType->second.GetStringSafe() == "HashShuffle") {
        if (auto keyColumns = planMap.find("KeyColumns"); keyColumns != planMap.end()) {
            TVector<TString> keys;
            for (const auto& key : keyColumns->second.GetArraySafe()) {
                keys.push_back(key.GetStringSafe());
            }

            const auto hashFunc = planMap.contains("HashFunc")
                ? planMap.at("HashFunc").GetStringSafe()
                : TString("HashShuffle");
            hashShuffles.push_back(TStringBuilder()
                << hashFunc << "(" << JoinSeq(", ", keys) << ")");
        } else {
            hashShuffles.push_back(nodeType->second.GetStringSafe());
        }
    }

    if (auto plans = planMap.find("Plans"); plans != planMap.end()) {
        for (const auto& child : plans->second.GetArraySafe()) {
            CollectHashShuffleDescriptions(child, hashShuffles);
        }
    }
}

TVector<TString> CollectHashShuffleDescriptions(const TString& plan) {
    NJson::TJsonValue planRoot;
    NJson::ReadJsonTree(plan, &planRoot, true);

    TVector<TString> hashShuffles;
    CollectHashShuffleDescriptions(planRoot.GetMapSafe().at("SimplifiedPlan"), hashShuffles);
    return hashShuffles;
}

class TFindJoinWithLabels {
public:
    TFindJoinWithLabels(
        const NJson::TJsonValue& fullPlan
    )
        : Plan(
            GetDetailedJoinOrder(
                fullPlan.GetStringRobust(),
                TGetPlanParams{
                    .IncludeFilters = false,
                    .IncludeOptimizerEstimation = false,
                    .IncludeTables = true,
                    .IncludeShuffles = true
                }
            )
        )
    {}

    struct TJoin {
        TString Join;
        bool LhsShuffled;
        bool RhsShuffled;
    };

    enum ESearchSettings : ui32 {
        ExactMatch = 0, // We search join tree with full exact match of labels
        PartialMatch = 1 // We search the first join tree, which labels overlap provided.
    };

    TJoin Find(const TVector<TString>& labels, ESearchSettings settings = ExactMatch) {
        RequestedLabels = labels;
        Settings = settings;

        std::sort(RequestedLabels.begin(), RequestedLabels.end());
        TVector<TString> dummy;
        auto res = FindImpl(Plan, dummy);
        UNIT_ASSERT_C(!res.Join.empty(), "Join wasn't found.");
        return res;
    }

private:
    TJoin FindImpl(const NJson::TJsonValue& plan, TVector<TString>& subtreeLabels) {
        auto planMap = plan.GetMapSafe();
        if (!planMap.contains("table")) {
            TString opName = planMap.at("op_name").GetStringSafe();

            auto inputs = planMap.at("args").GetArraySafe();
            for (size_t i = 0; i < inputs.size(); ++i) {
                TVector<TString> childLabels;
                auto maybeJoin = FindImpl(inputs[i], childLabels);
                if (!maybeJoin.Join.empty()) {
                    return maybeJoin;
                }
                subtreeLabels.insert(subtreeLabels.end(), childLabels.begin(), childLabels.end());
            }

            if (AreRequestedLabels(subtreeLabels)) {
                TString lhsInput = inputs[0].GetMapSafe()["op_name"].GetStringSafe();
                TString rhsInput = inputs[1].GetMapSafe()["op_name"].GetStringSafe();
                return {opName, lhsInput.find("HashShuffle") != TString::npos, rhsInput.find("HashShuffle") != TString::npos};
            }

            return TJoin{};
        }

        subtreeLabels = {planMap.at("table").GetStringSafe()};
        return TJoin{};
    }

    bool AreRequestedLabels(TVector<TString> labels) {
        switch (Settings) {
            case ExactMatch: {
                std::sort(labels.begin(), labels.end());
                return RequestedLabels == labels;
            }
            case PartialMatch: {
                if (labels.size() < RequestedLabels.size()) {
                    return false;
                }

                for (const auto& requestedLabel: RequestedLabels) {
                    if (std::find(labels.begin(), labels.end(), requestedLabel) == labels.end()) {
                        return false;
                    }
                }
                return true;
            }
            default: {
                Y_ENSURE(false, "No such setting.");
            }
        }
    }

    ESearchSettings Settings;
    NJson::TJsonValue Plan;
    TVector<TString> RequestedLabels;
};


class TBenchMarkInvariantsChecker {
public:
    enum EBenchmark : std::uint32_t {
        Undefined = 0,
        TPCH = 1,
    };

    void Check(const TString& queryPath, const TString& fullPlan) {
        EBenchmark bench = GetBenchmarkByQueryPath(queryPath);
        switch (bench) {
            case TPCH: {
                CheckTPCH(fullPlan);
            }
            default: {
                return;
            }
        }
    }

private:
    EBenchmark GetBenchmarkByQueryPath(const TString& queryPath) {
        if (queryPath.find("tpch") != TString::npos) {
            return EBenchmark::TPCH;
        }

        return EBenchmark::Undefined;
    }

    void CheckTPCH(const TString& fullPlan) {
        TFindJoinWithLabels joinFinder(fullPlan);

        if (fullPlan.find("nation") != TString::npos) {
            auto join = joinFinder.Find({"nation"}, TFindJoinWithLabels::PartialMatch);
            AssertLookupOrMapJoin(join.Join);
        }

        if (fullPlan.find("region") != TString::npos) {
            auto join = joinFinder.Find({"region"}, TFindJoinWithLabels::PartialMatch);
            AssertLookupOrMapJoin(join.Join);
        }
    }

    void AssertLookupOrMapJoin(const TString& join) {
        std::string joinLower{join.begin(), join.end()};
        std::transform(joinLower.begin(), joinLower.end(), joinLower.begin(), ::tolower);

        bool containsLookupOrMap =
            (joinLower.find("lookup") != std::string::npos) ||
            (joinLower.find("map") != std::string::npos) ||
            (joinLower.find("scalarhash") != std::string::npos);

        UNIT_ASSERT_C(containsLookupOrMap, TStringBuilder{} << joinLower << " isn't map or lookup join, but expected to be!");
    }
};

class TChainTester {
public:
    TChainTester(size_t chainSize)
        : Kikimr(GetKikimrWithJoinSettings(false, GetStats(chainSize)))
        , TableClient(Kikimr.GetTableClient())
        , Session(TableClient.GetSession().GetValueSync().GetSession())
        , ChainSize(chainSize)
    {}

public:
    void Test() {
        CreateTables();
        JoinTables();
    }

    static TString GetStats(size_t chainSize) {
        srand(228);
        NJson::TJsonValue stats;
        for (size_t i = 0; i < chainSize; ++i) {
            ui64 nRows = rand();
            NJson::TJsonValue tableStat;
            tableStat["n_rows"] = nRows;
            tableStat["byte_size"] = nRows * 10;

            TString table = Sprintf("/Root/table_%ld", i);
            stats[table] = std::move(tableStat);
        }
        return stats.GetStringRobust();
    }

private:
    void CreateTables() {
        for (size_t i = 0; i < ChainSize; ++i) {
            TString tableName = Sprintf("/Root/table_%ld", i);

            TString createTable = Sprintf(
                "CREATE TABLE `%s` (id%ld Int32, PRIMARY KEY (id%ld));",
                tableName.c_str(), i, i
            );

            auto result = Session.ExecuteSchemeQuery(createTable).GetValueSync();
            result.GetIssues().PrintTo(Cerr);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
    }

    void JoinTables() {
        TString joinRequest;

        joinRequest.append("SELECT * FROM `/Root/table_0` as t0 ");

        for (size_t i = 1; i < ChainSize; ++i) {
            TString table = Sprintf("/Root/table_%ld", i);

            TString prevAliasTable = Sprintf("t%ld", i - 1);
            TString aliasTable = Sprintf("t%ld", i);

            joinRequest +=
                Sprintf(
                    "INNER JOIN `%s` AS %s ON %s.id%ld = %s.id%ld ",
                    table.c_str(), aliasTable.c_str(), aliasTable.c_str(), i, prevAliasTable.c_str(), i - 1
                );
        }

        auto result = Session.ExplainDataQuery(joinRequest).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        PrintPlan(TString{result.GetPlan()});
    }

    TKikimrRunner Kikimr;
    NYdb::NTable::TTableClient TableClient;
    TSession Session;
    size_t ChainSize;
};

void ExplainJoinOrderTestDataQueryWithStats(const TString& queryPath, const TString& statsPath, bool useStreamLookupJoin, bool useColumnStore, bool useCBO = true) {
    auto kikimr = GetKikimrWithJoinSettings(useStreamLookupJoin, GetStatic(statsPath), useCBO);
    auto db = kikimr.GetQueryClient();
    auto result = db.GetSession().GetValueSync();
    NStatusHelpers::ThrowOnError(result);
    auto session = result.GetSession();


    CreateSampleTable(session, useColumnStore);

    /* join with parameters */
    {
        const TString query = GetStatic(queryPath);

        auto result =
            session.ExecuteQuery(
                query,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
            ).ExtractValueSync();
        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        PrintPlan(TString{*result.GetStats()->GetPlan()});
    }
}

void TestOlapEstimationRowsCorrectness(const TString& queryPath, const TString& statsPath) {
    auto kikimr = GetKikimrWithJoinSettings(false, GetStatic(statsPath));
    auto db = kikimr.GetQueryClient();
    auto result = db.GetSession().GetValueSync();
    NStatusHelpers::ThrowOnError(result);
    auto session = result.GetSession();


    CreateSampleTable(session, true);

    const TString actualQuery = GetStatic(queryPath);
    TString actualPlan;
    {
        auto result =
            session.ExecuteQuery(
                actualQuery,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
            ).ExtractValueSync();

        result.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        actualPlan = *result.GetStats()->GetPlan();
        PrintPlan(actualPlan);
        Cout << result.GetStats()->GetAst() << Endl;
    }

    const TString expectedQuery = R"(PRAGMA kikimr.OptEnableOlapPushdown = "false";)" "\n" + actualQuery;
    TString expectedPlan;
    {
        auto result = session.ExecuteQuery(
                expectedQuery,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
            ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        expectedPlan = *result.GetStats()->GetPlan();
        PrintPlan(expectedPlan);
        Cout << result.GetStats()->GetAst() << Endl;
    }

    auto expectedDetailedPlan = GetDetailedJoinOrder(actualPlan, {.IncludeFilters = true, .IncludeOptimizerEstimation = true, .IncludeTables = false});
    auto actualDetailedPlan =  GetDetailedJoinOrder(expectedPlan, {.IncludeFilters = true, .IncludeOptimizerEstimation = true, .IncludeTables = false});
    Cout << expectedDetailedPlan << Endl;
    Cout << actualDetailedPlan << Endl;
    UNIT_ASSERT_VALUES_EQUAL(expectedDetailedPlan, actualDetailedPlan);
}

/* Tests to check olap selectivity correctness */
Y_UNIT_TEST_SUITE(OlapEstimationRowsCorrectness) {
    Y_UNIT_TEST(TPCH2) {
        TestOlapEstimationRowsCorrectness("queries/tpch2.sql", "stats/tpch1000s.json");
    }

    Y_UNIT_TEST(TPCH3) {
       TestOlapEstimationRowsCorrectness("queries/tpch3.sql", "stats/tpch1000s.json");
    }

    Y_UNIT_TEST(TPCH5) {
        TestOlapEstimationRowsCorrectness("queries/tpch5.sql", "stats/tpch1000s.json");
    }

    Y_UNIT_TEST(TPCH9) {
        TestOlapEstimationRowsCorrectness("queries/tpch9.sql", "stats/tpch1000s.json");
    }

    Y_UNIT_TEST(TPCH10) {
        TestOlapEstimationRowsCorrectness("queries/tpch10.sql", "stats/tpch1000s.json");
    }

    Y_UNIT_TEST(TPCH11) {
        TestOlapEstimationRowsCorrectness("queries/tpch11.sql", "stats/tpch1000s.json");
    }

    Y_UNIT_TEST(TPCH21) {
        TestOlapEstimationRowsCorrectness("queries/tpch21.sql", "stats/tpch1000s.json");
    }

    // Y_UNIT_TEST(TPCDS16) { // filter under filter (filter -> filter -> table) maybe constant folding doesn't work
    //     TestOlapEstimationRowsCorrectness("queries/tpcds16.sql", "stats/tpcds1000s.json");
    // }

    // Y_UNIT_TEST(TPCDS34) { // ???
    //     TestOlapEstimationRowsCorrectness("queries/tpcds34.sql", "stats/tpcds1000s.json");
    // }

    // Y_UNIT_TEST(TPCDS61) { // ???
    //     TestOlapEstimationRowsCorrectness("queries/tpcds61.sql", "stats/tpcds1000s.json");
    // }

    // Y_UNIT_TEST(TPCDS64) { // ???
    //     TestOlapEstimationRowsCorrectness("queries/tpcds64.sql", "stats/tpcds1000s.json");
    // }

    Y_UNIT_TEST(TPCDS78) {
        TestOlapEstimationRowsCorrectness("queries/tpcds78.sql", "stats/tpcds1000s.json");
    }

    // Y_UNIT_TEST(TPCDS87) {
    //     TestOlapEstimationRowsCorrectness("queries/tpcds87.sql", "stats/tpcds1000s.json");
    // }

    // Y_UNIT_TEST(TPCDS88) { // ???
    //     TestOlapEstimationRowsCorrectness("queries/tpcds88.sql", "stats/tpcds1000s.json");
    // }

    // Y_UNIT_TEST(TPCDS90) { // ??? <---- filter olap + / oltp -
    //     TestOlapEstimationRowsCorrectness("queries/tpcds90.sql", "stats/tpcds1000s.json");
    // }

    // Y_UNIT_TEST(TPCDS92) { // ???
    //     TestOlapEstimationRowsCorrectness("queries/tpcds92.sql", "stats/tpcds1000s.json");
    // }

    // Y_UNIT_TEST(TPCDS94) { // ???
    //     TestOlapEstimationRowsCorrectness("queries/tpcds94.sql", "stats/tpcds1000s.json");
    // }

    // Y_UNIT_TEST(TPCDS95) { // ???
    //     TestOlapEstimationRowsCorrectness("queries/tpcds95.sql", "stats/tpcds1000s.json");
    // }

    Y_UNIT_TEST(TPCDS96) {
        TestOlapEstimationRowsCorrectness("queries/tpcds96.sql", "stats/tpcds1000s.json");
    }
}

Y_UNIT_TEST_SUITE(KqpJoinOrder) {
    Y_UNIT_TEST(Chain65Nodes) {
        TChainTester(65).Test();
    }

    std::pair<TString, std::vector<NYdb::TResultSet>> ExecuteJoinOrderTestGenericQueryWithStats(
        const TString& queryPath,
        const TString& statsPath,
        bool useStreamLookupJoin,
        bool useColumnStore,
        bool useCBO = true,
        const TExecuteParams& params = {}
    ) {
        auto kikimr = GetKikimrWithJoinSettings(useStreamLookupJoin, GetStatic(statsPath), useCBO, params);
        auto db = kikimr.GetQueryClient();
        auto result = db.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session = result.GetSession();


        CreateSampleTable(session, useColumnStore);

        /* join with parameters */
        {
            std::string query = GetStatic(queryPath);
            if (params.RemoveLimitOperator) {
                std::regex pattern(R"(\blimit\s+\d+\b)", std::regex_constants::icase);
                query = std::regex_replace(std::string{query}, pattern, "");
            }
            Cout << query << Endl;

            auto explainRes = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            explainRes.GetIssues().PrintTo(Cerr);
            for (const auto& issue: explainRes.GetIssues()) {
                for (const auto& subissue: issue.GetSubIssues()) {
                    UNIT_ASSERT_C(!(8000 <= subissue->IssueCode && subissue->IssueCode < 9000), "CBO didn't work for this query!");
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(explainRes.GetStatus(), EStatus::SUCCESS);
            TString plan = *explainRes.GetStats()->GetPlan();
            PrintPlan(plan);

            TBenchMarkInvariantsChecker().Check(queryPath, plan);

            auto execRes = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            execRes.GetIssues().PrintTo(Cerr);
            UNIT_ASSERT_VALUES_EQUAL(execRes.GetStatus(), EStatus::SUCCESS);

            return {plan, execRes.GetResultSets()};
        }
    }

    void CheckJoinCardinality(const TString& queryPath, const TString& statsPath, const TString& joinKind, double card, bool useStreamLookupJoin, bool useColumnStore) {
        auto kikimr = GetKikimrWithJoinSettings(useStreamLookupJoin, GetStatic(statsPath), true);
        auto db = kikimr.GetQueryClient();
        auto result = db.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session = result.GetSession();


        CreateSampleTable(session, useColumnStore);

        /* join with parameters */
        {
            const TString query = GetStatic(queryPath);

            auto result =
                session.ExecuteQuery(
                    query,
                    NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                ).ExtractValueSync();
            PrintPlan(TString{*result.GetStats()->GetPlan()});
            NJson::TJsonValue plan;
            NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);

            if(!useStreamLookupJoin) {
                auto joinNode = FindPlanNodeByKv(plan.GetMapSafe().at("SimplifiedPlan"), "Node Type", joinKind);
                UNIT_ASSERT(joinNode.IsDefined());
                auto op = joinNode.GetMapSafe().at("Operators").GetArraySafe()[0];
                auto eRows = op.GetMapSafe().at("E-Rows").GetStringRobust();
                UNIT_ASSERT_EQUAL(std::stod(eRows), card);
            }
        }
    }

    Y_UNIT_TEST(DictKeysLiteralPayload) {
        auto kikimr = GetKikimrWithJoinSettings();
        auto db = kikimr.GetQueryClient();
        auto sessionResult = db.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(sessionResult);
        auto session = sessionResult.GetSession();

        {
            auto res = session.ExecuteQuery(R"(
                CREATE TABLE `/Root/DictKeysLiteralPayload` (
                    Key1 Int32,
                    Key2 Int32,
                    PRIMARY KEY (Key1, Key2)
                );
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }

        {
            auto res = session.ExecuteQuery(R"(
                UPSERT INTO `/Root/DictKeysLiteralPayload` (Key1, Key2) VALUES (0, 6), (0, 7), (1, 6);
            )", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }

        const TString query = R"(
            PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;
            SELECT Key1, Key2 FROM `/Root/DictKeysLiteralPayload`
            WHERE Key1 = 0 AND Key2 IN DictKeys({6: "payload"});
        )";

        auto explainRes = session.ExecuteQuery(
            query,
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
        ).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(explainRes.GetStatus(), EStatus::SUCCESS, explainRes.GetIssues().ToString());
        PrintPlan(TString{*explainRes.GetStats()->GetPlan()});

        auto execRes = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(execRes.GetStatus(), EStatus::SUCCESS, execRes.GetIssues().ToString());
        CompareYson(R"([[[0];[6]]])", FormatResultSetYson(execRes.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(FiveWayJoin, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/five_way_join.sql", "stats/basic.json", false, ColumnStore
        );
    }

    Y_UNIT_TEST_TWIN(FiveWayJoinStatsOverride, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/five_way_join_stats_override.sql", "stats/basic.json", false, ColumnStore
        );
    }

    Y_UNIT_TEST_TWIN(FourWayJoinLeftFirst, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/four_way_join_left_first.sql", "stats/basic.json", false, ColumnStore
        );
    }

    Y_UNIT_TEST_TWIN(FiveWayJoinWithPreds, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/five_way_join_with_preds.sql", "stats/basic.json", false, ColumnStore
        );
    }

    Y_UNIT_TEST_TWIN(FiveWayJoinWithComplexPreds, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/five_way_join_with_complex_preds.sql", "stats/basic.json", false, ColumnStore
        );
    }

    // Y_UNIT_TEST_TWIN(FiveWayJoinWithComplexPreds2, ColumnStore) {
    //     ExecuteJoinOrderTestGenericQueryWithStats(
    //         "queries/five_way_join_with_complex_preds2.sql", "stats/basic.json", false, ColumnStore
    //     );
    // }

    Y_UNIT_TEST_TWIN(FiveWayJoinWithPredsAndEquiv, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/four_way_join_with_preds_and_equiv.sql", "stats/basic.json", false, ColumnStore
        );
    }

    Y_UNIT_TEST(FourWayJoinWithPredsAndEquivAndLeft) {
       ExecuteJoinOrderTestGenericQueryWithStats(
        "queries/four_way_join_with_preds_and_equiv_and_left.sql", "stats/basic.json", false, false
        );
    }

    Y_UNIT_TEST_TWIN(FiveWayJoinWithConstantFold, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/five_way_join_with_constant_fold.sql", "stats/basic.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(FiveWayJoinWithConstantFoldOpt, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/five_way_join_with_constant_fold_opt.sql", "stats/basic.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(DatetimeConstantFold, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/datetime_constant_fold.sql", "stats/basic.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(UdfConstantFold, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/udf_constant_fold.sql", "stats/basic.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCHRandomJoinViewJustWorks, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpch_random_join_view_just_works.sql", "stats/tpch1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST(ConstantFoldingBug) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/constant_folding_bug.sql", "stats/tpch1000s.json", false, false);
    }

    Y_UNIT_TEST_TWIN(TPCDS16, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds16.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    /* tpcds23 has > 1 result sets */
    Y_UNIT_TEST(TPCDS23) {
        ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/tpcds23.sql", "stats/tpcds1000s.json", false, true
        );
    }

    Y_UNIT_TEST_TWIN(TPCDS34, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds34.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS61, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds61.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS87, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds87.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS88, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds88.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS90, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds90.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS92, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds92.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS94, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds94.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS95, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds95.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TPCDS96, ColumnStore) {
        ExecuteJoinOrderTestGenericQueryWithStats("queries/tpcds96.sql", "stats/tpcds1000s.json", false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TestJoinHint1, ColumnStore) {
        CheckJoinCardinality("queries/test_join_hint1.sql", "stats/basic.json", "InnerJoin (BlockHash)", 10e6, false, ColumnStore);
    }

    Y_UNIT_TEST_TWIN(TestJoinHint1BlockHash, ColumnStore) {
        CheckJoinCardinality("queries/test_join_hint1_block_hash.sql", "stats/basic.json", "InnerJoin (BlockHash)", 10e6, false, ColumnStore);
    }
    
    Y_UNIT_TEST(BytesHintForceGraceJoin) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/bytes_hint_force_grace_join.sql", "stats/basic.json", false, true, true);
        auto joinFinder = TFindJoinWithLabels(plan);
        auto join = joinFinder.Find({"R", "S"});
        UNIT_ASSERT_C(join.Join == "InnerJoin (BlockHash)", join.Join);
    }

    Y_UNIT_TEST_TWIN(ShuffleEliminationOneJoin, EnableSeparationComputeActorsFromRead) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/shuffle_elimination_one_join.sql", "stats/tpch1000s.json", false, true, true, {.EnableSeparationComputeActorsFromRead = EnableSeparationComputeActorsFromRead});
        auto joinFinder = TFindJoinWithLabels(plan);
        auto join = joinFinder.Find({"customer", "orders"});
        UNIT_ASSERT_C(join.Join == "InnerJoin (BlockHash)", join.Join);
        UNIT_ASSERT(!join.LhsShuffled);
        UNIT_ASSERT(join.RhsShuffled);
    }

    Y_UNIT_TEST_TWIN(ShuffleEliminationReuseShuffleTwoJoins, EnableSeparationComputeActorsFromRead) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/shuffle_elimination_reuse_shuffle_two_joins.sql", "stats/tpch1000s.json", false, true, true, {.EnableSeparationComputeActorsFromRead = EnableSeparationComputeActorsFromRead});
        auto joinFinder = TFindJoinWithLabels(plan);

        {
            auto join = joinFinder.Find({"partsupp", "part"});
            UNIT_ASSERT_C(join.Join == "InnerJoin (BlockHash)", join.Join);
            UNIT_ASSERT(join.LhsShuffled);
            UNIT_ASSERT(!join.RhsShuffled);
        }

        {
            auto join = joinFinder.Find({"partsupp", "part", "supplier"});
            UNIT_ASSERT_C(join.Join == "InnerJoin (BlockHash)", join.Join);
            UNIT_ASSERT(!join.LhsShuffled);
            UNIT_ASSERT(join.RhsShuffled);
        }
    }

    Y_UNIT_TEST_TWIN(ShuffleEliminationDifferentJoinPredicateKeyTypeCorrectness1, EnableSeparationComputeActorsFromRead) {
        auto [plan, resultSets] = ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/shuffle_elimination_different_join_predicate_key_type_correctness1.sql", "stats/different_join_predicate_key_types.json", false, false, true, {.EnableSeparationComputeActorsFromRead=EnableSeparationComputeActorsFromRead}
        );

        auto joinFinder = TFindJoinWithLabels(plan);
        auto join = joinFinder.Find({"t1", "t2"});
        UNIT_ASSERT_EQUAL(join.Join, "InnerJoin (BlockHash)");
        UNIT_ASSERT(join.LhsShuffled);
        UNIT_ASSERT(join.RhsShuffled);

        UNIT_ASSERT(resultSets.size() == 1);
        auto resultSet = FormatResultSetYson(resultSets[0]);
        UNIT_ASSERT_EQUAL_C(resultSet, "[[1;1;1]]", resultSet);
    }

    Y_UNIT_TEST_TWIN(ShuffleEliminationDifferentJoinPredicateKeyTypeCorrectness2, EnableSeparationComputeActorsFromRead) {
        auto [plan, resultSets] = ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/shuffle_elimination_different_join_predicate_key_type_correctness2.sql", "stats/different_join_predicate_key_types.json", false, false, true, {.EnableSeparationComputeActorsFromRead = EnableSeparationComputeActorsFromRead}
        );

        auto joinFinder = TFindJoinWithLabels(plan);
        {
            auto join = joinFinder.Find({"t1", "t2"});
            UNIT_ASSERT_EQUAL(join.Join, "InnerJoin (BlockHash)");
            UNIT_ASSERT(join.LhsShuffled);
            UNIT_ASSERT(join.RhsShuffled);
        }

        {
            auto join = joinFinder.Find({"t1", "t2", "t3"});
            UNIT_ASSERT_EQUAL(join.Join, "InnerJoin (BlockHash)");
            UNIT_ASSERT(join.LhsShuffled);
            UNIT_ASSERT(join.RhsShuffled);
        }

        UNIT_ASSERT(resultSets.size() == 1);
        auto resultSet = FormatResultSetYson(resultSets[0]);
        UNIT_ASSERT_EQUAL_C(resultSet, "[[1;1;1;1]]", resultSet);
    }

    void CreateMixedTypeJoinKeyTables(NQuery::TSession& session) {
        const auto schema = session.ExecuteQuery(R"(
            CREATE TABLE `/Root/ints` (id Int64 NOT NULL, k Int64 NOT NULL, PRIMARY KEY (id))
                PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 4);
            CREATE TABLE `/Root/decimals` (id Int64 NOT NULL, k Decimal(22,2) NOT NULL, int_key Int64, PRIMARY KEY (id))
                PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 4);
        )", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        const auto insertInts = session.ExecuteQuery(R"(
            UPSERT INTO `/Root/ints` (id, k) VALUES
                (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8),
                (9, 9), (10, 10), (11, 11), (12, 12), (13, 13), (14, 14), (15, 15), (16, 16);
        )", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(insertInts.IsSuccess(), insertInts.GetIssues().ToString());
        const auto insertDecimals = session.ExecuteQuery(R"(
            UPSERT INTO `/Root/decimals` (id, k, int_key)
            SELECT id, CAST(k AS Decimal(22,2)), k FROM `/Root/ints`;
            UPSERT INTO `/Root/decimals` (id, k, int_key) VALUES (17, Decimal("1.50", 22, 2), NULL);
        )", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(insertDecimals.IsSuccess(), insertDecimals.GetIssues().ToString());
    }

    Y_UNIT_TEST(HashShuffleMixedTypeJoinKeys) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableNewRBO(false);
        config.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        TKikimrRunner kikimr{TKikimrSettings(config).SetWithSampleTables(false)};
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateMixedTypeJoinKeyTables(session);

        // Both tables are partitioned by id, so joining on k needs two shuffles.
        for (const bool shuffleElimination : {false, true}) {
            const TString query = TStringBuilder()
                << "PRAGMA ydb.UseBlockHashJoin = 'true';\n"
                << "PRAGMA ydb.OptShuffleElimination = '" << (shuffleElimination ? "true" : "false") << "';\n"
                << R"(
                    PRAGMA ydb.CostBasedOptimizationLevel = '4';
                    PRAGMA ydb.OptimizerHints = 'JoinType(a b Shuffle) JoinOrder(a b)';

                    SELECT COUNT(*) AS matches
                    FROM `/Root/ints` AS a
                    JOIN `/Root/decimals` AS b ON a.k = b.k;
                )";
            const auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), TStringBuilder() << result.GetIssues().ToString() << "\n" << query);
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), "[[16u]]", query);
        }
    }

    Y_UNIT_TEST_TWIN(ShuffleEliminationMixedTypeKeys, BlockHash) {
        NKikimrConfig::TAppConfig config;
        auto* service = config.MutableTableServiceConfig();
        service->SetEnableNewRBO(false);
        service->SetAllowOlapDataQuery(true);
        service->MutableAggregationConfig()->SetAggregationComputeThreads(4);
        service->MutableAggregationConfig()->SetCSScanThreadsPerNode(4);
        auto settings = TKikimrSettings(config).SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableSeparationComputeActorsFromRead(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateMixedTypeJoinKeyTables(session);

        const auto probe = session.ExecuteQuery(R"(
            CREATE TABLE `/Root/probe` (id Int64 NOT NULL, k Int64 NOT NULL, PRIMARY KEY (id))
                PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 4);
            CREATE TABLE `/Root/shadow` (_kqp_join_key_0 Int64 NOT NULL, k Int64 NOT NULL, PRIMARY KEY (_kqp_join_key_0))
                PARTITION BY HASH(_kqp_join_key_0) WITH (STORE = COLUMN, PARTITION_COUNT = 4);
        )", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(probe.IsSuccess(), probe.GetIssues().ToString());
        const auto fill = session.ExecuteQuery(R"(
            UPSERT INTO `/Root/probe` SELECT * FROM `/Root/ints`;
            UPSERT INTO `/Root/shadow` SELECT 17 - id AS _kqp_join_key_0, k FROM `/Root/ints`;
        )", NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(fill.IsSuccess(), fill.GetIssues().ToString());

        auto check = [&](TStringBuf from, TStringBuf hints, size_t shuffles, bool checkCast = false,
                         TStringBuf select = "COUNT(b.id)", TStringBuf expected = "[[16u]]") {
            const TString query = TStringBuilder()
                << "PRAGMA ydb.UseBlockHashJoin = '" << (BlockHash ? "true" : "false") << "';\n"
                << "PRAGMA ydb.OptShuffleElimination = 'true';\n"
                << "PRAGMA ydb.CostBasedOptimizationLevel = '4';\n"
                << "PRAGMA ydb.OptimizerHints = '" << hints << "';\n"
                << "SELECT " << select << " FROM " << from << ";";
            const auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString() << query);
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), expected, query);
            const auto plan = result.GetStats()->GetPlan();
            UNIT_ASSERT(plan);
            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(*plan, &json, true), *plan);
            UNIT_ASSERT_VALUES_EQUAL_C(FindPlanNodes(json.GetMapSafe().at("Plan"), "HashFunc").size(), shuffles, query << GetPrettyJSON(json["SimplifiedPlan"]));
            if (checkCast) {
                const auto ast = result.GetStats()->GetAst();
                UNIT_ASSERT(ast);
                const auto keys = CollectHashShuffleDescriptions(TString{*plan});
                UNIT_ASSERT_C(AnyOf(keys, [](const TString& key) { return key.Contains("_kqp_join_key_"); }), *ast);
                const TStringBuf text(*ast);
                UNIT_ASSERT_C(text.Contains(BlockHash ? "BlockHashJoinCore" : "GraceJoinCore"), text);
                const auto cast = text.find("Cast");
                const auto shuffle = text.find("DqCnHashShuffle");
                UNIT_ASSERT_C(cast < shuffle && shuffle != TStringBuf::npos, text);
            }
        };

        const TStringBuf twoTables = "JoinType(a b Shuffle) JoinOrder(a b)";
        // Keep generated keys distinct from output aliases, even after a projection is pulled above the join.
        check("(SELECT k AS _kqp_join_key_0, id FROM `/Root/ints`) AS a "
              "JOIN `/Root/decimals` AS b ON a.id = b.k", twoTables, 2, false,
              "COUNT(*), SUM(a._kqp_join_key_0)", "[[16u;[136]]]");
        // The name id survives, but its Int64 partitioning cannot be used for Decimal.
        check("(SELECT CAST(id AS Decimal(22,2)) AS id FROM `/Root/ints`) AS a "
              "JOIN `/Root/decimals` AS b ON a.id = b.k", twoTables, 2);
        check("(SELECT CAST(id AS Decimal(22,2)) AS id FROM `/Root/ints`) AS a "
              "JOIN `/Root/probe` AS b ON a.id = b.k", twoTables, 2);
        // A join can reuse the grouping shuffle on k only while k keeps its type.
        check("(SELECT k FROM `/Root/ints` GROUP BY k) AS a "
              "JOIN `/Root/probe` AS b ON a.k = b.k", twoTables, 2);
        check("(SELECT CAST(k AS Decimal(22,2)) AS k FROM (SELECT k FROM `/Root/ints` GROUP BY k)) AS a "
              "JOIN `/Root/probe` AS b ON a.k = b.k", twoTables, 3);
        check("(SELECT CAST(k AS Decimal(22,2)) AS k FROM (SELECT DISTINCT k FROM `/Root/ints`)) AS a "
              "JOIN `/Root/probe` AS b ON a.k = b.k", twoTables, 3);
        // The pruned partition key must not be confused with the generated cast of k.
        check("`/Root/shadow` AS a JOIN `/Root/decimals` AS b ON a.k = b.k", twoTables, 2);
        // A filter and a cast of a different column preserve the partitioning by id.
        check("(SELECT id, CAST(k AS Int32) AS k FROM `/Root/ints` WHERE id > 0) AS a "
              "JOIN `/Root/decimals` AS b ON a.id = b.int_key", twoTables, 1, false,
              "COUNT(b.id), SUM(a.k)", "[[16u;[136]]]");
        check("(SELECT id AS x FROM `/Root/ints`) AS a "
              "JOIN `/Root/decimals` AS b ON a.x = b.int_key", twoTables, 1);
        // A nullable foreign key still hashes like the non-null partition key.
        check("`/Root/ints` AS a JOIN `/Root/decimals` AS b ON a.id = b.int_key", twoTables, 1);
        // Both joins can use the original partitioning through the nullable foreign key.
        check("`/Root/ints` AS a JOIN `/Root/decimals` AS b ON a.id = b.int_key "
              "JOIN `/Root/probe` AS c ON b.int_key = c.k",
              "JoinType(a b Shuffle) JoinType(a b c Shuffle) JoinOrder((a b) c)", 2);
        check("`/Root/ints` AS a JOIN `/Root/decimals` AS b ON a.id = b.k", twoTables, 2, true);
        // A left join converts the Decimal side. The original Int64 partitioning is still usable.
        check("`/Root/ints` AS a LEFT JOIN `/Root/decimals` AS b ON a.id = b.k", twoTables, 1, true);
        // b.k participates in two predicates and only one of them needs a cast.
        check("`/Root/decimals` AS a LEFT JOIN `/Root/ints` AS b ON a.id = b.k AND a.k = b.k", twoTables, 2);
        // Both joins can use the same converted a.id and its Decimal partitioning.
        check("`/Root/ints` AS a JOIN `/Root/decimals` AS b ON a.id = b.k "
              "JOIN `/Root/decimals` AS c ON a.id = c.k",
              "JoinType(a b Shuffle) JoinType(a b c Shuffle) JoinOrder((a b) c)", 3);
        // The second join can no longer reuse the original Int64 partitioning of a.id.
        check("`/Root/ints` AS a JOIN `/Root/decimals` AS b ON a.id = b.k "
              "JOIN `/Root/ints` AS c ON a.id = c.k",
              "JoinType(a b Shuffle) JoinType(a b c Shuffle) JoinOrder((a b) c)", 4);
        // A cast on the broadcast side must not invalidate the probe side's partitioning.
        check("`/Root/probe` AS a JOIN `/Root/ints` AS b ON a.k = b.k "
              "JOIN `/Root/decimals` AS c ON b.id = c.k JOIN `/Root/ints` AS d ON a.id = d.k",
              "JoinType(b c Shuffle) JoinType(a b c Broadcast) JoinType(a b c d Shuffle) JoinOrder((a (b c)) d)", 3);
        // A fresh shuffle on b.id restores a reusable partitioning for the final join.
        check("`/Root/ints` AS a JOIN `/Root/decimals` AS b ON a.id = b.k "
              "JOIN `/Root/ints` AS c ON b.id = c.k JOIN `/Root/ints` AS d ON b.id = d.k",
              "JoinType(a b Shuffle) JoinType(a b c Shuffle) JoinType(a b c d Shuffle) JoinOrder(((a b) c) d)", 5);
    }

    Y_UNIT_TEST_TWIN(BlockHashShuffleV1OptionalJoinKeys, EnableShuffleElimination) {
        NKikimrConfig::TAppConfig config;
        auto* tableService = config.MutableTableServiceConfig();
        tableService->SetEnableNewRBO(false);
        tableService->SetAllowOlapDataQuery(true);
        tableService->SetDefaultHashShuffleFuncType(NKikimrConfig::TTableServiceConfig_EHashKind_HASH_V1);
        tableService->SetBlockChannelsMode(NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_FORCE);
        TKikimrRunner kikimr{TKikimrSettings(config).SetWithSampleTables(false)};
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateMixedTypeJoinKeyTables(session);

        // The last join needs both the original and the optional version of a.k.
        for (const TStringBuf join : {"INNER JOIN `/Root/decimals` AS b ON a.id = b.int_key",
                                      "INNER JOIN `/Root/decimals` AS b ON a.k = b.int_key",
                                      "LEFT JOIN `/Root/decimals` AS b ON a.k = b.k",
                                      "LEFT JOIN `/Root/decimals` AS b ON a.k = b.id AND a.k = b.k"}) {
            const TString query = TStringBuilder()
                << "PRAGMA ydb.OptShuffleElimination = '" << (EnableShuffleElimination ? "true" : "false") << "';\n"
                << R"(
                PRAGMA ydb.UseBlockHashJoin = 'true';
                PRAGMA ydb.UseScalarHashJoin = 'true';
                PRAGMA ydb.CostBasedOptimizationLevel = '4';
                PRAGMA ydb.OptimizerHints = 'JoinType(a b Shuffle) JoinOrder(a b)';

                SELECT COUNT(b.id) AS matches FROM `/Root/ints` AS a
            )" << join << ';';
            const auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), "[[16u]]", query);

            const auto plan = result.GetStats()->GetPlan();
            UNIT_ASSERT(plan);
            NJson::TJsonValue planJson;
            UNIT_ASSERT_C(NJson::ReadJsonTree(*plan, &planJson, true), *plan);
            const auto hashFunctions = FindPlanNodes(planJson.GetMapSafe().at("Plan"), "HashFunc");
            UNIT_ASSERT_VALUES_EQUAL_C(hashFunctions.size(), 2, *plan);
            for (const auto& hashFunction : hashFunctions) {
                UNIT_ASSERT_VALUES_EQUAL_C(hashFunction.GetStringSafe(), "HashV1", *plan);
            }

            const auto ast = result.GetStats()->GetAst();
            UNIT_ASSERT(ast);
            UNIT_ASSERT_C(TStringBuf(*ast).Contains("BlockHashJoinCore"), *ast);
        }
    }

    Y_UNIT_TEST_TWIN(ShuffleEliminationManyKeysJoinPredicate, EnableSeparationComputeActorsFromRead) {
        auto [plan, resultSets] = ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/shuffle_elimination_many_keys_join_predicate.sql", "stats/tpch1000s.json", false, true, true, {.EnableSeparationComputeActorsFromRead = EnableSeparationComputeActorsFromRead}
        );

        auto joinFinder = TFindJoinWithLabels(plan);
        {
            auto join = joinFinder.Find({"partsupp", "lineitem"});
            UNIT_ASSERT_EQUAL(join.Join, "InnerJoin (BlockHash)");
            UNIT_ASSERT(!join.LhsShuffled);
            UNIT_ASSERT(join.RhsShuffled);
        }
    }

    Y_UNIT_TEST(ShuffleEliminationTPCHQ5CompositeJoinKeys) {
        auto kikimr = GetKikimrWithJoinSettings(false, GetStatic("stats/tpch1000s.json"), true);
        auto queryClient = kikimr.GetQueryClient();
        auto result = queryClient.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session = result.GetSession();

        CreateSampleTable(session, true);

        const TString query = GetStatic("queries/shuffle_elimination_tpch_q5_composite_join_keys.sql");
        auto explainResult = session.ExecuteQuery(
            query,
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
        ).ExtractValueSync();

        explainResult.GetIssues().PrintTo(Cerr);
        UNIT_ASSERT_C(explainResult.IsSuccess(), explainResult.GetIssues().ToString());

        const auto plan = TString{*explainResult.GetStats()->GetPlan()};
        const auto hashShuffles = CollectHashShuffleDescriptions(plan);
        PrintPlan(plan);

        const bool hasCustomerCompositeShuffle = std::any_of(
            hashShuffles.begin(),
            hashShuffles.end(),
            [](const TString& desc) {
                return desc.Contains("c_custkey") && desc.Contains("c_nationkey");
            }
        );

        const bool hasOrdersOnlyShuffle = std::any_of(
            hashShuffles.begin(),
            hashShuffles.end(),
            [](const TString& desc) {
                return desc.Contains("o_custkey") && !desc.Contains("c_nationkey") && !desc.Contains("s_nationkey");
            }
        );

        UNIT_ASSERT_C(
            !hasCustomerCompositeShuffle && hasOrdersOnlyShuffle,
            TStringBuilder() << "Expected old RBO/DPHyp shuffle requirements to preserve the customer-side "
                             << "elimination and shuffle the other side by the enumerated orders key. Got: "
                             << JoinSeq(", ", hashShuffles) << "\n" << plan);
    }

    Y_UNIT_TEST_TWIN(ShuffleEliminationTpcdsMapJoinBug, EnableSeparationComputeActorsFromRead) {
        auto [plan, resultSets] = ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/shuffle_elimination_tpcds_map_join_bug.sql", "stats/tpcds1000s.json", false, true, true, {.EnableSeparationComputeActorsFromRead = EnableSeparationComputeActorsFromRead}
        );

        auto joinFinder = TFindJoinWithLabels(plan);
        {
            auto join = joinFinder.Find({"customer", "customer_address"});
            UNIT_ASSERT_EQUAL(join.Join, "InnerJoin (ScalarHash)");
        }
        {
            auto join = joinFinder.Find({"customer_demographics", "customer", "customer_address"});
            UNIT_ASSERT_EQUAL(join.Join, "InnerJoin (ScalarHash)");
        }
        {
            auto join = joinFinder.Find({"customer_demographics", "customer", "customer_address", "store_sales"});
            UNIT_ASSERT_EQUAL(join.Join, "LeftSemiJoin (BlockHash)");
            UNIT_ASSERT(join.LhsShuffled);
            UNIT_ASSERT(join.RhsShuffled);
        }
    }

    Y_UNIT_TEST_TWIN(ShuffleEliminationMapJoinProbeReuse, EnableSeparationComputeActorsFromRead) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/shuffle_elimination_map_join_probe_reuse.sql", "stats/tpch1000s.json",
            false, true, true, {.EnableSeparationComputeActorsFromRead = EnableSeparationComputeActorsFromRead}
        );

        auto joinFinder = TFindJoinWithLabels(plan);

        // Inner join: nation (25 rows) is broadcast -> MapJoin.
        {
            auto join = joinFinder.Find({"nation", "customer"});
            UNIT_ASSERT_C(join.Join == "InnerJoin (ScalarHash)", join.Join);
        }

        // Outer join: the (nation join customer) output inherits customer's c_custkey partitioning.
        // SE should eliminate the left shuffle; only orders needs to be shuffled.
        {
            auto join = joinFinder.Find({"nation", "customer", "orders"});
            UNIT_ASSERT_C(join.Join == "InnerJoin (BlockHash)", join.Join);
            UNIT_ASSERT_C(!join.LhsShuffled, "Expected SE to eliminate left (nation inner customer) shuffle");
            UNIT_ASSERT_C(join.RhsShuffled,  "Expected orders to be shuffled");
        }
    }

    Y_UNIT_TEST(TPCH12_100) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/tpch12.sql", "stats/tpch100s.json", false, true, true);
    }


    Y_UNIT_TEST(TPCH9_100) {
        auto [plan, _] =  ExecuteJoinOrderTestGenericQueryWithStats("queries/tpch9.sql", "stats/tpch100s.json", false, true);
        auto joinFinder = TFindJoinWithLabels(plan);
        auto join = joinFinder.Find({"nation"}, TFindJoinWithLabels::PartialMatch);
        UNIT_ASSERT_C(join.Join == "InnerJoin (ScalarHash)", join.Join);
    }

    Y_UNIT_TEST(OltpJoinTypeHintCBOTurnOFF) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/oltp_join_type_hint_cbo_turnoff.sql", "stats/basic.json", false, false, false);
        auto joinFinder = TFindJoinWithLabels(plan);
        UNIT_ASSERT(joinFinder.Find({"R", "S"}).Join == "InnerJoin (BlockHash)");
        UNIT_ASSERT(joinFinder.Find({"R", "S", "T"}).Join == "InnerJoin (ScalarHash)");
        UNIT_ASSERT(joinFinder.Find({"R", "S", "T", "U"}).Join == "InnerJoin (BlockHash)");
        UNIT_ASSERT(joinFinder.Find({"R", "S", "T", "U", "V"}).Join == "InnerJoin (ScalarHash)");
    }

    Y_UNIT_TEST_TWIN(TestJoinOrderHintsSimple, ColumnStore) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/join_order_hints_simple.sql", "stats/basic.json", false, ColumnStore);
        UNIT_ASSERT_VALUES_EQUAL(GetJoinOrder(plan).GetStringRobust(), R"(["T",["R","S"]])") ;
    }

    Y_UNIT_TEST_TWIN(TestJoinOrderHintsComplex, ColumnStore) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/join_order_hints_complex.sql", "stats/basic.json", false, ColumnStore);
        auto joinOrder = GetJoinOrder(plan).GetStringRobust();
        UNIT_ASSERT_C(joinOrder.find(R"([["R","S"],["T","U"]])") != TString::npos, joinOrder);
    }

    Y_UNIT_TEST(TestJoinOrderHintsManyHintTrees) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/join_order_hints_many_hint_trees.sql", "stats/basic.json", false, true);
        auto joinOrder = GetJoinOrder(plan).GetStringRobust();
        UNIT_ASSERT_C(joinOrder.find(R"(["R","S"])") != TString::npos, joinOrder);
        UNIT_ASSERT_C(joinOrder.find(R"(["T","U"])") != TString::npos, joinOrder);
    }

    Y_UNIT_TEST(JoinOrderHintsNestedEdgesBug) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/join_order_hints_nested_edges_bug.sql", "stats/tpcds1000s.json", false, true);
        auto joinOrder = GetJoinOrder(plan).GetStringRobust();
        UNIT_ASSERT_C(joinOrder.find(R"([["item","warehouse"],"store"])") != TString::npos, joinOrder);
    }

    Y_UNIT_TEST(JoinOrderHintsReversedOrder) {
        // Verifies that a hint can force the join order to be the reverse of what the cost
        // model would choose. R is much larger than S, so the optimizer naturally puts R
        // first; JoinOrder((S R)) must override that to produce ["S","R"].
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats("queries/join_order_hints_reversed.sql", "stats/basic.json", false, true);
        UNIT_ASSERT_VALUES_EQUAL(GetJoinOrder(plan).GetStringRobust(), R"(["S","R"])");
    }

    Y_UNIT_TEST(JoinOrderHintsComplexEdgeBoundary) {
        // Two hints (item,ship_mode) and (warehouse,date_dim) both partially overlap
        // with the complex edge {item,warehouse}->store created by the dual-condition
        // LEFT JOIN on store.
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats(
            "queries/join_order_hints_complex_edge_boundary.sql",
            "stats/tpcds1000s.json", false, true);
        auto joinOrder = GetJoinOrder(plan).GetStringRobust();
        UNIT_ASSERT_C(joinOrder.find(R"(["item","ship_mode"])") != TString::npos, joinOrder);
        UNIT_ASSERT_C(joinOrder.find(R"(["warehouse","date_dim"])") != TString::npos, joinOrder);
    }


    void CanonizedJoinOrderTest(
        const TString& queryPath, const TString& statsPath, TString correctJoinOrderPath, bool useStreamLookupJoin, bool useColumnStore
    ) {
        auto [plan, _] = ExecuteJoinOrderTestGenericQueryWithStats(queryPath, statsPath, useStreamLookupJoin, useColumnStore);

        if (useStreamLookupJoin) {
            return;
        }

        if (useColumnStore) {
            correctJoinOrderPath = correctJoinOrderPath.substr(0, correctJoinOrderPath.find(".json")) + "_column_store.json";
        }

        auto currentJoinOrder = GetPrettyJSON(GetDetailedJoinOrder(plan, TGetPlanParams{.IncludeShuffles = true})).append("\n");

        /* to canonize the tests use --test-param CANONIZE_JOIN_ORDER_TESTS=TRUE */
        TString canonize = GetTestParam("CANONIZE_JOIN_ORDER_TESTS"); canonize.to_lower();
        if (canonize.equal("true")) {
            Cerr << "--------------------CANONIZING THE TESTS--------------------";
            TOFStream stream(SRC_("data/" + correctJoinOrderPath));
            stream << currentJoinOrder;
            stream.Finish();
        }

        TString ref = GetStatic(correctJoinOrderPath);
        Cout << "actual\n" << GetJoinOrder(plan).GetStringRobust() << Endl;
        Cout << "expected\n" << GetJoinOrderFromDetailedJoinOrder(ref).GetStringRobust() << Endl;
        UNIT_ASSERT(currentJoinOrder == ref);
    }

    std::string LoadBenchmarkConsts(const std::string& constsPath) {
        if (constsPath.empty()) {
            return {};
        }

        TIFStream s(constsPath);
        return s.ReadAll();
    }

    TString LoadBenchmarkQuery(
        const std::string& consts,
        const std::string& queryType,
        const std::size_t queryId,
        const std::string& queryPathTemplate,
        const std::string& tablePrefix
    ) {
        TString qPath = TStringBuilder{} << ArcadiaFromCurrentLocation(__SOURCE_FILE__, queryPathTemplate) << "/" << queryType << "/" << "q" << queryId << ".sql";

        TIFStream s(qPath);
        std::string q = s.ReadAll();
        Replace(q, "{path}", tablePrefix);
        Replace(q, "{% include 'header.sql.jinja' %}", "");
        std::regex pattern(R"(\{\{\s*([a-zA-Z0-9_]+)\s*\}\})");
        q = std::regex_replace(q, pattern, "`" + tablePrefix + "$1`");
        if (queryType == "yql" && !consts.empty()) {
            q = consts + "\n" + q;
        }

        return q;
    }

    void AssertCBOOptimizedEveryTree(const std::string& benchmarkName, const std::string& queryType, const std::size_t queryId, const TString& plan) {
        const TString context = TStringBuilder()
            << benchmarkName << " query " << queryId
            << ", type " << queryType
            << "\nPlan:\n" << plan;

        NJson::TJsonValue planRoot;
        NJson::ReadJsonTree(plan, &planRoot, true);
        const auto& planRootMap = planRoot.GetMapSafe();
        auto simplifiedPlanIt = planRootMap.find("SimplifiedPlan");
        UNIT_ASSERT_C(simplifiedPlanIt != planRootMap.end(), "Missing SimplifiedPlan. " << context);

        const auto& simplifiedPlan = simplifiedPlanIt->second;
        const auto& simplifiedPlanMap = simplifiedPlan.GetMapSafe();
        auto optimizerStatsIt = simplifiedPlanMap.find("OptimizerStats");
        UNIT_ASSERT_C(optimizerStatsIt != simplifiedPlanMap.end(), "Missing OptimizerStats. " << context);

        const auto& optimizerStats = optimizerStatsIt->second;
        const auto& optimizerStatsMap = optimizerStats.GetMapSafe();
        const auto getStat = [&](const TString& name) {
            auto it = optimizerStatsMap.find(name);
            UNIT_ASSERT_C(it != optimizerStatsMap.end(), "Missing optimizer stat " << name << ". " << context);
            return it->second.GetUIntegerSafe();
        };

        const ui64 equiJoins = getStat("EquiJoinsCount");
        const ui64 total = getStat("CBOTreesTotal");
        const ui64 optimized = getStat("CBOTreesOptimized");
        const TString statsContext = TStringBuilder()
            << "Stats: " << optimizerStats.GetStringRobust()
            << "\n" << context;

        if (equiJoins > 0) {
            UNIT_ASSERT_C(total > 0, TStringBuilder() << "Expected CBO to see at least one tree. " << statsContext);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(optimized, total, statsContext);
    }

    void RunBenchmarkQueries(
        NYdb::NQuery::TSession& session,
        const std::string& benchmarkName,
        const std::string& constsPath,
        const std::vector<std::string>& queryTypes,
        size_t queryCount,
        const std::string& queryPathTemplate,
        const std::string& tablePrefix
    ) {

        const std::string consts = LoadBenchmarkConsts(constsPath);

        for (const std::string& queryType : queryTypes) {
            for (std::size_t i = 1; i <= queryCount; ++i) {
                const TString q = LoadBenchmarkQuery(consts, queryType, i, queryPathTemplate, tablePrefix);

                Cout << "Running " << benchmarkName << " query: " << i << ", type: " << queryType << Endl;
                auto settings = NYdb::NQuery::TExecuteQuerySettings();
                auto result = session.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
                result.GetIssues().PrintTo(Cerr);
                UNIT_ASSERT_C(result.IsSuccess(), TStringBuilder{} << "query " << benchmarkName << "#" << i
                    << ", type: " << queryType << " failed, query:\n" << q);
            }
        }
    }

    void ExplainBenchmarkQueriesAndAssertCBO(
        NYdb::NQuery::TSession& session,
        const std::string& benchmarkName,
        const std::string& constsPath,
        const std::vector<std::string>& queryTypes,
        size_t queryCount,
        const std::string& queryPathTemplate,
        const std::string& tablePrefix,
        const std::set<std::size_t>& queriesWithoutCboCheck = {}
    ) {
        const std::string consts = LoadBenchmarkConsts(constsPath);

        for (const std::string& queryType : queryTypes) {
            for (std::size_t i = 1; i <= queryCount; ++i) {
                const TString q = LoadBenchmarkQuery(consts, queryType, i, queryPathTemplate, tablePrefix);

                Cout << "Explaining " << benchmarkName << " query: " << i << ", type: " << queryType << Endl;
                auto settings = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain);
                auto result = session.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync();
                result.GetIssues().PrintTo(Cerr);
                UNIT_ASSERT_C(result.IsSuccess(), TStringBuilder{} << "query " << benchmarkName << "#" << i
                    << ", type: " << queryType << " failed, query:\n" << q);
                UNIT_ASSERT_C(result.GetStats()->GetPlan().has_value(), "Missing explain plan");
                if (!queriesWithoutCboCheck.contains(i)) {
                    AssertCBOOptimizedEveryTree(benchmarkName, queryType, i, TString{*result.GetStats()->GetPlan()});
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(TPCHEveryQueryWorks, ColumnStore) {
        auto kikimr = GetKikimrWithJoinSettings(false, GetStatic("stats/tpch1000s.json"), true);
        auto db = kikimr.GetQueryClient();
        auto result = db.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session = result.GetSession();

        CreateTables(session, "schema/tpch.sql", ColumnStore);

        RunBenchmarkQueries(
            session,
            "TPCH",
            ArcadiaFromCurrentLocation(__SOURCE_FILE__, "../../../../library/benchmarks/gen_queries/consts.yql"),
            {"yql", "nice", "ydb"},
            22,
            "../../../../library/benchmarks/queries/tpch/",
            "/Root/"
        );
    }

    Y_UNIT_TEST_TWIN(TPCHCboOptimizesEveryQuery, ColumnStore) {
        auto kikimr = GetKikimrWithJoinSettings(false, GetStatic("stats/tpch1000s.json"), true);
        auto db = kikimr.GetQueryClient();
        auto result = db.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session = result.GetSession();

        CreateTables(session, "schema/tpch.sql", ColumnStore);

        ExplainBenchmarkQueriesAndAssertCBO(
            session,
            "TPCH",
            ArcadiaFromCurrentLocation(__SOURCE_FILE__, "../../../../library/benchmarks/gen_queries/consts.yql"),
            {"yql", "nice", "ydb"},
            22,
            "../../../../library/benchmarks/queries/tpch/",
            "/Root/"
        );
    }

    Y_UNIT_TEST(TPCDSEveryQueryWorks) {
        auto kikimr = GetKikimrWithJoinSettings(false, GetStatic("stats/tpcds1000s.json"), true);
        auto db = kikimr.GetQueryClient();
        auto result = db.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session = result.GetSession();

        CreateTables(session, "schema/tpcds.sql", true);

        RunBenchmarkQueries(
            session,
            "TPCDS",
            ArcadiaFromCurrentLocation(__SOURCE_FILE__, "../../../../library/benchmarks/gen_queries/consts.yql"),
            {"yql"},
            99,
            "../../../../library/benchmarks/queries/tpcds/",
            "/Root/test/ds/"
        );
    }

    Y_UNIT_TEST(TPCDSCboOptimizesEveryQuery) {
        auto kikimr = GetKikimrWithJoinSettings(false, GetStatic("stats/tpcds1000s.json"), true);
        auto db = kikimr.GetQueryClient();
        auto result = db.GetSession().GetValueSync();
        NStatusHelpers::ThrowOnError(result);
        auto session = result.GetSession();

        CreateTables(session, "schema/tpcds.sql", true);

        ExplainBenchmarkQueriesAndAssertCBO(
            session,
            "TPCDS",
            ArcadiaFromCurrentLocation(__SOURCE_FILE__, "../../../../library/benchmarks/gen_queries/consts.yql"),
            {"yql"},
            99,
            "../../../../library/benchmarks/queries/tpcds/",
            "/Root/test/ds/",
            // Still explain these queries, but do not require the CBO stats invariant until the known gaps are fixed.
            {15, 31, 58, 64, 72, 78, 85}
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH1) {
        CanonizedJoinOrderTest(
            "queries/tpch1.sql", "stats/tpch1000s.json", "join_order/tpch1_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH2) {
        CanonizedJoinOrderTest(
            "queries/tpch2.sql", "stats/tpch1000s.json", "join_order/tpch2_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH3) {
        CanonizedJoinOrderTest(
            "queries/tpch3.sql", "stats/tpch1000s.json", "join_order/tpch3_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH4) {
        CanonizedJoinOrderTest(
            "queries/tpch4.sql", "stats/tpch1000s.json", "join_order/tpch4_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH5) {
        CanonizedJoinOrderTest(
            "queries/tpch5.sql", "stats/tpch1000s.json", "join_order/tpch5_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH6) {
        CanonizedJoinOrderTest(
            "queries/tpch6.sql", "stats/tpch1000s.json", "join_order/tpch6_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH7) {
        CanonizedJoinOrderTest(
            "queries/tpch7.sql", "stats/tpch1000s.json", "join_order/tpch7_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH8) {
        CanonizedJoinOrderTest(
            "queries/tpch8.sql", "stats/tpch1000s.json", "join_order/tpch8_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH9) {
        CanonizedJoinOrderTest(
            "queries/tpch9.sql", "stats/tpch1000s.json", "join_order/tpch9_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH10) {
        CanonizedJoinOrderTest(
            "queries/tpch10.sql", "stats/tpch1000s.json", "join_order/tpch10_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH11) {
        CanonizedJoinOrderTest(
            "queries/tpch11.sql", "stats/tpch1000s.json", "join_order/tpch11_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH12) {
        CanonizedJoinOrderTest(
            "queries/tpch12.sql", "stats/tpch1000s.json", "join_order/tpch12_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH13) {
        CanonizedJoinOrderTest(
            "queries/tpch13.sql", "stats/tpch1000s.json", "join_order/tpch13_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH14) {
        CanonizedJoinOrderTest(
            "queries/tpch14.sql", "stats/tpch1000s.json", "join_order/tpch14_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH15) {
        CanonizedJoinOrderTest(
            "queries/tpch15.sql", "stats/tpch1000s.json", "join_order/tpch15_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH16) {
        CanonizedJoinOrderTest(
            "queries/tpch16.sql", "stats/tpch1000s.json", "join_order/tpch16_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH17) {
        CanonizedJoinOrderTest(
            "queries/tpch17.sql", "stats/tpch1000s.json", "join_order/tpch17_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH18) {
        CanonizedJoinOrderTest(
            "queries/tpch18.sql", "stats/tpch1000s.json", "join_order/tpch18_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH19) {
        CanonizedJoinOrderTest(
            "queries/tpch19.sql", "stats/tpch1000s.json", "join_order/tpch19_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH20) {
        CanonizedJoinOrderTest(
            "queries/tpch20.sql", "stats/tpch1000s.json", "join_order/tpch20_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH21) {
        CanonizedJoinOrderTest(
            "queries/tpch21.sql", "stats/tpch1000s.json", "join_order/tpch21_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCH22) {
        CanonizedJoinOrderTest(
            "queries/tpch22.sql", "stats/tpch1000s.json", "join_order/tpch22_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCDS6) {
        CanonizedJoinOrderTest(
            "queries/tpcds6.sql", "stats/tpcds1000s.json", "join_order/tpcds6_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCDS14) {
        CanonizedJoinOrderTest(
            "queries/tpcds14.sql", "stats/tpcds1000s.json", "join_order/tpcds14_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCDS64) {
        CanonizedJoinOrderTest(
            "queries/tpcds64.sql", "stats/tpcds1000s.json", "join_order/tpcds64_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCDS64_small) {
        CanonizedJoinOrderTest(
            "queries/tpcds64_small.sql", "stats/tpcds1000s.json", "join_order/tpcds64_small_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCDS78) {
        CanonizedJoinOrderTest(
            "queries/tpcds78.sql", "stats/tpcds1000s.json", "join_order/tpcds78_1000s.json", false, true
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderTPCC) {
        CanonizedJoinOrderTest(
            "queries/tpcc.sql", "stats/tpcc.json", "join_order/tpcc.json", false, false
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderLookupBug) {
        CanonizedJoinOrderTest(
            "queries/lookupbug.sql", "stats/lookupbug.json", "join_order/lookupbug.json", false, false
        );
    }

    Y_UNIT_TEST(CanonizedJoinOrderReuseShuffleWithWrongOrderBug) {
        CanonizedJoinOrderTest(
            "queries/reuse_shuffle_with_wrong_order_bug.sql",
            "stats/tpcc.json",
            "join_order/reuse_shuffle_with_wrong_order_bug.json", false, true
        );
    }

}
}
}
