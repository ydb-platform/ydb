#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/tx.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/index_builder.pb.h>

#include <ydb/services/udf_store/wasm/module_catalog.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/import/import.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>
#include <yql/essentials/minikql/mkql_function_registry.h>

#include <library/cpp/json/json_reader.h>
#include <yql/essentials/public/langver/yql_langver.h>

#include <util/string/subst.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/join.h>

#include <algorithm>
#include <initializer_list>
#include <iterator>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

static NKikimrConfig::TAppConfig GeneratedColumnsAppConfig(bool enableIndexStreamWrite = true) {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableFeatureFlags()->SetEnableGeneratedStored(true);
    appConfig.MutableFeatureFlags()->SetEnableAddColumnGeneratedStored(true);
    appConfig.MutableFeatureFlags()->SetEnableGeneratedVirtual(true);
    appConfig.MutableFeatureFlags()->SetEnableAddColumnGeneratedVirtual(true);
    appConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(enableIndexStreamWrite);
    return appConfig;
}

static NKikimrConfig::TAppConfig GeneratedColumnsPgAppConfig() {
    auto appConfig = GeneratedColumnsAppConfig();
    appConfig.MutableFeatureFlags()->SetDisablePgCompatibility(false);
    return appConfig;
}

static NKikimrPQ::TPQConfig GeneratedColumnsPQConfig() {
    NKikimrPQ::TPQConfig pqConfig;
    pqConfig.SetEnabled(true);
    pqConfig.SetEnableProtoSourceIdInfo(true);
    pqConfig.SetTopicsAreFirstClassCitizen(true);
    pqConfig.SetRequireCredentialsInNewProtocol(false);
    pqConfig.AddClientServiceType()->SetName("data-streams");
    return pqConfig;
}

std::string GetShowCreateTable(NYdb::NQuery::TSession& session, const std::string& path) {
    const std::string query = "SHOW CREATE TABLE `" + path + "`;";
    auto result = session.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

    TResultSetParser parser(result.GetResultSet(0));
    UNIT_ASSERT(parser.TryNextRow());
    auto ddl = parser.ColumnParser("CreateQuery").GetOptionalUtf8();
    UNIT_ASSERT_C(ddl.has_value(), "SHOW CREATE TABLE returned an empty CreateQuery");
    return *ddl;
}

void CheckGeneratedColumnAlterRejections(const std::string& modifier) {
    auto appConfig = GeneratedColumnsAppConfig();
    TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

    auto db = kikimr.GetQueryClient();
    auto session = db.GetSession().GetValueSync().GetSession();

    {
        const std::string query = R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                depA Int32 NOT NULL,
                depB Int32,
                g Int32 GENERATED ALWAYS AS (k + depA + COALESCE(depB, 0)) )" +
                                  modifier + R"(,
                PRIMARY KEY (k),
                FAMILY fam ()
            );
        )";
        auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    auto rejects = [&](const std::string& alter, const TString& expectedError) {
        auto result = session.ExecuteQuery(alter, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), "expected ALTER to be rejected: " << alter);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), expectedError);
    };

    // NOT NULL on the generated column and on its dependency columns (SET and DROP)
    rejects("ALTER TABLE TestTable ALTER COLUMN g DROP NOT NULL;", "GENERATED column");
    rejects("ALTER TABLE TestTable ALTER COLUMN g SET NOT NULL;", "GENERATED column");
    rejects("ALTER TABLE TestTable ALTER COLUMN depA DROP NOT NULL;", "referenced by a GENERATED column");
    rejects("ALTER TABLE TestTable ALTER COLUMN depB SET NOT NULL;", "referenced by a GENERATED column");

    // DEFAULT on the generated column (SET and DROP)
    rejects("ALTER TABLE TestTable ALTER COLUMN g SET DEFAULT 5;", "DEFAULT of GENERATED column");
    rejects("ALTER TABLE TestTable ALTER COLUMN g DROP DEFAULT;", "DEFAULT of GENERATED column");

    // Column family only makes sense for a materialized column, so it is rejected for VIRTUAL
    if (modifier == "VIRTUAL") {
        rejects("ALTER TABLE TestTable ALTER COLUMN g SET FAMILY fam;", "VIRTUAL GENERATED column");
    }
}

void CheckGeneratedColumnRejected(const std::string& createTable, const TString& expectedError,
    const NKikimrConfig::TAppConfig& appConfig = GeneratedColumnsAppConfig())
{
    TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

    auto db = kikimr.GetQueryClient();
    auto session = db.GetSession().GetValueSync().GetSession();

    auto result = session.ExecuteQuery(createTable, TTxControl::NoTx()).GetValueSync();
    UNIT_ASSERT_C(!result.IsSuccess(), "expected the generated column to be rejected");
    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), expectedError);
}

TString WithGeneratedColumnMode(TString sql, bool stored) {
    SubstGlobal(sql, "{mode}", stored ? "STORED" : "VIRTUAL");
    return sql;
}

std::string GeneratedColumnDDL(const std::string& expression, bool stored = true, const std::string& prefix = "") {
    return prefix + R"(
        CREATE TABLE TestTable (
            k Int32 NOT NULL,
            a Int32,
            s String,
            v Int32 GENERATED ALWAYS AS ()" +
           expression + (stored ? ") STORED" : ") VIRTUAL") + R"(,
            PRIMARY KEY (k)
        );
    )";
}

// Selects the API used to submit the same test DDL.
enum class EDdlApi {
    Query,
    Table,
};

void CheckGeneratedColumnAnsiIn(bool stored, EDdlApi ddlApi) {
    TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false));
    auto querySession = kikimr.GetQueryClient().GetSession().ExtractValueSync().GetSession();
    auto tableSession = kikimr.GetTableClient().CreateSession().ExtractValueSync().GetSession();

    const TString ddl = WithGeneratedColumnMode(R"(
        PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;
        CREATE TABLE TestTable (
            k Int32 NOT NULL,
            n Int32,
            optional_in_type Bool GENERATED ALWAYS AS (Nothing(TypeOf(k IN (1, NULL))) IS NULL) {mode},
            matched Bool GENERATED ALWAYS AS (k IN AsList(1, NULL)) {mode},
            excluded Bool GENERATED ALWAYS AS (k NOT IN (1, NULL)) {mode},
            empty_in Bool GENERATED ALWAYS AS (n IN ()) {mode},
            empty_not_in Bool GENERATED ALWAYS AS (n NOT IN ()) {mode},
            local_match Bool GENERATED ALWAYS AS (
                (($x, $key) -> { RETURN $x IN AsList($key, $key + 1); })(COALESCE(n, 0), k)
            ) {mode},
            PRIMARY KEY (k)
        );
    )", stored);

    if (ddlApi == EDdlApi::Table) {
        const auto result = tableSession.ExecuteSchemeQuery(ddl).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    } else {
        const auto result = querySession.ExecuteQuery(ddl, TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    const auto queryInsert = querySession.ExecuteQuery(R"(
        PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;
        INSERT INTO TestTable (k, n) VALUES (1, 1);
    )", TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(queryInsert.IsSuccess(), queryInsert.GetIssues().ToString());

    const auto tableTx = NYdb::NTable::TTxControl::BeginTx().CommitTx();
    const auto tableInsert = tableSession.ExecuteDataQuery("INSERT INTO TestTable (k, n) VALUES (2, NULL), (3, 3);",
        tableTx).ExtractValueSync();
    UNIT_ASSERT_C(tableInsert.IsSuccess(), tableInsert.GetIssues().ToString());

    constexpr auto select = R"(
        PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;
        SELECT k, optional_in_type, matched, excluded, empty_in, empty_not_in, local_match,
            COALESCE(2 IN (1, NULL), TRUE) AS outer_in
        FROM TestTable ORDER BY k;
    )";
    constexpr auto expected = R"([
        [1;[%true];[%true];[%false];[%false];[%true];[%true];%false];
        [2;[%true];#;#;[%false];[%true];[%false];%false];
        [3;[%true];#;#;[%false];[%true];[%true];%false]
    ])";

    const auto checkSelect = [&](const auto& result) {
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    };
    checkSelect(querySession.ExecuteQuery(select, TTxControl::NoTx()).ExtractValueSync());
    checkSelect(tableSession.ExecuteDataQuery(select, tableTx).ExtractValueSync());
}

void CheckGeneratedColumnsRejected(const std::vector<std::pair<std::string, TString>>& cases,
    const NKikimrConfig::TAppConfig& appConfig = GeneratedColumnsAppConfig())
{
    TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

    auto db = kikimr.GetQueryClient();
    auto session = db.GetSession().GetValueSync().GetSession();

    for (const auto& [query, expectedError] : cases) {
        auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), "expected the generated column to be rejected: " << query);
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), expectedError, "query: " << query);
    }
}

// Pairs a rejected expression with its expected diagnostic.
struct TGeneratedExpressionError {
    std::string Expression;
    TString Error;
};

void CheckGeneratedExpressionsRejected(const std::vector<TGeneratedExpressionError>& cases, bool stored = true,
    const NKikimrConfig::TAppConfig& appConfig = GeneratedColumnsAppConfig())
{
    std::vector<std::pair<std::string, TString>> ddlCases;
    ddlCases.reserve(cases.size());
    for (const auto& test : cases) {
        ddlCases.emplace_back(GeneratedColumnDDL(test.Expression, stored), test.Error);
    }
    CheckGeneratedColumnsRejected(ddlCases, appConfig);
}

// A valid expression and any SQL declarations needed to compile it.
struct TAcceptedGeneratedExpression {
    std::string Expression;
    std::string Prefix = {};
};

void CheckGeneratedColumnsAccepted(const std::vector<TAcceptedGeneratedExpression>& cases, bool stored = true) {
    auto appConfig = GeneratedColumnsAppConfig();
    TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

    auto db = kikimr.GetQueryClient();
    auto session = db.GetSession().GetValueSync().GetSession();

    for (const auto& test : cases) {
        const std::string query = GeneratedColumnDDL(test.Expression, stored, test.Prefix);
        auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "query: " << query << "\n" << result.GetIssues().ToString());

        auto drop = session.ExecuteQuery("DROP TABLE TestTable;", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());
    }
}

void CheckGeneratedColumnPersisted(std::initializer_list<std::string> queries, bool expectStored,
    TStringBuf expectedExpr = "k + 1", std::initializer_list<TStringBuf> dependencies = {"k"})
{
    auto appConfig = GeneratedColumnsAppConfig();
    TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

    auto db = kikimr.GetQueryClient();
    auto session = db.GetSession().GetValueSync().GetSession();

    for (const auto& query : queries) {
        auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
    }

    auto describe = kikimr.GetTestClient().Ls("/Root/TestTable");
    const auto& table = describe->Record.GetPathDescription().GetTable();

    bool found = false;
    for (const auto& col : table.GetColumns()) {
        if (col.GetName() != "v") {
            continue;
        }

        found = true;
        UNIT_ASSERT_C(col.HasDefaultFromExpression(), "generated payload not persisted");
        const auto& generated = col.GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(generated.GetStored(), expectStored);

        UNIT_ASSERT_VALUES_EQUAL(generated.GetExprText(), expectedExpr);
        UNIT_ASSERT(generated.HasExprTextVersion());
        UNIT_ASSERT_VALUES_EQUAL(generated.GetExprTextVersion(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(generated.DependencyColumnNamesSize(), dependencies.size());
        size_t index = 0;
        for (const auto dependency : dependencies) {
            UNIT_ASSERT_VALUES_EQUAL(generated.GetDependencyColumnNames(index++), dependency);
        }
    }

    UNIT_ASSERT_C(found, "generated column v not found in describe");
}

constexpr const char* MultiGeneratedTableDDL = R"(
    CREATE TABLE TestTable (
        k Int32 NOT NULL,
        a Int32,
        b Int32,
        c Int32,
        d Int32,
        g1 Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED,
        g2 Int32 GENERATED ALWAYS AS (COALESCE(b, 0) * 10 + COALESCE(c, 0)) STORED,
        PRIMARY KEY (k)
    );
)";
constexpr const char* MultiGeneratedSeed = R"(
    UPSERT INTO TestTable (k, a, b, c, d) VALUES (1, 1, 2, 3, 4), (2, 10, 20, 30, 40);
)";
constexpr const char* MultiGeneratedBaseTableDDL = R"(
    CREATE TABLE TestTable (
        k Int32 NOT NULL, a Int32, b Int32, c Int32, d Int32,
        PRIMARY KEY (k)
    );
)";
constexpr const char* MultiGeneratedSelect = "SELECT k, a, b, c, d, g1, g2 FROM TestTable ORDER BY k;";
constexpr const char* MultiGeneratedUntouchedRow = "[2;[10];[20];[30];[40];[30];[230]]";
constexpr const char* MultiGeneratedSeed3 = R"(
    UPSERT INTO TestTable (k, a, b, c, d) VALUES
        (1, 1, 2, 3, 100),
        (2, 4, 5, 6, 100),
        (3, 7, 8, 9, 200);
)";
constexpr const char* MultiGeneratedRow1 = "[1;[1];[2];[3];[100];[3];[23]]";
constexpr const char* MultiGeneratedRow2 = "[2;[4];[5];[6];[100];[9];[56]]";
constexpr const char* MultiGeneratedRow3 = "[3;[7];[8];[9];[200];[15];[89]]";
constexpr const char* MultiGeneratedStarOrderSelect = "SELECT a, b, c, d, g1, g2, k FROM TestTable WHERE k < 3 ORDER BY k;";
constexpr const char* IndexedGeneratedTableDDL = R"(
    CREATE TABLE TestTable (
        k Int32 NOT NULL,
        a Int32,
        b Int32,
        g1 Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED,
        PRIMARY KEY (k),
        INDEX idx_g1 GLOBAL ON (g1)
    );
)";

struct TVirtualTableDDL {
    std::string Create;
    std::string AddVirtualColumns;

    void Execute(const auto& exec) const {
        exec(Create);
        if (!AddVirtualColumns.empty()) {
            exec(AddVirtualColumns);
        }
    }
};

TVirtualTableDDL VirtualTableDDL(const std::string& table, std::string createTable,
    std::initializer_list<const char*> virtualColumns, bool alterAddColumn)
{
    const std::string marker = "/* virtual columns */";
    const auto pos = createTable.find(marker);
    UNIT_ASSERT_C(pos != std::string::npos, createTable);

    std::string declarations;
    std::string alter;
    for (const auto* column : virtualColumns) {
        if (alterAddColumn) {
            alter += alter.empty() ? "ALTER TABLE `" + table + "` " : ", ";
            alter += std::string("ADD COLUMN ") + column;
        } else {
            declarations += std::string(column) + ",\n";
        }
    }
    if (!alter.empty()) {
        alter += ";";
    }

    createTable.replace(pos, marker.size(), declarations);
    return {std::move(createTable), std::move(alter)};
}

TVirtualTableDDL VirtualReadTableDDL(bool alterAddColumn) {
    return VirtualTableDDL("VRead", R"(
    CREATE TABLE VRead (
        a Int32,
        b Int32,
        grp Int32 NOT NULL,
        k Int32 NOT NULL,
        stored_sum Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED,
        /* virtual columns */
        PRIMARY KEY (k),
        INDEX idx_grp GLOBAL ON (grp)
    );
)", {"v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) VIRTUAL"}, alterAddColumn);
}

constexpr const char* VirtualReadSeed = R"(
    UPSERT INTO VRead (k, grp, a, b) VALUES
        (1, 1, 1, 1),
        (2, 1, 2, 2),
        (3, 2, NULL, 3);
)";

TString RowsYson(std::initializer_list<const char*> rows) {
    TStringBuilder result;
    result << "[";
    for (const auto* row : rows) {
        if (row != *rows.begin()) {
            result << ";";
        }
        result << row;
    }
    result << "]";
    return result;
}

enum class EGeneratedColumnSetup {
    CreateTable,
    AlterTable,
};

class TTestFixture {
public:
    explicit TTestFixture(EGeneratedColumnSetup setup, const std::string& seed = MultiGeneratedSeed)
        : TTestFixture(setup == EGeneratedColumnSetup::AlterTable ? MultiGeneratedBaseTableDDL : MultiGeneratedTableDDL, seed)
    {
        if (setup == EGeneratedColumnSetup::AlterTable) {
            Exec("ALTER TABLE TestTable ADD COLUMN g1 Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED;");
            Exec("ALTER TABLE TestTable ADD COLUMN g2 Int32 GENERATED ALWAYS AS (COALESCE(b, 0) * 10 + COALESCE(c, 0)) STORED;");
        }
    }

    explicit TTestFixture(const std::string& createTable, const std::string& seed = "",
        bool enableIndexStreamWrite = true)
        : TTestFixture(createTable, seed, GeneratedColumnsAppConfig(enableIndexStreamWrite))
    {}

    TTestFixture(const std::string& createTable, const std::string& seed,
        const NKikimrConfig::TAppConfig& appConfig)
        : TTestFixture(createTable, seed, TKikimrSettings(appConfig).SetWithSampleTables(false))
    {}

    TTestFixture(const std::string& createTable, const std::string& seed,
        const TKikimrSettings& settings)
        : Kikimr(settings)
        , Db(Kikimr.GetQueryClient())
        , Session(Db.GetSession().GetValueSync().GetSession())
    {
        Exec(createTable);
        if (!seed.empty()) {
            Exec(seed);
        }
    }

    template <typename TSettings = bool>
    explicit TTestFixture(const TVirtualTableDDL& ddl, const std::string& seed = "", const TSettings& settings = true)
        : TTestFixture(ddl.Create, "", settings)
    {
        if (!ddl.AddVirtualColumns.empty()) {
            Exec(ddl.AddVirtualColumns);
        }
        if (!seed.empty()) {
            Exec(seed);
        }
    }

    void Exec(const TVirtualTableDDL& ddl) {
        ddl.Execute([this](const std::string& query) { Exec(query); });
    }

    void Exec(const std::string& query) {
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
    }

    TString Rejects(const std::string& query, const TString& expectedError) {
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), "expected the query to be rejected: " << query);
        const TString issues = result.GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS(issues, expectedError);
        return issues;
    }

    void Check(const std::string& query, const TString& expected) {
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    }

    TString QueryYson(const std::string& query) {
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
        return FormatResultSetYson(result.GetResultSet(0));
    }

    void CheckStaleEventually(const std::string& query, const TString& expected) {
        const TString normalizedExpected = ReformatYson(expected);
        const auto deadline = TInstant::Now() + TDuration::Seconds(10);
        TString actual;

        do {
            auto result = Session.ExecuteQuery(
                                     query, TTxControl::BeginTx(TTxSettings::StaleRO()).CommitTx())
                              .GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n"
                                                               << result.GetIssues().ToString());
            actual = FormatResultSetYson(result.GetResultSet(0));
            if (ReformatYson(actual) == normalizedExpected) {
                return;
            }
            Sleep(TDuration::MilliSeconds(100));
        } while (TInstant::Now() < deadline);

        CompareYson(expected, actual, TStringBuilder() << "eventual result mismatch for: " << query);
    }

    void CheckUnordered(const std::string& query, const TString& expected) {
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
        CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)),
            TStringBuilder() << "unexpected rows for: " << query);
    }

    void CheckReturning(const std::string& update, const std::string& selectBack, const TString& expected) {
        auto result = Session.ExecuteQuery(update, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << update << "\n" << result.GetIssues().ToString());
        const TString returned = FormatResultSetYson(result.GetResultSet(0));

        CompareYsonUnordered(expected, returned, TStringBuilder() << "unexpected RETURNING rows for: " << update);

        auto after = Session.ExecuteQuery(selectBack, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(after.IsSuccess(), "query failed: " << selectBack << "\n" << after.GetIssues().ToString());

        CompareYsonUnordered(returned, FormatResultSetYson(after.GetResultSet(0)),
            TStringBuilder() << "RETURNING disagrees with a subsequent SELECT for: " << update);
    }

    TString ExplainAst(const std::string& query) {
        auto settings = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx(), settings).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "explain failed: " << query << "\n" << result.GetIssues().ToString());
        UNIT_ASSERT_C(result.GetStats().has_value(), "no stats for: " << query);
        const auto ast = result.GetStats()->GetAst();
        UNIT_ASSERT_C(ast.has_value(), "no AST for: " << query);
        return TString(*ast);
    }

    NJson::TJsonValue ExplainPlan(const std::string& query) {
        auto settings = NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain);
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx(), settings).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "explain failed: " << query << "\n" << result.GetIssues().ToString());
        UNIT_ASSERT_C(result.GetStats().has_value(), "no stats for: " << query);
        const auto serializedPlan = result.GetStats()->GetPlan();
        UNIT_ASSERT_C(serializedPlan.has_value(), "no plan for: " << query);

        NJson::TJsonValue plan;
        UNIT_ASSERT_C(NJson::ReadJsonTree(*serializedPlan, &plan, true),
            "invalid JSON plan for: " << query << "\n" << *serializedPlan);
        return plan;
    }

    void CheckStreamLookup(const std::string& query, bool expected) {
        const TString ast = ExplainAst(query);
        const bool has = ast.Contains("KqpCnStreamLookup");
        UNIT_ASSERT_C(has == expected,
            "stream lookup expectation mismatch for: " << query
                << "\n  expected stream lookup: " << (expected ? "yes" : "no")
                << ", found: " << (has ? "yes" : "no")
                << "\nAST:\n" << ast);
    }

    void CopyTable(const std::string& source, const std::string& target) {
        auto tableClient = Kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        const auto result = session.CopyTable(source, target).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    void RestartSchemeShard(const std::string& tablePath) {
        RestartSchemeShardAndSyncCache(*Kikimr.GetTestServer().GetRuntime(), TString(tablePath));
    }

    std::string ShowCreateTable(const std::string& tablePath) {
        return GetShowCreateTable(Session, tablePath);
    }

    NYdb::NQuery::TSession& QuerySession() {
        return Session;
    }

private:
    TKikimrRunner Kikimr;
    NYdb::NQuery::TQueryClient Db;
    NYdb::NQuery::TSession Session;
};

void CheckGeneratedColumnEvaluationError(TTestFixture& fixture, bool stored, i32 key, const std::string& insert,
    const TString& expectedError)
{
    const TString fromRow = TStringBuilder() << " FROM TestTable WHERE k = " << key << ";";
    if (stored) {
        fixture.Rejects(insert, expectedError);
        fixture.Check("SELECT k" + fromRow, "[]");
    } else {
        fixture.Exec(insert);
        fixture.Check("SELECT k" + fromRow, TStringBuilder() << "[[" << key << "]]");
        fixture.Rejects("SELECT v" + fromRow, expectedError);
    }
}

void CheckGeneratedExpressionRuntimeErrors(const std::vector<TGeneratedExpressionError>& cases, bool stored,
    const std::string& insertAtKey7, const std::string& insertAtKey8)
{
    for (const auto& test : cases) {
        TTestFixture fixture(GeneratedColumnDDL(test.Expression, stored), insertAtKey7);

        fixture.Check("SELECT v FROM TestTable WHERE k = 7;", "[[[7]]]");
        CheckGeneratedColumnEvaluationError(fixture, stored, 8, insertAtKey8, test.Error);
    }
}

void CollectPhysicalReadColumns(const NJson::TJsonValue& node, TStringBuf targetTable,
    const TString& inheritedTable, TVector<TVector<TString>>& result)
{
    if (node.IsArray()) {
        for (const auto& child : node.GetArraySafe()) {
            CollectPhysicalReadColumns(child, targetTable, inheritedTable, result);
        }
        return;
    }

    if (!node.IsMap()) {
        return;
    }

    const auto& map = node.GetMapSafe();
    TString currentTable = inheritedTable;
    if (const auto it = map.find("Table"); it != map.end() && it->second.IsString()) {
        currentTable = it->second.GetStringSafe();
    }

    const auto nameIt = map.find("Name");
    const auto columnsIt = map.find("ReadColumns");
    if (currentTable == targetTable && nameIt != map.end() && nameIt->second.IsString()
        && nameIt->second.GetStringSafe().StartsWith("Table")
        && columnsIt != map.end() && columnsIt->second.IsArray())
    {
        auto& columns = result.emplace_back();
        for (const auto& column : columnsIt->second.GetArraySafe()) {
            UNIT_ASSERT_C(column.IsString(), node.GetStringRobust());
            columns.push_back(column.GetStringSafe());
        }
    }

    for (const auto& [_, child] : map) {
        CollectPhysicalReadColumns(child, targetTable, currentTable, result);
    }
}

TVector<TString> GetSinglePhysicalReadColumns(const NJson::TJsonValue& plan, TStringBuf table) {
    TVector<TVector<TString>> reads;
    const auto& canonicalPlan = plan.GetMapSafe().at("Plan");
    CollectPhysicalReadColumns(canonicalPlan, table, {}, reads);
    UNIT_ASSERT_VALUES_EQUAL_C(reads.size(), 1u,
        "expected one physical read of " << table << "\n" << plan.GetStringRobust());
    return reads.front();
}

bool HasPlanOperator(const NJson::TJsonValue& plan, TStringBuf name) {
    return CountPlanNodesByKv(plan, "Node Type", TString(name)) > 0
        || CountPlanNodesByKv(plan, "Name", TString(name)) > 0;
}

struct TVirtualReturningProjection {
    TString Sql;
    TVector<TStringBuf> Columns;
};

const TVector<TVirtualReturningProjection>& VirtualReturningProjections() {
    static const TVector<TVirtualReturningProjection> projections = {
        {"*", {"a", "k", "v"}},
        {"k", {"k"}},
        {"a", {"a"}},
        {"v", {"v"}},
        {"k, a", {"k", "a"}},
        {"k, v", {"k", "v"}},
        {"a, k", {"a", "k"}},
        {"a, v", {"a", "v"}},
        {"v, k", {"v", "k"}},
        {"v, a", {"v", "a"}},
        {"k, a, v", {"k", "a", "v"}},
        {"k, v, a", {"k", "v", "a"}},
        {"a, k, v", {"a", "k", "v"}},
        {"a, v, k", {"a", "v", "k"}},
        {"v, k, a", {"v", "k", "a"}},
        {"v, a, k", {"v", "a", "k"}},
    };
    return projections;
}

TString ExpectedVirtualReturningRow(const TVirtualReturningProjection& projection, i32 k, i32 a) {
    TStringBuilder expected;
    expected << "[[";
    for (size_t i = 0; i < projection.Columns.size(); ++i) {
        if (i) {
            expected << ";";
        }

        if (projection.Columns[i] == "k") {
            expected << k;
        } else if (projection.Columns[i] == "a") {
            expected << "[" << a << "]";
        } else {
            UNIT_ASSERT_VALUES_EQUAL(projection.Columns[i], "v");
            expected << a * 10;
        }
    }
    expected << "]]";
    return expected;
}

TKikimrSettings GeneratedColumnsTempTableSettings() {
    auto appConfig = GeneratedColumnsAppConfig();
    appConfig.MutableTableServiceConfig()->SetEnableTempTablesForUser(true);
    return TKikimrSettings(appConfig).SetWithSampleTables(false).SetEnableTempTables(true);
}

struct TVirtualReturningDml {
    TStringBuf Name;
    bool SeedRow;
    i32 ChangeInA;
    bool DeletesRow;
    TString (*BuildQuery)(i32 key, i32 initialA, i32 finalA);
};

void SeedVirtualReturningDml(TTestFixture& fixture, i32 firstKey) {
    TStringBuilder query;
    query << "UPSERT INTO VReturningMatrix (k, a) VALUES ";
    for (size_t i = 0; i < VirtualReturningProjections().size(); ++i) {
        if (i) {
            query << ", ";
        }
        const i32 k = firstKey + i;
        query << "(" << k << ", " << k + 10 << ")";
    }
    query << ";";
    fixture.Exec(query);
}

TString ExpectedVirtualReturningRange(const TVirtualReturningDml& dml, i32 firstKey) {
    if (dml.DeletesRow) {
        return "[]";
    }

    TStringBuilder expected;
    expected << "[";
    for (size_t i = 0; i < VirtualReturningProjections().size(); ++i) {
        if (i) {
            expected << ";";
        }
        const i32 k = firstKey + i;
        const i32 a = k + 10 + dml.ChangeInA;
        expected << "[" << k << ";[" << a << "];" << a * 10 << "]";
    }
    expected << "]";
    return expected;
}

void CheckVirtualReturningProjectionMatrix(bool enableStreamWrite, bool alterAddColumn) {
    auto appConfig = GeneratedColumnsAppConfig();
    appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(enableStreamWrite);

    TTestFixture fixture(VirtualTableDDL("VReturningMatrix", R"(
        CREATE TABLE VReturningMatrix (
            k Int32 NOT NULL,
            a Int32,
            /* virtual columns */
            PRIMARY KEY (k)
        );
    )", {R"(v Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10) VIRTUAL)"}, alterAddColumn), "", appConfig);

    UNIT_ASSERT_VALUES_EQUAL(VirtualReturningProjections().size(), 16u);

    const TVirtualReturningDml dmls[] = {
        {"INSERT", false, 0, false, [](i32 k, i32 a, i32) -> TString {
            return TStringBuilder() << "INSERT INTO VReturningMatrix (k, a) VALUES (" << k << ", " << a << ")";
        }},
        {"INSERT OR REVERT", false, 0, false, [](i32 k, i32 a, i32) -> TString {
            return TStringBuilder() << "INSERT OR REVERT INTO VReturningMatrix (k, a) VALUES (" << k << ", " << a << ")";
        }},
        {"UPSERT", true, 0, false, [](i32 k, i32, i32) -> TString {
            // Omitting a checks that RETURNING uses the existing value.
            return TStringBuilder() << "UPSERT INTO VReturningMatrix (k) VALUES (" << k << ")";
        }},
        {"REPLACE", true, 100, false, [](i32 k, i32, i32 a) -> TString {
            return TStringBuilder() << "REPLACE INTO VReturningMatrix (k, a) VALUES (" << k << ", " << a << ")";
        }},
        {"UPDATE WHERE", true, 100, false, [](i32 k, i32 initialA, i32 finalA) -> TString {
            return TStringBuilder() << "UPDATE VReturningMatrix SET a = " << finalA << " WHERE k = " << k << " AND v = " << initialA * 10;
        }},
        {"UPDATE ON", true, 100, false, [](i32 k, i32, i32 a) -> TString {
            return TStringBuilder() << "UPDATE VReturningMatrix ON (k, a) VALUES (" << k << ", " << a << ")";
        }},
        {"DELETE WHERE", true, 0, true, [](i32 k, i32 a, i32) -> TString {
            return TStringBuilder() << "DELETE FROM VReturningMatrix WHERE k = " << k << " AND v = " << a * 10;
        }},
        {"DELETE ON", true, 0, true, [](i32 k, i32, i32) -> TString {
            return TStringBuilder() << "DELETE FROM VReturningMatrix ON (k) VALUES (" << k << ")";
        }},
    };

    for (size_t dmlIndex = 0; dmlIndex < std::size(dmls); ++dmlIndex) {
        const auto& dml = dmls[dmlIndex];
        const i32 firstKey = 1000 * (dmlIndex + 1);
        if (dml.SeedRow) {
            SeedVirtualReturningDml(fixture, firstKey);
        }

        for (size_t projectionIndex = 0; projectionIndex < VirtualReturningProjections().size(); ++projectionIndex) {
            const auto& projection = VirtualReturningProjections()[projectionIndex];
            const i32 k = firstKey + projectionIndex;
            const i32 initialA = k + 10;
            const i32 expectedA = initialA + dml.ChangeInA;
            const TString query = TStringBuilder() << dml.BuildQuery(k, initialA, expectedA) << " RETURNING " << projection.Sql << ";";
            const TString actual = fixture.QueryYson(query);
            CompareYson(ExpectedVirtualReturningRow(projection, k, expectedA), actual,
                TStringBuilder() << dml.Name << " with RETURNING " << projection.Sql << ": " << query);
        }

        const TString select = TStringBuilder()
            << "SELECT k, a, v FROM VReturningMatrix WHERE k >= " << firstKey
            << " AND k < " << firstKey + VirtualReturningProjections().size() << " ORDER BY k;";
        fixture.Check(select, ExpectedVirtualReturningRange(dml, firstKey));
    }

    fixture.CheckReturning(
        "INSERT OR ABORT INTO VReturningMatrix (k, a) VALUES (9000, 91) RETURNING v, k, a;",
        "SELECT v, k, a FROM VReturningMatrix WHERE k = 9000;",
        "[[910;9000;[91]]]");
}

void CheckVirtualGeneratedReturning(bool enableStreamWrite, bool alterAddColumn) {
    auto appConfig = GeneratedColumnsAppConfig();
    appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(enableStreamWrite);

    TTestFixture fixture(VirtualTableDDL("VReturning", R"(
        CREATE TABLE VReturning (
            a Int32,
            b Int32,
            k Int32 NOT NULL,
            /* virtual columns */
            PRIMARY KEY (k),
            INDEX idx_b GLOBAL ON (b)
        );
    )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) VIRTUAL)"}, alterAddColumn), "", appConfig);

    fixture.CheckReturning(
        "INSERT INTO VReturning (k, a, b) VALUES (1, 1, 2) RETURNING k, v;",
        "SELECT k, v FROM VReturning WHERE k = 1;",
        "[[1;[12]]]");
    fixture.CheckReturning(
        "UPSERT INTO VReturning (k, a) VALUES (1, 3) RETURNING k, a, b, v;",
        "SELECT k, a, b, v FROM VReturning WHERE k = 1;",
        "[[1;[3];[2];[32]]]");
    fixture.CheckReturning(
        "REPLACE INTO VReturning (k, a) VALUES (2, 4) RETURNING k, a, b, v;",
        "SELECT k, a, b, v FROM VReturning WHERE k = 2;",
        "[[2;[4];#;[40]]]");
    fixture.CheckReturning(
        "UPDATE VReturning SET b = 5 WHERE v = 32 RETURNING k, v;",
        "SELECT k, v FROM VReturning WHERE k = 1;",
        "[[1;[35]]]");
    fixture.CheckReturning(
        "UPDATE VReturning SET a = 8 WHERE v = 35 RETURNING *;",
        "SELECT a, b, k, v FROM VReturning WHERE k = 1;",
        "[[[8];[5];1;[85]]]");
    CompareYson("[[1;[85]]]",
        fixture.QueryYson("DELETE FROM VReturning WHERE v = 85 RETURNING k, v;"));
    fixture.Check("SELECT k FROM VReturning WHERE k = 1;", "[]");

    fixture.CheckReturning(
        "INSERT INTO VReturning (k, a, b) VALUES (3, 6, 7) RETURNING *;",
        "SELECT a, b, k, v FROM VReturning WHERE k = 3;",
        "[[[6];[7];3;[67]]]");
    fixture.CheckReturning(
        "UPDATE VReturning ON (k, a) VALUES (3, 9) RETURNING k, b, v;",
        "SELECT k, b, v FROM VReturning WHERE k = 3;",
        "[[3;[7];[97]]]");
    CompareYson("[[3;[97]]]",
        fixture.QueryYson("DELETE FROM VReturning ON (k) VALUES (3) RETURNING k, v;"));
    fixture.Check("SELECT k FROM VReturning WHERE k = 3;", "[]");

    fixture.Exec(VirtualTableDDL("VReturningConst", R"(
        CREATE TABLE VReturningConst (
            /* virtual columns */
            k Int32 NOT NULL,
            PRIMARY KEY (k)
        );
    )", {"c Int32 GENERATED ALWAYS AS (5) VIRTUAL"}, alterAddColumn));
    fixture.CheckReturning(
        "INSERT INTO VReturningConst (k) VALUES (10) RETURNING c, k;",
        "SELECT c, k FROM VReturningConst WHERE k = 10;",
        "[[[5];10]]");

    fixture.Exec(VirtualTableDDL("VReturningNamedNewOld", R"(
        CREATE TABLE VReturningNamedNewOld (
            `new` Int32,
            `old` Int32,
            k Int32 NOT NULL,
            /* virtual columns */
            PRIMARY KEY (k)
        );
    )", {"v Int32 GENERATED ALWAYS AS (COALESCE(`new`, 0) + COALESCE(`old`, 0)) VIRTUAL"}, alterAddColumn));
    fixture.CheckReturning(
        "INSERT INTO VReturningNamedNewOld (k, `new`, `old`) VALUES (20, 4, 6) RETURNING `new`, `old`, v;",
        "SELECT `new`, `old`, v FROM VReturningNamedNewOld WHERE k = 20;",
        "[[[4];[6];[10]]]");
}

void CheckVirtualReturningWithFulltextIndex(bool compact, bool alterAddColumn) {
    auto appConfig = GeneratedColumnsAppConfig();
    appConfig.MutableFeatureFlags()->SetEnableFulltextIndex(true);
    appConfig.MutableFeatureFlags()->SetEnableCompactFulltextIndex(compact);
    appConfig.MutableTableServiceConfig()->SetBackportMode(
        NKikimrConfig::TTableServiceConfig_EBackportMode_All);

    TTestFixture fixture(VirtualTableDDL("VFulltext", R"(
        CREATE TABLE VFulltext (
            a Int32 NOT NULL,
            k Int32 NOT NULL,
            text String NOT NULL,
            /* virtual columns */
            PRIMARY KEY (k),
            INDEX idx_text
                GLOBAL USING fulltext_plain
                ON (text)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        );
    )", {R"(v Int32 NOT NULL GENERATED ALWAYS AS (a + 1) VIRTUAL)"}, alterAddColumn),
        "UPSERT INTO VFulltext (k, text, a) VALUES (1, \"Cats love naps.\", 10);", appConfig);

    fixture.CheckReturning(
        R"(
            UPSERT INTO VFulltext (k, text, a)
            VALUES (1, "Cats love naps.", 20)
            RETURNING k, v;
        )",
        "SELECT k, v FROM VFulltext WHERE k = 1;",
        "[[1;21]]");
    fixture.Check(
        "SELECT k, v FROM VFulltext VIEW idx_text WHERE FulltextMatch(text, \"cats\");",
        "[[1;21]]");
}

TVector<TString> ReadTestChangefeed(const NYdb::TDriver& driver) {
    NYdb::NTopic::TTopicClient topicClient(driver);
    NYdb::NTopic::TReadSessionSettings readSettings;
    readSettings.ConsumerName("test_consumer");
    readSettings.AppendTopics(NYdb::NTopic::TTopicReadSettings().Path("/Root/TestTable/feed"));
    auto readSession = topicClient.CreateReadSession(readSettings);

    TVector<TString> messages;
    bool sawPartitionStart = false;
    const auto deadline = TInstant::Now() + TDuration::Seconds(10);
    while (messages.size() < 3 && TInstant::Now() < deadline) {
        if (!readSession->WaitEvent().Wait(TDuration::Seconds(1))) {
            continue;
        }

        for (auto& event : readSession->GetEvents(false)) {
            if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&event)) {
                for (auto& message : data->GetMessages()) {
                    messages.emplace_back(message.GetData());
                }
                data->Commit();
            } else if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&event)) {
                start->Confirm();
                sawPartitionStart = true;
            } else if (auto* stop = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&event)) {
                stop->Confirm();
            } else if (auto* end = std::get_if<NYdb::NTopic::TReadSessionEvent::TEndPartitionSessionEvent>(&event)) {
                end->Confirm();
            } else if (std::get_if<NYdb::NTopic::TSessionClosedEvent>(&event)) {
                UNIT_FAIL("topic read session closed before all CDC messages arrived");
            } else if (std::get_if<NYdb::NTopic::TReadSessionEvent::TPartitionSessionClosedEvent>(&event)) {
                UNIT_FAIL("topic partition session closed before all CDC messages arrived");
            }
        }
    }

    UNIT_ASSERT_C(sawPartitionStart, "topic partition session did not start before the deadline");
    UNIT_ASSERT_VALUES_EQUAL_C(messages.size(), 3u, JoinSeq("\n", messages));
    return messages;
}

enum class EGeneratedColumnSchemaChange {
    Unchanged,
    DropNotNull,
    ReplaceDependency,
    ReplaceTable,
};

void CheckAlterAddVirtualColumnSchemaRace(EGeneratedColumnSchemaChange change) {
    TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig())
        .SetWithSampleTables(false).SetUseRealThreads(false));
    auto client = kikimr.GetQueryClient(NYdb::NQuery::TClientSettings()
        .RetrySettings(NYdb::NQuery::TRetryOperationSettings().MaxRetries(0)));
    auto& runtime = *kikimr.GetTestServer().GetRuntime();

    auto exec = [&](const std::string& query) {
        auto result = kikimr.RunCall([&] {
            return client.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    };

    exec("CREATE TABLE TestTable (k Int32 NOT NULL, a Int32 NOT NULL, PRIMARY KEY (k));");
    exec("UPSERT INTO TestTable (k, a) VALUES (1, 10);");

    using TAlterProposal = NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction;
    using TAlterResult = NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult;
    std::unique_ptr<IEventHandle> heldProposal;
    ui64 addTxId = 0;
    NKikimrScheme::EStatus addStatus = NKikimrScheme::StatusSuccess;
    auto savedObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        const auto eventType = ev->GetTypeRewrite();
        if (!addTxId && eventType == TAlterProposal::EventType) {
            const auto& record = ev->Get<TAlterProposal>()->Record;
            const auto& transactions = record.GetTransaction();
            const auto generatedAlter = FindIf(transactions, [](const auto& tx) {
                return AnyOf(tx.GetAlterTable().GetColumns(), [](const auto& column) {
                    return column.HasDefaultFromExpression();
                });
            });
            if (generatedAlter != transactions.end()) {
                const auto& targetId = generatedAlter->GetAlterTable().GetPathId();
                UNIT_ASSERT_VALUES_EQUAL(generatedAlter->ApplyIfSize(), 1);
                const auto& guard = generatedAlter->GetApplyIf(0);
                UNIT_ASSERT_C(guard.HasPathOwnerId(), generatedAlter->ShortDebugString());
                UNIT_ASSERT_VALUES_EQUAL(guard.GetPathOwnerId(), targetId.GetOwnerId());
                UNIT_ASSERT_VALUES_EQUAL(guard.GetPathId(), targetId.GetLocalId());

                addTxId = record.GetTxId();
                heldProposal.reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
        } else if (eventType == TAlterResult::EventType) {
            const auto& record = ev->Get<TAlterResult>()->Record;
            if (record.GetTxId() == addTxId) {
                addStatus = record.GetStatus();
            }
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });
    Y_DEFER { runtime.SetObserverFunc(savedObserver); };

    const std::string addQuery = change == EGeneratedColumnSchemaChange::DropNotNull
        ? "ALTER TABLE TestTable ADD COLUMN v Int32 NOT NULL AS (a + 1);"
        : "ALTER TABLE TestTable ADD COLUMN v Int32 AS (a + 1);";

    // Hold the validated ADD proposal while changing the table schema.
    auto addFuture = kikimr.RunInThreadPool([&] {
        return client.ExecuteQuery(addQuery, TTxControl::NoTx()).ExtractValueSync();
    });
    runtime.WaitFor("generated ADD proposal", [&] { return heldProposal || addFuture.HasValue(); }, TDuration::Seconds(30));
    UNIT_ASSERT_C(heldProposal, addFuture.GetValueSync().GetIssues().ToString());

    if (change == EGeneratedColumnSchemaChange::DropNotNull) {
        exec("ALTER TABLE TestTable ALTER COLUMN a DROP NOT NULL;");
        exec("UPSERT INTO TestTable (k, a) VALUES (1, NULL);");
    } else {
        if (change == EGeneratedColumnSchemaChange::ReplaceTable) {
            exec("DROP TABLE TestTable;");
            exec("CREATE TABLE TestTable (k Int32 NOT NULL, a String, PRIMARY KEY (k));");
        } else {
            exec("ALTER TABLE TestTable DROP COLUMN a;");
            exec("ALTER TABLE TestTable ADD COLUMN a String;");
        }
        exec("UPSERT INTO TestTable (k, a) VALUES (1, \"changed\");");
    }

    runtime.Send(heldProposal.release());
    const auto added = runtime.WaitFuture(addFuture);

    UNIT_ASSERT_VALUES_EQUAL(addStatus, NKikimrScheme::StatusPreconditionFailed);
    UNIT_ASSERT_VALUES_EQUAL_C(added.GetStatus(), EStatus::PRECONDITION_FAILED, added.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(added.GetIssues().ToString(), "ApplyIf");

    const auto selected = exec("SELECT * FROM TestTable;");
    const auto expectedRows = change == EGeneratedColumnSchemaChange::DropNotNull ? "[[#;1]]" : R"([[["changed"];1]])";
    CompareYson(expectedRows, FormatResultSetYson(selected.GetResultSet(0)));

    const auto retried = kikimr.RunCall([&] {
        return client.ExecuteQuery(addQuery, TTxControl::NoTx()).ExtractValueSync();
    });
    UNIT_ASSERT_C(!retried.IsSuccess(), "retry must validate the expression against the changed schema");
    if (change == EGeneratedColumnSchemaChange::DropNotNull) {
        UNIT_ASSERT_STRING_CONTAINS(retried.GetIssues().ToString(), "can evaluate to NULL");
    }
}

void CheckAlterAddStoredColumnSchemaRace(EGeneratedColumnSchemaChange change, bool beforeLock) {
    TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig())
        .SetWithSampleTables(false).SetUseRealThreads(false));
    auto client = kikimr.GetQueryClient(NYdb::NQuery::TClientSettings()
        .RetrySettings(NYdb::NQuery::TRetryOperationSettings().MaxRetries(0)));
    auto& runtime = *kikimr.GetTestServer().GetRuntime();

    auto exec = [&](const std::string& query) {
        auto result = kikimr.RunCall([&] {
            return client.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    };
    exec("CREATE TABLE TestTable (k Int32 NOT NULL, a Int32 NOT NULL, PRIMARY KEY (k));");
    exec("UPSERT INTO TestTable (k, a) VALUES (1, 10);");

    using TCreateRequest = NSchemeShard::TEvIndexBuilder::TEvCreateRequest;
    using TAlterProposal = NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction;
    std::unique_ptr<IEventHandle> heldProposal;
    bool captured = false;
    auto savedObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (captured) {
            return TTestActorRuntime::EEventAction::PROCESS;
        }
        if (!beforeLock && ev->GetTypeRewrite() == TCreateRequest::EventType) {
            const auto& settings = ev->Get<TCreateRequest>()->Record.GetSettings();
            if (AnyOf(settings.column_build_operation().column(), [](const auto& column) {
                return column.has_default_from_expression();
            })) {
                captured = true;
                heldProposal.reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
        } else if (beforeLock && ev->GetTypeRewrite() == TAlterProposal::EventType) {
            const auto& transactions = ev->Get<TAlterProposal>()->Record.GetTransaction();
            if (AnyOf(transactions, [](const auto& tx) {
                return tx.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateLock;
            })) {
                captured = true;
                heldProposal.reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });
    Y_DEFER { runtime.SetObserverFunc(savedObserver); };

    const std::string addQuery = "ALTER TABLE TestTable ADD COLUMN g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED;";
    auto addFuture = kikimr.RunInThreadPool([&] {
        return client.ExecuteQuery(addQuery, TTxControl::NoTx()).ExtractValueSync();
    });
    runtime.WaitFor("generated ADD proposal", [&] { return heldProposal || addFuture.HasValue(); }, TDuration::Seconds(30));
    UNIT_ASSERT_C(heldProposal, addFuture.GetValueSync().GetIssues().ToString());

    switch (change) {
        case EGeneratedColumnSchemaChange::Unchanged:
            break;
        case EGeneratedColumnSchemaChange::DropNotNull:
            exec("ALTER TABLE TestTable ALTER COLUMN a DROP NOT NULL;");
            exec("UPSERT INTO TestTable (k, a) VALUES (1, NULL);");
            break;
        case EGeneratedColumnSchemaChange::ReplaceDependency:
            exec("ALTER TABLE TestTable DROP COLUMN a;");
            exec("ALTER TABLE TestTable ADD COLUMN a String;");
            exec("UPSERT INTO TestTable (k, a) VALUES (1, \"changed\");");
            break;
        case EGeneratedColumnSchemaChange::ReplaceTable:
            exec("DROP TABLE TestTable;");
            exec("CREATE TABLE TestTable (k Int32 NOT NULL, a Int32 NOT NULL, PRIMARY KEY (k));");
            exec("UPSERT INTO TestTable (k, a) VALUES (1, 20);");
            break;
    }

    runtime.Send(heldProposal.release());
    const auto added = runtime.WaitFuture(addFuture);
    if (change == EGeneratedColumnSchemaChange::Unchanged) {
        UNIT_ASSERT_C(added.IsSuccess(), added.GetIssues().ToString());
        CompareYson("[[1;11]]", FormatResultSetYson(exec("SELECT k, g FROM TestTable;").GetResultSet(0)));
        return;
    }
    UNIT_ASSERT_VALUES_EQUAL_C(added.GetStatus(), EStatus::PRECONDITION_FAILED, added.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(added.GetIssues().ToString(), "ApplyIf");
    const auto selected = exec("SELECT * FROM TestTable;");
    TString expectedRows;
    switch (change) {
        case EGeneratedColumnSchemaChange::DropNotNull:
            expectedRows = "[[#;1]]";
            break;
        case EGeneratedColumnSchemaChange::ReplaceDependency:
            expectedRows = R"([[["changed"];1]])";
            break;
        case EGeneratedColumnSchemaChange::ReplaceTable:
            expectedRows = "[[20;1]]";
            break;
        case EGeneratedColumnSchemaChange::Unchanged:
            Y_ABORT("Unexpected schema change");
    }
    CompareYson(expectedRows, FormatResultSetYson(selected.GetResultSet(0)));
}

enum class EGeneratedBuildFailure {
    None,
    RestartScan,
    RejectUpload,
    LoseUploadAck,
};

enum class EDmlOperation {
    Upsert,
    Insert,
    Replace,
    UpdateWhere,
    UpdateOn,
    DeleteWhere,
    DeleteOn,
};

constexpr EDmlOperation DmlOperations[] = {
    EDmlOperation::Upsert,
    EDmlOperation::Insert,
    EDmlOperation::Replace,
    EDmlOperation::UpdateWhere,
    EDmlOperation::UpdateOn,
    EDmlOperation::DeleteWhere,
    EDmlOperation::DeleteOn,
};
constexpr int DmlOperationCount = std::size(DmlOperations);
constexpr int ScanBatches = 3;
constexpr int Payloads = 8; // subsets of a, b, and c
constexpr int WritePhases = ScanBatches + 1;
constexpr int RowsPerBatch = DmlOperationCount * Payloads * WritePhases + 1;
constexpr int BatchKeyStride = 1000;
constexpr int FirstInsertedKey = 10000;
constexpr int InsertedPhaseStride = 1000;
constexpr int InsertedOperationStride = 100;
constexpr int InsertedPayloadStride = 10;

TExecuteQueryResult ExecuteOnRuntime(TKikimrRunner& kikimr, TQueryClient& client, const TString& query, bool success = true) {
    auto result = kikimr.RunCall([&] { return client.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync(); });
    UNIT_ASSERT_VALUES_EQUAL_C(result.IsSuccess(), success, query << ": " << result.GetIssues().ToString());
    return result;
}

bool IsGeneratedScan(const NKikimrTxDataShard::TEvBuildIndexCreateRequest& request) {
    const auto& columns = request.GetColumnBuildSettings();
    return columns.columnSize() == 1 && columns.column(0).has_default_from_expression();
}

i32 ReadInt32Key(const TString& key) {
    return TSerializedCellVec(key).GetCells().at(0).AsValue<i32>();
}

struct TDmlKeys {
    TVector<int> Existing;
    TVector<int> All;
};

TDmlKeys MakeDmlKeys(int phase, int operationIndex, int payload) {
    TDmlKeys keys;
    const int row = (phase * DmlOperationCount + operationIndex) * Payloads + payload + 1;
    for (int batch = 0; batch < ScanBatches; ++batch) {
        keys.Existing.push_back(batch * BatchKeyStride + row);
    }
    keys.All = keys.Existing;
    for (int batch = 0; batch < ScanBatches; ++batch) {
        keys.All.push_back(FirstInsertedKey + phase * InsertedPhaseStride + operationIndex * InsertedOperationStride
            + payload * InsertedPayloadStride + batch);
    }
    return keys;
}

TStringBuf DmlPrefix(EDmlOperation operation) {
    switch (operation) {
        case EDmlOperation::Upsert: return "UPSERT INTO ";
        case EDmlOperation::Insert: return "INSERT INTO ";
        case EDmlOperation::Replace: return "REPLACE INTO ";
        case EDmlOperation::UpdateWhere:
        case EDmlOperation::UpdateOn: return "UPDATE ";
        case EDmlOperation::DeleteWhere:
        case EDmlOperation::DeleteOn: return "DELETE FROM ";
    }
    Y_ABORT("Unknown DML operation");
}

TString MakeDmlQuery(EDmlOperation operation, TStringBuf table, const TVector<int>& keys, int phase, int payload) {
    const bool writeA = payload & 1;
    const bool writeB = payload & 2;
    const bool writeC = payload & 4;
    const int spare = 10 + phase;
    const int a = 10 + phase;
    const int b = 20 + phase;
    const int c = 30 + phase;

    TStringBuilder query;
    query << DmlPrefix(operation) << table;
    if (operation == EDmlOperation::UpdateWhere) {
        query << " SET spare = " << spare;
        if (writeA) {
            // Set a to NULL for keys in the middle batch.
            query << ", a = IF(k IN (" << keys[1] << "," << keys[ScanBatches + 1] << "), NULL, " << a << ")";
        }
        if (writeB) {
            query << ", b = " << b;
        }
        if (writeC) {
            query << ", c = " << c;
        }
    }
    if (operation == EDmlOperation::UpdateWhere || operation == EDmlOperation::DeleteWhere) {
        return query << " WHERE k IN (" << JoinSeq(",", keys) << ");";
    }

    const bool onKeys = operation == EDmlOperation::UpdateOn || operation == EDmlOperation::DeleteOn;
    const bool writeValues = operation != EDmlOperation::DeleteOn;
    query << (onKeys ? " ON (k" : " (k");
    if (writeValues) {
        query << ", spare";
        if (writeA) {
            query << ", a";
        }
        if (writeB) {
            query << ", b";
        }
        if (writeC) {
            query << ", c";
        }
    }
    query << ") VALUES ";
    for (size_t i = 0; i < keys.size(); ++i) {
        query << (i ? ",(" : "(") << keys[i];
        if (writeValues) {
            query << "," << spare;
            if (writeA) {
                query << "," << (i % ScanBatches == 1 ? TString("NULL") : ToString(a));
            }
            if (writeB) {
                query << "," << b;
            }
            if (writeC) {
                query << "," << c;
            }
        }
        query << ")";
    }
    return query << ";";
}

void CheckUploadValues(const NKikimrTxDataShard::TEvUploadRowsRequest& upload, const TResultSet& expected) {
    UNIT_ASSERT_VALUES_EQUAL(upload.RowsSize(), expected.RowsCount());
    TResultSetParser parser(expected);
    for (const auto& row : upload.GetRows()) {
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(ReadInt32Key(row.GetKeyColumns()), parser.ColumnParser("k").GetInt32());
        const TSerializedCellVec values(row.GetValueColumns());
        const auto value = parser.ColumnParser("g").GetOptionalInt32();
        UNIT_ASSERT_VALUES_EQUAL(values.GetCells().at(0).IsNull(), !value.has_value());
        if (value) {
            UNIT_ASSERT_VALUES_EQUAL(values.GetCells().at(0).AsValue<i32>(), *value);
        }
    }
    UNIT_ASSERT(!parser.TryNextRow());
}

void CheckGeneratedBuildConcurrentWrites(const TString& expression, int initialValue, EGeneratedBuildFailure failure) {
    TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
    auto client = kikimr.GetQueryClient();
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    const auto execute = [&](const TString& query, bool success = true) {
        return ExecuteOnRuntime(kikimr, client, query, success);
    };

    for (const TString table : {"Building", "Reference"}) {
        execute(TStringBuilder() << "CREATE TABLE " << table
            << " (k Int32 NOT NULL, a Int32, b Int32, c Int32, spare Int32, "
            << (table == "Reference" ? TStringBuilder() << "g Int32 GENERATED ALWAYS AS (" << expression << ") STORED, " : TString())
            << "PRIMARY KEY (k));");
        TStringBuilder seed;
        seed << "UPSERT INTO " << table << " (k, a, b, c, spare) VALUES ";
        for (int batch = 0; batch < ScanBatches; ++batch) {
            for (int row = 1; row <= RowsPerBatch; ++row) {
                seed << (batch || row > 1 ? "," : "") << "(" << batch * BatchKeyStride + row << ",1,2,3,0)";
            }
        }
        execute(seed << ";");
    }

    ui64 buildId = 0;
    ui64 shardId = 0;
    TActorId shardActor, schemeShardActor;
    ui32 buildColumnId = 0;
    ui32 rowsPerScanBatch = RowsPerBatch;
    ui32 scanAttempts = 0;
    int schemeShardAck = 0;
    TVector<int> acknowledgedKeys;
    TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scans(runtime, [&](const auto& event) {
        auto& record = event->Get()->Record;
        if (!IsGeneratedScan(record)) {
            return false;
        }
        record.MutableScanSettings()->SetMaxBatchRows(rowsPerScanBatch - 1);
        UNIT_ASSERT(!record.HasSnapshotStep());
        UNIT_ASSERT(!record.HasSnapshotTxId());
        if (scanAttempts++) {
            UNIT_ASSERT_VALUES_EQUAL(record.GetId(), buildId);
        }
        buildId = record.GetId();
        shardId = record.GetTabletId();
        shardActor = event->GetRecipientRewrite();
        schemeShardActor = event->Sender;
        return true;
    });
    int allowedBatch = -1;
    TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, [&](const auto& event) {
        const auto& record = event->Get()->Record;
        return record.HasFillIfUnset()
            && ReadInt32Key(record.GetRows(0).GetKeyColumns()) / BatchKeyStride > allowedBatch;
    });
    TActorId failedUploader;
    ui32 failedUploads = 0;
    auto uploadErrors = runtime.AddObserver<TEvTxUserProxy::TEvUploadRowsResponse>([&](const auto& event) {
        if (event->Sender == failedUploader) {
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Status, failure == EGeneratedBuildFailure::RejectUpload
                ? Ydb::StatusIds::OVERLOADED : Ydb::StatusIds::UNAVAILABLE);
            ++failedUploads;
        }
    });
    TBlockEvents<TEvDataShard::TEvUploadRowsResponse> lostAcks(runtime, [&](const auto& event) {
        return failure == EGeneratedBuildFailure::LoseUploadAck && event->GetRecipientRewrite() == failedUploader;
    });
    auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
        const auto& record = event->Get()->Record;
        if (record.GetId() != buildId || record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS) {
            return;
        }
        if (event->GetRecipientRewrite() == shardActor) {
            UNIT_ASSERT_GT(record.GetRowsDelta(), 0);
            acknowledgedKeys.push_back(ReadInt32Key(record.GetLastKeyAck()));
        } else if (event->GetRecipientRewrite() == schemeShardActor) {
            schemeShardAck = ReadInt32Key(record.GetLastKeyAck());
        }
    });
    TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> finished(runtime, [&](const auto& event) {
        return event->Get()->Record.GetId() == buildId && event->GetRecipientRewrite() == shardActor
            && event->Get()->Record.GetStatus() == NKikimrIndexBuilder::DONE;
    });
    const TString addGenerated = TStringBuilder()
        << "ALTER TABLE Building ADD COLUMN g Int32 GENERATED ALWAYS AS (" << expression << ") STORED;";
    auto altered = kikimr.RunInThreadPool([&] {
        return client.ExecuteQuery(addGenerated, TTxControl::NoTx()).GetValueSync();
    });
    runtime.WaitFor("generated build installed before scan", [&] { return !scans.empty(); }, TDuration::Seconds(30));
    UNIT_ASSERT(acknowledgedKeys.empty());
    UNIT_ASSERT_VALUES_EQUAL(execute("SELECT * FROM Building;").GetResultSet(0).ColumnsCount(), 5u);

    // Each phase writes across committed batches and batches still awaiting upload.
    const auto writePhase = [&](int phase) {
        runtime.ResetScheduledCount();
        for (int operationIndex = 0; operationIndex < DmlOperationCount; ++operationIndex) {
            const auto operation = DmlOperations[operationIndex];
            for (int payload = 0; payload < Payloads; ++payload) {
                const auto keys = MakeDmlKeys(phase, operationIndex, payload);
                for (const TStringBuf table : {"Reference", "Building"}) {
                    if (operation == EDmlOperation::Insert) {
                        // Duplicate INSERT fails. Deleting first exercises a new row incarnation.
                        const auto duplicate = execute(MakeDmlQuery(operation, table, keys.Existing, phase, payload), false);
                        UNIT_ASSERT_VALUES_EQUAL_C(duplicate.GetStatus(), EStatus::PRECONDITION_FAILED,
                            duplicate.GetIssues().ToString());
                        execute(MakeDmlQuery(EDmlOperation::DeleteWhere, table, keys.Existing, phase, payload));
                    }
                    execute(MakeDmlQuery(operation, table, keys.All, phase, payload));
                }
            }
        }
    };

    const auto initialSequence = std::pair(scans.front()->Get()->Record.GetSeqNoGeneration(),
        scans.front()->Get()->Record.GetSeqNoRound());
    const auto initialRange = scans.front()->Get()->Record.GetKeyRange();
    auto lastSequence = initialSequence;
    scans.Unblock();
    if (failure != EGeneratedBuildFailure::RestartScan) {
        scans.Stop();
    }

    const auto checkBatch = [&](const auto& record, int batch) {
        UNIT_ASSERT_VALUES_EQUAL(record.RowsSize(), rowsPerScanBatch);
        UNIT_ASSERT_VALUES_EQUAL(ReadInt32Key(record.GetRows(0).GetKeyColumns()), batch * BatchKeyStride + 1);
        UNIT_ASSERT_VALUES_EQUAL(ReadInt32Key(record.GetRows(record.RowsSize() - 1).GetKeyColumns()), batch * BatchKeyStride + RowsPerBatch);
        UNIT_ASSERT_VALUES_EQUAL(record.GetFillIfUnset().GetBuildIndexId(), buildId);
        UNIT_ASSERT_VALUES_EQUAL(record.GetFillIfUnset().GetColumnId(), buildColumnId);
    };
    const auto checkRetry = [&](const auto& record, const auto& original, int batch) {
        checkBatch(record, batch);
        UNIT_ASSERT_VALUES_EQUAL(record.GetRowScheme().SerializeAsString(), original.GetRowScheme().SerializeAsString());
        if (failure != EGeneratedBuildFailure::RestartScan) {
            for (size_t row = 0; row < record.RowsSize(); ++row) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetRows(row).SerializeAsString(), original.GetRows(row).SerializeAsString());
            }
        }
    };

    const auto restartScan = [&](int batch) {
        if (batch) {
            runtime.WaitFor("SchemeShard received committed progress", [&] {
                return schemeShardAck == acknowledgedKeys.back();
            }, TDuration::Seconds(30));
            // A read after the progress transaction fences its persistence.
            const auto sender = runtime.AllocateEdgeActor();
            runtime.Send(new IEventHandle(schemeShardActor, sender,
                new NSchemeShard::TEvIndexBuilder::TEvGetRequest("/Root", buildId)));
            const auto status = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvGetResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(status->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }
        const auto attemptsBeforeRestart = scanAttempts;
        uploads.clear(); // requests addressed to the old scan's uploaders
        // Earlier deletes shrink each batch while its original key range stays fixed.
        rowsPerScanBatch = RowsPerBatch - batch * 2 * Payloads;
        RebootTablet(runtime, shardId, runtime.AllocateEdgeActor());
        runtime.WaitFor("scan restarted after DataShard reboot", [&] { return !scans.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_GT(scanAttempts, attemptsBeforeRestart);
        const auto& restarted = scans.back()->Get()->Record;
        const auto sequence = std::pair(restarted.GetSeqNoGeneration(), restarted.GetSeqNoRound());
        UNIT_ASSERT(sequence > lastSequence);
        lastSequence = sequence;
        TSerializedTableRange range;
        range.Load(restarted.GetKeyRange());
        if (batch) {
            UNIT_ASSERT_VALUES_EQUAL(range.From.GetCells().at(0).AsValue<i32>(), acknowledgedKeys.back());
            UNIT_ASSERT(!range.FromInclusive);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(restarted.GetKeyRange().GetFrom(), initialRange.GetFrom());
            UNIT_ASSERT_VALUES_EQUAL(range.FromInclusive, initialRange.GetFromInclusive());
        }
        scans.Unblock();
        runtime.WaitFor("upload from resumed scan", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
    };

    const auto retryUpload = [&] {
        // Older uploaders may have reached their deadlines.
        auto attempt = std::move(uploads.back());
        uploads.clear();
        uploads.push_back(std::move(attempt));
        failedUploader = uploads.front()->Sender;
        const auto errorsBeforeRetry = failedUploads;
        if (failure == EGeneratedBuildFailure::LoseUploadAck) {
            uploads.Unblock(1);
            runtime.WaitFor("committed upload whose acknowledgement is lost", [&] { return !lostAcks.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(lostAcks.front()->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
            lostAcks.clear();
            runtime.Send(new IEventHandle(failedUploader, shardActor,
                new TEvPipeCache::TEvDeliveryProblem(shardId, false)));
        } else {
            const auto cookie = uploads.front()->Cookie;
            uploads.pop_front();
            runtime.Send(new IEventHandle(failedUploader, shardActor,
                new TEvDataShard::TEvUploadRowsResponse(shardId, NKikimrTxDataShard::TError::WRONG_SHARD_STATE), 0, cookie));
        }
        runtime.WaitFor("new uploader retries failed batch", [&] {
            return failedUploads > errorsBeforeRetry && !uploads.empty() && uploads.back()->Sender != failedUploader;
        }, TDuration::Seconds(30));
    };

    for (int batch = 0; batch < ScanBatches; ++batch) {
        runtime.WaitFor("next backfill batch", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        const auto original = uploads.front()->Get()->Record;
        if (!buildColumnId) {
            buildColumnId = original.GetFillIfUnset().GetColumnId();
            UNIT_ASSERT(buildColumnId);
        }

        checkBatch(original, batch);
        if (failure == EGeneratedBuildFailure::RestartScan) {
            restartScan(batch);
            // Inspect attempted values to catch resumes that use an old read version.
            const int firstKey = batch * BatchKeyStride + 1;
            const int lastKey = batch * BatchKeyStride + RowsPerBatch;
            const TString referenceQuery = TStringBuilder() << "SELECT k,g FROM Reference WHERE k >= "
                << firstKey << " AND k <= " << lastKey << " ORDER BY k;";
            const auto expected = execute(referenceQuery).GetResultSet(0);
            for (const auto& upload : uploads) {
                const auto& record = upload->Get()->Record;
                checkRetry(record, original, batch);
                CheckUploadValues(record, expected);
            }
        } else if (failure != EGeneratedBuildFailure::None) {
            retryUpload();
            UNIT_ASSERT_VALUES_EQUAL(acknowledgedKeys.size(), size_t(batch));
        }

        writePhase(batch);
        for (const auto& upload : uploads) {
            checkRetry(upload->Get()->Record, original, batch);
        }
        // Let this batch retry if DML passed its uploader deadline.
        allowedBatch = batch;
        uploads.Unblock();
        runtime.WaitFor("committed backfill batch", [&] { return acknowledgedKeys.size() == size_t(batch + 1); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(acknowledgedKeys.back(), batch * BatchKeyStride + RowsPerBatch);
    }
    if (failure == EGeneratedBuildFailure::RejectUpload || failure == EGeneratedBuildFailure::LoseUploadAck) {
        UNIT_ASSERT_VALUES_EQUAL(failedUploads, ui32(ScanBatches));
    }
    // A resumed scan may see inserts beyond the original ranges.
    allowedBatch = Max<int>();
    uploads.Unblock();
    runtime.WaitFor("scan done before schema finalization", [&] { return !finished.empty(); }, TDuration::Seconds(30));
    writePhase(ScanBatches);
    uploads.Stop();
    finished.Stop().Unblock();
    const auto result = kikimr.RunCall([&] { return altered.GetValueSync(); });
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

    const auto actual = execute("SELECT k, a, b, c, spare, g FROM Building ORDER BY k;");
    const auto expected = execute("SELECT k, a, b, c, spare, g FROM Reference ORDER BY k;");
    CompareYson(FormatResultSetYson(expected.GetResultSet(0)), FormatResultSetYson(actual.GetResultSet(0)));
    UNIT_ASSERT_VALUES_EQUAL(actual.GetResultSet(0).RowsCount(), ScanBatches * (RowsPerBatch + WritePhases * Payloads));
    CompareYson(TStringBuilder() << "[[[" << initialValue << "];[10]];[[" << initialValue << "];[0]]]",
        FormatResultSetYson(execute("SELECT g, spare FROM Building WHERE k IN (25, 225) ORDER BY k;").GetResultSet(0)));
    CompareYson("[]", FormatResultSetYson(execute("SELECT k FROM Building WHERE k IN (41, 10300);").GetResultSet(0)));
    CompareYson(RowsYson({"[2;[10];[2];[3];[10]]", "[9;#;#;#;[10]]", "[10;[10];#;#;[10]]",
            "[18;[10];#;#;[10]]", "[1002;#;[2];[3];[10]]", "[1010;#;#;#;[10]]"}),
        FormatResultSetYson(execute("SELECT k, a, b, c, spare FROM Building WHERE k IN (2, 9, 10, 18, 1002, 1010) ORDER BY k;").GetResultSet(0)));
    const TString mismatchedRows = TStringBuilder() << "SELECT COUNT(*) FROM Building WHERE "
        << "(g IS NULL) != ((" << expression << ") IS NULL) OR COALESCE(g != (" << expression << "), FALSE);";
    CompareYson("[[0u]]", FormatResultSetYson(execute(mismatchedRows).GetResultSet(0)));
}

}   // namespace

Y_UNIT_TEST_SUITE(GeneratedStored) {
    Y_UNIT_TEST_TWIN(AlterAddStoredColumnUnchangedSchema, BeforeLock) {
        CheckAlterAddStoredColumnSchemaRace(EGeneratedColumnSchemaChange::Unchanged, BeforeLock);
    }

    Y_UNIT_TEST_TWIN(AlterAddStoredColumnRacesWithDropNotNull, BeforeLock) {
        CheckAlterAddStoredColumnSchemaRace(EGeneratedColumnSchemaChange::DropNotNull, BeforeLock);
    }

    Y_UNIT_TEST_TWIN(AlterAddStoredColumnRacesWithReplacedDependency, BeforeLock) {
        CheckAlterAddStoredColumnSchemaRace(EGeneratedColumnSchemaChange::ReplaceDependency, BeforeLock);
    }

    Y_UNIT_TEST_TWIN(AlterAddStoredColumnRacesWithReplacedTable, BeforeLock) {
        CheckAlterAddStoredColumnSchemaRace(EGeneratedColumnSchemaChange::ReplaceTable, BeforeLock);
    }


    // ReadTable visibility during a column build: https://github.com/ydb-platform/ydb/issues/59560
    // ReadRows and Listing visibility during a column build: https://github.com/ydb-platform/ydb/issues/59554

    Y_UNIT_TEST(ImportDataRejectsGeneratedColumnBuild) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto exec = [&](const TString& query) {
            return ExecuteOnRuntime(kikimr, client, query);
        };
        exec("CREATE TABLE Target (k Int32 NOT NULL, a Int32, PRIMARY KEY(k));");
        exec("UPSERT INTO Target(k,a) VALUES(1,10);");

        NYdb::NImport::TImportClient importer(kikimr.GetDriver());
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> backfill(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        auto altered = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery("ALTER TABLE Target ADD COLUMN g Int32 GENERATED ALWAYS AS(a+1) STORED;",
                TTxControl::NoTx()).GetValueSync();
        });
        runtime.WaitFor("generated upload held", [&] { return !backfill.empty(); }, TDuration::Seconds(30));
        auto imported = importer.ImportData("/Root/Target", std::string("1,100\n"),
            NYdb::NImport::TImportYdbDumpDataSettings().AppendColumns("k").AppendColumns("a"));
        const auto result = kikimr.RunCall([&] { return imported.GetValueSync(); });
        backfill.Stop().Unblock();
        const auto built = kikimr.RunCall([&] { return altered.GetValueSync(); });
        UNIT_ASSERT_C(built.IsSuccess(), built.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        CompareYson("[[1;[10];[11]]]", FormatResultSetYson(exec("SELECT k,a,g FROM Target;").GetResultSet(0)));

        const auto restored = kikimr.RunCall([&] {
            return importer.ImportData("/Root/Target", std::string("1,100,101\n2,200,201\n"),
                NYdb::NImport::TImportYdbDumpDataSettings().AppendColumns("k").AppendColumns("a").AppendColumns("g")).GetValueSync();
        });
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetIssues().ToString());
        CompareYson("[[1;[100];[101]];[2;[200];[201]]]",
            FormatResultSetYson(exec("SELECT k,a,g FROM Target ORDER BY k;").GetResultSet(0)));
    }

    // ImportData that resolves the schema before a generated build: https://github.com/ydb-platform/ydb/issues/59902

    Y_UNIT_TEST_TWIN(ImportDataRejectsStaleSchemaBeforeGeneratedBuild, AfterPublication) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto exec = [&](const TString& query) { return ExecuteOnRuntime(kikimr, client, query); };
        exec("CREATE TABLE Target (k Int32 NOT NULL, a Int32, PRIMARY KEY(k));");
        exec("UPSERT INTO Target(k,a) VALUES(1,10);");

        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> raw(runtime, [](const auto& event) {
            return !event->Get()->Record.HasFillIfUnset();
        });
        NYdb::NImport::TImportClient importer(kikimr.GetDriver());
        auto imported = importer.ImportData("/Root/Target", std::string("1,99\n"),
            NYdb::NImport::TImportYdbDumpDataSettings().AppendColumns("k").AppendColumns("a"));
        runtime.WaitFor("raw import resolved before ALTER", [&] { return !raw.empty(); }, TDuration::Seconds(30));

        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> backfill(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        auto altered = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery("ALTER TABLE Target ADD COLUMN g Int32 GENERATED ALWAYS AS(a+1) STORED;",
                TTxControl::NoTx()).GetValueSync();
        });
        runtime.WaitFor("generated upload held", [&] { return !backfill.empty(); }, TDuration::Seconds(30));
        const auto publish = [&] {
            backfill.Stop().Unblock();
            const auto built = kikimr.RunCall([&] { return altered.GetValueSync(); });
            UNIT_ASSERT_C(built.IsSuccess(), built.GetIssues().ToString());
        };
        if (AfterPublication) {
            publish();
        }
        raw.Stop().Unblock();
        const auto result = kikimr.RunCall([&] { return imported.GetValueSync(); });
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        CompareYson("[[1;[10]]]", FormatResultSetYson(exec("SELECT k,a FROM Target;").GetResultSet(0)));
        if (!AfterPublication) {
            publish();
        }
        CompareYson("[[1;[10];[11]]]", FormatResultSetYson(exec("SELECT k,a,g FROM Target;").GetResultSet(0)));
    }

    Y_UNIT_TEST(AlterReturningHidesGeneratedColumnUntilPublication) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto exec = [&](const TString& query, bool success = true) {
            return ExecuteOnRuntime(kikimr, client, query, success);
        };
        exec("CREATE TABLE Target (k Int32 NOT NULL, a Int32, PRIMARY KEY(k));");
        exec("UPSERT INTO Target(k,a) VALUES(1,10),(3,30),(4,40);");
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> backfill(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        auto altered = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery("ALTER TABLE Target ADD COLUMN g Int32 GENERATED ALWAYS AS(a+1) STORED;",
                TTxControl::NoTx()).GetValueSync();
        });
        runtime.WaitFor("generated upload held", [&] { return !backfill.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(exec("SELECT * FROM Target;").GetResultSet(0).ColumnsCount(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(exec("UPDATE Target SET a=20 WHERE k=1 RETURNING *;").GetResultSet(0).ColumnsCount(), 2u);
        struct TReturningCase {
            TString Query;
            i32 ExpectedValue;
        };
        const TReturningCase queries[] = {
            {"UPDATE Target SET a=30 WHERE k=1 RETURNING g;", 31},
            {"UPSERT INTO Target(k,a) VALUES(2,20) RETURNING g;", 21},
            {"REPLACE INTO Target(k,a) VALUES(3,31) RETURNING g;", 32},
            {"INSERT INTO Target(k,a) VALUES(5,50) RETURNING g;", 51},
            {"UPDATE Target ON (k,a) VALUES(4,41) RETURNING g;", 42},
            {"DELETE FROM Target WHERE k=3 RETURNING g;", 32},
            {"DELETE FROM Target ON (k) VALUES(4) RETURNING g;", 42},
        };
        for (const auto& query : queries) {
            const auto result = exec(query.Query, false);
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Column 'g' is not yet available");
            CompareYson("[[1;[20]];[3;[30]];[4;[40]]]",
                FormatResultSetYson(exec("SELECT k,a FROM Target ORDER BY k;").GetResultSet(0)));
        }
        backfill.Stop().Unblock();
        const auto built = kikimr.RunCall([&] { return altered.GetValueSync(); });
        UNIT_ASSERT_C(built.IsSuccess(), built.GetIssues().ToString());
        for (const auto& query : queries) {
            const auto result = exec(query.Query);
            CompareYson(TStringBuilder() << "[[[" << query.ExpectedValue << "]]]", FormatResultSetYson(result.GetResultSet(0)));
        }
        CompareYson("[[1;[30];[31]];[2;[20];[21]];[5;[50];[51]]]",
            FormatResultSetYson(exec("SELECT k,a,g FROM Target ORDER BY k;").GetResultSet(0)));
    }

    Y_UNIT_TEST(ReturningKeepsOrdinaryDefaultColumnReadErrorDuringBackfill) {
        auto config = GeneratedColumnsAppConfig();
        config.MutableFeatureFlags()->SetEnableAddColumsWithDefaults(true);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        ExecuteOnRuntime(kikimr, client, "CREATE TABLE Target (k Int32 NOT NULL, a Int32, PRIMARY KEY(k));");
        ExecuteOnRuntime(kikimr, client, "UPSERT INTO Target(k,a) VALUES(1,10);");
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> backfill(runtime);
        auto altered = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery("ALTER TABLE Target ADD COLUMN d Int32 DEFAULT 42;",
                TTxControl::NoTx()).GetValueSync();
        });
        runtime.WaitFor("DEFAULT scan request held", [&] { return !backfill.empty(); }, TDuration::Seconds(30));

        const TString update = "UPDATE Target SET a=20 WHERE k=1 RETURNING d;";
        const auto result = ExecuteOnRuntime(kikimr, client, update, false);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Cannot read column 'd'");

        backfill.Stop().Unblock();
        const auto built = kikimr.RunCall([&] { return altered.GetValueSync(); });
        UNIT_ASSERT_C(built.IsSuccess(), built.GetIssues().ToString());
        const auto ready = ExecuteOnRuntime(kikimr, client, update);
        CompareYson("[[[42]]]", FormatResultSetYson(ready.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(ImportDataRequiresStoredGeneratedColumns, AddGeneratedByAlter) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false));
        auto client = kikimr.GetQueryClient();
        const auto exec = [&](const std::string& sql) {
            auto result = client.ExecuteQuery(sql, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        const std::string storedColumns = AddGeneratedByAlter
            ? ""
            : "g Int32 GENERATED ALWAYS AS(a+1) STORED, h Int32 GENERATED ALWAYS AS(a+2) STORED, ";
        exec("CREATE TABLE Target (k Int32 NOT NULL, a Int32, " + storedColumns
            + "v Int32 GENERATED ALWAYS AS(a+3) VIRTUAL, PRIMARY KEY(k));");
        exec("UPSERT INTO Target(k,a) VALUES(1,10);");
        if (AddGeneratedByAlter) {
            exec("ALTER TABLE Target ADD COLUMN g Int32 GENERATED ALWAYS AS(a+1) STORED;");
            exec("ALTER TABLE Target ADD COLUMN h Int32 GENERATED ALWAYS AS(a+2) STORED;");
        }

        struct TIncompleteDump {
            std::string MissingColumn;
            std::string IncludedColumn;
            std::string Csv;
        };
        const TIncompleteDump incompleteDumps[] = {
            {"g", "h", "1,100,102\n2,200,202\n"},
            {"h", "g", "1,100,101\n2,200,201\n"},
        };
        const std::string readRows = "SELECT k,a,g,h,v FROM Target ORDER BY k;";
        NYdb::NImport::TImportClient importer(kikimr.GetDriver());
        for (const auto& [missingColumn, includedColumn, csv] : incompleteDumps) {
            const auto result = importer.ImportData("/Root/Target", csv,
                NYdb::NImport::TImportYdbDumpDataSettings().AppendColumns("k").AppendColumns("a")
                    .AppendColumns(includedColumn)).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Missing STORED generated column");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "'" + missingColumn + "'");

            CompareYson("[[1;[10];[11];[12];[13]]]", FormatResultSetYson(exec(readRows).GetResultSet(0)));
        }

        const auto restored = importer.ImportData("/Root/Target", std::string("1,100,101,102\n2,200,201,202\n"),
            NYdb::NImport::TImportYdbDumpDataSettings().AppendColumns("k").AppendColumns("a")
                .AppendColumns("g").AppendColumns("h")).GetValueSync();
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetIssues().ToString());

        CompareYson("[[1;[100];[101];[102];[103]];[2;[200];[201];[202];[203]]]",
            FormatResultSetYson(exec(readRows).GetResultSet(0)));
    }

    Y_UNIT_TEST(ImportDataRestoresStoredGeneratedValue) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false));
        auto client = kikimr.GetQueryClient();
        const auto created = client.ExecuteQuery(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, a Int32,
                g Uint64 NOT NULL GENERATED ALWAYS AS (42ul) STORED,
                PRIMARY KEY(k)
            );
        )", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        NYdb::NImport::TImportClient importer(kikimr.GetDriver());
        const auto result = importer.ImportData("/Root/TestTable", std::string("1,10,123\n"),
            NYdb::NImport::TImportYdbDumpDataSettings().AppendColumns("k").AppendColumns("a").AppendColumns("g")).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const auto rows = client.ExecuteQuery("SELECT k,a,g FROM TestTable;", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(rows.IsSuccess(), rows.GetIssues().ToString());
        CompareYson("[[1;[10];123u]]", FormatResultSetYson(rows.GetResultSet(0)));
    }

    // Changefeed visibility during column builds, restart, and rollback: https://github.com/ydb-platform/ydb/issues/59559

    Y_UNIT_TEST_TWIN(AlterConcurrentWritesConstant, RestartScan) {
        CheckGeneratedBuildConcurrentWrites("42", 42, RestartScan ? EGeneratedBuildFailure::RestartScan : EGeneratedBuildFailure::None);
    }

    Y_UNIT_TEST_TWIN(AlterConcurrentWritesOneDependency, RestartScan) {
        CheckGeneratedBuildConcurrentWrites("a", 1, RestartScan ? EGeneratedBuildFailure::RestartScan : EGeneratedBuildFailure::None);
    }

    Y_UNIT_TEST_TWIN(AlterConcurrentWritesTwoDependencies, RestartScan) {
        CheckGeneratedBuildConcurrentWrites("a + 10 * b", 21, RestartScan ? EGeneratedBuildFailure::RestartScan : EGeneratedBuildFailure::None);
    }

    Y_UNIT_TEST_TWIN(AlterConcurrentWritesAllDependencies, RestartScan) {
        const auto failure = RestartScan ? EGeneratedBuildFailure::RestartScan : EGeneratedBuildFailure::None;
        CheckGeneratedBuildConcurrentWrites("a + 10 * b + 100 * c", 321, failure);
    }

    Y_UNIT_TEST_TWIN(AlterConcurrentWritesUploadRetryConstant, LostAck) {
        CheckGeneratedBuildConcurrentWrites("42", 42, LostAck ? EGeneratedBuildFailure::LoseUploadAck : EGeneratedBuildFailure::RejectUpload);
    }

    Y_UNIT_TEST_TWIN(AlterConcurrentWritesUploadRetryOneDependency, LostAck) {
        CheckGeneratedBuildConcurrentWrites("a", 1, LostAck ? EGeneratedBuildFailure::LoseUploadAck : EGeneratedBuildFailure::RejectUpload);
    }

    Y_UNIT_TEST_TWIN(AlterConcurrentWritesUploadRetryTwoDependencies, LostAck) {
        CheckGeneratedBuildConcurrentWrites("a + 10 * b", 21, LostAck ? EGeneratedBuildFailure::LoseUploadAck : EGeneratedBuildFailure::RejectUpload);
    }

    Y_UNIT_TEST_TWIN(AlterConcurrentWritesUploadRetryAllDependencies, LostAck) {
        const auto failure = LostAck ? EGeneratedBuildFailure::LoseUploadAck : EGeneratedBuildFailure::RejectUpload;
        CheckGeneratedBuildConcurrentWrites("a + 10 * b + 100 * c", 321, failure);
    }

    Y_UNIT_TEST_TWIN(AlterAddBackfillsExistingRows, NotNull) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, part String, a Int32, b Int32 NOT NULL,
                PRIMARY KEY (k, part)
            );
        )", R"(
            UPSERT INTO TestTable (k, part, a, b) VALUES
                (1, "one", 10, 2), (1, NULL, NULL, 3), (2, "two", 20, 4);
        )");
        fixture.Exec("REPLACE INTO TestTable (k, part, a, b) VALUES (2, \"two\", 20, 4);");
        fixture.Exec("DELETE FROM TestTable WHERE k = 1 AND part = \"one\";");
        fixture.Exec("INSERT INTO TestTable (k, part, a, b) VALUES (1, \"one\", 10, 2);");
        fixture.Exec(std::string("ALTER TABLE TestTable ADD COLUMN g Int64 ") +
            (NotNull ? "NOT NULL " : "") + "GENERATED ALWAYS AS (COALESCE(a, 0) + b) STORED;");
        fixture.Check("SELECT k, part, g FROM TestTable ORDER BY k, part;", NotNull
            ? "[[1;#;3];[1;[\"one\"];12];[2;[\"two\"];24]]"
            : "[[1;#;[3]];[1;[\"one\"];[12]];[2;[\"two\"];[24]]]");
        fixture.RestartSchemeShard("/Root/TestTable");
        fixture.Exec("UPSERT INTO TestTable (k, part, b) VALUES (1, \"one\", 5);");
        fixture.Check("SELECT g FROM TestTable WHERE k = 1 AND part = \"one\";",
            NotNull ? "[[15]]" : "[[[15]]]");
    }

    Y_UNIT_TEST(AlterAddConstantToEmptyTable) {
        TTestFixture fixture("CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k));");
        fixture.Exec("ALTER TABLE TestTable ADD COLUMN g Int32 NOT NULL GENERATED ALWAYS AS (42) STORED;");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, g FROM TestTable;", "[[1;42]]");
    }

    Y_UNIT_TEST(AlterAddRejectsPostgreSQLType) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                payload PgText,
                PRIMARY KEY (k)
            );
        )", "", GeneratedColumnsPgAppConfig());

        fixture.Rejects("ALTER TABLE TestTable ADD COLUMN g PgText GENERATED ALWAYS AS (payload) STORED;",
            "PostgreSQL types are not supported for STORED GENERATED columns");
    }

    Y_UNIT_TEST(AlterAddParameterizedTypes) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, decimal_value Decimal(22, 9) NOT NULL, s String NOT NULL,
                PRIMARY KEY (k)
            );
        )", R"(
            INSERT INTO TestTable (k, decimal_value, s)
            VALUES (1, Decimal("12.34", 22, 9), "bytes");
        )");
        fixture.Exec("ALTER TABLE TestTable ADD COLUMN g_decimal Decimal(22, 9) NOT NULL GENERATED ALWAYS AS (decimal_value) STORED;");
        fixture.Exec("ALTER TABLE TestTable ADD COLUMN g_s String NOT NULL GENERATED ALWAYS AS (s) STORED;");
        fixture.Check("SELECT g_decimal, g_s FROM TestTable;",
            fixture.QueryYson("SELECT decimal_value, s FROM TestTable;"));
        fixture.Exec(R"(UPDATE TestTable SET decimal_value = Decimal("98.765", 22, 9), s = "updated" WHERE k = 1;)");
        fixture.Check("SELECT g_decimal, g_s FROM TestTable;",
            fixture.QueryYson("SELECT decimal_value, s FROM TestTable;"));
    }

    Y_UNIT_TEST(AddGeneratedStoredRequiresItsOwnFeatureFlag) {
        auto config = GeneratedColumnsAppConfig();
        config.MutableFeatureFlags()->SetEnableAddColumnGeneratedStored(false);
        TTestFixture fixture("CREATE TABLE Target(k Int32 NOT NULL,a Int32,PRIMARY KEY(k));", "", config);
        fixture.Exec("CREATE TABLE Existing(k Int32 NOT NULL,g Int32 GENERATED ALWAYS AS(k+1) STORED,PRIMARY KEY(k));");
        fixture.Rejects("ALTER TABLE Target ADD COLUMN g Int32 GENERATED ALWAYS AS(a+1) STORED;",
            "ADD GENERATED STORED is disabled");
        fixture.Exec("UPSERT INTO Existing(k) VALUES(1);");
        fixture.Check("SELECT k,g FROM Existing;", "[[1;[2]]]");
    }

    Y_UNIT_TEST(AlterBackfillJsonQueryMatchesGeneratedWrites) {
        TTestFixture fixture("CREATE TABLE Anchor(k Int32 NOT NULL, PRIMARY KEY(k));");
        const std::string generated =
            "g JsonDocument GENERATED ALWAYS AS (JSON_QUERY(j, 'strict $.a' NULL ON ERROR)) STORED";
        fixture.Exec("CREATE TABLE Reference(k Int32 NOT NULL,j JsonDocument," + generated + ",PRIMARY KEY(k));");
        fixture.Exec("CREATE TABLE Building(k Int32 NOT NULL,j JsonDocument,PRIMARY KEY(k));");
        for (const std::string table : {"Reference", "Building"}) {
            fixture.Exec("UPSERT INTO " + table + R"((k,j) VALUES
                (1,JsonDocument('{"a":{"x":7}}')),(2,NULL),(3,JsonDocument('{}'));
            )");
        }
        fixture.Exec("ALTER TABLE Building ADD COLUMN " + generated + ";");
        const auto check = [&](const std::string& table) {
            fixture.Check("SELECT k,JSON_VALUE(g, '$.x' RETURNING Int64) FROM " + table + " ORDER BY k;",
                "[[1;[7]];[2;#];[3;#];[4;[9]]]");
        };
        for (const std::string table : {"Reference", "Building"}) {
            fixture.Exec("UPSERT INTO " + table + R"((k,j) VALUES (4,JsonDocument('{"a":{"x":9}}'));)");
            check(table);
        }
    }

    Y_UNIT_TEST_TWIN(AlterAddRejectsInAcrossApis, TableApiDdl) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false));
        auto queryClient = kikimr.GetQueryClient();
        const auto execute = [&](const TString& sql) {
            auto result = queryClient.ExecuteQuery(sql, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };

        execute("CREATE TABLE Building(k Int32 NOT NULL, PRIMARY KEY(k));");
        execute("UPSERT INTO Building(k) VALUES(1),(2);");

        const auto checkRejected = [](const auto& result) {
            UNIT_ASSERT_C(!result.IsSuccess(), "ADD GENERATED accepted IN");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "IN is not supported in ADD GENERATED STORED expressions");
        };
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        for (const TStringBuf expression : {"k IN (2, 3, NULL)", "k NOT IN (2, 3)", "k > 0 AND k IN (2, 3)"}) {
            const TString sql = TStringBuilder() << "ALTER TABLE Building ADD COLUMN g Bool GENERATED ALWAYS AS (" << expression << ") STORED;";
            if (TableApiDdl) {
                checkRejected(tableSession.ExecuteSchemeQuery(sql).GetValueSync());
            } else {
                checkRejected(queryClient.ExecuteQuery(sql, TTxControl::NoTx()).GetValueSync());
            }
        }

        execute("ALTER TABLE Building ADD COLUMN g Bool GENERATED ALWAYS AS (k = 2) STORED;");
        const auto rows = execute("SELECT k,g FROM Building ORDER BY k;");
        CompareYson("[[1;[%false]];[2;[%true]]]", FormatResultSetYson(rows.GetResultSet(0)));
    }

    Y_UNIT_TEST(AlterAddPublishesAfterBothSourceShardsFinish) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig())
            .SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto execute = [&](const TString& query) {
            return ExecuteOnRuntime(kikimr, client, query);
        };
        execute(R"(
            CREATE TABLE Building(k Int32 NOT NULL, a Int32, PRIMARY KEY(k))
            WITH (PARTITION_AT_KEYS = (10));
        )");
        execute("UPSERT INTO Building(k,a) VALUES(1,7),(11,19);");
        const auto sender = runtime.AllocateEdgeActor();
        const auto shards = GetTableShards(&kikimr.GetTestServer(), sender, "/Root/Building");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2u);

        TActorId schemeShardActor;
        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> heldScan(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (!IsGeneratedScan(record)) {
                return false;
            }
            schemeShardActor = event->Sender;
            return record.GetTabletId() == shards.back();
        });
        THashMap<ui64, THashSet<ui64>> doneShards;
        auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() == schemeShardActor && record.GetStatus() == NKikimrIndexBuilder::DONE) {
                doneShards[record.GetId()].insert(record.GetTabletId());
            }
        });
        auto altered = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery("ALTER TABLE Building ADD COLUMN g Int32 GENERATED ALWAYS AS (a + 1) STORED;",
                TTxControl::NoTx()).GetValueSync();
        });
        runtime.WaitFor("first shard finished while second shard is held", [&] {
            return !heldScan.empty()
                && doneShards[heldScan.front()->Get()->Record.GetId()].contains(shards.front());
        }, TDuration::Seconds(30));
        const auto buildId = heldScan.front()->Get()->Record.GetId();
        UNIT_ASSERT(!doneShards[buildId].contains(shards.back()));
        UNIT_ASSERT(!altered.HasValue());
        CompareYson("[[[7];1];[[19];11]]",
            FormatResultSetYson(execute("SELECT * FROM Building ORDER BY k;").GetResultSet(0)));

        heldScan.Stop().Unblock();
        auto result = kikimr.RunCall([&] { return altered.GetValueSync(); });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(doneShards[buildId].contains(shards.back()));
        CompareYson("[[1;[7];[8]];[11;[19];[20]]]",
            FormatResultSetYson(execute("SELECT k,a,g FROM Building ORDER BY k;").GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(AlterAddRejectsAnsiLexerBeforeBuild, TableApi) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        const auto exec = [&](const TString& query) { return ExecuteOnRuntime(kikimr, client, query); };
        const auto scheme = [&](const TString& query) -> TStatus {
            if constexpr (TableApi) {
                return kikimr.RunCall([&] {
                    return kikimr.GetTableClient().CreateSession().GetValueSync().GetSession().ExecuteSchemeQuery(query).GetValueSync();
                });
            } else {
                return kikimr.RunCall([&] { return client.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync(); });
            }
        };
        exec("CREATE TABLE Target(k Int32 NOT NULL, payload String NOT NULL, PRIMARY KEY(k));");
        exec("UPSERT INTO Target(k,payload) VALUES(1,'HELLO'),(2,'THERE');");
        CompareYson(R"([["HELLO"];["THERE"]])",
            FormatResultSetYson(exec("--!ansi_lexer\nSELECT \"payload\" FROM Target ORDER BY k;").GetResultSet(0)));

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        size_t builds = 0;
        auto observeBuilds = runtime.AddObserver<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>([&](const auto&) { ++builds; });
        for (const TString& expression : {TString("\"payload\""), TString("String::AsciiToLower(\"payload\")")}) {
            const auto result = scheme(TStringBuilder() << "--!ansi_lexer\nALTER TABLE Target ADD COLUMN g String NOT NULL GENERATED ALWAYS AS ("
                << expression << ") STORED;");
            UNIT_ASSERT_C(!result.IsSuccess(), "ANSI quoted column was accepted with a different stored expression");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "ANSI lexer is not supported in ADD GENERATED STORED expressions");
            UNIT_ASSERT_VALUES_EQUAL(builds, 0u);
            CompareYson(R"([[1;"HELLO"];[2;"THERE"]])",
                FormatResultSetYson(exec("SELECT * FROM Target ORDER BY k;").GetResultSet(0)));
        }

        const auto added = scheme("ALTER TABLE Target ADD COLUMN g String NOT NULL GENERATED ALWAYS AS (String::AsciiToLower(`payload`)) STORED;");
        UNIT_ASSERT_C(added.IsSuccess(), added.GetIssues().ToString());
        UNIT_ASSERT(builds > 0);
        CompareYson(R"([[1;"HELLO";"hello"];[2;"THERE";"there"]])",
            FormatResultSetYson(exec("SELECT k,payload,g FROM Target ORDER BY k;").GetResultSet(0)));
        exec("UPSERT INTO Target(k,payload) VALUES(3,'LATER');");
        exec("UPDATE Target SET payload='CHANGED' WHERE k=1;");
        CompareYson(R"([[1;"CHANGED";"changed"];[2;"THERE";"there"];[3;"LATER";"later"]])",
            FormatResultSetYson(exec("SELECT k,payload,g FROM Target ORDER BY k;").GetResultSet(0)));
        const auto dropped = scheme("ALTER TABLE Target DROP COLUMN payload;");
        UNIT_ASSERT_C(!dropped.IsSuccess(), "A generated expression dependency was dropped");
        UNIT_ASSERT_STRING_CONTAINS(dropped.GetIssues().ToString(), "used by generated column");
    }

    Y_UNIT_TEST(AlterAddRejectsSystemColumnBeforeBuild) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        ExecuteOnRuntime(kikimr, client, "CREATE TABLE Building(k Int32 NOT NULL, PRIMARY KEY(k));");

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        size_t builds = 0;
        auto observeBuilds = runtime.AddObserver<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>([&](const auto&) { ++builds; });
        const auto result = ExecuteOnRuntime(kikimr, client, R"(
            PRAGMA kikimr.EnableSystemColumns = "true";
            ALTER TABLE Building ADD COLUMN g Uint64 GENERATED ALWAYS AS (_yql_partition_id) STORED;
        )", false);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "references an unknown column: _yql_partition_id");
        UNIT_ASSERT_VALUES_EQUAL(builds, 0u);
    }

    Y_UNIT_TEST(AlterAddUsesTableColumnWithSystemColumnsEnabled) {
        TTestFixture fixture("CREATE TABLE TestTable(k Int32 NOT NULL, a Int32, PRIMARY KEY(k));",
            "UPSERT INTO TestTable(k,a) VALUES(1,10);");
        fixture.Exec(R"(
            PRAGMA kikimr.EnableSystemColumns = "true";
            ALTER TABLE TestTable ADD COLUMN g Int32 GENERATED ALWAYS AS (a + 1) STORED;
        )");
        fixture.Check("SELECT k,g FROM TestTable;", "[[1;[11]]]");
    }

    Y_UNIT_TEST(AlterAddRejectsCurrentActorIdBeforeBuild) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        ExecuteOnRuntime(kikimr, client, "CREATE TABLE Building(k Int32 NOT NULL, PRIMARY KEY(k));");

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        size_t builds = 0;
        auto observeBuilds = runtime.AddObserver<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>([&](const auto&) { ++builds; });
        const auto result = ExecuteOnRuntime(kikimr, client,
            "ALTER TABLE Building ADD COLUMN g String NOT NULL GENERATED ALWAYS AS (Yql::CurrentActorId()) STORED;", false);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Yql::CurrentActorId is not supported in ADD GENERATED STORED expressions");
        UNIT_ASSERT_VALUES_EQUAL(builds, 0u);
    }

    Y_UNIT_TEST(AlterAddUsesNativeRuntimeUdfAndRejectsWasm) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));

        auto client = kikimr.GetQueryClient();
        const auto exec = [&](const TString& query) { return ExecuteOnRuntime(kikimr, client, query); };
        const TString column = "g String NOT NULL GENERATED ALWAYS AS (String::AsciiToLower(a)) STORED";
        exec("CREATE TABLE Reference(k Int32 NOT NULL, a String NOT NULL, " + column + ", PRIMARY KEY(k));");
        exec("CREATE TABLE Building(k Int32 NOT NULL, a String NOT NULL, PRIMARY KEY(k));");
        for (const TStringBuf table : {"Reference", "Building"}) {
            exec(TStringBuilder() << "UPSERT INTO " << table << "(k,a) VALUES(1,\"ABC\"),(2,\"XY\");");
        }

        exec("ALTER TABLE Building ADD COLUMN " + column + ";");
        for (const TStringBuf table : {"Reference", "Building"}) {
            exec(TStringBuilder() << "UPSERT INTO " << table << "(k,a) VALUES(3,\"Z\");");
            const auto result = exec(TStringBuilder() << "SELECT k,g FROM " << table << " ORDER BY k;");
            CompareYson("[[1;\"abc\"];[2;\"xy\"];[3;\"z\"]]", FormatResultSetYson(result.GetResultSet(0)));
        }

        exec("CREATE TABLE WasmTarget(k Int32 NOT NULL, a String NOT NULL, PRIMARY KEY(k));");
        auto& catalog = NUdfStore::NWasm::GetWasmModuleCatalog();
        auto artifact = std::make_shared<NUdfStore::NWasm::TWasmModuleArtifact>();
        artifact->ModuleName = "String";
        catalog.Register(artifact);
        Y_DEFER { catalog.Unregister("String"); };

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        size_t builds = 0;
        auto observeBuilds = runtime.AddObserver<NSchemeShard::TEvIndexBuilder::TEvCreateRequest>([&](const auto&) { ++builds; });
        const auto result = ExecuteOnRuntime(kikimr, client, "ALTER TABLE WasmTarget ADD COLUMN " + column + ";", false);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "WASM UDFs are not supported in ADD GENERATED STORED expressions");
        UNIT_ASSERT_VALUES_EQUAL(builds, 0u);
    }

    Y_UNIT_TEST(AlterAddMissingRuntimeUdfRollsBack) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto& appData = runtime.GetAppData();
        const auto* registry = appData.FunctionRegistry;
        const auto registryWithoutUdf = NMiniKQL::CreateFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());

        auto client = kikimr.GetQueryClient();
        const auto exec = [&](const TString& query) { return ExecuteOnRuntime(kikimr, client, query); };
        exec("CREATE TABLE Building(k Int32 NOT NULL, a String NOT NULL, PRIMARY KEY(k));");
        exec("UPSERT INTO Building(k,a) VALUES(1,\"ABC\"),(2,\"XY\");");
        const TString alter = R"(
            ALTER TABLE Building ADD COLUMN g String NOT NULL
                GENERATED ALWAYS AS (String::AsciiToLower(a)) STORED;
        )";

        {
            // KQP resolves the UDF before the shard receives the serialized program.
            bool scanStarted = false;
            auto observer = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
                if (IsGeneratedScan(event->Get()->Record)) {
                    scanStarted = true;
                    appData.FunctionRegistry = registryWithoutUdf.Get();
                }
            });
            Y_DEFER { appData.FunctionRegistry = registry; };

            const auto result = ExecuteOnRuntime(kikimr, client, alter, false);
            const auto issues = result.GetIssues().ToString();
            UNIT_ASSERT_C(scanStarted, issues);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, issues);
            UNIT_ASSERT_STRING_CONTAINS(issues, "Failed to prepare generated column program");
            UNIT_ASSERT_STRING_CONTAINS(issues, "Failed to find UDF function String.AsciiToLower");
        }

        const auto rows = exec("SELECT * FROM Building ORDER BY k;");
        CompareYson("[[\"ABC\";1];[\"XY\";2]]", FormatResultSetYson(rows.GetResultSet(0)));

        exec(alter);
        const auto rebuilt = exec("SELECT k,g FROM Building ORDER BY k;");
        CompareYson("[[1;\"abc\"];[2;\"xy\"]]", FormatResultSetYson(rebuilt.GetResultSet(0)));
    }

    Y_UNIT_TEST(AlterAddCompilerParity) {
        TTestFixture fixture("CREATE TABLE Anchor(k Int32 NOT NULL, PRIMARY KEY(k));");
        const std::string columns = R"(
            z Int64 NOT NULL, k Int32 NOT NULL, part String, a Int32,
            s String, amount Decimal(22, 9), stamp Timestamp,
            unused Int32,
        )";
        const TVector<TString> generated = {
            "g_wide Int64 GENERATED ALWAYS AS (COALESCE(a, -1) + z + k) STORED",
            "g_cast Int32 GENERATED ALWAYS AS (CAST(s AS Int32)) STORED",
            "g_text String GENERATED ALWAYS AS (COALESCE(part, \"key\") || \":\" || COALESCE(s, \"missing\")) STORED",
            "g_bool Bool GENERATED ALWAYS AS (a > 0) STORED",
            "g_decimal Decimal(22, 9) GENERATED ALWAYS AS (amount) STORED",
            "g_stamp Uint64 GENERATED ALWAYS AS (CAST(stamp AS Uint64)) STORED",
            "g_constant Uint32 NOT NULL GENERATED ALWAYS AS (42u) STORED",
            "g_digest Uint64 GENERATED ALWAYS AS (Digest::Crc64(COALESCE(s, \"\"))) STORED",
            "g_like Bool GENERATED ALWAYS AS (s LIKE \"%2%\") STORED",
        };
        const std::string generatedDDL = std::string(JoinSeq(",", generated)) + ",";
        fixture.Exec("CREATE TABLE Reference (" + columns + generatedDDL + "PRIMARY KEY(k, part));");
        fixture.Exec("CREATE TABLE Building (" + columns + "PRIMARY KEY(k, part));");
        const std::string values = R"((z,k,part,a,s,amount,stamp,unused) VALUES
            (100,1,"first",2,"12",Decimal("12.34",22,9),Timestamp("2025-01-02T03:04:05Z"),9),
            (-50,1,NULL,NULL,"bad",NULL,NULL,8),
            (200,2,"last",-3,NULL,Decimal("-98.765",22,9),Timestamp("2025-02-03T04:05:06Z"),7);
        )";
        for (const std::string table : {"Reference", "Building"}) {
            fixture.Exec("UPSERT INTO " + table + values);
        }
        for (const auto& column : generated) {
            fixture.Exec("ALTER TABLE Building ADD COLUMN " + std::string(column) + ";");
        }
        const std::string projection = "k,part,g_wide,g_cast,g_text,g_bool,g_decimal,g_stamp,g_constant,g_digest,g_like";
        const auto checkParity = [&] {
            fixture.Check("SELECT " + projection + " FROM Building ORDER BY k,part;",
                fixture.QueryYson("SELECT " + projection + " FROM Reference ORDER BY k,part;"));
        };
        checkParity();

        for (const std::string table : {"Reference", "Building"}) {
            fixture.Exec("UPDATE " + table + " SET s=\"42\",a=NULL WHERE k=1;");
            fixture.Exec("DELETE FROM " + table + " WHERE k=2;");
            fixture.Exec("INSERT INTO " + table + R"((k,z,part,s) VALUES(2,300,"new","7"),(3,400,NULL,NULL);)");
        }
        checkParity();
    }

    Y_UNIT_TEST_TWIN(AlterAddKeepsNewerWrites, RestartDataShard) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto execute = [&](const TString& query) {
            return ExecuteOnRuntime(kikimr, client, query);
        };
        execute(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, a Int32, other Int32 NOT NULL DEFAULT 7,
                PRIMARY KEY (k), INDEX idx_other GLOBAL ON (other)
            );
        )");
        execute("UPSERT INTO TestTable (k, a) VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (7, 7);");
        execute("REPLACE INTO TestTable (k, a) VALUES (1, 1);");
        execute("DELETE FROM TestTable WHERE k = 5;");
        execute("INSERT INTO TestTable (k, a) VALUES (5, 5);");
        // The same SQL will exercise a cached plan across schema installation.
        execute("UPDATE TestTable SET a = a + 1 WHERE k = 7;");
        WaitForCompaction(&kikimr.GetTestServer(), "/Root/TestTable");
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        auto altered = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery("ALTER TABLE TestTable ADD COLUMN g Int32 GENERATED ALWAYS AS (a * 10) STORED;",
                TTxControl::NoTx()).GetValueSync();
        });
        runtime.WaitFor("generated column upload", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        const auto before = execute("SELECT * FROM TestTable ORDER BY k;");
        UNIT_ASSERT_VALUES_EQUAL(before.GetResultSet(0).ColumnsCount(), 3u);
        execute("UPDATE TestTable SET a = 100 WHERE k = 1;");
        execute("UPDATE TestTable SET a = NULL WHERE k = 2;");
        execute("DELETE FROM TestTable WHERE k = 3 OR k = 4;");
        execute("INSERT INTO TestTable (k, a) VALUES (4, 40), (6, 60);");
        execute("UPDATE TestTable SET other = 9 WHERE k = 5;");
        execute("UPDATE TestTable SET a = a + 1 WHERE k = 7;");
        // Missing cells and explicit NULL must remain distinguishable on disk too.
        WaitForCompaction(&kikimr.GetTestServer(), "/Root/TestTable");
        if (RestartDataShard) {
            const auto sender = runtime.AllocateEdgeActor();
            const auto shards = GetTableShards(&kikimr.GetTestServer(), sender, "/Root/TestTable");
            UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
            RebootTablet(runtime, shards.front(), sender);
        }
        uploads.Stop().Unblock();
        const auto result = kikimr.RunCall([&] { return altered.GetValueSync(); });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto rows = execute("SELECT k, a, g FROM TestTable ORDER BY k;");
        CompareYson("[[1;[100];[1000]];[2;#;#];[4;[40];[400]];[5;[5];[50]];[6;[60];[600]];[7;[9];[90]]]",
            FormatResultSetYson(rows.GetResultSet(0)));
        CompareYson("[[1;7];[2;7];[4;7];[5;9];[6;7];[7;7]]",
            FormatResultSetYson(execute("SELECT k, other FROM TestTable VIEW idx_other ORDER BY k;").GetResultSet(0)));
        execute("ALTER TABLE TestTable ADD INDEX idx_g GLOBAL ON (g);");
        const auto indexRows = execute("SELECT k, g FROM TestTable VIEW idx_g ORDER BY k;");
        CompareYson("[[1;[1000]];[2;#];[4;[400]];[5;[50]];[6;[600]];[7;[90]]]", FormatResultSetYson(indexRows.GetResultSet(0)));
    }

    Y_UNIT_TEST(AlterAddEvaluationFailureRollsBack) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (k Int32 NOT NULL, s String, PRIMARY KEY (k));
        )", R"(UPSERT INTO TestTable (k, s) VALUES (1, "12"), (2, "bad"), (3, NULL);)");
        const std::string addFailingColumn = R"(
            ALTER TABLE TestTable ADD COLUMN g Int32 NOT NULL
                GENERATED ALWAYS AS (Unwrap(CAST(s AS Int32), "invalid generated value")) STORED;
        )";
        fixture.Rejects(addFailingColumn, "invalid generated value");
        fixture.Check("SELECT k FROM TestTable ORDER BY k;", "[[1];[2];[3]]");
        fixture.Exec("ALTER TABLE TestTable ADD COLUMN g Int32 GENERATED ALWAYS AS (CAST(s AS Int32)) STORED;");
        fixture.Check("SELECT k, g FROM TestTable ORDER BY k;", "[[1;[12]];[2;#];[3;#]]");
    }

    Y_UNIT_TEST(AlterAddLateEvaluationFailureRollsBackAfterReboot) {
        TKikimrRunner kikimr(TKikimrSettings(GeneratedColumnsAppConfig())
            .SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto exec = [&](const TString& query) {
            return ExecuteOnRuntime(kikimr, client, query);
        };
        exec("CREATE TABLE Anchor(k Int32 NOT NULL,PRIMARY KEY(k));");
        exec("CREATE TABLE TestTable(k Int32 NOT NULL,s String,a Int32,PRIMARY KEY(k));");
        exec("ALTER TABLE TestTable ADD INDEX idx_a GLOBAL ON(a);");
        exec(R"(UPSERT INTO Anchor(k) VALUES(1);
            UPSERT INTO TestTable(k,s) VALUES(1,"12"),(2,"22"),(3,"32"),(4,"42"),(5,"bad"),(6,NULL);)");

        const auto beginSnapshot = [&] {
            auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            const auto first = kikimr.RunCall([&] {
                return session.ExecuteQuery("SELECT k FROM Anchor;",
                    TTxControl::BeginTx(TTxSettings::SnapshotRO())).GetValueSync();
            });
            UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
            UNIT_ASSERT(first.GetTransaction());
            return std::pair{session, *first.GetTransaction()};
        };
        auto snapshotBeforeWrites = beginSnapshot();

        exec("UPDATE TestTable SET a=k*10 WHERE k IN (1,2);");
        auto snapshotsDuringBuild = std::pair{beginSnapshot(), beginSnapshot()};
        auto snapshotsAfterRollback = std::pair{beginSnapshot(), beginSnapshot()};
        auto snapshotsAfterReboot = std::pair{beginSnapshot(), beginSnapshot()};
        exec("UPDATE TestTable SET a=a+20 WHERE k IN (1,2);");

        const auto readSnapshot = [&](auto& snapshot, const std::string& query) {
            auto& [session, tx] = snapshot;
            const auto result = kikimr.RunCall([&] {
                return session.ExecuteQuery(query, TTxControl::Tx(tx).CommitTx()).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
            return FormatResultSetYson(result.GetResultSet(0));
        };
        const auto checkOldReads = [&](auto& snapshots) {
            auto& [baseSnapshot, indexSnapshot] = snapshots;
            const TString expected = "[[1;[10]];[2;[20]]]";
            CompareYson(expected, readSnapshot(baseSnapshot, "SELECT k,a FROM TestTable WHERE k IN (1,2) ORDER BY k;"));
            CompareYson(expected, readSnapshot(indexSnapshot, "SELECT k,a FROM TestTable VIEW idx_a WHERE a<25 ORDER BY k;"));
        };

        ui64 buildId = 0;
        ui64 shardId = 0;
        TActorId shardActor;
        auto scans = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&](const auto& event) {
            auto& record = event->Get()->Record;
            if (IsGeneratedScan(record)) {
                // Flush an upload after the first two evaluated rows.
                record.MutableScanSettings()->SetMaxBatchRows(1);
                buildId = record.GetId();
                shardId = record.GetTabletId();
                shardActor = event->GetRecipientRewrite();
            }
        });
        TVector<i32> acknowledgedKeys;
        bool failedAfterAcknowledgement = false;
        auto progress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetId() != buildId || event->GetRecipientRewrite() != shardActor) {
                return;
            }
            if (record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS) {
                acknowledgedKeys.push_back(ReadInt32Key(record.GetLastKeyAck()));
            } else if (record.GetStatus() == NKikimrIndexBuilder::BUILD_ERROR) {
                UNIT_ASSERT_C(!acknowledgedKeys.empty(), "Evaluation failed before any acknowledged upload");
                failedAfterAcknowledgement = true;
            }
        });
        TBlockEvents<TEvDataShard::TEvUploadRowsRequest> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        auto altered = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery(R"(ALTER TABLE TestTable ADD COLUMN g Int32 NOT NULL
                GENERATED ALWAYS AS(Unwrap(CAST(s AS Int32),"late generated value")) STORED;)",
                TTxControl::NoTx()).GetValueSync();
        });
        runtime.WaitFor("first valid backfill batch", [&] { return !uploads.empty(); }, TDuration::Seconds(30));
        checkOldReads(snapshotsDuringBuild);
        UNIT_ASSERT(acknowledgedKeys.empty());
        UNIT_ASSERT(!failedAfterAcknowledgement);
        const auto& first = uploads.front()->Get()->Record;
        UNIT_ASSERT_GT(first.RowsSize(), 0);
        UNIT_ASSERT_LE(first.RowsSize(), 2);
        for (const auto& row : first.GetRows()) {
            const i32 key = ReadInt32Key(row.GetKeyColumns());
            UNIT_ASSERT_LE(key, 2);
            UNIT_ASSERT_VALUES_EQUAL(TSerializedCellVec(row.GetValueColumns()).GetCells().at(0).AsValue<i32>(), key * 10 + 2);
        }

        uploads.Stop().Unblock();
        runtime.WaitFor("late evaluation failure after an acknowledged upload", [&] {
            return failedAfterAcknowledgement;
        }, TDuration::Seconds(30));
        const auto rejected = kikimr.RunCall([&] { return altered.GetValueSync(); });
        UNIT_ASSERT(!rejected.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "late generated value");
        UNIT_ASSERT(!acknowledgedKeys.empty());
        UNIT_ASSERT_LE(acknowledgedKeys.front(), 2);
        scans.Remove();
        progress.Remove();

        const auto checkCleanup = [&] {
            const auto described = kikimr.RunCall([&] { return kikimr.GetTestClient().Ls("/Root/TestTable"); });
            for (const auto& column : described->Record.GetPathDescription().GetTable().GetColumns()) {
                UNIT_ASSERT_VALUES_UNEQUAL(column.GetName(), "g");
                UNIT_ASSERT(!column.GetIsBuildInProgress());
                UNIT_ASSERT_VALUES_EQUAL(column.GetBuildIndexId(), 0u);
            }
            const auto result = exec("SELECT * FROM TestTable ORDER BY k;");
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).ColumnsCount(), 3u);
            CompareYson(R"([[1;["12"]];[2;["22"]];[3;["32"]];[4;["42"]];[5;["bad"]];[6;#]])",
                FormatResultSetYson(exec("SELECT k,s FROM TestTable ORDER BY k;").GetResultSet(0)));
        };
        checkCleanup();
        checkOldReads(snapshotsAfterRollback);

        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, Tests::SchemeRoot, sender);
        RebootTablet(runtime, shardId, sender);
        checkCleanup();
        checkOldReads(snapshotsAfterReboot);
        CompareYson("[[1];[2];[3];[4];[5];[6]]", readSnapshot(snapshotBeforeWrites, "SELECT k FROM TestTable ORDER BY k;"));

        exec(R"(UPDATE TestTable SET s="50" WHERE k=5; INSERT INTO TestTable(k,s) VALUES(7,"70");)");
        exec(R"(ALTER TABLE TestTable ADD COLUMN g Int32 NOT NULL
            GENERATED ALWAYS AS(COALESCE(CAST(s AS Int32),0)+1000) STORED;)");
        CompareYson("[[1;1012];[2;1022];[3;1032];[4;1042];[5;1050];[6;1000];[7;1070]]",
            FormatResultSetYson(exec("SELECT k,g FROM TestTable ORDER BY k;").GetResultSet(0)));
    }

    Y_UNIT_TEST(AlterAddRejectsMixedAndMultipleColumns) {
        TTestFixture fixture(MultiGeneratedBaseTableDDL);
        for (const auto* changes : {
            "ADD COLUMN g Int32 GENERATED ALWAYS AS (a + 1) STORED, ADD COLUMN plain Int32",
            "ADD COLUMN g Int32 GENERATED ALWAYS AS (a + 1) STORED, DROP COLUMN d",
            "ADD COLUMN g Int32 GENERATED ALWAYS AS (a + 1) STORED, ADD COLUMN h Int32 GENERATED ALWAYS AS (b + 1) STORED"
        }) {
            fixture.Rejects(std::string("ALTER TABLE TestTable ") + changes + ";", "cannot be combined");
        }
        fixture.Rejects("ALTER TABLE TestTable ADD COLUMN g Int32 GENERATED ALWAYS AS (g + 1) STORED;", "can not reference itself");
        fixture.Rejects("ALTER TABLE TestTable ADD COLUMN g Int32 GENERATED ALWAYS AS (missing + 1) STORED;", "unknown column");
        fixture.Exec("ALTER TABLE TestTable ADD COLUMN g Int32 GENERATED ALWAYS AS (a + 1) STORED;");
        fixture.Rejects("ALTER TABLE TestTable ADD COLUMN h Int32 GENERATED ALWAYS AS (g + 1) STORED;", "references another generated column");
    }

    Y_UNIT_TEST(Basic) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32 NOT NULL,
                v Int32 GENERATED ALWAYS AS (k * 2 + v2 + COALESCE(v1, 1)) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec("UPSERT INTO TestTable (k, v2) VALUES (1, 1);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[4]]]");

        fixture.Exec("UPSERT INTO TestTable (k, v2) VALUES (1, 2);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[5]]]");

        fixture.Exec("UPSERT INTO TestTable (k, v2, v1) VALUES (1, 3, 3);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[8]]]");

        fixture.Exec("UPSERT INTO TestTable (k, v2) VALUES (1, 5);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[10]]]");
    }

    Y_UNIT_TEST(WithIndex) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32 NOT NULL,
                v Int32 GENERATED ALWAYS AS (k * 2 + v2 + COALESCE(v1, 1)) STORED,
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL ON (v)
            );
        )");

        fixture.Exec("UPSERT INTO TestTable (k, v2) VALUES (1, 1);");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v = 4;", "[[1;[4]]]");

        fixture.Exec("UPSERT INTO TestTable (k, v2, v1) VALUES (1, 1, 3);");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v = 4;", "[]");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v = 6;", "[[1;[6]]]");

        fixture.Exec("UPSERT INTO TestTable (k, v2) VALUES (1, 5);");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v = 10;", "[[1;[10]]]");
    }

    Y_UNIT_TEST(DependsOnDefault) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                c Int32 NOT NULL DEFAULT 7,
                g Int32 GENERATED ALWAYS AS (k + c) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec("UPSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, c, g FROM TestTable ORDER BY k;", "[[1;7;[8]]]");
    }

    Y_UNIT_TEST(Insert) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32 NOT NULL,
                v Int32 GENERATED ALWAYS AS (k * 2 + v2 + COALESCE(v1, 1)) STORED,
                PRIMARY KEY (k)
            );
        )");

        // Omit v1: new row stores v1 = NULL. v = 1*2 + 1 + COALESCE(NULL, 1) = 4
        fixture.Exec("INSERT INTO TestTable (k, v2) VALUES (1, 1);");

        // Supply every dependency. v = 2*2 + 3 + COALESCE(5, 1) = 12
        fixture.Exec("INSERT INTO TestTable (k, v2, v1) VALUES (2, 3, 5);");

        fixture.Check("SELECT k, v1, v FROM TestTable ORDER BY k;", "[[1;#;[4]];[2;[5];[12]]]");
    }

    Y_UNIT_TEST(Replace) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32 NOT NULL,
                v Int32 GENERATED ALWAYS AS (k * 2 + v2 + COALESCE(v1, 1)) STORED,
                PRIMARY KEY (k)
            );
        )");

        // Seed a row with a non-null v1. v = 1*2 + 1 + COALESCE(5, 1) = 8
        fixture.Exec("INSERT INTO TestTable (k, v2, v1) VALUES (1, 1, 5);");

        // REPLACE the existing row omitting v1: v1 is reset to NULL. v = 1*2 + 3 + COALESCE(NULL, 1) = 6
        fixture.Exec("REPLACE INTO TestTable (k, v2) VALUES (1, 3);");

        // REPLACE inserting a new row: v1 = NULL. v = 2*2 + 1 + COALESCE(NULL, 1) = 6
        fixture.Exec("REPLACE INTO TestTable (k, v2) VALUES (2, 1);");

        fixture.Check("SELECT k, v1, v FROM TestTable ORDER BY k;", "[[1;#;[6]];[2;#;[6]]]");
    }

    Y_UNIT_TEST(Returning) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32 NOT NULL,
                v Int32 GENERATED ALWAYS AS (k * 2 + v2 + COALESCE(v1, 1)) STORED,
                PRIMARY KEY (k)
            );
        )");

        // UPSERT a new row (v1 read back as NULL). v = 1*2 + 1 + COALESCE(NULL, 1) = 4
        fixture.CheckReturning("UPSERT INTO TestTable (k, v2) VALUES (1, 1) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 1;", "[[1;[4]]]");

        // UPSERT the existing row supplying v1. v = 1*2 + 3 + COALESCE(5, 1) = 10
        fixture.CheckReturning("UPSERT INTO TestTable (k, v2, v1) VALUES (1, 3, 5) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 1;", "[[1;[10]]]");

        // UPSERT the existing row omitting v1 (== 5): it is read back, not treated as NULL
        // v = 1*2 + 4 + COALESCE(5, 1) = 11
        fixture.CheckReturning("UPSERT INTO TestTable (k, v2) VALUES (1, 4) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 1;", "[[1;[11]]]");

        // INSERT a new row (v1 = NULL). v = 2*2 + 3 + COALESCE(NULL, 1) = 8
        fixture.CheckReturning("INSERT INTO TestTable (k, v2) VALUES (2, 3) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 2;", "[[2;[8]]]");

        // REPLACE a new row (v1 = NULL). v = 3*2 + 1 + COALESCE(NULL, 1) = 8
        fixture.CheckReturning("REPLACE INTO TestTable (k, v2) VALUES (3, 1) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 3;", "[[3;[8]]]");
    }

    Y_UNIT_TEST(ReturningWithIndex) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32 NOT NULL,
                v Int32 GENERATED ALWAYS AS (k * 2 + v2 + COALESCE(v1, 1)) STORED,
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL ON (v)
            );
        )");

        auto viaIndex = [&](const std::string& value, const TString& expected) {
            fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v = " + value + " ORDER BY k;", expected);
        };

        // UPSERT supplying v1. v = 1*2 + 1 + COALESCE(3, 1) = 6
        fixture.CheckReturning("UPSERT INTO TestTable (k, v2, v1) VALUES (1, 1, 3) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 1;", "[[1;[6]]]");
        viaIndex("6", "[[1;[6]]]");

        // Partial UPSERT omitting v1 (== 3): read back, index updated. v = 1*2 + 5 + COALESCE(3, 1) = 10
        fixture.CheckReturning("UPSERT INTO TestTable (k, v2) VALUES (1, 5) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 1;", "[[1;[10]]]");
        viaIndex("6", "[]");
        viaIndex("10", "[[1;[10]]]");

        // INSERT (v1 = NULL). v = 2*2 + 3 + COALESCE(NULL, 1) = 8
        fixture.CheckReturning("INSERT INTO TestTable (k, v2) VALUES (2, 3) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 2;", "[[2;[8]]]");

        // REPLACE (v1 = NULL). v = 3*2 + 1 + COALESCE(NULL, 1) = 8
        fixture.CheckReturning("REPLACE INTO TestTable (k, v2) VALUES (3, 1) RETURNING k, v;",
            "SELECT k, v FROM TestTable WHERE k = 3;", "[[3;[8]]]");

        // Both k=2 and k=3 land on v == 8 in the index
        viaIndex("8", "[[2;[8]];[3;[8]]]");
    }

    Y_UNIT_TEST(SerialDependencyAllowedOnlyForVirtual) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (d * 10) VIRTUAL,
                d Serial,
                PRIMARY KEY (k)
            );
        )");

        fixture.Rejects(R"(
            CREATE TABLE StoredTable (
                k Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (d * 10) STORED,
                d Serial,
                PRIMARY KEY (k)
            );
        )", "STORED generated column 'g' cannot depend on Serial column 'd'");

        fixture.Rejects("ALTER TABLE TestTable ADD COLUMN s Int32 NOT NULL GENERATED ALWAYS AS(d * 10) STORED;",
            "STORED generated column 's' cannot depend on Serial column 'd'");
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT d, g FROM TestTable;", "[[1;10]]");
    }

    Y_UNIT_TEST(DescribeGeneratedTableWithSetVal) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto querySession = kikimr.GetQueryClient().GetSession().ExtractValueSync().GetSession();
        auto create = querySession.ExecuteQuery(R"(
            CREATE TABLE TestTable (
                id Serial,
                stored Int32 GENERATED ALWAYS AS (1) STORED,
                virtual Int32 GENERATED ALWAYS AS (id + 2) VIRTUAL,
                PRIMARY KEY (id)
            );
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto tableSession = kikimr.GetTableClient().CreateSession().ExtractValueSync().GetSession();
        auto describe = tableSession.DescribeTable("/Root/TestTable",
            NYdb::NTable::TDescribeTableSettings().WithSetVal(true)).ExtractValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetTableColumns().size(), 3);

        bool hasSerial = false;
        for (const auto& column : describe.GetTableDescription().GetTableColumns()) {
            if (column.Name == "id") {
                UNIT_ASSERT(column.SequenceDescription.has_value());
                UNIT_ASSERT_VALUES_EQUAL(column.SequenceDescription->Name, "_serial_column_id");
                UNIT_ASSERT(column.SequenceDescription->StartValue.has_value());
                UNIT_ASSERT_VALUES_EQUAL(*column.SequenceDescription->StartValue, 1);
                hasSerial = true;
                break;
            }
        }
        UNIT_ASSERT(hasSerial);

        auto dumpDescribe = tableSession.DescribeTable("/Root/TestTable",
            NYdb::NTable::TDescribeTableSettings().WithSetVal(true).RequestType("dump")).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(dumpDescribe.GetStatus(), EStatus::UNSUPPORTED, dumpDescribe.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(dumpDescribe.GetIssues().ToString(), "/Root/TestTable");
        UNIT_ASSERT_STRING_CONTAINS(dumpDescribe.GetIssues().ToString(),
            "exporting tables with generated columns is not supported");
    }

    Y_UNIT_TEST(NotNull) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(v1, 0) + v2) STORED,
                PRIMARY KEY (k)
            );
        )");

        // Inline path: every dependency supplied. g = COALESCE(5, 0) + 1 = 6
        fixture.Exec("UPSERT INTO TestTable (k, v1, v2) VALUES (1, 5, 1);");

        // Stream-lookup path: partial UPSERT omitting v1 (== 5), which is read back. g = 5 + 3 = 8
        fixture.Exec("UPSERT INTO TestTable (k, v2) VALUES (1, 3);");

        // INSERT omitting the nullable v1: it is stored as NULL, and COALESCE keeps g non-NULL
        // g = COALESCE(NULL, 0) + 3 = 3.
        fixture.Exec("INSERT INTO TestTable (k, v2) VALUES (2, 3);");

        // g is NOT NULL, so it comes back non-optional
        fixture.Check("SELECT k, g FROM TestTable ORDER BY k;", "[[1;8];[2;3]]");
    }

    Y_UNIT_TEST(NotNullWithIndex) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(v1, 0) + v2) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL ON (g)
            );
        )");

        // g = COALESCE(3, 0) + 1 = 4
        fixture.Exec("UPSERT INTO TestTable (k, v1, v2) VALUES (1, 3, 1);");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 4;", "[[1;4]]");

        // Partial UPSERT omitting v1 (== 3): read back, index updated. g = 3 + 5 = 8
        fixture.Exec("UPSERT INTO TestTable (k, v2) VALUES (1, 5);");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 4;", "[]");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 8;", "[[1;8]]");
    }

    Y_UNIT_TEST(NotNullPartialUpsertUntouchedColumn) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v2 Int32,
                v3 Int32,
                g1 Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(v1, 0) + COALESCE(v2, 0)) STORED,
                g2 Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(v3, 0) + COALESCE(v2, 0)) STORED,
                PRIMARY KEY (k)
            );
        )");

        // Insert a new row touching only g1's dependency
        fixture.Exec("UPSERT INTO TestTable (k, v1) VALUES (1, 10);");
        fixture.Check("SELECT k, g1, g2 FROM TestTable ORDER BY k;", "[[1;10;0]]");

        // Partial UPSERT touching only g2's dependency (v3) on the existing row
        fixture.Exec("UPSERT INTO TestTable (k, v3) VALUES (1, 5);");
        fixture.Check("SELECT k, g1, g2 FROM TestTable ORDER BY k;", "[[1;10;5]]");
    }

    Y_UNIT_TEST(NotNullUpdateOnPartial) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                c Int32,
                note Int32,
                g1 Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED,
                g2 Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(c, 0) * 10) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TestTable (k, a, b, c, note) VALUES (1, 1, 2, 3, 100);");

        // Seed: g1 = 1 + 2 = 3, g2 = 3 * 10 = 30
        fixture.Check("SELECT k, g1, g2 FROM TestTable ORDER BY k;", "[[1;3;30]]");

        // UPDATE ON touching no generated dependency (only note). Both generated columns keep
        // their stored value; the row is still updated
        fixture.Exec("UPDATE TestTable ON (k, note) VALUES (1, 999);");
        fixture.Check("SELECT k, note, g1, g2 FROM TestTable ORDER BY k;", "[[1;[999];3;30]]");

        // UPDATE ON touching a dependency of g1 only (a). g1 is recomputed from the new a and the
        // looked-up b; g2 is untouched and keeps its value
        // g1 = 5 + 2 = 7, g2 = 30
        fixture.Exec("UPDATE TestTable ON (k, a) VALUES (1, 5);");
        fixture.Check("SELECT k, g1, g2 FROM TestTable ORDER BY k;", "[[1;7;30]]");

        // UPDATE ON never inserts: a non-existent key is a no-op
        fixture.Exec("UPDATE TestTable ON (k, note) VALUES (42, 1);");
        fixture.Check("SELECT k, g1, g2 FROM TestTable ORDER BY k;", "[[1;7;30]]");
    }

    Y_UNIT_TEST(NotNullUpdateOnLookedUpDependency) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Uint32 NOT NULL,
                a Uint32 NOT NULL,
                b Uint32 NOT NULL,
                s Uint32 NOT NULL GENERATED ALWAYS AS (a + b) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TestTable (k, a, b) VALUES (1u, 1u, 2u);");

        // Seed: s = 1 + 2 = 3
        fixture.Check("SELECT k, s FROM TestTable ORDER BY k;", "[[1u;3u]]");

        // UPDATE ... SET recomputes s from the new a and the stored b
        fixture.Exec("UPDATE TestTable SET a = 5u WHERE k = 1u;");
        fixture.Check("SELECT k, a, b, s FROM TestTable ORDER BY k;", "[[1u;5u;2u;7u]]");

        // UPDATE ... ON supplying only a: b is read back from the table. Since UPDATE ON never
        // inserts, the looked-up row is always present, so s stays NOT NULL
        fixture.Exec("UPDATE TestTable ON (SELECT 8u AS a, 1u AS k);");
        fixture.Check("SELECT k, a, b, s FROM TestTable ORDER BY k;", "[[1u;8u;2u;10u]]");

        // Listing every dependency keeps working (no read-back at all)
        fixture.Exec("UPDATE TestTable ON (SELECT 1u AS k, 3u AS a, 4u AS b);");
        fixture.Check("SELECT k, a, b, s FROM TestTable ORDER BY k;", "[[1u;3u;4u;7u]]");

        // A non-existent key is still a no-op
        fixture.Exec("UPDATE TestTable ON (SELECT 42u AS k, 1u AS a);");
        fixture.Check("SELECT k, a, b, s FROM TestTable ORDER BY k;", "[[1u;3u;4u;7u]]");
    }

    Y_UNIT_TEST(NotNullUpdateOnLookedUpDependencyWithIndex) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Uint32 NOT NULL,
                a Uint32 NOT NULL,
                b Uint32 NOT NULL,
                s Uint32 NOT NULL GENERATED ALWAYS AS (a + b) STORED,
                PRIMARY KEY (k),
                INDEX idx_s GLOBAL ON (s)
            );
        )", "UPSERT INTO TestTable (k, a, b) VALUES (1u, 1u, 2u);");

        // Seed: s = 1 + 2 = 3
        fixture.Check("SELECT k, s FROM TestTable VIEW idx_s WHERE s = 3u;", "[[1u;3u]]");

        // Only a is supplied, b is read back from the table: s = 8 + 2 = 10, and the index follows
        fixture.Exec("UPDATE TestTable ON (SELECT 8u AS a, 1u AS k);");
        fixture.Check("SELECT k, a, b, s FROM TestTable ORDER BY k;", "[[1u;8u;2u;10u]]");
        fixture.Check("SELECT k, s FROM TestTable VIEW idx_s WHERE s = 3u;", "[]");
        fixture.Check("SELECT k, s FROM TestTable VIEW idx_s WHERE s = 10u;", "[[1u;10u]]");
    }

    Y_UNIT_TEST(NotNullUpsertPartial) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                c Int32,
                note Int32,
                g1 Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED,
                g2 Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(c, 0) * 10) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TestTable (k, a, b, c, note) VALUES (1, 1, 2, 3, 100);");

        // Seed: g1 = 1 + 2 = 3, g2 = 3 * 10 = 30
        fixture.Check("SELECT k, g1, g2 FROM TestTable ORDER BY k;", "[[1;3;30]]");

        // UPDATE existing row touching no generated dependency (only note). Both generated
        // columns are recomputed from looked-up deps and stay the same
        fixture.Exec("UPSERT INTO TestTable (k, note) VALUES (1, 777);");
        fixture.Check("SELECT k, note, g1, g2 FROM TestTable ORDER BY k;", "[[1;[777];3;30]]");

        // UPDATE existing row touching a dependency of g1 only (a). g1 recomputed from new a and
        // looked-up b; g2 recomputed from looked-up c and stays the same
        // g1 = 10 + 2 = 12, g2 = 30
        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 10);");
        fixture.Check("SELECT k, g1, g2 FROM TestTable ORDER BY k;", "[[1;12;30]]");

        // INSERT a new row touching no generated dependency (only note). Missing deps default to
        // NULL; both NOT NULL generated columns are computed from defaults
        // g1 = 0 + 0 = 0, g2 = 0 * 10 = 0
        fixture.Exec("UPSERT INTO TestTable (k, note) VALUES (2, 5);");

        // INSERT a new row touching a dependency of g1 only (a)
        // g1 = 7 + 0 = 7, g2 = 0
        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (3, 7);");

        fixture.Check("SELECT k, g1, g2 FROM TestTable ORDER BY k;", "[[1;12;30];[2;0;0];[3;7;0]]");
    }

    Y_UNIT_TEST(ShowCreateTable) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        {
            const std::string query = R"(
                CREATE TABLE `/Root/ShowCreateGenerated` (
                    k Int32 NOT NULL,
                    st Int32 GENERATED ALWAYS AS (k * 2) STORED,
                    vt Int32 GENERATED ALWAYS AS (k + 1) VIRTUAL,
                    nn Int32 NOT NULL GENERATED ALWAYS AS (k + 5) STORED,
                    PRIMARY KEY (k)
                );
            )";
            auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        const std::string ddl = GetShowCreateTable(session, "/Root/ShowCreateGenerated");

        UNIT_ASSERT_STRING_CONTAINS_C(ddl, "GENERATED ALWAYS AS (k * 2) STORED", ddl.c_str());
        UNIT_ASSERT_STRING_CONTAINS_C(ddl, "GENERATED ALWAYS AS (k + 1) VIRTUAL", ddl.c_str());
        UNIT_ASSERT_STRING_CONTAINS_C(ddl, "NOT NULL GENERATED ALWAYS AS (k + 5) STORED", ddl.c_str());
    }

    Y_UNIT_TEST(ShowCreateTableReplay) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        {
            const std::string query = R"(
                PRAGMA classic_division = "0";

                CREATE TABLE `/Root/Origin` (
                    k Int32 NOT NULL,
                    v1 Int32,
                    st Int32 GENERATED ALWAYS AS (k * 2 + COALESCE(v1, 1)) STORED,
                    vt Int32 GENERATED ALWAYS AS (k + 1) VIRTUAL,
                    PRIMARY KEY (k)
                );
            )";
            auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto generatedOf = [&](const TString& column) {
            auto describe = kikimr.GetTestClient().Ls("/Root/Origin");
            const auto& table = describe->Record.GetPathDescription().GetTable();
            for (const auto& col : table.GetColumns()) {
                if (col.GetName() == column) {
                    UNIT_ASSERT_C(col.HasDefaultFromExpression(), "column " << column << " has no generated definition");
                    return col.GetDefaultFromExpression();
                }
            }
            UNIT_FAIL("column " << column << " not found");
            return NKikimrSchemeOp::TDefaultExpressionColumnDescription();
        };

        const auto originSt = generatedOf("st");
        const auto originVt = generatedOf("vt");

        const std::string ddl = GetShowCreateTable(session, "/Root/Origin");
        UNIT_ASSERT_C(ddl.find("CREATE TABLE") == 0, ddl.c_str());
        UNIT_ASSERT_C(ddl.find("PRAGMA") == std::string::npos, ddl.c_str());

        // Replay the printed statement over the dropped original: it must recreate it as it was.
        {
            auto result = session.ExecuteQuery("DROP TABLE `/Root/Origin`;", TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto result = session.ExecuteQuery(ddl, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), "replaying the printed statement failed: " << result.GetIssues().ToString() << "\nstatement:\n"
                                                                                         << ddl.c_str());
        }

        const auto replayedSt = generatedOf("st");
        UNIT_ASSERT_VALUES_EQUAL(replayedSt.GetStored(), true);
        UNIT_ASSERT_VALUES_EQUAL(replayedSt.GetStored(), originSt.GetStored());
        UNIT_ASSERT_VALUES_EQUAL(replayedSt.GetExprText(), originSt.GetExprText());
        UNIT_ASSERT_VALUES_EQUAL(replayedSt.DependencyColumnNamesSize(), originSt.DependencyColumnNamesSize());

        const auto replayedVt = generatedOf("vt");
        UNIT_ASSERT_VALUES_EQUAL(replayedVt.GetStored(), false);
        UNIT_ASSERT_VALUES_EQUAL(replayedVt.GetStored(), originVt.GetStored());
        UNIT_ASSERT_VALUES_EQUAL(replayedVt.GetExprText(), originVt.GetExprText());
        UNIT_ASSERT_VALUES_EQUAL(replayedVt.DependencyColumnNamesSize(), originVt.DependencyColumnNamesSize());
    }

    Y_UNIT_TEST(AlterRejected) {
        CheckGeneratedColumnAlterRejections("STORED");
    }

    Y_UNIT_TEST(FeatureFlagDisabled) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableGeneratedStored(false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        {
            auto result = session
                              .ExecuteQuery(R"(
                CREATE TABLE TStored (
                    k Int32 NOT NULL,
                    v Int32 GENERATED ALWAYS AS (k + 1) STORED,
                    PRIMARY KEY (k)
                );
            )",
                                  TTxControl::NoTx())
                              .GetValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), "STORED generated column must be rejected when the flag is off");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "STORED GENERATED columns are disabled");
        }

        {
            auto result = session
                              .ExecuteQuery(R"(
                CREATE TABLE TVirtual (
                    k Int32 NOT NULL,
                    v Int32 GENERATED ALWAYS AS (k + 1) VIRTUAL,
                    PRIMARY KEY (k)
                );
            )",
                                  TTxControl::NoTx())
                              .GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(IndexStreamWriteDisabled) {
        auto appConfig = GeneratedColumnsAppConfig(
            /* enableIndexStreamWrite */ false);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));

        auto db = kikimr.GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();

        auto result = session.ExecuteQuery(R"(
            CREATE TABLE TGenerated (
                k Int32 NOT NULL,
                v Int32 GENERATED ALWAYS AS (k + 1) STORED,
                PRIMARY KEY (k)
            );
        )", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(),
            "STORED generated column must be rejected when index stream writes are disabled");
        UNIT_ASSERT_STRING_CONTAINS(
            result.GetIssues().ToString(),
            "STORED GENERATED columns require EnableIndexStreamWrite");
    }

    Y_UNIT_TEST_TWIN(NonDeterministicExpressionsRejected, Stored) {
        const std::pair<const char*, const char*> expressions[] = {
            {"CAST(YQL::RandomNumber() AS Int32)", "RandomNumber"},
            {"k + CAST(RandomNumber(k) AS Int32)", "RandomNumber"},
            {"IF(k IN AsList(CAST(RandomNumber(k) AS Int32)), 1, 0)", "RandomNumber"},
            {"CAST(Random(k, a) * 100 AS Int32)", "Random"},
            {"IF(RandomUuid(k) IS NULL, 0, 1)", "RandomUuid"},
            {"IF(FALSE, CAST(RandomNumber(k) AS Int32), k)", "RandomNumber"},

            {"IF(CurrentUtcDate() IS NULL, 0, 1)", "CurrentUtcDate"},
            {"IF(CurrentUtcDatetime(k) IS NULL, 0, 1)", "CurrentUtcDatetime"},
            {"IF(CurrentUtcTimestamp() IS NULL, 0, 1)", "CurrentUtcTimestamp"},
            {"IF(CurrentTzDate('UTC') IS NULL, 0, 1)", "CurrentTzDate"},
            {"IF(CurrentTzDatetime('UTC') IS NULL, 0, 1)", "CurrentTzDatetime"},
            {"IF(CurrentTzTimestamp('UTC', k) IS NULL, 0, 1)", "CurrentTzTimestamp"},

            {"CAST(ListLength(ListSample(AsList(k, a), 0.5)) AS Int32)", "ListSample"},
            {"CAST(ListLength(ListSampleN(AsList(k, a), 1ul)) AS Int32)", "ListSampleN"},
            {"CAST(ListLength(ListShuffle(AsList(k, a))) AS Int32)", "ListShuffle"},
            {"CAST(ListSum(ListMap(AsList(k, a), ($x) -> { RETURN RandomNumber($x); })) AS Int32)", "RandomNumber"},
            {"CAST(ListIndexOf(AsList(k, k + 1), CAST(RandomNumber(k) AS Int32)) AS Int32)", "RandomNumber"},

            {"CAST(UnknownModule::Score(RandomNumber(k)) AS Int32)", "RandomNumber"},
        };

        std::vector<TGeneratedExpressionError> cases;
        for (const auto& [expr, callable] : expressions) {
            cases.push_back({expr, TStringBuilder() << "contains a non-repeatable operation: " << callable});
        }
        CheckGeneratedExpressionsRejected(cases, Stored);
    }

    Y_UNIT_TEST_TWIN(UnprovenExpressionsRejected, Stored) {
        CheckGeneratedExpressionsRejected({
            {"UnknownModule::Score(42)",
                "no determinism contract for UDF UnknownModule.Score"},
            {"Unicode::UnknownMethod(s)",
                "no determinism contract for UDF Unicode.UnknownMethod"},

            {"IF(FALSE AND UnknownModule::Score(s) IS NOT NULL, 0, k)",
                "no determinism contract for UDF UnknownModule.Score"},
            {R"(
                CAST(ListLength(ListMap(EmptyList(), ($item) -> (UnknownModule::Score(42)))) AS Int32)
            )", "no determinism contract for UDF UnknownModule.Score"},
            {R"(
                IF(ListFold(EmptyList(), FALSE, ($item, $state) -> (UnknownModule::Score(42) IS NOT NULL)), k, 0)
            )", "no determinism contract for UDF UnknownModule.Score"},
            {R"(
                (($key, $text) -> {
                    RETURN (($value, $unused) -> { RETURN $value; })($key, UnknownModule::Score($text));
                })(k, s)
            )", "no determinism contract for UDF UnknownModule.Score"},

            {"CAST(TestUdfs::RandString(3u) AS Int32)",
                "no determinism contract for UDF TestUdfs.RandString"},
            {R"(
                ListLast(ListUnionAll(
                    AsList(AsStruct(k AS x)),
                    AsList(AsStruct(k + 1 AS x, s AS payload)),
                    AsList(AsStruct(k + 2 AS x))
                )).x
            )", "no determinism contract for ListUnionAll"},
            {"CAST(Length(StablePickle(AsTuple(k, s))) AS Int32)",
                "no determinism contract for StablePickle"},

            {"CAST(CurrentAuthenticatedUser() AS Int32)",
                "CurrentAuthenticatedUser"},

            {"k + (SELECT 1)", "subquery"},
            {"k + (SELECT MAX(a) FROM OtherTable)", "subquery"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(ExplicitErrorRequestsAreRejected, Stored) {
        CheckGeneratedExpressionsRejected({
            {"YQL::RaiseError(AsAtom('bad'))", "does not support explicit RaiseError"},
            {"YQL::@@(FailMe 'bad)@@", "does not support explicit FailMe"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(RowDependentErrorsPropagate, Stored) {
        CheckGeneratedExpressionRuntimeErrors({
            {"Unwrap(a)", "Failed to unwrap empty optional"},
            {"YQL::@@(lambda '(x) (Unwrap x))@@(a)", "Failed to unwrap empty optional"},

            {"Ensure(k, a > 0, 'expected a positive value')", "expected a positive value"},
            {"YQL::EnsureWarn(k, a > 0, 'expected a positive value')", "expected a positive value"},
            {"YQL::@@(lambda '(x p) (Ensure x p (String 'positive)))@@(k, a > 0)", "positive"},

            {"YQL::StrictFromString(s, AsAtom('Int32'))", "could not convert"},
            {"YQL::@@(lambda '(x) (StrictFromString x 'Int32))@@(s)", "could not convert"},
        }, Stored, "INSERT INTO TestTable (k, a, s) VALUES (7, 7, '7');",
            "INSERT INTO TestTable (k, a, s) VALUES (8, NULL, 'invalid');");

        TTestFixture fixture(GeneratedColumnDDL("YQL::Unwrap(Just(k)) + Ensure(k, k > 0)", Stored),
            "INSERT INTO TestTable (k) VALUES (7);");

        fixture.Check("SELECT v FROM TestTable WHERE k = 7;", "[[[14]]]");
    }

    Y_UNIT_TEST_TWIN(EmbeddedYqlCanUseRowValues, Stored) {
        CheckGeneratedColumnsAccepted({
            {"YQL::@@(lambda '(x) (+ x (Int32 '1)))@@(k)"},
            {"YQL::@@(lambda '(Unwrap) Unwrap)@@(k)"},
            {"YQL::@@(lambda '(PgCall) PgCall)@@(k)"},
            {"CAST(YQL::@@(Size (String 'Unwrap))@@ AS Int32)"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(ExplicitCompilerHelpersRejected, Stored) {
        CheckGeneratedExpressionsRejected({
            {"YQL::AssumeStrict(k)", "does not support explicit AssumeStrict"},
            {"YQL::@@(AssumeNonStrict (Int32 '1))@@", "does not support explicit AssumeNonStrict"},
            {"YQL::WithSideEffectsMode(k, AsAtom('None'))",
                "does not support explicit WithSideEffectsMode"},
            {"CAST(ListLength(YQL::StructTypeComponents(YQL::TypeHandle(Int32))) AS Int32)",
                "does not support explicit TypeHandle"},

            {"EvaluateExpr(k + 1)", "does not support explicit EvaluateExpr"},
            {"YQL::EvaluateCode(YQL::QuoteCode(k))", "does not support explicit EvaluateCode"},
            {"YQL::@@(EvaluateCode (QuoteCode (Int32 '1)))@@", "does not support explicit EvaluateCode"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(JsonErrorHandlersPropagate, Stored) {
        CheckGeneratedExpressionRuntimeErrors({
            {"JSON_VALUE(CAST(s AS Json), 'lax $.a[0]' RETURNING Int32 ERROR ON EMPTY)", "Result is empty"},
            {"JSON_VALUE(CAST(s AS Json), 'strict $.a[0]' RETURNING Int32 ERROR ON ERROR)", "Error executing jsonpath"},
            {"IF(JSON_QUERY(CAST(s AS Json), 'lax $.a' ERROR ON EMPTY) IS NULL, 0, 7)", "Empty result"},
            {"IF(JSON_QUERY(CAST(s AS Json), 'strict $.a' ERROR ON ERROR) IS NULL, 0, 7)", "Error executing jsonpath"},
            {"IF(JSON_EXISTS(CAST(s AS Json), 'strict $.a' ERROR ON ERROR), 7, 0)", "Error executing jsonpath"},
        }, Stored, R"(INSERT INTO TestTable (k, s) VALUES (7, '{"a":[7]}');)",
            "INSERT INTO TestTable (k, s) VALUES (8, '{}');");
    }

    Y_UNIT_TEST_TWIN(JsonValueNullOnErrorReturnsNull, Stored) {
        TTestFixture fixture(GeneratedColumnDDL(
            "JSON_VALUE(CAST(s AS Json), 'strict $.a[0]' RETURNING Int32 NULL ON ERROR)", Stored),
            "INSERT INTO TestTable (k, s) VALUES (8, '{}');");

        fixture.Check("SELECT v FROM TestTable WHERE k = 8;", "[[#]]");
    }

    Y_UNIT_TEST_TWIN(JsonValueRejectsNonDeterministicPassingAndDefaults, Stored) {
        CheckGeneratedExpressionsRejected({
            {R"(
                JSON_VALUE(CAST(s AS Json), '$x' PASSING RandomNumber(k) AS x RETURNING Int32 ERROR ON ERROR)
            )", "RandomNumber"},
            {R"(
                JSON_VALUE(CAST(s AS Json), '$.a' RETURNING Int32 DEFAULT CAST(RandomNumber(k) AS Int32) ON EMPTY)
            )", "RandomNumber"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(StrictAndTryDecompressionKeepTheirRuntimeBehavior, Stored) {
        const auto checkCodec = [&](TStringBuf codec, TStringBuf compressedPayload, const TString& expectedError) {
            const TString strict = TStringBuilder() << "CAST(LENGTH(Decompress::" << codec << "(s)) AS Int32)";
            const TString safe = TStringBuilder() << "COALESCE(CAST(LENGTH(TryDecompress::" << codec << "(s)) AS Int32), -1)";
            const TString seed = TStringBuilder() << "INSERT INTO TestTable (k, s) VALUES (7, " << compressedPayload << ");";

            TTestFixture strictFixture(GeneratedColumnDDL(strict, Stored), seed);

            strictFixture.Check("SELECT v FROM TestTable WHERE k = 7;", "[[[7]]]");
            CheckGeneratedColumnEvaluationError(strictFixture, Stored, 8, "INSERT INTO TestTable (k, s) VALUES (8, 'invalid');",
                expectedError);

            TTestFixture safeFixture(GeneratedColumnDDL(safe, Stored), seed);
            safeFixture.Exec("INSERT INTO TestTable (k, s) VALUES (8, 'invalid');");

            safeFixture.Check("SELECT v FROM TestTable ORDER BY k;", "[[[7]];[[-1]]]");
        };
        checkCodec("Snappy", "Compress::Snappy('payload')", "failed to decompress message with snappy");
        checkCodec("Gzip", "Compress::Gzip('payload', 5)", "inflate error");
    }

    Y_UNIT_TEST_TWIN(AnsiInWithQueryApiDdl, Stored) {
        CheckGeneratedColumnAnsiIn(Stored, EDdlApi::Query);
    }

    Y_UNIT_TEST_TWIN(AnsiInWithTableApiDdl, Stored) {
        CheckGeneratedColumnAnsiIn(Stored, EDdlApi::Table);
    }

    Y_UNIT_TEST(SelfReferenceRejected) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32,
                v Int32 GENERATED ALWAYS AS (v + 1) STORED,
                PRIMARY KEY (k)
            );
        )",
            "can not reference itself");
    }

    Y_UNIT_TEST(UnknownColumnRejected) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32,
                v Int32 GENERATED ALWAYS AS (missing + 1) STORED,
                PRIMARY KEY (k)
            );
        )",
            "unknown column");
    }

    Y_UNIT_TEST(ReferencesGeneratedRejected) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32,
                a Int32 GENERATED ALWAYS AS (k + 1) STORED,
                b Int32 GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k)
            );
        )",
            "references another generated column");
    }

    Y_UNIT_TEST(AggregateFunctionRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("SUM(k)"), "aggregate function"},
            {GeneratedColumnDDL("COUNT(*)"), "aggregate function"},
            {GeneratedColumnDDL("MAX(a) + 1"), "aggregate function"},
            {GeneratedColumnDDL("ListLength(AGGREGATE_LIST(k))"), "aggregate function"},
        });
    }

    Y_UNIT_TEST(WindowFunctionRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("SUM(k) OVER ()"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("ROW_NUMBER() OVER (ORDER BY k)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("LAG(k) OVER (PARTITION BY a)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("SUM(k) OVER w"), "Failed to compile the expression of generated column v"},
        });
    }

    Y_UNIT_TEST(SubqueryRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("IF(k IN (SELECT a FROM OtherTable), 1, 0)"), "subquery"},
            {GeneratedColumnDDL("IF(EXISTS (SELECT a FROM OtherTable), 1, 0)"), "subquery"},
        });
    }

    Y_UNIT_TEST_TWIN(TypeOfRejectsSubqueriesAndIO, Stored) {
        auto config = GeneratedColumnsAppConfig();
        config.MutableTableServiceConfig()->SetDefaultLangVer(NYql::MakeLangVersion(2025, 4));
        CheckGeneratedExpressionsRejected({
            {"IF(FormatType(TypeOf((SELECT a FROM OtherTable))) IS NULL, 0, k)", "uses a subquery"},
            {"IF(FormatType(TypeOf((SELECT 1 AS x))) IS NULL, 0, k)", "uses a subquery"},
            {"IF(FormatType(TypeOf(YQL::@@(Commit! (World) (DataSink 'kikimr 'cluster))@@)) IS NULL, 0, k)",
                "uses a subquery"},
        }, Stored, config);
    }

    Y_UNIT_TEST(NamedExpressionWithReadRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("k + $x", true, "$x = SELECT MAX(a) FROM OtherTable;\n"), "Unknown name: $x"},
            {GeneratedColumnDDL("k + (SELECT COUNT(*) FROM $s())", true,
                "DEFINE SUBQUERY $s() AS SELECT * FROM OtherTable; END DEFINE;\n"),
                "Failed to compile the expression of generated column v"},
        });
    }

    Y_UNIT_TEST(ParameterRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("k + $p", true, "DECLARE $p AS Int32;\n"), "Unknown name: $p"},
        });
    }

    Y_UNIT_TEST(UnrelatedDeclareAccepted) {
        CheckGeneratedColumnsAccepted({
            {"k + 1", "DECLARE $p AS Int32;\n"},
        });
    }

    Y_UNIT_TEST(NonRowDependentRejected) {
        CheckGeneratedExpressionsRejected({
            {"CAST(TablePath() AS Int32)", "TablePath"},
            {"CAST(TableName() AS Int32)", "TableName"},
            {"CAST(TableRecordIndex() AS Int32)", "TableRecord"},
            {"CAST(FileContent(\"f\") AS Int32)", "FileContent"},
            {"EvaluateExpr(1 + 2)", "EvaluateExpr"},
            {"CAST(CurrentAuthenticatedUser() AS Int32)", "CurrentAuthenticatedUser"},
            {"CAST(SecureParam(\"token\") AS Int32)", "SecureParam"},
            {"CAST(ApplyRemoteEmbedder(CAST(k AS String), 'model', 'https://example.com', 'token').Status AS Int32)",
                "Unknown builtin: ApplyRemoteEmbedder"},
            {"CAST(Knn::ApplyRemoteEmbedder(CAST(k AS String), 'model', 'https://example.com', 'token').Status AS Int32)",
                "Knn::ApplyRemoteEmbedder"},
        });
    }

    Y_UNIT_TEST_TWIN(TableRowFieldReferencesRejected, Stored) {
        CheckGeneratedExpressionsRejected({
            {"TableRow().a + k", "uses the whole row"},
            {"COALESCE(Nothing(TypeOf(TableRow().a)), 42)", "uses the whole row"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(TypeOfNamedColumnKeepsDependency, Stored) {
        const auto ddl = GeneratedColumnDDL("COALESCE(Nothing(TypeOf(a)), 42)", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k) VALUES (1);");

        fixture.Check("SELECT v FROM TestTable;", "[[[42]]]");
        fixture.Rejects("ALTER TABLE TestTable DROP COLUMN a;", "used by generated column");
    }

    Y_UNIT_TEST_TWIN(TableRowRejectsWholeRowAndInvalidDependencies, Stored) {
        CheckGeneratedExpressionsRejected({
            {"TableRow()", "uses the whole row"},
            {"CAST(TableRow() AS String)", "uses the whole row"},
            {"JoinTableRow().a", "uses the whole row"},
            {"CAST(ListLength(StructMembers(TableRow())) AS Int32)", "uses the whole row"},
            {"CAST(Yson::SerializeText(Yson::From(TableRow())) AS String)", "uses the whole row"},

            {"TableRow().missing", "uses the whole row"},
            {"TableRow().v", "uses the whole row"},
        }, Stored);

        CheckGeneratedColumnRejected(WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                g1 Int32 GENERATED ALWAYS AS (k + 1) {mode},
                g2 Int32 GENERATED ALWAYS AS (TableRow().g1 + k) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "uses the whole row");
    }

    Y_UNIT_TEST_TWIN(TypeOfRejectsWholeRow, Stored) {
        CheckGeneratedExpressionsRejected({
            {"IF(FormatType(TypeOf(TableRow())) IS NOT NULL, k, 0)", "uses the whole row"},
            {"IF(FormatType(TypeOf(ChooseMembers(TableRow(), ['a']))) IS NOT NULL, k, 0)", "uses the whole row"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(EmbeddedFieldAccessKeepsOrdinaryTypeChecks, Stored) {
        CheckGeneratedExpressionsRejected({
            {"YQL::@@(SqlAccess 'struct row 'k '('bad))@@", "uses the whole row"},
            {R"(
                IF(FormatType(YQL::@@(TypeOf (SqlAccess 'struct (AsStruct '('k (Int32 '1))) 'k '('bad)))@@) == 'Int32', k, 0)
            )", "Unknown SqlAccess option: bad"},
            {R"(
                IF(FormatType(YQL::@@(TypeOf (SqlAccess 'struct (RemovePrefixMembers (AsStruct '('k (Int32 '1))) '('k)) 'k))@@)
                    == 'Int32', k, 0)
            )", "Member not found: k"},
        }, Stored);
    }

    Y_UNIT_TEST(AggregateFunctionVariantsRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("MIN(a)"), "aggregate function"},
            {GeneratedColumnDDL("AVG(a)"), "aggregate function"},
            {GeneratedColumnDDL("COUNT(a)"), "aggregate function"},
            {GeneratedColumnDDL("COUNT(DISTINCT a)"), "aggregate function"},
            {GeneratedColumnDDL("SUM(DISTINCT a)"), "aggregate function"},
            {GeneratedColumnDDL("SOME(a)"), "aggregate function"},
            {GeneratedColumnDDL("MAX_BY(a, k)"), "aggregate function"},
            {GeneratedColumnDDL("PERCENTILE(a, 0.5)"), "aggregate function"},
            {GeneratedColumnDDL("CORRELATION(a, k)"), "aggregate function"},
            {GeneratedColumnDDL("VARIANCE(a)"), "aggregate function"},
            {GeneratedColumnDDL("ListLength(AGGREGATE_LIST_DISTINCT(a))"), "aggregate function"},
        });
    }

    Y_UNIT_TEST(WindowFunctionVariantsRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("RANK() OVER (ORDER BY a)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("DENSE_RANK() OVER (ORDER BY a)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("LEAD(a) OVER (ORDER BY k)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("FIRST_VALUE(a) OVER (ORDER BY k)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("LAST_VALUE(a) OVER (ORDER BY k)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("NTILE(4) OVER (ORDER BY k)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("CUME_DIST() OVER (ORDER BY a)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("AVG(a) OVER (PARTITION BY k)"), "Window and aggregation functions are not allowed"},
            {GeneratedColumnDDL("COUNT(*) OVER ()"), "Window and aggregation functions are not allowed"},
        });
    }

    Y_UNIT_TEST(SubqueryVariantsRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("k + (SELECT COUNT(*) FROM OtherTable)"), "subquery"},
            {GeneratedColumnDDL("IF(k NOT IN (SELECT a FROM OtherTable), 1, 0)"), "subquery"},
            {GeneratedColumnDDL("IF(NOT EXISTS (SELECT a FROM OtherTable), 1, 0)"), "subquery"},
        });
    }

    Y_UNIT_TEST(NamedExpressionSubqueryVariantsRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("IF(k IN $ids, 1, 0)", true, "$ids = SELECT a FROM OtherTable;\n"), "Unknown name: $ids"},
            {GeneratedColumnDDL("k + $doubled", true,
                 "$base = SELECT MAX(a) FROM OtherTable;\n$doubled = $base * 2;\n"),
                "Unknown name: $doubled"},
        });
    }

    Y_UNIT_TEST(ParameterVariantsRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("$p * a", true, "DECLARE $p AS Int32;\n"), "Unknown name: $p"},
            {GeneratedColumnDDL("COALESCE($p, k)", true, "DECLARE $p AS Int32;\n"), "Unknown name: $p"},
            {GeneratedColumnDDL("k + $p + $q", true, "DECLARE $p AS Int32;\nDECLARE $q AS Int32;\n"), "Unknown name"},
        });
    }

    Y_UNIT_TEST(NamedExpressionRejected) {
        CheckGeneratedColumnsRejected({
            {GeneratedColumnDDL("k + $c", true, "$c = 5;\n"), "Unknown name: $c"},
            {GeneratedColumnDDL("k + $c", false, "$c = 5;\n"), "Unknown name: $c"},
        });
    }

    Y_UNIT_TEST_TWIN(SingleRowExpressionsAccepted, Stored) {
        CheckGeneratedColumnsAccepted({
            {"42"},
            {"a"},
            {"k + 1"},
            {"-((k * 5 + a) / 2 % 3)"},
            {"CAST((CAST(k AS Uint32) << Uint8('1')) | (CAST(COALESCE(a, 0) AS Uint32) & 7u) AS Int32)"},
            {"CASE WHEN k > 0 THEN COALESCE(a, 0) ELSE -1 END"},
            {"k / a"},
            {"EnsureType(k, Int32)"},
            {"JSON_VALUE(CAST(s AS Json), '$.a' RETURNING Int32 DEFAULT k ON ERROR)"},
            {"IF(JSON_QUERY(CAST(s AS Json), '$.a' NULL ON EMPTY NULL ON ERROR) IS NULL, 0, 1)"},
            {"IF(a BETWEEN 1 AND 3 AND k != 2 AND k != 4, k, 0)"},
            {"COALESCE(Just(k), 0)"},
            {"(($x, $offset) -> { RETURN (($x) -> { RETURN $x + $offset; })($x + 1); })(COALESCE(a, 0), k)"},
            {"CAST(Length(Substring(s || 'x', 0u, 3u)) AS Int32)"},
            {"IF(s = 'IN', 1, 0)"},
            {"CAST(Unicode::ToLower(CAST(s AS Utf8)) AS Int32)"},
            {"k + 1", "PRAGMA AnsiInForEmptyOrNullableItemsCollections;\n"},
            {"k + 1", "$unused = SELECT MAX(a) FROM OtherTable;\n"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(LegacyLikeChecksItsUnderlyingOperation, Stored) {
        TTestFixture fixture(GeneratedColumnDDL("IF(s LIKE 'a%', k, 0)", Stored),
            "INSERT INTO TestTable (k, s) VALUES (1, 'alpha'), (2, 'beta');");
        fixture.Check("SELECT v FROM TestTable ORDER BY k;", "[[[1]];[[0]]]");

        CheckGeneratedExpressionsRejected({
            {"IF(s LIKE '_id%000_', k, 0)", "determinism contract for UDF Re2.Match"},
            {"IF(s LIKE CAST(k AS String), k, 0)", "determinism contract for UDF Re2.Match"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(LegacyRawRegexCannotDependOnEnvironment, Stored) {
        CheckGeneratedExpressionsRejected({
            {"IF(s MATCH CAST(k AS String), k, 0)", "no determinism contract for UDF Re2.Match"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(LexicographicNextValueIsRowDeterministic, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, s String NOT NULL, u Utf8 NOT NULL,
                next_bytes String GENERATED ALWAYS AS (YQL::NextValue(s)) {mode},
                next_chars Utf8 GENERATED ALWAYS AS (YQL::NextValue(u)) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            INSERT INTO TestTable (k, s, u) VALUES (1, 'az', 'ёж'u), (2, '', ''u);
        )", GeneratedColumnsPgAppConfig());

        fixture.Check("SELECT k, next_bytes, next_chars FROM TestTable ORDER BY k;",
            R"([[1;["a{"];["ёз"]];[2;#;#]])");

        fixture.Rejects(WithGeneratedColumnMode(R"(
            CREATE TABLE SequenceDependent (
                k Int32 NOT NULL,
                g Int64 GENERATED ALWAYS AS (CAST(Pg::nextval('/Root/seq'p) AS Int64)) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "nextval");
    }

    Y_UNIT_TEST_TWIN(LocalVectorAndFusionFunctionsAreRowDeterministic, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                r Uint64 NOT NULL, embedding String,
                x Float NOT NULL, y Float NOT NULL,
                keyword_rank Uint64 NOT NULL, vector_rank Uint64 NOT NULL,
                vector_head Float GENERATED ALWAYS AS (
                    ListHead(Knn::FloatFromBinaryString(Knn::ToBinaryStringFloat(AsList(x, y))))
                ) {mode},
                valid_vector Bool GENERATED ALWAYS AS (
                    Knn::VectorFormatError(COALESCE(embedding, ''), 1ut, 2u) IS NULL
                ) {mode},
                score Double GENERATED ALWAYS AS (
                    HybridSearch::RRF(AsList(keyword_rank, vector_rank), AsList(1.0, 2.0), 0.0)
                ) {mode},
                PRIMARY KEY (r)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            INSERT INTO TestTable (r, embedding, x, y, keyword_rank, vector_rank) VALUES
                (1ul, Untag(Knn::ToBinaryStringFloat(AsList(1.0f, 3.0f)), 'FloatVector'), 1.0f, 3.0f, 1ul, 2ul),
                (2ul, 'invalid', 2.0f, 4.0f, 2ul, 4ul);
        )");
        fixture.Check("SELECT r, CAST(vector_head AS Int32), valid_vector, CAST(score AS Int32) FROM TestTable ORDER BY r;",
            "[[1u;[1];[%true];[2]];[2u;[2];[%false];[1]]]");

        fixture.Rejects(WithGeneratedColumnMode(R"(
            CREATE TABLE RemoteEmbedding (
                k Int32 NOT NULL, text String NOT NULL,
                status Uint32 GENERATED ALWAYS AS (
                    Knn::ApplyRemoteEmbedder(text, 'model', 'https://example.com', 'token').Status
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "ApplyRemoteEmbedder");
    }

    Y_UNIT_TEST_TWIN(VectorMetricsWithWorkerDependentFloatArithmeticRejected, Stored) {
        std::vector<TGeneratedExpressionError> cases;
        for (const TStringBuf function : {"InnerProductSimilarity", "CosineSimilarity", "CosineDistance",
                "ManhattanDistance", "EuclideanDistance"})
        {
            const TString expr = TStringBuilder() << "CAST(Knn::" << function << R"((
                Knn::ToBinaryStringFloat(AsList(CAST(k AS Float), 0.0f)),
                Knn::ToBinaryStringFloat(AsList(1.0f, 1.0f))
            ) AS Int32))";
            cases.push_back({expr, TStringBuilder() << "no determinism contract for UDF Knn." << function});
        }
        CheckGeneratedExpressionsRejected(cases, Stored);
    }

    Y_UNIT_TEST_TWIN(DateTimeParseChecksFormatForSharedState, Stored) {
        auto config = GeneratedColumnsAppConfig();
        config.MutableTableServiceConfig()->SetDefaultLangVer(NYql::MakeLangVersion(2025, 5));

        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, s String NOT NULL,
                day Uint8 GENERATED ALWAYS AS (
                    DateTime::GetDayOfMonth(DateTime::Parse('%%z %Y-%m-%d')(s))
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, s) VALUES (1, '%z 2024-01-02');", config);

        fixture.Check("SELECT k, day FROM TestTable;", "[[1;[2u]]]");

        CheckGeneratedExpressionsRejected({
            {R"(
                CAST(DateTime::GetDayOfMonth(DateTime::Parse('%Y-%m-%dT%H:%M:%S%z')(s)) AS Int32)
            )", "no determinism contract for UDF DateTime2.Parse"},
            {R"(
                CAST(DateTime::GetDayOfMonth(DateTime::Parse64('%Y-%m-%dT%H:%M:%S%z')(s)) AS Int32)
            )", "no determinism contract for UDF DateTime2.Parse64"},
            {R"(
                CAST(DateTime::GetDayOfMonth(
                    DateTime::Parse(COALESCE(s, '%Y-%m-%d'))('2024-01-02')
                ) AS Int32)
            )", "no determinism contract for UDF DateTime2.Parse"},
        }, Stored, config);
    }

    Y_UNIT_TEST_TWIN(BitmapOperationsCheckInPlaceOption, Stored) {
        const auto makeTable = [&](TStringBuf name, TStringBuf inPlace) -> TString {
            return WithGeneratedColumnMode(TStringBuilder() << "CREATE TABLE " << name << R"((
                k Uint32 NOT NULL, left_bitmap String NOT NULL, right_bitmap String NOT NULL,
                cardinality Uint32 GENERATED ALWAYS AS (
                    Roaring::Cardinality(Roaring::Or(
                        Roaring::Deserialize(left_bitmap),
                        Roaring::Deserialize(right_bitmap), )" << inPlace << R"(
                    ))
                ) {mode},
                PRIMARY KEY (k)
            );)", Stored);
        };
        TTestFixture fixture(makeTable("TestTable", "FALSE"), R"(
            $first = Roaring::Serialize(Roaring::FromUint32List(AsList(10u, 20u)));
            $second = Roaring::Serialize(Roaring::FromUint32List(AsList(20u, 30u)));
            INSERT INTO TestTable (k, left_bitmap, right_bitmap) VALUES (1u, $first, $first), (2u, $first, $second);
        )");
        fixture.Check("SELECT k, cardinality FROM TestTable ORDER BY k;", "[[1u;[2u]];[2u;[3u]]]");
        fixture.Rejects(makeTable("InPlaceBitmap", "TRUE"), "no determinism contract for UDF Roaring.Or");
    }

    Y_UNIT_TEST_TWIN(PureBuiltinsAndTypeOfAccepted, Stored) {
        auto config = GeneratedColumnsAppConfig();
        config.MutableTableServiceConfig()->SetDefaultLangVer(NYql::MakeLangVersion(2025, 4));

        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                s String,
                first_byte Uint8 GENERATED ALWAYS AS (ByteAt(s, 0u)) {mode},
                x_position Uint32 GENERATED ALWAYS AS (Find(s, 'x')) {mode},
                last_x Uint32 GENERATED ALWAYS AS (RFIND(s, 'x')) {mode},
                has_zone Bool GENERATED ALWAYS AS (
                    AddTimezone(CAST(k AS Datetime), 'Europe/Moscow') IS NOT NULL
                ) {mode},
                has_prefix Bool GENERATED ALWAYS AS (s LIKE 'a%') {mode},
                nonzero Int32 GENERATED ALWAYS AS (NULLIF(k, 0)) {mode},
                type_only Uint64 GENERATED ALWAYS AS (
                    COALESCE(Nothing(OptionalType(TypeOf(RandomNumber(k)))), 42ul)
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "", config);

        fixture.Exec("UPSERT INTO TestTable (k, s) VALUES (0, 'axbx'), (1, '');");

        fixture.Check(R"(
            SELECT k, first_byte, x_position, last_x, has_zone, has_prefix, nonzero, type_only
            FROM TestTable ORDER BY k;
        )", R"([
            [0;[97u];[1u];[3u];[%true];[%true];#;[42u]];
            [1;#;#;#;[%true];[%false];[1];[42u]]
        ])");
    }

    Y_UNIT_TEST_TWIN(StaticUdfsUseRowValuesAndHandleNulls, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                s String,
                u Utf8,
                d Double,
                ts Timestamp,
                ascii_lower String GENERATED ALWAYS AS (String::AsciiToLower(s)) {mode},
                unicode_upper Utf8 GENERATED ALWAYS AS (Unicode::ToUpper(u)) {mode},
                checksum Uint32 GENERATED ALWAYS AS (Digest::Crc32c(s)) {mode},
                finite Bool GENERATED ALWAYS AS (Math::IsFinite(d)) {mode},
                seconds Uint32 GENERATED ALWAYS AS (DateTime::ToSeconds(ts)) {mode},
                valid_pattern Bool GENERATED ALWAYS AS (Re2::IsValidRegexp(s)) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl);

        fixture.Exec(R"(
            UPSERT INTO TestTable (k, s, u, d, ts) VALUES
                (1, '[A-Z]+', 'ёж'u, 1.0, Timestamp('1970-01-01T00:00:02Z')),
                (2, '[', NULL, NULL, NULL);
        )");

        fixture.Check(R"(
            SELECT k, ascii_lower, unicode_upper, valid_pattern FROM TestTable ORDER BY k;
        )", R"([
            [1;["[a-z]+"];["ЁЖ"];[%true]];
            [2;["["];#;[%false]]
        ])");
        fixture.Check("SELECT k, checksum = Digest::Crc32c(s) FROM TestTable ORDER BY k;", "[[1;[%true]];[2;[%true]]]");
        fixture.Check("SELECT k, finite, seconds FROM TestTable ORDER BY k;", "[[1;[%true];[2u]];[2;#;#]]");
    }

    Y_UNIT_TEST_TWIN(StringDigestAndFloatUdfsHandleSpecialValues, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                s String,
                u Utf8,
                d Double,
                upper String GENERATED ALWAYS AS (String::AsciiToUpper(s)) {mode},
                unicode_length Uint64 GENERATED ALWAYS AS (Unicode::GetLength(u)) {mode},

                is_nan Bool GENERATED ALWAYS AS (Math::IsNaN(d)) {mode},
                is_inf Bool GENERATED ALWAYS AS (Math::IsInf(d)) {mode},
                sqrt_is_nan Bool GENERATED ALWAYS AS (Math::IsNaN(Math::Sqrt(d))) {mode},

                sha String GENERATED ALWAYS AS (Digest::Sha256(s)) {mode},
                md5 String GENERATED ALWAYS AS (Digest::Md5Hex(s)) {mode},
                city Uint64 GENERATED ALWAYS AS (Digest::CityHash(s, CAST(k AS Uint64))) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            UPSERT INTO TestTable (k, s, u, d) VALUES
                (1, 'aBc', 'ёж'u, -1.0),
                (2, '', ''u, CAST('nan' AS Double)),
                (3, 'z', NULL, CAST('inf' AS Double)),
                (4, NULL, NULL, NULL);
        )");

        fixture.Check("SELECT k, upper, unicode_length FROM TestTable ORDER BY k;", R"([
            [1;["ABC"];[2u]];
            [2;[""];[0u]];
            [3;["Z"];#];
            [4;#;#]
        ])");
        fixture.Check("SELECT k, is_nan, is_inf, sqrt_is_nan FROM TestTable ORDER BY k;", R"([
            [1;[%false];[%false];[%true]];
            [2;[%true];[%false];[%true]];
            [3;[%false];[%true];[%false]];
            [4;#;#;#]
        ])");
        fixture.Check(R"(
            SELECT k, sha = Digest::Sha256(s), md5 = Digest::Md5Hex(s), city = Digest::CityHash(s, CAST(k AS Uint64))
            FROM TestTable ORDER BY k;
        )", R"([
            [1;[%true];[%true];[%true]];
            [2;[%true];[%true];[%true]];
            [3;[%true];[%true];[%true]];
            [4;#;#;#]
        ])");
    }

    Y_UNIT_TEST_TWIN(TemporalUdfsHandleTimezonesAndTimestampPrecision, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                ts Timestamp,
                utc Timestamp GENERATED ALWAYS AS (RemoveTimezone(AddTimezone(ts, 'UTC'))) {mode},
                year Uint16 GENERATED ALWAYS AS (DateTime::GetYear(ts)) {mode},
                local_year Uint16 GENERATED ALWAYS AS (
                    DateTime::GetYear(AddTimezone(ts, 'America/Los_Angeles'))
                ) {mode},
                millis Uint64 GENERATED ALWAYS AS (DateTime::ToMilliseconds(ts)) {mode},
                micros Uint64 GENERATED ALWAYS AS (DateTime::ToMicroseconds(ts)) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            UPSERT INTO TestTable (k, ts) VALUES (1, Timestamp('1970-01-02T00:00:02.123456Z')), (2, NULL);
        )");

        fixture.Check("SELECT k, utc = ts, year, millis, micros FROM TestTable ORDER BY k;",
            "[[1;[%true];[1970u];[86402123u];[86402123456u]];[2;#;#;#;#]]");

        fixture.Exec("INSERT INTO TestTable (k, ts) VALUES (3, Timestamp('2000-01-01T04:05:06Z'));");

        fixture.Check("SELECT year, local_year FROM TestTable WHERE k = 3;", "[[[2000u];[1999u]]]");
    }

    Y_UNIT_TEST_TWIN(YsonPredicatesAndConversionsAreRowDeterministic, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                doc Json,
                is_dict Bool GENERATED ALWAYS AS (Yson::IsDict(Yson2::ParseJson(doc))) {mode},
                is_list Bool GENERATED ALWAYS AS (Yson::IsList(Yson2::ParseJson(doc))) {mode},
                is_entity Bool GENERATED ALWAYS AS (Yson::IsEntity(Yson2::ParseJson(doc))) {mode},
                is_scalar Bool GENERATED ALWAYS AS (
                    (($v) -> {
                        RETURN Yson::IsString($v) OR Yson::IsBool($v) OR Yson::IsInt64($v)
                            OR Yson::IsUint64($v) OR Yson::IsDouble($v);
                    })(Yson2::ParseJson(doc))
                ) {mode},
                as_int Int64 GENERATED ALWAYS AS (Yson::TryAsInt64(Yson2::ParseJson(doc))) {mode},
                as_string String GENERATED ALWAYS AS (Yson::TryAsString(Yson2::ParseJson(doc))) {mode},
                as_bool Bool GENERATED ALWAYS AS (Yson::TryAsBool(Yson2::ParseJson(doc))) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            UPSERT INTO TestTable (k, doc) VALUES (1, Json('{}')), (2, Json('[]')), (3, Json('null')),
                (4, Json('-7')), (5, Json(@@"str"@@)), (6, Json('true')), (7, NULL);
        )");

        fixture.Check("SELECT k, is_dict, is_list, is_entity, is_scalar, as_int, as_string, as_bool FROM TestTable ORDER BY k;",
            R"([
                [1;[%true];[%false];[%false];[%false];#;#;#];
                [2;[%false];[%true];[%false];[%false];#;#;#];
                [3;[%false];[%false];[%true];[%false];#;#;#];
                [4;[%false];[%false];[%false];[%true];[-7];#;#];
                [5;[%false];[%false];[%false];[%true];#;["str"];#];
                [6;[%false];[%false];[%false];[%true];#;#;[%true]];
                [7;#;#;#;#;#;#;#]
            ])");
    }

    Y_UNIT_TEST_TWIN(GeneratedDecimalExpressionsWithExplicitCommonType, Stored) {
        constexpr TStringBuf legacyMode = R"(
            PRAGMA config.flags("DecimalCommonTypeConversionMode", "without_common_type_fixup");
        )";
        const TString ddl = WithGeneratedColumnMode(TString(legacyMode) + R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Decimal(4,3) NOT NULL,
                b Decimal(9,2) NOT NULL,
                total String GENERATED ALWAYS AS (CAST(CAST(a AS Decimal(12,3)) + CAST(b AS Decimal(12,3)) AS String)) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl);

        fixture.Exec("INSERT INTO TestTable (k, a, b) VALUES (1, Decimal('1.234',4,3), Decimal('1234567.89',9,2));");
        fixture.Exec(TStringBuilder() << legacyMode <<
            "INSERT INTO TestTable (k, a, b) VALUES (2, Decimal('1.234',4,3), Decimal('1234567.89',9,2));");

        constexpr TStringBuf select = "SELECT k, total FROM TestTable ORDER BY k;";
        constexpr TStringBuf expected = R"([[1;["1234569.124"]];[2;["1234569.124"]]])";
        fixture.Check(TString(select), TString(expected));
        fixture.Check(TStringBuilder() << legacyMode << select, TString(expected));
        fixture.Rejects(TStringBuilder() << legacyMode << "SELECT a + b FROM TestTable;",
            "Decimal common type fix must be enabled");
    }

    Y_UNIT_TEST_TWIN(GeneratedExpressionsWithExplicitIntegralTypes, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, a Int32 NOT NULL, b Uint32 NOT NULL,
                g Int64 GENERATED ALWAYS AS (CAST(a AS Int64) + CAST(b AS Int64)) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, a, b) VALUES (1, -1, 2u);");
        const TString pragma = R"(PRAGMA warning("error", "1107"); )";

        fixture.Exec(pragma + "INSERT INTO TestTable (k, a, b) VALUES (2, -1, 2u);");

        fixture.Check(pragma + "SELECT k FROM TestTable ORDER BY k;", "[[1];[2]]");
        fixture.Check(pragma + "SELECT k, g FROM TestTable ORDER BY k;", "[[1;[1]];[2;[1]]]");
        fixture.Rejects(pragma + "SELECT a + b FROM TestTable;", "Integral type implicit bitcast");
    }

    Y_UNIT_TEST_TWIN(GeneratedIdentitySortAcceptsIntegralItems, Stored) {
        TTestFixture fixture(WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, u Uint64 NOT NULL,
                smallest Int32 GENERATED ALWAYS AS (ListHead(ListSort(AsList(k, 0)))) {mode},
                largest Uint64 GENERATED ALWAYS AS (ListHead(ListTopSortDesc(AsList(u, 1ul), 1ul))) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "INSERT INTO TestTable (k, u) VALUES (-2, 0ul), (0, 1ul), (4, 9ul);");
        fixture.Check("SELECT k, smallest, largest FROM TestTable ORDER BY k;",
            "[[-2;[-2];[1u]];[0;[0];[1u]];[4;[0];[9u]]]");
    }

    Y_UNIT_TEST_TWIN(GeneratedIdentitySortAcceptsExactScalarAndTupleItems, Stored) {
        TTestFixture fixture(WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                first_flag Bool GENERATED ALWAYS AS (ListHead(ListSort(AsList(k > 0, k < 0)))) {mode},
                first_key Int32 GENERATED ALWAYS AS (ListHead(ListSort(AsList(
                    AsTuple(AsTuple(Date('2025-01-01'), Datetime('2025-01-01T00:00:00Z')), Timestamp('2025-01-01T00:00:00Z'),
                        Interval('P1D'), Uuid('00000000-0000-0000-0000-000000000001'), k),
                    AsTuple(AsTuple(Date('2025-01-01'), Datetime('2025-01-01T00:00:00Z')), Timestamp('2025-01-01T00:00:00Z'),
                        Interval('P1D'), Uuid('00000000-0000-0000-0000-000000000001'), -k)
                ))).4) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "INSERT INTO TestTable (k) VALUES (3);");
        fixture.Check("SELECT first_flag, first_key FROM TestTable;", "[[[%false];[-3]]]");

        CheckGeneratedExpressionsRejected({
            {"ListHead(ListSort(AsList(AsTuple(k, 0.0), AsTuple(k, -0.0)))).0", "unspecified tie order"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(GeneratedSortCardinalityIgnoresTies, Stored) {
        TTestFixture fixture(WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, n Uint64 NOT NULL,
                size Uint64 GENERATED ALWAYS AS (ListLength(ListSort(AsList(k, k + 4), ($x) -> ($x % 2)))) {mode},
                nonempty Bool GENERATED ALWAYS AS (ListHasItems(ListTopSort(AsList(k, k + 4), n, ($x) -> ($x % 2)))) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "INSERT INTO TestTable (k, n) VALUES (1, 1ul), (2, 0ul);");
        fixture.Check("SELECT k, size, nonempty FROM TestTable ORDER BY k;",
            "[[1;[2u];[%true]];[2;[2u];[%false]]]");
    }

    Y_UNIT_TEST_TWIN(GeneratedSortWithUnspecifiedTieOrderRejected, Stored) {
        CheckGeneratedExpressionsRejected({
            {"ListLength(ListSort(AsList(k, CAST(RandomNumber(k) AS Int32)), ($x) -> ($x % 2)))", "RandomNumber"},
            {"ListLength(ListSort(AsList(k, k + 4), ($x) -> (RandomNumber($x))))", "RandomNumber"},
            {"ListHasItems(ListTopSort(AsList(k, k + 4), RandomNumber(k), ($x) -> ($x % 2)))", "RandomNumber"},
            {"ListHead(ListSort(AsList(k, k + 4), ($x) -> ($x % 2)))", "unspecified tie order"},
            {"ListHead(ListTopSort(AsList(k, k + 4), 1ul, ($x) -> ($x % 2)))", "unspecified tie order"},
            {"CAST(Length(ListHead(ListSort(String::SplitToList(s, ','), ($x) -> (Length($x))))) AS Int32)", "unspecified tie order"},
            {"CAST(ListHead(ListSort(AsList(CAST(k AS Float), 0.0f))) AS Int32)", "unspecified tie order"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(TypeOfChecksTypesWithoutEvaluatingValues, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, a Int32,
                random_type Uint64 GENERATED ALWAYS AS (
                    COALESCE(Nothing(OptionalType(TypeOf(RandomNumber(k)))), 42ul)
                ) {mode},
                unwrapped_type Int32 GENERATED ALWAYS AS (
                    COALESCE(Nothing(OptionalType(TypeOf(Unwrap(a)))), k)
                ) {mode},
                instance_type Int32 GENERATED ALWAYS AS (
                    IF(FormatType(TypeOf(InstanceOf(Int32))) == 'Int32', k, 0)
                ) {mode},
                embedded_type Int32 GENERATED ALWAYS AS (
                    IF(FormatType(YQL::@@(TypeOf (AssumeStrict (Int32 '1)))@@) == 'Int32', k, 0)
                ) {mode},
                failme_type Int32 GENERATED ALWAYS AS (
                    IF(FormatType(YQL::@@(TypeOf (FailMe 'expr))@@) == 'String', k, 0)
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, a) VALUES (9, NULL);");
        fixture.Check("SELECT random_type, unwrapped_type, instance_type, embedded_type, failme_type FROM TestTable;",
            "[[[42u];[9];[9];[9];[9]]]");

        CheckGeneratedExpressionsRejected({
            {"CAST(RandomNumber(k) AS Int32)", "RandomNumber"},
            {"k + InstanceOf(Int32)", "InstanceOf used as a value"},
            {R"(
                (($row) -> {
                    $value = RandomNumber($row);
                    RETURN IF(FormatType(TypeOf($value)) == 'Uint64', CAST($value AS Int32), 0);
                })(k)
            )", "RandomNumber"},
            {"IF(FormatType(TypeOf(MissingFunction(k))) == 'Int32', k, 0)",
                "Unknown builtin"},
            {"IF(FormatType(TypeOf(Unwrap(a, a))) == 'Int32', k, 0)",
                "String"},
            {"IF(FormatType(YQL::@@(TypeOf (FailMe 'exception))@@) == 'String', k, 0)",
                "cannot be type-checked without executing it"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(TypeOfPreservesTheLocalAggregateOverload, Stored) {
        TTestFixture fixture(GeneratedColumnDDL(R"(
            IF(String::Contains(
                FormatType(TypeOf(ListAggregate(AsList(CAST(k AS Double)), AggregationFactory('Sum')))), 'Double'), k, 0)
        )", Stored), "INSERT INTO TestTable (k) VALUES (9);");
        fixture.Check("SELECT v FROM TestTable;", "[[[9]]]");

        CheckGeneratedExpressionsRejected({
            {R"(
                CAST(ListAggregate(AsList(CAST(k AS Double)), AggregationFactory('Sum')) AS Int32)
            )", "uses an aggregate function"},
            {R"(
                (($key) -> {
                    $sum = ListAggregate(AsList(CAST($key AS Double)), AggregationFactory('Sum'));
                    RETURN IF(String::Contains(FormatType(TypeOf($sum)), 'Double'), CAST($sum AS Int32), 0);
                })(k)
            )", "uses an aggregate function"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(TypeOnlyContextFollowsLetBindings, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                embedded Int32 GENERATED ALWAYS AS (
                    IF(FormatType(YQL::@@(block '(
                        (let original (FailMe 'expr))
                        (let alias original)
                        (return (TypeOf alias))
                    ))@@) == 'String', k, 0)
                ) {mode},
                yql_type Int32 GENERATED ALWAYS AS (
                    (($key) -> {
                        $value = YQL::FailMe(AsAtom('expr'));
                        RETURN IF(FormatType(TypeOf($value)) == 'String', $key, 0);
                    })(k)
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k) VALUES (9);");

        fixture.Check("SELECT embedded, yql_type FROM TestTable;", "[[[9];[9]]]");

        CheckGeneratedExpressionsRejected({
            {R"(
                CAST(Length(YQL::@@(block '(
                    (let value (FailMe 'expr))
                    (return (If (== (FormatType (TypeOf value)) (String 'String)) value (String 'fallback)))
                ))@@) AS Int32)
            )", "does not support explicit FailMe"},
            {R"(
                YQL::@@(block '(
                    (let value (FailMe 'expr))
                    (return (Int32 '1))
                ))@@
            )", "does not support explicit FailMe"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(StaticStructAndVariantOperations, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, a Int32 NOT NULL,
                mapped Int32 GENERATED ALWAYS AS (
                    StaticMap(AsStruct(k AS id), ($value) -> ($value + 1)).id
                ) {mode},
                unioned Int32 GENERATED ALWAYS AS (
                    StructUnion(AsStruct(k AS id), AsStruct(a AS value)).value
                ) {mode},
                intersected Int32 GENERATED ALWAYS AS (
                    StructIntersection(AsStruct(k AS id, a AS value), AsStruct(a AS value)).value
                ) {mode},
                casted Int32 GENERATED ALWAYS AS (
                    YQL::CastStruct(AsStruct(k AS id, a AS other), TypeOf(AsStruct(k AS id))).id
                ) {mode},
                variant_value Int32 GENERATED ALWAYS AS (
                    VariantItem(Variant(k, '0', VariantType(TupleType(Int32, Int32))))
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, a) VALUES (1, 5), (2, 8);");

        fixture.Check(R"(
            SELECT k, mapped, unioned, intersected, casted,
                variant_value FROM TestTable ORDER BY k;
        )", R"([
            [1;[2];[5];[5];[1];[1]];
            [2;[3];[8];[8];[2];[2]]
        ])");

        CheckGeneratedExpressionsRejected({
            {"ChooseMembers(AsStruct(k AS id), ['id']).id", "EvaluateCode"},
            {"ChooseMembers(AsStruct(k AS id), AsList(s)).id", "EvaluateCode"},
            {"CAST(ListLength(GatherMembers(AsStruct(k AS id))) AS Int32)", "EvaluateCode"},
            {"ListHead(ListFromTuple(AsTuple(k, k + 1)))", "EvaluateCode"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(DatePartsStringTransformsMathAndYsonConversions, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, ts Timestamp, s String, u Utf8, dc Double, j Json,
                year Uint16 GENERATED ALWAYS AS (DateTime::GetYear(DateTime::Split(ts))) {mode},
                month Uint8 GENERATED ALWAYS AS (DateTime::GetMonth(ts)) {mode},
                day Uint8 GENERATED ALWAYS AS (DateTime::GetDayOfMonth(ts)) {mode},

                trimmed String GENERATED ALWAYS AS (String::Strip(s)) {mode},
                contains Bool GENERATED ALWAYS AS (String::AsciiContainsIgnoreCase(s, 'Be')) {mode},
                reversed Utf8 GENERATED ALWAYS AS (Unicode::Reverse(u)) {mode},
                bytes_reversed String GENERATED ALWAYS AS (String::Reverse(s)) {mode},

                rounded Double GENERATED ALWAYS AS (Math::Floor(dc) + Math::Ceil(dc) + Math::Abs(dc)) {mode},

                parsed_u Uint64 GENERATED ALWAYS AS (Yson::TryAsUint64(Yson2::ParseJson(j))) {mode},
                parsed_d Double GENERATED ALWAYS AS (Yson::TryAsDouble(Yson2::ParseJson(j))) {mode},
                parsed_s Utf8 GENERATED ALWAYS AS (Yson::TryAsUtf8(Yson2::ParseJson(j))) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            INSERT INTO TestTable (k, ts, s, u, dc, j) VALUES
                (1, Timestamp('2001-02-03T00:00:00Z'), ' aBe ', 'ёж'u, -1.5, Json(@@"test"@@)),
                (2, NULL, NULL, NULL, NULL, Json('18446744073709551615')),
                (3, NULL, NULL, NULL, NULL, Json('1.5'));
        )");

        fixture.Check("SELECT k, year, month, day FROM TestTable ORDER BY k;", R"([
            [1;[2001u];[2u];[3u]];
            [2;#;#;#];
            [3;#;#;#]
        ])");
        fixture.Check("SELECT k, trimmed, contains, reversed, bytes_reversed FROM TestTable ORDER BY k;", R"([
            [1;["aBe"];[%true];["жё"];[" eBa "]];
            [2;#;[%false];#;#];
            [3;#;[%false];#;#]
        ])");
        fixture.Check("SELECT k, CAST(rounded AS String) FROM TestTable ORDER BY k;", R"([
            [1;["-1.5"]];
            [2;#];
            [3;#]
        ])");
        fixture.Check(R"(
            SELECT k, parsed_u, CAST(parsed_d AS String), parsed_s FROM TestTable ORDER BY k;
        )", R"([
            [1;#;#;["test"]];
            [2;[18446744073709551615u];#;#];
            [3;#;["1.5"];#]
        ])");
    }

    Y_UNIT_TEST_TWIN(GeneratedTimestampChecksImplicitConversionAtCreate, Stored) {
        const auto makeTable = [&](TStringBuf name, TStringBuf expression) -> TString {
            return WithGeneratedColumnMode(TStringBuilder() << "CREATE TABLE " << name << R"((
                k Uint64 NOT NULL,
                g Timestamp GENERATED ALWAYS AS ()" << expression << R"() {mode},
                PRIMARY KEY (k)
            );)", Stored);
        };
        TTestFixture fixture(makeTable("TestTable", "CAST(k AS Timestamp)"),
            "INSERT INTO TestTable (k) VALUES (42ul);");
        fixture.Check("SELECT k, CAST(g AS Uint64) FROM TestTable;", "[[42u;[42u]]]");
        fixture.Rejects(makeTable("ImplicitTimestamp", "k"), "Unsafe timestamp cast restricted from SQL v1");
    }

    Y_UNIT_TEST_TWIN(GeneratedImplicitUtf8ToStringSurvivesShowCreate, Stored) {
        TTestFixture fixture(WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, s Utf8 NOT NULL, opt Utf8,
                g String NOT NULL GENERATED ALWAYS AS (s) {mode},
                g_opt String GENERATED ALWAYS AS (opt) {mode},
                PRIMARY KEY (k)
            );
        )", Stored));
        const auto ddl = fixture.ShowCreateTable("/Root/TestTable");
        UNIT_ASSERT_STRING_CONTAINS(ddl, "GENERATED ALWAYS AS (s)");
        fixture.Exec("DROP TABLE TestTable;");
        fixture.Exec(ddl);
        fixture.Exec("INSERT INTO TestTable (k, s, opt) VALUES (1, 'ёж'u, 'oak'u), (2, 'fir'u, NULL);");
        fixture.Check("SELECT k, g, g_opt FROM TestTable ORDER BY k;", R"([[1;"ёж";["oak"]];[2;"fir";#]])");
    }

    Y_UNIT_TEST_TWIN(GeneratedCollectionsFromStringColumns, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, tags String NOT NULL, query_string String NOT NULL,
                tag_count Uint64 GENERATED ALWAYS AS (
                    ListLength(ListUniqStable(String::SplitToList(tags, ',')))
                ) {mode},
                first_tag String GENERATED ALWAYS AS (ListHead(ListSort(String::SplitToList(tags, ',')))) {mode},
                rebuilt String GENERATED ALWAYS AS (Url::BuildQueryString(Url::QueryStringToList(query_string))) {mode},
                selected String GENERATED ALWAYS AS (Url::BuildQueryString(IF(k == 1,
                    Url::QueryStringToList(query_string), AsList(AsTuple('tag', tags))))) {mode},
                medium String GENERATED ALWAYS AS (
                    ListHead(DictLookup(Url::QueryStringToDict(query_string), 'utm_medium'))
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            INSERT INTO TestTable (k, tags, query_string) VALUES
                (1, 'green,blue,blue', 'utm_medium=email&campaign=spring&utm_medium=print'),
                (2, 'red', 'campaign=summer');
        )");
        fixture.Check("SELECT k, tag_count, medium FROM TestTable ORDER BY k;",
            R"([[1;[2u];["email"]];[2;[1u];#]])");
        fixture.Check("SELECT first_tag, rebuilt, selected FROM TestTable ORDER BY k;",
            R"([[["blue"];["utm_medium=email&campaign=spring&utm_medium=print"];["utm_medium=email&campaign=spring&utm_medium=print"]];
                [["red"];["campaign=summer"];["tag=red"]]])");
    }

    Y_UNIT_TEST_TWIN(GeneratedListOperationsRequireOrder, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, tags String NOT NULL,
                normalized_tag String GENERATED ALWAYS AS (
                    ListLast(ListMap(String::SplitToList(tags, ','), ($tag) -> (String::AsciiToLower($tag))))
                ) {mode},
                campaign String GENERATED ALWAYS AS (
                    ListLast(ListFilter(String::SplitToList(tags, ','), ($tag) -> (StartsWith($tag, 'campaign='))))
                ) {mode},
                last_token String GENERATED ALWAYS AS (
                    ListLast(ListFlatMap(String::SplitToList(tags, ','), ($tag) -> (String::SplitToList($tag, '='))))
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            INSERT INTO TestTable (k, tags) VALUES
                (1, 'source=Email,campaign=Summer'), (2, 'source=Web,campaign=Winter');
        )");
        fixture.Check("SELECT k, normalized_tag, campaign, last_token FROM TestTable ORDER BY k;",
            R"([[1;["campaign=summer"];["campaign=Summer"];["Summer"]];
                [2;["campaign=winter"];["campaign=Winter"];["Winter"]]])");

        CheckGeneratedExpressionsRejected({
            {"ListHead(ListReverse(YQL::Map(AsList(k, k + 1), ($x) -> ($x + 10))))",
                "list operation with unspecified order"},
            {"ListHead(ListReverse(YQL::Filter(AsList(k, k + 1), ($x) -> ($x != 2))))",
                "list operation with unspecified order"},
            {"ListHead(ListReverse(YQL::FlatMap(a, ($x) -> (AsList($x, $x + 1)))))",
                "list operation with unspecified order"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(GeneratedLookupWithPotentiallyDuplicateKeysRejected, Stored) {
        CheckGeneratedExpressionsRejected({
            {"DictLookup(AsDict(AsTuple(k, 10), AsTuple(k + 1, 20)), k)", "potentially duplicate"},
            {"DictLookup(YQL::Dict(DictType(Int32, Int32), (k, 10), (k, 20)), k)", "potentially duplicate"},
            {R"(DictLookup(YQL::@@(lambda '(key)
                (ToDict (AsList key key) (lambda '(x) x) (lambda '(x) (Int32 '1)) '('Sorted 'Hashed 'One)))
                @@(a), a))", "potentially duplicate"},
            {R"(DictLookup(YQL::@@(lambda '(key)
                (ToDict (AsList key key) (lambda '(x) x) (lambda '(x) (Int32 '1)) '('Hashed 'Many 'One)))
                @@(a), a))", "potentially duplicate"},
            {"DictLookup(ToHashedDict(AsList(AsTuple(a, 10), AsTuple(a, 20))), a)", "potentially duplicate"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(OrderedCollectionsAndLocalAggregatesAreRowDeterministic, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, copies Uint64 NOT NULL,
                first_sorted Int32 GENERATED ALWAYS AS (
                    ListHead(DictKeys(ToSortedDict(AsList(AsTuple(k + 1, 0), AsTuple(k, 0)))))
                ) {mode},
                hashed_count Uint64 GENERATED ALWAYS AS (
                    ListLength(DictKeys(ToHashedDict(AsList(AsTuple(k + 1, 0), AsTuple(k, 0)))))
                ) {mode},
                lookup_one Int32 GENERATED ALWAYS AS (DictLookup(AsDict(AsTuple(1, k)), 1)) {mode},

                repeated_sum Int32 GENERATED ALWAYS AS (CAST(ListSum(ListReplicate(k, copies)) AS Int32)) {mode},
                set_size Uint64 GENERATED ALWAYS AS (DictLength(ToSet(AsList(k, k, k + 1)))) {mode},
                literal_set_size Uint64 GENERATED ALWAYS AS (DictLength(AsSet(k, k, k + 1))) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, copies) VALUES (1, 3ul), (2, 1ul);");

        fixture.Check("SELECT k, first_sorted, hashed_count, lookup_one FROM TestTable ORDER BY k;", R"([
            [1;[1];[2u];[1]];
            [2;[2];[2u];[2]]
        ])");
        fixture.Rejects(WithGeneratedColumnMode(R"(
            CREATE TABLE HashIteration (
                k Int32 NOT NULL,
                first_key Int32 GENERATED ALWAYS AS (
                    ListHead(DictKeys(ToHashedDict(AsList(AsTuple(k + 1, 0), AsTuple(k, 0)))))
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "DictKeys");

        fixture.Rejects(GeneratedColumnDDL(R"(
            YQL::@@(lambda '(key)
                (Head (DictKeys (ToDict (AsList key (+ key (Int32 '1)))
                    (lambda '(item) item) (lambda '(item) (Void)) '('Sorted 'Hashed 'One))))
            )@@(k)
        )", Stored), "DictKeys with unspecified order");

        fixture.Check("SELECT k, repeated_sum FROM TestTable ORDER BY k;", "[[1;[3]];[2;[2]]]");
        CheckGeneratedExpressionsRejected({
            {"CAST(ListAggregate(AsList(k, k + 1), AggregationFactory('Sum')) AS Int32)", "uses an aggregate function"},
            {"CAST(ListIndexOf(AsList(k + 1, k, k + 2, k), k) AS Int32)", "unspecified order"},
        }, Stored);
        fixture.Check("SELECT k, set_size, literal_set_size FROM TestTable ORDER BY k;", "[[1;[2u];[2u]];[2;[2u];[2u]]]");
    }

    Y_UNIT_TEST_TWIN(GeneratedListReducersUseMultipleColumns, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, online Int32 NOT NULL, retail Int32 NOT NULL,
                total Int32 GENERATED ALWAYS AS (CAST(ListSum(AsList(online, retail)) AS Int32)) {mode},
                minimum Int32 GENERATED ALWAYS AS (ListMin(AsList(online, retail))) {mode},
                maximum Int32 GENERATED ALWAYS AS (ListMax(AsList(online, retail))) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, online, retail) VALUES (1, 8, 3), (2, 0, 4);");
        fixture.Check("SELECT k, total, minimum, maximum FROM TestTable ORDER BY k;",
            "[[1;[11];[3];[8]];[2;[4];[0];[4]]]");
    }

    Y_UNIT_TEST_TWIN(FloatingPointMinMax, Stored) {
        TTestFixture fixture(WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, f Float NOT NULL, d Double NOT NULL,
                scalar_min Float GENERATED ALWAYS AS (YQL::Min(f, 1.5f)) {mode},
                scalar_max Double GENERATED ALWAYS AS (YQL::Max(d, 1.5)) {mode},
                aggr_min Float GENERATED ALWAYS AS (YQL::AggrMin(f, 1.5f)) {mode},
                aggr_max Double GENERATED ALWAYS AS (YQL::AggrMax(d, 1.5)) {mode},
                list_min Double GENERATED ALWAYS AS (ListMin(AsList(d, 1.5))) {mode},
                list_max Float GENERATED ALWAYS AS (ListMax(AsList(f, 1.5f))) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "INSERT INTO TestTable (k, f, d) VALUES (1, -2.5f, 4.5), (2, 4.5f, -2.5);");
        fixture.Check("SELECT scalar_min, scalar_max, aggr_min, aggr_max, list_min, list_max FROM TestTable ORDER BY k;",
            "[[[-2.5];[4.5];[-2.5];[4.5];[1.5];[1.5]];[[1.5];[1.5];[1.5];[1.5];[-2.5];[4.5]]]");
    }

    Y_UNIT_TEST_TWIN(GeneratedStringAndDigestFunctionsAreRowLocal, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, s String,
                equals_ignore_case Bool GENERATED ALWAYS AS (String::AsciiEqualsIgnoreCase(s, 'abc')) {mode},
                starts_ignore_case Bool GENERATED ALWAYS AS (String::AsciiStartsWithIgnoreCase(s, 'ab')) {mode},
                replaced String GENERATED ALWAYS AS (String::ReplaceAll(s, 'A', 'x')) {mode},
                hex String GENERATED ALWAYS AS (String::HexEncode(s)) {mode},
                base64 String GENERATED ALWAYS AS (String::Base64Encode(s)) {mode},
                md5 String GENERATED ALWAYS AS (Digest::Md5Raw(s)) {mode},
                sha1 String GENERATED ALWAYS AS (Digest::Sha1(s)) {mode},
                sha512 String GENERATED ALWAYS AS (Digest::Sha512(s)) {mode},
                fingerprint Uint64 GENERATED ALWAYS AS (Digest::FarmHashFingerprint64(s)) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, s) VALUES (1, 'ABC'), (2, 'z');");

        fixture.Check(R"(
            SELECT k, equals_ignore_case, starts_ignore_case, replaced, hex, base64,
                md5 = Digest::Md5Raw(s), sha1 = Digest::Sha1(s), sha512 = Digest::Sha512(s),
                fingerprint = Digest::FarmHashFingerprint64(s) FROM TestTable ORDER BY k;
        )", R"([
            [1;[%true];[%true];["xBC"];["414243"];["QUJD"];[%true];[%true];[%true];[%true]];
            [2;[%false];[%false];["z"];["7A"];["eg=="];[%true];[%true];[%true];[%true]]
        ])");
    }

    Y_UNIT_TEST_TWIN(DatePartsAndYsonContainerAccessUseRowValues, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, ts Timestamp, doc Json,
                hour_of_day Uint8 GENERATED ALWAYS AS (DateTime::GetHour(ts)) {mode},
                weekday Uint8 GENERATED ALWAYS AS (DateTime::GetDayOfWeek(ts)) {mode},
                week Uint8 GENERATED ALWAYS AS (DateTime::GetWeekOfYear(ts)) {mode},

                list_size Uint64 GENERATED ALWAYS AS (ListLength(Yson::TryAsList(Yson2::ParseJson(doc)))) {mode},
                dict_size Uint64 GENERATED ALWAYS AS (DictLength(Yson::TryAsDict(Yson2::ParseJson(doc)))) {mode},
                first_tag String GENERATED ALWAYS AS (
                    ListHead(ListMap(Yson::TryAsList(Yson2::ParseJson(doc)), ($tag) -> (Yson2::AsString($tag))))
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            INSERT INTO TestTable (k, ts, doc) VALUES
                (1, Timestamp('2001-02-03T04:05:06Z'), Json('["blue","green"]')),
                (2, NULL, Json(@@{"a":1}@@)),
                (3, NULL, Json('42'));
        )");

        fixture.Check("SELECT k, hour_of_day, weekday, week FROM TestTable ORDER BY k;", R"([
            [1;[4u];[6u];[5u]];
            [2;#;#;#];
            [3;#;#;#]
        ])");
        fixture.Check("SELECT k, list_size, dict_size, first_tag FROM TestTable ORDER BY k;", R"([
            [1;[2u];#;["blue"]];
            [2;#;[1u];#];
            [3;#;#;#]
        ])");
    }

    Y_UNIT_TEST_TWIN(JsonQueryAcceptsBinaryDocumentInput, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, doc JsonDocument,
                g JsonDocument GENERATED ALWAYS AS (JSON_QUERY(doc, '$' NULL ON ERROR)) {mode},
                checked JsonDocument GENERATED ALWAYS AS (
                    JSON_QUERY(YQL::FromBytes(ToBytes(doc), AsAtom('JsonDocument')), '$' NULL ON ERROR)
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, doc) VALUES (1, JsonDocument('[1]')), (2, NULL);");

        fixture.Check("SELECT k, CAST(g AS String), CAST(checked AS String) FROM TestTable ORDER BY k;",
            R"([[1;["[1]"];["[1]"]];[2;#;#]])");
    }

    Y_UNIT_TEST_TWIN(JsonExpressionsWithDomainErrorsAreAllowed, Stored) {
        CheckGeneratedColumnsAccepted({
            {R"(
                IF(JSON_QUERY(CAST(s AS Json), 'strict $v' PASSING CAST(s AS Float) AS v
                    WITH UNCONDITIONAL ARRAY WRAPPER NULL ON ERROR) IS NULL, 0, 1)
            )"},
            {R"(
                IF(JSON_QUERY(CAST(s AS Json), 'strict $v' PASSING Double('nan') AS v
                    WITH UNCONDITIONAL ARRAY WRAPPER NULL ON ERROR) IS NULL, 0, 1)
            )"},
            {"CAST(JSON_VALUE(CAST(s AS Json), '$.a' RETURNING Uint8 DEFAULT 256 ON ERROR) AS Int32)"},
            {"CAST(JSON_VALUE(CAST(s AS Json), '$.a' RETURNING Uint8 DEFAULT -1 ON ERROR) AS Int32)"},
            {"JSON_VALUE(CAST(s AS Json), '$.a' RETURNING Int32 DEFAULT s ON ERROR)"},
            {R"(
                IF(YQL::JsonExists(CAST(s AS Json), COALESCE(CAST(s AS Utf8), '$'u), EmptyDict(), Just(FALSE)), 1, 0)
            )"},
            {"IF(Json2::CompilePath(COALESCE(CAST(s AS Utf8), '$'u)) IS NULL, 0, 1)"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(JsonQueryAcceptsRowPassingValues, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                doc Json,
                d Double,
                g JsonDocument GENERATED ALWAYS AS (
                    JSON_QUERY(doc, 'strict $v' PASSING k AS v WITH UNCONDITIONAL ARRAY WRAPPER NULL ON ERROR)
                ) {mode},
                fractional JsonDocument GENERATED ALWAYS AS (
                    JSON_QUERY(doc, 'strict $v' PASSING d AS v WITH UNCONDITIONAL ARRAY WRAPPER NULL ON ERROR)
                ) {mode},
                negative JsonDocument GENERATED ALWAYS AS (
                    JSON_QUERY(doc, 'strict $v' PASSING -2.5 AS v WITH UNCONDITIONAL ARRAY WRAPPER NULL ON ERROR)
                ) {mode},
                float_literal JsonDocument GENERATED ALWAYS AS (
                    JSON_QUERY(doc, 'strict $v' PASSING Float('3.5') AS v WITH UNCONDITIONAL ARRAY WRAPPER NULL ON ERROR)
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "UPSERT INTO TestTable (k, doc, d) VALUES (1, Json('{}'), 1.5);");
        fixture.Check(R"(
            SELECT CAST(FromBytes(ToBytes(g), JsonDocument) AS String), CAST(fractional AS String),
                CAST(negative AS String), CAST(float_literal AS String) FROM TestTable;
        )", R"([[["[1]"];["[1.5]"];["[-2.5]"];["[3.5]"]]])");
    }

    Y_UNIT_TEST_TWIN(JsonAccessIsRowDeterministic, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                doc Json,
                has_key Bool GENERATED ALWAYS AS (doc['a'] IS NOT NULL) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl);

        fixture.Exec(R"(
            UPSERT INTO TestTable (k, doc) VALUES
                (1, Json(@@{"a":1}@@)),
                (2, Json(@@{"b":2}@@)),
                (3, NULL);
        )");

        fixture.Check("SELECT k, has_key FROM TestTable ORDER BY k;", "[[1;[%true]];[2;[%false]];[3;[%false]]]");
    }

    Y_UNIT_TEST_TWIN(ParseJsonAcceptsJsonAndStringArguments, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, doc Json, raw String,
                has_document Bool GENERATED ALWAYS AS (Yson2::ParseJson(doc) IS NOT NULL) {mode},
                has_valid_text Bool GENERATED ALWAYS AS (Yson2::ParseJson(CAST(raw AS Json)) IS NOT NULL) {mode},
                has_raw_document Bool GENERATED ALWAYS AS (Yson2::ParseJson(raw) IS NOT NULL) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        const TString seed = R"(
            UPSERT INTO TestTable (k, doc, raw) VALUES (1, Json(@@{"a":1}@@), '{"a":1}'), (2, NULL, NULL);
        )";

        for (const bool disablePgCompatibility : {false, true}) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableFeatureFlags()->SetDisablePgCompatibility(disablePgCompatibility);
            TTestFixture fixture(ddl, seed, appConfig);

            fixture.Check("SELECT k, has_document, has_valid_text, has_raw_document FROM TestTable ORDER BY k;",
                "[[1;[%true];[%true];[%true]];[2;[%false];[%false];[%false]]]");
        }
    }

    Y_UNIT_TEST_TWIN(GeneratedQueryAndJsonPayloadsUseRowColumns, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, locale String NOT NULL,
                query_string String GENERATED ALWAYS AS (
                    Url::BuildQueryString(AsList(AsTuple('id', CAST(k AS String)), AsTuple('locale', locale)))
                ) {mode},
                payload Json GENERATED ALWAYS AS (
                    Yson2::SerializeJson(Yson2::From(AsStruct(k AS id, locale AS locale)))
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, "INSERT INTO TestTable (k, locale) VALUES (1, 'en'), (2, 'fr');");
        fixture.Check(R"(
            SELECT k, query_string, JSON_VALUE(payload, '$.id' RETURNING Int32), JSON_VALUE(payload, '$.locale')
            FROM TestTable ORDER BY k;
        )", R"([[1;["id=1&locale=en"];[1];["en"]];[2;["id=2&locale=fr"];[2];["fr"]]])");

        CheckGeneratedExpressionsRejected({
            {R"(
                CAST(Length(Url::BuildQueryString(
                    Url::QueryStringToDict(COALESCE(s, ''))
                )) AS Int32)
            )", "determinism contract for UDF Url.BuildQueryString"},
            {R"(
                (($unused) -> (0))(Url::BuildQueryString(Url::QueryStringToDict(COALESCE(s, ''))))
            )", "determinism contract for UDF Url.BuildQueryString"},
            {R"(
                (($text) -> {
                    $encode = ($pairs) -> (Url::BuildQueryString($pairs));
                    RETURN CAST(Length($encode(Url::QueryStringToList($text))) AS Int32)
                        + (($unused) -> (0))($encode(Url::QueryStringToDict($text)));
                })(COALESCE(s, ''))
            )", "determinism contract for UDF Url.BuildQueryString"},
            {R"(
                CAST(Length(Url::BuildQueryString(Url::QueryStringToList(CAST(RandomNumber(k) AS String)))) AS Int32)
            )", "non-repeatable operation: RandomNumber"},
        }, Stored);
    }

    Y_UNIT_TEST_TWIN(JsonValueAcceptsNullAndDefaultHandlers, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                doc Json,
                zero_fallback Uint8 GENERATED ALWAYS AS (
                    JSON_VALUE(doc, '$.a' RETURNING Uint8 DEFAULT 0 ON ERROR)
                ) {mode},
                max_fallback Uint8 GENERATED ALWAYS AS (
                    JSON_VALUE(doc, '$.a' RETURNING Uint8 DEFAULT 255 ON ERROR)
                ) {mode},
                min_fallback Int8 GENERATED ALWAYS AS (
                    JSON_VALUE(doc, '$.a' RETURNING Int8 DEFAULT -128 ON ERROR)
                ) {mode},
                row_fallback Uint8 GENERATED ALWAYS AS (
                    JSON_VALUE(doc, '$.a' RETURNING Uint8 DEFAULT k ON ERROR)
                ) {mode},
                matched Int32 GENERATED ALWAYS AS (
                    JSON_VALUE(doc, '$.a ? (@ == $x)' PASSING k AS x RETURNING Int32 NULL ON EMPTY DEFAULT k ON ERROR)
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl, R"(
            UPSERT INTO TestTable (k, doc) VALUES
                (1, Json(@@{"a":"bad"}@@)),
                (2, Json(@@{"a":3}@@)),
                (3, Json(@@{"a":3}@@));
        )");

        fixture.Check("SELECT k, zero_fallback, max_fallback, min_fallback, row_fallback FROM TestTable ORDER BY k;", R"([
            [1;[0u];[255u];[-128];[1u]];
            [2;[3u];[3u];[3];[3u]];
            [3;[3u];[3u];[3];[3u]]
        ])");
        fixture.Check("SELECT k, matched FROM TestTable WHERE k >= 2 ORDER BY k;", "[[2;#];[3;[3]]]");
    }

    Y_UNIT_TEST_TWIN(JsonExistsIsRowDeterministic, Stored) {
        const TString ddl = WithGeneratedColumnMode(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                doc Json,
                binary_doc JsonDocument,
                a Bool GENERATED ALWAYS AS (
                    JSON_EXISTS(doc, '$.n ? (@ == $x)' PASSING k AS x UNKNOWN ON ERROR)
                ) {mode},
                b Bool GENERATED ALWAYS AS (
                    JSON_EXISTS(binary_doc, '$.n ? (@ == $x)' PASSING k AS x FALSE ON ERROR)
                ) {mode},
                PRIMARY KEY (k)
            );
        )", Stored);
        TTestFixture fixture(ddl);
        fixture.Exec(R"(
            UPSERT INTO TestTable (k, doc, binary_doc) VALUES
                (1, Json(@@{"n":1}@@), JsonDocument(@@{"n":1}@@)),
                (2, Json(@@{"n":1}@@), JsonDocument(@@{"n":1}@@)),
                (3, NULL, NULL);
        )");
        fixture.Check("SELECT k, a, b FROM TestTable ORDER BY k;",
            "[[1;[%true];[%true]];[2;[%false];[%false]];[3;#;#]]");
    }

    Y_UNIT_TEST_TWIN(PgFunctionsAreRejectedInGeneratedColumns, Stored) {
        const auto config = GeneratedColumnsPgAppConfig();
        CheckGeneratedExpressionsRejected({
            {"IF(FormatType(TypeOf(Pg::abs(ToPg(k)))) IS NULL, 0, k)", "does not support PostgreSQL function abs"},
            {R"(
                (($key) -> {
                    $number = PgProc::abs(ToPg($key));
                    RETURN IF(FormatType(TypeOf($number)) IS NULL, 0, $key);
                })(k)
            )", "does not support PostgreSQL function abs"},
            {"IF(FormatType(TypeOf(SimplePg::round(CAST(k AS Double)))) IS NULL, 0, k)",
                "does not support PostgreSQL function round"},
            {"IF(FormatType(TypeOf(PgAgg::count())) IS NULL, 0, 1)", "does not support PostgreSQL function count"},
            {"IF(FormatType(TypeOf(ListAggregate(AsList(ToPg(k)), AggregationFactory('Pg::max')))) IS NULL, 0, k)",
                "does not support PostgreSQL function max"},
            {R"(
                IF(FormatType(YQL::@@(block '(
                    (let f 'SimplePg.round)
                    (return (TypeOf (Udf f)))
                ))@@) IS NULL, 0, k)
            )", "does not support PostgreSQL function round"},
            {"FromPg(Pg::abs(ToPg(k)))", "does not support PostgreSQL function abs"},
            {"FromPg(CAST(ToPg(CAST(k AS Double)) AS PgInt4))", "no determinism contract"},
            {"FromPg(PgCall('abs', ToPg(k)))", "does not support PostgreSQL function abs"},
            {"CAST(SimplePg::round(CAST(k AS Double)) AS Int32)",
                "does not support PostgreSQL function round"},
            {"(($value, $unused) -> ($value))(k, Pg::abs(ToPg(k)))",
                "does not support PostgreSQL function abs"},
            {"(($value) -> { $_unused = Pg::random(); RETURN $value; })(k)",
                "does not support PostgreSQL function random"},
            {R"(
                YQL::@@(block '(
                    (let f 'random)
                    (let unused (PgCall f '()))
                    (return (Int32 '1))
                ))@@
            )", "does not support PostgreSQL function PgCall"},
            {R"(
                YQL::IfPresent(NULL, ($unused) -> (IF(Pg::clock_timestamp() IS NOT NULL, 1, 0)), k)
            )", "does not support PostgreSQL function clock_timestamp"},
        }, Stored, config);

        CheckGeneratedColumnRejected(WithGeneratedColumnMode(R"(
            CREATE TABLE RandomDependent (
                k Int32 NOT NULL,
                g Int32 GENERATED ALWAYS AS (CAST(Pg::random() AS Int32)) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "random", config);
    }

    Y_UNIT_TEST_TWIN(CreateValidatesEachGeneratedExpression, Stored) {
        TTestFixture fixture("CREATE TABLE Seed (k Uint64, PRIMARY KEY (k));");
        const auto ddl = [&](TStringBuf secondExpression) {
            return WithGeneratedColumnMode(TStringBuilder() << "CREATE TABLE TestTable (k Uint64 NOT NULL, "
                << "first_generated Uint64 AS (k + 1ul) {mode}, second_generated Uint64 AS ("
                << secondExpression << ") {mode}, PRIMARY KEY (k));", Stored);
        };

        const auto unknown = fixture.Rejects(ddl("NoSuchGeneratedFunction(k)"), "Unknown builtin: NoSuchGeneratedFunction");
        UNIT_ASSERT_STRING_CONTAINS(unknown, "generated column second_generated");

        const auto badType = fixture.Rejects(ddl("ListLength(k)"), "Expected (optional) list or dict type, but got: Uint64");
        UNIT_ASSERT_STRING_CONTAINS(badType, "generated column second_generated");

        fixture.Rejects(ddl("RandomNumber(k)"), "Generated column second_generated expression must be deterministic, "
            "but it contains a non-repeatable operation: RandomNumber");
        fixture.Exec(ddl("k + 2ul"));
    }

    Y_UNIT_TEST(DeterminismErrorNamesColumnAndFunction) {
        const TString ddl = R"(--!ansi_lexer
CREATE TABLE TestTable (
    k Int32 NOT NULL,
    "первый" Int32 AS (k +
        CAST(RandomNumber(k) AS Int32)) STORED,
    PRIMARY KEY (k)
);)";
        CheckGeneratedColumnRejected(ddl,
            "Generated column первый expression must be deterministic, but it contains a non-repeatable operation: RandomNumber");
    }

    Y_UNIT_TEST_TWIN(JsonExistsChecksPassingExpressions, Stored) {
        CheckGeneratedExpressionsRejected({
            {R"(
                IF(JSON_EXISTS(CAST(s AS Json), '$.n ? (@ == $x)' PASSING RandomNumber(k) AS x), 1, 0)
            )", "contains a non-repeatable operation: RandomNumber"},
            {R"(
                IF(JSON_EXISTS(CAST(s AS JsonDocument), '$.n ? (@ == $x)' PASSING UnknownModule::Score(k) AS x), 1, 0)
            )", "no determinism contract for UDF UnknownModule.Score"},
        }, Stored);
    }

    Y_UNIT_TEST(TypeMismatchRejected) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32,
                v Int32 GENERATED ALWAYS AS (CAST(k AS String)) STORED,
                PRIMARY KEY (k)
            );
        )",
            "type mismatch");
    }

    Y_UNIT_TEST(NotNullOptionalExprRejected) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v1 Int32,
                v Int32 NOT NULL GENERATED ALWAYS AS (v1 + 1) STORED,
                PRIMARY KEY (k)
            );
        )",
            "is declared NOT NULL, but its expression can evaluate to NULL");
    }

    Y_UNIT_TEST(NotNullJsonExistsRejected) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Json,
                hasKey Bool NOT NULL GENERATED ALWAYS AS (JSON_EXISTS(v, "$.key" UNKNOWN ON ERROR)) STORED,
                PRIMARY KEY (k)
            );
        )",
            "is declared NOT NULL, but its expression can evaluate to NULL");
    }

    Y_UNIT_TEST(NotNullFailingCastRejected) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                s String NOT NULL,
                n Int32 NOT NULL GENERATED ALWAYS AS (CAST(s AS Int32)) STORED,
                PRIMARY KEY (k)
            );
        )",
            "is declared NOT NULL, but its expression can evaluate to NULL");
    }
    Y_UNIT_TEST(NullableOptionalExprAccepted) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Json,
                hasKey Bool GENERATED ALWAYS AS (JSON_EXISTS(v, "$.key" UNKNOWN ON ERROR)) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec(R"(
            UPSERT INTO TestTable (k, v) VALUES
                (1, CAST(@@{"key": 1}@@ AS Json)),
                (2, CAST(@@{"other": 1}@@ AS Json)),
                (3, NULL);
        )");

        // A NULL document yields a NULL value, which a nullable column stores
        fixture.Check("SELECT k, hasKey FROM TestTable ORDER BY k;", "[[1;[%true]];[2;[%false]];[3;#]]");
    }

    Y_UNIT_TEST(GeneratedColumnStoredPersisted) {
        CheckGeneratedColumnPersisted({R"(
            CREATE TABLE TestTable (
                k Int32,
                v Int32 GENERATED ALWAYS AS (k + 1) STORED,
                PRIMARY KEY (k)
            );
        )"},
            /* expectStored */ true);
    }

    Y_UNIT_TEST(SuppliedValueRejected) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32,
                v Int32 GENERATED ALWAYS AS (k + 1) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Rejects("UPSERT INTO TestTable (k, v) VALUES (1, 99);", "cannot be set explicitly");
    }

    Y_UNIT_TEST(TtlOnStoredColumnChecksType) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32,
                base String,
                ts String GENERATED ALWAYS AS (base) STORED,
                PRIMARY KEY (k)
            ) WITH (TTL = Interval("PT1H") ON ts);
        )",
            "Unsupported column type");
    }

    Y_UNIT_TEST(BulkUpsertRejected) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto queryClient = kikimr.GetQueryClient();
        auto tableClient = kikimr.GetTableClient();

        {
            auto result = queryClient
                              .ExecuteQuery(R"(
                CREATE TABLE `/Root/TestTable` (
                    k Int32 NOT NULL,
                    v Int32 GENERATED ALWAYS AS (k + 1) STORED,
                    PRIMARY KEY (k)
                );
            )",
                                  TTxControl::NoTx())
                              .GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto rowsBuilder = NYdb::TValueBuilder();
            rowsBuilder.BeginList();
            rowsBuilder.AddListItem().BeginStruct().AddMember("k").Int32(1).EndStruct();
            rowsBuilder.EndList();

            auto result = tableClient.BulkUpsert("/Root/TestTable", rowsBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), "bulk upsert on a STORED generated table must be rejected");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "STORED generated");
        }
    }

    Y_UNIT_TEST(DependencyDropRejected) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32,
                a Int32,
                v Int32 GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Rejects("ALTER TABLE TestTable DROP COLUMN a;", "used by generated column");
    }

    Y_UNIT_TEST_TWIN(UpdateSetGeneratedRejected, AddGeneratedByAlter) {
        TTestFixture fixture(AddGeneratedByAlter ? EGeneratedColumnSetup::AlterTable : EGeneratedColumnSetup::CreateTable, MultiGeneratedSeed);

        fixture.Rejects("UPDATE TestTable SET g1 = 5 WHERE k = 1;", "cannot be set explicitly");
        fixture.Rejects("UPDATE TestTable SET g2 = 5 WHERE k = 1;", "cannot be set explicitly");

        // Nothing was written
        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[1];[2];[3];[4];[3];[23]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateSetGeneratedWithDependencyRejected) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed);

        fixture.Rejects("UPDATE TestTable SET a = 5, g1 = 5 WHERE k = 1;", "cannot be set explicitly");
        fixture.Rejects("UPDATE TestTable SET d = 5, g2 = 5 WHERE k = 1;", "cannot be set explicitly");
        fixture.Rejects("UPDATE TestTable SET g1 = 1, g2 = 2 WHERE k = 1;", "cannot be set explicitly");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[1];[2];[3];[4];[3];[23]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST_TWIN(UpdateSetOneDependency, AddGeneratedByAlter) {
        TTestFixture fixture(AddGeneratedByAlter ? EGeneratedColumnSetup::AlterTable : EGeneratedColumnSetup::CreateTable, MultiGeneratedSeed);

        // g1 = COALESCE(10, 0) + COALESCE(2, 0) = 12, g2 untouched (b, c unchanged) = 23
        fixture.Exec("UPDATE TestTable SET a = 10 WHERE k = 1;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[10];[2];[3];[4];[12];[23]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST_TWIN(UpdateSetAllDependencies, AddGeneratedByAlter) {
        TTestFixture fixture(AddGeneratedByAlter ? EGeneratedColumnSetup::AlterTable : EGeneratedColumnSetup::CreateTable, MultiGeneratedSeed);

        // g1 = 5 + 6 = 11, g2 = 6*10 + 7 = 67
        fixture.Exec("UPDATE TestTable SET a = 5, b = 6, c = 7 WHERE k = 1;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[5];[6];[7];[4];[11];[67]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateSetSharedDependency) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed);

        // g1 = 1 + 7 = 8, g2 = 7*10 + 3 = 73
        fixture.Exec("UPDATE TestTable SET b = 7 WHERE k = 1;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[1];[7];[3];[4];[8];[73]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateSetIndependentDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed);

        // g1 = 4 + 2 = 6, g2 = 2*10 + 9 = 29
        fixture.Exec("UPDATE TestTable SET a = 4, c = 9 WHERE k = 1;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[4];[2];[9];[4];[6];[29]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST_TWIN(UpdateSetNonDependency, AddGeneratedByAlter) {
        TTestFixture fixture(AddGeneratedByAlter ? EGeneratedColumnSetup::AlterTable : EGeneratedColumnSetup::CreateTable, MultiGeneratedSeed);

        fixture.Exec("UPDATE TestTable SET d = 42 WHERE k = 1;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[1];[2];[3];[42];[3];[23]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST_TWIN(UpdateSetDependencyToNull, AddGeneratedByAlter) {
        TTestFixture fixture(AddGeneratedByAlter ? EGeneratedColumnSetup::AlterTable : EGeneratedColumnSetup::CreateTable, MultiGeneratedSeed);

        // g1 = 1 + 0 = 1, g2 = 0*10 + 3 = 3
        fixture.Exec("UPDATE TestTable SET b = NULL WHERE k = 1;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[1];#;[3];[4];[1];[3]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateWhereDependency) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed);

        // Matches k=1 only. g1 = 10 + 2 = 12, g2 = 23
        fixture.Exec("UPDATE TestTable SET a = 10 WHERE b = 2;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[10];[2];[3];[4];[12];[23]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateWhereGenerated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed);

        // g1 == 3 matches k=1 only. g1 = 10 + 2 = 12, g2 = 23
        fixture.Exec("UPDATE TestTable SET a = 10 WHERE g1 = 3;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[10];[2];[3];[4];[12];[23]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateWhereGeneratedAndDependency) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed);

        // g1 = 3 unchanged (a, b untouched), g2 = 2*10 + 9 = 29
        fixture.Exec("UPDATE TestTable SET c = 9 WHERE g1 = 3 AND b = 2;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[1];[2];[9];[4];[3];[29]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateWhereGeneratedSetSharedDependency) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed);

        // WHERE sees the old g2 == 23; after the write g1 = 1 + 7 = 8, g2 = 7*10 + 3 = 73
        fixture.Exec("UPDATE TestTable SET b = 7 WHERE g2 = 23;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[1];[7];[3];[4];[8];[73]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateWhereGeneratedNoMatch) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed);

        fixture.Exec("UPDATE TestTable SET a = 10 WHERE g1 = 999;");

        fixture.Check(MultiGeneratedSelect,
            TStringBuilder() << "[[1;[1];[2];[3];[4];[3];[23]];" << MultiGeneratedUntouchedRow << "]");
    }

    Y_UNIT_TEST(UpdateWithIndexOnGenerated) {
        TTestFixture fixture(IndexedGeneratedTableDDL);
        fixture.Exec("UPSERT INTO TestTable (k, a, b) VALUES (1, 1, 2);");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 3;", "[[1;[3]]]");

        // g1 = 10 + 2 = 12
        fixture.Exec("UPDATE TestTable SET a = 10 WHERE k = 1;");

        fixture.Check("SELECT k, a, b, g1 FROM TestTable ORDER BY k;", "[[1;[10];[2];[12]]]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 3;", "[]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 12;", "[[1;[12]]]");
    }

    Y_UNIT_TEST(UpdateReturningStarNoGeneratedUpdate) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPDATE TestTable SET d = 55 WHERE k < 3 RETURNING *;",
            MultiGeneratedStarOrderSelect,
            "[[[1];[2];[3];[55];[3];[23];1];[[4];[5];[6];[55];[9];[56];2]]");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[1];[2];[3];[55];[3];[23]];[2;[4];[5];[6];[55];[9];[56]];" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateReturningStarWithGeneratedUpdate) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // g1 = 100 + b, g2 untouched
        fixture.CheckReturning(
            "UPDATE TestTable SET a = 100 WHERE k < 3 RETURNING *;",
            MultiGeneratedStarOrderSelect,
            "[[[100];[2];[3];[100];[102];[23];1];[[100];[5];[6];[100];[105];[56];2]]");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[100];[2];[3];[100];[102];[23]];[2;[100];[5];[6];[100];[105];[56]];"
            << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateReturningAllColumnsListed) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // b feeds both: g1 = a + 50, g2 = 50*10 + c
        fixture.CheckReturning(
            "UPDATE TestTable SET b = 50 WHERE k < 3 RETURNING k, a, b, c, d, g1, g2;",
            "SELECT k, a, b, c, d, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[1];[50];[3];[100];[51];[503]];[2;[4];[50];[6];[100];[54];[506]]]");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[1];[50];[3];[100];[51];[503]];[2;[4];[50];[6];[100];[54];[506]];"
            << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateReturningGeneratedUpdated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPDATE TestTable SET a = 100 WHERE k < 3 RETURNING k, g1;",
            "SELECT k, g1 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[102]];[2;[105]]]");
    }

    Y_UNIT_TEST(UpdateReturningGeneratedNotUpdated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPDATE TestTable SET d = 55 WHERE k < 3 RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[3];[23]];[2;[9];[56]]]");
    }

    Y_UNIT_TEST(UpdateReturningDependenciesUpdatedAndNot) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPDATE TestTable SET a = 100 WHERE k < 3 RETURNING k, a, b, g1;",
            "SELECT k, a, b, g1 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[100];[2];[102]];[2;[100];[5];[105]]]");
    }

    Y_UNIT_TEST(UpdateReturningOneOfTwoGenerated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPDATE TestTable SET a = 100 WHERE k < 3 RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[102];[23]];[2;[105];[56]]]");
    }

    Y_UNIT_TEST_TWIN(UpdateReturningBothGeneratedSharedDependency, AddGeneratedByAlter) {
        TTestFixture fixture(AddGeneratedByAlter ? EGeneratedColumnSetup::AlterTable : EGeneratedColumnSetup::CreateTable, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPDATE TestTable SET b = 50 WHERE k < 3 RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[51];[503]];[2;[54];[506]]]");
    }

    Y_UNIT_TEST(UpdateReturningBothGeneratedIndependentDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPDATE TestTable SET a = 100, c = 77 WHERE k < 3 RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[102];[97]];[2;[105];[127]]]");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[100];[2];[77];[100];[102];[97]];[2;[100];[5];[77];[100];[105];[127]];"
            << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateReturningNoGeneratedColumns) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPDATE TestTable SET d = 55 WHERE k < 3 RETURNING k, d;",
            "SELECT k, d FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[55]];[2;[55]]]");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[1];[2];[3];[55];[3];[23]];[2;[4];[5];[6];[55];[9];[56]];" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateWhereGeneratedWithIndex) {
        TTestFixture fixture(IndexedGeneratedTableDDL);
        fixture.Exec("UPSERT INTO TestTable (k, a, b) VALUES (1, 1, 2), (2, 5, 5);");

        fixture.Exec("UPDATE TestTable SET b = 7 WHERE g1 = 3;");

        fixture.Check("SELECT k, a, b, g1 FROM TestTable ORDER BY k;", "[[1;[1];[7];[8]];[2;[5];[5];[10]]]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 3;", "[]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 8;", "[[1;[8]]]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 10;", "[[2;[10]]]");
    }

    Y_UNIT_TEST(UpdateOnGeneratedRejected) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Rejects("UPDATE TestTable ON (k, g1) VALUES (1, 5);", "cannot be set explicitly");
        fixture.Rejects("UPDATE TestTable ON (k, a, g2) VALUES (1, 5, 5);", "cannot be set explicitly");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow2, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST_TWIN(UpdateOnOneDependency, AddGeneratedByAlter) {
        TTestFixture fixture(AddGeneratedByAlter ? EGeneratedColumnSetup::AlterTable : EGeneratedColumnSetup::CreateTable, MultiGeneratedSeed3);

        // g1 = 10 + 2 = 12, g2 = 2*10 + 3 = 23
        fixture.Exec("UPDATE TestTable ON (k, a) VALUES (1, 10);");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[10];[2];[3];[100];[12];[23]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnAllDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // g1 = 5 + 6 = 11, g2 = 6*10 + 7 = 67
        fixture.Exec("UPDATE TestTable ON (k, a, b, c) VALUES (1, 5, 6, 7);");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[5];[6];[7];[100];[11];[67]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnSharedDependency) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // g1 = 1 + 7 = 8, g2 = 7*10 + 3 = 73
        fixture.Exec("UPDATE TestTable ON (k, b) VALUES (1, 7);");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[1];[7];[3];[100];[8];[73]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnIndependentDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // g1 = 4 + 2 = 6, g2 = 2*10 + 9 = 29
        fixture.Exec("UPDATE TestTable ON (k, a, c) VALUES (1, 4, 9);");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[4];[2];[9];[100];[6];[29]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnNonDependency) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("UPDATE TestTable ON (k, d) VALUES (1, 42);");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[1];[2];[3];[42];[3];[23]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnDependencyToNull) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // g1 = 1 + 0 = 1, g2 = 0*10 + 3 = 3
        fixture.Exec("UPDATE TestTable ON (k, b) VALUES (1, NULL);");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[1];#;[3];[100];[1];[3]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnMultipleRows) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // k=1: g1 = 10 + 2 = 12, k=2: g1 = 20 + 5 = 25
        fixture.Exec("UPDATE TestTable ON (k, a) VALUES (1, 10), (2, 20);");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[10];[2];[3];[100];[12];[23]];[2;[20];[5];[6];[100];[25];[56]];" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnMissingRow) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("UPDATE TestTable ON (k, a) VALUES (99, 1);");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow2, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST_TWIN(UpdateOnMissingAndExistingRows, AddGeneratedByAlter) {
        TTestFixture fixture(AddGeneratedByAlter ? EGeneratedColumnSetup::AlterTable : EGeneratedColumnSetup::CreateTable, MultiGeneratedSeed3);

        // Only k=1 exists: g1 = 10 + 2 = 12
        fixture.Exec("UPDATE TestTable ON (k, a) VALUES (1, 10), (99, 1);");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[10];[2];[3];[100];[12];[23]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnViaSelect) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // g1 = 10 + 2 = 12
        fixture.Exec("UPDATE TestTable ON SELECT 1 AS k, 10 AS a;");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[10];[2];[3];[100];[12];[23]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpdateOnReturningGenerated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // g1 = 10 + 2 = 12, g2 unchanged at 23
        fixture.CheckReturning(
            "UPDATE TestTable ON (k, a) VALUES (1, 10) RETURNING k, a, g1, g2;",
            "SELECT k, a, g1, g2 FROM TestTable WHERE k = 1;",
            "[[1;[10];[12];[23]]]");
    }

    Y_UNIT_TEST(UpdateOnReturningBothGenerated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // k=1: g1 = 1 + 7 = 8,  g2 = 7*10 + 3 = 73
        // k=2: g1 = 4 + 7 = 11, g2 = 7*10 + 6 = 76
        fixture.CheckReturning(
            "UPDATE TestTable ON (k, b) VALUES (1, 7), (2, 7) RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[8];[73]];[2;[11];[76]]]");
    }

    Y_UNIT_TEST(UpdateOnWithIndexOnGenerated) {
        TTestFixture fixture(IndexedGeneratedTableDDL,
            "UPSERT INTO TestTable (k, a, b) VALUES (1, 1, 2), (2, 4, 5), (3, 7, 8);");

        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 3;", "[[1;[3]]]");

        // g1 = 10 + 2 = 12
        fixture.Exec("UPDATE TestTable ON (k, a) VALUES (1, 10);");

        fixture.Check("SELECT k, a, b, g1 FROM TestTable ORDER BY k;",
            "[[1;[10];[2];[12]];[2;[4];[5];[9]];[3;[7];[8];[15]]]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 3;", "[]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 12;", "[[1;[12]]]");
    }

    Y_UNIT_TEST(DeleteOnByKey) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable ON (k) VALUES (2);");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteOnMultipleRows) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable ON (k) VALUES (1), (3);");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow2}));
    }

    Y_UNIT_TEST(DeleteOnMissingRow) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable ON (k) VALUES (99);");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow2, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteOnViaSelect) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable ON SELECT 2 AS k;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteOnReturningGenerated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckUnordered("DELETE FROM TestTable ON (k) VALUES (2) RETURNING k, a, b, g1, g2;",
            "[[2;[4];[5];[9];[56]]]");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteOnWithIndexOnGenerated) {
        TTestFixture fixture(IndexedGeneratedTableDDL,
            "UPSERT INTO TestTable (k, a, b) VALUES (1, 1, 2), (2, 4, 5), (3, 7, 8);");

        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 9;", "[[2;[9]]]");

        fixture.Exec("DELETE FROM TestTable ON (k) VALUES (2);");

        fixture.Check("SELECT k, a, b, g1 FROM TestTable ORDER BY k;", "[[1;[1];[2];[3]];[3;[7];[8];[15]]]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 9;", "[]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 3;", "[[1;[3]]]");
    }

    Y_UNIT_TEST(DeleteByPrimaryKey) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE k = 2;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteByGeneratedColumn) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE g1 = 9;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteByGeneratedColumnRange) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE g2 > 50;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1}));
    }

    Y_UNIT_TEST(DeleteByDependencyColumn) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE b = 5;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteByGeneratedAndDependency) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE g1 = 9 AND b = 5;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteByGeneratedOrDependency) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE g1 = 3 OR c = 9;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow2}));
    }

    Y_UNIT_TEST(DeleteByBothGeneratedColumns) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE g1 = 9 AND g2 = 56;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteByGeneratedColumnIn) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE g1 IN (3, 15);");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow2}));
    }

    Y_UNIT_TEST(DeleteByGeneratedNoMatch) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE g1 = 999;");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow2, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteAllByGeneratedPredicate) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.Exec("DELETE FROM TestTable WHERE g1 > 0;");

        fixture.Check(MultiGeneratedSelect, RowsYson({}));
    }

    Y_UNIT_TEST(DeleteReturningStar) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckUnordered("DELETE FROM TestTable WHERE g1 = 9 RETURNING *;",
            "[[[4];[5];[6];[100];[9];[56];2]]");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteReturningGenerated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckUnordered("DELETE FROM TestTable WHERE b = 5 RETURNING k, g1, g2;", "[[2;[9];[56]]]");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteReturningDependenciesAndGenerated) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckUnordered("DELETE FROM TestTable WHERE g1 = 15 RETURNING k, a, b, g1;", "[[3;[7];[8];[15]]]");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow2}));
    }

    Y_UNIT_TEST(DeleteReturningMultipleRows) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckUnordered("DELETE FROM TestTable WHERE d = 100 RETURNING k, g1, g2;",
            "[[1;[3];[23]];[2;[9];[56]]]");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteReturningNoMatch) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckUnordered("DELETE FROM TestTable WHERE g1 = 999 RETURNING k, g1;", "[]");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1, MultiGeneratedRow2, MultiGeneratedRow3}));
    }

    Y_UNIT_TEST(DeleteWithIndexOnGenerated) {
        TTestFixture fixture(IndexedGeneratedTableDDL,
            "UPSERT INTO TestTable (k, a, b) VALUES (1, 1, 2), (2, 4, 5), (3, 7, 8);");

        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 3;", "[[1;[3]]]");

        fixture.Exec("DELETE FROM TestTable WHERE k = 1;");

        fixture.Check("SELECT k, a, b, g1 FROM TestTable ORDER BY k;", "[[2;[4];[5];[9]];[3;[7];[8];[15]]]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 3;", "[]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 9;", "[[2;[9]]]");
    }

    Y_UNIT_TEST(DeleteByGeneratedWithIndex) {
        TTestFixture fixture(IndexedGeneratedTableDDL,
            "UPSERT INTO TestTable (k, a, b) VALUES (1, 1, 2), (2, 4, 5), (3, 7, 8);");

        fixture.Exec("DELETE FROM TestTable WHERE g1 = 9;");

        fixture.Check("SELECT k, a, b, g1 FROM TestTable ORDER BY k;", "[[1;[1];[2];[3]];[3;[7];[8];[15]]]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 9;", "[]");
        fixture.Check("SELECT k, g1 FROM TestTable VIEW idx_g1 WHERE g1 = 15;", "[[3;[15]]]");
    }

    Y_UNIT_TEST(UpsertReturningStar) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // Partial UPSERT of an existing row: omitted b, c, d are read back. g1 = 100 + 2 = 102, g2 unchanged
        fixture.CheckReturning(
            "UPSERT INTO TestTable (k, a) VALUES (1, 100) RETURNING *;",
            "SELECT a, b, c, d, g1, g2, k FROM TestTable WHERE k = 1 ORDER BY k;",
            "[[[100];[2];[3];[100];[102];[23];1]]");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[100];[2];[3];[100];[102];[23]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(UpsertReturningNewRow) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // Brand-new row with every dependency supplied. g1 = 1 + 2 = 3, g2 = 2*10 + 3 = 23
        fixture.CheckReturning(
            "UPSERT INTO TestTable (k, a, b, c, d) VALUES (4, 1, 2, 3, 4) RETURNING *;",
            "SELECT a, b, c, d, g1, g2, k FROM TestTable WHERE k = 4 ORDER BY k;",
            "[[[1];[2];[3];[4];[3];[23];4]]");

        fixture.Check(MultiGeneratedSelect,
            RowsYson({MultiGeneratedRow1, MultiGeneratedRow2, MultiGeneratedRow3, "[4;[1];[2];[3];[4];[3];[23]]"}));
    }

    Y_UNIT_TEST(UpsertReturningAllColumns) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // b feeds both: g1 = 1 + 50 = 51, g2 = 50*10 + 3 = 503 (a, c, d read back)
        fixture.CheckReturning(
            "UPSERT INTO TestTable (k, b) VALUES (1, 50) RETURNING k, a, b, c, d, g1, g2;",
            "SELECT k, a, b, c, d, g1, g2 FROM TestTable WHERE k = 1;",
            "[[1;[1];[50];[3];[100];[51];[503]]]");
    }

    Y_UNIT_TEST(UpsertReturningGeneratedWithDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // g1 = 100 + 2 = 102 (b read back)
        fixture.CheckReturning(
            "UPSERT INTO TestTable (k, a) VALUES (1, 100) RETURNING k, a, b, g1;",
            "SELECT k, a, b, g1 FROM TestTable WHERE k = 1;",
            "[[1;[100];[2];[102]]]");
    }

    Y_UNIT_TEST(UpsertReturningGeneratedWithoutDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // Only the independent d changes, so both generated columns keep their seeded values
        fixture.CheckReturning(
            "UPSERT INTO TestTable (k, d) VALUES (1, 55) RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k = 1;",
            "[[1;[3];[23]]]");
    }

    Y_UNIT_TEST(UpsertReturningIndependentColumn) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "UPSERT INTO TestTable (k, d) VALUES (1, 55) RETURNING k, d;",
            "SELECT k, d FROM TestTable WHERE k = 1;",
            "[[1;[55]]]");
    }

    Y_UNIT_TEST(UpsertReturningMultipleRows) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // k=1: g1 = 100 + 2 = 102, k=2: g1 = 200 + 5 = 205 (each b read back)
        fixture.CheckReturning(
            "UPSERT INTO TestTable (k, a) VALUES (1, 100), (2, 200) RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[102];[23]];[2;[205];[56]]]");
    }

    Y_UNIT_TEST(InsertReturningStar) {
        TTestFixture fixture(MultiGeneratedTableDDL);

        // g1 = 1 + 2 = 3, g2 = 2*10 + 3 = 23
        fixture.CheckReturning(
            "INSERT INTO TestTable (k, a, b, c, d) VALUES (1, 1, 2, 3, 100) RETURNING *;",
            "SELECT a, b, c, d, g1, g2, k FROM TestTable WHERE k = 1 ORDER BY k;",
            "[[[1];[2];[3];[100];[3];[23];1]]");

        fixture.Check(MultiGeneratedSelect, RowsYson({MultiGeneratedRow1}));
    }

    Y_UNIT_TEST(InsertReturningAllColumns) {
        TTestFixture fixture(MultiGeneratedTableDDL);

        fixture.CheckReturning(
            "INSERT INTO TestTable (k, a, b, c, d) VALUES (1, 1, 2, 3, 100) RETURNING k, a, b, c, d, g1, g2;",
            "SELECT k, a, b, c, d, g1, g2 FROM TestTable WHERE k = 1;",
            "[[1;[1];[2];[3];[100];[3];[23]]]");
    }

    Y_UNIT_TEST(InsertReturningGeneratedWithDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL);

        fixture.CheckReturning(
            "INSERT INTO TestTable (k, a, b, c, d) VALUES (1, 1, 2, 3, 100) RETURNING k, a, b, g1;",
            "SELECT k, a, b, g1 FROM TestTable WHERE k = 1;",
            "[[1;[1];[2];[3]]]");
    }

    Y_UNIT_TEST(InsertReturningGeneratedWithoutDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL);

        // b, c omitted -> NULL. g1 = COALESCE(5, 0) + 0 = 5, g2 = 0*10 + 0 = 0
        fixture.CheckReturning(
            "INSERT INTO TestTable (k, a, d) VALUES (1, 5, 100) RETURNING k, a, b, c, g1, g2;",
            "SELECT k, a, b, c, g1, g2 FROM TestTable WHERE k = 1;",
            "[[1;[5];#;#;[5];[0]]]");
    }

    Y_UNIT_TEST(InsertReturningIndependentColumn) {
        TTestFixture fixture(MultiGeneratedTableDDL);

        fixture.CheckReturning(
            "INSERT INTO TestTable (k, a, b, c, d) VALUES (1, 1, 2, 3, 100) RETURNING k, d;",
            "SELECT k, d FROM TestTable WHERE k = 1;",
            "[[1;[100]]]");
    }

    Y_UNIT_TEST(InsertReturningMultipleRows) {
        TTestFixture fixture(MultiGeneratedTableDDL);

        // Row1 g1 = 3, g2 = 23; Row2 g1 = 9, g2 = 56
        fixture.CheckReturning(
            "INSERT INTO TestTable (k, a, b, c, d) VALUES (1, 1, 2, 3, 100), (2, 4, 5, 6, 100) RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[3];[23]];[2;[9];[56]]]");
    }

    Y_UNIT_TEST(ReplaceReturningStar) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // REPLACE of an existing row resets omitted b, c, d to NULL. g1 = COALESCE(100, 0) + 0 = 100, g2 = 0
        fixture.CheckReturning(
            "REPLACE INTO TestTable (k, a) VALUES (1, 100) RETURNING *;",
            "SELECT a, b, c, d, g1, g2, k FROM TestTable WHERE k = 1 ORDER BY k;",
            "[[[100];#;#;#;[100];[0];1]]");

        fixture.Check(MultiGeneratedSelect, TStringBuilder()
            << "[[1;[100];#;#;#;[100];[0]];" << MultiGeneratedRow2 << ";" << MultiGeneratedRow3 << "]");
    }

    Y_UNIT_TEST(ReplaceReturningNewRow) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // Brand-new row. g1 = 1 + 2 = 3, g2 = 2*10 + 3 = 23
        fixture.CheckReturning(
            "REPLACE INTO TestTable (k, a, b, c, d) VALUES (4, 1, 2, 3, 4) RETURNING *;",
            "SELECT a, b, c, d, g1, g2, k FROM TestTable WHERE k = 4 ORDER BY k;",
            "[[[1];[2];[3];[4];[3];[23];4]]");

        fixture.Check(MultiGeneratedSelect,
            RowsYson({MultiGeneratedRow1, MultiGeneratedRow2, MultiGeneratedRow3, "[4;[1];[2];[3];[4];[3];[23]]"}));
    }

    Y_UNIT_TEST(ReplaceReturningAllColumns) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // Full row replaced. g1 = 5 + 6 = 11, g2 = 6*10 + 7 = 67
        fixture.CheckReturning(
            "REPLACE INTO TestTable (k, a, b, c, d) VALUES (1, 5, 6, 7, 8) RETURNING k, a, b, c, d, g1, g2;",
            "SELECT k, a, b, c, d, g1, g2 FROM TestTable WHERE k = 1;",
            "[[1;[5];[6];[7];[8];[11];[67]]]");
    }

    Y_UNIT_TEST(ReplaceReturningGeneratedWithDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "REPLACE INTO TestTable (k, a, b, c, d) VALUES (1, 5, 6, 7, 8) RETURNING k, a, b, g1;",
            "SELECT k, a, b, g1 FROM TestTable WHERE k = 1;",
            "[[1;[5];[6];[11]]]");
    }

    Y_UNIT_TEST(ReplaceReturningGeneratedWithoutDependencies) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // b, c reset to NULL. g1 = 5 + 0 = 5, g2 = 0*10 + 0 = 0
        fixture.CheckReturning(
            "REPLACE INTO TestTable (k, a) VALUES (1, 5) RETURNING k, a, b, c, g1, g2;",
            "SELECT k, a, b, c, g1, g2 FROM TestTable WHERE k = 1;",
            "[[1;[5];#;#;[5];[0]]]");
    }

    Y_UNIT_TEST(ReplaceReturningIndependentColumn) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        fixture.CheckReturning(
            "REPLACE INTO TestTable (k, a, b, c, d) VALUES (1, 5, 6, 7, 8) RETURNING k, d;",
            "SELECT k, d FROM TestTable WHERE k = 1;",
            "[[1;[8]]]");
    }

    Y_UNIT_TEST(ReplaceReturningMultipleRows) {
        TTestFixture fixture(MultiGeneratedTableDDL, MultiGeneratedSeed3);

        // Row1 g1 = 11, g2 = 67; Row2 g1 = 19, g2 = 10*10 + 11 = 111
        fixture.CheckReturning(
            "REPLACE INTO TestTable (k, a, b, c, d) VALUES (1, 5, 6, 7, 8), (2, 9, 10, 11, 12) RETURNING k, g1, g2;",
            "SELECT k, g1, g2 FROM TestTable WHERE k < 3 ORDER BY k;",
            "[[1;[11];[67]];[2;[19];[111]]]");
    }

    Y_UNIT_TEST(AlterAddNotNullDefaultColumn) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                g Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 10);");
        fixture.Check("SELECT k, a, g FROM TestTable ORDER BY k;", "[[1;[10];[11]]]");

        fixture.Exec("ALTER TABLE TestTable ADD COLUMN c Int32 NOT NULL DEFAULT 7;");
        fixture.Check("SELECT k, a, g, c FROM TestTable ORDER BY k;", "[[1;[10];[11];7]]");

        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (2, 20);");
        fixture.Check("SELECT k, a, g, c FROM TestTable ORDER BY k;", "[[1;[10];[11];7];[2;[20];[21];7]]");
    }

    Y_UNIT_TEST(AlterAddCoveringIndexOverGenerated) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec("UPSERT INTO TestTable (k, a, b) VALUES (1, 10, 100), (2, 20, 200);");

        fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_a GLOBAL SYNC ON (a) COVER (g);");

        fixture.Check("SELECT a, g FROM TestTable VIEW idx_a ORDER BY a;", "[[[10];[110]];[[20];[220]]]");
        fixture.Check("SELECT a, g FROM TestTable VIEW idx_a WHERE a = 10;", "[[[10];[110]]]");

        fixture.Exec("UPSERT INTO TestTable (k, b) VALUES (1, 500);");
        fixture.Check("SELECT a, g FROM TestTable VIEW idx_a WHERE a = 10;", "[[[10];[510]]]");

        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (2, 25);");
        fixture.Check("SELECT a, g FROM TestTable VIEW idx_a WHERE a = 20;", "[]");
        fixture.Check("SELECT a, g FROM TestTable VIEW idx_a WHERE a = 25;", "[[[25];[225]]]");

        fixture.Check("SELECT k, a, g FROM TestTable ORDER BY k;", "[[1;[10];[510]];[2;[25];[225]]]");
        fixture.Check("SELECT a, g FROM TestTable VIEW idx_a ORDER BY a;", "[[[10];[510]];[[25];[225]]]");
    }

    Y_UNIT_TEST(GeneratedConsistentWithIndex) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                r Int32 GENERATED ALWAYS AS (k * COALESCE(a, 0)) STORED,
                PRIMARY KEY (k),
                INDEX idx_a GLOBAL SYNC ON (a) COVER (r)
            );
        )");

        fixture.Exec("INSERT INTO TestTable (k, a) VALUES (1, 10), (2, 20), (3, 30);");

        const TString expected = "[[[10];[10]];[[20];[40]];[[30];[90]]]";
        fixture.Check("SELECT a, r FROM TestTable ORDER BY a;", expected);
        fixture.Check("SELECT a, r FROM TestTable VIEW idx_a ORDER BY a;", expected);
    }

    Y_UNIT_TEST(GeneratedInPrimaryKeyRejected) {
        // A generated column cannot be part of the primary key
        CheckGeneratedColumnsRejected({
            {R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    g Int32 GENERATED ALWAYS AS (k + 1) STORED,
                    PRIMARY KEY (g)
                );
            )", "cannot be part of the primary key"},
        });
    }

    Y_UNIT_TEST(IndexOnGeneratedKeyUpdatesEntry) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                g Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )");

        // New row: g = 10 + 1 = 11, present in the index
        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 10);");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 11;", "[[1;[11]]]");
        fixture.Check("SELECT g FROM TestTable VIEW idx_g ORDER BY g;", "[[[11]]]");

        // Update the dependency so the generated index key changes: g = 20 + 1 = 21
        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 20);");

        // The stale key is gone, the new key is present, and the index holds exactly one row
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 11;", "[]");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 21;", "[[1;[21]]]");
        fixture.Check("SELECT g FROM TestTable VIEW idx_g ORDER BY g;", "[[[21]]]");
    }

    Y_UNIT_TEST(UniqueIndexOnGeneratedColumnRejectsCollisionsAtomically) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableAddUniqueIndex(true);

        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL UNIQUE SYNC ON (g)
            );
        )", R"(
            INSERT INTO TestTable (k, a) VALUES (1, 10), (2, 20), (3, 30);
        )", appConfig);

        const auto checkUnchanged = [&] {
            fixture.Check("SELECT k, a, g FROM TestTable ORDER BY k;", "[[1;10;10];[2;20;20];[3;30;30]]");
            fixture.Check("SELECT k, a, g FROM TestTable VIEW idx_g ORDER BY g;", "[[1;10;10];[2;20;20];[3;30;30]]");
        };
        checkUnchanged();

        // One row is valid and one collides with an existing generated key. Neither may persist.
        auto result = fixture.QuerySession().ExecuteQuery(R"(
            INSERT INTO TestTable (k, a) VALUES (4, 40), (5, 10);
        )", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        checkUnchanged();

        // A collision produced entirely inside one input batch must also revert the full batch.
        result = fixture.QuerySession().ExecuteQuery(R"(
            INSERT INTO TestTable (k, a) VALUES (4, 40), (5, 40);
        )", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        checkUnchanged();

        // k=2 collides with k=1 while k=3 would move to a free key. The whole UPDATE rolls back.
        result = fixture.QuerySession().ExecuteQuery(R"(
            UPDATE TestTable
            SET a = CASE k WHEN 2 THEN 10 ELSE 40 END
            WHERE k IN (2, 3);
        )", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        checkUnchanged();
    }

    Y_UNIT_TEST(UniqueIndexOnNullableGeneratedColumnTracksNullTransitions) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableAddUniqueIndex(true);

        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                g Int32 GENERATED ALWAYS AS (a) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL UNIQUE SYNC ON (g)
            );
        )", "", appConfig);

        // SQL unique semantics permit more than one NULL generated key.
        fixture.Exec("INSERT INTO TestTable (k, a) VALUES (1, NULL), (2, NULL);");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g IS NULL ORDER BY k;", "[[1;#];[2;#]]");

        // NULL -> value creates the unique entry.
        fixture.Exec("UPDATE TestTable SET a = 10 WHERE k = 1;");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g ORDER BY k;", "[[1;[10]];[2;#]]");

        auto result = fixture.QuerySession().ExecuteQuery("INSERT INTO TestTable (k, a) VALUES (3, 10);", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        fixture.Check("SELECT k, a, g FROM TestTable ORDER BY k;", "[[1;[10];[10]];[2;#;#]]");

        // value -> NULL removes the unique key, which can then be claimed by another row.
        fixture.Exec("UPDATE TestTable SET a = NULL WHERE k = 1;");
        fixture.Exec("UPDATE TestTable SET a = 10 WHERE k = 2;");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g ORDER BY k;", "[[1;#];[2;[10]]]");

        fixture.Exec("UPDATE TestTable SET a = NULL WHERE k = 2;");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g IS NULL ORDER BY k;", "[[1;#];[2;#]]");
    }

    Y_UNIT_TEST(AsyncIndexesUseGeneratedColumnAsKeyAndCover) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                tag String NOT NULL,
                payload String NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL ASYNC ON (g) COVER (payload),
                INDEX idx_tag GLOBAL ASYNC ON (tag) COVER (g)
            );
        )");

        fixture.Exec(R"(
            INSERT INTO TestTable (k, a, tag, payload) VALUES
                (1, 10, "x", "one"),
                (2, 20, "y", "two");
        )");
        fixture.Exec("UPDATE TestTable SET a = 15, payload = \"one-updated\" WHERE k = 1;");
        fixture.Exec(R"(
            REPLACE INTO TestTable (k, a, tag, payload) VALUES (2, 25, "z", "replaced");
        )");
        fixture.Exec("DELETE FROM TestTable WHERE k = 1;");
        fixture.Exec(R"(
            INSERT INTO TestTable (k, a, tag, payload) VALUES (3, 30, "w", "three");
        )");

        fixture.Check("SELECT k, g, tag, payload FROM TestTable ORDER BY k;", R"([[2;26;"z";"replaced"];[3;31;"w";"three"]])");
        fixture.CheckStaleEventually("SELECT k, g, payload FROM TestTable VIEW idx_g ORDER BY g;", R"([[2;26;"replaced"];[3;31;"three"]])");
        fixture.CheckStaleEventually("SELECT k, tag, g FROM TestTable VIEW idx_tag ORDER BY tag;", R"([[3;"w";31];[2;"z";26]])");
    }

    Y_UNIT_TEST(AlterAddIndexBuildsGeneratedKeyForExistingRows) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                b Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + b) STORED,
                PRIMARY KEY (k)
            );
        )", R"(
            INSERT INTO TestTable (k, a, b) VALUES (1, 10, 1), (2, 20, 2);
        )");

        fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_g GLOBAL SYNC ON (g) COVER (a, b);");
        fixture.Check("SELECT k, a, b, g FROM TestTable VIEW idx_g ORDER BY g;", "[[1;10;1;11];[2;20;2;22]]");

        fixture.Exec("UPDATE TestTable SET b = 15 WHERE k = 1;");
        fixture.Exec("DELETE FROM TestTable WHERE k = 2;");
        fixture.Exec("INSERT INTO TestTable (k, a, b) VALUES (3, 30, 3);");

        fixture.Check("SELECT k, a, b, g FROM TestTable VIEW idx_g ORDER BY g;", "[[1;10;15;25];[3;30;3;33]]");
        fixture.Check("SELECT k FROM TestTable VIEW idx_g WHERE g IN (11, 22);", "[]");
    }

    Y_UNIT_TEST(CompositeGeneratedIndexWithCompositePrimaryKey) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                tenant Int32 NOT NULL,
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                b Int32 NOT NULL,
                g_sum Int32 NOT NULL GENERATED ALWAYS AS (a + b) STORED,
                g_delta Int32 NOT NULL GENERATED ALWAYS AS (a - b) STORED,
                PRIMARY KEY (tenant, k),
                INDEX idx_pair GLOBAL SYNC ON (g_sum, g_delta)
            );
        )", R"(
            INSERT INTO TestTable (tenant, k, a, b) VALUES
                (1, 1, 3, 1),
                (1, 2, 4, 2),
                (2, 1, 5, 3);
        )");

        fixture.Check("SELECT tenant, k, g_sum, g_delta FROM TestTable VIEW idx_pair ORDER BY g_sum, g_delta, tenant, k;", "[[1;1;4;2];[1;2;6;2];[2;1;8;2]]");

        fixture.Exec("UPDATE TestTable SET a = 10 WHERE tenant = 1 AND k = 2;");
        fixture.Check("SELECT tenant, k, g_sum, g_delta FROM TestTable VIEW idx_pair ORDER BY g_sum, g_delta, tenant, k;", "[[1;1;4;2];[2;1;8;2];[1;2;12;8]]");
        fixture.Check("SELECT tenant, k FROM TestTable VIEW idx_pair WHERE g_sum = 12 AND g_delta = 8;", "[[1;2]]");
        fixture.Check("SELECT tenant, k FROM TestTable VIEW idx_pair WHERE g_sum = 6 AND g_delta = 2;", "[]");
    }

    Y_UNIT_TEST(MultipleIndexesStayConsistentWithOneGeneratedColumn) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                b Int32 NOT NULL,
                bucket Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + b) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g),
                INDEX idx_g_bucket GLOBAL SYNC ON (g, bucket),
                INDEX idx_bucket GLOBAL SYNC ON (bucket) COVER (g)
            );
        )", R"(
            INSERT INTO TestTable (k, a, b, bucket) VALUES
                (1, 1, 2, 100),
                (2, 5, 6, 200);
        )");

        fixture.Exec(R"(
            UPDATE TestTable
            SET a = CASE k WHEN 1 THEN 20 ELSE a END,
                b = CASE k WHEN 2 THEN 8 ELSE b END
            WHERE k IN (1, 2);
        )");

        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g ORDER BY g;", "[[2;13];[1;22]]");
        fixture.Check("SELECT k, g, bucket FROM TestTable VIEW idx_g_bucket ORDER BY g, bucket;", "[[2;13;200];[1;22;100]]");
        fixture.Check("SELECT k, bucket, g FROM TestTable VIEW idx_bucket ORDER BY bucket;", "[[1;100;22];[2;200;13]]");
        fixture.Check("SELECT k FROM TestTable VIEW idx_g WHERE g IN (3, 11);", "[]");
    }

    Y_UNIT_TEST(ChangefeedIncludesStoredAndExcludesVirtualColumns) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableDefaultFromExpression(true);
        TKikimrSettings settings(appConfig);
        settings.SetWithSampleTables(false).SetPQConfig(GeneratedColumnsPQConfig());
        TKikimrRunner kikimr(settings);
        auto queryClient = kikimr.GetQueryClient();

        const auto exec = [&](const std::string& query) {
            auto result = queryClient.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
        };

        exec(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                payload String,
                value Int32 DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 10, 0),
                stored_value Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(value, 0) * 10) STORED,
                virtual_value Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(value, 0) * 10 + 1) VIRTUAL,
                PRIMARY KEY (k)
            );
        )");
        exec(R"(
            ALTER TABLE `/Root/TestTable` ADD CHANGEFEED `feed` WITH (
                MODE = 'NEW_AND_OLD_IMAGES', FORMAT = 'JSON'
            );
        )");
        exec("ALTER TOPIC `/Root/TestTable/feed` ADD CONSUMER `test_consumer`;");

        exec(R"(
            INSERT INTO `/Root/TestTable` (k, payload) VALUES (1, "one");
        )");
        exec(R"(
            UPDATE `/Root/TestTable` SET payload = "updated", value = 20 WHERE k = 1;
        )");

        auto check = queryClient.ExecuteQuery(R"(
            SELECT k, value, stored_value, virtual_value FROM `/Root/TestTable`;
        )", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(check.IsSuccess(), check.GetIssues().ToString());
        CompareYson("[[1;[20];200;201]]", FormatResultSetYson(check.GetResultSet(0)));

        exec("DELETE FROM `/Root/TestTable` WHERE k = 1;");

        const auto messages = ReadTestChangefeed(kikimr.GetDriver());

        bool sawInsert = false;
        bool sawUpdate = false;
        bool sawDelete = false;
        for (const auto& message : messages) {
            UNIT_ASSERT_C(!message.Contains("virtual_value"), message);

            NJson::TJsonValue json;
            UNIT_ASSERT_C(NJson::ReadJsonTree(message, &json), message);
            UNIT_ASSERT_C(json.Has("key"), message);
            UNIT_ASSERT_VALUES_EQUAL_C(json["key"][0].GetInteger(), 1, message);

            const bool hasNewImage = json.Has("newImage") && json["newImage"].IsMap();
            const bool hasOldImage = json.Has("oldImage") && json["oldImage"].IsMap();
            if (hasNewImage) {
                UNIT_ASSERT_C(json["newImage"].Has("stored_value"), message);
                UNIT_ASSERT_C(!json["newImage"].Has("virtual_value"), message);
            }
            if (hasOldImage) {
                UNIT_ASSERT_C(json["oldImage"].Has("stored_value"), message);
                UNIT_ASSERT_C(!json["oldImage"].Has("virtual_value"), message);
            }

            if (json.Has("erase")) {
                UNIT_ASSERT_C(!hasNewImage && hasOldImage, message);
                UNIT_ASSERT_VALUES_EQUAL_C(json["oldImage"]["value"].GetInteger(), 20, message);
                UNIT_ASSERT_VALUES_EQUAL_C(json["oldImage"]["stored_value"].GetInteger(), 200, message);
                UNIT_ASSERT_C(!sawDelete, message);
                sawDelete = true;
            } else {
                UNIT_ASSERT_C(json.Has("update") && hasNewImage, message);
                if (hasOldImage) {
                    UNIT_ASSERT_VALUES_EQUAL_C(json["oldImage"]["value"].GetInteger(), 10, message);
                    UNIT_ASSERT_VALUES_EQUAL_C(json["oldImage"]["stored_value"].GetInteger(), 100, message);
                    UNIT_ASSERT_VALUES_EQUAL_C(json["newImage"]["value"].GetInteger(), 20, message);
                    UNIT_ASSERT_VALUES_EQUAL_C(json["newImage"]["stored_value"].GetInteger(), 200, message);
                    UNIT_ASSERT_C(!sawUpdate, message);
                    sawUpdate = true;
                } else {
                    UNIT_ASSERT_VALUES_EQUAL_C(json["newImage"]["value"].GetInteger(), 10, message);
                    UNIT_ASSERT_VALUES_EQUAL_C(json["newImage"]["stored_value"].GetInteger(), 100, message);
                    UNIT_ASSERT_C(!sawInsert, message);
                    sawInsert = true;
                }
            }
        }

        UNIT_ASSERT(sawInsert);
        UNIT_ASSERT(sawUpdate);
        UNIT_ASSERT(sawDelete);
        exec("ALTER TABLE `/Root/TestTable` DROP CHANGEFEED `feed`;");
    }

    Y_UNIT_TEST(CompileTimeDefaultsPartialUpsertAndReplace) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableCompileTimeDefaults(true);

        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                dep Int32 DEFAULT 7,
                g Int32 NOT NULL GENERATED ALWAYS AS (k * 100 + COALESCE(dep, 0)) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TestTable (k, dep) VALUES (1, 5);", appConfig);

        // The existing row preserves dep=5 while the new row receives DEFAULT 7 in one request.
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (1), (2);");
        fixture.Check("SELECT k, dep, g FROM TestTable ORDER BY k;", "[[1;[5];105];[2;[7];207]]");

        // REPLACE constructs the complete row, so an omitted dependency receives its default
        // for both an existing and a new row.
        fixture.Exec("REPLACE INTO TestTable (k) VALUES (1), (3);");
        fixture.Check("SELECT k, dep, g FROM TestTable ORDER BY k;", "[[1;[7];107];[2;[7];207];[3;[7];307]]");
    }

    Y_UNIT_TEST(CompileTimeDefaultsAlterDependencySetAndDrop) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableCompileTimeDefaults(true);

        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                dep Int32,
                g Int32 NOT NULL
                    GENERATED ALWAYS AS (COALESCE(dep, 0) + 1) STORED,
                PRIMARY KEY (k)
            );
        )", "", appConfig);

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN dep SET DEFAULT 40;");
        fixture.Exec("REPLACE INTO TestTable (k) VALUES (1);");
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (2);");
        fixture.Check("SELECT k, dep, g FROM TestTable ORDER BY k;", "[[1;[40];41];[2;[40];41]]");

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN dep DROP DEFAULT;");
        fixture.Exec("REPLACE INTO TestTable (k) VALUES (1);");
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (3);");
        fixture.Check("SELECT k, dep, g FROM TestTable ORDER BY k;", "[[1;#;1];[2;[40];41];[3;#;1]]");
    }

    Y_UNIT_TEST(CompileTimeDefaultsNonKeyVirtualSerialDependency) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableCompileTimeDefaults(true);

        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                dep Serial,
                g Int32 NOT NULL GENERATED ALWAYS AS (dep * 10) VIRTUAL,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TestTable (k, dep) VALUES (1, 50);", appConfig);

        // A generated sequence value is consumed for each input row. The existing row keeps dep=50,
        // while the new row receives the second sequence value.
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (1), (2);");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (3);");
        fixture.Check("SELECT k, dep, g FROM TestTable ORDER BY k;", "[[1;50;500];[2;2;20];[3;3;30]]");
    }

    Y_UNIT_TEST(UpdateExpressionsUseOldValuesAndRecomputeStoredColumn) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                b Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a * 10 + b) STORED,
                PRIMARY KEY (k)
            );
        )", R"(
            INSERT INTO TestTable (k, a, b) VALUES
                (1, 1, 2),
                (2, 3, 4),
                (3, 5, 6);
        )");

        fixture.Exec("UPDATE TestTable SET a = a + 1 WHERE k = 1;");
        fixture.Exec("UPDATE TestTable SET a = b, b = a WHERE k = 2;");
        fixture.Exec("UPDATE TestTable SET a = g WHERE k = 3;");

        // Every RHS uses the old row. g is then evaluated once from the final dependency values.
        fixture.Check("SELECT k, a, b, g FROM TestTable ORDER BY k;", "[[1;2;2;22];[2;4;3;43];[3;56;6;566]]");
    }

    Y_UNIT_TEST(InplaceUpdateRecomputesStoredColumn) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableDefaultFromExpression(true);
        auto unsafeCommitSetting = NKikimrKqp::TKqpSetting();
        unsafeCommitSetting.SetName("_KqpAllowUnsafeCommit");
        unsafeCommitSetting.SetValue("true");

        auto settings = TKikimrSettings(appConfig)
            .SetWithSampleTables(false)
            .SetKqpSettings({unsafeCommitSetting});
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto scheme = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/InplaceGenerated` (
                Key Uint64 NOT NULL,
                a Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 100ul,
                g Uint64 NOT NULL GENERATED ALWAYS AS (a + 1ul) STORED,
                PRIMARY KEY (Key)
            ) WITH (
                PARTITION_AT_KEYS = (10)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(scheme.GetStatus(), EStatus::SUCCESS,
            scheme.GetIssues().ToString());

        auto result = session.ExecuteDataQuery(R"(
            INSERT INTO `/Root/InplaceGenerated` (Key) VALUES (1u);
            UPSERT INTO `/Root/InplaceGenerated` (Key, a) VALUES (20u, 200u);
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS,
            result.GetIssues().ToString());

        const TString update = R"(
            PRAGMA kikimr.OptEnableInplaceUpdate = 'true';
            DECLARE $key AS Uint64;

            UPDATE `/Root/InplaceGenerated` SET a = a + 1ul WHERE Key = $key;
        )";

        auto explain = session.ExplainDataQuery(update).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(explain.GetStatus(), EStatus::SUCCESS, explain.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(explain.GetAst(), "Inplace", explain.GetAst());

        auto params = db.GetParamsBuilder()
            .AddParam("$key").Uint64(1).Build()
            .Build();
        NYdb::NTable::TExecDataQuerySettings execSettings;
        execSettings.CollectQueryStats(NYdb::NTable::ECollectQueryStatsMode::Basic);

        result = session.ExecuteDataQuery(update, NYdb::NTable::TTxControl::BeginTx().CommitTx(), params, execSettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_C(result.GetStats().has_value(), "inplace UPDATE returned no query stats");

        const auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
        UNIT_ASSERT_VALUES_EQUAL_C(stats.query_phases().size(), 1, stats.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(stats.query_phases(0).table_access().size(), 1, stats.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(stats.query_phases(0).table_access(0).name(), "/Root/InplaceGenerated", stats.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(stats.query_phases(0).table_access(0).reads().rows(), 1, stats.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(stats.query_phases(0).table_access(0).updates().rows(), 1, stats.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(stats.query_phases(0).table_access(0).partitions_count(), 2, stats.DebugString());

        result = session.ExecuteDataQuery(R"(
            SELECT Key, a, g FROM `/Root/InplaceGenerated` ORDER BY Key;
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[1u;101u;102u];[20u;200u;201u]]", FormatResultSetYson(result.GetResultSet(0)));
    }

    Y_UNIT_TEST(ExplicitTransactionReadYourWritesAndCommit) {
        TTestFixture fixture(R"(
            CREATE TABLE TxStored (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )");
        auto& session = fixture.QuerySession();

        auto insert = session.ExecuteQuery(R"(
            INSERT INTO TxStored (k, a, b) VALUES (1, 1, 2), (2, 2, 3);
        )", TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());

        auto tx = insert.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto inserted = session.ExecuteQuery(R"(
            SELECT k, g FROM TxStored VIEW idx_g WHERE g IN (12, 23) ORDER BY g;
        )", TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(inserted.IsSuccess(), inserted.GetIssues().ToString());
        CompareYson("[[1;12];[2;23]]", FormatResultSetYson(inserted.GetResultSet(0)));

        tx = inserted.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto update = session.ExecuteQuery(R"(
            UPSERT INTO TxStored (k, a) VALUES (1, 5);
        )", TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(update.IsSuccess(), update.GetIssues().ToString());

        tx = update.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto updated = session.ExecuteQuery(R"(
            SELECT k, a, b, g FROM TxStored WHERE k = 1;
        )", TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(updated.IsSuccess(), updated.GetIssues().ToString());
        CompareYson("[[1;[5];[2];52]]", FormatResultSetYson(updated.GetResultSet(0)));

        tx = updated.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto erase = session.ExecuteQuery(R"(
            DELETE FROM TxStored WHERE g = 23;
        )", TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(erase.IsSuccess(), erase.GetIssues().ToString());

        tx = erase.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto commit = session.ExecuteQuery(R"(
            SELECT k, g FROM TxStored VIEW idx_g ORDER BY g;
        )", TTxControl::Tx(*tx).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
        CompareYson("[[1;52]]", FormatResultSetYson(commit.GetResultSet(0)));

        fixture.Check("SELECT k, a, b, g FROM TxStored ORDER BY k;", "[[1;[5];[2];52]]");
        fixture.Check("SELECT k, g FROM TxStored VIEW idx_g ORDER BY g;", "[[1;52]]");
    }

    Y_UNIT_TEST(ExplicitTransactionRollbackRestoresGeneratedState) {
        TTestFixture fixture(R"(
            CREATE TABLE TxStored (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )", "UPSERT INTO TxStored (k, a, b) VALUES (1, 1, 2);");
        auto& session = fixture.QuerySession();

        auto write = session.ExecuteQuery(R"(
            UPSERT INTO TxStored (k, a) VALUES (1, 3), (2, 4);
        )", TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        auto tx = write.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto visible = session.ExecuteQuery(R"(
            SELECT k, a, b, g FROM TxStored ORDER BY k;
        )", TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(visible.IsSuccess(), visible.GetIssues().ToString());
        CompareYson("[[1;[3];[2];32];[2;[4];#;40]]", FormatResultSetYson(visible.GetResultSet(0)));

        tx = visible.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto rollback = tx->Rollback().ExtractValueSync();
        UNIT_ASSERT_C(rollback.IsSuccess(), rollback.GetIssues().ToString());

        fixture.Check("SELECT k, a, b, g FROM TxStored ORDER BY k;", "[[1;[1];[2];12]]");
        fixture.Check("SELECT k, g FROM TxStored VIEW idx_g ORDER BY g;", "[[1;12]]");
    }

    Y_UNIT_TEST(ExplicitTransactionPrimaryKeyConflictIsAtomic) {
        TTestFixture fixture(R"(
            CREATE TABLE TxStored (
                k Int32 NOT NULL,
                a Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )");
        auto& session = fixture.QuerySession();

        auto insert = session.ExecuteQuery(R"(
            INSERT INTO TxStored (k, a) VALUES (1, 1);
        )", TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());

        auto tx = insert.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto visible = session.ExecuteQuery(R"(
            SELECT k, g FROM TxStored VIEW idx_g WHERE g = 10;
        )", TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(visible.IsSuccess(), visible.GetIssues().ToString());
        CompareYson("[[1;10]]", FormatResultSetYson(visible.GetResultSet(0)));

        tx = visible.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto conflict = session.ExecuteQuery(R"(
            INSERT INTO TxStored (k, a) VALUES (1, 2);
        )", TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(conflict.GetStatus(), EStatus::PRECONDITION_FAILED, conflict.GetIssues().ToString());
        UNIT_ASSERT(!conflict.GetTransaction() || !conflict.GetTransaction()->IsActive());

        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::NOT_FOUND, commit.GetIssues().ToString());
        UNIT_ASSERT_C(HasIssue(commit.GetIssues(), NYql::TIssuesIds::KIKIMR_TRANSACTION_NOT_FOUND), commit.GetIssues().ToString());

        fixture.Check("SELECT k, a, g FROM TxStored;", "[]");
        fixture.Check("SELECT k, g FROM TxStored VIEW idx_g;", "[]");
    }

    Y_UNIT_TEST(MultipleDmlStatementsCommitAndAbortAtomically) {
        TTestFixture fixture(R"(
            CREATE TABLE TxStored (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k)
            );
        )");
        auto& session = fixture.QuerySession();

        auto success = session.ExecuteQuery(R"(
            INSERT INTO TxStored (k, a, b) VALUES (1, 1, 2), (2, 2, 3);
            UPDATE TxStored SET a = 5 WHERE k = 1;
            DELETE FROM TxStored WHERE g = 23;
        )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(success.IsSuccess(), success.GetIssues().ToString());
        fixture.Check("SELECT k, a, b, g FROM TxStored ORDER BY k;", "[[1;[5];[2];52]]");

        auto failure = session.ExecuteQuery(R"(
            INSERT INTO TxStored (k, a, b) VALUES (3, 3, 4);
            INSERT INTO TxStored (k, a, b) VALUES (1, 9, 9);
        )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(failure.GetStatus(), EStatus::PRECONDITION_FAILED, failure.GetIssues().ToString());
        UNIT_ASSERT(!failure.GetTransaction() || !failure.GetTransaction()->IsActive());
        fixture.Check("SELECT k, a, b, g FROM TxStored ORDER BY k;", "[[1;[5];[2];52]]");
    }

    Y_UNIT_TEST(StoredSourceSelectInsertUpsertReplace) {
        TTestFixture fixture(R"(
            CREATE TABLE TargetRows (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TargetRows (k, a, b) VALUES (2, 2, 7), (4, 4, 9);");
        fixture.Exec(R"(
            CREATE TABLE SourceRows (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                PRIMARY KEY (k)
            );
        )");
        fixture.Exec(R"(
            UPSERT INTO SourceRows (k, a, b) VALUES
                (1, 1, 2), (2, 5, 90), (3, 6, 80), (4, 8, 70);
        )");

        fixture.Exec(R"(
            INSERT INTO TargetRows (k, a, b)
            SELECT k, a, b FROM SourceRows WHERE k = 1;
        )");
        fixture.Exec(R"(
            UPSERT INTO TargetRows (k, a)
            SELECT k, a FROM SourceRows WHERE k IN (2, 3);
        )");
        fixture.Exec(R"(
            REPLACE INTO TargetRows (k, a)
            SELECT k, a FROM SourceRows WHERE k = 4;
        )");

        fixture.Check("SELECT k, a, b, g FROM TargetRows ORDER BY k;", "[[1;[1];[2];12];[2;[5];[7];57];[3;[6];#;60];[4;[8];#;80]]");
    }

    Y_UNIT_TEST(StoredSourceAsTableInsertUpsertReplaceAndMixedRows) {
        TTestFixture fixture(R"(
            CREATE TABLE TargetRows (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TargetRows (k, a, b) VALUES (11, 2, 7), (13, 4, 9);");
        auto& session = fixture.QuerySession();

        const auto params = TParamsBuilder()
            .AddParam("$rows")
                .BeginList()
                    .AddListItem().BeginStruct()
                        .AddMember("k").Int32(10)
                        .AddMember("a").Int32(1)
                    .EndStruct()
                    .AddListItem().BeginStruct()
                        .AddMember("k").Int32(11)
                        .AddMember("a").Int32(5)
                    .EndStruct()
                    .AddListItem().BeginStruct()
                        .AddMember("k").Int32(12)
                        .AddMember("a").Int32(6)
                    .EndStruct()
                    .AddListItem().BeginStruct()
                        .AddMember("k").Int32(13)
                        .AddMember("a").Int32(8)
                    .EndStruct()
                .EndList()
            .Build()
            .Build();

        auto insert = session.ExecuteQuery(R"(
            DECLARE $rows AS List<Struct<k:Int32,a:Int32>>;
            INSERT INTO TargetRows (k, a)
            SELECT k, a FROM AS_TABLE($rows) WHERE k = 10;
        )", TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());

        auto upsert = session.ExecuteQuery(R"(
            DECLARE $rows AS List<Struct<k:Int32,a:Int32>>;
            UPSERT INTO TargetRows (k, a)
            SELECT k, a FROM AS_TABLE($rows) WHERE k IN (11, 12);
        )", TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());

        auto replace = session.ExecuteQuery(R"(
            DECLARE $rows AS List<Struct<k:Int32,a:Int32>>;
            REPLACE INTO TargetRows (k, a)
            SELECT k, a FROM AS_TABLE($rows) WHERE k = 13;
        )", TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_C(replace.IsSuccess(), replace.GetIssues().ToString());

        fixture.Check("SELECT k, a, b, g FROM TargetRows ORDER BY k;",
            "[[10;[1];#;10];[11;[5];[7];57];[12;[6];#;60];[13;[8];#;80]]");
    }

    Y_UNIT_TEST(StoredSourceScalarParameters) {
        TTestFixture fixture(R"(
            CREATE TABLE TargetRows (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TargetRows (k, a, b) VALUES (2, 2, 7), (3, 3, 9);");
        auto& session = fixture.QuerySession();

        auto insertParams = TParamsBuilder()
            .AddParam("$k").Int32(1).Build()
            .AddParam("$a").Int32(1).Build()
            .AddParam("$b").Int32(2).Build()
            .Build();
        auto insert = session.ExecuteQuery(R"(
            DECLARE $k AS Int32;
            DECLARE $a AS Int32;
            DECLARE $b AS Int32;
            INSERT INTO TargetRows (k, a, b) VALUES ($k, $a, $b);
        )", TTxControl::NoTx(), insertParams).ExtractValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());

        auto upsertParams = TParamsBuilder()
            .AddParam("$k").Int32(2).Build()
            .AddParam("$a").Int32(5).Build()
            .Build();
        auto upsert = session.ExecuteQuery(R"(
            DECLARE $k AS Int32;
            DECLARE $a AS Int32;
            UPSERT INTO TargetRows (k, a) VALUES ($k, $a);
        )", TTxControl::NoTx(), upsertParams).ExtractValueSync();
        UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());

        auto replaceParams = TParamsBuilder()
            .AddParam("$k").Int32(3).Build()
            .AddParam("$a").Int32(8).Build()
            .Build();
        auto replace = session.ExecuteQuery(R"(
            DECLARE $k AS Int32;
            DECLARE $a AS Int32;
            REPLACE INTO TargetRows (k, a) VALUES ($k, $a);
        )", TTxControl::NoTx(), replaceParams).ExtractValueSync();
        UNIT_ASSERT_C(replace.IsSuccess(), replace.GetIssues().ToString());

        fixture.Check("SELECT k, a, b, g FROM TargetRows ORDER BY k;", "[[1;[1];[2];12];[2;[5];[7];57];[3;[8];#;80]]");
    }

    Y_UNIT_TEST(StoredSourceEmptyInputsAreNoOp) {
        TTestFixture fixture(R"(
            CREATE TABLE TargetRows (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TargetRows (k, a, b) VALUES (1, 1, 2);");
        fixture.Exec(R"(
            CREATE TABLE SourceRows (
                k Int32 NOT NULL,
                a Int32,
                PRIMARY KEY (k)
            );
        )");
        fixture.Exec("UPSERT INTO SourceRows (k, a) VALUES (2, 2);");

        fixture.Exec(R"(
            INSERT INTO TargetRows (k, a) SELECT k, a FROM SourceRows WHERE k < 0;
        )");
        fixture.Exec(R"(
            UPSERT INTO TargetRows (k, a) SELECT k, a FROM SourceRows WHERE k < 0;
        )");
        fixture.Exec(R"(
            REPLACE INTO TargetRows (k, a) SELECT k, a FROM SourceRows WHERE k < 0;
        )");

        auto& session = fixture.QuerySession();
        const auto params = TParamsBuilder()
            .AddParam("$rows")
                .BeginList()
                    .AddListItem().BeginStruct()
                        .AddMember("k").Int32(3)
                        .AddMember("a").Int32(3)
                    .EndStruct()
                .EndList()
            .Build()
            .Build();
        for (const TStringBuf operation : {"INSERT", "UPSERT", "REPLACE"}) {
            const TString query = TStringBuilder() << R"(
                DECLARE $rows AS List<Struct<k:Int32,a:Int32>>;
            )" << operation << R"( INTO TargetRows (k, a)
                SELECT k, a FROM AS_TABLE($rows) WHERE k < 0;
            )";
            auto result = session.ExecuteQuery(query, TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), operation << ": " << result.GetIssues().ToString());
        }

        fixture.Check("SELECT k, a, b, g FROM TargetRows ORDER BY k;", "[[1;[1];[2];12]]");
    }

    Y_UNIT_TEST(StoredSourceDuplicateKeysAndInsertConflictAreAtomic) {
        TTestFixture fixture(R"(
            CREATE TABLE TargetRows (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TargetRows (k, a, b) VALUES (1, 1, 2);");
        auto& session = fixture.QuerySession();

        auto duplicateInsert = session.ExecuteQuery(R"(
            INSERT INTO TargetRows (k, a) VALUES (2, 2), (2, 3);
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(duplicateInsert.GetStatus(), EStatus::PRECONDITION_FAILED, duplicateInsert.GetIssues().ToString());
        fixture.Check("SELECT k, a, b, g FROM TargetRows ORDER BY k;", "[[1;[1];[2];12]]");

        fixture.Exec("UPSERT INTO TargetRows (k, a) VALUES (2, 3), (2, 4);");
        fixture.Check("SELECT k, a, b, g FROM TargetRows WHERE k = 2;", "[[2;[4];#;40]]");

        auto existingConflict = session.ExecuteQuery(R"(
            INSERT INTO TargetRows (k, a, b) VALUES (3, 3, 4), (1, 9, 9);
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(existingConflict.GetStatus(), EStatus::PRECONDITION_FAILED, existingConflict.GetIssues().ToString());
        fixture.Check("SELECT k, a, b, g FROM TargetRows ORDER BY k;",
            "[[1;[1];[2];12];[2;[4];#;40]]");
    }

    Y_UNIT_TEST(StoredSourceInsertOrRevertSuccessAndConflicts) {
        TTestFixture fixture(R"(
            CREATE TABLE TargetRows (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TargetRows (k, a, b) VALUES (1, 1, 2);");
        auto& session = fixture.QuerySession();

        auto success = session.ExecuteQuery(R"(
            INSERT OR REVERT INTO TargetRows (k, a, b) VALUES (2, 2, 3), (3, 3, 4);
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(success.IsSuccess(), success.GetIssues().ToString());
        fixture.Check("SELECT k, a, b, g FROM TargetRows WHERE k IN (2, 3) ORDER BY k;", "[[2;[2];[3];23];[3;[3];[4];34]]");

        auto duplicate = session.ExecuteQuery(R"(
            INSERT OR REVERT INTO TargetRows (k, a) VALUES (4, 4), (5, 5), (4, 6);
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(duplicate.IsSuccess(), duplicate.GetIssues().ToString());
        fixture.Check("SELECT k, g FROM TargetRows WHERE k IN (4, 5) ORDER BY k;", "[]");

        auto conflict = session.ExecuteQuery(R"(
            INSERT OR REVERT INTO TargetRows (k, a) VALUES (1, 9), (6, 6);
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(conflict.IsSuccess(), conflict.GetIssues().ToString());
        fixture.Check("SELECT k, a, b, g FROM TargetRows WHERE k IN (1, 6) ORDER BY k;", "[[1;[1];[2];12]]");
    }

    Y_UNIT_TEST(StoredMultiShardDmlMatrix) {
        TTestFixture fixture(R"(
            CREATE TABLE MultiShardStored (
                k Uint32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            ) WITH (
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_BY_LOAD = DISABLED,
                UNIFORM_PARTITIONS = 4
            );
        )");

        fixture.Exec(R"(
            INSERT INTO MultiShardStored (k, a, b) VALUES
                (1u, 1, 1),
                (1000000001u, 2, 1),
                (3000000001u, 3, 1),
                (4000000000u, 4, 1);
        )");
        fixture.Check("SELECT k, g FROM MultiShardStored VIEW idx_g ORDER BY g;", "[[1u;11];[1000000001u;21];[3000000001u;31];[4000000000u;41]]");

        // Partial UPSERT preserves omitted dependencies for existing rows and uses NULL for new rows.
        fixture.Exec(R"(
            UPSERT INTO MultiShardStored (k, a) VALUES
                (1u, 5), (1000000002u, 6), (3000000001u, 7);
        )");
        fixture.Check("SELECT k, a, b, g FROM MultiShardStored WHERE k IN (1u, 1000000002u, 3000000001u) ORDER BY k;", "[[1u;[5];[1];51];[1000000002u;[6];#;60];[3000000001u;[7];[1];71]]");

        // REPLACE resets omitted dependencies on two different shards.
        fixture.Exec(R"(
            REPLACE INTO MultiShardStored (k, a) VALUES
                (1000000001u, 8), (4000000000u, 9);
        )");
        fixture.Check("SELECT k, a, b, g FROM MultiShardStored WHERE k IN (1000000001u, 4000000000u) ORDER BY k;", "[[1000000001u;[8];#;80];[4000000000u;[9];#;90]]");

        fixture.Exec(R"(
            UPDATE MultiShardStored SET b = 5 WHERE k IN (1u, 3000000001u);
        )");
        fixture.Exec(R"(
            UPDATE MultiShardStored ON (k, a) VALUES
                (1000000001u, 10), (4000000000u, 11);
        )");
        fixture.Check("SELECT k, a, b, g FROM MultiShardStored ORDER BY k;",
            "[[1u;[5];[5];55];[1000000001u;[10];#;100];[1000000002u;[6];#;60];"
            "[3000000001u;[7];[5];75];[4000000000u;[11];#;110]]");

        // A conflict on the last shard rolls back a new row routed to the first shard.
        auto conflict = fixture.QuerySession().ExecuteQuery(R"(
            INSERT INTO MultiShardStored (k, a, b) VALUES
                (2u, 2, 2), (4000000000u, 12, 12);
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(conflict.GetStatus(), EStatus::PRECONDITION_FAILED, conflict.GetIssues().ToString());
        fixture.Check("SELECT k FROM MultiShardStored WHERE k = 2u;", "[]");

        fixture.Exec("DELETE FROM MultiShardStored WHERE g IN (55, 75);");
        fixture.Check("SELECT k, a, b, g FROM MultiShardStored ORDER BY k;", "[[1000000001u;[10];#;100];[1000000002u;[6];#;60];[4000000000u;[11];#;110]]");
        fixture.Check("SELECT k, g FROM MultiShardStored VIEW idx_g ORDER BY g;", "[[1000000002u;60];[1000000001u;100];[4000000000u;110]]");
    }

    Y_UNIT_TEST(StoredMultiShardBatchUpdateRecomputesGeneratedColumn) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableTableServiceConfig()->MutableBatchOperationSettings()->SetMaxBatchSize(2);
        appConfig.MutableTableServiceConfig()->MutableBatchOperationSettings()->SetPartitionExecutionLimit(2);
        TTestFixture fixture(R"(
            CREATE TABLE BatchStored (
                k Uint32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            ) WITH (
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_BY_LOAD = DISABLED,
                UNIFORM_PARTITIONS = 4
            );
        )", R"(
            UPSERT INTO BatchStored (k, a, b) VALUES
                (1u, 1, 1), (2u, 2, 2),
                (1100000000u, 3, 3), (1100000001u, 4, 4),
                (2200000000u, 5, 5), (2200000001u, 6, 6),
                (3300000000u, 7, 7), (3300000001u, 8, 8);
        )", appConfig);

        fixture.Exec(R"(
            BATCH UPDATE BatchStored SET a = 9 WHERE a % 2 = 1;
        )");
        const TString expected =
            "[[1u;[9];[1];91];[2u;[2];[2];22];"
            "[1100000000u;[9];[3];93];[1100000001u;[4];[4];44];"
            "[2200000000u;[9];[5];95];[2200000001u;[6];[6];66];"
            "[3300000000u;[9];[7];97];[3300000001u;[8];[8];88]]";
        fixture.Check("SELECT k, a, b, g FROM BatchStored ORDER BY k;", expected);
        fixture.Check("SELECT k, g FROM BatchStored VIEW idx_g ORDER BY g;",
            "[[2u;22];[1100000001u;44];[2200000001u;66];[3300000001u;88];"
            "[1u;91];[1100000000u;93];[2200000000u;95];[3300000000u;97]]");
    }

    Y_UNIT_TEST(StoredMultiShardBatchDeleteMaintainsGeneratedIndex) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableTableServiceConfig()->MutableBatchOperationSettings()->SetMaxBatchSize(2);
        appConfig.MutableTableServiceConfig()->MutableBatchOperationSettings()->SetPartitionExecutionLimit(2);
        TTestFixture fixture(R"(
            CREATE TABLE BatchStored (
                k Uint32 NOT NULL,
                a Int32,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            ) WITH (
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_BY_LOAD = DISABLED,
                UNIFORM_PARTITIONS = 4
            );
        )", R"(
            UPSERT INTO BatchStored (k, a, b) VALUES
                (1u, 1, 1), (2u, 2, 2),
                (1100000000u, 3, 3), (1100000001u, 4, 4),
                (2200000000u, 5, 5), (2200000001u, 6, 6),
                (3300000000u, 7, 7), (3300000001u, 8, 8);
        )", appConfig);

        fixture.Exec("BATCH DELETE FROM BatchStored WHERE a % 2 = 1;");
        fixture.Check("SELECT k, a, b, g FROM BatchStored ORDER BY k;", "[[2u;[2];[2];22];[1100000001u;[4];[4];44];" "[2200000001u;[6];[6];66];[3300000001u;[8];[8];88]]");
        fixture.Check("SELECT k, g FROM BatchStored VIEW idx_g ORDER BY g;", "[[2u;22];[1100000001u;44];[2200000001u;66];[3300000001u;88]]");
    }

    Y_UNIT_TEST(StoredMultiShardSplitRetriesGeneratedWrites) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableDefaultFromExpression(true);
        auto& writeActorSettings = *appConfig.MutableTableServiceConfig()->MutableWriteActorSettings();
        writeActorSettings.SetStartRetryDelayMs(100);
        writeActorSettings.SetMaxRetryDelayMs(1000);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false).SetUseRealThreads(false));
        auto client = kikimr.GetQueryClient();

        auto create = kikimr.RunCall([&] {
            return client.ExecuteQuery(R"(
                CREATE TABLE `/Root/SplitStored` (
                    k Uint32 NOT NULL,
                    a Int32,
                    b Int32,
                    v Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 42ul,
                    g Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) STORED,
                    PRIMARY KEY (k)
                ) WITH (
                    AUTO_PARTITIONING_BY_SIZE = DISABLED,
                    AUTO_PARTITIONING_BY_LOAD = DISABLED
                );
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto seed = kikimr.RunCall([&] {
            return client.ExecuteQuery("UPSERT INTO `/Root/SplitStored` (k, a, b, v) VALUES (1u, 8, 9, 7ul);",
                TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto edgeActor = runtime.AllocateEdgeActor();
        const auto initialShards = GetTableShards(&kikimr.GetTestServer(), edgeActor, "/Root/SplitStored");

        UNIT_ASSERT_VALUES_EQUAL_C(initialShards.size(), 1u, "expected one shard before the split");
        const ui64 splitShard = initialShards.front();

        std::unique_ptr<IEventHandle> heldWrite;
        std::atomic<ui64> writesToNewShards{0};
        THashSet<ui64> replacementShards;

        bool queryRequestPatched = false;
        bool interceptOriginalWrite = true;

        auto observer = [&](TAutoPtr<IEventHandle>& ev) -> TTestActorRuntime::EEventAction {
            if (!queryRequestPatched && ev->GetTypeRewrite() == TEvKqp::TEvQueryRequest::EventType) {
                queryRequestPatched = true;
                auto* request = ev->Get<TEvKqp::TEvQueryRequest>();
                auto userContext = MakeIntrusive<TUserRequestContext>("", "/Root", "");
                userContext->IsStreamingQuery = true;
                request->SetUserRequestContext(std::move(userContext));
                return TTestActorRuntime::EEventAction::PROCESS;
            }

            if (ev->GetTypeRewrite() == TEvPipeCache::EvForward) {
                auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                if (forward->Ev && forward->Ev->Type() == NEvents::TDataEvents::TEvWrite::EventType) {
                    if (interceptOriginalWrite && forward->TabletId == splitShard && !heldWrite) {
                        heldWrite.reset(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    if (replacementShards.contains(forward->TabletId)) {
                        ++writesToNewShards;
                    }
                }
            }

            return TTestActorRuntime::EEventAction::PROCESS;
        };

        auto savedObserver = runtime.SetObserverFunc(observer);
        Y_DEFER { runtime.SetObserverFunc(savedObserver); };

        auto session = kikimr.RunCall([&] {
            return client.GetSession().GetValueSync().GetSession();
        });

        auto future = kikimr.RunInThreadPool([&] {
            return session.ExecuteQuery(R"(
                UPSERT INTO `/Root/SplitStored` (k, a, b) VALUES
                    (1u, 1, 1), (5u, 5, 1), (9u, 9, 1),
                    (10u, 10, 1), (15u, 15, 1), (20u, 20, 1);
            )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
        });

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back([&](IEventHandle&) {
                return heldWrite.get() != nullptr;
            });
            runtime.DispatchEvents(options, TDuration::Seconds(30));
        }

        UNIT_ASSERT_C(heldWrite, "no in-flight write to the original shard was intercepted");

        SetSplitMergePartCountLimit(&runtime, -1);
        ui64 splitTxId = 0;
        for (ui32 attempt = 0; attempt < 120 && splitTxId == 0; ++attempt) {
            auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
            request->Record.SetExecTimeoutPeriod(Max<ui64>());

            auto& modifyScheme = *request->Record.MutableTransaction()->MutableModifyScheme();
            modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);

            auto& split = *modifyScheme.MutableSplitMergeTablePartitions();
            split.SetTablePath("/Root/SplitStored");
            split.AddSourceTabletId(splitShard);
            split.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetUint32(10u);

            runtime.Send(new IEventHandle(MakeTxProxyID(), edgeActor, request.Release()), 0, true);
            auto response = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(edgeActor);
            if (response->Get()->Record.GetStatus() == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress) {
                splitTxId = response->Get()->Record.GetTxId();
                break;
            }

            TDispatchOptions options;
            options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
            runtime.DispatchEvents(options, TDuration::MilliSeconds(50));
        }
        UNIT_ASSERT_C(splitTxId != 0, "the split was not accepted within the retry budget");

        auto notification = MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>();
        notification->Record.SetTxId(splitTxId);

        const auto schemeShard = NKikimr::Tests::ChangeStateStorage(NKikimr::Tests::SchemeRoot, kikimr.GetTestServer().GetSettings().Domain);
        runtime.SendToPipe(schemeShard, edgeActor, notification.Release(), 0, GetPipeConfigWithRetries());
        runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(edgeActor);

        const auto splitShards = GetTableShards(&kikimr.GetTestServer(), edgeActor, "/Root/SplitStored");
        UNIT_ASSERT_VALUES_EQUAL_C(splitShards.size(), 2u, "expected two shards after the split");
        UNIT_ASSERT_C(std::find(splitShards.begin(), splitShards.end(), splitShard) == splitShards.end(), "the split must replace the original shard");
        replacementShards.insert(splitShards.begin(), splitShards.end());

        interceptOriginalWrite = false;
        writesToNewShards = 0;
        runtime.Send(heldWrite.release());
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back([&](IEventHandle&) {
                return writesToNewShards > 0;
            });
            runtime.DispatchEvents(options, TDuration::Seconds(30));
        }

        UNIT_ASSERT_C(writesToNewShards > 0, "the in-flight batch was not retried against the shards created by the split");

        auto write = runtime.WaitFuture(future, TDuration::Seconds(60));
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        auto check = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(
                SELECT k, g, v FROM `/Root/SplitStored` ORDER BY k;
            )", TTxControl::NoTx()).ExtractValueSync();
        });

        UNIT_ASSERT_C(check.IsSuccess(), check.GetIssues().ToString());
        CompareYson("[[1u;11;7u];[5u;51;42u];[9u;91;42u];[10u;101;42u];[15u;151;42u];[20u;201;42u]]",
            FormatResultSetYson(check.GetResultSet(0)));
    }

    Y_UNIT_TEST(DropGeneratedUnlocksDependencyAlterAndDrop) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k)
            );
        )", "UPSERT INTO TestTable (k, a) VALUES (1, 10);");

        fixture.Exec("ALTER TABLE TestTable DROP COLUMN g;");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN a DROP NOT NULL;");
        fixture.Exec("UPDATE TestTable SET a = NULL WHERE k = 1;");
        fixture.Check("SELECT k, a FROM TestTable;", "[[1;#]]");

        fixture.Exec("ALTER TABLE TestTable DROP COLUMN a;");
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (2);");
        fixture.Check("SELECT k FROM TestTable ORDER BY k;", "[[1];[2]]");
    }

    Y_UNIT_TEST(AlterTtlOnGeneratedColumnsAndTheirDependency) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                created Timestamp,
                expires Timestamp GENERATED ALWAYS AS (created) STORED,
                projected Timestamp GENERATED ALWAYS AS (created) VIRTUAL,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec(R"(ALTER TABLE TestTable SET (TTL = Interval("PT1H") ON expires);)");
        fixture.Rejects("ALTER TABLE TestTable DROP COLUMN expires;", "Can't drop TTL column");
        fixture.Exec(R"(ALTER TABLE TestTable SET (TTL = Interval("PT1H") ON created);)");
        fixture.Rejects(R"(ALTER TABLE TestTable SET (TTL = Interval("PT1H") ON projected);)",
            "Cannot enable TTL on virtual generated column");
        fixture.Exec("ALTER TABLE TestTable RESET (TTL);");
        fixture.Exec("ALTER TABLE TestTable DROP COLUMN expires;");
    }

    Y_UNIT_TEST(TtlOnIndependentColumnWorks) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();

        auto exec = [&](const std::string& query) {
            auto result = querySession.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
        };

        exec(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                ttl_at Timestamp NOT NULL,
                PRIMARY KEY (k)
            );
        )");
        exec(R"(
            ALTER TABLE `/Root/TestTable`
            SET (TTL = Interval("PT1H") ON ttl_at);
        )");
        exec(R"(
            UPSERT INTO `/Root/TestTable` (k, a, ttl_at)
            VALUES (1, 10, Timestamp("2099-01-01T00:00:00Z"));
        )");

        auto selected = querySession.ExecuteQuery(
            "SELECT k, a, g FROM `/Root/TestTable`;", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(selected.IsSuccess(), selected.GetIssues().ToString());
        CompareYson("[[1;10;11]]", FormatResultSetYson(selected.GetResultSet(0)));

        auto tableSession = kikimr.GetTableClient().CreateSession().ExtractValueSync().GetSession();
        auto describe = tableSession.DescribeTable("/Root/TestTable").ExtractValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        const auto ttl = describe.GetTableDescription().GetTtlSettings();
        UNIT_ASSERT_C(ttl, "TTL metadata is missing");
        UNIT_ASSERT_VALUES_EQUAL(ttl->GetDateTypeColumn().GetColumnName(), "ttl_at");
        UNIT_ASSERT_VALUES_EQUAL(ttl->GetDateTypeColumn().GetExpireAfter(), TDuration::Hours(1));
    }

    Y_UNIT_TEST(StoredGeneratedColumnFamilyLifecycle) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();

        auto exec = [&](const std::string& query) {
            auto result = querySession.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
        };
        auto check = [&](const std::string& query, const TString& expected) {
            auto result = querySession.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
            CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
        };
        auto checkFamily = [&](const TString& expected) {
            auto tableSession = kikimr.GetTableClient().CreateSession().ExtractValueSync().GetSession();
            auto describe = tableSession.DescribeTable("/Root/TestTable").ExtractValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            for (const auto& column : describe.GetTableDescription().GetTableColumns()) {
                if (column.Name == "g") {
                    UNIT_ASSERT_VALUES_EQUAL(column.Family, expected);
                    return;
                }
            }
            UNIT_FAIL("generated column g is missing from DescribeTable");
        };

        exec(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 FAMILY Family1 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k),
                FAMILY Family1 (),
                FAMILY Family2 ()
            );
        )");
        exec("UPSERT INTO `/Root/TestTable` (k, a) VALUES (1, 10);");
        check("SELECT k, a, g FROM `/Root/TestTable`;", "[[1;10;11]]");
        checkFamily("Family1");

        exec("ALTER TABLE `/Root/TestTable` ALTER COLUMN g SET FAMILY Family2;");
        checkFamily("Family2");
        exec("UPDATE `/Root/TestTable` SET a = 20 WHERE k = 1;");
        check("SELECT k, a, g FROM `/Root/TestTable`;", "[[1;20;21]]");
    }

    Y_UNIT_TEST(TruncateGeneratedIndexedTable) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )");

        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 10), (2, 20);");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g ORDER BY g;", "[[1;11];[2;21]]");

        fixture.Exec("TRUNCATE TABLE TestTable;");
        fixture.Check("SELECT k, g FROM TestTable;", "[]");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g;", "[]");

        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (3, 30);");
        fixture.Check("SELECT k, a, g FROM TestTable;", "[[3;30;31]]");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 31;", "[[3;31]]");
    }

    Y_UNIT_TEST(CopyTablePreservesGeneratedColumn) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto queryClient = kikimr.GetQueryClient();
        auto querySession = queryClient.GetSession().GetValueSync().GetSession();

        auto exec = [&](const std::string& query) {
            auto result = querySession.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
        };
        auto check = [&](const std::string& query, const TString& expected) {
            auto result = querySession.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
            CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
        };

        exec(R"(
            CREATE TABLE `/Root/Source` (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )");
        exec("UPSERT INTO `/Root/Source` (k, a) VALUES (1, 10);");

        auto tableSession = kikimr.GetTableClient().CreateSession().ExtractValueSync().GetSession();
        auto copy = tableSession.CopyTable("/Root/Source", "/Root/Copy").ExtractValueSync();
        UNIT_ASSERT_C(copy.IsSuccess(), copy.GetIssues().ToString());

        check("SELECT k, a, g FROM `/Root/Copy`;", "[[1;10;11]]");
        check("SELECT k, g FROM `/Root/Copy` VIEW idx_g WHERE g = 11;", "[[1;11]]");
        const auto ddl = GetShowCreateTable(querySession, "/Root/Copy");
        UNIT_ASSERT_STRING_CONTAINS_C(ddl, "GENERATED ALWAYS AS (a + 1) STORED", ddl);

        exec(R"(
            UPSERT INTO `/Root/Copy` (k, a) VALUES (2, 20);
            UPDATE `/Root/Copy` SET a = 30 WHERE k = 1;
        )");
        check("SELECT k, a, g FROM `/Root/Copy` ORDER BY k;", "[[1;30;31];[2;20;21]]");
        check("SELECT k, g FROM `/Root/Copy` VIEW idx_g WHERE g = 31;", "[[1;31]]");
        check("SELECT k, g FROM `/Root/Copy` VIEW idx_g WHERE g = 11;", "[]");
        check("SELECT k, a, g FROM `/Root/Source`;", "[[1;10;11]]");
        check("SELECT k, g FROM `/Root/Source` VIEW idx_g WHERE g = 11;", "[[1;11]]");
        check("SELECT k, g FROM `/Root/Source` VIEW idx_g WHERE g = 31;", "[]");
    }

    Y_UNIT_TEST(StoredGeneratedRejectedForColumnTable) {
        CheckGeneratedColumnRejected(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                g Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) STORED,
                PRIMARY KEY (k)
            ) WITH (STORE = COLUMN);
        )", "Generated columns are not supported in column tables");
    }

    Y_UNIT_TEST_TWIN(CreateGeneratedRejectsPostgreSQLType, Stored) {
        TTestFixture fixture("CREATE TABLE TestTable (k Int32 NOT NULL, payload PgText, PRIMARY KEY (k));",
            "", GeneratedColumnsPgAppConfig());

        fixture.Rejects(WithGeneratedColumnMode(R"(
            CREATE TABLE GeneratedPg (
                k Int32 NOT NULL,
                payload PgText,
                g PgText GENERATED ALWAYS AS (payload) {mode},
                PRIMARY KEY (k)
            );
        )", Stored), "PostgreSQL types are not supported for columns with DEFAULT or GENERATED expressions");
    }

    Y_UNIT_TEST(StoredTypesDecimalStringUtf8) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                decimal_value Decimal(22, 9) NOT NULL,
                string_value String NOT NULL,
                utf8_value Utf8 NOT NULL,
                g_decimal Decimal(22, 9) NOT NULL GENERATED ALWAYS AS (decimal_value) STORED,
                g_string String NOT NULL GENERATED ALWAYS AS (string_value) STORED,
                g_utf8 Utf8 NOT NULL GENERATED ALWAYS AS (utf8_value) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec(R"(
            INSERT INTO TestTable (k, decimal_value, string_value, utf8_value)
            VALUES (1, Decimal("12.34", 22, 9), "bytes-one", Utf8("Utf8-One"));
        )");
        fixture.Check(R"(
            SELECT g_decimal, g_string, g_utf8 FROM TestTable;
        )", R"([["12.34";"bytes-one";"Utf8-One"]])");

        fixture.Exec(R"(
            UPDATE TestTable SET
                decimal_value = Decimal("98.765", 22, 9),
                string_value = "bytes-two",
                utf8_value = Utf8("Utf8-Two")
            WHERE k = 1;
        )");
        fixture.Check(R"(
            SELECT g_decimal, g_string, g_utf8 FROM TestTable;
        )", R"([["98.765";"bytes-two";"Utf8-Two"]])");
    }

    Y_UNIT_TEST(StoredTypesTemporal) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                date_value Date NOT NULL,
                datetime_value Datetime NOT NULL,
                timestamp_value Timestamp NOT NULL,
                interval_value Interval NOT NULL,
                g_date Date NOT NULL GENERATED ALWAYS AS (date_value) STORED,
                g_datetime Datetime NOT NULL GENERATED ALWAYS AS (datetime_value) STORED,
                g_timestamp Timestamp NOT NULL GENERATED ALWAYS AS (timestamp_value) STORED,
                g_interval Interval NOT NULL GENERATED ALWAYS AS (interval_value) STORED,
                PRIMARY KEY (k)
            );
        )");

        auto check = [&](const TString& date, const TString& datetime, const TString& timestamp, i64 intervalMicros) {
            auto result = fixture.QuerySession().ExecuteQuery(R"(
                SELECT g_date, g_datetime, g_timestamp, g_interval FROM TestTable;
            )", TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g_date").GetDate(), TInstant::ParseIso8601(date));
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g_datetime").GetDatetime(), TInstant::ParseIso8601(datetime));
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g_timestamp").GetTimestamp(), TInstant::ParseIso8601(timestamp));
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g_interval").GetInterval(), intervalMicros);
            UNIT_ASSERT(!parser.TryNextRow());
        };

        fixture.Exec(R"(
            INSERT INTO TestTable (k, date_value, datetime_value, timestamp_value, interval_value)
            VALUES (
                1, Date("2007-07-07"), Datetime("2008-08-08T08:08:08Z"),
                Timestamp("2009-09-09T09:09:09.09Z"), Interval("P10D")
            );
        )");
        check("2007-07-07", "2008-08-08T08:08:08Z", "2009-09-09T09:09:09.09Z", TDuration::Days(10).MicroSeconds());

        fixture.Exec(R"(
            UPDATE TestTable SET
                date_value = Date("2010-10-10"),
                datetime_value = Datetime("2011-11-11T11:11:11Z"),
                timestamp_value = Timestamp("2012-12-12T12:12:12.123456Z"),
                interval_value = Interval("PT2H")
            WHERE k = 1;
        )");
        check("2010-10-10", "2011-11-11T11:11:11Z", "2012-12-12T12:12:12.123456Z", TDuration::Hours(2).MicroSeconds());
    }

    Y_UNIT_TEST(StoredTypesUuidDyNumberJsonDocument) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                uuid_value Uuid NOT NULL,
                dynumber_value DyNumber NOT NULL,
                document_value JsonDocument NOT NULL,
                g_uuid Uuid NOT NULL GENERATED ALWAYS AS (uuid_value) STORED,
                g_dynumber DyNumber NOT NULL GENERATED ALWAYS AS (dynumber_value) STORED,
                g_json JsonDocument NOT NULL GENERATED ALWAYS AS (document_value) STORED,
                PRIMARY KEY (k)
            );
        )");

        auto check = [&](const TString& uuid, const TString& dynumber, const TString& json) {
            auto result = fixture.QuerySession().ExecuteQuery(R"(
                SELECT g_uuid, g_dynumber, g_json FROM TestTable;
            )", TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g_uuid").GetUuid().ToString(), uuid);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g_dynumber").GetDyNumber(), dynumber);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g_json").GetJsonDocument(), json);
            UNIT_ASSERT(!parser.TryNextRow());
        };

        fixture.Exec(R"(
            INSERT INTO TestTable (k, uuid_value, dynumber_value, document_value)
            VALUES (
                1, Uuid("550e8400-e29b-41d4-a716-446655440000"),
                DyNumber("15.15"), JsonDocument("[14]")
            );
        )");
        check("550e8400-e29b-41d4-a716-446655440000", ".1515e2", "[14]");

        fixture.Exec(R"(
            UPDATE TestTable SET
                uuid_value = Uuid("5b99a330-04ef-4f1a-9b64-ba6d5f44eafe"),
                dynumber_value = DyNumber("60.5"),
                document_value = JsonDocument("[24]")
            WHERE k = 1;
        )");
        check("5b99a330-04ef-4f1a-9b64-ba6d5f44eafe", ".605e2", "[24]");
    }

    Y_UNIT_TEST(StoredNullableResultWithIndex) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                enabled Bool NOT NULL,
                g Int32 GENERATED ALWAYS AS (
                    CASE WHEN enabled THEN a ELSE NULL END
                ) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )");

        fixture.Exec(R"(
            INSERT INTO TestTable (k, a, enabled) VALUES
                (1, 10, false),
                (2, 20, false),
                (3, 30, true);
        )");
        fixture.Check("SELECT k, g FROM TestTable ORDER BY k;", "[[1;#];[2;#];[3;[30]]]");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 30;", "[[3;[30]]]");

        fixture.Exec("UPDATE TestTable SET enabled = true WHERE k = 1;");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 10;", "[[1;[10]]]");

        fixture.Exec("UPDATE TestTable SET enabled = false WHERE k = 1;");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 10;", "[]");
        fixture.Check("SELECT k, g FROM TestTable WHERE k <= 2 ORDER BY k;", "[[1;#];[2;#]]");

        fixture.Exec("UPDATE TestTable SET enabled = true WHERE k = 2;");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g WHERE g = 20;", "[[2;[20]]]");
    }

    Y_UNIT_TEST(StoredComplexExpressionsMaterialize) {
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                n Int32 NOT NULL,
                adjustment Int32 NOT NULL,
                utf8_value Utf8 NOT NULL,
                g_case Int32 NOT NULL GENERATED ALWAYS AS (
                    CASE WHEN n > 0 THEN n * 10 ELSE -1 END
                ) STORED,
                g_unicode Utf8 NOT NULL GENERATED ALWAYS AS (Unicode::ToLower(utf8_value)) STORED,
                g_list Int32 NOT NULL GENERATED ALWAYS AS (
                    COALESCE(
                        ListSum(ListMap(AsList(n, adjustment), ($item) -> {
                            RETURN $item * 2;
                        })),
                        0
                    )
                ) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec(R"(
            INSERT INTO TestTable (k, n, adjustment, utf8_value) VALUES (1, 2, 3, Utf8("MiXeD"));
        )");
        fixture.Check(R"(
            SELECT n, g_case, g_unicode, g_list FROM TestTable;
        )", R"([[2;20;"mixed";10]])");

        fixture.Exec(R"(
            UPDATE TestTable SET n = -1, adjustment = 0, utf8_value = Utf8("UPdAtEd") WHERE k = 1;
        )");
        fixture.Check(R"(
            SELECT n, g_case, g_unicode, g_list FROM TestTable;
        )", R"([[-1;-1;"updated";-2]])");
    }

    Y_UNIT_TEST(TableApiExecuteDataQueryMaterializesStoredColumn) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().ExtractValueSync().GetSession();

        auto scheme = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());

        auto result = session.ExecuteDataQuery(R"(
            INSERT INTO `/Root/TestTable` (k, a) VALUES (1, 10), (2, 20);
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        result = session.ExecuteDataQuery(R"(
            UPDATE `/Root/TestTable` SET a = 30 WHERE k = 1;
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        result = session.ExecuteDataQuery(R"(
            SELECT k, a, g FROM `/Root/TestTable` ORDER BY k;
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson("[[1;30;31];[2;20;21]]", FormatResultSetYson(result.GetResultSet(0)));

        result = session.ExecuteDataQuery(R"(
            SELECT k, g FROM `/Root/TestTable` VIEW idx_g WHERE g = 31;
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson("[[1;31]]", FormatResultSetYson(result.GetResultSet(0)));
    }

    Y_UNIT_TEST(ReadTableReturnsStoredGeneratedColumn) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().ExtractValueSync().GetSession();

        auto scheme = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a * 10) STORED,
                PRIMARY KEY (k)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());

        auto result = session.ExecuteDataQuery(R"(
            INSERT INTO `/Root/TestTable` (k, a) VALUES (1, 1), (2, 2);
            UPDATE `/Root/TestTable` SET a = 3 WHERE k = 1;
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto settings = NYdb::NTable::TReadTableSettings()
            .Ordered()
            .AppendColumns("k")
            .AppendColumns("a")
            .AppendColumns("g");
        auto iterator = session.ReadTable("/Root/TestTable", settings).ExtractValueSync();
        UNIT_ASSERT_C(iterator.IsSuccess(), iterator.GetIssues().ToString());

        ui32 rowIndex = 0;
        for (;;) {
            auto part = iterator.ReadNext().ExtractValueSync();
            if (!part.IsSuccess()) {
                UNIT_ASSERT_C(part.EOS(), part.GetIssues().ToString());
                break;
            }

            TResultSetParser parser(part.ExtractPart());
            while (parser.TryNextRow()) {
                if (rowIndex == 0) {
                    UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("k").GetOptionalInt32().value(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("a").GetOptionalInt32().value(), 3);
                    UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g").GetOptionalInt32().value(), 30);
                } else if (rowIndex == 1) {
                    UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("k").GetOptionalInt32().value(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("a").GetOptionalInt32().value(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("g").GetOptionalInt32().value(), 20);
                } else {
                    UNIT_FAIL("ReadTable returned an unexpected extra row");
                }
                ++rowIndex;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(rowIndex, 2u);
    }

    Y_UNIT_TEST(PreparedQueryRecompilesAfterSchemaChange) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().ExtractValueSync().GetSession();

        auto scheme = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());

        auto prepare = session.PrepareDataQuery(R"(
            DECLARE $k AS Int32;
            DECLARE $a AS Int32;
            UPSERT INTO `/Root/TestTable` (k, a) VALUES ($k, $a);
        )").ExtractValueSync();
        UNIT_ASSERT_C(prepare.IsSuccess(), prepare.GetIssues().ToString());
        auto prepared = prepare.GetQuery();

        auto executePrepared = [&](i32 k, i32 a) {
            auto params = tableClient.GetParamsBuilder()
                .AddParam("$k").Int32(k).Build()
                .AddParam("$a").Int32(a).Build()
                .Build();
            for (ui32 attempt = 0; attempt < 5; ++attempt) {
                auto result = prepared.Execute(NYdb::NTable::TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();
                if (result.IsSuccess()) {
                    return;
                }
                UNIT_ASSERT_C(result.GetStatus() == EStatus::UNAVAILABLE || result.GetStatus() == EStatus::ABORTED, result.GetIssues().ToString());
            }
            UNIT_FAIL("prepared generated-column query did not recover after schema change");
        };

        executePrepared(1, 10);
        TKqpCounters counters(kikimr.GetTestServer().GetRuntime()->GetAppData().Counters);
        const auto recompilesBeforeAlter = counters.RecompileRequestGet()->Val();

        auto alter = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/TestTable` ADD COLUMN extra String;
        )").ExtractValueSync();
        UNIT_ASSERT_C(alter.IsSuccess(), alter.GetIssues().ToString());

        executePrepared(2, 20);
        UNIT_ASSERT_VALUES_EQUAL(counters.RecompileRequestGet()->Val(), recompilesBeforeAlter + 1);

        auto result = session.ExecuteDataQuery(R"(
            SELECT k, a, g FROM `/Root/TestTable` ORDER BY k;
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson("[[1;10;11];[2;20;21]]", FormatResultSetYson(result.GetResultSet(0)));
    }

    Y_UNIT_TEST(CachedQueryInvalidatesAfterSchemaChange) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().ExtractValueSync().GetSession();

        auto scheme = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k)
            );
        )").ExtractValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());

        const TString query = R"(
            DECLARE $k AS Int32;
            DECLARE $a AS Int32;
            UPSERT INTO `/Root/TestTable` (k, a) VALUES ($k, $a);
        )";
        auto executeCached = [&](i32 k, i32 a) {
            auto params = tableClient.GetParamsBuilder()
                .AddParam("$k").Int32(k).Build()
                .AddParam("$a").Int32(a).Build()
                .Build();
            auto settings = NYdb::NTable::TExecDataQuerySettings()
                .KeepInQueryCache(true)
                .CollectQueryStats(NYdb::NTable::ECollectQueryStatsMode::Basic);
            auto result = session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx(), params, settings).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_C(result.GetStats().has_value(), "cached query returned no compilation stats");
            return NYdb::TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache();
        };

        UNIT_ASSERT_VALUES_EQUAL(executeCached(1, 10), false);
        UNIT_ASSERT_VALUES_EQUAL(executeCached(1, 20), true);

        auto alter = session.ExecuteSchemeQuery(R"(
            ALTER TABLE `/Root/TestTable` ADD COLUMN extra String;
        )").ExtractValueSync();
        UNIT_ASSERT_C(alter.IsSuccess(), alter.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(executeCached(1, 30), false);
        auto result = session.ExecuteDataQuery(R"(
            SELECT k, a, g FROM `/Root/TestTable`;
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson("[[1;30;31]]", FormatResultSetYson(result.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(StreamWriteModesMaterializeStoredColumn, EnableStreamWrite) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(EnableStreamWrite);
        TTestFixture fixture(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                b Int32,
                g Int32 NOT NULL GENERATED ALWAYS AS (a * 10 + COALESCE(b, 0)) STORED,
                PRIMARY KEY (k),
                INDEX idx_g GLOBAL SYNC ON (g)
            );
        )", "", appConfig);

        fixture.Exec("INSERT INTO TestTable (k, a, b) VALUES (1, 10, 1);");
        fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 20), (2, 30);");
        fixture.Exec("UPDATE TestTable SET b = 2 WHERE k = 2;");

        fixture.Check("SELECT k, a, b, g FROM TestTable ORDER BY k;", "[[1;20;[1];201];[2;30;[2];302]]");
        fixture.Check("SELECT k, g FROM TestTable VIEW idx_g ORDER BY g;", "[[1;201];[2;302]]");
    }

    Y_UNIT_TEST(StreamExecuteQueryMaterializesStoredColumn) {
        auto appConfig = GeneratedColumnsAppConfig();
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto queryClient = kikimr.GetQueryClient();

        auto setup = queryClient.ExecuteQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k)
            );
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(setup.IsSuccess(), setup.GetIssues().ToString());

        setup = queryClient.ExecuteQuery(R"(
            INSERT INTO `/Root/TestTable` (k, a) VALUES (1, 10);
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(setup.IsSuccess(), setup.GetIssues().ToString());

        auto iterator = queryClient.StreamExecuteQuery(R"(
            UPDATE `/Root/TestTable` SET a = 20 WHERE k = 1 RETURNING k, a, g;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(iterator.IsSuccess(), iterator.GetIssues().ToString());
        CompareYson("[[1;20;21]]", StreamResultToYson(iterator));

        auto selected = queryClient.ExecuteQuery(R"(
            SELECT k, a, g FROM `/Root/TestTable`;
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(selected.IsSuccess(), selected.GetIssues().ToString());
        CompareYson("[[1;20;21]]", FormatResultSetYson(selected.GetResultSet(0)));
    }

    Y_UNIT_TEST(ExecuteScriptMaterializesStoredColumn) {
        auto appConfig = GeneratedColumnsAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableDefaultFromExpression(true);
        TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto queryClient = kikimr.GetQueryClient();

        auto setup = queryClient.ExecuteQuery(R"(
            CREATE TABLE `/Root/TestTable` (
                k Int32 NOT NULL,
                a Int32 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 50, 0),
                g Int32 NOT NULL GENERATED ALWAYS AS (a + 1) STORED,
                PRIMARY KEY (k)
            );
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(setup.IsSuccess(), setup.GetIssues().ToString());

        setup = queryClient.ExecuteQuery(R"(
            INSERT INTO `/Root/TestTable` (k, a) VALUES (1, 10);
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(setup.IsSuccess(), setup.GetIssues().ToString());

        auto operation = queryClient.ExecuteScript(R"(
            UPDATE `/Root/TestTable` SET a = 40 WHERE k = 1;
            INSERT INTO `/Root/TestTable` (k) VALUES (2);
            SELECT k, a, g FROM `/Root/TestTable` ORDER BY k;
        )").ExtractValueSync();
        UNIT_ASSERT_C(operation.Status().IsSuccess(), operation.Status().GetIssues().ToString());

        NOperation::TOperationClient operationClient(kikimr.GetDriver());
        const auto deadline = TInstant::Now() + TDuration::Seconds(60);
        while (!operation.Ready() && TInstant::Now() < deadline) {
            operation = operationClient.Get<TScriptExecutionOperation>(operation.Id()).ExtractValueSync();
            UNIT_ASSERT_C(operation.Status().IsSuccess(), operation.Status().GetIssues().ToString());
            if (!operation.Ready()) {
                Sleep(TDuration::MilliSeconds(10));
            }
        }
        UNIT_ASSERT_C(operation.Ready(), "script execution did not finish within the retry budget");
        UNIT_ASSERT_VALUES_EQUAL_C(operation.Metadata().ExecStatus, EExecStatus::Completed, operation.Status().GetIssues().ToString());

        auto fetched = queryClient.FetchScriptResults(operation.Id(), 0).ExtractValueSync();
        UNIT_ASSERT_C(fetched.IsSuccess(), fetched.GetIssues().ToString());
        CompareYson("[[1;40;41];[2;50;51]]", FormatResultSetYson(fetched.GetResultSet()));

        auto selected = queryClient.ExecuteQuery(R"(
            SELECT k, a, g FROM `/Root/TestTable` ORDER BY k;
        )", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(selected.IsSuccess(), selected.GetIssues().ToString());
        CompareYson("[[1;40;41];[2;50;51]]", FormatResultSetYson(selected.GetResultSet(0)));
    }
}

Y_UNIT_TEST_SUITE(GeneratedStoredStreamLookup) {
    static constexpr const char* StreamLookupDDL = R"(
        CREATE TABLE GcTable (
            k Int32 NOT NULL,
            a Int32,
            b Int32,
            g Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED,
            PRIMARY KEY (k)
        );
    )";

    Y_UNIT_TEST(Insert) {
        TTestFixture fixture(StreamLookupDDL);
        // INSERT materializes a brand new row; missing dependencies default to NULL, never read back
        fixture.CheckStreamLookup("INSERT INTO GcTable (k, a) VALUES (1, 2);", /* expected */ false);
    }

    Y_UNIT_TEST(Replace) {
        TTestFixture fixture(StreamLookupDDL);
        // REPLACE overwrites the whole row; omitted dependencies become NULL, never read back
        fixture.CheckStreamLookup("REPLACE INTO GcTable (k, a) VALUES (1, 2);", /* expected */ false);
    }

    Y_UNIT_TEST(Upsert) {
        TTestFixture fixture(StreamLookupDDL);
        // Every dependency supplied -> generated value computed inline, no read-back
        fixture.CheckStreamLookup("UPSERT INTO GcTable (k, a, b) VALUES (1, 2, 3);", /* expected */ false);
        // Dependency b omitted -> its current value is read back via a stream lookup
        fixture.CheckStreamLookup("UPSERT INTO GcTable (k, a) VALUES (1, 2);", /* expected */ true);
    }

    Y_UNIT_TEST(UpdateOn) {
        TTestFixture fixture(StreamLookupDDL);
        // Every dependency supplied -> generated value computed inline, no read-back
        fixture.CheckStreamLookup("UPDATE GcTable ON (k, a, b) VALUES (1, 2, 3);", /* expected */ false);
        // Dependency b omitted -> its current value is read back via a stream lookup
        fixture.CheckStreamLookup("UPDATE GcTable ON (k, a) VALUES (1, 2);", /* expected */ true);
    }

    Y_UNIT_TEST(Update) {
        TTestFixture fixture(StreamLookupDDL);
        // UPDATE ... WHERE already reads the full row to apply the filter,
        // so the generated column is recomputed inline from those values
        fixture.CheckStreamLookup("UPDATE GcTable SET a = 2, b = 3 WHERE k = 1;", /* expected */ false);
        fixture.CheckStreamLookup("UPDATE GcTable SET a = 2 WHERE k = 1;", /* expected */ false);
    }

    Y_UNIT_TEST(DependenciesSurviveSchemeShardRestart) {
        TTestFixture fixture(StreamLookupDDL);

        fixture.CheckStreamLookup("UPSERT INTO GcTable (k, a) VALUES (1, 2);", /* expected */ true);
        fixture.Exec("UPSERT INTO GcTable (k, a, b) VALUES (5, 10, 100);");

        fixture.RestartSchemeShard("/Root/GcTable");

        fixture.CheckStreamLookup("UPSERT INTO GcTable (k, a) VALUES (3, 4) /* after restart */;", /* expected */ true);

        fixture.Exec("UPSERT INTO GcTable (k, a) VALUES (5, 20);");
        fixture.Check("SELECT k, a, b, g FROM GcTable WHERE k = 5;", "[[5;[20];[100];[120]]]");
    }
}

    Y_UNIT_TEST_SUITE(GeneratedVirtual) {
        Y_UNIT_TEST_QUAD(ReturningProjectionMatrix, EnableStreamWrite, AlterAddColumn) {
            CheckVirtualReturningProjectionMatrix(EnableStreamWrite, AlterAddColumn);
        }

        Y_UNIT_TEST_QUAD(ReturningSelectSourceForms, EnableStreamWrite, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(EnableStreamWrite);

            TTestFixture fixture(VirtualTableDDL("VReturningTarget", R"(
                CREATE TABLE VReturningSource (
                    k Int32 NOT NULL,
                    a Int32,
                    PRIMARY KEY (k)
                );
                CREATE TABLE VReturningTarget (
                    k Int32 NOT NULL,
                    a Int32,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10) VIRTUAL)"}, AlterAddColumn), R"(
                UPSERT INTO VReturningSource (k, a) VALUES
                    (1, 11), (2, 22), (3, 33), (4, 44), (5, 55);
                UPSERT INTO VReturningTarget (k, a) VALUES (4, 4), (5, 5);
            )", appConfig);

            fixture.CheckReturning(
                R"(
                    INSERT INTO VReturningTarget (k, a)
                    SELECT k, a FROM VReturningSource WHERE k = 1
                    RETURNING *;
                )",
                "SELECT a, k, v FROM VReturningTarget WHERE k = 1;",
                "[[[11];1;110]]");
            fixture.CheckReturning(
                R"(
                    INSERT OR REVERT INTO VReturningTarget (k, a)
                    SELECT k, a FROM VReturningSource WHERE k = 2
                    RETURNING v, a, k;
                )",
                "SELECT v, a, k FROM VReturningTarget WHERE k = 2;",
                "[[220;[22];2]]");
            fixture.CheckReturning(
                R"(
                    UPSERT INTO VReturningTarget (k, a)
                    SELECT k, a FROM VReturningSource WHERE k = 3
                    RETURNING k, v;
                )",
                "SELECT k, v FROM VReturningTarget WHERE k = 3;",
                "[[3;330]]");
            fixture.CheckReturning(
                R"(
                    REPLACE INTO VReturningTarget (k, a)
                    SELECT k, a FROM VReturningSource WHERE k = 4
                    RETURNING a, v, k;
                )",
                "SELECT a, v, k FROM VReturningTarget WHERE k = 4;",
                "[[[44];440;4]]");
            fixture.CheckReturning(
                R"(
                    UPDATE VReturningTarget ON
                    SELECT k, a FROM VReturningSource WHERE k = 5
                    RETURNING v, k, a;
                )",
                "SELECT v, k, a FROM VReturningTarget WHERE k = 5;",
                "[[550;5;[55]]]");
            CompareYson(
                "[[220;2]]",
                fixture.QueryYson(R"(
                    DELETE FROM VReturningTarget ON
                    SELECT k FROM VReturningSource WHERE k = 2
                    RETURNING v, k;
                )"));
            fixture.Check("SELECT k FROM VReturningTarget WHERE k = 2;", "[]");
        }

        Y_UNIT_TEST_QUAD(ReturningMultipleDmlStatements, EnableStreamWrite, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(EnableStreamWrite);

            TTestFixture fixture(VirtualTableDDL("VReturningStatements", R"(
                CREATE TABLE VReturningStatements (
                    k Int32 NOT NULL,
                    a Int32,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10) VIRTUAL)"}, AlterAddColumn), "", appConfig);

            auto result = fixture.QuerySession().ExecuteQuery(R"(
                INSERT INTO VReturningStatements (k, a) VALUES (1, 10) RETURNING *;
                UPDATE VReturningStatements SET a = 20 WHERE v = 100 RETURNING v, k, a;
                DELETE FROM VReturningStatements WHERE v = 200 RETURNING k, v;
            )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 3u);
            CompareYson("[[[10];1;100]]", FormatResultSetYson(result.GetResultSet(0)));
            CompareYson("[[200;1;[20]]]", FormatResultSetYson(result.GetResultSet(1)));
            CompareYson("[[1;200]]", FormatResultSetYson(result.GetResultSet(2)));
            fixture.Check("SELECT k FROM VReturningStatements;", "[]");
        }

        Y_UNIT_TEST_QUAD(ReturningAcrossInteractiveTransaction, EnableStreamWrite, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(EnableStreamWrite);

            TTestFixture fixture(VirtualTableDDL("VReturningTx", R"(
                CREATE TABLE VReturningTx (
                    k Int32 NOT NULL,
                    a Int32,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10) VIRTUAL)"}, AlterAddColumn), "", appConfig);
            auto& session = fixture.QuerySession();

            auto insert = session.ExecuteQuery(R"(
                INSERT INTO VReturningTx (k, a) VALUES (1, 10), (2, 20) RETURNING v, k;
            )", TTxControl::BeginTx()).ExtractValueSync();
            UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());
            CompareYsonUnordered("[[100;1];[200;2]]", FormatResultSetYson(insert.GetResultSet(0)));
            auto insertTx = insert.GetTransaction();
            UNIT_ASSERT(insertTx && insertTx->IsActive());

            auto update = session.ExecuteQuery(R"(
                UPDATE VReturningTx SET a = 30 WHERE v = 100 RETURNING *;
            )", TTxControl::Tx(*insertTx)).ExtractValueSync();
            UNIT_ASSERT_C(update.IsSuccess(), update.GetIssues().ToString());
            CompareYson("[[[30];1;300]]", FormatResultSetYson(update.GetResultSet(0)));
            auto updateTx = update.GetTransaction();
            UNIT_ASSERT(updateTx && updateTx->IsActive());

            auto erase = session.ExecuteQuery(R"(
                DELETE FROM VReturningTx WHERE v = 200 RETURNING a, v, k;
            )", TTxControl::Tx(*updateTx).CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(erase.IsSuccess(), erase.GetIssues().ToString());
            CompareYson("[[[20];200;2]]", FormatResultSetYson(erase.GetResultSet(0)));
            fixture.Check("SELECT k, a, v FROM VReturningTx ORDER BY k;", "[[1;[30];300]]");

            auto pendingInsert = session.ExecuteQuery(R"(
                UPSERT INTO VReturningTx (k, a) VALUES (3, 40) RETURNING *;
            )", TTxControl::BeginTx()).ExtractValueSync();
            UNIT_ASSERT_C(pendingInsert.IsSuccess(), pendingInsert.GetIssues().ToString());
            CompareYson("[[[40];3;400]]", FormatResultSetYson(pendingInsert.GetResultSet(0)));
            auto rollbackTx = pendingInsert.GetTransaction();
            UNIT_ASSERT(rollbackTx && rollbackTx->IsActive());

            auto pendingUpdate = session.ExecuteQuery(R"(
                UPDATE VReturningTx SET a = 50 WHERE v = 400 RETURNING v, k;
            )", TTxControl::Tx(*rollbackTx)).ExtractValueSync();
            UNIT_ASSERT_C(pendingUpdate.IsSuccess(), pendingUpdate.GetIssues().ToString());
            CompareYson("[[500;3]]", FormatResultSetYson(pendingUpdate.GetResultSet(0)));
            auto activeTx = pendingUpdate.GetTransaction();
            UNIT_ASSERT(activeTx && activeTx->IsActive());

            auto rollback = activeTx->Rollback().ExtractValueSync();
            UNIT_ASSERT_C(rollback.IsSuccess(), rollback.GetIssues().ToString());
            fixture.Check("SELECT k FROM VReturningTx WHERE k = 3;", "[]");
        }

        Y_UNIT_TEST_QUAD(ReturningAfterSchemaChanges, EnableStreamWrite, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(EnableStreamWrite);

            TTestFixture fixture(VirtualTableDDL("VReturningDdl", R"(
                CREATE TABLE VReturningDdl (
                    k Int32 NOT NULL,
                    a Int32,
                    tag String,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) * 10) VIRTUAL)"}, AlterAddColumn), "", appConfig);

            fixture.CheckReturning(
                "INSERT INTO VReturningDdl (k, a, tag) VALUES (1, 10, \"one\") RETURNING k, v;",
                "SELECT k, v FROM VReturningDdl WHERE k = 1;",
                "[[1;100]]");

            fixture.Exec("ALTER TABLE VReturningDdl ADD INDEX idx_a GLOBAL SYNC ON (a) COVER (tag);");
            fixture.CheckReturning(
                "UPDATE VReturningDdl SET a = 20 WHERE v = 100 RETURNING v, k, a;",
                "SELECT v, k, a FROM VReturningDdl WHERE k = 1;",
                "[[200;1;[20]]]");
            fixture.Check(
                "SELECT k, v FROM VReturningDdl VIEW idx_a WHERE a = 20;",
                "[[1;200]]");

            fixture.Exec("ALTER TABLE VReturningDdl ADD INDEX idx_tag GLOBAL UNIQUE ON (tag);");
            fixture.CheckReturning(
                "UPSERT INTO VReturningDdl (k, a, tag) VALUES (2, 25, \"two\") RETURNING *;",
                "SELECT a, k, tag, v FROM VReturningDdl WHERE k = 2;",
                "[[[25];2;[\"two\"];250]]");
            fixture.Check(
                "SELECT k, v FROM VReturningDdl VIEW idx_tag WHERE tag = \"two\";",
                "[[2;250]]");

            fixture.Exec("ALTER TABLE VReturningDdl DROP INDEX idx_a;");
            fixture.Exec("ALTER TABLE VReturningDdl DROP INDEX idx_tag;");
            fixture.Exec("ALTER TABLE VReturningDdl ADD INDEX idx_async GLOBAL ASYNC ON (tag) COVER (a);");
            fixture.CheckReturning(
                "REPLACE INTO VReturningDdl (k, a, tag) VALUES (2, 30, \"two-new\") RETURNING k, a, v;",
                "SELECT k, a, v FROM VReturningDdl WHERE k = 2;",
                "[[2;[30];300]]");
            fixture.CheckStaleEventually(
                "SELECT k, a, v FROM VReturningDdl VIEW idx_async WHERE tag = \"two-new\";",
                "[[2;[30];300]]");
            fixture.Exec("ALTER TABLE VReturningDdl DROP INDEX idx_async;");

            fixture.Exec("ALTER TABLE VReturningDdl ADD COLUMN extra Int32;");
            fixture.CheckReturning(
                "UPSERT INTO VReturningDdl (k, a, tag, extra) VALUES (3, 30, \"three\", 7) RETURNING extra, v, k;",
                "SELECT extra, v, k FROM VReturningDdl WHERE k = 3;",
                "[[[7];300;3]]");
            fixture.Exec("ALTER TABLE VReturningDdl DROP COLUMN extra;");

            fixture.Exec("ALTER TABLE `/Root/VReturningDdl` RENAME TO `/Root/VReturningDdlRenamed`;");
            fixture.CheckReturning(
                "UPDATE VReturningDdlRenamed SET a = 40 WHERE v = 300 RETURNING v, k;",
                "SELECT v, k FROM VReturningDdlRenamed WHERE k IN (2, 3);",
                "[[400;2];[400;3]]");

            fixture.Exec("TRUNCATE TABLE VReturningDdlRenamed;");
            fixture.Check("SELECT k FROM VReturningDdlRenamed;", "[]");
            fixture.CheckReturning(
                "INSERT INTO VReturningDdlRenamed (k, a, tag) VALUES (5, 5, \"after\") RETURNING *;",
                "SELECT a, k, tag, v FROM VReturningDdlRenamed WHERE k = 5;",
                "[[[5];5;[\"after\"];50]]");

            const auto ddl = fixture.ShowCreateTable("/Root/VReturningDdlRenamed");
            UNIT_ASSERT_STRING_CONTAINS_C(ddl,
                "GENERATED ALWAYS AS (COALESCE(a, 0) * 10) VIRTUAL", ddl);
        }

        Y_UNIT_TEST_QUAD(UpdateByVirtualReturningProjections, EnableStreamWrite, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(EnableStreamWrite);

            TTestFixture fixture(VirtualTableDDL("VUpdateReturning", R"(
                CREATE TABLE VUpdateReturning (
                    k Uint32 NOT NULL,
                    v1 Uint32,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {"v2 Uint32 AS (v1 * 10u)"}, AlterAddColumn),
                "UPSERT INTO VUpdateReturning (k, v1) VALUES (1, 10);", appConfig);

            fixture.CheckReturning(
                "UPDATE VUpdateReturning SET v1 = 20 WHERE v2 = 100 RETURNING *;",
                "SELECT k, v1, v2 FROM VUpdateReturning WHERE k = 1;",
                "[[1u;[20u];[200u]]]");
            fixture.CheckReturning(
                "UPDATE VUpdateReturning SET v1 = 30 WHERE v2 = 200 RETURNING k;",
                "SELECT k FROM VUpdateReturning WHERE k = 1;",
                "[[1u]]");
            fixture.CheckReturning(
                "UPDATE VUpdateReturning SET v1 = 40 WHERE v2 = 300 RETURNING v1;",
                "SELECT v1 FROM VUpdateReturning WHERE k = 1;",
                "[[[40u]]]");
            fixture.CheckReturning(
                "UPDATE VUpdateReturning SET v1 = 50 WHERE v2 = 400 RETURNING v2;",
                "SELECT v2 FROM VUpdateReturning WHERE k = 1;",
                "[[[500u]]]");
            fixture.CheckReturning(
                "UPDATE VUpdateReturning SET v1 = 60 WHERE v2 = 500 RETURNING v2, k, v1;",
                "SELECT v2, k, v1 FROM VUpdateReturning WHERE k = 1;",
                "[[[600u];1u;[60u]]]");
        }

        Y_UNIT_TEST_TWIN(ReturningUsesStreamingSinkWithoutPrecompute, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(true);

            TTestFixture fixture(VirtualTableDDL("VStreamTarget", R"(
                CREATE TABLE VStreamSource (
                    k Int32 NOT NULL,
                    a Int32,
                    PRIMARY KEY (k)
                );
                CREATE TABLE VStreamTarget (
                    k Int32 NOT NULL,
                    a Int32,
                    b Int32 DEFAULT 7,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) VIRTUAL)"}, AlterAddColumn),
                "UPSERT INTO VStreamSource (k, a) VALUES (1, 1), (2, 2);", appConfig);

            const auto ast = fixture.ExplainAst(R"(
                UPSERT INTO VStreamTarget (k, a)
                SELECT k, a FROM VStreamSource
                RETURNING k, v;
            )");

            UNIT_ASSERT_STRING_CONTAINS(ast, "ReturningSink");
            UNIT_ASSERT_C(!ast.Contains("DqPrecompute") && !ast.Contains("DqPhyPrecompute"), ast);
        }

        Y_UNIT_TEST_QUAD(ReturningDmlMatrix, EnableStreamWrite, AlterAddColumn) {
            CheckVirtualGeneratedReturning(EnableStreamWrite, AlterAddColumn);
        }

        Y_UNIT_TEST(IndexStreamWriteDisabled) {
            TTestFixture fixture("CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k));",
                "", GeneratedColumnsAppConfig(/* enableIndexStreamWrite */ false));
            const TString error = "VIRTUAL GENERATED columns require EnableIndexStreamWrite. Column: v";

            fixture.Rejects(R"(
                CREATE TABLE WithVirtual (
                    k Int32 NOT NULL,
                    v Int32 GENERATED ALWAYS AS (k + 1) VIRTUAL,
                    PRIMARY KEY (k)
                );
            )", error);
            fixture.Rejects("ALTER TABLE TestTable ADD COLUMN v Int32 AS (k + 1);", error);

            fixture.Rejects(
                "ALTER TABLE TestTable\n"
                "ADD COLUMN plain Int32,\n"
                "ADD COLUMN v Int32 AS (k + 1);", error);

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN plain Int32;");
        }

        Y_UNIT_TEST_TWIN(ReturningReplaceExistingRowUsesPostReplaceDefault, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VReturningReplace", R"(
                CREATE TABLE VReturningReplace (
                    a Int32,
                    b Int32 DEFAULT 7,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k),
                    INDEX idx_b GLOBAL ON (b)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) VIRTUAL)"}, AlterAddColumn),
                "UPSERT INTO VReturningReplace (k, a, b) VALUES (1, 1, 9);");

            fixture.CheckReturning(
                "REPLACE INTO VReturningReplace (k, a) VALUES (1, 4) RETURNING k, b, v;",
                "SELECT k, b, v FROM VReturningReplace WHERE k = 1;",
                "[[1;[7];[47]]]");
        }

        Y_UNIT_TEST_TWIN(ReturningRegressionMissingNullableDependency, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VReturningNullable", R"(
                CREATE TABLE VReturningNullable (
                    a Int32,
                    b Int32,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) VIRTUAL)"}, AlterAddColumn));

            fixture.CheckReturning(
                "UPSERT INTO VReturningNullable (k, a) VALUES (1, 3) RETURNING k, v;",
                "SELECT k, v FROM VReturningNullable WHERE k = 1;",
                "[[1;[30]]]");
        }

        Y_UNIT_TEST_TWIN(ReturningRegressionMixedExistingAndNew, AlterAddColumn) {
            const auto ddl = VirtualTableDDL("VReturningMixed", R"(
                CREATE TABLE VReturningMixed (
                    a Int32,
                    b Int32,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) VIRTUAL)"}, AlterAddColumn);

            TTestFixture fixture(ddl.Create);
            fixture.Exec("UPSERT INTO VReturningMixed (k, a, b) VALUES (1, 1, 2);");
            if (!ddl.AddVirtualColumns.empty()) {
                fixture.Exec(ddl.AddVirtualColumns);
            }

            fixture.CheckReturning(
                "UPSERT INTO VReturningMixed (k, a) VALUES (1, 3), (2, 4) RETURNING k, v;",
                "SELECT k, v FROM VReturningMixed WHERE k IN (1, 2);",
                "[[1;[32]];[2;[40]]]");
        }

        Y_UNIT_TEST_TWIN(ReturningRegressionLiteralDefaultDependency, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VReturningDefault", R"(
                CREATE TABLE VReturningDefault (
                    d Int32 DEFAULT 7,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(d, 0) * 10) VIRTUAL)"}, AlterAddColumn),
                "UPSERT INTO VReturningDefault (k, d) VALUES (1, 5);");

            fixture.CheckReturning(
                "UPSERT INTO VReturningDefault (k) VALUES (1) RETURNING k, d, v;",
                "SELECT k, d, v FROM VReturningDefault WHERE k = 1;",
                "[[1;[5];[50]]]");
            fixture.CheckReturning(
                "UPSERT INTO VReturningDefault (k) VALUES (2) RETURNING k, d, v;",
                "SELECT k, d, v FROM VReturningDefault WHERE k = 2;",
                "[[2;[7];[70]]]");
        }

        Y_UNIT_TEST_TWIN(ReturningRegressionSequenceDefaultDependency, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VReturningSequence", R"(
                CREATE TABLE VReturningSequence (
                    k Int32 NOT NULL,
                    d Serial,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (d) VIRTUAL)"}, AlterAddColumn),
                "UPSERT INTO VReturningSequence (k, d) VALUES (1, 50);");

            // The generated sequence candidate is consumed once, but the old value wins on conflict.
            fixture.CheckReturning(
                "UPSERT INTO VReturningSequence (k) VALUES (1) RETURNING k, d, v;",
                "SELECT k, d, v FROM VReturningSequence WHERE k = 1;",
                "[[1;50;[50]]]");
            fixture.CheckReturning(
                "UPSERT INTO VReturningSequence (k) VALUES (2) RETURNING k, d, v;",
                "SELECT k, d, v FROM VReturningSequence WHERE k = 2;",
                "[[2;2;[2]]]");
            fixture.CheckReturning(
                "UPSERT INTO VReturningSequence (k) VALUES (3) RETURNING k, d, v;",
                "SELECT k, d, v FROM VReturningSequence WHERE k = 3;",
                "[[3;3;[3]]]");
        }

        Y_UNIT_TEST_TWIN(ReturningRegressionVolatileDependency, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VReturningVolatile", R"(
                CREATE TABLE VReturningVolatile (
                    k Int32 NOT NULL,
                    payload String,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v String GENERATED ALWAYS AS (payload) VIRTUAL)"}, AlterAddColumn));

            const auto returned = fixture.QueryYson(R"(
                UPSERT INTO VReturningVolatile (k, payload)
                VALUES (1, CAST(RandomUuid(1) AS String))
                RETURNING k, v;
            )");
            const auto selected = fixture.QueryYson("SELECT k, v FROM VReturningVolatile WHERE k = 1;");
            CompareYson(returned, selected);
        }

        Y_UNIT_TEST_TWIN(ReturningRegressionStoredAndVirtualColumns, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VReturningStoredAndVirtual", R"(
                CREATE TABLE VReturningStoredAndVirtual (
                    k Int32 NOT NULL,
                    a Int32,
                    stored Int32 GENERATED ALWAYS AS (a + 1) STORED,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(virtual Int32 GENERATED ALWAYS AS (a + 2) VIRTUAL)"}, AlterAddColumn),
                "UPSERT INTO VReturningStoredAndVirtual (k, a) VALUES (1, 1);");

            fixture.CheckReturning(
                "UPSERT INTO VReturningStoredAndVirtual (k, a) VALUES (1, 10) RETURNING k, stored, virtual;",
                "SELECT k, stored, virtual FROM VReturningStoredAndVirtual WHERE k = 1;",
                "[[1;[11];[12]]]");
        }

        Y_UNIT_TEST_TWIN(ReturningRegressionDuplicateKeys, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VReturningDuplicates", R"(
                CREATE TABLE VReturningDuplicates (
                    k Int32 NOT NULL,
                    a Int32,
                    b Int32,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) * 10 + COALESCE(b, 0)) VIRTUAL)"}, AlterAddColumn),
                "UPSERT INTO VReturningDuplicates (k, a, b) VALUES (1, 1, 2);");

            const auto returned = fixture.QueryYson(
                "UPSERT INTO VReturningDuplicates (k, a) VALUES (1, 10), (1, 20) RETURNING k, v;");
            CompareYsonUnordered("[[1;[102]];[1;[202]]]", returned);
            fixture.Check("SELECT k, v FROM VReturningDuplicates WHERE k = 1;", "[[1;[202]]]");
        }

        Y_UNIT_TEST_TWIN(ReadProjectionAndStar, AlterAddColumn) {
            TTestFixture fixture(VirtualReadTableDDL(AlterAddColumn), VirtualReadSeed);

            fixture.Check("SELECT k, v FROM VRead ORDER BY k;",
                          "[[1;[11]];[2;[22]];[3;[3]]]");
            fixture.Check("SELECT * FROM VRead ORDER BY k;",
                          "[[[1];[1];1;1;[2];[11]];[[2];[2];1;2;[4];[22]];[#;[3];2;3;[3];[3]]]");
        }

        Y_UNIT_TEST_TWIN(ReadFilterGroupHavingAndOrder, AlterAddColumn) {
            TTestFixture fixture(VirtualReadTableDDL(AlterAddColumn), VirtualReadSeed);

            fixture.Check("SELECT k FROM VRead WHERE v = 22;", "[[2]]");
            fixture.Check("SELECT k FROM VRead ORDER BY v;", "[[3];[1];[2]]");
            fixture.Check("SELECT grp, SUM(v) FROM VRead GROUP BY grp ORDER BY grp;",
                          "[[1;[33]];[2;[3]]]");
            fixture.Check("SELECT grp FROM VRead GROUP BY grp HAVING SUM(v) > 10 ORDER BY grp;",
                          "[[1]]");
        }

        Y_UNIT_TEST_TWIN(ReadWindowAndSubquery, AlterAddColumn) {
            TTestFixture fixture(VirtualReadTableDDL(AlterAddColumn), VirtualReadSeed);

            fixture.Check(R"(
                SELECT k, ROW_NUMBER() OVER (ORDER BY v) AS rn
                FROM VRead
                ORDER BY k;
            )", "[[1;2u];[2;3u];[3;1u]]");

            fixture.Check(R"(
                SELECT k
                FROM VRead
                WHERE v IN (SELECT v FROM VRead WHERE grp = 1)
                ORDER BY k;
            )", "[[1];[2]]");
        }

        Y_UNIT_TEST_TWIN(ReadJoinAndConditionalDml, AlterAddColumn) {
            TTestFixture fixture(VirtualReadTableDDL(AlterAddColumn), VirtualReadSeed);

            fixture.Check(R"(
                SELECT l.k, r.k
                FROM VRead AS l
                INNER JOIN VRead AS r ON l.v = r.v
                WHERE l.k = 1;
            )", "[[1;1]]");

            fixture.Exec("UPDATE VRead SET b = v WHERE v = 11;");
            fixture.Check("SELECT k, b, v FROM VRead WHERE k = 1;", "[[1;[11];[21]]]");

            fixture.Exec("DELETE FROM VRead WHERE v = 22;");
            fixture.Check("SELECT k FROM VRead ORDER BY k;", "[[1];[3]]");
        }

        Y_UNIT_TEST_TWIN(ReadDependencyFreeVirtualColumn, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VConst", R"(
                CREATE TABLE VConst (
                    /* virtual columns */
                    k Int32 NOT NULL,
                    PRIMARY KEY (k)
                );
            )", {R"(c Int32 GENERATED ALWAYS AS (5) VIRTUAL)"}, AlterAddColumn));

            fixture.Exec("UPSERT INTO VConst (k) VALUES (1), (2);");
            // Reading only a dependency-free virtual column must anchor the physical read by PK.
            fixture.CheckUnordered("SELECT c FROM VConst;", "[[[5]];[[5]]]");
            fixture.CheckReturning(
                "UPSERT INTO VConst (k) VALUES (3) RETURNING c;",
                "SELECT c FROM VConst WHERE k = 3;",
                "[[[5]]]");
        }

        Y_UNIT_TEST_TWIN(ReadMultipleVirtualColumnsPreservesRequestedOrder, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VMultiple", R"(
                CREATE TABLE VMultiple (
                    a Int32 NOT NULL,
                    b Int32 NOT NULL,
                    k Int32 NOT NULL,
                    physical Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {
                R"(v Int32 NOT NULL GENERATED ALWAYS AS (a + b) VIRTUAL)",
                R"(v1 Int32 NOT NULL GENERATED ALWAYS AS (a + b) VIRTUAL)",
                R"(v2 Int32 NOT NULL GENERATED ALWAYS AS (b + physical) VIRTUAL)",
            }, AlterAddColumn), "UPSERT INTO VMultiple (k, a, b, physical) VALUES (1, 2, 3, 7);");

            fixture.Check("SELECT v, k FROM VMultiple;", "[[5;1]]");
            fixture.Check("SELECT v2, physical, v1 FROM VMultiple;", "[[10;7;5]]");
        }

        Y_UNIT_TEST_TWIN(ReadVirtualExpressionReturningNull, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VNull", R"(
                CREATE TABLE VNull (
                    a Int32,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (a + 1) VIRTUAL)"}, AlterAddColumn),
                "UPSERT INTO VNull (k, a) VALUES (1, NULL), (2, 4);");

            fixture.Check("SELECT v FROM VNull WHERE k = 1;", "[[#]]");
            fixture.Check("SELECT v FROM VNull WHERE k = 2;", "[[[5]]]");
        }

        Y_UNIT_TEST_TWIN(ReadVirtualColumnsWithParameterizedAndTemporalTypes, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VTypes", R"(
                CREATE TABLE VTypes (
                    k Int32 NOT NULL,
                    nullable_int Int32,
                    nonnull_int Int32 NOT NULL,
                    decimal_value Decimal(22, 9) NOT NULL,
                    string_value String NOT NULL,
                    date_value Date NOT NULL,
                    datetime_value Datetime NOT NULL,
                    timestamp_value Timestamp NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {
                R"(v_nullable Int32 GENERATED ALWAYS AS (nullable_int + 1) VIRTUAL)",
                R"(v_nonnull Int32 NOT NULL GENERATED ALWAYS AS (nonnull_int + 1) VIRTUAL)",
                R"(v_decimal Decimal(22, 9) NOT NULL GENERATED ALWAYS AS (decimal_value) VIRTUAL)",
                R"(v_string String NOT NULL GENERATED ALWAYS AS (string_value) VIRTUAL)",
                R"(v_date Date NOT NULL GENERATED ALWAYS AS (date_value) VIRTUAL)",
                R"(v_datetime Datetime NOT NULL GENERATED ALWAYS AS (datetime_value) VIRTUAL)",
                R"(v_timestamp Timestamp NOT NULL GENERATED ALWAYS AS (timestamp_value) VIRTUAL)",
            }, AlterAddColumn), R"(
                UPSERT INTO VTypes (
                    k, nullable_int, nonnull_int, decimal_value, string_value,
                    date_value, datetime_value, timestamp_value
                ) VALUES (
                    1, NULL, 7, Decimal("12.34", 22, 9), "bytes",
                    Date("2021-01-01"), Datetime("2021-01-01T01:02:03Z"),
                    Timestamp("2021-01-01T01:02:03.123456Z")
                );
            )");

            fixture.Check(R"(
                SELECT
                    v_nullable, v_nonnull, v_decimal, v_string,
                    v_date, v_datetime, v_timestamp
                FROM VTypes;
            )", R"([[#;8;"12.34";"bytes";18628u;1609462923u;1609462923123456u]])");
        }

        Y_UNIT_TEST_TWIN(ReturningNoMatchDoesNotSynthesizeVirtualRows, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VNoMatch", R"(
                CREATE TABLE VNoMatch (
                    a Int32,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL)"}, AlterAddColumn),
                "UPSERT INTO VNoMatch (k, a) VALUES (1, 10);");

            fixture.CheckUnordered(
                "UPDATE VNoMatch SET a = 20 WHERE k = 999 RETURNING v;", "[]");
            fixture.CheckUnordered(
                "DELETE FROM VNoMatch WHERE k = 999 RETURNING v;", "[]");
            fixture.CheckUnordered(
                "UPDATE VNoMatch ON (k, a) VALUES (998, 30) RETURNING v;", "[]");
            fixture.CheckUnordered(
                "DELETE FROM VNoMatch ON (k) VALUES (997) RETURNING v;", "[]");
            fixture.Check("SELECT k, a, v FROM VNoMatch;", "[[1;[10];[11]]]");
        }

        Y_UNIT_TEST_TWIN(SchemeShardRestartFirstActionSelectsVirtualColumn, AlterAddColumn) {
            const auto ddl = VirtualTableDDL("VRestartSelect", R"(
                CREATE TABLE VRestartSelect (
                    a Int32,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL)"}, AlterAddColumn);

            TTestFixture fixture(ddl.Create);
            fixture.Exec("UPSERT INTO VRestartSelect (k, a) VALUES (1, 10);");
            if (!ddl.AddVirtualColumns.empty()) {
                fixture.Exec(ddl.AddVirtualColumns);
            }

            fixture.RestartSchemeShard("/Root/VRestartSelect");
            fixture.Check("SELECT v FROM VRestartSelect WHERE k = 1;", "[[[11]]]");
        }

        Y_UNIT_TEST_TWIN(SchemeShardRestartFirstActionDeletesByVirtualColumn, AlterAddColumn) {
            const auto ddl = VirtualTableDDL("VRestartDelete", R"(
                CREATE TABLE VRestartDelete (
                    a Int32,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL)"}, AlterAddColumn);

            TTestFixture fixture(ddl.Create);
            fixture.Exec("UPSERT INTO VRestartDelete (k, a) VALUES (1, 10), (2, 20);");
            if (!ddl.AddVirtualColumns.empty()) {
                fixture.Exec(ddl.AddVirtualColumns);
            }

            fixture.RestartSchemeShard("/Root/VRestartDelete");
            fixture.Exec("DELETE FROM VRestartDelete WHERE v = 11;");
            fixture.Check("SELECT k, v FROM VRestartDelete;", "[[2;[21]]]");
        }

        Y_UNIT_TEST_TWIN(SchemeShardRestartFirstActionReturnsVirtualColumn, AlterAddColumn) {
            const auto ddl = VirtualTableDDL("VRestartReturning", R"(
                CREATE TABLE VRestartReturning (
                    a Int32,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL)"}, AlterAddColumn);

            TTestFixture fixture(ddl.Create);
            fixture.Exec("UPSERT INTO VRestartReturning (k, a) VALUES (1, 10);");
            if (!ddl.AddVirtualColumns.empty()) {
                fixture.Exec(ddl.AddVirtualColumns);
            }

            fixture.RestartSchemeShard("/Root/VRestartReturning");
            fixture.CheckReturning(
                "UPDATE VRestartReturning SET a = 30 WHERE k = 1 RETURNING v;",
                "SELECT v FROM VRestartReturning WHERE k = 1;",
                "[[[31]]]");
        }

        Y_UNIT_TEST_TWIN(ExplainVirtualReadExpansionAndIndexSelection, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VExplain", R"(
                CREATE TABLE VExplain (
                    a Int32 NOT NULL,
                    b Int32 NOT NULL,
                    grp Int32 NOT NULL,
                    k Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k),
                    INDEX idx_grp GLOBAL ON (grp) COVER (a)
                );
            )", {
                R"(v_covered Int32 NOT NULL GENERATED ALWAYS AS (a + 1) VIRTUAL)",
                R"(v_same Int32 NOT NULL GENERATED ALWAYS AS (a + 2) VIRTUAL)",
                R"(v_uncovered Int32 NOT NULL GENERATED ALWAYS AS (b + 1) VIRTUAL)",
            }, AlterAddColumn), "UPSERT INTO VExplain (k, grp, a, b) VALUES (1, 1, 10, 20), (2, 1, 30, 40);");

            const auto point = fixture.ExplainPlan(
                "SELECT v_covered FROM VExplain WHERE k = 1;");
            UNIT_ASSERT_C(HasPlanOperator(point, "TablePointLookup"), point.GetStringRobust());

            const auto range = fixture.ExplainPlan(
                "SELECT v_covered FROM VExplain WHERE k >= 1 AND k < 3;");
            UNIT_ASSERT_C(HasPlanOperator(range, "TableRangeScan"), range.GetStringRobust());

            const auto covered = fixture.ExplainPlan(
                "SELECT v_covered FROM VExplain WHERE grp = 1;");
            UNIT_ASSERT_C(CountPlanNodesByKv(covered, "Table", "VExplain/idx_grp/indexImplTable") > 0,
                covered.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(CountPlanNodesByKv(covered, "Table", "VExplain"), 0u,
                covered.GetStringRobust());

            const auto uncovered = fixture.ExplainPlan(
                "SELECT v_uncovered FROM VExplain WHERE grp = 1;");
            UNIT_ASSERT_C(CountPlanNodesByKv(uncovered, "Table", "VExplain/idx_grp/indexImplTable") > 0,
                uncovered.GetStringRobust());
            UNIT_ASSERT_C(CountPlanNodesByKv(uncovered, "Table", "VExplain") > 0,
                uncovered.GetStringRobust());

            const auto deduplicated = fixture.ExplainPlan(R"(
                SELECT v_covered, v_same, v_uncovered
                FROM VExplain
                WHERE k = 1;
            )");
            const auto readColumns = GetSinglePhysicalReadColumns(deduplicated, "VExplain");
            THashMap<TString, ui32> columnCounts;
            for (const auto& column : readColumns) {
                ++columnCounts[column];
            }
            UNIT_ASSERT_VALUES_EQUAL_C(columnCounts["a"], 1u, deduplicated.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(columnCounts["b"], 1u, deduplicated.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(columnCounts["v_covered"], 0u, deduplicated.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(columnCounts["v_same"], 0u, deduplicated.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(columnCounts["v_uncovered"], 0u, deduplicated.GetStringRobust());
        }

        Y_UNIT_TEST_TWIN(ReadVirtualColumnFromMultiUseNamedExpression, AlterAddColumn) {
            TTestFixture fixture(VirtualReadTableDDL(AlterAddColumn), VirtualReadSeed);

            fixture.Check(R"(
                $rows = SELECT k, v FROM VRead;
                SELECT l.k, l.v, r.v
                FROM $rows AS l
                INNER JOIN $rows AS r ON l.k = r.k
                ORDER BY l.k;
            )", "[[1;[11];[11]];[2;[22];[22]];[3;[3];[3]]]");
        }

        Y_UNIT_TEST_TWIN(ReturningWithGlobalUniqueIndex, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("VUnique", R"(
                CREATE TABLE VUnique (
                    k Int32 NOT NULL,
                    payload Int32 NOT NULL,
                    unique_value String NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k),
                    INDEX idx_unique GLOBAL UNIQUE SYNC ON (unique_value) COVER (payload)
                );
            )", {R"(v Int32 NOT NULL GENERATED ALWAYS AS (payload + 1) VIRTUAL)"}, AlterAddColumn), R"(
                UPSERT INTO VUnique (k, unique_value, payload) VALUES (1, "one", 10);
            )");

            fixture.CheckReturning(
                R"(
                    UPSERT INTO VUnique (k, unique_value, payload)
                    VALUES (1, "one", 20), (2, "two", 30)
                    RETURNING k, v;
                )",
                "SELECT k, v FROM VUnique WHERE k IN (1, 2);",
                "[[1;21];[2;31]]");
            fixture.Check("SELECT k, v FROM VUnique VIEW idx_unique ORDER BY unique_value;",
                "[[1;21];[2;31]]");
        }

        Y_UNIT_TEST_TWIN(ReturningWithPlainFulltextIndex, AlterAddColumn) {
            CheckVirtualReturningWithFulltextIndex(/* compact */ false, AlterAddColumn);
        }

        Y_UNIT_TEST_TWIN(ReturningWithCompactFulltextIndexStreamWrite, AlterAddColumn) {
            // Compact fulltext is itself a stream-only index implementation.
            CheckVirtualReturningWithFulltextIndex(/* compact */ true, AlterAddColumn);
        }

        Y_UNIT_TEST_TWIN(ReadVirtualColumnThroughSecondaryIndex, AlterAddColumn) {
            TTestFixture fixture(VirtualReadTableDDL(AlterAddColumn), VirtualReadSeed);

            fixture.Check("SELECT k, v FROM VRead VIEW idx_grp WHERE grp = 1 ORDER BY k;",
                          "[[1;[11]];[2;[22]]]");
        }

        Y_UNIT_TEST_TWIN(DmlAndSchemaChangesIgnoreVirtualColumn, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("TestTable", R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32,
                b Int32,
                note String,
                stored_sum Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) STORED,
                /* virtual columns */
                PRIMARY KEY (k)
            );
        )", {R"(virtual_diff Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) - COALESCE(b, 0)) VIRTUAL)"}, AlterAddColumn));

            fixture.Exec(R"(
            INSERT INTO TestTable (k, a, b, note) VALUES
                (1, 10, 1, "one"),
                (2, 20, 2, "two");
        )");
            fixture.Check("SELECT k, a, b, note, stored_sum FROM TestTable ORDER BY k;",
                          R"([[1;[10];[1];["one"];[11]];[2;[20];[2];["two"];[22]]])");

            fixture.Exec("INSERT INTO TestTable (k, a, note) VALUES (3, 30, \"nullable\");");
            fixture.Check("SELECT k, a, b, note, stored_sum FROM TestTable WHERE k = 3;",
                          R"([[3;[30];#;["nullable"];[30]]])");
            fixture.Exec("DELETE FROM TestTable WHERE k = 3;");

            fixture.Exec("UPSERT INTO TestTable (k, b) VALUES (1, 5);");
            fixture.Exec("REPLACE INTO TestTable (k, a, b, note) VALUES (2, 7, 8, \"replaced\");");
            fixture.Exec("UPDATE TestTable SET a = 30 WHERE k = 1;");
            fixture.Exec("DELETE FROM TestTable WHERE k = 2;");

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN tag Int32;");
            fixture.Exec("UPSERT INTO TestTable (k, tag) VALUES (1, 9);");
            fixture.Exec("ALTER TABLE `/Root/TestTable` RENAME TO `/Root/RenamedTable`;");

            const auto renamedDdl = fixture.ShowCreateTable("/Root/RenamedTable");
            UNIT_ASSERT_STRING_CONTAINS_C(renamedDdl, "virtual_diff", renamedDdl);
            UNIT_ASSERT_STRING_CONTAINS_C(renamedDdl, "VIRTUAL", renamedDdl);

            fixture.Exec("ALTER TABLE `/Root/RenamedTable` DROP COLUMN virtual_diff;");
            fixture.Exec("ALTER TABLE `/Root/RenamedTable` ADD COLUMN virtual_diff Int32;");
            fixture.Exec("UPSERT INTO `/Root/RenamedTable` (k, virtual_diff) VALUES (1, 42);");
            fixture.Exec("ALTER TABLE `/Root/RenamedTable` ADD INDEX idx_recreated GLOBAL SYNC ON (virtual_diff);");
            fixture.Check("SELECT k FROM `/Root/RenamedTable` VIEW idx_recreated WHERE virtual_diff = 42;", "[[1]]");

            fixture.Check("SELECT k, a, b, note, stored_sum, tag FROM `/Root/RenamedTable` ORDER BY k;",
                          R"([[1;[30];[5];["one"];[35];[9]]])");
        }

        Y_UNIT_TEST_TWIN(BulkUpsertAndReadTableIgnoreVirtualColumn, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
            auto queryClient = kikimr.GetQueryClient();
            auto tableClient = kikimr.GetTableClient();

            {
                const auto ddl = VirtualTableDDL("/Root/TestTable", R"(
                    CREATE TABLE `/Root/TestTable` (
                        k Int32 NOT NULL,
                        payload String,
                        /* virtual columns */
                        PRIMARY KEY (k)
                        );
                )", {"virtual_value Int32 NOT NULL GENERATED ALWAYS AS (k + 1) VIRTUAL"}, AlterAddColumn);
                ddl.Execute([&](const std::string& query) {
                    const auto result = queryClient.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                });
            }

            NYdb::TValueBuilder rowsBuilder;
            rowsBuilder.BeginList();
            rowsBuilder.AddListItem()
                .BeginStruct()
                .AddMember("k")
                .Int32(1)
                .AddMember("payload")
                .String("one")
                .EndStruct();
            rowsBuilder.AddListItem()
                .BeginStruct()
                .AddMember("k")
                .Int32(2)
                .AddMember("payload")
                .String("two")
                .EndStruct();
            rowsBuilder.EndList();

            {
                auto result = tableClient.BulkUpsert("/Root/TestTable", rowsBuilder.Build()).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }

            NYdb::TValueBuilder invalidRowsBuilder;
            invalidRowsBuilder.BeginList();
            invalidRowsBuilder.AddListItem()
                .BeginStruct()
                .AddMember("k")
                .Int32(3)
                .AddMember("payload")
                .String("three")
                .AddMember("virtual_value")
                .Int32(4)
                .EndStruct();
            invalidRowsBuilder.EndList();

            {
                auto result = tableClient.BulkUpsert("/Root/TestTable", invalidRowsBuilder.Build()).ExtractValueSync();
                UNIT_ASSERT_C(!result.IsSuccess(), "bulk upsert must not accept an explicit VIRTUAL generated column");
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "cannot be set explicitly");
            }

            {
                Ydb::Formats::CsvSettings csvSettings;
                csvSettings.set_header(true);
                csvSettings.set_delimiter(",");
                TString serializedCsvSettings;
                UNIT_ASSERT(csvSettings.SerializeToString(&serializedCsvSettings));

                auto result = tableClient.BulkUpsert("/Root/TestTable", NYdb::NTable::EDataFormat::CSV, "k,payload\n3,three\n",
                    {}, NYdb::NTable::TBulkUpsertSettings().FormatSettings(serializedCsvSettings)).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            }

            {
                auto result = queryClient.ExecuteQuery("SELECT k, payload FROM `/Root/TestTable` ORDER BY k;", TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                CompareYson(R"([[1;["one"]];[2;["two"]];[3;["three"]]])", FormatResultSetYson(result.GetResultSet(0)));
            }

            auto session = tableClient.CreateSession().ExtractValueSync().GetSession();
            auto settings = NYdb::NTable::TReadTableSettings()
                .Ordered()
                .AppendColumns("k")
                .AppendColumns("payload");
            auto iterator = session.ReadTable("/Root/TestTable", settings).ExtractValueSync();
            UNIT_ASSERT_C(iterator.IsSuccess(), iterator.GetIssues().ToString());

            TVector<std::pair<i32, TString>> rows;
            for (;;) {
                auto part = iterator.ReadNext().ExtractValueSync();
                if (!part.IsSuccess()) {
                    UNIT_ASSERT_C(part.EOS(), part.GetIssues().ToString());
                    break;
                }

                NYdb::TResultSetParser parser(part.ExtractPart());
                while (parser.TryNextRow()) {
                    const auto key = parser.ColumnParser("k").GetOptionalInt32();
                    const auto payload = parser.ColumnParser("payload").GetOptionalString();
                    UNIT_ASSERT(key);
                    UNIT_ASSERT(payload);
                    rows.emplace_back(*key, *payload);
                }
            }

            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3u);
            UNIT_ASSERT_VALUES_EQUAL(rows[0].first, 1);
            UNIT_ASSERT_VALUES_EQUAL(rows[0].second, "one");
            UNIT_ASSERT_VALUES_EQUAL(rows[1].first, 2);
            UNIT_ASSERT_VALUES_EQUAL(rows[1].second, "two");
            UNIT_ASSERT_VALUES_EQUAL(rows[2].first, 3);
            UNIT_ASSERT_VALUES_EQUAL(rows[2].second, "three");

            auto virtualIterator = session.ReadTable("/Root/TestTable", NYdb::NTable::TReadTableSettings().AppendColumns("virtual_value"))
                .ExtractValueSync();
            auto virtualPart = virtualIterator.ReadNext().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL(virtualPart.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }

        Y_UNIT_TEST_TWIN(VirtualColumnCannotBeIndexKeyOrCover, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("TestTable", R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    a Int32,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL)"}, AlterAddColumn));

            fixture.Rejects("ALTER TABLE TestTable ADD INDEX idx_v GLOBAL SYNC ON (v);", "VIRTUAL generated column");
            fixture.Rejects("ALTER TABLE TestTable ADD INDEX idx_v_async GLOBAL ASYNC ON (v);", "VIRTUAL generated column");
            fixture.Rejects("ALTER TABLE TestTable ADD INDEX idx_v_unique GLOBAL UNIQUE ON (v);", "VIRTUAL generated column");
            fixture.Rejects("ALTER TABLE TestTable ADD INDEX idx_cover GLOBAL SYNC ON (a) COVER (v);", "VIRTUAL generated column");
            fixture.Rejects(R"(
                CREATE TABLE VirtualIndexKey (
                    k Int32 NOT NULL,
                    a Int32,
                    v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL,
                    PRIMARY KEY (k),
                    INDEX idx GLOBAL SYNC ON (v)
                );
            )", "VIRTUAL generated column");
            fixture.Rejects(R"(
                CREATE TABLE VirtualIndexCover (
                    k Int32 NOT NULL,
                    a Int32,
                    v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL,
                    PRIMARY KEY (k),
                    INDEX idx GLOBAL SYNC ON (a) COVER (v)
                );
            )", "VIRTUAL generated column");
        }

        Y_UNIT_TEST_TWIN(SyncAndUniqueIndexBuildsIgnoreVirtualColumn, AlterAddColumn) {
            const auto ddl = VirtualTableDDL("TestTable", R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    a Int32,
                    b Int32,
                    payload String,
                    /* virtual columns */
                    PRIMARY KEY (k),
                    INDEX idx_inline GLOBAL SYNC ON (a) COVER (payload)
                );
            )", {R"(virtual_value Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + COALESCE(b, 0)) VIRTUAL)"}, AlterAddColumn);

            TTestFixture fixture(ddl.Create);
            fixture.Exec(R"(
                UPSERT INTO TestTable (k, a, b, payload) VALUES
                    (1, 10, 100, "one"),
                    (2, 20, 200, "two");
            )");
            if (!ddl.AddVirtualColumns.empty()) {
                fixture.Exec(ddl.AddVirtualColumns);
            }

            fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_b GLOBAL SYNC ON (b) COVER (payload);");
            fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_payload GLOBAL UNIQUE ON (payload);");

            fixture.Check("SELECT k, a, payload FROM TestTable VIEW idx_inline WHERE a = 10;",
                          R"([[1;[10];["one"]]])");
            fixture.Check("SELECT k, b, payload FROM TestTable VIEW idx_b WHERE b = 200;",
                          R"([[2;[200];["two"]]])");
            fixture.Check("SELECT k, payload FROM TestTable VIEW idx_payload WHERE payload = \"two\";",
                          R"([[2;["two"]]])");
            fixture.Check("SELECT k, virtual_value FROM TestTable VIEW idx_inline ORDER BY k;", "[[1;[110]];[2;[220]]]");

            fixture.Exec("REPLACE INTO TestTable (k, a, b, payload) VALUES (1, 30, 300, \"uno\");");
            fixture.Check("SELECT k, payload FROM TestTable VIEW idx_inline WHERE a = 10;", "[]");
            fixture.Check("SELECT k, a, payload FROM TestTable VIEW idx_inline WHERE a = 30;",
                          R"([[1;[30];["uno"]]])");
            fixture.Check("SELECT k, b, payload FROM TestTable VIEW idx_b WHERE b = 300;",
                          R"([[1;[300];["uno"]]])");
            fixture.Check("SELECT k, payload FROM TestTable VIEW idx_payload WHERE payload = \"uno\";",
                          R"([[1;["uno"]]])");

            fixture.Exec("ALTER TABLE TestTable DROP COLUMN virtual_value;");
            fixture.Exec("UPSERT INTO TestTable (k, a, b, payload) VALUES (3, 40, 400, \"three\");");
            fixture.Check("SELECT k, b, payload FROM TestTable VIEW idx_b WHERE b = 400;",
                          R"([[3;[400];["three"]]])");
        }

        Y_UNIT_TEST_TWIN(AsyncIndexWritesIgnoreVirtualColumn, AlterAddColumn) {
            const auto ddl = VirtualTableDDL("TestTable", R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    index_key String,
                    payload String,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(virtual_value Int32 GENERATED ALWAYS AS (k + 1) VIRTUAL)"}, AlterAddColumn);

            TTestFixture fixture(ddl.Create);
            fixture.Exec("UPSERT INTO TestTable (k, index_key, payload) VALUES (1, \"a\", \"one\");");
            if (!ddl.AddVirtualColumns.empty()) {
                fixture.Exec(ddl.AddVirtualColumns);
            }

            fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_async GLOBAL ASYNC ON (index_key) COVER (payload);");
            fixture.CheckStaleEventually("SELECT k, virtual_value FROM TestTable VIEW idx_async;", "[[1;[2]]]");

            fixture.Exec("UPSERT INTO TestTable (k, index_key, payload) VALUES (2, \"b\", \"two\");");
            fixture.Exec("UPDATE TestTable SET payload = \"updated\" WHERE k = 1;");
            fixture.Exec("REPLACE INTO TestTable (k, index_key, payload) VALUES (2, \"c\", \"replaced\");");
            fixture.Exec("DELETE FROM TestTable WHERE k = 1;");
            fixture.Exec("ALTER TABLE TestTable DROP COLUMN virtual_value;");
            fixture.Exec("UPSERT INTO TestTable (k, index_key, payload) VALUES (3, \"d\", \"after-drop\");");

            fixture.Check("SELECT k, index_key, payload FROM TestTable ORDER BY k;",
                          R"([[2;["c"];["replaced"]];[3;["d"];["after-drop"]]])");
            fixture.CheckStaleEventually("SELECT k, index_key, payload FROM TestTable VIEW idx_async ORDER BY index_key;",
                                         R"([[2;["c"];["replaced"]];[3;["d"];["after-drop"]]])");

            const auto actualDdl = fixture.ShowCreateTable("/Root/TestTable");
            UNIT_ASSERT_STRING_CONTAINS_C(actualDdl, "INDEX `idx_async` GLOBAL ASYNC", actualDdl);
            UNIT_ASSERT_C(actualDdl.find("virtual_value") == std::string::npos, actualDdl);
        }

        Y_UNIT_TEST_TWIN(MetadataPersistsAcrossSchemeShardRestart, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("TestTable", R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    a Int32,
                    stored_value Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) STORED,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {R"(virtual_value Int32 GENERATED ALWAYS AS (COALESCE(a, 0) - 1) VIRTUAL)"}, AlterAddColumn));

            fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 10);");

            const auto before = fixture.ShowCreateTable("/Root/TestTable");
            UNIT_ASSERT_STRING_CONTAINS_C(before, "GENERATED ALWAYS AS (COALESCE(a, 0) + 1) STORED", before);
            UNIT_ASSERT_STRING_CONTAINS_C(before, "GENERATED ALWAYS AS (COALESCE(a, 0) - 1) VIRTUAL", before);

            fixture.RestartSchemeShard("/Root/TestTable");

            const auto after = fixture.ShowCreateTable("/Root/TestTable");
            UNIT_ASSERT_STRING_CONTAINS_C(after, "GENERATED ALWAYS AS (COALESCE(a, 0) + 1) STORED", after);
            UNIT_ASSERT_STRING_CONTAINS_C(after, "GENERATED ALWAYS AS (COALESCE(a, 0) - 1) VIRTUAL", after);
            fixture.Check("SELECT k, a, stored_value FROM TestTable;", "[[1;[10];[11]]]");

            fixture.Exec("ALTER TABLE TestTable DROP COLUMN virtual_value;");
            fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (2, 20);");
            fixture.Check("SELECT k, a, stored_value FROM TestTable ORDER BY k;",
                          "[[1;[10];[11]];[2;[20];[21]]]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnReadsExistingRows) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    a Int32,
                    PRIMARY KEY (k)
                );
            )", "UPSERT INTO TestTable (k, a) VALUES (1, 10), (2, NULL);");

            fixture.Exec(R"(
                ALTER TABLE TestTable ADD COLUMN v
                    Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(a, 0) + k) VIRTUAL;
            )");
            fixture.Check("SELECT k, a, v FROM TestTable ORDER BY k;", "[[1;[10];11];[2;#;2]]");

            fixture.CheckReturning(
                "UPDATE TestTable SET a = 20 WHERE v = 11 RETURNING k, v;",
                "SELECT k, v FROM TestTable WHERE k = 1;", "[[1;21]]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnPersistsExpressionMetadata) {
            CheckGeneratedColumnPersisted({
                "CREATE TABLE TestTable (k Int32 NOT NULL, a Int32, b Int32, PRIMARY KEY (k));",
                "ALTER TABLE TestTable ADD COLUMN v Int32 AS (b + a + b);",
            }, /* expectStored */ false, "b + a + b", {"a", "b"});
        }

        Y_UNIT_TEST_TWIN(VirtualReadsColumnWithExpressionDefault, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableFeatureFlags()->SetEnableDefaultFromExpression(true);
            appConfig.MutableTableServiceConfig()->SetEnableCompileTimeDefaults(true);

            const auto ddl = VirtualTableDDL("TestTable", R"(
                CREATE TABLE TestTable (
                    k Uint64 NOT NULL,
                    payload Uint64 NOT NULL DEFAULT (RandomNumber(1) * 0ul + 42ul),
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {"v Uint64 NOT NULL AS (payload + 1ul)"}, AlterAddColumn);

            TTestFixture fixture(ddl.Create, {}, appConfig);
            fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
            if (!ddl.AddVirtualColumns.empty()) {
                fixture.Exec(ddl.AddVirtualColumns);
            }

            fixture.CheckReturning(
                "UPSERT INTO TestTable (k) VALUES (2) RETURNING k, payload, v;",
                "SELECT k, payload, v FROM TestTable WHERE k = 2;", "[[2u;42u;43u]]");
            fixture.CheckReturning(
                "UPDATE TestTable SET payload = 9ul WHERE k = 1 RETURNING k, payload, v;",
                "SELECT k, payload, v FROM TestTable WHERE k = 1;", "[[1u;9u;10u]]");

            fixture.Rejects("ALTER TABLE TestTable DROP COLUMN payload;", "used by generated column");
        }

        Y_UNIT_TEST_TWIN(CopyPreservesVirtualColumn, AlterAddColumn) {
            TTestFixture fixture(VirtualTableDDL("Source", R"(
                CREATE TABLE Source (
                    k Int32 NOT NULL,
                    payload Int32,
                    /* virtual columns */
                    PRIMARY KEY (k),
                    INDEX by_payload GLOBAL SYNC ON (payload)
                );
            )", {"v Int32 NOT NULL AS (COALESCE(payload, 0) + 1)"}, AlterAddColumn),
                "INSERT INTO Source (k, payload) VALUES (1, 10), (2, NULL);");
            fixture.CopyTable("/Root/Source", "/Root/Copy");

            fixture.Check("SELECT k, v FROM Copy VIEW by_payload WHERE payload = 10;", "[[1;11]]");
            fixture.Check("SELECT k, v FROM Copy ORDER BY k;", "[[1;11];[2;1]]");
            fixture.Exec("UPDATE Copy SET payload = 20 WHERE k = 1;");
            fixture.Check("SELECT k, v FROM Copy VIEW by_payload WHERE payload = 20;", "[[1;21]]");
            fixture.Check("SELECT k, v FROM Source WHERE k = 1;", "[[1;11]]");
            fixture.Exec("ALTER TABLE Copy DROP INDEX by_payload;");
            fixture.Rejects("ALTER TABLE Copy DROP COLUMN payload;", "used by generated column");
        }

        Y_UNIT_TEST_TWIN(ViewReadsVirtualColumn, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableFeatureFlags()->SetEnableViews(true);
            TTestFixture fixture(VirtualTableDDL("Source", R"(
                CREATE TABLE Source (
                    k Int32 NOT NULL,
                    payload Int32 NOT NULL,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {"v Int32 NOT NULL AS (payload + 1)"}, AlterAddColumn),
                "INSERT INTO Source (k, payload) VALUES (1, 10), (2, 20);", appConfig);
            fixture.Exec(R"(
                CREATE VIEW VirtualValues WITH (security_invoker = TRUE) AS
                    SELECT k, v FROM Source WHERE v > 15;
            )");
            fixture.Check("SELECT k, v FROM VirtualValues;", "[[2;21]]");
            fixture.Exec("UPDATE Source SET payload = 12 WHERE k = 2;");
            fixture.Check("SELECT k, v FROM VirtualValues;", "[]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnWithIndexBuildIsRejectedAtomically) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (k Int32 NOT NULL, payload Int32, PRIMARY KEY (k));
            )", "INSERT INTO TestTable (k, payload) VALUES (1, 10);");
            fixture.Rejects(R"(
                ALTER TABLE TestTable
                    ADD COLUMN v Int32 AS (payload + 1),
                    ADD INDEX by_payload GLOBAL SYNC ON (payload);
            )", "Unqualified alter table request");

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Int32 AS (payload + 1);");
            fixture.Exec("ALTER TABLE TestTable ADD INDEX by_payload GLOBAL SYNC ON (payload);");
            fixture.Check("SELECT k, v FROM TestTable VIEW by_payload WHERE payload = 10;", "[[1;[11]]]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnRacesWithDropNotNull) {
            CheckAlterAddVirtualColumnSchemaRace(EGeneratedColumnSchemaChange::DropNotNull);
        }

        Y_UNIT_TEST(AlterAddVirtualColumnRacesWithReplacedDependency) {
            CheckAlterAddVirtualColumnSchemaRace(EGeneratedColumnSchemaChange::ReplaceDependency);
        }

        Y_UNIT_TEST(AlterAddVirtualColumnRacesWithReplacedTable) {
            CheckAlterAddVirtualColumnSchemaRace(EGeneratedColumnSchemaChange::ReplaceTable);
        }

        Y_UNIT_TEST(AlterAddVirtualColumnRequiresExistingTable) {
            TTestFixture fixture("CREATE TABLE Control (k Int32, PRIMARY KEY (k));");
            fixture.Rejects(R"(
                CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k));
                ALTER TABLE TestTable ADD COLUMN v Int32 AS (k + 1);
            )", "in a separate query after creating the table");

            fixture.Exec("CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k));");
            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Int32 AS (k + 1);");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnOnTemporaryTable) {
            TKikimrRunner kikimr(GeneratedColumnsTempTableSettings());
            auto client = kikimr.GetQueryClient();
            auto session = client.GetSession().GetValueSync().GetSession();
            auto exec = [&](const std::string& query) {
                auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                return result;
            };
            exec(R"(
                CREATE TEMP TABLE Temp (
                    k Int32 NOT NULL,
                    payload Int32 NOT NULL,
                    PRIMARY KEY (k)
                );
            )");
            exec("ALTER TABLE Temp ADD COLUMN v Int32 NOT NULL AS (payload + 1);");
            exec("INSERT INTO Temp (k, payload) VALUES (1, 10);");
            CompareYson("[[1;11]]", FormatResultSetYson(exec("SELECT k, v FROM Temp;").GetResultSet(0)));
        }

        Y_UNIT_TEST(AlterAddVirtualColumnInfersDependencies) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (k Int32 NOT NULL, a Int32, b Int32, unused Int32, PRIMARY KEY (k));
            )", "UPSERT INTO TestTable (k, a, b) VALUES (1, 10, 20);");
            fixture.Exec(R"(
                ALTER TABLE TestTable ADD COLUMN v Int32 AS
                    (COALESCE(b, 0) + COALESCE(a, 0) + COALESCE(a, 0));
            )");
            fixture.Rejects("ALTER TABLE TestTable DROP COLUMN a;", "used by generated column");
            fixture.Rejects("ALTER TABLE TestTable DROP COLUMN b;", "used by generated column");
            fixture.Exec("ALTER TABLE TestTable DROP COLUMN unused;");
            fixture.Check("SELECT k, v FROM TestTable;", "[[1;[40]]]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnToExternalTableIsRejected) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableFeatureFlags()->SetEnableExternalDataSources(true);
            appConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
            TTestFixture fixture(R"(
                CREATE EXTERNAL DATA SOURCE ExternalSource WITH (
                    SOURCE_TYPE="ObjectStorage", LOCATION="my-bucket", AUTH_METHOD="NONE"
                );
            )", "", TKikimrSettings(appConfig).SetWithSampleTables(false).SetInitFederatedQuerySetupFactory(true));
            fixture.Exec(R"(
                CREATE EXTERNAL TABLE TestTable (payload Uint64)
                    WITH (DATA_SOURCE="/Root/ExternalSource", LOCATION="/");
            )");

            fixture.Rejects("ALTER TABLE TestTable ADD COLUMN v Uint64 AS (payload + 1ul);",
                "Generated columns are not supported in external tables");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnFeatureFlagDisabled) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableFeatureFlags()->ClearEnableAddColumnGeneratedVirtual();
            UNIT_ASSERT(!appConfig.GetFeatureFlags().GetEnableAddColumnGeneratedVirtual());
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    a Int32,
                    existing Int32 GENERATED ALWAYS AS (k + 1) VIRTUAL,
                    PRIMARY KEY (k)
                );
            )", "", appConfig);

            fixture.Rejects(R"(
                ALTER TABLE TestTable ADD COLUMN v Int32 GENERATED ALWAYS AS (a + 1) VIRTUAL;
            )", "EnableAddColumnGeneratedVirtual");
            fixture.Rejects(R"(
                ALTER TABLE TestTable ADD COLUMN v Int32 AS (NoSuchGeneratedFunction(k));
            )", "EnableAddColumnGeneratedVirtual");

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN b Int32;");
            fixture.Exec("UPSERT INTO TestTable (k, a, b) VALUES (1, 10, 20);");
            fixture.Check("SELECT k, a, b, existing FROM TestTable;", "[[1;[10];[20];[2]]]");
        }

        Y_UNIT_TEST(AlterAddRequiresGeneratedVirtualFeatureFlag) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableFeatureFlags()->SetEnableGeneratedVirtual(false);
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k));
            )", "", appConfig);
            fixture.Rejects(R"(
                ALTER TABLE TestTable ADD COLUMN v Int32 GENERATED ALWAYS AS (k + 1) VIRTUAL;
            )", "VIRTUAL GENERATED columns are disabled");
            fixture.Rejects(R"(
                ALTER TABLE TestTable ADD COLUMN v Int32 AS (NoSuchGeneratedFunction(k));
            )", "VIRTUAL GENERATED columns are disabled");
        }

        Y_UNIT_TEST_QUAD(VirtualGeneratedColumnFeatureFlags, EnableVirtual, EnableAddVirtual) {
            for (const bool enableStored : {false, true}) {
                for (const bool enableAddStored : {false, true}) {
                    auto appConfig = GeneratedColumnsAppConfig();
                    auto& flags = *appConfig.MutableFeatureFlags();
                    flags.SetEnableGeneratedVirtual(EnableVirtual);
                    flags.SetEnableAddColumnGeneratedVirtual(EnableAddVirtual);
                    flags.SetEnableGeneratedStored(enableStored);
                    flags.SetEnableAddColumnGeneratedStored(enableAddStored);

                    TTestFixture fixture(
                        "CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k));",
                        "INSERT INTO TestTable (k) VALUES (10);", appConfig);

                    const std::string create = "CREATE TABLE WithVirtual (k Int32 NOT NULL, v Int32 AS (k + 1), PRIMARY KEY (k));";
                    if constexpr (EnableVirtual) {
                        fixture.Exec(create);
                        fixture.Exec("INSERT INTO WithVirtual (k) VALUES (20);");
                        fixture.Check("SELECT v FROM WithVirtual;", "[[[21]]]");
                    } else {
                        fixture.Rejects(create, "VIRTUAL GENERATED columns are disabled");
                    }

                    const std::string alter = "ALTER TABLE TestTable ADD COLUMN v Int32 AS (k + 1);";
                    if constexpr (EnableVirtual && EnableAddVirtual) {
                        fixture.Exec(alter);
                        fixture.Check("SELECT v FROM TestTable;", "[[[11]]]");
                    } else {
                        fixture.Rejects(alter, EnableAddVirtual
                            ? "VIRTUAL GENERATED columns are disabled"
                            : "EnableAddColumnGeneratedVirtual");
                    }
                }
            }
        }

        Y_UNIT_TEST(AlterAddVirtualColumnRequiresExistingDependencies) {
            TTestFixture fixture(
                "CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k));",
                "UPSERT INTO TestTable (k) VALUES (1);");

            fixture.Rejects("ALTER TABLE TestTable ADD COLUMN d Int32, ADD COLUMN v Int32 AS (d);",
                "references an unknown column: d");
            fixture.Rejects("ALTER TABLE TestTable ADD COLUMN v Int32 AS (d), ADD COLUMN d Int32;",
                "references an unknown column: d");

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN d Int32;");
            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Int32 AS (d), ADD COLUMN v2 Int32 AS (k + 1), ADD COLUMN unrelated Int32;");
            fixture.Check("SELECT k, d, v, v2, unrelated FROM TestTable;", "[[1;#;#;[2];#]]");
            fixture.CheckReturning(
                "UPDATE TestTable SET d = 7 WHERE k = 1 RETURNING k, v;",
                "SELECT k, v FROM TestTable WHERE k = 1;", "[[1;[7]]]");
            fixture.Rejects("ALTER TABLE TestTable DROP COLUMN d;", "used by generated column");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnWithBackfillIsRejected) {
            TTestFixture fixture(
                "CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k));",
                "UPSERT INTO TestTable (k) VALUES (1), (2);");
            fixture.Rejects(R"(
                ALTER TABLE TestTable
                    ADD COLUMN d Int32 DEFAULT 5,
                    ADD COLUMN with_default Int32 AS (k + 1);
            )", "together with columns requiring a build is not supported");

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN d Int32 DEFAULT 5;");
            fixture.Exec(R"(
                ALTER TABLE TestTable ADD COLUMN with_default
                    Int32 GENERATED ALWAYS AS (COALESCE(d, 0) + k) VIRTUAL;
            )");
            fixture.Check("SELECT k, d, with_default FROM TestTable ORDER BY k;",
                "[[1;[5];[6]];[2;[5];[7]]]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnWithDependencyNullabilityChangeRejected) {
            TTestFixture fixture(
                "CREATE TABLE TestTable (k Int32 NOT NULL, a Int32 NOT NULL, PRIMARY KEY (k));",
                "UPSERT INTO TestTable (k, a) VALUES (1, 10);");

            fixture.Rejects("ALTER TABLE TestTable ADD COLUMN v Int32 AS (a), ALTER COLUMN a DROP NOT NULL;",
                "dependency 'a' has a pending change");
            fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN a DROP NOT NULL, ADD COLUMN v Int32 AS (a);",
                "dependency 'a' has a pending change");
            fixture.Check("SELECT k, a FROM TestTable;", "[[1;10]]");

            fixture.Exec("ALTER TABLE TestTable ALTER COLUMN a DROP NOT NULL;");
            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Int32 AS (a);");
            fixture.Exec("UPDATE TestTable SET a = NULL WHERE k = 1;");
            fixture.Check("SELECT k, a, v FROM TestTable;", "[[1;#;#]]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnValidation) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    a Int32,
                    stored Int32 GENERATED ALWAYS AS (a + 1) STORED,
                    existing Int32 GENERATED ALWAYS AS (a - 1) VIRTUAL,
                    PRIMARY KEY (k)
                );
            )");
            const std::vector<std::pair<std::string, TString>> cases = {
                {"v Int32 AS (v + 1)", "can not reference itself"},
                {"v Int32 AS (missing + 1)", "references an unknown column"},
                {"v Int32 AS (existing + 1)", "references another generated column"},
                {"v Int32 AS (stored + 1)", "references another generated column"},
                {"v String AS (a + 1)", "expression type mismatch"},
                {"v Int32 NOT NULL AS (a + 1)", "can evaluate to NULL"},
                {"v Int32 DEFAULT 5 AS (a + 1)", "GENERATED and can not have a Serial/DEFAULT"},
                {"v Int32 AS ((SELECT k FROM TestTable))", "subquery"},
                {"v Int32 AS (UnknownModule::Score(k))", "no determinism contract for UDF UnknownModule.Score"},
            };
            for (const auto& [column, error] : cases) {
                fixture.Rejects("ALTER TABLE TestTable ADD COLUMN " + column + ";", error);
            }

            fixture.Rejects(R"(
                ALTER TABLE TestTable
                    ADD COLUMN v Int32 AS (other + 1),
                    ADD COLUMN other Int32 AS (a + 1);
            )", "references an unknown column: other");
            fixture.Rejects(R"(
                ALTER TABLE TestTable ADD COLUMN v Int32 AS (a + 1), DROP COLUMN a;
            )", "dependency 'a' has a pending change");
            fixture.Rejects(R"(
                ALTER TABLE TestTable
                    ADD COLUMN v Int32 AS (COALESCE(a, 0) + 1),
                    ADD COLUMN other Int32 AS (IF(FALSE, CAST(RandomNumber(k) AS Int32), k));
            )", "Generated column other expression must be deterministic, "
                "but it contains a non-repeatable operation: RandomNumber");

            fixture.Exec(R"(
                ALTER TABLE TestTable
                    ADD COLUMN v Int32 AS (COALESCE(a, 0) + 1),
                    ADD COLUMN other Int32 AS (k + 1);
            )");
            fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 10);");
            fixture.Check("SELECT k, v, other FROM TestTable;", "[[1;[11];[2]]]");
        }

        Y_UNIT_TEST(AlterAddNotNullVirtualColumnWithOptionalType) {
            TTestFixture fixture(
                "CREATE TABLE TestTable (k Int32 NOT NULL, a Int32, PRIMARY KEY (k));",
                "INSERT INTO TestTable (k, a) VALUES (1, NULL);");

            fixture.Rejects("ALTER TABLE TestTable ADD COLUMN v Optional<Int32> NOT NULL AS (a);", "expression can evaluate to NULL");

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Optional<Int32> NOT NULL AS (COALESCE(a, 0));");
            fixture.Check("SELECT k, a, v FROM TestTable;", "[[1;#;0]]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnDropAndReadd) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (k Int32 NOT NULL, a Int32, PRIMARY KEY (k));
            )", "UPSERT INTO TestTable (k, a) VALUES (1, 10);");

            fixture.Check("SELECT * FROM TestTable;", "[[[10];1]]");

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Int32 AS (a + 1);");
            fixture.Check("SELECT * FROM TestTable;", "[[[10];1;[11]]]");
            fixture.Rejects("UPSERT INTO TestTable (k, v) VALUES (1, 100);", "cannot be set explicitly");

            fixture.Exec("ALTER TABLE TestTable DROP COLUMN v;");
            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Int32 AS (a - 1);");
            fixture.Check("SELECT * FROM TestTable;", "[[[10];1;[9]]]");

            fixture.RestartSchemeShard("/Root/TestTable");
            fixture.Check("SELECT k, v FROM TestTable;", "[[1;[9]]]");

            fixture.Exec("ALTER TABLE TestTable DROP COLUMN v;");
            fixture.Exec("ALTER TABLE TestTable DROP COLUMN a;");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnOnTtlDependency) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    ts Timestamp,
                    PRIMARY KEY (k)
                ) WITH (TTL = Interval("PT1H") ON ts);
            )", R"(INSERT INTO TestTable (k, ts) VALUES (1, Timestamp("2099-01-01T00:00:00Z"));)");

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Timestamp AS (ts);");
            fixture.Check(R"(SELECT k FROM TestTable WHERE v = Timestamp("2099-01-01T00:00:00Z");)", "[[1]]");
        }

        Y_UNIT_TEST(AlterAddVirtualColumnToColumnTableIsRejected) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (k Int32 NOT NULL, PRIMARY KEY (k)) WITH (STORE = COLUMN);
            )");
            fixture.Rejects("ALTER TABLE TestTable ADD COLUMN v Int32 AS (k + 1);",
                "Generated columns are not supported in column tables");
        }

        Y_UNIT_TEST(AlterAddStoredGeneratedColumnFeatureFlagDisabled) {
            auto appConfig = GeneratedColumnsAppConfig();
            appConfig.MutableFeatureFlags()->ClearEnableAddColumnGeneratedStored();
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    a Int32,
                    PRIMARY KEY (k)
                );
            )", "", appConfig);

            fixture.Rejects(R"(
                ALTER TABLE TestTable ADD COLUMN stored_value
                    Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) STORED;
            )", "ADD GENERATED STORED is disabled");
            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v Int32 AS (a + 1);");
            fixture.Exec("UPSERT INTO TestTable (k, a) VALUES (1, 10);");
            fixture.Check("SELECT k, v FROM TestTable;", "[[1;[11]]]");
        }

        Y_UNIT_TEST_TWIN(ChangefeedExcludesVirtualColumn, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            TKikimrSettings settings(appConfig);
            settings.SetWithSampleTables(false).SetPQConfig(GeneratedColumnsPQConfig());
            TKikimrRunner kikimr(settings);
            auto queryClient = kikimr.GetQueryClient();

            auto exec = [&](const std::string& query) {
                auto result = queryClient.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n"
                                                                   << result.GetIssues().ToString());
            };
            auto returning = [&](const std::string& query, const TString& expected) {
                auto result = queryClient.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n"
                                                                   << result.GetIssues().ToString());
                CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
            };

            VirtualTableDDL("/Root/TestTable", R"(
                CREATE TABLE `/Root/TestTable` (
                    k Int32 NOT NULL,
                    payload String,
                    value Int32,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {"virtual_value Int32 NOT NULL GENERATED ALWAYS AS (COALESCE(value, 0) * 10) VIRTUAL"}, AlterAddColumn).Execute(exec);
            exec(R"(
                ALTER TABLE `/Root/TestTable` ADD CHANGEFEED `feed` WITH (
                    MODE = 'NEW_AND_OLD_IMAGES', FORMAT = 'JSON'
                );
            )");
            exec("ALTER TOPIC `/Root/TestTable/feed` ADD CONSUMER `test_consumer`;");

            returning(R"(
                UPSERT INTO `/Root/TestTable` (k, payload, value)
                VALUES (1, "one", 10)
                RETURNING virtual_value, k, value;
            )", "[[100;1;[10]]]");
            returning(R"(
                UPDATE `/Root/TestTable`
                SET payload = "updated", value = 20
                WHERE virtual_value = 100
                RETURNING virtual_value, payload, k;
            )", R"([[200;["updated"];1]])");
            returning(R"(
                DELETE FROM `/Root/TestTable` WHERE virtual_value = 200 RETURNING *;
            )", R"([[1;["updated"];[20];200]])");

            const auto messages = ReadTestChangefeed(kikimr.GetDriver());
            bool sawInsert = false;
            bool sawUpdate = false;
            bool sawDelete = false;
            for (const auto& message : messages) {
                UNIT_ASSERT_C(!message.Contains("virtual_value"), message);

                NJson::TJsonValue json;
                UNIT_ASSERT_C(NJson::ReadJsonTree(message, &json), message);
                UNIT_ASSERT_C(json.Has("key"), message);
                UNIT_ASSERT_VALUES_EQUAL_C(json["key"][0].GetInteger(), 1, message);

                const bool hasNewImage = json.Has("newImage") && json["newImage"].IsMap();
                const bool hasOldImage = json.Has("oldImage") && json["oldImage"].IsMap();
                if (hasNewImage) {
                    UNIT_ASSERT_C(!json["newImage"].Has("virtual_value"), message);
                    UNIT_ASSERT_C(json["newImage"].Has("value"), message);
                }
                if (hasOldImage) {
                    UNIT_ASSERT_C(!json["oldImage"].Has("virtual_value"), message);
                    UNIT_ASSERT_C(json["oldImage"].Has("value"), message);
                }

                if (json.Has("erase")) {
                    UNIT_ASSERT_C(!hasNewImage && hasOldImage, message);
                    UNIT_ASSERT_VALUES_EQUAL_C(json["oldImage"]["value"].GetInteger(), 20, message);
                    UNIT_ASSERT_C(!sawDelete, message);
                    sawDelete = true;
                } else {
                    UNIT_ASSERT_C(json.Has("update") && hasNewImage, message);
                    if (hasOldImage) {
                        UNIT_ASSERT_VALUES_EQUAL_C(json["oldImage"]["value"].GetInteger(), 10, message);
                        UNIT_ASSERT_VALUES_EQUAL_C(json["newImage"]["value"].GetInteger(), 20, message);
                        UNIT_ASSERT_C(!sawUpdate, message);
                        sawUpdate = true;
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL_C(json["newImage"]["value"].GetInteger(), 10, message);
                        UNIT_ASSERT_C(!sawInsert, message);
                        sawInsert = true;
                    }
                }
            }
            UNIT_ASSERT(sawInsert);
            UNIT_ASSERT(sawUpdate);
            UNIT_ASSERT(sawDelete);

            exec("ALTER TABLE `/Root/TestTable` DROP CHANGEFEED `feed`;");
            returning(R"(
                UPSERT INTO `/Root/TestTable` (k, payload, value)
                VALUES (2, "after-drop", 30)
                RETURNING k, virtual_value;
            )", "[[2;300]]");
            exec("ALTER TABLE `/Root/TestTable` DROP COLUMN virtual_value;");
        }

        Y_UNIT_TEST_TWIN(VirtualColumnRejectsPgResultTypes, NotNull) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (k Int32 NOT NULL, payload PgText, PRIMARY KEY (k));
            )", "INSERT INTO TestTable (k) VALUES (1);", GeneratedColumnsPgAppConfig());

            const TString error = "PostgreSQL types are not supported for columns with DEFAULT or GENERATED expressions: v";
            const std::string type = NotNull ? "PgText NOT NULL" : "PgText";
            const std::string column = "v " + type + " GENERATED ALWAYS AS (payload) VIRTUAL";

            fixture.Rejects("CREATE TABLE WithVirtual (k Int32 NOT NULL, payload PgText, " + column + ", PRIMARY KEY (k));", error);
            fixture.Rejects("ALTER TABLE TestTable ADD COLUMN " + column + ";", error);

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN v PgText;");
            fixture.Check("SELECT k FROM TestTable;", "[[1]]");
        }

        Y_UNIT_TEST(NotNullVirtualDoesNotBecomeWriteConstraint) {
            TTestFixture fixture(R"(
                CREATE TABLE TestTable (
                    k Int32 NOT NULL,
                    payload Utf8 NOT NULL,
                    virtual_value Utf8 NOT NULL GENERATED ALWAYS AS (payload) VIRTUAL,
                    PRIMARY KEY (k)
                );
            )");

            fixture.Exec("INSERT INTO TestTable (k, payload) VALUES (1, 'one'u);");
            fixture.Exec("UPSERT INTO TestTable (k, payload) VALUES (1, 'updated'u);");
            fixture.Exec("REPLACE INTO TestTable (k, payload) VALUES (2, 'two'u);");
            fixture.Exec("UPDATE TestTable SET payload = 'again'u WHERE k = 1;");
            fixture.Check("SELECT k FROM TestTable ORDER BY k;", "[[1];[2]]");
        }

        Y_UNIT_TEST(VirtualColumnRejectsFulltextRowId) {
            TTestFixture fixture(
                "CREATE TABLE TestTable (k Utf8 NOT NULL, PRIMARY KEY (k));",
                "INSERT INTO TestTable (k) VALUES ('key'u);");

            const TString error = "Column '__ydb_row_id' cannot be VIRTUAL GENERATED";
            for (const std::string column : {"__ydb_row_id Uint64 AS (1ul)", "__ydb_row_id Uint64 NOT NULL AS (1ul)"}) {
                fixture.Rejects("CREATE TABLE WithVirtual (k Utf8 NOT NULL, " + column + ", PRIMARY KEY (k));", error);
                fixture.Rejects("ALTER TABLE TestTable ADD COLUMN " + column + ";", error);
            }

            fixture.Exec("ALTER TABLE TestTable ADD COLUMN __ydb_row_id Uint64 NOT NULL;");
            fixture.Check("SELECT k, __ydb_row_id IS NOT NULL FROM TestTable;", R"([["key";%true]])");
        }

        Y_UNIT_TEST_TWIN(UnsupportedVirtualColumnUsagesAreRejected, AlterAddColumn) {
            auto appConfig = GeneratedColumnsAppConfig();
            TKikimrRunner kikimr(TKikimrSettings(appConfig).SetWithSampleTables(false));
            auto queryClient = kikimr.GetQueryClient();
            auto session = queryClient.GetSession().GetValueSync().GetSession();

            auto exec = [&](const std::string& query) {
                auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n"
                                                                   << result.GetIssues().ToString());
            };
            auto rejects = [&](const std::string& query, const TString& expectedError = {}) {
                auto result = session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
                UNIT_ASSERT_C(!result.IsSuccess(), "expected query to be rejected: " << query);
                if (expectedError) {
                    UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), expectedError, query);
                }
            };

            VirtualTableDDL("Writable", R"(
                CREATE TABLE Writable (
                    k Int32 NOT NULL,
                    a Int32,
                    /* virtual columns */
                    PRIMARY KEY (k)
                );
            )", {"v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL"}, AlterAddColumn).Execute(exec);
            exec("UPSERT INTO Writable (k, a) VALUES (1, 10);");
            rejects("INSERT INTO Writable (k, a, v) VALUES (2, 20, 21);", "cannot be set explicitly");
            rejects("REPLACE INTO Writable (k, a, v) VALUES (2, 20, 21);", "cannot be set explicitly");
            rejects("UPSERT INTO Writable (k, a, v) VALUES (1, 10, 11);", "cannot be set explicitly");
            rejects("UPDATE Writable SET v = 11 WHERE k = 1;", "cannot be set explicitly");
            rejects("UPDATE Writable ON (k, v) VALUES (1, 11);", "cannot be set explicitly");
            rejects(R"(
                CREATE TABLE StoredOverVirtual (
                    k Int32 NOT NULL,
                    a Int32,
                    v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL,
                    s Int32 GENERATED ALWAYS AS (COALESCE(v, 0) + 1) STORED,
                    PRIMARY KEY (k)
                );
            )", "references another generated column");
            rejects(R"(
                ALTER TABLE Writable ADD COLUMN s
                    Int32 GENERATED ALWAYS AS (COALESCE(v, 0) + 1) STORED;
            )", "references another generated column");
            rejects(R"(
                CREATE TABLE VirtualPrimaryKey (
                    k Int32,
                    v Int32 GENERATED ALWAYS AS (COALESCE(k, 0) + 1) VIRTUAL,
                    PRIMARY KEY (v)
                );
            )", "Generated columns cannot be part of the primary key");
            rejects(R"(
                CREATE TABLE VirtualTtl (
                    k Int32 NOT NULL,
                    ts Timestamp,
                    expires Timestamp GENERATED ALWAYS AS (ts) VIRTUAL,
                    PRIMARY KEY (k)
                ) WITH (TTL = Interval("PT1H") ON expires);
            )", "TTL column expires can not be a VIRTUAL GENERATED column");
            rejects(R"(
                CREATE TABLE VirtualOlap (
                    k Int32 NOT NULL,
                    a Int32,
                    v Int32 GENERATED ALWAYS AS (COALESCE(a, 0) + 1) VIRTUAL,
                    PRIMARY KEY (k)
                ) WITH (STORE = COLUMN);
            )", "Generated columns are not supported in column tables");
        }
    } // Y_UNIT_TEST_SUITE(GeneratedVirtual)

}   // namespace NKikimr::NKqp
