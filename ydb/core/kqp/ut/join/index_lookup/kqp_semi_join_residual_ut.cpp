#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;

struct TSemiJoinFixture {
    TKikimrRunner Kikimr;
    NQuery::TSession Session;

    static TKikimrSettings Settings(bool streamLookup) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(false);
        config->SetEnableNewRBO(false);
        config->SetEnableKqpDataQueryStreamIdxLookupJoin(streamLookup);
        return settings;
    }

    explicit TSemiJoinFixture(bool streamLookup)
        : Kikimr(Settings(streamLookup))
        , Session(Kikimr.GetQueryClient().GetSession().GetValueSync().GetSession())
    {}

    void Schema(const TString& sql) {
        const auto result = Kikimr.GetTableClient().CreateSession().GetValueSync().GetSession()
            .ExecuteSchemeQuery(sql).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NQuery::TExecuteQueryResult Run(const TString& sql) {
        const auto result = Session.ExecuteQuery("PRAGMA ydb.CostBasedOptimizationLevel = '4'; " + sql,
            NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
        return result;
    }

    void Check(const TString& sql, const TString& expected) {
        const auto result = Run(sql);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    }
};

void CheckResidual(bool streamLookup, const TString& key, const TString& view = "") {
    TSemiJoinFixture f(streamLookup);
    f.Schema("CREATE TABLE employees (id Int64, emp String, part Int32, dept String, " + key + ");"
        "CREATE TABLE rules (id Int64, emp String, dept String, PRIMARY KEY(id));");
    f.Run("UPSERT INTO employees (id, emp, part, dept) VALUES "
        "(1,'a1',0,'d1'), (2,'a2',0,'d2'), (3,'a3',0,'d3'), (4,'a4',0,NULL), (5,'a5',0,'d5');");
    // a2 matches only the lookup key. a3 has a mismatch before its matches;
    // matching duplicates must not duplicate output. NULL never equals NULL.
    f.Run("UPSERT INTO rules (id, emp, dept) VALUES "
        "(1,'a1','d1'), (2,'a2','wrong'), (3,'a3','wrong'), (4,'a3','d3'), "
        "(5,'a3','d3'), (6,'a4',NULL), (7,'absent','d5');");
    for (const bool reverse : {false, true}) {
        const TString from = reverse
            ? "FROM employees " + view + " AS e LEFT SEMI JOIN rules AS r "
            : "FROM rules AS r RIGHT SEMI JOIN employees " + view + " AS e ";
        f.Check("SELECT e.emp " + from + "ON e.emp = r.emp AND e.dept = r.dept ORDER BY e.emp;",
            "[[[\"a1\"]];[[\"a3\"]]]");
        f.Check("SELECT e.emp " + from + "ON e.emp = r.emp ORDER BY e.emp;",
            "[[[\"a1\"]];[[\"a2\"]];[[\"a3\"]];[[\"a4\"]]]");
    }
}

} // namespace

Y_UNIT_TEST_SUITE(KqpSemiJoinResidual) {
    Y_UNIT_TEST_TWIN(PayloadEqualityAtCbo4, StreamLookup) {
        CheckResidual(StreamLookup, "PRIMARY KEY(emp)");
    }

    Y_UNIT_TEST_TWIN(KeyAfterGapAtCbo4, StreamLookup) {
        CheckResidual(StreamLookup, "PRIMARY KEY(emp, part, dept)");
    }

    Y_UNIT_TEST_TWIN(SecondaryIndexAtCbo4, StreamLookup) {
        CheckResidual(StreamLookup, "PRIMARY KEY(id), INDEX by_emp GLOBAL ON (emp) COVER (dept)", "VIEW by_emp");
    }

    Y_UNIT_TEST_TWIN(BigSerialInsertSelectAtCbo4, StreamLookup) {
        TSemiJoinFixture f(StreamLookup);
        f.Schema(
            "CREATE TABLE movements (id Int64 NOT NULL, emp String, amount Int32, PRIMARY KEY(id));"
            "CREATE TABLE employees (emp String NOT NULL, dept String, PRIMARY KEY(emp));"
            "CREATE TABLE rules (id Int64 NOT NULL, emp String, dept String, PRIMARY KEY(id));"
            "CREATE TABLE totals (id BigSerial NOT NULL, emp String, total Int32, PRIMARY KEY(id));");
        f.Run("UPSERT INTO movements (id, emp, amount) VALUES (1,'a1',10), (2,'a2',20), (3,'a3',30);");
        f.Run("UPSERT INTO employees (emp, dept) VALUES ('a1','d1'), ('a2','d2'), ('a3','d3');");
        f.Run("UPSERT INTO rules (id, emp, dept) VALUES (1,'a1','d1'), (2,'a2','df'), (3,'af','d2'), (4,'a3','d3');");
        const TString select = "SELECT m.emp AS emp, m.amount AS total "
            "FROM movements AS m INNER JOIN employees AS e ON m.emp = e.emp "
            "LEFT SEMI JOIN rules AS r ON e.emp = r.emp AND e.dept = r.dept";
        f.Run("INSERT INTO totals (emp, total) " + select + ";");
        f.Check("SELECT emp, total FROM totals ORDER BY emp;", "[[[\"a1\"];[10]];[[\"a3\"];[30]]]");
        f.Check("SELECT COUNT(DISTINCT id) FROM totals;", "[[2u]]");
        f.Check(select + " ORDER BY emp;", "[[[\"a1\"];[10]];[[\"a3\"];[30]]]");
    }
}

} // namespace NKikimr::NKqp
