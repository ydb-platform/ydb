#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_query_helpers.h>
#include <yql/essentials/public/langver/yql_langver.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;
using namespace NYqlTests;

struct TCoverageFixture {
    TCapturedLog Logs{true};
    TKikimrRunner Kikimr;
    NQuery::TSession Session;
    bool Native;

    TKikimrSettings Settings(bool native) {
        NKikimrConfig::TAppConfig app;
        auto* config = app.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(native);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        config->SetCompileQueryCacheSize(0);
        config->SetDefaultLangVer(NYql::GetMaxLangVersion());
        config->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(Logs);
        settings.FeatureFlags.SetEnableGeneratedVirtual(true);
        settings.FeatureFlags.SetEnableGeneratedStored(true);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
        return settings;
    }

    explicit TCoverageFixture(bool native)
        : Kikimr(Settings(native))
        , Session(Kikimr.GetQueryClient().GetSession().GetValueSync().GetSession())
        , Native(native)
    {}

    void Schema(const TString& sql) {
        const auto result = Kikimr.GetTableClient().CreateSession().GetValueSync().GetSession()
            .ExecuteSchemeQuery(sql).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NQuery::TExecuteQueryResult Run(const TString& sql, bool requireNative = false) {
        const auto start = Logs.Snapshot().size();
        const auto result = Session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
        if (requireNative) {
            UNIT_ASSERT(Native);
            const auto evidence = Logs.Snapshot().substr(start);
            UNIT_ASSERT_C(evidence.Contains("New YQL native execution contract built"), evidence);
            UNIT_ASSERT_C(!evidence.Contains("Legacy YQL graph compilation started"), evidence);
        }
        return result;
    }

    void Check(const TString& sql, const TString& expected, bool requireNative = false) {
        const auto result = Run(sql, requireNative || Native);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        CompareYson(FormatResultSetYson(result.GetResultSet(0)), expected);
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpYqlCoverage) {
    Y_UNIT_TEST(VirtualGeneratedColumnsStayNative) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, "
            "g Int64 GENERATED ALWAYS AS (v * 2) VIRTUAL, "
            "h Int64 NOT NULL GENERATED ALWAYS AS (COALESCE(v, 0) + k) VIRTUAL, "
            "w Double GENERATED ALWAYS AS (v + 1) VIRTUAL, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/t` (k, v) VALUES (1l, 10l), (2l, NULL), (3l, 30l);");
        f.Check("SELECT k, g, h FROM `/Root/t` ORDER BY k;", "[[1;[20];11];[2;#;2];[3;[60];33]]", true);
        f.Check("SELECT CAST(w AS Int64) AS w FROM `/Root/t` ORDER BY k;", "[[[11]];[#];[[31]]]", true);
        f.Check("SELECT k FROM `/Root/t` WHERE g > 20 ORDER BY g;", "[[3]]", true);
        f.Check("SELECT SUM(g) AS s, COUNT(g) AS n FROM `/Root/t`;", "[[[80];2u]]", true);
        f.Check("SELECT a.k, b.g FROM `/Root/t` AS a JOIN `/Root/t` AS b ON a.h = b.h ORDER BY a.k;",
            "[[1;[20]];[2;#];[3;[60]]]", true);
        f.Check("SELECT k FROM `/Root/t` ORDER BY k;", "[[1];[2];[3]]", true);
        f.Run("UPDATE `/Root/t` SET v = 7l WHERE k = 2l;");
        f.Check("SELECT g, h FROM `/Root/t` WHERE k = 2l;", "[[[14];9]]", true);
    }

    Y_UNIT_TEST_TWIN(UsingJoinsPreserveMergedKeys, Native) {
        TCoverageFixture f(Native);
        f.Schema("CREATE TABLE `/Root/l` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));"
            "CREATE TABLE `/Root/r` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));"
            "CREATE TABLE `/Root/out` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/l` (k, v) VALUES (1l, 10l), (2l, 20l);");
        f.Run("UPSERT INTO `/Root/r` (k, v) VALUES (2l, 200l), (3l, 300l);");
        for (const auto& [kind, expected] : TVector<std::pair<TString, TString>>{
                {"INNER", "[[2;20]]"}, {"LEFT", "[[1;10];[2;20]]"},
                {"RIGHT", "[[2;20];[3;300]]"}, {"FULL", "[[1;10];[2;20];[3;300]]"}}) {
            const TString source = "SELECT COALESCE(k, -1l) AS k, COALESCE(l.v, r.v, -1l) AS v "
                "FROM `/Root/l` AS l " + kind + " JOIN `/Root/r` AS r USING(k)";
            f.Check(source + " ORDER BY k;", expected);
            f.Run("DELETE FROM `/Root/out`;");
            f.Run("INSERT INTO `/Root/out` (k, v) " + source + ";", Native);
            f.Check("SELECT k, COALESCE(v, -1l) AS v FROM `/Root/out` ORDER BY k;", expected);
        }
        f.Check("SELECT COALESCE(k, -1l) AS k FROM `/Root/l` AS l FULL JOIN `/Root/r` AS r USING(k) "
            "FULL JOIN `/Root/out` AS o USING(k) ORDER BY k;", "[[1];[2];[3]]");
        f.Check("SELECT COALESCE(l.k, -1l) AS a, COALESCE(r.k, -1l) AS b "
            "FROM `/Root/l` AS l FULL JOIN `/Root/r` AS r USING(k) ORDER BY a, b;",
            "[[-1;3];[1;-1];[2;2]]");
        f.Run("UPSERT INTO `/Root/l` (k, v) VALUES (4l, NULL);");
        f.Run("UPSERT INTO `/Root/r` (k, v) VALUES (4l, NULL);");
        f.Check("SELECT COALESCE(k, -1l) AS k, COALESCE(v, -1l) AS v FROM `/Root/l` AS l "
            "FULL JOIN `/Root/r` AS r USING(k, v) ORDER BY k, v;",
            "[[1;10];[2;20];[2;200];[3;300];[4;-1];[4;-1]]");
    }

    Y_UNIT_TEST(NativeUsingSupportsEveryJoinKind) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/l` (k Int64 NOT NULL, PRIMARY KEY(k));"
            "CREATE TABLE `/Root/r` (k Int32 NOT NULL, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/l` (k) VALUES (1l), (2l);");
        f.Run("UPSERT INTO `/Root/r` (k) VALUES (2), (3);");
        for (const auto& [kind, expected] : TVector<std::pair<TString, TString>>{
                {"INNER", "[[2]]"}, {"LEFT", "[[1];[2]]"}, {"RIGHT", "[[2];[3]]"},
                {"FULL", "[[1];[2];[3]]"}, {"LEFT SEMI", "[[2]]"}, {"RIGHT SEMI", "[[2]]"},
                {"LEFT ONLY", "[[1]]"}, {"RIGHT ONLY", "[[3]]"}, {"EXCLUSION", "[[1];[3]]"}}) {
            f.Check("SELECT COALESCE(k, -1l) AS k FROM `/Root/l` AS l " + kind +
                " JOIN `/Root/r` AS r USING(k) ORDER BY k;", expected);
        }
        f.Check("SELECT COALESCE(k, -1l) AS k FROM (SELECT * FROM `/Root/l` AS l "
            "FULL JOIN `/Root/r` AS r USING(k)) AS s ORDER BY k;", "[[1];[2];[3]]");
        f.Check("SELECT * FROM `/Root/l` AS l LEFT SEMI JOIN `/Root/r` AS r USING(k) ORDER BY k;", "[[2]]");
        f.Check("SELECT l.* FROM `/Root/l` AS l LEFT ONLY JOIN `/Root/r` AS r USING(k) ORDER BY k;", "[[1]]");
        f.Check("SELECT r.* FROM `/Root/l` AS l RIGHT ONLY JOIN `/Root/r` AS r USING(k) ORDER BY k;", "[[3]]");
        for (const auto& [kind, expected] : TVector<std::pair<TString, TString>>{
                {"INNER", "[[0u]]"}, {"LEFT", "[[1u]]"}, {"RIGHT", "[[1u]]"},
                {"FULL", "[[2u]]"}, {"LEFT SEMI", "[[0u]]"}, {"RIGHT SEMI", "[[0u]]"},
                {"LEFT ONLY", "[[1u]]"}, {"RIGHT ONLY", "[[1u]]"}, {"EXCLUSION", "[[2u]]"}}) {
            f.Check("SELECT COUNT(*) FROM (SELECT NULL AS k) AS l " + kind +
                " JOIN (SELECT NULL AS k) AS r USING(k);", expected);
        }
    }

    Y_UNIT_TEST(NativeUsingNormalizesDecimalKeys) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/l` (id Int64 NOT NULL, k Decimal(10,2), PRIMARY KEY(id));"
            "CREATE TABLE `/Root/r` (id Int64 NOT NULL, k Decimal(12,3), PRIMARY KEY(id));");
        f.Run("UPSERT INTO `/Root/l` (id, k) VALUES (1l, CAST('1.20' AS Decimal(10,2))), "
            "(2l, CAST('2.30' AS Decimal(10,2))), (3l, NULL);");
        f.Run("UPSERT INTO `/Root/r` (id, k) VALUES (1l, CAST('1.200' AS Decimal(12,3))), "
            "(2l, CAST('3.400' AS Decimal(12,3))), (3l, NULL);");
        for (const auto& [kind, expected] : TVector<std::pair<TString, TString>>{
                {"INNER", "[[1u]]"}, {"LEFT", "[[3u]]"}, {"RIGHT", "[[3u]]"},
                {"FULL", "[[5u]]"}, {"LEFT SEMI", "[[1u]]"}, {"RIGHT SEMI", "[[1u]]"},
                {"LEFT ONLY", "[[2u]]"}, {"RIGHT ONLY", "[[2u]]"}, {"EXCLUSION", "[[4u]]"}}) {
            f.Check("SELECT COUNT(*) FROM `/Root/l` AS l " + kind + " JOIN `/Root/r` AS r USING(k);", expected);
        }
    }

    Y_UNIT_TEST(LegacyCompactMembershipPreservesNullSemantics) {
        TCoverageFixture f(false);
        f.Schema("CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/t` (k, v) VALUES (1l, 10l), (2l, NULL), (3l, 30l);");
        for (const TString rhs : {"(10l, NULL)", "(SELECT v FROM `/Root/t` WHERE k <= 2l)",
                "(SELECT v FROM `/Root/t` WHERE k < 0l)"}) {
            for (const TString negation : {"", "NOT "}) {
                const TString prefix = "SELECT k, v " + negation + "IN ";
                const TString suffix = " AS member FROM `/Root/t` ORDER BY k;";
                const auto baseline = f.Run(prefix + rhs + suffix);
                const auto compact = f.Run(prefix + "COMPACT " + rhs + suffix);
                CompareYson(FormatResultSetYson(compact.GetResultSet(0)), FormatResultSetYson(baseline.GetResultSet(0)));
            }
        }
        f.Check("SELECT k FROM `/Root/t` WHERE v IN COMPACT (SELECT v FROM `/Root/t` WHERE k <= 2l) ORDER BY k;", "[[1]]");
    }
}

} // namespace NKikimr::NKqp
