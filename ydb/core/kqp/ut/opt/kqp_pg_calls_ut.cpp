#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

namespace NKikimr::NKqp {

using namespace NYdb;

namespace {

void AssertPgRejected(const NYdb::TStatus& result) {
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
    UNIT_ASSERT_C(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_BAD_REQUEST), result.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "PostgreSQL function calls, aggregates and internal state are disabled");
}

} // namespace

Y_UNIT_TEST_SUITE(KqpPgCalls) {
    Y_UNIT_TEST(RejectsFunctionsDuringPrepareAndExecute) {
        TKikimrRunner kikimr(TKikimrSettings().SetWithSampleTables(false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto tx = NYdb::NTable::TTxControl::BeginTx().CommitTx();
        AssertPgRejected(session.PrepareDataQuery(Q1_("SELECT Pg::internal_in('0');")).ExtractValueSync());
        AssertPgRejected(session.ExecuteDataQuery(Q1_("SELECT Pg::array_agg_transfn(NULL, 1);"), tx).ExtractValueSync());
        AssertPgRejected(session.ExecuteDataQuery(Q1_("SELECT PgCall('abs', -42);"), tx).ExtractValueSync());
        AssertPgRejected(session.PrepareDataQuery(Q1_("SELECT Pg::abs(-42);")).ExtractValueSync());
        AssertPgRejected(session.PrepareDataQuery(Q1_("SELECT SimplePg::floor(1.5);")).ExtractValueSync());
        AssertPgRejected(session.PrepareDataQuery(Q1_("SELECT PgCast(NULL, PgType('internal'));")).ExtractValueSync());
    }

    Y_UNIT_TEST(RejectsAggregatesInBothTranslationModes) {
        TKikimrRunner kikimr(TKikimrSettings().SetWithSampleTables(false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        // Native arguments ensure the aggregate itself triggers the rejection.
        const TString query = "SELECT Pg::array_agg(x) FROM AS_TABLE([<|x: 1|>]);";
        AssertPgRejected(session.PrepareDataQuery(Q1_("PRAGMA DisableEmitAggApply; " + query)).ExtractValueSync());
        AssertPgRejected(kikimr.GetQueryClient().ExecuteQuery(
            Q1_("PRAGMA EmitAggApply; " + query), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync());
    }

    Y_UNIT_TEST(AllowsNativeAggregationWithPgNames) {
        TKikimrRunner kikimr(TKikimrSettings().SetWithSampleTables(false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto result = session.ExecuteDataQuery(Q1_(
            "SELECT COUNT(PgCall) AS pg_count FROM AS_TABLE([<|PgCall: 1|>, <|PgCall: 2|>]);"),
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[2u]]", FormatResultSetYson(result.GetResultSet(0)));
    }
}

} // namespace NKikimr::NKqp
