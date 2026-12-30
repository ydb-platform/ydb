#include <ydb/core/kqp/common/pg_policy/pg_policy.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <yql/essentials/ast/yql_expr.h>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {

TKikimrSettings PgEnabledSettings() {
    return TKikimrSettings().SetWithSampleTables(false).SetDisablePgCompatibility(false);
}

void AssertRejected(const TDataQueryResult& result, TStringBuf message) {
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), message);
}

} // namespace

Y_UNIT_TEST_SUITE(KqpPgInternalCalls) {

    Y_UNIT_TEST(RejectsInternalHelperCalls) {
        TKikimrRunner kikimr(PgEnabledSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto txControl = TTxControl::BeginTx().CommitTx();

        AssertRejected(
            session.ExecuteDataQuery(Q1_(R"(
                SELECT Pg::internal_in("0");
            )"), txControl).ExtractValueSync(),
            "PostgreSQL function internal_in cannot be called directly");

        AssertRejected(
            session.ExecuteDataQuery(Q1_(R"(
                SELECT Pg::array_agg_transfn(NULL, 1p);
            )"), txControl).ExtractValueSync(),
            "PostgreSQL function array_agg_transfn cannot be called directly");

        AssertRejected(
            session.ExecuteDataQuery(Q1_(R"(
                SELECT Pg::int8_avg_accum(NULL, 1pb);
            )"), txControl).ExtractValueSync(),
            "PostgreSQL function int8_avg_accum cannot be called directly");
    }

    Y_UNIT_TEST(AllowsOrdinaryPgFunctionsAndAggregates) {
        TKikimrRunner kikimr(PgEnabledSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto txControl = TTxControl::BeginTx().CommitTx();

        auto absResult = session.ExecuteDataQuery(Q1_(R"(
            SELECT FromPg(Pg::abs(-42p));
        )"), txControl).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(absResult.GetStatus(), EStatus::SUCCESS, absResult.GetIssues().ToString());
        CompareYson(R"([[[42]]])", FormatResultSetYson(absResult.GetResultSet(0)));

        auto sumResult = session.ExecuteDataQuery(Q1_(R"(
            SELECT FromPg(Pg::sum(x)) FROM (VALUES (1p), (2p), (3p)) AS t(x);
        )"), txControl).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(sumResult.GetStatus(), EStatus::SUCCESS, sumResult.GetIssues().ToString());
        CompareYson(R"([[[6]]])", FormatResultSetYson(sumResult.GetResultSet(0)));

        auto arrayResult = session.ExecuteDataQuery(Q1_(R"(
            SELECT FromPg(PgCast(Pg::array_agg(x), PgText)) FROM (VALUES (1p), (2p)) AS t(x);
        )"), txControl).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(arrayResult.GetStatus(), EStatus::SUCCESS, arrayResult.GetIssues().ToString());
        CompareYson(R"([[["{1,2}"]]])", FormatResultSetYson(arrayResult.GetResultSet(0)));
    }

    Y_UNIT_TEST(RejectsPreparedInternalHelperCall) {
        TKikimrRunner kikimr(PgEnabledSettings());
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

        auto prepared = session.PrepareDataQuery(Q1_(R"(
            SELECT Pg::internal_in("0");
        )")).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(prepared.GetStatus(), EStatus::BAD_REQUEST, prepared.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(prepared.GetIssues().ToString(),
            "PostgreSQL function internal_in cannot be called directly");
    }

    Y_UNIT_TEST(ValidateUserPgInternalCallsOnExprGraph) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos;

        auto helperCall = ctx.NewCallable(pos, "PgCall", {
            ctx.NewAtom(pos, "array_agg_transfn"),
            ctx.NewList(pos, {}),
        });
        UNIT_ASSERT(!ValidateUserPgInternalCalls(helperCall, ctx));
        UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(),
            "PostgreSQL function array_agg_transfn cannot be called directly");

        ctx.IssueManager.Reset();
        auto resolvedHelper = ctx.NewCallable(pos, "PgResolvedCallCtx", {
            ctx.NewAtom(pos, "int8_avg_accum"),
            ctx.NewAtom(pos, "1"),
            ctx.NewList(pos, {}),
        });
        UNIT_ASSERT(!ValidateUserPgInternalCalls(resolvedHelper, ctx));
        UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(),
            "PostgreSQL function int8_avg_accum cannot be called directly");

        ctx.IssueManager.Reset();
        auto internal0 = ctx.NewCallable(pos, "PgInternal0", {});
        UNIT_ASSERT(!ValidateUserPgInternalCalls(internal0, ctx));
        UNIT_ASSERT_STRING_CONTAINS(ctx.IssueManager.GetIssues().ToString(),
            "PostgreSQL internal state cannot be constructed directly");

        ctx.IssueManager.Reset();
        auto absCall = ctx.NewCallable(pos, "PgCall", {
            ctx.NewAtom(pos, "int4abs"),
            ctx.NewList(pos, {}),
        });
        UNIT_ASSERT(ValidateUserPgInternalCalls(absCall, ctx));

        ctx.IssueManager.Reset();
        auto traits = ctx.NewCallable(pos, "PgAggregationTraits", {
            ctx.NewAtom(pos, "sum"),
        });
        UNIT_ASSERT(ValidateUserPgInternalCalls(traits, ctx));
    }
}

} // namespace NKqp
} // namespace NKikimr
