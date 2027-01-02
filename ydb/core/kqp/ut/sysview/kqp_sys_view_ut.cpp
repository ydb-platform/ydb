// we define this to allow using sdk build info.
#define INCLUDE_YDB_INTERNAL_H
#include <ydb/core/base/auth.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>

#include <map>
#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <util/generic/scope.h>
#include <util/generic/size_literals.h>
#include <util/system/getpid.h>
#include <ydb/core/sys_view/common/registry.h>
#include <ydb/core/sys_view/service/query_history.h>
#include <ydb/core/sys_view/scan_factory/scan_factory.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io.h>
#include <ydb/core/kqp/compile_service/kqp_warmup_compile_actor.h>
#include <ydb/library/query_actor/query_actor.h>
#include <ydb/library/ydb_issue/proto/issue_id.pb.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>
#include <ydb/core/formats/factory.h>
#include <ydb/public/api/grpc/draft/ydb_clickhouse_internal_v1.grpc.pb.h>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYdb::NScheme;

namespace {

std::unordered_map<std::string, std::unordered_set<std::string>> ParseCompileCacheQueries(
    const NYdb::TResultSet& resultSet, const std::unordered_set<std::string>& querySubstrings)
{
    std::unordered_map<std::string, std::unordered_set<std::string>> found;
    NYdb::TResultSetParser parser(resultSet);
    while (parser.TryNextRow()) {
        auto q = parser.ColumnParser("Query").GetOptionalUtf8();
        auto queryType = parser.ColumnParser("QueryType").GetOptionalUtf8();
        if (!q || !queryType) continue;
        for (const auto& substring : querySubstrings) {
            if (q->find(substring) != TString::npos) {
                found[substring].insert(std::string(*queryType));
            }
        }
    }
    return found;
}

    ui64 SelectCompileCacheCount(TTableClient& tableClient) {
        auto session = tableClient.CreateSession().GetValueSync();
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());

        const TString query = R"(SELECT COUNT(*) AS cnt FROM `/Root/.sys/compile_cache_queries`;)";

        auto result = session.GetSession().ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetStatus()); //result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        NYdb::TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        auto value = parser.ColumnParser("cnt").GetUint64();
        return value;
    }

    struct TCompileCacheAggregateResult {
        Ydb::StatusIds::StatusCode Status;
        NYql::TIssues Issues;
        TVector<NYdb::TResultSet> ResultSets;
    };

    class TCompileCacheAggregateProbe : public TQueryBase {
    public:
        TCompileCacheAggregateProbe(TString query, NThreading::TPromise<TCompileCacheAggregateResult> promise)
            : TQueryBase(NKikimrServices::KQP_COMPILE_SERVICE, {}, "/Root", true, true)
            , Query(std::move(query))
            , Promise(std::move(promise))
        {}

    private:
        void OnRunQuery() override {
            RunStreamQuery(Query);
        }

        void OnStreamResult(NYdb::TResultSet&& resultSet) override {
            ResultSets.push_back(std::move(resultSet));
        }

        void OnQueryResult() override {
            Finish();
        }

        void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
            Promise.SetValue(TCompileCacheAggregateResult{status, std::move(issues), std::move(ResultSets)});
        }

        TString Query;
        NThreading::TPromise<TCompileCacheAggregateResult> Promise;
        TVector<NYdb::TResultSet> ResultSets;
    };

    TCompileCacheAggregateResult RunCompileCacheWarmupAggregate(TTestActorRuntime& runtime, const TString& predicate) {
        // Use the same internal ScanQuery entry point and system token as TFetchTruncatedCountActor.
        const TString query = TStringBuilder()
            << "SELECT SUM(CASE WHEN IsTruncated = true THEN 1 ELSE 0 END) AS TruncatedCount,"
            << " SUM(CASE WHEN QueryType IS NULL OR QueryType = '' THEN 1 ELSE 0 END) AS EmptyQueryTypeCount"
            << " FROM `/Root/.sys/compile_cache_queries` WHERE AccessCount > 0 AND " << predicate;
        auto promise = NThreading::NewPromise<TCompileCacheAggregateResult>();
        auto future = promise.GetFuture();
        runtime.Register(new TCompileCacheAggregateProbe(query, std::move(promise)));
        return runtime.WaitFuture(future);
    }

    void AssertCompileCacheAggregate(const TCompileCacheAggregateResult& result,
        std::optional<i64> expected = std::nullopt)
    {
        UNIT_ASSERT_VALUES_EQUAL_C(result.Status, Ydb::StatusIds::SUCCESS, result.Issues.ToString());
        ui64 rows = 0;
        for (const auto& resultSet : result.ResultSets) {
            NYdb::TResultSetParser parser(resultSet);
            while (parser.TryNextRow()) {
                ++rows;
                UNIT_ASSERT(parser.ColumnParser("TruncatedCount").GetOptionalInt64() == expected);
                UNIT_ASSERT(parser.ColumnParser("EmptyQueryTypeCount").GetOptionalInt64() == expected);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(rows, 1);
    }


} // namespace
Y_UNIT_TEST_SUITE(KqpSystemView) {

    Y_UNIT_TEST(Join) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetTableClient();

        while (true) {
            auto it = client.StreamExecuteScanQuery(
                "select NodeId from `/Root/.sys/partition_stats` where Path = '/Root/KeyValue' limit 1"
            ).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            if (StreamResultToYson(it) == "[[#]]") {
                ::Sleep(TDuration::Seconds(1));
                Cerr << "waiting..." << Endl;
                Cerr.Flush();
            } else {
                break;
            }
        }

        auto it = client.StreamExecuteScanQuery(R"(
            --!syntax_v1
            select n.Host, ps.Path, ps.RowCount
            from `/Root/.sys/partition_stats` as ps
            join `/Root/.sys/nodes` as n
            on ps.NodeId = n.NodeId
            where ps.Path = '/Root/KeyValue'
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        CompareYson(R"([[["::1"];["/Root/KeyValue"];[2u]]])", StreamResultToYson(it));
    }

    Y_UNIT_TEST(Sessions) {
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.SetAuthToken("root@builtin");  // root@builtin becomes cluster admin
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();
        auto tableClient = kikimr.GetTableClient();
        const size_t sessionsCount = 50;
        std::vector<NYdb::NQuery::TSession> sessionsSet;
        for(ui32 i = 0; i < sessionsCount; i++) {
            sessionsSet.emplace_back(std::move(client.GetSession().GetValueSync().GetSession()));
        }

        Cerr << kikimr.GetTestServer().GetRuntime()->GetNodeId() << Endl;

        ui32 nodeId = kikimr.GetTestServer().GetRuntime()->GetNodeId();

        std::sort(sessionsSet.begin(), sessionsSet.end(), [](const NYdb::NQuery::TSession& a, const NYdb::NQuery::TSession& b){
            return a.GetId() < b.GetId();
        });

        std::vector<TString> stringParts;
        for(ui32 i = 0; i < sessionsCount - 1; i++) {
            stringParts.push_back(Sprintf("[[\"%s\"];[\"IDLE\"];[\"<empty>\"];[%du];[\"\"]];", sessionsSet[i].GetId().data(), nodeId));
        }

        {
            auto result = sessionsSet.front().ExecuteQuery(R"(--!syntax_v1
select 1;)", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        TString otherSessions = JoinSeq("\n", stringParts);

        Cerr << NYdb::CreateSDKBuildInfo() << Endl;

        {
            auto result = sessionsSet.back().ExecuteQuery(R"(--!syntax_v1
select SessionId, State, ApplicationName, NodeId, Query from `/Root/.sys/query_sessions` order by SessionId;)", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                %s
                [["%s"];["EXECUTING"];["<empty>"];[%du];["--!syntax_v1\nselect SessionId, State, ApplicationName, NodeId, Query from `/Root/.sys/query_sessions` order by SessionId;"]]
            ])", otherSessions.data(), sessionsSet.back().GetId().data(), nodeId), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = sessionsSet.back().ExecuteQuery(Sprintf(R"(--!syntax_v1
select SessionId, State, ApplicationName, NodeId, Query from `/Root/.sys/query_sessions` WHERE StartsWith(SessionId, "ydb://session/3?node_id=%d");)", nodeId), NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            CompareYson(Sprintf(R"([
                %s
                [["%s"];["EXECUTING"];["<empty>"];[%du];["--!syntax_v1\nselect SessionId, State, ApplicationName, NodeId, Query from `/Root/.sys/query_sessions` WHERE StartsWith(SessionId, \"ydb://session/3?node_id=%d\");"]]
            ])", otherSessions.data(), sessionsSet.back().GetId().data(), nodeId, nodeId), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = sessionsSet.back().ExecuteQuery(R"(--!syntax_v1
select ClientSdkBuildInfo, Count(SessionId) from `/Root/.sys/query_sessions` group by ClientSdkBuildInfo;)", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                [["%s"];%du]
            ])", NYdb::CreateSDKBuildInfo().data(), (ui32)sessionsSet.size()), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = sessionsSet.back().ExecuteQuery(R"(--!syntax_v1
select ClientPID, Count(SessionId) from `/Root/.sys/query_sessions` group by ClientPID;)", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                [["%d"];%du]
            ])", (int)GetPID(), (ui32)sessionsSet.size()), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = sessionsSet.back().ExecuteQuery(R"(--!syntax_v1
select UserSID, Count(SessionId) from `/Root/.sys/query_sessions` group by UserSID;)", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                [["root@builtin"];%du]
            ])", (ui32)sessionsSet.size()), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = sessionsSet.back().ExecuteQuery(R"(--!syntax_v1
select QueryCount, Count(SessionId) from `/Root/.sys/query_sessions` group by QueryCount order by QueryCount;)", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                [[0u];%du];
                [[1u];1u];
                [[6u];1u]
            ])", (ui32)sessionsSet.size() - 2), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = sessionsSet.back().ExecuteQuery(R"(--!syntax_v1
select Count(SessionId) from `/Root/.sys/query_sessions` where ClientUserAgent LIKE 'grpc%';)", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                [%du]
            ])", (ui32)sessionsSet.size()), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = sessionsSet.back().ExecuteQuery(R"(--!syntax_v1
select Count(SessionId) from `/Root/.sys/query_sessions` where ClientAddress LIKE '%:%';)", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                [%du]
            ])", (ui32)sessionsSet.size()), FormatResultSetYson(result.GetResultSet(0)));
        }

        {

            auto result = sessionsSet.back().ExecuteQuery(Sprintf(R"(--!syntax_v1
$date_format = DateTime::Format("%s");
select SessionId from `/Root/.sys/query_sessions`
where
SessionId LIKE Utf8("%s") and
StartsWith($date_format(SessionStartAt), cast(DateTime::GetYear(CurrentUtcTimestamp()) as utf8)) and
StartsWith($date_format(StateChangeAt), cast(DateTime::GetYear(CurrentUtcTimestamp()) as utf8)) and
StartsWith($date_format(QueryStartAt), cast(DateTime::GetYear(CurrentUtcTimestamp()) as utf8))
order by SessionId;)", "%Y-%m-%d %H:%M:%S %Z", sessionsSet.back().GetId().data()), NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                [["%s"]]
            ])", sessionsSet.back().GetId().data()), FormatResultSetYson(result.GetResultSet(0)));
        }

        {

            auto result = sessionsSet.back().ExecuteQuery(Sprintf(R"(--!syntax_v1
$date_format = DateTime::Format("%s");
select SessionId, QueryStartAt from `/Root/.sys/query_sessions`
where
SessionId LIKE Utf8("%s") and
StartsWith($date_format(SessionStartAt), cast(DateTime::GetYear(CurrentUtcTimestamp()) as utf8)) and
StartsWith($date_format(StateChangeAt), cast(DateTime::GetYear(CurrentUtcTimestamp()) as utf8))
order by SessionId;)", "%Y-%m-%d %H:%M:%S %Z", sessionsSet.front().GetId().data()), NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            CompareYson(Sprintf(R"([
                [["%s"];#]
            ])", sessionsSet.front().GetId().data()), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto result = sessionsSet.back().ExecuteQuery(Sprintf(R"(
                --!syntax_v1
                select SessionId
                from `/Root/.sys/query_sessions`
                where SessionId="%s"
            )", sessionsSet.back().GetId().data()), NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            CompareYson(Sprintf(R"([
                [["%s"]]
            ])", sessionsSet.back().GetId().data()), FormatResultSetYson(result.GetResultSet(0)));
        }

        {
            auto it = tableClient.StreamExecuteScanQuery(Sprintf(R"(
                --!syntax_v1
                select SessionId
                from `/Root/.sys/query_sessions`
                where SessionId="%s"
            )", sessionsSet.back().GetId().data())).GetValueSync();

            CompareYson(Sprintf(R"([
                [["%s"]]
            ])", sessionsSet.back().GetId().data()), StreamResultToYson(it));
        }
    }

    Y_UNIT_TEST(SessionsTraceId) {
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.SetAuthToken("root@builtin");
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();
        auto execSession = client.GetSession().GetValueSync().GetSession();
        auto idleSession = client.GetSession().GetValueSync().GetSession();

        const TString traceId = "test-trace-id-42";

        NYdb::NQuery::TExecuteQuerySettings execSettings;
        execSettings.TraceId(std::string(traceId));

        auto result = execSession.ExecuteQuery(Sprintf(R"(--!syntax_v1
            SELECT SessionId, State, TraceId
            FROM `/Root/.sys/query_sessions`
            WHERE SessionId IN ("%s", "%s");
        )", execSession.GetId().data(), idleSession.GetId().data()),
            NYdb::NQuery::TTxControl::NoTx(), execSettings).GetValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        bool execChecked = false;
        bool idleChecked = false;
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        while (parser.TryNextRow()) {
            auto sessionId = parser.ColumnParser("SessionId").GetOptionalUtf8().value();
            auto state = parser.ColumnParser("State").GetOptionalUtf8().value();
            auto trace = parser.ColumnParser("TraceId").GetOptionalUtf8();

            if (sessionId == execSession.GetId()) {
                UNIT_ASSERT_VALUES_EQUAL(state, "EXECUTING");
                UNIT_ASSERT_C(trace.has_value(), "TraceId must be set for the executing session");
                UNIT_ASSERT_VALUES_EQUAL(*trace, std::string(traceId));
                execChecked = true;
            } else if (sessionId == idleSession.GetId()) {
                UNIT_ASSERT_VALUES_EQUAL(state, "IDLE");
                UNIT_ASSERT_C(!trace.has_value(), "TraceId must be NULL for an IDLE session");
                idleChecked = true;
            }
        }

        UNIT_ASSERT_C(execChecked, "Executing session row not found in query_sessions");
        UNIT_ASSERT_C(idleChecked, "Idle session row not found in query_sessions");
    }

    Y_UNIT_TEST(SessionsTraceIdClearedAfterExecution) {
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.SetAuthToken("root@builtin");
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        const TString traceId = "test-trace-id-clear";

        {
            NYdb::NQuery::TExecuteQuerySettings execSettings;
            execSettings.TraceId(std::string(traceId));

            auto result = session.ExecuteQuery(Sprintf(R"(--!syntax_v1
                SELECT SessionId, State, TraceId
                FROM `/Root/.sys/query_sessions`
                WHERE SessionId = "%s";
            )", session.GetId().data()),
                NYdb::NQuery::TTxControl::NoTx(), execSettings).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            NYdb::TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "Expected a row for the executing session");
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("State").GetOptionalUtf8().value(), "EXECUTING");
            auto trace = parser.ColumnParser("TraceId").GetOptionalUtf8();
            UNIT_ASSERT_C(trace.has_value(), "TraceId must be set for the executing session");
            UNIT_ASSERT_VALUES_EQUAL(*trace, std::string(traceId));
        }

        // After the query completes session becomes IDLE and TraceId must be NULL.
        // Sysview updates may be asynchronous, so retry a bit.
        bool checked = false;
        for (ui32 attempt = 0; attempt < 50; ++attempt) {
            auto checkSession = client.GetSession().GetValueSync().GetSession();
            auto result = checkSession.ExecuteQuery(Sprintf(R"(--!syntax_v1
                SELECT State, TraceId
                FROM `/Root/.sys/query_sessions`
                WHERE SessionId = "%s";
            )", session.GetId().data()),
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            NYdb::TResultSetParser parser(result.GetResultSet(0));
            if (!parser.TryNextRow()) {
                ::Sleep(TDuration::MilliSeconds(100));
                continue;
            }

            auto state = parser.ColumnParser("State").GetOptionalUtf8();
            auto trace = parser.ColumnParser("TraceId").GetOptionalUtf8();
            if (state && *state == "IDLE") {
                UNIT_ASSERT_C(!trace.has_value(), "TraceId must be NULL for an IDLE session");
                checked = true;
                break;
            }

            ::Sleep(TDuration::MilliSeconds(100));
        }

        UNIT_ASSERT_C(checked, "Timeout waiting for IDLE state in query_sessions");
    }

    Y_UNIT_TEST(SessionsTraceIdOverwriteSameSession) {
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.SetAuthToken("root@builtin");
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        auto runAndCheck = [&](const TString& traceId) {
            NYdb::NQuery::TExecuteQuerySettings execSettings;
            execSettings.TraceId(std::string(traceId));

            auto result = session.ExecuteQuery(Sprintf(R"(--!syntax_v1
                SELECT State, TraceId
                FROM `/Root/.sys/query_sessions`
                WHERE SessionId = "%s";
            )", session.GetId().data()),
                NYdb::NQuery::TTxControl::NoTx(), execSettings).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            NYdb::TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT_C(parser.TryNextRow(), "Expected a row for the executing session");
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("State").GetOptionalUtf8().value(), "EXECUTING");
            auto trace = parser.ColumnParser("TraceId").GetOptionalUtf8();
            UNIT_ASSERT_C(trace.has_value(), "TraceId must be set for the executing session");
            UNIT_ASSERT_VALUES_EQUAL(*trace, std::string(traceId));
        };

        runAndCheck("test-trace-id-1");
        runAndCheck("test-trace-id-2");
    }

    Y_UNIT_TEST(PartitionStatsSimple) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetTableClient();

        const auto describeResult = kikimr.GetTestClient().Describe(
            kikimr.GetTestServer().GetRuntime(), "/Root/TwoShard");
        const auto startPathId = describeResult.GetPathId();

        auto it = client.StreamExecuteScanQuery(R"(
            SELECT OwnerId, PartIdx, Path, PathId
            FROM `/Root/.sys/partition_stats`
            ORDER BY PathId, PartIdx;
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        TStringBuilder expectedYson;
        expectedYson << "[" << Endl;

        for (size_t i = 0; i < 2; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/TwoShard"];[%luu]
            ];)", i, startPathId)  << Endl;
        }

        for (size_t i = 0; i < 8; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/EightShard"];[%luu]
            ];)", i, startPathId + 1)  << Endl;
        }

        for (size_t i = 0; i < 3; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/Logs"];[%luu]
            ];)", i, startPathId + 2)  << Endl;
        }

        for (size_t i = 0; i < 10; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/BatchUpload"];[%luu]
            ];)", i, startPathId + 3)  << Endl;
        }

        expectedYson << Sprintf(R"(
            [[72057594046644480u];[0u];["/Root/KeyValue"];[%luu]];
            [[72057594046644480u];[0u];["/Root/KeyValue2"];[%luu]];
            [[72057594046644480u];[0u];["/Root/KeyValueLargePartition"];[%luu]];
            [[72057594046644480u];[0u];["/Root/Test"];[%luu]];
        )", startPathId + 4, startPathId + 5, startPathId + 6, startPathId + 7)  << Endl;

        for (size_t i = 0; i < 2; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/Join1"];[%luu]
            ];)", i, startPathId + 8)  << Endl;
        }

        for (size_t i = 0; i < 2; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/Join2"];[%luu]
            ];)", i, startPathId + 9)  << Endl;
        }

        for (size_t i = 0; i < 3; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/ReorderKey"];[%luu]
            ];)", i, startPathId + 10)  << Endl;
        }

        for (size_t i = 0; i < 5; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/ReorderOptionalKey"];[%luu]
            ];)", i, startPathId + 11)  << Endl;
        }

        expectedYson << "]";

        CompareYson(expectedYson, StreamResultToYson(it));
    }

    Y_UNIT_TEST(PartitionStatsRanges) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetTableClient();
        const auto describeResult = kikimr.GetTestClient().Describe(
            kikimr.GetTestServer().GetRuntime(), "Root/BatchUpload");
        const auto tablePathId = describeResult.GetPathId();

        auto it = client.StreamExecuteScanQuery(Sprintf(R"(
            SELECT OwnerId, PartIdx, Path, PathId
            FROM `/Root/.sys/partition_stats`
            WHERE
            OwnerId = 72057594046644480ul
            AND PathId = %luu
            AND (PartIdx BETWEEN 0 AND 2 OR PartIdx BETWEEN 6 AND 9)
            ORDER BY PathId, PartIdx;
        )", tablePathId)).GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        TStringBuilder expectedYson;
        expectedYson << "[" << Endl;
        for (size_t i : {0, 1, 2, 6, 7, 8, 9}) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/BatchUpload"];[%luu]
            ];)", i, tablePathId)  << Endl;
        }
        expectedYson << "]";

        CompareYson(expectedYson, StreamResultToYson(it));
    }

    Y_UNIT_TEST(PartitionStatsParametricRanges) {
        TKikimrRunner kikimr;
        const auto describeResult = kikimr.GetTestClient().Describe(
            kikimr.GetTestServer().GetRuntime(), "Root/BatchUpload");
        const auto tablePathId = describeResult.GetPathId();

        auto client = kikimr.GetTableClient();

        auto paramsBuilder = client.GetParamsBuilder();
        auto params = paramsBuilder
            .AddParam("$l1").Int32(0).Build()
            .AddParam("$r1").Int32(2).Build()
            .AddParam("$l2").Int32(6).Build()
            .AddParam("$r2").Int32(9).Build().Build();

        auto it = client.StreamExecuteScanQuery(Sprintf(R"(
            DECLARE $l1 AS Int32;
            DECLARE $r1 AS Int32;

            DECLARE $l2 AS Int32;
            DECLARE $r2 AS Int32;

            SELECT OwnerId, PartIdx, Path, PathId
            FROM `/Root/.sys/partition_stats`
            WHERE
            OwnerId = 72057594046644480ul
            AND PathId = %luu
            AND (PartIdx BETWEEN $l1 AND $r1 OR PartIdx BETWEEN $l2 AND $r2)
            ORDER BY PathId, PartIdx;
        )", tablePathId), params).GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        TStringBuilder expectedYson;
        expectedYson << "[" << Endl;
        for (size_t i : {0, 1, 2, 6, 7, 8, 9}) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];["/Root/BatchUpload"];[%luu]
            ];)", i, tablePathId)  << Endl;
        }
        expectedYson << "]";

        CompareYson(expectedYson, StreamResultToYson(it));
    }

    Y_UNIT_TEST(PartitionStatsRange1) {
        TKikimrRunner kikimr;
        const auto describeResult = kikimr.GetTestClient().Describe(
            kikimr.GetTestServer().GetRuntime(), "Root/BatchUpload");
        const auto startPathId = describeResult.GetPathId();

        auto client = kikimr.GetTableClient();

        TString query = Sprintf(R"(
            SELECT OwnerId, PathId, PartIdx, Path
            FROM `/Root/.sys/partition_stats`
            WHERE OwnerId = 72057594046644480ul AND PathId > %luu AND PathId <= %luu
            ORDER BY PathId, PartIdx;
        )", startPathId, startPathId + 5);


        TString expectedYson = Sprintf(R"([
            [[72057594046644480u];[%luu];[0u];["/Root/KeyValue"]];
            [[72057594046644480u];[%luu];[0u];["/Root/KeyValue2"]];
            [[72057594046644480u];[%luu];[0u];["/Root/KeyValueLargePartition"]];
            [[72057594046644480u];[%luu];[0u];["/Root/Test"]];
            [[72057594046644480u];[%luu];[0u];["/Root/Join1"]];
            [[72057594046644480u];[%luu];[1u];["/Root/Join1"]]
        ])", startPathId + 1, startPathId + 2, startPathId + 3, startPathId + 4, startPathId + 5, startPathId + 5);

        auto it = client.StreamExecuteScanQuery(query).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        CompareYson(expectedYson, StreamResultToYson(it));
    }

    Y_UNIT_TEST(PartitionStatsRange2) {
        TKikimrRunner kikimr;
        const auto describeResult = kikimr.GetTestClient().Describe(
            kikimr.GetTestServer().GetRuntime(), "Root/KeyValue");
        const auto startPathId = describeResult.GetPathId();

        auto client = kikimr.GetTableClient();
        TString query = Sprintf(R"(
            SELECT OwnerId, PathId, PartIdx, Path
            FROM `/Root/.sys/partition_stats`
            WHERE OwnerId = 72057594046644480ul AND PathId >= %luu AND PathId < %luu
            ORDER BY PathId, PartIdx;
        )", startPathId, startPathId + 3);

        TString expectedYson = Sprintf(R"([
            [[72057594046644480u];[%luu];[0u];["/Root/KeyValue"]];
            [[72057594046644480u];[%luu];[0u];["/Root/KeyValue2"]];
            [[72057594046644480u];[%luu];[0u];["/Root/KeyValueLargePartition"]]
        ])", startPathId, startPathId + 1,  startPathId + 2);

        auto it = client.StreamExecuteScanQuery(query).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        CompareYson(expectedYson, StreamResultToYson(it));
    }

    Y_UNIT_TEST(PartitionStatsRange3) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetTableClient();
        const auto describeResult = kikimr.GetTestClient().Describe(
            kikimr.GetTestServer().GetRuntime(), "Root/BatchUpload");
        const auto tablePathId = describeResult.GetPathId();

        auto it = client.StreamExecuteScanQuery(Sprintf(R"(
            SELECT OwnerId, PathId, PartIdx, Path
            FROM `/Root/.sys/partition_stats`
            WHERE OwnerId = 72057594046644480ul AND PathId = %luu AND PartIdx > 1u AND PartIdx < 7u
            ORDER BY PathId, PartIdx;
        )", tablePathId)).GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        TStringBuilder expectedYson;
        expectedYson << "[" << Endl;
        for (size_t i = 2; i < 7; ++i) {
            expectedYson << Sprintf(R"([
                [72057594046644480u];[%luu];[%luu];["/Root/BatchUpload"]
            ];)", tablePathId, i)  << Endl;
        }
        expectedYson << "]";

        CompareYson(expectedYson, StreamResultToYson(it));
    }

    Y_UNIT_TEST(NodesSimple) {
        TKikimrRunner kikimr("", KikimrDefaultUtDomainRoot, 3);
        auto client = kikimr.GetTableClient();

        ui32 offset = kikimr.GetTestServer().GetRuntime()->GetNodeId(0);

        auto it = client.StreamExecuteScanQuery(R"(
            SELECT NodeId, Host
            FROM `/Root/.sys/nodes`;
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        auto expected = Sprintf(R"([
            [[%du];["::1"]];
            [[%du];["::1"]];
            [[%du];["::1"]]
        ])", offset, offset + 1, offset + 2);

        CompareYson(expected, StreamResultToYson(it));
    }

    Y_UNIT_TEST(NodesRange1) {
        TKikimrRunner kikimr("", KikimrDefaultUtDomainRoot, 5);
        auto client = kikimr.GetTableClient();

        ui32 offset = kikimr.GetTestServer().GetRuntime()->GetNodeId(0);

        auto query = Sprintf(R"(
            SELECT NodeId, Host
            FROM `/Root/.sys/nodes`
            WHERE NodeId >= %du AND NodeId <= %du
        )", offset + 1, offset + 3);

        auto it = client.StreamExecuteScanQuery(query).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        auto expected = Sprintf(R"([
            [[%du];["::1"]];
            [[%du];["::1"]];
            [[%du];["::1"]]
        ])", offset + 1, offset + 2, offset + 3);

        CompareYson(expected, StreamResultToYson(it));
    }

    Y_UNIT_TEST(NodesRange2) {
        TKikimrRunner kikimr("", KikimrDefaultUtDomainRoot, 5);
        auto client = kikimr.GetTableClient();

        ui32 offset = kikimr.GetTestServer().GetRuntime()->GetNodeId(0);

        auto query = Sprintf(R"(
            SELECT NodeId, Host
            FROM `/Root/.sys/nodes`
            WHERE NodeId > %du AND NodeId < %du
        )", offset + 1, offset + 3);

        auto it = client.StreamExecuteScanQuery(query).GetValueSync();
        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

        auto expected = Sprintf(R"([
            [[%du];["::1"]];
        ])", offset + 2);

        CompareYson(expected, StreamResultToYson(it));
    }

    Y_UNIT_TEST(NodesOrderByDesc) {
        // Test to reproduce issue #12585: ORDER BY DESC doesn't work for sys views
        // The sys view actors ignore the direction flag and don't guarantee order
        TKikimrRunner kikimr("", KikimrDefaultUtDomainRoot, 5);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        ui32 offset = kikimr.GetTestServer().GetRuntime()->GetNodeId(0);

        auto result = session.ExecuteQuery(R"(--!syntax_v1
            SELECT NodeId, Host
            FROM `/Root/.sys/nodes`
            ORDER BY NodeId DESC
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        // Collect all results
        TVector<ui32> nodeIds;
        auto resultSet = result.GetResultSet(0);
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto nodeId = parser.ColumnParser("NodeId").GetOptionalUint32().value();
            nodeIds.push_back(nodeId);
        }

        // Verify we got all 5 nodes
        UNIT_ASSERT_VALUES_EQUAL(nodeIds.size(), 5);

        // Verify results are in descending order (this should fail if the bug exists)
        // According to issue #12585, sys view actors ignore the direction flag
        // and don't guarantee order, so this assertion should fail
        for (size_t i = 1; i < nodeIds.size(); ++i) {
            UNIT_ASSERT_C(nodeIds[i - 1] >= nodeIds[i],
                TStringBuilder() << "Results not in descending order: "
                << "nodeIds[" << (i - 1) << "] = " << nodeIds[i - 1]
                << " < nodeIds[" << i << "] = " << nodeIds[i]
                << ". ORDER BY DESC is being ignored by sys view actors.");
        }

        // Verify exact expected order: offset+4, offset+3, offset+2, offset+1, offset
        UNIT_ASSERT_VALUES_EQUAL(nodeIds[0], offset + 4);
        UNIT_ASSERT_VALUES_EQUAL(nodeIds[1], offset + 3);
        UNIT_ASSERT_VALUES_EQUAL(nodeIds[2], offset + 2);
        UNIT_ASSERT_VALUES_EQUAL(nodeIds[3], offset + 1);
        UNIT_ASSERT_VALUES_EQUAL(nodeIds[4], offset);
    }

    Y_UNIT_TEST(PartitionStatsOrderByDesc) {
        // Test ORDER BY DESC for partition_stats sys view
        // Primary key: OwnerId, PathId, PartIdx, FollowerId
        TKikimrRunner kikimr;
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        auto result = session.ExecuteQuery(R"(--!syntax_v1
            SELECT OwnerId, PathId, PartIdx, FollowerId, Path
            FROM `/Root/.sys/partition_stats`
            ORDER BY OwnerId DESC, PathId DESC, PartIdx DESC, FollowerId DESC
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        // Collect all results
        struct TPartitionKey {
            ui64 OwnerId;
            ui64 PathId;
            ui64 PartIdx;
            ui32 FollowerId;
        };
        TVector<TPartitionKey> partitionKeys;
        auto resultSet = result.GetResultSet(0);
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto ownerId = parser.ColumnParser("OwnerId").GetOptionalUint64().value();
            auto pathId = parser.ColumnParser("PathId").GetOptionalUint64().value();
            auto partIdx = parser.ColumnParser("PartIdx").GetOptionalUint64().value();
            auto followerId = parser.ColumnParser("FollowerId").GetOptionalUint32().value();
            partitionKeys.push_back({ownerId, pathId, partIdx, followerId});
        }

        // Verify we got some results
        UNIT_ASSERT_C(partitionKeys.size() > 0, "Expected at least one partition");

        // Verify results are in descending order by OwnerId, PathId, PartIdx, FollowerId
        for (size_t i = 1; i < partitionKeys.size(); ++i) {
            const auto& prev = partitionKeys[i - 1];
            const auto& curr = partitionKeys[i];

            auto prevKey = std::tie(prev.OwnerId, prev.PathId, prev.PartIdx, prev.FollowerId);
            auto currKey = std::tie(curr.OwnerId, curr.PathId, curr.PartIdx, curr.FollowerId);

            UNIT_ASSERT_C(prevKey >= currKey,
                TStringBuilder() << "Results not in descending order: "
                << "partitionKeys[" << (i - 1) << "] = (" << prev.OwnerId << ", " << prev.PathId << ", " << prev.PartIdx << ", " << prev.FollowerId << ")"
                << " < partitionKeys[" << i << "] = (" << curr.OwnerId << ", " << curr.PathId << ", " << curr.PartIdx << ", " << curr.FollowerId << ")"
                << ". ORDER BY DESC is being ignored by sys view actors.");
        }
    }

    Y_UNIT_TEST(QuerySessionsOrderByDesc) {
        // Test ORDER BY DESC for query_sessions sys view
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.SetAuthToken("root@builtin");
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        // Create some sessions to have data
        const size_t sessionsCount = 5;
        std::vector<NYdb::NQuery::TSession> sessionsSet;
        for(ui32 i = 0; i < sessionsCount; i++) {
            sessionsSet.emplace_back(std::move(client.GetSession().GetValueSync().GetSession()));
        }

        // Wait a bit for sessions to be registered
        ::Sleep(TDuration::MilliSeconds(100));

        auto result = session.ExecuteQuery(R"(--!syntax_v1
            SELECT SessionId, State, NodeId
            FROM `/Root/.sys/query_sessions`
            ORDER BY SessionId DESC
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        // Collect all results
        TVector<std::string> sessionIds;
        auto resultSet = result.GetResultSet(0);
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto sessionId = parser.ColumnParser("SessionId").GetOptionalUtf8().value();
            sessionIds.push_back(sessionId);
        }

        // Verify we got some results
        UNIT_ASSERT_C(sessionIds.size() > 0, "Expected at least one session");

        // Verify results are in descending order (lexicographically)
        for (size_t i = 1; i < sessionIds.size(); ++i) {
            UNIT_ASSERT_C(sessionIds[i - 1] >= sessionIds[i],
                TStringBuilder() << "Results not in descending order: "
                << "sessionIds[" << (i - 1) << "] = \"" << sessionIds[i - 1] << "\""
                << " < sessionIds[" << i << "] = \"" << sessionIds[i] << "\""
                << ". ORDER BY DESC is being ignored by sys view actors.");
        }
    }

    Y_UNIT_TEST_TWIN(CompileCacheQueriesOrderByDesc, CompileCacheV2) {
        // Test ORDER BY DESC for compile_cache_queries sys view
        // Primary key: NodeId, QueryId
        auto serverSettings = TKikimrSettings().SetKqpSettings({ NKikimrKqp::TKqpSetting() });
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);
        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableCompileCacheView(true);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        // Execute some queries to populate compile cache
        auto tableClient = kikimr.GetTableClient();
        for (ui32 i = 0; i < 3; ++i) {
            auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
            auto paramsBuilder = TParamsBuilder();
            paramsBuilder.AddParam("$k").Uint64(i).Build();
            auto executedResult = tableSession.ExecuteDataQuery(
                R"(DECLARE $k AS Uint64;
                SELECT COUNT(*) FROM `/Root/EightShard` WHERE Key = $k;)",
                TTxControl::BeginTx().CommitTx(),
                paramsBuilder.Build()
            ).GetValueSync();
            UNIT_ASSERT_C(executedResult.IsSuccess(), executedResult.GetIssues().ToString());
        }

        // Wait a bit for compile cache to be updated
        ::Sleep(TDuration::MilliSeconds(100));

        auto result = session.ExecuteQuery(R"(--!syntax_v1
            SELECT NodeId, QueryId, Query, CompilationDurationMs
            FROM `/Root/.sys/compile_cache_queries`
            ORDER BY NodeId DESC, QueryId DESC
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        // Collect all results
        struct TCompileCacheKey {
            ui32 NodeId;
            std::string QueryId;
        };
        TVector<TCompileCacheKey> compileCacheKeys;
        auto resultSet = result.GetResultSet(0);
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto nodeId = parser.ColumnParser("NodeId").GetOptionalUint32().value();
            auto queryId = parser.ColumnParser("QueryId").GetOptionalUtf8().value();
            compileCacheKeys.push_back({nodeId, queryId});
        }

        // Verify we got some results
        if (compileCacheKeys.size() > 0) {
            // Verify results are in descending order by NodeId, then QueryId
            for (size_t i = 1; i < compileCacheKeys.size(); ++i) {
                const auto& prev = compileCacheKeys[i - 1];
                const auto& curr = compileCacheKeys[i];

                auto prevKey = std::tie(prev.NodeId, prev.QueryId);
                auto currKey = std::tie(curr.NodeId, curr.QueryId);

                UNIT_ASSERT_C(prevKey >= currKey,
                    TStringBuilder() << "Results not in descending order: "
                    << "compileCacheKeys[" << (i - 1) << "] = (" << prev.NodeId << ", \"" << prev.QueryId << "\")"
                    << " < compileCacheKeys[" << i << "] = (" << curr.NodeId << ", \"" << curr.QueryId << "\")"
                    << ". ORDER BY DESC is being ignored by sys view actors.");
            }
        }
    }

    // Warmup selects queries by AccessCount, so both versions must count client queries the same way.
    Y_UNIT_TEST_TWIN(CompileCacheAccessCount, CompileCacheV2) {
        auto serverSettings = TKikimrSettings().SetKqpSettings({ NKikimrKqp::TKqpSetting() });
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);
        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableCompileCacheView(true);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        const std::string query = R"(--!syntax_v1
            SELECT COUNT(*) FROM `/Root/EightShard` WHERE Key = 101;
        )";
        // The first run compiles, the next two are served from the cache.
        for (ui32 i = 0; i < 3; ++i) {
            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto result = session.ExecuteQuery(R"(--!syntax_v1
            SELECT Query, AccessCount FROM `/Root/.sys/compile_cache_queries`
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        TVector<ui64> accessCounts;
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        while (parser.TryNextRow()) {
            if (parser.ColumnParser("Query").GetOptionalUtf8().value_or("") == query) {
                accessCounts.push_back(parser.ColumnParser("AccessCount").GetOptionalUint64().value_or(0));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(accessCounts, TVector<ui64>{3});
    }

    Y_UNIT_TEST(CompileCacheUnknownColumnReturnsNull) {
        TKikimrRunner kikimr(TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto& appData = runtime.GetAppData();
        appData.FeatureFlags.SetEnableCompileCacheView(false);
        const auto rows = runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesResponse>([](auto& ev) {
            ev->Get()->Record.ClearCacheCacheQueries();
            auto* entry = ev->Get()->Record.AddCacheCacheQueries();
            entry->SetDatabase("/Root");
            entry->SetQuery("probe");
        });

        // A newer planner sends an unknown tag before a column this scan already understands.
        const NScheme::TTypeInfo utf8(NScheme::NTypeIds::Utf8);
        TVector<NMiniKQL::TKqpComputeColumn> columns = {
            {1000, utf8, {}},
            {NSysView::Schema::CompileCacheQueries::Query::ColumnId, utf8, {}},
        };
        const auto owner = runtime.AllocateEdgeActor();
        const TTableId table(appData.DomainsInfo->GetDomain()->SchemeRoot, 1, "compile_cache_queries");
        auto scan = appData.SystemViewScanFactory->Create(owner, 0, "/Root", {}, table,
            "/Root/.sys/compile_cache_queries", TTableRange({}, true, {}, false), columns, nullptr, false);
        UNIT_ASSERT(scan);
        const auto scanner = runtime.Register(scan.Release());
        runtime.SendAsync(new IEventHandle(scanner, owner, new TEvKqpCompute::TEvScanDataAck(1024)));
        auto data = runtime.GrabEdgeEvent<TEvKqpCompute::TEvScanData>(owner, TDuration::Seconds(10));
        UNIT_ASSERT(data);
        UNIT_ASSERT_VALUES_EQUAL(data->Get()->Rows.size(), 1);
        const auto& row = data->Get()->Rows.front();
        UNIT_ASSERT_VALUES_EQUAL(row.size(), 2);
        UNIT_ASSERT(row[0].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(row[1].AsBuf(), "probe");
    }

    // Kind reaches the scan for both cache versions. Without the new RBO every entry is a plan.
    Y_UNIT_TEST_TWIN(CompileCacheKind, CompileCacheV2) {
        auto serverSettings = TKikimrSettings().SetKqpSettings({ NKikimrKqp::TKqpSetting() });
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);
        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableCompileCacheView(true);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        const std::string query = R"(--!syntax_v1
            SELECT COUNT(*) FROM `/Root/EightShard` WHERE Key = 101;
        )";
        {
            auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto result = session.ExecuteQuery(R"(--!syntax_v1
            SELECT Query, Kind FROM `/Root/.sys/compile_cache_queries`
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        ui32 rows = 0;
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        while (parser.TryNextRow()) {
            if (parser.ColumnParser("Query").GetOptionalUtf8().value_or("") == query) {
                ++rows;
                UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Kind").GetOptionalUtf8().value_or(""), "PLAN");
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(rows, 1);
    }

    Y_UNIT_TEST(TopQueriesOrderByDesc) {
        // Test ORDER BY DESC for top_queries sys views
        TKikimrRunner kikimr("", KikimrDefaultUtDomainRoot, 3);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        // Execute some queries to populate stats
        auto tableClient = kikimr.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
        {
            auto result = tableSession.ExecuteDataQuery(Q_(R"(
                SELECT * FROM `/Root/TwoShard`
            )"), TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
        {
            auto result = tableSession.ExecuteDataQuery(Q_(R"(
                SELECT * FROM `/Root/EightShard`
            )"), TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        // Wait a bit for stats to be collected
        ::Sleep(TDuration::MilliSeconds(500));

        // Test top_queries_by_read_bytes_one_minute
        auto result = session.ExecuteQuery(R"(--!syntax_v1
            SELECT IntervalEnd, Rank, ReadBytes
            FROM `/Root/.sys/top_queries_by_read_bytes_one_minute`
            ORDER BY IntervalEnd DESC, Rank DESC
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        // Collect all results
        TVector<std::pair<TInstant, ui32>> intervalEndRank;
        auto resultSet = result.GetResultSet(0);
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto intervalEnd = parser.ColumnParser("IntervalEnd").GetOptionalTimestamp().value();
            auto rank = parser.ColumnParser("Rank").GetOptionalUint32().value();
            intervalEndRank.push_back({intervalEnd, rank});
        }

        // Verify we got some results (may be empty if no stats collected yet)
        if (intervalEndRank.size() > 0) {
            // Verify results are in descending order by IntervalEnd, then Rank
            for (size_t i = 1; i < intervalEndRank.size(); ++i) {
                const auto& prev = intervalEndRank[i - 1];
                const auto& curr = intervalEndRank[i];

                auto prevKey = std::tie(prev.first, prev.second);
                auto currKey = std::tie(curr.first, curr.second);

                UNIT_ASSERT_C(prevKey >= currKey,
                    TStringBuilder() << "Results not in descending order: "
                    << "intervalEndRank[" << (i - 1) << "] = (" << prev.first.ToString() << ", " << prev.second << ")"
                    << " < intervalEndRank[" << i << "] = (" << curr.first.ToString() << ", " << curr.second << ")"
                    << ". ORDER BY DESC is being ignored by sys view actors.");
            }
        }
    }

    Y_UNIT_TEST(QueryStatsSimple) {
        auto checkTable = [&] (const TStringBuf tableName) {
            TKikimrRunner kikimr("", KikimrDefaultUtDomainRoot, 3);

            auto client = kikimr.GetTableClient();
            auto session = client.CreateSession().GetValueSync().GetSession();
            {
                auto result = session.ExecuteDataQuery("SELECT 1;",
                    TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            }
            {
                auto result = session.ExecuteDataQuery(Q_(R"(
                    SELECT * FROM `/Root/TwoShard`
                )"), TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            }
            {
                auto result = session.ExecuteDataQuery(Q_(R"(
                    SELECT * FROM `/Root/EightShard`
                )"), TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);
            }

            TStringStream request;
            request << "SELECT ReadBytes FROM " << tableName << " ORDER BY ReadBytes";

            auto it = client.StreamExecuteScanQuery(request.Str()).GetValueSync();

            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

            TSet<ui64> readBytesSet;
            for (;;) {
                auto streamPart = it.ReadNext().GetValueSync();
                if (!streamPart.IsSuccess()) {
                    UNIT_ASSERT_C(streamPart.EOS(), streamPart.GetIssues().ToString());
                    break;
                }

                if (streamPart.HasResultSet()) {
                    auto resultSet = streamPart.ExtractResultSet();

                    NYdb::TResultSetParser parser(resultSet);
                    while (parser.TryNextRow()) {
                        auto value = parser.ColumnParser("ReadBytes").GetOptionalUint64();
                        UNIT_ASSERT(value);
                        readBytesSet.emplace(*value);
                    }
                }
            }

            UNIT_ASSERT(readBytesSet.contains(0)); // Pure
            UNIT_ASSERT(readBytesSet.contains(79)); // TwoShard
            UNIT_ASSERT(readBytesSet.contains(432)); // EightShard
        };

        checkTable("`/Root/.sys/top_queries_by_read_bytes_one_minute`");
        checkTable("`/Root/.sys/top_queries_by_read_bytes_one_hour`");
        checkTable("`/Root/.sys/top_queries_by_duration_one_minute`");
        checkTable("`/Root/.sys/top_queries_by_duration_one_hour`");
        checkTable("`/Root/.sys/top_queries_by_cpu_time_one_minute`");
        checkTable("`/Root/.sys/top_queries_by_cpu_time_one_hour`");
    }

    Y_UNIT_TEST(TopQueriesTraceId) {
        TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.SetAuthToken("root@builtin");
        TKikimrRunner kikimr(settings);

        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        const TString traceId = "top-queries-trace-id-42";
        const TString marker = "top_queries_trace_marker";

        {
            NYdb::NQuery::TExecuteQuerySettings execSettings;
            execSettings.TraceId(std::string(traceId));

            auto result = session.ExecuteQuery(Sprintf(R"(--!syntax_v1
                SELECT 1 AS %s;
            )", marker.c_str()),
                NYdb::NQuery::TTxControl::NoTx(), execSettings).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        // Query stats collection is asynchronous; retry until the marker query
        // shows up in the top_queries view with the trace id we supplied.
        bool checked = false;
        for (ui32 attempt = 0; attempt < 50 && !checked; ++attempt) {
            auto readSession = client.GetSession().GetValueSync().GetSession();
            auto result = readSession.ExecuteQuery(Sprintf(R"(--!syntax_v1
                SELECT QueryText, TraceId
                FROM `/Root/.sys/top_queries_by_cpu_time_one_minute`
                WHERE QueryText LIKE "%%%s%%";
            )", marker.c_str()),
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync();

            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            NYdb::TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                auto trace = parser.ColumnParser("TraceId").GetOptionalUtf8();
                if (trace.has_value() && *trace == std::string(traceId)) {
                    checked = true;
                    break;
                }
            }

            if (!checked) {
                ::Sleep(TDuration::MilliSeconds(200));
            }
        }

        UNIT_ASSERT_C(checked, "Query with the supplied trace id not found in top_queries_by_cpu_time_one_minute");
    }

    Y_UNIT_TEST(QueryStatsScan) {
        auto checkTable = [&] (const TStringBuf tableName) {
            auto kikimr = DefaultKikimrRunner();
            auto client = kikimr.GetTableClient();

            {
                auto it = kikimr.GetTableClient().StreamExecuteScanQuery(R"(
                    SELECT COUNT(*) FROM `/Root/EightShard`
                )").GetValueSync();

                UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
                CompareYson(R"([[24u]])", StreamResultToYson(it));
            }

            TStringStream request;
            request << "SELECT ReadBytes FROM " << tableName << " ORDER BY ReadBytes";

            auto it = client.StreamExecuteScanQuery(request.Str()).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());

            TSet<ui64> readBytesSet;
            for (;;) {
                auto streamPart = it.ReadNext().GetValueSync();
                if (!streamPart.IsSuccess()) {
                    UNIT_ASSERT_C(streamPart.EOS(), streamPart.GetIssues().ToString());
                    break;
                }

                if (streamPart.HasResultSet()) {
                    auto resultSet = streamPart.ExtractResultSet();

                    NYdb::TResultSetParser parser(resultSet);
                    while (parser.TryNextRow()) {
                        auto value = parser.ColumnParser("ReadBytes").GetOptionalUint64();
                        UNIT_ASSERT(value);
                        readBytesSet.emplace(*value);
                    }
                }
            }

            UNIT_ASSERT(readBytesSet.contains(192)); // EightShard
        };

        checkTable("`/Root/.sys/top_queries_by_read_bytes_one_minute`");
    }

    Y_UNIT_TEST(FailNavigate) {
        TKikimrRunner kikimr;
        auto client = kikimr.GetTableClient(NYdb::NTable::TClientSettings().AuthToken("user0@builtin"));

        auto it = client.StreamExecuteScanQuery(R"(
            SELECT PathId FROM `/Root/.sys/partition_stats`;
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto streamPart = it.ReadNext().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(streamPart.GetStatus(), EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(FailResolve) {
        TKikimrRunner kikimr;
        {
            TPermissions permissions("user0@builtin",
                {"ydb.deprecated.describe_schema"}
            );
            auto schemeClient = kikimr.GetSchemeClient();
            auto result = schemeClient.ModifyPermissions("/Root",
                TModifyPermissionsSettings().AddGrantPermissions(permissions)
            ).ExtractValueSync();
            AssertSuccessResult(result);
        }

        auto driverConfig = TDriverConfig()
            .SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root")
            .SetAuthToken("user0@builtin");
        auto driver = TDriver(driverConfig);

        TTableClient client(driver);
        auto it = client.StreamExecuteScanQuery(R"(
            SELECT PathId FROM `/Root/.sys/partition_stats`;
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto streamPart = it.ReadNext().GetValueSync();
        // TODO: Should be UNAUTHORIZED
        UNIT_ASSERT_VALUES_EQUAL(streamPart.GetStatus(), EStatus::ABORTED);
        driver.Stop(true);
    }

    Y_UNIT_TEST(ReadSuccess) {
        TKikimrRunner kikimr;
        {
            TPermissions permissions("user0@builtin",
                {"ydb.deprecated.describe_schema", "ydb.deprecated.select_row"}
            );
            auto schemeClient = kikimr.GetSchemeClient();
            auto result = schemeClient.ModifyPermissions("/Root",
                TModifyPermissionsSettings().AddGrantPermissions(permissions)
            ).ExtractValueSync();
            AssertSuccessResult(result);
        }

        auto driverConfig = TDriverConfig()
            .SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root")
            .SetAuthToken("user0@builtin");
        auto driver = TDriver(driverConfig);

        TTableClient client(driver);
        auto it = client.StreamExecuteScanQuery(R"(
            SELECT PathId FROM `/Root/.sys/partition_stats`;
        )").GetValueSync();

        UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
        auto streamPart = it.ReadNext().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(streamPart.GetStatus(), EStatus::SUCCESS);
        driver.Stop(true);
    }

    Y_UNIT_TEST(PartitionStatsFollower) {
        auto settings = TKikimrSettings()
            .SetEnableForceFollowers(true)
            .SetWithSampleTables(false);

        TKikimrRunner kikimr(settings);

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.SetLogPriority(NKikimrServices::TX_DATASHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::FLAT_TX_SCHEMESHARD, NLog::PRI_TRACE);
        runtime.SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NLog::PRI_TRACE);

        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();

        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            --!syntax_v1
            CREATE TABLE Followers (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                READ_REPLICAS_SETTINGS = "ANY_AZ:3"
            );
        )").GetValueSync());

        const auto describeResult = kikimr.GetTestClient().Describe(&runtime, "/Root/Followers");
        const auto tablePathId = describeResult.GetPathId();

        Cerr << "... UPSERT" << Endl;
        AssertSuccessResult(session.ExecuteDataQuery(R"(
            --!syntax_v1
            UPSERT INTO Followers (Key, Value) VALUES
                (1u, "One"),
                (11u, "Two"),
                (21u, "Three"),
                (31u, "Four");
        )", TTxControl::BeginTx().CommitTx()).GetValueSync());

        Cerr << "... SELECT from leader" << Endl;
        {
            auto result = session.ExecuteDataQuery(R"(
                --!syntax_v1
                SELECT * FROM Followers WHERE Key = 11;
            )", TTxControl::BeginTx().CommitTx()).GetValueSync();
            AssertSuccessResult(result);

            TString actual = FormatResultSetYson(result.GetResultSet(0));
            CompareYson(R"([
                [[11u];["Two"]]
            ])", actual);
        }

        // from master - should read
        CheckTableReads(session, "/Root/Followers", false, true);
        // from followers - should NOT read yet
        CheckTableReads(session, "/Root/Followers", true, false);

        Cerr << "... SELECT from follower" << Endl;
        {
            auto result = session.ExecuteDataQuery(R"(
                --!syntax_v1
                SELECT * FROM Followers WHERE Key >= 21;
            )", TTxControl::BeginTx(TTxSettings::StaleRO()).CommitTx()).ExtractValueSync();
            AssertSuccessResult(result);

            TString actual = FormatResultSetYson(result.GetResultSet(0));
            CompareYson(R"([
                [[21u];["Three"]];
                [[31u];["Four"]]
            ])", actual);
        }

        // from master - should read
        CheckTableReads(session, "/Root/Followers", false, true);
        // from followers - should read
        CheckTableReads(session, "/Root/Followers", true, true);

        for (size_t attempt = 0; attempt < 30; ++attempt)
        {
            Cerr << "... SELECT from partition_stats, attempt " << attempt << Endl;
            auto result = session.ExecuteDataQuery(R"(
                SELECT OwnerId, PartIdx, Path, PathId, TabletId,
                    RowCount, RowUpdates, RowReads, RangeReadRows,
                    IF(FollowerId = 0, 'L', 'F') AS LeaderFollower
                FROM `/Root/.sys/partition_stats`
                WHERE RowCount != 0
                ORDER BY PathId, PartIdx, LeaderFollower;
            )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
            AssertSuccessResult(result);

            auto rs = result.GetResultSet(0);
            if (rs.RowsCount() != 2) {
                Sleep(TDuration::Seconds(5));
                continue;
            }

            // Leader and follower have different row stats
            TString actual = FormatResultSetYson(rs);
            CompareYson(Sprintf(R"([
                [[72057594046644480u];[0u];["/Root/Followers"];[%luu];[72075186224037888u];[4u];[0u];[0u];[2u];"F"];
                [[72057594046644480u];[0u];["/Root/Followers"];[%luu];[72075186224037888u];[4u];[4u];[1u];[0u];"L"]
            ])", tablePathId, tablePathId), actual);
            return;
        }

        Y_FAIL("Timeout waiting for from partition_stats");
    }

    Y_UNIT_TEST_TWIN(CompileCachePeerScanWarnings, Disconnect) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCompileCacheView(true);
        const ui32 liveNodeId = runtime.GetNodeId(0);
        const ui32 deadNodeId = liveNodeId + 1;
        auto warnings = runtime.GetAppData().Counters->GetSubgroup("counters", "kqp")
            ->GetCounter("CompileCacheView/PeerScanWarnings", true);

        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] {
            return client.CreateSession().GetValueSync();
        });
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        const TString probe = "SELECT 42 AS peer_warning_probe";
        auto populated = kikimr.RunCall([&] {
            return session.GetSession().ExecuteDataQuery(probe,
                TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).GetValueSync();
        });
        UNIT_ASSERT_C(populated.IsSuccess(), populated.GetIssues().ToString());

        bool includeDeadPeer = false;
        ui32 failedRequests = 0;
        // Keep discovery deterministic: a real stopped node may disappear before
        // the scan, in which case no warning is expected at all.
        const auto nodesObserver = runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
            [&](TEvKqp::TEvListProxyNodesResponse::TPtr& ev) {
                ev->Get()->ProxyNodes = {liveNodeId};
                if (includeDeadPeer) {
                    ev->Get()->ProxyNodes.push_back(deadNodeId);
                }
            });
        const auto requestObserver = runtime.AddObserver<IEventHandle>(
            [&](IEventHandle::TPtr& ev) {
                // Remote requests may be rewritten to TEvInterconnect::EvForward.
                if (ev->Type != TEvKqp::TEvListQueryCacheQueriesRequest::EventType
                    || ev->Cookie != deadNodeId) {
                    return;
                }
                ++failedRequests;
                if constexpr (Disconnect) {
                    runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                        NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(deadNodeId), 0, ev->Cookie));
                } else {
                    runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                        new TEvents::TEvUndelivered(TEvKqp::TEvListQueryCacheQueriesRequest::EventType,
                            TEvents::TEvUndelivered::Disconnected), 0, ev->Cookie));
                }
                ev.Reset();
            });

        const i64 baseline = warnings->Val();
        // A healthy scan, repeated partial scans, and recovery. The live peer's
        // real cache must remain readable even when the other peer fails.
        for (bool failPeer : {false, true, true, false}) {
            includeDeadPeer = failPeer;
            const ui32 requestsBefore = failedRequests;
            auto result = kikimr.RunCall([&] {
                return session.GetSession().ExecuteDataQuery(
                    TStringBuilder() << "SELECT NodeId, Query FROM `/Root/.sys/compile_cache_queries`"
                        << " WHERE Query = '" << probe << "'",
                    TTxControl::BeginTx().CommitTx()).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("NodeId").GetOptionalUint32().value(), liveNodeId);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Query").GetOptionalUtf8().value(), probe);
            UNIT_ASSERT(!parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(failedRequests - requestsBefore, failPeer ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(warnings->Val() - baseline, failedRequests);
        }
    }

    Y_UNIT_TEST_TWIN(CompileCacheWarmupAggregatePartialPeerFailure, NewRbo) {
        TKikimrRunner kikimr(TKikimrSettings(RowTablePlanConfig(NewRbo)).SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCompileCacheView(true);
        const ui32 liveNodeId = runtime.GetNodeId(0);
        const ui32 deadNodeId = liveNodeId + 1;
        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] {
            return client.CreateSession().GetValueSync();
        });
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        const TString probe = "SELECT 42 AS aggregate_peer_warning_probe";
        for (ui32 i = 0; i < 2; ++i) {
            auto populated = kikimr.RunCall([&] {
                return session.GetSession().ExecuteDataQuery(probe,
                    TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).GetValueSync();
            });
            UNIT_ASSERT_C(populated.IsSuccess(), populated.GetIssues().ToString());
        }
        ui32 failedRequests = 0;
        ui32 liveRequests = 0;
        const auto nodesObserver = runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
            [&](TEvKqp::TEvListProxyNodesResponse::TPtr& ev) {
                ev->Get()->ProxyNodes = {liveNodeId, deadNodeId};
            });
        const auto requestObserver = runtime.AddObserver<IEventHandle>(
            [&](IEventHandle::TPtr& ev) {
                if (ev->Type != TEvKqp::TEvListQueryCacheQueriesRequest::EventType) {
                    return;
                }
                if (ev->Cookie == liveNodeId) {
                    ++liveRequests;
                    return;
                }
                if (ev->Cookie != deadNodeId) {
                    return;
                }
                ++failedRequests;
                runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                    new TEvents::TEvUndelivered(TEvKqp::TEvListQueryCacheQueriesRequest::EventType,
                        TEvents::TEvUndelivered::Disconnected), 0, ev->Cookie));
                ev.Reset();
            });
        ui32 deliveredWarnings = 0;
        const auto checkWarning = [&](const NYql::TIssues& issues) {
            UNIT_ASSERT(!issues.Empty());
            for (const auto& issue : issues) {
                UNIT_ASSERT_C(issue.GetSeverity() == NYql::TSeverityIds::S_WARNING, issues.ToString());
            }
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), TStringBuilder() << "node_id=" << deadNodeId);
            ++deliveredWarnings;
        };
        // Count only warnings delivered to the compute actor. The system-view
        // source forwards the warning as a nonfatal asynchronous input issue.
        const auto warningObserver = runtime.AddObserver<TEvKqpCompute::TEvScanWarning>(
            [&](TEvKqpCompute::TEvScanWarning::TPtr& ev) {
                if (!NewRbo && runtime.FindActorName(ev->GetRecipientRewrite()) == "KQP_COMPUTE_ACTOR") {
                    checkWarning(ev->Get()->Issues);
                }
            });
        using TEvInputError = NYql::NDq::IDqComputeActorAsyncInput::TEvAsyncInputError;
        const auto inputObserver = runtime.AddObserver<TEvInputError>(
            [&](TEvInputError::TPtr& ev) {
                if (NewRbo && ev->Get()->FatalCode == NYql::NDqProto::StatusIds::UNSPECIFIED &&
                    runtime.FindActorName(ev->GetRecipientRewrite()) == "KQP_COMPUTE_ACTOR") {
                    checkWarning(ev->Get()->Issues);
                }
            });
        const TVector<TString> nodePredicates = {
            TStringBuilder() << "NodeId IN (" << liveNodeId << ", " << deadNodeId << ")",
            TStringBuilder() << "(NodeId BETWEEN " << liveNodeId << " AND " << deadNodeId
                << " OR NodeId = " << deadNodeId + 2 << ")",
        };
        for (const auto& nodePredicate : nodePredicates) {
            for (bool empty : {true, false}) {
                const auto requestsBefore = failedRequests;
                const auto warningsBefore = deliveredWarnings;
                const auto result = RunCompileCacheWarmupAggregate(runtime,
                    TStringBuilder() << nodePredicate << " AND Query = '"
                        << (empty ? TString("__missing_compile_cache_aggregate_probe__") : probe) << "'");
                UNIT_ASSERT_C(failedRequests > requestsBefore, "One of the selected peers must fail after discovery");
                AssertCompileCacheAggregate(result, empty ? std::nullopt : std::optional<i64>(0));
                UNIT_ASSERT_C(deliveredWarnings > warningsBefore,
                    "The compute actor must receive a partial scan warning");
            }
        }

        // A real scan failure must still fail the query.
        const auto requestsBefore = failedRequests;
        const auto liveBefore = liveRequests;
        const auto warningsBefore = deliveredWarnings;
        const auto result = RunCompileCacheWarmupAggregate(runtime,
            TStringBuilder() << "NodeId IN (" << deadNodeId << ")");
        UNIT_ASSERT_C(failedRequests > requestsBefore, "The selected peer must fail after discovery");
        UNIT_ASSERT_VALUES_EQUAL(liveRequests, liveBefore);
        UNIT_ASSERT_VALUES_EQUAL_C(result.Status, Ydb::StatusIds::UNAVAILABLE, result.Issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.Issues.ToString(), "Failed to read compile cache from all nodes");
        UNIT_ASSERT_VALUES_EQUAL(deliveredWarnings, warningsBefore);
    }

    Y_UNIT_TEST_QUAD(CompileCacheQueriesCompositeKeyRanges, SysViewSource, NewRbo) {
        // The key is (NodeId, QueryId). A border that carries QueryId must keep
        // the boundary node and bound QueryId on that node only; inner nodes
        // are listed completely.
        NKikimrConfig::TFeatureFlags featureFlags;
        featureFlags.SetEnableCompileCacheView(true);
        TKikimrSettings settings(RowTablePlanConfig(NewRbo));
        settings.SetNodeCount(3).SetWithSampleTables(false).SetUseRealThreads(false).SetFeatureFlags(featureFlags);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableKqpSysViewSourceRead(SysViewSource);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const TString probe = "composite_range_probe";
        const auto nodesObserver = runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
            [&](TEvKqp::TEvListProxyNodesResponse::TPtr& ev) {
                ev->Get()->ProxyNodes = {runtime.GetNodeId(0), runtime.GetNodeId(1), runtime.GetNodeId(2)};
            });

        // Fill every node's cache deterministically, bypassing SDK session balancing.
        for (ui32 nodeIndex = 0; nodeIndex < 3; ++nodeIndex) {
            for (ui32 i = 0; i < 3; ++i) {
                auto edge = runtime.AllocateEdgeActor(nodeIndex);
                auto event = std::make_unique<TEvKqp::TEvQueryRequest>();
                auto& request = *event->Record.MutableRequest();
                request.SetDatabase("/Root");
                request.SetQuery(TStringBuilder() << "SELECT " << i << " AS " << probe);
                request.SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
                request.SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
                request.SetSyntax(Ydb::Query::SYNTAX_YQL_V1);
                request.MutableQueryCachePolicy()->set_keep_in_cache(true);
                request.MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
                request.MutableTxControl()->set_commit_tx(true);
                runtime.Send(new IEventHandle(MakeKqpProxyID(runtime.GetNodeId(nodeIndex)), edge,
                    event.release()), nodeIndex);
                auto response = runtime.GrabEdgeEvent<TEvKqp::TEvQueryResponse>(edge, TDuration::Seconds(10));
                UNIT_ASSERT(response);
                UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS,
                    response->Get()->Record.GetResponse().DebugString());
            }
        }

        struct TRequestedRange {
            std::optional<std::pair<TString, bool>> Start;
            std::optional<std::pair<TString, bool>> End;
            bool operator==(const TRequestedRange&) const = default;
        };
        std::map<ui32, TRequestedRange> requested;
        const auto requestObserver = runtime.AddObserver<IEventHandle>(
            [&](IEventHandle::TPtr& ev) {
                if (ev->Type != TEvKqp::TEvListQueryCacheQueriesRequest::EventType || !ev->HasEvent()) {
                    return;
                }
                const auto& record = ev->Get<TEvKqp::TEvListQueryCacheQueriesRequest>()->Record;
                if (record.HasLimit() && record.GetLimit() == 0) {
                    // An empty scan checks eligibility on its own node without reading cache entries.
                    UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, ev->Sender.NodeId());
                    return;
                }
                auto& range = requested[ev->Cookie];
                if (record.HasQueryIdStart()) {
                    range.Start = std::make_pair(record.GetQueryIdStart(), record.GetQueryIdStartInclusive());
                }
                if (record.HasQueryIdEnd()) {
                    range.End = std::make_pair(record.GetQueryIdEnd(), record.GetQueryIdEndInclusive());
                }
            });

        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] {
            return client.CreateSession().GetValueSync();
        });
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());

        using TKey = std::pair<ui32, TString>;
        auto select = [&](const TString& predicate) {
            requested.clear();
            auto result = kikimr.RunCall([&] {
                return session.GetSession().ExecuteDataQuery(
                    TStringBuilder() << "SELECT NodeId, QueryId, Query FROM `/Root/.sys/compile_cache_queries`"
                        << (predicate.empty() ? TString() : TString(" WHERE ") + predicate),
                    TTxControl::BeginTx().CommitTx()).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), predicate << ": " << result.GetIssues().ToString());
            std::set<TKey> keys;
            TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                if (parser.ColumnParser("Query").GetOptionalUtf8().value_or("").find(probe) == std::string::npos) {
                    continue;
                }
                const auto key = std::make_pair(parser.ColumnParser("NodeId").GetOptionalUint32().value(),
                    TString(parser.ColumnParser("QueryId").GetOptionalUtf8().value()));
                UNIT_ASSERT_C(keys.insert(key).second, "Duplicate compile cache row: " << key.first << ", " << key.second);
            }
            return keys;
        };

        const auto all = select("");
        UNIT_ASSERT_VALUES_EQUAL(all.size(), 9u);
        std::map<ui32, TVector<TString>> byNode;
        for (const auto& [nodeId, queryId] : all) {
            byNode[nodeId].push_back(queryId);
        }
        UNIT_ASSERT_VALUES_EQUAL(byNode.size(), 3u);
        TVector<ui32> nodes;
        for (const auto& [nodeId, queryIds] : byNode) {
            UNIT_ASSERT_VALUES_EQUAL(queryIds.size(), 3u);
            nodes.push_back(nodeId);
        }
        const ui32 lo = nodes[0], mid = nodes[1], hi = nodes[2];
        const TString& midQ = byNode[mid][1];
        const TString& loQ = byNode[lo][1];
        const TString& hiQ = byNode[hi][1];

        auto expect = [&](const TString& predicate, std::function<bool(const TKey&)> matches) {
            std::set<TKey> expected;
            for (const auto& key : all) {
                if (matches(key)) {
                    expected.insert(key);
                }
            }
            UNIT_ASSERT_C(select(predicate) == expected, predicate);
        };

        expect(TStringBuilder() << "NodeId = " << mid << " AND QueryId > '" << midQ << "'",
            [&](const TKey& key) { return key.first == mid && key.second > midQ; });
        expect(TStringBuilder() << "NodeId = " << mid << " AND QueryId < '" << midQ << "'",
            [&](const TKey& key) { return key.first == mid && key.second < midQ; });
        expect(TStringBuilder() << "NodeId = " << mid << " AND QueryId = '" << midQ << "'",
            [&](const TKey& key) { return key == TKey(mid, midQ); });

        // Exclusive NodeId prefixes exclude the entire boundary node.
        expect(TStringBuilder() << "NodeId > " << lo << " AND NodeId < " << hi,
            [&](const TKey& key) { return key.first == mid; });
        UNIT_ASSERT(requested.size() == 1 && requested.contains(mid));
        expect(TStringBuilder() << "NodeId >= " << lo << " AND NodeId <= " << mid,
            [&](const TKey& key) { return key.first <= mid; });

        // Borders on different nodes: the inner node gets no QueryId bounds.
        expect(TStringBuilder() << "(NodeId, QueryId) > (" << lo << "u, '" << loQ << "')"
                << " AND (NodeId, QueryId) < (" << hi << "u, '" << hiQ << "')",
            [&](const TKey& key) {
                return std::make_pair(key.first, key.second) > std::make_pair(lo, loQ)
                    && std::make_pair(key.first, key.second) < std::make_pair(hi, hiQ);
            });
        const std::map<ui32, TRequestedRange> bounds = {
            {lo, {std::make_pair(loQ, false), std::nullopt}},
            {mid, {}},
            {hi, {std::nullopt, std::make_pair(hiQ, false)}},
        };
        UNIT_ASSERT_C(requested == bounds, "Only the boundary nodes should receive QueryId bounds");
        expect(TStringBuilder() << "(NodeId, QueryId) >= (" << lo << "u, '" << loQ << "')"
                << " AND (NodeId, QueryId) <= (" << hi << "u, '" << hiQ << "')",
            [&](const TKey& key) {
                return std::make_pair(key.first, key.second) >= std::make_pair(lo, loQ)
                    && std::make_pair(key.first, key.second) <= std::make_pair(hi, hiQ);
            });

        // Empty intervals and null keys produce no rows.
        expect(TStringBuilder() << "NodeId = " << mid << " AND QueryId > '" << midQ << "' AND QueryId < '" << midQ << "'",
            [&](const TKey&) { return false; });
        expect(TStringBuilder() << "NodeId = " << mid << " AND QueryId > 'z' AND QueryId < 'a'",
            [&](const TKey&) { return false; });
        expect(TStringBuilder() << "NodeId = " << mid << " AND QueryId = ''",
            [&](const TKey&) { return false; });
        expect("NodeId IS NULL", [&](const TKey&) { return false; });

        auto params = TParamsBuilder().AddParam("$nodes")
            .EmptyList(TTypeBuilder().Primitive(EPrimitiveType::Uint32).Build()).Build().Build();
        requested.clear();
        auto empty = kikimr.RunCall([&] {
            return session.GetSession().ExecuteDataQuery(
                "DECLARE $nodes AS List<Uint32>; SELECT QueryId FROM `/Root/.sys/compile_cache_queries` WHERE NodeId IN $nodes",
                TTxControl::BeginTx().CommitTx(), params).GetValueSync();
        });
        UNIT_ASSERT_C(empty.IsSuccess(), empty.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(empty.GetResultSet(0).RowsCount(), 0u);
        UNIT_ASSERT(requested.empty());
    }

    Y_UNIT_TEST(CompileCacheListQueriesEmptyRange) {
        // An inverted or exclusive-on-both-sides QueryId interval must produce an
        // empty, finished response instead of iterating past the snapshot.
        auto serverSettings = TKikimrSettings().SetKqpSettings({ NKikimrKqp::TKqpSetting() });
        TKikimrRunner kikimr(serverSettings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCompileCacheView(true);

        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        for (ui32 i = 0; i < 3; ++i) {
            auto result = session.ExecuteDataQuery(TStringBuilder() << "SELECT " << i << " AS empty_range_probe",
                TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto edge = runtime.AllocateEdgeActor(0);
        auto compileServiceId = MakeKqpCompileServiceID(runtime.GetNodeId(0));
        auto list = [&](const TString& start, bool startInclusive, const TString& end, bool endInclusive) {
            auto req = std::make_unique<TEvKqp::TEvListQueryCacheQueriesRequest>();
            req->Record.SetTenantName("/Root");
            req->Record.SetFreeSpace(1024 * 1024);
            if (!start.empty()) {
                req->Record.SetQueryIdStart(start);
                req->Record.SetQueryIdStartInclusive(startInclusive);
            }
            if (!end.empty()) {
                req->Record.SetQueryIdEnd(end);
                req->Record.SetQueryIdEndInclusive(endInclusive);
            }
            runtime.Send(new IEventHandle(compileServiceId, edge, req.release()), 0);
            auto response = runtime.GrabEdgeEvent<TEvKqp::TEvListQueryCacheQueriesResponse>(edge, TDuration::Seconds(5));
            UNIT_ASSERT(response);
            UNIT_ASSERT(!response->Get()->Record.HasStatus() || response->Get()->Record.GetStatus() == Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(response->Get()->Record.GetFinished());
            TVector<TString> uids;
            for (const auto& entry : response->Get()->Record.GetCacheCacheQueries()) {
                uids.push_back(entry.GetQueryId());
            }
            std::sort(uids.begin(), uids.end());
            return uids;
        };

        const auto uids = list("", false, "", false);
        UNIT_ASSERT_C(uids.size() >= 3, uids.size());
        const TString& first = uids.front();
        const TString& last = uids.back();

        UNIT_ASSERT_VALUES_EQUAL(list(first, false, first, false).size(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(list(last, true, first, true).size(), 0u);
        UNIT_ASSERT(list(first, true, first, true) == TVector<TString>{first});
    }

    Y_UNIT_TEST(CompileCachePageAcknowledgements) {
        TKikimrRunner kikimr(TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto root = kikimr.GetTestClient().Describe(&runtime, "/Root").GetPathDescription().GetSelf();
        TPathId pathId(root.GetSchemeshardId(), root.GetPathId());
        const auto reader = runtime.AllocateEdgeActor();
        const auto scan = runtime.RunCall([&] {
            TMaybe<NKikimrSysView::TSysViewDescription> description;
            description.ConstructInPlace().SetType(NKikimrSysView::ECompileCacheQueries);
            *description->MutableSourceObject() = pathId.ToProto();
            auto actor = runtime.Register(NSysView::CreateSystemViewScan(reader, 1, "/Root", description,
                TTableId(pathId), "/Root/.sys/compile_cache_queries", TTableRange({}, true, {}, true),
                {}, {}, false).Release());
            runtime.EnableScheduleForActor(actor);
            return actor;
        });

        TAutoPtr<IEventHandle> firstTimeout;
        TTestActorRuntimeBase::TScheduledEventFilter previous;
        previous = runtime.SetScheduledEventFilter([&](auto& rt, auto& ev, TDuration delay, TInstant& deadline) {
            if (ev->GetRecipientRewrite() == scan && delay == TDuration::Seconds(10) && !firstTimeout) {
                firstTimeout = ev->Forward(scan);
                return true;
            }
            return previous(rt, ev, delay, deadline);
        });
        Y_DEFER { runtime.SetScheduledEventFilter(previous); };

        TVector<ui64> pageSizes;
        const auto observer = runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesRequest>(
            [&](TEvKqp::TEvListQueryCacheQueriesRequest::TPtr& ev) {
                if (ev->Sender != scan) {
                    return;
                }
                pageSizes.push_back(ev->Get()->Record.GetFreeSpace());
                const bool first = pageSizes.size() == 1;
                if (!first) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetQueryIdStart(), "second");
                    UNIT_ASSERT(ev->Get()->Record.GetQueryIdStartInclusive());
                    UNIT_ASSERT(firstTimeout);
                    runtime.Send(firstTimeout.Release(), 0, true);
                }
                auto reply = MakeHolder<TEvKqp::TEvListQueryCacheQueriesResponse>();
                reply->Record.SetNodeId(runtime.GetNodeId(0));
                reply->Record.SetFinished(!first);
                if (first) {
                    reply->Record.SetContinuationToken("second");
                }
                auto* entry = reply->Record.AddCacheCacheQueries();
                entry->SetDatabase("/Root");
                entry->SetQueryId(first ? "first" : "second");
                runtime.Send(new IEventHandle(scan, ev->Recipient, reply.Release()), 0, true);
                ev.Reset();
            });
        auto ack = [&](ui64 bytes) {
            runtime.Send(new IEventHandle(scan, reader, new TEvKqpCompute::TEvScanDataAck(bytes)), 0, true);
        };
        ack(100);
        auto first = runtime.GrabEdgeEvent<TEvKqpCompute::TEvScanData>(reader);
        UNIT_ASSERT(!first->Get()->Finished);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Rows.size(), 1);
        ack(0);
        // The reader can keep its buffer full past the scan actor's 60-second timeout.
        runtime.SimulateSleep(TDuration::Seconds(70));
        UNIT_ASSERT_VALUES_EQUAL(pageSizes.size(), 1);
        ack(200);
        auto second = runtime.GrabEdgeEvent<TEvKqpCompute::TEvScanData>(reader, TDuration::Seconds(5));
        UNIT_ASSERT(second);
        UNIT_ASSERT(second->Get()->Finished);
        UNIT_ASSERT_VALUES_EQUAL(second->Get()->Rows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pageSizes, (TVector<ui64>{100, 200}));
    }

    // The test server registers no block formats; ReadColumns only needs row and byte accounting.
    class TByteCountingBlockBuilder : public IBlockBuilder {
    public:
        bool Start(const std::vector<std::pair<TString, NScheme::TTypeInfo>>&, ui64, ui64, TString&) override {
            Buffer.clear();
            return true;
        }

        void AddRow(const TDbTupleRef&, const TDbTupleRef& value) override {
            for (size_t index = 0; index < value.ColumnCount; ++index) {
                Buffer.append(value.Columns[index].AsBuf());
                Buffer.append('\n');
            }
        }

        TString Finish() override {
            return Buffer;
        }

        size_t Bytes() const override {
            return Buffer.size();
        }

    private:
        std::unique_ptr<IBlockBuilder> Clone() const override {
            return std::make_unique<TByteCountingBlockBuilder>();
        }

        TString Buffer;
    };

    static auto MakeReadColumnsClient(TKikimrRunner& kikimr) {
        auto* formats = const_cast<TFormatFactory*>(kikimr.GetTestServer().GetRuntime()->GetAppData().FormatFactory);
        UNIT_ASSERT(formats);
        formats->RegisterBlockBuilder(std::make_unique<TByteCountingBlockBuilder>(), "clickhouse_native");

        auto channel = grpc::CreateChannel(kikimr.GetEndpoint(), grpc::InsecureChannelCredentials());
        auto stub = Ydb::ClickhouseInternal::V1::ClickhouseInternalService::NewStub(channel);
        return [&kikimr, stub = std::move(stub)](const Ydb::ClickhouseInternal::ScanRequest& request) {
            grpc::ClientContext context;
            context.AddMetadata("x-ydb-database", "/Root");
            Ydb::ClickhouseInternal::ScanResponse response;
            const auto status = kikimr.RunCall([&] { return stub->Scan(&context, request, &response); });
            UNIT_ASSERT_C(status.ok(), status.error_message());
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS,
                response.operation().DebugString());
            Ydb::ClickhouseInternal::ScanResult scan;
            UNIT_ASSERT(response.operation().result().UnpackTo(&scan));
            UNIT_ASSERT(!scan.blocks().empty());
            return scan;
        };
    }

    Y_UNIT_TEST(ReadColumnsSystemViewKeyPrefix) {
        TKikimrRunner kikimr(TKikimrSettings().SetUseRealThreads(false));
        auto read = MakeReadColumnsClient(kikimr);
        Ydb::ClickhouseInternal::ScanRequest request;
        request.set_table("/Root/.sys/hive_tablets");
        request.add_columns("TabletId");
        request.set_max_rows(1);

        // Use the first TabletId as a prefix of (TabletId, FollowerId).
        const auto first = read(request);
        UNIT_ASSERT(!first.last_key().empty());
        const auto tablet = TSerializedCellVec::ExtractCell(first.last_key(), 0);
        request.set_from_key(TSerializedCellVec::Serialize({tablet}));
        request.set_from_key_inclusive(true);
        const auto inclusive = read(request);
        UNIT_ASSERT_VALUES_EQUAL(inclusive.last_key(), first.last_key());

        request.set_from_key_inclusive(false);
        const auto exclusive = read(request);
        UNIT_ASSERT(!exclusive.last_key().empty());
        const auto next = TSerializedCellVec::ExtractCell(exclusive.last_key(), 0);
        UNIT_ASSERT(next.AsValue<ui64>() > tablet.AsValue<ui64>());
    }

    Y_UNIT_TEST(CompileCacheReadColumnsScanPages) {
        // ClickhouseInternal.Scan sends ACK(0) initially and between pages.
        TKikimrRunner kikimr(TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.GetAppData().FeatureFlags.SetEnableCompileCacheView(true);
        auto scanColumns = MakeReadColumnsClient(kikimr);
        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] {
            return client.CreateSession().GetValueSync();
        });
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());

        const TString probe = "read_columns_probe";
        const TString padding(1_KB, 'x');
        const ui32 queries = 4;
        for (ui32 i = 0; i < queries; ++i) {
            auto populated = kikimr.RunCall([&] {
                return session.GetSession().ExecuteDataQuery(
                    TStringBuilder() << "SELECT " << i << " AS " << probe << " /*" << padding << "*/",
                    TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).GetValueSync();
            });
            UNIT_ASSERT_C(populated.IsSuccess(), populated.GetIssues().ToString());
        }

        TVector<ui64> pageBudgets;
        const auto requestObserver = runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesRequest>(
            [&](TEvKqp::TEvListQueryCacheQueriesRequest::TPtr& ev) {
                pageBudgets.push_back(ev->Get()->Record.GetFreeSpace());
            });
        ui32 listedProbes = 0;
        const auto responseObserver = runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesResponse>(
            [&](TEvKqp::TEvListQueryCacheQueriesResponse::TPtr& ev) {
                for (const auto& entry : ev->Get()->Record.GetCacheCacheQueries()) {
                    listedProbes += entry.GetQuery().find(probe) != TString::npos;
                }
            });

        Ydb::ClickhouseInternal::ScanRequest request;
        request.set_table("/Root/.sys/compile_cache_queries");
        request.add_columns("QueryId");
        auto read = [&] {
            pageBudgets.clear();
            listedProbes = 0;
            auto scan = scanColumns(request);
            UNIT_ASSERT(!pageBudgets.empty());
            for (ui64 budget : pageBudgets) {
                UNIT_ASSERT_VALUES_EQUAL(budget, 1_KB);
            }
            return scan;
        };

        // The lower bound is a NodeId prefix. The upper bound includes all
        // hex query IDs on the local node, even though both bounds are exclusive.
        const ui32 nodeId = runtime.GetNodeId(0);
        request.set_from_key(TSerializedCellVec::Serialize({TCell::Make<ui32>(nodeId - 1)}));
        request.set_to_key(TSerializedCellVec::Serialize({TCell::Make(nodeId), TCell("z", 1)}));
        const auto scan = read();
        UNIT_ASSERT_C(scan.eos(), scan.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(listedProbes, queries);

        // Resume from each full key and compare the entire sequence of IDs with the original scan.
        request.set_max_rows(1);
        TString paged;
        for (ui32 i = 0; i < queries; ++i) {
            const auto page = read();
            UNIT_ASSERT_VALUES_EQUAL(page.eos(), i + 1 == queries);
            UNIT_ASSERT_VALUES_EQUAL(listedProbes, 1u);
            UNIT_ASSERT_VALUES_EQUAL(pageBudgets.size(), 1u);
            paged.append(page.blocks(0));
            request.set_from_key(page.last_key());
        }
        UNIT_ASSERT_VALUES_EQUAL(paged, scan.blocks(0));
    }

    Y_UNIT_TEST(CompileCacheTruncatedTextPreservesUtf8) {
        TKikimrRunner kikimr;
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        TString prefix = "SELECT 42 /*";
        prefix.resize(10_KB - 1, 'x');
        const TString sql = prefix + "Ж*/";

        auto cached = session.ExecuteDataQuery(sql, TTxControl::BeginTx().CommitTx(),
            TExecDataQuerySettings().KeepInQueryCache(true)).GetValueSync();
        UNIT_ASSERT_C(cached.IsSuccess(), cached.GetIssues().ToString());

        auto result = session.ExecuteDataQuery(
            "SELECT Query FROM `/Root/.sys/compile_cache_queries` WHERE IsTruncated",
            TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Query").GetOptionalUtf8().value(), prefix);
        UNIT_ASSERT(!parser.TryNextRow());
    }

    Y_UNIT_TEST_TWIN(CompileCacheBasic, EnableCompileCacheView) {
        auto serverSettings = TKikimrSettings().SetKqpSettings({ NKikimrKqp::TKqpSetting() });
        TKikimrRunner kikimr(serverSettings);
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableCompileCacheView(EnableCompileCacheView);
        auto tableClient = kikimr.GetTableClient();
        ui64 initial = SelectCompileCacheCount(tableClient);
        UNIT_ASSERT_EQUAL_C(initial, 0, "Compile cache is not empty at the beginning");
        {
            auto query = R"(DECLARE $k AS Uint64;
            SELECT COUNT(*) FROM `/Root/EightShard` WHERE Key = $k;
            )";

            for (ui32 i = 0; i < 3; ++i) {
                auto session = tableClient.CreateSession().GetValueSync().GetSession();
                auto paramsBuilder = TParamsBuilder();
                paramsBuilder.AddParam("$k").Uint64(i).Build();
                auto preparedResult = session.PrepareDataQuery(query).GetValueSync();
                auto executedResult = session.ExecuteDataQuery(
                    query,
                    TTxControl::BeginTx().CommitTx(),
                    paramsBuilder.Build()
                ).GetValueSync();
                UNIT_ASSERT_C(executedResult.IsSuccess(), executedResult.GetIssues().ToString());
            }
            ui64 afterQuery = SelectCompileCacheCount(tableClient);
            UNIT_ASSERT_EQUAL_C(afterQuery, 2, "Got " << afterQuery << " instead"); // first for sys_view call, second for sum
        }
        TString query = R"(
                SELECT * FROM `/Root/.sys/compile_cache_queries`;
            )";
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 3);

        NYdb::TResultSetParser parser(resultSet);
        while(parser.TryNextRow()) {
            auto maybeDuration = parser.ColumnParser("CompilationDurationMs").GetOptionalUint64();
            UNIT_ASSERT(maybeDuration);
            auto duration = maybeDuration.value();
            UNIT_ASSERT_C(duration > 0, "duration is " << duration);
        }
    }

    Y_UNIT_TEST_TWIN(CompileCacheCheckWarnings, EnableCompileCacheView) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableCompileCacheView(EnableCompileCacheView);
        auto client = kikimr.GetQueryClient();
        auto db = kikimr.GetTableClient();
        {
            auto session = db.CreateSession().GetValueSync().GetSession();

            auto createResult = session.ExecuteSchemeQuery(R"(
                CREATE TABLE TestTable (
                    Key Int32?,
                    Value String,
                    PRIMARY KEY (Key)
                );
            )").ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::SUCCESS, createResult.GetIssues());

            auto insertResult = session.ExecuteDataQuery(R"(
                INSERT INTO TestTable (Key, Value) VALUES
                (42, "val"), (NULL, "val1");
                )", TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(insertResult.IsSuccess(), insertResult.GetIssues().ToString());
        }


        auto session = db.CreateSession().GetValueSync().GetSession();
        TString query = R"(
            SELECT * FROM TestTable WHERE Key in [42, NULL];
        )";

        auto compileResult = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(), TExecDataQuerySettings().KeepInQueryCache(true)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(compileResult.GetStatus(), EStatus::SUCCESS);

        TString sysViewQuery = R"(SELECT Warnings FROM `/Root/.sys/compile_cache_queries`;)";
        auto result = session.ExecuteDataQuery(sysViewQuery, TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);

        NYdb::TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        auto value = parser.ColumnParser("Warnings").GetOptionalUtf8();
        UNIT_ASSERT(value);
        UNIT_ASSERT_VALUES_EQUAL_C(value, compileResult.GetIssues().ToOneLineString(), "one the one side we have: " << value << " on the other " << compileResult.GetIssues().ToOneLineString());

    }

    Y_UNIT_TEST(CompileCacheCheckMetadata) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableCompileCacheView(true);
        auto db = kikimr.GetTableClient();

        // Case 1: explicit types via DECLARE — Uint64, Optional<Uint32>, Bool
        {
            auto session = db.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteDataQuery(
                R"(
                    DECLARE $uint64Param AS Uint64;
                    DECLARE $optParam AS Uint32?;
                    DECLARE $flag AS Bool;
                    SELECT COUNT(*) FROM `/Root/EightShard`
                    WHERE Key = $uint64Param AND $flag
                      AND (CAST(Key AS Uint32) = $optParam OR $optParam IS NULL);
                )",
                TTxControl::BeginTx().CommitTx(),
                TParamsBuilder()
                    .AddParam("$uint64Param").Uint64(1).Build()
                    .AddParam("$optParam").OptionalUint32(1).Build()
                    .AddParam("$flag").Bool(true).Build()
                    .Build(),
                TExecDataQuerySettings().KeepInQueryCache(true)
            ).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        // Case 2: implicit types — no DECLARE, types come purely from passed values (Uint32, String)
        {
            auto session = db.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteDataQuery(
                R"(SELECT Key, Value FROM `/Root/KeyValue` WHERE Key = $implicitKey OR Value = $implicitValue;)",
                TTxControl::BeginTx().CommitTx(),
                TParamsBuilder()
                    .AddParam("$implicitKey").Uint32(1).Build()
                    .AddParam("$implicitValue").String("val").Build()
                    .Build(),
                TExecDataQuerySettings().KeepInQueryCache(true)
            ).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        // Fetch sysview once, build map: query text → parameters JSON string.
        // The exact JSON format below documents what users will see in compile_cache_queries.Metadata.
        THashMap<TString, TString> paramsByQuery;
        {
            auto session = db.CreateSession().GetValueSync().GetSession();
            auto sysResult = session.ExecuteDataQuery(
                R"(SELECT Query, Metadata FROM `/Root/.sys/compile_cache_queries` WHERE Metadata IS NOT NULL;)",
                TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(sysResult.GetStatus(), EStatus::SUCCESS);

            NYdb::TResultSetParser parser(sysResult.GetResultSet(0));
            while (parser.TryNextRow()) {
                auto q = parser.ColumnParser("Query").GetOptionalUtf8().value_or("");
                auto m = parser.ColumnParser("Metadata").GetOptionalUtf8().value_or("");
                NJson::TJsonValue json;
                if (!m.empty() && NJson::ReadJsonTree(m, &json) && json.Has("parameters")) {
                    UNIT_ASSERT(!json.Has("user_group_sids"));
                    paramsByQuery[q] = NJson::WriteJson(json["parameters"], /*formatOutput=*/false, /*sortKeys=*/true);
                }
            }
        }

        auto getParams = [&](const TString& marker) {
            for (const auto& [query, params] : paramsByQuery) {
                if (query.find(marker) != std::string::npos) {
                    return params;
                }
            }
            UNIT_FAIL("No metadata found for query containing: " << marker);
            return TString{};
        };

        UNIT_ASSERT_VALUES_EQUAL(
            getParams("uint64Param"),
            R"({"$flag":{"type_id":"BOOL"},"$optParam":{"optional_type":{"item":{"type_id":"UINT32"}}},"$uint64Param":{"type_id":"UINT64"}})");

        UNIT_ASSERT_VALUES_EQUAL(
            getParams("implicitKey"),
            R"({"$implicitKey":{"type_id":"UINT32"},"$implicitValue":{"type_id":"STRING"}})");
    }

    Y_UNIT_TEST(CompileCacheCheckQueryType) {
        TKikimrRunner kikimr;
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableCompileCacheView(true);

        auto tableClient = kikimr.GetTableClient();
        auto queryClient = kikimr.GetQueryClient();

        const TString query = R"(SELECT 1 AS x FROM `/Root/KeyValue`;)";
        {
            auto session = tableClient.CreateSession().GetValueSync().GetSession();
            auto result = session.ExecuteDataQuery(query,
                TTxControl::BeginTx().CommitTx(),
                TExecDataQuerySettings().KeepInQueryCache(true)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto session = queryClient.GetSession().GetValueSync().GetSession();
            auto result = session.ExecuteQuery(
                query,
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        {
            auto session = queryClient.GetSession().GetValueSync().GetSession();
            auto result = session.ExecuteQuery(
                R"(SELECT 2 AS x FROM `/Root/KeyValue`;)",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteDataQuery(
            R"(SELECT Query, QueryType FROM `/Root/.sys/compile_cache_queries` WHERE Query IS NOT NULL;)",
            TTxControl::BeginTx().CommitTx()
        ).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto found = ParseCompileCacheQueries(result.GetResultSet(0), {"SELECT 1", "SELECT 2"});
        UNIT_ASSERT_VALUES_EQUAL_C(found["SELECT 1"].size(), 2u,
            "SELECT 1 must have 2 cache entries (DML + GENERIC_CONCURRENT), got " << found["SELECT 1"].size());
        UNIT_ASSERT_C(found["SELECT 1"].count("QUERY_TYPE_SQL_DML"), "Table API cache entry not found in compile_cache_queries");
        UNIT_ASSERT_C(found["SELECT 1"].count("QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY"), "Query API entry for SELECT 1 not found");
        UNIT_ASSERT_VALUES_EQUAL_C(found["SELECT 2"].size(), 1u,
            "SELECT 2 must have 1 cache entry, got " << found["SELECT 2"].size());
        UNIT_ASSERT_C(found["SELECT 2"].count("QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY"), "Query API cache entry not found in compile_cache_queries");

    }

    Y_UNIT_TEST(CompileCacheTenantMismatchReturnsEmpty) {
        auto serverSettings = TKikimrSettings().SetKqpSettings({ NKikimrKqp::TKqpSetting() });
        TKikimrRunner kikimr(serverSettings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableCompileCacheView(true);

        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        auto prepareResult = session.PrepareDataQuery(
            R"(DECLARE $k AS Uint64; SELECT COUNT(*) FROM `/Root/EightShard` WHERE Key = $k;)"
        ).GetValueSync();
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());

        ui64 count = SelectCompileCacheCount(tableClient);
        UNIT_ASSERT_C(count > 0, "Compile cache must not be empty after preparing a query");

        auto edgeActor = runtime.AllocateEdgeActor(0);
        auto compileServiceId = NKqp::MakeKqpCompileServiceID(runtime.GetNodeId(0));

        auto req = std::make_unique<NKikimr::NKqp::TEvKqp::TEvListQueryCacheQueriesRequest>();
        req->Record.SetTenantName("/Root/some-db");
        req->Record.SetFreeSpace(1024 * 1024);

        runtime.Send(new IEventHandle(compileServiceId, edgeActor, req.release()), 0);

        auto response = runtime.GrabEdgeEvent<NKikimr::NKqp::TEvKqp::TEvListQueryCacheQueriesResponse>(
            edgeActor, TDuration::Seconds(5));

        UNIT_ASSERT_C(response, "Compile service did not respond in time");
        UNIT_ASSERT_C(response->Get()->Record.HasStatus(), 
            "Response for tenant mismatch must have Status field");
        UNIT_ASSERT_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::UNAVAILABLE,
            "Tenant mismatch must return UNAVAILABLE status, got " 
            << static_cast<int>(response->Get()->Record.GetStatus()));
        UNIT_ASSERT_C(response->Get()->Record.GetIssues().size() > 0,
            "Response must contain error message in Issues");
        UNIT_ASSERT_EQUAL_C(response->Get()->Record.GetCacheCacheQueries().size(), 0,
            "Tenant mismatch must produce an empty compile cache response, got "
            << response->Get()->Record.GetCacheCacheQueries().size() << " entries");
    }

    Y_UNIT_TEST(CompileCacheRejectsServerlessAndSharedDatabases) {
        auto ydb = NWorkloadManager::TYdbSetupSettings()
            .CreateSampleTenants(true)
            .EnableResourcePools(false)
            .CreateSamplePool(false)
            .Create([](Tests::TServerSettings& settings) {
                settings.CreateTicketParser = NKikimr::CreateTicketParser;
                settings.FeatureFlags.SetEnableCompileCacheView(false);
            });
        auto& runtime = *ydb->GetRuntime();
        const NACLib::TUserToken adminToken("root@builtin", TVector<NACLib::TSID>{});
        UNIT_ASSERT(IsAdministrator(&runtime.GetAppData(ydb->GetSharedTenantInfo().NodeIdx), &adminToken));

        for (const auto& database : {ydb->GetSettings().GetDedicatedTenantName(), ydb->GetSettings().GetSharedTenantName()}) {
            const auto nodeIndex = database == ydb->GetSettings().GetDedicatedTenantName()
                ? ydb->GetDedicatedTenantInfo().NodeIdx : ydb->GetSharedTenantInfo().NodeIdx;
            auto edge = runtime.AllocateEdgeActor(nodeIndex);
            auto checkCache = [&](TString& error) {
                const auto serviceId = MakeKqpCompileServiceID(runtime.GetNodeId(nodeIndex));
                if (!runtime.GetLocalServiceId(serviceId, nodeIndex)) {
                    error = "Compile service is not registered yet";
                    return false;
                }
                auto request = MakeHolder<TEvKqp::TEvListQueryCacheQueriesRequest>();
                request->Record.SetTenantName(database);
                request->Record.SetFreeSpace(1024 * 1024);
                runtime.Send(new IEventHandle(serviceId, edge, request.Release()), nodeIndex);
                auto response = runtime.GrabEdgeEvent<TEvKqp::TEvListQueryCacheQueriesResponse>(edge, TDuration::Seconds(5));
                UNIT_ASSERT(response);
                const auto& record = response->Get()->Record;
                error = record.ShortDebugString();
                const bool viewEnabled = runtime.GetAppData(nodeIndex).FeatureFlags.GetEnableCompileCacheView();
                if (viewEnabled && record.HasStatus() && record.GetStatus() == Ydb::StatusIds::UNAVAILABLE) {
                    UNIT_ASSERT_VALUES_EQUAL(record.GetCacheCacheQueries().size(), 0);
                    return false;
                }
                if (viewEnabled && database == ydb->GetSettings().GetSharedTenantName()) {
                    UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), Ydb::StatusIds::UNSUPPORTED);
                    UNIT_ASSERT_VALUES_EQUAL(record.GetCacheCacheQueries().size(), 0);
                } else {
                    UNIT_ASSERT(!record.HasStatus() || record.GetStatus() == Ydb::StatusIds::SUCCESS);
                }
                return true;
            };
            ydb->WaitFor(TDuration::Seconds(5), "local compile cache with view disabled", checkCache);
            runtime.GetAppData(nodeIndex).FeatureFlags.SetEnableCompileCacheView(true);
            ydb->WaitFor(TDuration::Seconds(65), "compile cache database type", checkCache);
        }

        // A shared-resource database still needs the compile service's eligibility check.
        auto checkSharedScan = [&](TVector<TSerializedTableRange> ranges) {
            const auto tenant = ydb->GetSharedTenantInfo();
            const auto& database = ydb->GetSettings().GetSharedTenantName();
            auto& appData = runtime.GetAppData(tenant.NodeIdx);
            auto owner = runtime.AllocateEdgeActor(tenant.NodeIdx);
            const TString path = database + "/.sys/compile_cache_queries";
            using TNavigate = NSchemeCache::TSchemeCacheNavigate;
            auto request = MakeHolder<TNavigate>();
            request->DatabaseName = database;
            auto& lookup = request->ResultSet.emplace_back();
            lookup.Path = SplitPath(path);
            lookup.Operation = TNavigate::OpTable;
            runtime.Send(IEventHandle::Create(MakeSchemeCacheID(), owner,
                NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(std::move(request))), tenant.NodeIdx);
            auto metadata = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(owner, TDuration::Seconds(10));
            UNIT_ASSERT(metadata);
            const auto& entry = metadata->Get()->Request->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(entry.Status, TNavigate::EStatus::Ok);
            TMaybe<NKikimrSysView::TSysViewDescription> view;
            if (entry.SysViewInfo) {
                auto& description = view.ConstructInPlace();
                description.SetType(entry.SysViewInfo->Description.GetType());
                *description.MutableSourceObject() = entry.SysViewInfo->Description.GetSourceObject();
            }
            auto scan = appData.SystemViewScanFactory->Create(owner, 0, database, view, entry.TableId,
                path, std::move(ranges), {}, nullptr, false);
            UNIT_ASSERT(scan);
            auto scanner = runtime.Register(scan.Release(), tenant.NodeIdx);
            runtime.Send(IEventHandle::Create(scanner, owner, NActors::NewEvent<TEvKqpCompute::TEvScanDataAck>(1024)), tenant.NodeIdx);
            auto error = runtime.GrabEdgeEvent<TEvKqpCompute::TEvScanError>(owner, TDuration::Seconds(10));
            UNIT_ASSERT(error);
            UNIT_ASSERT_VALUES_EQUAL(error->Get()->Record.GetStatus(), Ydb::StatusIds::UNSUPPORTED);
            UNIT_ASSERT_STRING_CONTAINS(error->Get()->Record.ShortDebugString(), "shared resource databases");
        };
        checkSharedScan({});
        {
            // The point lookup excludes the only discovered node because cache IDs are nonempty.
            const auto nodeId = runtime.GetNodeId(ydb->GetSharedTenantInfo().NodeIdx);
            const auto nodesObserver = runtime.AddObserver<TEvKqp::TEvListProxyNodesResponse>(
                [&](auto& ev) { ev->Get()->ProxyNodes = {nodeId}; });
            const TVector<TCell> key = {TCell::Make(nodeId), TCell("", 0)};
            checkSharedScan({{key, true, key, true}});
        }

        auto checkWarmup = [&](const TString& database, ui32 nodeIndex, EStatus expected, TStringBuf reason) {
            auto edge = runtime.AllocateEdgeActor(nodeIndex);
            TKqpWarmupConfig config;
            auto actor = runtime.Register(CreateKqpWarmupActor(config, database, "", {edge}), nodeIndex);
            runtime.Send(IEventHandle::Create(actor, edge,
                NActors::NewEvent<TEvStartWarmup>(1, TVector<ui32>{runtime.GetNodeId(nodeIndex)})), nodeIndex);
            auto complete = runtime.GrabEdgeEvent<TEvKqpWarmupComplete>(edge,
                config.HardDeadline + TDuration::Seconds(1));
            UNIT_ASSERT(complete);
            UNIT_ASSERT_C(complete->Get()->Success, complete->Get()->Message);
            UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesFailed, 0);
            if (expected == EStatus::UNSUPPORTED) {
                UNIT_ASSERT_STRING_CONTAINS(complete->Get()->Message, "Skipped: Compile cache view and warmup are not supported for");
                UNIT_ASSERT_STRING_CONTAINS(complete->Get()->Message, reason);
                UNIT_ASSERT_VALUES_EQUAL(complete->Get()->EntriesLoaded, 0);
            } else {
                UNIT_ASSERT(!complete->Get()->Message.Contains("not supported"));
            }
        };

        auto check = [&](const TString& database, const auto& tenant, EStatus expected, TStringBuf reason) {
            auto grant = ydb->GetSchemeClient().ModifyPermissions(database,
                TModifyPermissionsSettings().AddGrantPermissions(TPermissions("root@builtin",
                    {"ydb.database.connect", "ydb.granular.describe_schema", "ydb.granular.select_row"}))).GetValueSync();
            UNIT_ASSERT_C(grant.IsSuccess(), grant.GetIssues().ToString());
            TDriver driver(TDriverConfig()
                .SetEndpoint(TStringBuilder() << "localhost:" << tenant.GrpcPort)
                .SetDatabase(database).SetAuthToken("root@builtin"));
            TTableClient client(driver);
            auto session = client.CreateSession().GetValueSync();
            UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
            auto result = session.GetSession().ExecuteDataQuery(
                "SELECT Query FROM `.sys/compile_cache_queries`;",
                TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected, result.GetIssues().ToString());
            if (expected == EStatus::UNSUPPORTED) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), reason);
                UNIT_ASSERT(HasIssue(result.GetIssues(),
                    NKikimrIssues::TIssuesIds::ACCESS_DENIED));
                UNIT_ASSERT(result.GetResultSets().empty());
            }
            driver.Stop(true);
            checkWarmup(database, tenant.NodeIdx, expected, reason);
        };

        check(ydb->GetSettings().GetDedicatedTenantName(), ydb->GetDedicatedTenantInfo(),
            EStatus::SUCCESS, "");
        check(ydb->GetSettings().GetServerlessTenantName(), ydb->GetServerlessTenantInfo(),
            EStatus::UNSUPPORTED, "serverless databases");
        check(ydb->GetSettings().GetSharedTenantName(), ydb->GetSharedTenantInfo(),
            EStatus::UNSUPPORTED, "serverless or shared resource databases");
    }

    Y_UNIT_TEST(CompileCacheUserIsolation) {
        TKikimrSettings settings;
        settings.SetUseRealThreads(false);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        kikimr.RunCall([&] {
            auto permissions = TModifyPermissionsSettings().AddChangeOwner("db-owner@builtin");
            for (const auto& user : {"root@builtin", "db-owner@builtin", "user1@builtin", "user2@builtin"}) {
                permissions.AddGrantPermissions(TPermissions(user,
                    {"ydb.database.connect", "ydb.granular.describe_schema", "ydb.granular.select_row"}));
            }
            auto result = kikimr.GetSchemeClient().ModifyPermissions("/Root", permissions).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return true;
        });
        // Wait for the scheme cache to observe the new owner and inherited permissions.
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        for (const auto& path : {"/Root", "/Root/EightShard"}) {
            auto& entry = navigate->ResultSet.emplace_back();
            entry.Path = SplitPath(path);
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
            entry.SyncVersion = true;
        }
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeSchemeCacheID(), edge,
            NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(std::move(navigate))));
        auto response = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Request->ErrorCount, 0);

        auto& appData = runtime.GetAppData();
        appData.AdministrationAllowedSIDs = {"root@builtin"};
        appData.FeatureFlags.SetEnableDatabaseAdmin(true);
        appData.FeatureFlags.SetEnableCompileCacheView(false);
        appData.EnforceUserTokenRequirement = true;

        auto withSession = [&](const TString& user, const auto& action) {
            return kikimr.RunCall([&] {
                TDriver driver(TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
                    .SetDatabase("/Root").SetAuthToken(user));
                TTableClient client(driver);
                auto session = client.CreateSession().GetValueSync();
                UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
                auto result = action(session.GetSession());
                driver.Stop(true);
                return result;
            });
        };
        const TString query = "DECLARE $k AS Uint64; SELECT COUNT(*) FROM `/Root/EightShard` WHERE Key = $k;";
        for (const auto& user : {"user1@builtin", "user2@builtin"}) {
            auto result = withSession(user, [&](auto session) {
                return session.PrepareDataQuery(query).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        const auto observer = runtime.AddObserver<TEvKqp::TEvListQueryCacheQueriesResponse>(
            [&](TEvKqp::TEvListQueryCacheQueriesResponse::TPtr& ev) {
                auto& record = ev->Get()->Record;
                TVector<NKikimrKqp::TCompileCacheQueryInfo> inaccessible;
                for (const auto& entry : record.GetCacheCacheQueries()) {
                    if (entry.GetQuery() != query) {
                        continue;
                    }
                    for (const TString database : {"/Root/other-db", "", "missing"}) {
                        auto copy = entry;
                        copy.SetQueryId(entry.GetQueryId() + "-excluded-" + database);
                        if (database == "missing") {
                            copy.ClearDatabase();
                        } else {
                            copy.SetDatabase(database);
                        }
                        inaccessible.push_back(std::move(copy));
                    }
                }
                for (auto& entry : inaccessible) {
                    *record.AddCacheCacheQueries() = std::move(entry);
                }
            });

        for (const TString user : {"user1@builtin", "root@builtin", "db-owner@builtin"}) {
            auto result = withSession(user, [&](auto session) {
                return session.ExecuteDataQuery(
                    "SELECT QueryId, UserSID, Metadata FROM `/Root/.sys/compile_cache_queries` WHERE Query = '" + query + "';",
                    TTxControl::BeginTx().CommitTx()).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            std::unordered_set<std::string> seenUsers;
            TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                const auto id = parser.ColumnParser("QueryId").GetOptionalUtf8();
                UNIT_ASSERT(id);
                UNIT_ASSERT_C(id->find("-excluded-") == TString::npos, "Foreign or missing database: " << *id);
                const auto sid = parser.ColumnParser("UserSID").GetOptionalUtf8();
                UNIT_ASSERT(sid);
                seenUsers.insert(*sid);
                const auto metadata = parser.ColumnParser("Metadata").GetOptionalUtf8();
                UNIT_ASSERT(metadata);
                UNIT_ASSERT(!TString(*metadata).Contains("user_group_sids"));
            }
            const bool isAdmin = user != "user1@builtin";
            UNIT_ASSERT(seenUsers.contains("user1@builtin"));
            UNIT_ASSERT_VALUES_EQUAL(seenUsers.contains("user2@builtin"), isAdmin);
            UNIT_ASSERT_VALUES_EQUAL(seenUsers.size(), isAdmin ? 2u : 1u);
        }
    }
}

} // namespace NKqp
} // namespace NKikimr
