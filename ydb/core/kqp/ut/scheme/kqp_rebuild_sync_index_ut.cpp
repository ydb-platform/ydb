#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <util/generic/scope.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

Y_UNIT_TEST_SUITE(KqpRebuildSyncIndex) {
    Y_UNIT_TEST_TWIN(RebuildWithConcurrentWrites, StreamWrite) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableRebuildGlobalSyncIndexes(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(StreamWrite);
        settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(
            NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        TKikimrRunner kikimr(settings);
        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        auto client = kikimr.RunCall([&] { return kikimr.GetQueryClient(); });
        auto run = [&](const TString& query) {
            return kikimr.RunCall([&] {
                return client.ExecuteQuery(query, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
            });
        };
        auto execute = [&](const TString& query) {
            auto result = run(query);
            UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
            return result;
        };

        execute(R"(
            CREATE TABLE TestTable (
                Key Uint64 NOT NULL,
                Tag Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key),
                INDEX idx GLOBAL SYNC ON (Tag) COVER (Value)
            );
        )");
        execute(R"(
            UPSERT INTO TestTable (Key, Tag, Value) VALUES
                (1u, 10u, "old"), (2u, 10u, "delete"), (3u, 10u, "cover"), (4u, 20u, "keep");
        )");
        const auto sender = runtime.AllocateEdgeActor();
        const TString implPath = "/Root/TestTable/idx/indexImplTable";
        auto implId = [&] {
            const auto response = DescribeTable(&server, sender, implPath);
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), NKikimrScheme::StatusSuccess);
            return response.GetPathId();
        };
        const auto originalId = implId();

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> scan(runtime);
        TBlockEvents<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> publish(runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() && record.GetTransaction(0).GetInternal()
                && record.GetTransaction(0).HasMoveIndex();
        });
        Y_DEFER {
            scan.Stop().Unblock();
            publish.Stop().Unblock();
        };
        auto rebuild = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery("ALTER TABLE TestTable REBUILD INDEX idx;", TTxControl::NoTx(),
                NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        runtime.WaitFor("rebuild snapshot scan", [&] { return !scan.empty() || rebuild.HasValue(); });
        UNIT_ASSERT_C(!scan.empty(), rebuild.GetValueSync().GetIssues().ToString());

        execute(R"(UPDATE TestTable SET Tag = 20u, Value = "moved" WHERE Key = 1u;)");
        execute("DELETE FROM TestTable WHERE Key = 2u;");
        execute(R"(UPDATE TestTable SET Value = "covered" WHERE Key = 3u;)");
        execute(R"(INSERT INTO TestTable (Key, Tag, Value) VALUES (5u, 10u, "inserted");)");
        scan.Stop().Unblock();

        runtime.WaitFor("rebuild publication", [&] { return !publish.empty() || rebuild.HasValue(); });
        UNIT_ASSERT_C(!publish.empty(), rebuild.GetValueSync().GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(implId(), originalId);
        const auto live = execute("SELECT Key, COALESCE(Value, \"\") FROM TestTable VIEW idx WHERE Tag = 10u ORDER BY Key;");
        CompareYson(R"([[3u;"covered"];[5u;"inserted"]])", FormatResultSetYson(live.GetResultSet(0)));

        const auto& move = publish.front()->Get()->Record.GetTransaction(0).GetMoveIndex();
        const auto privateView = run(TStringBuilder() << "SELECT Key FROM TestTable VIEW `"
            << move.GetSrcPath() << "` WHERE Tag = 10u;");
        UNIT_ASSERT_C(!privateView.IsSuccess(), "The replacement index is readable before publication");
        execute(R"(UPDATE TestTable SET Tag = 30u, Value = "late" WHERE Key = 5u;)");

        publish.Stop().Unblock();
        const auto result = runtime.WaitFuture(rebuild);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_UNEQUAL(implId(), originalId);

        const auto rows = execute("SELECT COALESCE(Tag, 0ul), COALESCE(Key, 0ul), COALESCE(Value, \"\") FROM `"
            + implPath + "` ORDER BY Tag, Key;");
        CompareYson(R"([[10u;3u;"covered"];[20u;1u;"moved"];[20u;4u;"keep"];[30u;5u;"late"]])",
            FormatResultSetYson(rows.GetResultSet(0)));
        const auto published = execute("SELECT Key, COALESCE(Value, \"\") FROM TestTable VIEW idx WHERE Tag = 30u;");
        CompareYson(R"([[5u;"late"]])", FormatResultSetYson(published.GetResultSet(0)));
    }
}

} // namespace NKikimr::NKqp
