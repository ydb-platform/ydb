#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb::NTable;

void CheckSemiJoinIsolation(bool newRbo, bool streamLookup, bool snapshotRO) {
    TKikimrSettings settings;
    settings.SetUseRealThreads(false).SetWithSampleTables(false);
    settings.AppConfig.MutableFeatureFlags()->SetDisableOnlineRO(false);
    auto* config = settings.AppConfig.MutableTableServiceConfig();
    config->SetEnableNewRBO(newRbo);
    config->SetEnableKqpDataQueryStreamIdxLookupJoin(streamLookup);
    config->SetDefaultCostBasedOptimizationLevel(0);
    if (newRbo) {
        DisableRowTableDmlFallbacks(*config);
        config->SetEnableFallbackOnMultipleStatements(false);
    }

    TKikimrRunner kikimr(settings);
    auto db = kikimr.GetTableClient();
    auto reader = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
    auto writer = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
    AssertSuccessResult(kikimr.RunCall([&] {
        return writer.ExecuteSchemeQuery(R"(
            CREATE TABLE src (id Uint32, k Uint32, PRIMARY KEY (id));
            CREATE TABLE dst (k Uint32, v String, PRIMARY KEY (k));
        )").ExtractValueSync();
    }));
    AssertSuccessResult(kikimr.RunCall([&] {
        return writer.ExecuteDataQuery("INSERT INTO src (id, k) VALUES (10u, 1u)",
            TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    }));

    // Hold the first reply. With materialized keys, src has been read and the lookup cannot start yet.
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    using TResponse = TEvKqpExecuter::TEvTxResponse;
    TBlockEvents<TResponse> replies(runtime, [](const auto& ev) {
        return ev->Get()->ExecutionType == TResponse::EExecutionType::Data;
    });
    auto read = kikimr.RunInThreadPool([&] {
        const auto tx = snapshotRO ? TTxSettings::SnapshotRO()
                                   : TTxSettings::OnlineRO(TTxOnlineSettings().AllowInconsistentReads(false));
        return reader.ExecuteDataQuery("SELECT v FROM dst WHERE k IN (SELECT k FROM src)",
            TTxControl::BeginTx(tx).CommitTx(), TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full))
            .ExtractValueSync();
    });
    runtime.WaitFor("first read phase", [&] { return !replies.empty() || read.IsReady(); }, TDuration::Seconds(30));
    replies.Stop();
    UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
    const bool hasSnapshot = replies.front()->Get()->Snapshot.IsValid();

    // Move key 1 atomically. No committed state has a matching row in both tables.
    auto write = kikimr.RunCall([&] {
        return writer.ExecuteDataQuery(R"(
            DELETE FROM src WHERE id = 10u;
            INSERT INTO dst (k, v) VALUES (1u, "new");
        )", TTxControl::BeginTx(TTxSettings::SerializableRW()).CommitTx()).ExtractValueSync();
    });
    replies.Unblock();
    auto result = runtime.WaitFuture(read);
    AssertSuccessResult(write);
    AssertSuccessResult(result);

    const auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
    if (stats.query_phases_size() == 2) {
        const auto& keys = stats.query_phases(0);
        const auto& lookup = stats.query_phases(1);
        UNIT_ASSERT_VALUES_EQUAL(keys.table_access_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(keys.table_access(0).name(), "/Root/src");
        UNIT_ASSERT_VALUES_EQUAL(keys.table_access(0).partitions_count(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lookup.table_access_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lookup.table_access(0).name(), "/Root/dst");
    } else {
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stats.query_phases(0).table_access_size(), 2);
    }
    const auto& rows = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL_C(rows.RowsCount(), 0,
        "Key 1 was never in both tables. Got " << FormatResultSetYson(rows)
        << ", phases=" << stats.query_phases_size() << ", first reply had snapshot=" << hasSnapshot);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(KqpRboSemiJoinIsolation) {
    Y_UNIT_TEST_QUAD(OldRbo, StreamLookup, SnapshotRO) {
        CheckSemiJoinIsolation(/*newRbo=*/false, StreamLookup, SnapshotRO);
    }

    Y_UNIT_TEST_QUAD(NewRbo, StreamLookup, SnapshotRO) {
        CheckSemiJoinIsolation(/*newRbo=*/true, StreamLookup, SnapshotRO);
    }
}

} // namespace NKikimr::NKqp
