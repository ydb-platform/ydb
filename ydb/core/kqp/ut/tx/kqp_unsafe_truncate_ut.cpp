#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/executor_thread.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <type_traits>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;

namespace {

constexpr const char* TablePath = "/Root/UnsafeTruncateTable";
constexpr const char* IndexPath = "/Root/UnsafeTruncateTable/idx/indexImplTable";

TKikimrRunner MakeRunner(bool enableUnsafeTruncate) {
    auto settings = TKikimrSettings().SetWithSampleTables(false);
    settings.FeatureFlags.SetEnableUnsafeTruncateTable(enableUnsafeTruncate);
    return TKikimrRunner(settings);
}

struct TKqpActorCrash final : TActorRunnableItem::TImpl<TKqpActorCrash> {
    void DoRun(IActor* actor) noexcept {
        if (actor) {
            auto& context = *TlsActivationContext;
            context.ExecutorThread.UnregisterActor(&context.Mailbox, actor->SelfId());
        }
        delete this;
    }
};

template <bool UseQueryService>
using TTxControlFor = std::conditional_t<UseQueryService, NYdb::NQuery::TTxControl, NYdb::NTable::TTxControl>;

template <bool UseQueryService>
using TExecuteQuerySettingsFor = std::conditional_t<UseQueryService,
    NYdb::NQuery::TExecuteQuerySettings, NYdb::NTable::TExecDataQuerySettings>;

template <bool UseQueryService>
auto GetClient(TKikimrRunner& kikimr, const TString& authToken = {}) {
    if constexpr (UseQueryService) {
        return kikimr.GetQueryClient(NYdb::NQuery::TClientSettings().AuthToken(authToken));
    } else {
        return kikimr.GetTableClient(NYdb::NTable::TClientSettings().AuthToken(authToken));
    }
}

// Table Service requires an explicit transaction control for data queries.
template <bool UseQueryService>
auto AutoCommit() {
    if constexpr (UseQueryService) {
        return NYdb::NQuery::TTxControl::NoTx();
    } else {
        return NYdb::NTable::TTxControl::BeginTx().CommitTx();
    }
}

template <typename TSession>
auto ExecuteQuery(TSession& session, const TString& sql,
    const TTxControlFor<std::is_same_v<TSession, NYdb::NQuery::TSession>>& txControl,
    const TExecuteQuerySettingsFor<std::is_same_v<TSession, NYdb::NQuery::TSession>>& settings = {})
{
    if constexpr (std::is_same_v<TSession, NYdb::NQuery::TSession>) {
        return session.ExecuteQuery(sql, txControl, settings);
    } else {
        return session.ExecuteDataQuery(sql, txControl, settings);
    }
}

template <typename TSession>
auto ExecuteSchemeQuery(TSession& session, const TString& sql) {
    if constexpr (std::is_same_v<TSession, NYdb::NQuery::TSession>) {
        return session.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx());
    } else {
        return session.ExecuteSchemeQuery(sql);
    }
}

TString CountQuery() {
    return Sprintf("SELECT COUNT(*) AS cnt FROM `%s`;", TablePath);
}

TString UnsafeTruncateQuery(bool enablePragma = true) {
    return Sprintf(R"(
        PRAGMA kikimr.EnableUnsafeTruncateTable = "%s";
        TRUNCATE TABLE `%s` WITH (unsafe = true);
    )", enablePragma ? "true" : "false", TablePath);
}

template <typename TSession>
void CheckTruncateCache(TSession& session,
    const TTxControlFor<std::is_same_v<TSession, NYdb::NQuery::TSession>>& txControl,
    bool fromCache, const TString& query = UnsafeTruncateQuery())
{
    constexpr bool useQueryService = std::is_same_v<TSession, NYdb::NQuery::TSession>;
    TExecuteQuerySettingsFor<useQueryService> settings;
    if constexpr (useQueryService) {
        settings.StatsMode(NYdb::NQuery::EStatsMode::Basic);
    } else {
        settings.KeepInQueryCache(true).CollectQueryStats(NYdb::NTable::ECollectQueryStatsMode::Basic);
    }

    auto result = ExecuteQuery(session, query, txControl, settings).ExtractValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    UNIT_ASSERT(result.GetStats());
    auto compilation = result.GetStats()->GetCompilation();
    UNIT_ASSERT(compilation);
    UNIT_ASSERT_VALUES_EQUAL(compilation->IsFromCache(), fromCache);
}

void RefillOneRow(NYdb::NQuery::TSession& session) {
    auto result = session.ExecuteQuery(R"(
        UPSERT INTO `/Root/UnsafeTruncateTable` (Key) VALUES (1u);
    )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

template <typename TResult>
ui64 ReadCount(const TResult& result) {
    auto parser = result.GetResultSetParser(0);
    UNIT_ASSERT(parser.TryNextRow());
    return parser.ColumnParser("cnt").GetUint64();
}

template <typename TSession>
void CreateAndFill(TSession& session) {
    using TTxControl = TTxControlFor<std::is_same_v<TSession, NYdb::NQuery::TSession>>;
    auto create = ExecuteSchemeQuery(session, Sprintf(R"(
        CREATE TABLE `%s` (
            Key Uint64,
            Value String,
            PRIMARY KEY (Key)
        );
    )", TablePath)).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

    auto fill = ExecuteQuery(session, Sprintf(R"(
        UPSERT INTO `%s` (Key, Value) VALUES (1u, "one"), (2u, "two"), (3u, "three");
    )", TablePath), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());
}

template <typename TSession>
ui64 CountRows(TSession& session) {
    using TTxControl = TTxControlFor<std::is_same_v<TSession, NYdb::NQuery::TSession>>;
    auto result = ExecuteQuery(session, CountQuery(), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    return ReadCount(result);
}

template <typename TSession>
ui64 CountOf(TSession& session, const TString& path) {
    using TTxControl = TTxControlFor<std::is_same_v<TSession, NYdb::NQuery::TSession>>;
    auto result = ExecuteQuery(session, Sprintf("SELECT COUNT(*) AS cnt FROM `%s`;", path.c_str()),
        TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    return ReadCount(result);
}

void SplitShard(TKikimrRunner& kikimr, const TString& path, ui64 shard, ui64 splitKey) {
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    TControlBoard::SetValue(-1, runtime.GetAppData().Icb->SchemeShardControls.SplitMergePartCountLimit);

    auto sender = runtime.AllocateEdgeActor();

    auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
    request->Record.SetExecTimeoutPeriod(Max<ui64>());
    auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
    auto& desc = *tx.MutableSplitMergeTablePartitions();
    desc.SetTablePath(path);
    desc.AddSourceTabletId(shard);
    desc.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetUint64(splitKey);

    runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()), 0, true);
    auto status = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
    UNIT_ASSERT_VALUES_EQUAL(status->Get()->Record.GetStatus(),
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress);
    const ui64 txId = status->Get()->Record.GetTxId();

    auto notify = MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>();
    notify->Record.SetTxId(txId);
    const auto schemeShard = NKikimr::Tests::ChangeStateStorage(
        NKikimr::Tests::SchemeRoot, kikimr.GetTestServer().GetSettings().Domain);
    runtime.SendToPipe(schemeShard, sender, notify.Release(), 0, GetPipeConfigWithRetries());
    runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(sender);
}

void MergeShards(TKikimrRunner& kikimr, const TString& path, ui64 left, ui64 right) {
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    TControlBoard::SetValue(-1, runtime.GetAppData().Icb->SchemeShardControls.SplitMergePartCountLimit);

    auto sender = runtime.AllocateEdgeActor();

    auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
    request->Record.SetExecTimeoutPeriod(Max<ui64>());
    auto& tx = *request->Record.MutableTransaction()->MutableModifyScheme();
    tx.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
    auto& desc = *tx.MutableSplitMergeTablePartitions();
    desc.SetTablePath(path);
    desc.AddSourceTabletId(left);
    desc.AddSourceTabletId(right);

    runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()), 0, true);
    auto status = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
    UNIT_ASSERT_VALUES_EQUAL(status->Get()->Record.GetStatus(),
        TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress);

    auto notify = MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>();
    notify->Record.SetTxId(status->Get()->Record.GetTxId());
    const auto schemeShard = NKikimr::Tests::ChangeStateStorage(
        NKikimr::Tests::SchemeRoot, kikimr.GetTestServer().GetSettings().Domain);
    runtime.SendToPipe(schemeShard, sender, notify.Release(), 0, GetPipeConfigWithRetries());
    runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(sender);
}

ui64 GetSchemaVersion(TKikimrRunner& kikimr, const TString& path) {
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    const auto describe = DescribeTable(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), path);
    return describe.GetPathDescription().GetTable().GetTableSchemaVersion();
}

template <typename TSession>
void ExecDdl(TSession& session, const TString& sql) {
    auto result = ExecuteSchemeQuery(session, sql).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

template <typename TSession>
void CreateIndexedTable(TSession& session) {
    ExecDdl(session, R"(
        CREATE TABLE `/Root/UnsafeTruncateTable` (
            Key Uint64, Value String, PRIMARY KEY (Key), INDEX idx GLOBAL ON (Value)
        );
    )");
}

template <typename TSession>
void FillIndexedTable(TSession& session) {
    using TTxControl = TTxControlFor<std::is_same_v<TSession, NYdb::NQuery::TSession>>;
    const TString upsert = R"(UPSERT INTO `/Root/UnsafeTruncateTable` (Key, Value) VALUES (1u, "one"), (2u, "two");)";
    auto fill = ExecuteQuery(session, upsert, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_C(fill.IsSuccess(), fill.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(CountOf(session, IndexPath), 2u);
}

// Uint64 keys spread over the whole domain, so UNIFORM_PARTITIONS puts one row on each shard.
// A truncate that only reached the first shard would leave the other three rows behind.
constexpr ui64 ShardKeys[] = {
    1ull,
    4611686018427387904ull,  // 2^62
    9223372036854775808ull,  // 2^63
    13835058055282163712ull, // 3 * 2^62
};

template <typename TSession>
void CreateAndFillSharded(TSession& session) {
    using TTxControl = TTxControlFor<std::is_same_v<TSession, NYdb::NQuery::TSession>>;
    ExecDdl(session, Sprintf(R"(
        CREATE TABLE `%s` (
            Key Uint64,
            Value String,
            PRIMARY KEY (Key)
        ) WITH (
            UNIFORM_PARTITIONS = 4
        );
    )", TablePath));

    TStringBuilder values;
    for (size_t i = 0; i < Y_ARRAY_SIZE(ShardKeys); ++i) {
        values << (i ? ", " : "") << "(" << ShardKeys[i] << "ul, \"v" << i << "\")";
    }

    auto fill = ExecuteQuery(session, Sprintf("UPSERT INTO `%s` (Key, Value) VALUES %s;",
        TablePath, values.c_str()), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());
}

} // namespace

Y_UNIT_TEST_SUITE(KqpUnsafeTruncate) {

    Y_UNIT_TEST_QUAD(ClientModificationsDisabled, UseQueryService, MixedQuery) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);

        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateAndFill(session); });

        TString query = UnsafeTruncateQuery();
        if constexpr (MixedQuery) {
            query += CountQuery();
        }

        auto& featureFlags = kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags;
        featureFlags.SetEnableClientModifications(false);

        auto rejected = kikimr.RunCall([&] {
            return ExecuteQuery(session, query, AutoCommit<UseQueryService>()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), EStatus::PRECONDITION_FAILED,
            rejected.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "Client data writes are disabled");
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 3u);

        featureFlags.SetEnableClientModifications(true);

        auto allowed = kikimr.RunCall([&] {
            return ExecuteQuery(session, query, AutoCommit<UseQueryService>()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(allowed.GetStatus(), EStatus::SUCCESS, allowed.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 0u);
    }

    Y_UNIT_TEST_TWIN(FeatureFlagDisabled, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ false);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS,
            "unsafe truncate must be rejected while the feature flag is off");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "disabled");

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    Y_UNIT_TEST_TWIN(FeatureFlagAndPragmaDisabled, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ false);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, UnsafeTruncateQuery(/* enablePragma */ false),
            AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "disabled");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    Y_UNIT_TEST_TWIN(PragmaDisabled, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, UnsafeTruncateQuery(/* enablePragma */ false),
            AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            "requires PRAGMA kikimr.EnableUnsafeTruncateTable");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    Y_UNIT_TEST_TWIN(UnknownSettingRejected, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, Sprintf(
            "PRAGMA kikimr.EnableUnsafeTruncateTable = \"true\"; "
            "TRUNCATE TABLE `%s` WITH (nonsense = true);", TablePath), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unknown TRUNCATE TABLE setting");
    }

    // The plain statement still goes through SchemeShard exactly as before.
    Y_UNIT_TEST_TWIN(PlainTruncateStillWorks, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteSchemeQuery(session, Sprintf(
            "PRAGMA kikimr.EnableUnsafeTruncateTable = \"true\"; "
            "TRUNCATE TABLE `%s`;", TablePath)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    Y_UNIT_TEST_TWIN(WipesTable, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    Y_UNIT_TEST_TWIN(CachedTruncateNoTx, CompileCacheV2) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        settings.FeatureFlags.SetEnableCompileCacheV2(CompileCacheV2);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = client.GetSession().GetValueSync().GetSession();

        CreateIndexedTable(session);
        for (bool fromCache : {false, true}) {
            FillIndexedTable(session);
            UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 2u);
            CheckTruncateCache(session, NYdb::NQuery::TTxControl::NoTx(), fromCache);
            UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
            UNIT_ASSERT_VALUES_EQUAL(CountOf(session, IndexPath), 0u);
        }
    }

    Y_UNIT_TEST_QUAD(CachedTruncateSurvivesRollback, UseQueryService, CompileCacheV2) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        settings.FeatureFlags.SetEnableCompileCacheV2(CompileCacheV2);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();

        CreateIndexedTable(session);
        for (bool fromCache : {false, true}) {
            FillIndexedTable(session);

            auto before = ExecuteQuery(session, CountQuery(), TTxControl::BeginTx()).ExtractValueSync();
            UNIT_ASSERT_C(before.IsSuccess(), before.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(ReadCount(before), 2u);
            auto tx = before.GetTransaction();
            UNIT_ASSERT(tx);
            CheckTruncateCache(session, TTxControl::Tx(*tx), fromCache);
            auto rollback = tx->Rollback().ExtractValueSync();
            UNIT_ASSERT_C(rollback.IsSuccess(), rollback.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
            UNIT_ASSERT_VALUES_EQUAL(CountOf(session, IndexPath), 0u);
        }
    }

    Y_UNIT_TEST_TWIN(CacheInvalidatedOnSchemaChange, UseQueryService) {
        auto kikimr = MakeRunner(true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        CheckTruncateCache(session, AutoCommit<UseQueryService>(), false);
        CheckTruncateCache(session, AutoCommit<UseQueryService>(), true);
        ExecDdl(session, "ALTER TABLE `/Root/UnsafeTruncateTable` ADD COLUMN Extra Int32;");
        CheckTruncateCache(session, AutoCommit<UseQueryService>(), false);
        CheckTruncateCache(session, AutoCommit<UseQueryService>(), true);
        ExecDdl(session, "DROP TABLE `/Root/UnsafeTruncateTable`;");
        CreateAndFill(session);
        CheckTruncateCache(session, AutoCommit<UseQueryService>(), false);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    Y_UNIT_TEST_TWIN(PreparedTruncateCannotWipeReplacement, CompileCacheV2) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        settings.FeatureFlags.SetEnableCompileCacheV2(CompileCacheV2);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRboPreCboSnapshot(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<false>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);
        auto prepared = session.PrepareDataQuery(UnsafeTruncateQuery()).ExtractValueSync();
        UNIT_ASSERT_C(prepared.IsSuccess(), prepared.GetIssues().ToString());
        auto query = prepared.GetQuery();
        auto first = query.Execute(AutoCommit<false>()).ExtractValueSync();
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);

        ExecDdl(session, "DROP TABLE `/Root/UnsafeTruncateTable`;");
        CreateAndFill(session);
        auto stale = query.Execute(AutoCommit<false>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(stale.GetStatus(), EStatus::NOT_FOUND, stale.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    Y_UNIT_TEST(MixedTruncateCannotBePreparedByText) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        settings.FeatureFlags.SetEnableCompileCacheV2(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<false>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        const auto prepared = session.PrepareDataQuery(UnsafeTruncateQuery() + CountQuery()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(prepared.GetStatus(), EStatus::UNSUPPORTED, prepared.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    Y_UNIT_TEST(CachedTruncateChecksLiveTarget) {
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] {
            CreateAndFill(session);
            CheckTruncateCache(session, AutoCommit<true>(), false);
            CheckTruncateCache(session, AutoCommit<true>(), true);
            RefillOneRow(session);
        });

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto truncate = [&] {
            return kikimr.RunCall([&] {
                return session.ExecuteQuery(UnsafeTruncateQuery(), AutoCommit<true>()).ExtractValueSync();
            });
        };
        runtime.GetAppData().FeatureFlags.SetEnableUnsafeTruncateTable(false);
        auto disabled = truncate();
        UNIT_ASSERT_VALUES_EQUAL_C(disabled.GetStatus(), EStatus::PRECONDITION_FAILED, disabled.GetIssues().ToString());
        runtime.GetAppData().FeatureFlags.SetEnableUnsafeTruncateTable(true);

        // Simulate a replacement after validation by ID and before the executer resolves the path.
        bool injected = false;
        auto observer = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([&](auto& ev) {
            for (auto& entry : ev->Get()->Request->ResultSet) {
                if (!injected && entry.RequestType == TNavigate::TEntry::ERequestType::ByPath
                    && entry.Path == SplitPath(TablePath) && entry.Status == TNavigate::EStatus::Ok) {
                    ++entry.TableId.PathId.LocalPathId;
                    injected = true;
                }
            }
        });
        auto stale = truncate();
        UNIT_ASSERT(injected);
        UNIT_ASSERT_VALUES_EQUAL_C(stale.GetStatus(), EStatus::ABORTED, stale.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(stale.GetIssues().ToString(), "Table changed");
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 1u);
    }

    Y_UNIT_TEST(TemporaryTableShadowsCachedTruncate) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetEnableTempTables(true);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableTempTablesForUser(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();

        // CREATE TEMP rejects an existing table with the same name and a different schema.
        auto local = client.GetSession().GetValueSync().GetSession();
        ExecDdl(local, "CREATE TEMP TABLE `/Root/UnsafeTruncateTable` (Key Uint64, PRIMARY KEY (Key));");

        auto permanent = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(permanent);
        CheckTruncateCache(permanent, AutoCommit<true>(), false);
        RefillOneRow(permanent);

        auto insert = local.ExecuteQuery(R"(
            UPSERT INTO `/Root/UnsafeTruncateTable` (Key) VALUES (2u), (3u);
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(local), 2u);
        CheckTruncateCache(local, AutoCommit<true>(), false);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(local), 0u);
        RefillOneRow(local);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(local), 1u);
        CheckTruncateCache(local, AutoCommit<true>(), false);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(local), 0u);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(permanent), 1u);
        CheckTruncateCache(permanent, AutoCommit<true>(), true);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(permanent), 0u);
    }

    Y_UNIT_TEST_TWIN(CachedTruncateRechecksPermissions, RevokeDescribe) {
        const TString user = "truncate-user@builtin";
        auto kikimr = MakeRunner(true);
        auto root = kikimr.GetQueryClient();
        auto admin = root.GetSession().GetValueSync().GetSession();
        CreateAndFill(admin);
        auto scheme = kikimr.GetSchemeClient(NYdb::TCommonClientSettings().AuthToken("root@builtin"));
        auto modify = [&](const TString& path, const NYdb::NScheme::TModifyPermissionsSettings& settings) {
            auto result = scheme.ModifyPermissions(path, settings).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            Tests::TClient::RefreshPathCache(kikimr.GetTestServer().GetRuntime(), path);
        };
        modify("/Root", NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(
            NYdb::NScheme::TPermissions(user, {"ydb.database.connect"})));
        WaitForProxy(kikimr, user);
        const std::string describe = "ydb.deprecated.describe_schema";
        const std::string erase = "ydb.deprecated.erase_row";
        modify(TablePath, NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(
            NYdb::NScheme::TPermissions(user, {describe, erase})));

        auto client = GetClient<true>(kikimr, user);
        auto session = client.GetSession().GetValueSync().GetSession();
        CheckTruncateCache(session, AutoCommit<true>(), false);
        CheckTruncateCache(session, AutoCommit<true>(), true);
        RefillOneRow(admin);

        modify(TablePath, NYdb::NScheme::TModifyPermissionsSettings().AddRevokePermissions(
            NYdb::NScheme::TPermissions(user, {RevokeDescribe ? describe : erase})));
        auto denied = session.ExecuteQuery(UnsafeTruncateQuery(), AutoCommit<true>()).ExtractValueSync();
        // A missing DescribeSchema hides the path during cache validation and forces recompilation.
        const auto expected = RevokeDescribe ? EStatus::SCHEME_ERROR : EStatus::ABORTED;
        UNIT_ASSERT_VALUES_EQUAL_C(denied.GetStatus(), expected, denied.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(denied.GetIssues().ToString(), RevokeDescribe ? "Cannot find table" : "AccessDenied");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(admin), 1u);
    }

    Y_UNIT_TEST_TWIN(MixedTruncateNotCached, UseQueryService) {
        auto kikimr = MakeRunner(true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);
        const TString mixed = UnsafeTruncateQuery() + CountQuery();
        CheckTruncateCache(session, AutoCommit<UseQueryService>(), false, mixed);
        CheckTruncateCache(session, AutoCommit<UseQueryService>(), false, mixed);
    }

    // The point of the whole feature: the statement runs inside T_user without aborting it.
    Y_UNIT_TEST_TWIN(InsideTransaction, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto before = ExecuteQuery(session, CountQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(before.GetStatus(), EStatus::SUCCESS, before.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(before), 3u);

        auto tx = before.GetTransaction();
        UNIT_ASSERT(tx);

        auto trunc = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        auto after = ExecuteQuery(session, CountQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(after.GetStatus(), EStatus::SUCCESS, after.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(after), 0u);

        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    // Anomaly (a): T_trunc is committed on its own, so rolling T_user back does not bring rows back.
    Y_UNIT_TEST_TWIN(SurvivesRollback, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto before = ExecuteQuery(session, CountQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(before.GetStatus(), EStatus::SUCCESS, before.GetIssues().ToString());

        auto tx = before.GetTransaction();
        UNIT_ASSERT(tx);

        auto trunc = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        auto rollback = tx->Rollback().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(rollback.GetStatus(), EStatus::SUCCESS, rollback.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    // Anomaly (b): the effect is visible outside T_user before T_user commits.
    Y_UNIT_TEST_TWIN(VisibleInConcurrentTransaction, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session1 = client.GetSession().GetValueSync().GetSession();
        auto session2 = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session1);

        auto before = ExecuteQuery(session1, CountQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(before.GetStatus(), EStatus::SUCCESS, before.GetIssues().ToString());

        auto tx = before.GetTransaction();
        UNIT_ASSERT(tx);

        auto trunc = ExecuteQuery(session1, UnsafeTruncateQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL_C(CountRows(session2), 0u,
            "the truncate must be visible to others while T_user is still open");

        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
    }

    // Everything above runs on a single shard, which takes the immediate path. From here on the
    // table has several shards, so the truncate really goes through prepare and the coordinator.
    Y_UNIT_TEST_TWIN(MultiShardWipesAllShards, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFillSharded(session);

        UNIT_ASSERT_VALUES_EQUAL_C(CountRows(session), Y_ARRAY_SIZE(ShardKeys),
            "the rows must be spread over the shards, otherwise this proves nothing");

        auto result = ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    Y_UNIT_TEST_TWIN(MultiShardInsideTransaction, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFillSharded(session);

        auto before = ExecuteQuery(session, CountQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(before.GetStatus(), EStatus::SUCCESS, before.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(before), Y_ARRAY_SIZE(ShardKeys));

        auto tx = before.GetTransaction();
        UNIT_ASSERT(tx);

        auto trunc = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        auto after = ExecuteQuery(session, CountQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(after.GetStatus(), EStatus::SUCCESS, after.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(after), 0u);

        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
    }

    // The index impl table must be wiped in the same transaction, or the table and its index
    // silently disagree. Read the impl table directly: a query through VIEW would join the empty
    // main table and report zero even if the index still held rows.
    Y_UNIT_TEST_TWIN(WithIndexWipesImplTable, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();

        ExecDdl(session, R"(
            CREATE TABLE `/Root/UnsafeTruncateIndexed` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key),
                INDEX idx GLOBAL ON (Value)
            );
        )");

        auto fill = ExecuteQuery(session, R"(
            UPSERT INTO `/Root/UnsafeTruncateIndexed` (Key, Value)
            VALUES (1u, "a"), (2u, "b"), (3u, "c");
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, "/Root/UnsafeTruncateIndexed"), 3u);
        UNIT_ASSERT_VALUES_EQUAL_C(CountOf(session, "/Root/UnsafeTruncateIndexed/idx/indexImplTable"), 3u,
            "the index must hold the rows before the truncate, otherwise this proves nothing");

        auto result = ExecuteQuery(session, R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            TRUNCATE TABLE `/Root/UnsafeTruncateIndexed` WITH (unsafe = true);
        )", AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, "/Root/UnsafeTruncateIndexed"), 0u);
        UNIT_ASSERT_VALUES_EQUAL_C(CountOf(session, "/Root/UnsafeTruncateIndexed/idx/indexImplTable"), 0u,
            "the index impl table must be wiped together with the main table");
    }

    Y_UNIT_TEST_TWIN(WithUniqueIndexInsideTransaction, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();

        ExecDdl(session, R"(
            CREATE TABLE `/Root/UnsafeTruncateTable` (
                Key Uint64,
                Value Uint64,
                PRIMARY KEY (Key),
                INDEX idx GLOBAL UNIQUE ON (Value)
            ) WITH (UNIFORM_PARTITIONS = 4);
        )");
        TStringBuilder values;
        for (size_t i = 0; i < Y_ARRAY_SIZE(ShardKeys); ++i) {
            values << (i ? ", " : "") << "(" << ShardKeys[i] << "ul, " << i + 1 << "ul)";
        }
        auto fill = ExecuteQuery(session, Sprintf("UPSERT INTO `%s` (Key, Value) VALUES %s;",
            TablePath, values.c_str()), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());
        const TString implPath = TString(TablePath) + "/idx/indexImplTable";
        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, implPath), 4u);

        auto before = ExecuteQuery(session, CountQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(before.GetStatus(), EStatus::SUCCESS, before.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(before), 4u);
        auto tx = before.GetTransaction();
        UNIT_ASSERT(tx);

        auto truncate = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(truncate.GetStatus(), EStatus::SUCCESS, truncate.GetIssues().ToString());
        for (const TString& path : {TString(TablePath), implPath}) {
            auto count = ExecuteQuery(session, Sprintf("SELECT COUNT(*) AS cnt FROM `%s`;", path.c_str()),
                TTxControl::Tx(*tx)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(count.GetStatus(), EStatus::SUCCESS, count.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(ReadCount(count), 0u);
        }
        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        // A value removed by truncate can be reused, but uniqueness must still be enforced.
        auto reuse = ExecuteQuery(session, R"(
            UPSERT INTO `/Root/UnsafeTruncateTable` (Key, Value) VALUES (7u, 1u);
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(reuse.GetStatus(), EStatus::SUCCESS, reuse.GetIssues().ToString());
        auto duplicate = ExecuteQuery(session, R"(
            UPSERT INTO `/Root/UnsafeTruncateTable` (Key, Value) VALUES (8u, 1u);
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(duplicate.GetStatus(), EStatus::PRECONDITION_FAILED,
            duplicate.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 1u);
        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, implPath), 1u);
    }

    Y_UNIT_TEST(SchemeQueryRejectsUnsafeTruncate) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = kikimr.GetTableClient();
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);
        auto result = session.ExecuteSchemeQuery(UnsafeTruncateQuery()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS,
            result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    Y_UNIT_TEST_TWIN(AsyncIndexRejected, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();

        ExecDdl(session, R"(
            CREATE TABLE `/Root/UnsafeTruncateAsync` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key),
                INDEX idx GLOBAL ASYNC ON (Value)
            );
        )");

        auto fill = ExecuteQuery(session, R"(
            UPSERT INTO `/Root/UnsafeTruncateAsync` (Key, Value) VALUES (1u, "a");
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());

        auto result = ExecuteQuery(session, R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            TRUNCATE TABLE `/Root/UnsafeTruncateAsync` WITH (unsafe = true);
        )", AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS,
            "an async index cannot be kept in sync by this operation, so it must be refused");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "synchronous");

        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, "/Root/UnsafeTruncateAsync"), 1u);
    }

    Y_UNIT_TEST_TWIN(ChangefeedRejected, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();

        ExecDdl(session, R"(
            CREATE TABLE `/Root/UnsafeTruncateCdc` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
        )");
        ExecDdl(session, R"(
            ALTER TABLE `/Root/UnsafeTruncateCdc` ADD CHANGEFEED `feed` WITH (
                MODE = 'UPDATES', FORMAT = 'JSON'
            );
        )");

        auto fill = ExecuteQuery(session, R"(
            UPSERT INTO `/Root/UnsafeTruncateCdc` (Key, Value) VALUES (1u, "a");
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());

        auto result = ExecuteQuery(session, R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            TRUNCATE TABLE `/Root/UnsafeTruncateCdc` WITH (unsafe = true);
        )", AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS,
            "wiping rows without emitting change records would silently break the feed");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "changefeed");

        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, "/Root/UnsafeTruncateCdc"), 1u);
    }

    // Anomaly (d): being a data-plane operation, it must not bump the schema version the way the
    // plain statement does. The plain form is measured too, so the check cannot pass vacuously.
    Y_UNIT_TEST_TWIN(SchemaVersionUnchanged, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        const ui64 before = GetSchemaVersion(kikimr, TablePath);

        auto unsafe = ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(unsafe.GetStatus(), EStatus::SUCCESS, unsafe.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL_C(GetSchemaVersion(kikimr, TablePath), before,
            "unsafe truncate must not touch the schema version");

        auto plain = ExecuteSchemeQuery(session, Sprintf(
            "PRAGMA kikimr.EnableUnsafeTruncateTable = \"true\"; "
            "TRUNCATE TABLE `%s`;", TablePath)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(plain.GetStatus(), EStatus::SUCCESS, plain.GetIssues().ToString());

        UNIT_ASSERT_C(GetSchemaVersion(kikimr, TablePath) > before,
            "the plain statement is expected to bump it, otherwise the check above measures nothing");
    }

    // Anomaly (c), the issuing side: T_user keeps its own locks and carries on.
    Y_UNIT_TEST_TWIN(LocksOfIssuingTransactionSurvive, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto before = ExecuteQuery(session, CountQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(before.GetStatus(), EStatus::SUCCESS, before.GetIssues().ToString());
        auto tx = before.GetTransaction();
        UNIT_ASSERT(tx);

        auto trunc = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        auto write = ExecuteQuery(session, Sprintf(
            "UPSERT INTO `%s` (Key, Value) VALUES (42u, \"after\");", TablePath),
            TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(write.GetStatus(), EStatus::SUCCESS, write.GetIssues().ToString());

        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL_C(CountRows(session), 1u,
            "the write issued after the truncate must survive it");
    }

    // Rows written earlier in the same transaction are not committed yet and, with sinks, may still
    // be sitting in the buffer actor. They must be wiped all the same: the statement forces them
    // out to the shards first, otherwise the same SQL would give a different answer depending on
    // whether a flush happened to occur.
    Y_UNIT_TEST_TWIN(UncommittedWritesAreWiped, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto begin = ExecuteQuery(session, Sprintf(
            "UPSERT INTO `%s` (Key, Value) VALUES (100u, \"uncommitted\");", TablePath),
            TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(begin.GetStatus(), EStatus::SUCCESS, begin.GetIssues().ToString());

        auto tx = begin.GetTransaction();
        UNIT_ASSERT(tx);

        auto trunc = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        auto after = ExecuteQuery(session, CountQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(after.GetStatus(), EStatus::SUCCESS, after.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(ReadCount(after), 0u,
            "the row written earlier in this very transaction must be gone too");

        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL_C(CountRows(session), 0u,
            "and it must not reappear once the transaction commits");
    }

    // The whole shape the feature exists for, in one transaction.
    Y_UNIT_TEST_TWIN(FullTransactionScenario, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto begin = ExecuteQuery(session, Sprintf(
            "UPSERT INTO `%s` (Key, Value) VALUES (10u, \"before\");", TablePath),
            TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(begin.GetStatus(), EStatus::SUCCESS, begin.GetIssues().ToString());

        auto tx = begin.GetTransaction();
        UNIT_ASSERT(tx);

        auto beforeCount = ExecuteQuery(session, CountQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(beforeCount.GetStatus(), EStatus::SUCCESS, beforeCount.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(ReadCount(beforeCount), 4u,
            "three seeded rows plus the one just written in this transaction");

        auto trunc = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        auto afterCount = ExecuteQuery(session, CountQuery(), TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(afterCount.GetStatus(), EStatus::SUCCESS, afterCount.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(afterCount), 0u);

        auto write = ExecuteQuery(session, Sprintf(
            "UPSERT INTO `%s` (Key, Value) VALUES (20u, \"after\");", TablePath),
            TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(write.GetStatus(), EStatus::SUCCESS, write.GetIssues().ToString());

        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL_C(CountRows(session), 1u,
            "only the row written after the truncate survives");
    }

    // The shape the feature exists for: writes, reads and the truncate in one query text, executed
    // in statement order. The truncate is compiled as a transaction of the data query, not through
    // the scheme path, which is what lets it sit between them at all.
    Y_UNIT_TEST_TWIN(MixedWithDataInOneQuery, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, Sprintf(R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            UPSERT INTO `%s` (Key, Value) VALUES (10u, "before");
            SELECT COUNT(*) AS cnt FROM `%s`;
            TRUNCATE TABLE `%s` WITH (unsafe = true);
            SELECT COUNT(*) AS cnt FROM `%s`;
        )", TablePath, TablePath, TablePath, TablePath), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 2u, "both SELECTs must produce a result");

        {
            auto before = result.GetResultSetParser(0);
            UNIT_ASSERT(before.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL_C(before.ColumnParser("cnt").GetUint64(), 4u,
                "the read before the truncate must see the write that precedes it");
        }
        {
            auto after = result.GetResultSetParser(1);
            UNIT_ASSERT(after.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL_C(after.ColumnParser("cnt").GetUint64(), 0u,
                "the read after the truncate must see an empty table");
        }

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    Y_UNIT_TEST_QUAD(UpdateAndUnsafeTruncateInOneQuery, UseQueryService, UseBatch) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, Sprintf(R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            %sUPDATE `%s` SET Value = "updated";
            TRUNCATE TABLE `%s` WITH (unsafe = true);
        )", UseBatch ? "BATCH " : "", TablePath, TablePath),
            TTxControl::BeginTx().CommitTx()).ExtractValueSync();

        if constexpr (UseBatch) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                "BATCH can't be used with multiple writes or reads.");
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), UseBatch ? 3u : 0u);
        auto updated = ExecuteQuery(session, Sprintf(
            "SELECT COUNT(*) AS cnt FROM `%s` WHERE Value = \"updated\";", TablePath),
            TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(updated.GetStatus(), EStatus::SUCCESS, updated.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(updated), 0u);
    }

    Y_UNIT_TEST_QUAD(UpdateAfterUnsafeTruncateInTransaction, UseQueryService, UseBatch) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto trunc = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());
        auto tx = trunc.GetTransaction();
        UNIT_ASSERT(tx);

        // Make the subsequent UPDATE observable even though the truncate emptied the table.
        auto insert = ExecuteQuery(session, Sprintf(
            "UPSERT INTO `%s` (Key, Value) VALUES (10u, \"before update\");", TablePath),
            TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());

        auto update = ExecuteQuery(session, Sprintf(
            "%sUPDATE `%s` SET Value = \"updated\";", UseBatch ? "BATCH " : "", TablePath),
            TTxControl::Tx(*tx)).ExtractValueSync();
        if constexpr (UseBatch) {
            UNIT_ASSERT_VALUES_EQUAL_C(update.GetStatus(), EStatus::PRECONDITION_FAILED, update.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(update.GetIssues().ToString(),
                "BATCH operation can be executed only in the implicit transaction mode.");
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(update.GetStatus(), EStatus::SUCCESS, update.GetIssues().ToString());
            auto commit = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
        }

        // Rejecting BATCH rolls back the user write, but cannot undo the already executed truncate.
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), UseBatch ? 0u : 1u);
        auto updated = ExecuteQuery(session, Sprintf(
            "SELECT COUNT(*) AS cnt FROM `%s` WHERE Value = \"updated\";", TablePath),
            TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(updated.GetStatus(), EStatus::SUCCESS, updated.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(updated), UseBatch ? 0u : 1u);
    }

    // Anomaly (c), the other side: everyone else's locks are broken.
    Y_UNIT_TEST_TWIN(CompetingTransactionAborted, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session1 = client.GetSession().GetValueSync().GetSession();
        auto session2 = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session1);

        // The read is what actually takes a lock on the shard: with sinks a lone UPSERT sits in the
        // buffer actor until commit, so there would be nothing for the truncate to break.
        auto competingRead = ExecuteQuery(session2, CountQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(competingRead.GetStatus(), EStatus::SUCCESS, competingRead.GetIssues().ToString());
        auto competingTx = competingRead.GetTransaction();
        UNIT_ASSERT(competingTx);

        // The write is what makes the commit reach the shard at all, so the broken lock is noticed.
        auto competingWrite = ExecuteQuery(session2, Sprintf(
            "UPSERT INTO `%s` (Key, Value) VALUES (7u, \"competing\");", TablePath),
            TTxControl::Tx(*competingTx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(competingWrite.GetStatus(), EStatus::SUCCESS, competingWrite.GetIssues().ToString());

        auto trunc = ExecuteQuery(session1, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        auto commit = competingTx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::ABORTED, commit.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL_C(CountRows(session1), 0u,
            "the aborted transaction must not have left its row behind");
    }

    // The truncate opens the transaction, so there is no lock to preserve yet and
    // PreserveLockTxIds goes out empty.
    Y_UNIT_TEST_TWIN(TruncateAsFirstStatement, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto trunc = ExecuteQuery(session, UnsafeTruncateQuery(), TTxControl::BeginTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(trunc.GetStatus(), EStatus::SUCCESS, trunc.GetIssues().ToString());

        auto tx = trunc.GetTransaction();
        if (tx) {
            auto write = ExecuteQuery(session, Sprintf(
                "UPSERT INTO `%s` (Key, Value) VALUES (1u, \"again\");", TablePath),
                TTxControl::Tx(*tx)).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(write.GetStatus(), EStatus::SUCCESS, write.GetIssues().ToString());

            auto commit = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::SUCCESS, commit.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 1u);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
        }
    }

    // A table repartitioned since it was created: the shard set the executer resolves is not the
    // one the table was born with, and every descendant must still be wiped.
    Y_UNIT_TEST_TWIN(TruncateAfterSplit, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFillSharded(session);

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto shardsBefore = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL(shardsBefore.size(), 4u);

        SplitShard(kikimr, TablePath, shardsBefore.at(0), ShardKeys[0] + 1);

        const auto shardsAfter = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL_C(shardsAfter.size(), 5u, "the split must have happened");

        auto result = ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    // Truncating an already empty table is a no-op, which is what makes a client retry after
    // UNDETERMINED safe.
    Y_UNIT_TEST_TWIN(TruncateIsIdempotent, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFillSharded(session);

        for (int i = 0; i < 3; ++i) {
            auto result = ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
        }
    }

    // A shard that has started splitting refuses everything with STATUS_OVERLOADED rather than a
    // distinctive status, and that refusal is what must send the executer back to resolve a fresh
    // shard set. Injecting the refusal directly keeps the test off any timing: forcing a real split
    // to land inside the resolve->prepare window would be inherently racy, while the code being
    // exercised - RestartOrFail, the new TxId, dropping the results of the abandoned attempt - is
    // the same either way.
    Y_UNIT_TEST_TWIN(ReResolvesWhenPrepareIsRefused, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        // Observers are only honoured while the runtime is single threaded, which in turn means
        // every client call has to go through RunCall so the runtime keeps being pumped.
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);

        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

        auto exec = [&](const TString& sql, bool inTx) {
            return kikimr.RunCall([&] {
                return ExecuteQuery(session, sql,
                    inTx ? TTxControl::BeginTx().CommitTx() : AutoCommit<UseQueryService>()).ExtractValueSync();
            });
        };

        {
            auto create = kikimr.RunCall([&] {
                return ExecuteSchemeQuery(session, Sprintf(R"(
                    CREATE TABLE `%s` (
                        Key Uint64,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        UNIFORM_PARTITIONS = 4
                    );
                )", TablePath)).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
        }

        {
            TStringBuilder values;
            for (size_t i = 0; i < Y_ARRAY_SIZE(ShardKeys); ++i) {
                values << (i ? ", " : "") << "(" << ShardKeys[i] << "ul, \"v" << i << "\")";
            }
            auto fill = exec(Sprintf("UPSERT INTO `%s` (Key, Value) VALUES %s;",
                TablePath, values.c_str()), /* inTx */ true);
            UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());
        }

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        std::atomic<int> refused{0};

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWriteResult::EventType) {
                auto* msg = ev->Get<NKikimr::NEvents::TDataEvents::TEvWriteResult>();
                if (msg && msg->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED
                    && refused.fetch_add(1) == 0)
                {
                    msg->Record.SetStatus(NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto result = exec(UnsafeTruncateQuery(), /* inTx */ false);

        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);

        UNIT_ASSERT_C(refused.load() > 0, "no prepare was refused, so no retry was exercised");
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto count = exec(CountQuery(), /* inTx */ true);
        UNIT_ASSERT_VALUES_EQUAL_C(count.GetStatus(), EStatus::SUCCESS, count.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadCount(count), 0u);
    }

    Y_UNIT_TEST_QUAD(WriteErrorStatus, UseQueryService, AfterCommit) {
        struct TErrorCase {
            NKikimrDataEvents::TEvWriteResult::EStatus ShardStatus;
            EStatus ExpectedStatus;
        };
        const TErrorCase errorCases[] = {
            {NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST, EStatus::BAD_REQUEST},
            {NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR, EStatus::INTERNAL_ERROR},
            {NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED, EStatus::CANCELLED},
            {NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED, EStatus::ABORTED},
            {NKikimrDataEvents::TEvWriteResult::STATUS_UNSPECIFIED, EStatus::INTERNAL_ERROR},
        };

        for (const auto& errorCase : errorCases) {
            auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
            settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
            TKikimrRunner kikimr(settings);
            auto client = GetClient<UseQueryService>(kikimr);
            auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            kikimr.RunCall([&] { CreateAndFillSharded(session); });

            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            bool injected = false;
            auto observer = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
                [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                    auto& record = ev->Get()->Record;
                    const auto expected = AfterCommit
                        ? NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                        : NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED;
                    if (injected || record.GetStatus() != expected) {
                        return;
                    }
                    record.SetStatus(errorCase.ShardStatus);
                    record.ClearIssues();
                    NYql::IssueToMessage(NYql::TIssue("Injected write failure"), record.AddIssues());
                    injected = true;
                });
            auto result = kikimr.RunCall([&] {
                return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
            });
            observer.Remove();

            UNIT_ASSERT(injected);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(),
                AfterCommit ? EStatus::UNDETERMINED : errorCase.ExpectedStatus, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                NKikimrDataEvents::TEvWriteResult::EStatus_Name(errorCase.ShardStatus));
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Injected write failure");
            // INTERNAL_ERROR closes the failed session; verify the data using a fresh one.
            auto checkSession = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(checkSession); }), AfterCommit ? 0u : 4u);
        }
    }

    Y_UNIT_TEST_TWIN(InvalidPrepareCoordinatorRejected, UseQueryService) {
        for (bool mismatch : {false, true}) {
            auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
            settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
            TKikimrRunner kikimr(settings);
            auto client = GetClient<UseQueryService>(kikimr);
            auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
            kikimr.RunCall([&] { CreateAndFillSharded(session); });

            auto& runtime = *kikimr.GetTestServer().GetRuntime();
            ui64 firstCoordinator = 0;
            bool injected = false;
            auto observer = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
                [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                    auto& record = ev->Get()->Record;
                    if (injected || record.GetStatus() != NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED) {
                        return;
                    }
                    if (mismatch && !firstCoordinator) {
                        UNIT_ASSERT_VALUES_EQUAL(record.DomainCoordinatorsSize(), 1);
                        firstCoordinator = record.GetDomainCoordinators(0);
                        return;
                    }
                    record.ClearDomainCoordinators();
                    if (mismatch) {
                        record.AddDomainCoordinators(firstCoordinator + 1);
                    }
                    injected = true;
                });
            auto result = kikimr.RunCall([&] {
                return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
            });
            observer.Remove();
            UNIT_ASSERT(injected);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAVAILABLE, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unable to choose a common coordinator");
            UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 4u);
        }
    }

    Y_UNIT_TEST_QUAD(ImmediateOutcomeUnknown, UseQueryService, AbortExecution) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        auto writer = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateAndFill(session); });

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        ui64 txId = 0;
        ui64 shardId = 0;
        ui64 subscription = 0;
        TActorId executer;
        size_t writes = 0;
        bool unlinked = false;
        auto observeWrites = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            auto* write = dynamic_cast<NEvents::TDataEvents::TEvWrite*>(ev->Get()->Ev.Get());
            if (!write || !write->Record.OperationsSize() || write->Record.GetOperations(0).GetType()
                != NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UNSAFE_TRUNCATE)
            {
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(write->Record.GetTxMode(), NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
            ++writes;
            txId = write->Record.GetTxId();
            shardId = ev->Get()->TabletId;
            subscription = ev->Get()->Options.SubscribeCookie;
            executer = ev->Sender;
        });
        auto observeUnlink = runtime.AddObserver<TEvPipeCache::TEvUnlink>([&](auto& ev) {
            if (ev->Sender == executer && ev->Get()->TabletId == 0) {
                unlinked = true;
            }
        });
        TBlockEvents<NEvents::TDataEvents::TEvWriteResult> completions(runtime, [&](const auto& ev) {
            return txId && ev->Get()->Record.GetTxId() == txId
                && ev->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED;
        });
        auto future = kikimr.RunInThreadPool([&] {
            return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        });
        runtime.WaitFor("immediate truncate committed, reply delayed", [&] { return !completions.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(writer); }), 0u);
        auto fill = kikimr.RunCall([&] {
            return ExecuteQuery(writer, Sprintf("UPSERT INTO `%s` (Key, Value) VALUES (4ul, 'new');", TablePath),
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());

        if constexpr (AbortExecution) {
            runtime.Send(new IEventHandle(executer, {}, new TEvKqp::TEvAbortExecution(
                NYql::NDqProto::StatusIds::CANCELLED, "Abort after immediate truncate")), 0, true);
        } else {
            runtime.Send(IEventHandle::Create(executer, {}, NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(shardId, false),
                0, subscription), 0, true);
        }
        auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNDETERMINED, result.GetIssues().ToString());
        runtime.WaitFor("executer unsubscribed", [&] { return unlinked; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(writes, 1u);
        UNIT_ASSERT_VALUES_EQUAL_C(kikimr.RunCall([&] { return CountRows(writer); }), 1u,
            "retrying an already applied truncate would erase the new row");
    }

    Y_UNIT_TEST_QUAD(RetriesUndeliveredCommitRequest, UseQueryService, Distributed) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] {
            if constexpr (Distributed) {
                CreateAndFillSharded(session);
            } else {
                CreateAndFill(session);
            }
        });

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        size_t requests = 0;
        ui64 firstTxId = 0;
        auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            ui64 txId = 0;
            if constexpr (Distributed) {
                auto* propose = dynamic_cast<TEvTxProxy::TEvProposeTransaction*>(ev->Get()->Ev.Get());
                if (!propose) {
                    return;
                }
                txId = propose->Record.GetTransaction().GetTxId();
            } else {
                auto* write = dynamic_cast<NEvents::TDataEvents::TEvWrite*>(ev->Get()->Ev.Get());
                if (!write) {
                    return;
                }
                txId = write->Record.GetTxId();
            }
            ++requests;
            if (!firstTxId) {
                firstTxId = txId;
                // Drop the commit-capable request before the pipe cache forwards it.
                runtime.Send(IEventHandle::Create(ev->Sender, {},
                    NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(ev->Get()->TabletId, true),
                    0, ev->Get()->Options.SubscribeCookie), 0, true);
                ev.Reset();
            } else {
                UNIT_ASSERT_VALUES_UNEQUAL(txId, firstTxId);
            }
        });
        auto result = kikimr.RunCall([&] {
            return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        });
        observer.Remove();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(requests, 2u);
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 0u);
    }

    Y_UNIT_TEST_QUAD(ReattachesToRestartingShard, UseQueryService, DuringCommit) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateAndFillSharded(session); });
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto shards = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), TablePath);
        const ui64 restartingShard = shards[0];
        ui64 txId = 0;
        ui64 coordinator = 0;
        TActorId executer;
        size_t proposals = 0;
        size_t attaches = 0;
        bool attached = false;
        bool planned = false;
        THashSet<ui64> prepared;
        THashSet<ui64> completed;
        auto observeForwards = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            if (auto* write = dynamic_cast<NEvents::TDataEvents::TEvWrite*>(ev->Get()->Ev.Get())) {
                if (txId) {
                    UNIT_ASSERT_VALUES_EQUAL(write->Record.GetTxId(), txId);
                }
                txId = write->Record.GetTxId();
                executer = ev->Sender;
            } else if (dynamic_cast<TEvTxProxy::TEvProposeTransaction*>(ev->Get()->Ev.Get())) {
                ++proposals;
                coordinator = ev->Get()->TabletId;
            } else if (auto* attach = dynamic_cast<TEvDataShard::TEvProposeTransactionAttach*>(ev->Get()->Ev.Get())) {
                UNIT_ASSERT_VALUES_EQUAL(attach->Record.GetTxId(), txId);
                UNIT_ASSERT_VALUES_EQUAL(attach->Record.GetTabletId(), restartingShard);
                ++attaches;
                if (attaches == 1) {
                    // The first reconnect also loses its pipe. The bounded reattach loop must
                    // survive this without proposing another truncate or cancelling this one.
                    runtime.Send(IEventHandle::Create(executer, {},
                        NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(restartingShard, true),
                        0, ev->Get()->Options.SubscribeCookie), 0, true);
                    ev.Reset();
                }
            }
        });
        auto observeAttach = runtime.AddObserver<TEvDataShard::TEvProposeTransactionAttachResult>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == txId) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetStatus(), NKikimrProto::OK);
                attached = true;
            }
        });
        auto observeStatus = runtime.AddObserver<TEvTxProxy::TEvProposeTransactionStatus>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == txId
                && ev->Get()->GetStatus() == TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusPlanned)
            {
                planned = true;
            }
        });
        TBlockEvents<NEvents::TDataEvents::TEvWriteResult> prepares(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTxId() != txId) {
                return false;
            }
            if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED) {
                prepared.insert(record.GetOrigin());
                // Leave the restarting shard PREPARED while another shard's answer is delayed.
                return !DuringCommit && record.GetOrigin() == shards[1];
            }
            if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED) {
                completed.insert(record.GetOrigin());
            }
            return false;
        });
        TBlockEvents<TEvTxProcessing::TEvPlanStep> plans(runtime, [&](const auto& ev) {
            if (DuringCommit && ev->Get()->Record.GetTabletID() == restartingShard) {
                for (const auto& tx : ev->Get()->Record.GetTransactions()) {
                    if (tx.GetTxId() == txId) {
                        return true;
                    }
                }
            }
            return false;
        });
        auto future = kikimr.RunInThreadPool([&] {
            return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        });
        runtime.WaitFor("truncate reached the phase under test", [&] {
            return prepared.size() == shards.size()
                && (!DuringCommit || (planned && completed.size() == 3 && !plans.empty()));
        }, TDuration::Seconds(30));
        if constexpr (DuringCommit) {
            // A confirmed plan no longer needs the coordinator, and a completed shard
            // no longer needs a live pipe. Neither disconnect should fail the statement.
            for (ui64 tablet : {coordinator, shards[1]}) {
                runtime.Send(IEventHandle::Create(executer, {}, NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(tablet, false),
                    0, txId), 0, true);
            }
        }
        runtime.Send(new IEventHandle(executer, {},
            new TEvDataShard::TEvProposeTransactionRestart(restartingShard, txId)), 0, true);
        runtime.Send(IEventHandle::Create(executer, {},
            NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(restartingShard, false), 0, txId), 0, true);
        runtime.WaitFor("reattached to the original prepared operation", [&] { return attached; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(attaches, 2u);
        UNIT_ASSERT(!future.HasValue());
        prepares.Stop().Unblock();
        plans.Stop().Unblock();
        auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
        observeForwards.Remove();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(proposals, 1u);
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 0u);
    }

    Y_UNIT_TEST_TWIN(IgnoresStaleAttemptEvents, UseQueryService) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateAndFillSharded(session); });

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        ui64 abandonedTxId = 0;
        size_t proposals = 0;
        THashSet<TActorId> cancelled;
        auto observeCancels = runtime.AddObserver<TEvDataShard::TEvCancelTransactionProposal>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == abandonedTxId) {
                cancelled.insert(ev->GetRecipientRewrite());
            }
        });
        auto observer = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>(
            [&](TEvTxProxy::TEvProposeTransaction::TPtr& ev) {
                using TStatus = TEvTxProxy::TEvProposeTransactionStatus;
                const ui64 txId = ev->Get()->Record.GetTransaction().GetTxId();
                ++proposals;
                if (!abandonedTxId) {
                    abandonedTxId = txId;
                    // Refuse the first attempt without letting the coordinator plan it.
                    // The duplicate arrives after the executer returns to PrepareState.
                    for (size_t i = 0; i < 2; ++i) {
                        runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                            new TStatus(TStatus::EStatus::StatusDeclined, txId, 0)), 0, true);
                    }
                    ev.Reset();
                } else {
                    UNIT_ASSERT_VALUES_UNEQUAL(txId, abandonedTxId);
                    // This time the new attempt is in ExecuteState. An old refusal must
                    // not restart it after its request has already reached the coordinator.
                    runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                        new TStatus(TStatus::EStatus::StatusDeclined, abandonedTxId, 0)), 0, true);
                    // Both subscriptions belonged to the abandoned attempt. The coordinator
                    // and these shards may also participate in the new attempt.
                    const auto& record = ev->Get()->Record;
                    for (ui64 tablet : {record.GetCoordinatorID(),
                            record.GetTransaction().GetAffectedSet(0).GetTabletId()})
                    {
                        runtime.Send(IEventHandle::Create(ev->Sender, {},
                            NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(tablet, false), 0, abandonedTxId), 0, true);
                    }
                }
            });

        auto result = kikimr.RunCall([&] {
            return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        });
        observer.Remove();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(proposals, 2u);
        runtime.WaitFor("abandoned prepares cancelled on every shard", [&] { return cancelled.size() == 4; }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 0u);
    }

    // A table that keeps repartitioning must eventually give a clear error instead of spinning:
    // every prepare is refused here, so the resolve->prepare loop runs into its attempt cap.
    Y_UNIT_TEST_TWIN(GivesUpAfterTooManyRefusals, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);

        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });

        auto exec = [&](const TString& sql, bool inTx) {
            return kikimr.RunCall([&] {
                return ExecuteQuery(session, sql,
                    inTx ? TTxControl::BeginTx().CommitTx() : AutoCommit<UseQueryService>()).ExtractValueSync();
            });
        };

        {
            auto create = kikimr.RunCall([&] {
                return ExecuteSchemeQuery(session, Sprintf(R"(
                    CREATE TABLE `%s` (
                        Key Uint64,
                        Value String,
                        PRIMARY KEY (Key)
                    ) WITH (
                        UNIFORM_PARTITIONS = 4
                    );
                )", TablePath)).ExtractValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
        }

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        std::atomic<int> refused{0};
        THashSet<ui64> attemptedTxIds;
        TVector<TInstant> attemptTimes;

        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NKikimr::NEvents::TDataEvents::TEvWriteResult::EventType) {
                auto* msg = ev->Get<NKikimr::NEvents::TDataEvents::TEvWriteResult>();
                if (msg && msg->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED) {
                    refused.fetch_add(1);
                    if (attemptedTxIds.insert(msg->Record.GetTxId()).second) {
                        attemptTimes.push_back(runtime.GetCurrentTime());
                    }
                    msg->Record.SetStatus(NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        auto result = exec(UnsafeTruncateQuery(), /* inTx */ false);
        runtime.SetObserverFunc(TTestActorRuntime::DefaultObserverFunc);

        UNIT_ASSERT_C(refused.load() > 1, "the loop must have retried, not given up at once");
        UNIT_ASSERT_VALUES_EQUAL(attemptTimes.size(), 8u);
        UNIT_ASSERT_C(attemptTimes.back() - attemptTimes.front() >= TDuration::Seconds(1),
            "persistent overload must back off instead of exhausting every attempt immediately");
        UNIT_ASSERT_VALUES_UNEQUAL(result.GetStatus(), EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "repartitioning");
    }

    Y_UNIT_TEST_TWIN(RestartAllShardsDuringCommit, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);

        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateAndFillSharded(session); });
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 4u);

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto shards = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 4u);
        const THashSet<ui64> tableShards(shards.begin(), shards.end());
        const THashSet<ui64> delayedShards{shards[2], shards[3]};
        TVector<TActorId> shardActors;
        for (ui64 shard : shards) {
            shardActors.push_back(ResolveTablet(runtime, shard));
        }

        ui64 truncateTxId = 0;
        THashSet<ui64> preparedShards;
        THashSet<ui64> completedShards;
        auto observeResults = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
            [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                const auto& record = ev->Get()->Record;
                if (!tableShards.contains(record.GetOrigin())) {
                    return;
                }
                if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED) {
                    if (!truncateTxId) {
                        truncateTxId = record.GetTxId();
                    }
                    UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), truncateTxId);
                    preparedShards.insert(record.GetOrigin());
                } else if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                    && record.GetTxId() == truncateTxId)
                {
                    completedShards.insert(record.GetOrigin());
                }
            });

        // Hold the commit decision at half of the shards. The other half must durably
        // complete the truncate before any tablet is restarted.
        THashSet<ui64> blockedShards;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> blockedPlans(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (delayedShards.contains(record.GetTabletID())) {
                for (const auto& tx : record.GetTransactions()) {
                    if (truncateTxId && tx.GetTxId() == truncateTxId) {
                        blockedShards.insert(record.GetTabletID());
                        return true;
                    }
                }
            }
            return false;
        });

        auto truncateFuture = kikimr.RunInThreadPool([&] {
            return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        });
        runtime.WaitFor("half of the shards committed unsafe truncate", [&] {
            return completedShards.size() == 2 && blockedShards.size() == 2;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(preparedShards.size(), shards.size());
        for (ui64 shard : delayedShards) {
            UNIT_ASSERT(!completedShards.contains(shard));
        }
        UNIT_ASSERT(!truncateFuture.HasValue());

        THashSet<ui64> rebootedShards;
        auto observeBoots = runtime.AddObserver<TEvTablet::TEvBoot>([&](TEvTablet::TEvBoot::TPtr& ev) {
            const ui64 shard = ev->Get()->TabletID;
            if (tableShards.contains(shard)) {
                rebootedShards.insert(shard);
            }
        });

        // Synchronous sends kill every old actor before any shard can resume processing.
        for (const auto& actor : shardActors) {
            runtime.Send(new IEventHandle(actor, TActorId(), new TEvents::TEvPoison),
                actor.NodeId() - runtime.GetFirstNodeId(), /* viaActorSystem */ false);
        }
        // Discard events addressed to the old actors. The mediator must redeliver the
        // plan to the new generations; the test never retries the SQL statement.
        blockedPlans.Stop().clear();

        runtime.WaitFor("all shards rebooted and the original truncate completed", [&] {
            return rebootedShards.size() == shards.size() && completedShards.size() == shards.size();
        }, TDuration::Seconds(30));
        observeResults.Remove();
        observeBoots.Remove();

        auto truncateResult = runtime.WaitFuture(truncateFuture, TDuration::Seconds(30));
        // Losing contact after planning makes the client outcome uncertain even though
        // the shards recover and finish the already committed transaction.
        UNIT_ASSERT_VALUES_EQUAL_C(truncateResult.GetStatus(), EStatus::UNDETERMINED,
            truncateResult.GetIssues().ToString());

        auto observer = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        UNIT_ASSERT_VALUES_EQUAL_C(kikimr.RunCall([&] { return CountRows(observer); }), 0u,
            "completed shards must stay empty and prepared shards must finish the original truncate");

        TStringBuilder values;
        for (size_t i = 0; i < Y_ARRAY_SIZE(ShardKeys); ++i) {
            values << (i ? ", " : "") << "(" << ShardKeys[i] << "ul, \"after restart\")";
        }
        auto refill = kikimr.RunCall([&] {
            return ExecuteQuery(observer, Sprintf("UPSERT INTO `%s` (Key, Value) VALUES %s;",
                TablePath, values.c_str()), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(refill.GetStatus(), EStatus::SUCCESS, refill.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(kikimr.RunCall([&] { return CountRows(observer); }), 4u,
            "all restarted shards must accept new reads and writes");
    }

    Y_UNIT_TEST_QUAD(KqpLostDuringCommit, UseQueryService, CrashActors) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);

        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateAndFillSharded(session); });

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto shards = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 4u);
        const THashSet<ui64> tableShards(shards.begin(), shards.end());
        const THashSet<ui64> delayedShards{shards[2], shards[3]};

        THashMap<TActorId, TActorId> actorParents;
        TTestActorRuntime::TRegistrationObserver previousRegistration;
        previousRegistration = runtime.SetRegistrationObserverFunc(
            [&](TTestActorRuntimeBase& rt, const TActorId& parent, const TActorId& actor) {
                previousRegistration(rt, parent, actor);
                actorParents[actor] = parent;
            });
        Y_DEFER { runtime.SetRegistrationObserverFunc(previousRegistration); };

        ui64 truncateTxId = 0;
        TActorId executer;
        size_t proposals = 0;
        auto observeProposals = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>(
            [&](TEvTxProxy::TEvProposeTransaction::TPtr& ev) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTransaction().GetTxId(), truncateTxId);
                executer = ev->Sender;
                ++proposals;
            });
        THashSet<ui64> preparedShards;
        THashSet<ui64> completedShards;
        auto observeResults = runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>(
            [&](NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
                const auto& record = ev->Get()->Record;
                if (!tableShards.contains(record.GetOrigin())) {
                    return;
                }
                if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED) {
                    if (!truncateTxId) {
                        truncateTxId = record.GetTxId();
                    }
                    UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), truncateTxId);
                    preparedShards.insert(record.GetOrigin());
                } else if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED
                    && record.GetTxId() == truncateTxId)
                {
                    completedShards.insert(record.GetOrigin());
                }
            });

        // KQP sends one proposal for all participants. The mediator delivers the
        // commit decision to each shard; hold that decision at half of them.
        THashSet<ui64> blockedShards;
        TBlockEvents<TEvTxProcessing::TEvPlanStep> blockedPlans(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            if (delayedShards.contains(record.GetTabletID())) {
                for (const auto& tx : record.GetTransactions()) {
                    if (truncateTxId && tx.GetTxId() == truncateTxId) {
                        blockedShards.insert(record.GetTabletID());
                        return true;
                    }
                }
            }
            return false;
        });

        TExecuteQuerySettingsFor<UseQueryService> querySettings;
        querySettings.ClientTimeout(TDuration::Seconds(30));
        auto truncateFuture = kikimr.RunInThreadPool([&] {
            return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>(), querySettings)
                .ExtractValueSync();
        });
        runtime.WaitFor("half of the shards committed unsafe truncate", [&] {
            return completedShards.size() == 2 && blockedShards.size() == 2;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(preparedShards.size(), shards.size());
        UNIT_ASSERT_VALUES_EQUAL(proposals, 1u);
        UNIT_ASSERT(!truncateFuture.HasValue());
        UNIT_ASSERT(runtime.FindActor(executer));
        const auto sessionActor = actorParents.at(executer);
        UNIT_ASSERT_VALUES_EQUAL(runtime.FindActorName(sessionActor), "KQP_SESSION_ACTOR");

        if constexpr (CrashActors) {
            // Remove both KQP actors without invoking their cancellation or cleanup
            // handlers, as when the process hosting this query disappears.
            for (const auto& actor : {executer, sessionActor}) {
                const auto node = actor.NodeId() - runtime.GetFirstNodeId();
                runtime.Send(new IEventHandle(actor, {}, new TEvents::TEvResumeRunnable(new TKqpActorCrash()),
                    TEvents::TEvResumeRunnable::EventFlags), node, true);
            }
            runtime.WaitFor("KQP session and executer destroyed", [&] {
                return !runtime.FindActor(executer) && !runtime.FindActor(sessionActor);
            }, TDuration::Seconds(10));
        } else {
            runtime.Send(new IEventHandle(sessionActor, {}, new TEvKqp::TEvAbortExecution(
                NYql::NDqProto::StatusIds::CANCELLED, "Abort unsafe truncate during commit")),
                sessionActor.NodeId() - runtime.GetFirstNodeId(), true);
            auto result = runtime.WaitFuture(truncateFuture, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNDETERMINED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "after sending a commit request");
            UNIT_ASSERT(!runtime.FindActor(executer));
        }

        UNIT_ASSERT_VALUES_EQUAL(completedShards.size(), 2u);
        blockedPlans.Stop().Unblock();
        runtime.WaitFor("original truncate completed without its KQP executer", [&] {
            return completedShards.size() == shards.size();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(proposals, 1u);
        observeProposals.Remove();
        observeResults.Remove();

        auto observer = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        UNIT_ASSERT_VALUES_EQUAL_C(kikimr.RunCall([&] { return CountRows(observer); }), 0u,
            "losing KQP must not leave only part of the table truncated");
        TStringBuilder values;
        for (size_t i = 0; i < Y_ARRAY_SIZE(ShardKeys); ++i) {
            values << (i ? ", " : "") << "(" << ShardKeys[i] << "ul, \"after KQP loss\")";
        }
        auto refill = kikimr.RunCall([&] {
            return ExecuteQuery(observer, Sprintf("UPSERT INTO `%s` (Key, Value) VALUES %s;",
                TablePath, values.c_str()), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_VALUES_EQUAL_C(refill.GetStatus(), EStatus::SUCCESS, refill.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(observer); }), 4u);
        if constexpr (CrashActors) {
            // The lost actors cannot reply. Close the client transport after checking
            // the data, without waiting for a wall-clock deadline in simulated time.
            kikimr.RunCall([&] { kikimr.GetDriverMut()->Stop(true); });
            auto result = runtime.WaitFuture(truncateFuture, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST_TWIN(TruncateAfterMerge, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFillSharded(session);

        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto shardsBefore = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL(shardsBefore.size(), 4u);

        // UNIFORM_PARTITIONS also sets the minimum partition count, so the table cannot be merged
        // below four. Split first and merge the two halves back, which keeps it at the limit.
        SplitShard(kikimr, TablePath, shardsBefore.at(0), ShardKeys[0] + 1);

        const auto shardsSplit = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL(shardsSplit.size(), 5u);

        MergeShards(kikimr, TablePath, shardsSplit.at(0), shardsSplit.at(1));

        const auto shardsAfter = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL_C(shardsAfter.size(), 4u, "the merge must have happened");

        auto result = ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }

    Y_UNIT_TEST_TWIN(CancelledWhilePreparing, UseQueryService) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = kikimr.RunCall([&] { return client.GetSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateAndFillSharded(session); });
        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        // Every shard has stored its prepare, but KQP has not received any replies yet.
        TBlockEvents<NEvents::TDataEvents::TEvWriteResult> prepares(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED;
        });
        auto future = kikimr.RunInThreadPool([&] {
            return ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        });
        runtime.WaitFor("all shards prepared", [&] { return prepares.size() == 4; }, TDuration::Seconds(30));
        const auto executer = prepares.front()->Recipient;
        const auto txId = prepares.front()->Get()->Record.GetTxId();
        THashSet<TActorId> cancelled;
        auto observeCancels = runtime.AddObserver<TEvDataShard::TEvCancelTransactionProposal>([&](auto& ev) {
            if (ev->Get()->Record.GetTxId() == txId) {
                cancelled.insert(ev->GetRecipientRewrite());
            }
        });
        runtime.Send(new IEventHandle(executer, {}, new TEvKqp::TEvAbortExecution(
            NYql::NDqProto::StatusIds::CANCELLED, "Abort during prepare")), 0, true);
        auto result = runtime.WaitFuture(future, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::CANCELLED, result.GetIssues().ToString());
        runtime.WaitFor("every outstanding prepare cancelled", [&] { return cancelled.size() == 4; }, TDuration::Seconds(30));
        prepares.Stop().clear();
        UNIT_ASSERT_VALUES_EQUAL(kikimr.RunCall([&] { return CountRows(session); }), 4u);
    }

    Y_UNIT_TEST_TWIN(MixedWithSchemeRejected, UseQueryService) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            TRUNCATE TABLE `/Root/UnsafeTruncateTable` WITH (unsafe = true);
            CREATE TABLE `/Root/UnsafeTruncateOther` (Key Uint64, PRIMARY KEY (Key));
        )", AutoCommit<UseQueryService>()).ExtractValueSync();

        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "mixed data and scheme operations");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    Y_UNIT_TEST_QUAD(SystemViewRejected, UseQueryService, RealSystemViewPaths) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        settings.FeatureFlags.SetEnableRealSystemViewPaths(RealSystemViewPaths);
        TKikimrRunner kikimr(settings);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            TRUNCATE TABLE `/Root/.sys/partition_stats` WITH (unsafe = true);
        )", AutoCommit<UseQueryService>()).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "supports row tables only");
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    // Truncating an impl table on its own is the one way this statement could produce the very
    // disagreement it goes out of its way to avoid: an empty index over a full table. The plain
    // TRUNCATE and every write refuse it, so this must too.
    Y_UNIT_TEST_TWIN(IndexImplTableRejected, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();

        ExecDdl(session, R"(
            CREATE TABLE `/Root/UnsafeTruncateImpl` (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key),
                INDEX idx GLOBAL ON (Value)
            );
        )");

        auto fill = ExecuteQuery(session, R"(
            UPSERT INTO `/Root/UnsafeTruncateImpl` (Key, Value) VALUES (1u, "a"), (2u, "b");
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(fill.GetStatus(), EStatus::SUCCESS, fill.GetIssues().ToString());

        const TString implPath = "/Root/UnsafeTruncateImpl/idx/indexImplTable";

        auto result = ExecuteQuery(session, Sprintf(
            "PRAGMA kikimr.EnableUnsafeTruncateTable = \"true\"; "
            "TRUNCATE TABLE `%s` WITH (unsafe = true);", implPath.c_str()),
            AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS,
            "wiping an index impl table alone would leave the index disagreeing with its table");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "index implementation table");

        UNIT_ASSERT_VALUES_EQUAL_C(CountOf(session, implPath), 2u, "the index must be untouched");
        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, "/Root/UnsafeTruncateImpl"), 2u);

        // The table itself still truncates, impl table included.
        auto viaTable = ExecuteQuery(session, R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            TRUNCATE TABLE `/Root/UnsafeTruncateImpl` WITH (unsafe = true);
        )", AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(viaTable.GetStatus(), EStatus::SUCCESS, viaTable.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, "/Root/UnsafeTruncateImpl"), 0u);
        UNIT_ASSERT_VALUES_EQUAL(CountOf(session, implPath), 0u);
    }

    Y_UNIT_TEST_TWIN(MissingTableMatchesDelete, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto erase = ExecuteQuery(session, R"(
            DELETE FROM `/Root/MissingTable` ON SELECT CAST(1 AS Uint64) AS Key;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        auto truncate = ExecuteQuery(session, R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            TRUNCATE TABLE `/Root/MissingTable` WITH (unsafe = true);
        )", AutoCommit<UseQueryService>()).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(erase.GetStatus(), EStatus::SCHEME_ERROR, erase.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(truncate.GetStatus(), erase.GetStatus(), truncate.GetIssues().ToString());
        const TString expected = "Cannot find table 'db.[/Root/MissingTable]' because it does not exist "
            "or you do not have access permissions.";
        UNIT_ASSERT_STRING_CONTAINS(erase.GetIssues().ToString(), expected);
        UNIT_ASSERT_STRING_CONTAINS(truncate.GetIssues().ToString(), expected);
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 3u);
    }

    Y_UNIT_TEST_QUAD(AclMatchesDelete, UseQueryService, HasDescribeSchema) {
        using TTxControl = TTxControlFor<UseQueryService>;
        for (bool hasEraseRow : {false, true}) {
            const TString user = "truncate-user@builtin";
            auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
            auto admin = GetClient<UseQueryService>(kikimr).GetSession().GetValueSync().GetSession();
            CreateAndFill(admin);

            auto grant = [&](const TString& path, const std::vector<std::string>& rights) {
                auto driver = NYdb::TDriver(NYdb::TDriverConfig()
                    .SetEndpoint(kikimr.GetEndpoint()).SetDatabase("/Root").SetAuthToken("root@builtin"));
                auto schemeClient = NYdb::NScheme::TSchemeClient(driver);
                auto result = schemeClient.ModifyPermissions(path,
                    NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(
                        NYdb::NScheme::TPermissions(user, rights))).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                Tests::TClient::RefreshPathCache(kikimr.GetTestServer().GetRuntime(), path);
            };
            grant("/Root", {"ydb.database.connect"});
            WaitForProxy(kikimr, user);
            std::vector<std::string> rights;
            if constexpr (HasDescribeSchema) {
                rights.emplace_back("ydb.deprecated.describe_schema");
            }
            if (hasEraseRow) {
                rights.emplace_back("ydb.deprecated.erase_row");
            }
            grant(TablePath, rights);

            auto client = GetClient<UseQueryService>(kikimr, user);
            auto session = client.GetSession().GetValueSync().GetSession();
            // DELETE ON with literal keys needs EraseRow without requiring SelectRow.
            auto erase = ExecuteQuery(session, Sprintf(
                "DELETE FROM `%s` ON SELECT CAST(1 AS Uint64) AS Key;", TablePath),
                TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            const auto expectedStatus = !HasDescribeSchema ? EStatus::SCHEME_ERROR
                : hasEraseRow ? EStatus::SUCCESS : EStatus::ABORTED;
            UNIT_ASSERT_VALUES_EQUAL_C(erase.GetStatus(), expectedStatus, erase.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(CountRows(admin), erase.IsSuccess() ? 2u : 3u);

            auto truncate = ExecuteQuery(session, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(truncate.GetStatus(), erase.GetStatus(), truncate.GetIssues().ToString());
            if (!HasDescribeSchema || !hasEraseRow) {
                const TString expected = !HasDescribeSchema
                    ? Sprintf("Cannot find table 'db.[%s]' because it does not exist or you do not have access permissions.", TablePath)
                    : Sprintf("Failed to resolve table `%s` status: AccessDenied.", TablePath);
                UNIT_ASSERT_STRING_CONTAINS(erase.GetIssues().ToString(), expected);
                UNIT_ASSERT_STRING_CONTAINS(truncate.GetIssues().ToString(), expected);
            }
            UNIT_ASSERT_VALUES_EQUAL(CountRows(admin), truncate.IsSuccess() ? 0u : 3u);
        }
    }

    // Wiping a table is at least as destructive as deleting its rows, so the statement must require
    // the same right a DELETE does. The UPSERT and the plain TRUNCATE under the same user are the
    // negative controls: if either of them were allowed, the environment would be enforcing nothing
    // and this test would measure nothing.
    Y_UNIT_TEST_TWIN(AclReaderCannotTruncate, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        const TString user = "user0@builtin";

        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableUnsafeTruncateTable(true);
        TKikimrRunner kikimr(settings);

        auto admin = GetClient<UseQueryService>(kikimr).GetSession().GetValueSync().GetSession();
        CreateAndFill(admin);

        auto grant = [&](const TString& path, const std::vector<std::string>& rights) {
            auto driver = NYdb::TDriver(NYdb::TDriverConfig()
                .SetEndpoint(kikimr.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken("root@builtin"));
            auto schemeClient = NYdb::NScheme::TSchemeClient(driver);
            auto result = schemeClient.ModifyPermissions(path,
                NYdb::NScheme::TModifyPermissionsSettings().AddGrantPermissions(
                    NYdb::NScheme::TPermissions(user, rights))).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            Tests::TClient::RefreshPathCache(kikimr.GetTestServer().GetRuntime(), path);
        };

        grant("/Root", {"ydb.database.connect"});
        WaitForProxy(kikimr, user);
        grant(TablePath, {"ydb.deprecated.describe_schema", "ydb.deprecated.select_row"});

        auto userClient = GetClient<UseQueryService>(kikimr, user);
        auto reader = userClient.GetSession().GetValueSync().GetSession();

        auto select = ExecuteQuery(reader, CountQuery(), TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(select.GetStatus(), EStatus::SUCCESS, select.GetIssues().ToString());

        auto upsert = ExecuteQuery(reader, Sprintf(
            "UPSERT INTO `%s` (Key, Value) VALUES (9u, \"x\");", TablePath),
            TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_UNEQUAL_C(upsert.GetStatus(), EStatus::SUCCESS,
            "a reader may not write, otherwise this test measures nothing");

        auto plain = ExecuteSchemeQuery(reader, Sprintf(
            "PRAGMA kikimr.EnableUnsafeTruncateTable = \"true\"; "
            "TRUNCATE TABLE `%s`;", TablePath)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(plain.GetStatus(), EStatus::UNAUTHORIZED, plain.GetIssues().ToString());

        auto unsafe = ExecuteQuery(reader, UnsafeTruncateQuery(), AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(unsafe.GetStatus(), EStatus::ABORTED, unsafe.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(unsafe.GetIssues().ToString(), "AccessDenied");

        UNIT_ASSERT_VALUES_EQUAL_C(CountRows(admin), 3u, "nothing may have been wiped");
    }

    // Several truncates interleaved with writes and reads in one query text. Each truncate gets a
    // query block of its own, so this is what would break if a block ever held anything else.
    Y_UNIT_TEST_TWIN(InterleavedTruncatesInOneQuery, UseQueryService) {
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto result = ExecuteQuery(session, Sprintf(R"(
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            UPSERT INTO `%s` (Key, Value) VALUES (10u, "a");
            TRUNCATE TABLE `%s` WITH (unsafe = true);
            UPSERT INTO `%s` (Key, Value) VALUES (20u, "b"), (21u, "b2");
            SELECT COUNT(*) AS cnt FROM `%s`;
            TRUNCATE TABLE `%s` WITH (unsafe = true);
            UPSERT INTO `%s` (Key, Value) VALUES (30u, "c");
            SELECT COUNT(*) AS cnt FROM `%s`;
        )", TablePath, TablePath, TablePath, TablePath, TablePath, TablePath, TablePath),
            AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 2u);
        {
            auto first = result.GetResultSetParser(0);
            UNIT_ASSERT(first.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL_C(first.ColumnParser("cnt").GetUint64(), 2u,
                "only the two rows written after the first truncate may be visible");
        }
        {
            auto second = result.GetResultSetParser(1);
            UNIT_ASSERT(second.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL_C(second.ColumnParser("cnt").GetUint64(), 1u,
                "only the row written after the second truncate may be visible");
        }

        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 1u);
    }

    // The path travels from the parsed statement to the executer as written, so a prefix or a bare
    // relative name has to survive the trip.
    Y_UNIT_TEST_TWIN(RelativePathIsResolved, UseQueryService) {
        using TTxControl = TTxControlFor<UseQueryService>;
        auto kikimr = MakeRunner(/* enableUnsafeTruncate */ true);
        auto client = GetClient<UseQueryService>(kikimr);
        auto session = client.GetSession().GetValueSync().GetSession();
        CreateAndFill(session);

        auto viaPrefix = ExecuteQuery(session, R"(
            PRAGMA TablePathPrefix = "/Root";
            PRAGMA kikimr.EnableUnsafeTruncateTable = "true";
            TRUNCATE TABLE `UnsafeTruncateTable` WITH (unsafe = true);
        )", AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(viaPrefix.GetStatus(), EStatus::SUCCESS, viaPrefix.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);

        auto refill = ExecuteQuery(session, Sprintf(
            R"(UPSERT INTO `%s` (Key, Value) VALUES (1u, "one"), (2u, "two");)", TablePath),
            TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(refill.GetStatus(), EStatus::SUCCESS, refill.GetIssues().ToString());

        auto bare = ExecuteQuery(session,
            "PRAGMA kikimr.EnableUnsafeTruncateTable = \"true\"; "
            "TRUNCATE TABLE `UnsafeTruncateTable` WITH (unsafe = true);",
            AutoCommit<UseQueryService>()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(bare.GetStatus(), EStatus::SUCCESS, bare.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(CountRows(session), 0u);
    }
}

} // namespace NKqp
} // namespace NKikimr
