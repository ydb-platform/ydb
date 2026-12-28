#include <ydb/core/cms/console/console.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/datashard_impl.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>

#include <algorithm>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

using NSchemeShard::TEvIndexBuilder;
namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
using TEvModifySchemeTransaction = TEvSchemeShard::TEvModifySchemeTransaction;
using TEvWriteRequest = NPQ::TEvPartitionWriter::TEvWriteRequest;
using TIndexBuildFuture = NThreading::TFuture<TExecuteQueryResult>;

constexpr char TablePath[] = "/Root/TestTable";
constexpr char IndexTablePath[] = "/Root/TestTable/idx/indexImplTable";
constexpr char RebuildIndex[] = "ALTER TABLE TestTable REBUILD INDEX idx;";
constexpr char CreateIndexedTable[] = R"(
    CREATE TABLE TestTable (Key Uint64, Tag Uint64, PRIMARY KEY (Key), INDEX idx GLOBAL SYNC ON (Tag));
)";

TKikimrSettings RebuildSettings() {
    auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
    settings.FeatureFlags.SetEnableRebuildGlobalSyncIndexes(true);
    return settings;
}

TKikimrSettings ConcurrentWritesSettings(bool streamWrite) {
    auto settings = RebuildSettings();
    auto& tableService = *settings.AppConfig.MutableTableServiceConfig();
    tableService.SetEnableIndexStreamWrite(streamWrite);
    tableService.SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    return settings;
}

TKikimrSettings ChangefeedSettings() {
    NKikimrPQ::TPQConfig pqConfig;
    pqConfig.SetEnabled(true);
    pqConfig.SetEnableProtoSourceIdInfo(true);
    pqConfig.SetTopicsAreFirstClassCitizen(true);
    pqConfig.SetRequireCredentialsInNewProtocol(false);
    pqConfig.AddClientServiceType()->SetName("data-streams");
    return RebuildSettings().SetPQConfig(pqConfig);
}

class TRebuildFixture {
public:
    explicit TRebuildFixture(const TKikimrSettings& settings = RebuildSettings())
        : Kikimr(settings)
        , QueryClient(Kikimr.GetQueryClient())
    {}

    TTestActorRuntime& Runtime() {
        return *Kikimr.GetTestServer().GetRuntime();
    }

    TExecuteQueryResult RunQuery(const TString& sql, const TTxControl& txControl = TTxControl::NoTx()) {
        return Kikimr.RunCall([&] {
            return QueryClient.ExecuteQuery(sql, txControl, NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
    }

    TExecuteQueryResult Execute(const TString& sql, const TTxControl& txControl = TTxControl::NoTx()) {
        auto result = RunQuery(sql, txControl);
        UNIT_ASSERT_C(result.IsSuccess(), sql << "\n" << result.GetIssues().ToString());
        return result;
    }

    void CheckRows(const TString& sql, const TString& expectedYson) {
        const auto result = Execute(sql);
        CompareYson(expectedYson, FormatResultSetYson(result.GetResultSet(0)));
    }

    TString ReadCreateQuery() {
        const auto result = Execute("SHOW CREATE TABLE `/Root/TestTable`;");
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        const auto ddl = parser.ColumnParser("CreateQuery").GetOptionalUtf8();
        UNIT_ASSERT(ddl);
        return TString(*ddl);
    }

    std::vector<NYdb::NTable::TIndexDescription> DescribeIndexes() {
        const auto result = Kikimr.RunCall([&] {
            auto client = Kikimr.GetTableClient();
            auto session = client.CreateSession().ExtractValueSync();
            AssertSuccessResult(session);
            return session.GetSession().DescribeTable(TablePath).ExtractValueSync();
        });
        AssertSuccessResult(result);

        return result.GetTableDescription().GetIndexDescriptions();
    }

    void CheckSchemaWithoutRebuildIndex() {
        const auto indexes = DescribeIndexes();
        UNIT_ASSERT_VALUES_EQUAL(indexes.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(indexes.front().GetIndexName(), "idx");
    }

    NKikimrScheme::TEvDescribeSchemeResult DescribeIndexTable() {
        auto result = DescribeTable(&Kikimr.GetTestServer(), Runtime().AllocateEdgeActor(), IndexTablePath);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusSuccess);
        return result;
    }

    ui64 GetSourceShard() {
        const auto shards = GetTableShards(&Kikimr.GetTestServer(), Runtime().AllocateEdgeActor(), TablePath);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        return shards.front();
    }

    TEvDataShard::TEvGetInfoResponse::TPtr GetSourceShardInfo(ui64 shard) {
        auto& runtime = Runtime();
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(shard, sender, new TEvDataShard::TEvGetInfoRequest());
        auto info = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvGetInfoResponse>(sender, TDuration::Seconds(30));
        UNIT_ASSERT(info);
        UNIT_ASSERT_VALUES_EQUAL(info->Get()->Record.UserTablesSize(), 1);
        return info;
    }

    TString ReadIndexTableOwner() {
        return DescribeIndexTable().GetPathDescription().GetSelf().GetOwner();
    }

    NYdb::TStatus ChangeTableOwner(const TString& owner) {
        auto schemeClient = Kikimr.GetSchemeClient();
        return Kikimr.RunCall([&] {
            return schemeClient.ModifyPermissions(TablePath, NYdb::NScheme::TModifyPermissionsSettings().AddChangeOwner(owner)).ExtractValueSync();
        });
    }

    TIndexBuildFuture StartIndexBuild(TString sql = RebuildIndex) {
        return Kikimr.RunInThreadPool([client = QueryClient, sql = std::move(sql)]() mutable {
            return client.ExecuteQuery(sql, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
    }

private:
    TKikimrRunner Kikimr;
    TQueryClient QueryClient;
};

bool IsRebuildPublication(const TEvModifySchemeTransaction::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    return record.TransactionSize() && record.GetTransaction(0).GetInternal() && record.GetTransaction(0).HasMoveIndex();
}

bool IsReplacementCreation(const TEvModifySchemeTransaction::TPtr& ev) {
    const auto& record = ev->Get()->Record;
    return record.TransactionSize() && record.GetTransaction(0).HasInitiateIndexBuild();
}

template <class TEv>
void WaitForIndexBuildEvent(TTestActorRuntime& runtime, const TString& description, const TBlockEvents<TEv>& events, const TIndexBuildFuture& build) {
    runtime.WaitFor(description, [&] { return !events.empty() || build.HasValue() || build.HasException(); }, TDuration::Seconds(30));
    UNIT_ASSERT_C(!events.empty(), description << ": " << build.GetValueSync().GetIssues().ToString());
}

void CheckRebuildAfterRestart(TTestActorRuntime& runtime, ui64 buildId, const TExecuteQueryResult& result) {
    // The request may lose its pipe on reboot while the same build keeps running.
    if (!result.IsSuccess()) {
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAVAILABLE, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Connection to tablet was lost");
    }

    const auto subscriber = runtime.AllocateEdgeActor();
    runtime.SendToPipe(Tests::SchemeRoot, subscriber, new TEvSchemeShard::TEvNotifyTxCompletion(buildId));
    const auto done = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvNotifyTxCompletionResult>(subscriber, TDuration::Seconds(30));
    UNIT_ASSERT(done);
    UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetTxId(), buildId);

    runtime.SendToPipe(Tests::SchemeRoot, subscriber, new TEvIndexBuilder::TEvGetRequest("/Root", buildId));
    const auto response = runtime.GrabEdgeEventRethrow<TEvIndexBuilder::TEvGetResponse>(subscriber, TDuration::Seconds(30));
    UNIT_ASSERT(response);
    UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
}

bool HasSchemaChange(const TEvWriteRequest::TPtr& ev) {
    const auto& commands = ev->Get()->Record.GetPartitionRequest().GetCmdWrite();
    return AnyOf(commands, [](const auto& cmd) { return cmd.HasSchemaChange(); });
}

void CheckChangefeedSchema(const TEvWriteRequest& event, const TString& expectedColumn, const TString& expectedIndex) {
    for (const auto& cmd : event.Record.GetPartitionRequest().GetCmdWrite()) {
        if (!cmd.HasSchemaChange()) {
            continue;
        }

        NKikimrPQClient::TDataChunk chunk;
        UNIT_ASSERT(chunk.ParseFromString(cmd.GetSchemaChange().GetData()));
        NJson::TJsonValue schema;
        UNIT_ASSERT_C(NJson::ReadJsonTree(chunk.GetData(), &schema), chunk.GetData());

        const auto& tableChanges = schema["tableChanges"].GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL_C(tableChanges.size(), 1, chunk.GetData());
        const auto& table = tableChanges.front()["table"];
        UNIT_ASSERT_C(table["columns"].Has(expectedColumn), chunk.GetData());
        const auto& indexes = table["indexes"].GetMapSafe();
        UNIT_ASSERT_VALUES_EQUAL_C(indexes.size(), 1, chunk.GetData());
        UNIT_ASSERT_C(indexes.contains(expectedIndex), chunk.GetData());
    }
}

} // namespace

Y_UNIT_TEST_SUITE(KqpRebuildSyncIndex) {
    void CheckPartialWritesDuringBackfill(bool streamIndex, bool upsert, bool rebuild) {
        auto settings = ConcurrentWritesSettings(streamIndex);
        settings.FeatureFlags.SetEnableRebuildGlobalSyncIndexes(rebuild);
        TRebuildFixture test(settings);
        auto& runtime = test.Runtime();
        test.Execute(R"(
            CREATE TABLE TestTable (
                k1 Int64, k2 Int64, d Int64 DEFAULT 42, p Int64,
                PRIMARY KEY (k1, k2)
            );
        )");
        constexpr char addIndex[] = "ALTER TABLE TestTable ADD INDEX idx GLOBAL SYNC ON (k1) COVER (d, p);";
        ui64 originalId = 0;
        if (rebuild) {
            test.Execute(addIndex);
            originalId = test.DescribeIndexTable().GetPathId();
        }
        test.Execute("INSERT INTO TestTable (k1, k2, d, p) VALUES (1, 1, 7, 10);");

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> backfill(runtime);
        Y_DEFER { backfill.Stop().Unblock(); };
        auto build = test.StartIndexBuild(rebuild ? RebuildIndex : addIndex);
        WaitForIndexBuildEvent(runtime, "index snapshot scan", backfill, build);

        // The replacement is empty. Existence and insert-only defaults must follow the base table.
        if (upsert) {
            test.Execute("UPSERT INTO TestTable (k1, k2, p) VALUES (1, 1, 20), (1, 2, 30);");
        } else {
            test.Execute("UPDATE TestTable ON (k1, k2, p) VALUES (1, 1, 20), (1, 2, 30);");
        }
        const TString expected = upsert ? R"([[[1];[1];[7];[20]];[[1];[2];[42];[30]]])" : R"([[[1];[1];[7];[20]]])";
        const TString readIndex = R"(SELECT k1, k2, d, p FROM `/Root/TestTable/idx/indexImplTable` ORDER BY k1, k2;)";
        test.CheckRows("SELECT k1, k2, d, p FROM TestTable ORDER BY k1, k2;", expected);
        if (rebuild) {
            test.CheckRows(readIndex, expected);
        }

        backfill.Stop().Unblock();
        AssertSuccessResult(runtime.WaitFuture(build));
        if (rebuild) {
            UNIT_ASSERT_UNEQUAL(test.DescribeIndexTable().GetPathId(), originalId);
        }
        test.CheckRows(readIndex, expected);
    }

    Y_UNIT_TEST_QUAD(RebuildWithPartialWritesOnPrimaryKey, StreamIndex, Upsert) {
        CheckPartialWritesDuringBackfill(StreamIndex, Upsert, true);
    }

    Y_UNIT_TEST_TWIN(AddGlobalSyncWithPartialWritesOnPrimaryKey, Upsert) {
        CheckPartialWritesDuringBackfill(true, Upsert, false);
    }

    Y_UNIT_TEST_TWIN(RebuildWithConcurrentWrites, StreamWrite) {
        TRebuildFixture test(ConcurrentWritesSettings(StreamWrite));
        auto& runtime = test.Runtime();

        test.Execute(R"(
            CREATE TABLE TestTable (
                Key Uint64 NOT NULL,
                Tag Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key),
                INDEX idx GLOBAL SYNC ON (Tag) COVER (Value)
            );
        )");
        test.Execute(R"(
            UPSERT INTO TestTable (Key, Tag, Value) VALUES
                (1u, 10u, "old"), (2u, 10u, "delete"), (3u, 10u, "cover"), (4u, 20u, "keep");
        )");

        const auto originalId = test.DescribeIndexTable().GetPathId();
        const auto originalDdl = test.ReadCreateQuery();
        const auto originalIndexes = test.DescribeIndexes();
        UNIT_ASSERT_VALUES_EQUAL(originalIndexes.size(), 1u);
        UNIT_ASSERT_STRING_CONTAINS(originalDdl, "INDEX `idx` GLOBAL SYNC");

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> backfill(runtime);
        TBlockEvents<TEvModifySchemeTransaction> publish(runtime, IsRebuildPublication);
        Y_DEFER {
            backfill.Stop().Unblock();
            publish.Stop().Unblock();
        };

        auto rebuild = test.StartIndexBuild();
        WaitForIndexBuildEvent(runtime, "rebuild snapshot scan", backfill, rebuild);
        const auto buildId = backfill.front()->Get()->Record.GetId();
        test.CheckSchemaWithoutRebuildIndex();

        const auto snapshotRW = TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx();
        test.Execute(R"(UPDATE TestTable SET Tag = 20u, Value = "moved" WHERE Key = 1u;)", snapshotRW);
        test.Execute("DELETE FROM TestTable WHERE Key = 2u;", snapshotRW);
        test.Execute(R"(UPDATE TestTable SET Value = "covered" WHERE Key = 3u;)");
        test.Execute(R"(INSERT INTO TestTable (Key, Tag, Value) VALUES (5u, 10u, "inserted");)");
        backfill.Stop().Unblock();

        WaitForIndexBuildEvent(runtime, "rebuild publication", publish, rebuild);

        UNIT_ASSERT_VALUES_EQUAL(test.DescribeIndexTable().GetPathId(), originalId);
        UNIT_ASSERT_VALUES_EQUAL(test.ReadCreateQuery(), originalDdl);
        const auto indexes = test.DescribeIndexes();
        UNIT_ASSERT(std::is_permutation(indexes.begin(), indexes.end(), originalIndexes.begin(), originalIndexes.end()));
        test.CheckRows(R"(SELECT Key, COALESCE(Value, "") FROM TestTable VIEW idx WHERE Tag = 10u ORDER BY Key;)",
            R"([[3u;"covered"];[5u;"inserted"]])");

        const auto& move = publish.front()->Get()->Record.GetTransaction(0).GetMoveIndex();
        const auto privateView = test.RunQuery(TStringBuilder() << "SELECT Key FROM TestTable VIEW `" << move.GetSrcPath() << "` WHERE Tag = 10u;");
        UNIT_ASSERT_C(!privateView.IsSuccess(), "The replacement index is readable before publication");
        UNIT_ASSERT_STRING_CONTAINS(privateView.GetIssues().ToString(), "is not ready to use");

        test.Execute(R"(UPDATE TestTable SET Tag = 30u, Value = "late" WHERE Key = 5u;)");
        test.CheckRows(R"(SELECT Key, COALESCE(Value, "") FROM TestTable VIEW idx WHERE Tag = 30u;)", R"([[5u;"late"]])");
        test.CheckRows(R"(SELECT Key FROM TestTable VIEW idx WHERE Tag = 10u;)", R"([[3u]])");
        if constexpr (StreamWrite) {
            publish.Stop().Unblock();
        } else {
            const auto moveId = publish.front()->Get()->Record.GetTxId();
            NKikimrTxDataShard::TFlatSchemeTransaction latestMove;
            TBlockEvents<TEvDataShard::TEvProposeTransaction> shardMove(runtime, [&](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (record.GetTxId() != moveId || record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                    return false;
                }
                NKikimrTxDataShard::TFlatSchemeTransaction tx;
                UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
                if (!tx.HasMoveIndex()) {
                    return false;
                }
                if (tx.GetSeqNo().GetGeneration() > latestMove.GetSeqNo().GetGeneration()) {
                    latestMove.Swap(&tx);
                }
                return true;
            });
            Y_DEFER { shardMove.Stop().Unblock(); };
            publish.Stop().Unblock();
            WaitForIndexBuildEvent(runtime, "MoveIndex proposal to DataShard", shardMove, rebuild);
            const auto beforeRestart = latestMove;
            shardMove.clear();
            RestartSchemeShardAndSyncCache(runtime, TablePath);
            runtime.WaitFor("MoveIndex proposal after restart", [&] {
                return latestMove.GetSeqNo().GetGeneration() > beforeRestart.GetSeqNo().GetGeneration();
            }, TDuration::Seconds(30));
            UNIT_ASSERT(latestMove.GetMoveIndex().HasDstState());
            UNIT_ASSERT_VALUES_EQUAL(latestMove.GetMoveIndex().GetDstState(), NKikimrSchemeOp::EIndexStateReady);
            UNIT_ASSERT_VALUES_EQUAL(latestMove.GetMoveIndex().SerializeAsString(), beforeRestart.GetMoveIndex().SerializeAsString());
        }

        const auto result = runtime.WaitFuture(rebuild);
        if (StreamWrite) {
            AssertSuccessResult(result);
        } else {
            CheckRebuildAfterRestart(runtime, buildId, result);
        }

        UNIT_ASSERT_UNEQUAL(test.DescribeIndexTable().GetPathId(), originalId);
        test.CheckRows(TStringBuilder() << "SELECT COALESCE(Tag, 0ul), COALESCE(Key, 0ul), COALESCE(Value, \"\") FROM `"
            << IndexTablePath << "` ORDER BY Tag, Key;", R"([[10u;3u;"covered"];[20u;1u;"moved"];[20u;4u;"keep"];[30u;5u;"late"]])");
        test.CheckRows(R"(SELECT Key, COALESCE(Value, "") FROM TestTable VIEW idx WHERE Tag = 30u;)", R"([[5u;"late"]])");
    }

    Y_UNIT_TEST(RebuildRejectsSettingsOverride) {
        TRebuildFixture test;
        test.Execute(CreateIndexedTable);
        const auto originalId = test.DescribeIndexTable().GetPathId();
        const auto result = test.RunQuery("ALTER TABLE TestTable REBUILD INDEX idx WITH (levels = 2);");
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "does not support column or settings overrides for GLOBAL SYNC");
        UNIT_ASSERT_VALUES_EQUAL(test.DescribeIndexTable().GetPathId(), originalId);
    }

    Y_UNIT_TEST(DisablingRebuildAdmissionKeepsPersistedRebuild) {
        TRebuildFixture test;
        auto& runtime = test.Runtime();

        test.Execute(CreateIndexedTable);
        test.Execute("UPSERT INTO TestTable (Key, Tag) VALUES (1u, 10u);");
        const auto originalId = test.DescribeIndexTable().GetPathId();

        TBlockEvents<TEvModifySchemeTransaction> apply(runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() && record.GetTransaction(0).HasApplyIndexBuild();
        });
        TBlockEvents<TEvModifySchemeTransaction> publish(runtime, IsRebuildPublication);
        Y_DEFER {
            apply.Stop().Unblock();
            publish.Stop().Unblock();
        };

        auto rebuild = test.StartIndexBuild();
        WaitForIndexBuildEvent(runtime, "rebuild apply", apply, rebuild);
        const auto buildId = apply.front()->Get()->Record.GetTransaction(0).GetApplyIndexBuild().GetBuildIndexId();

        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).FeatureFlags.SetEnableRebuildGlobalSyncIndexes(false);
        }
        const auto sender = runtime.AllocateEdgeActor();
        auto config = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *config->Record.MutableConfig()->MutableFeatureFlags() = runtime.GetAppData().FeatureFlags;
        runtime.SendToPipe(Tests::SchemeRoot, sender, config.Release());
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(
            sender, TDuration::Seconds(30)));

        auto checkAdmissionDisabled = [&] {
            const auto rejected = test.RunQuery(RebuildIndex);
            UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), EStatus::PRECONDITION_FAILED, rejected.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "EnableRebuildGlobalSyncIndexes");
        };
        checkAdmissionDisabled();

        apply.clear();
        RestartSchemeShardAndSyncCache(runtime, TablePath);
        runtime.WaitFor("replayed rebuild apply", [&] { return !apply.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(
            apply.front()->Get()->Record.GetTransaction(0).GetApplyIndexBuild().GetBuildIndexId(), buildId);

        apply.Stop().Unblock();
        runtime.WaitFor("rebuild publication after disabling admission", [&] { return !publish.empty(); }, TDuration::Seconds(30));

        const auto sourceShard = test.GetSourceShard();
        const auto beforeMove = test.GetSourceShardInfo(sourceShard)->Get()->Record.GetUserTables(0).GetDescription();
        UNIT_ASSERT_VALUES_EQUAL(beforeMove.TableIndexesSize(), 2);
        const auto& indexes = beforeMove.GetTableIndexes();
        const auto& replacement = publish.front()->Get()->Record.GetTransaction(0).GetMoveIndex().GetSrcPath();
        const auto* original = FindIfPtr(indexes, [](const auto& index) { return index.GetName() == "idx"; });
        const auto* pending = FindIfPtr(indexes, [&](const auto& index) { return index.GetName() == replacement; });
        UNIT_ASSERT(original);
        UNIT_ASSERT(pending);
        UNIT_ASSERT_VALUES_EQUAL(original->GetState(), NKikimrSchemeOp::EIndexStateReady);
        UNIT_ASSERT_VALUES_EQUAL(pending->GetState(), NKikimrSchemeOp::EIndexStateWriteOnly);

        publish.Stop().Unblock();
        CheckRebuildAfterRestart(runtime, buildId, runtime.WaitFuture(rebuild));

        const auto info = test.GetSourceShardInfo(sourceShard);
        const auto* shard = dynamic_cast<const NDataShard::TDataShard*>(runtime.FindActor(info->Sender));
        UNIT_ASSERT(shard);
        const auto& shardIndexes = shard->GetUserTables().begin()->second->Indexes;
        UNIT_ASSERT_VALUES_EQUAL(shardIndexes.size(), 1u);
        const auto& published = info->Get()->Record.GetUserTables(0).GetDescription().GetTableIndexes(0);
        const TPathId publishedId(published.GetPathOwnerId(), published.GetLocalPathId());
        UNIT_ASSERT_VALUES_EQUAL(shardIndexes.at(publishedId).State, NKikimrSchemeOp::EIndexStateReady);

        RebootTablet(runtime, sourceShard, sender);
        const auto afterMove = test.GetSourceShardInfo(sourceShard)->Get()->Record.GetUserTables(0).GetDescription();
        UNIT_ASSERT_VALUES_EQUAL(afterMove.TableIndexesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(afterMove.GetTableIndexes(0).GetName(), "idx");
        UNIT_ASSERT_VALUES_EQUAL(afterMove.GetTableIndexes(0).GetState(), NKikimrSchemeOp::EIndexStateReady);
        UNIT_ASSERT_UNEQUAL(test.DescribeIndexTable().GetPathId(), originalId);
        checkAdmissionDisabled();

        test.CheckRows("SELECT Key FROM TestTable VIEW idx WHERE Tag = 10u;", "[[[1u]]]");
        test.Execute("UPDATE TestTable SET Tag = 20u WHERE Key = 1u;");
        test.CheckRows("SELECT Key FROM TestTable VIEW idx WHERE Tag = 10u;", "[]");
        test.CheckRows("SELECT Key FROM TestTable VIEW idx WHERE Tag = 20u;", "[[[1u]]]");
    }

    Y_UNIT_TEST(DescribeListsOrdinaryBuildingIndexes) {
        auto settings = ConcurrentWritesSettings(true);
        settings.FeatureFlags.SetEnableRebuildGlobalSyncIndexes(false);
        TRebuildFixture test(settings);
        auto& runtime = test.Runtime();
        test.Execute(R"(
            CREATE TABLE TestTable (
                Key Uint64,
                Tag Uint64,
                ExtraTag Uint64,
                PRIMARY KEY (Key),
                INDEX idx GLOBAL SYNC ON (Tag)
            );
        )");
        test.Execute("UPSERT INTO TestTable (Key, Tag, ExtraTag) VALUES (1u, 10u, 100u), (2u, 20u, 200u);");

        TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> backfill(runtime);
        Y_DEFER { backfill.Stop().Unblock(); };

        auto build = test.StartIndexBuild("ALTER TABLE TestTable ADD INDEX extra_idx GLOBAL SYNC ON (ExtraTag);");
        WaitForIndexBuildEvent(runtime, "new index backfill", backfill, build);
        const std::vector expected{
            NYdb::NTable::TIndexDescription::CreateGlobalIndex("idx", {"Tag"}),
            NYdb::NTable::TIndexDescription::CreateGlobalIndex("extra_idx", {"ExtraTag"}),
        };
        const auto indexes = test.DescribeIndexes();
        UNIT_ASSERT(std::is_permutation(indexes.begin(), indexes.end(), expected.begin(), expected.end()));

        const auto snapshotRW = TTxControl::BeginTx(TTxSettings::SnapshotRW()).CommitTx();
        test.Execute("DELETE FROM TestTable WHERE Key = 1u;", snapshotRW);
        test.Execute("UPDATE TestTable SET ExtraTag = 300u WHERE Key = 2u;", snapshotRW);
        backfill.Stop().Unblock();
        AssertSuccessResult(runtime.WaitFuture(build));
        test.CheckRows(R"(SELECT COALESCE(ExtraTag, 0ul), COALESCE(Key, 0ul)
            FROM `/Root/TestTable/extra_idx/indexImplTable` ORDER BY ExtraTag, Key;)", "[[300u;2u]]");
    }

    Y_UNIT_TEST(SerializesOwnerChangeWithRebuild) {
        TRebuildFixture test;
        auto& runtime = test.Runtime();
        test.Execute("CREATE TABLE TestTable (Key Uint64, Tag Uint64, PRIMARY KEY (Key));");

        const TString originalOwner = "initial-owner@builtin";
        const TString newOwner = "new-owner@builtin";
        AssertSuccessResult(test.ChangeTableOwner(originalOwner));
        test.Execute("ALTER TABLE TestTable ADD INDEX idx GLOBAL SYNC ON (Tag);");
        const auto indexOwner = test.ReadIndexTableOwner();
        UNIT_ASSERT_UNEQUAL(indexOwner, originalOwner);

        TBlockEvents<TEvModifySchemeTransaction> create(runtime, IsReplacementCreation);
        Y_DEFER { create.Stop().Unblock(); };

        auto rebuild = test.StartIndexBuild();
        WaitForIndexBuildEvent(runtime, "replacement creation", create, rebuild);
        const auto blocked = test.ChangeTableOwner(newOwner);
        UNIT_ASSERT_C(!blocked.IsSuccess(), "ChangeOwner ran between the rebuild lock and replacement creation");
        UNIT_ASSERT_STRING_CONTAINS(blocked.GetIssues().ToString(), "Cannot change table owner during a GLOBAL SYNC index rebuild");

        create.Stop().Unblock();
        AssertSuccessResult(runtime.WaitFuture(rebuild));
        UNIT_ASSERT_VALUES_EQUAL(test.ReadIndexTableOwner(), indexOwner);

        AssertSuccessResult(test.ChangeTableOwner(newOwner));
        UNIT_ASSERT_VALUES_EQUAL(test.ReadIndexTableOwner(), newOwner);
    }

    Y_UNIT_TEST_TWIN(RebuildKeepsChangefeedSchema, RejectMove) {
        TRebuildFixture test(ChangefeedSettings());
        auto& runtime = test.Runtime();
        test.Execute(CreateIndexedTable);
        test.Execute(R"(
            ALTER TABLE TestTable ADD CHANGEFEED feed WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', SCHEMA_CHANGES = TRUE);
        )");

        TBlockEvents<TEvWriteRequest> schemaChange(runtime, HasSchemaChange);
        Y_DEFER { schemaChange.Stop().Unblock(); };

        auto rejectMove = runtime.AddObserver<TEvModifySchemeTransaction>([&](auto& ev) {
            if (!RejectMove || !IsRebuildPublication(ev)) {
                return;
            }

            auto* result = new TEvSchemeShard::TEvModifySchemeTransactionResult(
                NKikimrScheme::StatusResourceExhausted, ev->Get()->Record.GetTxId(), Tests::SchemeRoot, "Injected move rejection");
            runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(), result, 0, ev->Cookie));
            ev.Reset();
        });

        const auto result = test.RunQuery(RebuildIndex);
        if (RejectMove) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Injected move rejection");
        } else {
            AssertSuccessResult(result);
        }

        test.Execute("ALTER TABLE TestTable ADD COLUMN marker Uint64;");
        runtime.WaitFor("schema change after rebuild", [&] { return !schemaChange.empty(); }, TDuration::Seconds(30));

        // The first schema event must be for the column addition.
        CheckChangefeedSchema(*schemaChange.front()->Get(), "marker", "idx");
    }
}

} // namespace NKikimr::NKqp
