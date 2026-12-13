#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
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

        const auto showCreate = [&] {
            const auto result = execute("SHOW CREATE TABLE `/Root/TestTable`;");
            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            const auto ddl = parser.ColumnParser("CreateQuery").GetOptionalUtf8();
            UNIT_ASSERT(ddl.has_value());
            return *ddl;
        };
        const auto originalDdl = showCreate();
        UNIT_ASSERT_STRING_CONTAINS(originalDdl, "INDEX `idx` GLOBAL SYNC");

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
        const auto buildId = scan.front()->Get()->Record.GetId();
        UNIT_ASSERT_VALUES_EQUAL(showCreate(), originalDdl);

        execute(R"(UPDATE TestTable SET Tag = 20u, Value = "moved" WHERE Key = 1u;)");
        execute("DELETE FROM TestTable WHERE Key = 2u;");
        execute(R"(UPDATE TestTable SET Value = "covered" WHERE Key = 3u;)");
        execute(R"(INSERT INTO TestTable (Key, Tag, Value) VALUES (5u, 10u, "inserted");)");
        scan.Stop().Unblock();

        runtime.WaitFor("rebuild publication", [&] { return !publish.empty() || rebuild.HasValue(); });
        UNIT_ASSERT_C(!publish.empty(), rebuild.GetValueSync().GetIssues().ToString());
        if (!StreamWrite) {
            publish.clear();
            RestartSchemeShardAndSyncCache(runtime, "/Root/TestTable");
            runtime.WaitFor("replayed rebuild publication", [&] { return !publish.empty(); });
        }
        UNIT_ASSERT_VALUES_EQUAL(implId(), originalId);
        UNIT_ASSERT_VALUES_EQUAL(showCreate(), originalDdl);

        const auto live = execute("SELECT Key, COALESCE(Value, \"\") FROM TestTable VIEW idx WHERE Tag = 10u ORDER BY Key;");
        CompareYson(R"([[3u;"covered"];[5u;"inserted"]])", FormatResultSetYson(live.GetResultSet(0)));

        const auto& move = publish.front()->Get()->Record.GetTransaction(0).GetMoveIndex();
        const auto privateView = run(TStringBuilder() << "SELECT Key FROM TestTable VIEW `"
            << move.GetSrcPath() << "` WHERE Tag = 10u;");
        UNIT_ASSERT_C(!privateView.IsSuccess(), "The replacement index is readable before publication");
        UNIT_ASSERT_STRING_CONTAINS(privateView.GetIssues().ToString(), "is not ready to use");

        execute(R"(UPDATE TestTable SET Tag = 30u, Value = "late" WHERE Key = 5u;)");

        publish.Stop().Unblock();
        const auto result = runtime.WaitFuture(rebuild);
        if (!StreamWrite) {
            if (!result.IsSuccess()) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::UNAVAILABLE, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Connection to tablet was lost");
            }
            // The request may lose its pipe on reboot while the same build keeps running.
            const auto subscriber = runtime.AllocateEdgeActor();
            runtime.SendToPipe(Tests::SchemeRoot, subscriber, new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion(buildId));
            const auto done = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(
                subscriber, TDuration::Seconds(30));
            UNIT_ASSERT(done);
            UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetTxId(), buildId);
            runtime.SendToPipe(Tests::SchemeRoot, subscriber, new NSchemeShard::TEvIndexBuilder::TEvGetRequest("/Root", buildId));
            const auto response = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvIndexBuilder::TEvGetResponse>(
                subscriber, TDuration::Seconds(30));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetIndexBuild().GetState(), Ydb::Table::IndexBuildState::STATE_DONE);
        } else {
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        UNIT_ASSERT_UNEQUAL(implId(), originalId);

        const auto rows = execute("SELECT COALESCE(Tag, 0ul), COALESCE(Key, 0ul), COALESCE(Value, \"\") FROM `"
            + implPath + "` ORDER BY Tag, Key;");
        CompareYson(R"([[10u;3u;"covered"];[20u;1u;"moved"];[20u;4u;"keep"];[30u;5u;"late"]])",
            FormatResultSetYson(rows.GetResultSet(0)));
        const auto published = execute("SELECT Key, COALESCE(Value, \"\") FROM TestTable VIEW idx WHERE Tag = 30u;");
        CompareYson(R"([[5u;"late"]])", FormatResultSetYson(published.GetResultSet(0)));
    }

    Y_UNIT_TEST(SerializesOwnerChangeWithRebuild) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableRebuildGlobalSyncIndexes(true);
        TKikimrRunner kikimr(settings);
        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        auto query = kikimr.GetQueryClient();
        auto scheme = kikimr.GetSchemeClient();
        const TString tablePath = "/Root/TestTable";
        const TString implPath = tablePath + "/idx/indexImplTable";
        const auto created = kikimr.RunCall([&] {
            return query.ExecuteQuery(R"(
                CREATE TABLE TestTable (Key Uint64, Tag Uint64, PRIMARY KEY (Key), INDEX idx GLOBAL SYNC ON (Tag));
            )", TTxControl::NoTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const auto sender = runtime.AllocateEdgeActor();
        const auto readOwner = [&] {
            const auto result = DescribeTable(&server, sender, implPath);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrScheme::StatusSuccess);
            return result.GetPathDescription().GetSelf().GetOwner();
        };
        const auto originalOwner = readOwner();
        const TString newOwner = "new-owner@builtin";
        const auto changeOwner = [&] {
            return kikimr.RunCall([&] {
                return scheme.ModifyPermissions(tablePath, NYdb::NScheme::TModifyPermissionsSettings().AddChangeOwner(newOwner))
                    .ExtractValueSync();
            });
        };

        TBlockEvents<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> create(runtime, [](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.TransactionSize() && record.GetTransaction(0).HasInitiateIndexBuild();
        });
        Y_DEFER { create.Stop().Unblock(); };
        auto rebuild = kikimr.RunInThreadPool([&] {
            return query.ExecuteQuery("ALTER TABLE TestTable REBUILD INDEX idx;", TTxControl::NoTx(),
                NoRetryExecuteQuerySettings()).ExtractValueSync();
        });
        runtime.WaitFor("replacement creation", [&] { return !create.empty() || rebuild.HasValue(); });
        UNIT_ASSERT_C(!create.empty(), rebuild.GetValueSync().GetIssues().ToString());
        const auto blocked = changeOwner();
        UNIT_ASSERT_C(!blocked.IsSuccess(), "ChangeOwner ran between the rebuild lock and replacement creation");
        UNIT_ASSERT_STRING_CONTAINS(blocked.GetIssues().ToString(), "Cannot change table owner during a GLOBAL SYNC index rebuild");

        create.Stop().Unblock();
        const auto rebuilt = runtime.WaitFuture(rebuild);
        UNIT_ASSERT_C(rebuilt.IsSuccess(), rebuilt.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(readOwner(), originalOwner);

        const auto changed = changeOwner();
        UNIT_ASSERT_C(changed.IsSuccess(), changed.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(readOwner(), newOwner);
    }

    Y_UNIT_TEST(RebuildKeepsChangefeedSchema) {
        NKikimrPQ::TPQConfig pqConfig;
        pqConfig.SetEnabled(true);
        pqConfig.SetEnableProtoSourceIdInfo(true);
        pqConfig.SetTopicsAreFirstClassCitizen(true);
        pqConfig.SetRequireCredentialsInNewProtocol(false);
        pqConfig.AddClientServiceType()->SetName("data-streams");
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false).SetPQConfig(pqConfig);
        settings.FeatureFlags.SetEnableRebuildGlobalSyncIndexes(true);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient();
        auto execute = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] {
                return client.ExecuteQuery(query, TTxControl::NoTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
        };
        execute(R"(
            CREATE TABLE TestTable (Key Uint64, Tag Uint64, PRIMARY KEY (Key), INDEX idx GLOBAL SYNC ON (Tag));
        )");
        execute(R"(
            ALTER TABLE TestTable ADD CHANGEFEED feed WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', SCHEMA_CHANGES = TRUE);
        )");

        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> schemaChange(runtime, [](const auto& ev) {
            for (const auto& cmd : ev->Get()->Record.GetPartitionRequest().GetCmdWrite()) {
                if (cmd.HasSchemaChange()) {
                    return true;
                }
            }
            return false;
        });
        Y_DEFER { schemaChange.Stop().Unblock(); };
        execute("ALTER TABLE TestTable REBUILD INDEX idx;");
        execute("ALTER TABLE TestTable ADD COLUMN marker Uint64;");
        runtime.WaitFor("schema change after rebuild", [&] { return !schemaChange.empty(); });

        // The first schema event must be for the column addition.
        for (const auto& cmd : schemaChange.front()->Get()->Record.GetPartitionRequest().GetCmdWrite()) {
            if (!cmd.HasSchemaChange()) {
                continue;
            }
            NKikimrPQClient::TDataChunk chunk;
            UNIT_ASSERT(chunk.ParseFromString(cmd.GetSchemaChange().GetData()));
            NJson::TJsonValue schema;
            UNIT_ASSERT_C(NJson::ReadJsonTree(chunk.GetData(), &schema), chunk.GetData());
            const auto& table = schema["tableChanges"].GetArraySafe().at(0)["table"];
            UNIT_ASSERT_C(table["columns"].Has("marker"), chunk.GetData());
            const auto& indexes = table["indexes"].GetMapSafe();
            UNIT_ASSERT_VALUES_EQUAL_C(indexes.size(), 1, chunk.GetData());
            UNIT_ASSERT_C(indexes.contains("idx"), chunk.GetData());
        }
    }
}

} // namespace NKikimr::NKqp
