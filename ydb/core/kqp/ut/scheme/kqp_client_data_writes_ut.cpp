#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/grpc_services/service_table.h>
#include <ydb/core/grpc_services/service_yql_scripting.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/scheme_board/events_internal.h>
#include <ydb/public/api/protos/ydb_scripting.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/import/import.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_scripting.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

namespace NKikimr::NKqp {
namespace {

TKikimrSettings Settings(bool enableClientModifications) {
    TKikimrSettings settings;
    settings.SetWithSampleTables(false);
    settings.FeatureFlags.SetEnableClientModifications(enableClientModifications);
    settings.FeatureFlags.SetEnableTruncateColumnTable(true);
    return settings;
}

void CheckWrite(const NYdb::TStatus& status, bool expectWriteSuccess) {
    UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(),
        expectWriteSuccess ? NYdb::EStatus::SUCCESS : NYdb::EStatus::PRECONDITION_FAILED,
        status.GetIssues().ToString());

    if (!expectWriteSuccess) {
        UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "Client data writes are disabled");
    }
}

void CreateTable(NYdb::NTable::TSession& session, bool column = false) {
    const TString sql = TStringBuilder()
        << "CREATE TABLE `/Root/Test` (Key Uint64 NOT NULL, Value Utf8, PRIMARY KEY(Key))"
        << (column ? " PARTITION BY HASH(Key) WITH (STORE = COLUMN)" : "");
    auto result = session.ExecuteSchemeQuery(sql).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

void CheckImportDataSchemeError(const NYdb::TStatus& status, TStringBuf error) {
    UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), NYdb::EStatus::SCHEME_ERROR, status.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), error);
}

void CheckDataShardRejectsBuildingColumn(NActors::TTestActorRuntime& runtime, NYdb::NImport::TImportClient& import,
        const TString& tablePath, const NYdb::NImport::TImportYdbDumpDataSettings& importSettings)
{
    // Reveal the column to the RPC, but hide its build flag and remove the schema version from the upload.
    auto syncLookup = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](const auto& ev) {
        for (auto& entry : ev->Get()->Request->ResultSet) {
            if (entry.Path == SplitPath(tablePath)) {
                entry.SyncVersion = true;
            }
        }
    });
    auto hideBuild = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([](const auto& ev) {
        for (auto& entry : ev->Get()->Request->ResultSet) {
            for (auto& [_, column] : entry.Columns) {
                column.IsBuildInProgress = false;
            }
        }
    });
    bool sentUpload = false;
    auto unversionedUpload = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
        auto& record = ev->Get()->Record;
        UNIT_ASSERT(record.GetRequireNoActiveColumnBuild());
        record.ClearSchemaVersion();
        sentUpload = true;
    });
    auto withBuildingColumn = importSettings;
    withBuildingColumn.AppendColumns("DefaultValue");
    const auto overwrite = runtime.WaitFuture(import.ImportData(tablePath, TString("1,\"one\",999\n"), withBuildingColumn));
    UNIT_ASSERT(sentUpload);
    CheckImportDataSchemeError(overwrite, "column DefaultValue is being built");
}

} // namespace

Y_UNIT_TEST_SUITE(ClientDataWrites) {

    Y_UNIT_TEST_QUAD(SchemaModifications, enableClientModifications, admin) {
        auto settings = Settings(enableClientModifications);
        settings.SetAuthToken("root@builtin");
        TKikimrRunner kikimr(settings);

        // Grant normal schema permissions so that rejection comes from the feature flag.
        kikimr.GetTestClient().SetSecurityToken("root@builtin");
        kikimr.GetTestClient().TestGrant("/", "Root", "user@builtin", NACLib::EAccessRights::GenericFull);

        auto rootClient = kikimr.GetTableClient();
        auto rootSession = rootClient.CreateSession().GetValueSync().GetSession();

        for (const TString& name : {"SchemeSql", "QuerySql", "Rpc", "Data"}) {
            auto result = rootSession.ExecuteSchemeQuery(TStringBuilder()
                << "CREATE TABLE `/Root/" << name << "` (Key Uint64, PRIMARY KEY(Key))").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        NYdb::NTopic::TTopicClient rootTopics(kikimr.GetDriver());
        auto topic = rootTopics.CreateTopic("/Root/ExistingTopic").GetValueSync();
        UNIT_ASSERT_C(topic.IsSuccess(), topic.GetIssues().ToString());

        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken(admin ? "root@builtin" : "user@builtin"));
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NQuery::TQueryClient queries(driver);
        NYdb::NScheme::TSchemeClient scheme(driver);
        NYdb::NTopic::TTopicClient topics(driver);
        auto session = tables.CreateSession().GetValueSync().GetSession();
        const bool allowed = enableClientModifications || admin;

        auto check = [&](const NYdb::TStatus& result) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), allowed
                ? NYdb::EStatus::SUCCESS : NYdb::EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());

            if (!allowed) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                    "Client schema modifications are disabled for non-administrators");
            }
        };

        for (bool generic : {false, true}) {
            const TString name = generic ? "QuerySql" : "SchemeSql";

            for (const TString& query : TVector<TString>{
                TStringBuilder() << "CREATE TABLE `/Root/" << name << "New` (Key Uint64, PRIMARY KEY(Key))",
                TStringBuilder() << "ALTER TABLE `/Root/" << name << "` ADD COLUMN Value String",
                TStringBuilder() << "TRUNCATE TABLE `/Root/" << name << "`",
                TStringBuilder() << "DROP TABLE `/Root/" << name << "`"})
            {
                if (generic) {
                    check(queries.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
                } else {
                    check(session.ExecuteSchemeQuery(query).GetValueSync());
                }
            }
        }

        check(session.CreateTable("/Root/RpcNew", NYdb::NTable::TTableBuilder()
            .AddNullableColumn("Key", NYdb::EPrimitiveType::Uint64).SetPrimaryKeyColumn("Key").Build()).GetValueSync());

        auto type = NYdb::TTypeBuilder().BeginOptional().Primitive(NYdb::EPrimitiveType::String).EndOptional().Build();
        check(session.AlterTable("/Root/Rpc", NYdb::NTable::TAlterTableSettings()
            .AppendAddColumns(NYdb::TColumn{"Value", type})).GetValueSync());
        check(session.DropTable("/Root/Rpc").GetValueSync());
        check(scheme.MakeDirectory("/Root/NewDirectory").GetValueSync());
        check(scheme.ModifyPermissions("/Root/ExistingTopic", NYdb::NScheme::TModifyPermissionsSettings()
            .AddGrantPermissions(NYdb::NScheme::TPermissions("reader@builtin", {"ydb.generic.read"}))).GetValueSync());
        check(topics.CreateTopic("/Root/NewTopic").GetValueSync());
        check(topics.AlterTopic("/Root/ExistingTopic", NYdb::NTopic::TAlterTopicSettings()
            .BeginAddConsumer("consumer").EndAddConsumer()).GetValueSync());

        // Describe operations remain available regardless of the flag or administrator status.
        auto describe = topics.DescribeTopic("/Root/ExistingTopic").GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());

        check(topics.DropTopic("/Root/ExistingTopic").GetValueSync());
        if (!allowed) {
            auto table = session.DescribeTable("/Root/Rpc").GetValueSync();
            UNIT_ASSERT_C(table.IsSuccess(), table.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(table.GetTableDescription().GetColumns().size(), 1);
            auto missing = scheme.DescribePath("/Root/RpcNew").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL(missing.GetStatus(), NYdb::EStatus::SCHEME_ERROR);
        }

        // Administrator privileges only bypass the schema restriction.
        CheckWrite(session.ExecuteDataQuery("UPSERT INTO `/Root/Data` (Key) VALUES (1u)",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync(), enableClientModifications);
    }

    Y_UNIT_TEST_TWIN(CreateTableAs, enableClientModifications) {
        auto settings = Settings(enableClientModifications);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableDataShardCreateTableAs(true);

        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        const auto querySettings = NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(std::chrono::seconds(20));

        auto create = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/Copy` (PRIMARY KEY(Key))
            AS SELECT 1ul AS Key, "one"u AS Value;
        )", NYdb::NQuery::TTxControl::NoTx(), querySettings).GetValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());

        auto read = client.ExecuteQuery("SELECT COUNT(*) FROM `/Root/Copy`",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(), querySettings).GetValueSync();
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());

        NYdb::TResultSetParser parser(read.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser(0).GetUint64(), 1);

        CheckWrite(client.ExecuteQuery("UPSERT INTO `/Root/Copy` (Key, Value) VALUES (2ul, 'two')",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(), querySettings).GetValueSync(), enableClientModifications);
    }

    Y_UNIT_TEST_TWIN(Sql, enableClientModifications) {
        TKikimrRunner kikimr(Settings(enableClientModifications));
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        CreateTable(session);

        const TVector<TString> queries = {
            "INSERT INTO `/Root/Test` (Key, Value) VALUES (1u, 'one')",
            "UPSERT INTO `/Root/Test` (Key, Value) VALUES (2u, 'two')",
            "REPLACE INTO `/Root/Test` (Key, Value) VALUES (2u, 'new')",
            "UPDATE `/Root/Test` SET Value = 'updated' WHERE Key = 2u",
            "UPDATE `/Root/Test` ON SELECT 2ul AS Key, 'updated'u AS Value",
            "DELETE FROM `/Root/Test` ON SELECT 2ul AS Key",
            "DELETE FROM `/Root/Test` WHERE Key = 1u",
        };

        for (bool generic : {false, true}) {
            for (const auto& query : queries) {
                if (generic) {
                    CheckWrite(queryClient.ExecuteQuery(query,
                        NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync(), enableClientModifications);
                } else {
                    CheckWrite(session.ExecuteDataQuery(query,
                        NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync(), enableClientModifications);
                }
            }
        }

        auto read = queryClient.ExecuteQuery("SELECT COUNT(*) FROM `/Root/Test`",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());

        NYdb::TResultSetParser parser(read.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser(0).GetUint64(), 0);

        CheckWrite(session.ExecuteSchemeQuery("TRUNCATE TABLE `/Root/Test`").GetValueSync(), true);
        CheckWrite(queryClient.ExecuteQuery("TRUNCATE TABLE `/Root/Test`",
            NYdb::NQuery::TTxControl::NoTx()).GetValueSync(), true);

        auto alter = session.ExecuteSchemeQuery("ALTER TABLE `/Root/Test` ADD COLUMN Extra String").GetValueSync();
        UNIT_ASSERT_C(alter.IsSuccess(), alter.GetIssues().ToString());

        auto drop = session.ExecuteSchemeQuery("DROP TABLE `/Root/Test`").GetValueSync();
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(BatchAndColumnDml, enableClientModifications) {
        TKikimrRunner kikimr(Settings(enableClientModifications));
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();

        CreateTable(session);
        for (const char* query : {"BATCH UPDATE `/Root/Test` SET Value = 'updated'", "BATCH DELETE FROM `/Root/Test`"}) {
            CheckWrite(queryClient.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync(), enableClientModifications);
        }

        auto drop = session.ExecuteSchemeQuery("DROP TABLE `/Root/Test`").GetValueSync();
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());

        CreateTable(session, true);
        CheckWrite(queryClient.ExecuteQuery("UPSERT INTO `/Root/Test` (Key, Value) VALUES (1u, 'one')",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync(), enableClientModifications);
        CheckWrite(session.ExecuteSchemeQuery("TRUNCATE TABLE `/Root/Test`").GetValueSync(), true);
    }

    Y_UNIT_TEST_QUAD(ScriptInternalCall, internalCall, streaming) {
        TKikimrRunner kikimr(Settings(false));
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();

        CreateTable(session);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const TString write = "UPSERT INTO `/Root/Test` (Key, Value) VALUES (1u, 'one');";
        const auto expected = internalCall ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::PRECONDITION_FAILED;

        if constexpr (streaming) {
            const auto sender = runtime.AllocateEdgeActor();
            auto request = MakeHolder<TEvKqp::TEvQueryRequest>();
            ActorIdToProto(sender, request->Record.MutableRequestActorId());

            auto* query = request->Record.MutableRequest();
            query->SetDatabase("/Root");
            query->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
            query->SetType(NKikimrKqp::QUERY_TYPE_SQL_SCRIPT_STREAMING);
            query->SetQuery(write);
            query->SetIsInternalCall(internalCall);
            runtime.Send(new IEventHandle(MakeKqpProxyID(runtime.GetNodeId()), sender, request.Release()));

            auto response = runtime.GrabEdgeEventRethrow<TEvKqp::TEvQueryResponse>(sender, TDuration::Seconds(30));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetYdbStatus(), expected,
                response->Get()->Record.ShortDebugString());
        } else {
            Ydb::Scripting::ExecuteYqlRequest request;
            request.set_script(write);

            using TEvExecute = NGRpcService::TGrpcRequestOperationCall<
                Ydb::Scripting::ExecuteYqlRequest, Ydb::Scripting::ExecuteYqlResponse>;
            auto response = NRpcService::DoLocalRpc<TEvExecute>(std::move(request), "/Root", Nothing(),
                runtime.GetActorSystem(0), internalCall).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), expected, response.ShortDebugString());
        }
    }

    Y_UNIT_TEST_TWIN(Scripts, enableClientModifications) {
        TKikimrRunner kikimr(Settings(enableClientModifications));
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        CreateTable(session);

        NYdb::NScripting::TScriptingClient scripting(kikimr.GetDriver());
        const TString write = "UPSERT INTO `/Root/Test` (Key, Value) VALUES (1u, 'one');";
        CheckWrite(scripting.ExecuteYqlScript(write).GetValueSync(), enableClientModifications);

        auto read = scripting.ExecuteYqlScript("SELECT * FROM `/Root/Test`;").GetValueSync();
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());

        auto queryClient = kikimr.GetQueryClient();
        NYdb::NOperation::TOperationClient operations(kikimr.GetDriver());

        for (const TString& query : {TString("SELECT * FROM `/Root/Test`;"), write}) {
            auto op = queryClient.ExecuteScript(query).GetValueSync();
            const auto deadline = TInstant::Now() + TDuration::Seconds(30);

            while (!op.Ready() && op.Status().IsSuccess() && TInstant::Now() < deadline) {
                Sleep(TDuration::MilliSeconds(10));
                op = operations.Get<NYdb::NQuery::TScriptExecutionOperation>(op.Id()).GetValueSync();
            }

            UNIT_ASSERT_C(op.Ready() || !op.Status().IsSuccess(), "Script did not finish");
            CheckWrite(op.Status(), query != write || enableClientModifications);
        }
    }

    Y_UNIT_TEST_QUAD(BulkUpsert, enableClientModifications, column) {
        TKikimrRunner kikimr(Settings(enableClientModifications));
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();

        CreateTable(session, column);

        auto rows = NYdb::TValueBuilder().BeginList().AddListItem().BeginStruct()
            .AddMember("Key").Uint64(1).AddMember("Value").Utf8("one")
            .EndStruct().EndList().Build();
        CheckWrite(client.BulkUpsert("/Root/Test", std::move(rows)).GetValueSync(), enableClientModifications);

        Ydb::Formats::CsvSettings csv;
        csv.set_header(true);
        CheckWrite(client.BulkUpsert("/Root/Test", NYdb::NTable::EDataFormat::CSV,
            "Key,Value\n2,two\n", {}, NYdb::NTable::TBulkUpsertSettings()
                .FormatSettings(csv.SerializeAsString())).GetValueSync(), enableClientModifications);

        auto schema = arrow::schema({arrow::field("Key", arrow::uint64(), false), arrow::field("Value", arrow::utf8())});
        auto builders = NArrow::MakeBuilders(schema, 1);
        UNIT_ASSERT(builders[0]->AppendScalar(arrow::UInt64Scalar(3)).ok());
        UNIT_ASSERT(builders[1]->AppendScalar(arrow::StringScalar("three")).ok());

        auto batch = arrow::RecordBatch::Make(schema, 1, NArrow::Finish(std::move(builders)));
        CheckWrite(client.BulkUpsert("/Root/Test", NYdb::NTable::EDataFormat::ApacheArrow,
            NArrow::SerializeBatchNoCompression(batch), NArrow::SerializeSchema(*schema)).GetValueSync(), enableClientModifications);
    }

    Y_UNIT_TEST_TWIN(LocalBulkUpsert, enableClientModifications) {
        TKikimrRunner kikimr(Settings(enableClientModifications));
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();

        CreateTable(session);

        Ydb::Table::BulkUpsertRequest request;
        request.set_table("/Root/Test");
        request.mutable_csv_settings()->set_header(true);
        request.set_data("Key,Value\n1,one\n");

        using TEvBulkUpsert = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::BulkUpsertRequest, Ydb::Table::BulkUpsertResponse>;
        auto response = NRpcService::DoLocalRpc<TEvBulkUpsert>(
            std::move(request), "/Root", Nothing(), kikimr.GetTestServer().GetRuntime()->GetActorSystem(0)).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(response.operation().status(),
            enableClientModifications ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST_TWIN(ImportData, enableClientModifications) {
        TKikimrRunner kikimr(Settings(enableClientModifications));
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();

        CreateTable(session);

        NYdb::NImport::TImportClient import(kikimr.GetDriver());
        CheckWrite(import.ImportData("/Root/Test", TString("1,\"one\"\n"),
            NYdb::NImport::TImportYdbDumpDataSettings().AppendColumns("Key").AppendColumns("Value")).GetValueSync(), enableClientModifications);
    }

    Y_UNIT_TEST_TWIN(ImportDataCarriesSchemaVersion, AfterDefaultBackfill) {
        TKikimrRunner kikimr(Settings(true).SetUseRealThreads(false));
        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateTable(session); });

        const TString tablePath = "/Root/Test";
        const auto getSchemaVersion = [&] {
            const auto describe = kikimr.RunCall([&] { return kikimr.GetTestClient().Ls(tablePath); });
            UNIT_ASSERT_VALUES_EQUAL(describe->Record.GetSchemeStatus(), NKikimrScheme::StatusSuccess);
            return describe->Record.GetPathDescription().GetTable().GetTableSchemaVersion();
        };
        auto expectedVersion = getSchemaVersion();
        UNIT_ASSERT_GT(expectedVersion, 0u);

        NYdb::NImport::TImportClient import(kikimr.GetDriver());
        NYdb::NImport::TImportYdbDumpDataSettings importSettings;
        importSettings.AppendColumns("Key").AppendColumns("Value");
        TString row = "2,\"two\"\n";

        if constexpr (AfterDefaultBackfill) {
            const auto seed = kikimr.RunCall([&] {
                return import.ImportData(tablePath, TString("1,\"one\"\n"), importSettings).GetValueSync();
            });
            UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

            auto query = kikimr.GetQueryClient();
            const auto alter = kikimr.RunCall([&] {
                return query.ExecuteQuery("ALTER TABLE `/Root/Test` ADD COLUMN DefaultValue Int32 NOT NULL DEFAULT 42",
                    NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            });
            UNIT_ASSERT_C(alter.IsSuccess(), alter.GetIssues().ToString());

            const auto updatedVersion = getSchemaVersion();
            UNIT_ASSERT_GT(updatedVersion, expectedVersion);
            expectedVersion = updatedVersion;
            importSettings.AppendColumns("DefaultValue");
            row = "2,\"two\",42\n";
        }

        TMaybe<ui64> uploadSchemaVersion;
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto observer = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
            uploadSchemaVersion = ev->Get()->Record.GetSchemaVersion();
        });

        const auto result = kikimr.RunCall([&] {
            return import.ImportData(tablePath, row, importSettings).GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_C(uploadSchemaVersion.Defined(), "Expected a DataShard upload from ImportData");
        UNIT_ASSERT_VALUES_EQUAL_C(*uploadSchemaVersion, expectedVersion, "ImportData must send the resolved table schema version");
    }

    Y_UNIT_TEST_QUAD(ImportDataRetriesCompatibleSchema, StaleCache, WithTimeout) {
        TKikimrRunner kikimr(Settings(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateTable(session); });

        const TString tablePath = "/Root/Test";
        NYdb::NImport::TImportClient import(kikimr.GetDriver());
        NYdb::NImport::TImportYdbDumpDataSettings importSettings;
        importSettings.AppendColumns("Key").AppendColumns("Value");
        const auto seed = runtime.WaitFuture(import.ImportData(tablePath, TString("1,\"one\"\n"), importSettings));
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());
        const auto operationTimeout = TDuration::Seconds(10);
        if constexpr (WithTimeout) {
            runtime.SetFastSimulatedTime(false);
            importSettings.OperationTimeout(operationTimeout).ClientTimeout(TDuration::Minutes(1));
        }

        const auto schemeCache = runtime.GetLocalServiceId(MakeSchemeCacheID());
        NActors::TBlockEvents<TSchemeBoardEvents::TEvNotifyUpdate> updates(runtime, [&](const auto& ev) {
            return StaleCache && ev->GetRecipientRewrite() == schemeCache && ev->Get()->Path == tablePath;
        });
        NActors::TBlockEvents<TEvDataShard::TEvUploadRowsRequest> upload(runtime, [](const auto&) {
            return !StaleCache;
        });
        NYdb::NImport::TAsyncImportDataResult pending;
        if constexpr (!StaleCache) {
            pending = import.ImportData(tablePath, TString("2,\"two\"\n"), importSettings);
            runtime.WaitFor("ImportData upload before ALTER", [&] { return !upload.empty(); });
            upload.Stop();
        }

        auto query = kikimr.GetQueryClient();
        const auto alter = runtime.WaitFuture(query.ExecuteQuery("ALTER TABLE `/Root/Test` ADD COLUMN Extra Int32",
            NYdb::NQuery::TTxControl::NoTx()));
        UNIT_ASSERT_C(alter.IsSuccess(), alter.GetIssues().ToString());
        if constexpr (StaleCache) {
            runtime.WaitFor("delayed table schema update", [&] { return !updates.empty(); });
        }

        NActors::TBlockEvents<NSchemeBoard::NInternalEvents::TEvSyncResponse> sync(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == schemeCache && ev->Get()->Path == tablePath;
        });
        if constexpr (StaleCache) {
            pending = import.ImportData(tablePath, TString("2,\"two\"\n"), importSettings);
        } else {
            upload.Unblock();
        }
        const auto importFinished = [&] {
            return pending.HasValue() || pending.HasException();
        };
        runtime.WaitFor("ImportData schema synchronization or response", [&] {
            return !sync.empty() || importFinished();
        });
        const auto releaseSchema = [&] {
            // Restore the delivery order between the schema notification and the sync response.
            updates.Stop().Unblock();
            sync.Stop().Unblock();
        };
        if constexpr (WithTimeout) {
            UNIT_ASSERT(!sync.empty());
            NActors::TBlockEvents<TEvDataShard::TEvUploadRowsRequest> retries(runtime);
            runtime.AdvanceCurrentTime(operationTimeout);
            runtime.WaitFor("ImportData operation timeout", importFinished, TDuration::Seconds(5));
            const auto result = pending.ExtractValue();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::TIMEOUT, result.GetIssues().ToString());

            releaseSchema();
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT(retries.empty());

            const auto read = runtime.WaitFuture(query.ExecuteQuery("SELECT Key FROM `/Root/Test` ORDER BY Key",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()));
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            CompareYson("[[1u]]", FormatResultSetYson(read.GetResultSet(0)));
            return;
        }
        releaseSchema();

        const auto result = runtime.WaitFuture(pending);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(ImportDataRetryDeliveryProblem, StaleDeliveryProblem) {
        TKikimrRunner kikimr(Settings(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateTable(session); });

        const TString tablePath = "/Root/Test";
        NYdb::NImport::TImportClient import(kikimr.GetDriver());
        NYdb::NImport::TImportYdbDumpDataSettings importSettings;
        importSettings.AppendColumns("Key").AppendColumns("Value");
        const auto seed = runtime.WaitFuture(import.ImportData(tablePath, TString("1,\"one\"\n"), importSettings));
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        TActorId pipeClient;
        auto observePipe = runtime.AddObserver<TEvTabletPipe::TEvMessage>([&](const auto& ev) {
            if (ev->Get()->Type == TEvDataShard::TEvUploadRowsRequest::EventType && ev->Sender == ev->Get()->Sender) {
                pipeClient = ev->GetRecipientRewrite();
            }
        });
        NActors::TBlockEvents<TEvDataShard::TEvUploadRowsRequest> upload(runtime);
        auto pending = import.ImportData(tablePath, TString("2,\"two\"\n"), importSettings);
        runtime.WaitFor("ImportData upload before ALTER", [&] { return !upload.empty(); });
        const auto rpc = upload.front()->Sender;
        UNIT_ASSERT(pipeClient);
        upload.Stop();

        auto query = kikimr.GetQueryClient();
        const auto alter = runtime.WaitFuture(query.ExecuteQuery("ALTER TABLE `/Root/Test` ADD COLUMN Extra Int32",
            NYdb::NQuery::TTxControl::NoTx()));
        UNIT_ASSERT_C(alter.IsSuccess(), alter.GetIssues().ToString());

        NActors::TBlockEvents<TEvDataShard::TEvUploadRowsResponse> responses(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == rpc;
        });
        NActors::TBlockEvents<TEvPipeCache::TEvDeliveryProblem> problems(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == rpc;
        });
        const auto disconnect = [&] {
            UNIT_ASSERT(pipeClient);
            runtime.Send(new IEventHandle(pipeClient, runtime.AllocateEdgeActor(), new TEvents::TEvPoison), 0, true);
            runtime.WaitFor("delivery problem from pipe cache", [&] { return !problems.empty(); });
        };

        upload.Unblock();
        runtime.WaitFor("ImportData schema mismatch", [&] { return !responses.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(responses.front()->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::SCHEME_CHANGED));
        if constexpr (StaleDeliveryProblem) {
            // Disconnect the first pipe after it has delivered the request, while the
            // mismatch response and resulting delivery problem are both blocked.
            disconnect();
        }

        pipeClient = {};
        responses.Unblock(1);
        runtime.WaitFor("ImportData retry committed", [&] { return !responses.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(responses.front()->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::OK));
        UNIT_ASSERT(pipeClient);
        if constexpr (!StaleDeliveryProblem) {
            disconnect();
        }

        // Deliver the pipe error while the RPC is waiting for the retry's successful response.
        bool delivered = false;
        auto observeProblem = runtime.AddObserver<TEvPipeCache::TEvDeliveryProblem>([&](const auto& ev) {
            delivered |= ev->GetRecipientRewrite() == rpc;
        });
        problems.Stop().Unblock();
        runtime.WaitFor("deliver the blocked pipe error", [&] { return delivered; });
        responses.Stop().Unblock();

        const auto result = runtime.WaitFuture(pending);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), StaleDeliveryProblem ? NYdb::EStatus::SUCCESS : NYdb::EStatus::UNAVAILABLE,
            result.GetIssues().ToString());
        const auto read = runtime.WaitFuture(query.ExecuteQuery("SELECT Key FROM `/Root/Test` ORDER BY Key",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson("[[1u];[2u]]", FormatResultSetYson(read.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(ImportDataWaitsForSchemaPublication, WithTimeout) {
        TKikimrRunner kikimr(Settings(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateTable(session); });

        const TString tablePath = "/Root/Test";
        const auto shards = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(), tablePath);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
        NYdb::NImport::TImportClient import(kikimr.GetDriver());
        NYdb::NImport::TImportYdbDumpDataSettings importSettings;
        importSettings.AppendColumns("Key").AppendColumns("Value");
        const auto seed = runtime.WaitFuture(import.ImportData(tablePath, TString("1,\"one\"\n"), importSettings));
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());
        const auto operationTimeout = TDuration::Seconds(10);
        if constexpr (WithTimeout) {
            runtime.SetFastSimulatedTime(false);
            importSettings.OperationTimeout(operationTimeout).ClientTimeout(TDuration::Minutes(1));
        }

        NActors::TBlockEvents<TEvDataShard::TEvUploadRowsRequest> upload(runtime);
        auto pending = import.ImportData(tablePath, TString("2,\"two\"\n"), importSettings);
        runtime.WaitFor("ImportData upload before ALTER", [&] { return !upload.empty(); });
        const auto rpc = upload.front()->Sender;
        const auto oldVersion = upload.front()->Get()->Record.GetSchemaVersion();
        UNIT_ASSERT(oldVersion);
        runtime.EnableScheduleForActor(rpc);
        upload.Stop();

        // Delay publication to the replicas themselves, so even a synchronized lookup
        // returns the old version while the DataShard has already applied the ALTER.
        NActors::TBlockEvents<NSchemeBoard::NInternalEvents::TEvUpdate> publications(runtime, [&](const auto& ev) {
            return ev->Get()->GetPath() == tablePath;
        });
        bool shardChanged = false;
        auto changed = runtime.AddObserver<TEvDataShard::TEvSchemaChanged>([&](const auto& ev) {
            shardChanged |= ev->Get()->Record.GetOrigin() == shards.front();
        });
        auto query = kikimr.GetQueryClient();
        auto alter = query.ExecuteQuery("ALTER TABLE `/Root/Test` ADD COLUMN Extra Int32",
            NYdb::NQuery::TTxControl::NoTx());
        runtime.WaitFor("DataShard schema changed before publication", [&] {
            return shardChanged && !publications.empty();
        });

        bool mismatch = false;
        auto response = runtime.AddObserver<TEvDataShard::TEvUploadRowsResponse>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == rpc) {
                mismatch |= ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TError::SCHEME_CHANGED;
            }
        });
        NActors::TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySet> sync(runtime, [&](const auto& ev) {
            return ev->Sender == rpc && ev->Get()->Request->ResultSet.front().SyncVersion;
        });
        bool staleSync = false;
        auto lookup = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == rpc) {
                const auto& entry = ev->Get()->Request->ResultSet.front();
                UNIT_ASSERT_VALUES_EQUAL(entry.Status, NSchemeCache::TSchemeCacheNavigate::EStatus::Ok);
                staleSync |= entry.TableId.SchemaVersion == oldVersion;
            }
        });
        upload.Unblock();
        const auto importFinished = [&] { return pending.HasValue() || pending.HasException(); };
        runtime.WaitFor("ImportData synchronized schema lookup", [&] { return !sync.empty() || importFinished(); });
        UNIT_ASSERT(mismatch);
        UNIT_ASSERT(!sync.empty());
        sync.Unblock(1);
        runtime.WaitFor("ImportData waits for publication", [&] { return !sync.empty() || importFinished(); });
        UNIT_ASSERT(staleSync);
        UNIT_ASSERT_C(!sync.empty(), "ImportData terminated before the new schema could be published");

        if constexpr (WithTimeout) {
            NActors::TBlockEvents<TEvDataShard::TEvUploadRowsRequest> retries(runtime);
            runtime.AdvanceCurrentTime(operationTimeout);
            runtime.WaitFor("ImportData operation timeout", importFinished, TDuration::Seconds(5));
            const auto result = pending.ExtractValue();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::TIMEOUT, result.GetIssues().ToString());
            publications.Stop().Unblock();
            sync.Stop().Unblock();
            const auto altered = runtime.WaitFuture(alter);
            UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT(retries.empty());
        } else {
            publications.Stop().Unblock();
            sync.Stop().Unblock();
            const auto altered = runtime.WaitFuture(alter);
            UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
            const auto result = runtime.WaitFuture(pending);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        const auto read = runtime.WaitFuture(query.ExecuteQuery("SELECT Key FROM `/Root/Test` ORDER BY Key",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson(WithTimeout ? "[[1u]]" : "[[1u];[2u]]", FormatResultSetYson(read.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(ImportDataRejectsStaleSchema, DuringDefaultBackfill) {
        TKikimrRunner kikimr(Settings(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateTable(session); });

        const TString tablePath = "/Root/Test";
        NYdb::NImport::TImportClient import(kikimr.GetDriver());
        NYdb::NImport::TImportYdbDumpDataSettings importSettings;
        importSettings.AppendColumns("Key").AppendColumns("Value");
        const auto seed = runtime.WaitFuture(import.ImportData(tablePath, TString("1,\"one\"\n3,\"three\"\n"), importSettings));
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        NActors::TBlockEvents<TEvDataShard::TEvUploadRowsRequest> upload(runtime);
        auto staleImport = import.ImportData(tablePath, TString("2,\"two\"\n"), importSettings);
        runtime.WaitFor("ImportData upload", [&] { return !upload.empty(); });
        upload.Stop();

        NActors::TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> backfillDone(runtime, [](const auto& ev) {
            return DuringDefaultBackfill && ev->Get()->Record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::DONE;
        });
        auto query = kikimr.GetQueryClient();
        auto alter = query.ExecuteQuery("ALTER TABLE `/Root/Test` ADD COLUMN DefaultValue Int32 NOT NULL DEFAULT 42",
            NYdb::NQuery::TTxControl::NoTx());
        if constexpr (DuringDefaultBackfill) {
            // Hold the completion event after the scan has passed key 2 and before the schema is finalized.
            runtime.WaitFor("backfill scan completion", [&] { return !backfillDone.empty(); });

            const auto missingColumn = runtime.WaitFuture(import.ImportData(tablePath, TString("2,\"two\"\n"), importSettings));
            CheckImportDataSchemeError(missingColumn, "column DefaultValue is being built");
            CheckDataShardRejectsBuildingColumn(runtime, import, tablePath, importSettings);
        } else {
            runtime.WaitFor("ALTER TABLE completion", [&] { return alter.HasValue() || alter.HasException(); });
        }

        upload.Unblock();
        const auto result = runtime.WaitFuture(staleImport);
        backfillDone.Stop().Unblock();
        const auto altered = runtime.WaitFuture(alter);
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());

        CheckImportDataSchemeError(result, DuringDefaultBackfill ? "column DefaultValue is being built" : "Schema version mismatch");
        const auto read = runtime.WaitFuture(query.ExecuteQuery("SELECT Key, DefaultValue FROM `/Root/Test` ORDER BY Key",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson("[[1u;42];[3u;42]]", FormatResultSetYson(read.GetResultSet(0)));
    }

    Y_UNIT_TEST_TWIN(ImportDataRefreshesBuildingSchema, WithBuildingColumn) {
        TKikimrRunner kikimr(Settings(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateTable(session); });

        const TString tablePath = "/Root/Test";
        NYdb::NImport::TImportClient import(kikimr.GetDriver());
        NYdb::NImport::TImportYdbDumpDataSettings importSettings;
        importSettings.AppendColumns("Key").AppendColumns("Value");
        const auto seed = runtime.WaitFuture(import.ImportData(tablePath, TString("1,\"one\"\n"), importSettings));
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        NActors::TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> backfillDone(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::DONE;
        });
        auto query = kikimr.GetQueryClient();
        auto alter = query.ExecuteQuery("ALTER TABLE `/Root/Test` ADD COLUMN DefaultValue Int32 NOT NULL DEFAULT 42",
            NYdb::NQuery::TTxControl::NoTx());
        runtime.WaitFor("backfill scan completion", [&] { return !backfillDone.empty(); });

        // Ensure that the first ImportData lookup sees the column while it is still being built.
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        auto navigate = MakeHolder<TNavigate>();
        navigate->DatabaseName = "/Root";
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(tablePath);
        entry.Operation = TNavigate::OpTable;
        entry.SyncVersion = true;
        const auto sender = runtime.AllocateEdgeActor();
        runtime.Send(MakeSchemeCacheID(), sender, new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
        const auto response = runtime.GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(sender);
        const auto& result = response->Get()->Request->ResultSet.front();
        UNIT_ASSERT_VALUES_EQUAL(result.Status, TNavigate::EStatus::Ok);
        const auto building = FindIf(result.Columns.begin(), result.Columns.end(), [](const auto& column) {
            return column.second.Name == "DefaultValue";
        });
        UNIT_ASSERT(building != result.Columns.end());
        UNIT_ASSERT(building->second.IsBuildInProgress);

        NActors::TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySet> refresh(runtime, [&](const auto& ev) {
            const auto& entries = ev->Get()->Request->ResultSet;
            return FindIf(entries.begin(), entries.end(), [&](const auto& entry) {
                return entry.Path == SplitPath(tablePath) && entry.SyncVersion;
            }) != entries.end();
        });
        if constexpr (WithBuildingColumn) {
            importSettings.AppendColumns("DefaultValue");
        }
        auto pending = import.ImportData(tablePath,
            TString(WithBuildingColumn ? "2,\"two\",42\n" : "2,\"two\"\n"), importSettings);
        runtime.WaitFor("ImportData schema refresh", [&] {
            return !refresh.empty() || pending.HasValue() || pending.HasException();
        });
        UNIT_ASSERT(!refresh.empty());
        refresh.Stop();

        // Complete the build between the original and the synchronized lookups.
        backfillDone.Stop().Unblock();
        const auto altered = runtime.WaitFuture(alter);
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());
        refresh.Unblock();
        const auto imported = runtime.WaitFuture(pending);
        if constexpr (WithBuildingColumn) {
            UNIT_ASSERT_C(imported.IsSuccess(), imported.GetIssues().ToString());
        } else {
            CheckImportDataSchemeError(imported, "column DefaultValue is being built");
        }

        const auto read = runtime.WaitFuture(query.ExecuteQuery("SELECT Key, DefaultValue FROM `/Root/Test` ORDER BY Key",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()));
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson(WithBuildingColumn ? "[[1u;42];[2u;42]]" : "[[1u;42]]", FormatResultSetYson(read.GetResultSet(0)));
    }
}
} // namespace NKikimr::NKqp
