#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/grpc_services/service_table.h>
#include <ydb/core/grpc_services/service_yql_scripting.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/protos/index_builder.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers/runtime.h>
#include <ydb/core/tx/data_events/common/error_codes.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <ydb/public/api/protos/ydb_scripting.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_scripting.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/export/export.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/import/import.h>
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

void CheckImportDataRejectsBuildingColumn(NActors::TTestActorRuntime& runtime, NYdb::NImport::TImportClient& import,
        const TString& tablePath, const NYdb::NImport::TImportYdbDumpDataSettings& importSettings)
{
    // Both imports need to see the schema published for the active build.
    const auto path = SplitPath(tablePath);
    auto syncLookup = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](const auto& ev) {
        for (auto& entry : ev->Get()->Request->ResultSet) {
            if (entry.Path == path) {
                entry.SyncVersion = true;
            }
        }
    });
    bool sentUpload = false;
    auto observeUpload = runtime.AddObserver<TEvDataShard::TEvUploadRowsRequest>([&](const auto& ev) {
        UNIT_ASSERT(ev->Get()->Record.GetRequireNoActiveColumnBuild());
        sentUpload = true;
    });
    auto withBuildingColumn = importSettings;
    withBuildingColumn.AppendColumns("DefaultValue");
    const auto overwrite = [&] {
        return runtime.WaitFuture(import.ImportData(tablePath, TString("1,\"one\",999\n"), withBuildingColumn));
    };
    CheckImportDataSchemeError(overwrite(), "column DefaultValue is being built");
    UNIT_ASSERT(!sentUpload);

    // Hide the build flag from the RPC to exercise the DataShard check with the same schema version.
    auto hideBuild = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([&](const auto& ev) {
        for (auto& entry : ev->Get()->Request->ResultSet) {
            if (entry.Path == path) {
                for (auto& [_, column] : entry.Columns) {
                    column.IsBuildInProgress = false;
                }
            }
        }
    });
    CheckImportDataSchemeError(overwrite(), "column DefaultValue is being built");
    UNIT_ASSERT(sentUpload);
}

void CheckSchemaModifications(bool enableClientModifications, bool admin, bool schemaRestrictions = false);

} // namespace

Y_UNIT_TEST_SUITE(ClientDataWrites) {

    Y_UNIT_TEST_QUAD(SchemaModifications, enableClientModifications, admin) {
        CheckSchemaModifications(enableClientModifications, admin);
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

    Y_UNIT_TEST_TWIN(BulkUpsertColumnTableSpaceErrors, separate) {
        auto settings = Settings(true).SetUseRealThreads(false).SetAuthToken("root@builtin");
        settings.AppConfig.MutableGRpcConfig()->SetGRpcProxyCount(1);
        TKikimrRunner kikimr(settings);
        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        auto client = kikimr.GetTableClient(NYdb::NTable::TClientSettings()
            .RetrySettings(NYdb::NRetry::TRetryOperationSettings().MaxRetries(0)));
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateTable(session, true); });

        const auto proxy = runtime.GetLocalServiceId(NGRpcService::CreateGRpcRequestProxyId());
        bool exhausted = false;
        auto observer = runtime.AddObserver<TSchemeBoardEvents::TEvNotifyUpdate>([&](const auto& ev) {
            if (ev->Recipient == proxy && ev->Get()->Path == "/Root") {
                const auto& state = ev->Get()->DescribeSchemeResult.GetPathDescription().GetDomainDescription().GetDomainState();
                exhausted = state.GetStorageSpaceExhausted() && state.GetSeparateStorageSpaceErrors() == separate;
            }
        });
        const auto schemeShard = Tests::ChangeStateStorage(Tests::SchemeRoot, server.GetSettings().Domain);
        ForwardToTablet(runtime, schemeShard, runtime.AllocateEdgeActor(),
            new TEvBlobStorage::TEvControllerDatabaseSpaceState(TPathId(schemeShard, 1), true, separate));
        runtime.WaitFor("storage exhaustion at the gRPC proxy", [&] { return exhausted; });

        const auto check = [](const NYdb::TStatus& result) {
            const auto& issues = result.GetIssues();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::UNAVAILABLE, issues.ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(issues.Size(), 1, issues.ToString());
            const auto& issue = *issues.begin();
            if constexpr (separate) {
                UNIT_ASSERT_VALUES_EQUAL(issue.GetCode(), static_cast<ui32>(NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED));
                UNIT_ASSERT_VALUES_EQUAL(issue.GetMessage(), "Database storage space exhausted");
            } else {
                UNIT_ASSERT_VALUES_EQUAL(issue.GetCode(), static_cast<ui32>(NYql::TIssuesIds::DEFAULT_ERROR));
                UNIT_ASSERT_STRING_CONTAINS(issue.GetMessage(), "database is out of disk space");
            }
        };
        auto rows = NYdb::TValueBuilder().BeginList().AddListItem().BeginStruct()
            .AddMember("Key").Uint64(1).AddMember("Value").Utf8("one")
            .EndStruct().EndList().Build();
        check(runtime.WaitFuture(client.BulkUpsert("/Root/Test", std::move(rows))));
        Ydb::Formats::CsvSettings csv;
        csv.set_header(true);
        check(runtime.WaitFuture(client.BulkUpsert("/Root/Test", NYdb::NTable::EDataFormat::CSV,
            "Key,Value\n2,two\n", {}, NYdb::NTable::TBulkUpsertSettings().FormatSettings(csv.SerializeAsString()))));
    }

    Y_UNIT_TEST(UploadRowsSpaceErrors) {
        TKikimrRunner kikimr(Settings(true).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetTableClient(NYdb::NTable::TClientSettings()
            .RetrySettings(NYdb::NRetry::TRetryOperationSettings().MaxRetries(0)));
        auto session = kikimr.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        kikimr.RunCall([&] { CreateTable(session); });
        NYdb::NImport::TImportClient import(kikimr.GetDriver());

        // Simulate replies from tablets with and without structured space issues.
        const auto check = [&](bool quota, bool storage, bool structured) {
            auto observer = runtime.AddObserver<TEvDataShard::TEvUploadRowsResponse>([&](const auto& ev) {
                auto& record = ev->Get()->Record;
                record.SetStatus(quota ? NKikimrTxDataShard::TError::DATABASE_DISK_SPACE_QUOTA_EXCEEDED
                                       : NKikimrTxDataShard::TError::DATABASE_STORAGE_SPACE_EXHAUSTED);
                if (structured) {
                    NYql::IssuesToMessage(NEvWrite::NErrorCodes::DatabaseSpaceIssues(quota, storage), record.MutableIssues());
                } else {
                    record.SetErrorDescription("Cannot perform writes: database is out of disk space");
                }
            });
            const auto checkResult = [&](const NYdb::TStatus& result) {
                const auto& issues = result.GetIssues();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::UNAVAILABLE, issues.ToString());
                UNIT_ASSERT_VALUES_EQUAL_C(issues.Size(), quota && storage ? 2 : 1, issues.ToString());
                auto issue = issues.begin();
                if (quota && !structured) {
                    UNIT_ASSERT_VALUES_EQUAL(issue->GetCode(), static_cast<ui32>(NYql::TIssuesIds::DEFAULT_ERROR));
                    UNIT_ASSERT_STRING_CONTAINS(issue->GetMessage(), "database is out of disk space");
                    return;
                }
                if (quota) {
                    UNIT_ASSERT_VALUES_EQUAL(issue->GetCode(), static_cast<ui32>(NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED));
                    UNIT_ASSERT_VALUES_EQUAL(issue->GetMessage(), "Database disk space quota exceeded");
                    ++issue;
                }
                if (storage) {
                    UNIT_ASSERT_VALUES_EQUAL(issue->GetCode(), static_cast<ui32>(NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED));
                    UNIT_ASSERT_VALUES_EQUAL(issue->GetMessage(), "Database storage space exhausted");
                }
            };
            auto rows = NYdb::TValueBuilder().BeginList().AddListItem().BeginStruct()
                .AddMember("Key").Uint64(1).AddMember("Value").Utf8("one")
                .EndStruct().EndList().Build();
            checkResult(runtime.WaitFuture(client.BulkUpsert("/Root/Test", std::move(rows))));
            const auto imported = runtime.WaitFuture(import.ImportData("/Root/Test", TString("1,\"one\"\n"),
                NYdb::NImport::TImportYdbDumpDataSettings().AppendColumns("Key").AppendColumns("Value")));
            if (quota && !structured) {
                UNIT_ASSERT_VALUES_EQUAL(imported.GetStatus(), NYdb::EStatus::INTERNAL_ERROR);
                UNIT_ASSERT_STRING_CONTAINS(imported.GetIssues().ToString(), "database is out of disk space");
            } else {
                checkResult(imported);
            }
        };
        for (bool structured : {false, true}) {
            check(true, false, structured);
            check(false, true, structured);
        }
        check(true, true, true);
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

            CheckImportDataRejectsBuildingColumn(runtime, import, tablePath, importSettings);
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

    Y_UNIT_TEST(ImportDataRejectsUploadDuringGlobalSyncIndexBuild) {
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
        runtime.WaitFor("ImportData upload before ADD INDEX", [&] { return !upload.empty(); });
        upload.Stop();

        // Release the upload after the index scan has passed key 2, while the build is still active.
        NActors::TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> backfillDone(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetStatus() == NKikimrIndexBuilder::EBuildStatus::DONE;
        });
        auto query = kikimr.GetQueryClient();
        auto alter = query.ExecuteQuery("ALTER TABLE `/Root/Test` ADD INDEX ValueIndex GLOBAL SYNC ON (Value)",
            NYdb::NQuery::TTxControl::NoTx());
        runtime.WaitFor("index backfill scan completion", [&] { return !backfillDone.empty(); });

        upload.Unblock();
        const auto imported = runtime.WaitFuture(staleImport);
        backfillDone.Stop().Unblock();
        const auto altered = runtime.WaitFuture(alter);
        UNIT_ASSERT_C(altered.IsSuccess(), altered.GetIssues().ToString());

        const auto readKeys = [&](const TString& sql) {
            const auto result = runtime.WaitFuture(query.ExecuteQuery(sql, NYdb::NQuery::TTxControl::BeginTx().CommitTx()));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return FormatResultSetYson(result.GetResultSet(0));
        };
        const auto tableKeys = readKeys("SELECT Key FROM `/Root/Test` ORDER BY Key");
        const auto indexKeys = readKeys("SELECT Key FROM `/Root/Test` VIEW ValueIndex WHERE Value IS NOT NULL ORDER BY Key");
        UNIT_ASSERT_VALUES_EQUAL_C(tableKeys, indexKeys, "ImportData status: " << imported.GetStatus());
        CompareYson("[[1u];[3u]]", tableKeys);
        CheckImportDataSchemeError(imported, "Schema version mismatch");
    }

    Y_UNIT_TEST_QUAD(SchemaRestrictions, enabled, admin) {
        CheckSchemaModifications(true, admin, enabled);
    }

    Y_UNIT_TEST_QUAD(SchemaRestrictionsLongRunningOperations, enabled, admin) {
        auto settings = Settings(true);
        settings.SetAuthToken("root@builtin");
        settings.FeatureFlags.SetEnableClientSchemaRestrictions(enabled);
        settings.FeatureFlags.SetEnableSetColumnConstraint(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableDataShardCreateTableAs(true);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestClient().SetSecurityToken("root@builtin");
        kikimr.GetTestClient().TestGrant("/", "Root", "user@builtin", NACLib::EAccessRights::GenericFull);
        auto rootSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        for (const TString& name : {"SchemeIndex", "QueryIndex", "RpcIndex", "SchemeConstraint", "QueryConstraint", "RpcConstraint"}) {
            auto result = rootSession.ExecuteSchemeQuery(TStringBuilder()
                << "CREATE TABLE `/Root/" << name << "` (Key Uint64 NOT NULL, Value Uint64, PRIMARY KEY(Key))").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        const TString token = admin ? "root@builtin" : "user@builtin";
        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken(token));
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NQuery::TQueryClient queries(driver);
        NYdb::NScheme::TSchemeClient scheme(driver);
        auto session = tables.CreateSession().GetValueSync().GetSession();
        const bool allowed = !enabled || admin;
        const auto check = [&](const NYdb::TStatus& result) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), allowed
                ? NYdb::EStatus::SUCCESS : NYdb::EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            if (!allowed) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                    "Client schema modifications are disabled for non-administrators");
            }
        };
        for (bool generic : {false, true}) {
            const TString prefix = generic ? "Query" : "Scheme";
            const TString index = TStringBuilder() << "ALTER TABLE `/Root/" << prefix
                << "Index` ADD INDEX by_value GLOBAL ON (Value)";
            const TString constraint = TStringBuilder() << "ALTER TABLE `/Root/" << prefix
                << "Constraint` ALTER COLUMN Value SET NOT NULL";
            for (const auto& query : {index, constraint}) {
                if (generic) {
                    check(queries.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
                } else {
                    check(session.ExecuteSchemeQuery(query).GetValueSync());
                }
            }
        }
        check(session.AlterTable("/Root/RpcIndex", NYdb::NTable::TAlterTableSettings()
            .AppendAddIndexes(NYdb::NTable::TIndexDescription("by_value", NYdb::NTable::EIndexType::GlobalSync, {"Value"}))).GetValueSync());

        // Verify the policy rejection before starting the SET NOT NULL RPC workflow.
        if (!allowed) {
            Ydb::Table::AlterTableRequest request;
            request.set_path("/Root/RpcConstraint");
            request.add_set_not_null()->set_column_name("Value");
            using TEvAlter = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::AlterTableRequest, Ydb::Table::AlterTableResponse>;
            const auto response = NRpcService::DoLocalRpc<TEvAlter>(std::move(request), "/Root",
                NACLib::TUserToken(token, {}).SerializeAsString(), kikimr.GetTestServer().GetRuntime()->GetActorSystem(0)).GetValueSync();
            UNIT_ASSERT_C(response.operation().ready(), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::PRECONDITION_FAILED, response.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(response.DebugString(), "Client schema modifications are disabled for non-administrators");
        }

        check(queries.ExecuteQuery(R"(
            CREATE TABLE `/Root/Copy` (PRIMARY KEY(Key)) AS SELECT 1ul AS Key;
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
        if (!allowed) {
            UNIT_ASSERT_VALUES_EQUAL(scheme.DescribePath("/Root/Copy").GetValueSync().GetStatus(), NYdb::EStatus::SCHEME_ERROR);
            for (const TString& name : {"SchemeIndex", "QueryIndex", "RpcIndex"}) {
                const auto description = session.DescribeTable("/Root/" + name).GetValueSync();
                UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
                UNIT_ASSERT(description.GetTableDescription().GetIndexDescriptions().empty());
            }
        }
    }

    Y_UNIT_TEST_QUAD(SchemaRestrictionsImportExport, enabled, admin) {
        auto settings = Settings(true);
        settings.SetAuthToken("root@builtin");
        settings.FeatureFlags.SetEnableClientSchemaRestrictions(enabled);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestClient().SetSecurityToken("root@builtin");
        kikimr.GetTestClient().TestGrant("/", "Root", "user@builtin", NACLib::EAccessRights::GenericFull);
        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken(admin ? "root@builtin" : "user@builtin"));
        const auto check = [&](const auto& operation) {
            // Required protobuf fields are set so validation reaches the RPC actor.
            // The invalid regexp prevents external storage work when the caller is exempt.
            UNIT_ASSERT(operation.Ready());
            UNIT_ASSERT_VALUES_EQUAL_C(operation.Status().GetStatus(), enabled && !admin
                ? NYdb::EStatus::PRECONDITION_FAILED : NYdb::EStatus::BAD_REQUEST,
                operation.Status().GetIssues().ToString());
            if (enabled && !admin) {
                UNIT_ASSERT_STRING_CONTAINS(operation.Status().GetIssues().ToString(),
                    "Client schema modifications are disabled for non-administrators");
            } else {
                UNIT_ASSERT_STRING_CONTAINS(operation.Status().GetIssues().ToString(), "Invalid regexp");
            }
        };
        NYdb::NImport::TImportClient import(driver);
        NYdb::NImport::TImportFromS3Settings importSettings;
        importSettings.Endpoint("localhost:1").Bucket("bucket").AccessKey("key").SecretKey("secret")
            .AppendExcludeRegexp("[");
        check(import.ImportFromS3(importSettings).GetValueSync());
        NYdb::NExport::TExportClient exportClient(driver);
        NYdb::NExport::TExportToS3Settings exportSettings;
        exportSettings.Endpoint("localhost:1").Bucket("bucket").AccessKey("key").SecretKey("secret")
            .AppendExcludeRegexp("[");
        check(exportClient.ExportToS3(exportSettings).GetValueSync());
    }

    Y_UNIT_TEST(SchemaRestrictionsReplicationConsumers) {
        auto settings = Settings(true);
        settings.SetAuthToken("root@builtin");
        settings.FeatureFlags.SetEnableClientSchemaRestrictions(true);
        settings.FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestClient().SetSecurityToken("root@builtin");
        kikimr.GetTestClient().TestGrant("/", "Root", "user@builtin", NACLib::EAccessRights::GenericFull);
        NYdb::NTopic::TTopicClient rootTopics(kikimr.GetDriver());
        const auto created = rootTopics.CreateTopic("/Root/Topic", NYdb::NTopic::TCreateTopicSettings()
            .BeginAddConsumer("application").EndAddConsumer()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken("user@builtin"));
        NYdb::NTopic::TTopicClient topics(driver);
        const auto check = [](const NYdb::TStatus& result, bool allowed) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), allowed
                ? NYdb::EStatus::SUCCESS : NYdb::EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            if (!allowed) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                    "Client schema modifications are disabled for non-administrators");
            }
        };
        NYdb::NTopic::TAlterTopicSettings add;
        add.BeginAddConsumer("replication").Important(true);
        add.BeginAlterAttributes().Add("_ydb_replication_consumer", "replication");
        check(topics.AlterTopic("/Root/Topic", add).GetValueSync(), true);
        const auto before = topics.DescribeTopic("/Root/Topic").GetValueSync();
        UNIT_ASSERT_C(before.IsSuccess(), before.GetIssues().ToString());

        check(topics.AlterTopic("/Root/Topic", NYdb::NTopic::TAlterTopicSettings()
            .BeginAddConsumer("forbidden").EndAddConsumer()).GetValueSync(), false);
        check(topics.AlterTopic("/Root/Topic", NYdb::NTopic::TAlterTopicSettings()
            .BeginAlterConsumer("application").SetImportant(true).EndAlterConsumer()).GetValueSync(), false);
        check(topics.AlterTopic("/Root/Topic", NYdb::NTopic::TAlterTopicSettings()
            .SetRetentionPeriod(TDuration::Hours(2))).GetValueSync(), false);
        check(topics.AlterTopic("/Root/Topic", NYdb::NTopic::TAlterTopicSettings()
            .AlterPartitioningSettings(2, 2)).GetValueSync(), false);
        NYdb::NTopic::TAlterTopicSettings promote;
        promote.AppendDropConsumers("replication");
        promote.BeginAlterAttributes().Add("_ydb_replication_consumer", "application");
        check(topics.AlterTopic("/Root/Topic", promote).GetValueSync(), false);

        NYdb::NTopic::TAlterTopicSettings mixed;
        mixed.BeginAlterConsumer("replication").SetImportant(false);
        mixed.SetRetentionPeriod(TDuration::Hours(2));
        check(topics.AlterTopic("/Root/Topic", mixed).GetValueSync(), false);
        check(topics.AlterTopic("/Root/Topic", NYdb::NTopic::TAlterTopicSettings()
            .AppendDropConsumers("replication").AppendDropConsumers("application")).GetValueSync(), false);
        const auto description = topics.DescribeTopic("/Root/Topic").GetValueSync();
        UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(description.GetTopicDescription().GetConsumers().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(description.GetTopicDescription().GetPartitions().size(),
            before.GetTopicDescription().GetPartitions().size());
        UNIT_ASSERT_VALUES_EQUAL(description.GetTopicDescription().GetRetentionPeriod(),
            before.GetTopicDescription().GetRetentionPeriod());
        for (const auto& consumer : description.GetTopicDescription().GetConsumers()) {
            UNIT_ASSERT_VALUES_EQUAL(consumer.GetImportant(), consumer.GetConsumerName() == "replication");
        }

        check(topics.AlterTopic("/Root/Topic", NYdb::NTopic::TAlterTopicSettings()
            .BeginAlterConsumer("replication").SetImportant(false).EndAlterConsumer()).GetValueSync(), true);
        check(topics.AlterTopic("/Root/Topic", NYdb::NTopic::TAlterTopicSettings()
            .AppendDropConsumers("replication")).GetValueSync(), true);
        const auto afterDrop = topics.DescribeTopic("/Root/Topic").GetValueSync();
        UNIT_ASSERT_C(afterDrop.IsSuccess(), afterDrop.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(afterDrop.GetTopicDescription().GetConsumers().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(afterDrop.GetTopicDescription().GetConsumers().front().GetConsumerName(), "application");

        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableClientSchemaRestrictions(false);
        check(topics.AlterTopic("/Root/Topic", NYdb::NTopic::TAlterTopicSettings()
            .BeginAddConsumer("allowed_after_unlock").EndAddConsumer()).GetValueSync(), true);
    }

    Y_UNIT_TEST_QUAD(SchemaRestrictionsTruncateTable, enableClientModifications, eraseRow) {
        auto settings = Settings(true);
        settings.SetAuthToken("root@builtin");
        settings.FeatureFlags.SetEnableClientSchemaRestrictions(true);
        TKikimrRunner kikimr(settings);
        auto rootSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto& client = kikimr.GetTestClient();
        client.SetSecurityToken("root@builtin");
        client.TestGrantConnect("user@builtin");

        for (const TString& name : {"TruncateScheme", "TruncateQuery"}) {
            auto create = rootSession.ExecuteSchemeQuery(TStringBuilder()
                << "CREATE TABLE `/Root/" << name << "` (Key Uint64, Value String, PRIMARY KEY(Key))").GetValueSync();
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
            auto write = rootSession.ExecuteDataQuery(TStringBuilder()
                << "UPSERT INTO `/Root/" << name << "` (Key, Value) VALUES (1u, 'one'), (2u, 'two')",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
            client.TestGrant("/Root", name, "user@builtin", NACLib::EAccessRights::DescribeSchema);
            if (eraseRow) {
                client.TestGrant("/Root", name, "user@builtin", NACLib::EAccessRights::EraseRow);
            }
        }
        kikimr.GetTestServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableClientModifications(enableClientModifications);
        WaitForProxy(kikimr, "user@builtin");

        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken("user@builtin"));
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NQuery::TQueryClient queries(driver);
        auto session = tables.CreateSession().GetValueSync().GetSession();
        for (bool generic : {false, true}) {
            const TString name = generic ? "TruncateQuery" : "TruncateScheme";
            const TString query = TStringBuilder() << "TRUNCATE TABLE `/Root/" << name << "`";
            const NYdb::TStatus result = generic
                ? queries.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync()
                : session.ExecuteSchemeQuery(query).GetValueSync();
            const auto expected = !eraseRow ? NYdb::EStatus::UNAUTHORIZED
                : enableClientModifications ? NYdb::EStatus::SUCCESS : NYdb::EStatus::PRECONDITION_FAILED;
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected, result.GetIssues().ToString());

            auto read = rootSession.ExecuteDataQuery(TStringBuilder() << "SELECT COUNT(*) FROM `/Root/" << name << "`",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
            NYdb::TResultSetParser parser(read.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser(0).GetUint64(), enableClientModifications && eraseRow ? 0 : 2);
            auto describe = rootSession.DescribeTable("/Root/" + name).GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetColumns().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetPrimaryKeyColumns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTableDescription().GetPrimaryKeyColumns().front(), "Key");
        }
    }

    Y_UNIT_TEST(SchemaRestrictionsTruncateCdcTable) {
        auto settings = Settings(true);
        settings.SetAuthToken("root@builtin");
        settings.FeatureFlags.SetEnableClientSchemaRestrictions(true);
        TKikimrRunner kikimr(settings);
        auto rootSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto create = rootSession.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/TruncateCdc` (Key Uint64, Value String, PRIMARY KEY(Key));
            ALTER TABLE `/Root/TruncateCdc` ADD CHANGEFEED feed WITH (MODE = 'UPDATES', FORMAT = 'JSON');
        )").GetValueSync();
        UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
        auto write = rootSession.ExecuteDataQuery(R"(
            UPSERT INTO `/Root/TruncateCdc` (Key, Value) VALUES (1u, 'one'), (2u, 'two');
        )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());

        auto& client = kikimr.GetTestClient();
        client.SetSecurityToken("root@builtin");
        client.TestGrantConnect("user@builtin");
        client.TestGrant("/Root", "TruncateCdc", "user@builtin", NACLib::EAccessRights::DescribeSchema);
        client.TestGrant("/Root", "TruncateCdc", "user@builtin", NACLib::EAccessRights::EraseRow);
        WaitForProxy(kikimr, "user@builtin");
        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken("user@builtin"));
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NQuery::TQueryClient queries(driver);
        auto session = tables.CreateSession().GetValueSync().GetSession();
        const TString query = "TRUNCATE TABLE `/Root/TruncateCdc`";
        for (bool generic : {false, true}) {
            const NYdb::TStatus result = generic
                ? queries.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync()
                : session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Cannot truncate table with CDC streams");
        }

        auto read = rootSession.ExecuteDataQuery("SELECT COUNT(*) FROM `/Root/TruncateCdc`",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        NYdb::TResultSetParser parser(read.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser(0).GetUint64(), 2);
        auto describe = rootSession.DescribeTable("/Root/TruncateCdc").GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        const auto& changefeeds = describe.GetTableDescription().GetChangefeedDescriptions();
        UNIT_ASSERT_VALUES_EQUAL(changefeeds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changefeeds.front().GetName(), "feed");
        UNIT_ASSERT_VALUES_EQUAL(changefeeds.front().GetState(), NYdb::NTable::EChangefeedState::Enabled);
    }

    Y_UNIT_TEST_QUAD(SchemaRestrictionsDropReplicationChangefeed, generic, enableClientModifications) {
        auto settings = Settings(true);
        settings.SetAuthToken("root@builtin");
        settings.FeatureFlags.SetEnableClientSchemaRestrictions(true);
        TKikimrRunner kikimr(settings);
        auto& appData = kikimr.GetTestServer().GetRuntime()->GetAppData();
        appData.AdministrationAllowedSIDs = {"root@builtin"};
        auto rootSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto& client = kikimr.GetTestClient();
        client.SetSecurityToken("root@builtin");
        client.TestGrantConnect("user@builtin");

        struct TCase {
            TString Name;
            bool ReplicationFeed;
            bool AlterSchema;
            NYdb::EStatus Expected;
        };
        const TVector<TCase> cases = {
            {"DropMarkedCdc", true, true, NYdb::EStatus::SUCCESS},
            {"DropOrdinaryCdc", false, true, NYdb::EStatus::PRECONDITION_FAILED},
            {"DropCdcWithoutAlterSchema", true, false, NYdb::EStatus::UNAUTHORIZED},
        };
        for (const auto& test : cases) {
            const TString path = "/Root/" + test.Name;
            auto result = rootSession.ExecuteSchemeQuery(TStringBuilder()
                << "CREATE TABLE `" << path << "` (Key Uint64, PRIMARY KEY(Key))").GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            auto changefeed = NYdb::NTable::TChangefeedDescription("feed",
                NYdb::NTable::EChangefeedMode::Updates, NYdb::NTable::EChangefeedFormat::Json);
            if (test.ReplicationFeed) {
                changefeed.AddAttribute("__async_replication", R"({"id":"1","path":"/Root/replica"})");
            }
            result = rootSession.AlterTable(path, NYdb::NTable::TAlterTableSettings()
                .AppendAddChangefeeds(changefeed)).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            client.TestGrant("/Root", test.Name, "user@builtin", NACLib::EAccessRights::DescribeSchema);
            if (test.AlterSchema) {
                client.TestGrant("/Root", test.Name, "user@builtin", NACLib::EAccessRights::AlterSchema);
            }
        }
        appData.FeatureFlags.SetEnableClientModifications(enableClientModifications);
        WaitForProxy(kikimr, "user@builtin");

        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken("user@builtin"));
        NYdb::NTable::TTableClient tables(driver);
        NYdb::NQuery::TQueryClient queries(driver);
        auto session = tables.CreateSession().GetValueSync().GetSession();
        const auto execute = [&](const TString& query) -> NYdb::TStatus {
            if (generic) {
                return queries.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            }
            return session.ExecuteSchemeQuery(query).GetValueSync();
        };
        for (const auto& test : cases) {
            const TString path = "/Root/" + test.Name;
            const auto result = execute(TStringBuilder() << "ALTER TABLE `" << path << "` DROP CHANGEFEED feed;");
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), test.Expected, result.GetIssues().ToString());
            if (test.Expected == NYdb::EStatus::PRECONDITION_FAILED) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                    "Client schema modifications are disabled for non-administrators");
            }
            const auto description = rootSession.DescribeTable(path).GetValueSync();
            UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
            const auto& changefeeds = description.GetTableDescription().GetChangefeedDescriptions();
            UNIT_ASSERT_VALUES_EQUAL(changefeeds.size(), test.Expected == NYdb::EStatus::SUCCESS ? 0u : 1u);
            if (!changefeeds.empty()) {
                UNIT_ASSERT_VALUES_EQUAL(changefeeds.front().GetName(), "feed");
            }
        }

        // The exception must not admit other ALTER TABLE operations.
        const auto unrelated = execute("ALTER TABLE `/Root/DropMarkedCdc` ADD COLUMN Value String;");
        UNIT_ASSERT_VALUES_EQUAL_C(unrelated.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED,
            unrelated.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(unrelated.GetIssues().ToString(),
            "Client schema modifications are disabled for non-administrators");
        const auto description = rootSession.DescribeTable("/Root/DropMarkedCdc").GetValueSync();
        UNIT_ASSERT_C(description.IsSuccess(), description.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(description.GetTableDescription().GetColumns().size(), 1);
    }

}

namespace {

void CheckSchemaModifications(bool enableClientModifications, bool admin, bool schemaRestrictions) {
    auto settings = Settings(enableClientModifications);
    settings.FeatureFlags.SetEnableClientSchemaRestrictions(schemaRestrictions);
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
    const bool allowed = (enableClientModifications && !schemaRestrictions) || admin;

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

        const TString truncateQuery = TStringBuilder() << "TRUNCATE TABLE `/Root/" << name << "`";
        const NYdb::TStatus truncate = generic
            ? queries.ExecuteQuery(truncateQuery, NYdb::NQuery::TTxControl::NoTx()).GetValueSync()
            : session.ExecuteSchemeQuery(truncateQuery).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(truncate.GetStatus(), (enableClientModifications || admin)
            ? NYdb::EStatus::SUCCESS : NYdb::EStatus::PRECONDITION_FAILED, truncate.GetIssues().ToString());

        for (const TString& query : TVector<TString>{
            TStringBuilder() << "CREATE TABLE `/Root/" << name << "New` (Key Uint64, PRIMARY KEY(Key))",
            TStringBuilder() << "ALTER TABLE `/Root/" << name << "` ADD COLUMN Value String",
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

} // namespace

} // namespace NKikimr::NKqp
