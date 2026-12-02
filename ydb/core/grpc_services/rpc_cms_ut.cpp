#include "local_rpc/local_rpc.h"
#include "rpc_calls.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/change_exchange/change_exchange.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_operation_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/cms/cms.h>
#include <library/cpp/json/json_reader.h>
#include <util/string/builder.h>

#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/unknown_field_set.h>

#include <memory>
#include <string>

namespace NKikimr::NGRpcService {

    using namespace NDataShard;
    using namespace Tests;

    namespace {

        const TString Database = "/Root/ReadOnlyDatabase";

        TString ProgressText(const Ydb::Operations::Operation& operation) {
            if (!operation.has_metadata()) {
                return {};
            }
            Ydb::Cms::DatabaseReadOnlyMetadata metadata;
            UNIT_ASSERT_C(operation.metadata().UnpackTo(&metadata), "Unexpected read-only metadata: " << operation.DebugString());
            return metadata.details();
        }

        NKqp::TKikimrSettings Settings(ui32 dynamicNodeCount = 1) {
            NKikimrPQ::TPQConfig pq;
            pq.SetEnabled(true);
            pq.SetEnableProtoSourceIdInfo(true);
            pq.SetTopicsAreFirstClassCitizen(true);
            pq.SetMaxReadCookies(10);
            pq.AddClientServiceType()->SetName("data-streams");
            pq.SetCheckACL(false);
            pq.SetRequireCredentialsInNewProtocol(false);
            pq.MutableQuotingConfig()->SetEnableQuoting(false);
            return NKqp::TKikimrSettings().SetUseRealThreads(false).SetPQConfig(pq).SetWithSampleTables(false).SetDynamicNodeCount(dynamicNodeCount).SetStoragePoolTypes(
                dynamicNodeCount > 1 ? TVector<TString>{"hdd1", "hdd2"} : TVector<TString>{"hdd1"});
        }

        struct TEnv {
            NKqp::TKikimrRunner Kikimr;
            TServer::TPtr Server;
            TTestActorRuntime& Runtime;
            TTenants Tenants;
            TActorId Sender;
            ui64 TableSchemeShard = 0;
            std::shared_ptr<grpc::Channel> Channel;
            std::unique_ptr<Ydb::Cms::V1::CmsService::Stub> Cms;
            std::unique_ptr<Ydb::Operation::V1::OperationService::Stub> Operations;

            explicit TEnv(ui32 dynamicNodeCount = 1, bool externalSubdomain = true)
                : Kikimr(Settings(dynamicNodeCount))
                , Server(&Kikimr.GetTestServer())
                , Runtime(*Server->GetRuntime())
                , Tenants(Server)
                , Sender(Runtime.AllocateEdgeActor())
                , Channel(grpc::CreateChannel(Kikimr.GetEndpoint().c_str(), grpc::InsecureChannelCredentials()))
                , Cms(Ydb::Cms::V1::CmsService::NewStub(Channel))
                , Operations(Ydb::Operation::V1::OperationService::NewStub(Channel))
            {
                CreateDatabase(Database, "hdd1", externalSubdomain);
            }

            void CreateDatabase(const TString& path, const TString& storageKind = "hdd1", bool externalSubdomain = true) {
                using TCreate = TGrpcRequestOperationCall<Ydb::Cms::CreateDatabaseRequest, Ydb::Cms::CreateDatabaseResponse>;
                Ydb::Cms::CreateDatabaseRequest request;
                request.set_path(path);
                if (!externalSubdomain) {
                    request.mutable_options()->set_disable_external_subdomain(true);
                }
                auto* storage = request.mutable_resources()->add_storage_units();
                storage->set_unit_kind(storageKind);
                storage->set_count(1);
                auto response = Runtime.WaitFuture(NRpcService::DoLocalRpc<TCreate>(
                    std::move(request), "", "", Runtime.GetActorSystem(0)));
                UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());
                Tenants.Run(path, 1);
                Ydb::Cms::GetDatabaseStatusResult state;
                for (ui32 attempt = 0; attempt < 300; ++attempt) {
                    auto request = MakeHolder<NConsole::TEvConsole::TEvGetTenantStatusRequest>();
                    request->Record.MutableRequest()->set_path(path);
                    Runtime.SendToPipe(MakeConsoleID(), Sender, request.Release(), 0, GetPipeConfigWithRetries());
                    auto result = Runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvGetTenantStatusResponse>(Sender, TDuration::Seconds(30));
                    UNIT_ASSERT_C(result, "No status of the database " << path);
                    UNIT_ASSERT(result->Get()->Record.GetResponse().operation().result().UnpackTo(&state));
                    if (state.state() == Ydb::Cms::GetDatabaseStatusResult::RUNNING) {
                        return;
                    }
                    Runtime.SimulateSleep(TDuration::MilliSeconds(100));
                }
                UNIT_FAIL("The database " << path << " is not running: " << state.DebugString());
            }

            Ydb::Cms::GetDatabaseStatusResult DatabaseStatus() {
                auto request = MakeHolder<NConsole::TEvConsole::TEvGetTenantStatusRequest>();
                request->Record.MutableRequest()->set_path(Database);
                Runtime.SendToPipe(MakeConsoleID(), Sender, request.Release(), 0, GetPipeConfigWithRetries());
                auto response = Runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvGetTenantStatusResponse>(Sender);
                const auto& operation = response->Get()->Record.GetResponse().operation();
                UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::SUCCESS, operation.DebugString());
                Ydb::Cms::GetDatabaseStatusResult status;
                UNIT_ASSERT(operation.result().UnpackTo(&status));
                return status;
            }

            Ydb::Operations::Operation Alter(Ydb::Cms::AlterDatabaseRequest request) {
                if (request.path().empty()) {
                    request.set_path(Database);
                }
                return Kikimr.RunCall([&] {
                    grpc::ClientContext context;
                    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
                    Ydb::Cms::AlterDatabaseResponse response;
                    const auto status = Cms->AlterDatabase(&context, request, &response);
                    UNIT_ASSERT_C(status.ok(), status.error_message());
                    return response.operation();
                });
            }

            Ydb::Operations::Operation SetDataReadOnly(bool readOnly,
                                                       Ydb::Operations::OperationParams::OperationMode mode = Ydb::Operations::OperationParams::ASYNC,
                                                       const TString& key = {})
            {
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_data_read_only(readOnly);
                request.set_idempotency_key(key);
                request.mutable_operation_params()->set_operation_mode(mode);
                return Alter(std::move(request));
            }

            Ydb::Operations::Operation Remove() {
                return Kikimr.RunCall([&] {
                    grpc::ClientContext context;
                    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
                    Ydb::Cms::RemoveDatabaseRequest request;
                    request.set_path(Database);
                    request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
                    Ydb::Cms::RemoveDatabaseResponse response;
                    const auto status = Cms->RemoveDatabase(&context, request, &response);
                    UNIT_ASSERT_C(status.ok(), status.error_message());
                    return response.operation();
                });
            }

            Ydb::Operations::Operation Get(const TString& id) {
                return Kikimr.RunCall([&] {
                    grpc::ClientContext context;
                    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
                    Ydb::Operations::GetOperationRequest request;
                    request.set_id(id);
                    Ydb::Operations::GetOperationResponse response;
                    const auto status = Operations->GetOperation(&context, request, &response);
                    UNIT_ASSERT_C(status.ok(), status.error_message());
                    return response.operation();
                });
            }

            Ydb::Operations::Operation Wait(const TString& id) {
                Ydb::Operations::Operation result;
                for (ui32 attempt = 0; attempt < 300; ++attempt) {
                    result = Get(id);
                    if (result.ready()) {
                        if (result.status() != Ydb::StatusIds::SUCCESS) {
                            Cerr << "Database read-only operation: " << result.ShortDebugString() << Endl;
                        }
                        return result;
                    }
                    Runtime.SimulateSleep(TDuration::MilliSeconds(100));
                }
                UNIT_FAIL("CMS database read-only operation did not finish: " << result.DebugString());
                return result;
            }

            TString WaitProgress(const TString& id, const TString& expected) {
                Ydb::Operations::Operation operation;
                for (ui32 attempt = 0; attempt < 100; ++attempt) {
                    operation = Get(id);
                    UNIT_ASSERT_C(!operation.ready(), "Operation completed while waiting for progress: " << operation.DebugString());
                    const auto text = ProgressText(operation);
                    if (text.Contains(expected)) {
                        return text;
                    }
                    Runtime.SimulateSleep(TDuration::MilliSeconds(100));
                }
                UNIT_FAIL("No public read-only progress containing '" << expected << "': " << operation.DebugString());
                return {};
            }

            auto CreateTable(bool cdc = false, bool resolved = false, bool initialScan = false) {
                const auto created = Scheme("CREATE TABLE `Table` (key Uint32, value Uint32, PRIMARY KEY (key)) "
                                            "WITH (UNIFORM_PARTITIONS = 2);");
                UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
                auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
                request->DatabaseName = Database;
                auto& entry = request->ResultSet.emplace_back();
                entry.Path = NKikimr::SplitPath(Database + "/Table");
                entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpTable;
                entry.SyncVersion = true;
                Runtime.Send(new IEventHandle(MakeSchemeCacheID(), Sender,
                                              new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release())));
                auto response = Runtime.GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(Sender);
                const auto& navigation = *response->Get()->Request;
                UNIT_ASSERT_VALUES_EQUAL(navigation.ResultSet.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL_C(navigation.ErrorCount, 0,
                                           "Table navigation status: " << ui32(navigation.ResultSet.front().Status));
                const auto tableId = navigation.ResultSet.front().TableId;
                TableSchemeShard = tableId.PathId.OwnerId;
                auto table = std::make_pair(GetTableShards(Server, Sender, Database + "/Table"), tableId);
                if (cdc) {
                    AddStream(resolved, initialScan);
                }
                return table;
            }

            void AddStream(bool resolved = false, bool initialScan = false) {
                TShardedTableOptions::TCdcStream stream{
                    .Name = "Stream",
                    .Mode = NKikimrSchemeOp::ECdcStreamModeUpdate,
                    .Format = NKikimrSchemeOp::ECdcStreamFormatJson,
                    .TopicPartitions = 2,
                };
                if (resolved) {
                    stream.VirtualTimestamps = true;
                    stream.ResolvedTimestamps = TDuration::Seconds(1);
                }
                if (initialScan) {
                    stream.InitialState = NKikimrSchemeOp::ECdcStreamStateScan;
                }
                auto notification = MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>();
                notification->Record.SetTxId(AsyncAlterAddStream(Server, Database, "Table", stream));
                Runtime.SendToPipe(TableSchemeShard, Sender, notification.Release(), 0, GetPipeConfigWithRetries());
                Runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(Sender);
            }

            auto Write(const TString& sql) {
                auto client = Kikimr.GetQueryClient(NYdb::NQuery::TClientSettings().Database(Database).DiscoveryMode(NYdb::EDiscoveryMode::Off));
                return Kikimr.RunCall([&] {
                    return client.ExecuteQuery(sql, NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
                                               NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(30)).RetrySettings(NYdb::NRetry::TRetryOperationSettings().MaxRetries(0)))
                        .ExtractValueSync();
                });
            }

            NYdb::NQuery::TExecuteQueryResult Scheme(const TString& sql) {
                auto client = Kikimr.GetQueryClient(NYdb::NQuery::TClientSettings().Database(Database).DiscoveryMode(NYdb::EDiscoveryMode::Off));
                return Kikimr.RunCall([&] {
                    return client.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(),
                                               NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(30)).RetrySettings(NYdb::NRetry::TRetryOperationSettings().MaxRetries(0)))
                        .ExtractValueSync();
                });
            }

            std::shared_ptr<NYdb::NTopic::IReadSession> Reader() {
                NYdb::NTopic::TTopicClient client(Kikimr.GetDriver(), NYdb::NTopic::TTopicClientSettings().Database(Database).DiscoveryMode(NYdb::EDiscoveryMode::Off));
                return client.CreateReadSession(NYdb::NTopic::TReadSessionSettings().WithoutConsumer().ReadFromTimestamp(TInstant::Zero()).AppendTopics(NYdb::NTopic::TTopicReadSettings((Database + "/Table/Stream").c_str()).AppendPartitionIds(0).AppendPartitionIds(1)));
            }

            void ExpectChange(const std::shared_ptr<NYdb::NTopic::IReadSession>& reader, ui32 key, ui32 value) {
                for (;;) {
                    auto event = Kikimr.RunCall([&] { return reader->GetEvent(true); });
                    UNIT_ASSERT(event);
                    if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                        start->Confirm();
                    } else if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                        for (const auto& message : data->GetMessages()) {
                            NJson::TJsonValue body;
                            UNIT_ASSERT(NJson::ReadJsonTree(TString(message.GetData()), &body));
                            if (body.Has("resolved")) {
                                continue;
                            }
                            UNIT_ASSERT_VALUES_EQUAL(body["key"][0].GetInteger(), key);
                            UNIT_ASSERT_VALUES_EQUAL(body["update"]["value"].GetInteger(), value);
                            return;
                        }
                    } else if (auto* stop = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                        stop->Confirm();
                    } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                        UNIT_FAIL(closed->DebugString());
                    }
                }
            }
        };

    } // anonymous namespace

    Y_UNIT_TEST_SUITE(CmsDatabaseReadOnly) {
        Y_UNIT_TEST(SdkPreservesDataReadOnlyPresence) {
            Ydb::Cms::AlterDatabaseRequest request;
            NYdb::NCms::TAlterDatabaseSettings().SerializeTo(request);
            UNIT_ASSERT(!request.has_data_read_only());
            NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(false).SerializeTo(request);
            UNIT_ASSERT(request.has_data_read_only());
            UNIT_ASSERT(!request.data_read_only());
            NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(true).SerializeTo(request);
            UNIT_ASSERT(request.has_data_read_only() && request.data_read_only());
            const auto settings = NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(false);
            const auto copy = settings;
            request.Clear();
            copy.SerializeTo(request);
            UNIT_ASSERT(request.has_data_read_only());
            UNIT_ASSERT(!request.data_read_only());
        }

        Y_UNIT_TEST(OperationWaitsForTopicAckAndDisablingReadOnlyRestoresWrites) {
            TEnv env;
            const auto [shards, tableId] = env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteResponse> ack(env.Runtime);
            auto write = env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);");
            UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
            env.Runtime.WaitFor("CDC write acknowledgement", [&] { return !ack.empty(); });

            THashSet<ui64> sealed;
            auto observer = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseFreezeResult>([&](auto& ev) {
                const auto& result = ev->Get()->Record;
                if (result.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::DRAIN_CDC) {
                    sealed.insert(result.GetTabletId());
                }
            });
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT(!readOnly.id().empty());
            UNIT_ASSERT(!readOnly.ready());
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());

            // Observe installation on every shard rather than relying on elapsed time.
            env.Runtime.WaitFor("all shards sealed", [&] { return sealed.size() == shards.size(); });
            auto rejected = env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);");
            UNIT_ASSERT(!rejected.IsSuccess());
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            auto read = env.Write("SELECT * FROM `Table`;");
            UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());

            ack.Stop().Unblock();
            const auto done = env.Wait(readOnly.id());
            UNIT_ASSERT_VALUES_EQUAL_C(done.status(), Ydb::StatusIds::SUCCESS, done.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(ReadTable(env.Server, shards, tableId), "key = 1, value = 10\n");
            auto reader = env.Reader();
            env.ExpectChange(reader, 1, 10);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto after = env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);");
            UNIT_ASSERT_C(after.IsSuccess(), after.GetIssues().ToString());
            env.ExpectChange(reader, 2, 20);
            env.Kikimr.RunCall([&] { return reader->Close(TDuration::Seconds(5)); });
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(DataReadOnlyIsExclusiveIncludingFalse) {
            TEnv env;
            const auto* descriptor = Ydb::Cms::AlterDatabaseRequest::descriptor();
            for (const bool readOnly : {false, true}) {
                for (int i = 0; i < descriptor->field_count(); ++i) {
                    const auto* field = descriptor->field(i);
                    if (field->number() == 1 || field->number() == 7 || field->number() == 8 || field->number() == 10 || field->number() == 15)
                    {
                        continue;
                    }
                    Ydb::Cms::AlterDatabaseRequest request;
                    request.set_data_read_only(readOnly);
                    const auto* reflection = request.GetReflection();
                    UNIT_ASSERT_C(field->cpp_type() == google::protobuf::FieldDescriptor::CPPTYPE_MESSAGE, field->full_name());
                    if (field->is_repeated()) {
                        reflection->AddMessage(&request, field);
                    } else {
                        reflection->MutableMessage(&request, field);
                    }
                    const auto result = env.Alter(std::move(request));
                    UNIT_ASSERT(result.ready());
                    UNIT_ASSERT_VALUES_EQUAL_C(result.status(), Ydb::StatusIds::BAD_REQUEST, field->name());
                }
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_data_read_only(readOnly);
                request.GetReflection()->MutableUnknownFields(&request)->AddVarint(100, 1);
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(request)).status(), Ydb::StatusIds::BAD_REQUEST);
            }
        }

        Y_UNIT_TEST(InvalidDatabaseGenerationAndOperationParametersDoNotChangeDataReadOnly) {
            TEnv env;
            env.CreateTable();
            for (const bool readOnly : {false, true}) {
                Ydb::Cms::AlterDatabaseRequest missing;
                missing.set_path("/Root/DoesNotExist");
                missing.set_data_read_only(readOnly);
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(missing)).status(), Ydb::StatusIds::NOT_FOUND);

                Ydb::Cms::AlterDatabaseRequest stale;
                stale.set_data_read_only(readOnly);
                stale.set_generation(Max<ui64>());
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(stale)).status(), Ydb::StatusIds::BAD_REQUEST);

                for (const auto mode : {Ydb::Operations::OperationParams::SYNC, Ydb::Operations::OperationParams::ASYNC}) {
                    for (const bool cancel : {false, true}) {
                        Ydb::Cms::AlterDatabaseRequest request;
                        request.set_data_read_only(readOnly);
                        auto* params = request.mutable_operation_params();
                        params->set_operation_mode(mode);
                        if (cancel) {
                            params->mutable_cancel_after()->set_seconds(60);
                        } else {
                            params->mutable_forget_after()->set_seconds(60);
                        }
                        const auto rejected = env.Alter(std::move(request));
                        UNIT_ASSERT(rejected.ready());
                        UNIT_ASSERT_VALUES_EQUAL(rejected.status(), Ydb::StatusIds::UNSUPPORTED);
                    }
                }
            }
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
        }

        Y_UNIT_TEST(PendingRequestIsDeduplicatedAndBlocksConflictingChanges) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); });
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT(!readOnly.ready());
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true).id(), readOnly.id());

            Ydb::Cms::AlterDatabaseRequest attributes;
            (*attributes.mutable_alter_attributes())["blocked"] = "value";
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(attributes)).status(), Ydb::StatusIds::UNAVAILABLE);
            auto remove = [&] {
                return env.Kikimr.RunCall([&] {
                    grpc::ClientContext context;
                    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
                    Ydb::Cms::RemoveDatabaseRequest request;
                    request.set_path(Database);
                    request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
                    Ydb::Cms::RemoveDatabaseResponse response;
                    const auto status = env.Cms->RemoveDatabase(&context, request, &response);
                    UNIT_ASSERT_C(status.ok(), status.error_message());
                    return response.operation();
                });
            };
            UNIT_ASSERT_VALUES_EQUAL(remove().status(), Ydb::StatusIds::UNAVAILABLE);
            delivery.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(remove().status(), Ydb::StatusIds::PRECONDITION_FAILED);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        }

        Y_UNIT_TEST(LegacyConsoleSuccessDoesNotAcknowledgeDataReadOnly) {
            TEnv env;
            for (const bool readOnly : {false, true}) {
                auto legacy = env.Runtime.AddObserver<NConsole::TEvConsole::TEvAlterTenantResponse>([](auto& ev) {
                    auto* operation = ev->Get()->Record.MutableResponse()->mutable_operation();
                    operation->set_ready(true);
                    operation->set_status(Ydb::StatusIds::SUCCESS);
                    operation->clear_id();
                });
                const auto result = env.SetDataReadOnly(readOnly);
                UNIT_ASSERT(result.ready());
                UNIT_ASSERT_VALUES_EQUAL(result.status(), Ydb::StatusIds::UNSUPPORTED);
            }
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(SyncTimeoutDoesNotCancelDurableOperation) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); });
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_data_read_only(true);
            request.set_idempotency_key("timeout");
            auto* params = request.mutable_operation_params();
            params->set_operation_mode(Ydb::Operations::OperationParams::SYNC);
            params->mutable_operation_timeout()->set_seconds(1);
            const auto timedOut = env.Alter(std::move(request));
            UNIT_ASSERT_VALUES_EQUAL(timedOut.status(), Ydb::StatusIds::TIMEOUT);
            const auto operation = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "timeout");
            UNIT_ASSERT(!operation.id().empty());
            UNIT_ASSERT(!operation.ready());
            delivery.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(SdkOperationTimeoutDoesNotCancelDurableReadOnlyOperation) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); });

            // Start an explicitly keyed operation through the public API;
            // the unkeyed SDK request must join this same pending read-only.
            const auto operation = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "sdk-timeout");
            UNIT_ASSERT(!operation.id().empty());
            UNIT_ASSERT(!env.Get(operation.id()).ready());
            TString sdkOperationId;
            auto observer = env.Runtime.AddObserver<NConsole::TEvConsole::TEvAlterTenantResponse>([&](auto& ev) {
                const auto& response = ev->Get()->Record.GetResponse().operation();
                if (!response.ready()) {
                    sdkOperationId = response.id();
                }
            });

            NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(env.Kikimr.GetEndpoint()).SetDatabase("/Root"));
            NYdb::NCms::TCmsClient client(driver, NYdb::TCommonClientSettings().DiscoveryMode(NYdb::EDiscoveryMode::Off));
            const auto result = client.AlterDatabase(Database,
                NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(true).OperationTimeout(TDuration::Seconds(1)));
            // Do not set ClientTimeout or Deadline: neither may mask a missing
            // OperationTimeout. This wait only bounds the test itself.
            const auto deadline = TInstant::Now() + TDuration::Seconds(10);
            // Let gRPC threads run between bounded simulation steps. An
            // unpaced simulation can hit the runtime's scheduled-event limit
            // before the wall-clock guard expires.
            while (!result.Wait(TDuration::MilliSeconds(1)) && TInstant::Now() < deadline) {
                env.Runtime.SimulateSleep(TDuration::MilliSeconds(10));
            }
            const bool completed = result.HasValue() || result.HasException();
            if (!completed) {
                delivery.Stop().Unblock();
            }
            // Cancel any pending SDK poll before asserting, so a regression
            // cannot leave an unbounded request running during test teardown.
            env.Kikimr.RunCall([&] {
                driver.Stop(true);
                return true;
            });
            observer.Remove();
            UNIT_ASSERT_VALUES_EQUAL(sdkOperationId, operation.id());
            UNIT_ASSERT_C(completed, "SDK read-only ignored OperationTimeout(1s): future is still pending after 10s without ClientTimeout");
            const auto timedOut = result.GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(timedOut.GetStatus(), NYdb::EStatus::TIMEOUT, timedOut.GetIssues().ToString());

            // Timeout finishes only the SDK wait. The original operation and
            // its idempotency key must survive while CDC delivery is blocked.
            UNIT_ASSERT(!env.Get(operation.id()).ready());
            const auto pending = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "sdk-timeout");
            UNIT_ASSERT_VALUES_EQUAL(pending.id(), operation.id());
            UNIT_ASSERT(!pending.ready());
            delivery.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto repeated = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "sdk-timeout");
            UNIT_ASSERT_VALUES_EQUAL(repeated.id(), operation.id());
            UNIT_ASSERT(repeated.ready());
            UNIT_ASSERT_VALUES_EQUAL(repeated.status(), Ydb::StatusIds::SUCCESS);

            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(PendingMetadataReportsAcceptedSchemaWork) {
            TEnv env;
            env.CreateTable();
            TBlockEvents<TEvDataShard::TEvProposeTransaction> schema(env.Runtime, [](const auto& ev) {
                return ev->Get()->Record.GetTxKind() == NKikimrTxDataShard::TX_KIND_SCHEME;
            });
            const auto txId = AsyncAlterAddExtraColumn(env.Server, Database, "Table");
            env.Runtime.WaitFor("accepted schema operation awaiting DataShard", [&] { return !schema.empty(); });
            const auto readOnly = env.SetDataReadOnly(true);
            const auto progress = env.WaitProgress(readOnly.id(), "previously accepted schema operations");
            UNIT_ASSERT_STRING_CONTAINS(progress, "previously accepted schema operations");
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());

            schema.Stop().Unblock();
            auto notification = MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>();
            notification->Record.SetTxId(txId);
            env.Runtime.SendToPipe(env.TableSchemeShard, env.Sender, notification.Release(), 0, GetPipeConfigWithRetries());
            env.Runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(PendingMetadataReportsCdcWaitAndRecoversAfterConsoleRestart) {
            TEnv env;
            const auto [shards, tableId] = env.CreateTable(true);
            Y_UNUSED(tableId);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); });
            ui64 pendingShard = 0;
            THashSet<ui64> participants;
            auto issues = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseFreezeResult>([&](auto& ev) {
                auto& response = ev->Get()->Record;
                participants.insert(response.GetTabletId());
                if (!response.GetReady() && response.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::DRAIN_CDC) {
                    pendingShard = response.GetTabletId();
                    response.SetIssue("Test topic acknowledgement is held");
                }
            });
            const auto readOnly = env.SetDataReadOnly(true);
            auto checkProgress = [&] {
                const auto progress = env.WaitProgress(readOnly.id(), "Test topic acknowledgement is held");
                UNIT_ASSERT_STRING_CONTAINS(progress, "DRAIN_CDC");
                UNIT_ASSERT(pendingShard);
                UNIT_ASSERT_STRING_CONTAINS(progress, ToString(pendingShard));
                // Service tables also belong to the database. Every participant
                // has replied at FENCE_WRITES before the worker reaches DRAIN_CDC.
                UNIT_ASSERT_C(participants.size() >= shards.size(), progress);
                UNIT_ASSERT_STRING_CONTAINS(progress, TStringBuilder() << "of " << participants.size() << " DataShards");
                UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            };
            checkProgress();
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            checkProgress();

            issues.Remove();
            delivery.Stop().Unblock();
            const auto completed = env.Wait(readOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(completed.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(completed.issues_size(), 0);
            UNIT_ASSERT(!completed.has_metadata());
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(SupersededWorkerCannotOverwritePendingMetadata) {
            TEnv env;
            env.CreateTable();
            TActorId oldWorker;
            TActorId newWorker;
            auto requests = env.Runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze>([&](auto& ev) {
                if (!oldWorker && ev->Get()->Record.GetFreeze()) {
                    oldWorker = ev->Sender;
                } else if (!ev->Get()->Record.GetFreeze()) {
                    newWorker = ev->Sender;
                }
            });
            TBlockEvents<TEvDataShard::TEvDatabaseFreezeResult> cdc(env.Runtime, [](const auto& ev) {
                return ev->Get()->Record.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::DRAIN_CDC;
            });
            const auto readOnly = env.SetDataReadOnly(true);
            env.WaitProgress(readOnly.id(), "DRAIN_CDC");
            TBlockEvents<NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult> progress(env.Runtime, [&](const auto& ev) {
                return oldWorker && ev->Sender == oldWorker && !ev->Get()->Record.GetReady()
                    && ev->Get()->Record.GetIssue().Contains("DRAIN_CDC");
            });
            env.Runtime.WaitFor("old Console worker progress", [&] { return !progress.empty(); }, TDuration::Seconds(10));
            TBlockEvents<TEvDataShard::TEvDatabaseFreezeResult> open(env.Runtime, [](const auto& ev) {
                return ev->Get()->Record.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::OPEN;
            });
            const auto readWrite = env.SetDataReadOnly(false);
            env.Runtime.WaitFor("pending read-write acknowledgement", [&] { return !open.empty(); });
            env.WaitProgress(readWrite.id(), "OPEN");
            UNIT_ASSERT(newWorker);
            // Fresh progress must not hide an incorrectly accepted stale update.
            TBlockEvents<NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult> freshProgress(env.Runtime, [&](const auto& ev) {
                return ev->Sender == newWorker && !ev->Get()->Record.GetReady();
            });

            // A stale sender must be rejected even if it claims the new epoch.
            auto stale = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDatabaseFreezeResult>();
            stale->Record.CopyFrom(progress.front()->Get()->Record);
            stale->Record.SetEpoch(open.front()->Get()->Record.GetEpoch());
            stale->Record.SetIssue("Obsolete Console worker progress");
            env.Runtime.Send(new IEventHandle(progress.front()->GetRecipientRewrite(), oldWorker, stale.Release()));
            progress.Stop().Unblock();
            env.Runtime.SimulateSleep(TDuration::Seconds(1));
            const auto pending = env.Get(readWrite.id());
            UNIT_ASSERT(!pending.ready());
            const auto text = ProgressText(pending);
            UNIT_ASSERT_STRING_CONTAINS(text, "OPEN");
            UNIT_ASSERT(!text.Contains("Obsolete"));
            UNIT_ASSERT(!text.Contains("DRAIN_CDC"));
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);

            open.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            freshProgress.Stop().Unblock();
            cdc.Stop().Unblock();
            env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
            const auto completed = env.Get(readWrite.id());
            UNIT_ASSERT(completed.ready());
            UNIT_ASSERT_VALUES_EQUAL(completed.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(!completed.has_metadata());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
        }

        Y_UNIT_TEST(HistoricalIdempotencyKeysSurviveConsoleRestart) {
            TEnv env;
            env.CreateTable();
            struct TRecorded {
                bool DataReadOnly;
                TString Key;
                TString Id;
            };
            TVector<TRecorded> history;
            for (ui32 cycle = 0; cycle < 3; ++cycle) {
                for (const bool readOnly : {true, false}) {
                    const TString key = TStringBuilder() << "history-" << cycle << "-" << readOnly;
                    const auto operation = env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, key);
                    UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
                    history.push_back({readOnly, key, operation.id()});
                }
            }
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            for (const auto& item : history) {
                const auto repeated = env.SetDataReadOnly(item.DataReadOnly, Ydb::Operations::OperationParams::ASYNC, item.Key);
                UNIT_ASSERT_VALUES_EQUAL(repeated.id(), item.Id);
                UNIT_ASSERT(repeated.ready());
                UNIT_ASSERT_VALUES_EQUAL(repeated.status(), Ydb::StatusIds::SUCCESS);
                const auto conflict = env.SetDataReadOnly(!item.DataReadOnly, Ydb::Operations::OperationParams::ASYNC, item.Key);
                UNIT_ASSERT(conflict.ready());
                UNIT_ASSERT_VALUES_EQUAL(conflict.status(), Ydb::StatusIds::BAD_REQUEST);
            }
            // Replaying a historical read-only must not install a new fence.
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            const auto active = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "active-read-only");
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(active.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto& oldReadWrite = history[1];
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, oldReadWrite.Key).id(), oldReadWrite.Id);
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
            const auto readWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "active-read-write");
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(CancelledDataReadOnlyIdempotencyKeySurvivesConsoleRestart) {
            TEnv env;
            env.CreateTable();
            TBlockEvents<TEvDataShard::TEvDatabaseFreezeResult> cdc(env.Runtime, [](const auto& ev) {
                return ev->Get()->Record.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::DRAIN_CDC;
            });
            const auto readOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "cancelled-key");
            env.Runtime.WaitFor("pending CDC acknowledgement", [&] { return !cdc.empty(); });
            const auto rejected = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "cancelling-read-write");
            UNIT_ASSERT(rejected.ready());
            UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::UNAVAILABLE, rejected.DebugString());
            UNIT_ASSERT(rejected.id().empty());
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            // A rejected request must not reserve its key: it can be used for read-write.
            const auto readWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "cancelling-read-write");
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            cdc.Stop().Unblock();
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            const auto repeated = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "cancelled-key");
            UNIT_ASSERT_VALUES_EQUAL(repeated.id(), readOnly.id());
            UNIT_ASSERT(repeated.ready());
            UNIT_ASSERT_VALUES_EQUAL(repeated.status(), Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "cancelled-key").status(), Ydb::StatusIds::BAD_REQUEST);
            const auto repeatedReadWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "cancelling-read-write");
            UNIT_ASSERT_VALUES_EQUAL(repeatedReadWrite.id(), readWrite.id());
            UNIT_ASSERT(repeatedReadWrite.ready());
            UNIT_ASSERT_VALUES_EQUAL(repeatedReadWrite.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
        }

        Y_UNIT_TEST(DifferentDatabasesHaveIndependentIdempotencyKeys) {
            TEnv env(2);
            const TString otherDatabase = "/Root/OtherReadOnlyDatabase";
            env.CreateDatabase(otherDatabase, "hdd2");
            auto setOtherDataReadOnly = [&](bool readOnly, const TString& key) {
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_path(otherDatabase);
                request.set_data_read_only(readOnly);
                request.set_idempotency_key(key);
                request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
                return env.Alter(std::move(request));
            };
            const auto first = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "shared-key");
            const auto second = setOtherDataReadOnly(true, "shared-key");
            UNIT_ASSERT(first.id() != second.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(first.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(second.id()).status(), Ydb::StatusIds::SUCCESS);
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "shared-key").id(), first.id());
            UNIT_ASSERT_VALUES_EQUAL(setOtherDataReadOnly(true, "shared-key").id(), second.id());
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "shared-key").status(), Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(setOtherDataReadOnly(false, "shared-key").status(), Ydb::StatusIds::BAD_REQUEST);
            const auto readWriteFirst = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "shared-read-write-key");
            const auto readWriteSecond = setOtherDataReadOnly(false, "shared-read-write-key");
            UNIT_ASSERT(readWriteFirst.id() != readWriteSecond.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWriteFirst.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWriteSecond.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(RecreatedDatabaseHasIndependentIdempotencyKeys) {
            TEnv env;
            const auto oldDataReadOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "incarnation-key");
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(oldDataReadOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto oldReadWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "incarnation-read-write-key");
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(oldReadWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto removal = env.Remove();
            UNIT_ASSERT(!removal.id().empty());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(removal.id()).status(), Ydb::StatusIds::SUCCESS);
            env.Tenants.Stop(Database);
            env.CreateDatabase(Database);
            const auto newDataReadOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "incarnation-key");
            UNIT_ASSERT(!newDataReadOnly.id().empty());
            UNIT_ASSERT(newDataReadOnly.id() != oldDataReadOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(newDataReadOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "incarnation-key").id(), newDataReadOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(oldDataReadOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto newReadWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "incarnation-read-write-key");
            UNIT_ASSERT(newReadWrite.id() != oldReadWrite.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(newReadWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(IdempotencyAndOperationHistorySurviveConsoleRestart) {
            TEnv env;
            env.CreateTable();
            const auto first = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "read-only-key");
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(first.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto repeat = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "read-only-key");
            UNIT_ASSERT_VALUES_EQUAL(repeat.id(), first.id());
            const auto conflict = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "read-only-key");
            UNIT_ASSERT_VALUES_EQUAL(conflict.status(), Ydb::StatusIds::BAD_REQUEST);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            const auto old = env.Get(first.id());
            UNIT_ASSERT(old.ready());
            UNIT_ASSERT_VALUES_EQUAL(old.status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(DataReadOnlyAfterFailedRemovalSurvivesConsoleRestart) {
            TEnv env;
            env.CreateTable(true);
            {
                ui32 failedRemovals = 0;
                auto failure = env.Runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
                    const auto& transaction = ev->Get()->Record.GetTransaction().GetModifyScheme();
                    const auto type = transaction.GetOperationType();
                    if ((type != NKikimrSchemeOp::ESchemeOpForceDropSubDomain
                         && type != NKikimrSchemeOp::ESchemeOpForceDropExtSubDomain)
                        || transaction.GetWorkingDir() + "/" + transaction.GetDrop().GetName() != Database)
                    {
                        return;
                    }
                    // Fail before the subdomain is dropped, but let Console run
                    // its normal removal-failure transaction and return to RUNNING.
                    ++failedRemovals;
                    auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(NTxProxy::TResultStatus::ExecError);
                    response->Record.SetSchemeShardStatus(NKikimrScheme::StatusPreconditionFailed);
                    response->Record.SetSchemeShardReason("Injected subdomain removal failure");
                    env.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.Release(), 0, ev->Cookie));
                    ev.Reset();
                });
                const auto removal = env.Remove();
                UNIT_ASSERT(!removal.id().empty());
                UNIT_ASSERT_VALUES_EQUAL(env.Wait(removal.id()).status(), Ydb::StatusIds::GENERIC_ERROR);
                UNIT_ASSERT_VALUES_EQUAL(failedRemovals, 1);
            }

            // Keep read-only pending across the reboot. Blocking the write itself
            // ensures that a topic cannot acknowledge it during recovery.
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); });
            const auto readOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "after-failed-removal");
            UNIT_ASSERT(!readOnly.id().empty());
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "after-failed-removal").id(), readOnly.id());

            auto checkPendingGuards = [&] {
                Ydb::Cms::AlterDatabaseRequest attributes;
                (*attributes.mutable_alter_attributes())["blocked"] = "value";
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(attributes)).status(), Ydb::StatusIds::UNAVAILABLE);
                UNIT_ASSERT_VALUES_EQUAL(env.Remove().status(), Ydb::StatusIds::UNAVAILABLE);
            };
            checkPendingGuards();

            // Removal failure resets TxId only in memory. After reboot the
            // persisted removal TxId must not change the database's identity.
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            const auto repeated = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "after-failed-removal");
            UNIT_ASSERT_VALUES_EQUAL_C(repeated.id(), readOnly.id(), "Console must recover the same read-only operation after a failed removal");
            UNIT_ASSERT(!repeated.ready());
            checkPendingGuards();

            delivery.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);

            // A completed read-only must also remain associated with the tenant:
            // Console must reject removal until an explicit read-write succeeds.
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            const auto completed = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "after-failed-removal");
            UNIT_ASSERT_VALUES_EQUAL(completed.id(), readOnly.id());
            UNIT_ASSERT(completed.ready());
            UNIT_ASSERT_VALUES_EQUAL(completed.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Remove().status(), Ydb::StatusIds::PRECONDITION_FAILED);
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());

            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        }

        Y_UNIT_TEST(SyncWaitsForApplication) {
            TEnv env;
            const auto [shards, tableId] = env.CreateTable();
            const auto operation = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::SYNC);
            UNIT_ASSERT(operation.ready());
            UNIT_ASSERT(!operation.id().empty());
            UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(ReadTable(env.Server, shards, tableId), "");
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, Ydb::Operations::OperationParams::SYNC).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
        }

        Y_UNIT_TEST(LastResolvedAcknowledgementIsRequired) {
            TEnv env;
            env.CreateTable(true, true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteResponse> ack(env.Runtime);
            const auto operation = env.SetDataReadOnly(true);
            env.Runtime.WaitFor("resolved writes to multiple topic partitions", [&] { return ack.size() >= 2; });
            UNIT_ASSERT(!env.Get(operation.id()).ready());
            ack.Unblock(ack.size() - 1);
            UNIT_ASSERT(!env.Get(operation.id()).ready());
            ack.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            // Force a distributed write after the final resolved version.
            const auto resumed = env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10), (2147483648, 20);");
            UNIT_ASSERT_C(resumed.IsSuccess(), resumed.GetIssues().ToString());
        }

        Y_UNIT_TEST(CancellationIsPublishedOnlyAfterCommit) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); });
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());

            TBlockEvents<TEvBlobStorage::TEvPut> commits(env.Runtime, [](const auto& ev) {
                return ev->Get()->Id.TabletID() == MakeConsoleID() && ev->Get()->Id.Channel() == 0;
            });
            using TAlter = TGrpcRequestOperationCall<Ydb::Cms::AlterDatabaseRequest, Ydb::Cms::AlterDatabaseResponse>;
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_path(Database);
            request.set_data_read_only(false);
            request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
            auto readWriteFuture = NRpcService::DoLocalRpc<TAlter>(std::move(request), "", "", env.Runtime.GetActorSystem(0));
            env.Runtime.WaitFor("Console cancellation awaiting commit", [&] { return !commits.empty(); });
            UNIT_ASSERT(!readWriteFuture.IsReady());
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());

            commits.Stop().Unblock();
            const auto readWrite = env.Runtime.WaitFuture(readWriteFuture).operation();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
            delivery.Stop().Unblock();
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        }

        Y_UNIT_TEST(DisablingReadOnlyCancelsPendingDrainAndIgnoresLateAcknowledgements) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteResponse> ack(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("unconfirmed CDC write", [&] { return !ack.empty(); });
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
            ack.Stop().Unblock();
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
        }

        Y_UNIT_TEST(PendingOperationSurvivesConsoleSchemeShardAndDataShardRestarts) {
            TEnv env;
            const auto [shards, tableId] = env.CreateTable(true);
            // Hold the write itself: after reboot a topic may confirm an already
            // persisted record through MaxSeqNo without replaying its old ACK.
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteResponse> ack(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); });
            const auto readOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "restart");
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            RebootTablet(env.Runtime, tableId.PathId.OwnerId, env.Sender);
            for (const auto shard : shards) {
                RebootTablet(env.Runtime, shard, env.Sender);
            }
            const auto retried = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "restart");
            UNIT_ASSERT_VALUES_EQUAL(retried.id(), readOnly.id());
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            delivery.Stop().Unblock();
            env.Runtime.WaitFor("replayed CDC write acknowledgement", [&] { return !ack.empty(); });
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            ack.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
            auto reader = env.Reader();
            env.ExpectChange(reader, 1, 10);
            env.Kikimr.RunCall([&] { return reader->Close(TDuration::Seconds(5)); });
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        }

        Y_UNIT_TEST(InitialScanFinalizationMustComplete) {
            TEnv env;
            env.CreateTable();
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            TBlockEvents<TEvDataShard::TEvCdcStreamScanResponse> scans(env.Runtime, [](const auto& ev) {
                return ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE;
            });
            env.AddStream(false, true);
            env.Runtime.WaitFor("initial scan completion", [&] { return !scans.empty(); });
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            scans.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            auto reader = env.Reader();
            env.ExpectChange(reader, 1, 10);
            env.Kikimr.RunCall([&] { return reader->Close(TDuration::Seconds(5)); });
        }

        Y_UNIT_TEST(EmptyDatabaseAndLegacyAlter) {
            TEnv env;
            Ydb::Cms::AlterDatabaseRequest attributes;
            (*attributes.mutable_alter_attributes())["test"] = "value";
            const auto altered = env.Alter(std::move(attributes));
            UNIT_ASSERT(altered.ready());
            UNIT_ASSERT_VALUES_EQUAL(altered.status(), Ydb::StatusIds::SUCCESS);
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(SchemaChangesAreBlockedUntilWritesResume) {
            TEnv env;
            env.CreateTable();
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(!env.Scheme("CREATE TABLE Other (key Uint32, PRIMARY KEY (key));").IsSuccess());
            UNIT_ASSERT(!env.Scheme("DROP TABLE `Table`;").IsSuccess());
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Scheme("CREATE TABLE Other (key Uint32, PRIMARY KEY (key));").IsSuccess());
        }

        Y_UNIT_TEST(FailedReadWriteTransitionKeepsSchemaFencedUntilSuccessfulRetry) {
            TEnv env;
            env.CreateTable();
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            bool failOnce = true;
            auto observer = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseFreezeResult>([&](auto& ev) {
                auto& result = ev->Get()->Record;
                if (failOnce && result.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::OPEN && result.GetReady() && result.GetStatus() == Ydb::StatusIds::SUCCESS)
                {
                    failOnce = false;
                    result.SetStatus(Ydb::StatusIds::UNAVAILABLE);
                    result.SetIssue("Injected read-write failure");
                }
            });
            const auto failed = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(failed.id()).status(), Ydb::StatusIds::UNAVAILABLE);
            UNIT_ASSERT(!env.Scheme("CREATE TABLE Other (key Uint32, PRIMARY KEY (key));").IsSuccess());
            Ydb::Cms::AlterDatabaseRequest attributes;
            (*attributes.mutable_alter_attributes())["after-read-write"] = "value";
            const auto generation = env.DatabaseStatus().generation();
            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                }
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(attributes).status(), Ydb::StatusIds::PRECONDITION_FAILED);
                const auto state = env.DatabaseStatus();
                UNIT_ASSERT_VALUES_EQUAL(state.generation(), generation);
                UNIT_ASSERT(!state.attributes().contains("after-read-write"));
            }
            observer.Remove();
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Scheme("CREATE TABLE Other (key Uint32, PRIMARY KEY (key));").IsSuccess());
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10), (2147483648, 20);").IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(attributes).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().attributes().at("after-read-write"), "value");
        }

        Y_UNIT_TEST(UnsupportedColumnTableDoesNotBlockRowTableWrites) {
            TEnv env;
            env.CreateTable();
            const auto column = env.Scheme("CREATE TABLE ColumnTable (key Uint64 NOT NULL, PRIMARY KEY (key)) WITH (STORE = COLUMN);");
            UNIT_ASSERT_C(column.IsSuccess(), column.GetIssues().ToString());
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::UNSUPPORTED);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            Ydb::Cms::AlterDatabaseRequest attributes;
            (*attributes.mutable_alter_attributes())["after-read-write"] = "value";
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(attributes).status(), Ydb::StatusIds::PRECONDITION_FAILED);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(attributes).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(ReadOnlyDatabaseRejectsQuotaChangesUntilWritesResume) {
            for (const bool externalSubdomain : {false, true}) {
                TEnv env(1, externalSubdomain);
                env.CreateTable();
                UNIT_ASSERT_VALUES_EQUAL(env.TableSchemeShard == Tests::SchemeRoot, !externalSubdomain);
                const auto readOnly = env.SetDataReadOnly(true);
                UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);

                Ydb::Cms::AlterDatabaseRequest quotas;
                quotas.set_idempotency_key("quota-after-read-write");
                quotas.mutable_database_quotas()->set_data_size_hard_quota(1ULL << 40);
                quotas.mutable_database_quotas()->set_data_size_soft_quota(1ULL << 39);
                auto* bucket = quotas.mutable_schema_operation_quotas()->add_leaky_bucket_quotas();
                bucket->set_bucket_size(1000);
                bucket->set_bucket_seconds(1);

                const auto initial = env.DatabaseStatus();
                const auto initialScheme = env.Kikimr.GetTestClient().Describe(&env.Runtime, Database);
                UNIT_ASSERT_C(initialScheme.GetStatus() == NKikimrScheme::StatusSuccess, initialScheme.DebugString());
                const auto& initialDomain = initialScheme.GetPathDescription().GetDomainDescription();
                for (const bool reboot : {false, true}) {
                    if (reboot) {
                        RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                    }
                    const auto rejected = env.Alter(quotas);
                    UNIT_ASSERT(rejected.ready());
                    UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::PRECONDITION_FAILED, rejected.DebugString());
                    const auto unchanged = env.DatabaseStatus();
                    UNIT_ASSERT_VALUES_EQUAL(unchanged.generation(), initial.generation());
                    UNIT_ASSERT_VALUES_EQUAL(unchanged.database_quotas().SerializeAsString(), initial.database_quotas().SerializeAsString());
                    UNIT_ASSERT_VALUES_EQUAL(unchanged.schema_operation_quotas().SerializeAsString(), initial.schema_operation_quotas().SerializeAsString());
                    const auto scheme = env.Kikimr.GetTestClient().Describe(&env.Runtime, Database);
                    UNIT_ASSERT_C(scheme.GetStatus() == NKikimrScheme::StatusSuccess, scheme.DebugString());
                    const auto& domain = scheme.GetPathDescription().GetDomainDescription();
                    UNIT_ASSERT_VALUES_EQUAL(domain.GetDatabaseQuotas().SerializeAsString(),
                        initialDomain.GetDatabaseQuotas().SerializeAsString());
                    UNIT_ASSERT_VALUES_EQUAL(domain.GetDeclaredSchemeQuotas().SerializeAsString(),
                        initialDomain.GetDeclaredSchemeQuotas().SerializeAsString());
                }

                const auto readWrite = env.SetDataReadOnly(false);
                UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
                const auto generation = env.DatabaseStatus().generation();
                const auto accepted = env.Alter(quotas);
                UNIT_ASSERT_VALUES_EQUAL_C(accepted.status(), Ydb::StatusIds::SUCCESS, accepted.DebugString());
                // Ordinary Alter accepts settings before SchemeShard applies them.
                Ydb::Cms::GetDatabaseStatusResult applied;
                NKikimrScheme::TEvDescribeSchemeResult scheme;
                for (ui32 attempt = 0; attempt < 300; ++attempt) {
                    applied = env.DatabaseStatus();
                    scheme = env.Kikimr.GetTestClient().Describe(&env.Runtime, Database);
                    UNIT_ASSERT_C(scheme.GetStatus() == NKikimrScheme::StatusSuccess, scheme.DebugString());
                    const auto& domain = scheme.GetPathDescription().GetDomainDescription();
                    if (applied.state() == Ydb::Cms::GetDatabaseStatusResult::RUNNING
                        && domain.GetDatabaseQuotas().data_size_hard_quota() == (1ULL << 40)
                        && domain.GetDatabaseQuotas().data_size_soft_quota() == (1ULL << 39)
                        && domain.GetDeclaredSchemeQuotas().SchemeQuotasSize() == 1
                        && domain.GetDeclaredSchemeQuotas().GetSchemeQuotas(0).GetBucketSize() == 1000
                        && domain.GetDeclaredSchemeQuotas().GetSchemeQuotas(0).GetBucketSeconds() == 1)
                    {
                        break;
                    }
                    env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
                }
                UNIT_ASSERT_C(applied.state() == Ydb::Cms::GetDatabaseStatusResult::RUNNING, applied.DebugString());
                UNIT_ASSERT_VALUES_EQUAL(applied.generation(), generation + 1);
                UNIT_ASSERT_VALUES_EQUAL(applied.database_quotas().SerializeAsString(), quotas.database_quotas().SerializeAsString());
                UNIT_ASSERT_VALUES_EQUAL(applied.schema_operation_quotas().SerializeAsString(), quotas.schema_operation_quotas().SerializeAsString());
                const auto& domain = scheme.GetPathDescription().GetDomainDescription();
                UNIT_ASSERT_VALUES_EQUAL(domain.GetDatabaseQuotas().data_size_hard_quota(), 1ULL << 40);
                UNIT_ASSERT_VALUES_EQUAL(domain.GetDatabaseQuotas().data_size_soft_quota(), 1ULL << 39);
                UNIT_ASSERT_VALUES_EQUAL(domain.GetDeclaredSchemeQuotas().SchemeQuotasSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(domain.GetDeclaredSchemeQuotas().GetSchemeQuotas(0).GetBucketSize(), 1000);
                UNIT_ASSERT_VALUES_EQUAL(domain.GetDeclaredSchemeQuotas().GetSchemeQuotas(0).GetBucketSeconds(), 1);
            }
        }

        Y_UNIT_TEST(PendingReadOnlyTransitionRejectsNewIdempotencyKey) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            env.Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); });
            const auto readOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "pending-read-only");
            UNIT_ASSERT(!readOnly.id().empty());
            UNIT_ASSERT(!readOnly.ready());
            env.WaitProgress(readOnly.id(), "DRAIN_CDC");
            const auto generation = env.DatabaseStatus().generation();

            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                    env.WaitProgress(readOnly.id(), "DRAIN_CDC");
                }
                const auto repeated = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "pending-read-only");
                UNIT_ASSERT_VALUES_EQUAL(repeated.id(), readOnly.id());
                UNIT_ASSERT(!repeated.ready());
                const auto unkeyed = env.SetDataReadOnly(true);
                UNIT_ASSERT_VALUES_EQUAL(unkeyed.id(), readOnly.id());
                UNIT_ASSERT(!unkeyed.ready());

                const auto rejected = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "next-read-only");
                UNIT_ASSERT_C(rejected.ready(), rejected.DebugString());
                UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::UNAVAILABLE, rejected.DebugString());
                UNIT_ASSERT(rejected.id().empty());
                UNIT_ASSERT_VALUES_EQUAL(rejected.issues_size(), 1);
                UNIT_ASSERT_STRING_CONTAINS(rejected.issues(0).message(), "already in progress");
                UNIT_ASSERT(!env.Get(readOnly.id()).ready());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
            }

            delivery.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            // Reuse the rejected key after completion: a new epoch must be accepted.
            const auto next = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "next-read-only");
            UNIT_ASSERT(!next.id().empty());
            UNIT_ASSERT(next.id() != readOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(next.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "next-read-only").id(), next.id());
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "pending-read-only").id(), readOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(PendingReadWriteTransitionRejectsNewIdempotencyKey) {
            TEnv env;
            env.CreateTable();
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            TBlockEvents<TEvDataShard::TEvDatabaseFreeze> open(env.Runtime, [](const auto& ev) {
                return ev->Get()->Record.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::OPEN;
            });
            const auto readWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "pending-read-write");
            UNIT_ASSERT(!readWrite.id().empty());
            UNIT_ASSERT(!readWrite.ready());
            env.Runtime.WaitFor("pending DataShard read-write", [&] { return !open.empty(); });
            const auto generation = env.DatabaseStatus().generation();

            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                }
                const auto repeated = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "pending-read-write");
                UNIT_ASSERT_VALUES_EQUAL(repeated.id(), readWrite.id());
                UNIT_ASSERT(!repeated.ready());
                const auto unkeyed = env.SetDataReadOnly(false);
                UNIT_ASSERT_VALUES_EQUAL(unkeyed.id(), readWrite.id());
                UNIT_ASSERT(!unkeyed.ready());

                const auto rejected = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "next-read-write");
                UNIT_ASSERT_C(rejected.ready(), rejected.DebugString());
                UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::UNAVAILABLE, rejected.DebugString());
                UNIT_ASSERT(rejected.id().empty());
                UNIT_ASSERT(!env.Get(readWrite.id()).ready());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
            }

            open.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            const auto next = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "next-read-write");
            UNIT_ASSERT(!next.id().empty());
            UNIT_ASSERT(next.id() != readWrite.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(next.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "next-read-write").id(), next.id());
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "pending-read-write").id(), readWrite.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
        }

        Y_UNIT_TEST(SdkUidRetryAfterWritesResumeDoesNotChangeMode) {
            TEnv env;
            env.CreateTable();
            NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(env.Kikimr.GetEndpoint()).SetDatabase("/Root"));
            NYdb::NCms::TCmsClient client(driver, NYdb::TCommonClientSettings().DiscoveryMode(NYdb::EDiscoveryMode::Off));
            TString sdkOperationId;
            auto observer = env.Runtime.AddObserver<NConsole::TEvConsole::TEvAlterTenantResponse>([&](auto& ev) {
                sdkOperationId = ev->Get()->Record.GetResponse().operation().id();
            });
            auto alter = [&](bool readOnly, const char* uid) {
                sdkOperationId.clear();
                return env.Kikimr.RunCall([&] {
                    return client.AlterDatabase(Database, NYdb::NCms::TAlterDatabaseSettings()
                        .DataReadOnly(readOnly).AddLabel("uid", uid).ClientTimeout(TDuration::Seconds(10))).GetValueSync();
                });
            };

            const auto readOnly = alter(true, "sdk-read-only");
            UNIT_ASSERT_C(readOnly.IsSuccess(), readOnly.GetIssues().ToString());
            const TString readOnlyId = sdkOperationId;
            UNIT_ASSERT(!readOnlyId.empty());
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            const auto readWrite = alter(false, "sdk-read-write");
            UNIT_ASSERT_C(readWrite.IsSuccess(), readWrite.GetIssues().ToString());
            const TString readWriteId = sdkOperationId;
            UNIT_ASSERT(!readWriteId.empty());
            UNIT_ASSERT(readWriteId != readOnlyId);
            const auto generation = env.DatabaseStatus().generation();

            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                }
                // A caller that lost the first response retries its original
                // SDK request after another operation has already restored writes.
                const auto repeated = alter(true, "sdk-read-only");
                UNIT_ASSERT_C(repeated.IsSuccess(), repeated.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(sdkOperationId, readOnlyId);
                const auto conflict = alter(false, "sdk-read-only");
                UNIT_ASSERT_VALUES_EQUAL_C(conflict.GetStatus(), NYdb::EStatus::BAD_REQUEST, conflict.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "sdk-read-only").id(), readOnlyId);
                UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "sdk-read-write").id(), readWriteId);
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
                UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            }
            env.Kikimr.RunCall([&] {
                driver.Stop(true);
                return true;
            });
        }

        Y_UNIT_TEST(UidAndExplicitIdempotencyKeysMustAgree) {
            TEnv env;
            env.CreateTable();
            const auto initialGeneration = env.DatabaseStatus().generation();
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_idempotency_key("explicit-key");
            request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
            (*request.mutable_operation_params()->mutable_labels())["uid"] = "different-key";
            for (const bool readOnly : {true, false}) {
                request.set_data_read_only(readOnly);
                const auto rejected = env.Alter(request);
                UNIT_ASSERT_C(rejected.ready(), rejected.DebugString());
                UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::BAD_REQUEST, rejected.DebugString());
                UNIT_ASSERT(rejected.id().empty());
                UNIT_ASSERT_VALUES_EQUAL(rejected.issues_size(), 1);
                UNIT_ASSERT_STRING_CONTAINS(rejected.issues(0).message(), "must match");
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), initialGeneration);
                UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            }

            request.set_data_read_only(true);
            (*request.mutable_operation_params()->mutable_labels())["uid"] = "explicit-key";
            const auto readOnly = env.Alter(request);
            UNIT_ASSERT(!readOnly.id().empty());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto readWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "explicit-read-write");
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto generation = env.DatabaseStatus().generation();
            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                }
                const auto both = env.Alter(request);
                UNIT_ASSERT(both.ready());
                UNIT_ASSERT_VALUES_EQUAL(both.status(), Ydb::StatusIds::SUCCESS);
                UNIT_ASSERT_VALUES_EQUAL(both.id(), readOnly.id());
                auto uidOnly = request;
                uidOnly.clear_idempotency_key();
                const auto fromUid = env.Alter(uidOnly);
                UNIT_ASSERT_VALUES_EQUAL(fromUid.id(), readOnly.id());
                (*uidOnly.mutable_operation_params()->mutable_labels())["uid"] = "explicit-read-write";
                uidOnly.set_data_read_only(false);
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(uidOnly).id(), readWrite.id());
                auto explicitOnly = request;
                // An empty uid is absent, just like an empty idempotency_key.
                (*explicitOnly.mutable_operation_params()->mutable_labels())["uid"] = "";
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(explicitOnly).id(), readOnly.id());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
                UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            }
        }

        Y_UNIT_TEST(PendingModeTransitionsUseUidIdempotencyKeys) {
            TEnv env;
            env.CreateTable();
            for (const bool readOnly : {true, false}) {
                const auto stage = readOnly ? NKikimrTxDataShard::TDatabaseFreezeState::FENCE_WRITES
                                            : NKikimrTxDataShard::TDatabaseFreezeState::OPEN;
                TBlockEvents<TEvDataShard::TEvDatabaseFreeze> held(env.Runtime, [stage](const auto& ev) {
                    return ev->Get()->Record.GetStage() == stage;
                });
                const TString uid = readOnly ? "pending-read-only-uid" : "pending-read-write-uid";
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_data_read_only(readOnly);
                request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
                (*request.mutable_operation_params()->mutable_labels())["uid"] = uid;
                const auto pending = env.Alter(request);
                UNIT_ASSERT(!pending.id().empty());
                UNIT_ASSERT(!pending.ready());
                env.Runtime.WaitFor("held DataShard mode transition", [&] { return !held.empty(); });
                const auto generation = env.DatabaseStatus().generation();

                for (const bool reboot : {false, true}) {
                    if (reboot) {
                        RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                    }
                    const auto repeated = env.Alter(request);
                    UNIT_ASSERT_VALUES_EQUAL(repeated.id(), pending.id());
                    UNIT_ASSERT(!repeated.ready());
                    UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(readOnly).id(), pending.id());
                    UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, uid).id(), pending.id());

                    auto other = request;
                    (*other.mutable_operation_params()->mutable_labels())["uid"] = "new-uid";
                    const auto rejected = env.Alter(other);
                    UNIT_ASSERT(rejected.ready());
                    UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::UNAVAILABLE, rejected.DebugString());
                    UNIT_ASSERT(rejected.id().empty());
                    other = request;
                    other.set_idempotency_key("different-key");
                    UNIT_ASSERT_VALUES_EQUAL(env.Alter(other).status(), Ydb::StatusIds::BAD_REQUEST);
                    other = request;
                    other.set_data_read_only(!readOnly);
                    UNIT_ASSERT_VALUES_EQUAL(env.Alter(other).status(), Ydb::StatusIds::BAD_REQUEST);
                    UNIT_ASSERT(!env.Get(pending.id()).ready());
                    UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
                }
                held.Stop().Unblock();
                UNIT_ASSERT_VALUES_EQUAL(env.Wait(pending.id()).status(), Ydb::StatusIds::SUCCESS);
                const auto write = env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);");
                UNIT_ASSERT_VALUES_EQUAL_C(write.IsSuccess(), !readOnly, write.GetIssues().ToString());
            }
        }
    } // Y_UNIT_TEST_SUITE(CmsDatabaseReadOnly)

} // namespace NKikimr::NGRpcService
