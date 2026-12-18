#include "local_rpc/local_rpc.h"
#include "rpc_calls.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/change_exchange/change_exchange.h>
#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/pqtablet/partition/partition.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_operation_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>
#include <library/cpp/json/json_reader.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/unknown_field_set.h>

#include <memory>
#include <string>
#include <string_view>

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
            pq.SetUseSrcIdMetaMappingInFirstClass(false);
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

            auto StartAlter(Ydb::Cms::AlterDatabaseRequest request, const TString& token = {}) {
                if (request.path().empty()) {
                    request.set_path(Database);
                }
                using TAlter = TGrpcRequestOperationCall<Ydb::Cms::AlterDatabaseRequest, Ydb::Cms::AlterDatabaseResponse>;
                auto promise = NThreading::NewPromise<TAlter::TResponse>();
                using TCb = NRpcService::TPromiseWrapper<TAlter::TResponse>;
                // DoLocalRpc forces SYNC, but these tests also need pending ASYNC replies.
                auto* context = new NRpcService::TLocalRpcCtx<TAlter, TCb>(
                    std::move(request), TCb(promise), "", token, Nothing(), false);
                Runtime.GetActorSystem(0)->Register(TAlter::CreateRpcActor(context),
                    TMailboxType::HTSwap, Runtime.GetAppData(0).UserPoolId);
                return promise.GetFuture();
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

            void WriteWithBlockedCdc(TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest>& delivery,
                                     TDuration timeout = TDuration::Max())
            {
                const auto write = Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);");
                UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
                Runtime.WaitFor("undelivered CDC write", [&] { return !delivery.empty(); }, timeout);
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

        ui64 CheckPendingTransitionIdempotency(TEnv& env, bool readOnly,
                                               const Ydb::Operations::Operation& operation,
                                               const TString& key, const TString& nextKey,
                                               const TString& progress = {})
        {
            const auto generation = env.DatabaseStatus().generation();
            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                }
                if (progress) {
                    env.WaitProgress(operation.id(), progress);
                }
                const auto repeated = env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, key);
                UNIT_ASSERT_VALUES_EQUAL(repeated.id(), operation.id());
                UNIT_ASSERT(!repeated.ready());
                const auto unkeyed = env.SetDataReadOnly(readOnly);
                UNIT_ASSERT_VALUES_EQUAL(unkeyed.id(), operation.id());
                UNIT_ASSERT(!unkeyed.ready());

                const auto rejected = env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, nextKey);
                UNIT_ASSERT_C(rejected.ready(), rejected.DebugString());
                UNIT_ASSERT_VALUES_EQUAL_C(rejected.status(), Ydb::StatusIds::UNAVAILABLE, rejected.DebugString());
                UNIT_ASSERT(rejected.id().empty());
                UNIT_ASSERT_VALUES_EQUAL(rejected.issues_size(), 1);
                UNIT_ASSERT_STRING_CONTAINS(rejected.issues(0).message(), "already in progress");
                UNIT_ASSERT(!env.Get(operation.id()).ready());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
            }

            return generation;
        }

        void CheckCompletedTransitionIdempotency(TEnv& env, bool readOnly,
                                                const Ydb::Operations::Operation& operation,
                                                const TString& key, const TString& nextKey, ui64 generation)
        {
            // Reuse the rejected key after completion: a new epoch must be accepted.
            const auto next = env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, nextKey);
            UNIT_ASSERT(!next.id().empty());
            UNIT_ASSERT(next.id() != operation.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(next.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, nextKey).id(), next.id());
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, key).id(), operation.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(operation.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
        }

        void CreateTopic(TEnv& env, NYdb::NTopic::TTopicClient& client, const TString& path) {
            const auto result = env.Kikimr.RunCall([&] {
                return client.CreateTopic(path, NYdb::NTopic::TCreateTopicSettings()
                    .BeginAddConsumer("reader")
                    .EndAddConsumer()).GetValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        bool WriteTopic(NYdb::NTopic::TTopicClient& client, const TString& path, ui64 seqNo,
                        NYdb::TTransactionBase* tx = nullptr, std::string_view data = "message")
        {
            auto writer = client.CreateSimpleBlockingWriteSession(NYdb::NTopic::TWriteSessionSettings()
                .Path(path).PartitionId(0).DirectWriteToPartition(false).ProducerId("producer").MessageGroupId("producer")
                .Codec(NYdb::NTopic::ECodec::RAW).RetryPolicy(NYdb::NTopic::IRetryPolicy::GetNoRetryPolicy()));
            auto message = NYdb::NTopic::TWriteMessage(data).SeqNo(seqNo);
            return writer->Write(std::move(message), tx, TDuration::Seconds(10))
                && writer->Close(TDuration::Seconds(15));
        }

        void CheckTopicWriteRejected(NYdb::NTopic::TTopicClient& client, const TString& path) {
            using namespace NYdb::NTopic;
            auto writer = client.CreateWriteSession(TWriteSessionSettings()
                .Path(path).PartitionId(0).DirectWriteToPartition(false).ProducerId("producer").MessageGroupId("producer")
                .Codec(ECodec::RAW).RetryPolicy(NYdb::NTopic::IRetryPolicy::GetNoRetryPolicy()));
            bool sent = false;
            for (;;) {
                UNIT_ASSERT(writer->WaitEvent().Wait(TDuration::Seconds(10)));
                auto event = writer->GetEvent(false);
                UNIT_ASSERT(event);
                if (auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&*event)) {
                    if (!sent) {
                        writer->Write(std::move(ready->ContinuationToken), "must not be written", 3);
                        sent = true;
                    }
                } else if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                    UNIT_ASSERT_VALUES_EQUAL_C(closed->GetStatus(), NYdb::EStatus::UNAVAILABLE, closed->DebugString());
                    UNIT_ASSERT_STRING_CONTAINS(closed->GetIssues().ToString(), "Topic mutations are temporarily disabled");
                    UNIT_ASSERT(sent);
                    return;
                }
            }
        }

    } // anonymous namespace

    Y_UNIT_TEST_SUITE(CmsDatabaseReadOnly) {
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
            env.WriteWithBlockedCdc(delivery);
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
            ui32 observerCalls[2] = {};
            size_t observerIndex = 0;
            for (const bool readOnly : {false, true}) {
                const auto currentObserver = observerIndex++;
                auto legacy = env.Runtime.AddObserver<NConsole::TEvConsole::TEvAlterTenantResponse>([&, currentObserver](auto& ev) {
                    ++observerCalls[currentObserver];
                    auto* operation = ev->Get()->Record.MutableResponse()->mutable_operation();
                    operation->set_ready(true);
                    operation->set_status(Ydb::StatusIds::SUCCESS);
                    operation->clear_id();
                });
                const auto result = env.SetDataReadOnly(readOnly);
                UNIT_ASSERT(result.ready());
                UNIT_ASSERT_VALUES_EQUAL(result.status(), Ydb::StatusIds::UNSUPPORTED);
                // Only the current observer may handle this response; earlier holders have left scope.
                for (size_t i = 0; i < observerIndex; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL_C(observerCalls[i], 1, i);
                }
            }
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            for (const auto calls : observerCalls) {
                UNIT_ASSERT_VALUES_EQUAL(calls, 1);
            }
        }

        Y_UNIT_TEST(SyncTimeoutDoesNotCancelDurableOperation) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            env.WriteWithBlockedCdc(delivery);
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
            env.WriteWithBlockedCdc(delivery);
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

        Y_UNIT_TEST(ReadWriteIdempotencyKeyReturnsSavedResultDuringDatabaseRemoval) {
            TEnv env;
            const auto readOnly = env.SetDataReadOnly(true);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);

            Ydb::Cms::AlterDatabaseRequest thaw;
            thaw.set_data_read_only(false);
            thaw.set_idempotency_key("thaw-before-removal");
            thaw.set_generation(env.DatabaseStatus().generation());
            thaw.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
            const auto readWrite = env.Alter(thaw);
            UNIT_ASSERT(!readWrite.id().empty());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);

            TBlockEvents<TEvTxUserProxy::TEvProposeTransaction> drop(env.Runtime, [](const auto& ev) {
                const auto& transaction = ev->Get()->Record.GetTransaction().GetModifyScheme();
                const auto type = transaction.GetOperationType();
                return (type == NKikimrSchemeOp::ESchemeOpForceDropSubDomain
                        || type == NKikimrSchemeOp::ESchemeOpForceDropExtSubDomain)
                    && transaction.GetWorkingDir() + "/" + transaction.GetDrop().GetName() == Database;
            });
            const auto removal = env.Remove();
            UNIT_ASSERT(!removal.id().empty());
            env.Runtime.WaitFor("subdomain removal request", [&] { return !drop.empty(); }, TDuration::Seconds(30));
            const auto removing = env.DatabaseStatus();
            UNIT_ASSERT_VALUES_EQUAL(removing.state(), Ydb::Cms::GetDatabaseStatusResult::REMOVING);
            UNIT_ASSERT(removing.generation() > thaw.generation());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);

            const auto repeated = env.Alter(thaw);
            UNIT_ASSERT(repeated.ready());
            UNIT_ASSERT_VALUES_EQUAL_C(repeated.status(), Ydb::StatusIds::SUCCESS, repeated.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(repeated.id(), readWrite.id());

            auto conflicting = thaw;
            conflicting.set_data_read_only(true);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(conflicting).status(), Ydb::StatusIds::BAD_REQUEST);

            auto fresh = thaw;
            fresh.set_idempotency_key("thaw-during-removal");
            fresh.set_generation(removing.generation());
            const auto rejected = env.Alter(fresh);
            UNIT_ASSERT(rejected.ready());
            UNIT_ASSERT_VALUES_EQUAL(rejected.status(), Ydb::StatusIds::UNAVAILABLE);
            UNIT_ASSERT(rejected.id().empty());
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), removing.generation());

            drop.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(removal.id()).status(), Ydb::StatusIds::SUCCESS);
            env.Tenants.Stop(Database);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(thaw).status(), Ydb::StatusIds::NOT_FOUND);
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
            UNIT_ASSERT_VALUES_EQUAL(env.Get(oldDataReadOnly.id()).status(), Ydb::StatusIds::NOT_FOUND);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(oldReadWrite.id()).status(), Ydb::StatusIds::NOT_FOUND);
            // No mode-operation rows remain. The persisted counter must still
            // prevent reusing their epochs after recovery and recreation.
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            env.CreateDatabase(Database);
            const auto newDataReadOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "incarnation-key");
            UNIT_ASSERT(!newDataReadOnly.id().empty());
            UNIT_ASSERT(newDataReadOnly.id() != oldDataReadOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(newDataReadOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "incarnation-key").id(), newDataReadOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(oldDataReadOnly.id()).status(), Ydb::StatusIds::NOT_FOUND);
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
            env.WriteWithBlockedCdc(delivery);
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
            env.WriteWithBlockedCdc(delivery);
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
            env.WriteWithBlockedCdc(delivery);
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
            env.WriteWithBlockedCdc(delivery);
            const auto readOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "pending-read-only");
            UNIT_ASSERT(!readOnly.id().empty());
            UNIT_ASSERT(!readOnly.ready());
            const auto generation = CheckPendingTransitionIdempotency(env, true, readOnly,
                "pending-read-only", "next-read-only", "DRAIN_CDC");
            delivery.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readOnly.id()).status(), Ydb::StatusIds::SUCCESS);
            CheckCompletedTransitionIdempotency(env, true, readOnly,
                "pending-read-only", "next-read-only", generation);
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
            const auto generation = CheckPendingTransitionIdempotency(env, false, readWrite,
                "pending-read-write", "next-read-write");
            open.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            CheckCompletedTransitionIdempotency(env, false, readWrite,
                "pending-read-write", "next-read-write", generation);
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

        Y_UNIT_TEST(PendingOperationRecoversAfterSchemeShardPipeRetryExhaustion) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            env.WriteWithBlockedCdc(delivery, TDuration::Seconds(30));

            TActorId worker;
            ui64 epoch = 0;
            THashSet<TActorId> workerPipes;
            // Capture the pipe before its connection attempt, including clients
            // that exhaust retries without ever connecting successfully.
            auto requests = env.Runtime.AddObserver<IEventHandle>([&](IEventHandle::TPtr& ev) {
                if (ev->Type != NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze::EventType
                    || ev->GetTypeRewrite() != TEvTabletPipe::EvSend)
                {
                    return;
                }
                const auto& request = ev->Get<NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze>()->Record;
                if (!request.GetFreeze()) {
                    return;
                }
                if (!worker) {
                    worker = ev->Sender;
                    epoch = request.GetEpoch();
                }
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, worker);
                UNIT_ASSERT_VALUES_EQUAL(request.GetEpoch(), epoch);
                workerPipes.insert(ev->GetRecipientRewrite());
                env.Runtime.EnableScheduleForActor(ev->GetRecipientRewrite());
            });
            TActorId connectedPipe;
            TActorId failedPipe;
            auto connections = env.Runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](auto& ev) {
                if (ev->GetRecipientRewrite() != worker || ev->Get()->TabletId != env.TableSchemeShard) {
                    return;
                }
                if (ev->Get()->Status == NKikimrProto::OK) {
                    connectedPipe = ev->Get()->ClientId;
                } else {
                    failedPipe = ev->Get()->ClientId;
                }
            });
            ui32 deliveredRequests = 0;
            auto delivered = env.Runtime.AddObserver<NSchemeShard::TEvSchemeShard::TEvDatabaseFreeze>([&](auto& ev) {
                if (ev->Sender == worker) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetEpoch(), epoch);
                    ++deliveredRequests;
                }
            });

            const TString key = "scheme-shard-pipe-recovery";
            const auto readOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, key);
            UNIT_ASSERT(!readOnly.id().empty());
            UNIT_ASSERT(!readOnly.ready());
            env.WaitProgress(readOnly.id(), "DRAIN_CDC");
            UNIT_ASSERT(worker);
            UNIT_ASSERT(epoch);
            UNIT_ASSERT(connectedPipe);
            UNIT_ASSERT(deliveredRequests);
            const auto initialPipe = connectedPipe;
            const auto generation = env.DatabaseStatus().generation();

            bool disconnected = false;
            auto disconnects = env.Runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](auto& ev) {
                if (ev->GetRecipientRewrite() == worker && ev->Get()->ClientId == initialPipe) {
                    disconnected = true;
                }
            });
            THashMap<TActorId, ui32> rejectedConnections;
            auto rejectConnect = env.Runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](auto& ev) {
                if (ev->Get()->Record.GetTabletId() == env.TableSchemeShard && workerPipes.contains(ev->Sender)) {
                    ++rejectedConnections[ev->Sender];
                    const ui32 nodeIndex = ev->GetRecipientRewrite().NodeId() - env.Runtime.GetFirstNodeId();
                    env.Runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                        new TEvTabletPipe::TEvConnectResult(NKikimrProto::ERROR,
                            env.TableSchemeShard, ev->Sender, {}, true, 0, {}), 0, ev->Cookie), nodeIndex, true);
                    ev.Reset();
                }
            });
            // Keep Console and SchemeShard alive. Only the worker's transport
            // fails, so recovery cannot be attributed to restarting the worker.
            env.Runtime.Send(new IEventHandle(initialPipe, env.Sender, new TEvents::TEvPoisonPill));
            env.Runtime.WaitFor("SchemeShard pipe disconnect", [&] { return disconnected; }, TDuration::Seconds(30));
            env.Runtime.WaitFor("SchemeShard pipe retry exhaustion", [&] { return bool(failedPipe); }, TDuration::Seconds(30));
            UNIT_ASSERT(failedPipe != initialPipe);
            // The worker configures three retries after the first connection attempt.
            UNIT_ASSERT_C(rejectedConnections.at(failedPipe) >= 4, "Pipe failed without exhausting connection retries");
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());

            const auto requestsBeforeRecovery = deliveredRequests;
            rejectConnect.Remove();
            env.Runtime.WaitFor("new SchemeShard pipe delivers the same operation", [&] {
                return connectedPipe != initialPipe && connectedPipe != failedPipe
                    && deliveredRequests > requestsBeforeRecovery;
            }, TDuration::Seconds(30));
            const auto retried = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, key);
            UNIT_ASSERT_VALUES_EQUAL(retried.id(), readOnly.id());
            UNIT_ASSERT(!retried.ready());
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
            UNIT_ASSERT(!env.Get(readOnly.id()).ready());
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());

            delivery.Stop().Unblock();
            const auto done = env.Wait(readOnly.id());
            UNIT_ASSERT_VALUES_EQUAL(done.id(), readOnly.id());
            UNIT_ASSERT_VALUES_EQUAL_C(done.status(), Ydb::StatusIds::SUCCESS, done.DebugString());
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        }

        Y_UNIT_TEST(NewOperationAndGenerationArePublishedOnlyAfterCommit) {
            TEnv env;
            env.CreateTable();
            auto previous = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "before-commit-seed");
            previous = env.Wait(previous.id());
            UNIT_ASSERT_VALUES_EQUAL(previous.status(), Ydb::StatusIds::SUCCESS);

            for (const bool readOnly : {true, false}) {
                // This isolated Console only allocates epochs for this test.
                // Derive the next id to query it before AlterDatabase replies.
                const NOperationId::TOperationId previousId(previous.id());
                NOperationId::TOperationId nextId;
                nextId.SetKind(previousId.GetKind());
                for (auto data : previousId.GetData()) {
                    if (data.Key == "txid") {
                        data.Value = std::to_string(FromString<ui64>(data.Value) + 1);
                    }
                    nextId.AddOptionalValue(data.Key, data.Value);
                }
                const TString expectedId = nextId.ToString();
                const auto generation = env.DatabaseStatus().generation();
                const TString key = readOnly ? "committed-read-only" : "committed-read-write";
                const auto stage = readOnly ? NKikimrTxDataShard::TDatabaseFreezeState::FENCE_WRITES
                                            : NKikimrTxDataShard::TDatabaseFreezeState::OPEN;
                TBlockEvents<TEvDataShard::TEvDatabaseFreeze> participants(env.Runtime, [stage](const auto& ev) {
                    return ev->Get()->Record.GetStage() == stage;
                });
                TBlockEvents<TEvBlobStorage::TEvPut> commits(env.Runtime, [](const auto& ev) {
                    return ev->Get()->Id.TabletID() == MakeConsoleID() && ev->Get()->Id.Channel() == 0;
                });
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_path(Database);
                request.set_data_read_only(readOnly);
                request.set_idempotency_key(key);
                request.set_generation(generation);
                request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
                auto future = env.StartAlter(std::move(request));
                env.Runtime.WaitFor("new Console operation awaiting commit", [&] { return !commits.empty(); }, TDuration::Seconds(30));
                UNIT_ASSERT(!future.IsReady());
                const auto unpublished = env.Get(expectedId);
                UNIT_ASSERT_C(unpublished.ready(), unpublished.DebugString());
                UNIT_ASSERT_VALUES_EQUAL_C(unpublished.status(), Ydb::StatusIds::NOT_FOUND, unpublished.DebugString());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
                UNIT_ASSERT_VALUES_EQUAL(env.Get(previous.id()).status(), Ydb::StatusIds::SUCCESS);
                UNIT_ASSERT(participants.empty());

                commits.Stop().Unblock();
                const auto accepted = env.Runtime.WaitFuture(future).operation();
                // Parsing canonicalizes query parameter order in OperationId.
                UNIT_ASSERT_VALUES_EQUAL(NOperationId::TOperationId(accepted.id()).ToString(), expectedId);
                UNIT_ASSERT(!accepted.ready());
                env.Runtime.WaitFor("committed operation reaches DataShards", [&] { return !participants.empty(); }, TDuration::Seconds(30));
                UNIT_ASSERT(!env.Get(expectedId).ready());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
                const auto repeated = env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, key);
                UNIT_ASSERT_VALUES_EQUAL(repeated.id(), accepted.id());
                UNIT_ASSERT(!repeated.ready());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);

                participants.Stop().Unblock();
                previous = env.Wait(expectedId);
                UNIT_ASSERT_VALUES_EQUAL(previous.status(), Ydb::StatusIds::SUCCESS);
                RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                const auto restored = env.SetDataReadOnly(readOnly, Ydb::Operations::OperationParams::ASYNC, key);
                UNIT_ASSERT_VALUES_EQUAL(restored.id(), accepted.id());
                UNIT_ASSERT(restored.ready());
                UNIT_ASSERT_VALUES_EQUAL(restored.status(), Ydb::StatusIds::SUCCESS);
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
                const auto write = env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);");
                UNIT_ASSERT_VALUES_EQUAL_C(write.IsSuccess(), !readOnly, write.GetIssues().ToString());
            }
        }

        Y_UNIT_TEST(HistoryRetainsLastTwentyOperationsPerDatabase) {
            TEnv env(2);
            env.CreateTable();
            const TString otherDatabase = "/Root/OtherHistoryDatabase";
            env.CreateDatabase(otherDatabase, "hdd2");
            Ydb::Cms::AlterDatabaseRequest otherRequest;
            otherRequest.set_path(otherDatabase);
            otherRequest.set_data_read_only(false);
            otherRequest.set_idempotency_key("history-0");
            otherRequest.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
            const auto other = env.Alter(otherRequest);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(other.id()).status(), Ydb::StatusIds::SUCCESS);

            TVector<Ydb::Operations::Operation> operations;
            for (ui32 i = 0; i < 22; ++i) {
                const auto operation = env.SetDataReadOnly(i % 2 == 0, Ydb::Operations::OperationParams::ASYNC, TStringBuilder() << "history-" << i);
                UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
                operations.push_back(operation);
                // The twentieth entry still retains the first operation.
                if (i == 19) {
                    UNIT_ASSERT_VALUES_EQUAL(env.Get(operations.front().id()).status(), Ydb::StatusIds::SUCCESS);
                }
                if (i >= 20) {
                    UNIT_ASSERT_VALUES_EQUAL(env.Get(operations[i - 20].id()).status(), Ydb::StatusIds::NOT_FOUND);
                    UNIT_ASSERT_VALUES_EQUAL(env.Get(operations[i - 19].id()).status(), Ydb::StatusIds::SUCCESS);
                }
            }
            const auto generation = env.DatabaseStatus().generation();
            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                }
                for (ui32 i = 0; i < operations.size(); ++i) {
                    const auto status = i < 2 ? Ydb::StatusIds::NOT_FOUND : Ydb::StatusIds::SUCCESS;
                    UNIT_ASSERT_VALUES_EQUAL_C(env.Get(operations[i].id()).status(), status, "Operation " << i);
                }
                // Retention is scoped to the database incarnation, not Console.
                UNIT_ASSERT_VALUES_EQUAL(env.Get(other.id()).status(), Ydb::StatusIds::SUCCESS);
                UNIT_ASSERT_VALUES_EQUAL(env.Alter(otherRequest).id(), other.id());
                // Replaying a retained read-only key must not undo the latest read-write.
                const auto retained = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "history-2");
                UNIT_ASSERT_VALUES_EQUAL(retained.id(), operations[2].id());
                UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);
                UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
            }
            // An expired key has no cached result and starts a fresh operation.
            const auto reused = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "history-0");
            UNIT_ASSERT(reused.id() != operations.front().id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(reused.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(operations[2].id()).status(), Ydb::StatusIds::NOT_FOUND);
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
            const auto readWrite = env.SetDataReadOnly(false);
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(HistoryPruningIsPublishedOnlyAfterCommit) {
            TEnv env;
            TVector<Ydb::Operations::Operation> operations;
            for (ui32 i = 0; i < 20; ++i) {
                const auto operation = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, TStringBuilder() << "commit-history-" << i);
                UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
                operations.push_back(operation);
            }
            const auto generation = env.DatabaseStatus().generation();
            TBlockEvents<TEvBlobStorage::TEvPut> commits(env.Runtime, [](const auto& ev) {
                return ev->Get()->Id.TabletID() == MakeConsoleID() && ev->Get()->Id.Channel() == 0;
            });
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_path(Database);
            request.set_data_read_only(false);
            request.set_idempotency_key("commit-history-20");
            request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::ASYNC);
            auto future = env.StartAlter(std::move(request));
            env.Runtime.WaitFor("history pruning awaiting commit", [&] { return !commits.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT(!future.IsReady());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(operations.front().id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation);

            commits.Stop().Unblock();
            const auto accepted = env.Runtime.WaitFuture(future).operation();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(accepted.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(operations.front().id()).status(), Ydb::StatusIds::NOT_FOUND);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(operations[1].id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().generation(), generation + 1);
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(operations.front().id()).status(), Ydb::StatusIds::NOT_FOUND);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(accepted.id()).status(), Ydb::StatusIds::SUCCESS);
            const auto reused = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "commit-history-0");
            UNIT_ASSERT(reused.id() != operations.front().id());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(reused.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(HistoryRetentionPreservesPendingAndCancelledOperations) {
            TEnv env;
            env.CreateTable(true);
            TVector<Ydb::Operations::Operation> history;
            for (ui32 i = 0; i < 20; ++i) {
                const auto operation = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, TStringBuilder() << "pending-history-" << i);
                UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
                history.push_back(operation);
            }
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            env.WriteWithBlockedCdc(delivery, TDuration::Seconds(30));
            const auto pending = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "retained-pending");
            env.WaitProgress(pending.id(), "DRAIN_CDC");
            UNIT_ASSERT_VALUES_EQUAL(env.Get(history[0].id()).status(), Ydb::StatusIds::NOT_FOUND);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(history[1].id()).status(), Ydb::StatusIds::SUCCESS);
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            const auto repeated = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "retained-pending");
            UNIT_ASSERT_VALUES_EQUAL(repeated.id(), pending.id());
            UNIT_ASSERT(!repeated.ready());
            UNIT_ASSERT(!env.Get(pending.id()).ready());
            const auto readWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "retained-cancellation");
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(pending.id()).status(), Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(history[1].id()).status(), Ydb::StatusIds::NOT_FOUND);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(history[2].id()).status(), Ydb::StatusIds::SUCCESS);
            delivery.Stop().Unblock();
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(pending.id()).status(), Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "retained-pending").id(), pending.id());
            UNIT_ASSERT_VALUES_EQUAL(env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "retained-cancellation").id(), readWrite.id());
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        }

        Y_UNIT_TEST(OperationPollingAndCompletionSubscriptionRequireAdministrator) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            env.WriteWithBlockedCdc(delivery, TDuration::Seconds(30));

            const TString adminSid = "read-only-admin";
            const TString adminToken = NACLib::TUserToken(adminSid, {}).SerializeAsString();
            const TString userToken = NACLib::TUserToken("read-only-user", {}).SerializeAsString();
            for (ui32 node = 0; node < env.Runtime.GetNodeCount(); ++node) {
                env.Runtime.GetAppData(node).AdministrationAllowedSIDs = {adminSid};
            }
            // Supply authenticated identities to the real RPC actors; Console
            // performs the administrative authorization itself.
            auto startAlter = [&](bool readOnly, Ydb::Operations::OperationParams::OperationMode mode) {
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_path(Database);
                request.set_data_read_only(readOnly);
                request.set_idempotency_key(readOnly ? "authorized-read-only" : "authorized-read-write");
                request.mutable_operation_params()->set_operation_mode(mode);
                return env.StartAlter(std::move(request), adminToken);
            };
            const auto readOnly = env.Runtime.WaitFuture(startAlter(true, Ydb::Operations::OperationParams::ASYNC)).operation();
            UNIT_ASSERT(!readOnly.id().empty());
            UNIT_ASSERT(!readOnly.ready());

            THashSet<TActorId> forwardedGets;
            auto requests = env.Runtime.AddObserver<NConsole::TEvConsole::TEvGetOperationRequest>([&](auto& ev) {
                if (ev->GetTypeRewrite() == NConsole::TEvConsole::TEvGetOperationRequest::EventType
                    && ev->Get()->Record.GetRequest().id() == readOnly.id())
                {
                    // Console forwards the same request to TenantsManager.
                    forwardedGets.insert(ev->Sender);
                }
            });
            using TGet = TGrpcRequestOperationCall<Ydb::Operations::GetOperationRequest, Ydb::Operations::GetOperationResponse>;
            auto get = [&](const TString& token) {
                Ydb::Operations::GetOperationRequest request;
                request.set_id(readOnly.id());
                const auto before = forwardedGets.size();
                auto future = NRpcService::DoLocalRpc<TGet>(std::move(request), "", token, env.Runtime.GetActorSystem(0));
                const auto response = env.Runtime.WaitFuture(future);
                // Rejections must come from Console, not an earlier RPC check.
                UNIT_ASSERT_VALUES_EQUAL(forwardedGets.size(), before + 1);
                return response.operation();
            };
            auto checkAccess = [&](bool ready) {
                const auto authorized = get(adminToken);
                UNIT_ASSERT_VALUES_EQUAL(authorized.id(), readOnly.id());
                UNIT_ASSERT_VALUES_EQUAL(authorized.ready(), ready);
                if (ready) {
                    UNIT_ASSERT_VALUES_EQUAL(authorized.status(), Ydb::StatusIds::SUCCESS);
                }
                for (const TString& token : {userToken, TString()}) {
                    const auto denied = get(token);
                    UNIT_ASSERT(denied.ready());
                    UNIT_ASSERT_VALUES_EQUAL(denied.status(), Ydb::StatusIds::UNAUTHORIZED);
                    UNIT_ASSERT(!denied.has_metadata());
                    UNIT_ASSERT(!denied.has_result());
                }
            };
            checkAccess(false);
            for (const TString& token : {userToken, TString()}) {
                auto request = MakeHolder<NConsole::TEvConsole::TEvNotifyOperationCompletionRequest>();
                request->Record.MutableRequest()->set_id(readOnly.id());
                request->Record.SetUserToken(token);
                env.Runtime.SendToPipe(MakeConsoleID(), env.Sender, request.Release(), 0, GetPipeConfigWithRetries());
                const auto response = env.Runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvOperationCompletionNotification>(
                    env.Sender, TDuration::Seconds(30));
                UNIT_ASSERT(response);
                const auto& denied = response->Get()->Record.GetResponse().operation();
                UNIT_ASSERT(denied.ready());
                UNIT_ASSERT_VALUES_EQUAL(denied.status(), Ydb::StatusIds::UNAUTHORIZED);
                UNIT_ASSERT(!denied.has_metadata());
            }

            ui32 subscriptions = 0;
            auto completionRequests = env.Runtime.AddObserver<NConsole::TEvConsole::TEvNotifyOperationCompletionRequest>([&](auto& ev) {
                if (ev->GetTypeRewrite() == NConsole::TEvConsole::TEvNotifyOperationCompletionRequest::EventType
                    && ev->Get()->Record.GetRequest().id() == readOnly.id())
                {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetUserToken(), adminToken);
                    ++subscriptions;
                }
            });
            auto sync = startAlter(true, Ydb::Operations::OperationParams::SYNC);
            env.Runtime.WaitFor("authorized Console completion subscription", [&] { return subscriptions > 0; }, TDuration::Seconds(30));
            UNIT_ASSERT(!sync.IsReady());
            delivery.Stop().Unblock();
            const auto done = env.Runtime.WaitFuture(sync).operation();
            UNIT_ASSERT_VALUES_EQUAL(done.id(), readOnly.id());
            UNIT_ASSERT(done.ready());
            UNIT_ASSERT_VALUES_EQUAL_C(done.status(), Ydb::StatusIds::SUCCESS, done.DebugString());
            checkAccess(true);

            const auto readWrite = env.Runtime.WaitFuture(startAlter(false, Ydb::Operations::OperationParams::SYNC)).operation();
            UNIT_ASSERT(readWrite.ready());
            UNIT_ASSERT_VALUES_EQUAL_C(readWrite.status(), Ydb::StatusIds::SUCCESS, readWrite.DebugString());
        }

        Y_UNIT_TEST(DataReadOnlyResponseCounters) {
            TEnv env;
            env.CreateTable(true);
            // Use the same Console counter hierarchy as console_ut_tenants.cpp.
            ::NMonitoring::TDynamicCounterPtr consoleCounters;
            for (ui32 node = 0; node < env.Runtime.GetNodeCount() && !consoleCounters; ++node) {
                const auto tablets = GetServiceCounters(env.Runtime.GetDynamicCounters(node), "tablets");
                consoleCounters = tablets->FindSubgroup("type", "CONSOLE");
            }
            UNIT_ASSERT(consoleCounters);
            const auto requestCounter = consoleCounters->GetCounter("AlterDatabaseRequests", true);
            auto responses = [&](const TString& status) {
                return consoleCounters->GetSubgroup("status", status)->GetCounter("AlterDatabaseResponses", true)->Val();
            };
            auto expectedRequests = requestCounter->Val();
            THashMap<TString, ui64> expectedResponses;
            for (const auto* status : {"SUCCESS", "NOT_FOUND", "BAD_REQUEST", "CANCELLED", "PRECONDITION_FAILED"}) {
                expectedResponses[status] = responses(status);
            }
            auto checkCounters = [&] {
                UNIT_ASSERT_VALUES_EQUAL(requestCounter->Val(), expectedRequests);
                for (const auto& [status, count] : expectedResponses) {
                    UNIT_ASSERT_VALUES_EQUAL_C(responses(status), count, status);
                }
            };

            Ydb::Cms::AlterDatabaseRequest missing;
            missing.set_path(Database + "/Missing");
            missing.set_data_read_only(true);
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(missing)).status(), Ydb::StatusIds::NOT_FOUND);
            ++expectedRequests;
            ++expectedResponses["NOT_FOUND"];
            Ydb::Cms::AlterDatabaseRequest stale;
            stale.set_data_read_only(true);
            stale.set_generation(Max<ui64>());
            UNIT_ASSERT_VALUES_EQUAL(env.Alter(std::move(stale)).status(), Ydb::StatusIds::BAD_REQUEST);
            ++expectedRequests;
            ++expectedResponses["BAD_REQUEST"];
            checkCounters();

            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            env.WriteWithBlockedCdc(delivery, TDuration::Seconds(30));
            const auto pending = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "counter-pending");
            ++expectedRequests;
            env.WaitProgress(pending.id(), "DRAIN_CDC");
            checkCounters(); // Pending is not a successful final response.
            const auto repeatedPending = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "counter-pending");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(repeatedPending.id(), pending.id());
            UNIT_ASSERT(!repeatedPending.ready());
            checkCounters();

            const auto readWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "counter-read-write");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(pending.id()).status(), Ydb::StatusIds::CANCELLED);
            ++expectedResponses["SUCCESS"];
            ++expectedResponses["CANCELLED"];
            checkCounters();
            const auto repeatedCancelled = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "counter-pending");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(repeatedCancelled.id(), pending.id());
            UNIT_ASSERT_VALUES_EQUAL(repeatedCancelled.status(), Ydb::StatusIds::CANCELLED);
            ++expectedResponses["CANCELLED"];
            const auto repeatedReadWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "counter-read-write");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(repeatedReadWrite.id(), readWrite.id());
            UNIT_ASSERT_VALUES_EQUAL(repeatedReadWrite.status(), Ydb::StatusIds::SUCCESS);
            ++expectedResponses["SUCCESS"];
            checkCounters();

            auto failure = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseFreezeResult>([](auto& ev) {
                auto& result = ev->Get()->Record;
                if (result.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::DRAIN_CDC) {
                    result.SetReady(true);
                    result.SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
                    result.SetIssue("Injected failure for response counter test");
                }
            });
            const auto failed = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "counter-failure");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(failed.id()).status(), Ydb::StatusIds::PRECONDITION_FAILED);
            failure.Remove();
            ++expectedResponses["PRECONDITION_FAILED"];
            checkCounters();
            const auto repeatedFailure = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "counter-failure");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(repeatedFailure.id(), failed.id());
            UNIT_ASSERT_VALUES_EQUAL(repeatedFailure.status(), Ydb::StatusIds::PRECONDITION_FAILED);
            ++expectedResponses["PRECONDITION_FAILED"];
            const auto recovery = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::ASYNC, "counter-recovery");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(recovery.id()).status(), Ydb::StatusIds::SUCCESS);
            ++expectedResponses["SUCCESS"];
            checkCounters();

            delivery.Stop().Unblock();
            const auto completed = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "counter-completed");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(completed.id()).status(), Ydb::StatusIds::SUCCESS);
            ++expectedResponses["SUCCESS"];
            checkCounters();
            const auto repeatedCompleted = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "counter-completed");
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(repeatedCompleted.id(), completed.id());
            UNIT_ASSERT_VALUES_EQUAL(repeatedCompleted.status(), Ydb::StatusIds::SUCCESS);
            ++expectedResponses["SUCCESS"];
            const auto resumed = env.SetDataReadOnly(false);
            ++expectedRequests;
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(resumed.id()).status(), Ydb::StatusIds::SUCCESS);
            ++expectedResponses["SUCCESS"];
            checkCounters();
        }

        Y_UNIT_TEST(CompletionAndCancellationNotifySyncWaiters) {
            TEnv env;
            env.CreateTable(true);
            TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
            env.WriteWithBlockedCdc(delivery, TDuration::Seconds(30));
            const auto readOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "waiter-read-only");
            UNIT_ASSERT(!readOnly.id().empty());
            UNIT_ASSERT(!readOnly.ready());
            env.WaitProgress(readOnly.id(), "DRAIN_CDC");

            THashSet<TString> subscriptions;
            auto subscribed = env.Runtime.AddObserver<NConsole::TEvConsole::TEvNotifyOperationCompletionRequest>([&](auto& ev) {
                subscriptions.insert(ev->Get()->Record.GetRequest().id());
            });
            auto startSync = [&](bool value, const TString& key) {
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_data_read_only(value);
                request.set_idempotency_key(key);
                request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::SYNC);
                return env.StartAlter(std::move(request));
            };
            auto freezeWaiter = startSync(true, "waiter-read-only");
            env.Runtime.WaitFor("read-only completion subscription", [&] {
                return subscriptions.contains(readOnly.id());
            }, TDuration::Seconds(30));
            UNIT_ASSERT(!freezeWaiter.IsReady());

            TBlockEvents<TEvDataShard::TEvDatabaseFreeze> open(env.Runtime, [](const auto& ev) {
                return ev->Get()->Record.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::OPEN;
            });
            TString readWriteId;
            auto responses = env.Runtime.AddObserver<NConsole::TEvConsole::TEvAlterTenantResponse>([&](auto& ev) {
                const auto& operation = ev->Get()->Record.GetResponse().operation();
                if (!operation.id().empty() && operation.id() != readOnly.id()) {
                    readWriteId = operation.id();
                }
            });
            auto thawWaiter = startSync(false, "waiter-read-write");
            env.Runtime.WaitFor("read-write completion subscription", [&] {
                return readWriteId && subscriptions.contains(readWriteId) && !open.empty();
            }, TDuration::Seconds(30));
            env.Runtime.WaitFor("superseded read-only waiter notified", [&] {
                return freezeWaiter.IsReady();
            }, TDuration::Seconds(30));
            const auto cancelled = env.Runtime.WaitFuture(freezeWaiter).operation();
            UNIT_ASSERT_VALUES_EQUAL(cancelled.id(), readOnly.id());
            UNIT_ASSERT(cancelled.ready());
            UNIT_ASSERT_VALUES_EQUAL_C(cancelled.status(), Ydb::StatusIds::CANCELLED, cancelled.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT(!thawWaiter.IsReady());
            UNIT_ASSERT(!env.Get(readWriteId).ready());

            open.Stop().Unblock();
            env.Runtime.WaitFor("read-write waiter notified after completion", [&] {
                return thawWaiter.IsReady();
            }, TDuration::Seconds(30));
            const auto completed = env.Runtime.WaitFuture(thawWaiter).operation();
            UNIT_ASSERT_VALUES_EQUAL(completed.id(), readWriteId);
            UNIT_ASSERT(completed.ready());
            UNIT_ASSERT_VALUES_EQUAL_C(completed.status(), Ydb::StatusIds::SUCCESS, completed.DebugString());
            delivery.Stop().Unblock();
            UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
            RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readOnly.id()).status(), Ydb::StatusIds::CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(env.Get(readWriteId).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(ReadOnlyNavigationWaitsForOutstandingResponse) {
            TEnv env;
            env.CreateTable();
            TActorId worker;
            ui32 navigationRequests = 0;
            auto requests = env.Runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](auto& ev) {
                const auto& navigation = *ev->Get()->Request;
                if (navigation.DatabaseName != Database || navigation.ResultSet.size() != 1
                    || navigation.ResultSet.front().Path != NKikimr::SplitPath(Database)
                    || !navigation.ResultSet.front().SyncVersion)
                {
                    return;
                }
                if (!worker) {
                    worker = ev->Sender;
                    env.Runtime.EnableScheduleForActor(worker);
                }
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, worker);
                ++navigationRequests;
            });
            TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySetResult> replies(env.Runtime, [&](const auto& ev) {
                return worker && ev->GetRecipientRewrite() == worker;
            });
            ui32 wakeups = 0;
            auto ticks = env.Runtime.AddObserver<TEvents::TEvWakeup>([&](auto& ev) {
                if (worker && ev->GetRecipientRewrite() == worker) {
                    ++wakeups;
                }
            });

            const auto operation = env.SetDataReadOnly(true);
            UNIT_ASSERT(!operation.id().empty());
            UNIT_ASSERT(!operation.ready());
            env.Runtime.WaitFor("read-only navigation reply blocked", [&] { return !replies.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 1);
            const auto initialWakeups = wakeups;
            env.Runtime.SimulateSleep(TDuration::Seconds(5));
            UNIT_ASSERT_C(wakeups >= initialWakeups + 3, "Worker retry timer did not run");
            UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 1);
            UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
            UNIT_ASSERT(!env.Get(operation.id()).ready());

            replies.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 1);
        }

        Y_UNIT_TEST(ReadOnlyNavigationRetriesUndeliveredAndFailedRequests) {
            TEnv env;
            env.CreateTable();
            TActorId worker;
            ui32 navigationRequests = 0;
            TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySet> requests(env.Runtime, [&](const auto& ev) {
                const auto& navigation = *ev->Get()->Request;
                if (navigation.DatabaseName != Database || navigation.ResultSet.size() != 1
                    || navigation.ResultSet.front().Path != NKikimr::SplitPath(Database)
                    || !navigation.ResultSet.front().SyncVersion)
                {
                    return false;
                }
                if (!worker) {
                    worker = ev->Sender;
                    env.Runtime.EnableScheduleForActor(worker);
                }
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, worker);
                ++navigationRequests;
                return true;
            });

            const auto operation = env.SetDataReadOnly(true);
            UNIT_ASSERT(!operation.id().empty());
            UNIT_ASSERT(!operation.ready());
            env.Runtime.WaitFor("initial read-only navigation blocked", [&] { return !requests.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 1);
            UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
            auto lost = std::move(requests.front());
            requests.pop_front();
            UNIT_ASSERT(lost->Flags & IEventHandle::FlagTrackDelivery);
            const ui32 nodeIndex = worker.NodeId() - env.Runtime.GetFirstNodeId();
            env.Runtime.Send(new IEventHandle(worker, lost->GetRecipientRewrite(),
                new TEvents::TEvUndelivered(TEvTxProxySchemeCache::TEvNavigateKeySet::EventType,
                    TEvents::TEvUndelivered::ReasonActorUnknown), 0, lost->Cookie), nodeIndex, true);

            env.Runtime.WaitFor("navigation retry after undelivered request", [&] { return !requests.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 2);
            UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
            auto failed = std::move(requests.front());
            requests.pop_front();
            auto response = MakeHolder<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(failed->Get()->Request.Release());
            response->Request->ErrorCount = 1;
            response->Request->ResultSet.front().Status = NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError;
            env.Runtime.Send(new IEventHandle(worker, failed->GetRecipientRewrite(), response.Release(), 0, failed->Cookie), nodeIndex, true);

            env.Runtime.WaitFor("navigation retry after temporary lookup error", [&] { return !requests.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(navigationRequests, 3);
            UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
            UNIT_ASSERT(!env.Get(operation.id()).ready());
            requests.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(operation.id()).status(), Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(TopicReadOnlySurvivesRebootAndIsScopedToDatabase) {
            TEnv env;
            // SDK sessions and gRPC use wall-clock time.
            env.Runtime.SetFastSimulatedTime(false);
            const TString topic = Database + "/Topic";
            const TString otherTopic = "/Root/OtherTopic";
            NYdb::NTopic::TTopicClient client(env.Kikimr.GetDriver(),
                NYdb::NTopic::TTopicClientSettings().Database(Database).DiscoveryMode(NYdb::EDiscoveryMode::Off));
            NYdb::NTopic::TTopicClient otherClient(env.Kikimr.GetDriver(),
                NYdb::NTopic::TTopicClientSettings().Database("/Root").DiscoveryMode(NYdb::EDiscoveryMode::Off));
            CreateTopic(env, client, topic);
            CreateTopic(env, otherClient, otherTopic);
            UNIT_ASSERT(env.Kikimr.RunCall([&] { return WriteTopic(client, topic, 1); }));

            auto queryClient = env.Kikimr.GetQueryClient(
                NYdb::NQuery::TClientSettings().Database(Database).DiscoveryMode(NYdb::EDiscoveryMode::Off));
            const auto session = env.Kikimr.RunCall([&] { return queryClient.GetSession().GetValueSync(); });
            UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
            const auto transaction = env.Kikimr.RunCall([&] {
                return session.GetSession().BeginTransaction(NYdb::NQuery::TTxSettings()).GetValueSync();
            });
            UNIT_ASSERT_C(transaction.IsSuccess(), transaction.GetIssues().ToString());
            auto tx = transaction.GetTransaction();
            UNIT_ASSERT(env.Kikimr.RunCall([&] { return WriteTopic(client, topic, 2, &tx); }));

            ui64 tabletId = 0;
            auto observer = env.Runtime.AddObserver<TEvPersQueue::TEvSetDatabaseReadOnlyResult>([&](auto& ev) {
                if (ev->Get()->Record.GetReady()) {
                    tabletId = ev->Get()->Record.GetTabletId();
                }
            });
            const auto frozen = env.Wait(env.SetDataReadOnly(true).id());
            UNIT_ASSERT_VALUES_EQUAL_C(frozen.status(), Ydb::StatusIds::SUCCESS, frozen.DebugString());
            UNIT_ASSERT(tabletId != 0);

            const auto aborted = env.Kikimr.RunCall([&] { return tx.Commit().GetValueSync(); });
            UNIT_ASSERT_VALUES_EQUAL_C(aborted.GetStatus(), NYdb::EStatus::ABORTED, aborted.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(aborted.GetIssues().ToString(), "Topic mutations are temporarily disabled");

            auto commitOffset = [&] {
                return env.Kikimr.RunCall([&] {
                    return client.CommitOffset(topic, 0, "reader", 1, NYdb::NTopic::TCommitOffsetSettings()
                        .ClientTimeout(TDuration::Seconds(10))).GetValueSync();
                });
            };
            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, tabletId, env.Sender);
                }
                const auto rejected = commitOffset();
                UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), NYdb::EStatus::UNAVAILABLE, rejected.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "Topic mutations are temporarily disabled");
                env.Kikimr.RunCall([&] {
                    CheckTopicWriteRejected(client, topic);
                    return true;
                });
            }
            UNIT_ASSERT(env.Kikimr.RunCall([&] { return WriteTopic(otherClient, otherTopic, 1); }));

            auto reader = client.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
                .ConsumerName("reader").AppendTopics(NYdb::NTopic::TTopicReadSettings(topic)));
            UNIT_ASSERT(env.Kikimr.RunCall([&] {
                for (;;) {
                    UNIT_ASSERT(reader->WaitEvent().Wait(TDuration::Seconds(10)));
                    auto event = reader->GetEvent(false);
                    UNIT_ASSERT(event);
                    if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                        UNIT_ASSERT_VALUES_EQUAL(start->GetCommittedOffset(), 0);
                        UNIT_ASSERT_VALUES_EQUAL(start->GetEndOffset(), 1);
                        start->Confirm();
                    } else if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                        UNIT_ASSERT_VALUES_EQUAL(data->GetMessages().front().GetData(), "message");
                        break;
                    } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                        UNIT_FAIL(closed->DebugString());
                    }
                }
                return reader->Close(TDuration::Seconds(5));
            }));

            const auto thawed = env.Wait(env.SetDataReadOnly(false).id());
            UNIT_ASSERT_VALUES_EQUAL_C(thawed.status(), Ydb::StatusIds::SUCCESS, thawed.DebugString());
            const auto committed = commitOffset();
            UNIT_ASSERT_C(committed.IsSuccess(), committed.GetIssues().ToString());
            UNIT_ASSERT(env.Kikimr.RunCall([&] { return WriteTopic(client, topic, 3); }));
        }

        Y_UNIT_TEST(ReadOnlyWaitsForAcceptedTopicWritesAndTabletAcknowledgements) {
            TEnv env;
            env.Runtime.SetFastSimulatedTime(false);
            const TString topic = Database + "/Topic";
            NYdb::NTopic::TTopicClient client(env.Kikimr.GetDriver(),
                NYdb::NTopic::TTopicClientSettings().Database(Database).DiscoveryMode(NYdb::EDiscoveryMode::Off));
            CreateTopic(env, client, topic);

            TBlockEvents<TEvPQ::TEvWrite> writes(env.Runtime);
            const std::string data(600 * 1024, 'x');
            auto accepted = env.Kikimr.RunInThreadPool([&] { return WriteTopic(client, topic, 1, nullptr, data); });
            env.Runtime.WaitFor("topic write forwarded to partition", [&] { return !writes.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT(writes.front()->Get()->Msgs.size() > 1);

            ui64 acknowledgedEpoch = 0;
            TBlockEvents<TEvPersQueue::TEvSetDatabaseReadOnlyResult> acknowledgements(env.Runtime, [&](const auto& ev) {
                const auto& result = ev->Get()->Record;
                return result.GetReady() && result.GetEpoch() > acknowledgedEpoch;
            });
            const auto freeze = env.SetDataReadOnly(true);
            env.WaitProgress(freeze.id(), "Waiting for accepted topic mutations to finish");
            UNIT_ASSERT(acknowledgements.empty());

            writes.Stop().Unblock();
            UNIT_ASSERT(env.Runtime.WaitFuture(accepted));
            env.Runtime.WaitFor("topic freeze acknowledgement", [&] { return !acknowledgements.empty(); });
            UNIT_ASSERT(!env.Get(freeze.id()).ready());
            const auto& freezeAck = acknowledgements.front()->Get()->Record;
            acknowledgedEpoch = freezeAck.GetEpoch();
            const auto tabletId = freezeAck.GetTabletId();
            acknowledgements.Unblock(1);
            const auto frozen = env.Wait(freeze.id());
            UNIT_ASSERT_VALUES_EQUAL_C(frozen.status(), Ydb::StatusIds::SUCCESS, frozen.DebugString());
            acknowledgements.clear();

            const auto thaw = env.SetDataReadOnly(false);
            env.WaitProgress(thaw.id(), "OPEN_TOPICS");
            env.Runtime.WaitFor("topic thaw acknowledgement", [&] { return !acknowledgements.empty(); });
            UNIT_ASSERT(!env.Get(thaw.id()).ready());
            acknowledgements.Stop().Unblock();
            const auto thawed = env.Wait(thaw.id());
            UNIT_ASSERT_VALUES_EQUAL_C(thawed.status(), Ydb::StatusIds::SUCCESS, thawed.DebugString());

            auto stale = MakeHolder<TEvPersQueue::TEvSetDatabaseReadOnly>();
            stale->Record.MutableState()->SetEpoch(acknowledgedEpoch);
            stale->Record.MutableState()->SetReadOnly(true);
            env.Runtime.SendToPipe(tabletId, env.Sender, stale.Release(), 0, GetPipeConfigWithRetries());
            const auto rejected = env.Runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvSetDatabaseReadOnlyResult>(env.Sender);
            UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Record.GetStatus(), ui32(Ydb::StatusIds::ABORTED));
            UNIT_ASSERT(env.Kikimr.RunCall([&] { return WriteTopic(client, topic, 2); }));
        }

        Y_UNIT_TEST(CanFreezeAgainWithResolvedTimestamps) {
            TEnv env;
            env.CreateTable(true, true);
            const auto first = env.SetDataReadOnly(true);
            const auto firstDone = env.Wait(first.id());
            UNIT_ASSERT_VALUES_EQUAL_C(firstDone.status(), Ydb::StatusIds::SUCCESS, firstDone.DebugString());

            env.Runtime.SimulateSleep(TDuration::Seconds(2));
            auto topicTransitions = env.Runtime.AddObserver<TEvPersQueue::TEvSetDatabaseReadOnly>([](auto& ev) {
                UNIT_ASSERT(ev->Get()->Record.GetState().GetReadOnly());
            });
            const auto second = env.SetDataReadOnly(true);
            UNIT_ASSERT(!second.id().empty());
            UNIT_ASSERT_UNEQUAL(second.id(), first.id());
            const auto secondDone = env.Wait(second.id());
            UNIT_ASSERT_VALUES_EQUAL_C(secondDone.status(), Ydb::StatusIds::SUCCESS, secondDone.DebugString());
            UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
        }

        Y_UNIT_TEST(ReadOnlyRejectsNewOffsetResetsAndWaitsForAcceptedReset) {
            using namespace NYdb::NTopic;
            TEnv env;
            env.Runtime.SetFastSimulatedTime(false);
            const TString topic = Database + "/Topic";
            TTopicClient client(env.Kikimr.GetDriver(),
                TTopicClientSettings().Database(Database).DiscoveryMode(NYdb::EDiscoveryMode::Off));
            CreateTopic(env, client, topic);

            // Put both messages in the same blob so a timestamp reset reads its contents.
            UNIT_ASSERT(env.Kikimr.RunCall([&] {
                auto writer = client.CreateSimpleBlockingWriteSession(TWriteSessionSettings()
                    .Path(topic).PartitionId(0).DirectWriteToPartition(false).ProducerId("producer").MessageGroupId("producer")
                    .Codec(ECodec::RAW).BatchFlushMessageCount(2).BatchFlushInterval(TDuration::Minutes(1)));
                UNIT_ASSERT(writer->Write("one", 1));
                UNIT_ASSERT(writer->Write("two", 2));
                return writer->Close(TDuration::Seconds(15));
            }));

            TBlockEvents<TEvPQ::TEvBlobResponse> blobs(env.Runtime, [](const auto& ev) {
                return ev->Get()->GetCookie() == NPQ::TPartition::ERequestCookie::ReadBlobForResetOffset;
            });
            const auto timestamp = env.Runtime.GetCurrentTime() + TDuration::Days(1);
            auto accepted = env.Kikimr.RunInThreadPool([&] {
                return client.ResetOffset(topic, "reader", TResetOffsetSettings().FromWrittenAt(timestamp)
                    .ClientTimeout(TDuration::Seconds(30))).GetValueSync();
            });
            env.Runtime.WaitFor("timestamp reset awaiting blob read", [&] { return !blobs.empty(); }, TDuration::Seconds(30));

            const auto freeze = env.SetDataReadOnly(true);
            env.WaitProgress(freeze.id(), "Waiting for accepted topic mutations to finish");

            const auto partition = blobs.front()->GetRecipientRewrite();
            TBlockEvents<TEvKeyValue::TEvResponse> persists(env.Runtime, [&](const auto& ev) {
                return ev->GetRecipientRewrite() == partition && ev->Get()->Record.WriteResultSize() > 0;
            });
            blobs.Stop().Unblock();
            env.Runtime.WaitFor("reset awaiting offset persistence", [&] { return !persists.empty(); }, TDuration::Seconds(30));

            bool pending = false;
            auto observer = env.Runtime.AddObserver<TEvPersQueue::TEvSetDatabaseReadOnlyResult>([&](auto& ev) {
                UNIT_ASSERT(!ev->Get()->Record.GetReady());
                pending = true;
            });
            env.Runtime.WaitFor("freeze result while reset is persisting", [&] { return pending; }, TDuration::Seconds(10));
            observer.Remove();

            persists.Stop().Unblock();
            const auto reset = env.Runtime.WaitFuture(accepted);
            UNIT_ASSERT_C(reset.IsSuccess(), reset.GetIssues().ToString());
            const auto frozen = env.Wait(freeze.id());
            UNIT_ASSERT_VALUES_EQUAL_C(frozen.status(), Ydb::StatusIds::SUCCESS, frozen.DebugString());

            const auto rejected = env.Kikimr.RunCall([&] {
                return client.ResetOffset(topic, "reader", TResetOffsetSettings().Earliest()
                    .ClientTimeout(TDuration::Seconds(30))).GetValueSync();
            });
            UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), NYdb::EStatus::UNAVAILABLE, rejected.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "Topic mutations are temporarily disabled");
        }

    } // Y_UNIT_TEST_SUITE(CmsDatabaseReadOnly)

} // namespace NKikimr::NGRpcService
