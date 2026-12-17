#include "local_rpc/local_rpc.h"
#include "rpc_calls.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/change_exchange/change_sender.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/cms/console/console_tenants_manager.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers/runtime.h>
#include <ydb/core/testlib/tenant_runtime.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_operation_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <google/protobuf/unknown_field_set.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <memory>
#include <string>

namespace NKikimr::NGRpcService {

namespace {

using namespace NDataShard;
using namespace Tests;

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
    std::unique_ptr<Ydb::Operation::V1::OperationService::Stub> Operations;

    explicit TEnv(ui32 dynamicNodeCount = 1, bool externalSubdomain = true)
        : Kikimr(Settings(dynamicNodeCount))
        , Server(&Kikimr.GetTestServer())
        , Runtime(*Server->GetRuntime())
        , Tenants(Server)
        , Sender(Runtime.AllocateEdgeActor())
        , Channel(grpc::CreateChannel(Kikimr.GetEndpoint().c_str(), grpc::InsecureChannelCredentials()))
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

    auto StartAlter(Ydb::Cms::AlterDatabaseRequest request) {
        if (request.path().empty()) {
            request.set_path(Database);
        }
        return Kikimr.RunInThreadPool([channel = Channel, request = std::move(request)] {
            auto cms = Ydb::Cms::V1::CmsService::NewStub(channel);
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            Ydb::Cms::AlterDatabaseResponse response;
            const auto status = cms->AlterDatabase(&context, request, &response);
            UNIT_ASSERT_C(status.ok(), status.error_message());
            return response.operation();
        });
    }

    Ydb::Operations::Operation Alter(Ydb::Cms::AlterDatabaseRequest request) {
        return Runtime.WaitFuture(StartAlter(std::move(request)));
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
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        while (TInstant::Now() < deadline && Kikimr.RunCall([reader, deadline] { return reader->WaitEvent().Wait(deadline); })) {
            auto event = reader->GetEvent(false);
            UNIT_ASSERT_C(event, "Missing read session event while waiting for CDC row " << key << ", " << value);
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
        UNIT_FAIL("Timed out waiting for CDC row " << key << ", " << value);
    }
};

using TAlterRpc = TGrpcRequestOperationCall<Ydb::Cms::AlterDatabaseRequest, Ydb::Cms::AlterDatabaseResponse>;
using TGetRpc = TGrpcRequestOperationCall<Ydb::Operations::GetOperationRequest, Ydb::Operations::GetOperationResponse>;
using TOperation = Ydb::Operations::Operation;
using TOperationParams = Ydb::Operations::OperationParams;
namespace TEvConsole = NConsole::TEvConsole;

auto StartAlterRpc(TTestActorRuntime& runtime, Ydb::Cms::AlterDatabaseRequest request, const TString& token = {}) {
    if (request.path().empty()) {
        request.set_path(Database);
    }
    auto promise = NThreading::NewPromise<TAlterRpc::TResponse>();
    using TCb = NRpcService::TPromiseWrapper<TAlterRpc::TResponse>;
    // DoLocalRpc forces SYNC; preserve the mode that the client sent.
    auto* context = new NRpcService::TLocalRpcCtx<TAlterRpc, TCb>(
        std::move(request), TCb(promise), "", token, Nothing(), false);
    runtime.GetActorSystem(0)->Register(TAlterRpc::CreateRpcActor(context),
        TMailboxType::HTSwap, runtime.GetAppData(0).UserPoolId);
    return promise.GetFuture();
}

TTenantTestConfig CmsRpcTestConfig() {
    auto config = DefaultTenantTestConfig;
    config.CreateConsole = true;
    return config;
}

// Keep the real RPC actor and Console tablet pipe. Tests can supply responses
// at the Console boundary without creating a database or subordinate tablets.
struct TCmsRpcEnv {
    TTenantTestRuntime Runtime{CmsRpcTestConfig()};

    auto StartGet(const TString& id, const TString& token) {
        Ydb::Operations::GetOperationRequest request;
        request.set_id(id);
        return NRpcService::DoLocalRpc<TGetRpc>(std::move(request), "", token, Runtime.GetActorSystem(0));
    }

    template <class TReply, class THandle>
    void Reply(const THandle& request, const TOperation& operation) {
        auto reply = MakeHolder<TReply>();
        reply->Record.MutableResponse()->mutable_operation()->CopyFrom(operation);
        const auto nodeIndex = request->Sender.NodeId() - Runtime.GetFirstNodeId();
        Runtime.Send(new IEventHandle(request->Sender, request->GetRecipientRewrite(), reply.Release(), 0, request->Cookie),
            nodeIndex, /* viaActorSystem */ true);
    }
};

Ydb::TOperationId MakeCmsOperationId(const TString& database = Database) {
    Ydb::TOperationId id;
    id.SetKind(Ydb::TOperationId::CMS_REQUEST);
    NOperationId::AddOptionalValue(id, "tenant", database);
    NOperationId::AddOptionalValue(id, "cmstid", ToString(MakeConsoleID()));
    NOperationId::AddOptionalValue(id, "txid", "1");
    NOperationId::AddOptionalValue(id, "action", ToString(ui32(NConsole::TTenantsManager::TTenant::SET_DATA_READ_ONLY)));
    return id;
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(CmsDatabaseReadOnlyRpc) {
    Y_UNIT_TEST(LegacyConsoleSuccessDoesNotAcknowledgeDataReadOnly) {
        TCmsRpcEnv env;
        TBlockEvents<TEvConsole::TEvAlterTenantRequest> requests(env.Runtime);
        TOperation legacy;
        legacy.set_ready(true);
        legacy.set_status(Ydb::StatusIds::SUCCESS);
        for (const bool readOnly : {false, true}) {
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_data_read_only(readOnly);
            request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
            auto future = StartAlterRpc(env.Runtime, std::move(request));
            env.Runtime.WaitFor("read-only request to Console", [&] { return !requests.empty(); }, TDuration::Seconds(30));
            const auto& forwarded = requests.front()->Get()->Record.GetRequest();
            UNIT_ASSERT(forwarded.has_data_read_only());
            UNIT_ASSERT_VALUES_EQUAL(forwarded.data_read_only(), readOnly);
            env.Reply<TEvConsole::TEvAlterTenantResponse>(requests.front(), legacy);
            requests.pop_front();
            const auto result = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
            UNIT_ASSERT(result.ready());
            UNIT_ASSERT_VALUES_EQUAL(result.status(), Ydb::StatusIds::UNSUPPORTED);
        }

        {
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_data_read_only(false);
            request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
            auto future = StartAlterRpc(env.Runtime, std::move(request));
            env.Runtime.WaitFor("thaw request to supported Console", [&] { return !requests.empty(); }, TDuration::Seconds(30));
            auto supported = legacy;
            supported.set_id(NOperationId::ProtoToString(MakeCmsOperationId()));
            env.Reply<TEvConsole::TEvAlterTenantResponse>(requests.front(), supported);
            requests.pop_front();
            const auto result = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
            UNIT_ASSERT(result.ready());
            UNIT_ASSERT_VALUES_EQUAL(result.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(result.id(), supported.id());
        }

        Ydb::Cms::AlterDatabaseRequest request;
        (*request.mutable_alter_attributes())["legacy"] = "value";
        request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
        auto future = StartAlterRpc(env.Runtime, std::move(request));
        env.Runtime.WaitFor("ordinary Alter request to Console", [&] { return !requests.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(!requests.front()->Get()->Record.GetRequest().has_data_read_only());
        env.Reply<TEvConsole::TEvAlterTenantResponse>(requests.front(), legacy);
        const auto result = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
        UNIT_ASSERT(result.ready());
        UNIT_ASSERT_VALUES_EQUAL(result.status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(result.id().empty());
    }

    Y_UNIT_TEST(AsyncReturnsOperationIdAndGetOperationForwardsStatusAndMetadata) {
        TCmsRpcEnv env;
        TBlockEvents<TEvConsole::TEvAlterTenantRequest> alterations(env.Runtime);
        TBlockEvents<TEvConsole::TEvGetOperationRequest> polling(env.Runtime);
        TBlockEvents<TEvConsole::TEvNotifyOperationCompletionRequest> subscriptions(env.Runtime);
        const TString path = Database + "/ExplicitPath";
        auto operationId = MakeCmsOperationId(path);
        const TString consoleId = NOperationId::ProtoToString(operationId);
        // Poll the same operation with a different query parameter order.
        operationId.mutable_data()->SwapElements(0, 1);
        const TString requestedId = NOperationId::ProtoToString(operationId);
        UNIT_ASSERT(requestedId != consoleId);
        const TString token = NACLib::TUserToken("read-only-admin", {}).SerializeAsString();
        const TString idempotencyKey = "freeze-request";
        const ui64 generation = 17;

        Ydb::Cms::AlterDatabaseRequest request;
        request.set_path(path);
        request.set_data_read_only(true);
        request.set_idempotency_key(idempotencyKey);
        request.set_generation(generation);
        request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
        (*request.mutable_operation_params()->mutable_labels())["uid"] = idempotencyKey;
        auto started = StartAlterRpc(env.Runtime, std::move(request), token);
        env.Runtime.WaitFor("async Alter request to Console", [&] { return !alterations.empty(); }, TDuration::Seconds(30));
        const auto& alter = alterations.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(alter.GetUserToken(), token);
        const auto& forwardedAlter = alter.GetRequest();
        UNIT_ASSERT_VALUES_EQUAL(forwardedAlter.path(), path);
        UNIT_ASSERT_VALUES_EQUAL(forwardedAlter.idempotency_key(), idempotencyKey);
        UNIT_ASSERT_VALUES_EQUAL(forwardedAlter.generation(), generation);
        const auto& params = forwardedAlter.operation_params();
        UNIT_ASSERT_C(params.operation_mode() == TOperationParams::ASYNC, params.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(params.labels().at("uid"), idempotencyKey);
        Ydb::Cms::DatabaseReadOnlyMetadata metadata;
        metadata.set_details("DRAIN_CDC: waiting for delivery");
        TOperation pending;
        pending.set_id(consoleId);
        pending.set_ready(false);
        pending.mutable_metadata()->PackFrom(metadata);
        env.Reply<TEvConsole::TEvAlterTenantResponse>(alterations.front(), pending);
        const auto first = env.Runtime.WaitFuture(started, TDuration::Seconds(30)).operation();
        UNIT_ASSERT(!first.ready());
        UNIT_ASSERT_VALUES_EQUAL(first.id(), consoleId);
        UNIT_ASSERT_VALUES_EQUAL(ProgressText(first), metadata.details());

        TOperation completed;
        completed.set_id(consoleId);
        completed.set_ready(true);
        completed.set_status(Ydb::StatusIds::SUCCESS);
        TOperation denied;
        denied.set_id(requestedId);
        denied.set_ready(true);
        denied.set_status(Ydb::StatusIds::UNAUTHORIZED);
        TOperation evicted;
        evicted.set_id(requestedId);
        evicted.set_ready(true);
        evicted.set_status(Ydb::StatusIds::NOT_FOUND);
        const TString userToken = NACLib::TUserToken("read-only-user", {}).SerializeAsString();
        auto checkPoll = [&](const TString& credentials, const TOperation& expected) {
            auto future = env.StartGet(requestedId, credentials);
            env.Runtime.WaitFor("GetOperation request to Console", [&] { return !polling.empty(); }, TDuration::Seconds(30));
            const auto& forwarded = polling.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(forwarded.GetRequest().id(), requestedId);
            UNIT_ASSERT_VALUES_EQUAL(forwarded.GetUserToken(), credentials);
            env.Reply<TEvConsole::TEvGetOperationResponse>(polling.front(), expected);
            polling.pop_front();
            const auto actual = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
            UNIT_ASSERT_VALUES_EQUAL(actual.id(), requestedId);
            UNIT_ASSERT_VALUES_EQUAL(actual.ready(), expected.ready());
            UNIT_ASSERT_VALUES_EQUAL(actual.status(), expected.status());
            UNIT_ASSERT_VALUES_EQUAL(actual.has_metadata(), expected.has_metadata());
            UNIT_ASSERT_VALUES_EQUAL(actual.has_result(), expected.has_result());
            if (actual.has_metadata()) {
                UNIT_ASSERT_VALUES_EQUAL(ProgressText(actual), metadata.details());
            }
        };
        checkPoll(token, pending);
        checkPoll(token, completed);
        checkPoll(token, evicted);
        checkPoll(userToken, denied);
        checkPoll(TString(), denied);
        UNIT_ASSERT(subscriptions.empty());
    }

    Y_UNIT_TEST(AsyncThawReturnsPendingOperation) {
        TCmsRpcEnv env;
        TBlockEvents<TEvConsole::TEvAlterTenantRequest> alterations(env.Runtime);
        TBlockEvents<TEvConsole::TEvNotifyOperationCompletionRequest> subscriptions(env.Runtime);

        Ydb::Cms::AlterDatabaseRequest request;
        request.set_data_read_only(false);
        request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
        auto future = StartAlterRpc(env.Runtime, std::move(request));
        env.Runtime.WaitFor("async thaw request to Console", [&] { return !alterations.empty(); }, TDuration::Seconds(30));
        const auto& forwarded = alterations.front()->Get()->Record.GetRequest();
        UNIT_ASSERT(forwarded.has_data_read_only());
        UNIT_ASSERT(!forwarded.data_read_only());
        UNIT_ASSERT_C(forwarded.operation_params().operation_mode() == TOperationParams::ASYNC, forwarded.ShortDebugString());

        TOperation pending;
        pending.set_id(NOperationId::ProtoToString(MakeCmsOperationId()));
        pending.set_ready(false);
        env.Reply<TEvConsole::TEvAlterTenantResponse>(alterations.front(), pending);
        const auto result = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
        UNIT_ASSERT(!result.ready());
        UNIT_ASSERT_VALUES_EQUAL(result.id(), pending.id());
        UNIT_ASSERT(subscriptions.empty());
    }

    Y_UNIT_TEST(SyncWaitsForCompletionOrConsoleDisconnect) {
        TCmsRpcEnv env;
        TBlockEvents<TEvConsole::TEvAlterTenantRequest> alterations(env.Runtime);
        TBlockEvents<TEvConsole::TEvNotifyOperationCompletionRequest> subscriptions(env.Runtime);
        const TString id = NOperationId::ProtoToString(MakeCmsOperationId());
        const TString token = NACLib::TUserToken("read-only-admin", {}).SerializeAsString();
        for (const auto status : {Ydb::StatusIds::SUCCESS, Ydb::StatusIds::CANCELLED, Ydb::StatusIds::NOT_FOUND, Ydb::StatusIds::UNAVAILABLE}) {
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_data_read_only(true);
            request.mutable_operation_params()->set_operation_mode(TOperationParams::SYNC);
            auto future = StartAlterRpc(env.Runtime, std::move(request), token);
            env.Runtime.WaitFor("sync Alter request to Console", [&] { return !alterations.empty(); }, TDuration::Seconds(30));
            TOperation pending;
            pending.set_id(id);
            pending.set_ready(false);
            env.Reply<TEvConsole::TEvAlterTenantResponse>(alterations.front(), pending);
            alterations.pop_front();

            env.Runtime.WaitFor("completion subscription", [&] { return !subscriptions.empty(); }, TDuration::Seconds(30));
            const auto& subscription = subscriptions.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(subscription.GetRequest().id(), id);
            UNIT_ASSERT_VALUES_EQUAL(subscription.GetUserToken(), token);
            TOperation completed;
            completed.set_id(id);
            completed.set_ready(true);
            completed.set_status(status);
            if (status == Ydb::StatusIds::NOT_FOUND) {
                env.Reply<TEvConsole::TEvNotifyOperationCompletionResponse>(subscriptions.front(), completed);
            } else {
                env.Reply<TEvConsole::TEvNotifyOperationCompletionResponse>(subscriptions.front(), pending);
                env.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
                UNIT_ASSERT(!future.IsReady());
                if (status == Ydb::StatusIds::UNAVAILABLE) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Runtime.Sender);
                } else {
                    env.Reply<TEvConsole::TEvOperationCompletionNotification>(subscriptions.front(), completed);
                }
            }
            subscriptions.pop_front();
            const auto result = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
            UNIT_ASSERT(result.ready());
            UNIT_ASSERT_VALUES_EQUAL(result.status(), status);
            if (status != Ydb::StatusIds::UNAVAILABLE) {
                UNIT_ASSERT_VALUES_EQUAL(result.id(), id);
            }
        }
    }

    Y_UNIT_TEST(AlterDatabaseRejectsUnsupportedOperationParameters) {
        TCmsRpcEnv env;
        bool consoleReceivedRequest = false;
        auto observer = env.Runtime.AddObserver<TEvConsole::TEvAlterTenantRequest>([&](auto&) {
            consoleReceivedRequest = true;
        });
        for (const bool readOnly : {false, true}) {
            for (const auto mode : {TOperationParams::SYNC, TOperationParams::ASYNC}) {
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
                    const auto details = request.ShortDebugString();
                    consoleReceivedRequest = false;
                    auto future = StartAlterRpc(env.Runtime, std::move(request));
                    const auto result = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
                    UNIT_ASSERT_C(result.ready(), details);
                    UNIT_ASSERT_VALUES_EQUAL_C(result.status(), Ydb::StatusIds::UNSUPPORTED, details);
                    // The RPC rejects ASYNC forget_after before opening the Console pipe.
                    const bool forwardedToConsole = cancel || mode == TOperationParams::SYNC;
                    UNIT_ASSERT_VALUES_EQUAL_C(consoleReceivedRequest, forwardedToConsole, details);
                }
            }
        }
    }

    Y_UNIT_TEST(AlterDatabaseForwardsReadOnlyErrorsAndIssues) {
        TCmsRpcEnv env;
        TBlockEvents<TEvConsole::TEvAlterTenantRequest> alterations(env.Runtime);
        for (const auto mode : {TOperationParams::SYNC, TOperationParams::ASYNC}) {
            for (const auto status : {Ydb::StatusIds::BAD_REQUEST, Ydb::StatusIds::UNAVAILABLE}) {
                Ydb::Cms::AlterDatabaseRequest request;
                request.set_data_read_only(true);
                request.mutable_operation_params()->set_operation_mode(mode);
                auto future = StartAlterRpc(env.Runtime, std::move(request));
                env.Runtime.WaitFor("AlterDatabase request to Console", [&] { return !alterations.empty(); }, TDuration::Seconds(30));

                const TString issue = status == Ydb::StatusIds::BAD_REQUEST
                    ? "idempotency_key and operation_params.labels[uid] must match"
                    : "A data_read_only operation for this state is already in progress";
                TOperation rejected;
                rejected.set_ready(true);
                rejected.set_status(status);
                rejected.add_issues()->set_message(issue);
                env.Reply<TEvConsole::TEvAlterTenantResponse>(alterations.front(), rejected);
                alterations.pop_front();

                const auto operation = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
                UNIT_ASSERT(operation.ready());
                UNIT_ASSERT_VALUES_EQUAL(operation.status(), status);
                UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(operation.issues(0).message(), issue);
            }
        }
    }

    Y_UNIT_TEST(AlterDatabaseForwardsUnknownFieldsToConsole) {
        TCmsRpcEnv env;
        TBlockEvents<TEvConsole::TEvAlterTenantRequest> alterations(env.Runtime);
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_data_read_only(true);
        request.mutable_operation_params()->set_operation_mode(TOperationParams::ASYNC);
        request.GetReflection()->MutableUnknownFields(&request)->AddVarint(100, 1);
        auto future = StartAlterRpc(env.Runtime, std::move(request));
        env.Runtime.WaitFor("AlterDatabase request with unknown fields", [&] { return !alterations.empty(); }, TDuration::Seconds(30));

        const auto& forwarded = alterations.front()->Get()->Record.GetRequest();
        const auto& unknown = forwarded.GetReflection()->GetUnknownFields(forwarded);
        UNIT_ASSERT_VALUES_EQUAL(unknown.field_count(), 1);
        const auto& field = unknown.field(0);
        UNIT_ASSERT_VALUES_EQUAL(field.number(), 100);
        UNIT_ASSERT(field.type() == google::protobuf::UnknownField::TYPE_VARINT);
        UNIT_ASSERT_VALUES_EQUAL(field.varint(), 1);

        TOperation rejected;
        rejected.set_ready(true);
        rejected.set_status(Ydb::StatusIds::BAD_REQUEST);
        env.Reply<TEvConsole::TEvAlterTenantResponse>(alterations.front(), rejected);
        alterations.pop_front();
        UNIT_ASSERT_VALUES_EQUAL(env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation().status(),
            Ydb::StatusIds::BAD_REQUEST);
    }

    Y_UNIT_TEST(RemoveDatabaseForwardsReadOnlyRejections) {
        using TRemoveRpc = TGrpcRequestOperationCall<Ydb::Cms::RemoveDatabaseRequest, Ydb::Cms::RemoveDatabaseResponse>;
        TCmsRpcEnv env;
        TBlockEvents<TEvConsole::TEvRemoveTenantRequest> removals(env.Runtime);
        for (const auto status : {Ydb::StatusIds::UNAVAILABLE, Ydb::StatusIds::PRECONDITION_FAILED}) {
            Ydb::Cms::RemoveDatabaseRequest request;
            request.set_path(Database);
            auto future = NRpcService::DoLocalRpc<TRemoveRpc>(std::move(request), "", "", env.Runtime.GetActorSystem(0));
            env.Runtime.WaitFor("RemoveDatabase request to Console", [&] { return !removals.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(removals.front()->Get()->Record.GetRequest().path(), Database);
            TOperation denied;
            denied.set_ready(true);
            denied.set_status(status);
            env.Reply<TEvConsole::TEvRemoveTenantResponse>(removals.front(), denied);
            removals.pop_front();
            const auto operation = env.Runtime.WaitFuture(future, TDuration::Seconds(30)).operation();
            UNIT_ASSERT(operation.ready());
            UNIT_ASSERT_VALUES_EQUAL(operation.status(), status);
        }
    }
}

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
        TString freezeId;
        auto subscription = env.Runtime.AddObserver<TEvConsole::TEvNotifyOperationCompletionResponse>([&](auto& ev) {
            const auto& operation = ev->Get()->Record.GetResponse().operation();
            if (!operation.ready()) {
                freezeId = operation.id();
            }
        });
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_data_read_only(true);
        request.set_idempotency_key("freeze-with-blocked-cdc");
        request.mutable_operation_params()->set_operation_mode(TOperationParams::SYNC);
        auto syncFreeze = env.StartAlter(std::move(request));
        env.Runtime.WaitFor("sync freeze completion subscription", [&] {
            return !freezeId.empty() || syncFreeze.IsReady();
        });
        UNIT_ASSERT_C(!freezeId.empty(), "SYNC freeze replied without subscribing to completion");
        subscription.Remove();

        env.Runtime.WaitFor("all table shards reached CDC drain", [&] {
            return AllOf(shards, [&](ui64 shard) { return sealed.contains(shard); });
        }, TDuration::Seconds(30));
        env.WaitProgress(freezeId, "DRAIN_CDC");
        UNIT_ASSERT(!env.Scheme("CREATE TABLE Other (key Uint32, PRIMARY KEY (key));").IsSuccess());
        UNIT_ASSERT(!env.Scheme("DROP TABLE `Table`;").IsSuccess());
        auto rejected = env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);");
        UNIT_ASSERT(!rejected.IsSuccess());
        UNIT_ASSERT(!env.Get(freezeId).ready());
        auto read = env.Write("SELECT * FROM `Table`;");
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());

        UNIT_ASSERT_C(!syncFreeze.IsReady(), "SYNC freeze replied with the CDC acknowledgement held");
        ack.Stop().Unblock();
        const auto done = env.Runtime.WaitFuture(syncFreeze);
        UNIT_ASSERT(done.ready());
        UNIT_ASSERT_VALUES_EQUAL(done.id(), freezeId);
        UNIT_ASSERT_VALUES_EQUAL_C(done.status(), Ydb::StatusIds::SUCCESS, done.DebugString());
        UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(env.Server, shards, tableId), "key = 1, value = 10\n");
        auto reader = env.Reader();
        env.ExpectChange(reader, 1, 10);
        const auto readWrite = env.SetDataReadOnly(false, Ydb::Operations::OperationParams::SYNC);
        UNIT_ASSERT(readWrite.ready());
        UNIT_ASSERT(!readWrite.id().empty());
        UNIT_ASSERT_VALUES_EQUAL(readWrite.status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(env.Scheme("CREATE TABLE Other (key Uint32, PRIMARY KEY (key));").IsSuccess());
        const auto after = env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);");
        UNIT_ASSERT_C(after.IsSuccess(), after.GetIssues().ToString());
        env.ExpectChange(reader, 2, 20);
        env.Kikimr.RunCall([&] { return reader->Close(TDuration::Seconds(5)); });
        UNIT_ASSERT_VALUES_EQUAL(env.Get(freezeId).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ThawCancelsPendingFreezeBeforeRestoringWrites) {
        TEnv env;
        env.CreateTable(true);
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteResponse> ack(env.Runtime);
        const auto firstWrite = env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);");
        UNIT_ASSERT_C(firstWrite.IsSuccess(), firstWrite.GetIssues().ToString());
        env.Runtime.WaitFor("CDC acknowledgement to hold through thaw", [&] { return !ack.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(ack.front()->Get()->IsSuccess());
        const auto changeSender = ack.front()->GetRecipientRewrite();

        const TString freezeKey = "cancelled-freeze";
        const auto freeze = env.SetDataReadOnly(true, TOperationParams::ASYNC, freezeKey);
        UNIT_ASSERT(!freeze.id().empty());
        env.WaitProgress(freeze.id(), "DRAIN_CDC");

        bool freezeSubscribed = false;
        TString thawId;
        auto subscriptions = env.Runtime.AddObserver<TEvConsole::TEvNotifyOperationCompletionRequest>([&](auto& ev) {
            const auto& id = ev->Get()->Record.GetRequest().id();
            if (id == freeze.id()) {
                freezeSubscribed = true;
            } else {
                thawId = id;
            }
        });
        auto startSync = [&](bool readOnly, const TString& key) {
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_data_read_only(readOnly);
            request.set_idempotency_key(key);
            request.mutable_operation_params()->set_operation_mode(TOperationParams::SYNC);
            return StartAlterRpc(env.Runtime, std::move(request));
        };
        auto freezeWaiter = startSync(true, freezeKey);
        env.Runtime.WaitFor("freeze completion subscription", [&] { return freezeSubscribed; }, TDuration::Seconds(30));
        UNIT_ASSERT(!freezeWaiter.IsReady());

        TBlockEvents<TEvDataShard::TEvDatabaseFreeze> open(env.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::OPEN;
        });
        auto thawWaiter = startSync(false, "superseding-thaw");
        env.Runtime.WaitFor("thaw subscribed and waiting for DataShard", [&] {
            return !thawId.empty() && !open.empty();
        }, TDuration::Seconds(30));
        subscriptions.Remove();
        const auto cancelled = env.Runtime.WaitFuture(freezeWaiter, TDuration::Seconds(30)).operation();
        UNIT_ASSERT(cancelled.ready());
        UNIT_ASSERT_VALUES_EQUAL(cancelled.id(), freeze.id());
        UNIT_ASSERT_VALUES_EQUAL_C(cancelled.status(), Ydb::StatusIds::CANCELLED, cancelled.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(env.Get(freeze.id()).status(), Ydb::StatusIds::CANCELLED);
        env.WaitProgress(thawId, "OPEN");
        UNIT_ASSERT(!thawWaiter.IsReady());
        const TString writeSql = "UPSERT INTO `Table` (key, value) VALUES (2, 20);";
        UNIT_ASSERT(!env.Write(writeSql).IsSuccess());

        open.Stop().Unblock();
        const auto thawed = env.Runtime.WaitFuture(thawWaiter, TDuration::Seconds(30)).operation();
        UNIT_ASSERT(thawed.ready());
        UNIT_ASSERT_VALUES_EQUAL(thawed.id(), thawId);
        UNIT_ASSERT_VALUES_EQUAL_C(thawed.status(), Ydb::StatusIds::SUCCESS, thawed.DebugString());
        bool ackProcessed = false;
        auto ready = env.Runtime.AddObserver<NChangeExchange::TEvChangeExchangePrivate::TEvReady>([&](auto& ev) {
            if (ev->Sender == changeSender) {
                ackProcessed = true;
            }
        });
        ack.Stop().Unblock();
        env.Runtime.WaitFor("CDC sender processed the late acknowledgement", [&] { return ackProcessed; }, TDuration::Seconds(30));
        for (const bool reboot : {false, true}) {
            if (reboot) {
                RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                const auto write = env.Write(writeSql);
                UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
            }
            const auto completedFreeze = env.Get(freeze.id());
            UNIT_ASSERT(completedFreeze.ready());
            UNIT_ASSERT_VALUES_EQUAL(completedFreeze.status(), Ydb::StatusIds::CANCELLED);
            const auto completedThaw = env.Get(thawId);
            UNIT_ASSERT(completedThaw.ready());
            UNIT_ASSERT_VALUES_EQUAL(completedThaw.status(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(!completedThaw.has_metadata());
        }
    }

    Y_UNIT_TEST(DistributedWriteSucceedsAfterThawRetry) {
        TEnv env;
        const auto [shards, tableId] = env.CreateTable();
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 2);
        const auto freeze = env.SetDataReadOnly(true, TOperationParams::SYNC);
        UNIT_ASSERT_VALUES_EQUAL(freeze.status(), Ydb::StatusIds::SUCCESS);

        // The first partition owns key 1. Reject OPEN there before it can change the fence.
        const auto blockedShard = shards.front();
        const auto shardActor = ResolveTablet(env.Runtime, blockedShard);
        UNIT_ASSERT(shardActor);
        ui64 rejectedEpoch = 0;
        auto failure = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseFreeze>([&](auto& ev) {
            const auto& request = ev->Get()->Record;
            if (ev->GetRecipientRewrite() != shardActor
                || request.GetStage() != NKikimrTxDataShard::TDatabaseFreezeState::OPEN
                || (rejectedEpoch && request.GetEpoch() != rejectedEpoch))
            {
                return;
            }
            rejectedEpoch = request.GetEpoch();
            auto reply = MakeHolder<TEvDataShard::TEvDatabaseFreezeResult>();
            reply->Record.SetTabletId(blockedShard);
            reply->Record.SetEpoch(rejectedEpoch);
            reply->Record.SetStage(request.GetStage());
            reply->Record.SetReady(true);
            reply->Record.SetStatus(Ydb::StatusIds::UNAVAILABLE);
            reply->Record.SetIssue("Injected failure before applying OPEN");
            const auto nodeIndex = ev->Sender.NodeId() - env.Runtime.GetFirstNodeId();
            env.Runtime.Send(new IEventHandle(ev->Sender, shardActor, reply.Release(), 0, ev->Cookie), nodeIndex, true);
            ev.Reset();
        });
        const auto failed = env.SetDataReadOnly(false, TOperationParams::SYNC);
        UNIT_ASSERT_VALUES_EQUAL(failed.status(), Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT(rejectedEpoch);
        UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
        const auto thaw = env.SetDataReadOnly(false, TOperationParams::SYNC);
        UNIT_ASSERT_VALUES_EQUAL(thaw.status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(thaw.id() != failed.id());
        const auto write = env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10), (2147483648, 20);");
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(ReadTable(env.Server, shards, tableId), "key = 1, value = 10\nkey = 2147483648, value = 20\n");
    }

    Y_UNIT_TEST(SyncTimeoutDoesNotCancelDurableOperation) {
        TEnv env;
        env.CreateTable(true);
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
        env.WriteWithBlockedCdc(delivery);
        TString operationId;
        auto subscription = env.Runtime.AddObserver<TEvConsole::TEvNotifyOperationCompletionRequest>([&](auto& ev) {
            operationId = ev->Get()->Record.GetRequest().id();
        });
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_data_read_only(true);
        request.set_idempotency_key("timeout");
        auto* params = request.mutable_operation_params();
        params->set_operation_mode(Ydb::Operations::OperationParams::SYNC);
        params->mutable_operation_timeout()->set_seconds(1);
        const auto timedOut = env.Alter(std::move(request));
        subscription.Remove();
        UNIT_ASSERT_VALUES_EQUAL(timedOut.status(), Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT(!operationId.empty());
        UNIT_ASSERT(!env.Get(operationId).ready());
        const auto operation = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "timeout");
        UNIT_ASSERT_VALUES_EQUAL(operation.id(), operationId);
        UNIT_ASSERT(!operation.ready());
        delivery.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(operationId).status(), Ydb::StatusIds::SUCCESS);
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
        const auto description = env.Kikimr.GetTestClient().Describe(&env.Runtime, Database + "/Table");
        UNIT_ASSERT_C(description.GetStatus() == NKikimrScheme::StatusSuccess, description.DebugString());
        UNIT_ASSERT_C(AnyOf(description.GetPathDescription().GetTable().GetColumns(), [](const auto& column) {
            return column.GetName() == "extra";
        }), description.DebugString());
        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(PendingOperationSurvivesConsoleSchemeShardAndDataShardRestarts) {
        TEnv env;
        const auto [shards, tableId] = env.CreateTable(true);
        // Hold the write itself: after reboot a topic may confirm an already
        // persisted record through MaxSeqNo without replaying its old ACK.
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteRequest> delivery(env.Runtime);
        TBlockEvents<NPQ::TEvPartitionWriter::TEvWriteResponse> ack(env.Runtime);
        env.WriteWithBlockedCdc(delivery);
        THashSet<ui64> participants;
        THashSet<ui64> blockedShards;
        TString cdcIssue = "CDC delivery held before restart";
        auto issues = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseFreezeResult>([&](auto& ev) {
            auto& result = ev->Get()->Record;
            participants.insert(result.GetTabletId());
            if (!result.GetReady()
                && result.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::DRAIN_CDC)
            {
                blockedShards.insert(result.GetTabletId());
                result.SetIssue(cdcIssue);
            }
        });
        const auto readOnly = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "restart");
        auto checkProgress = [&] {
            const auto progress = env.WaitProgress(readOnly.id(), cdcIssue);
            UNIT_ASSERT_STRING_CONTAINS(progress, "DRAIN_CDC");
            UNIT_ASSERT_C(AnyOf(blockedShards, [&](ui64 shard) {
                const TString detail = TStringBuilder() << "DataShard " << shard << ": " << cdcIssue;
                return progress.Contains(detail);
            }), progress);
            UNIT_ASSERT_C(participants.size() >= shards.size(), progress);
            UNIT_ASSERT_STRING_CONTAINS(progress, TStringBuilder() << "of " << participants.size() << " DataShards");
        };
        checkProgress();
        RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
        blockedShards.clear();
        cdcIssue = "CDC delivery still held after Console restart";
        checkProgress();
        RebootTablet(env.Runtime, tableId.PathId.OwnerId, env.Sender);
        for (const auto shard : shards) {
            RebootTablet(env.Runtime, shard, env.Sender);
        }
        blockedShards.clear();
        cdcIssue = "CDC delivery still held after all tablet restarts";
        checkProgress();
        UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        const auto retried = env.SetDataReadOnly(true, Ydb::Operations::OperationParams::ASYNC, "restart");
        UNIT_ASSERT_VALUES_EQUAL(retried.id(), readOnly.id());
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        issues.Remove();
        delivery.Stop().Unblock();
        env.Runtime.WaitFor("replayed CDC write acknowledgement", [&] { return !ack.empty(); });
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        ack.Stop().Unblock();
        const auto completed = env.Wait(readOnly.id());
        UNIT_ASSERT_VALUES_EQUAL(completed.status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(completed.issues_size(), 0);
        UNIT_ASSERT(!completed.has_metadata());
        UNIT_ASSERT(!env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
        auto reader = env.Reader();
        env.ExpectChange(reader, 1, 10);
        env.Kikimr.RunCall([&] { return reader->Close(TDuration::Seconds(5)); });
        const auto readWrite = env.SetDataReadOnly(false);
        UNIT_ASSERT_VALUES_EQUAL(env.Wait(readWrite.id()).status(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 20);").IsSuccess());
    }

    Y_UNIT_TEST(WritesStayBlockedAfterFailedRemovalAndConsoleRestart) {
        TEnv env;
        env.CreateTable();
        {
            ui32 failedRemovals = 0;
            auto failure = env.Runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&](auto& ev) {
                const auto& scheme = ev->Get()->Record.GetTransaction().GetModifyScheme();
                const auto type = scheme.GetOperationType();
                if ((type != NKikimrSchemeOp::ESchemeOpForceDropSubDomain
                     && type != NKikimrSchemeOp::ESchemeOpForceDropExtSubDomain)
                    || scheme.GetWorkingDir() + "/" + scheme.GetDrop().GetName() != Database)
                {
                    return;
                }
                ++failedRemovals;
                auto response = MakeHolder<TEvTxUserProxy::TEvProposeTransactionStatus>(NTxProxy::TResultStatus::ExecError);
                response->Record.SetSchemeShardStatus(NKikimrScheme::StatusPreconditionFailed);
                response->Record.SetSchemeShardReason("Injected subdomain removal failure");
                env.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, response.Release(), 0, ev->Cookie));
                ev.Reset();
            });
            auto request = MakeHolder<TEvConsole::TEvRemoveTenantRequest>();
            request->Record.MutableRequest()->set_path(Database);
            env.Runtime.SendToPipe(MakeConsoleID(), env.Sender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = env.Runtime.GrabEdgeEventRethrow<TEvConsole::TEvRemoveTenantResponse>(env.Sender, TDuration::Seconds(30));
            UNIT_ASSERT(response);
            const auto& removal = response->Get()->Record.GetResponse().operation();
            UNIT_ASSERT_C(!removal.id().empty(), removal.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(env.Wait(removal.id()).status(), Ydb::StatusIds::GENERIC_ERROR);
            UNIT_ASSERT_VALUES_EQUAL(failedRemovals, 1);
        }

        const auto beforeFreeze = env.Write("UPSERT INTO `Table` (key, value) VALUES (2, 10);");
        UNIT_ASSERT_C(beforeFreeze.IsSuccess(), beforeFreeze.GetIssues().ToString());
        const auto readOnly = env.SetDataReadOnly(true, TOperationParams::SYNC);
        UNIT_ASSERT_VALUES_EQUAL_C(readOnly.status(), Ydb::StatusIds::SUCCESS, readOnly.ShortDebugString());
        RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
        const auto recovered = env.Get(readOnly.id());
        UNIT_ASSERT(recovered.ready());
        UNIT_ASSERT_VALUES_EQUAL_C(recovered.status(), Ydb::StatusIds::SUCCESS, recovered.ShortDebugString());
        const TString writeSql = "UPSERT INTO `Table` (key, value) VALUES (2, 20);";
        UNIT_ASSERT(!env.Write(writeSql).IsSuccess());

        const auto readWrite = env.SetDataReadOnly(false, TOperationParams::SYNC);
        UNIT_ASSERT_VALUES_EQUAL_C(readWrite.status(), Ydb::StatusIds::SUCCESS, readWrite.ShortDebugString());
        const auto afterThaw = env.Write(writeSql);
        UNIT_ASSERT_C(afterThaw.IsSuccess(), afterThaw.GetIssues().ToString());
    }

    Y_UNIT_TEST(InitialScanFinalizationMustComplete) {
        TEnv env;
        const auto shards = env.CreateTable().first;
        UNIT_ASSERT(env.Write("UPSERT INTO `Table` (key, value) VALUES (1, 10);").IsSuccess());
        TBlockEvents<TEvDataShard::TEvCdcStreamScanResponse> scans(env.Runtime, [](const auto& ev) {
            return ev->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvCdcStreamScanResponse::DONE;
        });
        env.AddStream(false, true);
        env.Runtime.WaitFor("initial scan completion", [&] { return !scans.empty(); });

        bool waitingForScan = false;
        auto drain = env.Runtime.AddObserver<TEvDataShard::TEvDatabaseFreezeResult>([&](auto& ev) {
            const auto& result = ev->Get()->Record;
            if (result.GetStage() == NKikimrTxDataShard::TDatabaseFreezeState::DRAIN_INDEXES
                && Find(shards, result.GetTabletId()) != shards.end())
            {
                UNIT_ASSERT_C(!result.GetReady(), result.ShortDebugString());
                waitingForScan = true;
            }
        });
        const auto readOnly = env.SetDataReadOnly(true);
        env.Runtime.WaitFor("freeze waiting for initial scan finalization", [&] { return waitingForScan; }, TDuration::Seconds(30));
        UNIT_ASSERT(!env.Get(readOnly.id()).ready());
        drain.Remove();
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
        UNIT_ASSERT_VALUES_EQUAL(env.DatabaseStatus().attributes().at("test"), "value");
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
            const TString writeSql = "UPSERT INTO `Table` (key, value) VALUES (1, 10);";
            for (const bool reboot : {false, true}) {
                if (reboot) {
                    RebootTablet(env.Runtime, MakeConsoleID(), env.Sender);
                }
                UNIT_ASSERT(!env.Write(writeSql).IsSuccess());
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
            const auto write = env.Write(writeSql);
            UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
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
} // Y_UNIT_TEST_SUITE(CmsDatabaseReadOnly)

} // namespace NKikimr::NGRpcService
