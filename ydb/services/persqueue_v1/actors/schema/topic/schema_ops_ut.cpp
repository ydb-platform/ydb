#include "actors.h"

#include <ydb/core/persqueue/public/describer/describer.h>
#include <ydb/services/persqueue_v1/actors/schema_actors.h>

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/grpc_request/grpc_request.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/public/api/grpc/draft/ydb_persqueue_v1.grpc.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils/test_server.h>
#include <ydb/public/sdk/cpp/src/client/topic/ut/ut_utils/topic_sdk_test_setup.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/async.h>

#include <util/thread/pool.h>

namespace NKikimr::NGRpcProxy::V1::NTopic {

using namespace NYdb::NTopic::NTests;
using namespace NKikimr::Tests::NGrpc;

namespace {

std::shared_ptr<TTopicSdkTestSetup> CreateSetup(const char* name = "TopicSchemaOps") {
    auto setup = std::make_shared<TTopicSdkTestSetup>(name, TTopicSdkTestSetup::MakeServerSettings(), false);
    setup->GetServer().EnableLogs({NKikimrServices::PQ_SCHEMA}, NActors::NLog::PRI_DEBUG);
    return setup;
}

// Simulated threads are required for AddObserver on TEvPipeCache::TEvForward.
// Avoid TTopicSdkTestSetup here: its StartServer(true)/FullInit deadlocks without a dispatcher.
struct TSimulatedServer {
    THolder<TThreadPool> Pool;
    THolder<::NPersQueue::TTestServer> Server;

    ~TSimulatedServer() {
        Server.Reset();
        if (Pool) {
            Pool->Stop();
        }
    }

    NActors::TTestActorRuntime& GetRuntime() {
        return *Server->CleverServer->GetRuntime();
    }
};

std::unique_ptr<TSimulatedServer> CreateSimulatedServer() {
    auto settings = TTopicSdkTestSetup::MakeServerSettings();
    settings.SetUseRealThreads(false);

    auto out = std::make_unique<TSimulatedServer>();
    out->Server = MakeHolder<::NPersQueue::TTestServer>(settings, /*start=*/false);
    out->Server->StartServer(/*doClientInit=*/false, TString("/Root"));

    auto& runtime = out->GetRuntime();
    runtime.UpdateCurrentTime(TInstant::Now());
    out->Server->EnableLogs({NKikimrServices::PQ_SCHEMA}, NActors::NLog::PRI_DEBUG);

    out->Server->AnnoyingClient->SetNoConfigMode();
    out->Pool = MakeHolder<TThreadPool>();
    out->Pool->Start(2);
    auto* server = out->Server.Get();
    auto future = NThreading::Async([server] {
        server->AnnoyingClient->FullInit();
        return true;
    }, *out->Pool);
    static_cast<NKikimr::TTestActorRuntime&>(runtime).WaitFuture(std::move(future));
    return out;
}

template <typename TRequest, typename TResponse>
std::shared_ptr<TResultHolder<TResponse>> DoActorRequest(
    NActors::TTestActorRuntime& runtime,
    const TRequest& request,
    NActors::IActor* (*factory)(NGRpcService::IRequestOpCtx*),
    const TString& path,
    const TString& database = "/Root",
    TDuration waitTimeout = TDuration::Seconds(10))
{
    auto result = std::make_shared<TResultHolder<TResponse>>();
    auto edgeActor = runtime.AllocateEdgeActor();
    auto* ctx = new TRequestCtx<TRequest, TResponse>(request, path, database, result, edgeActor);
    runtime.Register(factory(ctx));
    runtime.GrabEdgeEvent<NActors::TEvents::TEvWakeup>(edgeActor, waitTimeout);
    UNIT_ASSERT_C(result->ResultStatus, "The operation is still in progress");
    return result;
}

template <typename TResponse>
void AssertStatus(
    const std::shared_ptr<TResultHolder<TResponse>>& result,
    Ydb::StatusIds::StatusCode expected,
    const TString& substring = {})
{
    UNIT_ASSERT(result->ResultStatus);
    UNIT_ASSERT_VALUES_EQUAL_C(*result->ResultStatus, expected, result->Issues.ToString());
    if (!substring.empty()) {
        UNIT_ASSERT_STRING_CONTAINS(result->Issues.ToString(), substring);
    }
}

Ydb::Topic::CreateTopicRequest MakeCreateTopicRequest(const TString& path) {
    Ydb::Topic::CreateTopicRequest request;
    request.set_path(path);
    request.mutable_partitioning_settings()->set_min_active_partitions(1);
    auto* consumer = request.add_consumers();
    consumer->set_name("user");
    return request;
}

void CreateTopic(NActors::TTestActorRuntime& runtime, const TString& path) {
    auto result = DoActorRequest<Ydb::Topic::CreateTopicRequest, Ydb::Topic::CreateTopicResponse>(
        runtime, MakeCreateTopicRequest(path), CreateCreateTopicActor, path);
    AssertStatus(result, Ydb::StatusIds::SUCCESS);
}

template <typename TResult, typename TResponse>
const TResult& GetResult(const std::shared_ptr<TResultHolder<TResponse>>& result) {
    auto* typed = dynamic_cast<const TResult*>(result->Response.get());
    UNIT_ASSERT(typed);
    return *typed;
}

class TDescribeTopicTestActor : public NActors::TActorBootstrapped<TDescribeTopicTestActor> {
public:
    explicit TDescribeTopicTestActor(NGRpcService::IRequestOpCtx* request)
        : Request(request)
    {}

    void Bootstrap() {
        // The stable DescribeTopic actor accesses AppData() in its constructor.
        Register(new TDescribeTopicActor(Request.Release()));
        PassAway();
    }

private:
    THolder<NGRpcService::IRequestOpCtx> Request;
};

Ydb::Topic::DescribeTopicResult DescribeTopic(
    NActors::TTestActorRuntime& runtime,
    const TString& path)
{
    Ydb::Topic::DescribeTopicRequest request;
    request.set_path(path);
    auto result = DoActorRequest<Ydb::Topic::DescribeTopicRequest, Ydb::Topic::DescribeTopicResponse>(
        runtime, request, +[](NGRpcService::IRequestOpCtx* ctx) -> NActors::IActor* {
            return new TDescribeTopicTestActor(ctx);
        }, path);
    AssertStatus(result, Ydb::StatusIds::SUCCESS);
    return GetResult<Ydb::Topic::DescribeTopicResult>(result);
}

NKikimrPQ::TPQTabletConfig DescribeTabletConfig(
    NActors::TTestActorRuntime& runtime,
    const TString& path,
    const TString& database = "/Root",
    bool forceSyncVersion = false)
{
    auto edge = runtime.AllocateEdgeActor();
    runtime.Register(NPQ::NDescriber::CreateDescriberActor(edge, database, {path},
        {.ForceSyncVersion = forceSyncVersion}));
    auto response = runtime.GrabEdgeEvent<NPQ::NDescriber::TEvDescribeTopicsResponse>(TDuration::Seconds(5));
    UNIT_ASSERT_VALUES_EQUAL(response->Topics.size(), 1u);
    const auto& topic = response->Topics.begin()->second;
    UNIT_ASSERT_VALUES_EQUAL(topic.Status, NPQ::NDescriber::EStatus::SUCCESS);
    return topic.Info->Description.GetPQTabletConfig();


}

void ExecuteDDL(TTopicSdkTestSetup& setup, const TString& query) {
    NYdb::TDriver driver(setup.MakeDriverConfig());
    NYdb::NQuery::TQueryClient client(driver);
    auto session = client.GetSession().GetValueSync().GetSession();
    auto res = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
    UNIT_ASSERT_C(res.IsSuccess(), res.GetIssues().ToString());
    driver.Stop(true);
}

} // namespace

// Core create/alter/drop/CDC/msg-s coverage lives in ydb/core/persqueue/public/schema.
// Here we keep Topic service describe/auth wrappers only.

Y_UNIT_TEST_SUITE(SchemaOps_TopicAPI) {

Y_UNIT_TEST(DescribePartitionSmokeAndMissing) {
    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    const TString path = "/Root/topic_describe_part";
    CreateTopic(runtime, path);

    {
        Ydb::Topic::DescribePartitionRequest request;
        request.set_path(path);
        request.set_partition_id(0);
        auto result = DoActorRequest<Ydb::Topic::DescribePartitionRequest, Ydb::Topic::DescribePartitionResponse>(
            runtime, request, CreateDescribePartitionActor, path);
        AssertStatus(result, Ydb::StatusIds::SUCCESS);

        auto* describeResult = dynamic_cast<const Ydb::Topic::DescribePartitionResult*>(result->Response.get());
        UNIT_ASSERT(describeResult);
        UNIT_ASSERT_VALUES_EQUAL(describeResult->partition().partition_id(), 0u);
        UNIT_ASSERT(describeResult->partition().active());
    }

    {
        Ydb::Topic::DescribePartitionRequest request;
        request.set_path(path);
        request.set_partition_id(1000);
        auto result = DoActorRequest<Ydb::Topic::DescribePartitionRequest, Ydb::Topic::DescribePartitionResponse>(
            runtime, request, CreateDescribePartitionActor, path);
        AssertStatus(result, Ydb::StatusIds::BAD_REQUEST);
    }

    {
        Ydb::Topic::DescribePartitionRequest request;
        request.set_path("/Root/not_a_topic");
        request.set_partition_id(0);
        auto result = DoActorRequest<Ydb::Topic::DescribePartitionRequest, Ydb::Topic::DescribePartitionResponse>(
            runtime, request, CreateDescribePartitionActor, request.path());
        AssertStatus(result, Ydb::StatusIds::SCHEME_ERROR);
    }
}

Y_UNIT_TEST(DescribePartitionRetriesOnLocationDeliveryProblem) {
    auto server = CreateSimulatedServer();
    auto& runtime = server->GetRuntime();
    const TString path = "/Root/topic_describe_part_delivery_problem";
    CreateTopic(runtime, path);

    // Break the first location forward and inject DeliveryProblem with the matching
    // subscribe cookie — regresses silent ignore of OnUndelivered()==true.
    size_t broken = 0;
    auto* rt = &runtime;
    auto breakObserver = runtime.AddObserver<TEvPipeCache::TEvForward>(
        [&broken, rt](TEvPipeCache::TEvForward::TPtr& ev) {
            if (!ev || !ev->Get()->Ev) {
                return;
            }
            if (ev->Get()->Ev->Type() != TEvPersQueue::TEvGetPartitionsLocation::EventType) {
                return;
            }
            if (broken >= 1) {
                return;
            }
            ++broken;
            const ui64 tabletId = ev->Get()->TabletId;
            const ui64 subscribeCookie = ev->Get()->Options.SubscribeCookie;
            rt->Send(new IEventHandle(
                ev->Sender,
                ev->Recipient,
                new TEvPipeCache::TEvDeliveryProblem(tabletId, true /*notDelivered*/),
                0,
                subscribeCookie));
            ev.Reset();
        });

    Ydb::Topic::DescribePartitionRequest request;
    request.set_path(path);
    request.set_partition_id(0);
    request.set_include_location(true);

    auto result = DoActorRequest<Ydb::Topic::DescribePartitionRequest, Ydb::Topic::DescribePartitionResponse>(
        runtime, request, CreateDescribePartitionActor, path);

    UNIT_ASSERT_VALUES_EQUAL(broken, 1u);
    AssertStatus(result, Ydb::StatusIds::SUCCESS);

    auto* describeResult = dynamic_cast<const Ydb::Topic::DescribePartitionResult*>(result->Response.get());
    UNIT_ASSERT(describeResult);
    UNIT_ASSERT(describeResult->partition().has_partition_location());
    UNIT_ASSERT_GT(describeResult->partition().partition_location().node_id(), 0);
}

Y_UNIT_TEST(DescribePartitionTimesOutWhenLocationStuck) {
    auto server = CreateSimulatedServer();
    auto& runtime = server->GetRuntime();
    const TString path = "/Root/topic_describe_part_timeout";
    CreateTopic(runtime, path);

    // Drop location forwards so the actor never gets a response and must hit RequestTimeout.
    auto dropObserver = runtime.AddObserver<TEvPipeCache::TEvForward>(
        [](TEvPipeCache::TEvForward::TPtr& ev) {
            if (ev && ev->Get()->Ev &&
                ev->Get()->Ev->Type() == TEvPersQueue::TEvGetPartitionsLocation::EventType)
            {
                ev.Reset();
            }
        });

    Ydb::Topic::DescribePartitionRequest request;
    request.set_path(path);
    request.set_partition_id(0);
    request.set_include_location(true);

    auto result = std::make_shared<TResultHolder<Ydb::Topic::DescribePartitionResponse>>();
    auto edgeActor = runtime.AllocateEdgeActor();
    auto* ctx = new TRequestCtx<Ydb::Topic::DescribePartitionRequest, Ydb::Topic::DescribePartitionResponse>(
        request, path, "/Root", result, edgeActor);
    auto actorId = runtime.Register(CreateDescribePartitionActor(ctx));
    runtime.EnableScheduleForActor(actorId, true);

    // Reach StateWork (location request stuck), then jump past RequestTimeout.
    runtime.DispatchEvents(TDispatchOptions{}, TDuration::MilliSeconds(100));
    runtime.AdvanceCurrentTime(TDuration::Seconds(11));

    runtime.GrabEdgeEvent<NActors::TEvents::TEvWakeup>(edgeActor, TDuration::Seconds(5));
    UNIT_ASSERT_C(result->ResultStatus, "The operation is still in progress");
    AssertStatus(result, Ydb::StatusIds::TIMEOUT, "Describe request timed out");
}

Y_UNIT_TEST(DescribePartitionFailsAfterStatsRetriesExhausted) {
    auto server = CreateSimulatedServer();
    auto& runtime = server->GetRuntime();
    const TString path = "/Root/topic_describe_part_stats_retries";
    CreateTopic(runtime, path);

    size_t broken = 0;
    auto* rt = &runtime;
    auto breakObserver = runtime.AddObserver<TEvPipeCache::TEvForward>(
        [&broken, rt](TEvPipeCache::TEvForward::TPtr& ev) {
            if (!ev || !ev->Get()->Ev) {
                return;
            }
            if (ev->Get()->Ev->Type() != TEvPersQueue::TEvStatus::EventType) {
                return;
            }
            ++broken;
            const ui64 tabletId = ev->Get()->TabletId;
            const ui64 subscribeCookie = ev->Get()->Options.SubscribeCookie;
            rt->Send(new IEventHandle(
                ev->Sender,
                ev->Recipient,
                new TEvPipeCache::TEvDeliveryProblem(tabletId, true /*notDelivered*/),
                0,
                subscribeCookie));
            ev.Reset();
        });

    Ydb::Topic::DescribePartitionRequest request;
    request.set_path(path);
    request.set_partition_id(0);
    request.set_include_stats(true);

    auto result = DoActorRequest<Ydb::Topic::DescribePartitionRequest, Ydb::Topic::DescribePartitionResponse>(
        runtime, request, CreateDescribePartitionActor, path);

    // Initial attempt + StatsMaxRetries(15) backoff retries, then fail on the next DeliveryProblem.
    UNIT_ASSERT_VALUES_EQUAL(broken, 16u);
    AssertStatus(result, Ydb::StatusIds::UNAVAILABLE, "unresponsive");
}

Y_UNIT_TEST(DescribeUnknownConsumer) {
    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    const TString path = "/Root/topic_desc_unknown_consumer";
    CreateTopic(runtime, path);

    Ydb::Topic::DescribeConsumerRequest request;
    request.set_path(path);
    request.set_consumer("missing_consumer");
    auto result = DoActorRequest<Ydb::Topic::DescribeConsumerRequest, Ydb::Topic::DescribeConsumerResponse>(
        runtime, request, CreateDescribeConsumerActor, path);
    AssertStatus(result, Ydb::StatusIds::SCHEME_ERROR, "no consumer");
}

Y_UNIT_TEST(UnauthenticatedRejectedWhenRequired) {
    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    runtime.GetAppData().PQConfig.SetRequireCredentialsInNewProtocol(true);

    auto request = MakeCreateTopicRequest("/Root/topic_auth");
    auto result = DoActorRequest<Ydb::Topic::CreateTopicRequest, Ydb::Topic::CreateTopicResponse>(
        runtime, request, CreateCreateTopicActor, request.path());
    AssertStatus(result, Ydb::StatusIds::UNAUTHORIZED, "Unauthenticated access is forbidden");
}

Y_UNIT_TEST(ReplicationConsumerAttributeLifecycle) {
    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    const TString path = "/Root/replication_consumer_attribute";
    const TString attribute = "_ydb_replication_consumer";

    auto check = [&](const TString& expected) {
        // Alter completion may precede the schema-cache notification. Synchronize
        // before checking both the persisted type and the public description.
        const auto config = DescribeTabletConfig(runtime, path, "/Root", true);
        ui32 replicationConsumers = 0;
        for (const auto& consumer : config.GetConsumers()) {
            if (consumer.GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION) {
                ++replicationConsumers;
                UNIT_ASSERT_VALUES_EQUAL(consumer.GetName(), expected);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL_C(replicationConsumers, expected.empty() ? 0 : 1,
            "Expected replication consumer '" << expected << "': " << config.DebugString());

        const auto description = DescribeTopic(runtime, path);
        const auto it = description.attributes().find(attribute);
        if (expected.empty()) {
            UNIT_ASSERT_C(it == description.attributes().end(), description.DebugString());
        } else {
            UNIT_ASSERT_C(it != description.attributes().end(),
                "Expected replication consumer '" << expected << "': " << description.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(it->second, expected);
        }
    };
    auto alter = [&](const Ydb::Topic::AlterTopicRequest& request) {
        AssertStatus(DoActorRequest<Ydb::Topic::AlterTopicRequest, Ydb::Topic::AlterTopicResponse>(
            runtime, request, CreateAlterTopicActor, path), Ydb::StatusIds::SUCCESS);
    };

    auto createRequest = MakeCreateTopicRequest(path);
    (*createRequest.mutable_attributes())[attribute] = "user";
    AssertStatus(DoActorRequest<Ydb::Topic::CreateTopicRequest, Ydb::Topic::CreateTopicResponse>(
        runtime, createRequest, CreateCreateTopicActor, path), Ydb::StatusIds::SUCCESS);
    check("user");

    // Altering a consumer without the attribute must retain its replication type.
    Ydb::Topic::AlterTopicRequest request;
    request.set_path(path);
    auto* consumer = request.add_alter_consumers();
    consumer->set_name("user");
    consumer->mutable_set_read_from()->set_seconds(1);
    alter(request);
    check("user");
    request.clear_alter_consumers();

    // The attribute can name a consumer added in the same request when the previous one is dropped.
    request.add_drop_consumers("user");
    request.add_add_consumers()->set_name("next");
    (*request.mutable_alter_attributes())[attribute] = "next";
    alter(request);
    check("next");
    request.clear_drop_consumers();
    request.clear_add_consumers();

    (*request.mutable_alter_attributes())[attribute] = "";
    alter(request);
    check("");

    request.add_drop_consumers("next");
    request.add_add_consumers()->set_name("user");
    (*request.mutable_alter_attributes())[attribute] = "user";
    alter(request);
    check("user");
    request.clear_drop_consumers();
    request.clear_add_consumers();

    // Dropping and recreating the name must not restore the old designation.
    request.clear_alter_attributes();
    request.add_drop_consumers("user");
    request.add_add_consumers()->set_name("user");
    alter(request);
    check("");
    request.clear_drop_consumers();
    request.clear_add_consumers();

    request.add_drop_consumers("user");
    request.add_add_consumers()->set_name("next");
    (*request.mutable_alter_attributes())[attribute] = "next";
    alter(request);
    check("next");
    request.clear_drop_consumers();
    request.clear_add_consumers();
    request.clear_alter_attributes();
    request.add_drop_consumers("next");
    alter(request);
    check("");
}

Y_UNIT_TEST(SecondReplicationConsumerIsRejected) {
    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    const TString path = "/Root/second_replication_consumer";
    const TString attribute = "_ydb_replication_consumer";

    auto createRequest = MakeCreateTopicRequest(path);
    (*createRequest.mutable_attributes())[attribute] = "user";
    AssertStatus(DoActorRequest<Ydb::Topic::CreateTopicRequest, Ydb::Topic::CreateTopicResponse>(
        runtime, createRequest, CreateCreateTopicActor, path), Ydb::StatusIds::SUCCESS);

    Ydb::Topic::AlterTopicRequest request;
    request.set_path(path);
    request.add_add_consumers()->set_name("next");
    (*request.mutable_alter_attributes())[attribute] = "next";
    AssertStatus(DoActorRequest<Ydb::Topic::AlterTopicRequest, Ydb::Topic::AlterTopicResponse>(
        runtime, request, CreateAlterTopicActor, path), Ydb::StatusIds::PRECONDITION_FAILED,
        "Topic already has a replication consumer");

    const auto config = DescribeTabletConfig(runtime, path, "/Root", true);
    const auto* user = NPQ::GetConsumer(config, "user");
    UNIT_ASSERT(user && user->GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);
    UNIT_ASSERT(!NPQ::GetConsumer(config, "next"));
}

Y_UNIT_TEST(ReplicationConsumerAttributeValidation) {
    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    const TString attribute = "_ydb_replication_consumer";
    for (const bool shared : {false, true}) {
        const TString path = shared ? "/Root/replication_shared" : "/Root/replication_unknown";
        auto request = MakeCreateTopicRequest(path);
        if (shared) {
            request.mutable_consumers(0)->mutable_shared_consumer_type();
        }
        const TString name = shared ? "user" : "missing";
        const TString error = shared ? "cannot be a shared consumer" : "Unknown _ydb_replication_consumer";
        (*request.mutable_attributes())[attribute] = name;
        AssertStatus(DoActorRequest<Ydb::Topic::CreateTopicRequest, Ydb::Topic::CreateTopicResponse>(
            runtime, request, CreateCreateTopicActor, path), Ydb::StatusIds::BAD_REQUEST, error);

        // An empty value is valid on create and leaves all consumers unchanged.
        (*request.mutable_attributes())[attribute] = "";
        AssertStatus(DoActorRequest<Ydb::Topic::CreateTopicRequest, Ydb::Topic::CreateTopicResponse>(
            runtime, request, CreateCreateTopicActor, path), Ydb::StatusIds::SUCCESS);
        Ydb::Topic::AlterTopicRequest alter;
        alter.set_path(path);
        (*alter.mutable_alter_attributes())[attribute] = name;
        AssertStatus(DoActorRequest<Ydb::Topic::AlterTopicRequest, Ydb::Topic::AlterTopicResponse>(
            runtime, alter, CreateAlterTopicActor, path), Ydb::StatusIds::BAD_REQUEST, error);
        UNIT_ASSERT(!DescribeTopic(runtime, path).attributes().contains(attribute));
    }
}

Y_UNIT_TEST(DescribeReplicateOffsets) {
    auto server = CreateSimulatedServer();
    auto& runtime = server->GetRuntime();
    auto channel = grpc::CreateChannel(
        "localhost:" + ToString(server->Server->GrpcPort), grpc::InsecureChannelCredentials());
    auto pqStub = Ydb::PersQueue::V1::PersQueueService::NewStub(channel);

    for (const std::optional<bool> replicateOffsets : {std::optional<bool>{}, {false}, {true}}) {
        const TString path = TStringBuilder() << "/Root/topic_replicate_offsets_"
            << (replicateOffsets ? (*replicateOffsets ? "true" : "false") : "default");
        auto createRequest = MakeCreateTopicRequest(path);
        if (replicateOffsets.has_value()) {
            createRequest.mutable_consumers(0)->set_replicate_offsets(*replicateOffsets);
        }
        createRequest.add_consumers()->set_name("default");
        auto createResult = DoActorRequest<Ydb::Topic::CreateTopicRequest, Ydb::Topic::CreateTopicResponse>(
            runtime, createRequest, CreateCreateTopicActor, path);
        AssertStatus(createResult, Ydb::StatusIds::SUCCESS);

        const auto createdTopic = DescribeTopic(runtime, path);
        for (const auto& consumer : createdTopic.consumers()) {
            UNIT_ASSERT_VALUES_EQUAL(consumer.replicate_offsets(),
                consumer.name() != "user" || replicateOffsets.value_or(true));
        }

        Ydb::Topic::AlterTopicRequest alterRequest;
        alterRequest.set_path(path);
        alterRequest.mutable_set_retention_period()->set_seconds(3600);
        auto alterResult = DoActorRequest<Ydb::Topic::AlterTopicRequest, Ydb::Topic::AlterTopicResponse>(
            runtime, alterRequest, CreateAlterTopicActor, path);
        AssertStatus(alterResult, Ydb::StatusIds::SUCCESS);

        const auto topic = DescribeTopic(runtime, path);
        UNIT_ASSERT_VALUES_EQUAL(topic.consumers_size(), 2);
        for (const auto& consumer : topic.consumers()) {
            UNIT_ASSERT_VALUES_EQUAL(consumer.replicate_offsets(),
                consumer.name() != "user" || replicateOffsets.value_or(true));

            Ydb::Topic::DescribeConsumerRequest request;
            request.set_path(path);
            request.set_consumer(consumer.name());
            auto result = DoActorRequest<Ydb::Topic::DescribeConsumerRequest, Ydb::Topic::DescribeConsumerResponse>(
                runtime, request, CreateDescribeConsumerActor, path);
            AssertStatus(result, Ydb::StatusIds::SUCCESS);
            const auto& describedConsumer = GetResult<Ydb::Topic::DescribeConsumerResult>(result).consumer();
            UNIT_ASSERT_VALUES_EQUAL(describedConsumer.name(), consumer.name());
            UNIT_ASSERT_VALUES_EQUAL(describedConsumer.replicate_offsets(), consumer.replicate_offsets());
        }

        auto future = NThreading::Async([&] {
            grpc::ClientContext context;
            context.AddMetadata("x-ydb-database", "/Root");
            Ydb::PersQueue::V1::DescribeTopicRequest request;
            request.set_path(path);
            Ydb::PersQueue::V1::DescribeTopicResponse response;
            const auto status = pqStub->DescribeTopic(&context, request, &response);
            UNIT_ASSERT_C(status.ok(), status.error_message());
            return response;
        }, *server->Pool);
        const auto response = static_cast<NKikimr::TTestActorRuntime&>(runtime).WaitFuture(std::move(future));
        UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());
        Ydb::PersQueue::V1::DescribeTopicResult pqTopic;
        UNIT_ASSERT(response.operation().result().UnpackTo(&pqTopic));
        UNIT_ASSERT_VALUES_EQUAL(pqTopic.settings().read_rules_size(), 2);
        for (const auto& rule : pqTopic.settings().read_rules()) {
            UNIT_ASSERT_VALUES_EQUAL(rule.replicate_offsets(),
                rule.consumer_name() != "user" || replicateOffsets.value_or(true));
        }
    }
}

Y_UNIT_TEST(AlterCdcAddsReplicationConsumer) {
    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    runtime.GetAppData().FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);
    ExecuteDDL(*setup, "CREATE TABLE cdc_source (id Uint64, PRIMARY KEY (id))");
    ExecuteDDL(*setup, "ALTER TABLE cdc_source ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES')");

    const TString path = "/Root/cdc_source/feed";
    auto add = [&](const TString& name) {
        Ydb::Topic::AlterTopicRequest request;
        request.set_path(path);
        auto* consumer = request.add_add_consumers();
        consumer->set_name(name);
        consumer->set_important(true);
        (*request.mutable_alter_attributes())["_ydb_replication_consumer"] = name;
        return request;
    };
    auto alter = [&](const Ydb::Topic::AlterTopicRequest& request) {
        return DoActorRequest<Ydb::Topic::AlterTopicRequest, Ydb::Topic::AlterTopicResponse>(
            runtime, request, CreateAlterTopicActor, path);
    };

    auto request = add("mirror");
    request.clear_alter_attributes();
    AssertStatus(alter(request), Ydb::StatusIds::SUCCESS);
    const TString mismatch = "Existing CDC consumer does not match the replication consumer";
    AssertStatus(alter(add("mirror")), Ydb::StatusIds::PRECONDITION_FAILED, mismatch);

    // Explicit replacement remains a valid batch; duplicate replay must match the installed consumer.
    request = add("mirror");
    request.add_drop_consumers("mirror");
    AssertStatus(alter(request), Ydb::StatusIds::SUCCESS);
    AssertStatus(alter(add("mirror")), Ydb::StatusIds::ALREADY_EXISTS);

    request.Clear();
    request.set_path(path);
    auto* consumer = request.add_alter_consumers();
    consumer->set_name("mirror");
    consumer->set_set_important(false);
    AssertStatus(alter(request), Ydb::StatusIds::SUCCESS);
    AssertStatus(alter(add("mirror")), Ydb::StatusIds::PRECONDITION_FAILED, mismatch);
    consumer->set_set_important(true);
    AssertStatus(alter(request), Ydb::StatusIds::SUCCESS);
    AssertStatus(alter(add("other")), Ydb::StatusIds::PRECONDITION_FAILED, "CDC stream already has a replication consumer");
    const auto config = DescribeTabletConfig(runtime, path, "/Root", true);
    const auto* mirror = NPQ::GetConsumer(config, "mirror");
    UNIT_ASSERT(mirror && mirror->GetImportant());
    UNIT_ASSERT(mirror->GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION);
    UNIT_ASSERT(!NPQ::GetConsumer(config, "other"));
}

} // Y_UNIT_TEST_SUITE(SchemaOps_TopicAPI)

} // namespace NKikimr::NGRpcProxy::V1::NTopic
