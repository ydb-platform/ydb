#include <ydb/core/http_proxy/discovery_actor.h>
#include <ydb/core/http_proxy/events.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/builder.h>

namespace NKikimr::NHttpProxy {
namespace {

class TMockDiscoveryService : public Ydb::Discovery::V1::DiscoveryService::Service {
public:
    grpc::Status ListEndpoints(
        grpc::ServerContext*,
        const Ydb::Discovery::ListEndpointsRequest* request,
        Ydb::Discovery::ListEndpointsResponse* response) override
    {
        // Echo the database so the test can inspect what the proxy forwarded.
        Ydb::Discovery::ListEndpointsResult result;
        result.set_self_location(request->database());

        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        operation->set_status(Ydb::StatusIds::SUCCESS);
        operation->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TDiscoveryProxyTest) {
    Y_UNIT_TEST(ForwardsEachDatabaseOnSharedEndpoint) {
        TMockDiscoveryService backend;
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&backend);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);
        UNIT_ASSERT_GT(port, 0);

        NActors::TTestActorRuntimeBase runtime(1, /* useRealThreads */ true);
        runtime.Initialize();
        const auto proxy = runtime.Register(CreateDiscoveryProxyActor(
            NYdb::CreateInsecureCredentialsProviderFactory()->CreateProvider(),
            NKikimrConfig::TServerlessProxyConfig{}));
        const auto edge = runtime.AllocateEdgeActor();
        const TString endpoint = TStringBuilder() << "127.0.0.1:" << port;

        const auto forwardedDatabase = [&](const TString& database) {
            runtime.Send(proxy, edge, new TEvServerlessProxy::TEvListEndpointsRequest(endpoint, database));
            const auto response = runtime.GrabEdgeEventRethrow<TEvServerlessProxy::TEvListEndpointsResponse>(
                edge, TDuration::Seconds(10));
            UNIT_ASSERT_C(response, "No discovery response for " << database);
            UNIT_ASSERT_C(response->Get()->Record, "No discovery result for " << database);

            const auto& operation = response->Get()->Record->operation();
            UNIT_ASSERT_VALUES_EQUAL(operation.status(), Ydb::StatusIds::SUCCESS);
            Ydb::Discovery::ListEndpointsResult result;
            UNIT_ASSERT(operation.result().UnpackTo(&result));
            return TString(result.self_location());
        };

        UNIT_ASSERT_VALUES_EQUAL(forwardedDatabase("/Root/first"), "/Root/first");
        UNIT_ASSERT_VALUES_EQUAL(forwardedDatabase("/Root/second"), "/Root/second");
    }
}

} // namespace NKikimr::NHttpProxy
