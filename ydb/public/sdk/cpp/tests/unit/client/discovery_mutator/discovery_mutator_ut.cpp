#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/extensions/discovery_mutator/discovery_mutator.h>

#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/extension_common/extension.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/system/event.h>

using namespace NYdb;
using namespace NDiscoveryMutator;

Y_UNIT_TEST_SUITE(DiscoveryMutator) {
    Y_UNIT_TEST(Simple) {

        std::unordered_set<std::string_view> dbs;
        std::string discoveryEndpont = "localhost:100";

        auto mutator = [&](Ydb::Discovery::ListEndpointsResult* proto, TStatus status, const IDiscoveryMutatorApi::TAuxInfo& aux) {
            UNIT_ASSERT_VALUES_EQUAL(discoveryEndpont, status.GetEndpoint());
            UNIT_ASSERT_VALUES_EQUAL(discoveryEndpont, aux.DiscoveryEndpoint);
            dbs.insert(aux.Database);
            Y_UNUSED(proto);
            return status;
        };
        auto driver = TDriver(
            TDriverConfig()
                .SetDatabase("db1")
                .SetEndpoint(discoveryEndpont));

        driver.AddExtension<TDiscoveryMutator>(TDiscoveryMutator::TParams(std::move(mutator)));

        auto clientSettings = NTable::TClientSettings();
        clientSettings.Database("db2");

        // By default this is sync operation
        auto client = NTable::TTableClient(driver, clientSettings);
        UNIT_ASSERT(dbs.find("db2") != dbs.end());
    }

    Y_UNIT_TEST(LateMutatorRunsWhileTopologyIsUnchanged) {
        class TDiscoveryService : public Ydb::Discovery::V1::DiscoveryService::Service {
        public:
            grpc::Status ListEndpoints(
                grpc::ServerContext*,
                const Ydb::Discovery::ListEndpointsRequest* request,
                Ydb::Discovery::ListEndpointsResponse* response) override
            {
                if (!request->snapshot_hash().empty()) {
                    PollStarted.Signal();
                    ReleasePolls.WaitI();
                    return grpc::Status(grpc::StatusCode::CANCELLED, "test finished");
                }

                Ydb::Discovery::ListEndpointsResult result;
                result.set_snapshot_hash("unchanged");
                auto* endpoint = result.add_endpoints();
                endpoint->set_address("127.0.0.1");
                endpoint->set_port(Port);
                auto* operation = response->mutable_operation();
                operation->set_ready(true);
                operation->set_status(Ydb::StatusIds::SUCCESS);
                operation->mutable_result()->PackFrom(result);
                return grpc::Status::OK;
            }

            ui16 Port = 0;
            TManualEvent PollStarted;
            TManualEvent ReleasePolls;
        };

        TPortManager ports;
        TDiscoveryService service;
        service.Port = ports.GetPort();
        const std::string address = TStringBuilder() << "127.0.0.1:" << service.Port;
        grpc::ServerBuilder builder;
        builder.AddListeningPort(TStringType{address}, grpc::InsecureServerCredentials());
        builder.RegisterService(&service);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);

        TManualEvent mutated;
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Sync)
            .SetDiscoveryLongPolling(true, TDuration::Minutes(5))
            .SetBalancingPolicy(TBalancingPolicy::UseAllNodes()));
        Y_DEFER { service.ReleasePolls.Signal(); };
        UNIT_ASSERT(service.PollStarted.WaitT(TDuration::Seconds(10)));

        driver.AddExtension<TDiscoveryMutator>(TDiscoveryMutator::TParams(
            [&](Ydb::Discovery::ListEndpointsResult* result, TStatus status, const auto&) {
                if (status.IsSuccess() && result->endpoints_size() == 1) {
                    mutated.Signal();
                }
                return status;
            }));

        // One normal refresh interval plus time for the five-second discovery check and RPC.
        UNIT_ASSERT(mutated.WaitT(TDuration::Seconds(75)));
    }
}
