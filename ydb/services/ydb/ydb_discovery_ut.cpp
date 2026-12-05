#include "ydb_common_ut.h"

#include <ydb/core/protos/grpc.grpc.pb.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
#include <ydb/public/lib/base/msgbus_status.h>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <util/datetime/base.h>

#include <array>
#include <chrono>
#include <limits>
#include <set>

namespace NKikimr::NGRpcService {
namespace {

using TDiscovery = Ydb::Discovery::V1::DiscoveryService;

Ydb::Discovery::ListEndpointsResponse ListEndpoints(TDiscovery::Stub& stub, const char* authority) {
    grpc::ClientContext context;
    if (authority) {
        context.set_authority(authority);
    }
    context.AddMetadata("x-ydb-database", "/Root");
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

    Ydb::Discovery::ListEndpointsRequest request;
    request.set_database("/Root");
    Ydb::Discovery::ListEndpointsResponse response;
    const auto status = stub.ListEndpoints(&context, request, &response);
    UNIT_ASSERT_C(status.ok(), status.error_message());
    UNIT_ASSERT_C(response.operation().ready(), response.DebugString());
    return response;
}

std::set<ui32> EndpointNodeIds(const Ydb::Discovery::ListEndpointsResponse& response) {
    UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());
    Ydb::Discovery::ListEndpointsResult result;
    UNIT_ASSERT_C(response.operation().result().UnpackTo(&result), response.DebugString());
    std::set<ui32> ids;
    for (const auto& endpoint : result.endpoints()) {
        UNIT_ASSERT_C(ids.insert(endpoint.node_id()).second, result.DebugString());
    }
    return ids;
}

void WaitForEndpoints(TDiscovery::Stub& stub, const char* authority, const std::set<ui32>& expected) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    for (;;) {
        const auto response = ListEndpoints(stub, authority);
        if (response.operation().status() == Ydb::StatusIds::SUCCESS) {
            if (EndpointNodeIds(response) == expected) {
                return;
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::UNAVAILABLE, response.DebugString());
        }
        UNIT_ASSERT_C(std::chrono::steady_clock::now() < deadline,
            "Discovery did not publish the expected endpoints for " << authority << ": " << response.DebugString());
        Sleep(TDuration::MilliSeconds(50));
    }
}

} // namespace

Y_UNIT_TEST_SUITE(YdbDiscovery) {
    Y_UNIT_TEST_TWIN(BalancerNodeSplit, enabled) {
        constexpr ui32 nodeCount = 4;
        constexpr const char* goodBalancer = "good-balancer.test";
        constexpr const char* otherBalancer = "other-balancer.test";

        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBalancerNodeSplit(enabled);
        config.MutablePQConfig()->AddGoodBalancers(goodBalancer);
        // All requests must go through the same discovery cache.
        config.MutableGRpcConfig()->SetGRpcProxyCount(1);
        NYdb::TKikimrWithGrpcAndRootSchema server(config, {}, {}, false, nullptr, nullptr, 0, nodeCount);

        std::set<ui32> allIds;
        std::set<ui32> evenIds;
        std::set<ui32> oddIds;
        for (ui32 node = 0; node < nodeCount; ++node) {
            if (node != 0) {
                server.GetServer().EnableGRpc(server.GetPortManager().GetPort(), node);
            }
            const ui32 nodeId = server.GetRuntime()->GetNodeId(node);
            allIds.insert(nodeId);
            (nodeId % 2 == 0 ? evenIds : oddIds).insert(nodeId);
        }
        UNIT_ASSERT_VALUES_EQUAL(evenIds.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(oddIds.size(), 2);

        auto channel = grpc::CreateChannel(
            TStringBuilder() << "localhost:" << server.GetPort(), grpc::InsecureChannelCredentials());
        auto stub = TDiscovery::NewStub(channel);
        const auto& expectedGood = enabled ? evenIds : allIds;
        const auto& expectedOther = enabled ? oddIds : allIds;

        WaitForEndpoints(*stub, goodBalancer, expectedGood);
        WaitForEndpoints(*stub, otherBalancer, expectedOther);

        auto check = [&](const char* authority, const std::set<ui32>& expected) {
            const auto response = ListEndpoints(*stub, authority);
            const auto actual = EndpointNodeIds(response);
            UNIT_ASSERT_C(!actual.empty(), response.DebugString());
            UNIT_ASSERT_C(actual == expected, response.DebugString());
        };
        // Alternating clients must not reuse the other group's response.
        check(goodBalancer, expectedGood);
        check(otherBalancer, expectedOther);
        check(goodBalancer, expectedGood);
        check(nullptr, expectedOther);
    }

    Y_UNIT_TEST_TWIN(ChooseProxyBalancerNodeSplit, enabled) {
        constexpr ui32 nodeCount = 4;
        constexpr const char* goodBalancer = "good-balancer.test";
        constexpr const char* otherBalancer = "other-balancer.test";

        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBalancerNodeSplit(enabled);
        config.MutablePQConfig()->AddGoodBalancers(goodBalancer);
        // Test interconnect ports are allocated dynamically and may exceed the production cutoff.
        config.MutablePQConfig()->SetMaxStorageNodePort(std::numeric_limits<ui16>::max());
        NYdb::TKikimrWithGrpcAndRootSchema server(config, {}, {}, false, nullptr, nullptr, 0, nodeCount);

        std::array<ui16, nodeCount> ports;
        ports[0] = server.GetPort();
        std::set<ui32> allIds;
        std::set<ui32> evenIds;
        std::set<ui32> oddIds;
        for (ui32 node = 0; node < nodeCount; ++node) {
            if (node != 0) {
                ports[node] = server.GetPortManager().GetPort();
                server.GetServer().EnableGRpc(ports[node], node);
            }
            const ui32 nodeId = server.GetRuntime()->GetNodeId(node);
            allIds.insert(nodeId);
            (nodeId % 2 == 0 ? evenIds : oddIds).insert(nodeId);
        }
        UNIT_ASSERT_VALUES_EQUAL(evenIds.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(oddIds.size(), 2);

        const auto& expectedGood = enabled ? evenIds : allIds;
        const auto& expectedOther = enabled ? oddIds : allIds;
        for (ui32 node = 0; node < nodeCount; ++node) {
            auto channel = grpc::CreateChannel(
                TStringBuilder() << "localhost:" << ports[node], grpc::InsecureChannelCredentials());
            auto stub = NKikimrClient::TGRpcServer::NewStub(channel);
            const ui32 localNodeId = server.GetRuntime()->GetNodeId(node);
            auto check = [&](const char* authority, const std::set<ui32>& expected, bool preferLocal) {
                grpc::ClientContext context;
                if (authority) {
                    context.set_authority(authority);
                }
                context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(15));
                NKikimrClient::TChooseProxyRequest request;
                request.SetPreferLocalProxy(preferLocal);
                NKikimrClient::TResponse response;
                const auto status = stub->ChooseProxy(&context, request, &response);
                UNIT_ASSERT_C(status.ok(), status.error_message());
                UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NMsgBusProxy::MSTATUS_OK, response.DebugString());
                UNIT_ASSERT_C(!response.GetProxyName().empty(), response.DebugString());
                UNIT_ASSERT_C(response.HasProxyCookie(), response.DebugString());
                UNIT_ASSERT_C(expected.contains(response.GetProxyCookie()), response.DebugString());
                if (preferLocal && expected.contains(localNodeId)) {
                    UNIT_ASSERT_VALUES_EQUAL_C(response.GetProxyCookie(), localNodeId, response.DebugString());
                }
            };
            for (const bool preferLocal : {false, true}) {
                check(goodBalancer, expectedGood, preferLocal);
                check(otherBalancer, expectedOther, preferLocal);
                check(goodBalancer, expectedGood, preferLocal);
                check(nullptr, expectedOther, preferLocal);
            }
        }
    }
}

} // namespace NKikimr::NGRpcService
