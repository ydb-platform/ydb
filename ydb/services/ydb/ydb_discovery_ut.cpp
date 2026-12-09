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
#include <map>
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

NKikimrClient::TResponse ChooseProxy(NKikimrClient::TGRpcServer::Stub& stub, const char* authority, bool preferLocal) {
    grpc::ClientContext context;
    if (authority) {
        context.set_authority(authority);
    }
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(15));
    NKikimrClient::TChooseProxyRequest request;
    request.SetPreferLocalProxy(preferLocal);
    NKikimrClient::TResponse response;
    const auto status = stub.ChooseProxy(&context, request, &response);
    UNIT_ASSERT_C(status.ok(), status.error_message());
    UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NMsgBusProxy::MSTATUS_OK, response.DebugString());
    UNIT_ASSERT_C(!response.GetProxyName().empty(), response.DebugString());
    UNIT_ASSERT_C(response.HasProxyCookie(), response.DebugString());
    return response;
}

} // namespace

Y_UNIT_TEST_SUITE(YdbDiscovery) {
    Y_UNIT_TEST_TWIN(BalancerHostnamePrefix, enabled) {
        constexpr ui32 nodeCount = 4;
        constexpr const char* goodBalancer = "good-balancer.test";
        constexpr const char* otherBalancer = "other-balancer.test";
        constexpr const char* temporaryBalancer = "temporary-balancer.test:2135";
        constexpr const char* overlappingBalancer = "overlapping-balancer.test:2135";

        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBalancerNodeSplit(enabled);
        config.MutablePQConfig()->AddGoodBalancers(goodBalancer);
        config.MutablePQConfig()->AddTemporaryBalancers(temporaryBalancer);
        config.MutablePQConfig()->AddGoodBalancers(overlappingBalancer);
        config.MutablePQConfig()->AddTemporaryBalancers(overlappingBalancer);
        // All requests must go through the same discovery cache.
        config.MutableGRpcConfig()->SetGRpcProxyCount(1);
        NYdb::TKikimrWithGrpcAndRootSchema server(config, {}, {}, false, nullptr, nullptr, 0, nodeCount);

        std::set<ui32> allIds;
        for (ui32 node = 0; node < nodeCount; ++node) {
            if (node != 0) {
                server.GetServer().EnableGRpc(server.GetPortManager().GetPort(), node);
            }
            const ui32 nodeId = server.GetRuntime()->GetNodeId(node);
            allIds.insert(nodeId);
        }

        auto channel = grpc::CreateChannel(
            TStringBuilder() << "localhost:" << server.GetPort(), grpc::InsecureChannelCredentials());
        auto stub = TDiscovery::NewStub(channel);
        WaitForEndpoints(*stub, goodBalancer, allIds);
        WaitForEndpoints(*stub, otherBalancer, allIds);
        WaitForEndpoints(*stub, temporaryBalancer, allIds);

        Ydb::Discovery::ListEndpointsResult baseline;
        UNIT_ASSERT(ListEndpoints(*stub, goodBalancer).operation().result().UnpackTo(&baseline));
        std::map<ui32, Ydb::Discovery::EndpointInfo> originalEndpoints;
        for (const auto& endpoint : baseline.endpoints()) {
            originalEndpoints.emplace(endpoint.node_id(), endpoint);
        }
        auto check = [&](const char* authority, const char* prefix) {
            const auto response = ListEndpoints(*stub, authority);
            // Every partition host must stay discoverable, including nodes of both parities.
            UNIT_ASSERT_C(EndpointNodeIds(response) == allIds, response.DebugString());
            Ydb::Discovery::ListEndpointsResult result;
            UNIT_ASSERT(response.operation().result().UnpackTo(&result));
            for (const auto& endpoint : result.endpoints()) {
                const auto& original = originalEndpoints.at(endpoint.node_id());
                const TString expectedAddress = TStringBuilder() << prefix << original.address();
                UNIT_ASSERT_VALUES_EQUAL(endpoint.address(), expectedAddress);
                UNIT_ASSERT_VALUES_EQUAL(endpoint.port(), original.port());
                UNIT_ASSERT_VALUES_EQUAL(endpoint.ssl(), original.ssl());
                UNIT_ASSERT_VALUES_EQUAL(endpoint.ssl_target_name_override(), original.ssl_target_name_override());
            }
        };
        // Alternating clients must not reuse the other group's response or accumulate prefixes.
        const char* newPrefix = enabled ? "new-" : "";
        const char* temporaryPrefix = enabled ? "temp-" : "";
        check(goodBalancer, "");
        check(otherBalancer, newPrefix);
        check(temporaryBalancer, temporaryPrefix);
        check(goodBalancer, "");
        check(overlappingBalancer, temporaryPrefix);
        check(otherBalancer, newPrefix);
        check(temporaryBalancer, temporaryPrefix);
        check(nullptr, newPrefix);
    }

    Y_UNIT_TEST_TWIN(ChooseProxyBalancerHostnamePrefix, enabled) {
        constexpr ui32 nodeCount = 4;
        constexpr const char* goodBalancer = "good-balancer.test";
        constexpr const char* otherBalancer = "other-balancer.test";
        constexpr const char* temporaryBalancer = "temporary-balancer.test:2135";
        constexpr const char* overlappingBalancer = "overlapping-balancer.test:2135";

        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableBalancerNodeSplit(enabled);
        config.MutablePQConfig()->AddGoodBalancers(goodBalancer);
        config.MutablePQConfig()->AddTemporaryBalancers(temporaryBalancer);
        config.MutablePQConfig()->AddGoodBalancers(overlappingBalancer);
        config.MutablePQConfig()->AddTemporaryBalancers(overlappingBalancer);
        // Test interconnect ports are allocated dynamically and may exceed the production cutoff.
        config.MutablePQConfig()->SetMaxStorageNodePort(std::numeric_limits<ui16>::max());
        NYdb::TKikimrWithGrpcAndRootSchema server(config, {}, {}, false, nullptr, nullptr, 0, nodeCount);

        std::array<ui16, nodeCount> ports;
        ports[0] = server.GetPort();
        std::set<ui32> allIds;
        for (ui32 node = 0; node < nodeCount; ++node) {
            if (node != 0) {
                ports[node] = server.GetPortManager().GetPort();
                server.GetServer().EnableGRpc(ports[node], node);
            }
            const ui32 nodeId = server.GetRuntime()->GetNodeId(node);
            allIds.insert(nodeId);
        }

        std::map<ui32, TString> originalNames;
        for (ui32 node = 0; node < nodeCount; ++node) {
            auto channel = grpc::CreateChannel(
                TStringBuilder() << "localhost:" << ports[node], grpc::InsecureChannelCredentials());
            auto stub = NKikimrClient::TGRpcServer::NewStub(channel);
            const auto response = ChooseProxy(*stub, goodBalancer, true);
            const ui32 localNodeId = server.GetRuntime()->GetNodeId(node);
            UNIT_ASSERT_VALUES_EQUAL(response.GetProxyCookie(), localNodeId);
            originalNames.emplace(localNodeId, response.GetProxyName());
        }
        for (ui32 node = 0; node < nodeCount; ++node) {
            auto channel = grpc::CreateChannel(
                TStringBuilder() << "localhost:" << ports[node], grpc::InsecureChannelCredentials());
            auto stub = NKikimrClient::TGRpcServer::NewStub(channel);
            const ui32 localNodeId = server.GetRuntime()->GetNodeId(node);
            auto check = [&](const char* authority, const char* prefix, bool preferLocal) {
                const auto response = ChooseProxy(*stub, authority, preferLocal);
                UNIT_ASSERT_C(allIds.contains(response.GetProxyCookie()), response.DebugString());
                if (preferLocal) {
                    UNIT_ASSERT_VALUES_EQUAL_C(response.GetProxyCookie(), localNodeId, response.DebugString());
                }
                const auto& original = originalNames.at(response.GetProxyCookie());
                const TString expectedName = TStringBuilder() << prefix << original;
                UNIT_ASSERT_VALUES_EQUAL_C(response.GetProxyName(), expectedName, response.DebugString());
            };
            const char* newPrefix = enabled ? "new-" : "";
            const char* temporaryPrefix = enabled ? "temp-" : "";
            for (const bool preferLocal : {false, true}) {
                check(goodBalancer, "", preferLocal);
                check(otherBalancer, newPrefix, preferLocal);
                check(temporaryBalancer, temporaryPrefix, preferLocal);
                check(goodBalancer, "", preferLocal);
                check(overlappingBalancer, temporaryPrefix, preferLocal);
                check(nullptr, newPrefix, preferLocal);
            }
        }
    }
}

} // namespace NKikimr::NGRpcService
