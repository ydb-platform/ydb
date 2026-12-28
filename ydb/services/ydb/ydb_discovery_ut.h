#pragma once

#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/datetime/base.h>

#include <grpcpp/client_context.h>

#include <chrono>

namespace NYdb {

// EnableGRpc starts the listener before the proxy and endpoint publication are ready.
inline Ydb::Discovery::ListEndpointsResult WaitForTenantDiscovery(
        Ydb::Discovery::V1::DiscoveryService::Stub& stub, const TString& database)
{
    using TClock = std::chrono::system_clock;
    const auto deadline = TClock::now() + std::chrono::seconds(30);
    Ydb::Discovery::ListEndpointsRequest request;
    request.set_database(database);

    for (;;) {
        grpc::ClientContext context;
        context.set_deadline(deadline);
        context.AddMetadata("x-ydb-database", database);
        context.AddMetadata("x-ydb-auth-ticket", "root@builtin");

        Ydb::Discovery::ListEndpointsResponse response;
        const auto status = stub.ListEndpoints(&context, request, &response);
        UNIT_ASSERT_C(status.ok(), database << ": " << status.error_message());

        const auto& operation = response.operation();
        if (operation.status() == Ydb::StatusIds::SUCCESS) {
            Ydb::Discovery::ListEndpointsResult result;
            UNIT_ASSERT_C(operation.result().UnpackTo(&result), response.DebugString());
            if (!result.endpoints().empty()) {
                return result;
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), Ydb::StatusIds::UNAVAILABLE, response.DebugString());
        }
        UNIT_ASSERT_C(TClock::now() < deadline, database << ": " << response.DebugString());
        Sleep(TDuration::MilliSeconds(50));
    }
}

} // namespace NYdb
