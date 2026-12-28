#include "helpers/grpc_server.h"

#include <ydb/public/api/grpc/draft/ydb_tablet_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_tablet.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::inline Dev::NTablet {
namespace {

    class TTabletService: public Ydb::Tablet::V1::TabletService::Service {
    public:
        Ydb::Tablet::RestartTabletRequest RestartRequest;
        Ydb::Tablet::ExecuteTabletMiniKQLRequest ExecuteRequest;
        Ydb::Tablet::RestartTabletResponse RestartResponse;
        Ydb::Tablet::ExecuteTabletMiniKQLResponse ExecuteResponse;
        grpc::Status RpcStatus;

        grpc::Status RestartTablet(grpc::ServerContext* context, const Ydb::Tablet::RestartTabletRequest* request,
            Ydb::Tablet::RestartTabletResponse* response) override
        {
            RestartRequest = *request;
            *response = RestartResponse;
            const auto& metadata = context->client_metadata();
            if (const auto it = metadata.find("x-test"); it != metadata.end()) {
                context->AddTrailingMetadata("x-echo", TStringType(it->second.data(), it->second.size()));
            }
            return RpcStatus;
        }

        grpc::Status ExecuteTabletMiniKQL(grpc::ServerContext*, const Ydb::Tablet::ExecuteTabletMiniKQLRequest* request,
            Ydb::Tablet::ExecuteTabletMiniKQLResponse* response) override
        {
            ExecuteRequest = *request;
            *response = ExecuteResponse;
            return RpcStatus;
        }
    };

    struct TFixture {
        NTesting::TPortHolder Port = NTesting::GetFreePort();
        TTabletService Service;
        std::string Address = "localhost:" + std::to_string(static_cast<ui16>(Port));
        std::unique_ptr<grpc::Server> Server = StartGrpcServer(Address, Service);
        TDriver Driver{TDriverConfig().SetEndpoint(Address).SetDiscoveryMode(EDiscoveryMode::Off)};
        TTabletClient Client{Driver};
    };

} // namespace

Y_UNIT_TEST_SUITE(TabletClient) {
    Y_UNIT_TEST(RestartWithMetadata) {
        TFixture fixture;
        fixture.Service.RestartResponse.set_status(Ydb::StatusIds::SUCCESS);
        const auto status = fixture.Client.RestartTablet(72057594046678944ULL,
            TRestartTabletSettings().Header({{"x-test", "restart"}})).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Service.RestartRequest.tablet_id(), 72057594046678944ULL);
        UNIT_ASSERT(!status.GetEndpoint().empty());
        const auto& metadata = status.GetResponseMetadata();
        const auto it = metadata.find("x-echo");
        UNIT_ASSERT(it != metadata.end());
        UNIT_ASSERT_VALUES_EQUAL(it->second, "restart");
    }

    Y_UNIT_TEST(ExecuteWithParametersAndResult) {
        TFixture fixture;
        auto& response = fixture.Service.ExecuteResponse;
        response.set_status(Ydb::StatusIds::SUCCESS);
        response.mutable_result()->mutable_type()->set_type_id(Ydb::Type::UINT64);
        response.mutable_result()->mutable_value()->set_uint64_value(42);
        const auto params = TParamsBuilder().AddParam("id").Uint64(42).Build().Build();
        const auto result = fixture.Client.ExecuteTabletMiniKQL(123, "program",
            TExecuteTabletMiniKQLSettings().Parameters(params)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& request = fixture.Service.ExecuteRequest;
        UNIT_ASSERT_VALUES_EQUAL(request.tablet_id(), 123);
        UNIT_ASSERT_VALUES_EQUAL(request.program(), "program");
        UNIT_ASSERT(!request.dry_run());
        const auto& param = request.parameters().at("id");
        UNIT_ASSERT(param.type().type_id() == Ydb::Type::UINT64);
        UNIT_ASSERT_VALUES_EQUAL(param.value().uint64_value(), 42);
        UNIT_ASSERT(result.GetResult());
        UNIT_ASSERT_VALUES_EQUAL(TValueParser(*result.GetResult()).GetUint64(), 42);
    }

    Y_UNIT_TEST(DryRunWithoutResult) {
        TFixture fixture;
        fixture.Service.ExecuteResponse.set_status(Ydb::StatusIds::SUCCESS);
        const auto result = fixture.Client.ExecuteTabletMiniKQL(123, "program",
            TExecuteTabletMiniKQLSettings().DryRun(true)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(!result.GetResult());
        UNIT_ASSERT(fixture.Service.ExecuteRequest.dry_run());
        UNIT_ASSERT(fixture.Service.ExecuteRequest.parameters().empty());
    }

    Y_UNIT_TEST(MissingResponseStatus) {
        TFixture fixture;
        const auto status = fixture.Client.RestartTablet(123).GetValueSync();
        UNIT_ASSERT(status.GetStatus() == EStatus::CLIENT_INTERNAL_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "Missing status");

        fixture.Service.ExecuteResponse.add_issues()->set_message("server diagnostic");
        const auto result = fixture.Client.ExecuteTabletMiniKQL(123, "program").GetValueSync();
        UNIT_ASSERT(result.GetStatus() == EStatus::CLIENT_INTERNAL_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "server diagnostic");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Missing status");
        UNIT_ASSERT(!result.GetResult());
    }

    Y_UNIT_TEST(ServerErrors) {
        TFixture fixture;
        fixture.Service.RestartResponse.set_status(Ydb::StatusIds::NOT_FOUND);
        fixture.Service.RestartResponse.add_issues()->set_message("missing tablet");
        const auto status = fixture.Client.RestartTablet(123).GetValueSync();
        UNIT_ASSERT(status.GetStatus() == EStatus::NOT_FOUND);
        UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "missing tablet");

        fixture.Service.ExecuteResponse.set_status(Ydb::StatusIds::BAD_REQUEST);
        fixture.Service.ExecuteResponse.add_issues()->set_message("syntax error");
        const auto result = fixture.Client.ExecuteTabletMiniKQL(123, "bad program").GetValueSync();
        UNIT_ASSERT(result.GetStatus() == EStatus::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "syntax error");
        UNIT_ASSERT(!result.GetResult());
    }

    Y_UNIT_TEST(TransportErrors) {
        TFixture fixture;
        fixture.Service.RpcStatus = grpc::Status(grpc::StatusCode::UNAVAILABLE, "offline");
        const auto status = fixture.Client.RestartTablet(123).GetValueSync();
        UNIT_ASSERT(status.IsTransportError());
        const auto result = fixture.Client.ExecuteTabletMiniKQL(123, "program").GetValueSync();
        UNIT_ASSERT(result.IsTransportError());
        UNIT_ASSERT(!result.GetResult());
    }
}

} // namespace NYdb::inline Dev::NTablet
