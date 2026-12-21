#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/public/api/protos/ydb_scheme.pb.h>

#include <yql/essentials/public/issue/protos/issue_id.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NGRpcService {

Y_UNIT_TEST_SUITE(LocalGrpcRequestContext) {
    using TRequest = Ydb::Scheme::MakeDirectoryRequest;
    using TResponse = Ydb::Scheme::MakeDirectoryResponse;
    using TRpc = TGrpcRequestOperationCall<TRequest, TResponse>;
    using TContext = NRpcService::TLocalRpcCtx<TRpc, std::function<void(const TResponse&)>>;
    class TGrpcContext : public NLocalGrpc::TContext<TRequest, TResponse> {
    public:
        using NLocalGrpc::TContext<TRequest, TResponse>::TContext;

        TString GetRpcMethodName() const override {
            return "Ydb.Scheme.V1.SchemeService/MakeDirectory";
        }
    };

    static_assert(NYdbGrpc::TGrpcErrorDetails::OverloadedIssueCode == NYql::TIssuesIds::KIKIMR_OVERLOADED);

    Y_UNIT_TEST(RpcErrorPreservesLocalStatusAndIssues) {
        TResponse response;
        auto reply = [&](const TResponse& value) { response = value; };
        auto local = std::make_shared<TContext>(TRequest{}, reply, TContext::TSettings{});
        auto grpcContext = MakeIntrusive<TGrpcContext>(TRequest{}, local, reply);
        TRpc wrapped(grpcContext.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});

        auto check = [&](IRequestCtx& request, Ydb::StatusIds::StatusCode expected, ui32 issueCode, const TString& message) {
            response.Clear();
            request.ReplyWithRpcError(grpc::StatusCode::RESOURCE_EXHAUSTED, "shutting down", {
                .IssueCode = NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                .MinimalRetryDelay = TDuration::Seconds(1),
            });
            const auto& operation = response.operation();
            UNIT_ASSERT(operation.status() == expected);
            UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
            UNIT_ASSERT(operation.issues(0).issue_code() == issueCode);
            UNIT_ASSERT(operation.issues(0).severity() == NYql::TSeverityIds::S_ERROR);
            UNIT_ASSERT_VALUES_EQUAL(operation.issues(0).message(), message);
        };
        check(*local, Ydb::StatusIds::OVERLOADED, 0, "shutting down");
        check(wrapped, Ydb::StatusIds::GENERIC_ERROR, grpc::StatusCode::RESOURCE_EXHAUSTED, "grpc code: 8, msg: shutting down ()");
    }

    Y_UNIT_TEST(RetryDelayDoesNotBecomeALocalIssue) {
        TResponse response;
        TContext local(TRequest{}, [&](const TResponse& value) { response = value; }, TContext::TSettings{});
        local.ReplyWithRpcError(grpc::StatusCode::UNAVAILABLE, "try later", {
            .MinimalRetryDelay = TDuration::MilliSeconds(250),
        });
        UNIT_ASSERT(response.operation().status() == Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues(0).message(), "try later");
    }

    Y_UNIT_TEST(AcceptsEmptyRpcStatusArguments) {
        TResponse response;
        TContext local(TRequest{}, [&](const TResponse& value) { response = value; }, TContext::TSettings{});
        IRequestCtx& request = local;
        request.ReplyWithRpcStatus(grpc::StatusCode::CANCELLED, {}, {});
        UNIT_ASSERT(response.operation().status() == Ydb::StatusIds::CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues_size(), 0);
    }

    Y_UNIT_TEST(PreservesTextDetails) {
        TResponse response;
        TContext local(TRequest{}, [&](const TResponse& value) { response = value; }, TContext::TSettings{});
        local.ReplyWithRpcStatus(grpc::StatusCode::UNAVAILABLE, "try later", "details");
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues(1).message(), "gRPC Details: details");
    }

    Y_UNIT_TEST(LegacyRpcStatusTreatsSerializedDetailsAsText) {
        const NYdbGrpc::TGrpcErrorDetails hint{.MinimalRetryDelay = TDuration::Seconds(1)};
        const TString details = NYdbGrpc::MakeGrpcStatus(grpc::StatusCode::UNAVAILABLE, "try later", hint).error_details();
        TResponse response;
        auto reply = [&](const TResponse& value) { response = value; };
        auto local = std::make_shared<TContext>(TRequest{}, reply, TContext::TSettings{});
        local->ReplyWithRpcStatus(grpc::StatusCode::UNAVAILABLE, "try later", details);
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues(0).message(), "try later");
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues(1).message(), "gRPC Details: " + details);

        auto grpcContext = MakeIntrusive<TGrpcContext>(TRequest{}, local, reply);
        TRpc wrapped(grpcContext.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
        wrapped.ReplyWithRpcStatus(grpc::StatusCode::UNAVAILABLE, "try later", details);
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues_size(), 1);
        UNIT_ASSERT(response.operation().issues(0).issue_code() == grpc::StatusCode::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(response.operation().issues(0).message(), "grpc code: 14, msg: try later (" + details + ")");
    }

    Y_UNIT_TEST(PreservesOriginalPeerAcrossWrappers) {
        for (const TString& peer : {TString("ipv4:192.0.2.1:2135"), TString("ipv6:[2001:db8::1]:2135"),
                TString("2001:db8::2"), TString()}) {
            auto original = std::make_shared<TContext>(TRequest{}, [](const TResponse&) {}, TContext::TSettings{
                .PeerName = peer,
            });
            auto firstContext = MakeIntrusive<TGrpcContext>(TRequest{}, original, [](const TResponse&) {});
            auto firstRequest = std::make_shared<TRpc>(firstContext.Get(),
                [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
            auto secondContext = MakeIntrusive<TGrpcContext>(TRequest{}, firstRequest, [](const TResponse&) {});
            TRpc secondRequest(secondContext.Get(), [](std::unique_ptr<IRequestOpCtx>, const IFacilityProvider&) {});
            UNIT_ASSERT_VALUES_EQUAL_C(secondRequest.GetPeerName(), peer, peer);
        }
    }
}

} // namespace NKikimr::NGRpcService
