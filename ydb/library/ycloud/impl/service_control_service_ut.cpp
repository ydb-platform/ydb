#include <ydb/library/actors/core/event.h>
#include <ydb/library/actors/core/event_local.h>
#include <ydb/library/actors/core/scheduler_basic.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/library/testlib/service_mocks/service_control_service_mock.h>
#include <ydb/library/testlib/service_mocks/operation_service_mock.h>
#include <ydb/library/grpc/actor_client/grpc_service_client.h>
#include <ydb/library/grpc/server/grpc_server.h>
#include <library/cpp/logger/record.h>
#include <library/cpp/logger/stream.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/system/event.h>
#include "operation_service.h"
#include "service_control_service.h"

Y_UNIT_TEST_SUITE(TServiceControlServiceTest) {
    using namespace NKikimr;
    using namespace Tests;

    struct TFixture {
        TPortManager PortManager;
        THolder<TServer> Server;
        TTestActorRuntime* Runtime = nullptr;
        TActorId Sender;

        explicit TFixture(TAutoPtr<TLogBackend> backend = {}) {
            ui16 kikimrPort = PortManager.GetPort(2134);
            NKikimrProto::TAuthConfig authConfig;
            auto settings = TServerSettings(kikimrPort, authConfig);
            settings.SetDomainName("Root");
            if (backend) {
                settings.SetLogBackend(backend);
            }
            Server = MakeHolder<TServer>(settings);
            Runtime = Server->GetRuntime();
            Sender = Runtime->AllocateEdgeActor();
        }
    };

    Y_UNIT_TEST(ProviderErrorsStayOutOfTransportLogs) {
        struct TCapture : public TStreamLogBackend {
            TCapture(TStringStream& stream, TManualEvent& drained)
                : TStreamLogBackend(&stream), Drained(drained)
            {}
            void WriteData(const TLogRecord& record) override {
                TStreamLogBackend::WriteData(record);
                if (TStringBuf(record.Data, record.Len).Contains("iam-log-barrier")) {
                    Drained.Signal();
                }
            }
            TManualEvent& Drained;
        };

        TStringStream logs;
        TManualEvent drained;
        {
            TFixture f(new TCapture(logs, drained));
            f.Runtime->SetLogPriority(NKikimrServices::GRPC_CLIENT, NActors::NLog::PRI_DEBUG);
            TServiceControlServiceMock mutations;
            mutations.FailCount = 2;
            mutations.FailStatus = grpc::StatusCode::PERMISSION_DENIED;
            TOperationServiceMock reads;
            reads.OperationError = "private-operation-error";
            grpc::ServerBuilder builder;
            int port = 0;
            builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
            builder.RegisterService(&mutations);
            builder.RegisterService(&reads);
            auto server = builder.BuildAndStart();
            UNIT_ASSERT(server);
            const TString endpoint = "127.0.0.1:" + ToString(port);
            const auto control = f.Runtime->Register(NCloud::CreateServiceControlService(NCloud::TServiceControlServiceSettings(endpoint, "test")));
            const auto operations = f.Runtime->Register(NCloud::CreateOperationService(NCloud::TOperationServiceSettings(endpoint, "test")));
            using TControl = NCloud::TEvServiceControlService;
            using TRead = NCloud::TEvOperationService;
            auto call = [&]<class TRequest, class TReply>(TActorId client, TString id) {
                auto request = MakeHolder<TRequest>();
                request->RequestId = std::move(id);
                f.Runtime->Send(IEventHandle::Create(client, f.Sender, request.Release()));
                return f.Runtime->GrabEdgeEvent<TReply>(f.Sender);
            };
            auto setup = call.template operator()<TControl::TEvSetupDelegationRequest, TControl::TEvSetupDelegationResponse>(control, "setup-log");
            auto revoke = call.template operator()<TControl::TEvRevokeDelegationRequest, TControl::TEvRevokeDelegationResponse>(control, "revoke-log");
            auto get = call.template operator()<TRead::TEvGetOperationRequest, TRead::TEvGetOperationResponse>(operations, "get-log");
            UNIT_ASSERT_VALUES_EQUAL(setup->Get()->Status.Msg, "injected failure");
            UNIT_ASSERT_VALUES_EQUAL(revoke->Get()->Status.Msg, "injected failure");
            UNIT_ASSERT_VALUES_EQUAL(get->Get()->Response.error().message(), "private-operation-error");
            LOG_DEBUG_S(*f.Runtime->GetActorSystem(0), NKikimrServices::GRPC_CLIENT, "iam-log-barrier");
            UNIT_ASSERT(drained.WaitT(TDuration::Seconds(10)));
        }
        UNIT_ASSERT(!logs.Str().Contains("injected failure"));
        UNIT_ASSERT(!logs.Str().Contains("private-operation-error"));
        UNIT_ASSERT_STRING_CONTAINS(logs.Str(), "{setup-log} Status 7");
        UNIT_ASSERT_STRING_CONTAINS(logs.Str(), "{revoke-log} Status 7");
        UNIT_ASSERT_STRING_CONTAINS(logs.Str(), "{get-log} Status 0");
    }

    Y_UNIT_TEST(RetryPolicyDoesNotReplaySetupOrRevoke) {
        using namespace yandex::cloud::priv::iam::v1;
        using TOperation = ydb::yc::priv::operation::Operation;
        class TUnavailableOperationService : public TOperationServiceMock {
            grpc::Status Get(grpc::ServerContext*, const GetOperationRequest*, TOperation*) override {
                ++GetCalls;
                return {grpc::StatusCode::UNAVAILABLE, "temporary read failure"};
            }
        } reads;
        TServiceControlServiceMock mutations;
        mutations.FailCount = 10;
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&reads);
        builder.RegisterService(&mutations);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);
        const TString endpoint = "127.0.0.1:" + ToString(port);
        // Install the same effective method policy that a resolver can supply.
        auto channel = []<class TService>(const NGrpcActorClient::TGrpcClientSettings& settings) {
            auto config = NGrpcActorClient::TGrpcServiceClient<TService>::InitGrpcConfig(settings);
            config.StringChannelParams[GRPC_ARG_SERVICE_CONFIG] = R"({"methodConfig":[{
                "name":[{}], "timeout":"10s", "retryPolicy":{"maxAttempts":2,
                "initialBackoff":"0.01s","maxBackoff":"0.01s","backoffMultiplier":1,
                "retryableStatusCodes":["UNAVAILABLE"]}}]})";
            return TService::NewStub(NYdbGrpc::CreateChannelInterface(config));
        };
        auto read = channel.operator()<OperationService>(NCloud::TOperationServiceSettings(endpoint, "ydb-test"));
        TOperation response;
        grpc::ClientContext readContext;
        UNIT_ASSERT_VALUES_EQUAL(read->Get(&readContext, {}, &response).error_code(), grpc::StatusCode::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(reads.GetCalls.load(), 2u);

        auto mutation = channel.operator()<ServiceControlService>(NCloud::TServiceControlServiceSettings(endpoint, "ydb-test"));
        grpc::ClientContext setupContext;
        UNIT_ASSERT_VALUES_EQUAL(mutation->SetupDelegation(&setupContext, {}, &response).error_code(), grpc::StatusCode::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(mutations.SetupCalls(), 1u);
        grpc::ClientContext revokeContext;
        UNIT_ASSERT_VALUES_EQUAL(mutation->RevokeDelegation(&revokeContext, {}, &response).error_code(), grpc::StatusCode::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(mutations.RevokeCalls(), 1u);
    }

    Y_UNIT_TEST(ExpiredSetupIsRejectedWhenSchedulerTimeLags) {
        TTestActorRuntime runtime(1, true);
        runtime.SetupNodeSubSystems = [](ui32, NActors::TActorSystemSetup* setup) {
            // Publish the scheduler clock once, leaving executor threads free to dispatch requests.
            setup->Scheduler.Reset(new NActors::TMockSchedulerThread());
        };
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto sender = runtime.AllocateEdgeActor();

        TServiceControlServiceMock mock;
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&mock);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);

        const auto service = runtime.Register(NCloud::CreateServiceControlService(
            NCloud::TServiceControlServiceSettings("127.0.0.1:" + ToString(port), "ydb-test")));
        using TEvents = NCloud::TEvServiceControlService;
        auto request = THolder<TEvents::TEvSetupDelegationRequest>(NActors::NewEvent<TEvents::TEvSetupDelegationRequest>());
        request->Deadline = TMonotonic::Now();
        UNIT_ASSERT_LT(runtime.GetActorSystem(0)->Monotonic(), request->Deadline);
        runtime.Send(IEventHandle::Create(service, sender, request.Release()));

        auto result = runtime.GrabEdgeEvent<TEvents::TEvSetupDelegationResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status.GRpcStatusCode, grpc::StatusCode::DEADLINE_EXCEEDED);
        UNIT_ASSERT_STRING_CONTAINS(result->Get()->Status.Msg, "before gRPC dispatch");
        UNIT_ASSERT_VALUES_EQUAL(mock.SetupCalls(), 0u);
    }

    Y_UNIT_TEST(SetupAndRevokeDelegation) {
        TFixture f;
        TAutoPtr<IEventHandle> handle;

        ui16 servicePort = f.PortManager.GetPort(8443);
        IActor* serviceControl = NCloud::CreateServiceControlService(NCloud::TServiceControlServiceSettings("localhost:" + ToString(servicePort), "ydb-test"));
        const TActorId serviceControlId = f.Runtime->Register(serviceControl);

        TServiceControlServiceMock mock;
        mock.ExpectedAuthorization = "Bearer ssa-token";
        grpc::ServerBuilder builder;
        builder.AddListeningPort("[::]:" + ToString(servicePort), grpc::InsecureServerCredentials()).RegisterService(&mock);
        std::unique_ptr<grpc::Server> server(builder.BuildAndStart());

        using TEvents = NCloud::TEvServiceControlService;
        const auto expired = f.Runtime->GetActorSystem(0)->Monotonic();
        auto checkExpired = [&]<class TRequest, class TResponse>() {
            auto request = MakeHolder<TRequest>();
            request->Deadline = expired;
            f.Runtime->Send(IEventHandle::Create(serviceControlId, f.Sender, request.Release()));
            auto result = f.Runtime->GrabEdgeEvent<TResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Status.GRpcStatusCode, grpc::StatusCode::DEADLINE_EXCEEDED);
        };
        checkExpired.operator()<TEvents::TEvSetupDelegationRequest, TEvents::TEvSetupDelegationResponse>();
        checkExpired.operator()<TEvents::TEvRevokeDelegationRequest, TEvents::TEvRevokeDelegationResponse>();
        UNIT_ASSERT_VALUES_EQUAL(mock.SetupCalls(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(mock.RevokeCalls(), 0u);

        {
            auto request = THolder<NCloud::TEvServiceControlService::TEvSetupDelegationRequest>(NActors::NewEvent<NCloud::TEvServiceControlService::TEvSetupDelegationRequest>());
            request->Token = "ssa-token";
            request->Request.set_service_id("ydb");
            request->Request.set_microservice_id("data-plane");
            request->Request.mutable_resource()->set_id("cloud-1");
            request->Request.mutable_resource()->set_type("resource-manager.cloud");
            request->Request.set_target_service_account_id("sa-1");
            request->Request.mutable_referrer()->set_id("ref-1");
            request->Request.mutable_referrer()->set_type("ydb.secret");
            request->Request.set_on_behalf_of_subject_id("user-1");
            f.Runtime->Send(IEventHandle::Create(serviceControlId, f.Sender, request.Release()));
            auto result = f.Runtime->GrabEdgeEvent<NCloud::TEvServiceControlService::TEvSetupDelegationResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT_C(result->Status.Ok(), result->Status.Msg);
            UNIT_ASSERT(result->Response.done());
            UNIT_ASSERT_VALUES_EQUAL(result->Response.id(), "op-1");

            const auto call = mock.LastCall();
            UNIT_ASSERT_VALUES_EQUAL(call.Method, "SetupDelegation");
            UNIT_ASSERT_VALUES_EQUAL(call.Setup.on_behalf_of_subject_id(), "user-1");
            UNIT_ASSERT_VALUES_EQUAL(call.Setup.target_service_account_id(), "sa-1");
            UNIT_ASSERT_VALUES_EQUAL(call.Setup.referrer().id(), "ref-1");
        }

        {
            // authorization header is checked by the mock
            auto request = THolder<NCloud::TEvServiceControlService::TEvRevokeDelegationRequest>(NActors::NewEvent<NCloud::TEvServiceControlService::TEvRevokeDelegationRequest>());
            request->Token = "wrong-token";
            request->Deadline = TMonotonic::Now() + TDuration::Minutes(1);
            request->Request.set_service_id("ydb");
            f.Runtime->Send(IEventHandle::Create(serviceControlId, f.Sender, request.Release()));
            auto result = f.Runtime->GrabEdgeEvent<NCloud::TEvServiceControlService::TEvRevokeDelegationResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT(!result->Status.Ok());
            UNIT_ASSERT_VALUES_EQUAL(result->Status.GRpcStatusCode, grpc::StatusCode::UNAUTHENTICATED);
        }

        {
            mock.NotDoneCount = 1;
            auto request = THolder<NCloud::TEvServiceControlService::TEvRevokeDelegationRequest>(NActors::NewEvent<NCloud::TEvServiceControlService::TEvRevokeDelegationRequest>());
            request->Token = "ssa-token";
            request->Request.set_service_id("ydb");
            request->Request.set_target_service_account_id("sa-1");
            request->Request.mutable_referrer()->set_id("ref-1");
            f.Runtime->Send(IEventHandle::Create(serviceControlId, f.Sender, request.Release()));
            auto result = f.Runtime->GrabEdgeEvent<NCloud::TEvServiceControlService::TEvRevokeDelegationResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT_C(result->Status.Ok(), result->Status.Msg);
            UNIT_ASSERT(!result->Response.done());
            UNIT_ASSERT_VALUES_EQUAL(mock.RevokeCalls(), 2u);
        }
    }
}
