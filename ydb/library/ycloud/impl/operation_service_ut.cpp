#include <ydb/library/actors/core/event.h>
#include <ydb/library/actors/core/event_local.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/security/certificate_check/test_utils/test_cert_auth_utils.h>
#include <ydb/library/testlib/service_mocks/operation_service_mock.h>
#include <ydb/library/grpc/server/grpc_server.h>
#include <ydb/library/grpc/actor_client/grpc_service_client.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/system/event.h>
#include <chrono>
#include "operation_service.h"

Y_UNIT_TEST_SUITE(TOperationServiceTest) {
    using namespace NKikimr;
    using namespace Tests;

    struct TFixture {
        TPortManager PortManager;
        THolder<TServer> Server;
        TTestActorRuntime* Runtime = nullptr;
        TActorId Sender;

        TFixture() {
            ui16 kikimrPort = PortManager.GetPort(2134);
            NKikimrProto::TAuthConfig authConfig;
            auto settings = TServerSettings(kikimrPort, authConfig);
            settings.SetDomainName("Root");
            Server = MakeHolder<TServer>(settings);
            Runtime = Server->GetRuntime();
            Sender = Runtime->AllocateEdgeActor();
        }
    };

    Y_UNIT_TEST(GetHonorsDeadlineAtGrpcDispatch) {
        class TDeadlineOperationService : public TOperationServiceMock {
        public:
            std::atomic<i64> RemainingSeconds = 0;

            grpc::Status Get(grpc::ServerContext* context,
                    const yandex::cloud::priv::iam::v1::GetOperationRequest* request,
                    ydb::yc::priv::operation::Operation* response) override {
                RemainingSeconds = std::chrono::duration_cast<std::chrono::seconds>(
                    context->deadline() - std::chrono::system_clock::now()).count();
                return TOperationServiceMock::Get(context, request, response);
            }
        } mock;
        TFixture f;
        int port = 0;
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&mock);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);
        NCloud::TOperationServiceSettings settings("127.0.0.1:" + ToString(port), "ydb-test");
        settings.RequestTimeoutMs = TDuration::Minutes(2).MilliSeconds();
        const auto client = f.Runtime->Register(NCloud::CreateOperationService(settings));
        auto get = [&](TMonotonic deadline) {
            auto request = THolder<NCloud::TEvOperationService::TEvGetOperationRequest>(NActors::NewEvent<NCloud::TEvOperationService::TEvGetOperationRequest>());
            request->Request.set_operation_id("pending");
            request->Deadline = deadline;
            f.Runtime->Send(IEventHandle::Create(client, f.Sender, request.Release(), 0, 42));
            auto result = f.Runtime->GrabEdgeEvent<NCloud::TEvOperationService::TEvGetOperationResponse>(f.Sender);
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 42u);
            return result->Get()->Status.GRpcStatusCode;
        };
        const auto now = f.Runtime->GetActorSystem(0)->Monotonic();
        UNIT_ASSERT_VALUES_EQUAL(get(now), grpc::StatusCode::DEADLINE_EXCEEDED);
        UNIT_ASSERT_VALUES_EQUAL(mock.GetCalls.load(), 0u);
        auto checkBudget = [&](TDuration callerBudget, TDuration expectedBudget) {
            const auto start = TMonotonic::Now();
            UNIT_ASSERT_VALUES_EQUAL(get(start + callerBudget), grpc::StatusCode::OK);
            const auto elapsed = TMonotonic::Now() - start;
            const auto remaining = mock.RemainingSeconds.load();
            // The wire timeout is rounded and RemainingSeconds truncates fractional seconds.
            UNIT_ASSERT_GE(remaining, i64((expectedBudget - elapsed).Seconds()) - 1);
            UNIT_ASSERT_LE(remaining, i64(expectedBudget.Seconds()) + 1);
        };
        checkBudget(TDuration::Minutes(1), TDuration::Minutes(1));
        checkBudget(TDuration::Hours(1), TDuration::Minutes(2));
        UNIT_ASSERT_VALUES_EQUAL(mock.GetCalls.load(), 2u);
    }

    // Keep the native gRPC deadline live while the caller's clock expires.
    struct TQueuedOperationService {
        using TService = yandex::cloud::priv::iam::v1::OperationService;
        struct Stub {
            std::unique_ptr<TService::Stub> Inner;

            auto AsyncGet(grpc::ClientContext* context,
                    const yandex::cloud::priv::iam::v1::GetOperationRequest& request,
                    grpc::CompletionQueue* queue) {
                context->set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
                context->set_wait_for_ready(true);
                return Inner->AsyncGet(context, request, queue);
            }
        };

        static auto NewStub(const std::shared_ptr<grpc::ChannelInterface>& channel) {
            return std::make_unique<Stub>(TService::NewStub(channel));
        }
    };

    class TQueuedGetActor : public NActors::TActor<TQueuedGetActor> {
        using TEvents = NCloud::TEvOperationService;
        using TClient = NGrpcActorClient::TGrpcServiceClient<TQueuedOperationService>;
        struct TGet : TClient::TGrpcRequest {
            static constexpr auto Request = &TQueuedOperationService::Stub::AsyncGet;
            using TRequestEventType = TEvents::TEvGetOperationRequest;
            using TResponseEventType = TEvents::TEvGetOperationResponse;
        };

        TClient Client;

        void Handle(TEvents::TEvGetOperationRequest::TPtr& ev) {
            const auto sender = ev->Sender;
            const auto deadline = TMonotonic::Now() + TDuration::Seconds(1);
            Client.MakeCall<TGet>(std::move(ev), deadline);
            Send(sender, NActors::NewEvent<NActors::TEvents::TEvWakeup>(deadline.GetValue()));
        }

        STFUNC(Receive) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvGetOperationRequest, Handle);
            }
        }

    public:
        explicit TQueuedGetActor(const NCloud::TOperationServiceSettings& settings)
            : TActor(&TQueuedGetActor::Receive)
            , Client(settings)
        {}
    };

    TMonotonic StartQueuedGet(TFixture& f, const NCloud::TOperationServiceSettings& settings) {
        const auto client = f.Runtime->Register(new TQueuedGetActor(settings));
        f.Runtime->Send(IEventHandle::Create(client, f.Sender, NActors::NewEvent<NCloud::TEvOperationService::TEvGetOperationRequest>(), 0, 42));
        auto admission = f.Runtime->GrabEdgeEvent<NActors::TEvents::TEvWakeup>(f.Sender);
        return TMonotonic::FromValue(admission->Get()->Tag);
    }

    void CheckCompletionTime(TMonotonic deadline, TMonotonic completedAt) {
        UNIT_ASSERT_GE(completedAt, deadline);
        UNIT_ASSERT_LT(completedAt, deadline + TDuration::Seconds(4));
    }

    Y_UNIT_TEST(CallerDeadlineCancelsGetOnPermanentlyUnavailableChannel) {
        TFixture f;
        const TString endpoint = "127.0.0.1:" + ToString(f.PortManager.GetPort());
        const auto deadline = StartQueuedGet(f, NCloud::TOperationServiceSettings(endpoint, "ydb-test"));
        using TResponse = NCloud::TEvOperationService::TEvGetOperationResponse;
        auto reply = f.Runtime->GrabEdgeEvent<TResponse>(f.Sender);
        CheckCompletionTime(deadline, TMonotonic::Now());
        UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, 42u);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status.GRpcStatusCode, grpc::StatusCode::DEADLINE_EXCEEDED);
    }

    Y_UNIT_TEST(CallerDeadlineCancelsGetAlreadyRunningOnServer) {
        class THeldGet : public TOperationServiceMock {
        public:
            TManualEvent Started;
            TManualEvent Cancelled;
            TMonotonic CancelledAt;
            TManualEvent Release;

            grpc::Status Get(grpc::ServerContext* context, const yandex::cloud::priv::iam::v1::GetOperationRequest*,
                    ydb::yc::priv::operation::Operation*) override {
                Started.Signal();
                while (!Release.WaitT(TDuration::MilliSeconds(5))) {
                    if (context->IsCancelled()) {
                        CancelledAt = TMonotonic::Now();
                        Cancelled.Signal();
                        break;
                    }
                }
                return grpc::Status::OK;
            }
        } mock;
        TFixture f;
        int port = 0;
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&mock);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);
        Y_DEFER { mock.Release.Signal(); };
        const auto deadline = StartQueuedGet(f, NCloud::TOperationServiceSettings("127.0.0.1:" + ToString(port), "ydb-test"));
        UNIT_ASSERT_C(mock.Started.WaitT(TDuration::Seconds(3)), "Get did not reach the server");
        using TResponse = NCloud::TEvOperationService::TEvGetOperationResponse;
        auto reply = f.Runtime->GrabEdgeEvent<TResponse>(f.Sender);
        CheckCompletionTime(deadline, TMonotonic::Now());
        UNIT_ASSERT_C(mock.Cancelled.WaitT(deadline + TDuration::Seconds(4) - TMonotonic::Now()),
            "Caller deadline did not cancel the in-flight RPC");
        CheckCompletionTime(deadline, mock.CancelledAt);
        UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, 42u);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status.GRpcStatusCode, grpc::StatusCode::DEADLINE_EXCEEDED);
    }

    Y_UNIT_TEST(CallerDeadlineIsCheckedBeforeSendingInitialMetadata) {
        class TUnavailableService : public TOperationServiceMock {
            grpc::Status Get(grpc::ServerContext*, const yandex::cloud::priv::iam::v1::GetOperationRequest*,
                    ydb::yc::priv::operation::Operation*) override {
                ++GetCalls;
                return {grpc::StatusCode::UNAVAILABLE, "server unavailable"};
            }
        } mock;
        TFixture f;
        const TString endpoint = "127.0.0.1:" + ToString(f.PortManager.GetPort());
        using namespace NKikimr::NCertTestUtils;
        const auto ca = GenerateCA(TProps::AsCA());
        const auto cert = GenerateSignedCert(ca, TProps::AsServer());
        grpc::SslServerCredentialsOptions ssl;
        auto& keyPair = ssl.pem_key_cert_pairs.emplace_back();
        keyPair.private_key = cert.PrivateKey;
        keyPair.cert_chain = cert.Certificate;
        auto credentials = grpc::SslServerCredentials(ssl);
        NCloud::TOperationServiceSettings settings(endpoint, "ydb-test");
        settings.EnableSsl = true;
        settings.CertificateRootCA = ca.Certificate;
        using TEvents = NCloud::TEvOperationService;
        const auto callerDeadline = StartQueuedGet(f, settings);
        Sleep(callerDeadline - TMonotonic::Now());

        grpc::ServerBuilder builder;
        builder.AddListeningPort(endpoint, credentials);
        builder.RegisterService(&mock);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);
        auto expired = f.Runtime->GrabEdgeEvent<TEvents::TEvGetOperationResponse>(f.Sender);
        UNIT_ASSERT_VALUES_EQUAL(mock.GetCalls.load(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(expired->Get()->Status.GRpcStatusCode, grpc::StatusCode::DEADLINE_EXCEEDED);

        const auto client = f.Runtime->Register(NCloud::CreateOperationService(settings));
        auto request = THolder<TEvents::TEvGetOperationRequest>(NActors::NewEvent<TEvents::TEvGetOperationRequest>());
        request->Deadline = TMonotonic::Now() + TDuration::Minutes(1);
        f.Runtime->Send(IEventHandle::Create(client, f.Sender, request.Release()));
        auto live = f.Runtime->GrabEdgeEvent<TEvents::TEvGetOperationResponse>(f.Sender);
        UNIT_ASSERT_VALUES_EQUAL(live->Get()->Status.GRpcStatusCode, grpc::StatusCode::UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(live->Get()->Status.Msg, "server unavailable");
        UNIT_ASSERT_VALUES_EQUAL(mock.GetCalls.load(), 1u);
    }

    Y_UNIT_TEST(GetOperation) {
        TFixture f;
        TAutoPtr<IEventHandle> handle;

        ui16 servicePort = f.PortManager.GetPort(8444);
        IActor* operationService = NCloud::CreateOperationService(NCloud::TOperationServiceSettings("localhost:" + ToString(servicePort), "ydb-test"));
        const TActorId operationServiceId = f.Runtime->Register(operationService);

        TOperationServiceMock mock;
        mock.GetsUntilDone = 2;
        grpc::ServerBuilder builder;
        builder.AddListeningPort("[::]:" + ToString(servicePort), grpc::InsecureServerCredentials()).RegisterService(&mock);
        std::unique_ptr<grpc::Server> server(builder.BuildAndStart());

        for (ui32 i = 1; i <= 2; ++i) {
            auto request = THolder<NCloud::TEvOperationService::TEvGetOperationRequest>(NActors::NewEvent<NCloud::TEvOperationService::TEvGetOperationRequest>());
            request->Token = "ssa-token";
            request->Request.set_operation_id("op-1");
            f.Runtime->Send(IEventHandle::Create(operationServiceId, f.Sender, request.Release()));
            auto result = f.Runtime->GrabEdgeEvent<NCloud::TEvOperationService::TEvGetOperationResponse>(handle);
            UNIT_ASSERT(result);
            UNIT_ASSERT_C(result->Status.Ok(), result->Status.Msg);
            UNIT_ASSERT_VALUES_EQUAL(result->Response.id(), "op-1");
            UNIT_ASSERT_VALUES_EQUAL(result->Response.done(), i == 2);
        }
        UNIT_ASSERT_VALUES_EQUAL(mock.GetCalls.load(), 2u);
    }
}
