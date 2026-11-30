#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/extensions/solomon_stats/pull_connector.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/oidc/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/exceptions/exceptions.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/executor/executor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/type_switcher.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_common.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/common/fake_trace_provider.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/sdk_runtime/runtime.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/server_context.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <util/generic/mapfindptr.h>
#include <util/generic/scope.h>
#include <util/system/event.h>

#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <memory>
#include <thread>
#include <vector>

#include <google/protobuf/text_format.h>

using namespace NYdb;
using namespace NYdb::NTable;

namespace {

    constexpr const char LegacyV1Certificate[] = R"(-----BEGIN CERTIFICATE-----
MIIBbTCCARMCFBthJdWIg/H6ITeelffnCYoK8fDFMAoGCCqGSM49BAMCMDkxCzAJ
BgNVBAYTAlJVMQwwCgYDVQQKDANZREIxHDAaBgNVBAMME0xlZ2FjeSBUZXN0IFJv
b3QgQ0EwHhcNMjYwNzI3MDk0NDU2WhcNMzYwNzI0MDk0NDU2WjA5MQswCQYDVQQG
EwJSVTEMMAoGA1UECgwDWURCMRwwGgYDVQQDDBNMZWdhY3kgVGVzdCBSb290IENB
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE4zlS2ha5hOd20QJEh17FP/mjkzsO
PmwF7iY9zJ0HILwBjqxJSCGnNMMdT+A2d+Nry6de3WC6RkR72HTe6gffuTAKBggq
hkjOPQQDAgNIADBFAiEA/0rBKAconmtFcliTZ0i9HzIkQeG+E/zVMiUvlhwpylYC
IGfPhGBVwOMnr+uhwtpj4PAOIrlOQD/fBsaRtYuBRdg2
-----END CERTIFICATE-----)";

    std::string ReadBuildInfo(grpc::ServerContext* context) {
        const auto& metadata = context->client_metadata();
        const auto it = metadata.find(YDB_SDK_BUILD_INFO_HEADER);
        Y_ABORT_UNLESS(it != metadata.end());
        return {it->second.data(), it->second.length()};
    }

    class TMockDiscoveryService : public Ydb::Discovery::V1::DiscoveryService::Service {
    public:
        grpc::Status ListEndpoints(
                grpc::ServerContext* context,
                const Ydb::Discovery::ListEndpointsRequest* request,
                Ydb::Discovery::ListEndpointsResponse* response) override
        {
            BuildInfo = ReadBuildInfo(context);

            const auto& metadata = context->client_metadata();
            if (const auto it = metadata.find(YDB_AUTH_TICKET_HEADER); it != metadata.end()) {
                AuthTicket.assign(it->second.data(), it->second.length());
            }

            std::cerr << "ListEndpoints: " << request->ShortDebugString() << std::endl;

            const auto* result = MapFindPtr(MockResults, request->database());
            Y_ABORT_UNLESS(result, "Mock service doesn't have a result for database '%s'", request->database().c_str());

            auto* op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);
            auto snapshot = *result;
            auto status = OnListEndpoints ? OnListEndpoints(*context, *request, snapshot, *op) : grpc::Status::OK;
            if (op->status() == Ydb::StatusIds::SUCCESS) {
                op->mutable_result()->PackFrom(snapshot);
            }
            return status;
        }

        std::function<grpc::Status(const grpc::ServerContext&, const Ydb::Discovery::ListEndpointsRequest&,
            Ydb::Discovery::ListEndpointsResult&, Ydb::Operations::Operation&)> OnListEndpoints;
        // From database name to result
        std::unordered_map<std::string, Ydb::Discovery::ListEndpointsResult> MockResults;
        std::string BuildInfo;
        std::string AuthTicket;
    };

    class TMockTableService : public Ydb::Table::V1::TableService::Service {
    public:
        grpc::Status CreateSession(
                grpc::ServerContext* context,
                const Ydb::Table::CreateSessionRequest* request,
                Ydb::Table::CreateSessionResponse* response) override
        {
            BuildInfo = ReadBuildInfo(context);

            std::cerr << "CreateSession: " << request->ShortDebugString() << std::endl;

            Ydb::Table::CreateSessionResult result;
            result.set_session_id(SessionId);

            auto* op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);
            op->mutable_result()->PackFrom(result);
            return grpc::Status::OK;
        }

        std::string BuildInfo;
        std::string SessionId = "my-session-id";
    };

    template<class... TServices>
    std::unique_ptr<grpc::Server> StartGrpcServer(const std::string& address, TServices&... services) {
        grpc::ServerBuilder builder;
        builder.AddChannelArgument(GRPC_ARG_HTTP2_MAX_PING_STRIKES, 0);
        builder.AddListeningPort(TStringType{address}, grpc::InsecureServerCredentials());
        (builder.RegisterService(&services), ...);
        return builder.BuildAndStart();
    }

    class TCountingCredentialsProvider final : public ICredentialsProvider {
    public:
        std::string GetAuthInfo() const override {
            return "token";
        }

        bool IsValid() const override {
            return true;
        }
    };

    class TCountingCredentialsProviderFactory final : public ICredentialsProviderFactory {
    public:
        explicit TCountingCredentialsProviderFactory(std::atomic_int& providerCount)
            : ProviderCount_(providerCount)
        {}

        TCredentialsProviderPtr CreateProvider() const override {
            ++ProviderCount_;
            return std::make_shared<TCountingCredentialsProvider>();
        }

        TCredentialsProviderPtr CreateProvider(std::weak_ptr<ICoreFacility> facility) const override {
            Facility = std::move(facility);
            return CreateProvider();
        }

        mutable std::weak_ptr<ICoreFacility> Facility;

        std::string GetClientIdentity() const override {
            return "same-credentials";
        }

    private:
        std::atomic_int& ProviderCount_;
    };

    class TDeferredAuthProvider final : public ICredentialsProvider {
    public:
        explicit TDeferredAuthProvider(size_t deferOnlyCall)
            : DeferOnlyCall_(deferOnlyCall)
            , AuthInfo_(NThreading::NewPromise<std::string>())
        {}

        std::string GetAuthInfo() const override {
            throw TAuthenticationError("Synchronous credentials access");
        }

        NThreading::TFuture<std::string> GetAuthInfoAsync() const override {
            if (DeferOnlyCall_ && ++Calls_ != DeferOnlyCall_) {
                return NThreading::MakeFuture(std::string("token"));
            }
            return AuthInfo_.GetFuture();
        }

        bool IsValid() const override {
            return true;
        }

        void SetReady() {
            AuthInfo_.SetValue("token");
        }

        void SetError() {
            AuthInfo_.SetException(std::make_exception_ptr(TAuthenticationError("credentials unavailable")));
        }

    private:
        const size_t DeferOnlyCall_;
        mutable std::atomic_size_t Calls_{0};
        NThreading::TPromise<std::string> AuthInfo_;
    };

    class TDeferredCredentialsFactory final : public ICredentialsProviderFactory {
    public:
        explicit TDeferredCredentialsFactory(size_t deferOnlyCall = 0)
            : Provider_(std::make_shared<TDeferredAuthProvider>(deferOnlyCall))
        {}

        TCredentialsProviderPtr CreateProvider() const override {
            return Provider_;
        }

        void SetReady() {
            Provider_->SetReady();
        }

        void SetError() {
            Provider_->SetError();
        }

    private:
        std::shared_ptr<TDeferredAuthProvider> Provider_;
    };

} // namespace

Y_UNIT_TEST_SUITE(SdkRuntimeTest) {
    Y_UNIT_TEST(RuntimeIsProcessSingleton) {
        constexpr size_t ThreadCount = 8;
        std::array<TSdkRuntime*, ThreadCount> runtimes{};
        std::array<std::thread, ThreadCount> threads;

        for (size_t i = 0; i < ThreadCount; ++i) {
            threads[i] = std::thread([&, i] {
                runtimes[i] = &GetSdkRuntime();
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }

        for (auto* runtime : runtimes) {
            UNIT_ASSERT_VALUES_EQUAL(runtime, &GetSdkRuntime());
        }
    }

    Y_UNIT_TEST(DriverScopesCancelIndependently) {
        NYdbGrpc::TGRpcClientLow client(1);
        auto scopeA = GetSdkRuntime().CreateDriverScope(client);
        auto scopeB = GetSdkRuntime().CreateDriverScope(client);
        auto contextA = scopeA->CreateContext();
        auto contextB = scopeB->CreateContext();

        UNIT_ASSERT(contextA);
        UNIT_ASSERT(contextB);
        UNIT_ASSERT(!contextA->IsCancelled());
        UNIT_ASSERT(!contextB->IsCancelled());

        scopeA->Cancel();

        UNIT_ASSERT(contextA->IsCancelled());
        UNIT_ASSERT(!scopeA->CreateContext());
        auto childContextA = contextA->CreateContext();
        UNIT_ASSERT(childContextA);
        UNIT_ASSERT(childContextA->IsCancelled());
        UNIT_ASSERT(!contextB->IsCancelled());
        auto secondContextB = scopeB->CreateContext();
        UNIT_ASSERT(secondContextB);

        childContextA.reset();
        contextA.reset();
        contextB.reset();
        secondContextB.reset();
        scopeB->Cancel();
        scopeA->CloseCallbacksAndWait();
        scopeB->CloseCallbacksAndWait();
        client.Stop(true);
    }

    Y_UNIT_TEST(DriverScopeWaitsForCallbacks) {
        NYdbGrpc::TGRpcClientLow client(1);
        auto scope = GetSdkRuntime().CreateDriverScope(client);
        auto guard = scope->GetCallbackGuardFactory()();
        UNIT_ASSERT(guard->IsEntered());

        std::promise<void> waiterStarted;
        auto waiterStartedFuture = waiterStarted.get_future();
        std::atomic_bool waiterFinished = false;
        std::thread waiter([&] {
            waiterStarted.set_value();
            scope->WaitCallbacksDrained();
            waiterFinished.store(true);
        });

        waiterStartedFuture.wait();
        UNIT_ASSERT(!waiterFinished.load());
        guard.reset();
        waiter.join();
        UNIT_ASSERT(waiterFinished.load());

        scope->CloseCallbacksAndWait();
        auto rejectedGuard = scope->GetCallbackGuardFactory()();
        UNIT_ASSERT(!rejectedGuard->IsEntered());

        rejectedGuard.reset();
        scope->Cancel();
        client.Stop(true);
    }

    Y_UNIT_TEST(DriverScopeCancelCreateRace) {
        constexpr size_t Iterations = 32;
        for (size_t i = 0; i < Iterations; ++i) {
            NYdbGrpc::TGRpcClientLow client(1);
            auto scope = GetSdkRuntime().CreateDriverScope(client);
            NYdbGrpc::IQueueClientContextPtr context;
            std::promise<void> start;
            auto startFuture = start.get_future().share();

            std::thread creator([&] {
                startFuture.wait();
                context = scope->CreateContext();
            });
            std::thread canceller([&] {
                startFuture.wait();
                scope->Cancel();
            });

            start.set_value();
            creator.join();
            canceller.join();

            if (context) {
                UNIT_ASSERT(context->IsCancelled());
            }
            UNIT_ASSERT(!scope->CreateContext());

            context.reset();
            scope->CloseCallbacksAndWait();
            client.Stop(true);
        }
    }

    Y_UNIT_TEST(DriverScopeCancelCreateChildRace) {
        constexpr size_t Iterations = 32;
        for (size_t i = 0; i < Iterations; ++i) {
            NYdbGrpc::TGRpcClientLow client(1);
            auto scope = GetSdkRuntime().CreateDriverScope(client);
            auto parentContext = scope->CreateContext();
            NYdbGrpc::IQueueClientContextPtr childContext;
            std::promise<void> start;
            auto startFuture = start.get_future().share();

            std::thread creator([&] {
                startFuture.wait();
                childContext = parentContext->CreateContext();
            });
            std::thread canceller([&] {
                startFuture.wait();
                scope->Cancel();
            });

            start.set_value();
            creator.join();
            canceller.join();

            UNIT_ASSERT(childContext);
            UNIT_ASSERT(childContext->IsCancelled());
            UNIT_ASSERT(!scope->CreateContext());

            childContext.reset();
            parentContext.reset();
            scope->CloseCallbacksAndWait();
            client.Stop(true);
        }
    }
}

Y_UNIT_TEST_SUITE(DeferredCredentialsTest) {
    Y_UNIT_TEST(RequestWaitsForAuthInfo) {
        auto factory = std::make_shared<TDeferredCredentialsFactory>();
        auto driver = TDriver(TDriverConfig()
            .SetEndpoint("localhost:100")
            .SetCredentialsProviderFactory(factory));
        auto result = TTableClient(driver).CreateSession();

        UNIT_ASSERT(!result.Wait(TDuration::MilliSeconds(100)));
        factory->SetReady();
        UNIT_ASSERT(result.Wait(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
    }

    Y_UNIT_TEST(RequestDeadlineWhileWaitingForCredentials) {
        auto factory = std::make_shared<TDeferredCredentialsFactory>();
        auto driver = TDriver(TDriverConfig()
            .SetEndpoint("localhost:100")
            .SetCredentialsProviderFactory(factory));
        auto result = TTableClient(driver).CreateSession(
            TCreateSessionSettings().ClientTimeout(TDuration::MilliSeconds(100))).GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), EStatus::CLIENT_DEADLINE_EXCEEDED);
    }

    Y_UNIT_TEST(DriverStopCancelsCredentialsWait) {
        auto factory = std::make_shared<TDeferredCredentialsFactory>();
        auto driver = TDriver(TDriverConfig()
            .SetEndpoint("localhost:100")
            .SetCredentialsProviderFactory(factory));
        auto result = TTableClient(driver).CreateSession();

        driver.Stop(true);
        UNIT_ASSERT(result.Wait(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStatus(), EStatus::CLIENT_CANCELLED);
    }

}

Y_UNIT_TEST_SUITE(CppGrpcClientSimpleTest) {
    Y_UNIT_TEST(OidcTokenIsSentAsBearerTicket) {
        TPortManager pm;
        TMockDiscoveryService discoveryService;
        discoveryService.MockResults["/Root/My/DB"] = {};
        const auto address = TStringBuilder() << "127.0.0.1:" << pm.GetPort();
        auto server = StartGrpcServer(address, discoveryService);

        NOidc::TOidcConfig oidc;
        oidc.Issuer = "https://issuer.example";
        oidc.FlowConfig = NOidc::TStaticOidcConfig{.AccessToken = "oidc-access"};
        auto driver = TDriver(TDriverConfig()
            .SetEndpoint(address)
            .SetDatabase("/Root/My/DB")
            .SetDiscoveryMode(EDiscoveryMode::Sync)
            .SetCredentialsProviderFactory(NOidc::CreateOidcProviderFactory(oidc)));

        UNIT_ASSERT_VALUES_EQUAL(discoveryService.AuthTicket, "Bearer oidc-access");
    }

    Y_UNIT_TEST(ReusesCredentialsProviderForSameIdentity) {
        std::atomic_int providerCount = 0;
        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint("localhost:1")
                .SetDatabase("/Root")
                .SetDiscoveryMode(EDiscoveryMode::Off));

        auto firstClient = TTableClient(driver, TClientSettings().CredentialsProviderFactory(
            std::make_shared<TCountingCredentialsProviderFactory>(providerCount)));
        auto secondClient = TTableClient(driver, TClientSettings().CredentialsProviderFactory(
            std::make_shared<TCountingCredentialsProviderFactory>(providerCount)));

        UNIT_ASSERT_VALUES_EQUAL(providerCount.load(), 1);
    }

    Y_UNIT_TEST(InvalidRootCertificatePemFailsFast) {
        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint("localhost:100")
                .UseSecureConnection("not-a-certificate"));
        auto client = NTable::TTableClient(driver);

        auto result = client.CreateSession().GetValueSync();

        UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Client TLS credentials validation failed");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "root CA PEM:");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "failed to parse certificate #1");
    }

    Y_UNIT_TEST(LegacyV1TrustAnchorPassesValidation) {
        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint("localhost:100")
                .UseSecureConnection(LegacyV1Certificate));
        auto client = NTable::TTableClient(driver);

        auto result = client.CreateSession().GetValueSync();
        auto issues = result.GetIssues().ToString();

        UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
        UNIT_ASSERT(issues.find("Client TLS credentials validation failed") == std::string::npos);
    }

    Y_UNIT_TEST(MalformedCertificateAfterValidRootPassesValidation) {
        const std::string rootBundle = std::string(LegacyV1Certificate) + R"(
-----BEGIN CERTIFICATE-----
not-base64
-----END CERTIFICATE-----)";
        grpc::SslCredentialsOptions sslOptions{
            .pem_root_certs = NYdb::TStringType{rootBundle},
        };
        std::string validationDetail;

        UNIT_ASSERT(NYdbGrpc::ValidateTlsCredentials(sslOptions, validationDetail));
        UNIT_ASSERT(validationDetail.empty());
    }

    Y_UNIT_TEST(EmptyRootCertificateWithoutClientCredentialsKeepsBehavior) {
        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint("localhost:100")
                .UseSecureConnection(""));
        auto client = NTable::TTableClient(driver);

        auto result = client.CreateSession().GetValueSync();
        auto issues = result.GetIssues().ToString();

        UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
        UNIT_ASSERT(issues.find("Client TLS credentials validation failed") == std::string::npos);
    }

    Y_UNIT_TEST(InvalidClientCertificateFailsFast) {
        const std::string privateKeyOnly = "-----BEGIN PRIVATE KEY-----\ninvalid\n-----END PRIVATE KEY-----\n";

        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint("localhost:100")
                .UseClientCertificate("", privateKeyOnly));
        auto client = NTable::TTableClient(driver);

        auto result = client.CreateSession().GetValueSync();

        UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Client TLS credentials validation failed");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "client TLS:");
    }

    Y_UNIT_TEST(ConnectWrongPort) {
        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint("localhost:100"));
        auto client = NTable::TTableClient(driver);
        auto sessionFuture = client.CreateSession();

        UNIT_ASSERT(sessionFuture.Wait(TDuration::Seconds(10)));
    }

    Y_UNIT_TEST(ConnectWrongPortRetry) {
        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint("localhost:100"));
        auto client = NTable::TTableClient(driver);

        std::atomic_int counter = 0;
        std::function<void(const NTable::TAsyncCreateSessionResult& future)> handler =
            [&handler, &counter, client] (const NTable::TAsyncCreateSessionResult& future) mutable {
                UNIT_ASSERT_EQUAL(future.GetValue().GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
                UNIT_ASSERT_EXCEPTION(future.GetValue().GetSession(), NYdb::TContractViolation);
                ++counter;
                if (counter.load() > 4) {
                    return;
                }

                auto f = client.CreateSession();

                f.Apply(handler).GetValueSync();
            };

        client.CreateSession().Apply(handler).GetValueSync();
        UNIT_ASSERT_EQUAL(counter, 5);
    }

    Y_UNIT_TEST(TokenCharacters) {
        auto checkToken = [](const std::string& token) {
            auto driver = TDriver(
                TDriverConfig()
                    .SetEndpoint("localhost:100")
                    .SetAuthToken(token));
            auto client = NTable::TTableClient(driver);

            auto result = client.CreateSession().GetValueSync();

            return result.GetStatus();
        };

        std::vector<std::string> InvalidTokens = {
            std::string("\t"),
            std::string("\n"),
            std::string("\r")
        };
        for (auto& t : InvalidTokens) {
            UNIT_ASSERT_EQUAL(checkToken(t), EStatus::CLIENT_UNAUTHENTICATED);
        }

        std::vector<std::string> ValidTokens = {
            std::string("qwerty 1234 <>,.?/:;\"'\\|}{~`!@#$%^&*()_+=-"),
            std::string()
        };
        for (auto& t : ValidTokens) {
            UNIT_ASSERT_EQUAL(checkToken(t), EStatus::TRANSPORT_UNAVAILABLE);
        }
    }

    Y_UNIT_TEST(DiscoveryLongPollingIsOptIn) {
        TPortManager ports;
        TManualEvent firstRequest, releaseFirst, repeatedRequest;
        TMockDiscoveryService discovery;
        auto& snapshot = discovery.MockResults["/Root"];
        snapshot.set_snapshot_hash("initial");
        auto* endpoint = snapshot.add_endpoints();
        endpoint->set_address("127.0.0.1");
        endpoint->set_port(ports.GetPort());
        discovery.OnListEndpoints = [&](const auto&, const auto& request, auto&, auto&) {
            if (firstRequest.WaitT(TDuration::Zero()) || !request.snapshot_hash().empty()) {
                repeatedRequest.Signal();
            }
            firstRequest.Signal();
            releaseFirst.WaitT(TDuration::Seconds(10));
            return grpc::Status::OK;
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, discovery);
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDiscoveryMode(EDiscoveryMode::Async)
            .SetDiscoveryLongPollTimeout(TDuration::Minutes(5)));
        std::atomic_int providerCount{0};
        auto credentials = std::make_shared<TCountingCredentialsProviderFactory>(providerCount);
        auto settings = TClientSettings().Database("/Root").CredentialsProviderFactory(credentials);
        Y_DEFER { releaseFirst.Signal(); };
        {
            TTableClient first(driver, settings);
            UNIT_ASSERT(firstRequest.WaitT(TDuration::Seconds(10)));
        }
        TTableClient replacement(driver, settings);
        UNIT_ASSERT_VALUES_EQUAL(providerCount.load(), 1);
        releaseFirst.Signal();
        UNIT_ASSERT(!repeatedRequest.WaitT(TDuration::MilliSeconds(500)));
    }

    Y_UNIT_TEST(DiscoveryWaiterCompletesOnResponseExecutor) {
        TPortManager ports;
        TManualEvent first, releaseFirst, polling, releasePoll;
        TMockDiscoveryService discovery;
        discovery.MockResults["/Root"];
        discovery.OnListEndpoints = [&](const auto&, const auto& request, auto& snapshot, auto&) {
            if (request.snapshot_hash().empty()) {
                first.Signal();
                releaseFirst.WaitT(TDuration::Seconds(10));
                snapshot.set_snapshot_hash("empty");
            } else {
                polling.Signal();
                releasePoll.WaitT(TDuration::Seconds(10));
            }
            return grpc::Status::OK;
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, discovery);
        auto executor = CreateThreadPoolExecutor(1);
        auto credentials = std::make_shared<TDeferredCredentialsFactory>(4);
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Async)
            .SetDiscoveryLongPolling(true).SetExecutor(executor).SetCredentialsProviderFactory(credentials));
        TTableClient client(driver);
        Y_DEFER { releaseFirst.Signal(); releasePoll.Signal(); };
        UNIT_ASSERT(first.WaitT(TDuration::Seconds(10)));
        auto thread = NThreading::NewPromise<std::thread::id>();
        executor->Post([thread]() mutable { thread.SetValue(std::this_thread::get_id()); });
        const auto responseThread = thread.GetFuture().GetValue(TDuration::Seconds(5));
        auto complete = [](const TAsyncCreateSessionResult& future) {
            return std::make_pair(future.GetValue().GetStatus(), std::this_thread::get_id());
        };
        auto completed = client.CreateSession().Apply(complete);
        releaseFirst.Signal();
        const auto result = completed.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(result.first, EStatus::UNAVAILABLE);
        UNIT_ASSERT(result.second == responseThread);

        // A request resumed by the credentials alarm also completes on the response executor.
        UNIT_ASSERT(polling.WaitT(TDuration::Seconds(5)));
        auto duringPoll = client.CreateSession().Apply(complete);
        credentials->SetReady();
        const auto afterCredentials = duringPoll.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(afterCredentials.first, EStatus::UNAVAILABLE);
        UNIT_ASSERT(afterCredentials.second == responseThread);
    }

    Y_UNIT_TEST(QueuedDiscoveryCredentialErrorCompletesOnResponseExecutor) {
        auto executor = CreateThreadPoolExecutor(1);
        auto credentials = std::make_shared<TDeferredCredentialsFactory>(1);
        TDriver driver(TDriverConfig().SetEndpoint("localhost:1").SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Async)
            .SetDiscoveryLongPolling(true).SetExecutor(executor).SetCredentialsProviderFactory(credentials));
        TTableClient client(driver);
        auto thread = NThreading::NewPromise<std::thread::id>();
        executor->Post([thread]() mutable { thread.SetValue(std::this_thread::get_id()); });
        auto queued = client.CreateSession().Apply([](const TAsyncCreateSessionResult& future) {
            return std::make_pair(future.GetValue().GetStatus(), std::this_thread::get_id());
        });
        credentials->SetError();
        const auto result = queued.GetValue(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(result.first, EStatus::CLIENT_UNAUTHENTICATED);
        UNIT_ASSERT(result.second == thread.GetFuture().GetValue(TDuration::Seconds(5)));
    }

    Y_UNIT_TEST(LongPollCredentialTimeoutRenegotiates) {
        TPortManager ports;
        TManualEvent recovered;
        std::atomic_size_t calls{0};
        std::string retryHash;
        TMockDiscoveryService discovery;
        discovery.MockResults["/Root"];
        discovery.OnListEndpoints = [&](const auto&, const auto& request, auto& snapshot, auto&) {
            if (++calls == 1) {
                snapshot.set_snapshot_hash("first");
            } else {
                retryHash = request.snapshot_hash();
                recovered.Signal();
            }
            return grpc::Status::OK;
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, discovery);
        auto credentials = std::make_shared<TDeferredCredentialsFactory>(2);
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root").SetDiscoveryLongPolling(true)
            .SetDiscoveryLongPollTimeout(TDuration::MilliSeconds(300)).SetCredentialsProviderFactory(credentials));
        UNIT_ASSERT(recovered.WaitT(TDuration::Seconds(15)));
        UNIT_ASSERT(retryHash.empty());
    }

    void CheckAbandonedDatabaseDiscovery(bool duringInitialRequest) {
        TPortManager ports;
        TManualEvent pending, cancelled, reopened, unexpected, finish;
        std::atomic_size_t calls{0};
        TMockDiscoveryService discovery;
        discovery.MockResults["/Root/Tenant"];
        const size_t pendingCall = duringInitialRequest ? 1 : 2;
        discovery.OnListEndpoints = [&](const auto& context, const auto& request, auto& snapshot, auto&) {
            const auto call = ++calls;
            if (!duringInitialRequest && call == 1 && request.snapshot_hash().empty()) {
                snapshot.set_snapshot_hash("first");
            } else if (call == pendingCall && request.snapshot_hash() == (duringInitialRequest ? "" : "first")) {
                pending.Signal();
                while (!context.IsCancelled() && !finish.WaitT(TDuration::MilliSeconds(10))) {}
                if (context.IsCancelled()) {
                    cancelled.Signal();
                }
                return grpc::Status(grpc::StatusCode::CANCELLED, "poll cancelled");
            } else if (call == pendingCall + 1 && request.snapshot_hash().empty()) {
                reopened.Signal();
            } else {
                unexpected.Signal();
            }
            return grpc::Status::OK;
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, discovery);
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDiscoveryLongPolling(true)
            .SetDiscoveryMode(EDiscoveryMode::Async).SetDiscoveryLongPollTimeout(TDuration::Minutes(5)));
        auto metrics = std::make_shared<NMonitoring::TMetricRegistry>();
        NSolomonStatExtension::AddMetricRegistry(driver, metrics);
        auto histogram = [&](const char* sensor) {
            return metrics->HistogramRate({{"database", "/Root/Tenant"}, {"sensor", sensor}},
                NMonitoring::ExplicitHistogram({NMonitoring::HISTOGRAM_INF_BOUND}));
        };
        auto* latency = histogram("Request/Latency");
        auto* resultSize = histogram("Request/ResultSize");
        std::atomic_int providerCount{0};
        auto credentials = std::make_shared<TCountingCredentialsProviderFactory>(providerCount);
        auto settings = TClientSettings().Database("/Root/Tenant").CredentialsProviderFactory(credentials);
        std::shared_ptr<ICoreFacility> facility;
        Y_DEFER { finish.Signal(); };
        {
            TTableClient client(driver, settings);
            UNIT_ASSERT(pending.WaitT(TDuration::Seconds(10)));
            // Keep an internal reference alive as a credential operation may do at completion.
            facility = credentials->Facility.lock();
            UNIT_ASSERT(facility);
        }
        TTableClient replacement(driver, settings);
        UNIT_ASSERT(reopened.WaitT(TDuration::Seconds(3)));
        UNIT_ASSERT_VALUES_EQUAL(providerCount.load(), 2);
        UNIT_ASSERT(cancelled.WaitT(TDuration::Seconds(3)));
        UNIT_ASSERT(!unexpected.WaitT(TDuration::MilliSeconds(300)));
        driver.Stop(true);
        UNIT_ASSERT_VALUES_EQUAL(metrics->Rate({{"database", "/Root/Tenant"}, {"sensor", "Discovery/FailedTransportError"}})->Get(), 0);
        UNIT_ASSERT_VALUES_EQUAL(metrics->Rate({{"database", "/Root/Tenant"}, {"sensor", "Request/FailedTransportError"}})->Get(), 0);
        UNIT_ASSERT_VALUES_EQUAL(metrics->Rate({{"database", "/Root/Tenant"}, {"sensor", "TransportErrorsByYdbHost"}, {"YdbHost", address}})->Get(), 0);
        // Only the two ordinary snapshots contribute to query latency and size.
        UNIT_ASSERT_VALUES_EQUAL(latency->TakeSnapshot()->Value(0), 2);
        UNIT_ASSERT_VALUES_EQUAL(resultSize->TakeSnapshot()->Value(0), 2);
    }

    Y_UNIT_TEST(AbandonedDatabaseDoesNotRenewDiscovery) {
        CheckAbandonedDatabaseDiscovery(false);
        CheckAbandonedDatabaseDiscovery(true);
    }

    void CheckLongPollRecovery(Ydb::StatusIds::StatusCode status) {
        const bool keepsEndpoints = status == Ydb::StatusIds::UNAVAILABLE;
        for (auto mode : {EDiscoveryMode::Sync, EDiscoveryMode::Async}) {
            TPortManager ports;
            TMockTableService table;
            const auto tablePort = ports.GetPort();
            // The retained endpoint makes any discovery penalty visible in BadRatio.
            const auto discoveryPort = keepsEndpoints ? tablePort : ports.GetPort();
            const std::string address = TStringBuilder() << "127.0.0.1:" << discoveryPort;
            auto metrics = std::make_shared<NMonitoring::TMetricRegistry>();
            auto* badRatio = metrics->IntGauge({{"database", "/Root"}, {"sensor", "Endpoints/BadRatio"}});

            TManualEvent initial, releaseInitial, pending, resume, restore, legacyReply, unexpectedPoll;
            std::atomic_int calls = 0;
            TMockDiscoveryService discovery;
            auto* endpoint = discovery.MockResults["/Root"].add_endpoints();
            endpoint->set_address("127.0.0.1");
            endpoint->set_port(tablePort);
            discovery.OnListEndpoints = [&](const auto& context, const auto& request, auto& snapshot, auto& operation) {
                const size_t call = ++calls;
                const char* hashes[] = {"", "initial", keepsEndpoints ? "" : "empty", keepsEndpoints ? "restored" : "empty", "restored"};
                if (call > std::size(hashes) || request.snapshot_hash() != hashes[call - 1]) {
                    unexpectedPoll.Signal();
                }
                if (call == 1) {
                    if (mode == EDiscoveryMode::Async) {
                        initial.Signal();
                        releaseInitial.WaitT(TDuration::Seconds(10));
                    }
                    snapshot.set_snapshot_hash("initial");
                } else if (call == 2) {
                    const auto remaining = context.deadline() - std::chrono::system_clock::now();
                    if (remaining < std::chrono::minutes(4) || remaining > std::chrono::seconds(301)) {
                        unexpectedPoll.Signal();
                    }
                    operation.set_status(status);
                    if (status == Ydb::StatusIds::SUCCESS) {
                        snapshot.clear_endpoints();
                        snapshot.set_snapshot_hash("empty");
                    }
                } else if (call == 3) {
                    pending.Signal();
                    resume.WaitT(TDuration::Seconds(10));
                }
                if (call == (keepsEndpoints ? 4u : 3u)) {
                    return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "long poll expired");
                } else if (call == (keepsEndpoints ? 3u : 4u)) {
                    restore.WaitT(TDuration::Seconds(10));
                    snapshot.set_snapshot_hash("restored");
                } else if (call == 5) {
                    if (badRatio->Get() != 0) {
                        unexpectedPoll.Signal();
                    }
                    legacyReply.Signal(); // The server returns endpoints without a hash.
                }
                return grpc::Status::OK;
            };
            auto server = keepsEndpoints ? StartGrpcServer(address, discovery, table) : StartGrpcServer(address, discovery);
            auto tableServer = keepsEndpoints ? nullptr : StartGrpcServer(TStringBuilder() << "127.0.0.1:" << tablePort, table);
            const size_t queueLimit = keepsEndpoints ? 1 : 0;
            TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root").SetDiscoveryMode(mode)
                .SetDiscoveryLongPolling(true).SetDiscoveryLongPollTimeout(TDuration::Minutes(5)).SetMaxQueuedRequests(queueLimit));
            NSolomonStatExtension::AddMetricRegistry(driver, metrics);
            TTableClient client(driver);
            Y_DEFER { releaseInitial.Signal(); resume.Signal(); restore.Signal(); };

            TAsyncCreateSessionResult initialSession;
            if (mode == EDiscoveryMode::Async) {
                UNIT_ASSERT(initial.WaitT(TDuration::Seconds(10)));
                if (queueLimit) {
                    initialSession = client.CreateSession();
                }
                UNIT_ASSERT_VALUES_EQUAL(client.CreateSession().GetValue(TDuration::Seconds(2)).GetStatus(), EStatus::CLIENT_LIMITS_REACHED);
                releaseInitial.Signal();
                if (initialSession.Initialized()) {
                    UNIT_ASSERT(initialSession.GetValue(TDuration::Seconds(10)).IsSuccess());
                }
            }

            UNIT_ASSERT(pending.WaitT(TDuration::Seconds(10)));
            auto session = client.CreateSession(TCreateSessionSettings().ClientTimeout(TDuration::Seconds(2)));
            UNIT_ASSERT_VALUES_EQUAL(session.GetValue(TDuration::Seconds(3)).GetStatus(), keepsEndpoints ? EStatus::SUCCESS : EStatus::UNAVAILABLE);
            resume.Signal();
            restore.Signal();
            UNIT_ASSERT(legacyReply.WaitT(TDuration::Seconds(10)));
            UNIT_ASSERT(!unexpectedPoll.WaitT(TDuration::MilliSeconds(500)));
            UNIT_ASSERT_VALUES_EQUAL(metrics->Rate({{"database", "/Root"}, {"sensor", "Request/FailedTransportError"}})->Get(), 0);
            UNIT_ASSERT_VALUES_EQUAL(metrics->Rate({{"database", "/Root"}, {"sensor", "TransportErrorsByYdbHost"}, {"YdbHost", address}})->Get(), 0);
            UNIT_ASSERT(client.CreateSession().GetValueSync().IsSuccess());
        }
    }

    Y_UNIT_TEST(LongPollAfterEmptyList) {
        CheckLongPollRecovery(Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(LongPollUnavailableKeepsEndpoints) {
        CheckLongPollRecovery(Ydb::StatusIds::UNAVAILABLE);
    }

    Y_UNIT_TEST(LongPollRestoresEndpointWithoutBoardChanges) {
        TPortManager ports;
        const auto preferredPort = ports.GetPort(), fallbackPort = ports.GetPort();
        const auto address = [](auto port) -> std::string { return TStringBuilder() << "127.0.0.1:" << port; };
        TMockDiscoveryService discovery;
        for (auto port : {preferredPort, fallbackPort}) {
            auto* endpoint = discovery.MockResults["/Root"].add_endpoints();
            endpoint->set_address("127.0.0.1");
            endpoint->set_port(port);
            endpoint->set_load_factor(port == preferredPort ? -1 : 1);
        }
        TManualEvent pending, release;
        std::atomic_uint calls = 0;
        discovery.OnListEndpoints = [&](const auto&, const auto& request, auto& snapshot, auto&) {
            ++calls;
            if (request.snapshot_hash().empty()) {
                snapshot.set_snapshot_hash("same");
            } else {
                pending.Signal();
                release.WaitT(TDuration::Minutes(2));
            }
            return grpc::Status::OK;
        };
        TMockTableService fallback, preferred;
        preferred.SessionId = "preferred-session";
        auto server = StartGrpcServer(address(fallbackPort), discovery, fallback);
        auto metrics = std::make_shared<NMonitoring::TMetricRegistry>();
        auto* bad = metrics->IntGauge({{"database", "/Root"}, {"sensor", "Endpoints/BadRatio"}});
        TDriver driver(TDriverConfig().SetEndpoint(address(fallbackPort)).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Sync)
            .SetDiscoveryLongPolling(true).SetDiscoveryLongPollTimeout(TDuration::Minutes(5)));
        NSolomonStatExtension::AddMetricRegistry(driver, metrics);
        TTableClient client(driver);
        Y_DEFER { release.Signal(); };
        UNIT_ASSERT(pending.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(client.CreateSession().GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(bad->Get(), 50);
        auto recovered = StartGrpcServer(address(preferredPort), preferred);
        auto fallbackSession = client.CreateSession().GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(fallbackSession.GetSession().GetId(), fallback.SessionId);
        const auto until = TInstant::Now() + TDuration::Seconds(80);
        while (bad->Get() && TInstant::Now() < until) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        UNIT_ASSERT_VALUES_EQUAL(bad->Get(), 0);
        UNIT_ASSERT_VALUES_EQUAL(client.CreateSession().GetValue(TDuration::Seconds(10)).GetSession().GetId(), preferred.SessionId);
        UNIT_ASSERT_VALUES_EQUAL(calls.load(), 2);
    }

    Y_UNIT_TEST(UsingIpAddresses) {
        TPortManager pm;

        // Start our mock table service
        TMockTableService tableService;
        ui16 tablePort = pm.GetPort();
        auto tableServer = StartGrpcServer(
                TStringBuilder() << "127.0.0.1:" << tablePort,
                tableService);

        // Start our mock discovery service
        TMockDiscoveryService discoveryService;
        {
            auto& dbResult = discoveryService.MockResults["/Root/My/DB"];
            auto* endpoint = dbResult.add_endpoints();
            endpoint->set_address("this.dns.name.is.not.reachable");
            endpoint->set_port(tablePort);
            endpoint->add_ip_v4("127.0.0.1");
        }
        ui16 discoveryPort = pm.GetPort();
        auto discoveryServer = StartGrpcServer(
                TStringBuilder() << "0.0.0.0:" << discoveryPort,
                discoveryService);

        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint(TStringBuilder() << "localhost:" << discoveryPort)
                .SetDatabase("/Root/My/DB")
                .SetTraceProvider(std::make_shared<NTests::TFakeTraceProvider>())
                .SetMetricRegistry(std::make_shared<NTests::TFakeMetricRegistry>())
                .AppendBuildInfo("test-client/1.2.3"));
        auto client = NTable::TTableClient(driver);
        auto sessionFuture = client.CreateSession();

        UNIT_ASSERT(sessionFuture.Wait(TDuration::Seconds(10)));
        auto sessionResult = sessionFuture.ExtractValueSync();
        UNIT_ASSERT(sessionResult.IsSuccess());
        auto session = sessionResult.GetSession();
        UNIT_ASSERT_VALUES_EQUAL(session.GetId(), "my-session-id");

        const auto baseBuildInfo = "ydb-cpp-sdk/" + GetSdkSemver();
        UNIT_ASSERT_VALUES_EQUAL(
            discoveryService.BuildInfo,
            baseBuildInfo
                + " ydb-sdk-tracing/" + std::string(NObservability::kTracingChainVersion)
                + " ydb-sdk-metrics/" + std::string(NObservability::kMetricsChainVersion)
                + ";test-client/1.2.3");
        UNIT_ASSERT_VALUES_EQUAL(tableService.BuildInfo, baseBuildInfo + ";test-client/1.2.3");
    }

    Y_UNIT_TEST(WithoutDiscoveryDriverLevel) {
        TPortManager pm;

        // Start our mock table service
        TMockTableService tableService;
        ui16 tablePort = pm.GetPort();
        auto tableServer = StartGrpcServer(
                TStringBuilder() << "127.0.0.1:" << tablePort,
                tableService);

        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint(TStringBuilder() << "localhost:" << tablePort)
                .SetDiscoveryMode(EDiscoveryMode::Off)
                .SetDatabase("/Root/My/DB"));
        auto client = NTable::TTableClient(driver);
        auto sessionFuture = client.CreateSession();

        UNIT_ASSERT(sessionFuture.Wait(TDuration::Seconds(10)));
        auto sessionResult = sessionFuture.ExtractValueSync();
        UNIT_ASSERT(sessionResult.IsSuccess());
        auto session = sessionResult.GetSession();
        UNIT_ASSERT_VALUES_EQUAL(session.GetId(), "my-session-id");
    }

    Y_UNIT_TEST(WithoutDiscoveryClientLevel) {
        TPortManager pm;

        // Start our mock table service
        TMockTableService tableService;
        ui16 tablePort = pm.GetPort();
        auto tableServer = StartGrpcServer(
                TStringBuilder() << "127.0.0.1:" << tablePort,
                tableService);

        auto driver = TDriver(
            TDriverConfig()
                .SetEndpoint(TStringBuilder() << "localhost:" << tablePort)
                .SetDatabase("/Root/My/DB"));
        auto client = NTable::TTableClient(driver, TClientSettings().DiscoveryMode(EDiscoveryMode::Off));
        auto sessionFuture = client.CreateSession();

        UNIT_ASSERT(sessionFuture.Wait(TDuration::Seconds(10)));
        auto sessionResult = sessionFuture.ExtractValueSync();
        UNIT_ASSERT(sessionResult.IsSuccess());
        auto session = sessionResult.GetSession();
        UNIT_ASSERT_VALUES_EQUAL(session.GetId(), "my-session-id");
    }

}
