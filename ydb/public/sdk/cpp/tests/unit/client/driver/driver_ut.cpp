#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/oidc/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/exceptions/exceptions.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/type_switcher.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_common.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/common/fake_trace_provider.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/executor/executor_impl.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/sdk_runtime/runtime.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/api/grpc/ydb_coordination_v1.grpc.pb.h>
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
#include <mutex>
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
            {
                std::lock_guard guard(MetadataLock_);
                BuildInfo = ReadBuildInfo(context);
                const auto& metadata = context->client_metadata();
                if (const auto it = metadata.find(YDB_AUTH_TICKET_HEADER); it != metadata.end()) {
                    AuthTicket.assign(it->second.data(), it->second.length());
                }
            }

            std::cerr << "ListEndpoints: " << request->ShortDebugString() << std::endl;

            const auto* result = MapFindPtr(MockResults, request->database());
            Y_ABORT_UNLESS(result, "Mock service doesn't have a result for database '%s'", request->database().c_str());

            auto* op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);
            auto status = OnListEndpoints ? OnListEndpoints(*request, *context) : grpc::Status::OK;
            if (status.ok()) {
                op->mutable_result()->PackFrom(SelectSnapshot ? SelectSnapshot(*request, *context) : *result);
            }
            return status;
        }

        std::function<grpc::Status(const Ydb::Discovery::ListEndpointsRequest&, const grpc::ServerContext&)> OnListEndpoints;
        std::function<const Ydb::Discovery::ListEndpointsResult&(const Ydb::Discovery::ListEndpointsRequest&, const grpc::ServerContext&)> SelectSnapshot;
        // From database name to result
        std::unordered_map<std::string, Ydb::Discovery::ListEndpointsResult> MockResults;
        std::string BuildInfo;
        std::string AuthTicket;

    private:
        std::mutex MetadataLock_;
    };

    class TMockTableService : public Ydb::Table::V1::TableService::Service {
    public:
        grpc::Status StreamExecuteScanQuery(grpc::ServerContext*, const Ydb::Table::ExecuteScanQueryRequest*,
                                            grpc::ServerWriter<Ydb::Table::ExecuteScanQueryPartialResponse>*) override {
            FirstRead.TrySetValue();
            if (!SessionStarted.GetFuture().Wait(TDuration::Seconds(10))) {
                return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "timed out waiting for CreateSession");
            }
            return grpc::Status::OK;
        }

        NThreading::TPromise<void> FirstRead = NThreading::NewPromise<void>();
        NThreading::TPromise<void> SessionStarted = NThreading::NewPromise<void>();
        NThreading::TPromise<void> FirstSession;

        grpc::Status CreateSession(
                grpc::ServerContext* context,
                const Ydb::Table::CreateSessionRequest* request,
                Ydb::Table::CreateSessionResponse* response) override
        {
            if (FirstSession.Initialized() && FirstSession.TrySetValue()) {
                SessionStarted.GetFuture().Wait(TDuration::Seconds(10));
                return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "test RPC released");
            }
            BuildInfo = ReadBuildInfo(context);
            SessionStarted.TrySetValue();

            std::cerr << "CreateSession: " << request->ShortDebugString() << std::endl;

            Ydb::Table::CreateSessionResult result;
            result.set_session_id("my-session-id");

            auto* op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);
            op->mutable_result()->PackFrom(result);
            return grpc::Status::OK;
        }

        std::string BuildInfo;
    };

    template<class TService>
    std::unique_ptr<grpc::Server> StartGrpcServer(const std::string& address, TService& service) {
        grpc::ServerBuilder builder;
        builder.AddListeningPort(TStringType{address}, grpc::InsecureServerCredentials());
        builder.RegisterService(&service);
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

        std::string GetClientIdentity() const override {
            return "same-credentials";
        }

    private:
        std::atomic_int& ProviderCount_;
    };

    class TDeferredAuthProvider final : public ICredentialsProvider {
    public:
        TDeferredAuthProvider()
            : AuthInfo_(NThreading::NewPromise<std::string>())
        {}

        std::string GetAuthInfo() const override {
            throw TAuthenticationError("Synchronous credentials access");
        }

        NThreading::TFuture<std::string> GetAuthInfoAsync() const override {
            return AuthInfo_.GetFuture();
        }

        bool IsValid() const override {
            return true;
        }

        void SetReady() {
            AuthInfo_.SetValue("token");
        }

    private:
        NThreading::TPromise<std::string> AuthInfo_;
    };

    class TDeferredCredentialsFactory final : public ICredentialsProviderFactory {
    public:
        TDeferredCredentialsFactory()
            : Provider_(std::make_shared<TDeferredAuthProvider>())
        {}

        TCredentialsProviderPtr CreateProvider() const override {
            return Provider_;
        }

        void SetReady() {
            Provider_->SetReady();
        }

    private:
        std::shared_ptr<TDeferredAuthProvider> Provider_;
    };

} // namespace

Y_UNIT_TEST_SUITE(SdkRuntimeTest) {
    Y_UNIT_TEST(StopExecutorFromOwnWorker) {
        auto executor = CreateThreadPoolExecutor(1);
        executor->Start();
        auto returned = NThreading::NewPromise();
        executor->Post([executor, returned]() mutable {
            executor->Stop();
            returned.SetValue();
        });
        UNIT_ASSERT(returned.GetFuture().Wait(TDuration::Seconds(10)));
        executor->Stop();
    }

    Y_UNIT_TEST(SharedExecutorStopsOnce) {
        struct TPool final : TFakeThreadPool {
            void Stop() noexcept override { ++Stops; }
            int Stops = 0;
        };
        auto pool = std::make_shared<TPool>();
        auto executor = std::make_shared<TThreadPoolExecutor>(pool, 1, 0);
        executor->Stop();
        UNIT_ASSERT_VALUES_EQUAL(pool->Stops, 0);
        auto config = TDriverConfig().SetEndpoint("localhost:1").SetDiscoveryMode(EDiscoveryMode::Off).SetExecutor(executor);
        TDriver first(config);
        TDriver second(config);
        first.Stop(true);
        second.Stop(true);
        UNIT_ASSERT_VALUES_EQUAL(pool->Stops, 1);
    }

    void CheckStopFromPool(bool external, bool wait) {
        IExecutor::TPtr executor;
        if (external) {
            auto pool = std::make_shared<TThreadPool>();
            pool->Start(1);
            executor = std::make_shared<TThreadPoolExecutor>(pool);
        } else {
            executor = CreateThreadPoolExecutor(1);
        }
        TDriver driver(TDriverConfig().SetEndpoint("localhost:1").SetDiscoveryMode(EDiscoveryMode::Off).SetExecutor(executor));
        auto connections = CreateInternalInterface(driver);
        auto context = connections->CreateContext();
        auto guard = connections->GetCallbackGuardFactory()();
        UNIT_ASSERT(guard->IsEntered());

        // Keep another callback active until we know whether Stop cancelled the driver before returning.
        auto cancelledFirst = NThreading::NewPromise<bool>();
        auto returned = NThreading::NewPromise();
        context->SubscribeCancel([cancelledFirst]() mutable { cancelledFirst.TrySetValue(true); });
        executor->Post([driver, wait, cancelledFirst, returned]() mutable {
            driver.Stop(wait);
            cancelledFirst.TrySetValue(false);
            returned.SetValue();
        });
        const auto timeout = TDuration::Seconds(10);
        UNIT_ASSERT(cancelledFirst.GetFuture().GetValue(timeout));
        context.reset();
        if (external && wait) {
            UNIT_ASSERT(!returned.GetFuture().HasValue());
        } else {
            UNIT_ASSERT(returned.GetFuture().Wait(timeout));
        }
        guard.reset();
        UNIT_ASSERT(returned.GetFuture().Wait(timeout));
        driver.Stop(true);
    }

    Y_UNIT_TEST(StopWaitsFromExternalPool) {
        CheckStopFromPool(/*external=*/true, /*wait=*/true);
    }

    Y_UNIT_TEST(StopWithoutWaitCancelsFromExternalPool) {
        CheckStopFromPool(/*external=*/true, /*wait=*/false);
    }

    Y_UNIT_TEST(StopFromSharedResponsePool) {
        CheckStopFromPool(/*external=*/false, /*wait=*/true);
    }

    Y_UNIT_TEST(StopWithoutWaitCancelsFromOwnedPool) {
        CheckStopFromPool(/*external=*/false, /*wait=*/false);
    }

    void CheckCrossPoolShutdown(bool withDrivers) {
        auto first = CreateThreadPoolExecutor(1);
        auto second = CreateThreadPoolExecutor(1);
        first->Start();
        second->Start();
        auto start = NThreading::NewPromise();
        auto release = [&](const IExecutor::TPtr& worker, const IExecutor::TPtr& other) {
            std::shared_ptr<void> owner = other;
            if (withDrivers) {
                owner = std::make_shared<TDriver>(TDriverConfig().SetEndpoint("localhost:1")
                    .SetDiscoveryMode(EDiscoveryMode::Off).SetExecutor(other));
            }
            auto done = NThreading::NewPromise();
            worker->Post([start, owner = std::move(owner), done]() mutable {
                start.GetFuture().Wait();
                owner.reset();
                done.SetValue();
            });
            return done.GetFuture();
        };
        auto a = release(first, second);
        auto b = release(second, first);
        first.reset();
        second.reset();
        start.SetValue();
        UNIT_ASSERT(a.Wait(TDuration::Seconds(10)));
        UNIT_ASSERT(b.Wait(TDuration::Seconds(10)));
    }

    Y_UNIT_TEST(ReleaseDriversOnEachOthersResponsePools) {
        CheckCrossPoolShutdown(true);
    }

    Y_UNIT_TEST(ReleaseExecutorsOnEachOthersWorkers) {
        CheckCrossPoolShutdown(false);
    }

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
        // The final future can be ready before the SDK callback releases its client.
        driver.Stop(true);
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

    Y_UNIT_TEST(DiscoveryLongPolling) {
        const auto check = [](bool advertiseHash) {
            TPortManager ports;
            TMockDiscoveryService service;
            const auto port = ports.GetPort();
            const auto address = TStringBuilder() << "127.0.0.1:" << port;
            auto& snapshot = service.MockResults["/Root"];
            auto* endpoint = snapshot.add_endpoints();
            endpoint->set_address("127.0.0.1");
            endpoint->set_port(port);
            if (advertiseHash) {
                snapshot.set_snapshot_hash("initial");
            }

            constexpr unsigned expectedPolls = 6;
            std::atomic_uint initial = 0, polls = 0;
            std::atomic<double> pollTimeoutSeconds = 0;
            using TClock = std::chrono::steady_clock;
            std::atomic<TClock::time_point> firstPoll;
            std::atomic<TClock::duration> pollSpan;
            TManualEvent renewed, afterWithdrawal;
            service.OnListEndpoints = [&](const auto& request, const auto& context) {
                if (renewed.WaitT(TDuration::Zero())) {
                    afterWithdrawal.Signal();
                }
                const auto& hash = request.snapshot_hash();
                if (hash.empty()) {
                    ++initial;
                } else if (hash != snapshot.snapshot_hash()) {
                    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "stale snapshot hash");
                } else {
                    const auto poll = ++polls;
                    const auto now = TClock::now();
                    if (poll == 1) {
                        pollTimeoutSeconds = std::chrono::duration<double>(context.deadline() - std::chrono::system_clock::now()).count();
                        firstPoll = now;
                    }
                    if (poll == expectedPolls) {
                        pollSpan = now - firstPoll.load();
                        snapshot.clear_snapshot_hash();
                        renewed.Signal();
                    } else {
                        snapshot.set_snapshot_hash(hash == "initial" ? "changed" : "initial");
                    }
                }
                return grpc::Status::OK;
            };
            auto server = StartGrpcServer(address, service);
            TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Sync));
            const bool expectPoll = advertiseHash;
            UNIT_ASSERT_VALUES_EQUAL(renewed.WaitT(TDuration::Seconds(expectPoll ? 10 : 1)), expectPoll);
            if (expectPoll) {
                UNIT_ASSERT_DOUBLES_EQUAL(pollTimeoutSeconds.load(), 60.0, 5.0);
                // Five 250 ms start intervals, with slack for transport and scheduling jitter.
                UNIT_ASSERT_GE(std::chrono::duration_cast<std::chrono::milliseconds>(pollSpan.load()).count(), 1100);
                UNIT_ASSERT(!afterWithdrawal.WaitT(TDuration::Seconds(1)));
            }
            UNIT_ASSERT_VALUES_EQUAL(initial.load(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(polls.load(), expectPoll ? expectedPolls : 0u);
        };
        check(true);
        check(false);
    }

    Y_UNIT_TEST(LongPollRecoveryWithEmptyPool) {
        TPortManager ports;
        TMockTableService table;
        const auto tablePort = ports.GetPort();
        auto tableServer = StartGrpcServer(TStringBuilder() << "127.0.0.1:" << tablePort, table);
        TManualEvent pollStarted, releasePoll, refreshStarted, releaseRefresh, secondFailure, unexpectedRequest, sessionCompleted;
        std::atomic_uint fullRequests = 0, polls = 0;
        TMockDiscoveryService discovery;
        auto& snapshot = discovery.MockResults["/Root"];
        snapshot.set_snapshot_hash("empty");
        discovery.OnListEndpoints = [&](const auto& request, const auto&) {
            if (!request.snapshot_hash().empty()) {
                switch (++polls) {
                    case 1:
                        pollStarted.Signal();
                        releasePoll.WaitI();
                        return grpc::Status(grpc::StatusCode::CANCELLED, "poll superseded");
                    case 2:
                        break;
                    case 3:
                        secondFailure.Signal();
                        return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "early proxy deadline");
                    default:
                        unexpectedRequest.Signal();
                }
                return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "early proxy deadline");
            }
            const auto fullRequest = ++fullRequests;
            if (fullRequest == 2) {
                refreshStarted.Signal();
                releaseRefresh.WaitI();
            }
            if (fullRequest == 3) {
                sessionCompleted.WaitI();
                snapshot.clear_endpoints();
            } else if (fullRequest == 2 || fullRequest == 4) {
                snapshot.set_snapshot_hash(fullRequest == 2 ? "restored" : "");
                auto* endpoint = snapshot.add_endpoints();
                endpoint->set_address("127.0.0.1");
                endpoint->set_port(tablePort);
            } else if (fullRequest > 4) {
                unexpectedRequest.Signal();
            }
            return grpc::Status::OK;
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, discovery);
        static thread_local bool submittingToFullQueue = false;
        struct TProbeExecutor : IExecutor {
            IExecutor::TPtr Pool = CreateThreadPoolExecutor(1, 1);
            void DoStart() override { Pool->Start(); }
            void Stop() override { Pool->Stop(); }
            bool IsAsync() const override { return true; }
            void Post(TFunction&& f) override {
                Y_ENSURE(!submittingToFullQueue, "Response worker posted to its own full queue");
                Pool->Post(std::move(f));
            }
        };
        auto executor = std::make_shared<TProbeExecutor>();
        TDriver driver(TDriverConfig().SetExecutor(executor).SetEndpoint(address).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Async).SetMaxQueuedRequests(1));
        TTableClient client(driver);
        const auto connections = CreateInternalInterface(driver);
        const auto state = connections->GetDriverState({}, {}, {}, {}, {});
        Y_DEFER {
            releasePoll.Signal();
            releaseRefresh.Signal();
            sessionCompleted.Signal();
        };
        UNIT_ASSERT(pollStarted.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(state->DiscoveryCompleted().Wait(TDuration::Seconds(3)));
        auto submit = std::make_shared<std::packaged_task<std::array<TAsyncCreateSessionResult, 2>()>>(
            [client, executor]() mutable {
                executor->Post([] {}); // Occupy the only queue slot until this callback returns.
                submittingToFullQueue = true;
                Y_DEFER { submittingToFullQueue = false; };
                return std::array{client.CreateSession(), client.CreateSession()};
            });
        auto submitted = submit->get_future();
        executor->Post([submit] { (*submit)(); });
        UNIT_ASSERT(submitted.wait_for(std::chrono::seconds(3)) == std::future_status::ready);
        for (auto& result : submitted.get()) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue(TDuration::Seconds(3)).GetStatus(), EStatus::UNAVAILABLE);
        }

        state->RefreshDiscovery();
        UNIT_ASSERT(refreshStarted.WaitT(TDuration::Seconds(10)));
        releasePoll.Signal();
        const auto refresh = state->RequestDiscovery();
        UNIT_ASSERT(refresh.Initialized());
        auto session = client.CreateSession();
        releaseRefresh.Signal();
        UNIT_ASSERT(session.GetValue(TDuration::Seconds(3)).IsSuccess());
        sessionCompleted.Signal();
        UNIT_ASSERT(secondFailure.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(!unexpectedRequest.WaitT(TDuration::Seconds(2)));
        UNIT_ASSERT(client.CreateSession().GetValue(TDuration::Seconds(3)).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(fullRequests.load(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(polls.load(), 3u);
    }

    Y_UNIT_TEST(NestedRequestAfterFailedDiscovery) {
        TPortManager ports;
        TManualEvent started, release;
        TMockDiscoveryService discovery;
        discovery.MockResults["/Root"];
        discovery.OnListEndpoints = [&](const auto&, const auto&) {
            started.Signal();
            release.WaitI();
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "discovery unavailable");
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, discovery);
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Async).SetClientThreadsNum(2));
        TTableClient client(driver);
        Y_DEFER { release.Signal(); };
        UNIT_ASSERT(started.WaitT(TDuration::Seconds(5)));
        auto nested = client.CreateSession().Apply([client](const auto& result) mutable {
            UNIT_ASSERT_VALUES_EQUAL(result.GetValue().GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
            return client.CreateSession().GetValue(TDuration::Seconds(3)).GetStatus();
        });
        release.Signal();
        UNIT_ASSERT_VALUES_EQUAL(nested.GetValue(TDuration::Seconds(5)), EStatus::TRANSPORT_UNAVAILABLE);
    }

    Y_UNIT_TEST(DiscoveryReadinessPrecedesQueuedRequests) {
        for (const bool cancel : {false, true}) {
            TPortManager ports;
            TManualEvent started, release;
            TMockDiscoveryService discovery;
            discovery.MockResults["/Root"];
            discovery.OnListEndpoints = [&](const auto&, const auto&) {
                started.Signal();
                release.WaitI();
                return grpc::Status(grpc::StatusCode::UNAVAILABLE, "discovery unavailable");
            };
            const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
            auto server = StartGrpcServer(address, discovery);
            TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root")
                .SetDiscoveryMode(EDiscoveryMode::Async).SetClientThreadsNum(1));
            TTableClient client(driver);
            Y_DEFER { release.Signal(); };
            UNIT_ASSERT(started.WaitT(TDuration::Seconds(5)));

            auto state = CreateInternalInterface(driver)->GetDriverState({}, {}, {}, {}, {});
            auto queued = client.CreateSession().Apply([ready = state->DiscoveryCompleted()](const auto& result) {
                UNIT_ASSERT(ready.HasValue());
                return result.GetValue().GetStatus();
            });
            if (cancel) {
                driver.Stop(true);
            } else {
                release.Signal();
            }
            UNIT_ASSERT_VALUES_EQUAL(queued.GetValue(TDuration::Seconds(5)),
                cancel ? EStatus::CLIENT_CANCELLED : EStatus::TRANSPORT_UNAVAILABLE);
        }
    }

    Y_UNIT_TEST(OffDiscoveryRefreshDiscardsCancelledSnapshot) {
        struct TPausedExecutor : IExecutor {
            TManualEvent Posted, Resume;
            void DoStart() override {}
            void Stop() override {}
            bool IsAsync() const override { return false; }
            void Post(TFunction&& f) override {
                Posted.Signal();
                Resume.WaitI();
                f();
            }
        };
        auto executor = std::make_shared<TPausedExecutor>();
        TPortManager ports;
        const auto port = ports.GetPort();
        const std::string address = TStringBuilder() << "127.0.0.1:" << port;
        TMockDiscoveryService discovery;
        auto* endpoint = discovery.MockResults["/Root"].add_endpoints();
        endpoint->set_address("127.0.0.1");
        endpoint->set_port(port);
        auto server = StartGrpcServer(address, discovery);
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Off).SetExecutor(executor));
        auto state = CreateInternalInterface(driver)->GetDriverState({}, {}, {}, {}, {});
        Y_DEFER { executor->Resume.Signal(); };
        state->RefreshDiscovery();
        UNIT_ASSERT(executor->Posted.WaitT(TDuration::Seconds(5)));

        driver.Stop(false);
        executor->Resume.Signal();
        driver.Stop(true);
        UNIT_ASSERT(state->GetEndpoint().empty());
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

Y_UNIT_TEST_SUITE(ChannelRetirement) {
    Y_UNIT_TEST(EndpointRetiredBeforeCallStarts) {
        struct TRetireAtCallStart : NYdbGrpc::IQueueClientContext, std::enable_shared_from_this<TRetireAtCallStart> {
            NYdbGrpc::IQueueClientContextPtr Inner;
            std::shared_ptr<std::stop_source> EndpointStop;
            NThreading::TFuture<NYdbGrpc::TGrpcStatus> Result;

            NYdbGrpc::IQueueClientContextPtr CreateContext() override { return shared_from_this(); }
            bool IsCancelled() const override { return Inner->IsCancelled(); }
            bool Cancel() override { return Inner->Cancel(); }
            grpc::CompletionQueue* CompletionQueue() override {
                EndpointStop->request_stop();
                return Inner->CompletionQueue();
            }
            void SubscribeCancel(std::function<void()> callback) override {
                if (EndpointStop->stop_requested()) {
                    // Let an already-started RPC finish before admitting a late cancellation hook.
                    UNIT_ASSERT(Result.Wait(TDuration::Seconds(5)));
                }
                Inner->SubscribeCancel(std::move(callback));
            }
        };
        using TService = Ydb::Table::V1::TableService;
        using TRequest = Ydb::Table::CreateSessionRequest;
        using TResponse = Ydb::Table::CreateSessionResponse;
        const auto wait = TDuration::Seconds(5);
        TPortManager ports;
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        TMockTableService table;
        auto server = StartGrpcServer(address, table);
        NYdbGrpc::TGRpcClientLow grpcClient(1);
        const NYdbGrpc::TGRpcClientConfig config(address);
        auto connection = grpcClient.CreateGRpcServiceConnection<TService>(config);
        NYdbGrpc::TCallMeta meta;
        meta.Aux.emplace_back(YDB_SDK_BUILD_INFO_HEADER, "retirement-test");
        auto check = [&](auto& connection, auto call) {
            connection.RpcStop = std::make_shared<std::stop_source>();
            auto result = NThreading::NewPromise<NYdbGrpc::TGrpcStatus>();
            auto context = std::make_shared<TRetireAtCallStart>();
            context->Inner = grpcClient.CreateContext();
            context->EndpointStop = connection.RpcStop;
            context->Result = result.GetFuture();
            auto finish = [](auto promise) {
                return [promise](auto&& status, auto&&) mutable { promise.SetValue(std::move(status)); };
            };
            call(finish(result), context.get());
            UNIT_ASSERT_VALUES_EQUAL(result.GetFuture().GetValue(wait).GRpcStatusCode, static_cast<int>(grpc::StatusCode::CANCELLED));

            auto rejected = NThreading::NewPromise<NYdbGrpc::TGrpcStatus>();
            call(finish(rejected), static_cast<NYdbGrpc::IQueueClientContextProvider*>(nullptr));
            const auto& status = rejected.GetFuture().GetValue(wait);
            UNIT_ASSERT_VALUES_EQUAL(status.GRpcStatusCode, static_cast<int>(grpc::StatusCode::CANCELLED));
            UNIT_ASSERT_VALUES_EQUAL(status.Msg, "Endpoint removed from discovery");
        };
        check(*connection, [&](auto finish, auto* provider) {
            connection->DoRequest<TRequest, TResponse>({}, std::move(finish), &TService::Stub::AsyncCreateSession, meta, provider);
        });
        check(*connection, [&](auto finish, auto* provider) {
            connection->DoAdvancedRequest<TRequest, TResponse>({}, [finish](const auto&, auto&& status, auto&& response) mutable {
                finish(std::move(status), std::move(response));
            }, &TService::Stub::AsyncCreateSession, meta, provider);
        });
        check(*connection, [&](auto finish, auto* provider) {
            connection->DoStreamRequest<Ydb::Table::ExecuteScanQueryRequest, Ydb::Table::ExecuteScanQueryPartialResponse>(
                {}, std::move(finish), &TService::Stub::AsyncStreamExecuteScanQuery, meta, provider);
        });
        using TCoordinationService = Ydb::Coordination::V1::CoordinationService;
        auto bidi = grpcClient.CreateGRpcServiceConnection<TCoordinationService>(config);
        check(*bidi, [&](auto finish, auto* provider) {
            bidi->DoStreamRequest<Ydb::Coordination::SessionRequest, Ydb::Coordination::SessionResponse>(
                std::move(finish), &TCoordinationService::Stub::AsyncSession, meta, provider);
        });
        UNIT_ASSERT(!table.SessionStarted.GetFuture().HasValue());
        UNIT_ASSERT(!table.FirstRead.GetFuture().HasValue());
    }

    Y_UNIT_TEST(DiscoveredChannelLifetime) {
        using TService = Ydb::Table::V1::TableService;
        using TClock = std::chrono::steady_clock;
        const auto wait = TDuration::Seconds(5);
        for (int scenario : {0, 1, 2}) {
            const bool longPolling = scenario == 0;
            const bool withSibling = scenario != 2;
            const auto grace = longPolling ? TDuration::Zero() : TDuration::Seconds(2);
            TPortManager ports;
            TMockTableService table, healthy;
            table.FirstSession = NThreading::NewPromise<void>();
            TMockDiscoveryService discovery;
            auto& snapshot = discovery.MockResults["/Root"];
            auto* endpoint = snapshot.add_endpoints();
            endpoint->set_address("127.0.0.1");
            endpoint->set_port(ports.GetPort());
            endpoint->set_node_id(1);
            auto fallback = snapshot;
            fallback.mutable_endpoints(0)->set_port(ports.GetPort());
            fallback.mutable_endpoints(0)->set_node_id(2);
            fallback.mutable_endpoints(0)->set_load_factor(1);
            *snapshot.add_endpoints() = fallback.endpoints(0);
            auto hashed = snapshot;
            if (longPolling) {
                hashed.set_snapshot_hash("other");
            }
            std::atomic_bool present = true;
            TManualEvent pollStarted;
            auto pollCancelled = NThreading::NewPromise<bool>();
            discovery.SelectSnapshot = [&](const auto& request, const auto& context) -> const auto& {
                if (!request.snapshot_hash().empty()) {
                    pollStarted.Signal();
                    const auto deadline = TClock::now() + std::chrono::seconds(30);
                    while (!context.IsCancelled() && TClock::now() < deadline) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(1));
                    }
                    pollCancelled.TrySetValue(context.IsCancelled());
                }
                const auto& metadata = context.client_metadata();
                const auto ticket = metadata.find(YDB_AUTH_TICKET_HEADER);
                if (ticket != metadata.end() && ticket->second == "other") {
                    return hashed;
                }
                return present ? snapshot : fallback;
            };
            auto tableServer = StartGrpcServer(TStringBuilder() << "127.0.0.1:" << endpoint->port(), table);
            auto healthyServer = StartGrpcServer(TStringBuilder() << "127.0.0.1:" << fallback.endpoints(0).port(), healthy);
            const auto address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
            auto discoveryServer = StartGrpcServer(address, discovery);
            TDriver defaults(TDriverConfig().SetEndpoint(address).SetAuthToken("first"));
            UNIT_ASSERT_VALUES_EQUAL(CreateInternalInterface(defaults)->GetGrpcChannelCloseTimeout(), TDuration::Max());
            TDriver secondary(defaults.GetConfig().SetGrpcChannelCloseTimeout(grace).SetSocketIdleTimeout(TDuration::Max()));
            TDriver driver(secondary.GetConfig().SetDatabase("/Root").SetUsePerChannelTcpConnection(longPolling));
            auto impl = CreateInternalInterface(driver);
            auto first = impl->GetDriverState({}, {}, {}, {}, {});
            const auto& otherDriver = longPolling ? driver : secondary;
            auto otherImpl = CreateInternalInterface(otherDriver);
            auto other = withSibling
                ? otherImpl->GetDriverState("/Root", {}, {}, {}, CreateOAuthCredentialsProviderFactory("other")) : nullptr;
            auto publish = [&](bool available) {
                present = available;
                UNIT_ASSERT(first->RequestDiscovery(true).GetValue(wait).Ok());
            };
            auto connected = NThreading::NewPromise<NYdbGrpc::IStreamRequestReadProcessor<Ydb::Table::ExecuteScanQueryPartialResponse>::TPtr>();
            impl->StartReadStream<TService, Ydb::Table::ExecuteScanQueryRequest, Ydb::Table::ExecuteScanQueryPartialResponse>({},
                [connected](TPlainStatus, auto stream) mutable { connected.SetValue(std::move(stream)); },
                &TService::Stub::AsyncStreamExecuteScanQuery, first, {});
            auto stream = connected.GetFuture().GetValue(wait);
            UNIT_ASSERT(stream);
            UNIT_ASSERT(table.FirstRead.GetFuture().Wait(wait));
            auto openStream = [](const TDriver& driver, const std::string& token = {}) {
                TClientSettings settings;
                settings.Database("/Root");
                if (!token.empty()) {
                    settings.AuthToken(token);
                }
                return TTableClient(driver, settings).StreamExecuteScanQuery("SELECT 1").ExtractValue(TDuration::Seconds(5));
            };
            std::optional<TScanQueryPartIterator> otherStream;
            if (withSibling) {
                otherStream.emplace(openStream(otherDriver, "other"));
            }
            auto finished = NThreading::NewPromise<int>();
            stream->AddFinishedCallback([finished](auto status) mutable { finished.SetValue(status.GRpcStatusCode); });
            TTableClient client(driver);
            auto attempts = std::make_shared<std::atomic_uint>(0);
            auto unary = client.RetryOperation<TCreateSessionResult>([attempts](TTableClient& tableClient) {
                ++*attempts;
                return tableClient.CreateSession();
            }, TRetryOperationSettings().Idempotent(true).MaxRetries(2));
            UNIT_ASSERT(table.FirstSession.GetFuture().Wait(wait));
            auto old = first->EndpointPool.GetEndpoint(1, true).Cancellation->Stop.get_token();
            publish(false);
            if (grace == TDuration::Zero()) {
                UNIT_ASSERT(old.stop_requested());
            }
            UNIT_ASSERT(client.CreateSession().GetValue(wait).IsSuccess());
            UNIT_ASSERT(healthy.SessionStarted.GetFuture().HasValue());
            publish(true);
            auto replacement = openStream(driver);
            UNIT_ASSERT_VALUES_EQUAL(finished.GetFuture().GetValue(wait), static_cast<int>(grpc::StatusCode::CANCELLED));
            UNIT_ASSERT_VALUES_EQUAL(unary.GetValue(wait).GetStatus(), EStatus::CLIENT_CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(attempts->load(), 1u);
            if (withSibling) {
                for (const auto* token : {"other", "new-token"}) {
                    auto shared = TTableClient(otherDriver, TClientSettings().Database("/Root").AuthToken(token)).CreateSession().GetValue(wait);
                    UNIT_ASSERT(shared.IsSuccess());
                }
            }
            auto session = client.CreateSession().GetValue(wait);
            UNIT_ASSERT(session.IsSuccess());
            UNIT_ASSERT(replacement.ReadNext().GetValue(wait).EOS());
            if (otherStream) {
                UNIT_ASSERT(otherStream->ReadNext().GetValue(wait).EOS());
            }

            UNIT_ASSERT(!longPolling || pollStarted.WaitT(wait));
            UNIT_ASSERT(!pollCancelled.GetFuture().HasValue());
            other.reset();
            UNIT_ASSERT(!longPolling || pollCancelled.GetFuture().GetValue(wait));
        }
    }
}
