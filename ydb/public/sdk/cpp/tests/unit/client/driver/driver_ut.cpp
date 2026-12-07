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
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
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
#include <mutex>
#include <thread>
#include <utility>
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
                op->mutable_result()->PackFrom(*result);
            }
            return status;
        }

        std::function<grpc::Status(const Ydb::Discovery::ListEndpointsRequest&, const grpc::ServerContext&)> OnListEndpoints;
        // From database name to result
        std::unordered_map<std::string, Ydb::Discovery::ListEndpointsResult> MockResults;
        std::string BuildInfo;
        std::string AuthTicket;

    private:
        std::mutex MetadataLock_;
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
        const auto check = [](TDriverConfig config, bool advertiseHash, TDuration expectedPollTimeout, bool expireFirstPoll = false) {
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
            TManualEvent renewed, afterWithdrawal, releasePoll;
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
                        if (expireFirstPoll) {
                            releasePoll.WaitI(); // Let the client's deadline expire.
                            return grpc::Status::CANCELLED;
                        }
                    }
                    if (poll % 2 == 1) {
                        return grpc::Status::OK; // Same snapshot hash.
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
            TDriver driver(config.SetEndpoint(address).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Sync));
            Y_DEFER { releasePoll.Signal(); };
            const bool expectPoll = expectedPollTimeout != TDuration::Zero();
            UNIT_ASSERT_VALUES_EQUAL(renewed.WaitT(TDuration::Seconds(expectPoll ? 10 : 1)), expectPoll);
            if (expectPoll) {
                UNIT_ASSERT_DOUBLES_EQUAL(pollTimeoutSeconds.load(), expectedPollTimeout.Seconds(), expireFirstPoll ? 1 : 5);
                // Five 250 ms start intervals, with slack for transport and scheduling jitter.
                UNIT_ASSERT_GE(std::chrono::duration_cast<std::chrono::milliseconds>(pollSpan.load()).count(), 1100);
                UNIT_ASSERT(!afterWithdrawal.WaitT(TDuration::Seconds(1)));
            }
            UNIT_ASSERT_VALUES_EQUAL(initial.load(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(polls.load(), expectPoll ? expectedPolls : 0u);
        };
        check({}, true, TDuration::Minutes(1));
        check({}, false, TDuration::Zero());
        check(TDriverConfig().SetDiscoveryLongPolling(false), true, TDuration::Zero());
        const auto timeout = TDuration::Seconds(20);
        check(TDriverConfig().SetDiscoveryLongPolling(true, timeout), true, timeout);
        const auto shortTimeout = TDuration::Seconds(2);
        check(TDriverConfig().SetDiscoveryLongPolling(true, shortTimeout), true, shortTimeout, true);
    }

    Y_UNIT_TEST(LongPollRecoveryWithEmptyPool) {
        TPortManager ports;
        class TStreamingTableService : public TMockTableService {
        public:
            TManualEvent SendPart;

            grpc::Status StreamExecuteScanQuery(grpc::ServerContext*, const Ydb::Table::ExecuteScanQueryRequest*,
                grpc::ServerWriter<Ydb::Table::ExecuteScanQueryPartialResponse>* writer) override {
                writer->SendInitialMetadata();
                SendPart.WaitI();
                Ydb::Table::ExecuteScanQueryPartialResponse part;
                part.set_status(Ydb::StatusIds::SUCCESS);
                writer->Write(part);
                return grpc::Status::OK;
            }
        } table;
        const auto tablePort = ports.GetPort();
        const std::string tableAddress = TStringBuilder() << "127.0.0.1:" << tablePort;
        auto tableServer = StartGrpcServer(tableAddress, table);
        TAutoEvent refreshStarted;
        TManualEvent pollStarted, releasePoll, releaseRefresh, backoffStarted, unexpectedRequest, refreshedAfterReadvertisement;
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
                        return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "proxy timeout");
                    case 3:
                        break;
                    case 4:
                        if (request.snapshot_hash() == "reoffered") {
                            break;
                        }
                        [[fallthrough]];
                    default:
                        unexpectedRequest.Signal();
                }
                return grpc::Status(grpc::StatusCode::UNAVAILABLE, "discovery unavailable");
            }
            const auto fullRequest = ++fullRequests;
            if (fullRequest == 2 || fullRequest == 4 || fullRequest == 6) {
                refreshStarted.Signal();
                releaseRefresh.WaitI();
            }
            if (fullRequest == 2 || fullRequest == 6) {
                snapshot.set_snapshot_hash(fullRequest == 2 ? "restored" : "reoffered");
                auto* endpoint = snapshot.add_endpoints();
                endpoint->set_address("127.0.0.1");
                endpoint->set_port(tablePort);
            } else if (fullRequest == 3) {
                snapshot.clear_endpoints();
                snapshot.set_snapshot_hash("empty");
            } else if (fullRequest == 4) {
                snapshot.clear_snapshot_hash();
            } else if (fullRequest == 7) {
                snapshot.clear_snapshot_hash();
                refreshedAfterReadvertisement.Signal();
            } else if (fullRequest > 7) {
                unexpectedRequest.Signal();
            }
            return grpc::Status::OK;
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, discovery);
        class TObservedExecutor : public IExecutor {
        public:
            TAutoEvent FirstQueued, PostingToFullQueue;
            std::thread::id FirstPoster;
            std::atomic_uint NextPost = 2;
            void DoStart() override { Pool_->Start(); }
            void Stop() override { Pool_->Stop(); }
            bool IsAsync() const override { return true; }
            void Post(TFunction&& task) override {
                const auto i = NextPost++;
                if (i == 1) {
                    PostingToFullQueue.Signal();
                }
                Pool_->Post(std::move(task));
                if (i == 0) {
                    FirstPoster = std::this_thread::get_id();
                    FirstQueued.Signal();
                }
            }
        private:
            IExecutor::TPtr Pool_ = CreateThreadPoolExecutor(1, 1);
        };
        auto executor = std::make_shared<TObservedExecutor>();
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Async).SetMaxQueuedRequests(2)
            .SetNetworkThreadsNum(1).SetExecutor(executor)
            .SetDiscoveryLongPolling(true, TDuration::Minutes(5)));
        TTableClient client(driver);
        const auto connections = CreateInternalInterface(driver);
        const auto state = connections->GetDriverState({}, {}, {}, {}, {});
        Y_DEFER {
            table.SendPart.Signal();
            releasePoll.Signal();
            releaseRefresh.Signal();
        };
        UNIT_ASSERT(pollStarted.WaitT(TDuration::Seconds(10)));
        auto cancelRequest = [&](std::shared_ptr<void> owner = {}) {
            auto context = connections->CreateContext();
            auto result = NThreading::NewPromise<std::pair<EStatus, std::thread::id>>();
            connections->Run<Ydb::Table::V1::TableService, Ydb::Table::CreateSessionRequest, Ydb::Table::CreateSessionResponse>(
                Ydb::Table::CreateSessionRequest{}, [result, owner = std::move(owner)](auto*, TPlainStatus status) mutable {
                    result.SetValue(std::pair{status.Status, std::this_thread::get_id()});
                }, &Ydb::Table::V1::TableService::Stub::AsyncCreateSession, state, {}, context);
            context->Cancel();
            return result.GetFuture();
        };
        TTableClient direct(driver, TClientSettings().DiscoveryEndpoint(tableAddress).DiscoveryMode(EDiscoveryMode::Off));
        auto checkStreamProgress = [&](auto fillQueue, auto overflowQueue) {
            table.SendPart.Reset();
            auto stream = direct.StreamExecuteScanQuery("SELECT 1").GetValue(TDuration::Seconds(3));
            UNIT_ASSERT(stream.IsSuccess());
            auto read = NThreading::NewPromise<bool>();
            connections->PostToResponseQueue([stream, read, executor, fillQueue = std::move(fillQueue)]() mutable {
                auto part = stream.ReadNext();
                executor->NextPost = 0;
                fillQueue();
                read.SetValue(part.Wait(TDuration::Seconds(5)) && part.GetValue().IsSuccess());
            });
            UNIT_ASSERT(executor->FirstQueued.WaitT(TDuration::Seconds(3)));
            overflowQueue();
            UNIT_ASSERT(executor->PostingToFullQueue.WaitT(TDuration::Seconds(3)));
            table.SendPart.Signal();
            UNIT_ASSERT_C(read.GetFuture().GetValue(TDuration::Seconds(6)), "A full response queue blocked the gRPC stream read");
        };
        auto submitted = NThreading::NewPromise<std::pair<TAsyncCreateSessionResult, std::thread::id>>();
        NThreading::TFuture<std::pair<EStatus, std::thread::id>> cancelled;
        checkStreamProgress([submitted, client]() mutable {
            submitted.SetValue(std::pair{client.CreateSession(), std::this_thread::get_id()});
        }, [&] {
            UNIT_ASSERT(executor->FirstPoster != submitted.GetFuture().GetValue(TDuration::Seconds(3)).second);
            cancelled = cancelRequest();
            UNIT_ASSERT_VALUES_EQUAL(client.CreateSession().GetValue(TDuration::Zero()).GetStatus(), EStatus::CLIENT_LIMITS_REACHED);
        });
        const auto& [nested, responseThread] = submitted.GetFuture().GetValue();
        UNIT_ASSERT_VALUES_EQUAL(nested.GetValue(TDuration::Seconds(3)).GetStatus(), EStatus::UNAVAILABLE);
        UNIT_ASSERT(cancelled.GetValue(TDuration::Seconds(3)) == std::make_pair(EStatus::CLIENT_CANCELLED, responseThread));

        connections->SetDiscoveryMutator([&](auto*, TStatus status, const auto&) {
            if (status.GetStatus() == EStatus::TRANSPORT_UNAVAILABLE && polls.load() == 3) {
                backoffStarted.Signal();
            }
            return status;
        });
        state->RefreshDiscovery();
        UNIT_ASSERT(refreshStarted.WaitT(TDuration::Seconds(10)));
        releasePoll.Signal();
        auto session = client.CreateSession();
        releaseRefresh.Signal();
        UNIT_ASSERT(session.GetValue(TDuration::Seconds(3)).IsSuccess());
        UNIT_ASSERT(backoffStarted.WaitT(TDuration::Seconds(10)));
        // Wait for the worker to finish applying the second failure to the endpoint pool.
        TManualEvent applied;
        connections->PostToResponseQueue([applied]() mutable { applied.Signal(); });
        UNIT_ASSERT(applied.WaitT(TDuration::Seconds(3)));
        UNIT_ASSERT(!unexpectedRequest.WaitT(TDuration::Seconds(2)));
        UNIT_ASSERT_VALUES_EQUAL(fullRequests.load(), 3u);
        auto checkWaiters = [&](TDuration timeout, EStatus expected) {
            releaseRefresh.Reset();
            auto timed = client.CreateSession(TCreateSessionSettings().ClientTimeout(timeout));
            auto waiting = client.CreateSession();
            UNIT_ASSERT(refreshStarted.WaitT(TDuration::Seconds(3)));
            UNIT_ASSERT_VALUES_EQUAL(timed.GetValue(TDuration::Seconds(3)).GetStatus(), EStatus::CLIENT_DEADLINE_EXCEEDED);
            auto released = NThreading::NewPromise<bool>();
            auto owner = std::shared_ptr<void>(nullptr, [released](void*) mutable {
                released.SetValue(TGRpcConnectionsImpl::IsCurrentThreadInSdkCallback());
            });
            UNIT_ASSERT(cancelRequest(std::move(owner)).GetValue(TDuration::Seconds(3)) == std::make_pair(EStatus::CLIENT_CANCELLED, responseThread));
            UNIT_ASSERT(released.GetFuture().GetValue(TDuration::Seconds(3)));
            UNIT_ASSERT(!waiting.IsReady());
            checkStreamProgress([executor] { executor->Post([] {}); }, [&] { releaseRefresh.Signal(); });
            UNIT_ASSERT_VALUES_EQUAL(waiting.GetValue(TDuration::Seconds(3)).GetStatus(), expected);
        };
        checkWaiters(TDuration::MilliSeconds(100), EStatus::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(fullRequests.load(), 4u);
        checkWaiters(TDuration::Seconds(1), EStatus::SUCCESS);
        // The new offer resumes polling and its first failure triggers a full refresh.
        UNIT_ASSERT(refreshedAfterReadvertisement.WaitT(TDuration::Seconds(3)));
        UNIT_ASSERT_VALUES_EQUAL(fullRequests.load(), 7u);
        UNIT_ASSERT_VALUES_EQUAL(polls.load(), 4u);
        UNIT_ASSERT(!unexpectedRequest.WaitT(TDuration::Zero()));
    }

    Y_UNIT_TEST(DiscoveryPollBackoffBoundary) {
        using EUpdate = TEndpointPool::EUpdate;
        TDriver driver(TDriverConfig().SetEndpoint("localhost:1").SetDiscoveryMode(EDiscoveryMode::Off));
        auto connections = CreateInternalInterface(driver);
        for (bool withdrawHash : {false, true}) {
            auto now = TDeadline::Clock::now();
            auto next = TDeadline::TimePoint::max();
            auto rpc = NThreading::NewPromise<TListEndpointsResult>();
            TEndpointPool pool([&] {
                rpc = NThreading::NewPromise<TListEndpointsResult>();
                return rpc.GetFuture();
            }, connections.get(), [&] { return now; });
            Y_DEFER { rpc.TrySetValue(TListEndpointsResult{}); };
            pool.SetLongPollCallback([&](auto at) { next = at; });
            auto reply = [&](const char* hash, EStatus status = EStatus::SUCCESS) {
                TListEndpointsResult result;
                result.Result.set_snapshot_hash(hash);
                result.DiscoveryStatus.Status = status;
                rpc.SetValue(std::move(result));
            };
            auto renew = [&] {
                const auto at = std::exchange(next, TDeadline::TimePoint::max());
                UNIT_ASSERT(at != TDeadline::TimePoint::max());
                now = std::max(now, at);
                UNIT_ASSERT(pool.UpdateAsync(EUpdate::RenewLongPoll, {}, at).Started);
            };
            pool.UpdateAsync();
            reply("a");
            renew();
            reply("", EStatus::ABORTED);
            renew();
            reply("a");
            renew();
            reply("", EStatus::ABORTED);

            const auto backoffEnd = now + TDeadline::SafeDurationCast(ENDPOINT_UPDATE_PERIOD);
            now = backoffEnd - 3 * DISCOVERY_RECHECK_PERIOD;
            UNIT_ASSERT(pool.UpdateAsync(EUpdate::UserRequest).Started);
            now += DISCOVERY_RECHECK_PERIOD;
            reply("a");
            now += DISCOVERY_RECHECK_PERIOD - TDeadline::Duration(1);
            UNIT_ASSERT(!pool.UpdateAsync(EUpdate::UserRequest).Started);
            now += TDeadline::Duration(1);
            UNIT_ASSERT(pool.UpdateAsync(EUpdate::UserRequest).Started);
            reply(withdrawHash ? "" : "a");
            if (withdrawHash) {
                UNIT_ASSERT(pool.UpdateAsync(EUpdate::UserRequest).WatchRequestContext);
                now = backoffEnd;
                auto joined = pool.UpdateAsync(EUpdate::UserRequest);
                UNIT_ASSERT(!joined.Started && joined.WatchRequestContext);
                reply("");
                UNIT_ASSERT(pool.UpdateAsync(EUpdate::RecoveryRequest).WatchRequestContext);
                UNIT_ASSERT(pool.UpdateAsync(EUpdate::UserRequest).WatchRequestContext);
                reply("");
                UNIT_ASSERT(!pool.UpdateAsync(EUpdate::UserRequest).WatchRequestContext);
                UNIT_ASSERT(pool.GetInFlightDiscovery().second);
                reply("b");
                UNIT_ASSERT(!pool.UpdateAsync(EUpdate::RenewLongPoll, {}, backoffEnd).Started);
            } else {
                UNIT_ASSERT(next == backoffEnd);
            }
            renew();
            UNIT_ASSERT_VALUES_EQUAL(pool.GetInFlightDiscovery().first, withdrawHash ? "b" : "a");
            reply("");
        }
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
