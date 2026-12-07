#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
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
#include <ydb/public/sdk/cpp/tests/unit/client/query/mock_query_service.h>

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

    template<class... TService>
    std::unique_ptr<grpc::Server> StartGrpcServer(const std::string& address, TService&... services) {
        grpc::ServerBuilder builder;
        builder.AddListeningPort(TStringType{address}, grpc::InsecureServerCredentials());
        (builder.RegisterService(&services), ...);
        return builder.BuildAndStart();
    }

    class TEndpointRemovalTableService : public TMockTableService {
    public:
        TManualEvent UnaryStarted, OtherUnaryStarted, StreamStarted, CreateStarted, Release;
        std::atomic<bool> BlockCreation = false;
        std::atomic<unsigned> CreateCalls = 0;

        grpc::Status CreateSession(grpc::ServerContext* context, const Ydb::Table::CreateSessionRequest* request,
                                   Ydb::Table::CreateSessionResponse* response) override {
            ++CreateCalls;
            if (BlockCreation.load()) {
                CreateStarted.Signal();
                Release.WaitI();
            }
            return TMockTableService::CreateSession(context, request, response);
        }

        grpc::Status KeepAlive(grpc::ServerContext* context, const Ydb::Table::KeepAliveRequest*,
                               Ydb::Table::KeepAliveResponse* response) override {
            const auto& metadata = context->client_metadata();
            auto database = metadata.find(YDB_DATABASE_HEADER);
            if (database != metadata.end() && database->second == "/Other") {
                OtherUnaryStarted.Signal();
            } else {
                UnaryStarted.Signal();
            }
            Release.WaitI();
            auto* op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);
            op->mutable_result()->PackFrom(Ydb::Table::KeepAliveResult{});
            return grpc::Status::OK;
        }

        grpc::Status StreamReadTable(grpc::ServerContext*, const Ydb::Table::ReadTableRequest*,
                                     grpc::ServerWriter<Ydb::Table::ReadTableResponse>* writer) override {
            writer->SendInitialMetadata();
            StreamStarted.Signal();
            Release.WaitI();
            Ydb::Table::ReadTableResponse part;
            part.set_status(Ydb::StatusIds::SUCCESS);
            writer->Write(part);
            return grpc::Status::OK;
        }
    };

    struct TCacheProbeService {
        inline static TManualEvent Released;

        struct Stub {
            explicit Stub(std::shared_ptr<grpc::ChannelInterface>) {}
            ~Stub() { Released.Signal(); }
        };

        static std::unique_ptr<Stub> NewStub(std::shared_ptr<grpc::ChannelInterface> channel) {
            return std::make_unique<Stub>(std::move(channel));
        }
    };

    class TEndpointRemovalFixture {
    public:
        explicit TEndpointRemovalFixture(uint32_t listedNode = 1)
            : ListedNode(listedNode)
        {
            Table.SessionId = "ydb://session/3?node_id=1";
            DataServer = StartGrpcServer(TStringBuilder() << "127.0.0.1:" << DataPort, Table, Query);
            for (const auto* database : {"", "/Root", "/Other"}) {
                Discovery.MockResults[database];
            }
            Discovery.OnListEndpoints = [this](const auto& request, const auto&) {
                if (!Available.load()) {
                    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "discovery unavailable");
                }
                auto& snapshot = Discovery.MockResults.at(request.database());
                snapshot.clear_endpoints();
                if (request.database() == "/Other" || Listed.load()) {
                    auto* endpoint = snapshot.add_endpoints();
                    endpoint->set_address("127.0.0.1");
                    endpoint->set_port(DataPort);
                    endpoint->set_node_id(ListedNode.load());
                    if (UseIpAddress.load()) {
                        endpoint->add_ip_v4("127.0.0.1");
                    }
                }
                return grpc::Status::OK;
            };
            DiscoveryServer = StartGrpcServer(DiscoveryAddress, Discovery);
        }

        TDriverConfig Config() const {
            return TDriverConfig().SetEndpoint(DiscoveryAddress).SetDatabase("/Root").SetDiscoveryLongPolling(false);
        }

        void SetListed(const TDriver& driver, bool listed, bool available = true) {
            Listed = listed;
            Available = available;
            auto state = CreateInternalInterface(driver)->GetDriverState({}, {}, {}, {}, {});
            auto refresh = [&] { return state->EndpointPool.UpdateAsync(TEndpointPool::EUpdate::FullRefresh); };
            auto [update, started] = refresh();
            if (!started) {
                // This response may already contain the previous topology. Wait for a fresh request.
                update.GetValue(TDuration::Seconds(10));
                update = refresh().first;
            }
            UNIT_ASSERT_VALUES_EQUAL(update.GetValue(TDuration::Seconds(10)).DiscoveryStatus.Ok(), available);
            if (available) {
                auto endpoint = state->EndpointPool.GetEndpoint({});
                UNIT_ASSERT_VALUES_EQUAL(static_cast<bool>(endpoint), listed);
                UNIT_ASSERT_VALUES_EQUAL(endpoint.NodeId, listed ? ListedNode.load() : 0);
            }
        }

        TEndpointRemovalTableService Table;
        NTests::TMockQueryService Query;
        std::atomic<uint32_t> ListedNode;
        std::atomic_bool UseIpAddress = false;

    private:
        TPortManager Ports;
        ui16 DataPort = Ports.GetPort();
        std::string DiscoveryAddress = TStringBuilder() << "127.0.0.1:" << Ports.GetPort();
        TMockDiscoveryService Discovery;
        std::atomic<bool> Listed = true, Available = true;
        std::unique_ptr<grpc::Server> DataServer, DiscoveryServer;
    };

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
    Y_UNIT_TEST(StreamOwnsItsRequestWhileWaitingForCredentials) {
        class TScanService : public Ydb::Table::V1::TableService::Service {
        public:
            grpc::Status StreamExecuteScanQuery(grpc::ServerContext*, const Ydb::Table::ExecuteScanQueryRequest* request,
                grpc::ServerWriter<Ydb::Table::ExecuteScanQueryPartialResponse>*) override {
                Query.SetValue(std::string(request->query().yql_text()));
                return grpc::Status::OK;
            }

            NThreading::TPromise<std::string> Query = NThreading::NewPromise<std::string>();
        } service;
        TPortManager ports;
        std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, service);
        auto factory = std::make_shared<TDeferredCredentialsFactory>();
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDiscoveryMode(EDiscoveryMode::Off)
            .SetCredentialsProviderFactory(factory));
        TTableClient client(driver);
        auto stream = client.StreamExecuteScanQuery("SELECT 'deferred request'");
        UNIT_ASSERT(!stream.HasValue());
        factory->SetReady();
        UNIT_ASSERT_VALUES_EQUAL(service.Query.GetFuture().GetValue(TDuration::Seconds(10)), "SELECT 'deferred request'");
        UNIT_ASSERT(stream.GetValue(TDuration::Seconds(10)).IsSuccess());
    }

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
    Y_UNIT_TEST(ChannelCloseTimeoutCancelsOnlyTheRemovedEndpoint) {
        TEndpointRemovalFixture fixture;
        const auto grace = TDuration::MilliSeconds(500);
        TDriver driver(fixture.Config().SetGrpcChannelCloseTimeout(grace));
        TTableClient client(driver);
        TTableClient other(driver, TClientSettings().Database("/Other"));
        Y_DEFER { fixture.Table.Release.Signal(); };
        auto session = client.CreateSession().GetValueSync().GetSession();
        auto otherSession = other.CreateSession().GetValueSync().GetSession();
        auto stream = session.ReadTable("/Root/table").GetValueSync();
        UNIT_ASSERT(stream.IsSuccess());
        auto read = stream.ReadNext();
        auto unary = session.KeepAlive();
        UNIT_ASSERT(fixture.Table.UnaryStarted.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(fixture.Table.StreamStarted.WaitT(TDuration::Seconds(10)));
        auto unaffected = otherSession.KeepAlive();
        UNIT_ASSERT(fixture.Table.OtherUnaryStarted.WaitT(TDuration::Seconds(10)));

        auto start = TDeadline::Clock::now();
        fixture.SetListed(driver, false);
        UNIT_ASSERT_VALUES_EQUAL(unary.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::CLIENT_CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(read.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::CLIENT_CANCELLED);
        UNIT_ASSERT(TDeadline::Clock::now() - start >= TDeadline::SafeDurationCast(grace));
        fixture.Table.Release.Signal();
        UNIT_ASSERT(unaffected.GetValue(TDuration::Seconds(10)).IsSuccess());
    }

    Y_UNIT_TEST(DroppingDatabaseStateReleasesItsCachedChannel) {
        TEndpointRemovalFixture fixture;
        TDriver driver(fixture.Config().SetSocketIdleTimeout(TDuration::Max()).SetGrpcChannelCloseTimeout(TDuration::Zero()));
        auto connections = CreateInternalInterface(driver);
        TCacheProbeService::Released.Reset();
        std::stop_token calls;
        {
            auto state = connections->GetDriverState(std::string("/Other"), {}, {}, {}, {});
            state->DiscoveryCompleted().GetValue(TDuration::Seconds(10));
            auto endpoint = state->EndpointPool.GetEndpoint({});
            UNIT_ASSERT(endpoint.Channel);
            calls = endpoint.Channel->Calls.get_token();
            auto [service, key] = connections->GetServiceConnection<TCacheProbeService>(
                state, {endpoint.Endpoint, endpoint.NodeId}, TRpcRequestSettings::TEndpointPolicy::UsePreferredEndpointStrictly);
            UNIT_ASSERT(service);
        }
        UNIT_ASSERT(TCacheProbeService::Released.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(!calls.stop_requested());
    }

#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
    Y_UNIT_TEST(RebalanceEvictsOnlyTheSelectedCachedChannel) {
        TEndpointRemovalFixture fixture;
        TDriver driver(fixture.Config().SetSocketIdleTimeout(TDuration::Max()).SetGrpcChannelCloseTimeout(TDuration::Zero()));
        auto connections = CreateInternalInterface(driver);
        auto root = connections->GetDriverState({}, {}, {}, {}, {});
        auto other = connections->GetDriverState(std::string("/Other"), {}, {}, {}, {});
        root->DiscoveryCompleted().GetValue(TDuration::Seconds(10));
        other->DiscoveryCompleted().GetValue(TDuration::Seconds(10));
        auto probe = [&](const TDbDriverStatePtr& db) {
            return connections->GetServiceConnection<TCacheProbeService>(
                db, {}, TRpcRequestSettings::TEndpointPolicy::UsePreferredEndpointOptionally);
        };
        auto [first, endpoint] = probe(root);
        auto [second, otherEndpoint] = probe(other);
        auto direct = connections->GetDriverState({}, endpoint.Endpoint, EDiscoveryMode::Off, {}, {});
        auto [third, directEndpoint] = probe(direct);
        UNIT_ASSERT(first && second && third);
        UNIT_ASSERT_VALUES_EQUAL(endpoint.Endpoint, otherEndpoint.Endpoint);
        UNIT_ASSERT_VALUES_EQUAL(endpoint.Endpoint, directEndpoint.Endpoint);
        UNIT_ASSERT(endpoint.Channel && otherEndpoint.Channel && !directEndpoint.Channel);

        TCacheProbeService::Released.Reset();
        first.reset();
        UNIT_ASSERT(!TCacheProbeService::Released.WaitT(TDuration::Zero()));
        connections->EvictChannel(*root, endpoint.Endpoint);
        UNIT_ASSERT(TCacheProbeService::Released.WaitT(TDuration::Zero()));
        UNIT_ASSERT(!endpoint.Channel->Retired.load() && !endpoint.Channel->Calls.stop_requested());

        TCacheProbeService::Released.Reset();
        second.reset();
        third.reset();
        UNIT_ASSERT(!TCacheProbeService::Released.WaitT(TDuration::Zero()));
        connections->EvictChannel(*direct, endpoint.Endpoint);
        UNIT_ASSERT(TCacheProbeService::Released.WaitT(TDuration::Zero()));

        auto bootstrap = connections->GetDriverState(std::string{}, {}, EDiscoveryMode::Sync, {}, {});
        auto [bootstrapProbe, bootstrapEndpoint] = probe(bootstrap);
        UNIT_ASSERT(bootstrapProbe && !bootstrapEndpoint.Channel);
        TCacheProbeService::Released.Reset();
        bootstrapProbe.reset();
        UNIT_ASSERT(!TCacheProbeService::Released.WaitT(TDuration::Zero()));
        connections->EvictChannel(*bootstrap, bootstrapEndpoint.Endpoint);
        UNIT_ASSERT(TCacheProbeService::Released.WaitT(TDuration::Zero()));
    }
#endif

    Y_UNIT_TEST(ZeroTimeoutStopsTheChannelAfterPublishingDiscovery) {
        TEndpointRemovalFixture fixture;
        TDriver driver(fixture.Config().SetGrpcChannelCloseTimeout(TDuration::Zero()));
        auto connections = CreateInternalInterface(driver);
        auto db = connections->GetDriverState({}, {}, {}, {}, {});
        db->DiscoveryCompleted().GetValue(TDuration::Seconds(10));
        auto endpoint = db->EndpointPool.GetEndpoint({});
        UNIT_ASSERT(endpoint.Channel);
        TEndpointKey key{endpoint.Endpoint, endpoint.NodeId};
        std::atomic<bool> unlisted = false;
        std::stop_callback observe(endpoint.Channel->Calls.get_token(), [&] {
            unlisted = !db->EndpointPool.GetEndpoint(key, true);
        });
        fixture.SetListed(driver, false);
        UNIT_ASSERT(unlisted.load());
    }

    Y_UNIT_TEST(EndpointReturningDuringGraceGetsANewChannel) {
        TEndpointRemovalFixture fixture;
        const auto grace = TDuration::Seconds(5);
        TDriver driver(fixture.Config().SetGrpcChannelCloseTimeout(grace));
        TTableClient client(driver);
        Y_DEFER { fixture.Table.Release.Signal(); };
        auto connections = CreateInternalInterface(driver);
        auto db = connections->GetDriverState({}, {}, {}, {}, {});
        auto oldSession = client.CreateSession().GetValueSync().GetSession();
        auto oldCall = oldSession.KeepAlive();
        UNIT_ASSERT(fixture.Table.UnaryStarted.WaitT(TDuration::Seconds(10)));
        auto old = db->EndpointPool.GetEndpoint({});
        UNIT_ASSERT(old.Channel);
        using TService = Ydb::Table::V1::TableService;
        auto [retained, _] = connections->GetServiceConnection<TService>(
            db, TEndpointKey(old.Endpoint, old.NodeId), TRpcRequestSettings::TEndpointPolicy::UsePreferredEndpointStrictly);
        UNIT_ASSERT(retained);
        auto describe = [&] {
            auto reply = NThreading::NewPromise<int>();
            retained->DoRequest<Ydb::Table::DescribeTableRequest, Ydb::Table::DescribeTableResponse>({},
                [reply](NYdbGrpc::TGrpcStatus&& status, auto&&) mutable { reply.SetValue(status.GRpcStatusCode); },
                &TService::Stub::AsyncDescribeTable);
            return reply.GetFuture().GetValue(TDuration::Seconds(10));
        };
        UNIT_ASSERT_VALUES_EQUAL(describe(), static_cast<int>(grpc::StatusCode::UNIMPLEMENTED));

        fixture.SetListed(driver, false);
        fixture.SetListed(driver, true);
        auto fresh = db->EndpointPool.GetEndpoint({});
        UNIT_ASSERT(fresh.Channel && fresh.Channel != old.Channel);
        UNIT_ASSERT(old.Channel->Retired.load());
        UNIT_ASSERT(!old.Channel->Calls.stop_requested());
        UNIT_ASSERT_VALUES_EQUAL(describe(), static_cast<int>(grpc::StatusCode::UNAVAILABLE));

        fixture.Table.UnaryStarted.Reset();
        auto freshSession = client.CreateSession().GetValueSync().GetSession();
        auto freshCall = freshSession.KeepAlive();
        UNIT_ASSERT(fixture.Table.UnaryStarted.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(oldCall.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::CLIENT_CANCELLED);
        fixture.Table.Release.Signal();
        UNIT_ASSERT(freshCall.GetValue(TDuration::Seconds(10)).IsSuccess());
    }

    Y_UNIT_TEST(ChannelRetiredWhilePreparingAnRpc) {
        struct TMetadataProvider : NTrace::ITraceProvider {
            std::shared_ptr<NTrace::ITracer> GetTracer(const std::string&) override {
                if (Pause.exchange(false)) {
                    Selected.Signal();
                    Resume.WaitI();
                }
                return {};
            }
            std::atomic_bool Pause = false;
            TManualEvent Selected, Resume;
        };
        using TService = Ydb::Table::V1::TableService;
        using TPolicy = TRpcRequestSettings::TEndpointPolicy;
        for (auto policy : {TPolicy::UsePreferredEndpointOptionally, TPolicy::UseAvailableEndpoint, TPolicy::UsePreferredEndpointStrictly}) {
            TEndpointRemovalFixture fixture;
            auto provider = std::make_shared<TMetadataProvider>();
            TDriver driver(fixture.Config().SetTraceProvider(provider).SetGrpcChannelCloseTimeout(TDuration::Zero()));
            auto connections = CreateInternalInterface(driver);
            auto db = connections->GetDriverState({}, {}, {}, {}, {});
            db->DiscoveryCompleted().GetValue(TDuration::Seconds(10));
            auto old = db->EndpointPool.GetEndpoint({});
            TRpcRequestSettings settings;
            settings.EndpointPolicy = policy;
            settings.PreferredEndpoint = {old.Endpoint, 0};
            settings.Deadline = TDeadline::AfterDuration(TDuration::Seconds(10));
            auto reply = NThreading::NewPromise<TPlainStatus>();
            auto submit = std::async(std::launch::async, [&] {
                provider->Pause = true;
                connections->Run<TService, Ydb::Table::CreateSessionRequest, Ydb::Table::CreateSessionResponse>(
                    Ydb::Table::CreateSessionRequest{},
                    [reply](auto*, TPlainStatus status) mutable { reply.SetValue(std::move(status)); },
                    &TService::Stub::AsyncCreateSession, db, settings);
            });
            Y_DEFER { provider->Resume.Signal(); };
            UNIT_ASSERT(provider->Selected.WaitT(TDuration::Seconds(10)));
            fixture.UseIpAddress = true;
            fixture.SetListed(driver, true);
            UNIT_ASSERT(old.Channel->Retired.load());
            provider->Resume.Signal();
            submit.get();
            const auto& status = reply.GetFuture().GetValue(TDuration::Seconds(10));
            if (policy != TPolicy::UsePreferredEndpointStrictly) {
                UNIT_ASSERT_VALUES_EQUAL(status.Status, EStatus::SUCCESS);
                UNIT_ASSERT_VALUES_EQUAL(status.Endpoint, db->EndpointPool.GetEndpoint({}).Endpoint);
                UNIT_ASSERT_VALUES_EQUAL(fixture.Table.CreateCalls.load(), 1);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(status.Status, EStatus::UNAVAILABLE);
                UNIT_ASSERT_VALUES_EQUAL(fixture.Table.CreateCalls.load(), 0);
            }
        }
    }

    Y_UNIT_TEST(LargeAndUnlimitedChannelCloseLetAnInFlightCallFinish) {
        for (auto timeout : {TDuration::Max(), TDuration::Max() - TDuration::MicroSeconds(1)}) {
            TEndpointRemovalFixture fixture;
            TDriver driver(fixture.Config().SetGrpcChannelCloseTimeout(timeout));
            TTableClient client(driver);
            Y_DEFER { fixture.Table.Release.Signal(); };
            auto session = client.CreateSession().GetValueSync().GetSession();
            auto call = session.KeepAlive();
            UNIT_ASSERT(fixture.Table.UnaryStarted.WaitT(TDuration::Seconds(10)));
            fixture.SetListed(driver, false);
            UNIT_ASSERT(!call.Wait(TDuration::MilliSeconds(100)));
            fixture.Table.Release.Signal();
            UNIT_ASSERT(call.GetValue(TDuration::Seconds(10)).IsSuccess());
        }
    }

    Y_UNIT_TEST(RejectUnlistedSessionOwners) {
        TEndpointRemovalFixture fixture(42);
        fixture.Query.AttachDelay = TDuration::Seconds(10);
        TDriver driver(fixture.Config());
        TTableClient table(driver, TClientSettings().SessionPoolSettings(TSessionPoolSettings().MaxActiveSessions(1)));
        NQuery::TQueryClient query(driver, NQuery::TClientSettings().SessionPoolSettings(NQuery::TSessionPoolSettings().MaxActiveSessions(1)));
        auto rejectedTable = table.GetSession();
        auto rejectedQuery = query.GetSession();
        UNIT_ASSERT_VALUES_EQUAL(rejectedTable.GetValue(TDuration::Seconds(3)).GetStatus(), EStatus::BAD_SESSION);
        UNIT_ASSERT_VALUES_EQUAL(rejectedQuery.GetValue(TDuration::Seconds(3)).GetStatus(), EStatus::BAD_SESSION);
        UNIT_ASSERT_VALUES_EQUAL(table.GetActiveSessionCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query.GetActiveSessionCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 0);
        fixture.Query.AttachDelay = TDuration::Zero();
        fixture.ListedNode = 1;
        fixture.SetListed(driver, true);
        UNIT_ASSERT(table.GetSession().GetValue(TDuration::Seconds(10)).IsSuccess());
        UNIT_ASSERT(query.GetSession().GetValue(TDuration::Seconds(10)).IsSuccess());
    }

    Y_UNIT_TEST(DirectSessionsCanUseTheConfiguredAddress) {
        TPortManager ports;
        const auto port = ports.GetPort();
        const std::string address = TStringBuilder() << "127.0.0.1:" << port;
        TMockDiscoveryService discovery;
        auto* endpoint = discovery.MockResults[""].add_endpoints();
        endpoint->set_address("node.example");
        endpoint->set_port(port);
        std::atomic_bool available = false;
        discovery.OnListEndpoints = [&](const auto&, const auto&) {
            return available.load() ? grpc::Status::OK : grpc::Status(grpc::StatusCode::NOT_FOUND, "unknown database");
        };
        TMockTableService tableService;
        NTests::TMockQueryService queryService;
        auto server = StartGrpcServer(address, discovery, tableService, queryService);
        for (bool published : {false, true}) {
            available = published;
            TDriver driver(TDriverConfig().SetEndpoint(address).SetDiscoveryMode(EDiscoveryMode::Sync));
            TTableClient table(driver);
            NQuery::TQueryClient query(driver);
            UNIT_ASSERT(table.GetSession().GetValue(TDuration::Seconds(10)).IsSuccess());
            UNIT_ASSERT(query.GetSession().GetValue(TDuration::Seconds(10)).IsSuccess());
        }
    }

    Y_UNIT_TEST(QueryPoolTracksTheAttachChannelWhenTheNodeChangesAddress) {
        for (auto timeout : {TDuration::Zero(), TDuration::Max()}) {
            TEndpointRemovalFixture fixture;
            TDriver driver(fixture.Config().SetGrpcChannelCloseTimeout(timeout));
            NQuery::TQueryClient query(driver);
            std::string firstId;
            {
                auto held = query.GetSession().ExtractValueSync();
                UNIT_ASSERT(held.IsSuccess());
                firstId = held.GetSession().GetId();
                fixture.UseIpAddress = true;
                fixture.SetListed(driver, true);
                if (!timeout) {
                    const auto deadline = TInstant::Now() + TDuration::Seconds(10);
                    while (!fixture.Query.ClosedSessions.load() && TInstant::Now() < deadline) {
                        Sleep(TDuration::MilliSeconds(10));
                    }
                    UNIT_ASSERT_VALUES_EQUAL(fixture.Query.ClosedSessions.load(), 1);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), timeout ? 1 : 0);
            auto next = query.GetSession().ExtractValueSync();
            UNIT_ASSERT(next.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(next.GetSession().GetId() == firstId, timeout == TDuration::Max());
            UNIT_ASSERT_VALUES_EQUAL(fixture.Query.CreateSessionRequests.load(), timeout ? 1 : 2);
        }
    }

    Y_UNIT_TEST(EndpointRemovedDuringSessionCreation) {
        for (const bool immediate : {false, true}) {
            TEndpointRemovalFixture fixture;
            auto config = fixture.Config();
            if (immediate) {
                config.SetGrpcChannelCloseTimeout(TDuration::Zero());
            }
            TDriver driver(config);
            TTableClient client(driver);
            fixture.Table.BlockCreation = true;
            Y_DEFER { fixture.Table.Release.Signal(); };
            auto session = client.GetSession();
            UNIT_ASSERT(fixture.Table.CreateStarted.WaitT(TDuration::Seconds(10)));
            fixture.SetListed(driver, false);
            if (immediate) {
                UNIT_ASSERT_VALUES_EQUAL(session.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::CLIENT_CANCELLED);
            } else {
                fixture.Table.Release.Signal();
                UNIT_ASSERT_VALUES_EQUAL(session.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::BAD_SESSION);
            }
        }
    }

    Y_UNIT_TEST(PoolsDiscardSessionsFromRemovedNodes) {
        TEndpointRemovalFixture fixture;
        TDriver driver(fixture.Config());
        TTableClient table(driver);
        NQuery::TQueryClient query(driver);
        {
            auto heldTable = table.GetSession().ExtractValueSync();
            auto heldQuery = query.GetSession().ExtractValueSync();
            UNIT_ASSERT(heldTable.IsSuccess() && heldQuery.IsSuccess());
            {
                auto idleTable = table.GetSession().ExtractValueSync();
                auto idleQuery = query.GetSession().ExtractValueSync();
                UNIT_ASSERT(idleTable.IsSuccess() && idleQuery.IsSuccess());
                UNIT_ASSERT(table.GetSession().ExtractValueSync().IsSuccess());
                UNIT_ASSERT(query.GetSession().ExtractValueSync().IsSuccess());
            }
            fixture.SetListed(driver, false, false);
            UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 2);

            fixture.ListedNode = 42;
            fixture.SetListed(driver, true);
            UNIT_ASSERT_VALUES_EQUAL(table.GetSession().GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::BAD_SESSION);
            UNIT_ASSERT_VALUES_EQUAL(query.GetSession().GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::BAD_SESSION);
            const auto deadline = TInstant::Now() + TDuration::Seconds(15);
            while ((table.GetCurrentPoolSize() || query.GetCurrentPoolSize()) && TInstant::Now() < deadline) {
                Sleep(TDuration::MilliSeconds(20));
            }
            UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(table.GetActiveSessionCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query.GetActiveSessionCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 0);
        fixture.ListedNode = 1;
        fixture.SetListed(driver, true);
        auto tableSession = table.GetSession().ExtractValueSync();
        UNIT_ASSERT_C(tableSession.IsSuccess(), tableSession.GetIssues().ToString());
        auto querySession = query.GetSession().ExtractValueSync();
        UNIT_ASSERT_C(querySession.IsSuccess(), querySession.GetIssues().ToString());
    }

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
        const auto check = [](TDriverConfig config, bool advertiseHash, TDuration expectedPollTimeout) {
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
                    if (poll % 2 == 1) {
                        return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "unchanged");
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
            const bool expectPoll = expectedPollTimeout != TDuration::Zero();
            UNIT_ASSERT_VALUES_EQUAL(renewed.WaitT(TDuration::Seconds(expectPoll ? 10 : 1)), expectPoll);
            if (expectPoll) {
                UNIT_ASSERT_DOUBLES_EQUAL(pollTimeoutSeconds.load(), expectedPollTimeout.Seconds(), 5);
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
    }

    Y_UNIT_TEST(LongPollRecoveryWithEmptyPool) {
        TPortManager ports;
        TMockTableService table;
        const auto tablePort = ports.GetPort();
        auto tableServer = StartGrpcServer(TStringBuilder() << "127.0.0.1:" << tablePort, table);
        TManualEvent pollStarted, releasePoll, refreshStarted, releaseRefresh, secondFailure, unexpectedRequest;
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
                        break;
                    default:
                        unexpectedRequest.Signal();
                }
                return grpc::Status(grpc::StatusCode::UNAVAILABLE, "discovery unavailable");
            }
            const auto fullRequest = ++fullRequests;
            if (fullRequest == 2) {
                refreshStarted.Signal();
                releaseRefresh.WaitI();
                snapshot.set_snapshot_hash("restored");
                auto* endpoint = snapshot.add_endpoints();
                endpoint->set_address("127.0.0.1");
                endpoint->set_port(tablePort);
            } else if (fullRequest > 3) {
                unexpectedRequest.Signal();
            }
            return grpc::Status::OK;
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, discovery);
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Async).SetMaxQueuedRequests(1)
            .SetDiscoveryLongPolling(true, TDuration::Minutes(5)));
        TTableClient client(driver);
        const auto connections = CreateInternalInterface(driver);
        const auto state = connections->GetDriverState({}, {}, {}, {}, {});
        Y_DEFER {
            releasePoll.Signal();
            releaseRefresh.Signal();
        };
        UNIT_ASSERT(pollStarted.WaitT(TDuration::Seconds(10)));
        for (int i = 0; i < 2; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(client.CreateSession().GetValue(TDuration::Seconds(3)).GetStatus(), EStatus::UNAVAILABLE);
        }

        state->RefreshDiscovery();
        UNIT_ASSERT(refreshStarted.WaitT(TDuration::Seconds(10)));
        releasePoll.Signal();
        const auto [refresh, started] = state->EndpointPool.UpdateAsync(TEndpointPool::EUpdate::UserRequest);
        UNIT_ASSERT(refresh.Initialized());
        UNIT_ASSERT(!started);
        auto session = client.CreateSession();
        releaseRefresh.Signal();
        UNIT_ASSERT(session.GetValue(TDuration::Seconds(3)).IsSuccess());
        UNIT_ASSERT(secondFailure.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(!unexpectedRequest.WaitT(TDuration::Seconds(2)));
        UNIT_ASSERT_VALUES_EQUAL(fullRequests.load(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(polls.load(), 3u);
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
