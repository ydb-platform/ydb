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

        grpc::Status CreateSession(grpc::ServerContext* context, const Ydb::Table::CreateSessionRequest* request,
                                   Ydb::Table::CreateSessionResponse* response) override {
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

    class TEndpointRemovalFixture {
        class TCoordinationService : public Ydb::Coordination::V1::CoordinationService::Service {
            grpc::Status Session(grpc::ServerContext*, grpc::ServerReaderWriter<Ydb::Coordination::SessionResponse,
                                 Ydb::Coordination::SessionRequest>* stream) override {
                Ydb::Coordination::SessionRequest request;
                stream->Read(&request);
                return grpc::Status::OK;
            }
        };
    public:
        explicit TEndpointRemovalFixture(uint32_t listedNode = 1) {
            Publish.Signal();
            DataServer = StartGrpcServer(TStringBuilder() << "127.0.0.1:" << DataPort, Table, Query, Coordination);
            for (const auto* database : {"/Root", "/Other"}) {
                Discovery.MockResults[database];
            }
            Discovery.OnListEndpoints = [this, listedNode](const auto& request, const auto&) {
                Publish.WaitI();
                if (!Available.load()) {
                    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "discovery unavailable");
                }
                auto& snapshot = Discovery.MockResults.at(request.database());
                snapshot.clear_endpoints();
                if (request.database() == "/Other" || Listed.load()) {
                    auto* endpoint = snapshot.add_endpoints();
                    endpoint->set_address("127.0.0.1");
                    endpoint->set_port(DataPort);
                    endpoint->set_node_id(listedNode);
                }
                return grpc::Status::OK;
            };
            DiscoveryServer = StartGrpcServer(DiscoveryAddress, Discovery);
        }

        TDriverConfig Config() const {
            return TDriverConfig().SetEndpoint(DiscoveryAddress).SetDatabase("/Root").SetDiscoveryLongPolling(false);
        }

        void SetListed(const TDriver& driver, bool listed, bool available = true) {
            Publish.Reset();
            Y_DEFER { Publish.Signal(); };
            Listed = listed;
            Available = available;
            auto state = CreateInternalInterface(driver)->GetDriverState({}, {}, {}, {}, {});
            state->RefreshDiscovery();
            auto [update, started] = state->EndpointPool.UpdateAsync(TEndpointPool::EUpdate::UserRequest);
            Publish.Signal();
            UNIT_ASSERT(!started);
            UNIT_ASSERT_VALUES_EQUAL(update.GetValue(TDuration::Seconds(10)).DiscoveryStatus.Ok(), available);
        }

        TEndpointRemovalTableService Table;
        NTests::TMockQueryService Query;

    private:
        TPortManager Ports;
        ui16 DataPort = Ports.GetPort();
        std::string DiscoveryAddress = TStringBuilder() << "127.0.0.1:" << Ports.GetPort();
        TMockDiscoveryService Discovery;
        TCoordinationService Coordination;
        std::atomic<bool> Listed = true, Available = true;
        TManualEvent Publish;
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
    struct TCallbackState {
        NThreading::TPromise<std::pair<bool, bool>> Released = NThreading::NewPromise<std::pair<bool, bool>>();
        bool Succeeded = false;

        ~TCallbackState() {
            Released.SetValue({Succeeded, TGRpcConnectionsImpl::IsCurrentThreadInSdkCallback()});
        }
    };

    Y_UNIT_TEST(UnaryReleasesResponseCallbackInsideDriverScope) {
        TEndpointRemovalFixture fixture;
        fixture.Table.BlockCreation = true;
        TDriver driver(fixture.Config());
        auto connections = CreateInternalInterface(driver);
        auto state = std::make_shared<TCallbackState>();
        auto released = state->Released.GetFuture();
        using TService = Ydb::Table::V1::TableService;
        using TResponse = Ydb::Table::CreateSessionResponse;
        connections->Run<TService, Ydb::Table::CreateSessionRequest, TResponse>(
            Ydb::Table::CreateSessionRequest{},
            [state = std::move(state)](TResponse* response, TPlainStatus status) {
                state->Succeeded = response && status.Ok();
            },
            &TService::Stub::AsyncCreateSession, connections->GetDriverState({}, {}, {}, {}, {}), {});
        fixture.Table.Release.Signal();
        auto [succeeded, insideScope] = released.GetValue(TDuration::Seconds(10));
        UNIT_ASSERT(succeeded);
        UNIT_ASSERT(insideScope);
    }

    Y_UNIT_TEST(DelayedCallbackReleasedInsideDriverScopeWhenExecutorRetainsACopy) {
        struct TRetainingExecutor : IExecutor {
            void Post(TFunction&& task) override {
                Retained = task;
                Pending = std::move(task);
            }
            void DoStart() override {}
            void Stop() override {}
            bool IsAsync() const override { return true; }

            TFunction Retained;
            TFunction Pending;
        };
        auto executor = std::make_shared<TRetainingExecutor>();
        TDriver driver(TDriverConfig().SetEndpoint("localhost:100")
            .SetDiscoveryMode(EDiscoveryMode::Off).SetExecutor(executor));
        auto state = std::make_shared<TCallbackState>();
        auto released = state->Released.GetFuture();
        CreateInternalInterface(driver)->ScheduleDelayedTask(
            [state = std::move(state)] { state->Succeeded = true; }, TDeadline::Now());

        UNIT_ASSERT(executor->Pending);
        executor->Pending();
        UNIT_ASSERT(executor->Retained);
        UNIT_ASSERT(released.HasValue());
        auto [succeeded, insideScope] = released.GetValue();
        UNIT_ASSERT(succeeded);
        UNIT_ASSERT(insideScope);
    }

    Y_UNIT_TEST(EndpointRemovalPublishesTopologyBeforeCancellation) {
        TEndpointRemovalFixture fixture;
        TDriver driver(fixture.Config().SetEndpointRemovalGracePeriod(TDuration::Zero()));
        auto db = CreateInternalInterface(driver)->GetDriverState({}, {}, {}, {}, {});
        db->DiscoveryCompleted().GetValue(TDuration::Seconds(10));
        TSessionNodeSnapshot nodes;
        auto endpoint = db->EndpointPool.GetEndpoint({}, false, &nodes);
        UNIT_ASSERT(endpoint);
        TEndpointKey key{endpoint.Endpoint, endpoint.NodeId};
        auto owner = db->EndpointPool.FindSessionOwner(nodes, key);
        UNIT_ASSERT(owner);
        auto observed = NThreading::NewPromise<bool>();
        std::stop_callback observe(endpoint.EndpointStop, [&] {
            observed.SetValue(owner->Removed.load() && !db->EndpointPool.GetEndpoint(key, true));
        });

        fixture.SetListed(driver, false);
        UNIT_ASSERT(observed.GetFuture().GetValue(TDuration::Seconds(10)));
    }

    Y_UNIT_TEST(EndpointRemovalReusesAlarmAcrossRefreshes) {
        struct TAlarms : IInternalClient {
            NYdbGrpc::TGRpcClientLow Transport{1};
            NYdbGrpc::IQueueClientContextPtr Alarm;
            std::function<void(bool)> Callback;
            size_t Scheduled = 0;

            TDuration GetEndpointRemovalGracePeriod() const override { return TDuration::Hours(1); }
            TBalancingPolicy::TImpl GetBalancingSettings() const override { return TBalancingPolicy::TImpl::UseAllNodes(); }
            NYdbGrpc::IQueueClientContextPtr CreateContext() override { return Transport.CreateContext(); }
            void ScheduleCallback(TDuration, std::function<void(bool)> callback, NYdbGrpc::IQueueClientContextPtr context) override {
                ++Scheduled;
                Alarm = std::move(context);
                Callback = std::move(callback);
            }

            TAsyncListEndpointsResult GetEndpoints(TDbDriverStatePtr) override { Y_ABORT(); }
            void AddPeriodicTask(TPeriodicCb&&, TDeadline::Duration) override { Y_ABORT(); }
            void PostToResponseQueue(std::function<void()>&&) override { Y_ABORT(); }
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
            void DeleteChannels(const std::vector<std::string>&) override { Y_ABORT(); }
#endif
            bool StartStatCollecting(::NMonitoring::IMetricRegistry*) override { Y_ABORT(); }
            ::NMonitoring::TMetricRegistry* GetMetricRegistry() override { Y_ABORT(); }
            std::shared_ptr<NMetrics::IMetricRegistry> GetExternalMetricRegistry() const override { Y_ABORT(); }
            const TLog& GetLog() const override { Y_ABORT(); }
        } alarms;

        {
            bool listed = true;
            TEndpointPool pool([&] {
                TListEndpointsResult result;
                if (listed) {
                    result.Result.add_endpoints()->set_address("node");
                }
                return NThreading::MakeFuture(std::move(result));
            }, &alarms);
            auto refresh = [&] { pool.UpdateAsync().first.GetValueSync(); };
            refresh();
            auto calls = pool.GetEndpoint({}).EndpointStop;
            UNIT_ASSERT(calls.stop_possible());
            for (size_t i = 0; i < 32; ++i) {
                listed = false;
                refresh();
                listed = true;
                refresh();
                UNIT_ASSERT(pool.GetEndpoint({}).EndpointStop == calls);
            }
            UNIT_ASSERT_VALUES_EQUAL(alarms.Scheduled, 1);
            UNIT_ASSERT(!calls.stop_requested());
            UNIT_ASSERT(!alarms.Alarm->IsCancelled());
        }
        UNIT_ASSERT(alarms.Alarm->IsCancelled());
        alarms.Callback(false);
    }

    Y_UNIT_TEST(EndpointRemovalCancelsInflightCallsAfterGrace) {
        TEndpointRemovalFixture fixture;
        const auto grace = TDuration::MilliSeconds(500);
        TDriver driver(fixture.Config().SetEndpointRemovalGracePeriod(grace));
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

        using TService = Ydb::Coordination::V1::CoordinationService;
        using TRequest = Ydb::Coordination::SessionRequest;
        using TResponse = Ydb::Coordination::SessionResponse;
        using TStream = NYdbGrpc::IStreamRequestReadWriteProcessor<TRequest, TResponse>::TPtr;
        auto connected = NThreading::NewPromise<TStream>();
        std::function<void(TPlainStatus, TStream)> onConnected =
            [connected](TPlainStatus, TStream stream) mutable { connected.SetValue(std::move(stream)); };
        auto connections = CreateInternalInterface(driver);
        connections->StartBidirectionalStream<TService, TRequest, TResponse>(
            std::move(onConnected), &TService::Stub::AsyncSession, connections->GetDriverState({}, {}, {}, {}, {}), {});
        auto bidi = connected.GetFuture().GetValue(TDuration::Seconds(10));
        UNIT_ASSERT(bidi);
        auto finished = NThreading::NewPromise<int>();
        bidi->AddFinishedCallback([finished](auto status) mutable { finished.SetValue(status.GRpcStatusCode); });

        auto start = TDeadline::Clock::now();
        fixture.SetListed(driver, false);
        UNIT_ASSERT_VALUES_EQUAL(unary.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::CLIENT_CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(read.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::CLIENT_CANCELLED);
        UNIT_ASSERT_VALUES_EQUAL(finished.GetFuture().GetValue(TDuration::Seconds(10)), static_cast<int>(grpc::StatusCode::CANCELLED));
        UNIT_ASSERT(TDeadline::Clock::now() - start >= TDeadline::SafeDurationCast(grace));
        fixture.Table.Release.Signal();
        UNIT_ASSERT(unaffected.GetValue(TDuration::Seconds(10)).IsSuccess());
    }

    Y_UNIT_TEST(EndpointReturningDuringGracePreservesCall) {
        TEndpointRemovalFixture fixture;
        const auto grace = TDuration::Seconds(2);
        TDriver driver(fixture.Config().SetEndpointRemovalGracePeriod(grace));
        TTableClient client(driver);
        Y_DEFER { fixture.Table.Release.Signal(); };
        auto session = client.CreateSession().GetValueSync().GetSession();
        auto unary = session.KeepAlive();
        UNIT_ASSERT(fixture.Table.UnaryStarted.WaitT(TDuration::Seconds(10)));
        fixture.SetListed(driver, false);
        fixture.SetListed(driver, true);
        UNIT_ASSERT(CreateInternalInterface(driver)->ScheduleFuture(grace).GetValue(TDuration::Seconds(10)));
        fixture.Table.Release.Signal();
        UNIT_ASSERT(unary.GetValue(TDuration::Seconds(10)).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(session.KeepAlive().GetValueSync().GetStatus(), EStatus::BAD_SESSION);
        UNIT_ASSERT(client.CreateSession().GetValueSync().GetSession().KeepAlive().GetValueSync().IsSuccess());
    }

    Y_UNIT_TEST(RejectUnlistedSessionOwners) {
        TEndpointRemovalFixture fixture(42);
        fixture.Table.SessionId = "ydb://session/3?node_id=1";
        TDriver driver(fixture.Config());
        TTableClient table(driver);
        NQuery::TQueryClient query(driver);
        UNIT_ASSERT_VALUES_EQUAL(table.GetSession().ExtractValueSync().GetStatus(), EStatus::BAD_SESSION);
        UNIT_ASSERT_VALUES_EQUAL(query.GetSession().ExtractValueSync().GetStatus(), EStatus::BAD_SESSION);
        UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 0);
    }

    Y_UNIT_TEST(EndpointRemovedDuringSessionCreation) {
        for (const bool immediate : {false, true}) {
            TEndpointRemovalFixture fixture;
            auto config = fixture.Config();
            if (immediate) {
                config.SetEndpointRemovalGracePeriod(TDuration::Zero());
            }
            TDriver driver(config);
            TTableClient client(driver);
            fixture.Table.BlockCreation = true;
            Y_DEFER { fixture.Table.Release.Signal(); };
            auto session = client.CreateSession();
            UNIT_ASSERT(fixture.Table.CreateStarted.WaitT(TDuration::Seconds(10)));
            fixture.SetListed(driver, false);
            if (immediate) {
                UNIT_ASSERT_VALUES_EQUAL(session.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::CLIENT_CANCELLED);
            } else {
                fixture.SetListed(driver, true);
                fixture.Table.Release.Signal();
                UNIT_ASSERT_VALUES_EQUAL(session.GetValue(TDuration::Seconds(10)).GetStatus(), EStatus::BAD_SESSION);
            }
        }
    }

    Y_UNIT_TEST(InflightCallCanFinishDuringGrace) {
        TEndpointRemovalFixture fixture;
        TDriver driver(fixture.Config().SetEndpointRemovalGracePeriod(TDuration::Hours(1)));
        TTableClient client(driver);
        Y_DEFER { fixture.Table.Release.Signal(); };
        auto session = client.CreateSession().GetValueSync().GetSession();
        auto keepAlive = session.KeepAlive();
        UNIT_ASSERT(fixture.Table.UnaryStarted.WaitT(TDuration::Seconds(10)));
        fixture.SetListed(driver, false);
        fixture.Table.Release.Signal();
        UNIT_ASSERT(keepAlive.GetValue(TDuration::Seconds(10)).IsSuccess());
        driver.Stop(true);
    }

    Y_UNIT_TEST(RemovedNodesRetireTableAndQuerySessions) {
        TEndpointRemovalFixture fixture;
        TDriver driver(fixture.Config());
        TTableClient table(driver);
        NQuery::TQueryClient query(driver);
        Y_DEFER { fixture.Table.Release.Signal(); };
        {
            auto heldTable = table.GetSession().ExtractValueSync().GetSession();
            auto heldQuery = query.GetSession().ExtractValueSync().GetSession();
            auto unusedTable = table.GetSession().ExtractValueSync();
            auto unusedQuery = query.GetSession().ExtractValueSync();
            UNIT_ASSERT(unusedTable.IsSuccess() && unusedQuery.IsSuccess());
            // Extract the result so the producer's copy of the promise cannot retain the idle session.
            UNIT_ASSERT(table.GetSession().ExtractValueSync().IsSuccess());
            UNIT_ASSERT(query.GetSession().ExtractValueSync().IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 1);
            auto unary = heldTable.KeepAlive();
            UNIT_ASSERT(fixture.Table.UnaryStarted.WaitT(TDuration::Seconds(10)));
            fixture.SetListed(driver, false, false);
            UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 1);
            fixture.SetListed(driver, false);
            UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 0);
            UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 0);
            fixture.Table.Release.Signal();
            UNIT_ASSERT(unary.GetValue(TDuration::Seconds(10)).IsSuccess());
            fixture.SetListed(driver, true);
            UNIT_ASSERT_VALUES_EQUAL(heldTable.KeepAlive().GetValueSync().GetStatus(), EStatus::BAD_SESSION);
            UNIT_ASSERT_VALUES_EQUAL(heldQuery.BeginTransaction({}).GetValueSync().GetStatus(), EStatus::BAD_SESSION);
        }
        UNIT_ASSERT_VALUES_EQUAL(table.GetActiveSessionCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query.GetActiveSessionCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(table.GetCurrentPoolSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query.GetCurrentPoolSize(), 0);
        UNIT_ASSERT(table.GetSession().ExtractValueSync().IsSuccess());
        UNIT_ASSERT(query.GetSession().ExtractValueSync().IsSuccess());
    }

    Y_UNIT_TEST(RemovedNodesReleaseSessionSlotsToWaiters) {
        TEndpointRemovalFixture fixture;
        fixture.Table.Release.Signal();
        TDriver driver(fixture.Config());
        TTableClient table(driver, TClientSettings().SessionPoolSettings(TSessionPoolSettings().MaxActiveSessions(1)));
        NQuery::TQueryClient query(driver, NQuery::TClientSettings().SessionPoolSettings(
            NQuery::TSessionPoolSettings().MaxActiveSessions(1)));

        auto check = [&](auto& client) {
            decltype(client.GetSession()) waiter;
            {
                auto held = client.GetSession().ExtractValueSync();
                UNIT_ASSERT(held.IsSuccess());
                waiter = client.GetSession();
                fixture.SetListed(driver, false);
                fixture.SetListed(driver, true);
                UNIT_ASSERT(!waiter.HasValue());
            }
            UNIT_ASSERT(waiter.Wait(TDuration::Seconds(10)));
            {
                auto replacement = waiter.ExtractValueSync();
                UNIT_ASSERT(replacement.IsSuccess());
                UNIT_ASSERT_VALUES_EQUAL(client.GetActiveSessionCount(), 1);
            }
            UNIT_ASSERT_VALUES_EQUAL(client.GetActiveSessionCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(client.GetCurrentPoolSize(), 1);
        };

        check(table);
        check(query);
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
