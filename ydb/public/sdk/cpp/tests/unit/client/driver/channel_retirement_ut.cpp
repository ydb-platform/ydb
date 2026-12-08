#include "driver_test_mocks.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <util/generic/scope.h>
#include <util/system/event.h>

#include <atomic>
#include <chrono>
#include <thread>

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYdb::NSdkTest;

Y_UNIT_TEST_SUITE(ChannelRetirement) {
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
            table.ReportPeer = true;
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
            hashed.set_snapshot_hash("other");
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
            TDriver secondary(defaults.GetConfig().SetGrpcChannelCloseTimeout(grace).SetDiscoveryLongPolling(longPolling).SetSocketIdleTimeout(TDuration::Max()));
            TDriver driver(secondary.GetConfig().SetDatabase("/Root").SetUsePerChannelTcpConnection(longPolling));
            auto impl = CreateInternalInterface(driver);
            auto first = impl->GetDriverState({}, {}, {}, {}, {});
            const auto& otherDriver = longPolling ? driver : secondary;
            auto otherImpl = CreateInternalInterface(otherDriver);
            auto other = withSibling
                ? otherImpl->GetDriverState("/Root", {}, {}, {}, CreateOAuthCredentialsProviderFactory("other")) : nullptr;
            auto publish = [&](bool available) {
                present = available;
                UNIT_ASSERT(first->EndpointPool.UpdateAsync().first.GetValue(wait).DiscoveryStatus.Ok());
            };
            auto connected = NThreading::NewPromise<NYdbGrpc::IStreamRequestReadProcessor<Ydb::Table::ExecuteScanQueryPartialResponse>::TPtr>();
            impl->StartReadStream<TService, Ydb::Table::ExecuteScanQueryRequest, Ydb::Table::ExecuteScanQueryPartialResponse>({},
                [connected](TPlainStatus, auto stream) mutable { connected.SetValue(std::move(stream)); },
                &TService::Stub::AsyncStreamExecuteScanQuery, first, {});
            auto stream = connected.GetFuture().GetValue(wait);
            UNIT_ASSERT(stream);
            const auto oldPeer = table.FirstRead.GetFuture().GetValue(wait);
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
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
                UNIT_ASSERT_VALUES_EQUAL(oldPeer, table.OtherRead.GetFuture().GetValue(wait));
#endif
            }
            auto finished = NThreading::NewPromise<std::pair<int, TClock::time_point>>();
            stream->AddFinishedCallback([finished](auto status) mutable { finished.SetValue({status.GRpcStatusCode, TClock::now()}); });
            TTableClient client(driver);
            auto attempts = std::make_shared<std::atomic_uint>(0);
            auto unary = client.RetryOperation<TCreateSessionResult>([attempts](TTableClient& tableClient) {
                ++*attempts;
                return tableClient.CreateSession();
            }, TRetryOperationSettings().Idempotent(true).MaxRetries(2));
            UNIT_ASSERT(table.FirstSession.GetFuture().Wait(wait));
            auto old = first->EndpointPool.GetEndpoint(1, true).Channel->Stop.get_token();
            const auto removedAt = TClock::now();
            publish(false);
            if (grace == TDuration::Zero()) {
                UNIT_ASSERT(old.stop_requested());
            }
            UNIT_ASSERT(client.CreateSession().GetValue(wait).IsSuccess());
            UNIT_ASSERT(healthy.SessionStarted.GetFuture().HasValue());
            publish(true);
            std::optional<TScanQueryPartIterator> replacement;
            if (!withSibling) {
                replacement.emplace(openStream(driver));
                UNIT_ASSERT_UNEQUAL(oldPeer, table.OtherRead.GetFuture().GetValue(wait));
            }
            if (grace != TDuration::Zero()) {
                UNIT_ASSERT(!old.stop_requested());
            }
            const auto [code, finishedAt] = finished.GetFuture().GetValue(wait);
            UNIT_ASSERT_VALUES_EQUAL(code, static_cast<int>(grpc::StatusCode::CANCELLED));
            UNIT_ASSERT(finishedAt - removedAt >= std::chrono::microseconds(grace.MicroSeconds()));
            UNIT_ASSERT_VALUES_EQUAL(unary.GetValue(wait).GetStatus(), EStatus::CLIENT_CANCELLED);
            UNIT_ASSERT_VALUES_EQUAL(attempts->load(), 1u);
            if (withSibling) {
                for (const auto* token : {"other", "new-token"}) {
                    auto shared = TTableClient(otherDriver, TClientSettings().Database("/Root").AuthToken(token)).CreateSession().GetValue(wait);
                    UNIT_ASSERT(shared.IsSuccess());
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
                    UNIT_ASSERT_VALUES_EQUAL(oldPeer, shared.GetSession().GetId());
#endif
                }
            }
            auto session = client.CreateSession().GetValue(wait);
            UNIT_ASSERT(session.IsSuccess());
            UNIT_ASSERT_UNEQUAL(oldPeer, session.GetSession().GetId());
            if (!replacement) {
                replacement.emplace(openStream(driver));
            }
            UNIT_ASSERT(replacement->ReadNext().GetValue(wait).EOS());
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
