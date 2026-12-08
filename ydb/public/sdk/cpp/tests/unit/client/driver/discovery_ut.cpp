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
#include <array>
#include <future>

using namespace NYdb;
using namespace NYdb::NTable;
using namespace NYdb::NSdkTest;

Y_UNIT_TEST_SUITE(Discovery) {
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
}
