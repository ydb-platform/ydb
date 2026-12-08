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
    Y_UNIT_TEST(DiscoveryDeadlineUsesStatusTime) {
        const auto deadline = TDeadline::AfterDuration(std::chrono::seconds(-10));
        const auto now = TInstant::Now();
        const std::string early = TStringBuilder() << "UNKNOWN:Error received from peer {created_time:\"" << now - TDuration::Seconds(20) << "\"}";
        const std::string expired = TStringBuilder() << "UNKNOWN:Error received from peer {created_time:\"" << now << "\"}";
        UNIT_ASSERT(!IsDiscoveryDeadlineExpired(early, deadline));
        UNIT_ASSERT(IsDiscoveryDeadlineExpired(expired, deadline));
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
            TManualEvent renewed, afterWithdrawal, releaseExpiredPoll;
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
                    if (poll == 2 && expectedPollTimeout == TDuration::MilliSeconds(150)) {
                        // Let the client deadline end this poll without racing a server deadline response.
                        releaseExpiredPoll.WaitT(TDuration::Seconds(10));
                        return grpc::Status::CANCELLED;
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
            Y_DEFER { releaseExpiredPoll.Signal(); };
            TDriver driver(config.SetEndpoint(address).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Sync));
            const bool expectPoll = expectedPollTimeout != TDuration::Zero();
            UNIT_ASSERT_VALUES_EQUAL(renewed.WaitT(TDuration::Seconds(expectPoll ? 10 : 1)), expectPoll);
            if (expectPoll) {
                const double seconds = expectedPollTimeout.SecondsFloat();
                UNIT_ASSERT_DOUBLES_EQUAL(pollTimeoutSeconds.load(), seconds, std::min(5.0, seconds));
                // Five 250 ms start intervals, with slack for transport and scheduling jitter.
                UNIT_ASSERT_GE(std::chrono::duration_cast<std::chrono::milliseconds>(pollSpan.load()).count(), 1100);
                UNIT_ASSERT(!afterWithdrawal.WaitT(TDuration::Seconds(1)));
            }
            UNIT_ASSERT_VALUES_EQUAL(initial.load(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(polls.load(), expectPoll ? expectedPolls : 0u);
        };
        check({}, true, TDuration::Minutes(1));
        check({}, false, TDuration::Zero());
        check(TDriverConfig().SetDiscoveryLongPolling(true, TDuration::MilliSeconds(150)), true, TDuration::MilliSeconds(150));
        check(TDriverConfig().SetDiscoveryLongPolling(false), true, TDuration::Zero());
        const auto timeout = TDuration::Seconds(20);
        check(TDriverConfig().SetDiscoveryLongPolling(true, timeout), true, timeout);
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
            .SetDiscoveryMode(EDiscoveryMode::Async).SetMaxQueuedRequests(1)
            .SetDiscoveryLongPolling(true, TDuration::Minutes(5)));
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
        const auto refresh = state->EndpointPool.Worker->UpdateAsync(TEndpointPool::EUpdate::UserRequest);
        UNIT_ASSERT(refresh.Initialized());
        auto expired = client.CreateSession(TCreateSessionSettings().ClientTimeout(TDuration::MilliSeconds(100)));
        UNIT_ASSERT_VALUES_EQUAL(expired.GetValue(TDuration::Seconds(3)).GetStatus(), EStatus::CLIENT_DEADLINE_EXCEEDED);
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

    Y_UNIT_TEST(DiscoveryDeadlineAndCancellationOffBusyWorkers) {
        for (bool cancel : {false, true}) {
            TPortManager ports;
            TMockDiscoveryService service;
            service.MockResults["/Root"];
            const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
            auto server = StartGrpcServer(address, service);
            TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root")
                .SetDiscoveryMode(EDiscoveryMode::Async).SetClientThreadsNum(1).SetNetworkThreadsNum(1));
            auto connections = CreateInternalInterface(driver);
            auto state = connections->GetDriverState({}, {}, {}, {}, {});
            const auto wait = TDuration::Seconds(4);
            UNIT_ASSERT(state->DiscoveryCompleted().Wait(wait));

            auto cqEntered = std::make_shared<TManualEvent>();
            auto releaseCq = std::make_shared<TManualEvent>();
            Y_DEFER { releaseCq->Signal(); };
            connections->ScheduleCallback(TDuration::Zero(), [cqEntered, releaseCq](bool ok) {
                if (ok) {
                    cqEntered->Signal();
                    releaseCq->WaitT(TDuration::Seconds(8));
                }
            });
            UNIT_ASSERT(cqEntered->WaitT(wait));

            auto observed = NThreading::NewPromise<EStatus>();
            auto submitted = NThreading::NewPromise<void>();
            connections->PostToResponseQueue([client = TTableClient(driver), observed, submitted, cancel]() mutable {
                auto result = client.CreateSession(TCreateSessionSettings().ClientTimeout(cancel ? TDuration::Max() : TDuration::MilliSeconds(200)));
                submitted.SetValue();
                if (result.Wait(TDuration::Seconds(2))) {
                    observed.SetValue(result.GetValue().GetStatus());
                } else {
                    observed.SetValue(EStatus::CLIENT_INTERNAL_ERROR);
                }
            });
            UNIT_ASSERT(submitted.GetFuture().Wait(wait));
            if (cancel) {
                driver.Stop(false);
            }
            UNIT_ASSERT_VALUES_EQUAL(observed.GetFuture().GetValue(wait),
                cancel ? EStatus::CLIENT_CANCELLED : EStatus::CLIENT_DEADLINE_EXCEEDED);
        }
    }

    Y_UNIT_TEST(SyncDiscoveryOnSharedResponseExecutor) {
        TPortManager ports;
        TMockDiscoveryService service;
        service.MockResults["/Root"];
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, service);
        auto executor = CreateThreadPoolExecutor(1, 1);
        auto credentials = std::make_shared<TDeferredCredentialsFactory>();
        TDriver first(TDriverConfig().SetEndpoint(address).SetExecutor(executor));
        TDriver second(TDriverConfig().SetEndpoint(address).SetExecutor(executor).SetCredentialsProviderFactory(credentials));
        auto connections = CreateInternalInterface(first);
        auto constructed = NThreading::NewPromise<void>();
        connections->PostToResponseQueue([second, constructed]() mutable {
            TTableClient client(second, TClientSettings().Database("/Root"));
            constructed.SetValue();
        });

        const bool returned = constructed.GetFuture().Wait(TDuration::Seconds(2));
        credentials->SetReady();
        UNIT_ASSERT(constructed.GetFuture().Wait(TDuration::Seconds(4)));
        UNIT_ASSERT(returned);
    }

    Y_UNIT_TEST(StopWithQueuedReadinessOnSharedExecutor) {
        struct TExecutor : IExecutor {
            IExecutor::TPtr Pool = CreateThreadPoolExecutor(1, 1);
            TManualEvent Queued;
            std::atomic_uint Count = 0;
            std::mutex Lock;
            TFunction Ready;
            void DoStart() override { Pool->Start(); }
            void Stop() override { Pool->Stop(); }
            bool IsAsync() const override { return true; }
            void Post(TFunction&& f) override {
                if (++Count != 2) {
                    Pool->Post(std::move(f));
                    return;
                }
                {
                    std::lock_guard lock(Lock);
                    Ready = std::move(f);
                }
                Pool->Post([this] { DrainReady(); });
                Queued.Signal();
            }
            void DrainReady() {
                TFunction task;
                {
                    std::lock_guard lock(Lock);
                    task = std::exchange(Ready, {});
                }
                if (task) {
                    task();
                }
            }
        };
        auto executor = std::make_shared<TExecutor>();
        TDriver driver(TDriverConfig().SetEndpoint("localhost:1").SetExecutor(executor));
        auto connections = CreateInternalInterface(driver);
        auto ready = NThreading::NewPromise<void>();
        auto stopped = NThreading::NewPromise<void>();
        executor->Post([driver, executor, stopped]() mutable {
            if (executor->Queued.WaitT(TDuration::Seconds(4))) {
                driver.Stop(true);
                stopped.SetValue();
            }
        });
        connections->PublishReadiness(ready, connections->CreateContext());
        // Unblock a failing implementation before unwinding the fixture.
        auto completed = stopped.GetFuture();
        const bool returned = completed.Wait(TDuration::Seconds(3));
        if (!returned) {
            executor->DrainReady();
        }
        executor->Stop();
        UNIT_ASSERT(returned);
        UNIT_ASSERT(ready.GetFuture().HasValue());
    }

    Y_UNIT_TEST(ShutdownAfterRejectedReadiness) {
        struct TExecutor : IExecutor {
            void DoStart() override {}
            void Stop() override {}
            bool IsAsync() const override { return true; }
            void Post(TFunction&& f) override {
                if (LastTask) {
                    Rejected.Signal();
                    ythrow TThreadPoolException();
                }
                LastTask = std::move(f);
                LastTask();
            }
            TFunction LastTask;
            TManualEvent Rejected;
        };
        auto executor = std::make_shared<TExecutor>();
        TDriver driver(TDriverConfig().SetEndpoint("localhost:1").SetExecutor(executor));
        auto connections = CreateInternalInterface(driver);
        auto publish = [&] {
            auto ready = NThreading::NewPromise<void>();
            connections->PublishReadiness(ready, connections->CreateContext());
            return ready.GetFuture();
        };
        UNIT_ASSERT(publish().Wait(TDuration::Seconds(5)));
        auto pending = publish();
        UNIT_ASSERT(executor->Rejected.WaitT(TDuration::Seconds(5)));
        driver.Stop(true);
        UNIT_ASSERT(pending.HasValue());
    }

    Y_UNIT_TEST(AdmittedRequestCompletesBeforeReadinessCallback) {
        TPortManager ports;
        TMockDiscoveryService service;
        service.MockResults["/Root"];
        TManualEvent requested, release;
        service.OnListEndpoints = [&](const auto&, const auto&) {
            requested.Signal();
            release.WaitT(TDuration::Seconds(5));
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "discovery failed");
        };
        const std::string address = TStringBuilder() << "127.0.0.1:" << ports.GetPort();
        auto server = StartGrpcServer(address, service);
        TDriver driver(TDriverConfig().SetEndpoint(address).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Async).SetClientThreadsNum(1));
        Y_DEFER { release.Signal(); };
        UNIT_ASSERT(requested.WaitT(TDuration::Seconds(3)));

        auto state = CreateInternalInterface(driver)->GetDriverState({}, {}, {}, {}, {});
        TTableClient client(driver);
        auto waiting = client.CreateSession();
        auto result = NThreading::NewPromise<EStatus>();
        state->DiscoveryCompleted().Subscribe([waiting, result](const auto&) mutable {
            if (waiting.Wait(TDuration::Seconds(2))) {
                result.SetValue(waiting.GetValue().GetStatus());
            } else {
                result.SetValue(EStatus::CLIENT_INTERNAL_ERROR);
            }
        });
        release.Signal();
        UNIT_ASSERT_VALUES_EQUAL(result.GetFuture().GetValue(TDuration::Seconds(4)), EStatus::TRANSPORT_UNAVAILABLE);
    }
}
