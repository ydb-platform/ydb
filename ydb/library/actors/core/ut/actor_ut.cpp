#include "actor.h"
#include "events.h"
#include "actorsystem.h"
#include "executor_pool_basic.h"
#include "scheduler_basic.h"
#include "actor_bootstrapped.h"
#include "actor_benchmark_helper.h"
#include "thread_context.h"
#include "subsystems/stats.h"

#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/actors/util/threadparkpad.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/system/rwlock.h>
#include <util/system/hp_timer.h>

#include <array>
#include <atomic>
#include <chrono>

using namespace NActors;
using namespace NActors::NTests;

Y_UNIT_TEST_SUITE(ActorBenchmark) {

    using TActorBenchmark = ::NActors::NTests::TActorBenchmark<>;
    using TSettings = TActorBenchmark::TSettings;
    using TSendReceiveActorParams = TActorBenchmark::TSendReceiveActorParams;

    struct TWakerBurstCounters {
        std::atomic<ui32> Remaining = 0;
        TThreadParkPad Completed;
    };

    class TWakerBurstActor : public TActor<TWakerBurstActor> {
    public:
        explicit TWakerBurstActor(TWakerBurstCounters* counters)
            : TActor<TWakerBurstActor>(&TWakerBurstActor::StateFunc)
            , Counters(counters)
        {}

        STFUNC(StateFunc) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvPing, Handle);
            }
        }

    private:
        void Handle(TEvents::TEvPing::TPtr&) {
            if (Counters->Remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                Counters->Completed.Unpark();
            }
        }

        TWakerBurstCounters* const Counters;
    };

    struct TWakerBurstStats {
        ui64 Mean = 0;
        ui64 P50 = 0;
        ui64 P95 = 0;
    };

    TWakerBurstStats CalculateWakerBurstStats(TVector<ui64> values) {
        Sort(values);
        ui64 sum = 0;
        for (ui64 value : values) {
            sum += value;
        }
        return {
            .Mean = sum / values.size(),
            .P50 = values[values.size() / 2],
            .P95 = values[(values.size() * 95) / 100],
        };
    }

    void RunWakerMessageBurstsBenchmark(bool enableWaker) {
        constexpr ui32 Threads = 8;
        constexpr ui32 Rounds = 100;
        const TDuration idleDuration = TDuration::MilliSeconds(10);
        constexpr std::array<ui32, 3> MessageCounts = {Threads, 10 * Threads, 100 * Threads};

        auto setup = TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, Threads, false, false);
        auto& config = setup->CpuManager.Basic.back();
        config.EnableWaker = enableWaker;
        config.SpinThreshold = 0;

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TWakerBurstCounters counters;
        TVector<TActorId> actors;
        actors.reserve(Threads);
        for (ui32 i = 0; i < Threads; ++i) {
            actors.push_back(actorSystem.Register(new TWakerBurstActor(&counters)));
        }

        for (ui32 messageCount : MessageCounts) {
            TVector<ui64> sendTimes;
            TVector<ui64> completionTimes;
            sendTimes.reserve(Rounds);
            completionTimes.reserve(Rounds);

            for (ui32 round = 0; round < Rounds; ++round) {
                TVector<THolder<TEvents::TEvPing>> events;
                events.reserve(messageCount);
                for (ui32 i = 0; i < messageCount; ++i) {
                    events.emplace_back(MakeHolder<TEvents::TEvPing>());
                }

                Sleep(idleDuration);
                counters.Remaining.store(messageCount, std::memory_order_release);

                const auto started = std::chrono::steady_clock::now();
                for (ui32 i = 0; i < messageCount; ++i) {
                    actorSystem.Send(actors[i % Threads], events[i].Release());
                }
                const auto sent = std::chrono::steady_clock::now();
                counters.Completed.Park();
                const auto completed = std::chrono::steady_clock::now();

                sendTimes.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(sent - started).count());
                completionTimes.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(completed - started).count());
            }

            const auto sendStats = CalculateWakerBurstStats(std::move(sendTimes));
            const auto completionStats = CalculateWakerBurstStats(std::move(completionTimes));
            Cout << "waker=" << (enableWaker ? "on" : "off")
                 << ",messages=" << messageCount
                 << ",send_mean_ns=" << sendStats.Mean
                 << ",send_p50_ns=" << sendStats.P50
                 << ",send_p95_ns=" << sendStats.P95
                 << ",completion_mean_ns=" << completionStats.Mean
                 << ",completion_p50_ns=" << completionStats.P50
                 << ",completion_p95_ns=" << completionStats.P95
                 << Endl;
        }

        actorSystem.Stop();
    }

    void RunWakerSaturatedBenchmark(bool enableWaker) {
        constexpr ui32 Threads = 8;
        constexpr ui32 ActorPairs = 2 * Threads;
        constexpr ui32 InFlight = 1;
        const TDuration duration = TDuration::Seconds(1);

        const auto stats = TActorBenchmark::CountStats([=] {
            return TActorBenchmark::BenchContentedThreads(
                Threads,
                ActorPairs,
                TActorBenchmark::EPoolType::Basic,
                ESendingType::Common,
                duration,
                InFlight,
                enableWaker);
        });
        const double elapsedSeconds = stats.ElapsedTime.Mean / 1e9;
        const ui64 eventsPerSecond = stats.SentEvents.Mean / elapsedSeconds;
        Cout << "waker=" << (enableWaker ? "on" : "off")
             << ",threads=" << Threads
             << ",actor_pairs=" << ActorPairs
             << ",in_flight=" << InFlight
             << ",messages_per_second=" << eventsPerSecond
             << Endl;
    }

    class TLongRunningActor : public TActorBootstrapped<TLongRunningActor> {
        public:
            TLongRunningActor(std::atomic<bool>& stop, ui64 seconds, TThreadParkPad* startPad)
                : Seconds(seconds)
                , StartPad(startPad)
                , StopFlag(stop)
            {}

            void Bootstrap() {
                Cerr << "Unpark startPad" << Endl;
                StartPad->Unpark();
                constexpr ui64 BufferSize = 10000;
                TInstant start = TActivationContext::Now();
                ui64 counter = 0;
                Buffer.resize(BufferSize);
                while (!StopFlag && TActivationContext::Now() - start < TDuration::Seconds(Seconds)) {
                    counter++;
                    ui64 sum = counter;
                    for (ui64 i = 0; i < BufferSize; i++) {
                        sum += Buffer[i];
                    }
                    Buffer[counter % BufferSize] = sum;
                }
                PassAway();
            }
        private:
            TVector<ui64> Buffer;
            ui64 Seconds;
            TThreadParkPad* StartPad;
            std::atomic<bool>& StopFlag;
    };

    Y_UNIT_TEST(GetStatisticsWithLongRunningActor) {
        THolder<TActorSystemSetup> setup =  TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 1, true, false);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TThreadParkPad startPad;
        TThreadParkPad stopPad;
        std::atomic<i64> actorsAlive = 0;
        std::atomic<bool> stop = false;

        THolder<IActor> longRunningActor{
            new TTestEndDecorator(THolder(new TLongRunningActor(stop, 1, &startPad)), &stopPad, &actorsAlive)
        };
        actorSystem.Register(longRunningActor.Release(), TMailboxType::HTSwap, 0);

        Cerr << "Park startPad" << Endl;
        startPad.Park();

        ui64 CpuUs = 0;
        ui64 ElapsedUs = 0;
        ui64 SafeElapsedUs= 0;
        for (ui32 i = 0; i < 10; ++i) {
            NanoSleep(1'000'000);
            TVector<TExecutorThreadStats> executorThreadStats;
            TExecutorPoolStats poolStats;
            GetActorSystemStats(actorSystem).GetPoolStats(0, poolStats, executorThreadStats);

            ui64 newCpuUs = 0;
            ui64 newElapsedUs = 0;
            ui64 newSafeElapsedUs = 0;
            for (auto &thread : executorThreadStats) {
                newCpuUs += thread.CpuUs;
                newElapsedUs += Ts2Us(thread.ElapsedTicks);
                newSafeElapsedUs += Ts2Us(thread.SafeElapsedTicks);
            }

            Cerr << "Iteration " << i << " completed" << Endl;
            Cerr << "CpuUs: " << CpuUs << " new: " << newCpuUs << Endl;
            Cerr << "ElapsedUs: " << ElapsedUs << " new: " << newElapsedUs << Endl;
            Cerr << "SafeElapsedUs: " << SafeElapsedUs << " new: " << newSafeElapsedUs << Endl;

            UNIT_ASSERT_VALUES_UNEQUAL(CpuUs, newCpuUs);
            UNIT_ASSERT_VALUES_UNEQUAL(ElapsedUs, newElapsedUs);
            UNIT_ASSERT_VALUES_UNEQUAL(SafeElapsedUs, newSafeElapsedUs);

            CpuUs = newCpuUs;
            ElapsedUs = newElapsedUs;
            SafeElapsedUs = newSafeElapsedUs;
        }
        stop = true;

        Cerr << "Park stopPad" << Endl;
        stopPad.Park();
        actorSystem.Stop();
    }

    Y_UNIT_TEST(WithOnlyOneSharedExecutors) {
        THolder<TActorSystemSetup> setup =  TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 1, 1, true);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TThreadParkPad pad;
        std::atomic<i64> actorsAlive = 0;
        THPTimer Timer;

        ui64 eventsPerPair = 1000;

        Timer.Reset();
        ui32 followerPoolId = 0;
        ui32 leaderPoolId = 0;
        TActorId followerId = actorSystem.Register(
            new TActorBenchmark::TSendReceiveActor(
                TSendReceiveActorParams{.OtherEvents=eventsPerPair / 2, .Allocation=true, .ToSchedule=false}
            ),
            TMailboxType::HTSwap,
            followerPoolId
        );
        THolder<IActor> leader{
            new TTestEndDecorator(THolder(new TActorBenchmark::TSendReceiveActor(
                TSendReceiveActorParams{.OwnEvents=eventsPerPair / 2, .Receivers={followerId}, .Allocation=true}
            )),
            &pad,
            &actorsAlive)
        };
        actorSystem.Register(leader.Release(), TMailboxType::HTSwap, leaderPoolId);

        pad.Park();
        auto elapsedTime = Timer.Passed() /  (TSettings::TotalEventsAmountPerThread * 4);
        actorSystem.Stop();

        TExecutorThreadStats aggregated;
        TVector<TExecutorThreadStats> stats;
        TVector<TExecutorThreadStats> sharedStats;
        TExecutorPoolStats poolStats;
        GetActorSystemStats(actorSystem).GetPoolStats(0, poolStats, stats, sharedStats);
        // Sum all per-thread counters into the 0th element
        for (auto &stat : stats) {
            aggregated.Aggregate(stat);
        }
        for (auto &stat : sharedStats) {
            aggregated.Aggregate(stat);
        }

        Cerr << "Completed " << 1e9 * elapsedTime << Endl;
        Cerr << "Elapsed " << Ts2Us(aggregated.ElapsedTicks) << "us" << Endl;
    }


    Y_UNIT_TEST(WithOnlyOneNotSharedExecutors) {
        THolder<TActorSystemSetup> setup =  TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 1, 1, false);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TThreadParkPad pad;
        std::atomic<i64> actorsAlive = 0;
        THPTimer Timer;

        ui64 eventsPerPair = 1000;
        //ui64 eventsPerPair = 100000000;

        Timer.Reset();
        ui32 followerPoolId = 0;
        ui32 leaderPoolId = 0;
        TActorId followerId = actorSystem.Register(
            new TActorBenchmark::TSendReceiveActor(
                TSendReceiveActorParams{.OtherEvents=eventsPerPair / 2, .Allocation=true}
            ),
            TMailboxType::HTSwap,
            followerPoolId
        );
        THolder<IActor> leader{
            new TTestEndDecorator(THolder(new TActorBenchmark::TSendReceiveActor(
                TSendReceiveActorParams{.OwnEvents=eventsPerPair / 2, .Receivers={followerId}, .Allocation=true}
            )),
            &pad,
            &actorsAlive)
        };
        actorSystem.Register(leader.Release(), TMailboxType::HTSwap, leaderPoolId);

        pad.Park();
        auto elapsedTime = Timer.Passed() /  (TSettings::TotalEventsAmountPerThread * 4);
        actorSystem.Stop();

        TExecutorThreadStats aggregated;
        TVector<TExecutorThreadStats> stats;
        TVector<TExecutorThreadStats> sharedStats;
        TExecutorPoolStats poolStats;
        GetActorSystemStats(actorSystem).GetPoolStats(0, poolStats, stats, sharedStats);
        // Sum all per-thread counters into the 0th element
        for (auto &stat : stats) {
            aggregated.Aggregate(stat);
        }
        for (auto &stat : sharedStats) {
            aggregated.Aggregate(stat);
        }

        Cerr << "Completed " << 1e9 * elapsedTime << Endl;
        Cerr << "Elapsed " << Ts2Us(aggregated.ElapsedTicks) << "us" << Endl;
    }

    Y_UNIT_TEST(WithOnlyOneSharedAndOneCommonExecutors) {
        THolder<TActorSystemSetup> setup =  TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 2, true, true);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TThreadParkPad pad;
        std::atomic<i64> actorsAlive = 0;
        THPTimer Timer;

        ui64 eventsPerPair = 1000;

        Timer.Reset();
        ui32 followerPoolId = 0;
        ui32 leaderPoolId = 0;
        for (ui32 idx = 0; idx < 50; ++idx) {
            TActorId followerId = actorSystem.Register(
                new TActorBenchmark::TSendReceiveActor(
                    TSendReceiveActorParams{.OtherEvents=eventsPerPair / 2, .Allocation=true}
                ),
                TMailboxType::HTSwap,
                followerPoolId
            );
            THolder<IActor> leader{
                new TTestEndDecorator(THolder(new TActorBenchmark::TSendReceiveActor(
                    TSendReceiveActorParams{.OwnEvents=eventsPerPair / 2, .Receivers={followerId}, .Allocation=true}
                )),
                &pad,
                &actorsAlive)
            };
            actorSystem.Register(leader.Release(), TMailboxType::HTSwap, leaderPoolId);
        }

        pad.Park();
        auto elapsedTime = Timer.Passed() /  (TSettings::TotalEventsAmountPerThread * 4);
        actorSystem.Stop();

        Cerr << "Completed " << 1e9 * elapsedTime << Endl;
    }

    Y_UNIT_TEST(WithSharedExecutors) {
        THolder<TActorSystemSetup> setup =  TActorBenchmark::GetActorSystemSetup();
         TActorBenchmark::AddBasicPool(setup, 2, 1, false);
         TActorBenchmark::AddBasicPool(setup, 2, 1, true);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TThreadParkPad pad;
        std::atomic<i64> actorsAlive = 0;
        THPTimer Timer;

        ui64 eventsPerPair = 100000 * 4 / 60;
        //ui64 eventsPerPair = TSettings::TotalEventsAmountPerThread * 4 / 60;

        Timer.Reset();
        for (ui32 i = 0; i < 50; ++i) {
            ui32 followerPoolId = 0;
            ui32 leaderPoolId = 0;
            TActorId followerId = actorSystem.Register(
                new TActorBenchmark::TSendReceiveActor(
                    TSendReceiveActorParams{.OtherEvents=eventsPerPair / 2, .Allocation=true}
                ),
                TMailboxType::HTSwap,
                followerPoolId
            );
            THolder<IActor> leader{
                new TTestEndDecorator(
                    THolder(new TActorBenchmark::TSendReceiveActor(
                        TSendReceiveActorParams{.OwnEvents=eventsPerPair / 2, .Receivers={followerId}, .Allocation=true}
                    )),
                    &pad,
                    &actorsAlive
                )
            };
            actorSystem.Register(leader.Release(), TMailboxType::HTSwap, leaderPoolId);
        }
        for (ui32 i = 0; i < 10; ++i) {
            ui32 followerPoolId = 1;
            ui32 leaderPoolId = 1;
            TActorId followerId = actorSystem.Register(
                new TActorBenchmark::TSendReceiveActor(
                    TSendReceiveActorParams{.OtherEvents=eventsPerPair / 2, .Allocation=true}
                ),
                TMailboxType::HTSwap,
                followerPoolId
            );
            THolder<IActor> leader{
                new TTestEndDecorator(
                    THolder(new TActorBenchmark::TSendReceiveActor(
                        TSendReceiveActorParams{.OwnEvents=eventsPerPair / 2, .Receivers={followerId}, .Allocation=true}
                    )),
                    &pad,
                    &actorsAlive
                )
            };
            actorSystem.Register(leader.Release(), TMailboxType::HTSwap, leaderPoolId);
        }

        pad.Park();
        auto elapsedTime = Timer.Passed() /  (4 * TSettings::TotalEventsAmountPerThread);
        actorSystem.Stop();

        TExecutorThreadStats aggregated;
        TVector<TExecutorThreadStats> stats;
        TVector<TExecutorThreadStats> sharedStats;
        TExecutorPoolStats poolStats;
        GetActorSystemStats(actorSystem).GetPoolStats(0, poolStats, stats, sharedStats);
        // Sum all per-thread counters into the 0th element
        for (auto &stat : stats) {
            aggregated.Aggregate(stat);
        }
        for (auto &stat : sharedStats) {
            aggregated.Aggregate(stat);
        }

        Cerr << "Completed " << 1e9 * elapsedTime << Endl;
        Cerr << "Elapsed " << Ts2Us(aggregated.ElapsedTicks) << "us" << Endl;
    }

    Y_UNIT_TEST(WithoutSharedExecutors) {
        THolder<TActorSystemSetup> setup =  TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 2, 1, 0);
        TActorBenchmark::AddBasicPool(setup, 2, 1, 0);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TThreadParkPad pad;
        std::atomic<i64> actorsAlive = 0;
        THPTimer Timer;

        ui64 eventsPerPair = 100000 * 4 / 60;
        //ui64 eventsPerPair = TSettings::TotalEventsAmountPerThread * 4 / 60;

        Timer.Reset();
        for (ui32 i = 0; i < 50; ++i) {
            ui32 followerPoolId = 0;
            ui32 leaderPoolId = 0;
            TActorId followerId = actorSystem.Register(
                new TActorBenchmark::TSendReceiveActor(
                    TSendReceiveActorParams{.OtherEvents=eventsPerPair / 2, .Allocation=true}
                ),
                TMailboxType::HTSwap,
                followerPoolId
            );
            THolder<IActor> leader{
                new TTestEndDecorator(
                    THolder(new TActorBenchmark::TSendReceiveActor(
                        TSendReceiveActorParams{.OwnEvents=eventsPerPair / 2, .Receivers={followerId}, .Allocation=true}
                    )),
                    &pad,
                    &actorsAlive
                )
            };
            actorSystem.Register(leader.Release(), TMailboxType::HTSwap, leaderPoolId);
        }
        for (ui32 i = 0; i < 10; ++i) {
            ui32 followerPoolId = 1;
            ui32 leaderPoolId = 1;
            TActorId followerId = actorSystem.Register(
                new TActorBenchmark::TSendReceiveActor(
                    TSendReceiveActorParams{.OtherEvents=eventsPerPair / 2, .Allocation=true}
                ),
                TMailboxType::HTSwap,
                followerPoolId
            );
            THolder<IActor> leader{
                new TTestEndDecorator(
                    THolder(new TActorBenchmark::TSendReceiveActor(
                        TSendReceiveActorParams{.OwnEvents=eventsPerPair / 2, .Receivers={followerId}, .Allocation=true}
                    )),
                    &pad,
                    &actorsAlive
                )
            };
            actorSystem.Register(leader.Release(), TMailboxType::HTSwap, leaderPoolId);
        }

        pad.Park();
        auto elapsedTime = Timer.Passed() /  (4 * TSettings::TotalEventsAmountPerThread);
        actorSystem.Stop();

        TExecutorThreadStats aggregated;
        TVector<TExecutorThreadStats> stats;
        TVector<TExecutorThreadStats> sharedStats;
        TExecutorPoolStats poolStats;
        GetActorSystemStats(actorSystem).GetPoolStats(0, poolStats, stats, sharedStats);
        // Sum all per-thread counters into the 0th element
        for (auto &stat : stats) {
            aggregated.Aggregate(stat);
        }
        for (auto &stat : sharedStats) {
            aggregated.Aggregate(stat);
        }

        Cerr << "Completed " << 1e9 * elapsedTime << Endl;
        Cerr << "Elapsed " << Ts2Us(aggregated.ElapsedTicks) << "us" << Endl;
    }

    Y_UNIT_TEST(SendReceive1Pool1ThreadAlloc) {
        for (const auto& mType : TSettings::MailboxTypes) {
            auto stats =  TActorBenchmark::CountStats([mType] {
                return  TActorBenchmark::BenchSendReceive(true, mType, TActorBenchmark::EPoolType::Basic, ESendingType::Common);
            });
            Cerr << stats.ToString() << " " << mType << Endl;
            stats =  TActorBenchmark::CountStats([mType] {
                return  TActorBenchmark::BenchSendReceive(true, mType, TActorBenchmark::EPoolType::Basic, ESendingType::Lazy);
            });
            Cerr << stats.ToString() << " " << mType << " Lazy" << Endl;
            stats =  TActorBenchmark::CountStats([mType] {
                return  TActorBenchmark::BenchSendReceive(true, mType, TActorBenchmark::EPoolType::Basic, ESendingType::Tail);
            });
            Cerr << stats.ToString() << " " << mType << " Tail" << Endl;
        }
    }

    Y_UNIT_TEST(WakerMessageBurstsBenchmark) {
        RunWakerMessageBurstsBenchmark(false);
        RunWakerMessageBurstsBenchmark(true);
    }

    Y_UNIT_TEST(WakerSaturatedBenchmark) {
        RunWakerSaturatedBenchmark(false);
        RunWakerSaturatedBenchmark(true);
    }

    Y_UNIT_TEST(WakerIdleStatistics) {
        constexpr ui64 SampleDurationUs = 200'000;

        auto setup = TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 1, false, false);
        auto& config = setup->CpuManager.Basic.back();
        config.EnableWaker = true;
        config.SpinThreshold = 0;

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        const auto getThreadStats = [&] {
            TExecutorPoolStats poolStats;
            TVector<TExecutorThreadStats> threadStats;
            GetActorSystemStats(actorSystem).GetPoolStats(0, poolStats, threadStats);
            UNIT_ASSERT_VALUES_EQUAL(threadStats.size(), 2);
            return threadStats[1];
        };

        Sleep(TDuration::MilliSeconds(50));
        const TExecutorThreadStats before = getThreadStats();
        Sleep(TDuration::MicroSeconds(SampleDurationUs));
        const TExecutorThreadStats after = getThreadStats();

        actorSystem.Stop();

        const ui64 parkedUs = Ts2Us(after.SafeParkedTicks - before.SafeParkedTicks);
        const ui64 elapsedUs = Ts2Us(after.SafeElapsedTicks - before.SafeElapsedTicks);
        const ui64 cpuUs = after.CpuUs - before.CpuUs;
        UNIT_ASSERT_GE_C(parkedUs, SampleDurationUs / 2,
            "parked_us# " << parkedUs << " elapsed_us# " << elapsedUs << " cpu_us# " << cpuUs);
        UNIT_ASSERT_LT_C(elapsedUs, SampleDurationUs / 2,
            "parked_us# " << parkedUs << " elapsed_us# " << elapsedUs << " cpu_us# " << cpuUs);
        UNIT_ASSERT_LT_C(cpuUs, SampleDurationUs / 2,
            "parked_us# " << parkedUs << " elapsed_us# " << elapsedUs << " cpu_us# " << cpuUs);
    }

    Y_UNIT_TEST(SendReceive1Pool1ThreadNoAlloc) {
        for (const auto& mType : TSettings::MailboxTypes) {
            auto stats =  TActorBenchmark::CountStats([mType] {
                return  TActorBenchmark::BenchSendReceive(false, mType, TActorBenchmark::EPoolType::Basic, ESendingType::Common);
            });
            Cerr << stats.ToString() << " " << mType << Endl;
            stats =  TActorBenchmark::CountStats([mType] {
                return  TActorBenchmark::BenchSendReceive(false, mType, TActorBenchmark::EPoolType::Basic, ESendingType::Lazy);
            });
            Cerr << stats.ToString() << " " << mType << " Lazy" << Endl;
            stats =  TActorBenchmark::CountStats([mType] {
                return  TActorBenchmark::BenchSendReceive(false, mType, TActorBenchmark::EPoolType::Basic, ESendingType::Tail);
            });
            Cerr << stats.ToString() << " " << mType << " Tail" << Endl;
        }
    }

    Y_UNIT_TEST(SendActivateReceive1Pool1ThreadAlloc) {
         TActorBenchmark::RunBenchSendActivateReceive(1, 1, true, TActorBenchmark::EPoolType::Basic);
    }

    Y_UNIT_TEST(SendActivateReceive1Pool1ThreadNoAlloc) {
         TActorBenchmark::RunBenchSendActivateReceive(1, 1, false, TActorBenchmark::EPoolType::Basic);
    }

    Y_UNIT_TEST(SendActivateReceive1Pool2ThreadsAlloc) {
         TActorBenchmark::RunBenchSendActivateReceive(1, 2, true, TActorBenchmark::EPoolType::Basic);
    }

    Y_UNIT_TEST(SendActivateReceive1Pool2ThreadsNoAlloc) {
         TActorBenchmark::RunBenchSendActivateReceive(1, 2, false, TActorBenchmark::EPoolType::Basic);
    }

    Y_UNIT_TEST(SendActivateReceive2Pool1ThreadAlloc) {
         TActorBenchmark::RunBenchSendActivateReceive(2, 1, true, TActorBenchmark::EPoolType::Basic);
    }

    Y_UNIT_TEST(SendActivateReceive2Pool1ThreadNoAlloc) {
         TActorBenchmark::RunBenchSendActivateReceive(2, 1, false, TActorBenchmark::EPoolType::Basic);
    }

    Y_UNIT_TEST(SendActivateReceive1Pool1Threads)       {  TActorBenchmark::RunBenchContentedThreads(1, TActorBenchmark::EPoolType::Basic);  }
    Y_UNIT_TEST(SendActivateReceive1Pool2Threads)       {  TActorBenchmark::RunBenchContentedThreads(2, TActorBenchmark::EPoolType::Basic);  }
    Y_UNIT_TEST(SendActivateReceive1Pool3Threads)       {  TActorBenchmark::RunBenchContentedThreads(3, TActorBenchmark::EPoolType::Basic);  }
    Y_UNIT_TEST(SendActivateReceive1Pool4Threads)       {  TActorBenchmark::RunBenchContentedThreads(4, TActorBenchmark::EPoolType::Basic);  }
    Y_UNIT_TEST(SendActivateReceive1Pool5Threads)       {  TActorBenchmark::RunBenchContentedThreads(5, TActorBenchmark::EPoolType::Basic);  }
    Y_UNIT_TEST(SendActivateReceive1Pool6Threads)       {  TActorBenchmark::RunBenchContentedThreads(6, TActorBenchmark::EPoolType::Basic);  }
    Y_UNIT_TEST(SendActivateReceive1Pool7Threads)       {  TActorBenchmark::RunBenchContentedThreads(7, TActorBenchmark::EPoolType::Basic);  }
    Y_UNIT_TEST(SendActivateReceive1Pool8Threads)       {  TActorBenchmark::RunBenchContentedThreads(8, TActorBenchmark::EPoolType::Basic);  }

    Y_UNIT_TEST(SendActivateReceiveCSV) {
        std::vector<ui32> threadsList;
        for (ui32 threads = 1; threads <= 32; threads *= 2) {
            threadsList.push_back(threads);
        }
        std::vector<ui32> actorPairsList;
        for (ui32 actorPairs = 1; actorPairs <= 2 * 32; actorPairs *= 2) {
            actorPairsList.push_back(actorPairs);
        }
        TActorBenchmark::RunSendActivateReceiveCSV(threadsList, actorPairsList, {1}, TDuration::MilliSeconds(100));
    }

    Y_UNIT_TEST(SendActivateReceiveWithMailboxNeighbours) {
        TVector<ui32> NeighbourActors = {0, 1, 2, 3, 4, 5, 6, 7, 8, 16, 32, 64, 128, 256};
        for (const auto& neighbour : NeighbourActors) {
            auto stats =  TActorBenchmark::CountStats([neighbour] {
                return  TActorBenchmark::BenchSendActivateReceiveWithMailboxNeighbours(neighbour, TActorBenchmark::EPoolType::Basic, ESendingType::Common);
            });
            Cerr << stats.ToString() << " neighbourActors: " << neighbour << Endl;
            stats =  TActorBenchmark::CountStats([neighbour] {
                return  TActorBenchmark::BenchSendActivateReceiveWithMailboxNeighbours(neighbour, TActorBenchmark::EPoolType::Basic, ESendingType::Lazy);
            });
            Cerr << stats.ToString() << " neighbourActors: " << neighbour << " Lazy" << Endl;
            stats =  TActorBenchmark::CountStats([neighbour] {
                return  TActorBenchmark::BenchSendActivateReceiveWithMailboxNeighbours(neighbour, TActorBenchmark::EPoolType::Basic, ESendingType::Tail);
            });
            Cerr << stats.ToString() << " neighbourActors: " << neighbour << " Tail" << Endl;
        }
    }
}

Y_UNIT_TEST_SUITE(TestDecorator) {
    struct TPingDecorator : TDecorator {
        TAutoPtr<IEventHandle> SavedEvent = nullptr;
        ui64* Counter;

        TPingDecorator(THolder<IActor>&& actor, ui64* counter)
            : TDecorator(std::move(actor))
            , Counter(counter)
        {
        }

        bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
            *Counter += 1;
            if (ev->Type != TEvents::THelloWorld::Pong) {
                TAutoPtr<IEventHandle> pingEv = new IEventHandle(SelfId(), SelfId(), new TEvents::TEvPing());
                SavedEvent = ev;
                Actor->Receive(pingEv);
            } else {
                Actor->Receive(SavedEvent);
            }
            return false;
        }
    };

    struct TPongDecorator : TDecorator {
        ui64* Counter;

        TPongDecorator(THolder<IActor>&& actor, ui64* counter)
            : TDecorator(std::move(actor))
            , Counter(counter)
        {
        }

        bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext&) override {
            *Counter += 1;
            if (ev->Type == TEvents::THelloWorld::Ping) {
                TAutoPtr<IEventHandle> pongEv = new IEventHandle(SelfId(), SelfId(), new TEvents::TEvPong());
                Send(SelfId(), new TEvents::TEvPong());
                return false;
            }
            return true;
        }
    };

    struct TTestActor : TActorBootstrapped<TTestActor> {
        static constexpr char ActorName[] = "TestActor";

        void Bootstrap()
        {
            auto activityTypeIndex = GetActivityType().GetIndex();
            Y_ENSURE(activityTypeIndex < GetActivityTypeCount());
            Y_ENSURE(GetActivityTypeName(activityTypeIndex) == "TestActor");
            PassAway();
        }
    };

    Y_UNIT_TEST(Basic) {
        THolder<TActorSystemSetup> setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = 0;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[setup->ExecutorsCount]);

        ui64 ts = GetCycleCountFast();
        std::unique_ptr<IHarmonizer> harmonizer = MakeHarmonizer(ts);
        for (ui32 i = 0; i < setup->ExecutorsCount; ++i) {
            setup->Executors[i] = new TBasicExecutorPool(i, 1, 10, "basic", harmonizer.get());
            harmonizer->AddPool(setup->Executors[i].Get());
        }
        setup->Scheduler = new TBasicSchedulerThread;

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        THolder<IActor> innerActor = MakeHolder<TTestActor>();
        ui64 pongCounter = 0;
        THolder<IActor> pongActor = MakeHolder<TPongDecorator>(std::move(innerActor), &pongCounter);
        ui64 pingCounter = 0;
        THolder<IActor> pingActor = MakeHolder<TPingDecorator>(std::move(pongActor), &pingCounter);

        TThreadParkPad pad;
        std::atomic<i64> actorsAlive = 0;

        THolder<IActor> endActor = MakeHolder<TTestEndDecorator>(std::move(pingActor), &pad, &actorsAlive);
        actorSystem.Register(endActor.Release(), TMailboxType::HTSwap);

        pad.Park();
        actorSystem.Stop();
        UNIT_ASSERT(pongCounter == 2 && pingCounter == 2);
    }

    Y_UNIT_TEST(LocalProcessKey) {
        static constexpr char ActorName[] = "TestActor";

        UNIT_ASSERT((TEnumProcessKey<TActorActivityTag, IActor::EActorActivity>::GetName(IActor::EActivityType::INTERCONNECT_PROXY_TCP) == "INTERCONNECT_PROXY_TCP"));
        UNIT_ASSERT((TLocalProcessKey<TActorActivityTag, ActorName>::GetName() == ActorName));
    }
}

Y_UNIT_TEST_SUITE(TestAliases) {
    using namespace NThreading;

    struct TSendPingActor : TActorBootstrapped<TSendPingActor> {
        const TActorId Target;
        const ui64 Cookie;
        const TActorId NotifyTo;

        TSendPingActor(const TActorId& target, ui64 cookie, const TActorId& notifyTo)
            : Target(target)
            , Cookie(cookie)
            , NotifyTo(notifyTo)
        {}

        void Bootstrap() {
            Cerr << "Actor " << SelfId() << " sending TEvPing to " << Target << Endl;
            Send(Target, new TEvents::TEvPing, IEventHandle::FlagTrackDelivery, Cookie);
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvPong, Handle);
                hFunc(TEvents::TEvUndelivered, Handle);
            }
        }

        void Handle(TEvents::TEvPong::TPtr& ev) {
            Cerr << "Actor " << SelfId() << " received TEvPong from " << ev->Sender << Endl;
            Send(NotifyTo, new TEvents::TEvGone, 0, Cookie);
            PassAway();
        }

        void Handle(TEvents::TEvUndelivered::TPtr& ev) {
            Cerr << "Actor " << SelfId() << " received TEvUndelivered from " << ev->Sender << Endl;
            Y_ABORT_UNLESS(ev->Sender == Target);
            Send(NotifyTo, new TEvents::TEvGone, 0, Cookie);
            PassAway();
        }
    };

    struct TTestActor : TActorBootstrapped<TTestActor> {
        TPromise<void> Done;
        TActorId MyAlias;
        std::set<ui64> ReceivedPing;
        std::set<ui64> ReceivedGone;

        TTestActor(TPromise<void> done)
            : Done(std::move(done))
        {}

        void Bootstrap() {
            MyAlias = RegisterAlias();
            Cerr << "Actor " << SelfId() << " registered alias " << MyAlias << Endl;
            Register(new TSendPingActor(MyAlias, 1, SelfId()));
            Register(new TSendPingActor(MyAlias, 2, SelfId()));
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvPing, Handle);
                hFunc(TEvents::TEvGone, Handle);
            }
        }

        void Handle(TEvents::TEvPing::TPtr& ev) {
            Cerr << "Actor " << SelfId() << " received TEvPing from " << ev->Sender << Endl;
            Y_ABORT_UNLESS(ev->Recipient == MyAlias);
            Y_ABORT_UNLESS(ev->GetRecipientRewrite() == SelfId());
            Y_ABORT_UNLESS(TActivationContext::AsActorContext().SelfID == SelfId());

            Y_ABORT_UNLESS(ReceivedPing.empty());
            ReceivedPing.insert(ev->Cookie);

            Send(ev->Sender, new TEvents::TEvPong, 0, ev->Cookie);
            UnregisterAlias(MyAlias);
        }

        void Handle(TEvents::TEvGone::TPtr& ev) {
            Cerr << "Actor " << SelfId() << " received TEvGone from " << ev->Sender << Endl;
            ReceivedGone.insert(ev->Cookie);
            if (ReceivedGone.size() >= 2) {
                Y_ABORT_UNLESS(ReceivedPing.size() == 1);
                Done.SetValue();
                PassAway();
            }
        }
    };

    Y_UNIT_TEST(AliasEventDelivery) {
        THolder<TActorSystemSetup> setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = 1;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[setup->ExecutorsCount]);

        ui64 ts = GetCycleCountFast();
        std::unique_ptr<IHarmonizer> harmonizer = MakeHarmonizer(ts);
        for (ui32 i = 0; i < setup->ExecutorsCount; ++i) {
            setup->Executors[i] = new TBasicExecutorPool(i, 1, 10, "basic", harmonizer.get());
            harmonizer->AddPool(setup->Executors[i].Get());
        }
        setup->Scheduler = new TBasicSchedulerThread;

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TPromise<void> donePromise = NewPromise<void>();
        TFuture<void> done = donePromise.GetFuture();
        actorSystem.Register(new TTestActor(std::move(donePromise)));

        done.GetValueSync();
        actorSystem.Stop();
    }

    Y_UNIT_TEST(AliasEventDeliveryInTestRuntime) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();

        TPromise<void> donePromise = NewPromise<void>();
        TFuture<void> done = donePromise.GetFuture();
        runtime.Register(new TTestActor(std::move(donePromise)));

        TDispatchOptions options;
        options.CustomFinalCondition = [&]() {
            return done.HasValue();
        };
        options.FinalEvents.emplace_back([](IEventHandle&) { return false; });
        runtime.DispatchEvents(options);

        done.GetValueSync();
    }
}

Y_UNIT_TEST_SUITE(TestActorLiveness) {
    struct TTargetActor : TActorBootstrapped<TTargetActor> {
        void Bootstrap() {
            Become(&TThis::StateWork);
        }

        STRICT_STFUNC(StateWork,
            cFunc(TEvents::TSystem::Poison, PassAway)
        )
    };

    struct TProbeActor : TActorBootstrapped<TProbeActor> {
        static constexpr ui64 AliveCookie = 1;
        static constexpr ui64 DeadCookie = 2;

        TProbeActor(
                TActorId target,
                TThreadParkPad* donePad,
                std::atomic<bool>* doneFlag)
            : Target(target)
            , DonePad(donePad)
            , DoneFlag(doneFlag)
        {
        }

        void Bootstrap() {
            Become(&TThis::StateWork);
            SendActorLivenessCheck(Target, AliveCookie);
        }

        STRICT_STFUNC(StateWork,
            hFunc(TEvents::TEvActorAlive, Handle)
            hFunc(TEvents::TEvActorDead, Handle)
        )

        void Handle(TEvents::TEvActorAlive::TPtr& ev) {
            Y_ABORT_UNLESS(!ev->HasEvent());
            Y_ABORT_UNLESS(ev->Sender == Target);
            Y_ABORT_UNLESS(ev->Cookie == AliveCookie);

            Send(Target, new TEvents::TEvPoison());
            SendActorLivenessCheck(Target, DeadCookie);
        }

        void Handle(TEvents::TEvActorDead::TPtr& ev) {
            Y_ABORT_UNLESS(!ev->HasEvent());
            Y_ABORT_UNLESS(ev->Sender == Target);
            Y_ABORT_UNLESS(ev->Cookie == DeadCookie);

            if (DoneFlag) {
                DoneFlag->store(true, std::memory_order_release);
            }
            if (DonePad) {
                DonePad->Unpark();
            }
            PassAway();
        }

        const TActorId Target;
        TThreadParkPad* const DonePad;
        std::atomic<bool>* const DoneFlag;
    };

    struct TRemoteProbeActor : TActorBootstrapped<TRemoteProbeActor> {
        static constexpr ui64 Cookie = 1;

        TRemoteProbeActor(TActorId target, TThreadParkPad& done)
            : Target(target)
            , Done(done)
        {
        }

        void Bootstrap() {
            Become(&TThis::StateWork);
            SendActorLivenessCheck(Target, Cookie);
        }

        STRICT_STFUNC(StateWork,
            hFunc(TEvents::TEvActorLivenessUnsure, Handle)
        )

        void Handle(TEvents::TEvActorLivenessUnsure::TPtr& ev) {
            Y_ABORT_UNLESS(!ev->HasEvent());
            Y_ABORT_UNLESS(ev->Sender == Target);
            Y_ABORT_UNLESS(ev->Cookie == Cookie);
            Done.Unpark();
            PassAway();
        }

        const TActorId Target;
        TThreadParkPad& Done;
    };

    Y_UNIT_TEST(ActorSystemHandlesLivenessCheck) {
        using TActorBenchmark = NActors::NTests::TActorBenchmark<>;

        auto setup = TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 1, true, false);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        const TActorId target = actorSystem.Register(
            new TTargetActor(),
            TMailboxType::HTSwap,
            0);
        TThreadParkPad done;
        actorSystem.Register(
            new TProbeActor(target, &done, nullptr),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();
    }

    Y_UNIT_TEST(ActorSystemReportsRemoteLivenessAsUnsure) {
        using TActorBenchmark = NActors::NTests::TActorBenchmark<>;

        auto setup = TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 1, true, false);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        const TActorId remoteTarget(2, 0, 1, 0);
        TThreadParkPad done;
        actorSystem.Register(
            new TRemoteProbeActor(remoteTarget, done),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();
    }

    Y_UNIT_TEST(TestRuntimeHandlesLivenessCheck) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();

        const TActorId target = runtime.Register(new TTargetActor());
        std::atomic<bool> done = false;
        runtime.Register(new TProbeActor(target, nullptr, &done));

        TDispatchOptions options;
        options.CustomFinalCondition = [&] {
            return done.load(std::memory_order_acquire);
        };
        runtime.DispatchEvents(options);

        UNIT_ASSERT(done.load(std::memory_order_acquire));
    }
}

Y_UNIT_TEST_SUITE(MailboxProcessingFinished) {
    using EFinishReason = TEvents::TEvMailboxProcessingFinished::EReason;
    using TActorBenchmark = NActors::NTests::TActorBenchmark<>;

    struct TResult {
        EFinishReason Reason = EFinishReason::QueueEmpty;
        ui32 ExecutedEvents = 0;
        ui64 ElapsedCycles = 0;
    };

    class TObserverActor : public TActorBootstrapped<TObserverActor> {
    public:
        TObserverActor(EFinishReason expectedReason, TResult& result, TThreadParkPad& done)
            : ExpectedReason(expectedReason)
            , Result(result)
            , Done(done)
        {}

        void Bootstrap() {
            SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingFinished);
            ForceFinishReason();
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvMailboxProcessingFinished, Handle);
            }
        }

        void Handle(TEvents::TEvMailboxProcessingFinished::TPtr& ev) {
            RestoreExecutorState();
            Result.Reason = ev->Get()->Reason;
            Result.ExecutedEvents = ev->Get()->ExecutedEvents;
            Result.ElapsedCycles = ev->Get()->ElapsedCycles;
            Done.Unpark();
            PassAway();
        }

    private:
        void ForceFinishReason() {
            OriginalEventsPerMailbox = TlsThreadContext->WorkerContext.EventsPerMailbox;
            OriginalTimePerMailboxTs = TlsThreadContext->WorkerContext.TimePerMailboxTs;
            OriginalSoftDeadlineTs = TlsThreadContext->WorkerContext.SoftDeadlineTs;
            OriginalCapturedSendingType =
                TlsThreadContext->ExecutionContext.CapturedActivation.SendingType;

            switch (ExpectedReason) {
                case EFinishReason::QueueEmpty:
                    break;
                case EFinishReason::EventCountLimitReached:
                    TlsThreadContext->WorkerContext.EventsPerMailbox = 1;
                    break;
                case EFinishReason::TimeLimitReached:
                    TlsThreadContext->WorkerContext.TimePerMailboxTs = 0;
                    break;
                case EFinishReason::SoftDeadlineReached:
                    TlsThreadContext->WorkerContext.SoftDeadlineTs = 0;
                    break;
                case EFinishReason::TailSend:
                    TlsThreadContext->ExecutionContext.CapturedActivation.SendingType =
                        ESendingType::Tail;
                    break;
                case EFinishReason::ActorDied:
                    break; // Rejected by Run() before the actor starts.
            }
        }

        void RestoreExecutorState() {
            TlsThreadContext->WorkerContext.EventsPerMailbox = OriginalEventsPerMailbox;
            TlsThreadContext->WorkerContext.TimePerMailboxTs = OriginalTimePerMailboxTs;
            TlsThreadContext->WorkerContext.SoftDeadlineTs = OriginalSoftDeadlineTs;
            TlsThreadContext->ExecutionContext.CapturedActivation.SendingType =
                OriginalCapturedSendingType;
        }

    private:
        const EFinishReason ExpectedReason;
        TResult& Result;
        TThreadParkPad& Done;
        ui32 OriginalEventsPerMailbox = 0;
        ui64 OriginalTimePerMailboxTs = 0;
        ui64 OriginalSoftDeadlineTs = 0;
        ESendingType OriginalCapturedSendingType = ESendingType::Common;
    };

    class TPersistentObserverActor : public TActorBootstrapped<TPersistentObserverActor> {
    public:
        TPersistentObserverActor(ui32& notifications, TThreadParkPad& done)
            : Notifications(notifications)
            , Done(done)
        {}

        void Bootstrap() {
            SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingFinished);
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvMailboxProcessingFinished, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        void Handle(TEvents::TEvMailboxProcessingFinished::TPtr&) {
            ++Notifications;
            if (Notifications == 1) {
                Send(SelfId(), new TEvents::TEvWakeup(1));
            } else if (Notifications == 2) {
                ClearSystemFlag(ESystemFlag::NotifyOnMailboxProcessingFinished);
                Send(SelfId(), new TEvents::TEvWakeup(2));
            } else {
                Done.Unpark();
                PassAway();
            }
        }

        void Handle(TEvents::TEvWakeup::TPtr& ev) {
            if (ev->Get()->Tag == 2) {
                Send(SelfId(), new TEvents::TEvWakeup(3));
            } else if (ev->Get()->Tag == 3) {
                Done.Unpark();
                PassAway();
            }
        }

    private:
        ui32& Notifications;
        TThreadParkPad& Done;
    };

    TResult Run(EFinishReason expectedReason) {
        UNIT_ASSERT_C(
            expectedReason != EFinishReason::ActorDied,
            "ActorDied cannot be forced for a live actor");

        auto setup = TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 1, false, false);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TResult result;
        TThreadParkPad done;
        actorSystem.Register(
            new TObserverActor(expectedReason, result, done),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();
        return result;
    }

    Y_UNIT_TEST(NotifiesForEveryFinishReason) {
        const EFinishReason expectedReasons[] = {
            EFinishReason::QueueEmpty,
            EFinishReason::EventCountLimitReached,
            EFinishReason::TimeLimitReached,
            EFinishReason::SoftDeadlineReached,
            EFinishReason::TailSend,
        };

        for (const EFinishReason expectedReason : expectedReasons) {
            const TResult result = Run(expectedReason);

            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<ui8>(result.Reason),
                static_cast<ui8>(expectedReason));
            UNIT_ASSERT_VALUES_EQUAL(result.ExecutedEvents, 1);
            UNIT_ASSERT_C(
                result.ElapsedCycles > 0,
                "Expected non-zero mailbox processing time");
        }
    }

    Y_UNIT_TEST(SystemFlagStaysSetUntilExplicitlyCleared) {
        auto setup = TActorBenchmark::GetActorSystemSetup();
        TActorBenchmark::AddBasicPool(setup, 1, true, false);

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        ui32 notifications = 0;
        TThreadParkPad done;
        actorSystem.Register(new TPersistentObserverActor(notifications, done), TMailboxType::HTSwap, 0);

        done.Park();
        actorSystem.Stop();

        UNIT_ASSERT_VALUES_EQUAL(notifications, 2);
    }
}

Y_UNIT_TEST_SUITE(MailboxProcessingStarted) {
    enum class EStep : ui8 {
        Bootstrap,
        Started,
        Event1,
        Event2,
        Event3,
        Finished,
        Destroyed,
    };

    class TOrderedObserverActor : public TActorBootstrapped<TOrderedObserverActor> {
    public:
        TOrderedObserverActor(TVector<EStep>& steps, TThreadParkPad& done)
            : Steps(steps)
            , Done(done)
        {}

        void Bootstrap() {
            Steps.push_back(EStep::Bootstrap);
            SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
            Schedule(TDuration::MilliSeconds(1), new TEvents::TEvWakeup(1));
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvMailboxProcessingStarted, Handle);
                hFunc(TEvents::TEvMailboxProcessingFinished, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        void Handle(TEvents::TEvMailboxProcessingStarted::TPtr&) {
            Steps.push_back(EStep::Started);
            SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingFinished);
        }

        void Handle(TEvents::TEvMailboxProcessingFinished::TPtr&) {
            Steps.push_back(EStep::Finished);
            if (++Activations == 1) {
                Send(SelfId(), new TEvents::TEvWakeup(3));
            } else {
                ClearSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
                ClearSystemFlag(ESystemFlag::NotifyOnMailboxProcessingFinished);
                Done.Unpark();
                PassAway();
            }
        }

        void Handle(TEvents::TEvWakeup::TPtr& ev) {
            switch (ev->Get()->Tag) {
                case 1:
                    Steps.push_back(EStep::Event1);
                    Send(SelfId(), new TEvents::TEvWakeup(2));
                    break;
                case 2:
                    Steps.push_back(EStep::Event2);
                    break;
                case 3:
                    Steps.push_back(EStep::Event3);
                    break;
            }
        }

    private:
        TVector<EStep>& Steps;
        TThreadParkPad& Done;
        ui32 Activations = 0;
    };

    class TDeferredOptInActor : public TActorBootstrapped<TDeferredOptInActor> {
    public:
        TDeferredOptInActor(TVector<EStep>& steps, TThreadParkPad& done)
            : Steps(steps)
            , Done(done)
        {}

        void Bootstrap() {
            Steps.push_back(EStep::Bootstrap);
            Send(SelfId(), new TEvents::TEvWakeup(1));
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvMailboxProcessingStarted, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        void Handle(TEvents::TEvMailboxProcessingStarted::TPtr&) {
            Steps.push_back(EStep::Started);
        }

        void Handle(TEvents::TEvWakeup::TPtr& ev) {
            switch (ev->Get()->Tag) {
                case 1:
                    Steps.push_back(EStep::Event1);
                    SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
                    Send(SelfId(), new TEvents::TEvWakeup(2));
                    break;
                case 2:
                    Steps.push_back(EStep::Event2);
                    Schedule(TDuration::MilliSeconds(1), new TEvents::TEvWakeup(3));
                    break;
                case 3:
                    Steps.push_back(EStep::Event3);
                    ClearSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
                    Done.Unpark();
                    PassAway();
                    break;
            }
        }

    private:
        TVector<EStep>& Steps;
        TThreadParkPad& Done;
    };

    class TPassAwayObserverActor : public TActorBootstrapped<TPassAwayObserverActor> {
    public:
        TPassAwayObserverActor(
                TVector<EStep>& steps,
                TEvents::TEvMailboxProcessingFinished::EReason& reason,
                ui32& handledEvents,
                TThreadParkPad& done,
                bool passAwayOnStarted = false)
            : Steps(steps)
            , Reason(reason)
            , HandledEvents(handledEvents)
            , Done(done)
            , PassAwayOnStarted(passAwayOnStarted)
        {}

        ~TPassAwayObserverActor() {
            Steps.push_back(EStep::Destroyed);
            Done.Unpark();
        }

        void Bootstrap() {
            Steps.push_back(EStep::Bootstrap);
            if (PassAwayOnStarted) {
                SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
                Schedule(TDuration::MilliSeconds(1), new TEvents::TEvWakeup());
            } else {
                SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingFinished);
                Send(SelfId(), new TEvents::TEvWakeup());
            }
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvMailboxProcessingStarted, Handle);
                hFunc(TEvents::TEvMailboxProcessingFinished, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        void Handle(TEvents::TEvMailboxProcessingStarted::TPtr&) {
            Steps.push_back(EStep::Started);
            SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingFinished);
            PassAway();
        }

        void Handle(TEvents::TEvMailboxProcessingFinished::TPtr& ev) {
            Steps.push_back(EStep::Finished);
            Reason = ev->Get()->Reason;
        }

        void Handle(TEvents::TEvWakeup::TPtr&) {
            ++HandledEvents;
            Steps.push_back(EStep::Event1);
            PassAway();
        }

    private:
        TVector<EStep>& Steps;
        TEvents::TEvMailboxProcessingFinished::EReason& Reason;
        ui32& HandledEvents;
        TThreadParkPad& Done;
        const bool PassAwayOnStarted;
    };

    struct TSharedMailboxResult {
        ui32 Started[2] = {};
        ui32 Events[2] = {};
        ui32 FinishedActors = 0;
        TVector<ui32> Order;
    };

    class TSharedMailboxChild : public TActorBootstrapped<TSharedMailboxChild> {
    public:
        TSharedMailboxChild(
                ui32 index,
                TSharedMailboxResult& result,
                TThreadParkPad& done)
            : Index(index)
            , Result(result)
            , Done(done)
        {}

        void Bootstrap() {
            SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
            Schedule(TDuration::MilliSeconds(1), new TEvents::TEvWakeup());
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvMailboxProcessingStarted, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        void Handle(TEvents::TEvMailboxProcessingStarted::TPtr&) {
            ++Result.Started[Index];
            Result.Order.push_back(10 + Index);
        }

        void Handle(TEvents::TEvWakeup::TPtr&) {
            ++Result.Events[Index];
            Result.Order.push_back(20 + Index);
            ClearSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
            if (++Result.FinishedActors == 2) {
                Done.Unpark();
            }
            PassAway();
        }

    private:
        const ui32 Index;
        TSharedMailboxResult& Result;
        TThreadParkPad& Done;
    };

    class TSharedMailboxParent : public TActorBootstrapped<TSharedMailboxParent> {
    public:
        TSharedMailboxParent(TSharedMailboxResult& result, TThreadParkPad& done)
            : Result(result)
            , Done(done)
        {}

        void Bootstrap() {
            RegisterWithSameMailbox(new TSharedMailboxChild(0, Result, Done));
            RegisterWithSameMailbox(new TSharedMailboxChild(1, Result, Done));
            PassAway();
        }

    private:
        TSharedMailboxResult& Result;
        TThreadParkPad& Done;
    };

    class TContextCheckingWakeup : public TEvents::TEvWakeup {
    public:
        TContextCheckingWakeup(
                std::atomic<bool>& hadActivationContext,
                TThreadParkPad& done)
            : HadActivationContext(hadActivationContext)
            , Done(done)
        {}

        ~TContextCheckingWakeup() override {
            HadActivationContext.store(!!TlsActivationContext, std::memory_order_release);
            Done.Unpark();
        }

    private:
        std::atomic<bool>& HadActivationContext;
        TThreadParkPad& Done;
    };

    class TEventDestructorContextActor
        : public TActorBootstrapped<TEventDestructorContextActor> {
    public:
        TEventDestructorContextActor(
                std::atomic<bool>& hadActivationContext,
                TThreadParkPad& done)
            : HadActivationContext(hadActivationContext)
            , Done(done)
        {}

        void Bootstrap() {
            SetSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
            Schedule(
                TDuration::MilliSeconds(1),
                new TContextCheckingWakeup(HadActivationContext, Done));
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvMailboxProcessingStarted, Handle);
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        void Handle(TEvents::TEvMailboxProcessingStarted::TPtr&) {
        }

        void Handle(TEvents::TEvWakeup::TPtr&) {
            ClearSystemFlag(ESystemFlag::NotifyOnMailboxProcessingStarted);
            PassAway();
        }

    private:
        std::atomic<bool>& HadActivationContext;
        TThreadParkPad& Done;
    };

    THolder<TActorSystemSetup> MakeSetup() {
        auto setup = NActors::NTests::TActorBenchmark<>::GetActorSystemSetup();
        NActors::NTests::TActorBenchmark<>::AddBasicPool(setup, 1, false, false);
        return setup;
    }

    Y_UNIT_TEST(NotifiesBeforeFirstEventOfEveryActivation) {
        auto setup = MakeSetup();
        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TVector<EStep> steps;
        TThreadParkPad done;
        actorSystem.Register(
            new TOrderedObserverActor(steps, done),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();

        const TVector<EStep> expected = {
            EStep::Bootstrap,
            EStep::Started,
            EStep::Event1,
            EStep::Event2,
            EStep::Finished,
            EStep::Started,
            EStep::Event3,
            EStep::Finished,
        };
        UNIT_ASSERT(steps == expected);
    }

    Y_UNIT_TEST(EnablingFlagDuringEventTakesEffectNextActivation) {
        auto setup = MakeSetup();
        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TVector<EStep> steps;
        TThreadParkPad done;
        actorSystem.Register(
            new TDeferredOptInActor(steps, done),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();

        const TVector<EStep> expected = {
            EStep::Bootstrap,
            EStep::Event1,
            EStep::Event2,
            EStep::Started,
            EStep::Event3,
        };
        UNIT_ASSERT(steps == expected);
    }

    Y_UNIT_TEST(NotifiesBeforeActorDestruction) {
        using EReason = TEvents::TEvMailboxProcessingFinished::EReason;

        auto setup = MakeSetup();
        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TVector<EStep> steps;
        EReason reason = EReason::QueueEmpty;
        ui32 handledEvents = 0;
        TThreadParkPad done;
        actorSystem.Register(
            new TPassAwayObserverActor(steps, reason, handledEvents, done),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();

        const TVector<EStep> expected = {
            EStep::Bootstrap,
            EStep::Event1,
            EStep::Finished,
            EStep::Destroyed,
        };
        UNIT_ASSERT(steps == expected);
        UNIT_ASSERT_VALUES_EQUAL(handledEvents, 1);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui8>(reason),
            static_cast<ui8>(EReason::ActorDied));
    }

    Y_UNIT_TEST(NotifiesEveryActorInSharedMailbox) {
        auto setup = MakeSetup();
        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TSharedMailboxResult result;
        TThreadParkPad done;
        actorSystem.Register(
            new TSharedMailboxParent(result, done),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();

        UNIT_ASSERT_VALUES_EQUAL(result.Started[0], 1);
        UNIT_ASSERT_VALUES_EQUAL(result.Started[1], 1);
        UNIT_ASSERT_VALUES_EQUAL(result.Events[0], 1);
        UNIT_ASSERT_VALUES_EQUAL(result.Events[1], 1);

        const auto started0 = std::find(result.Order.begin(), result.Order.end(), 10);
        const auto event0 = std::find(result.Order.begin(), result.Order.end(), 20);
        const auto started1 = std::find(result.Order.begin(), result.Order.end(), 11);
        const auto event1 = std::find(result.Order.begin(), result.Order.end(), 21);
        UNIT_ASSERT(started0 < event0);
        UNIT_ASSERT(started1 < event1);
    }

    Y_UNIT_TEST(DestroysEventWithinActivationContext) {
        auto setup = MakeSetup();
        TActorSystem actorSystem(setup);
        actorSystem.Start();

        std::atomic<bool> hadActivationContext = false;
        TThreadParkPad done;
        actorSystem.Register(
            new TEventDestructorContextActor(hadActivationContext, done),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();

        UNIT_ASSERT(hadActivationContext.load(std::memory_order_acquire));
    }

    Y_UNIT_TEST(DoesNotDeliverOriginalEventAfterActorDiesInStartedNotification) {
        using EReason = TEvents::TEvMailboxProcessingFinished::EReason;

        auto setup = MakeSetup();
        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TVector<EStep> steps;
        EReason reason = EReason::QueueEmpty;
        ui32 handledEvents = 0;
        TThreadParkPad done;
        actorSystem.Register(
            new TPassAwayObserverActor(steps, reason, handledEvents, done, true),
            TMailboxType::HTSwap,
            0);

        done.Park();
        actorSystem.Stop();

        const TVector<EStep> expected = {
            EStep::Bootstrap,
            EStep::Started,
            EStep::Finished,
            EStep::Destroyed,
        };
        UNIT_ASSERT(steps == expected);
        UNIT_ASSERT_VALUES_EQUAL(handledEvents, 0);
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<ui8>(reason),
            static_cast<ui8>(EReason::ActorDied));
    }
}

Y_UNIT_TEST_SUITE(TestThreadContextQueueTimestamps) {
    using namespace NThreading;

    struct TQueueTimestamps {
        NHPTimer::STime EventEnqueuedTimestamp = 0;
        NHPTimer::STime MailboxScheduledTimestamp = 0;
        ui64 EventDeliveryTimeUs = 0;
        ui64 ActivationTimeUs = 0;
        NHPTimer::STime ObservedTimestamp = 0;
    };

    struct TQueueTimestampActor : TActorBootstrapped<TQueueTimestampActor> {
        TPromise<void> Ready;
        TPromise<TQueueTimestamps> Done;

        TQueueTimestampActor(TPromise<void> ready, TPromise<TQueueTimestamps> done)
            : Ready(std::move(ready))
            , Done(std::move(done))
        {}

        void Bootstrap() {
            TActivationContext::SetOverwrittenEventsPerMailbox(1);
            Ready.SetValue();
            Become(&TThis::StateWork);
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvWakeup, Handle);
            }
        }

        void Handle(TEvents::TEvWakeup::TPtr&) {
            TQueueTimestamps timestamps;
            timestamps.EventEnqueuedTimestamp = TActivationContext::GetCurrentEventEnqueuedTimestampTs();
            timestamps.MailboxScheduledTimestamp = TActivationContext::GetCurrentMailboxScheduledTimestampTs();
            timestamps.EventDeliveryTimeUs = TActivationContext::GetCurrentEventDeliveryTimeUs();
            timestamps.ActivationTimeUs = TActivationContext::GetCurrentActivationTimeUs();
            timestamps.ObservedTimestamp = GetCycleCountFast();
            Done.SetValue(std::move(timestamps));
            PassAway();
        }
    };

    Y_UNIT_TEST(CurrentQueueTimestamps) {
        THolder<TActorSystemSetup> setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = 1;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[setup->ExecutorsCount]);

        ui64 ts = GetCycleCountFast();
        std::unique_ptr<IHarmonizer> harmonizer = MakeHarmonizer(ts);
        for (ui32 i = 0; i < setup->ExecutorsCount; ++i) {
            setup->Executors[i] = new TBasicExecutorPool(i, 1, 10, "basic", harmonizer.get());
            harmonizer->AddPool(setup->Executors[i].Get());
        }
        setup->Scheduler = new TBasicSchedulerThread;

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TPromise<void> readyPromise = NewPromise<void>();
        TFuture<void> ready = readyPromise.GetFuture();
        TPromise<TQueueTimestamps> donePromise = NewPromise<TQueueTimestamps>();
        TFuture<TQueueTimestamps> done = donePromise.GetFuture();

        const TActorId actorId = actorSystem.Register(new TQueueTimestampActor(std::move(readyPromise), std::move(donePromise)));
        ready.GetValueSync();
        actorSystem.Send(actorId, new TEvents::TEvWakeup());

        const TQueueTimestamps timestamps = done.GetValueSync();
        actorSystem.Stop();

        UNIT_ASSERT_C(timestamps.EventEnqueuedTimestamp > 0, "missing current event enqueue timestamp");
        UNIT_ASSERT_C(timestamps.MailboxScheduledTimestamp > 0, "missing current mailbox schedule timestamp");
        UNIT_ASSERT_C(
            timestamps.EventDeliveryTimeUs <= static_cast<ui64>(Ts2Us(timestamps.ObservedTimestamp - timestamps.EventEnqueuedTimestamp)),
            "event delivery time must match enqueue timestamp"
                << ": deliveryUs=" << timestamps.EventDeliveryTimeUs
                << " eventTs=" << timestamps.EventEnqueuedTimestamp
                << " observedTs=" << timestamps.ObservedTimestamp);
        UNIT_ASSERT_C(
            timestamps.ActivationTimeUs <= static_cast<ui64>(Ts2Us(timestamps.ObservedTimestamp - timestamps.MailboxScheduledTimestamp)),
            "activation time must match mailbox scheduled timestamp"
                << ": activationUs=" << timestamps.ActivationTimeUs
                << " mailboxTs=" << timestamps.MailboxScheduledTimestamp
                << " observedTs=" << timestamps.ObservedTimestamp);
        UNIT_ASSERT_C(
            timestamps.ActivationTimeUs <= timestamps.EventDeliveryTimeUs,
            "activation time must not exceed event delivery time"
                << ": activationUs=" << timestamps.ActivationTimeUs
                << " deliveryUs=" << timestamps.EventDeliveryTimeUs);
        UNIT_ASSERT_C(
            timestamps.EventEnqueuedTimestamp <= timestamps.MailboxScheduledTimestamp,
            "event timestamp must not be after mailbox scheduling"
                << ": event=" << timestamps.EventEnqueuedTimestamp
                << " mailbox=" << timestamps.MailboxScheduledTimestamp);
        UNIT_ASSERT_C(
            timestamps.MailboxScheduledTimestamp <= timestamps.ObservedTimestamp,
            "mailbox timestamp must not be in the future"
                << ": mailbox=" << timestamps.MailboxScheduledTimestamp
                << " observed=" << timestamps.ObservedTimestamp);
    }

    struct TTailSenderActor : TActorBootstrapped<TTailSenderActor> {
        const TActorId Recipient;

        explicit TTailSenderActor(TActorId recipient)
            : Recipient(recipient)
        {}

        void Bootstrap() {
            Send<ESendingType::Tail>(Recipient, new TEvents::TEvWakeup());

            const ui64 deadline = GetCycleCountFast() + Us2Ts(200);
            while (GetCycleCountFast() < deadline) {
            }

            PassAway();
        }
    };

    Y_UNIT_TEST(TailSendHasMailboxScheduledTimestamp) {
        THolder<TActorSystemSetup> setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = 1;
        setup->ExecutorsCount = 1;
        setup->Executors.Reset(new TAutoPtr<IExecutorPool>[setup->ExecutorsCount]);

        ui64 ts = GetCycleCountFast();
        std::unique_ptr<IHarmonizer> harmonizer = MakeHarmonizer(ts);
        for (ui32 i = 0; i < setup->ExecutorsCount; ++i) {
            setup->Executors[i] = new TBasicExecutorPool(i, 1, 10, "basic", harmonizer.get());
            harmonizer->AddPool(setup->Executors[i].Get());
        }
        setup->Scheduler = new TBasicSchedulerThread;

        TActorSystem actorSystem(setup);
        actorSystem.Start();

        TPromise<void> readyPromise = NewPromise<void>();
        TFuture<void> ready = readyPromise.GetFuture();
        TPromise<TQueueTimestamps> donePromise = NewPromise<TQueueTimestamps>();
        TFuture<TQueueTimestamps> done = donePromise.GetFuture();

        const TActorId receiverId = actorSystem.Register(new TQueueTimestampActor(std::move(readyPromise), std::move(donePromise)));
        ready.GetValueSync();
        actorSystem.Register(new TTailSenderActor(receiverId));

        const TQueueTimestamps timestamps = done.GetValueSync();
        actorSystem.Stop();

        UNIT_ASSERT_C(timestamps.MailboxScheduledTimestamp > 0, "tail send must have mailbox scheduled timestamp");
        UNIT_ASSERT_C(
            timestamps.ActivationTimeUs <= timestamps.EventDeliveryTimeUs,
            "tail-send activation time must not exceed event delivery time"
                << ": activationUs=" << timestamps.ActivationTimeUs
                << " deliveryUs=" << timestamps.EventDeliveryTimeUs);
    }
}

Y_UNIT_TEST_SUITE(TestStateFunc) {
    struct TTestActorWithExceptionsStateFunc : TActor<TTestActorWithExceptionsStateFunc> {
        static constexpr char ActorName[] = "TestActorWithExceptionsStateFunc";

        TTestActorWithExceptionsStateFunc()
            : TActor<TTestActorWithExceptionsStateFunc>(&TTestActorWithExceptionsStateFunc::StateFunc)
        {
        }

        STRICT_STFUNC_EXC(StateFunc,
            hFunc(TEvents::TEvWakeup, Handle),
            ExceptionFunc(yexception, HandleException)
            ExceptionFuncEv(std::exception, HandleException)
            AnyExceptionFunc(HandleException)
        )

        void Handle(TEvents::TEvWakeup::TPtr& ev) {
            Owner = ev->Sender;
            switch (ev->Get()->Tag) {
            case ETag::NoException:
                SendResponse(ETag::NoException);
                break;
            case ETag::YException:
                Cerr << "Throw yexception" << Endl;
                throw yexception();
            case ETag::StdException:
                Cerr << "Throw std::exception" << Endl;
                throw std::runtime_error("trololo");
            case ETag::OtherException:
                Cerr << "Throw trash" << Endl;
                throw TString("1");
            default:
                UNIT_ASSERT(false);
            }
        }

        void HandleException(const yexception&) {
            Cerr << "Handle yexception" << Endl;
            SendResponse(ETag::YException);
        }

        void HandleException(const std::exception&, TAutoPtr<::NActors::IEventHandle>& ev) {
            Cerr << "Handle std::exception from event with type " << ev->Type << Endl;
            SendResponse(ETag::StdException);
        }

        void HandleException() {
            Cerr << "Handle trash" << Endl;
            SendResponse(ETag::OtherException);
        }

        enum ETag : ui64 {
            NoException,
            YException,
            StdException,
            OtherException,
        };

        void SendResponse(ETag tag) {
            Send(Owner, new TEvents::TEvWakeup(tag));
        }

        TActorId Owner;
    };

    Y_UNIT_TEST(StateFuncWithExceptions) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();
        auto sender = runtime.AllocateEdgeActor();
        auto testActor = runtime.Register(new TTestActorWithExceptionsStateFunc());
        for (ui64 tag = 0; tag < 4; ++tag) {
            runtime.Send(new IEventHandle(testActor, sender, new TEvents::TEvWakeup(tag)), 0, true);
            auto ev = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Tag, tag);
        }
    }
}
