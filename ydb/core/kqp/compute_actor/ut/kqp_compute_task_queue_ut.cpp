#include <ydb/core/kqp/compute_actor/kqp_anonymous_compute_actor.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_task_queue.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/testlib/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash_set.h>
#include <util/system/event.h>

#include <atomic>
#include <thread>

namespace NKikimr::NKqp::NComputeActor {

namespace {

using namespace NActors;

class TFuncRun : public IKqpComputeRun {
public:
    explicit TFuncRun(std::function<void()> func)
        : Func(std::move(func))
    {
    }

    void Execute() override {
        Func();
    }

private:
    std::function<void()> Func;
};

IKqpComputeRunPtr MakeRun(std::function<void()> func) {
    return std::make_shared<TFuncRun>(std::move(func));
}

TActorId Worker(ui64 id) {
    return TActorId(1, 0, id, 0);
}

} // namespace

Y_UNIT_TEST_SUITE(KqpComputeTaskQueue) {
    Y_UNIT_TEST(Fifo) {
        TVector<TActorId> wakeups;
        TKqpComputeTaskQueue queue([&](const TActorId& worker) { wakeups.push_back(worker); });

        TVector<int> order;
        for (int i = 0; i < 5; ++i) {
            queue.Enqueue(MakeRun([&order, i] { order.push_back(i); }));
        }
        UNIT_ASSERT_VALUES_EQUAL(queue.Size(), 5);

        while (auto run = queue.Take(Worker(1))) {
            run->Execute();
        }
        UNIT_ASSERT_VALUES_EQUAL(order, TVector<int>({0, 1, 2, 3, 4}));
        UNIT_ASSERT_VALUES_EQUAL(queue.Size(), 0);
        // the empty Take() parked the worker
        UNIT_ASSERT_VALUES_EQUAL(queue.ParkedCount(), 1);
        UNIT_ASSERT(wakeups.empty());
    }

    Y_UNIT_TEST(CancelledRunIsSkipped) {
        TKqpComputeTaskQueue queue([](const TActorId&) {});

        TVector<int> order;
        TVector<IKqpComputeRunPtr> runs;
        for (int i = 0; i < 3; ++i) {
            runs.push_back(MakeRun([&order, i] { order.push_back(i); }));
            queue.Enqueue(runs.back());
        }

        UNIT_ASSERT(queue.Cancel(runs[1]));
        UNIT_ASSERT_VALUES_EQUAL(queue.Size(), 2);
        // already cancelled
        UNIT_ASSERT(!queue.Cancel(runs[1]));

        auto first = queue.Take(Worker(1));
        UNIT_ASSERT(first);
        // a taken run can't be cancelled anymore
        UNIT_ASSERT(!queue.Cancel(runs[0]));
        first->Execute();

        while (auto run = queue.Take(Worker(1))) {
            run->Execute();
        }
        UNIT_ASSERT_VALUES_EQUAL(order, TVector<int>({0, 2}));
    }

    Y_UNIT_TEST(WakesExactlyOneParkedWorker) {
        TVector<TActorId> wakeups;
        TKqpComputeTaskQueue queue([&](const TActorId& worker) { wakeups.push_back(worker); });

        for (ui64 i = 1; i <= 3; ++i) {
            UNIT_ASSERT(!queue.Take(Worker(i)));
        }
        UNIT_ASSERT_VALUES_EQUAL(queue.ParkedCount(), 3);

        queue.Enqueue(MakeRun([] {}));
        UNIT_ASSERT_VALUES_EQUAL(wakeups.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(wakeups[0], Worker(1));
        UNIT_ASSERT_VALUES_EQUAL(queue.ParkedCount(), 2);

        // the woken worker takes the run, nobody else is woken for it
        UNIT_ASSERT(queue.Take(Worker(1)));
        UNIT_ASSERT_VALUES_EQUAL(wakeups.size(), 1);

        queue.Enqueue(MakeRun([] {}));
        queue.Enqueue(MakeRun([] {}));
        queue.Enqueue(MakeRun([] {}));
        // two parked workers left, the third run waits for a busy one
        UNIT_ASSERT_VALUES_EQUAL(wakeups.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(wakeups[1], Worker(2));
        UNIT_ASSERT_VALUES_EQUAL(wakeups[2], Worker(3));
        UNIT_ASSERT_VALUES_EQUAL(queue.ParkedCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(queue.Size(), 3);
    }

    Y_UNIT_TEST(NoLostWakeups) {
        constexpr ui32 Workers = 4;
        constexpr ui32 Producers = 4;
        constexpr ui32 RunsPerProducer = 20000;

        TVector<THolder<TAutoEvent>> events;
        for (ui32 i = 0; i < Workers; ++i) {
            events.emplace_back(MakeHolder<TAutoEvent>());
        }
        TKqpComputeTaskQueue queue([&](const TActorId& worker) { events[worker.LocalId() - 1]->Signal(); });

        std::atomic<ui64> executed = 0;
        std::atomic<bool> stop = false;
        TVector<std::thread> threads;
        for (ui32 i = 0; i < Workers; ++i) {
            threads.emplace_back([&, i] {
                const auto self = Worker(i + 1);
                while (!stop.load()) {
                    while (auto run = queue.Take(self)) {
                        run->Execute();
                    }
                    // parked: no timeout, a lost wakeup leaves runs behind and fails the check below
                    events[i]->WaitI();
                }
            });
        }

        TVector<std::thread> producers;
        for (ui32 i = 0; i < Producers; ++i) {
            producers.emplace_back([&] {
                for (ui32 j = 0; j < RunsPerProducer; ++j) {
                    queue.Enqueue(MakeRun([&] { executed.fetch_add(1); }));
                }
            });
        }
        for (auto& t : producers) {
            t.join();
        }

        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        while (executed.load() < Producers * RunsPerProducer && TInstant::Now() < deadline) {
            Sleep(TDuration::MilliSeconds(1));
        }
        stop.store(true);
        for (auto& e : events) {
            e->Signal();
        }
        for (auto& t : threads) {
            t.join();
        }

        UNIT_ASSERT_VALUES_EQUAL(executed.load(), Producers * RunsPerProducer);
        UNIT_ASSERT_VALUES_EQUAL(queue.Size(), 0);
    }

    Y_UNIT_TEST(ConcurrentEnqueueTakeCancel) {
        // producers enqueue and cancel, workers take, park and get woken, all at once and many times over
        constexpr ui32 Workers = 6;
        constexpr ui32 Producers = 4;
        constexpr ui32 Rounds = 50;
        constexpr ui32 RunsPerRound = 500;

        TVector<THolder<TAutoEvent>> events;
        for (ui32 i = 0; i < Workers; ++i) {
            events.emplace_back(MakeHolder<TAutoEvent>());
        }
        std::atomic<ui64> wakeups = 0;
        TKqpComputeTaskQueue queue([&](const TActorId& worker) {
            wakeups.fetch_add(1);
            events[worker.LocalId() - 1]->Signal();
        });

        std::atomic<bool> stop = false;
        TVector<std::thread> workers;
        for (ui32 i = 0; i < Workers; ++i) {
            workers.emplace_back([&, i] {
                const auto self = Worker(i + 1);
                while (!stop.load()) {
                    while (auto run = queue.Take(self)) {
                        run->Execute();
                    }
                    events[i]->WaitI();
                }
            });
        }

        for (ui32 round = 0; round < Rounds; ++round) {
            TVector<std::atomic<ui32>> executed(Producers * RunsPerRound);
            TVector<TVector<bool>> cancelled(Producers);
            std::atomic<ui64> expected = 0;
            std::atomic<ui64> done = 0;

            TVector<std::thread> producers;
            for (ui32 p = 0; p < Producers; ++p) {
                cancelled[p].assign(RunsPerRound, false);
                producers.emplace_back([&, p] {
                    TVector<IKqpComputeRunPtr> runs;
                    for (ui32 j = 0; j < RunsPerRound; ++j) {
                        runs.push_back(MakeRun([&, p, j] {
                            executed[p * RunsPerRound + j].fetch_add(1);
                            done.fetch_add(1);
                        }));
                        queue.Enqueue(runs.back());
                        // cancel some of the runs while the workers take the others
                        if (j % 3 == 0) {
                            const ui32 victim = j / 2;
                            if (!cancelled[p][victim] && queue.Cancel(runs[victim])) {
                                cancelled[p][victim] = true;
                            }
                        }
                    }
                    ui64 notCancelled = 0;
                    for (ui32 j = 0; j < RunsPerRound; ++j) {
                        notCancelled += !cancelled[p][j];
                    }
                    expected.fetch_add(notCancelled);
                });
            }
            for (auto& t : producers) {
                t.join();
            }

            // no timeout in the workers: a lost wakeup leaves runs behind and fails here
            const auto deadline = TInstant::Now() + TDuration::Seconds(30);
            while (done.load() < expected.load() && TInstant::Now() < deadline) {
                Sleep(TDuration::MicroSeconds(100));
            }
            UNIT_ASSERT_VALUES_EQUAL_C(done.load(), expected.load(), "round " << round);

            for (ui32 p = 0; p < Producers; ++p) {
                for (ui32 j = 0; j < RunsPerRound; ++j) {
                    // every run is executed exactly once, a cancelled one never
                    UNIT_ASSERT_VALUES_EQUAL_C(executed[p * RunsPerRound + j].load(), cancelled[p][j] ? 0u : 1u,
                        "round " << round << " producer " << p << " run " << j);
                }
            }

            // the queue is drained: every worker ends up parked, none of them is parked while there is work
            while (queue.ParkedCount() < Workers && TInstant::Now() < deadline) {
                Sleep(TDuration::MicroSeconds(100));
            }
            UNIT_ASSERT_VALUES_EQUAL_C(queue.ParkedCount(), Workers, "round " << round);
            UNIT_ASSERT_VALUES_EQUAL_C(queue.Size(), 0, "round " << round);
        }

        // a parked worker is woken at most once per parking
        UNIT_ASSERT(wakeups.load() <= Rounds * Producers * RunsPerRound);

        stop.store(true);
        for (auto& e : events) {
            e->Signal();
        }
        for (auto& t : workers) {
            t.join();
        }
    }

    Y_UNIT_TEST(OneWorkerRunsManyTasks) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();

        auto queue = StartKqpAnonymousComputeActors(runtime.GetAnyNodeActorSystem(), 0, 1,
            TDuration::Seconds(10), nullptr);

        constexpr ui32 Runs = 50;
        ui32 executed = 0;
        THashSet<TActorId> executors;
        for (ui32 i = 0; i < Runs; ++i) {
            queue->Enqueue(MakeRun([&] {
                ++executed;
                executors.insert(TActivationContext::AsActorContext().SelfID);
            }));
        }

        TDispatchOptions options;
        options.CustomFinalCondition = [&] { return executed == Runs; };
        runtime.DispatchEvents(options, TDuration::Seconds(10));

        UNIT_ASSERT_VALUES_EQUAL(executed, Runs);
        // all the runs are executed by the single anonymous actor
        UNIT_ASSERT_VALUES_EQUAL(executors.size(), 1);
    }

    Y_UNIT_TEST(WorkerYieldsAfterBudgetAndContinues) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();

        // a zero-ish budget: one run per activation, the worker wakes itself up for the rest
        auto queue = StartKqpAnonymousComputeActors(runtime.GetAnyNodeActorSystem(), 0, 2,
            TDuration::MicroSeconds(1), nullptr);

        constexpr ui32 Runs = 20;
        ui32 executed = 0;
        for (ui32 i = 0; i < Runs; ++i) {
            queue->Enqueue(MakeRun([&] { ++executed; }));
        }

        TDispatchOptions options;
        options.CustomFinalCondition = [&] { return executed == Runs; };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(executed, Runs);

        // the queue is drained, the workers park again and a new run wakes one of them
        options.CustomFinalCondition = [&] { return queue->ParkedCount() == 2; };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(queue->ParkedCount(), 2);

        queue->Enqueue(MakeRun([&] { ++executed; }));
        options.CustomFinalCondition = [&] { return executed == Runs + 1; };
        runtime.DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(executed, Runs + 1);
    }
}

} // namespace NKikimr::NKqp::NComputeActor
