#include <ydb/core/util/async_backoff.h>
#include <ydb/library/actors/async/cancellation.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/async/ut/common.h>
#include <ydb/library/testlib/helpers.h>

#include <util/generic/deque.h>
#include <util/generic/scope.h>
#include <util/system/event.h>
#include <util/system/platform.h>

#include <type_traits>
#include <utility>

#ifdef _unix_
#include <csignal>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace NKikimr {
namespace {

using namespace NActors;
using namespace NAsyncTest;

struct TBackoffActor : TAsyncTestActor {
    TAsyncBackoff Backoff;

    TBackoffActor(TState& state, TDuration initial, TDuration maximum, TIntrusivePtr<IMonotonicTimeProvider> clock)
        : TAsyncTestActor(state)
        , Backoff(initial, maximum, std::move(clock))
    {}
};

struct TBackoffTestRuntime : TAsyncTestActorRuntime {
    void AdvanceWithoutPublishing(TDuration delta) {
        const auto published = GetActorSystem(0)->Monotonic();
        AdvanceCurrentTime(delta);
        // Keep the worker's scheduler sample at its previous tick.
        AtomicStore(GetRawNode(0)->ActorSystemMonotonic, published.MicroSeconds());
    }
};

struct TFixture {
    static constexpr TDuration RequestTimeout = TDuration::Seconds(10);

    TAsyncCancellationScope Waiters;
    TDeque<TAsyncBackoff::TAdmission> Pending;
    size_t Admitted = 0;
    size_t ScheduledWakeups = 0;
    TAsyncTestActor::TState State;
    TBackoffTestRuntime Runtime;
    TBackoffActor* const Owner;
    TAsyncBackoff& Backoff = Owner->Backoff;
    TAsyncTestActorRuntime::TAsyncActorOperations Actor;

    explicit TFixture(TDuration initial = TDuration::Seconds(1), TDuration maximum = TDuration::Seconds(8))
        : Owner(new TBackoffActor(State, initial, maximum, Runtime.GetMonotonicTimeProvider()))
        , Actor(Runtime, Runtime.Register(Owner))
    {
        Runtime.EnableScheduleForActor(Owner->SelfId());
        Actor.Step();
        Runtime.SetScheduledEventFilter([this](auto&, auto& ev, auto, auto&) {
            if (ev->GetTypeRewrite() == TEvents::TSystem::ResumeRunnable) {
                ++ScheduledWakeups;
            }
            return false;
        });
    }

    ~TFixture() {
        if (!State.Destroyed) {
            Actor.RunSync([this] {
                Waiters.Cancel();
                for (auto& admission : Pending) {
                    admission.ReleaseUnused();
                }
            });
            Actor.Poison();
        }
    }

    void FailNewCall() {
        Actor.RunAsync([this]() -> async<void> {
            auto admission = co_await Backoff.Wait(RequestTimeout);
            admission.OnError();
        });
    }

    void Wait(TDuration requestTimeout = RequestTimeout, TMonotonic deadline = TMonotonic::Max()) {
        Actor.RunAsync([=, this]() -> async<void> {
            co_await Waiters.Wrap([&]() -> async<void> {
                Pending.push_back(co_await Backoff.Wait(requestTimeout, deadline));
                ++Admitted;
            });
        });
    }

    TAsyncBackoff::TAdmission Take() {
        UNIT_ASSERT(!Pending.empty());
        auto admission = std::move(Pending.front());
        Pending.pop_front();
        return admission;
    }

    void AdvanceTo(TMonotonic when) {
        UNIT_ASSERT(when >= Runtime.GetCurrentMonotonicTime());
        Runtime.SimulateSleep(when - Runtime.GetCurrentMonotonicTime());
    }
};

#ifdef _unix_
void AssertAdmissionAborts(void (*use)(TAsyncBackoff::TAdmission&)) {
    const pid_t pid = fork();
    if (pid == 0) {
        const rlimit limit{0, 0};
        if (setrlimit(RLIMIT_CORE, &limit) != 0) {
            _exit(1);
        }
        TFixture f;
        f.Actor.RunAsync([&]() -> async<void> {
            auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
            use(admission);
        });
        _exit(0);
    }
    UNIT_ASSERT_C(pid >= 0, "fork failed");
    int status = 0;
    UNIT_ASSERT_VALUES_EQUAL(waitpid(pid, &status, 0), pid);
    UNIT_ASSERT_C(WIFSIGNALED(status), status);
    UNIT_ASSERT_VALUES_EQUAL(WTERMSIG(status), SIGABRT);
}
#endif

} // namespace

Y_UNIT_TEST_SUITE(AsyncBackoff) {
#ifdef _unix_
    Y_UNIT_TEST(ForgettingAnAdmissionAborts) {
        AssertAdmissionAborts([](TAsyncBackoff::TAdmission&) {});
    }

    Y_UNIT_TEST(CompletingAnAdmissionTwiceAborts) {
        AssertAdmissionAborts([](TAsyncBackoff::TAdmission& admission) {
            admission.OnSuccess();
            admission.OnError();
        });
    }
#endif

    Y_UNIT_TEST(MovingAnAdmissionTransfersItsOutcome) {
        using TAdmission = TAsyncBackoff::TAdmission;
        static_assert(std::is_nothrow_move_constructible_v<TAdmission>);
        static_assert(!std::is_copy_constructible_v<TAdmission>);
        static_assert(!std::is_copy_assignable_v<TAdmission>);
        static_assert(!std::is_move_assignable_v<TAdmission>);
        static_assert(noexcept(std::declval<TAdmission&>().OnError()));
        static_assert(noexcept(std::declval<TAdmission&>().OnSuccess()));
        static_assert(noexcept(std::declval<TAdmission&>().ReleaseUnused()));

        TFixture f;
        const auto now = f.Runtime.GetCurrentMonotonicTime();
        f.Actor.RunAsync([&]() -> async<void> {
            auto original = co_await f.Backoff.Wait(TFixture::RequestTimeout);
            auto moved = std::move(original);
            UNIT_ASSERT(!original.IsPending());
            UNIT_ASSERT(moved.IsPending());
            UNIT_ASSERT_VALUES_EQUAL(moved.GetDeadline(), now + TFixture::RequestTimeout);
            moved.OnError();
            UNIT_ASSERT(!moved.IsPending());
        });
        UNIT_ASSERT_GT(f.Backoff.GetNextAllowedAt(), now);
    }

    Y_UNIT_TEST(HealthyCallsRemainConcurrent) {
        TFixture f;
        for (size_t i = 0; i < 20; ++i) {
            f.Wait();
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 20);
        for (const auto& admission : f.Pending) {
            UNIT_ASSERT_VALUES_EQUAL(admission.GetDeadline(), f.Runtime.GetCurrentMonotonicTime() + TFixture::RequestTimeout);
        }
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, 0);
    }

    Y_UNIT_TEST(CooldownAdmitsOnlyOneCallAtTheExactBoundary) {
        TFixture f;
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        for (size_t i = 0; i < 100; ++i) {
            f.Wait();
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, 1);
        f.AdvanceTo(due - TDuration::MicroSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), due + TFixture::RequestTimeout);
        UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), due + TFixture::RequestTimeout);
    }

    Y_UNIT_TEST(StaleOutcomesCannotRescheduleRecovery) {
        TFixture f;
        f.Wait();
        f.Wait();
        f.Wait();
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        f.Wait();
        f.Actor.RunSync([&] {
            f.Take().OnError();
            UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), due);
            f.Take().OnSuccess();
            UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), due);
            f.Take().ReleaseUnused();
        });
        UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 3u);
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 4u);
    }

    Y_UNIT_TEST_TWIN(SuccessWakesAllWaitersAndResetsTheStandardBackoff, CallerLimited) {
        TFixture f;
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        f.Wait(TFixture::RequestTimeout, CallerLimited ? due + TDuration::MilliSeconds(25) : TMonotonic::Max());
        f.AdvanceTo(due);
        f.Wait();
        f.Wait();
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        f.Actor.RunSync([&] { f.Take().OnSuccess(); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 3u);
        f.Actor.RunSync([&] {
            f.Take().OnSuccess();
            f.Take().OnError(); // The first healthy success must leave this sibling current.
        });
        const auto delay = f.Backoff.GetNextAllowedAt() - f.Runtime.GetCurrentMonotonicTime();
        UNIT_ASSERT(delay >= TDuration::Seconds(1));
        UNIT_ASSERT(delay < TDuration::MilliSeconds(1250));
    }

    Y_UNIT_TEST(ReturnedReservationWakesOneWaitingCaller) {
        TFixture f;
        f.FailNewCall();
        f.Wait();
        f.Wait();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        f.Actor.RunSync([&] { f.Take().ReleaseUnused(); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
        f.Actor.RunSync([&] { f.Take().OnSuccess(); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 3u);
    }

    Y_UNIT_TEST_TWIN(FailedProbeAtCallerDeadlineExpiresShortWaiters, CallerLimited) {
        TFixture f;
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        f.Wait(TFixture::RequestTimeout, CallerLimited ? due + TDuration::MilliSeconds(25) : TMonotonic::Max());
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1);
        f.Wait();
        size_t expired = 0;
        const auto shortDeadline = f.Runtime.GetCurrentMonotonicTime() + TDuration::MilliSeconds(10);
        for (size_t i = 0; i < 20; ++i) {
            f.Actor.RunAsync([&]() -> async<void> {
                UNIT_ASSERT_EXCEPTION((co_await f.Backoff.Wait(TFixture::RequestTimeout, shortDeadline)).ReleaseUnused(),
                    TAsyncBackoff::TWaitTimeout);
                ++expired;
            });
        }

        // Process the failure at the caller deadline before delivering its timer.
        f.Runtime.AdvanceCurrentTime(TDuration::MilliSeconds(10));
        f.Actor.RunSync([&] { f.Take().OnError(); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(expired, 20);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2);
    }

    Y_UNIT_TEST(TimedOutHealthyCallStillStartsCooldown) {
        TFixture f;
        f.Wait();
        const auto expiry = f.Pending.front().GetDeadline();
        f.AdvanceTo(expiry);
        f.Actor.RunSync([&] { f.Take().OnError(); });

        const auto due = f.Backoff.GetNextAllowedAt();
        UNIT_ASSERT_GT(due, expiry);
        f.Wait();
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
    }

    Y_UNIT_TEST_TWIN(ExpiredProbeOutcomesPreserveCooldownAndOneReplacement, OutcomeFirst) {
        for (auto outcome : {&TAsyncBackoff::TAdmission::OnSuccess, &TAsyncBackoff::TAdmission::OnError,
                             &TAsyncBackoff::TAdmission::ReleaseUnused}) {
            TFixture f;
            f.FailNewCall();
            f.Wait();
            f.Wait();
            f.Wait();
            f.AdvanceTo(f.Backoff.GetNextAllowedAt());
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
            const auto expiry = f.Pending.front().GetDeadline();
            f.AdvanceTo(expiry - TDuration::MicroSeconds(1));
            if (OutcomeFirst) {
                // Reach expiry without delivering the waiting caller's timer.
                f.Runtime.AdvanceCurrentTime(TDuration::MicroSeconds(1));
                f.Actor.RunSync([&] { (f.Take().*outcome)(); });
            }
            f.AdvanceTo(expiry);
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
            const auto retryAt = f.Backoff.GetNextAllowedAt();
            UNIT_ASSERT_GT(retryAt, expiry);
            f.AdvanceTo(retryAt - TDuration::MicroSeconds(1));
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
            f.AdvanceTo(retryAt);
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
            if (!OutcomeFirst) {
                // A late outcome must also leave an already admitted replacement alone.
                f.Actor.RunSync([&] { (f.Take().*outcome)(); });
            }
            UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), retryAt + TFixture::RequestTimeout);
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
            f.Actor.RunSync([&] { f.Take().OnSuccess(); });
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 3u);
        }
    }

    Y_UNIT_TEST(CancellingWaitersReusesTheScheduledCooldownWakeup) {
        TFixture f;
        f.FailNewCall();
        TAsyncCancellationScope callers[32];
        size_t cancelled = 0;
        for (auto& scope : callers) {
            f.Actor.RunAsync([&]() -> async<void> {
                if (!(co_await scope.Wrap([&]() -> async<void> {
                    auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
                    admission.ReleaseUnused();
                    UNIT_FAIL("cancelled waiter was admitted");
                }))) {
                    ++cancelled;
                }
            });
        }
        f.Wait();
        for (auto& scope : callers) {
            f.Actor.RunSync([&] { scope.Cancel(); });
        }
        UNIT_ASSERT_VALUES_EQUAL(cancelled, 32u);
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, 1u);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
    }

    Y_UNIT_TEST(CancelAfterNotificationHandsReservationToSurvivor) {
        TFixture f;
        f.FailNewCall();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);

        TAsyncCancellationScope scope;
        bool cancelled = false;
        bool admitted = false;
        f.Actor.RunAsync([&]() -> async<void> {
            cancelled = !(co_await scope.Wrap([&]() -> async<void> {
                auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
                admission.ReleaseUnused();
                admitted = true;
            }));
        });
        f.Wait();
        f.Actor.RunSync([&] {
            f.Take().ReleaseUnused();
            scope.Cancel();
        });

        UNIT_ASSERT(!admitted);
        UNIT_ASSERT(cancelled);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), f.Runtime.GetCurrentMonotonicTime() + TFixture::RequestTimeout);
    }

    Y_UNIT_TEST(RecoveryDoesNotLeaveOneTimerPerFiniteWaiter) {
        TFixture f;
        f.FailNewCall();
        f.Wait();
        const auto recovery = f.Backoff.GetNextAllowedAt();
        const auto longDeadline = recovery + TDuration::Minutes(5);
        size_t completed = 0;
        for (size_t i = 0; i < 128; ++i) {
            f.Actor.RunAsync([&]() -> async<void> {
                auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout, longDeadline);
                admission.OnSuccess();
                ++completed;
            });
        }
        f.AdvanceTo(recovery);
        f.Actor.RunSync([&] { f.Take().OnSuccess(); });
        UNIT_ASSERT_VALUES_EQUAL(completed, 128u);
        // Only the cooldown and the first probe's expiry need a scheduled wakeup.
        UNIT_ASSERT_LE(f.ScheduledWakeups, 2u);
    }

    Y_UNIT_TEST(DelayedDispatchUsesOriginalReservationExpiry) {
        TFixture f;
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        const auto budget = TDuration::MilliSeconds(100);
        f.Wait(budget);
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        f.Wait();
        f.AdvanceTo(due + TDuration::MilliSeconds(60));
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline() - f.Runtime.GetCurrentMonotonicTime(), TDuration::MilliSeconds(40));
        f.AdvanceTo(due + budget);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), f.Runtime.GetCurrentMonotonicTime());
        const auto retryAt = f.Backoff.GetNextAllowedAt();
        UNIT_ASSERT_GT(retryAt, due + budget);
        f.AdvanceTo(retryAt);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
    }

    Y_UNIT_TEST(EarlierCallerDeadlinesPreemptTheSharedCooldownTimer) {
        TFixture f;
        f.FailNewCall();
        f.Wait();
        const auto now = f.Runtime.GetCurrentMonotonicTime();
        const auto first = now + TDuration::MilliSeconds(20);
        const auto second = now + TDuration::MilliSeconds(70);
        TVector<TMonotonic> expired;
        for (const auto deadline : {second, first}) {
            f.Actor.RunAsync([&, deadline]() -> async<void> {
                UNIT_ASSERT_EXCEPTION((co_await f.Backoff.Wait(TFixture::RequestTimeout, deadline)).ReleaseUnused(),
                    TAsyncBackoff::TWaitTimeout);
                expired.push_back(TActivationContext::Monotonic());
            });
        }
        f.AdvanceTo(first - TDuration::MicroSeconds(1));
        UNIT_ASSERT(expired.empty());
        f.AdvanceTo(first);
        UNIT_ASSERT_VALUES_EQUAL(expired.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(expired.front(), first);
        f.AdvanceTo(second);
        UNIT_ASSERT_VALUES_EQUAL(expired.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(expired.back(), second);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        // Both caller deadlines and the cooldown each need a single physical timer.
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, 3u);
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
    }

    Y_UNIT_TEST_QUAD(RecoveryPrefersLatestCallerDeadline, FullBudget, NewArrivalAtBoundary) {
        TVector<TMonotonic> expired;
        TFixture f;
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        const auto first = due + TDuration::MilliSeconds(25);
        const auto second = due + TDuration::MilliSeconds(50);
        const auto latest = due + (FullBudget ? TFixture::RequestTimeout : TDuration::MilliSeconds(9900));
        for (auto deadline : {first, latest, second}) {
            if (NewArrivalAtBoundary && deadline == second) {
                // A new call arrives before the scheduled wakeup is delivered.
                f.Runtime.AdvanceCurrentTime(due - f.Runtime.GetCurrentMonotonicTime());
            }
            f.Actor.RunAsync([&, deadline]() -> async<void> {
                co_await f.Waiters.Wrap([&]() -> async<void> {
                    try {
                        f.Pending.push_back(co_await f.Backoff.Wait(TFixture::RequestTimeout, deadline));
                        ++f.Admitted;
                    } catch (const TAsyncBackoff::TWaitTimeout&) {
                        expired.push_back(TActivationContext::Monotonic());
                    }
                });
            });
        }
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), latest);
        f.Wait(); // Arrives after the probe was dispatched.
        for (auto deadline : {first, second}) {
            f.AdvanceTo(deadline);
            UNIT_ASSERT(!expired.empty());
            UNIT_ASSERT_VALUES_EQUAL(expired.back(), deadline);
        }
        UNIT_ASSERT_VALUES_EQUAL(expired.size(), 2u);
        f.AdvanceTo(latest);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        const auto retryAt = f.Backoff.GetNextAllowedAt();
        UNIT_ASSERT(retryAt >= latest + TDuration::Seconds(1));
        UNIT_ASSERT(retryAt < latest + TDuration::MilliSeconds(1250));
        f.AdvanceTo(retryAt);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
    }

    Y_UNIT_TEST_TWIN(NewArrivalCannotOvertakeThePreferredWaiter, EqualDeadline) {
        TFixture f;
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        const auto latest = due + TFixture::RequestTimeout;
        f.Wait(TFixture::RequestTimeout, latest);
        f.Runtime.AdvanceCurrentTime(due - f.Runtime.GetCurrentMonotonicTime());
        // Distinct RPC budgets identify the winner even when caller deadlines tie.
        f.Wait(TDuration::Seconds(1), EqualDeadline ? latest : due + TDuration::Seconds(1));
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), latest);
    }

    Y_UNIT_TEST(NewArrivalCannotOvertakeANotifiedWaiter) {
        TFixture f;
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        f.Wait();
        f.AdvanceTo(due);
        f.Wait(); // Preferred waiter while the first probe is in flight.
        f.Actor.RunAsync([&]() -> async<void> {
            f.Take().ReleaseUnused();
            // The preferred waiter is runnable but has not resumed yet.
            co_await f.Waiters.Wrap([&]() -> async<void> {
                f.Pending.push_back(co_await f.Backoff.Wait(TFixture::RequestTimeout, due + TDuration::Seconds(1)));
                ++f.Admitted;
            });
        });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), due + TFixture::RequestTimeout);
    }

    Y_UNIT_TEST(CallerDeadlineDoesNotAdmitOrStrandOtherWaiters) {
        TFixture f;
        f.FailNewCall();
        bool finished = false;
        f.Actor.RunAsync([&]() -> async<void> {
            auto result = co_await WithTimeout(TDuration::MilliSeconds(100),
                f.Backoff.Wait(TFixture::RequestTimeout));
            if (result) {
                result->ReleaseUnused();
            }
            UNIT_ASSERT(!result);
            finished = true;
        });
        f.Wait();
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(finished);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
    }

    Y_UNIT_TEST(RealSchedulerDeliversARecoveryProbeAfterCooldown) {
        TManualEvent done;
        TAsyncTestActor::TState state;
        bool onTime = false;
        TTestActorRuntimeBase runtime(1, true);
        runtime.Initialize();
        runtime.Register(new TAsyncTestActor(state, [&](auto*) -> async<void> {
            TAsyncBackoff backoff(TDuration::MilliSeconds(20), TDuration::MilliSeconds(20));
            (co_await backoff.Wait(TDuration::Seconds(1))).OnError();
            const auto due = backoff.GetNextAllowedAt();
            auto admission = co_await backoff.Wait(TDuration::Seconds(1));
            const auto observed = TMonotonic::Now();
            onTime = admission.GetDeadline() >= due + TDuration::Seconds(1)
                && admission.GetDeadline() <= observed + TDuration::Seconds(1);
            admission.OnSuccess();
            done.Signal();
        }));
        UNIT_ASSERT(done.WaitT(TDuration::Seconds(30)));
        UNIT_ASSERT(onTime);
    }

    Y_UNIT_TEST(SaturatedProbeDeadlineWaitsForAnOutcomeWithoutATimer) {
        TFixture f;
        f.FailNewCall();
        f.Wait(TDuration::Max() - TDuration::MicroSeconds(1));
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), TMonotonic::Max());
        const auto wakeups = f.ScheduledWakeups;
        f.Wait();
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, wakeups);

        // A finite caller deadline still needs its own wakeup.
        const auto finite = f.Runtime.GetCurrentMonotonicTime() + TDuration::Seconds(1);
        bool expired = false;
        f.Actor.RunAsync([&]() -> async<void> {
            UNIT_ASSERT_EXCEPTION((co_await f.Backoff.Wait(TFixture::RequestTimeout, finite)).ReleaseUnused(),
                TAsyncBackoff::TWaitTimeout);
            expired = true;
        });
        f.AdvanceTo(finite);
        UNIT_ASSERT(expired);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        f.Actor.RunSync([&] { f.Take().OnSuccess(); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
    }

    Y_UNIT_TEST(NearMaxFiniteDeadlineUsesAnIntermediateWakeup) {
        TDuration delay;
        TFixture f;
        f.FailNewCall();
        const auto deadline = TMonotonic::Max() - TDuration::MicroSeconds(1);
        f.Wait(TDuration::Max() - TDuration::MicroSeconds(1), deadline);
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), deadline);

        f.Runtime.SetScheduledEventFilter([&](auto&, auto& ev, TDuration scheduledDelay, auto&) {
            if (ev->GetTypeRewrite() == TEvents::TSystem::ResumeRunnable) {
                delay = scheduledDelay;
            }
            return false;
        });
        f.Wait();
        const auto now = f.Runtime.GetCurrentMonotonicTime();
        UNIT_ASSERT(delay > TDuration::Zero());
        UNIT_ASSERT(now + delay < deadline);
        f.AdvanceTo(now + delay);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), deadline);
        f.Actor.RunSync([&] { f.Take().OnSuccess(); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
    }

    Y_UNIT_TEST(CallerExpiresBetweenSchedulerTicks) {
        TFixture f;
        const auto deadline = f.Runtime.GetCurrentMonotonicTime() + TDuration::MicroSeconds(1);
        f.Runtime.AdvanceWithoutPublishing(TDuration::MicroSeconds(1));
        bool timedOut = false;
        f.Actor.RunAsync([&]() -> async<void> {
            try {
                (co_await f.Backoff.Wait(TFixture::RequestTimeout, deadline)).ReleaseUnused();
            } catch (const TAsyncBackoff::TWaitTimeout&) {
                timedOut = true;
            }
        });
        UNIT_ASSERT(timedOut);
    }

    Y_UNIT_TEST(ProbeSuccessBetweenSchedulerTicksPreservesCooldown) {
        TFixture f;
        f.FailNewCall();
        f.Wait();
        f.Wait();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        const auto expiry = f.Pending.front().GetDeadline();
        f.AdvanceTo(expiry - TDuration::MicroSeconds(1));
        f.Runtime.AdvanceWithoutPublishing(TDuration::MicroSeconds(1));
        f.Actor.RunSync([&] { f.Take().OnSuccess(); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        const auto retryAt = f.Backoff.GetNextAllowedAt();
        UNIT_ASSERT_GT(retryAt, expiry);
        f.AdvanceTo(retryAt);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2u);
    }

    Y_UNIT_TEST(ExpiredDeadlineThrowsBeforeAdmittingAHealthyCall) {
        TFixture f;
        const auto now = f.Runtime.GetCurrentMonotonicTime();
        f.Actor.RunAsync([&]() -> async<void> {
            UNIT_ASSERT_EXCEPTION((co_await f.Backoff.Wait(TFixture::RequestTimeout, now)).ReleaseUnused(),
                TAsyncBackoff::TWaitTimeout);
        });
        f.Wait();
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, 0u);
    }

    Y_UNIT_TEST(CancellingAnAdmittedCallerReleasesItsProbeToASurvivor) {
        TFixture f;
        f.FailNewCall();
        TAsyncCancellationScope scope;
        TAsyncEvent dispatch;
        bool cancelled = false;
        f.Actor.RunAsync([&]() -> async<void> {
            cancelled = !(co_await scope.Wrap([&]() -> async<void> {
                auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
                Y_DEFER { if (admission.IsPending()) admission.ReleaseUnused(); };
                co_await dispatch.Wait();
                admission.OnSuccess();
            }));
        });
        f.Wait();
        const auto due = f.Backoff.GetNextAllowedAt();
        f.AdvanceTo(due);
        UNIT_ASSERT(dispatch.HasAwaiters());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        f.Actor.RunSync([&] { scope.Cancel(); });
        UNIT_ASSERT(cancelled);
        UNIT_ASSERT(!dispatch.HasAwaiters());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
        UNIT_ASSERT_VALUES_EQUAL(f.Pending.front().GetDeadline(), due + TFixture::RequestTimeout);
    }

    Y_UNIT_TEST(ExceptionAfterDispatchStartsCooldown) {
        TFixture f;
        TAsyncEvent reply;
        const auto now = f.Runtime.GetCurrentMonotonicTime();
        f.Actor.RunAsync([&]() -> async<void> {
            auto call = [&]() -> async<void> {
                auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
                Y_DEFER { if (admission.IsPending()) admission.OnError(); };
                co_await reply.Wait();
                ythrow TTestException();
            };
            UNIT_ASSERT_EXCEPTION(co_await call(), TTestException);
        });
        UNIT_ASSERT(reply.HasAwaiters());
        f.Actor.RunSync([&] { reply.NotifyOne(); });
        const auto retryAt = f.Backoff.GetNextAllowedAt();
        UNIT_ASSERT_GT(retryAt, now);
        f.Wait();
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        f.AdvanceTo(retryAt);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
    }

    Y_UNIT_TEST(TimeoutUnwindsGuardWhileWaitingForReply) {
        TFixture f;
        TAsyncEvent reply;
        const auto timeout = TDuration::MilliSeconds(20);
        const auto deadline = f.Runtime.GetCurrentMonotonicTime() + timeout;
        bool timedOut = false;
        f.Actor.RunAsync([&]() -> async<void> {
            timedOut = !(co_await WithTimeout(timeout, [&]() -> async<void> {
                auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
                Y_DEFER { if (admission.IsPending()) admission.OnError(); };
                co_await reply.Wait();
                admission.OnSuccess();
            }));
        });
        UNIT_ASSERT(reply.HasAwaiters());
        f.AdvanceTo(deadline);
        UNIT_ASSERT(timedOut);
        UNIT_ASSERT(!reply.HasAwaiters());
        UNIT_ASSERT_GT(f.Backoff.GetNextAllowedAt(), deadline);
    }

    Y_UNIT_TEST(HardMailboxTeardownConsumesAnOutstandingProbe) {
        TFixture f;
        f.FailNewCall();
        TAsyncEvent reply;
        bool consumedWithoutContext = false;
        f.Actor.RunAsync([&]() -> async<void> {
            auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
            Y_DEFER { consumedWithoutContext = !TlsActivationContext && !admission.IsPending(); };
            Y_DEFER { if (admission.IsPending()) admission.OnError(); };
            co_await reply.Wait();
            admission.OnSuccess();
        });
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT(reply.HasAwaiters());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        f.Runtime.CleanupNode();
        UNIT_ASSERT(f.State.Destroyed);
        UNIT_ASSERT(!reply.HasAwaiters());
        UNIT_ASSERT(consumedWithoutContext);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
    }

    Y_UNIT_TEST(CoroutineLocalBackoffCanRetireBeforeItsWakeup) {
        TFixture f;
        TAsyncCancellationScope cancel;
        TMonotonic due;
        bool retired = false;
        f.Actor.RunAsync([&]() -> async<void> {
            TAsyncBackoff local(TBackoff::DefaultInitialDelay, TBackoff::DefaultMaxDelay, f.Runtime.GetMonotonicTimeProvider());
            (co_await local.Wait(TFixture::RequestTimeout)).OnError();
            due = local.GetNextAllowedAt();
            co_await cancel.Wrap([&]() -> async<void> {
                (co_await local.Wait(TFixture::RequestTimeout)).ReleaseUnused();
                UNIT_FAIL("cancelled waiter was admitted");
            });
            retired = true;
        });
        f.Actor.RunSync([&] { cancel.Cancel(); });
        UNIT_ASSERT(retired);
        f.AdvanceTo(due);
        f.Wait();
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
    }

    Y_UNIT_TEST(ActorDeathDisarmsLateWakeups) {
        TFixture f;
        f.FailNewCall();
        f.Wait();
        f.Wait(TFixture::RequestTimeout, f.Runtime.GetCurrentMonotonicTime() + TDuration::MilliSeconds(20));
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, 2u);
        f.Actor.Poison();
        UNIT_ASSERT(f.State.Destroyed);
        f.Runtime.SimulateSleep(TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
    }

    Y_UNIT_TEST(HardMailboxTeardownDestroysWaitersWithoutActorContext) {
        TFixture f;
        f.FailNewCall();
        f.Wait();
        f.Wait();
        f.Runtime.CleanupNode();
        UNIT_ASSERT(f.State.Destroyed);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
    }

    Y_UNIT_TEST(CancellingAllWaitersAllowsAFreshWaiter) {
        TFixture f;
        f.FailNewCall();
        TAsyncCancellationScope cancel;
        for (size_t i = 0; i < 3; ++i) {
            f.Actor.RunAsync([&]() -> async<void> {
                co_await cancel.Wrap([&]() -> async<void> {
                    auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
                    admission.ReleaseUnused();
                    UNIT_FAIL("cancelled waiter was admitted");
                });
            });
        }
        f.Actor.RunSync([&] { cancel.Cancel(); });
        f.Wait();
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1);
    }

    Y_UNIT_TEST(RetiredTimerCannotAdmitACallInANewerCooldown) {
        TFixture f(TDuration::Seconds(20), TDuration::Seconds(20));
        f.FailNewCall();
        f.Wait();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1);
        const auto retiredDeadline = f.Backoff.GetNextAllowedAt();
        f.Actor.RunSync([&] { f.Take().OnError(); });
        const auto due = f.Backoff.GetNextAllowedAt();
        UNIT_ASSERT(due > retiredDeadline);
        f.AdvanceTo(retiredDeadline);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1);
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 2);
    }

    Y_UNIT_TEST(EqualDeadlineWaitersExpireDuringCooldown) {
        TFixture f;
        f.FailNewCall();
        const auto due = f.Backoff.GetNextAllowedAt();
        const auto deadline = due - TDuration::MilliSeconds(1);
        size_t expired = 0;
        for (size_t i = 0; i < 2; ++i) {
            f.Actor.RunAsync([&]() -> async<void> {
                UNIT_ASSERT_EXCEPTION((co_await f.Backoff.Wait(TFixture::RequestTimeout, deadline)).ReleaseUnused(),
                    TAsyncBackoff::TWaitTimeout);
                ++expired;
            });
        }
        f.Wait();
        f.AdvanceTo(deadline);
        UNIT_ASSERT_VALUES_EQUAL(expired, 2u);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1u);
    }

    Y_UNIT_TEST(BulkDeadlineExpiryPreservesSurvivorAdmission) {
        for (const size_t callers : {512, 4096}) {
            TFixture f(TDuration::Seconds(20), TDuration::Seconds(20));
            f.FailNewCall();
            size_t expired = 0;
            const auto deadline = f.Runtime.GetCurrentMonotonicTime() + TDuration::MilliSeconds(1);
            for (size_t i = 0; i < callers; ++i) {
                f.Actor.RunAsync([&]() -> async<void> {
                    auto result = co_await WithDeadline(deadline, f.Backoff.Wait(TFixture::RequestTimeout));
                    if (result) {
                        result->ReleaseUnused();
                    }
                    UNIT_ASSERT(!result);
                    ++expired;
                });
            }
            // This caller still needs recovery after the shorter outer waits expire.
            f.Wait();
            f.AdvanceTo(deadline);
            UNIT_ASSERT_VALUES_EQUAL(expired, callers);
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 0u);
            UNIT_ASSERT(f.ScheduledWakeups <= 2 * callers + 2);
            f.AdvanceTo(f.Backoff.GetNextAllowedAt());
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 1);
        }
    }

    Y_UNIT_TEST(SharedFailuresUseStandardJitterAndCap) {
        TFixture f;
        const ui64 baseMilliseconds[] = {1000, 1000, 2000, 3000, 5000, 8000, 8000, 8000};
        f.Wait();
        for (auto base : baseMilliseconds) {
            f.Actor.RunSync([&] { f.Take().OnError(); });
            const auto delay = f.Backoff.GetNextAllowedAt() - f.Runtime.GetCurrentMonotonicTime();
            UNIT_ASSERT(delay >= TDuration::MilliSeconds(base));
            UNIT_ASSERT(delay < TDuration::MilliSeconds(base + base / 4));
            f.Wait();
            f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted, 9u);
    }
}

} // namespace NKikimr
