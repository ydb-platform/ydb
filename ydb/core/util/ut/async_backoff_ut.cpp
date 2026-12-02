#include <ydb/core/util/async_backoff.h>
#include <ydb/library/actors/async/cancellation.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/async/ut/common.h>

#include <util/system/platform.h>

#ifdef _unix_
#include <csignal>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace NKikimr {
namespace {

using namespace NActors;
using namespace NAsyncTest;

struct TFixture {
    static constexpr TDuration RequestTimeout = TDuration::Seconds(10);

    TAsyncBackoff Backoff;
    TVector<TAsyncBackoff::TAdmission> Admitted;
    size_t ScheduledWakeups = 0;
    TAsyncTestActor::TState State;
    TAsyncTestActorRuntime Runtime;
    TAsyncTestActorRuntime::TAsyncActorOperations Actor;

    explicit TFixture(TDuration initial = TDuration::Seconds(1), TDuration maximum = TDuration::Seconds(8))
        : Backoff(initial, maximum)
        , Actor(Runtime.StartAsyncActor(State))
    {
        Runtime.SetScheduledEventFilter([this](auto&, auto& ev, auto, auto&) {
            if (ev->GetTypeRewrite() == TEvents::TSystem::ResumeRunnable) {
                ++ScheduledWakeups;
            }
            return false;
        });
    }

    ~TFixture() {
        if (!State.Destroyed) {
            Actor.Poison();
        }
    }

    void Fail() {
        Actor.RunAsync([this]() -> async<void> {
            const auto admission = !Admitted.empty() && Admitted.back().Version == Backoff.GetVersion()
                ? Admitted.back() : co_await Backoff.Wait(RequestTimeout);
            UNIT_ASSERT(Backoff.OnFailure(admission) == TAsyncBackoff::EUpdate::Applied);
        });
    }

    void Wait() {
        Actor.RunAsync([this]() -> async<void> {
            Admitted.push_back(co_await Backoff.Wait(RequestTimeout));
        });
    }

    void AdvanceTo(TMonotonic when) {
        UNIT_ASSERT(when >= Runtime.GetCurrentMonotonicTime());
        Runtime.SimulateSleep(when - Runtime.GetCurrentMonotonicTime());
    }
};

} // namespace

Y_UNIT_TEST_SUITE(AsyncBackoff) {
#ifdef _unix_
    Y_UNIT_TEST(ForgettingAnAdmissionAborts) {
        TFixture f;
        const pid_t pid = fork();
        if (pid == 0) {
            f.Actor.RunAsync([&]() -> async<void> {
                auto admission = co_await f.Backoff.Wait(TFixture::RequestTimeout);
                Y_UNUSED(admission);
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

    Y_UNIT_TEST(HealthyCallsRemainConcurrent) {
        TFixture f;
        for (size_t i = 0; i < 20; ++i) {
            f.Wait();
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 20);
        for (const auto& admission : f.Admitted) {
            UNIT_ASSERT_VALUES_EQUAL(admission.Version, 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, 0);
    }

    Y_UNIT_TEST(CooldownAdmitsOnlyOneCallAtTheExactBoundary) {
        TFixture f;
        f.Fail();
        const ui64 failedVersion = f.Backoff.GetVersion();
        const auto due = f.Backoff.GetNextAllowedAt();
        for (size_t i = 0; i < 100; ++i) {
            f.Wait();
        }
        UNIT_ASSERT(f.Admitted.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.ScheduledWakeups, 1);
        f.AdvanceTo(due - TDuration::MicroSeconds(1));
        UNIT_ASSERT(f.Admitted.empty());
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.front().Version, failedVersion + 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), due + TFixture::RequestTimeout);
    }

    Y_UNIT_TEST(StaleAndDuplicateOutcomesCannotRescheduleRecovery) {
        TFixture f;
        f.Wait();
        const auto stale = f.Admitted.front();
        f.Fail();
        const auto version = f.Backoff.GetVersion();
        const auto due = f.Backoff.GetNextAllowedAt();
        f.Actor.RunSync([&] {
            UNIT_ASSERT(f.Backoff.OnFailure(stale) == TAsyncBackoff::EUpdate::Stale);
            UNIT_ASSERT(f.Backoff.OnSuccess(stale) == TAsyncBackoff::EUpdate::Stale);
        });
        UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetVersion(), version);
        UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), due);
        f.Wait();
        f.AdvanceTo(due);
        const auto oldProbe = f.Admitted.back();
        f.Fail();
        const auto next = f.Backoff.GetNextAllowedAt();
        f.Actor.RunSync([&] {
            UNIT_ASSERT(f.Backoff.OnFailure(oldProbe) == TAsyncBackoff::EUpdate::Stale);
            UNIT_ASSERT(f.Backoff.OnSuccess(oldProbe) == TAsyncBackoff::EUpdate::Stale);
        });
        UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetNextAllowedAt(), next);
    }

    Y_UNIT_TEST(SuccessWakesAllWaitersAndResetsTheStandardBackoff) {
        TFixture f;
        f.Fail();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        const auto probe = f.Admitted.front();
        f.Wait();
        f.Wait();
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        f.Actor.RunSync([&] {
            UNIT_ASSERT(f.Backoff.OnSuccess(probe) == TAsyncBackoff::EUpdate::Applied);
        });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 3);
        f.Actor.RunSync([&] {
            const auto version = f.Backoff.GetVersion();
            UNIT_ASSERT(f.Backoff.OnSuccess(f.Admitted.back()) == TAsyncBackoff::EUpdate::Applied);
            UNIT_ASSERT_VALUES_EQUAL(f.Backoff.GetVersion(), version);
        });
        f.Fail();
        const auto delay = f.Backoff.GetNextAllowedAt() - f.Runtime.GetCurrentMonotonicTime();
        UNIT_ASSERT(delay >= TDuration::Seconds(1));
        UNIT_ASSERT(delay < TDuration::MilliSeconds(1250));
    }

    Y_UNIT_TEST(ReturnedReservationWakesOneWaitingCaller) {
        TFixture f;
        f.Fail();
        f.Wait();
        f.Wait();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        const auto unused = f.Admitted.front();
        f.Actor.RunSync([&] { f.Backoff.ReleaseUnused(unused); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 2);
        f.Actor.RunSync([&] { f.Backoff.ReleaseUnused(unused); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 2);
        f.Actor.RunSync([&] { f.Backoff.OnSuccess(f.Admitted.back()); });
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 3);
    }

    Y_UNIT_TEST(FailedProbeWakesOnlyTheTimerOwner) {
        TFixture f;
        f.Fail();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        f.Wait(); // Owns the timer for the outstanding probe.
        size_t expired = 0;
        const auto shortDeadline = f.Runtime.GetCurrentMonotonicTime() + TDuration::MilliSeconds(10);
        for (size_t i = 0; i < 20; ++i) {
            f.Actor.RunAsync([&]() -> async<void> {
                const auto version = co_await f.Backoff.WaitUntil(shortDeadline, TFixture::RequestTimeout);
                UNIT_ASSERT(!version);
                ++expired;
            });
        }

        // The probe failure wakes the shared timer owner at the caller deadline.
        f.Runtime.AdvanceCurrentTime(TDuration::MilliSeconds(10));
        f.Fail();
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1u);
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(expired, 20);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 2);
    }

    Y_UNIT_TEST(MissingOutcomeAllowsAnotherCallAfterTheRequestTimeout) {
        TFixture f;
        f.Fail();
        f.Wait();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        const auto next = f.Backoff.GetNextAllowedAt();
        f.AdvanceTo(next - TDuration::MicroSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        f.AdvanceTo(next);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 2);
        UNIT_ASSERT(f.Admitted[1].Version > f.Admitted[0].Version);
        f.Actor.RunSync([&] {
            UNIT_ASSERT(f.Backoff.OnSuccess(f.Admitted[0]) == TAsyncBackoff::EUpdate::Stale);
        });
    }

    Y_UNIT_TEST(CancellingTheTimerWaiterTransfersTheWakeup) {
        TFixture f;
        f.Fail();
        TAsyncCancellationScope cancel;
        bool cancelled = false;
        f.Actor.RunAsync([&]() -> async<void> {
            cancelled = !(co_await cancel.Wrap([&]() -> async<void> {
                f.Admitted.push_back(co_await f.Backoff.Wait(TFixture::RequestTimeout));
            }));
        });
        f.Wait();
        f.Actor.RunSync([&] { cancel.Cancel(); });
        UNIT_ASSERT(cancelled);
        UNIT_ASSERT(f.Admitted.empty());
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
    }

    Y_UNIT_TEST(CancelAfterNotificationHandsReservationToSurvivor) {
        TFixture f;
        f.Fail();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        const auto first = f.Admitted.front();

        TAsyncCancellationScope scope;
        bool cancelled = false;
        bool admitted = false;
        f.Actor.RunAsync([&]() -> async<void> {
            cancelled = !(co_await scope.Wrap([&]() -> async<void> {
                co_await f.Backoff.Wait(TFixture::RequestTimeout);
                admitted = true;
            }));
        });
        f.Wait();
        f.Actor.RunSync([&] {
            f.Backoff.ReleaseUnused(first);
            scope.Cancel();
        });

        UNIT_ASSERT(!admitted);
        UNIT_ASSERT(cancelled);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 2u);
        UNIT_ASSERT_GT(f.Admitted.back().Version, first.Version);
    }

    Y_UNIT_TEST(RecoveryDoesNotLeaveOneTimerPerFiniteWaiter) {
        TFixture f;
        f.Fail();
        f.Wait();
        const auto recovery = f.Backoff.GetNextAllowedAt();
        const auto longDeadline = recovery + TDuration::Minutes(5);
        size_t completed = 0;
        for (size_t i = 0; i < 128; ++i) {
            f.Actor.RunAsync([&]() -> async<void> {
                const auto admission = co_await f.Backoff.WaitUntil(longDeadline, TFixture::RequestTimeout);
                UNIT_ASSERT(admission);
                ++completed;
            });
        }
        f.AdvanceTo(recovery);
        f.Actor.RunSync([&] { f.Backoff.OnSuccess(f.Admitted.front()); });
        UNIT_ASSERT_VALUES_EQUAL(completed, 128u);
        // Only the cooldown and the first probe's expiry need a scheduled wakeup.
        UNIT_ASSERT_LE(f.ScheduledWakeups, 2u);
    }

    Y_UNIT_TEST(DelayedDispatchUsesOriginalReservationExpiry) {
        TFixture f;
        f.Fail();
        const auto due = f.Backoff.GetNextAllowedAt();
        const auto budget = TDuration::MilliSeconds(100);
        std::optional<TAsyncBackoff::TAdmission> first;
        f.Actor.RunAsync([&]() -> async<void> {
            first = co_await f.Backoff.WaitUntil(TMonotonic::Max(), budget);
        });
        f.AdvanceTo(due);
        UNIT_ASSERT(first);
        f.Wait();
        f.AdvanceTo(due + TDuration::MilliSeconds(60));
        UNIT_ASSERT_VALUES_EQUAL(first->Deadline - f.Runtime.GetCurrentMonotonicTime(), TDuration::MilliSeconds(40));
        f.AdvanceTo(due + budget);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(first->Deadline, f.Runtime.GetCurrentMonotonicTime());
    }

    Y_UNIT_TEST(EarlierCallerDeadlinesPreemptTheSharedCooldownTimer) {
        TFixture f;
        f.Fail();
        f.Wait();
        const auto now = f.Runtime.GetCurrentMonotonicTime();
        const auto first = now + TDuration::MilliSeconds(20);
        const auto second = now + TDuration::MilliSeconds(70);
        TVector<TMonotonic> expired;
        for (const auto deadline : {second, first}) {
            f.Actor.RunAsync([&, deadline]() -> async<void> {
                const auto admission = co_await f.Backoff.WaitUntil(deadline, TFixture::RequestTimeout);
                UNIT_ASSERT(!admission);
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
        UNIT_ASSERT(f.Admitted.empty());
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1u);
    }

    Y_UNIT_TEST(CallerDeadlineCapsTheAdmittedRpc) {
        TFixture f;
        f.Fail();
        const auto due = f.Backoff.GetNextAllowedAt();
        const auto callerDeadline = due + TDuration::MilliSeconds(25);
        std::optional<TAsyncBackoff::TAdmission> first;
        f.Actor.RunAsync([&]() -> async<void> {
            first = co_await f.Backoff.WaitUntil(callerDeadline, TFixture::RequestTimeout);
        });
        f.Wait();
        f.AdvanceTo(due);
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(first->Deadline, callerDeadline);
        f.AdvanceTo(callerDeadline - TDuration::MicroSeconds(1));
        UNIT_ASSERT(f.Admitted.empty());
        f.AdvanceTo(callerDeadline);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1u);
    }

    Y_UNIT_TEST(CallerDeadlineDoesNotAdmitOrStrandOtherWaiters) {
        TFixture f;
        f.Fail();
        std::optional<TAsyncBackoff::TAdmission> result;
        bool finished = false;
        f.Actor.RunAsync([&]() -> async<void> {
            result = co_await WithTimeout(TDuration::MilliSeconds(100),
                f.Backoff.Wait(TFixture::RequestTimeout));
            finished = true;
        });
        f.Wait();
        f.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(finished);
        UNIT_ASSERT(!result);
        UNIT_ASSERT(f.Admitted.empty());
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
    }

    Y_UNIT_TEST(ActorDeathDisarmsLateWakeups) {
        TFixture f;
        f.Fail();
        f.Wait();
        f.Wait();
        f.Actor.Poison();
        UNIT_ASSERT(f.State.Destroyed);
        f.Runtime.SimulateSleep(TDuration::Minutes(1));
        UNIT_ASSERT(f.Admitted.empty());
    }

    Y_UNIT_TEST(HardMailboxTeardownDestroysWaitersWithoutActorContext) {
        TFixture f;
        f.Fail();
        f.Wait();
        f.Wait();
        f.Runtime.CleanupNode();
        UNIT_ASSERT(f.State.Destroyed);
        UNIT_ASSERT(f.Admitted.empty());
    }

    Y_UNIT_TEST(CancellingAllWaitersAllowsAFreshWaiter) {
        TFixture f;
        f.Fail();
        TAsyncCancellationScope cancel;
        for (size_t i = 0; i < 3; ++i) {
            f.Actor.RunAsync([&]() -> async<void> {
                co_await cancel.Wrap([&]() -> async<void> {
                    f.Admitted.push_back(co_await f.Backoff.Wait(TFixture::RequestTimeout));
                });
            });
        }
        f.Actor.RunSync([&] { cancel.Cancel(); });
        f.Wait();
        UNIT_ASSERT(f.Admitted.empty());
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
    }

    Y_UNIT_TEST(RetiredTimerCannotAdmitACallInANewerCooldown) {
        TFixture f(TDuration::Seconds(20), TDuration::Seconds(20));
        f.Fail();
        f.Wait();
        f.Wait();
        f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        const auto retiredDeadline = f.Backoff.GetNextAllowedAt();
        f.Fail();
        const auto due = f.Backoff.GetNextAllowedAt();
        UNIT_ASSERT(due > retiredDeadline);
        f.AdvanceTo(retiredDeadline);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 2);
    }

    Y_UNIT_TEST(ExpiredWaiterHandsCooldownTimerToNextWaiter) {
        TFixture f;
        f.Fail();
        const auto due = f.Backoff.GetNextAllowedAt();
        const auto deadline = due - TDuration::MilliSeconds(1);
        size_t expired = 0;
        for (size_t i = 0; i < 2; ++i) {
            f.Actor.RunAsync([&]() -> async<void> {
                const auto version = co_await f.Backoff.WaitUntil(deadline, TFixture::RequestTimeout);
                UNIT_ASSERT(!version);
                ++expired;
            });
        }
        f.Wait();
        f.AdvanceTo(deadline);
        UNIT_ASSERT_VALUES_EQUAL(expired, 2u);
        UNIT_ASSERT(f.Admitted.empty());
        f.AdvanceTo(due);
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1u);
    }

    Y_UNIT_TEST(BulkDeadlineExpiryHandsTimerToSurvivingCaller) {
        for (const size_t callers : {512, 4096}) {
            TFixture f(TDuration::Seconds(20), TDuration::Seconds(20));
            f.Fail();
            size_t expired = 0;
            const auto deadline = f.Runtime.GetCurrentMonotonicTime() + TDuration::MilliSeconds(1);
            for (size_t i = 0; i < callers; ++i) {
                f.Actor.RunAsync([&]() -> async<void> {
                    const auto version = co_await WithDeadline(deadline, [&]() -> async<TAsyncBackoff::TAdmission> {
                        co_return co_await f.Backoff.Wait(TFixture::RequestTimeout);
                    });
                    UNIT_ASSERT(!version);
                    ++expired;
                });
            }
            // This caller must take over after every shorter-lived caller has
            // expired, without losing the only cooldown timer.
            f.Wait();
            const auto start = TInstant::Now();
            f.AdvanceTo(deadline);
            const auto elapsed = TInstant::Now() - start;
            Cerr << "bulk-deadline callers=" << callers << " processing_us=" << elapsed.MicroSeconds() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(expired, callers);
            UNIT_ASSERT(f.Admitted.empty());
            UNIT_ASSERT(f.ScheduledWakeups <= 2 * callers + 2);
            f.AdvanceTo(f.Backoff.GetNextAllowedAt());
            UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 1);
        }
    }

    Y_UNIT_TEST(SharedFailuresUseStandardJitterAndCap) {
        TFixture f;
        const ui64 baseMilliseconds[] = {1000, 1000, 2000, 3000, 5000, 8000, 8000, 8000};
        for (auto base : baseMilliseconds) {
            f.Fail();
            const auto delay = f.Backoff.GetNextAllowedAt() - f.Runtime.GetCurrentMonotonicTime();
            UNIT_ASSERT(delay >= TDuration::MilliSeconds(base));
            UNIT_ASSERT(delay < TDuration::MilliSeconds(base + base / 4));
            f.Wait();
            f.AdvanceTo(f.Backoff.GetNextAllowedAt());
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Admitted.size(), 8);
    }
}

} // namespace NKikimr
