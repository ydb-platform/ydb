#include <ydb/core/util/async_backoff.h>
#include <ydb/library/testlib/helpers.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
using NActors::TMonotonic;
using NPrivate::TSharedBackoff;

Y_UNIT_TEST_SUITE(SharedBackoff) {
    Y_UNIT_TEST(HealthyCallsRemainConcurrent) {
        TSharedBackoff gate;
        for (size_t i = 0; i < 100; ++i) {
            auto version = gate.TryAcquire(TMonotonic::Seconds(100), TDuration::Seconds(10));
            UNIT_ASSERT(version);
            UNIT_ASSERT_VALUES_EQUAL(*version, 0);
        }
    }

    Y_UNIT_TEST(ExactlyOneRecoveryCallAtTheBoundary) {
        TSharedBackoff gate;
        const auto now = TMonotonic::Seconds(100);
        UNIT_ASSERT(gate.OnFailure(0, now) == TSharedBackoff::EUpdate::Applied);
        const auto due = gate.GetNextAllowedAt();
        UNIT_ASSERT(!gate.TryAcquire(due - TDuration::MicroSeconds(1), TDuration::Seconds(10)));
        const auto probe = gate.TryAcquire(due, TDuration::Seconds(10));
        UNIT_ASSERT(probe);
        UNIT_ASSERT_VALUES_EQUAL(*probe, 2);
        UNIT_ASSERT(!gate.TryAcquire(due, TDuration::Seconds(10)));
    }

    Y_UNIT_TEST(StaleOutcomesCannotChangeNewerFailure) {
        TSharedBackoff gate;
        const auto now = TMonotonic::Seconds(100);
        gate.OnFailure(0, now);
        const auto due = gate.GetNextAllowedAt();
        UNIT_ASSERT(gate.OnSuccess(0, now) == TSharedBackoff::EUpdate::Stale);
        UNIT_ASSERT(gate.OnFailure(0, now) == TSharedBackoff::EUpdate::Stale);
        UNIT_ASSERT_VALUES_EQUAL(gate.GetNextAllowedAt(), due);
        UNIT_ASSERT_VALUES_EQUAL(gate.GetVersion(), 1);
    }

    Y_UNIT_TEST(SuccessReleasesEveryWaitingCaller) {
        TSharedBackoff gate;
        gate.OnFailure(0, TMonotonic::Seconds(100));
        const auto now = gate.GetNextAllowedAt();
        const auto probe = gate.TryAcquire(now, TDuration::Seconds(10));
        UNIT_ASSERT(probe);
        UNIT_ASSERT(gate.OnSuccess(*probe, now) == TSharedBackoff::EUpdate::Applied);
        for (size_t i = 0; i < 100; ++i) {
            UNIT_ASSERT(gate.TryAcquire(now, TDuration::Seconds(10)));
        }
    }

    Y_UNIT_TEST_QUAD(ExpiredProbesAdvanceBackoffOnce, OutcomeFirst, CallerLimited) {
        const auto reservation = CallerLimited ? TDuration::MilliSeconds(25) : TDuration::Seconds(10);
        TSharedBackoff gate(TDuration::Seconds(1), TDuration::Seconds(3));
        gate.OnFailure(0, TMonotonic::Seconds(100));
        // The first failure used the first 1s slot of the standard backoff sequence.
        for (const ui64 delayMs : {1000, 2000, 3000, 3000}) {
            const auto admittedAt = gate.GetNextAllowedAt();
            const auto probe = gate.TryAcquire(admittedAt, reservation);
            UNIT_ASSERT(probe);
            const auto expiry = admittedAt + reservation;
            UNIT_ASSERT(!gate.TryAcquire(expiry - TDuration::MicroSeconds(1), reservation));
            if (OutcomeFirst) {
                UNIT_ASSERT(gate.OnFailure(*probe, expiry) == TSharedBackoff::EUpdate::Stale);
            }
            UNIT_ASSERT(!gate.TryAcquire(expiry, reservation));
            const auto retryAt = gate.GetNextAllowedAt();
            const auto delay = retryAt - expiry;
            UNIT_ASSERT(delay >= TDuration::MilliSeconds(delayMs));
            UNIT_ASSERT(delay < TDuration::MilliSeconds(delayMs + delayMs / 4));
            UNIT_ASSERT(gate.OnFailure(*probe, expiry) == TSharedBackoff::EUpdate::Stale);
            UNIT_ASSERT(gate.OnSuccess(*probe, expiry) == TSharedBackoff::EUpdate::Stale);
            UNIT_ASSERT(!gate.ReleaseUnused(*probe, expiry));
            UNIT_ASSERT_VALUES_EQUAL(gate.GetNextAllowedAt(), retryAt);
            UNIT_ASSERT(!gate.TryAcquire(retryAt - TDuration::MicroSeconds(1), reservation));
        }
    }

    Y_UNIT_TEST(LateWaiterCanUseCooldownThatElapsedAfterProbeExpiry) {
        TSharedBackoff gate;
        const auto reservation = TDuration::Seconds(10);
        gate.OnFailure(0, TMonotonic::Seconds(100));
        const auto first = gate.TryAcquire(gate.GetNextAllowedAt(), reservation);
        UNIT_ASSERT(first);
        // No outcome and no waiter ran until after the whole 1s + jitter cooldown.
        const auto late = gate.GetNextAllowedAt() + TDuration::Seconds(2);
        const auto replacement = gate.TryAcquire(late, reservation);
        UNIT_ASSERT(replacement);
        UNIT_ASSERT(*replacement > *first);
        UNIT_ASSERT(!gate.TryAcquire(late, reservation));
        UNIT_ASSERT(gate.OnSuccess(*first, late) == TSharedBackoff::EUpdate::Stale);
    }

    Y_UNIT_TEST(OnlyCurrentUnusedProbeCanBeReleasedAndFailureHistoryIsPreserved) {
        TSharedBackoff gate;
        const auto reservation = TDuration::Seconds(10);
        auto now = TMonotonic::Seconds(100);
        const auto healthy = gate.TryAcquire(now, reservation);
        UNIT_ASSERT(healthy);
        UNIT_ASSERT(!gate.ReleaseUnused(*healthy, now));
        gate.OnFailure(*healthy, now);
        now = gate.GetNextAllowedAt();
        const auto first = gate.TryAcquire(now, reservation);
        UNIT_ASSERT(first);
        gate.OnFailure(*first, now);
        now = gate.GetNextAllowedAt();
        const auto unused = gate.TryAcquire(now, reservation);
        UNIT_ASSERT(unused);
        UNIT_ASSERT(!gate.ReleaseUnused(*first, now));
        UNIT_ASSERT(!gate.TryAcquire(now, reservation));
        UNIT_ASSERT(gate.ReleaseUnused(*unused, now));
        UNIT_ASSERT(!gate.ReleaseUnused(*unused, now));
        const auto next = gate.TryAcquire(now, reservation);
        UNIT_ASSERT(next);
        UNIT_ASSERT(!gate.TryAcquire(now, reservation));
        UNIT_ASSERT(gate.OnSuccess(*unused, now) == TSharedBackoff::EUpdate::Stale);
        UNIT_ASSERT(gate.OnFailure(*next, now) == TSharedBackoff::EUpdate::Applied);
        const auto delay = gate.GetNextAllowedAt() - now;
        UNIT_ASSERT(delay >= TDuration::Seconds(2));
        UNIT_ASSERT(delay < TDuration::MilliSeconds(2500));
    }

    Y_UNIT_TEST(RetiredWakeupCannotAdmitDuringNewerCooldown) {
        TSharedBackoff gate(TDuration::Seconds(20), TDuration::Seconds(20));
        gate.OnFailure(0, TMonotonic::Seconds(100));
        auto now = gate.GetNextAllowedAt();
        const auto first = gate.TryAcquire(now, TDuration::Seconds(10));
        UNIT_ASSERT(first);
        const auto retired = gate.GetNextAllowedAt();
        gate.OnFailure(*first, now);
        UNIT_ASSERT(gate.GetNextAllowedAt() > retired);
        UNIT_ASSERT(!gate.TryAcquire(retired, TDuration::Seconds(10)));
        UNIT_ASSERT(gate.TryAcquire(gate.GetNextAllowedAt(), TDuration::Seconds(10)));
    }

    Y_UNIT_TEST(SharedFailuresUseStandardJitterAndCap) {
        TSharedBackoff gate(TDuration::Seconds(1), TDuration::Seconds(8));
        auto now = TMonotonic::Seconds(100);
        ui64 version = 0;
        for (const ui64 milliseconds : {1000, 1000, 2000, 3000, 5000, 8000, 8000, 8000}) {
            gate.OnFailure(version, now);
            const auto delay = gate.GetNextAllowedAt() - now;
            UNIT_ASSERT(delay >= TDuration::MilliSeconds(milliseconds));
            UNIT_ASSERT(delay < TDuration::MilliSeconds(milliseconds + milliseconds / 4));
            now = gate.GetNextAllowedAt();
            const auto probe = gate.TryAcquire(now, TDuration::Seconds(10));
            UNIT_ASSERT(probe);
            version = *probe;
        }
    }
}
} // namespace NKikimr
