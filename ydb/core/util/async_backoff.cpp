#include "async_backoff.h"

#include <ydb/library/actors/async/timeout.h>
#include <util/generic/scope.h>

namespace NKikimr {

TAsyncBackoff::TAsyncBackoff(TDuration initialDelay, TDuration maxDelay)
    : Backoff(initialDelay, maxDelay)
{
}

NActors::async<ui64> TAsyncBackoff::Wait(TDuration requestTimeout) {
    co_return (co_await WaitUntil(NActors::TMonotonic::Max(), requestTimeout)).value();
}

NActors::async<std::optional<ui64>> TAsyncBackoff::WaitUntil(NActors::TMonotonic deadline, TDuration requestTimeout) {
    Y_ABORT_UNLESS(requestTimeout > TDuration::Zero() && requestTimeout != TDuration::Max());
    std::optional<ui64> version;
    auto admittedOrExpired = [&] {
        const auto now = NActors::TActivationContext::Monotonic();
        if (now >= deadline) {
            return true;
        }
        version = Backoff.TryAcquire(now, Min(requestTimeout, deadline - now));
        return version.has_value();
    };
    if (!admittedOrExpired()) {
        Y_DEFER {
            // A notified waiter may itself expire before it can own the timer.
            // Hand it on when this caller leaves, including on cancellation.
            if (NActors::TlsActivationContext && !WakeupActive) {
                Waiters.NotifyOne();
            }
        };
        co_await NActors::WithDeadline(deadline, [&]() -> NActors::async<void> {
            do {
                co_await WaitForChange();
            } while (!admittedOrExpired());
        });
    }
    co_return version;
}

NActors::async<void> TAsyncBackoff::WaitForChange() {
    if (WakeupActive) {
        co_await Waiters.Wait();
    } else {
        // One waiting coroutine owns the active timer. Cancelling it hands
        // that responsibility to a remaining waiter; no detached task lives
        // beyond the callers' lifetimes.
        WakeupActive = true;
        Y_DEFER {
            WakeupActive = false;
        };
        co_await NActors::WithDeadline(Backoff.GetNextAllowedAt(), [this]() -> NActors::async<void> {
            co_await TimerChanged.Wait();
        });
    }
}

void TAsyncBackoff::ReleaseUnused(ui64 version) {
    if (Backoff.ReleaseUnused(version)) {
        TimerChanged.NotifyOne();
    }
}

TAsyncBackoff::EUpdate TAsyncBackoff::OnFailure(ui64 version) {
    if (version != Backoff.GetVersion()) {
        return EUpdate::Stale;
    }
    Backoff.OnFailure(version, NActors::TActivationContext::Monotonic());
    TimerChanged.NotifyOne();
    return EUpdate::Applied;
}

TAsyncBackoff::EUpdate TAsyncBackoff::OnSuccess(ui64 version) {
    if (version != Backoff.GetVersion()) {
        return EUpdate::Stale;
    }
    const auto previousVersion = Backoff.GetVersion();
    Backoff.OnSuccess(version);
    if (Backoff.GetVersion() != previousVersion) {
        TimerChanged.NotifyOne();
        Waiters.NotifyAll();
    }
    return EUpdate::Applied;
}

ui64 TAsyncBackoff::GetVersion() const {
    return Backoff.GetVersion();
}

NActors::TMonotonic TAsyncBackoff::GetNextAllowedAt() const {
    return Backoff.GetNextAllowedAt();
}

} // namespace NKikimr
