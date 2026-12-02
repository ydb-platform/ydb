#include "async_backoff.h"

#include <ydb/library/actors/async/continuation.h>
#include <ydb/library/actors/async/timeout.h>
#include <util/generic/scope.h>

namespace NKikimr {

namespace NPrivate {

TSharedBackoff::TSharedBackoff(TDuration initialDelay, TDuration maxDelay)
    : Backoff(initialDelay, maxDelay)
{
    Y_ABORT_UNLESS(initialDelay.MilliSeconds() > 0);
}

std::optional<ui64> TSharedBackoff::TryAcquire(NActors::TMonotonic now, TDuration reservation) {
    Y_ABORT_UNLESS(reservation > TDuration::Zero() && reservation != TDuration::Max());
    if (now < NextAllowedAt) {
        return std::nullopt;
    }
    if (State != EState::Healthy) {
        // Fence earlier outcomes and other waiters before dispatching one probe.
        State = EState::ProbeInFlight;
        ++Version;
        NextAllowedAt = now + reservation;
    }
    return Version;
}

bool TSharedBackoff::ReleaseUnused(ui64 version) {
    if (version != Version || State != EState::ProbeInFlight) {
        return false;
    }
    State = EState::Cooldown;
    NextAllowedAt = NActors::TMonotonic::Zero();
    ++Version;
    return true;
}

TSharedBackoff::EUpdate TSharedBackoff::OnFailure(ui64 version, NActors::TMonotonic now) {
    if (version != Version) {
        return EUpdate::Stale;
    }
    State = EState::Cooldown;
    NextAllowedAt = now + Backoff.Next();
    ++Version;
    return EUpdate::Applied;
}

TSharedBackoff::EUpdate TSharedBackoff::OnSuccess(ui64 version) {
    if (version != Version) {
        return EUpdate::Stale;
    }
    if (State != EState::Healthy) {
        State = EState::Healthy;
        Backoff.Reset();
        NextAllowedAt = NActors::TMonotonic::Zero();
        ++Version;
    }
    return EUpdate::Applied;
}

} // namespace NPrivate

struct TAsyncBackoff::TWaiter {
    NActors::TAsyncEvent Ready;
    TWaiters::iterator Position;
};

TAsyncBackoff::TAsyncBackoff(TDuration initialDelay, TDuration maxDelay)
    : Backoff(initialDelay, maxDelay)
{
}

NActors::async<TAsyncBackoff::TAdmission> TAsyncBackoff::Wait(TDuration requestTimeout) {
    co_return (co_await WaitUntil(NActors::TMonotonic::Max(), requestTimeout)).value();
}

NActors::async<std::optional<TAsyncBackoff::TAdmission>> TAsyncBackoff::WaitUntil(
        NActors::TMonotonic deadline, TDuration requestTimeout) {
    Y_ABORT_UNLESS(requestTimeout > TDuration::Zero() && requestTimeout != TDuration::Max());
    Y_DEFER {
        // A notified caller may expire or be cancelled before it takes over the timer.
        if (NActors::TlsActivationContext && !TimerAt && !Waiters.empty()) {
            WakeFirst();
        }
    };
    for (;;) {
        // A notified TAsyncEvent resumes even if cancelled in the same mailbox
        // turn. This synchronous cancellation point unwinds before taking a probe.
        co_await NActors::WithAsyncContinuation<void>([](auto resume) { resume.Resume(); });
        const auto now = NActors::TActivationContext::Monotonic();
        if (now >= deadline) {
            co_return std::nullopt;
        }
        const auto budget = Min(requestTimeout, deadline - now);
        if (const auto version = Backoff.TryAcquire(now, budget)) {
            co_return TAdmission{*version, now + budget};
        }
        co_await WaitForChange(deadline);
    }
}

void TAsyncBackoff::WakeFirst() {
    auto* waiter = Waiters.begin()->second;
    Waiters.erase(waiter->Position);
    waiter->Position = Waiters.end();
    waiter->Ready.NotifyOne();
}

NActors::async<void> TAsyncBackoff::WaitForChange(NActors::TMonotonic deadline) {
    if (TimerAt) {
        TWaiter waiter;
        waiter.Position = Waiters.emplace(deadline, &waiter);
        Y_DEFER {
            if (waiter.Position != Waiters.end()) {
                Waiters.erase(waiter.Position);
            }
        };
        if (deadline < *TimerAt) {
            TimerChanged.NotifyOne();
        }
        co_await waiter.Ready.Wait();
    } else {
        const auto now = NActors::TActivationContext::Monotonic();
        while (!Waiters.empty() && Waiters.begin()->first <= now) {
            WakeFirst();
        }
        auto wakeAt = Min(deadline, Backoff.GetNextAllowedAt());
        if (!Waiters.empty()) {
            wakeAt = Min(wakeAt, Waiters.begin()->first);
        }
        TimerAt = wakeAt;
        Y_DEFER { TimerAt.reset(); };
        co_await NActors::WithDeadline(wakeAt, [this]() -> NActors::async<void> {
            co_await TimerChanged.Wait();
        });
        // Expire parked callers even when the timer owner is itself admitted.
        const auto wokeAt = NActors::TActivationContext::Monotonic();
        while (!Waiters.empty() && Waiters.begin()->first <= wokeAt) {
            WakeFirst();
        }
    }
}

void TAsyncBackoff::ReleaseUnused(const TAdmission& admission) {
    if (Backoff.ReleaseUnused(admission.Version)) {
        TimerChanged.NotifyOne();
    }
}

TAsyncBackoff::EUpdate TAsyncBackoff::OnFailure(const TAdmission& admission) {
    if (admission.Version != Backoff.GetVersion()) {
        return EUpdate::Stale;
    }
    Backoff.OnFailure(admission.Version, NActors::TActivationContext::Monotonic());
    TimerChanged.NotifyOne();
    return EUpdate::Applied;
}

TAsyncBackoff::EUpdate TAsyncBackoff::OnSuccess(const TAdmission& admission) {
    if (admission.Version != Backoff.GetVersion()) {
        return EUpdate::Stale;
    }
    const auto previousVersion = Backoff.GetVersion();
    Backoff.OnSuccess(admission.Version);
    if (Backoff.GetVersion() != previousVersion) {
        TimerChanged.NotifyOne();
        while (!Waiters.empty()) {
            WakeFirst();
        }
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
