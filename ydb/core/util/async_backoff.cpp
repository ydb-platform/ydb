#include "async_backoff.h"

#include <ydb/library/actors/async/continuation.h>
#include <ydb/library/actors/async/timeout.h>
#include <util/generic/scope.h>

#include <utility>

namespace NKikimr {

namespace NPrivate {

TSharedBackoff::TSharedBackoff(TDuration initialDelay, TDuration maxDelay)
    : Backoff(initialDelay, maxDelay)
{
    Y_ABORT_UNLESS(initialDelay.MilliSeconds() > 0);
}

std::optional<ui64> TSharedBackoff::TryAcquire(NActors::TMonotonic now, TDuration reservation) {
    Y_ABORT_UNLESS(reservation > TDuration::Zero() && reservation != TDuration::Max());
    ExpireProbe(now);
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

void TSharedBackoff::ExpireProbe(NActors::TMonotonic now) {
    if (State == EState::ProbeInFlight && now >= NextAllowedAt) {
        SetCooldownUntil(NextAllowedAt + Backoff.Next());
    }
}

void TSharedBackoff::SetCooldownUntil(NActors::TMonotonic until) {
    State = EState::Cooldown;
    NextAllowedAt = until;
    ++Version;
}

bool TSharedBackoff::ReleaseUnused(ui64 version, NActors::TMonotonic now) {
    ExpireProbe(now);
    if (State != EState::ProbeInFlight || version != Version) {
        return false;
    }
    SetCooldownUntil(NActors::TMonotonic::Zero());
    return true;
}

TSharedBackoff::EUpdate TSharedBackoff::OnFailure(ui64 version, NActors::TMonotonic now) {
    ExpireProbe(now);
    if (version != Version) {
        return EUpdate::Stale;
    }
    SetCooldownUntil(now + Backoff.Next());
    return EUpdate::Applied;
}

TSharedBackoff::EUpdate TSharedBackoff::OnSuccess(ui64 version, NActors::TMonotonic now) {
    ExpireProbe(now);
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

TAsyncBackoff::TAdmission::TAdmission(TAsyncBackoff& owner, ui64 version, NActors::TMonotonic deadline) noexcept
    : Owner(&owner)
    , Version(version)
    , Deadline(deadline)
{}

TAsyncBackoff::TAdmission::TAdmission(TAdmission&& other) noexcept
    : Owner(std::exchange(other.Owner, nullptr))
    , Version(other.Version)
    , Deadline(other.Deadline)
{}

TAsyncBackoff::TAdmission::~TAdmission() {
    Y_ABORT_UNLESS(!Owner, "Backoff admission destroyed without reporting an outcome");
}

TAsyncBackoff* TAsyncBackoff::TAdmission::Finish() noexcept {
    auto* owner = std::exchange(Owner, nullptr);
    Y_ABORT_UNLESS(owner, "Backoff admission already consumed or moved");
    // On hard mailbox teardown, coroutine scope guards run without an actor
    // context. Discharge the obligation without accessing the retiring actor.
    return NActors::TlsActivationContext ? owner : nullptr;
}

NActors::async<TAsyncBackoff::TAdmission> TAsyncBackoff::Wait(TDuration requestTimeout, NActors::TMonotonic deadline) {
    Y_ABORT_UNLESS(requestTimeout > TDuration::Zero() && requestTimeout != TDuration::Max());
    TWaiter waiter;
    waiter.Position = Waiters.end();
    Y_DEFER {
        if (waiter.Position != Waiters.end()) {
            Waiters.erase(waiter.Position);
        }
        // A notified caller may expire or be cancelled before it takes over the timer.
        if (NActors::TlsActivationContext && !TimerAt && !Waiters.empty()) {
            Waiters.begin()->second->Ready.NotifyOne();
        }
    };
    for (;;) {
        // A notified TAsyncEvent resumes even if cancelled in the same mailbox
        // turn. TAwaiterProxy unwinds an already-cancelled caller before it starts
        // this continuation because it has await_cancel and no await_cancelled.
        co_await NActors::WithAsyncContinuation<void>([](auto resume) { resume.Resume(); });
        const auto now = NActors::TActivationContext::Monotonic();
        if (now >= deadline) {
            ythrow TWaitTimeout() << "Backoff admission deadline exceeded";
        }
        if (!Backoff.IsHealthy() && waiter.Position == Waiters.end()) {
            // Keep the timer owner and notified callers in the same queue until
            // admission, expiry or cancellation, so newcomers see every candidate.
            waiter.Position = Waiters.emplace(deadline, &waiter);
        }
        if (Backoff.IsHealthy() || waiter.Position == Waiters.begin()) {
            const auto budget = Min(requestTimeout, deadline - now);
            if (const auto version = Backoff.TryAcquire(now, budget)) {
                co_return TAdmission(*this, *version, now + budget);
            }
        }
        co_await WaitForChange(waiter, now);
    }
}

void TAsyncBackoff::ExpireWaiters(NActors::TMonotonic deadline) {
    while (!Waiters.empty() && Waiters.rbegin()->first <= deadline) {
        auto* waiter = Waiters.rbegin()->second;
        Waiters.erase(waiter->Position);
        waiter->Position = Waiters.end();
        waiter->Ready.NotifyOne();
    }
}

NActors::async<void> TAsyncBackoff::WaitForChange(TWaiter& waiter, NActors::TMonotonic now) {
    if (TimerAt) {
        if (waiter.Position->first < *TimerAt) {
            TimerChanged.NotifyOne();
        }
    } else if (now >= Backoff.GetNextAllowedAt() && waiter.Position != Waiters.begin()) {
        // A shorter-lived timer owner woke at the recovery boundary.
        Waiters.begin()->second->Ready.NotifyOne();
    } else {
        ExpireWaiters(now);
        const auto wakeAt = Min(Backoff.GetNextAllowedAt(), Waiters.rbegin()->first);
        TimerAt = wakeAt;
        Y_DEFER { TimerAt.reset(); };
        co_await NActors::WithDeadline(wakeAt, [this]() -> NActors::async<void> {
            co_await TimerChanged.Wait();
        });
        ExpireWaiters(NActors::TActivationContext::Monotonic());
        co_return;
    }
    co_await waiter.Ready.Wait();
}

void TAsyncBackoff::TAdmission::ReleaseUnused() noexcept {
    if (auto* owner = Finish(); owner && owner->Backoff.ReleaseUnused(Version, NActors::TActivationContext::Monotonic())) {
        owner->TimerChanged.NotifyOne();
    }
}

void TAsyncBackoff::TAdmission::OnError() noexcept {
    if (auto* owner = Finish()) {
        const auto update = owner->Backoff.OnFailure(Version, NActors::TActivationContext::Monotonic());
        if (update == NPrivate::TSharedBackoff::EUpdate::Applied) {
            owner->TimerChanged.NotifyOne();
        }
    }
}

void TAsyncBackoff::TAdmission::OnSuccess() noexcept {
    if (auto* owner = Finish()) {
        const auto update = owner->Backoff.OnSuccess(Version, NActors::TActivationContext::Monotonic());
        if (update == NPrivate::TSharedBackoff::EUpdate::Applied && owner->Backoff.GetVersion() != Version) {
            owner->TimerChanged.NotifyOne();
            for (const auto& entry : owner->Waiters) {
                entry.second->Ready.NotifyOne();
            }
        }
    }
}

NActors::TMonotonic TAsyncBackoff::GetNextAllowedAt() const {
    return Backoff.GetNextAllowedAt();
}

} // namespace NKikimr
