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

std::optional<ui64> TSharedBackoff::TryAcquire(NActors::TMonotonic now, TDuration reservation, EProbeExpiry expiry) {
    Y_ABORT_UNLESS(reservation > TDuration::Zero() && reservation != TDuration::Max());
    ExpireProbe(now);
    if (now < NextAllowedAt) {
        return std::nullopt;
    }
    if (State != EState::Healthy) {
        // Fence earlier outcomes and other waiters before dispatching one probe.
        State = EState::ProbeInFlight;
        ProbeExpiry = expiry;
        ++Version;
        NextAllowedAt = now + reservation;
    }
    return Version;
}

void TSharedBackoff::ExpireProbe(NActors::TMonotonic now) {
    if (State == EState::ProbeInFlight && now >= NextAllowedAt) {
        SetCooldownUntil(ProbeExpiry == EProbeExpiry::RequestTimeout ? NextAllowedAt + Backoff.Next() : NextAllowedAt);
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
    Y_DEFER {
        // A notified caller may expire or be cancelled before it takes over the timer.
        if (NActors::TlsActivationContext && !TimerAt && !Waiters.empty()) {
            WakeFirst();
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
        const auto budget = Min(requestTimeout, deadline - now);
        using EProbeExpiry = NPrivate::TSharedBackoff::EProbeExpiry;
        const auto expiry = budget < requestTimeout ? EProbeExpiry::CallerDeadline : EProbeExpiry::RequestTimeout;
        if (const auto version = Backoff.TryAcquire(now, budget, expiry)) {
            co_return TAdmission(*this, *version, now + budget);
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

void TAsyncBackoff::WakeThrough(NActors::TMonotonic deadline) {
    while (!Waiters.empty() && Waiters.begin()->first <= deadline) {
        WakeFirst();
    }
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
        WakeThrough(NActors::TActivationContext::Monotonic());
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
        WakeThrough(NActors::TActivationContext::Monotonic());
    }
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
            owner->WakeThrough(NActors::TMonotonic::Max());
        }
    }
}

NActors::TMonotonic TAsyncBackoff::GetNextAllowedAt() const {
    return Backoff.GetNextAllowedAt();
}

} // namespace NKikimr
