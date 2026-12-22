#include "async_backoff.h"

#include <ydb/library/actors/async/continuation.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/events.h>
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

// The event and the backoff each hold a reference until delivery or teardown.
// Only delivery on the owning actor may dereference Owner.
struct TAsyncBackoff::TTimer final : TThrRefBase, NActors::TActorRunnableItem::TImpl<TTimer> {
    TAsyncBackoff* Owner;
    const NActors::TMonotonic Deadline;

    TTimer(TAsyncBackoff* owner, NActors::TMonotonic deadline)
        : Owner(owner)
        , Deadline(deadline)
    {}

    void DoRun(NActors::IActor* actor) noexcept {
        if (actor && Owner) {
            Owner->Timers.erase(Deadline);
            Owner->WakeNextWaiter();
        }
        UnRef();
    }
};

TAsyncBackoff::TAsyncBackoff(TDuration initialDelay, TDuration maxDelay,
                             TIntrusivePtr<NActors::IMonotonicTimeProvider> timeProvider)
    : TimeProvider(std::move(timeProvider))
    , Backoff(initialDelay, maxDelay)
{
}

NActors::TMonotonic TAsyncBackoff::Now() const {
    return TimeProvider ? TimeProvider->Now() : NActors::TMonotonic::Now();
}

TAsyncBackoff::~TAsyncBackoff() {
    for (const auto& entry : Timers) {
        entry.second->Owner = nullptr;
    }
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
            const bool wasFirst = waiter.Position == Waiters.begin();
            Waiters.erase(waiter.Position);
            if (wasFirst && NActors::TlsActivationContext) {
                // A notified caller may leave before it takes its admission.
                WakeNextWaiter();
            }
        }
    };
    for (;;) {
        // A notified TAsyncEvent resumes even if cancelled in the same mailbox
        // turn. TAwaiterProxy unwinds an already-cancelled caller before it starts
        // this continuation because it has await_cancel and no await_cancelled.
        co_await NActors::WithAsyncContinuation<void>([](auto resume) { resume.Resume(); });
        const auto now = Now();
        if (now >= deadline) {
            ythrow TWaitTimeout() << "Backoff admission deadline exceeded";
        }
        if (!Backoff.IsHealthy() && waiter.Position == Waiters.end()) {
            // Notified callers stay in the queue until admission, expiry or cancellation.
            waiter.Position = Waiters.emplace(deadline, &waiter);
        }
        if (Backoff.IsHealthy() || waiter.Position == Waiters.begin()) {
            const auto budget = Min(requestTimeout, deadline - now);
            if (const auto version = Backoff.TryAcquire(now, budget)) {
                co_return TAdmission(*this, *version, now + budget);
            }
        }
        ExpireWaiters(now);
        if (now >= Backoff.GetNextAllowedAt()) {
            WakeNextWaiter();
        } else {
            const auto wakeAt = Min(Backoff.GetNextAllowedAt(), Waiters.rbegin()->first);
            if (wakeAt != NActors::TMonotonic::Max()) {
                // Leave room for the scheduler to round up far-future deadlines.
                // A wakeup only rechecks the gate, so the logical deadline stays exact.
                ScheduleWakeup(Min(wakeAt, now + TDuration::Max() / 2));
            }
        }
        co_await waiter.Ready.Wait();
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

void TAsyncBackoff::WakeNextWaiter() {
    if (!Waiters.empty()) {
        Waiters.begin()->second->Ready.NotifyOne();
    }
}

void TAsyncBackoff::ScheduleWakeup(NActors::TMonotonic deadline) {
    // An earlier wakeup will recheck the queue. Keep later wakeups pending so
    // expiring a short-lived caller never schedules the same long wait twice.
    if (!Timers.empty() && Timers.begin()->first <= deadline) {
        return;
    }
    auto timer = MakeIntrusive<TTimer>(this, deadline);
    Timers.emplace_hint(Timers.begin(), deadline, timer);
    timer->Ref(); // consumed by DoRun on delivery or event destruction
    using TEvWakeup = NActors::TEvents::TEvResumeRunnable;
    NActors::TActivationContext::Schedule(deadline, NActors::IEventHandle::Create(
        NActors::TActivationContext::AsActorContext().SelfID, {}, NActors::NewEvent<TEvWakeup>(timer.Get()), TEvWakeup::EventFlags));
}

void TAsyncBackoff::TAdmission::ReleaseUnused() noexcept {
    if (auto* owner = Finish(); owner && owner->Backoff.ReleaseUnused(Version, owner->Now())) {
        owner->WakeNextWaiter();
    }
}

void TAsyncBackoff::TAdmission::OnError() noexcept {
    if (auto* owner = Finish()) {
        const auto update = owner->Backoff.OnFailure(Version, owner->Now());
        if (update == NPrivate::TSharedBackoff::EUpdate::Applied) {
            owner->WakeNextWaiter();
        }
    }
}

void TAsyncBackoff::TAdmission::OnSuccess() noexcept {
    if (auto* owner = Finish()) {
        const auto update = owner->Backoff.OnSuccess(Version, owner->Now());
        if (update == NPrivate::TSharedBackoff::EUpdate::Applied && owner->Backoff.GetVersion() != Version) {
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
