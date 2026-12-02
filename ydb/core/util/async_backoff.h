#pragma once

#include "backoff.h"

#include <ydb/library/actors/async/event.h>
#include <ydb/library/actors/core/monotonic.h>

#include <util/generic/yexception.h>

#include <map>
#include <optional>

namespace NKikimr {

namespace NPrivate {

// Volatile dependency health owned by one actor. The owner schedules wakeups
// and calls TryAcquire again after every wakeup; stale timers grant no permit.
class TSharedBackoff {
public:
    enum class EUpdate { Applied, Stale };

    explicit TSharedBackoff(TDuration initialDelay = TBackoff::DefaultInitialDelay,
                            TDuration maxDelay = TBackoff::DefaultMaxDelay);
    std::optional<ui64> TryAcquire(NActors::TMonotonic now, TDuration reservation);
    // Return an undispatched recovery probe without changing the retry delay sequence.
    bool ReleaseUnused(ui64 version, NActors::TMonotonic now);
    EUpdate OnFailure(ui64 version, NActors::TMonotonic now);
    EUpdate OnSuccess(ui64 version, NActors::TMonotonic now);
    ui64 GetVersion() const { return Version; }
    NActors::TMonotonic GetNextAllowedAt() const { return NextAllowedAt; }

private:
    enum class EState { Healthy, Cooldown, ProbeInFlight };

    bool AcceptsOutcome(ui64 version, NActors::TMonotonic now) const;

    TBackoff Backoff;
    EState State = EState::Healthy;
    ui64 Version = 0;
    NActors::TMonotonic NextAllowedAt = NActors::TMonotonic::Zero();
};

} // namespace NPrivate

// One dependency's shared standard TBackoff, accessed only from its owning actor.
// The owner must outlive all waits and admissions. This is volatile state;
// callers remain responsible for durable recovery and RPC timeouts.
// Delays have millisecond precision; initialDelay must be at least 1 ms.
class TAsyncBackoff {
public:
    class TWaitTimeout : public yexception {};

    class [[nodiscard]] TAdmission {
        friend class TAsyncBackoff;

    public:
        TAdmission(TAdmission&& other) noexcept;
        TAdmission(const TAdmission&) = delete;
        TAdmission& operator=(const TAdmission&) = delete;
        TAdmission& operator=(TAdmission&&) = delete;
        ~TAdmission();

        NActors::TMonotonic GetDeadline() const noexcept { return Deadline; }

        // Report exactly one outcome on the owning actor. Before dispatch an
        // unused probe can be returned without advancing the retry delay.
        void OnSuccess() noexcept;
        void OnError() noexcept;
        void ReleaseUnused() noexcept;

    private:
        TAdmission(TAsyncBackoff& owner, ui64 version, NActors::TMonotonic deadline) noexcept;
        TAsyncBackoff* Finish() noexcept;

        TAsyncBackoff* Owner;
        const ui64 Version;
        const NActors::TMonotonic Deadline;
    };

    explicit TAsyncBackoff(TDuration initialDelay = TBackoff::DefaultInitialDelay,
                           TDuration maxDelay = TBackoff::DefaultMaxDelay);

    // requestTimeout starts at admission. The optional caller deadline caps both
    // waiting and the RPC. Wait throws TWaitTimeout if that deadline expires first.
    // Carry GetDeadline() to the transport. A recovery probe loses its reservation
    // at this instant even if its completion runs before the next waiter.
    NActors::async<TAdmission> Wait(TDuration requestTimeout,
                                    NActors::TMonotonic deadline = NActors::TMonotonic::Max());
    NActors::TMonotonic GetNextAllowedAt() const;

private:
    struct TWaiter;
    using TWaiters = std::multimap<NActors::TMonotonic, TWaiter*>;

    void WakeFirst();
    void WakeThrough(NActors::TMonotonic deadline);
    NActors::async<void> WaitForChange(NActors::TMonotonic deadline);

    NPrivate::TSharedBackoff Backoff;
    TWaiters Waiters;
    NActors::TAsyncEvent TimerChanged;
    std::optional<NActors::TMonotonic> TimerAt;
};

} // namespace NKikimr
