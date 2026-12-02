#pragma once

#include "backoff.h"

#include <ydb/library/actors/async/event.h>
#include <ydb/library/actors/core/monotonic.h>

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
    bool ReleaseUnused(ui64 version);
    EUpdate OnFailure(ui64 version, NActors::TMonotonic now);
    EUpdate OnSuccess(ui64 version);
    ui64 GetVersion() const { return Version; }
    NActors::TMonotonic GetNextAllowedAt() const { return NextAllowedAt; }

private:
    enum class EState { Healthy, Cooldown, ProbeInFlight };

    TBackoff Backoff;
    EState State = EState::Healthy;
    ui64 Version = 0;
    NActors::TMonotonic NextAllowedAt = NActors::TMonotonic::Zero();
};

} // namespace NPrivate

// One dependency's shared standard TBackoff, accessed only from its owning actor.
// The owner must outlive all Wait() coroutines. This is volatile state;
// callers remain responsible for durable recovery and RPC timeouts.
// Delays have millisecond precision; initialDelay must be at least 1 ms.
class TAsyncBackoff {
public:
    using EUpdate = NPrivate::TSharedBackoff::EUpdate;

    explicit TAsyncBackoff(TDuration initialDelay = TBackoff::DefaultInitialDelay,
                           TDuration maxDelay = TBackoff::DefaultMaxDelay);

    struct TAdmission {
        ui64 Version;
        NActors::TMonotonic Deadline;
    };

    // Healthy calls proceed concurrently. During recovery only one call is
    // admitted until its outcome or Deadline. Carry this absolute deadline to
    // the transport and discard the request if it expires before dispatch.
    NActors::async<TAdmission> Wait(TDuration requestTimeout);
    // The caller's deadline also bounds both the wait and the admitted request.
    NActors::async<std::optional<TAdmission>> WaitUntil(NActors::TMonotonic deadline, TDuration requestTimeout);
    void ReleaseUnused(const TAdmission& admission);
    EUpdate OnFailure(const TAdmission& admission);
    EUpdate OnSuccess(const TAdmission& admission);

    ui64 GetVersion() const;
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
