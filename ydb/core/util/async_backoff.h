#pragma once

#include "backoff.h"

#include <ydb/library/actors/async/event.h>
#include <ydb/library/actors/core/monotonic.h>
#include <ydb/library/actors/core/monotonic_provider.h>

#include <util/generic/noncopyable.h>
#include <util/generic/ptr.h>
#include <util/generic/yexception.h>

#include <functional>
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
    bool IsHealthy() const { return State == EState::Healthy; }
    ui64 GetVersion() const { return Version; }
    NActors::TMonotonic GetNextAllowedAt() const { return NextAllowedAt; }

private:
    enum class EState { Healthy, Cooldown, ProbeInFlight };

    void ExpireProbe(NActors::TMonotonic now);
    void SetCooldownUntil(NActors::TMonotonic until);

    TBackoff Backoff;
    EState State = EState::Healthy;
    ui64 Version = 0;
    NActors::TMonotonic NextAllowedAt = NActors::TMonotonic::Zero();
};

} // namespace NPrivate

// One dependency's shared standard TBackoff, accessed only from its owning actor.
// The owner must outlive all waits and admissions. This is volatile state;
// callers remain responsible for durable recovery and RPC timeouts.
// Healthy calls run concurrently. The first error starts cooldown for every
// caller and fences other outcomes from that generation. After cooldown one
// recovery probe goes to the waiter with the latest caller deadline (FIFO for
// equal deadlines). Its success releases all waiters with time remaining.
// Delays have millisecond precision. initialDelay must be at least 1 ms.
class TAsyncBackoff : private TNonCopyable {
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
        // Whether this handle still owes an outcome, including during cancellation.
        bool IsPending() const noexcept { return Owner != nullptr; }

        // Report exactly one outcome on the owning actor. Before dispatch an
        // unused probe can be returned before expiry without advancing backoff.
        // Across a suspension, use IsPending() in a scope guard to report the
        // appropriate outcome if cancellation or an exception unwinds the frame.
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

    // Defaults to the process monotonic clock. For a virtual scheduler, pass
    // its time provider so admission deadlines and scheduled wakeups share a clock.
    explicit TAsyncBackoff(TDuration initialDelay = TBackoff::DefaultInitialDelay,
                           TDuration maxDelay = TBackoff::DefaultMaxDelay,
                           TIntrusivePtr<NActors::IMonotonicTimeProvider> timeProvider = {});
    ~TAsyncBackoff();

    // requestTimeout starts at admission. The optional caller deadline caps both
    // waiting and the RPC. Wait throws TWaitTimeout if that deadline expires first.
    // Carry GetDeadline() to the transport. An expired probe starts one cooldown
    // from that deadline and fences late reports, even if the caller shortened it.
    NActors::async<TAdmission> Wait(TDuration requestTimeout,
                                    NActors::TMonotonic deadline = NActors::TMonotonic::Max());
    NActors::TMonotonic GetNextAllowedAt() const;

private:
    struct TWaiter;
    struct TTimer;
    using TWaiters = std::multimap<NActors::TMonotonic, TWaiter*, std::greater<>>;

    NActors::TMonotonic Now() const;
    void ExpireWaiters(NActors::TMonotonic deadline);
    void WakeNextWaiter();
    void ScheduleWakeup(NActors::TMonotonic deadline);

    TIntrusivePtr<NActors::IMonotonicTimeProvider> TimeProvider;
    NPrivate::TSharedBackoff Backoff;
    TWaiters Waiters;
    std::map<NActors::TMonotonic, TIntrusivePtr<TTimer>> Timers;
};

} // namespace NKikimr
