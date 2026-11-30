#include "shared_backoff.h"

namespace NKikimr {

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

} // namespace NKikimr
