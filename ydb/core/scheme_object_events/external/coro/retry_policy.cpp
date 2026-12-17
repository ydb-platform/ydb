#include "retry_policy.h"

#include <cmath>

namespace NKikimr::NSchemeObjectEvents {

TDuration TRetryPolicy::ComputeDelay(ui32 completedAttempts) const {
    if (InitialDelay == TDuration::Zero() || MaxDelay == TDuration::Zero()) {
        return TDuration::Zero();
    }
    if (InitialDelay >= MaxDelay) {
        return MaxDelay;
    }
    const ui32 exponent = completedAttempts > 0 ? completedAttempts - 1 : 0;
    const double baseUs = static_cast<double>(InitialDelay.MicroSeconds());
    const double maxUs = static_cast<double>(MaxDelay.MicroSeconds());
    const double factor = BackoffMultiplier > 1.0 ? std::pow(BackoffMultiplier, static_cast<double>(exponent)) : 1.0;
    const double scaledUs = baseUs * factor;
    if (!std::isfinite(scaledUs) || scaledUs >= maxUs) {
        return MaxDelay;
    }
    return TDuration::MicroSeconds(static_cast<ui64>(scaledUs));
}

bool TRetryPolicy::HasNextAttempt(ui32 completedAttempts) const {
    return completedAttempts < MaxAttempts;
}

}
