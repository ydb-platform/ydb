#include "retry_policy.h"

#include <util/random/random.h>

#include <cmath>

namespace NKikimr::NReplication::NSchemeEvents {

TDuration TRetryPolicy::ComputeDelay(ui32 completedAttempts) const {
    if (InitialDelay == TDuration::Zero() || MaxDelay == TDuration::Zero()) {
        return TDuration::Zero();
    }

    TDuration cappedDelay = MaxDelay;
    if (InitialDelay < MaxDelay) {
        const ui32 exponent = completedAttempts > 0 ? completedAttempts - 1 : 0;
        const double baseUs = static_cast<double>(InitialDelay.MicroSeconds());
        const double maxUs = static_cast<double>(MaxDelay.MicroSeconds());
        const double factor = BackoffMultiplier > 1.0
            ? std::pow(BackoffMultiplier, static_cast<double>(exponent))
            : 1.0;
        const double scaledUs = baseUs * factor;
        if (std::isfinite(scaledUs) && scaledUs < maxUs) {
            cappedDelay = TDuration::MicroSeconds(static_cast<ui64>(scaledUs));
        }
    }

    if (!UseJitter || cappedDelay == TDuration::Zero()) {
        return cappedDelay;
    }

    const ui64 maxDelayUs = cappedDelay.MicroSeconds();
    const ui64 jitteredUs = maxDelayUs == Max<ui64>()
        ? RandomNumber<ui64>()
        : RandomNumber<ui64>(maxDelayUs + 1);
    return TDuration::MicroSeconds(jitteredUs);
}

bool TRetryPolicy::HasNextAttempt(ui32 completedAttempts) const {
    return completedAttempts < MaxAttempts;
}

}
