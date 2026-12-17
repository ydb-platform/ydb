#pragma once

#include <util/datetime/base.h>

namespace NKikimr::NSchemeObjectEvents {

struct TRetryPolicy {
    TDuration InitialDelay = TDuration::MilliSeconds(50);
    TDuration MaxDelay = TDuration::Seconds(5);
    double BackoffMultiplier = 2.0;
    ui32 MaxAttempts = 5;
    TDuration TotalTimeout = TDuration::Seconds(30);

    TDuration ComputeDelay(ui32 completedAttempts) const;
    bool HasNextAttempt(ui32 completedAttempts) const;
};

}
