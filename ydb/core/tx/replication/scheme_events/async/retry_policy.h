#pragma once

#include <util/datetime/base.h>

namespace NKikimr::NReplication::NSchemeEvents {

struct TRetryPolicy {
    TDuration InitialDelay = TDuration::MilliSeconds(100);
    TDuration MaxDelay = TDuration::Seconds(30);
    double BackoffMultiplier = 2.0;
    ui32 MaxAttempts = 5;
    TDuration TotalTimeout = TDuration::Seconds(30);
    bool UseJitter = true;

    TDuration ComputeDelay(ui32 completedAttempts) const;
    bool HasNextAttempt(ui32 completedAttempts) const;
};

}
