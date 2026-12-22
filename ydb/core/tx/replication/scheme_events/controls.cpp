#include "controls.h"

#include <util/generic/utility.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

ui64 GetValue(const TControlWrapper& control) {
    return static_cast<ui64>(static_cast<i64>(control));
}

TDuration GetMilliseconds(const TControlWrapper& control) {
    return TDuration::MilliSeconds(GetValue(control));
}

}

TSchemeEventControls::TSchemeEventControls()
    : Enabled(1, 0, 1)
    , ReadBatchSize(1000, 1, 10000)
    , HandlerTimeoutMs(10000, 1, 600000)
    , HandlerAttempts(3, 1, 100)
    , PublishTimeoutMs(30000, 1, 600000)
    , RetryInitialDelayMs(100, 1, 60000)
    , RetryMaxDelayMs(30000, 1, 600000)
{
}

void TSchemeEventControls::Register(TIntrusivePtr<TControlBoard>& icb) {
    auto& controls = icb->ReplicationControls.SchemeEvents;
    TControlBoard::RegisterSharedControl(Enabled, controls.Enabled);
    TControlBoard::RegisterSharedControl(ReadBatchSize, controls.ReadBatchSize);
    TControlBoard::RegisterSharedControl(HandlerTimeoutMs, controls.HandlerTimeoutMs);
    TControlBoard::RegisterSharedControl(HandlerAttempts, controls.HandlerAttempts);
    TControlBoard::RegisterSharedControl(PublishTimeoutMs, controls.PublishTimeoutMs);
    TControlBoard::RegisterSharedControl(RetryInitialDelayMs, controls.RetryInitialDelayMs);
    TControlBoard::RegisterSharedControl(RetryMaxDelayMs, controls.RetryMaxDelayMs);
}

TSchemeEventSettings TSchemeEventControls::GetSettings() const {
    const auto retryInitialDelay = GetMilliseconds(RetryInitialDelayMs);
    return {
        .Enabled = GetValue(Enabled) != 0,
        .ReadBatchSize = GetValue(ReadBatchSize),
        .HandlerTimeout = GetMilliseconds(HandlerTimeoutMs),
        .HandlerAttempts = GetValue(HandlerAttempts),
        .PublishTimeout = GetMilliseconds(PublishTimeoutMs),
        .RetryInitialDelay = retryInitialDelay,
        .RetryMaxDelay = Max(retryInitialDelay, GetMilliseconds(RetryMaxDelayMs)),
    };
}

}
