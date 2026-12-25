#pragma once

#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/util/backoff.h>

#include <util/datetime/base.h>

#include <optional>

namespace NKikimr::NReplication {

struct TBackoffSettings {
    TDuration InitialDelay;
    TDuration MaxDelay;

    bool operator==(const TBackoffSettings&) const = default;
};

struct TBackoffControls {
    TControlWrapper InitialDelayMs;
    TControlWrapper MaxDelayMs;

    template <typename TIcbBackoff>
    void Register(TIcbBackoff& icbBackoff) {
        TControlBoard::RegisterSharedControl(InitialDelayMs, icbBackoff.InitialDelayMs);
        TControlBoard::RegisterSharedControl(MaxDelayMs, icbBackoff.MaxDelayMs);
    }

    TBackoffSettings GetSettings() const;
};

class TAdjustableBackoff {
public:
    TDuration Next(const TBackoffSettings& settings);
    size_t GetIteration() const;

private:
    TBackoffSettings Settings;
    std::optional<TBackoff> Backoff;
};

}
