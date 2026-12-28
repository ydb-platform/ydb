#include "adjustable_backoff.h"

#include <util/generic/utility.h>

namespace NKikimr::NReplication {

TBackoffSettings TBackoffControls::GetSettings() const {
    return {
        .InitialDelay = TDuration::MilliSeconds(static_cast<ui64>(InitialDelayMs)),
        .MaxDelay = TDuration::MilliSeconds(static_cast<ui64>(MaxDelayMs)),
    };
}

TDuration TAdjustableBackoff::Next(const TBackoffSettings& settings) {
    if (!Backoff || Settings != settings) {
        const auto failures = GetIteration();
        Settings = settings;
        Backoff.emplace(Min(settings.InitialDelay, settings.MaxDelay), settings.MaxDelay);
        while (Backoff->GetIteration() < failures) {
            Backoff->Next();
        }
    }

    return Backoff->Next();
}

size_t TAdjustableBackoff::GetIteration() const {
    return Backoff ? Backoff->GetIteration() : 0;
}

}
