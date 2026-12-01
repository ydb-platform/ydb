#pragma once

#include <util/system/types.h>

namespace NKikimr::NBridge {

    // The public Bridge API and storage controller use distinct protobuf enums.
    template <class TStatus>
    constexpr TStatus SynchronizationStatus(ui64 required, ui64 synced, ui64 syncing, ui64 unknown) {
        if (!required) {
            return TStatus::NOT_REQUIRED;
        }
        if (synced == required) {
            return TStatus::SYNCED;
        }
        if (syncing) {
            return TStatus::SYNCING;
        }
        return unknown ? TStatus::UNKNOWN : TStatus::PENDING;
    }

} // namespace NKikimr::NBridge
