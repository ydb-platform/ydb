#pragma once

#include "blobstorage_tablet_types.h"

#include <util/string/builder.h>

#include <optional>

namespace NKikimr {

template<class TGroupSet>
std::optional<TString> ValidateMoveDataGroups(const TTabletStorageInfo& info, const TGroupSet& moveDataGroups) {
    ui32 channelId = 0;
    for (const auto& channel : info.Channels) {
        if (moveDataGroups.contains(channel.LatestEntry()->GroupID)) {
            return TStringBuilder() << "Group " << channel.LatestEntry()->GroupID
                << " is in latest history entry in channel " << channelId
                << " for tablet " << info.TabletID;
        }
        ++channelId;
    }
    return std::nullopt;
}

} // namespace NKikimr
