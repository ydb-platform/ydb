#pragma once

#include "blobstorage_tablet_types.h"

#include <util/string/builder.h>

#include <optional>

namespace NKikimr {

template<class TGroupSet>
std::optional<TString> ValidateMoveDataGroups(const TTabletStorageInfo& info, ui32 generation, const TGroupSet& groups) {
    for (const auto& channel : info.Channels) {
        const auto* latest = channel.LatestEntry();
        if (!latest) {
            continue;
        }
        if (groups.contains(latest->GroupID)) {
            return TStringBuilder() << "Group " << latest->GroupID
                << " is in latest history entry in channel " << channel.Channel
                << " for tablet " << info.TabletID;
        }
        if (latest->FromGeneration > generation) {
            const ui32 currentGroup = channel.GroupForGeneration(generation);
            if (currentGroup != Max<ui32>() && groups.contains(currentGroup)) {
                return TStringBuilder() << "Group " << currentGroup
                    << " is in use at generation " << generation << " in channel " << channel.Channel
                    << " for tablet " << info.TabletID;
            }
        }
    }
    return std::nullopt;
}

} // namespace NKikimr
