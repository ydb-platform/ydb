#pragma once

#include "blobstorage_tablet_types.h"

#include <util/string/builder.h>

#include <optional>

namespace NKikimr {

template<class TGroupSet>
std::optional<TString> ValidateMoveDataGroups(const TTabletStorageInfo& info, ui32 generation, const TGroupSet& groups) {
    for (const auto& channel : info.Channels) {
        for (auto it = channel.History.rbegin(); it != channel.History.rend(); ++it) {
            if (groups.contains(it->GroupID)) {
                TStringBuilder error;
                error << "Group " << it->GroupID;
                if (it == channel.History.rbegin()) {
                    error << " is in latest history entry";
                } else if (it->FromGeneration > generation) {
                    error << " is assigned from generation " << it->FromGeneration;
                } else {
                    error << " is in use at generation " << generation;
                }
                return error << " in channel " << channel.Channel << " for tablet " << info.TabletID;
            }
            // Earlier assignments are retired once we reach the effective entry.
            if (it->FromGeneration <= generation) {
                break;
            }
        }
    }
    return std::nullopt;
}

} // namespace NKikimr
