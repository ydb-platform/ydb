#include "intervals.h"

#include <ydb/core/base/blobstorage_tablet_types.h>

#include <ydb/library/actors/core/log.h>

#include <utility>

namespace NKikimr::NColumnShard::NFindEmptyHistoryIntervals {

THistoryIntervals::THistoryIntervals(ui64 tabletId, TIntervals intervals)
    : TabletId(tabletId)
    , Intervals(std::move(intervals))
{
}

THistoryIntervals::TIntervals::const_iterator THistoryIntervals::Find(const TLogoBlobID& blobId) const {
    if (blobId.TabletID() != TabletId) {
        return Intervals.end();
    }
    auto it = Intervals.upper_bound({ blobId.Channel(), blobId.Generation() });
    if (it == Intervals.begin()) {
        return Intervals.end();
    }
    --it;
    const auto& [key, interval] = *it;
    if (key.Channel != blobId.Channel() || blobId.Generation() >= interval.To) {
        return Intervals.end();
    }
    return it;
}

THistoryIntervals::TIntervals THistoryIntervals::Collect(const TTabletStorageInfo& storageInfo, ui32 firstChannel, ui32 maxEndGeneration) {
    TIntervals result;
    for (ui32 channel = firstChannel; channel < storageInfo.Channels.size(); ++channel) {
        const auto& history = storageInfo.Channels[channel].History;
        for (size_t i = 0; i + 1 < history.size(); ++i) {
            YDB_LOG_VERIFY(history[i].FromGeneration < history[i + 1].FromGeneration,
                {"channel", channel});
            const ui32 to = history[i + 1].FromGeneration;
            if (to > maxEndGeneration) {
                break;
            }
            result.emplace(THistoryIntervalKey{ channel, history[i].FromGeneration }, THistoryInterval{ to, history[i].GroupID });
        }
    }
    return result;
}

}   // namespace NKikimr::NColumnShard::NFindEmptyHistoryIntervals
