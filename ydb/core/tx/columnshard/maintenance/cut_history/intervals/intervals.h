#pragma once

#include <ydb/core/base/logoblob.h>

#include <compare>
#include <map>
#include <optional>
#include <utility>

namespace NKikimr {
class TTabletStorageInfo;
}

namespace NKikimr::NColumnShard::NFindEmptyHistoryIntervals {

struct THistoryIntervalKey {
    ui32 Channel = 0;
    ui32 From = 0;

    auto operator<=>(const THistoryIntervalKey&) const = default;
};

struct THistoryInterval {
    ui32 To = 0;
    ui32 Group = 0;
};

class THistoryIntervals {
public:
    using TIntervals = std::map<THistoryIntervalKey, THistoryInterval>;

private:
    ui64 TabletId;
    TIntervals Intervals;

    TIntervals::const_iterator Find(const TLogoBlobID& blobId) const;

public:
    // Intervals for each channel are disjoint half-open generation ranges from tablet history.
    THistoryIntervals(ui64 tabletId, TIntervals intervals);

    static TIntervals Collect(const TTabletStorageInfo& storageInfo, ui32 firstChannel, ui32 maxEndGeneration);

    bool Contains(const TLogoBlobID& id) const {
        return Find(id) != Intervals.end();
    }

    template <class TVisitor>
    void Exclude(const TLogoBlobID& blobId, std::optional<ui32> actualGroup, TVisitor&& onGroupMismatch) {
        auto it = Find(blobId);
        if (it == Intervals.end()) {
            return;
        }
        const bool mismatch = actualGroup && *actualGroup != it->second.Group;
        Intervals.erase(it);
        if (mismatch) {
            onGroupMismatch();
        }
    }

    void Exclude(const TLogoBlobID& blobId, std::optional<ui32> actualGroup = {}) {
        Exclude(blobId, actualGroup, [] {
        });
    }

    const TIntervals& GetIntervals() const {
        return Intervals;
    }

    TIntervals ExtractIntervals() {
        return std::move(Intervals);
    }

    bool Empty() const {
        return Intervals.empty();
    }
};

}   // namespace NKikimr::NColumnShard::NFindEmptyHistoryIntervals
