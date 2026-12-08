#pragma once

#include <ydb/core/base/row_version.h>

#include <util/generic/string.h>

#include <iosfwd>
#include <memory>
#include <optional>
#include <vector>

namespace NKikimr::NDataShard {

    constexpr ui32 HnswSnapshotFormatVersion = 1;

    struct THnswJournalSnapshot {
        struct TChange {
            TString Key;
            TRowVersion Version;
            std::optional<TString> Vector;
        };

        std::shared_ptr<void> Reservation;
        std::vector<TChange> Changes;
        TRowVersion LowerReadVersion = TRowVersion::Min();

        void Save(std::ostream& output) const;
        static std::shared_ptr<THnswJournalSnapshot> Load(std::istream& input, ui64 maxBytes);
    };

} // namespace NKikimr::NDataShard
