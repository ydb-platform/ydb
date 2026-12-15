#pragma once

#include <util/system/types.h>

namespace NKikimr::NMiniKQL {

constexpr ui64 BlockMapJoinIndexEntrySize = 16;
constexpr ui8 BlockMapJoinOffsetBits = 31;

constexpr ui64 GetMaxSupportedBlockMapJoinRowCount() {
    return ui64{1} << BlockMapJoinOffsetBits;
}

ui64 EstimateBlockMapJoinIndexSize(ui64 rowsCount);

} // namespace NKikimr::NMiniKQL
