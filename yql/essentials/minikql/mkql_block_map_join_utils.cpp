#include "mkql_block_map_join_utils.h"
#include "mkql_rh_hash_utils.h"

#include <util/generic/yexception.h>

namespace NKikimr::NMiniKQL {

ui64 EstimateBlockMapJoinIndexSize(ui64 rowsCount) {
    Y_ENSURE(rowsCount <= GetMaxSupportedBlockMapJoinRowCount(),
             "Block map join dictionary exceeds row limit " << GetMaxSupportedBlockMapJoinRowCount());
    return CalculateRHHashTableCapacity(rowsCount) * BlockMapJoinIndexEntrySize + rowsCount * sizeof(ui32);
}

} // namespace NKikimr::NMiniKQL
