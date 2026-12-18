#pragma once

#include <ydb/core/tx/columnshard/common/blob.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#include <vector>

namespace NKikimr::NColumnShard {

inline bool HasBlobInGroups(const std::vector<NOlap::TUnifiedBlobId>& blobIds, const THashSet<ui32>& groups) {
    return AnyOf(blobIds, [&groups](const NOlap::TUnifiedBlobId& blobId) {
        return groups.contains(blobId.GetDsGroup());
    });
}

}   // namespace NKikimr::NColumnShard
