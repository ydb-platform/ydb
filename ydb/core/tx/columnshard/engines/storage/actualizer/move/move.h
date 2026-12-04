#pragma once

#include <ydb/core/tx/columnshard/engines/changes/actualization/construction/context.h>

namespace NKikimr::NOlap::NActualizer {

class TMoveDataActualizer {
public:
    static bool HasBlobInGroups(const std::vector<TUnifiedBlobId>& blobs, const THashSet<ui32>& groups);
    static std::vector<std::shared_ptr<TTTLColumnEngineChanges>> BuildTasks(
        TTieringProcessContext& tasks, const std::vector<TPortionInfo::TConstPtr>& batch, const TVersionedIndex& index);
};

}   // namespace NKikimr::NOlap::NActualizer
