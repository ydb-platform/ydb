#pragma once

#include <ydb/core/tx/columnshard/engines/changes/actualization/construction/context.h>

namespace NKikimr::NOlap::NActualizer {

class TMoveDataActualizer {
public:
    struct TResult {
        std::vector<std::shared_ptr<TTTLColumnEngineChanges>> Tasks;
        std::vector<ui64> LockedPortionIds;
    };

    static TResult BuildTasks(TTieringProcessContext& tasks, const std::vector<TPortionInfo::TConstPtr>& batch, const TVersionedIndex& index);
};

}   // namespace NKikimr::NOlap::NActualizer
