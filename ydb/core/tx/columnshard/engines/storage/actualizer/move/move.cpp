#include "move.h"

#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/changes/actualization/construction/context.h>
#include <ydb/core/tx/columnshard/engines/column_engine.h>
#include <ydb/core/tx/columnshard/engines/portions/data_accessor.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/versioned_index.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NOlap::NActualizer {

namespace {

TTieringProcessContext::EAddPortionResult AddPortionToMove(
    TTieringProcessContext& tasks, const TPortionInfo::TConstPtr& portion, const TVersionedIndex& index) {
    const auto schema = portion->GetSchema(index);
    auto tier = portion->GetTierNameDef(IStoragesManager::DefaultStorageId);
    TPortionEvictionFeatures features(portion->GetSchemaVersionVerified(), schema, schema, tier);
    features.SetTargetTierName(std::move(tier));
    features.SetForcedMove();
    return tasks.AddPortion(portion, std::move(features), TDuration::Zero());
}

}   // anonymous namespace

std::vector<std::shared_ptr<TTTLColumnEngineChanges>> TMoveDataActualizer::BuildTasks(
    TTieringProcessContext& tasks, const std::vector<TPortionInfo::TConstPtr>& batch, const TVersionedIndex& index) {
    for (const auto& portion : batch) {
        if (AddPortionToMove(tasks, portion, index) == TTieringProcessContext::EAddPortionResult::TASK_LIMIT_EXCEEDED) {
            break;
        }
    }
    std::vector<std::shared_ptr<TTTLColumnEngineChanges>> changes;
    for (const auto& [_, group] : tasks.GetTasks()) {
        for (const auto& task : group) {
            changes.push_back(task.GetTask());
        }
    }
    return changes;
}

bool TMoveDataActualizer::HasBlobInGroups(const std::vector<TUnifiedBlobId>& blobIds, const THashSet<ui32>& groups) {
    return AnyOf(blobIds, [&groups](const TUnifiedBlobId& blobId) {
        return groups.contains(blobId.GetDsGroup());
    });
}

}   // namespace NKikimr::NOlap::NActualizer
