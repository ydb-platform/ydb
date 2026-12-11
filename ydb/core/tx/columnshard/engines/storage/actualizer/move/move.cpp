#include "move.h"

#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/changes/actualization/construction/context.h>
#include <ydb/core/tx/columnshard/engines/column_engine.h>
#include <ydb/core/tx/columnshard/engines/portions/data_accessor.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/versioned_index.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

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

TMoveDataActualizer::TResult TMoveDataActualizer::BuildTasks(
    TTieringProcessContext& tasks, const std::vector<TPortionInfo::TConstPtr>& batch, const TVersionedIndex& index) {
    TResult result;
    for (const auto& portion : batch) {
        const auto status = AddPortionToMove(tasks, portion, index);
        if (status == TTieringProcessContext::EAddPortionResult::PORTION_LOCKED) {
            result.LockedPortionIds.push_back(portion->GetPortionId());
        } else if (status == TTieringProcessContext::EAddPortionResult::TASK_LIMIT_EXCEEDED) {
            break;
        }
    }
    for (const auto& [_, group] : tasks.GetTasks()) {
        for (const auto& task : group) {
            result.Tasks.push_back(task.GetTask());
        }
    }
    return result;
}

}   // namespace NKikimr::NOlap::NActualizer
