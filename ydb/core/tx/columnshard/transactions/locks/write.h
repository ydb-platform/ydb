#pragma once
#include "abstract.h"

#include <ydb/core/tx/columnshard/common/path_id.h>

namespace NKikimr::NOlap::NTxInteractions {

class TEvWriteWriter: public ITxEventWriter {
private:
    YDB_READONLY_DEF(TInternalPathId, PathId);
    YDB_READONLY_DEF(std::shared_ptr<arrow::RecordBatch>, RecordBatch);

    TTxConflicts GetConflicts(ui64 selfLockId, const TInteractionsContext& context) const override {
        THashSet<ui64> lockIdsToBreakOnCommit = context.GetAffectedLockIds(PathId, RecordBatch);
        lockIdsToBreakOnCommit.erase(selfLockId);
        TTxConflicts result;
        for (const auto& lockIdToBreak : lockIdsToBreakOnCommit) {
            // when selfLockId commits, lockIdToBreak will get broken
            result.Add(selfLockId, lockIdToBreak);
        }
        return result;
    }

    virtual std::shared_ptr<ITxEvent> DoBuildEvent() override {
        return nullptr;
    }

public:
    TEvWriteWriter(
        const TInternalPathId pathId, const std::shared_ptr<arrow::RecordBatch>& batch, const std::shared_ptr<arrow::Schema>& pkSchema)
        : PathId(pathId)
        , RecordBatch(NArrow::TColumnOperator().Extract(batch, pkSchema->field_names()))
    {
        YDB_LOG_VERIFY(PathId);
        YDB_LOG_VERIFY(RecordBatch);
    }
};

}   // namespace NKikimr::NOlap::NTxInteractions
