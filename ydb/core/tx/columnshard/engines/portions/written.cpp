#include "constructor_portion.h"
#include "data_accessor.h"
#include "written.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/db_wrapper.h>

namespace NKikimr::NOlap {

void TWrittenPortionInfo::DoSaveMetaToDatabase(const std::vector<TUnifiedBlobId>& blobIds, NIceDb::TNiceDb& db) const {
    auto metaProto = GetMeta().SerializeToProto(blobIds, NPortion::EProduced::INSERTED);
    using IndexPortions = NColumnShard::Schema::IndexPortions;
<<<<<<< HEAD
    const auto removeSnapshot = GetRemoveSnapshotOptional();
    const auto commitSnapshot = GetCommitSnapshotOptional();
    AFL_VERIFY(InsertWriteId);
=======
    const auto state = GetState();
    const auto commit = state == EState::Uncommitted ? TSnapshot::Zero() : CommitSnapshot;
    const auto removed = HasRemoval(state) ? RemoveSnapshot : TSnapshot::Zero();
>>>>>>> 22579dce73b (CS: Fix portion visibility during rewrites and write aborts (#64180))
    db.Table<IndexPortions>()
        .Key(GetPathId().GetRawValue(), GetPortionId())
        .Update(NIceDb::TUpdate<IndexPortions::SchemaVersion>(GetSchemaVersionVerified()),
            NIceDb::TUpdate<IndexPortions::ShardingVersion>(GetShardingVersionDef(0)),
            NIceDb::TUpdate<IndexPortions::CommitPlanStep>(commit.GetPlanStep()), NIceDb::TUpdate<IndexPortions::CommitTxId>(commit.GetTxId()),
            NIceDb::TUpdate<IndexPortions::InsertWriteId>((ui64)InsertWriteId), NIceDb::TUpdate<IndexPortions::XPlanStep>(removed.GetPlanStep()),
            NIceDb::TUpdate<IndexPortions::XTxId>(removed.GetTxId()), NIceDb::TUpdate<IndexPortions::MinSnapshotPlanStep>(1),
            NIceDb::TUpdate<IndexPortions::MinSnapshotTxId>(1), NIceDb::TUpdate<IndexPortions::Metadata>(metaProto.SerializeAsString()));
}

std::unique_ptr<TPortionInfoConstructor> TWrittenPortionInfo::BuildConstructor(const bool withMetadata) const {
    return std::make_unique<TWrittenPortionInfoConstructor>(*this, withMetadata);
}

void TWrittenPortionInfo::FillDefaultColumn(NAssembling::TColumnAssemblingInfo& column, const std::optional<TSnapshot>& defaultSnapshot) const {
    TSnapshot defaultSnapshotLocal = TSnapshot::Max();
    if (HasCommitSnapshot()) {
        defaultSnapshotLocal = CommitSnapshot;
    } else if (defaultSnapshot) {
        defaultSnapshotLocal = *defaultSnapshot;
    }

    if (column.GetColumnId() == (ui32)IIndexInfo::ESpecialColumn::PLAN_STEP) {
        column.AddBlobInfo(0, GetRecordsCount(), TPortionDataAccessor::TAssembleBlobInfo(GetRecordsCount(),
                                                     std::make_shared<arrow::UInt64Scalar>(defaultSnapshotLocal.GetPlanStep())));
    }
    if (column.GetColumnId() == (ui32)IIndexInfo::ESpecialColumn::TX_ID) {
        column.AddBlobInfo(0, GetRecordsCount(),
            TPortionDataAccessor::TAssembleBlobInfo(GetRecordsCount(), std::make_shared<arrow::UInt64Scalar>(defaultSnapshotLocal.GetTxId())));
    }
    if (column.GetColumnId() == (ui32)IIndexInfo::ESpecialColumn::WRITE_ID) {
        column.AddBlobInfo(0, GetRecordsCount(),
            TPortionDataAccessor::TAssembleBlobInfo(GetRecordsCount(), std::make_shared<arrow::UInt64Scalar>((ui64)GetInsertWriteId())));
    }
    if (column.GetColumnId() == (ui32)IIndexInfo::ESpecialColumn::DELETE_FLAG) {
        AFL_VERIFY(GetRecordsCount() == GetMeta().GetDeletionsCount() || GetMeta().GetDeletionsCount() == 0)("deletes", GetMeta().GetDeletionsCount())(
                                                                         "count", GetRecordsCount());
        column.AddBlobInfo(0, GetRecordsCount(), TPortionDataAccessor::TAssembleBlobInfo(GetRecordsCount(),
                                                     std::make_shared<arrow::BooleanScalar>((bool)GetMeta().GetDeletionsCount())));
    }
}

void TWrittenPortionInfo::CommitToDatabase(IDbWrapper& wrapper) {
<<<<<<< HEAD
    AFL_VERIFY(HasCommitSnapshot());
    wrapper.CommitPortion(*this, CommitSnapshot.Get());
=======
    wrapper.CommitPortion(*this, GetCommitSnapshotVerified());
>>>>>>> 22579dce73b (CS: Fix portion visibility during rewrites and write aborts (#64180))
}

}   // namespace NKikimr::NOlap
