#include "update.h"
#include <set>
#include <ydb/core/tx/schemeshard/olap/operations/alter/abstract/converter.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>

namespace NKikimr::NSchemeShard::NOlap::NAlter {

void TInStoreShardsUpdate::InitializeShardIds() {
    YDB_LOG_VERIFY(Alter.HasModification());

    for (auto&& i : Alter.GetModification().GetNewShardIds()) {
        YDB_LOG_VERIFY(ShardIds.emplace(i).second);
        YDB_LOG_VERIFY(NewShardIds.emplace(i).second);
    }

    for (auto&& i : Alter.GetModification().GetDeleteShardIds()) {
        YDB_LOG_VERIFY(ShardIds.emplace(i).second);
        YDB_LOG_VERIFY(DeleteShardIds.emplace(i).second);
    }

    for (auto&& i : Sharding->GetModifiedShardIds(Alter.GetModification())) {
        ShardIds.emplace(i);
        YDB_LOG_VERIFY(ModifiedShardIds.emplace(i).second);
    }
}

TConclusionStatus TInStoreShardsUpdate::DoRestoreImpl(
    const TUpdateRestoreContext& context, const TColumnTableInfo::TPtr& alterData) {
    TEntityInitializationContext eContext(context.GetSSOperationContext());
    TargetInStoreTable = std::make_shared<TInStoreTable>(context.GetOriginalEntity().GetPathId(), alterData, eContext);
    Alter = alterData->AlterBody->GetAlterShards();
    Sharding = alterData->GetShardingVerified(TargetInStoreTable->GetTableSchemaVerified());
    InitializeShardIds();
    return TConclusionStatus::Success();
}

TConclusionStatus TInStoreShardsUpdate::DoInitializeImpl(const TUpdateInitializationContext& context) {
    const auto& original = context.GetOriginalEntityAsVerified<TInStoreTable>();
    if (!context.GetModification()->GetAlterColumnTable().HasAlterShards()) {
        return TConclusionStatus::Fail("no data about shards altering");
    }

    Alter = context.GetModification()->GetAlterColumnTable().GetAlterShards();
    YDB_LOG_VERIFY(Alter.HasModification());
    auto tableInfo = original.GetTableInfoPtrVerified();

    auto description = tableInfo->Description;

    Sharding = tableInfo->GetShardingVerified(original.GetTableSchemaVerified());
    auto modification = Sharding->ApplyModification(Alter.GetModification());
    if (modification.IsFail()) {
        return modification;
    }
    {
        std::set<ui64> covered;
        for (auto&& i : Sharding->GetModifiedShardIds(Alter.GetModification())) {
            covered.emplace(i);
        }
        for (auto&& i : Alter.GetModification().GetNewShardIds()) {
            covered.emplace(i);
        }
        for (auto&& i : Alter.GetModification().GetOpenWriteIds()) {
            if (!covered.contains(i)) {
                return TConclusionStatus::Fail(TStringBuilder()
                    << "open write flag for shard " << i
                    << " requires the shard to be reassigned in the same modification (consistency intervals or modulo shards)");
            }
        }
    }
    *description.MutableSharding() = Sharding->SerializeToProto();
    InitializeShardIds();

    auto targetInfo = std::make_shared<TColumnTableInfo>(tableInfo->AlterVersion + 1, std::move(description),
        TMaybe<NKikimrSchemeOp::TColumnStoreSharding>(), context.GetModification()->GetAlterColumnTable());

    TEntityInitializationContext eContext(context.GetSSOperationContext());
    TargetInStoreTable = std::make_shared<TInStoreTable>(original.GetPathId(), targetInfo, eContext);

    return TConclusionStatus::Success();
}

void TInStoreShardsUpdate::FillToShardTx(NKikimrTxColumnShard::TCreateTable& info) const {
    info.SetPathId(TargetInStoreTable->GetPathId().LocalPathId);
    auto& alterBody = TargetInStoreTable->GetTableInfoVerified();

    YDB_LOG_VERIFY(alterBody.Description.HasSchemaPresetId());
    const ui32 presetId = alterBody.Description.GetSchemaPresetId();
    Y_ABORT_UNLESS(!!TargetInStoreTable->GetStoreInfo(), "Unexpected schema preset without olap store");
    Y_ABORT_UNLESS(TargetInStoreTable->GetStoreInfo()->SchemaPresets.contains(presetId), "Failed to find schema preset %" PRIu32 " in an olap store", presetId);
    auto& preset = TargetInStoreTable->GetStoreInfo()->SchemaPresets.at(presetId);
    size_t presetIndex = preset.GetProtoIndex();
    *info.MutableSchemaPreset() = TargetInStoreTable->GetStoreInfo()->GetDescription().GetSchemaPresets(presetIndex);

    if (alterBody.Description.HasSchemaPresetVersionAdj()) {
        info.SetSchemaPresetVersionAdj(alterBody.Description.GetSchemaPresetVersionAdj());
    }
    if (alterBody.Description.HasTtlSettings()) {
        *info.MutableTtlSettings() = alterBody.Description.GetTtlSettings();
    }
}

NKikimr::TConclusionStatus TInStoreShardsUpdate::DoFinishImpl(const TUpdateFinishContext& context) {
    auto conclusion = TBase::DoFinishImpl(context);
    if (conclusion.IsFail()) {
        return conclusion;
    }
    auto alter = context.GetSSOperationContext()->SS->ColumnTables.GetVerifiedPtr(TargetInStoreTable->GetPathId())->AlterData;
    for (auto&& i : Alter.GetModification().GetOpenWriteIds()) {
        YDB_LOG_VERIFY(!!alter);
        Sharding->SetShardingOpenSnapshotVerified(i, context.GetSnapshotVerified());
    }
    YDB_LOG_VERIFY(!!alter->AlterBody);
    *alter->Description.MutableSharding() = Sharding->SerializeToProto();
    return TConclusionStatus::Success();
}

}
