#include "update.h"
#include <ydb/core/tx/schemeshard/olap/operations/alter/abstract/converter.h>
#include <ydb/core/tx/schemeshard/olap/common/common.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NSchemeShard::NOlap::NAlter {

TConclusionStatus TStandaloneSchemaUpdate::DoRestoreImpl(
    const TUpdateRestoreContext& context, const TColumnTableInfo::TPtr& alterData) {
    UpdateSchema = alterData->AlterBody->HasAlterSchema();
    UpdateTTL = alterData->AlterBody->HasAlterTtlSettings();
    TargetStandalone = std::make_shared<TStandaloneTable>(context.GetOriginalEntity().GetPathId(), alterData);
    if (UpdateSchema) {
        const auto& originalColumns = context.GetOriginalEntityAsVerified<TStandaloneTable>().GetTableSchemaVerified().GetColumns();
        const auto& targetColumns = TargetStandalone->GetTableSchemaVerified().GetColumns();
        auto& notNullSince = *alterData->Description.MutableNotNullSince();
        for (const auto& [id, original] : originalColumns.GetColumns()) {
            const auto* target = targetColumns.GetById(id);
            if (!target || !target->IsNotNull()) {
                notNullSince.erase(id);
            } else if (!original.IsNotNull()) {
                NewlyNotNullColumns.push_back(id);
            }
        }
    }

    return TConclusionStatus::Success();
}

NKikimr::TConclusionStatus TStandaloneSchemaUpdate::DoInitializeImpl(const TUpdateInitializationContext& context) {
    const auto& originalTable = context.GetOriginalEntityAsVerified<TStandaloneTable>();

    auto alter = TConverterModifyToAlter().Convert(*context.GetModification());
    if (alter.IsFail()) {
        return alter;
    }
    auto alterCS = alter.DetachResult();
    std::optional<TOlapSchemaUpdate> alterSchema;
    std::optional<TOlapTTLUpdate> alterTTL;
    std::optional<TOlapMultiColumnStatisticsUpdate> alterMultiColumnStatistics;
    if (alterCS.HasAlterSchema()) {
        TSimpleErrorCollector collector;
        TOlapSchemaUpdate schemaUpdate;
        const auto& modification = *context.GetModification();
        const bool allowConstraintChanges = modification.GetInternal() && modification.GetLockGuard().GetOwnerTxId();
        if (!schemaUpdate.Parse(alterCS.GetAlterSchema(), collector, allowConstraintChanges)) {
            return TConclusionStatus::Fail("update parse error: " + collector->GetErrorMessage() + ". in alter constructor STANDALONE_UPDATE");
        }
        alterSchema = std::move(schemaUpdate);
    }
    if (alterCS.HasAlterTtlSettings()) {
        alterTTL = alterCS.GetAlterTtlSettings();
    }
    if (alterCS.UpsertMultiColumnStatisticsSize() || alterCS.DropMultiColumnStatisticsSize()) {
        if (!AppData()->FeatureFlags.GetEnableColumnStatistics()) {
            return TConclusionStatus::Fail("Multi-column statistics support is disabled");
        }
        TOlapMultiColumnStatisticsUpdate statisticsUpdate;
        TSimpleErrorCollector statisticsCollector;
        if (!statisticsUpdate.Parse(alterCS, statisticsCollector)) {
            return TConclusionStatus::Fail("statistics update error: " + statisticsCollector->GetErrorMessage() + ". in alter constructor STANDALONE_UPDATE");
        }
        alterMultiColumnStatistics = std::move(statisticsUpdate);
    }
    if (!alterSchema && !alterTTL && !alterMultiColumnStatistics) {
        return TConclusionStatus::Fail("no data for update");
    }

    TOlapSchema originalSchema;
    originalSchema.ParseFromLocalDB(originalTable.GetTableInfoVerified().Description.GetSchema());

    TSimpleErrorCollector collector;
    TOlapSchema targetSchema = originalSchema;
    if (alterSchema) {
        if (!targetSchema.Update(*alterSchema, collector)) {
            return TConclusionStatus::Fail("schema update error: " + collector->GetErrorMessage() + ". in alter constructor STANDALONE_UPDATE");
        }
    }

    TOlapMultiColumnStatisticsDescription targetMultiColumnStatistics = originalTable.GetTableMultiColumnStatisticsVerified();
    if (alterMultiColumnStatistics) {
        if (!targetMultiColumnStatistics.ApplyUpdate(targetSchema, *alterMultiColumnStatistics, collector)) {
            return TConclusionStatus::Fail("statistics update error: " + collector->GetErrorMessage() + ". in alter constructor STANDALONE_UPDATE");
        }
    }

    const TString& parentPathStr = context.GetModification()->GetWorkingDir();
    if (parentPathStr) { // Not empty only if called from Propose, not from ProgressState
        NSchemeShard::TPath parentPath = NSchemeShard::TPath::Resolve(parentPathStr, context.GetSSOperationContext()->SS);
        auto domainInfo = parentPath.DomainInfo();
        const TSchemeLimits& limits = domainInfo->GetSchemeLimits();
        if (targetSchema.GetColumns().GetColumns().size() > limits.MaxColumnTableColumns) {
            TString errStr = TStringBuilder()
                << "Too many columns"
                << ": new: " << targetSchema.GetColumns().GetColumns().size()
                << ". Limit: " << limits.MaxColumnTableColumns;
            return TConclusionStatus::Fail(errStr);
        }
    }

    if (auto schemaCheck = CheckTargetSchema(targetSchema); schemaCheck.IsFail()) {
        return schemaCheck;
    }
    auto description = originalTable.GetTableInfoVerified().Description;
    targetSchema.Serialize(*description.MutableSchema());
    targetMultiColumnStatistics.Serialize(description);
    if (alterSchema && !alterSchema->GetColumns().GetDropColumns().empty()) {
        const auto& droppedColumns = alterSchema->GetColumns().GetDropColumns();
        EraseIf(*description.MutableMultiColumnStatistics(), [&](const auto& stat) {
            return AnyOf(stat.GetColumnNames(), [&](const auto& name) { return droppedColumns.contains(name); });
        });
    }
    auto ttl = originalTable.GetTableTTLOptional() ? *originalTable.GetTableTTLOptional() : TOlapTTL();
    if (alterTTL) {
        auto patch = ttl.Update(*alterTTL);
        if (patch.IsFail()) {
            return patch;
        }
        *description.MutableTtlSettings() = ttl.SerializeToProto();
    }
    if (!targetSchema.ValidateTtlSettings(ttl.GetData(), *context.GetSSOperationContext(), collector)) {
        return TConclusionStatus::Fail("ttl update error: " + collector->GetErrorMessage() + ". in alter constructor STANDALONE_UPDATE");
    }
    auto saSharding = originalTable.GetTableInfoVerified().GetStandaloneShardingVerified();

    auto targetInfo = std::make_shared<TColumnTableInfo>(originalTable.GetTableInfoVerified().AlterVersion + 1, std::move(description), std::move(saSharding), alterCS);
    return DoRestoreImpl(context, targetInfo);
}

TConclusionStatus TStandaloneSchemaUpdate::DoFinishImpl(const TUpdateFinishContext& context) {
    for (const ui32 id : NewlyNotNullColumns) {
        const auto& snapshot = context.GetSnapshotVerified();
        auto& since = (*GetTargetTableInfo()->Description.MutableNotNullSince())[id];
        since.SetStep(snapshot.GetPlanStep());
        since.SetTxId(snapshot.GetTxId());
    }

    return TConclusionStatus::Success();
}

}
