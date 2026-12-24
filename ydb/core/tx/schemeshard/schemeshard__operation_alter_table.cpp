#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include "index/index_utils.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/base/hive.h>
#include <ydb/core/base/subdomain.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

bool IsVirtualGeneratedColumn(const NKikimrSchemeOp::TColumnDescription& column) {
    if (!column.HasDefaultFromExpression()) {
        return false;
    }
    const auto& expression = column.GetDefaultFromExpression();
    return !expression.GetStored() && !expression.GetWritable();
}

using namespace NKikimr;
using namespace NSchemeShard;

bool CheckFreezeStateAlreadySet(const TTableInfo::TPtr table, const NKikimrSchemeOp::TTableDescription& alter) {
    if (!alter.HasPartitionConfig())
        return false;
    if (alter.GetPartitionConfig().HasFreezeState()) {
        if (table->PartitionConfig().HasFreezeState()) {
            auto tableFreezeState = table->PartitionConfig().GetFreezeState();
            if (tableFreezeState == alter.GetPartitionConfig().GetFreezeState()) {
                return true;
            }
        } else {
            if (alter.GetPartitionConfig().GetFreezeState() == NKikimrSchemeOp::EFreezeState::Unfreeze) {
                return true;
            }
        }
    }

    return false;
}

// An alter that only changes the replication config of a table does not touch its layout.
bool IsReplicationConfigOnlyAlter(const NKikimrSchemeOp::TTableDescription& alter) {
    auto rest = alter;
    rest.ClearPathId();
    rest.ClearReplicationConfig();
    return rest.ByteSizeLong() == 0;
}

template <typename TMessage>
bool CheckAllowedFields(const TMessage& message, THashSet<TString>&& allowedFields) {
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    message.GetReflection()->ListFields(message, &fields);
    for (const auto* field : fields) {
        if (!allowedFields.contains(field->name())) {
            return false;
        }
    }
    return true;
}

TString CheckCdcActivation(const TTxTransaction& tx, const TPath& tablePath, TOperationContext& context) {
    const auto& alter = tx.GetAlterTable();
    if (alter.ActivateCdcStreamsSize() == 0) {
        return {};
    }

    if (!AppData()->FeatureFlags.GetEnableCdcHandoff()) {
        return "CDC handoff is disabled on the destination SchemeShard (EnableCdcHandoff)";
    }

    using TConfig = NKikimrSchemeOp::TTableReplicationConfig;
    if (!tx.GetInternal() || !tx.HasExpectedReplicationOwnerPathId()
        || !CheckAllowedFields(alter, {"Name", "PathId", "ActivateCdcStreams"})
        || !tablePath.IsCommonSensePath())
    {
        return "CDC activation requires an internal owner-checked request with only the table path and stream IDs";
    }

    const auto& config = context.SS->Tables.at(tablePath.Base()->PathId)->ReplicationConfig();
    const auto expectedOwner = TPathId::FromProto(tx.GetExpectedReplicationOwnerPathId());
    if (!expectedOwner.OwnerId || !expectedOwner.LocalPathId
        || !config.HasOwnerPathId() || TPathId::FromProto(config.GetOwnerPathId()) != expectedOwner
        || config.GetMode() != TConfig::REPLICATION_MODE_READ_ONLY
        || config.GetConsistencyLevel() != TConfig::CONSISTENCY_LEVEL_ROW
        || EqualToOneOf(config.GetImportState(), TConfig::WAITING_IMPORT, TConfig::IMPORTING))
    {
        return "CDC activation requires the exact owner of a read-only ROW replica";
    }

    THashSet<TPathId> selected;
    for (const auto& id : alter.GetActivateCdcStreams()) {
        const auto streamId = TPathId::FromProto(id);
        const auto streamPath = TPath::Init(streamId, context.SS);
        const auto checks = streamPath.Check();
        checks.NotEmpty().IsResolved().IsAtLocalSchemeShard().NotDeleted().IsCdcStream().NotUnderOperation();
        if (!checks || streamPath.Base()->ParentPathId != tablePath.Base()->PathId
            || !selected.insert(streamId).second)
        {
            return "CDC activation targets must be distinct live streams of the replica table";
        }

        const auto stream = context.SS->CdcStreams.at(streamId);
        if (stream->AlterData || stream->State != NKikimrSchemeOp::ECdcStreamStateDisabled
            || stream->ResolvedTimestamps || stream->VirtualTimestamps || stream->SchemaChanges
            || !EqualToOneOf(stream->Format, NKikimrSchemeOp::ECdcStreamFormatJson,
                NKikimrSchemeOp::ECdcStreamFormatDynamoDBStreamsJson,
                NKikimrSchemeOp::ECdcStreamFormatDebeziumJson))
        {
            return "CDC activation supports Disabled JSON streams without timestamps or schema changes";
        }

        const auto topicPath = streamPath.Child("streamImpl");
        const auto topicChecks = topicPath.Check();
        topicChecks.NotEmpty().IsResolved().NotDeleted().IsPQGroup().NotUnderOperation();
        if (!topicChecks) {
            return "CDC activation requires an idle managed stream topic";
        }
        const auto topic = context.SS->Topics.at(topicPath.Base()->PathId);
        const auto topicConfig = topic->GetTabletConfig();
        if (topic->AlterData || topicConfig.GetReplicationSourceConsumer().empty()
            || topicConfig.GetPartitionConfig().HasMirrorFrom())
        {
            return "CDC activation requires a managed stream topic with mirroring stopped";
        }
    }
    return {};
}

bool CheckDefaultColumnFamilies(const NKikimrSchemeOp::TPartitionConfig& partitionConfig) {
    // checks that partitionConfig contains only default column families
    for (const auto& family : partitionConfig.GetColumnFamilies()) {
        const bool isDefaultFamily = (
            (!family.HasId() && !family.HasName()) ||
            (family.HasId() && family.GetId() == 0) ||
            (family.HasName() && family.GetName() == "default"));
        if (!isDefaultFamily) {
            return false;
        }
    }
    return true;
}

// Returns column names whose NOT NULL constraint is required by the index.
// Fulltext and JSON readers require non-null document identifiers in all storage formats.
THashSet<TString> GetColumnNamesWithNonDroppableNotNull(const TTableIndexInfo& index, const TTableInfo& table) {
    const auto* fulltext = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&index.SpecializedIndexDescription);

    if (fulltext && fulltext->GetUseRowIdAsDocId()) {
        return {NTableIndex::NFulltext::RowIdColumn};
    }

    THashSet<TString> columns;

    // Without row-id mode, these indexes require exactly one integer PK column,
    // as validated when the index is created.
    if (NTableIndex::IsCompactFulltextIndex(index.Type)
        || index.Type == NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain
        || index.Type == NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance
        || index.Type == NKikimrSchemeOp::EIndexTypeGlobalJson)
    {
        for (const auto columnId : table.KeyColumnIds) {
            columns.insert(table.Columns.at(columnId).Name);
        }
    }
    return columns;
}

bool CheckIndexNotNullConstraints(const NKikimrSchemeOp::TTableDescription& alter,
        const TPath& indexPath, const TOperationContext& context, TString& errStr)
{
    if (!AnyOf(alter.GetColumns(), [](const auto& column) {
        return !column.HasType() && column.HasNotNull() && !column.GetNotNull();
    })) {
        return true;
    }

    const auto indexIt = context.SS->Indexes.find(indexPath.Base()->PathId);
    if (indexIt == context.SS->Indexes.end()) {
        errStr = TStringBuilder() << "Index metadata is missing for path: " << indexPath.PathString();
        return false;
    }
    const auto baseTablePath = indexPath.Parent();
    const auto baseTableIt = context.SS->Tables.find(baseTablePath.Base()->PathId);
    if (baseTableIt == context.SS->Tables.end()) {
        errStr = TStringBuilder() << "Table metadata is missing for path: " << baseTablePath.PathString();
        return false;
    }
    const auto requiredColumns = GetColumnNamesWithNonDroppableNotNull(*indexIt->second, *baseTableIt->second);
    for (const auto& column : alter.GetColumns()) {
        if (!column.HasType() && column.HasNotNull() && !column.GetNotNull()
            && requiredColumns.contains(column.GetName()))
        {
            errStr = TStringBuilder() << "Cannot drop NOT NULL on column '" << column.GetName()
                << "': index '" << indexPath.LeafName() << "' requires a non-null document id";
            return false;
        }
    }
    return true;
}

TTableInfo::TAlterDataPtr ParseParams(const TPath& path, TTableInfo::TPtr table, const NKikimrSchemeOp::TTableDescription& alter,
                                      const bool shadowDataAllowed, const THashSet<TString>& localSequences,
                                      TString& errStr, NKikimrScheme::EStatus& status, TOperationContext& context,
                                      bool isInternal = false) {
    const TAppData* appData = AppData(context.Ctx);

    if (!path.IsCommonSensePath()) {
        bool onlyDropNotNull = isInternal;
        for (const auto& column : alter.GetColumns()) {
            onlyDropNotNull = onlyDropNotNull
                && CheckAllowedFields(column, {"Name", "NotNull"})
                && column.HasNotNull() && !column.GetNotNull()
                && table->GetColumnIdByNameSlow(column.GetName()) != TTableInfo::InvalidColumnId;
        }
        if ((alter.ColumnsSize() != 0 && !onlyDropNotNull) || alter.DropColumnsSize() != 0) {
            errStr = "Adding or dropping columns in index table is not supported";
            status = NKikimrScheme::StatusInvalidParameter;
            return nullptr;
        }

        if (alter.ColumnsSize() != 0 && path.IsInsideTableIndexPath()) {
            // Internal requests may also arrive directly, bypassing base-table decomposition.
            if (!CheckIndexNotNullConstraints(alter, path.Parent(), context, errStr)) {
                status = NKikimrScheme::StatusPreconditionFailed;
                return nullptr;
            }
        }

        if (alter.HasTTLSettings()) {
            errStr = "TTL on index table is not supported";
            status = NKikimrScheme::StatusInvalidParameter;
            return nullptr;
        }
    }

    auto copyAlter = alter;
    if (alter.ActivateCdcStreamsSize()) {
        // The sender omits ReplicationConfig so an older SchemeShard sees an empty ALTER.
        copyAlter.MutableReplicationConfig()->SetMode(NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE);
    }

    const bool hasSchemaChanges = (
            copyAlter.ColumnsSize() != 0 ||
            copyAlter.DropColumnsSize() != 0);

    if (copyAlter.HasIsBackup() && copyAlter.GetIsBackup() != table->IsBackup) {
        errStr = Sprintf("Cannot add/remove 'IsBackup' property");
        status = NKikimrScheme::StatusInvalidParameter;
        return nullptr;
    }

    if (copyAlter.HasIsRestore() && copyAlter.GetIsRestore() != table->IsRestore) {
        errStr = Sprintf("Cannot add/remove 'IsRestore' property");
        status = NKikimrScheme::StatusInvalidParameter;
        return nullptr;
    }

    if (!hasSchemaChanges
        && !copyAlter.HasPartitionConfig()
        && !copyAlter.HasTTLSettings()
        && !copyAlter.HasReplicationConfig()
        && !copyAlter.HasIncrementalBackupConfig()
        && !copyAlter.HasDetailedMetricsSettings()
        && copyAlter.MultiColumnStatisticsSize() == 0
        && copyAlter.DropMultiColumnStatisticsSize() == 0)
    {
        errStr = Sprintf("No changes specified");
        status = NKikimrScheme::StatusInvalidParameter;
        return nullptr;
    }

    if (copyAlter.HasPartitionConfig() && copyAlter.GetPartitionConfig().HasFreezeState()) {
        if (hasSchemaChanges) {
            errStr = Sprintf("Mix freeze cmd with other options is forbidden");
            status = NKikimrScheme::StatusInvalidParameter;
            return nullptr;
        }
    }

    if (copyAlter.HasDetailedMetricsSettings()) {
        // Do not allow changing detailed metrics settings without the feature flag
        if (!AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics()) {
            errStr =
                "The detailed metrics settings are specified in the request, "
                "but the detailed metrics feature is disabled by the corresponding "
                "feature flag (EnableDataShardDetailedMetrics)";

            status = NKikimrScheme::StatusInvalidParameter;
            return nullptr;
        }

        // New detailed metrics settings are specified in the request,
        // make sure the detailed metrics settings are valid (correct metrics level etc)
        if (!ValidateTableDetailedMetricsSettings(
            false /* forCreate */,
            copyAlter.GetDetailedMetricsSettings(),
            errStr
        )) {
            status = NKikimrScheme::StatusInvalidParameter;
            return nullptr;
        }
    }

    // Ignore column ids if they were passed by user!
    for (auto& col : *copyAlter.MutableColumns()) {
        const bool hasLiteralDefault = col.HasDefaultFromLiteral();
        const bool hasSequenceDefault = col.HasDefaultFromSequence();
        const bool hasDefault = hasLiteralDefault || hasSequenceDefault;
        if (hasLiteralDefault && !context.SS->EnableAddColumsWithDefaults) {
            errStr = Sprintf("Adding columns with defaults is disabled");
            status = NKikimrScheme::StatusInvalidParameter;
            return nullptr;
        }

        const auto colId = table->GetColumnIdByNameSlow(col.GetName());
        const bool altersExistingColumn = colId != TTableInfo::InvalidColumnId;
        const bool isVirtualGenerated = IsVirtualGeneratedColumn(col);

        // Existing rows need a default for a new physical NOT NULL column.
        // SET NOT NULL on an existing column may validate its data separately.
        if (col.GetNotNull() && !hasDefault && !altersExistingColumn && !isVirtualGenerated) {
            errStr = Sprintf("Not null columns without defaults are not supported.");
            status = NKikimrScheme::StatusInvalidParameter;
            return nullptr;
        }

        col.ClearId();
    }

    for (auto& col : *copyAlter.MutableDropColumns()) {
        if (col.GetName().empty()) {
            errStr = Sprintf("Must specify name for the column to drop");
            status = NKikimrScheme::StatusInvalidParameter;
            return nullptr;
        }
        col.ClearId();
    }

    if (CheckFreezeStateAlreadySet(table, copyAlter)) {
        errStr = Sprintf("Requested freeze state already set");
        status = NKikimrScheme::StatusAlreadyExists;
        return nullptr;
    }

    if (IsDeleteTtlEnabled(copyAlter.GetTTLSettings())) {
        for (const auto& [_, childPathId] : path.Base()->GetChildren()) {
            if (!context.SS->PathsById.contains(childPathId)) {
                continue;
            }

            auto childPath = context.SS->PathsById.at(childPathId);
            if (!childPath->IsTableIndex() || childPath->Dropped()) {
                continue;
            }

            if (!context.SS->Indexes.contains(childPathId)) {
                continue;
            }

            const TTableIndexInfo::TPtr indexInfo = context.SS->Indexes.at(childPathId);
            if (!DoesIndexSupportTTL(indexInfo->Type)) {
                errStr = TStringBuilder() << "Table with " << indexInfo->Type << " index doesn't support TTL";
                status = NKikimrScheme::StatusInvalidParameter;
                return nullptr;
            }
        }
    }

    const bool isServerless = context.SS->IsServerlessDomain(TPath::Init(context.SS->RootPathId(), context.SS));

    NKikimrSchemeOp::TPartitionConfig compilationPartitionConfig;
    const bool tieringPolicySpecified = copyAlter.GetPartitionConfig().HasTieringPolicy();
    if (!TPartitionConfigMerger::ApplyChanges(compilationPartitionConfig, table->PartitionConfig(), copyAlter.GetPartitionConfig(), copyAlter.GetColumns(), appData, isServerless, errStr)
        || !TPartitionConfigMerger::VerifyAlterParams(table->PartitionConfig(), compilationPartitionConfig, appData, shadowDataAllowed, errStr)) {
        status = NKikimrScheme::StatusInvalidParameter;
        return nullptr;
    }

    // The Internal flag guards NOT NULL transitions against accidental ModifyScheme requests and client bugs.
    if (!isInternal) {
        for (auto& col : *copyAlter.MutableColumns()) {
            const bool addsVirtualGenerated = IsVirtualGeneratedColumn(col)
                && table->GetColumnIdByNameSlow(col.GetName()) == TTableInfo::InvalidColumnId;
            if (col.HasNotNull() && col.GetNotNull() && !addsVirtualGenerated) {
                status = NKikimrScheme::StatusInvalidParameter;
                errStr = Sprintf("Cannot set NotNull to true on column '%s' in a ModifyScheme request — Internal flag is not set. "
                                    "To override, set Internal = true. This is dangerous: only do this if you know what you are doing", col.GetName().c_str());
                return nullptr;
            }

            if (col.HasSetNotNullInProgress()) {
                status = NKikimrScheme::StatusInvalidParameter;
                errStr = Sprintf("Cannot set NotNullInProgress on column '%s' in a ModifyScheme request — Internal flag is not set. "
                                    "To override, set Internal = true. This is dangerous: only do this if you know what you are doing", col.GetName().c_str());
                return nullptr;
            }
        }
    }

    copyAlter.MutablePartitionConfig()->CopyFrom(compilationPartitionConfig);

    const TSubDomainInfo& subDomain = *path.DomainInfo();
    const TSchemeLimits& limits = subDomain.GetSchemeLimits();
    const TTableInfo::TCreateAlterDataFeatureFlags featureFlags = {
        .EnableTablePgTypes = AppData()->FeatureFlags.GetEnableTablePgTypes(),
        .DisablePgCompatibility = AppData()->FeatureFlags.GetDisablePgCompatibility(),
        .EnableTableDatetime64 = AppData()->FeatureFlags.GetEnableTableDatetime64(),
        .EnableParameterizedDecimal = AppData()->FeatureFlags.GetEnableParameterizedDecimal(),
        .EnableDetailedMetrics = AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics(),
        .EnableColumnStatistics = AppData()->FeatureFlags.GetEnableColumnStatistics(),
        .EnableGeneratedStored = AppData()->FeatureFlags.GetEnableGeneratedStored(),
        .EnableGeneratedVirtual = AppData()->FeatureFlags.GetEnableGeneratedVirtual(),
        .EnableDataTiering = AppData()->FeatureFlags.GetEnableDataTiering(),
        .EnableDefaultFromExpression = AppData()->FeatureFlags.GetEnableDefaultFromExpression(),
        .EnableAddColumnGeneratedVirtual = AppData()->FeatureFlags.GetEnableAddColumnGeneratedVirtual(),
    };

    TTableInfo::TAlterDataPtr alterData = TTableInfo::CreateAlterData(
        table, copyAlter, *appData->TypeRegistry, limits, subDomain,
        featureFlags, errStr, localSequences, isInternal, tieringPolicySpecified);
    if (!alterData) {
        status = NKikimrScheme::StatusInvalidParameter;
        return nullptr;
    }

    return alterData;
}

void PrepareChanges(TOperationId opId, TPathElement::TPtr path, TTableInfo::TPtr table, const TBindingsRoomsChanges& bindingChanges, TOperationContext& context) {

    path->LastTxId = opId.GetTxId();
    path->PathState = TPathElement::EPathState::EPathStateAlter;

    TTxState& txState = context.SS->CreateTx(opId, TTxState::TxAlterTable, path->PathId);
    txState.State = TTxState::CreateParts;

    NIceDb::TNiceDb db(context.GetDB());

    TTxState::ETxState commonShardOp = table->NeedRecreateParts()
            ? TTxState::CreateParts
            : TTxState::ConfigureParts;

    txState.Shards.reserve(table->GetPartitionStore().size());
    for (const auto& shardIdx : table->GetPartitionStore() | std::views::keys) {
        TShardInfo& shardInfo = context.SS->ShardInfos[shardIdx];

        auto shardOp = commonShardOp;

        auto it = bindingChanges.find(GetPoolsMapping(shardInfo.BindedChannels));
        if (it != bindingChanges.end()) {
            if (it->second.ChannelsBindingsUpdated) {
                // We must recreate this shard to apply new channel bindings
                shardOp = TTxState::CreateParts;
                shardInfo.BindedChannels = it->second.ChannelsBindings;
                context.SS->PersistChannelsBinding(db, shardIdx, shardInfo.BindedChannels);
            }

            table->PerShardPartitionConfig[shardIdx].CopyFrom(it->second.PerShardConfig);
            context.SS->PersistAddTableShardPartitionConfig(db, shardIdx, it->second.PerShardConfig);
        }

        txState.Shards.emplace_back(shardIdx, ETabletType::DataShard, shardOp);

        shardInfo.CurrentTxId = opId.GetTxId();
        context.SS->PersistShardTx(db, shardIdx, opId.GetTxId());
    }

    context.SS->PersistAddAlterTable(db, path->PathId, table->AlterData);
    context.SS->PersistTxState(db, opId);


    for (auto splitTx: table->GetSplitOpsInFlight()) {
        context.OnComplete.Dependence(splitTx.GetTxId(), opId.GetTxId());
    }

    context.OnComplete.ActivateTx(opId);
}

bool CheckDroppingColumns(const TSchemeShard* ss, const NKikimrSchemeOp::TTableDescription& alter, const TPath& tablePath, TString& errStr) {
    TSet<TString> deletedColumns;

    for (const auto& colDescr: alter.GetDropColumns()) {
        if (colDescr.GetName()) {
            deletedColumns.insert(colDescr.GetName());
        }
    }

    for (const auto& child : tablePath.Base()->GetChildren()) {
        const auto& childName = child.first;
        const auto& childPathId = child.second;

        auto childPath = ss->PathsById.at(childPathId);
        if (!childPath->IsTableIndex() || childPath->Dropped()) {
            continue;
        }

        const TTableIndexInfo::TPtr indexInfo = ss->Indexes.at(childPathId);
        for (const auto& indexKey: indexInfo->IndexKeys) {
            if (deletedColumns.contains(indexKey)) {
                errStr = TStringBuilder ()
                    << "Impossible drop column because table has an index with that column"
                    << ", column name: " << indexKey
                    << ", table name: " << tablePath.PathString()
                    << ", index name: " << childName;
                return false;
            }
        }

        for (const auto& col: indexInfo->IndexDataColumns) {
            if (deletedColumns.contains(col)) {
                errStr = TStringBuilder ()
                    << "Impossible drop column because table index covers that column"
                    << ", column name: " << col
                    << ", table name: " << tablePath.PathString()
                    << ", index name: " << childName;
                return false;
            }
        }
    }

    return true;
}

class TConfigureParts: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TConfigureParts"; }

private:
    TOperationId OperationId;

public:
    TConfigureParts(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType});
    }

    bool HandleReply(TEvDataShard::TEvProposeTransactionResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"message", ev->Get()->Record.ShortDebugString()},
        );

        return NTableState::CollectProposeTransactionResults(OperationId, ev, context);
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterTable);

        txState->ClearShardsInProgress();

        for (ui32 i = 0; i < txState->Shards.size(); ++i) {
            auto idx = txState->Shards[i].Idx;
            auto datashardId = context.SS->ShardInfos[idx].TabletID;

            YDB_LOG_DEBUG_CTX(context.Ctx, "Propose modify scheme on datashard",
                {"datashardId", datashardId},
            );

            const auto seqNo = context.SS->StartRound(*txState);
            const auto txBody = context.SS->FillAlterTableTxBody(txState->TargetPathId, idx, seqNo);
            auto event = context.SS->MakeDataShardProposal(txState->TargetPathId, OperationId, txBody, context.Ctx);
            context.OnComplete.BindMsgToPipe(OperationId, datashardId, idx, event.Release());
        }

        txState->UpdateShardsInProgress();
        return false;
    }
};

class TPropose: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TPropose"; }

private:
    TOperationId OperationId;

public:
    TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvDataShard::TEvProposeTransactionResult::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        const auto& evRecord = ev->Get()->Record;

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"message", evRecord.ShortDebugString()},
        );

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        TStepId step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterTable);

        TPathId pathId = txState->TargetPathId;
        TPathElement::TPtr path = context.SS->PathsById.at(pathId);

        NIceDb::TNiceDb db(context.GetDB());

        TTableInfo::TPtr table = context.SS->Tables.at(pathId);
        const auto parentIndex = context.SS->Indexes.find(path->ParentPathId);
        const bool hasReadyUniqueIndex = parentIndex != context.SS->Indexes.end()
            && parentIndex->second->Type == NKikimrSchemeOp::EIndexTypeGlobalUnique
            && parentIndex->second->State == NKikimrSchemeOp::EIndexStateReady;
        const auto& alterPartitionConfig = table->AlterData->PartitionConfigCompatible();
        const bool disablesShadowData = alterPartitionConfig.HasShadowData()
            && !alterPartitionConfig.GetShadowData();
        // The target list survives SchemeShard restart in AlterTableFull until this plan commits.
        if (table->AlterData->TableDescriptionFull.Defined()) {
            for (const auto& id : table->AlterData->TableDescriptionFull->GetActivateCdcStreams()) {
                const auto streamId = TPathId::FromProto(id);
                const auto stream = context.SS->CdcStreams.at(streamId);
                stream->CreateNextVersion()->State = NKikimrSchemeOp::ECdcStreamStateReady;
                context.SS->PersistCdcStream(db, streamId);
                stream->FinishAlter();
                context.SS->ClearDescribePathCaches(context.SS->PathsById.at(streamId));
                context.OnComplete.PublishToSchemeBoard(OperationId, streamId);
            }
        }
        table->FinishAlter();

        if (disablesShadowData && hasReadyUniqueIndex) {
            // Republish the index's Children listing with the implementation table's new schema version.
            auto indexPath = context.SS->PathsById.at(path->ParentPathId);
            ++indexPath->DirAlterVersion;
            context.SS->PersistPathDirAlterVersion(db, indexPath);
            context.SS->ClearDescribePathCaches(indexPath);
            context.OnComplete.PublishToSchemeBoard(OperationId, indexPath->PathId);
        }

        path->SetAsyncReplica(table->IsAsyncReplica());

        auto ttlIt = context.SS->TTLEnabledTables.find(pathId);
        if (table->IsTTLEnabled() && ttlIt == context.SS->TTLEnabledTables.end()) {
            context.SS->TTLEnabledTables[pathId] = table;
            context.SS->TabletCounters->Simple()[COUNTER_TTL_ENABLED_TABLE_COUNT].Add(1);
            table->ScheduleAllCondErase();

            const auto now = context.Ctx.Now();
            for (const auto& shard : table->GetPartitionStore() | std::views::values) {
                auto& lag = shard.LastCondEraseLag;
                Y_DEBUG_ABORT_UNLESS(!lag.Defined());

                lag = now - shard.LastCondErase;
                context.SS->TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].IncrementFor(lag->Seconds());
            }
        } else if (!table->IsTTLEnabled() && ttlIt != context.SS->TTLEnabledTables.end()) {
            context.SS->TTLEnabledTables.erase(ttlIt);
            context.SS->TabletCounters->Simple()[COUNTER_TTL_ENABLED_TABLE_COUNT].Sub(1);
            table->ClearCondEraseSchedule();

            for (const auto& shard : table->GetPartitionStore() | std::views::values) {
                if (auto& lag = shard.LastCondEraseLag) {
                    context.SS->TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].DecrementFor(lag->Seconds());
                    lag.Clear();
                } else {
                    Y_DEBUG_ABORT_UNLESS(false);
                }
            }
        }

        context.SS->PersistTableAltered(db, pathId, table);

        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, pathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::ProposedWaitParts);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterTable);

        TSet<TTabletId> shardSet;
        for (const auto& shard : txState->Shards) {
            TShardIdx idx = shard.Idx;
            TTabletId tablet = context.SS->ShardInfos.at(idx).TabletID;
            shardSet.insert(tablet);
        }

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, txState->MinStep, shardSet);
        return false;
    }
};

class TAlterTable: public TSubOperation {
    bool AllowShadowData = false;

public:
    virtual const char* Name() const override final { return "TAlterTable"; }

    static TTxState::ETxState NextState() {
        return TTxState::CreateParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return TTxState::ConfigureParts;
        case TTxState::ConfigureParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return TTxState::ProposedWaitParts;
        case TTxState::ProposedWaitParts:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return MakeHolder<TCreateParts>(OperationId);
        case TTxState::ConfigureParts:
            return MakeHolder<TConfigureParts>(OperationId);
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId);
        case TTxState::ProposedWaitParts:
            return MakeHolder<NTableState::TProposedWaitParts>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    using TSubOperation::TSubOperation;

    void SetAllowShadowDataForBuildIndex() {
        AllowShadowData = true;
    }

    bool IsShadowDataAllowed() const {
        return AllowShadowData || AppData()->AllowShadowDataInSchemeShardForTests;
    }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const auto& alter = Transaction.GetAlterTable();

        const TString& parentPathStr = Transaction.GetWorkingDir();
        const TString& name = alter.GetName();

        TPathId pathId;
        if (alter.HasId_Deprecated() || alter.HasPathId()) {
            pathId = alter.HasPathId()
                ? TPathId::FromProto(alter.GetPathId())
                : context.SS->MakeLocalId(alter.GetId_Deprecated());
        }

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
            {"pathId", pathId},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        if (!alter.HasName() && !pathId) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "No table name or pathId in Alter");
            return result;
        }

        // Report a failed version guard even if the table has since been dropped.
        const bool checkApplyIfBeforePathLookup = pathId && AnyOf(alter.GetColumns(), IsVirtualGeneratedColumn);
        TString errStr;
        if (checkApplyIfBeforePathLookup && !context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        TPath path = pathId
            ? TPath::Init(pathId, context.SS)
            : TPath::Resolve(parentPathStr, context.SS).Dive(name);
        {
            TPath::TChecker checks = path.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .IsTable()
                .NotUnderOperation();

            if (checks && !Transaction.GetInternal()) {
                checks
                    .NotAsyncReplicaTable()
                    .NotBackupTable();
            }

            const bool isInternalShadowDataRepair = Transaction.GetInternal()
                && Transaction.GetOperationType() == NKikimrSchemeOp::ESchemeOpRepairIndexShadowData
                && AllowShadowData;
            // A replication config change keeps the impl table layout intact, so an internal
            // operation may apply it to an index impl table directly (a consistent operation uses
            // one index version for all its impl tables, see CreateConsistentAlterTable).
            if (!context.IsAllowedPrivateTables && !isInternalShadowDataRepair &&
                !(Transaction.GetInternal() && IsReplicationConfigOnlyAlter(alter)))
            {
                checks.IsCommonSensePath(); //forbid alter impl index tables outside consistent operation
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        THashSet<TString> localSequences;

        for (const auto& column: alter.GetColumns()) {
            if (column.HasDefaultFromSequence()) {
                TString defaultFromSequence = column.GetDefaultFromSequence();

                // A table-local sequence is referenced by its leaf name (the create-table convention)
                const auto sequencePath = defaultFromSequence.StartsWith('/')
                    ? TPath::Resolve(defaultFromSequence, context.SS)
                    : path.Child(defaultFromSequence);
                {
                    const auto checks = sequencePath.Check();
                    checks
                        .NotEmpty()
                        .NotUnderDomainUpgrade()
                        .IsAtLocalSchemeShard()
                        .IsResolved()
                        .NotDeleted()
                        .IsSequence()
                        .NotUnderDeleting()
                        .NotUnderOperation();

                    if (!checks) {
                        result->SetError(checks.GetStatus(), checks.GetError());
                        return result;
                    }
                }

                // CreateAlterData compares the column's raw DefaultFromSequence against this set
                // and stores it verbatim, so insert the same (possibly relative) form.
                localSequences.insert(defaultFromSequence);
            }
        }

        if (!checkApplyIfBeforePathLookup && !context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        if (!context.SS->CheckLocks(path.Base()->PathId, Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        Y_ABORT_UNLESS(context.SS->Tables.contains(path.Base()->PathId));
        TTableInfo::TPtr table = context.SS->Tables.at(path.Base()->PathId);

        if (context.SS->IsTableInBackupCollection(path.Base()->PathId)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed,
                "Alter schema forbidden: table is part of a backup collection. Remove it from collection first.");
            return result;
        }

        if (table->AlterVersion == 0) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, "Table is not created yet");
            return result;
        }
        if (table->AlterData) {
            auto lastOpId = TOperationId(path.Base()->LastTxId, 0);
            Y_ABORT_UNLESS(context.SS->TxInFlight.contains(lastOpId), "AlterData without Alter tx");
            result->SetError(NKikimrScheme::StatusMultipleModifications, "There's another Alter in flight");
            return result;
        }

        // Keep validation in Propose; decomposition also checks it because TAlterTable
        // does not yet support rolling back its proposal when another sub-operation fails.
        if (alter.ColumnsSize() != 0) {
            for (const auto& [_, childPathId] : path.Base()->GetChildren()) {
                const auto& child = context.SS->PathsById.at(childPathId);
                if (child->Dropped() || !child->IsTableIndex()) {
                    continue;
                }
                if (!CheckIndexNotNullConstraints(alter, TPath::Init(childPathId, context.SS), context, errStr)) {
                    result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
                    return result;
                }
            }
        }

        if (const auto error = CheckCdcActivation(Transaction, path, context); !error.empty()) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, error);
            return result;
        }

        const auto& replicationConfig = table->ReplicationConfig();
        const auto replicationPathId = replicationConfig.HasOwnerPathId()
            ? TPathId::FromProto(replicationConfig.GetOwnerPathId()) : TPathId{};
        if (alter.HasReplicationConfig()) {
            const auto& config = alter.GetReplicationConfig();
            const auto newReplicationPathId = config.HasOwnerPathId()
                ? TPathId::FromProto(config.GetOwnerPathId()) : TPathId{};
            if (replicationPathId && replicationPathId != newReplicationPathId
                && !Transaction.HasExpectedReplicationOwnerPathId())
            {
                const auto replicationPath = context.SS->PathsById.find(replicationPathId);
                // A DROP in progress still owns its tables until the controller
                // has stopped and SchemeShard has committed deletion of its path.
                if (!newReplicationPathId || !context.SS->IsLocalId(replicationPathId)
                    || (replicationPath != context.SS->PathsById.end() && !replicationPath->second->Dropped())) {
                    result->SetError(NKikimrScheme::StatusPreconditionFailed, "Table is owned by another replication");
                    return result;
                }
            }
            if (newReplicationPathId && replicationConfig.GetMode() == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY
                && !replicationConfig.HasOwnerPathId()) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, "Cannot attach a replication to a table that is already read-only");
                return result;
            }
        }

        bool hasLegacyReplicationStream = false;
        bool hasSchemaReplicationStream = false;
        bool hasSchemaCdcStream = false;
        bool hasKeyRangeCdcStream = false;
        if (path.Base()->GetAliveChildren()) {
            for (const auto& [_, childPathId] : path.Base()->GetChildren()) {
                Y_ABORT_UNLESS(context.SS->PathsById.contains(childPathId));
                auto childPath = context.SS->PathsById.at(childPathId);

                if (!childPath->IsCdcStream() || childPath->Dropped()) {
                    continue;
                }

                Y_ABORT_UNLESS(context.SS->CdcStreams.contains(childPathId));
                const auto& stream = context.SS->CdcStreams.at(childPathId);
                hasSchemaCdcStream |= stream->SchemaChanges;
                hasKeyRangeCdcStream |= stream->PartitioningMode == NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange;

                if (!childPath->AsyncReplication.IsDefined()) {
                    continue;
                }
                if (stream->SchemaChanges) {
                    hasSchemaReplicationStream = true;
                } else {
                    // A legacy stream will not receive the column DDL record.
                    hasLegacyReplicationStream = true;
                }
            }
        }

        NKikimrScheme::EStatus status;
        TTableInfo::TAlterDataPtr alterData = ParseParams(
            path, table, alter, IsShadowDataAllowed(), localSequences, errStr, status, context,
            Transaction.GetInternal());
        if (!alterData) {
            result->SetError(status, errStr);
            return result;
        }

        Y_ABORT_UNLESS(alterData->AlterVersion == table->AlterVersion + 1);

        if (hasKeyRangeCdcStream && alterData->KeyColumnIds.size() > table->KeyColumnIds.size()) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed,
                "Key columns cannot be added to a table with a key range CDC stream");
            return result;
        }

        if (hasSchemaCdcStream) {
            for (const auto& family : alterData->PartitionConfigFull().GetColumnFamilies()) {
                if (family.GetId() != 0 && family.GetName().empty()) {
                    result->SetError(NKikimrScheme::StatusPreconditionFailed,
                        "SCHEMA_CHANGES requires names for non-default column families");
                    return result;
                }
            }
        }

        if (!CheckDroppingColumns(context.SS, alter, path, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        if (hasLegacyReplicationStream) {
            for (const auto& [id, column] : alterData->Columns) {
                if (column.CreateVersion == alterData->AlterVersion) {
                    result->SetError(NKikimrScheme::StatusPreconditionFailed, "Cannot add columns to replicated table");
                    return result;
                }
                if (column.DeleteVersion == alterData->AlterVersion) {
                    result->SetError(NKikimrScheme::StatusPreconditionFailed, "Cannot drop columns of replicated table");
                    return result;
                }
            }
            if (AnyOf(alter.GetColumns(), [](const auto& column) {
                return column.DefaultValue_case() != NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET;
            })) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed,
                    "Cannot alter column defaults on replicated table");
                return result;
            }
        }

        // CDC schema records contain the resulting column name/type/key
        // snapshot, but cannot reproduce defaults or NOT NULL transitions.
        if (hasSchemaReplicationStream) {
            for (const auto& column : alter.GetColumns()) {
                const bool altersExistingColumn = table->GetColumnIdByNameSlow(column.GetName())
                    != TTableInfo::InvalidColumnId;
                if (column.HasDefaultFromLiteral() || column.HasDefaultFromSequence()
                    || column.HasDefaultFromExpression() || column.HasEmptyDefault()
                    || (column.HasSetNotNullInProgress() && column.GetSetNotNullInProgress())
                    || (column.HasNotNull() && (column.GetNotNull() || altersExistingColumn)))
                {
                    result->SetError(NKikimrScheme::StatusPreconditionFailed,
                        "Cannot alter column defaults or NOT NULL on replicated table");
                    return result;
                }
            }
        }

        TBindingsRoomsChanges bindingChanges;

        if (context.SS->IsStorageConfigLogic(table)) {
            if (!context.SS->GetBindingsRoomsChanges(path.GetPathIdForDomain(), table->GetPartitions(), alterData->PartitionConfigFull(), bindingChanges, errStr)) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }
        }

        *alterData->TableDescriptionFull->MutableActivateCdcStreams() = alter.GetActivateCdcStreams();
        table->PrepareAlter(alterData);
        PrepareChanges(OperationId, path.Base(), table, bindingChanges, context);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TAlterTable");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TAlterTable AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateAlterTable(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAlterTable>(id, tx);
}

ISubOperation::TPtr CreateAlterTable(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TAlterTable>(id, state);
}

ISubOperation::TPtr CreateFinalizeBuildIndexImplTable(TOperationId id, const TTxTransaction& tx) {
    auto obj = MakeHolder<TAlterTable>(id, tx);
    obj->SetAllowShadowDataForBuildIndex();
    return obj.Release();
}

ISubOperation::TPtr CreateFinalizeBuildIndexImplTable(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    auto obj = MakeHolder<TAlterTable>(id, state);
    obj->SetAllowShadowDataForBuildIndex();
    return obj.Release();
}

// For each column being dropped that is backed by a sequence owned by this table (the
// sequence lives as a child path, as created for SERIAL columns and for the synthetic
// __ydb_row_id column), append a DropSequence sub-operation so the backing sequence is
// removed together with the column. Sequences that live outside the table (an explicit
// user-created sequence referenced as a column default) are left untouched.
static void AppendOwnedSequenceDrops(TVector<ISubOperation::TPtr>& result, TOperationId id,
        const TTxTransaction& tx, const TPath& tablePath, TOperationContext& context)
{
    const auto& alter = tx.GetAlterTable();
    if (alter.DropColumnsSize() == 0) {
        return;
    }

    Y_ABORT_UNLESS(context.SS->Tables.contains(tablePath.Base()->PathId));
    TTableInfo::TPtr tableInfo = context.SS->Tables.at(tablePath.Base()->PathId);

    for (const auto& dropColumn : alter.GetDropColumns()) {
        const TString& colName = dropColumn.GetName();

        const TTableInfo::TColumn* column = nullptr;
        for (const auto& [_, col] : tableInfo->Columns) {
            if (col.Name == colName && !col.IsDropped()) {
                column = &col;
                break;
            }
        }
        if (!column || column->DefaultKind != ETableColumnDefaultKind::FromSequence) {
            continue;
        }

        // DefaultValue holds either a bare sequence leaf name (SERIAL columns) or a full
        // path (the index-built __ydb_row_id column). The backing sequence lives under the
        // table as a child named by that leaf.
        TString seqLeaf = column->DefaultValue;
        if (auto pos = seqLeaf.rfind('/'); pos != TString::npos) {
            seqLeaf = seqLeaf.substr(pos + 1);
        }

        TPath seqPath = tablePath.Child(seqLeaf);
        if (!seqPath.IsResolved() || seqPath.IsDeleted() || !seqPath.IsSequence()) {
            // Not an owned child sequence (external reference, or already gone): the column
            // is dropped but the sequence is left as is.
            continue;
        }
        // If DefaultValue was a full path, make sure it actually points at this child and
        // not at a same-named sequence elsewhere.
        if (column->DefaultValue.find('/') != TString::npos && column->DefaultValue != seqPath.PathString()) {
            continue;
        }

        auto dropSequence = TransactionTemplate(tablePath.PathString(),
            NKikimrSchemeOp::EOperationType::ESchemeOpDropSequence);
        dropSequence.MutableDrop()->SetName(seqLeaf);
        result.push_back(CreateDropSequence(NextPartId(id, result), dropSequence));
    }
}

// Collect changes by implementation-table path so independent alterations can share
// one sub-operation per table.
using TIndexImplTableAlters = TMap<TPathId, NKikimrSchemeOp::TTableDescription>;

// Validate both index and implementation-table alters before any Propose: TAlterTable
// cannot roll back its DB writes. This is shared by constraint and metrics changes.
static ISubOperation::TPtr CheckIndexAlterPath(TOperationId id, const TPath& path,
        TOperationContext& context)
{
    const auto checks = path.Check();
    // Domain upgrades and migrated paths must be checked before NotUnderOperation,
    // which assumes the path is in exactly one operation.
    checks
        .NotUnderDomainUpgrade()
        .IsAtLocalSchemeShard()
        .NotUnderDeleting()
        .NotUnderOperation();
    if (!checks) {
        return CreateReject(id, checks.GetStatus(), checks.GetError());
    }
    const auto pathId = path.Base()->PathId;
    if (path->IsTableIndex() && !context.SS->IsLocalId(pathId)) {
        return CreateReject(id, NKikimrScheme::StatusPreconditionFailed, "Cannot alter migrated index");
    }
    if (path->IsTable() && path.IsLocked()) {
        return CreateReject(id, NKikimrScheme::StatusMultipleModifications, TStringBuilder()
            << "path is locked by tx " << path.LockedBy() << " (" << path.PathString() << ")");
    }
    if (path->IsTableIndex()
        ? !context.SS->Indexes.contains(pathId)
        : !context.SS->Tables.contains(pathId))
    {
        return CreateReject(id, NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
            << "Path metadata is missing: " << path.PathString());
    }
    // Not every operation with an alter in flight marks the path state
    // (e.g. the finalization of an incremental restore).
    const bool hasAlter = path->IsTableIndex()
        ? bool(context.SS->Indexes.at(pathId)->AlterData)
        : bool(context.SS->Tables.at(pathId)->AlterData);
    if (hasAlter) {
        return CreateReject(id, NKikimrScheme::StatusMultipleModifications, TStringBuilder()
            << "path has another alter in flight (" << path.PathString() << ")");
    }
    return nullptr;
}

// A table's detailed metrics level covers its indexes, including clearing the setting.
static void CollectIndexImplTableMetricsAlters(TIndexImplTableAlters& alters,
        const TTxTransaction& tx, const TPath& tablePath, TOperationContext& context)
{
    const auto& alter = tx.GetAlterTable();
    if (!alter.HasDetailedMetricsSettings()
        || !AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics())
    {
        return;
    }

    for (const auto& [_, childPathId] : tablePath.Base()->GetChildren()) {
        const auto& child = context.SS->PathsById.at(childPathId);
        if (child->Dropped() || !child->IsTableIndex()) {
            continue;
        }
        // A migrated index cannot be altered here and keeps its previous metrics level.
        if (!context.SS->IsLocalId(childPathId)) {
            continue;
        }

        for (const auto& [_, implTablePathId] : child->GetChildren()) {
            const auto& implTable = context.SS->PathsById.at(implTablePathId);
            // Dropped build tables remain here until their shards are deleted.
            if (implTable->Dropped() || !implTable->IsTable()) {
                continue;
            }
            *alters[implTablePathId].MutableDetailedMetricsSettings() = alter.GetDetailedMetricsSettings();
        }
    }
}

// Validate DROP NOT NULL before any Propose: TAlterTable cannot roll back its DB writes.
// This collector has no dependency on detailed metrics or their feature flag.
static ISubOperation::TPtr CollectIndexImplTableNotNullAlters(TIndexImplTableAlters& alters,
        TOperationId id, const TTxTransaction& tx, const TPath& tablePath, TOperationContext& context)
{
    TVector<TString> columns;
    for (const auto& column : tx.GetAlterTable().GetColumns()) {
        // New columns carry a type; only propagate constraint changes.
        if (!column.HasType() && column.HasNotNull() && !column.GetNotNull()) {
            columns.push_back(column.GetName());
        }
    }
    if (columns.empty()) {
        return nullptr;
    }

    const auto tableIt = context.SS->Tables.find(tablePath.Base()->PathId);
    if (tableIt == context.SS->Tables.end()) {
        return nullptr;
    }

    for (const auto& [_, childPathId] : tablePath.Base()->GetChildren()) {
        const auto& child = context.SS->PathsById.at(childPathId);
        if (child->Dropped() || !child->IsTableIndex()) {
            continue;
        }

        const TPath indexPath = TPath::Init(childPathId, context.SS);
        TString errStr;
        if (!CheckIndexNotNullConstraints(tx.GetAlterTable(), indexPath, context, errStr)) {
            return CreateReject(id, NKikimrScheme::StatusPreconditionFailed, errStr);
        }
        for (const auto& [_, implTablePathId] : indexPath.Base()->GetChildren()) {
            const TPath implTablePath = TPath::Init(implTablePathId, context.SS);
            if (!implTablePath.IsResolved() || implTablePath.IsDeleted() || !implTablePath->IsTable()) {
                continue;
            }

            const auto implTableIt = context.SS->Tables.find(implTablePathId);
            if (implTableIt == context.SS->Tables.end()) {
                return CreateReject(id, NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Table metadata is missing for path: " << implTablePath.PathString());
            }
            const auto& implTable = implTableIt->second;
            NKikimrSchemeOp::TTableDescription implTableAlter;
            for (const auto& column : columns) {
                if (implTable->GetColumnIdByNameSlow(column) != TTableInfo::InvalidColumnId) {
                    auto* implColumn = implTableAlter.AddColumns();
                    implColumn->SetName(column);
                    implColumn->SetNotNull(false);
                }
            }
            if (implTableAlter.ColumnsSize() != 0) {
                alters[implTablePathId].MergeFrom(implTableAlter);
            }
        }
    }
    return nullptr;
}

static ISubOperation::TPtr AppendIndexImplTableAlters(TVector<ISubOperation::TPtr>& result, TOperationId id,
        const TTxTransaction& tx, const TPath& tablePath, TOperationContext& context)
{
    TIndexImplTableAlters alters;
    if (auto reject = CollectIndexImplTableNotNullAlters(alters, id, tx, tablePath, context)) {
        return reject;
    }
    CollectIndexImplTableMetricsAlters(alters, tx, tablePath, context);

    THashSet<TPathId> pathsToCheck;
    for (const auto& [implTablePathId, _] : alters) {
        pathsToCheck.insert(implTablePathId);
        pathsToCheck.insert(context.SS->PathsById.at(implTablePathId)->ParentPathId);
    }
    // Only affected indexes must be alterable: an unrelated migrated index must not
    // prevent changing the base table's columns.
    // Check each path once before any Propose: TAlterTable cannot roll back its DB writes.
    for (const auto& pathId : pathsToCheck) {
        if (auto reject = CheckIndexAlterPath(id, TPath::Init(pathId, context.SS), context)) {
            return reject;
        }
    }

    THashSet<TPathId> alteredIndexes;
    for (auto& [implTablePathId, alter] : alters) {
        const TPath implTablePath = TPath::Init(implTablePathId, context.SS);
        const TPath indexPath = implTablePath.Parent();
        if (alteredIndexes.insert(indexPath.Base()->PathId).second) {
            // Republish index metadata so schema-cache clients see the new impl-table versions.
            auto indexScheme = TransactionTemplate(tablePath.PathString(),
                NKikimrSchemeOp::EOperationType::ESchemeOpAlterTableIndex);
            indexScheme.SetInternal(true);
            // The index alter checks the base table's locks, just like the base table alter.
            *indexScheme.MutableLockGuard() = tx.GetLockGuard();
            auto* indexAlter = indexScheme.MutableAlterTableIndex();
            indexAlter->SetName(indexPath.LeafName());
            indexAlter->SetState(context.SS->Indexes.at(indexPath.Base()->PathId)->State);
            result.push_back(CreateAlterTableIndex(NextPartId(id, result), indexScheme));
        }
        auto scheme = TransactionTemplate(indexPath.PathString(), NKikimrSchemeOp::ESchemeOpAlterTable);
        scheme.SetInternal(true);
        alter.SetName(implTablePath.LeafName());
        *scheme.MutableAlterTable() = std::move(alter);
        result.push_back(CreateAlterTable(NextPartId(id, result), scheme));
    }
    if (!alters.empty()) {
        // Check all parts together before Propose: a later rejection cannot roll back
        // the base table alter, even if each individual alter fits the in-flight limit.
        THashMap<TTxState::ETxType, ui64> partsByTxType;
        for (const auto& part : result) {
            if (const auto txType = ConvertToTxType(part->GetModifyScheme().GetOperationType());
                txType != TTxState::TxInvalid)
            {
                ++partsByTxType[txType];
            }
        }
        for (const auto& [txType, count] : partsByTxType) {
            TString errStr;
            if (!context.SS->CheckInFlightLimit(txType, errStr, count)) {
                return CreateReject(id, NKikimrScheme::StatusResourceExhausted, errStr);
            }
        }
    }
    return nullptr;
}

// Collects the names of the table's live local prefix bloom filter index children.
static TVector<TString> CollectLocalBloomIndexNames(const TPath& path, TOperationContext& context,
        std::optional<size_t> prefixLength = std::nullopt)
{
    TVector<TString> names;
    for (const auto& [childName, childPathId] : path.Base()->GetChildren()) {
        const auto& child = context.SS->PathsById.at(childPathId);
        if (child->Dropped() || !child->IsTableIndex()) {
            continue;
        }
        auto it = context.SS->Indexes.find(childPathId);
        if (it != context.SS->Indexes.end()
            && it->second->Type == NKikimrSchemeOp::EIndexTypeLocalBloomFilter
            && (!prefixLength || it->second->IndexKeys.size() == *prefixLength)) {
            names.push_back(childName);
        }
    }
    return names;
}

// Disabling KEY_BLOOM_FILTER clears all ByKeyFilterPrefixes. Drop the corresponding
// scheme objects together with the alter to keep the catalog consistent.
static std::optional<TVector<ISubOperation::TPtr>> DropLocalBloomIndexesOnFilterDisable(
    TOperationId id, const TTxTransaction& tx, const TPath& path, TOperationContext& context)
{
    const auto& alter = tx.GetAlterTable();
    if (!alter.HasPartitionConfig()
        || !alter.GetPartitionConfig().HasEnableFilterByKey()
        || alter.GetPartitionConfig().GetEnableFilterByKey())
    {
        return std::nullopt;
    }

    const TVector<TString> bloomIndexNames = CollectLocalBloomIndexNames(path, context);
    if (bloomIndexNames.empty()) {
        return std::nullopt;
    }

    TVector<ISubOperation::TPtr> result;
    result.push_back(CreateAlterTable(NextPartId(id, result), tx));
    for (const auto& indexName : bloomIndexNames) {
        AddDropIndex(result, id, path.Child(indexName));
    }
    if (auto reject = AppendIndexImplTableAlters(result, id, tx, path, context)) {
        return TVector<ISubOperation::TPtr>{reject};
    }
    return result;
}

// Builds a TIndexCreationConfig for the generic create-index sub-op from a TIndexDescription
// carried in the alter (the same field Describe uses for indexes).
static NKikimrSchemeOp::TIndexCreationConfig ToIndexCreationConfig(const NKikimrSchemeOp::TIndexDescription& desc) {
    NKikimrSchemeOp::TIndexCreationConfig config;
    config.SetName(desc.GetName());
    config.SetType(desc.GetType());
    config.SetState(desc.GetState());
    for (const auto& col : desc.GetKeyColumnNames()) {
        config.AddKeyColumnNames(col);
    }
    if (desc.HasBloomFilterDescription()) {
        *config.MutableBloomFilterDescription() = desc.GetBloomFilterDescription();
    }
    return config;
}

// Decompose ADD INDEX for row-table prefix bloom filters into a table alter (if there are
// table-level changes) plus one CreateNewTableIndex sub-op per index.
static std::optional<TVector<ISubOperation::TPtr>> AddLocalBloomIndexes(
    TOperationId id, const TTxTransaction& tx, const TPath& path, const TString& name, TOperationContext& context)
{
    const auto& alter = tx.GetAlterTable();
    if (alter.TableIndexesSize() == 0) {
        return std::nullopt;
    }

    for (const auto& indexDesc : alter.GetTableIndexes()) {
        // Only row-table prefix bloom filters travel through this path.
        if (indexDesc.GetType() != NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
            return TVector<ISubOperation::TPtr>{CreateReject(id, NKikimrScheme::EStatus::StatusInvalidParameter,
                TStringBuilder() << "Only local bloom filter indexes can be added via alter on table " << name)};
        }

        // Duplicate-column-set prevention: reject if a bloom filter index over the same columns
        // already exists on the table (other local index types over the same columns are allowed).
        const TVector<TString> newKeys(indexDesc.GetKeyColumnNames().begin(), indexDesc.GetKeyColumnNames().end());
        for (const auto& [childName, childPathId] : path.Base()->GetChildren()) {
            const auto& child = context.SS->PathsById.at(childPathId);
            if (child->Dropped() || !child->IsTableIndex()) {
                continue;
            }
            auto it = context.SS->Indexes.find(childPathId);
            if (it != context.SS->Indexes.end()
                && it->second->Type == NKikimrSchemeOp::EIndexTypeLocalBloomFilter
                && it->second->IndexKeys == newKeys) {
                return TVector<ISubOperation::TPtr>{CreateReject(id, NKikimrScheme::EStatus::StatusSchemeError,
                    TStringBuilder() << "Local bloom filter index over the same columns already exists on table " << name)};
            }
        }
    }

    TVector<ISubOperation::TPtr> result;
    // Forward the base alter only when it carries a real table-level change besides the index list,
    // with the transient index list cleared so the base sub-op never observes it.
    TTxTransaction baseTx = tx;
    baseTx.MutableAlterTable()->ClearTableIndexes();
    if (!CheckAllowedFields(baseTx.GetAlterTable(), {"Name", "PathId"})) {
        result.push_back(CreateAlterTable(NextPartId(id, result), baseTx));
    }

    for (const auto& indexDesc : alter.GetTableIndexes()) {
        auto scheme = TransactionTemplate(path.PathString(),
            NKikimrSchemeOp::EOperationType::ESchemeOpCreateTableIndex);
        scheme.SetFailOnExist(tx.GetFailOnExist());
        // Internal so the generic create-index op accepts a steady/under-alter parent table.
        scheme.SetInternal(true);
        *scheme.MutableCreateTableIndex() = ToIndexCreationConfig(indexDesc);
        result.push_back(CreateNewTableIndex(NextPartId(id, result), scheme));
    }

    if (auto reject = AppendIndexImplTableAlters(result, id, tx, path, context)) {
        return TVector<ISubOperation::TPtr>{reject};
    }
    return result;
}

// A row bloom index has two representations: the named index and the table's
// prefix filter. Resolve the prefix from the live index and change both in one operation.
static TVector<ISubOperation::TPtr> AlterLocalBloomIndex(
    TOperationId id, const TTxTransaction& tx, const TPath& path, TOperationContext& context)
{
    const auto& request = tx.GetAlterTableIndex();
    if (!path->IsTable() || !path.IsCommonSensePath()
        || !CheckAllowedFields(request, {"Name", "BloomFilterDescription"})
        || !CheckAllowedFields(request.GetBloomFilterDescription(), {"FalsePositiveProbability"})
        || !request.GetBloomFilterDescription().HasFalsePositiveProbability()
        || request.GetName().empty())
    {
        return {CreateReject(id, NKikimrScheme::StatusInvalidParameter, "Expected a single row bloom index alter")};
    }

    const TPath indexPath = path.Child(request.GetName());
    const auto checks = indexPath.Check();
    checks.IsResolved().NotDeleted().IsTableIndex();
    if (!checks) {
        return {CreateReject(id, checks.GetStatus(), checks.GetError())};
    }
    if (auto reject = CheckIndexAlterPath(id, indexPath, context)) {
        return {reject};
    }

    const auto& index = context.SS->Indexes.at(indexPath.Base()->PathId);
    if (index->Type != NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
        return {CreateReject(id, NKikimrScheme::StatusInvalidParameter,
            TStringBuilder() << "Index " << request.GetName() << " is not a row bloom filter")};
    }

    // Older CreateTable requests could store named indexes that cannot be
    // represented by a physical filter, including indexes with COVER columns.
    if (!index->IndexDataColumns.empty()) {
        return {CreateReject(id, NKikimrScheme::StatusInvalidParameter,
            TStringBuilder() << "Bloom filter index " << request.GetName() << " must have no data columns")};
    }
    const auto tableIt = context.SS->Tables.find(path.Base()->PathId);
    if (tableIt == context.SS->Tables.end()) {
        return {CreateReject(id, NKikimrScheme::StatusPreconditionFailed,
            TStringBuilder() << "Table metadata is missing for path: " << path.PathString())};
    }
    const auto primaryKey = NTableIndex::ExtractInfo(tableIt->second).Keys;
    if (!NTable::IsBloomFilterKeyPrefix(index->IndexKeys, primaryKey)) {
        return {CreateReject(id, NKikimrScheme::StatusInvalidParameter,
            TStringBuilder() << "Bloom filter index " << request.GetName() << " must cover a primary key prefix")};
    }

    // DataShard identifies a filter by length alone.
    const auto prefixLength = index->IndexKeys.size();
    if (CollectLocalBloomIndexNames(path, context, prefixLength).size() > 1) {
        return {CreateReject(id, NKikimrScheme::StatusInvalidParameter,
            TStringBuilder() << "Multiple bloom filter indexes share prefix length " << prefixLength
                << " on table " << path.PathString())};
    }

    // TPartitionConfigMerger validates the new prefix with IsValidBloomFilterFpp
    // during the table proposal. A rejection rolls back the index proposal.
    const double fpp = request.GetBloomFilterDescription().GetFalsePositiveProbability();
    auto indexTx = TransactionTemplate(path.PathString(), NKikimrSchemeOp::ESchemeOpAlterTableIndex);
    indexTx.SetInternal(true);
    *indexTx.MutableLockGuard() = tx.GetLockGuard();
    auto* indexAlter = indexTx.MutableAlterTableIndex();
    indexAlter->SetName(request.GetName());
    indexAlter->SetState(index->State);
    indexAlter->MutableBloomFilterDescription()->SetFalsePositiveProbability(fpp);

    TTxTransaction tableTx = tx;
    tableTx.ClearAlterTableIndex();
    auto* prefix = tableTx.MutableAlterTable()->MutablePartitionConfig()->AddByKeyFilterPrefixes();
    prefix->SetPrefixLength(prefixLength);
    prefix->SetFalsePositiveProbability(fpp);

    // Propose the table last because its proposal cannot be rolled back.
    TVector<ISubOperation::TPtr> result;
    result.push_back(CreateAlterTableIndex(NextPartId(id, result), indexTx));
    result.push_back(CreateAlterTable(NextPartId(id, result), tableTx));
    return result;
}

TVector<ISubOperation::TPtr> CreateConsistentAlterTable(TOperationId id, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpAlterTable);

    const auto& alter = tx.GetAlterTable();

    const TString& parentPathStr = tx.GetWorkingDir();
    const TString& name = alter.GetName();

    // The plain table fallback accepts Id_Deprecated and would ignore AlterTableIndex.
    if (tx.HasAlterTableIndex() && !CheckAllowedFields(alter, {"Name", "PathId"})) {
        return {CreateReject(id, NKikimrScheme::StatusInvalidParameter,
            "ALTER INDEX accepts only Name or PathId in AlterTable")};
    }

    TPathId pathId = alter.HasPathId() ? TPathId::FromProto(alter.GetPathId()) : InvalidPathId;

    if (!alter.HasName() && !pathId) {
        return {CreateAlterTable(id, tx)};
    }

    TPath path = pathId
        ? TPath::Init(pathId, context.SS)
        : TPath::Resolve(parentPathStr, context.SS).Dive(name);

    if (!path.IsResolved()) {
        return {CreateAlterTable(id, tx)};
    }

    if (tx.HasAlterTableIndex()) {
        return AlterLocalBloomIndex(id, tx, path, context);
    }

    if (alter.ActivateCdcStreamsSize()) {
        if (!path->IsTable()) {
            return {CreateReject(id, NKikimrScheme::StatusPreconditionFailed, "CDC activation requires a row table")};
        }
        // Handoff validates the owner in Propose and applies only to this table.
        return {CreateAlterTable(id, tx)};
    }

    if (path->IsColumnTable()) {
        const auto* expression = FindIfPtr(alter.GetColumns(), [](const auto& column) { return column.HasDefaultFromExpression(); });
        if (expression) {
            const TString error = expression->GetDefaultFromExpression().GetWritable()
                ? "DEFAULT expressions are not supported in column tables"
                : "Generated columns are not supported in column tables";
            return {CreateReject(id, NKikimrScheme::StatusInvalidParameter, error)};
        }
        return {CreateAlterColumnTable(id, tx)};
    }
    if (!path->IsTable()) {
        return {CreateAlterTable(id, tx)};
    }

    // Fence cleanup before creating sub-operations for an index table.
    if (tx.HasExpectedReplicationOwnerPathId()) {
        const auto checks = path.Check().NotUnderOperation();
        if (!checks) {
            return {CreateReject(id, checks.GetStatus(), checks.GetError())};
        }
        const auto table = context.SS->Tables.find(path->PathId);
        if (table != context.SS->Tables.end()) {
            if (table->second->AlterData) {
                return {CreateReject(id, NKikimrScheme::StatusMultipleModifications, "There's another Alter in flight")};
            }
            const auto& config = table->second->ReplicationConfig();
            if (config.HasOwnerPathId()
                && TPathId::FromProto(config.GetOwnerPathId()) != TPathId::FromProto(tx.GetExpectedReplicationOwnerPathId())) {
                return {CreateReject(id, NKikimrScheme::StatusSuccess,
                    "Table is owned by another replication; cleanup skipped")};
            }
        }
    }

    if (auto result = DropLocalBloomIndexesOnFilterDisable(id, tx, path, context)) {
        return std::move(*result);
    }

    if (auto result = AddLocalBloomIndexes(id, tx, path, name, context)) {
        return std::move(*result);
    }

    if (path.IsCommonSensePath()) {
        TVector<ISubOperation::TPtr> result;
        result.push_back(CreateAlterTable(NextPartId(id, result), tx));
        AppendOwnedSequenceDrops(result, id, tx, path, context);
        if (auto reject = AppendIndexImplTableAlters(result, id, tx, path, context)) {
            return {reject};
        }
        return result;
    }

    if (path.IsBackupTable()) {
        return {CreateAlterTable(id, tx)};
    }

    TPath parent = path.Parent();

    if (!parent.IsTableIndex()) {
        return {CreateAlterTable(id, tx)};
    }

    // Index table (indexImplTable) altering:
    // - regular users can only alter a list of allowed fields
    // - an internal operation may also tune the compaction policy: it does not touch the impl table
    //   layout, and the alter goes through the consistent path below (an index part plus the table
    //   part), which keeps the impl tables consistent with the rest of the index
    // - as a special case, admins can alter index table unconditionally:
    //   - but only cluster admins
    //   - and only the real ones, no "all users are admins by default" trick can be used here
    if (!(IsAdministrator(AppData(), context.UserToken.Get()) && !AppData()->AdministrationAllowedSIDs.empty())
        && (!CheckAllowedFields(alter, {"Name", "PathId", "PartitionConfig", "ReplicationConfig", "IncrementalBackupConfig"})
            || (alter.HasPartitionConfig()
                && !CheckAllowedFields(alter.GetPartitionConfig(), tx.GetInternal()
                    ? THashSet<TString>{"PartitioningPolicy", "FollowerCount", "FollowerGroups", "ColumnFamilies", "CompactionPolicy"}
                    : THashSet<TString>{"PartitioningPolicy", "FollowerCount", "FollowerGroups", "ColumnFamilies"})
            )
            || !CheckDefaultColumnFamilies(alter.GetPartitionConfig())
        )
    ) {
        return {CreateAlterTable(id, tx)};
    }

    if (!context.SS->IsLocalId(parent.Base()->PathId)) {
        return {CreateReject(id, NKikimrScheme::EStatus::StatusPreconditionFailed, "Cannot alter migrated index")};
    }

    // Reject overlapping impl-table ALTERs before proposing the index part:
    // it creates the next index version before the table part checks its path.
    // An internal operation may alter all impl tables of one index at once (e.g. the replication
    // import marks them as imported in one transaction): the first alter creates the new index
    // version and the others share it, so the index is legitimately under operation here.
    const bool indexAlteredByThisOperation = tx.GetInternal()
        && parent.Base()->LastTxId == id.GetTxId();
    for (const auto& alterPath : {parent, path}) {
        auto checks = alterPath.Check();
        checks.NotUnderDomainUpgrade().IsAtLocalSchemeShard().IsResolved()
            .NotDeleted().NotUnderDeleting();
        if (!(indexAlteredByThisOperation && alterPath.Base()->PathId == parent.Base()->PathId)) {
            checks.NotUnderOperation();
        }
        if (!checks) {
            return {CreateReject(id, checks.GetStatus(), checks.GetError())};
        }
    }
    if ((!indexAlteredByThisOperation && context.SS->Indexes.at(parent.Base()->PathId)->AlterData)
        || context.SS->Tables.at(path.Base()->PathId)->AlterData)
    {
        return {CreateReject(id, NKikimrScheme::StatusMultipleModifications, "There's another index table Alter in flight")};
    }

    // The new index version was already created by the first impl table alter of this operation,
    // so this one only changes its own table.
    if (indexAlteredByThisOperation) {
        return {CreateAlterTable(id, tx)};
    }

    TVector<ISubOperation::TPtr> result;

    {
        auto tableIndexAltering = TransactionTemplate(parent.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpAlterTableIndex);
        tableIndexAltering.SetInternal(tx.GetInternal());
        auto alterIndex = tableIndexAltering.MutableAlterTableIndex();
        alterIndex->SetName(parent.LeafName());
        alterIndex->SetState(NKikimrSchemeOp::EIndexState::EIndexStateReady);

        result.push_back(CreateAlterTableIndex(NextPartId(id, result), tableIndexAltering));
    }

    result.push_back(CreateAlterTable(NextPartId(id, result), tx));


    return result;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
