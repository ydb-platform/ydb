#include "schemeshard__op_traits.h"
#include "schemeshard__operation_common.h"
#include "schemeshard__operation_create_table.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/core/base/subdomain.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/mind/hive/hive.h>
#include <ydb/core/protos/datashard_config.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/scheme/scheme_tabledefs.h>  // for IsAllowedKeyType

#include <util/generic/algorithm.h>
#include <util/generic/is_in.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

void PrepareScheme(NKikimrSchemeOp::TTableDescription& schema) {
    // Ignore column ids if they were passed by user!
    for (auto& col : *schema.MutableColumns()) {
        col.ClearId();
    }
    schema.ClearKeyColumnIds();
}

bool CheckColumnConstraints(const NKikimrSchemeOp::TTableDescription& desc, TString& errMsg) {
    THashSet<TString> keyColumns(desc.GetKeyColumnNames().begin(), desc.GetKeyColumnNames().end());
    THashSet<TString> sequenceColumns;
    for (const auto& column : desc.GetColumns()) {
        if (column.HasDefaultFromSequence()) {
            sequenceColumns.insert(column.GetName());
        }
    }

    for (const auto& column : desc.GetColumns()) {
        if (const auto& expression = column.GetDefaultFromExpression();
            column.HasDefaultFromExpression() && expression.GetStored() && !expression.GetWritable())
        {
            for (const auto& dependency : expression.GetDependencyColumnNames()) {
                if (sequenceColumns.contains(dependency)) {
                    errMsg = TStringBuilder() << "STORED generated column '" << column.GetName()
                        << "' cannot depend on Serial column '" << dependency << "'";
                    return false;
                }
            }
        }

        const auto& type = column.GetType();
        if (type == "Uuid") {
            if (!AppData()->FeatureFlags.GetEnableUuidAsPrimaryKey() && keyColumns.contains(column.GetName())) {
                errMsg = TStringBuilder() << "Uuid as primary key is forbiden by configuration: " << column.GetName();
                return false;
            }
        }

        if (column.GetNotNull()) {
            bool isPrimaryKey = keyColumns.contains(column.GetName());

            if (isPrimaryKey && !AppData()->FeatureFlags.GetEnableNotNullColumns()) {
                errMsg = TStringBuilder() << "It is not allowed to create not null pk: " << column.GetName();
                return false;
            }

            if (!isPrimaryKey && !AppData()->FeatureFlags.GetEnableNotNullDataColumns()) {
                errMsg = TStringBuilder() << "It is not allowed to create not null data column: " << column.GetName();
                return false;
            }
        }
    }

    return true;
}

void AllowBackupSystemColumnNames(NKikimrSchemeOp::TTableDescription& schema, TStringBuf workingDir,
        const TString& domainPath) {
    if (workingDir.StartsWith(JoinPath({domainPath, ".backups/collections"}))) {
        schema.SetSystemColumnNamesAllowed(true);
    }
}

bool InitPartitioning(const NKikimrSchemeOp::TTableDescription& op,
                      const NScheme::TTypeRegistry* typeRegistry,
                      const TVector<ui32>& keyColIds,
                      const TVector<NScheme::TTypeInfo>& keyColTypeIds,
                      TString& errStr,
                      TVector<TTableShardInfo>& partitions)
{
    ui32 partitionCount = 1;
    if (op.HasUniformPartitionsCount()) {
        partitionCount = op.GetUniformPartitionsCount();
    } else {
        partitionCount = op.SplitBoundarySize() + 1;
    }

    if (partitionCount == 0) {
        errStr = Sprintf("Invalid table partition count specified: %u", partitionCount);
        return false;
    }

    TVector<TString> rangeEnds;
    if (op.HasUniformPartitionsCount()) {
        Y_ABORT_UNLESS(!keyColIds.empty());
        auto firstKeyColType = keyColTypeIds[0];
        if (!TSchemeShard::FillUniformPartitioning(rangeEnds, keyColIds.size(), firstKeyColType, partitionCount, typeRegistry, errStr)) {
            return false;
        }
    } else {
        if (!TSchemeShard::FillSplitPartitioning(rangeEnds, keyColTypeIds, op.GetSplitBoundary(), errStr)) {
            return false;
        }
    }

    for (ui32 i = 0; i < rangeEnds.size(); ++i) {
        partitions.emplace_back(InvalidShardIdx, rangeEnds[i]);
    }
    // Add end of last range
    partitions.emplace_back(InvalidShardIdx, TString());

    // Check that range ends are sorted in ascending order
    // Start from (NULL, NULL, .., NULL)
    // The parsed cells point directly into the source buffers
    // (partitions elements), which are alive and unmodified for the
    // whole scope of this check.
    TVector<TCell> prevKey(keyColTypeIds.size());
    TVector<TCell> key;
    for (ui32 i = 0; i < partitions.size(); ++i) {
        Y_ENSURE(TSerializedCellVec::TryParseCells(partitions[i].EndOfRange, key));
        if (CompareBorders<true, true>(prevKey, key, true, true, keyColTypeIds) >= 0) {
            errStr = Sprintf("Partition ranges are not sorted at index %u", i);
            return false;
        }
        prevKey.swap(key);
    }

    return true;
}

bool DoInitPartitioning(TTableInfo::TPtr tableInfo,
                        const NKikimrSchemeOp::TTableDescription& op,
                        const NScheme::TTypeRegistry* typeRegistry,
                        TString& errStr,
                        TVector<TTableShardInfo>& partitions)
{
    const TVector<ui32>& keyColIds = tableInfo->KeyColumnIds;
    if (keyColIds.size() == 0) {
        errStr = Sprintf("No key columns specified");
        return false;
    }

    TVector<NScheme::TTypeInfo> keyColTypeIds;
    for (ui32 ki : keyColIds) {
        auto type = tableInfo->Columns[ki].PType;

        if (!NKikimr::IsAllowedKeyType(type)) {
            errStr = Sprintf("Column %s has wrong key type %s",
                tableInfo->Columns[ki].Name.c_str(), NScheme::TypeName(type).c_str());
            return false;
        }

        keyColTypeIds.push_back(type);
    }

    if (!InitPartitioning(op, typeRegistry, keyColIds, keyColTypeIds, errStr, partitions)) {
        return false;
    }

    return true;
}

void ApplyPartitioning(TTxId txId,
                       const TPathId& pathId,
                       TTableInfo::TPtr tableInfo,
                       TTxState& txState,
                       const TChannelsBindings& bindedChannels,
                       TSchemeShard* ss,
                       TVector<TTableShardInfo>& partitions) {
    TShardInfo datashardInfo = TShardInfo::DataShardInfo(txId, pathId);
    datashardInfo.BindedChannels = bindedChannels;

    ui64 count = partitions.size();
    txState.Shards.reserve(count);
    for (ui64 i = 0; i < count; ++i) {
        auto idx = ss->RegisterShardInfo(datashardInfo);
        txState.Shards.emplace_back(idx, ETabletType::DataShard, TTxState::CreateParts);
        partitions[i].ShardIdx = idx;
    }

    ss->SetPartitioning(pathId, tableInfo, std::move(partitions));
}

std::optional<TString> InferDefaultPoolKind(const TStoragePools& storagePools, const NKikimrSchemeOp::TPartitionConfig& changes) {
    if (changes.HasChannelProfileId()) {
        return std::nullopt;
    }

    // Refuse to infer the default pool kind if any column family in the requested changes has a legacy Storage parameter
    for (const auto& changesFamily : changes.GetColumnFamilies()) {
        if (changesFamily.HasStorage()) {
            return std::nullopt;
        }
    }

    // If all pool kinds are the same in storagePools we can infer the one pool kind and use it in default StorageConfig
    std::optional<TString> result = std::nullopt;
    for (const auto& storagePool : storagePools) {
        if (!result) {
            result = storagePool.GetKind();
        } else if (*result != storagePool.GetKind()) {
            return std::nullopt;
        }
    }
    return result;
}

TTableInfo::TAlterDataPtr PrepareCreateTableSchema(TSchemeShard* ss, const TSubDomainInfo& domainInfo,
        NKikimrSchemeOp::TTableDescription& schema, const THashSet<TString>& localSequences,
        bool allowShadowData, bool disablePgCompatibility, NKikimrScheme::EStatus& status, TString& error) {
    PrepareScheme(schema);
    if (!CheckColumnConstraints(schema, error)) {
        status = NKikimrScheme::StatusPreconditionFailed;
        return nullptr;
    }

    const bool isServerless = ss->IsServerlessDomain(TPath::Init(ss->RootPathId(), ss));
    const auto defaultPoolKind = InferDefaultPoolKind(domainInfo.EffectiveStoragePools(), schema.GetPartitionConfig());
    const auto& flags = AppData()->FeatureFlags;
    const bool physicalBloomFilters = !flags.GetEnableLocalIndexAsSchemeObject();
    if (physicalBloomFilters) {
        for (const auto& prefix : schema.GetPartitionConfig().GetByKeyFilterPrefixes()) {
            if (prefix.GetPrefixLength() > static_cast<ui32>(schema.KeyColumnNamesSize())) {
                status = NKikimrScheme::StatusInvalidParameter;
                error = TStringBuilder() << "Invalid bloom filter prefix length " << prefix.GetPrefixLength()
                    << " for primary key with " << schema.KeyColumnNamesSize() << " columns";
                return nullptr;
            }
        }
    }

    NKikimrSchemeOp::TPartitionConfig compilationPartitionConfig;
    const bool tieringPolicySpecified = schema.GetPartitionConfig().HasTieringPolicy();
    if (!TPartitionConfigMerger::ApplyChanges(compilationPartitionConfig, TPartitionConfigMerger::DefaultConfig(AppData(), defaultPoolKind),
            schema.GetPartitionConfig(), schema.GetColumns(), AppData(), isServerless, error, physicalBloomFilters)
        || !TPartitionConfigMerger::VerifyCreateParams(compilationPartitionConfig, AppData(), allowShadowData, error)) {
        status = NKikimrScheme::StatusInvalidParameter;
        return nullptr;
    }
    schema.MutablePartitionConfig()->CopyFrom(compilationPartitionConfig);

    if (!schema.GetPartitionConfig().GetPartitioningPolicy().HasMinPartitionsCount()) {
        schema.MutablePartitionConfig()->MutablePartitioningPolicy()->SetMinPartitionsCount(TTableInfo::ShardsToCreate(schema));
    }

    const TTableInfo::TCreateAlterDataFeatureFlags featureFlags = {
        .EnableTablePgTypes = flags.GetEnableTablePgTypes(),
        .DisablePgCompatibility = disablePgCompatibility,
        .EnableTableDatetime64 = flags.GetEnableTableDatetime64(),
        .EnableParameterizedDecimal = flags.GetEnableParameterizedDecimal(),
        .EnableDetailedMetrics = flags.GetEnableDataShardDetailedMetrics(),
        .EnableColumnStatistics = flags.GetEnableColumnStatistics(),
        .EnableGeneratedStored = flags.GetEnableGeneratedStored(),
        .EnableGeneratedVirtual = flags.GetEnableGeneratedVirtual(),
        .EnableDataTiering = flags.GetEnableDataTiering(),
        .EnableDefaultFromExpression = flags.GetEnableDefaultFromExpression(),
    };
    auto alterData = TTableInfo::CreateAlterData(nullptr, schema, *AppData()->TypeRegistry, domainInfo.GetSchemeLimits(),
        domainInfo, featureFlags, error, localSequences, false, tieringPolicySpecified);
    if (!alterData) {
        status = NKikimrScheme::StatusSchemeError;
    }
    return alterData;
}

bool PrepareCreateTableStorage(TSchemeShard* ss, TPathId domainId, const TTableInfo::TPtr& tableInfo,
        TChannelsBindings& channelsBinding, NKikimrSchemeOp::TPartitionConfig& perShardConfig, TString& error) {
    if (ss->IsStorageConfigLogic(tableInfo)) {
        TVector<TStorageRoom> storageRooms;
        THashMap<ui32, ui32> familyRooms;
        storageRooms.emplace_back(0);
        if (!ss->GetBindingsRooms(domainId, tableInfo->PartitionConfig(), storageRooms, familyRooms, channelsBinding, error)) {
            error = TString("database doesn't have required storage pools to create tablet with storage config, details: ") + error;
            return false;
        }
        tableInfo->SetRoom(storageRooms[0]);

        for (const auto& room : storageRooms) {
            perShardConfig.AddStorageRooms()->CopyFrom(room);
        }
        for (const auto& familyRoom : familyRooms) {
            auto* protoFamily = perShardConfig.AddColumnFamilies();
            protoFamily->SetId(familyRoom.first);
            protoFamily->SetRoom(familyRoom.second);
        }
        return true;
    }

    return !ss->IsCompatibleChannelProfileLogic(domainId, tableInfo)
        || ss->GetChannelsBindings(domainId, tableInfo, channelsBinding, error);
}

void FillInitialHnswCentroid(const TSchemeShard& ss, TPathId tableId, TTxId txId,
        NKikimrTxDataShard::TFlatSchemeTransaction& tx)
{
    const auto& path = ss.PathsById.at(tableId);
    if (path->Name != NTableIndex::NKMeans::LevelTable) {
        return;
    }
    const auto indexIt = ss.Indexes.find(path->ParentPathId);
    if (indexIt == ss.Indexes.end()) {
        return;
    }
    const auto& indexPath = ss.PathsById.at(path->ParentPathId);
    const auto& basePath = ss.PathsById.at(indexPath->ParentPathId);
    if (indexPath->CreateTxId != txId || basePath->CreateTxId != txId) {
        // Online index builds populate their own level table.
        return;
    }
    const auto index = indexIt->second->AlterData ? indexIt->second->AlterData : indexIt->second;
    if (index->Type != NKikimrSchemeOp::EIndexTypeGlobalHnsw || index->IndexKeys.size() != 1) {
        return;
    }
    const auto& hnsw = std::get<NKikimrSchemeOp::THnswIndexDescription>(index->SpecializedIndexDescription);
    TString error;
    auto clusters = NKikimr::NKMeans::CreateClusters(
        NKikimr::NKMeans::MakeDistanceSettings(hnsw.GetSettings().settings()), 0, error);
    Y_ENSURE(clusters, error);
    tx.SetInitialHnswCentroid(clusters->GetEmptyRow());
}

class TConfigureParts: public TSubOperationState {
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
        YDB_LOG_INFO_CTX(context.Ctx, "");
        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"message", ev->Get()->Record.ShortDebugString()},
        );

         return NTableState::CollectProposeTransactionResults(OperationId, ev, context);
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateTable);

        NKikimrTxDataShard::TFlatSchemeTransaction txTemplate;
        context.SS->FillAsyncIndexInfo(txState->TargetPathId, txTemplate);
        FillInitialHnswCentroid(*context.SS, txState->TargetPathId, OperationId.GetTxId(), txTemplate);

        txState->ClearShardsInProgress();

        for (ui32 i = 0; i < txState->Shards.size(); ++i) {
            TShardIdx shardIdx = txState->Shards[i].Idx;
            TTabletId datashardId = context.SS->ShardInfos[shardIdx].TabletID;

            auto seqNo = context.SS->StartRound(*txState);

            YDB_LOG_DEBUG_CTX(context.Ctx, "ProgressState: Propose modify scheme on datashard",
                {"datashardId", datashardId},
                {"seqNo", seqNo},
            );

            NKikimrTxDataShard::TFlatSchemeTransaction tx(txTemplate);
            auto tableDesc = tx.MutableCreateTable();
            context.SS->FillSeqNo(tx, seqNo);
            context.SS->FillTableDescription(txState->TargetPathId, i, NEW_TABLE_ALTER_VERSION, tableDesc);

            auto event = context.SS->MakeDataShardProposal(txState->TargetPathId, OperationId, tx.SerializeAsString(), context.Ctx);
            if (const ui64 subDomainPathId = context.SS->ResolvePathIdForDomain(txState->TargetPathId).LocalPathId) {
                event->Record.SetSubDomainPathId(subDomainPathId);
            }

            YDB_LOG_DEBUG_CTX(context.Ctx, "ProgressState: Propose modify scheme on datashard",
                {"datashardId", datashardId},
                {"message", event->Record.ShortDebugString()},
            );

            context.OnComplete.BindMsgToPipe(OperationId, datashardId, shardIdx, event.Release());
        }

        txState->UpdateShardsInProgress();
        return false;
    }
};

class TPropose: public TSubOperationState {
    virtual const char* Name() const override final { return "TPropose"; }

private:
    TOperationId OperationId;

public:
    TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, TEvDataShard::TEvProposeTransactionResult::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        const auto& evRecord = ev->Get()->Record;

        YDB_LOG_INFO_CTX(context.Ctx, "");
        YDB_LOG_DEBUG_CTX(context.Ctx, "HandleReply TEvSchemaChanged triggered early",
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
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateTable);

        TPathId pathId = txState->TargetPathId;
        TPathElement::TPtr path = context.SS->PathsById.at(pathId);

        NIceDb::TNiceDb db(context.GetDB());

        path->StepCreated = step;
        context.SS->PersistCreateStep(db, pathId, step);

        TTableInfo::TPtr table = context.SS->Tables.at(pathId);
        Y_ABORT_UNLESS(table);
        table->AlterVersion = NEW_TABLE_ALTER_VERSION;

        if (table->IsTTLEnabled() && !context.SS->TTLEnabledTables.contains(pathId)) {
            context.SS->TTLEnabledTables[pathId] = table;
            context.SS->TabletCounters->Simple()[COUNTER_TTL_ENABLED_TABLE_COUNT].Add(1);

            const auto now = context.Ctx.Now();
            for (const auto& shard : table->GetPartitionStore() | std::views::values) {
                auto& lag = shard.LastCondEraseLag;
                Y_DEBUG_ABORT_UNLESS(!lag.Defined());

                lag = now - shard.LastCondErase;
                context.SS->TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].IncrementFor(lag->Seconds());
            }
        }
        context.SS->PersistTableCreated(db, pathId);

        if (table->PartitionsInShardIdxFormat) {
            context.SS->TabletCounters->Simple()[COUNTER_FORMAT_SHARDIDX_TABLE_COUNT].Add(1);
        } else {
            context.SS->TabletCounters->Simple()[COUNTER_FORMAT_POSITION_TABLE_COUNT].Add(1);
        }

        auto parentDir = context.SS->PathsById.at(path->ParentPathId);
        if (parentDir->IsDirectory() || parentDir->IsDomainRoot()) {
            ++parentDir->DirAlterVersion;
            context.SS->PersistPathDirAlterVersion(db, parentDir);
        }
        context.SS->ClearDescribePathCaches(parentDir);
        context.OnComplete.PublishToSchemeBoard(OperationId, parentDir->PathId);

        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, path->PathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::ProposedWaitParts);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateTable);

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

using NTableState::TCreateTableError;

std::optional<TCreateTableError> CheckCreateTableEnabled() {
    if (AppData()->DataShardConfig.GetDisabledOnSchemeShard()) {
        return TCreateTableError{NKikimrScheme::StatusPreconditionFailed, "OLTP schema operations are not supported"};
    }
    return std::nullopt;
}

struct TCreateTableOptions {
    bool IsIndexTable;
    bool AllowShadowData = false;
    bool AllowPgForBackup = false;
    bool CheckIndexPgCompatibility = false;
};

// Prepare all schema-dependent state before allocating any paths or shards.
struct TPreparedTable {
    TTableInfo::TPtr TableInfo;
    TVector<TTableShardInfo> Partitions;
    TChannelsBindings ChannelsBinding;
    NKikimrSchemeOp::TPartitionConfig PerShardConfig;
    TUserAttributes::TPtr UserAttrs;

    std::optional<TCreateTableError> Prepare(TSchemeShard* ss, const TPath& parentPath,
            const TTxTransaction& tx, const THashSet<TString>& localSequences, const TCreateTableOptions& options) {
        auto schema = tx.GetCreateTable();
        AllowBackupSystemColumnNames(schema, tx.GetWorkingDir(), parentPath.GetDomainPathString());

        if (schema.GetIsBackup()) {
            return TCreateTableError{NKikimrScheme::StatusInvalidParameter, "Cannot create table with explicit 'IsBackup' property"};
        }

        if (schema.HasDetailedMetricsSettings()) {
            // Do not allow changing detailed metrics settings without the feature flag
            if (!AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics()) {
                return TCreateTableError{NKikimrScheme::StatusInvalidParameter,
                    "The detailed metrics settings are specified in the request, "
                    "but the detailed metrics feature is disabled by the corresponding "
                    "feature flag (EnableDataShardDetailedMetrics)"};
            }

            TString errorString;

            // Make sure the detailed metrics settings are valid (correct metrics level etc)
            if (!ValidateTableDetailedMetricsSettings(
                true /* forCreate */,
                schema.GetDetailedMetricsSettings(),
                errorString
            )) {
                return TCreateTableError{NKikimrScheme::StatusInvalidParameter, errorString};
            }
        }

        if (options.IsIndexTable && schema.HasTTLSettings()) {
            return TCreateTableError{NKikimrScheme::StatusInvalidParameter, "TTL on index table is not supported"};
        }

        auto domainInfo = parentPath.DomainInfo();
        bool transactionSupport = domainInfo->IsSupportTransactions();
        if (domainInfo->GetAlter()) {
            TPathId domainPathId = parentPath.GetPathIdForDomain();
            Y_ABORT_UNLESS(ss->PathsById.contains(domainPathId));
            TPathElement::TPtr domain = ss->PathsById.at(domainPathId);
            Y_ABORT_UNLESS(domain->PlannedToCreate() || domain->HasActiveChanges());

            transactionSupport |= domainInfo->GetAlter()->IsSupportTransactions();
        }
        if (!transactionSupport) {
            return TCreateTableError{NKikimrScheme::StatusNameConflict, "Inclusive subDomain do not support shared transactions"};
        }

        const bool allowShadowData = options.AllowShadowData || AppData()->AllowShadowDataInSchemeShardForTests;
        const bool disablePgCompatibility = !options.AllowPgForBackup && AppData()->FeatureFlags.GetDisablePgCompatibility();
        NKikimrScheme::EStatus status;
        TString errStr;
        auto alterData = PrepareCreateTableSchema(ss, *domainInfo, schema, localSequences,
            allowShadowData, disablePgCompatibility && !options.CheckIndexPgCompatibility, status, errStr);
        if (!alterData) {
            return TCreateTableError{status, errStr};
        }

        if (disablePgCompatibility && options.CheckIndexPgCompatibility) {
            const auto& indexInfo = *ss->Indexes.at(parentPath.Base()->PathId);
            const auto& index = indexInfo.AlterData ? *indexInfo.AlterData : indexInfo;
            const auto& baseTable = *ss->Tables.at(parentPath.Parent().Base()->PathId);
            for (const auto& [_, column] : alterData->Columns) {
                if (column.PType.GetTypeId() != NScheme::NTypeIds::Pg) {
                    continue;
                }
                const bool inheritedKey = AnyOf(baseTable.KeyColumnIds, [&](ui32 keyId) {
                    const auto& key = baseTable.Columns.at(keyId);
                    return key.Name == column.Name && key.PType == column.PType && key.PTypeMod == column.PTypeMod;
                });
                if (!inheritedKey || IsIn(index.IndexKeys, column.Name) || IsIn(index.IndexDataColumns, column.Name)) {
                    return TCreateTableError{NKikimrScheme::StatusSchemeError,
                        TStringBuilder() << "PostgreSQL compatibility is disabled for index column '" << column.Name << "'"};
                }
            }
        }

        TableInfo = new TTableInfo(std::move(*alterData));
        alterData.Reset();

        if (AppData()->FeatureFlags.GetEnableTablePartitionsFormatShardIdx() && AppData()->FeatureFlags.GetEnableTablePartitionsFormatShardIdxByDefault()) {
            TableInfo->PartitionsInShardIdxFormat = true;
        }

        if (!DoInitPartitioning(TableInfo, schema, AppData()->TypeRegistry, errStr, Partitions)) {
            return TCreateTableError{NKikimrScheme::StatusSchemeError, errStr};
        }
        Y_ABORT_UNLESS(TTableInfo::ShardsToCreate(schema) == Partitions.size());

        if (!PrepareCreateTableStorage(ss, parentPath.GetPathIdForDomain(), TableInfo, ChannelsBinding, PerShardConfig, errStr)) {
            return TCreateTableError{NKikimrScheme::StatusInvalidParameter, errStr};
        }

        if (!ss->CheckApplyIf(tx, errStr)) {
            return TCreateTableError{NKikimrScheme::StatusPreconditionFailed, errStr};
        }

        UserAttrs = new TUserAttributes(1);
        const auto& userAttrsDetails = tx.GetAlterUserAttributes();
        if (!UserAttrs->ApplyPatch(EUserAttributesOp::CreateTable, userAttrsDetails, errStr) ||
            !UserAttrs->CheckLimits(errStr))
        {
            return TCreateTableError{NKikimrScheme::StatusInvalidParameter, errStr};
        }

        return std::nullopt;
    }
};

class TCreateTable: public TSubOperation {
    virtual const char* Name() const override final { return "TCreateTable"; }

    bool AllowShadowData = false;
    bool AllowPgForBackup = false;
    THashSet<TString> LocalSequences;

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

    void SetAllowPgForBackup(bool allowPgForBackup) {
        AllowPgForBackup = allowPgForBackup;
    }

    void SetLocalSequences(const THashSet<TString>& localSequences) {
        LocalSequences = localSequences;
    }

    THolder<TProposeResponse> Propose(const TString& owner, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const auto acceptExisted = !Transaction.GetFailOnExist();
        const auto& schema = Transaction.GetCreateTable();

        const TString& parentPathStr = Transaction.GetWorkingDir();
        const TString& name = schema.GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
        );

        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
            {"schema", schema.ShortDebugString()},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        if (auto error = CheckCreateTableEnabled()) {
            result->SetError(error->Status, error->Message);
            return result;
        }

        NSchemeShard::TPath parentPath = NSchemeShard::TPath::Resolve(parentPathStr, context.SS);
        {
            NSchemeShard::TPath::TChecker checks = parentPath.Check();
            checks
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .FailOnRestrictedCreateInTempZone(Transaction.GetAllowCreateInTempDir());

            if (checks) {
                if (parentPath.Base()->IsTableIndex()) {
                    checks.IsInsideTableIndexPath();
                    // Not build index impl tables can be created only as part of create index
                    // build index impl tables created multiple times during index construction
                    // Internal operations (e.g. rebuild index) are allowed to create impl tables
                    if (!NTableIndex::IsBuildImplTable(name) && !Transaction.GetInternal()) {
                        checks
                            .IsUnderCreating(NKikimrScheme::StatusNameConflict)
                            .IsUnderTheSameOperation(OperationId.GetTxId());
                    }
                } else if (!Transaction.GetAllowAccessToPrivatePaths()) {
                    checks.IsCommonSensePath()
                          .IsLikeDirectory();
                }
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        ui32 shardsToCreate = TTableInfo::ShardsToCreate(schema);
        const TString acl = Transaction.GetModifyACL().GetDiffACL();

        NSchemeShard::TPath dstPath = parentPath.Child(name);
        {
            NSchemeShard::TPath::TChecker checks = dstPath.Check();
            checks.IsAtLocalSchemeShard();
            if (dstPath.IsResolved()) {
                checks
                    .IsResolved()
                    .NotUnderDeleting()
                    .FailOnExist(TPathElement::EPathType::EPathTypeTable, acceptExisted);
            } else {
                checks
                    .NotEmpty()
                    .NotResolved();
            }

            if (checks) {
                if (!parentPath.Base()->IsTableIndex()) {
                    checks.DepthLimit();
                }

                checks
                    .IsValidLeafName(context.UserToken.Get())
                    .PathsLimit()
                    .DirChildrenLimit()
                    .IsValidACL(acl);

                if (!Transaction.GetInternal()) {
                    checks
                        .ShardsLimit(shardsToCreate)
                        .PathShardsLimit(shardsToCreate);
                }
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (dstPath.IsResolved()) {
                    result->SetPathCreateTxId(ui64(dstPath.Base()->CreateTxId));
                    result->SetPathId(dstPath.Base()->PathId.LocalPathId);
                }
                return result;
            }
        }

        const bool checkIndexPgCompatibility = parentPath.Base()->IsTableIndex()
            && (Transaction.GetInternal() || (context.IsAllowedPrivateTables
                && Transaction.GetOperationType() == NKikimrSchemeOp::ESchemeOpInitiateBuildIndexImplTable));
        TPreparedTable prepared;
        if (auto error = prepared.Prepare(context.SS, parentPath, Transaction, LocalSequences, {
                .IsIndexTable = parentPath.Base()->IsTableIndex(),
                .AllowShadowData = AllowShadowData,
                .AllowPgForBackup = AllowPgForBackup,
                .CheckIndexPgCompatibility = checkIndexPgCompatibility,
            })) {
            result->SetError(error->Status, error->Message);
            return result;
        }

        auto& [tableInfo, partitions, channelsBinding, perShardConfig, userAttrs] = prepared;
        const bool storePerShardConfig = perShardConfig.StorageRoomsSize() != 0;

        dstPath.MaterializeLeaf(owner);
        result->SetPathId(dstPath.Base()->PathId.LocalPathId);

        TPathElement::TPtr newTable = dstPath.Base();
        newTable->CreateTxId = OperationId.GetTxId();
        newTable->LastTxId = OperationId.GetTxId();
        newTable->PathState = TPathElement::EPathState::EPathStateCreate;
        newTable->PathType = TPathElement::EPathType::EPathTypeTable;
        newTable->UserAttrs->AlterData = userAttrs;

        NIceDb::TNiceDb db(context.GetDB());

        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxCreateTable, newTable->PathId);

        ApplyPartitioning(OperationId.GetTxId(), newTable->PathId, tableInfo, txState, channelsBinding, context.SS, partitions);

        Y_ABORT_UNLESS(tableInfo->GetPartitions().back()->EndOfRange.empty(), "End of last range must be +INF");

        if (tableInfo->IsAsyncReplica()) {
            newTable->SetAsyncReplica(true);
        }

        if (tableInfo->IsIncrementalRestoreTable()) {
            newTable->SetIncrementalRestoreTable();
        }

        context.SS->Tables.Set(newTable->PathId, tableInfo);
        context.SS->TabletCounters->Simple()[COUNTER_TABLE_COUNT].Add(1);

        if ((parentPath.Base()->IsDirectory() || parentPath.Base()->IsDomainRoot()) && parentPath.Base()->HasActiveChanges()) {
            TTxId parentTxId = parentPath.Base()->PlannedToCreate() ? parentPath.Base()->CreateTxId : parentPath.Base()->LastTxId;
            context.OnComplete.Dependence(parentTxId, OperationId.GetTxId());
        }

        context.SS->ChangeTxState(db, OperationId, TTxState::CreateParts);
        context.OnComplete.ActivateTx(OperationId);

        context.SS->ApplyAndPersistUserAttrs(db, newTable->PathId);

        if (!acl.empty()) {
            newTable->ApplyACL(acl);
        }
        context.SS->PersistPath(db, newTable->PathId);
        context.SS->PersistTable(db, newTable->PathId);
        context.SS->PersistTxState(db, OperationId);

        context.SS->PersistUpdateNextPathId(db);
        context.SS->PersistUpdateNextShardIdx(db);
        // Persist new shards info
        for (const auto& shardIdx : tableInfo->GetPartitionStore() | std::views::keys) {
            Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shardIdx), "shard info is set before");
            auto tabletType = context.SS->ShardInfos[shardIdx].TabletType;
            const auto& bindedChannels = context.SS->ShardInfos[shardIdx].BindedChannels;
            context.SS->PersistShardMapping(db, shardIdx, InvalidTabletId, newTable->PathId, OperationId.GetTxId(), tabletType);
            context.SS->PersistChannelsBinding(db, shardIdx, bindedChannels);

            if (storePerShardConfig) {
                tableInfo->PerShardPartitionConfig[shardIdx].CopyFrom(perShardConfig);
                context.SS->PersistAddTableShardPartitionConfig(db, shardIdx, perShardConfig);
            }
        }

        if (parentPath.Base()->IsDirectory() || parentPath.Base()->IsDomainRoot()) {
            ++parentPath.Base()->DirAlterVersion;
            context.SS->PersistPathDirAlterVersion(db, parentPath.Base());
        }
        context.SS->ClearDescribePathCaches(parentPath.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, parentPath.Base()->PathId);

        context.SS->ClearDescribePathCaches(dstPath.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, dstPath.Base()->PathId);

        Y_ABORT_UNLESS(shardsToCreate == txState.Shards.size());
        dstPath.DomainInfo()->IncPathsInside(context.SS);
        dstPath.DomainInfo()->AddInternalShards(txState, context.SS);

        dstPath.Base()->IncShardsInside(shardsToCreate);
        IncAliveChildrenDirect(OperationId, parentPath, context); // for correct discard of ChildrenExist prop

        YDB_LOG_TRACE_CTX(context.Ctx, "TCreateTable Propose creating new table",
            {"path", dstPath.PathString()},
            {"pathId", newTable->PathId},
            {"tx", Transaction.DebugString()},
        );

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TCreateTable");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TCreateTable AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

using TTag = TSchemeTxTraits<NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable>;

namespace NOperation {

template <>
std::optional<TString> GetTargetName<TTag>(
    TTag,
    const TTxTransaction& tx)
{
    if (tx.GetCreateTable().HasCopyFromTable()) {
        return std::nullopt;
    }
    return tx.GetCreateTable().GetName();
}

template <>
bool SetName<TTag>(
    TTag,
    TTxTransaction& tx,
    const TString& name)
{
    tx.MutableCreateTable()->SetName(name);
    return true;
}

} // namespace NOperation

std::optional<NTableState::TCreateTableError> NTableState::ValidateCreateTable(TSchemeShard* ss, const TPath& parentPath,
        const TTxTransaction& tx, const THashSet<TString>& localSequences, bool isIndexTable) {
    if (auto error = CheckCreateTableEnabled()) {
        return error;
    }
    TPreparedTable prepared;
    return prepared.Prepare(ss, parentPath, tx, localSequences, {.IsIndexTable = isIndexTable});
}

ISubOperation::TPtr CreateNewTable(TOperationId id, const TTxTransaction& tx, const THashSet<TString>& localSequences, bool allowPgForBackup) {
    auto obj = MakeSubOperation<TCreateTable>(id, tx);
    auto* table = static_cast<TCreateTable*>(obj.Get());
    table->SetLocalSequences(localSequences);
    table->SetAllowPgForBackup(allowPgForBackup);
    return obj;
}

ISubOperation::TPtr CreateNewTable(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TCreateTable>(id, state);
}

ISubOperation::TPtr CreateInitializeBuildIndexImplTable(TOperationId id, const TTxTransaction& tx, const THashSet<TString>& localSequences) {
    auto obj = MakeSubOperation<TCreateTable>(id, tx);
    TCreateTable *createTable = static_cast<TCreateTable*>(obj.Get());
    createTable->SetAllowShadowDataForBuildIndex();
    createTable->SetLocalSequences(localSequences);
    return obj;
}

ISubOperation::TPtr CreateInitializeBuildIndexImplTable(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    auto obj = MakeSubOperation<TCreateTable>(id, state);
    static_cast<TCreateTable*>(obj.Get())->SetAllowShadowDataForBuildIndex();
    return obj;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
