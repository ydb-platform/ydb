#include <ydb/core/tx/schemeshard/schemeshard__operation_common.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <algorithm>

namespace NKikimr::NSchemeShard {

using namespace NTableIndex;

namespace {

bool HasUnsupportedGlobalSyncRebuildMetadata(const TTableInfo& impl, const TPathElement& indexPath, const TPathElement& implPath) {
    if (impl.HasReplicationConfig()) {
        auto replication = impl.ReplicationConfig();
        if (replication.GetMode() != NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE) {
            return true;
        }
        replication.ClearMode();
        if (replication.ByteSizeLong() != 0) {
            return true;
        }
    }

    if (impl.HasIncrementalBackupConfig() || impl.HasTTLSettings() || impl.HasMultiColumnStatistics()) {
        return true;
    }

    const auto& config = impl.PartitionConfig();
    const auto& families = config.GetColumnFamilies();
    const bool hasCustomFamilies = std::any_of(families.begin(), families.end(), [](const auto& family) {
        return family.GetId() != 0 || (family.HasName() && family.GetName() != "default");
    });

    const bool hasTiering = config.TiersSize() || config.HasTieringPolicy();
    const bool hasBuildPolicy = config.GetShadowData() || config.GetCompactionPolicy().GetKeepEraseMarkers();
    if (hasTiering || hasCustomFamilies || hasBuildPolicy) {
        return true;
    }

    const bool hasUnexpectedChildren = indexPath.GetAliveChildren() != 1 || implPath.GetAliveChildren() != 0;
    const bool hasAcl = !indexPath.ACL.empty() || !implPath.ACL.empty();
    const bool hasUserAttrs = !indexPath.UserAttrs->Attrs.empty() || !implPath.UserAttrs->Attrs.empty();
    return hasUnexpectedChildren || hasAcl || hasUserAttrs || indexPath.Owner != implPath.Owner;
}

} // namespace

ISubOperation::TPtr CreateBuildColumn(TOperationId opId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCreateColumnBuild);

    if (!context.SS->EnableAddColumsWithDefaults) {
        return CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, "Adding columns with defaults is disabled");
    }

    const auto& op = tx.GetInitiateColumnBuild();

    const auto tablePath = TPath::Resolve(op.GetTable(), context.SS);
    {
        const auto checks = tablePath.Check();
        checks
            .IsAtLocalSchemeShard()
            .NotEmpty()
            .IsResolved()
            .NotDeleted()
            .IsTable()
            .NotUnderDeleting()
            .NotUnderOperation()
            .NotAsyncReplicaTable()
            .IsCommonSensePath();

        if (!checks) {
            return CreateReject(opId, checks.GetStatus(), checks.GetError());
        }
    }

    // altering version of the table.
    {
        auto outTx = TransactionTemplate(tablePath.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpInitiateBuildIndexMainTable);
        *outTx.MutableLockGuard() = tx.GetLockGuard();
        outTx.SetInternal(tx.GetInternal());

        auto& snapshot = *outTx.MutableInitiateBuildIndexMainTable();
        snapshot.SetTableName(tablePath.LeafName());

        return CreateInitializeBuildIndexMainTable(opId, outTx);
    }
}

TVector<ISubOperation::TPtr> CreateBuildIndex(TOperationId opId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCreateIndexBuild);

    const auto& op = tx.GetInitiateIndexBuild();
    NKikimrSchemeOp::TIndexCreationConfig indexDesc = op.GetIndex();
    const auto indexType = GetIndexType(indexDesc);
    const bool isOnlineRebuild = op.GetIsRebuild() && op.HasRebuildIndexName();
    const bool isInPlaceRebuild = op.GetIsRebuild() && !isOnlineRebuild;
    const bool isGlobalSyncRebuild = isOnlineRebuild && indexType == NKikimrSchemeOp::EIndexTypeGlobal;

    switch (indexType) {
        case NKikimrSchemeOp::EIndexTypeGlobal:
        case NKikimrSchemeOp::EIndexTypeGlobalAsync:
            // no feature flag, everything is fine
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalUnique:
            if (!context.SS->EnableAddUniqueIndex) {
                return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, "Adding a unique index to an existing table is disabled")};
            }
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
        case NKikimrSchemeOp::EIndexTypeGlobalHnsw: {
            if (indexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw && !context.SS->EnableHnswIndex) {
                return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed,
                    "HNSW index support is disabled (EnableHnswIndex)")};
            }
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance: {
            if (!context.SS->EnableFulltextIndex) {
                return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, "Fulltext index support is disabled")};
            }
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalJson:
        case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact: {
            if (!context.SS->EnableJsonIndex) {
                return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, "JSON index support is disabled")};
            }
            break;
        }
        default:
            return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, InvalidIndexType(indexDesc.GetType()))};
    }

    const bool isVectorIndex = indexType == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree || indexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw;
    if (op.GetIsRebuild() && !isVectorIndex && !(isGlobalSyncRebuild && tx.GetInternal())) {
        return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed,
            "REBUILD INDEX is only supported for online GLOBAL SYNC and vector indexes")};
    }

    const auto table = TPath::Resolve(op.GetTable(), context.SS);
    if (!table.IsResolved() || !table->IsTable()) {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter, "Index parent must be a table")};
    }

    auto tableInfo = context.SS->Tables.at(table.Base()->PathId);
    const TTableInfo* metricsSource = tableInfo.Get();
    const bool enableDetailedMetrics = AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics();
    const bool forReplication = op.GetForReplication();
    if (forReplication && (!tx.GetInternal() || !table.IsAsyncReplicaTable()
        || indexType != NKikimrSchemeOp::EIndexTypeGlobal || op.GetIsRebuild()))
    {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter,
            "Replication index creation requires an internal SYNC index on a replica")};
    }

    auto domainInfo = table.DomainInfo();

    if (isOnlineRebuild) {
        const auto source = table.Child(indexDesc.GetName());
        const auto checks = source.Check();
        checks.IsAtLocalSchemeShard()
            .IsResolved()
            .NotDeleted()
            .IsTableIndex()
            .NotUnderDeleting()
            .NotUnderOperation();
        if (!checks) {
            return {CreateReject(opId, checks.GetStatus(), checks.GetError())};
        }
        const auto& sourceIndex = context.SS->Indexes.at(source.Base()->PathId);
        if (sourceIndex->State != NKikimrSchemeOp::EIndexStateReady) {
            return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed, "REBUILD INDEX requires a Ready index")};
        }

        if (isGlobalSyncRebuild) {
            const auto& keys = indexDesc.GetKeyColumnNames();
            const auto& data = indexDesc.GetDataColumnNames();
            if (sourceIndex->Type != NKikimrSchemeOp::EIndexTypeGlobal ||
                !std::equal(keys.begin(), keys.end(), sourceIndex->IndexKeys.begin(), sourceIndex->IndexKeys.end()) ||
                !std::equal(data.begin(), data.end(), sourceIndex->IndexDataColumns.begin(), sourceIndex->IndexDataColumns.end()))
            {
                return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed,
                    "GLOBAL SYNC index definition changed before rebuild")};
            }

            const auto sourceImpl = source.Child(ImplTable);
            const auto implChecks = sourceImpl.Check();
            implChecks
                .IsResolved()
                .NotDeleted()
                .IsTable()
                .NotUnderDeleting()
                .NotUnderOperation();

            if (!implChecks) {
                return {CreateReject(opId, implChecks.GetStatus(), implChecks.GetError())};
            }

            const auto& impl = context.SS->Tables.at(sourceImpl.Base()->PathId);
            const auto& sourceConfig = impl->PartitionConfig();
            if (sourceConfig.GetFreezeState() == NKikimrSchemeOp::EFreezeState::Freeze) {
                return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed,
                    "REBUILD INDEX cannot replace a frozen implementation table")};
            }
            if (tableInfo->IsAsyncReplica() || HasUnsupportedGlobalSyncRebuildMetadata(*impl, *source.Base(), *sourceImpl.Base())) {
                return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed,
                    "GLOBAL SYNC index has unsupported implementation table metadata for rebuild")};
            }
            if (impl->HasDetailedMetricsSettings() && !enableDetailedMetrics) {
                return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed,
                    "Cannot preserve index detailed metrics settings while EnableDataShardDetailedMetrics is disabled")};
            }
            metricsSource = impl.Get();

            // Preserve the live index's partition policy, storage settings and split boundaries.
            indexDesc.ClearIndexImplTableDescriptions();
            auto& desc = *indexDesc.AddIndexImplTableDescriptions();
            if (impl->HasReplicationConfig()) {
                *desc.MutableReplicationConfig() = impl->ReplicationConfig();
            }
            auto& replacementConfig = *desc.MutablePartitionConfig();
            replacementConfig = sourceConfig;
            replacementConfig.ClearFreezeState();
            replacementConfig.ClearStorageRooms();
            TPartitionConfigMerger::DeduplicateColumnFamiliesById(replacementConfig);

            const auto& partitions = impl->GetPartitions();
            for (size_t i = 1; i < partitions.size(); ++i) {
                desc.AddSplitBoundary()->SetSerializedKeyPrefix(partitions[i - 1]->EndOfRange);
            }
        }

        indexDesc.SetName(op.GetRebuildIndexName());
    }

    auto counts = GetIndexObjectCounts(indexDesc);
    if (counts.SequenceCount > 0 && domainInfo->GetSequenceShards().empty()) {
        ++counts.IndexTableShards;
    }

    const auto index = table.Child(indexDesc.GetName());
    if (isInPlaceRebuild) {
        const auto checks = index.Check();
        checks
            .IsAtLocalSchemeShard()
            .IsResolved()
            .NotDeleted()
            .NotUnderDeleting()
            .NotUnderOperation();

        if (!checks) {
            return {CreateReject(opId, checks.GetStatus(), checks.GetError())};
        }
    } else {
        const auto checks = index.Check();
        checks
            .IsAtLocalSchemeShard();

        if (index.IsResolved()) {
            checks
                .IsResolved()
                .NotUnderDeleting()
                .FailOnExist(TPathElement::EPathType::EPathTypeTableIndex, false);
        } else {
            checks
                .NotEmpty()
                .NotResolved();
        }

        if (!isOnlineRebuild || !tx.GetInternal()) {
            checks.IsValidLeafName(context.UserToken.Get());
        }
        checks.PathsLimit(1 + counts.IndexTableCount + counts.SequenceCount)
            .DirChildrenLimit();

        if (!tx.GetInternal() || isGlobalSyncRebuild) {
            checks
                .ShardsLimit(counts.IndexTableShards)
                .PathShardsLimit(counts.ShardsPerPath);
        }

        if (!checks) {
            return {CreateReject(opId, checks.GetStatus(), checks.GetError())};
        }
    }

    if (!op.GetIsRebuild()) {
        const ui64 aliveIndices = context.SS->GetAliveChildren(table.Base(), NKikimrSchemeOp::EPathTypeTableIndex);
        if (aliveIndices + 1 > domainInfo->GetSchemeLimits().MaxTableIndices) {
            return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed, TStringBuilder()
                << "indexes count has reached maximum value in the table"
                << ", children limit for dir in domain: " << domainInfo->GetSchemeLimits().MaxTableIndices
                << ", intention to create new children: " << aliveIndices + 1)};
        }
    }

    TString errStr;
    if (!isInPlaceRebuild) {
        if (!NTableIndex::MaybeEnableFulltextRowIdMode(tableInfo, table.Base()->GetChildren(), context.SS->Indexes.AsMap(), indexDesc, errStr)) {
            return {CreateReject(opId, NKikimrScheme::EStatus::StatusInvalidParameter, errStr)};
        }
    }

    NTableIndex::TTableColumns implTableColumns;
    NKikimrScheme::EStatus status;
    if (!NTableIndex::CommonCheck(tableInfo, indexDesc, domainInfo->GetSchemeLimits(), false, implTableColumns, status, errStr)) {
        return {CreateReject(opId, status, errStr)};
    }

    TVector<ISubOperation::TPtr> result;

    if (isInPlaceRebuild) {
        // For rebuild: set existing index to NotReady. Impl table drop and recreation
        // is handled in the build state machine after Initiating completes.
        auto outTx = TransactionTemplate(table.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpAlterTableIndex);
        *outTx.MutableLockGuard() = tx.GetLockGuard();
        outTx.SetInternal(tx.GetInternal());
        auto alterIndex = outTx.MutableAlterTableIndex();
        alterIndex->SetName(index.LeafName());
        alterIndex->SetState(isVectorIndex
            ? NKikimrSchemeOp::EIndexStateNotReady
            : NKikimrSchemeOp::EIndexStateWriteOnly);
        if (indexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
            *alterIndex->MutableHnswIndexDescription() = indexDesc.GetHnswIndexDescription();
        }
        // Update key columns and data columns (may change during rebuild, e.g. non-prefixed to prefixed)
        *alterIndex->MutableKeyColumnNames() = indexDesc.GetKeyColumnNames();
        *alterIndex->MutableDataColumnNames() = indexDesc.GetDataColumnNames();

        result.push_back(CreateAlterTableIndex(NextPartId(opId, result), outTx));
    } else {
        // For new build: create the index in NotReady state until the data is built and
        // the main table snapshot for the delta scan is taken. Vector indexes are
        // switched to WriteOnly by PrepareVectorIndex; other indexes are visible for
        // writes during the whole build, as before.
        auto outTx = TransactionTemplate(table.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpCreateTableIndex);
        *outTx.MutableLockGuard() = tx.GetLockGuard();
        outTx.MutableCreateTableIndex()->CopyFrom(indexDesc);
        outTx.MutableCreateTableIndex()->SetType(indexType);
        outTx.MutableCreateTableIndex()->SetState(isVectorIndex
            ? NKikimrSchemeOp::EIndexStateNotReady
            : NKikimrSchemeOp::EIndexStateWriteOnly);
        outTx.SetInternal(tx.GetInternal());

        result.push_back(CreateNewTableIndex(NextPartId(opId, result), outTx));
    }

    {
        auto outTx = TransactionTemplate(table.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpInitiateBuildIndexMainTable);
        *outTx.MutableLockGuard() = tx.GetLockGuard();
        outTx.SetInternal(tx.GetInternal());

        auto& snapshot = *outTx.MutableInitiateBuildIndexMainTable();
        snapshot.SetTableName(table.LeafName());

        result.push_back(CreateInitializeBuildIndexMainTable(NextPartId(opId, result), outTx));
    }

    // For rebuild, skip impl table creation - existing impl tables will be reused.
    // The build state machine will handle dropping old data and filling new data.
    if (isInPlaceRebuild) {
        return result;
    }

    auto createImplTable = [&](NKikimrSchemeOp::TTableDescription&& implTableDesc, const THashSet<TString>& localSequences = {}) {
        // A rebuild retains the live implementation's setting. New indexes inherit it from the base table.
        if (enableDetailedMetrics && metricsSource->HasDetailedMetricsSettings()) {
            *implTableDesc.MutableDetailedMetricsSettings()->MutableConfigured() = metricsSource->GetDetailedMetricsSettings();
        }

        // Only the posting table is written incrementally (by the build, the delta scan
        // and KQP in WriteOnly), so only it needs a shadow copy published at the end.
        // Level and prefix tables are read-only for KQP and must be visible during
        // WriteOnly, so they are written directly to the user table.
        const bool needShadow = !isVectorIndex || implTableDesc.GetName() == NTableIndex::NKMeans::PostingTable;
        if (!forReplication && needShadow && (indexType != NKikimrSchemeOp::EIndexTypeGlobalUnique ||
            context.SS->EnableOnlineAddUniqueIndex))
        {
            implTableDesc.MutablePartitionConfig()->SetShadowData(true);
        }
        if (isVectorIndex) {
            implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(needShadow);
        }

        auto outTx = TransactionTemplate(index.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpInitiateBuildIndexImplTable);
        *outTx.MutableCreateTable() = std::move(implTableDesc);
        outTx.SetInternal(tx.GetInternal());

        // Index tables with independent replication targets get the replica config even when they
        // are populated by the builder during bootstrap import.
        if (forReplication || (!isGlobalSyncRebuild && tableInfo->IsImportingReplica()
            && NTableIndex::HasReplicatedImplTables(indexType)))
        {
            *outTx.MutableCreateTable()->MutableReplicationConfig() = tableInfo->ReplicationConfig();
        }

        if (forReplication) {
            outTx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateTable);
            return CreateNewTable(NextPartId(opId, result), outTx, localSequences);
        }

        return CreateInitializeBuildIndexImplTable(NextPartId(opId, result), outTx, localSequences);
    };

    switch (indexType) {
        case NKikimrSchemeOp::EIndexTypeGlobal:
        case NKikimrSchemeOp::EIndexTypeGlobalAsync:
        case NKikimrSchemeOp::EIndexTypeGlobalUnique: {
            NKikimrSchemeOp::TTableDescription indexTableDesc;
            // TODO After IndexImplTableDescriptions are persisted, this should be replaced with Y_ABORT_UNLESS
            if (indexDesc.IndexImplTableDescriptionsSize() == 1) {
                indexTableDesc = indexDesc.GetIndexImplTableDescriptions(0);
            }
            const auto uniqueKeySize = indexType == NKikimrSchemeOp::EIndexTypeGlobalUnique
                ? indexDesc.GetKeyColumnNames().size() : 0;
            auto implTableDesc = CalcImplTableDesc(tableInfo, implTableColumns, indexTableDesc, uniqueKeySize);
            if (isGlobalSyncRebuild) {
                *implTableDesc.MutablePartitionConfig() = indexTableDesc.GetPartitionConfig();
            }
            // Replica indexes receive scan rows through CDC without shadow data,
            // so they do not need the temporary tombstone-retention build policy.
            implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(!forReplication);
            result.push_back(createImplTable(std::move(implTableDesc)));
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
        case NKikimrSchemeOp::EIndexTypeGlobalHnsw: {
            const bool prefixVectorIndex = indexDesc.GetKeyColumnNames().size() > 1;
            NKikimrSchemeOp::TTableDescription indexLevelTableDesc, indexPostingTableDesc, indexPrefixTableDesc;
            // TODO After IndexImplTableDescriptions are persisted, this should be replaced with Y_ABORT_UNLESS
            if (indexDesc.IndexImplTableDescriptionsSize() == 2 + prefixVectorIndex) {
                indexLevelTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NKMeans::LevelTablePosition);
                indexPostingTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NKMeans::PostingTablePosition);
                if (prefixVectorIndex) {
                    indexPrefixTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NKMeans::PrefixTablePosition);
                }
            }
            THashSet<TString> indexDataColumns{indexDesc.GetDataColumnNames().begin(), indexDesc.GetDataColumnNames().end()};
            // HNSW ranks candidates using the posting-table embedding.
            if (indexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
                const auto indexColumns = NTableIndex::ExtractInfo(indexDesc);
                Y_ENSURE(!indexColumns.KeyColumns.empty());
                indexDataColumns.insert(indexColumns.KeyColumns.back());
            }
            auto level = CalcVectorKmeansTreeLevelImplTableDesc(tableInfo->PartitionConfig(), indexLevelTableDesc);
            auto posting = CalcVectorKmeansTreePostingImplTableDesc(tableInfo, tableInfo->PartitionConfig(), indexDataColumns, indexPostingTableDesc);
            if (indexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw && !prefixVectorIndex && !forReplication) {
                ConfigureHnswPostingPartitions(tableInfo, indexDesc.GetHnswIndexDescription().GetSettings(),
                    GetHnswPostingPartitionLimit(*domainInfo, level), posting);
            }
            result.push_back(createImplTable(std::move(level)));
            result.push_back(createImplTable(std::move(posting)));
            if (prefixVectorIndex) {
                const THashSet<TString> prefixColumns{indexDesc.GetKeyColumnNames().begin(), indexDesc.GetKeyColumnNames().end() - 1};
                result.push_back(createImplTable(CalcVectorKmeansTreePrefixImplTableDesc(
                    prefixColumns, tableInfo, tableInfo->PartitionConfig(), implTableColumns, indexPrefixTableDesc),
                    THashSet<TString>{NTableIndex::NKMeans::IdColumnSequence}));
                auto outTx = TransactionTemplate(index.PathString() + "/" + NTableIndex::NKMeans::PrefixTable, NKikimrSchemeOp::EOperationType::ESchemeOpCreateSequence);
                outTx.MutableSequence()->SetName(NTableIndex::NKMeans::IdColumnSequence);
                outTx.SetInternal(tx.GetInternal());
                result.push_back(CreateNewSequence(NextPartId(opId, result), outTx));
            }
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance: {
            NKikimrSchemeOp::TTableDescription indexTableDesc, docsTableDesc, dictTableDesc, statsTableDesc;
            if (indexType == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance) {
                if (indexDesc.IndexImplTableDescriptionsSize() == 4) {
                    dictTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DictTablePosition);
                    docsTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DocsTablePosition);
                    statsTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NFulltext::StatsTablePosition);
                    indexTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NFulltext::PostingTablePosition);
                }
            } else if (indexDesc.IndexImplTableDescriptionsSize() == 1) {
                indexTableDesc = indexDesc.GetIndexImplTableDescriptions(0);
            }

            auto prefixColumns = NTableIndex::GetFulltextPrefixColumns(indexDesc.GetKeyColumnNames());
            auto implTableDesc = CalcFulltextCompactImplTableDesc(tableInfo, tableInfo->PartitionConfig(),
                indexTableDesc, &indexDesc.GetFulltextIndexDescription(), indexType, prefixColumns, false);
            implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(true);
            // Set index table partitions to at least the same number of partitions at the main table
            if (!indexTableDesc.GetPartitionConfig().HasPartitioningPolicy()) {
                auto& policy = *implTableDesc.MutablePartitionConfig()->MutablePartitioningPolicy();
                const auto maxShardsInPath = table.DomainInfo()->GetSchemeLimits().MaxShardsInPath;
                ui32 fulltextShards = tableInfo->GetPartitionStore().size();
                if (fulltextShards > maxShardsInPath) {
                    fulltextShards = maxShardsInPath;
                }
                policy.SetMinPartitionsCount(fulltextShards);
            }
            result.push_back(createImplTable(std::move(implTableDesc),
                THashSet<TString>{NTableIndex::NFulltext::GenSequence}));

            auto outTx = TransactionTemplate(
                index.PathString() + "/" + NTableIndex::ImplTable,
                NKikimrSchemeOp::EOperationType::ESchemeOpCreateSequence);
            outTx.MutableSequence()->SetName(NTableIndex::NFulltext::GenSequence);
            outTx.MutableSequence()->SetStartValue(static_cast<i64>(Max<NTableIndex::NFulltext::TGen>() - 1));
            outTx.MutableSequence()->SetIncrement(-1);
            outTx.MutableSequence()->SetMaxValue(static_cast<i64>(Max<NTableIndex::NFulltext::TGen>() - 1));
            outTx.SetInternal(tx.GetInternal());
            result.push_back(CreateNewSequence(NextPartId(opId, result), outTx));

            if (indexType == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance) {
                const THashSet<TString> indexDataColumns{indexDesc.GetDataColumnNames().begin(), indexDesc.GetDataColumnNames().end()};
                result.push_back(createImplTable(CalcFulltextDocsImplTableDesc(tableInfo, tableInfo->PartitionConfig(), indexDataColumns, docsTableDesc)));
                result.push_back(createImplTable(CalcFulltextStatsImplTableDesc(tableInfo, tableInfo->PartitionConfig(), statsTableDesc, prefixColumns)));
            }
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalJson:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain: {
            NKikimrSchemeOp::TTableDescription indexTableDesc;
            if (indexDesc.IndexImplTableDescriptionsSize() == 1) {
                indexTableDesc = indexDesc.GetIndexImplTableDescriptions(0);
            }
            const THashSet<TString> indexDataColumns{indexDesc.GetDataColumnNames().begin(), indexDesc.GetDataColumnNames().end()};
            auto implTableDesc = CalcFulltextImplTableDesc(tableInfo, tableInfo->PartitionConfig(), indexDataColumns,
                indexTableDesc, indexDesc.GetFulltextIndexDescription(), indexType,
                NTableIndex::GetFulltextPrefixColumns(indexDesc.GetKeyColumnNames()));
            implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(true);
            result.push_back(createImplTable(std::move(implTableDesc)));
            break;
        }
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance: {
            NKikimrSchemeOp::TTableDescription indexTableDesc, docsTableDesc, dictTableDesc, statsTableDesc;
            if (indexDesc.IndexImplTableDescriptionsSize() == 4) {
                dictTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DictTablePosition);
                docsTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DocsTablePosition);
                statsTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NFulltext::StatsTablePosition);
                indexTableDesc = indexDesc.GetIndexImplTableDescriptions(NTableIndex::NFulltext::PostingTablePosition);
            }
            const THashSet<TString> indexDataColumns{indexDesc.GetDataColumnNames().begin(), indexDesc.GetDataColumnNames().end()};
            auto prefixColumns = NTableIndex::GetFulltextPrefixColumns(indexDesc.GetKeyColumnNames());
            auto implTableDesc = CalcFulltextImplTableDesc(tableInfo, tableInfo->PartitionConfig(), indexDataColumns,
                indexTableDesc, indexDesc.GetFulltextIndexDescription(), indexType, prefixColumns);
            implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(true);
            result.push_back(createImplTable(std::move(implTableDesc)));
            result.push_back(createImplTable(CalcFulltextDocsImplTableDesc(tableInfo, tableInfo->PartitionConfig(), indexDataColumns, docsTableDesc)));
            result.push_back(createImplTable(CalcFulltextDictImplTableDesc(tableInfo, tableInfo->PartitionConfig(), dictTableDesc, indexDesc.GetFulltextIndexDescription())));
            result.push_back(createImplTable(CalcFulltextStatsImplTableDesc(tableInfo, tableInfo->PartitionConfig(), statsTableDesc, prefixColumns)));
            break;
        }
        default:
            Y_DEBUG_ABORT_S(NTableIndex::InvalidIndexType(indexDesc.GetType()));
            break;
    }

    return result;
}

}
