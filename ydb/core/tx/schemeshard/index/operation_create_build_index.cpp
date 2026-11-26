#include <ydb/core/tx/schemeshard/schemeshard__operation_common.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/ydb_convert/table_description.h>

namespace NKikimr::NSchemeShard {

using namespace NTableIndex;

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
    if (op.GetPrepareExistingForReplication()) {
        const auto table = TPath::Resolve(op.GetTable(), context.SS);
        const auto checks = table.Check().IsAtLocalSchemeShard().IsResolved().NotDeleted()
            .IsTable().NotUnderOperation();
        if (!checks) {
            return {CreateReject(opId, checks.GetStatus(), checks.GetError())};
        }
        if (!tx.GetInternal() || !op.GetForReplication() || op.GetIsRebuild() || !table.IsAsyncReplicaTable()) {
            return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter,
                "Preparing an existing index requires an internal replica operation")};
        }
        TString error;
        if (!context.SS->CheckApplyIf(tx, error)) {
            return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed, error)};
        }
        const auto& config = context.SS->Tables.at(table->PathId)->ReplicationConfig();
        if (config.HasOwnerPathId() && (!tx.HasExpectedReplicationOwnerPathId()
            || TPathId::FromProto(config.GetOwnerPathId()) != TPathId::FromProto(tx.GetExpectedReplicationOwnerPathId())))
        {
            return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed, "Destination is owned by another replication")};
        }
        const auto index = table.Child(indexDesc.GetName());
        const auto indexChecks = index.Check().IsResolved().NotDeleted().IsTableIndex().NotUnderOperation();
        if (!indexChecks) {
            return {CreateReject(opId, indexChecks.GetStatus(), indexChecks.GetError())};
        }
        const auto& existing = *context.SS->Indexes.at(index->PathId);
        const bool rowId = existing.Type == NKikimrSchemeOp::EIndexTypeGlobalUnique
            && existing.IndexKeys.size() == 1 && existing.IndexKeys.front() == NTableIndex::NFulltext::RowIdColumn;
        if ((!NTableIndex::IsFulltextOrJsonIndex(existing.Type) && !rowId)
            || (existing.State != NKikimrSchemeOp::EIndexStateReady && existing.State != NKikimrSchemeOp::EIndexStateWriteOnly))
        {
            return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed, "Index cannot be attached for replica backfill")};
        }
        auto alter = TransactionTemplate(table.PathString(), NKikimrSchemeOp::ESchemeOpAlterTableIndex);
        alter.SetInternal(true);
        alter.MutableAlterTableIndex()->SetName(index.LeafName());
        alter.MutableAlterTableIndex()->SetState(NKikimrSchemeOp::EIndexStateWriteOnly);
        return {CreateAlterTableIndex(NextPartId(opId, {}), alter)};
    }

    const bool isOnlineRebuild = op.GetIsRebuild() && op.HasRebuildIndexName();
    const bool isRebuild = op.GetIsRebuild() && !isOnlineRebuild;

    switch (GetIndexType(indexDesc)) {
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
            if (GetIndexType(indexDesc) == NKikimrSchemeOp::EIndexTypeGlobalHnsw && !context.SS->EnableHnswIndex) {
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

    if (op.GetIsRebuild()
            && GetIndexType(indexDesc) != NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree
            && GetIndexType(indexDesc) != NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
        return {CreateReject(opId, NKikimrScheme::EStatus::StatusPreconditionFailed,
            "REBUILD INDEX is only supported for vector indexes")};
    }

    auto counts = GetIndexObjectCounts(indexDesc);

    const auto table = TPath::Resolve(op.GetTable(), context.SS);
    if (!table.IsResolved() || !table->IsTable()) {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter, "Index parent must be a table")};
    }

    auto tableInfo = context.SS->Tables.at(table.Base()->PathId);
    const bool forReplication = op.GetForReplication();
    const bool rowIdReplication = AppData()->FeatureFlags.GetEnableFulltextIndexReplication()
        && GetIndexType(indexDesc) == NKikimrSchemeOp::EIndexTypeGlobalUnique
        && indexDesc.KeyColumnNamesSize() == 1
        && indexDesc.GetKeyColumnNames(0) == NTableIndex::NFulltext::RowIdColumn;
    if (forReplication && (!tx.GetInternal() || !table.IsAsyncReplicaTable()
        || (GetIndexType(indexDesc) != NKikimrSchemeOp::EIndexTypeGlobal
            && !(AppData()->FeatureFlags.GetEnableFulltextIndexReplication()
                && NTableIndex::IsFulltextOrJsonIndex(GetIndexType(indexDesc))) && !rowIdReplication) || op.GetIsRebuild()))
    {
        return {CreateReject(opId, NKikimrScheme::StatusInvalidParameter,
            "Replication index creation requires an internal supported index on a replica")};
    }

    auto domainInfo = table.DomainInfo();

    if (counts.SequenceCount > 0 && domainInfo->GetSequenceShards().empty()) {
        ++counts.IndexTableShards;
    }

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
        if (context.SS->Indexes.at(source.Base()->PathId)->State != NKikimrSchemeOp::EIndexStateReady) {
            return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed, "REBUILD INDEX requires a Ready index")};
        }
        indexDesc.SetName(op.GetRebuildIndexName());
    }

    const auto index = table.Child(indexDesc.GetName());
    if (isRebuild) {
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

        if (!tx.GetInternal()) {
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
    if (!isRebuild) {
        const bool replicatedRowId = forReplication && NTableIndex::IsFulltextOrJsonIndex(GetIndexType(indexDesc))
            && indexDesc.GetFulltextIndexDescription().GetUseRowIdAsDocId();
        if (replicatedRowId) {
            // The dependency's CDC scan may still be filling. Waiting here for
            // Ready would park the base-table schema barrier and prevent that
            // dependency from joining global commits. The controller keeps the
            // fulltext index WriteOnly until both scans have joined.
            bool validColumn = false;
            for (const auto& [id, column] : tableInfo->Columns) {
                Y_UNUSED(id);
                validColumn |= !column.IsDropped() && column.Name == NTableIndex::NFulltext::RowIdColumn
                    && column.PType.GetTypeId() == NScheme::NTypeIds::Uint64 && column.NotNull;
            }
            bool validIndex = false;
            for (const auto& [name, pathId] : table.Base()->GetChildren()) {
                Y_UNUSED(name);
                const auto it = context.SS->Indexes.find(pathId);
                if (it == context.SS->Indexes.end()) {
                    continue;
                }
                const auto& dependency = *it->second;
                validIndex |= dependency.Type == NKikimrSchemeOp::EIndexTypeGlobalUnique
                    && dependency.IndexKeys.size() == 1
                    && dependency.IndexKeys.front() == NTableIndex::NFulltext::RowIdColumn
                    && (dependency.State == NKikimrSchemeOp::EIndexStateReady
                        || dependency.State == NKikimrSchemeOp::EIndexStateWriteOnly);
            }
            if (!validColumn || !validIndex) {
                return {CreateReject(opId, NKikimrScheme::StatusPreconditionFailed,
                    "Replicated fulltext/JSON index requires its Uint64 NOT NULL row-id column and unique index")};
            }
        } else if (!NTableIndex::MaybeEnableFulltextRowIdMode(tableInfo, table.Base()->GetChildren(), context.SS->Indexes.AsMap(), indexDesc, errStr)) {
            return {CreateReject(opId, NKikimrScheme::EStatus::StatusInvalidParameter, errStr)};
        }
    }

    NTableIndex::TTableColumns implTableColumns;
    NKikimrScheme::EStatus status;
    if (!NTableIndex::CommonCheck(tableInfo, indexDesc, domainInfo->GetSchemeLimits(), false, implTableColumns, status, errStr)) {
        return {CreateReject(opId, status, errStr)};
    }

    const bool isVectorIndex = GetIndexType(indexDesc) == NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree
        || GetIndexType(indexDesc) == NKikimrSchemeOp::EIndexTypeGlobalHnsw;

    TVector<ISubOperation::TPtr> result;

    if (isRebuild) {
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
        if (GetIndexType(indexDesc) == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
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
        outTx.MutableCreateTableIndex()->SetType(GetIndexType(indexDesc));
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
        snapshot.SetSkipLocalSnapshot(forReplication
            && (NTableIndex::IsFulltextOrJsonIndex(GetIndexType(indexDesc)) || rowIdReplication));

        result.push_back(CreateInitializeBuildIndexMainTable(NextPartId(opId, result), outTx));
    }

    // For rebuild, skip impl table creation - existing impl tables will be reused.
    // The build state machine will handle dropping old data and filling new data.
    if (isRebuild) {
        return result;
    }

    auto createImplTable = [&](NKikimrSchemeOp::TTableDescription&& implTableDesc, const THashSet<TString>& localSequences = {}) {
        // Index impl tables inherit their base table's detailed metrics level. Gated on the
        // feature flag: the base table's setting may have been persisted while the flag was on,
        // and an unguarded copy would make the impl table's TCreateTable reject the whole build.
        if (AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics() && tableInfo->HasDetailedMetricsSettings()) {
            *implTableDesc.MutableDetailedMetricsSettings()->MutableConfigured() = tableInfo->GetDetailedMetricsSettings();
        }

        // Only the posting table is written incrementally (by the build, the delta scan
        // and KQP in WriteOnly), so only it needs a shadow copy published at the end.
        // Level and prefix tables are read-only for KQP and must be visible during
        // WriteOnly, so they are written directly to the user table.
        const bool needShadow = !isVectorIndex || implTableDesc.GetName() == NTableIndex::NKMeans::PostingTable;
        if (!forReplication && needShadow && (GetIndexType(indexDesc) != NKikimrSchemeOp::EIndexTypeGlobalUnique ||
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
        if (forReplication || (tableInfo->IsImportingReplica()
            && NTableIndex::HasReplicatedImplTables(GetIndexType(indexDesc))))
        {
            *outTx.MutableCreateTable()->MutableReplicationConfig() = tableInfo->ReplicationConfig();
        }

        if (forReplication) {
            outTx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateTable);
            return CreateNewTable(NextPartId(opId, result), outTx, localSequences);
        }

        return CreateInitializeBuildIndexImplTable(NextPartId(opId, result), outTx, localSequences);
    };

    const auto indexType = GetIndexType(indexDesc);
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
            if (GetIndexType(indexDesc) == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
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
            implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(!forReplication);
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
            implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(!forReplication);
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
            implTableDesc.MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(!forReplication);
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
