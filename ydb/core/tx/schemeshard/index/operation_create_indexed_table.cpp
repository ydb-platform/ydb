#include <ydb/core/tx/schemeshard/schemeshard__op_traits.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_common.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_create_table.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>

#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

using namespace NTableIndex;

using TTag = TSchemeTxTraits<NKikimrSchemeOp::EOperationType::ESchemeOpCreateIndexedTable>;

namespace NOperation {

template <>
std::optional<TString> GetTargetName<TTag>(
    TTag,
    const TTxTransaction& tx)
{
    return tx.GetCreateIndexedTable().GetTableDescription().GetName();
}

template <>
bool SetName<TTag>(
    TTag,
    TTxTransaction& tx,
    const TString& name)
{
    tx.MutableCreateIndexedTable()->MutableTableDescription()->SetName(name);
    return true;
}

} // namespace NOperation

namespace {

using NTableState::TCreateTableError;

struct TCreatePart {
    TTxTransaction Tx;
    THashSet<TString> LocalSequences;
    bool IsIndexTable = false;
};

// Detects fulltext/JSON indexes in an indexed-table create that need a synthetic __ydb_row_id doc_id
// and rewrites the request in place: appends the __ydb_row_id Uint64 NOT NULL column (defaulted from a
// sequence) and its backing sequence, appends the __ydb_unique_row_id GlobalUnique index over it, and
// sets UseRowIdAsDocId on the affected indexes. Returns an error on a malformed request
// or a disabled feature, otherwise std::nullopt (including when there is nothing to provision). Mirrors the
// build-index auto-provisioning in build_index__create.cpp / ClassifyFulltextRowId.
std::optional<TCreateTableError> MaybeProvisionFulltextRowId(
    NKikimrSchemeOp::TIndexedTableCreationConfig& indexedTable,
    TSchemeShard* ss)
{
    bool needRowIdColumn = false;
    bool needUniqueIndex = false;
    TVector<int> rowIdModeIndexes;

    for (int i = 0; i < static_cast<int>(indexedTable.IndexDescriptionSize()); ++i) {
        TString error;
        const auto classification = ClassifyFulltextRowIdForCreate(
            indexedTable, indexedTable.GetIndexDescription(i), error);
        switch (classification.Plan) {
            case EFulltextRowIdPlan::NotApplicable:
            case EFulltextRowIdPlan::LegacyIntegerPk:
                break;
            case EFulltextRowIdPlan::Error:
                return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter, error};
            case EFulltextRowIdPlan::Reuse:
                rowIdModeIndexes.push_back(i);
                break;
            case EFulltextRowIdPlan::Provision:
                if (!ss->EnableInitialUniqueIndex) {
                    return TCreateTableError{NKikimrScheme::EStatus::StatusPreconditionFailed,
                        TStringBuilder() << "Auto-provisioning '" << NTableIndex::NFulltext::RowIdColumn
                            << "' for a fulltext/JSON index on a non-integer-PK table requires the unique-index feature"};
                }
                needRowIdColumn |= classification.NeedColumn;
                needUniqueIndex |= classification.NeedUniqueIndex;
                rowIdModeIndexes.push_back(i);
                break;
        }
    }

    if (needRowIdColumn) {
        // Reached only when no __ydb_row_id column was supplied (else the plan is Reuse or a
        // unique-index-only Provision), so this never duplicates a user column.
        auto* column = indexedTable.MutableTableDescription()->AddColumns();
        column->SetName(NTableIndex::NFulltext::RowIdColumn);
        column->SetType("Uint64");
        column->SetNotNull(true);
        // Table-local leaf name, matching the create-table sequence convention.
        column->SetDefaultFromSequence(NTableIndex::NFulltext::RowIdSequenceName);

        auto* sequence = indexedTable.AddSequenceDescription();
        sequence->SetName(NTableIndex::NFulltext::RowIdSequenceName);
    }

    if (needUniqueIndex) {
        auto* uniqueIndex = indexedTable.AddIndexDescription();
        uniqueIndex->SetName(NTableIndex::NFulltext::RowIdUniqueIndexName);
        uniqueIndex->SetType(NKikimrSchemeOp::EIndexTypeGlobalUnique);
        uniqueIndex->AddKeyColumnNames(NTableIndex::NFulltext::RowIdColumn);
    }

    for (const int i : rowIdModeIndexes) {
        indexedTable.MutableIndexDescription(i)->MutableFulltextIndexDescription()->SetUseRowIdAsDocId(true);
    }

    return std::nullopt;
}

std::optional<TCreateTableError> PrepareIndexedTable(TSchemeShard* ss, TTxTransaction tx,
        const NACLib::TUserToken* userToken, size_t pathsToDrop, TVector<TCreatePart>& parts) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCreateIndexedTable);

    auto& indexedTable = *tx.MutableCreateIndexedTable();

    // __ydb_row_id auto-provisioning. A fulltext/JSON index over a table whose PK is not a single
    // integer needs a synthetic Uint64 doc_id; mirror the build-index path (ClassifyFulltextRowId) by
    // injecting the __ydb_row_id column (+ its backing sequence) and a unique secondary index over it,
    // and switching the affected indexes to rowid mode. Done before the object counts below so the
    // injected paths/shards are charged against the scheme limits like any other create.
    if (auto error = MaybeProvisionFulltextRowId(indexedTable, ss)) {
        return error;
    }

    auto& baseTableDescription = *indexedTable.MutableTableDescription();

    const bool usePhysicalBloomFilters = !tx.GetInternal() && !AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject();
    const auto isPhysicalBloom = [usePhysicalBloomFilters](const auto& index) {
        return usePhysicalBloomFilters && GetIndexType(index) == NKikimrSchemeOp::EIndexTypeLocalBloomFilter;
    };
    TIndexObjectCounts totalCounts;
    ui32 indexCount = 0;
    for (const auto& indexDesc : indexedTable.GetIndexDescription()) {
        if (isPhysicalBloom(indexDesc)) {
            continue;
        }
        ++indexCount;
        auto counts = GetIndexObjectCounts(indexDesc);
        totalCounts.IndexTableCount += counts.IndexTableCount;
        totalCounts.SequenceCount += counts.SequenceCount;
        totalCounts.IndexTableShards += counts.IndexTableShards;
        if (totalCounts.ShardsPerPath < counts.ShardsPerPath) {
            totalCounts.ShardsPerPath = counts.ShardsPerPath;
        }
    }

    ui32 baseShards = TTableInfo::ShardsToCreate(baseTableDescription);
    if (totalCounts.ShardsPerPath < baseShards) {
        totalCounts.ShardsPerPath = baseShards;
    }
    ui32 shardsToCreate = baseShards + totalCounts.IndexTableShards;
    size_t pathsToCreate = 1 + indexCount + totalCounts.IndexTableCount + totalCounts.SequenceCount;
    if (pathsToDrop) {
        // CREATE charges local sequences in their own sub-operations. Account for the entire
        // replacement here, including the paths freed by DROP.
        pathsToCreate += indexedTable.SequenceDescriptionSize();
        pathsToCreate -= Min(pathsToCreate, pathsToDrop);
    }

    TPath workingDir = TPath::Resolve(tx.GetWorkingDir(), ss);
    if (workingDir.IsEmpty()) {
        TString msg = "parent path hasn't been resolved";
        return TCreateTableError{NKikimrScheme::EStatus::StatusPathDoesNotExist, msg};
    }

    {
        auto checks = workingDir.Check();
        checks
            .IsResolved()
            .FailOnRestrictedCreateInTempZone(tx.GetAllowCreateInTempDir());

        if (!checks) {
            return TCreateTableError{checks.GetStatus(), checks.GetError()};
        }
    }

    TPath baseTablePath = workingDir.Child(baseTableDescription.GetName());
    {
        TString msg = "invalid table name: ";
        if(!baseTablePath.IsValidLeafName(userToken, msg)) {
            return TCreateTableError{NKikimrScheme::EStatus::StatusSchemeError, msg};
        }
    }

    if (baseTableDescription.GetIsBackup()) {
        return TCreateTableError{NKikimrScheme::StatusInvalidParameter, "Cannot create table with explicit 'IsBackup' property"};
    }

    TSubDomainInfo::TPtr domainInfo = baseTablePath.DomainInfo();

    if (totalCounts.SequenceCount > 0 && domainInfo->GetSequenceShards().empty()) {
        ++shardsToCreate;
    }

    YDB_LOG_DEBUG("TCreateTableIndex construct operation",
        {"tablePath", baseTablePath.PathString()},
        {"subdomainPathId", baseTablePath.GetPathIdForDomain()},
        {"subdomainPath", TPath::Init(baseTablePath.GetPathIdForDomain(), ss).PathString()},
        {"shardsToCreate", shardsToCreate},
        {"shardsPerPath", totalCounts.ShardsPerPath},
        {"shardsInside", domainInfo->GetShardsInside()},
        {"maxShards", domainInfo->GetSchemeLimits().MaxShards},
    );

    if (indexCount > domainInfo->GetSchemeLimits().MaxTableIndices) {
        auto msg = TStringBuilder() << "indexes count has reached maximum value in the table"
                                    << ", children limit for dir in domain: " << domainInfo->GetSchemeLimits().MaxTableIndices
                                    << ", intention to create new children: " << indexCount;
        return TCreateTableError{NKikimrScheme::EStatus::StatusResourceExhausted, msg};
    }

    {
        auto checks = baseTablePath.Check();
        checks.PathsLimit(pathsToCreate);

        if (!tx.GetInternal()) {
            checks
                .PathShardsLimit(totalCounts.ShardsPerPath)
                .ShardsLimit(shardsToCreate);
        }

        if (!checks) {
            return TCreateTableError{NKikimrScheme::EStatus::StatusResourceExhausted, checks.GetError()};
        }
    }

    THashMap<TString, TTableColumns> indexes;
    THashSet<ui32> bloomPrefixes;

    TTableColumns baseTableColumns = ExtractInfo(baseTableDescription);
    for (auto& indexDescription: *indexedTable.MutableIndexDescription()) {
        const auto& indexName = indexDescription.GetName();
        const auto indexType = GetIndexType(indexDescription);

        if (TTableIndexInfo::IsLocalIndex(indexType)) {
            // Row-table local indexes have no impl table. Their key count is the physical prefix length.
            if (indexType != NKikimrSchemeOp::EIndexTypeLocalBloomFilter || indexDescription.KeyColumnNamesSize() == 0) {
                return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter,
                    TStringBuilder() << "Local index '" << indexName
                        << "' must be a local bloom filter over a non-empty primary-key prefix"};
            }
            TPath indexPath = baseTablePath.Child(indexName);
            TString msg = "invalid table index name: ";
            if (!indexPath.IsValidLeafName(userToken, msg)) {
                return TCreateTableError{NKikimrScheme::EStatus::StatusSchemeError, msg};
            }
            if (indexes.contains(indexName)) {
                return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter,
                    TStringBuilder() << "Can't create indexes with not unique names for table, for example: " << indexName};
            }
            const double fpp = NTable::GetBloomFilterFpp(indexDescription.GetBloomFilterDescription());
            if (isPhysicalBloom(indexDescription)) {
                if (indexDescription.DataColumnNamesSize() ||
                    !NTable::IsBloomFilterKeyPrefix(indexDescription.GetKeyColumnNames(), baseTableDescription.GetKeyColumnNames())) {
                    return TCreateTableError{NKikimrScheme::StatusInvalidParameter,
                        "A row bloom filter must cover a primary key prefix and have no data columns"};
                }
                const auto prefixLength = indexDescription.KeyColumnNamesSize();
                if (!bloomPrefixes.insert(prefixLength).second) {
                    return TCreateTableError{NKikimrScheme::StatusInvalidParameter, "Duplicate Bloom filter prefix"};
                }
                auto* prefix = baseTableDescription.MutablePartitionConfig()->AddByKeyFilterPrefixes();
                prefix->SetPrefixLength(prefixLength);
                prefix->SetFalsePositiveProbability(fpp);
            } else {
                // Older replication controllers can omit the default FPP. A named index must serialize to a nonempty description.
                indexDescription.MutableBloomFilterDescription()->SetFalsePositiveProbability(fpp);
            }
            indexes.emplace(indexName, TTableColumns{});
            continue;
        }
        switch (indexType) {
            case NKikimrSchemeOp::EIndexTypeGlobal:
            case NKikimrSchemeOp::EIndexTypeGlobalAsync:
                // no feature flag, everything is fine
                break;
            case NKikimrSchemeOp::EIndexTypeGlobalUnique:
                if (!ss->EnableInitialUniqueIndex) {
                    return TCreateTableError{NKikimrScheme::EStatus::StatusPreconditionFailed, "Unique constraint feature is disabled"};
                }
                break;
            case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
            case NKikimrSchemeOp::EIndexTypeGlobalHnsw: {
                if (indexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw && !ss->EnableHnswIndex) {
                    return TCreateTableError{NKikimrScheme::StatusPreconditionFailed,
                        "HNSW index support is disabled (EnableHnswIndex)"};
                }
                TString msg;
                auto& treeSettings = indexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw
                    ? *indexDescription.MutableHnswIndexDescription()->MutableSettings()
                    : *indexDescription.MutableVectorIndexKmeansTreeDescription()->MutableSettings();
                const bool valid = indexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw
                    ? NKikimr::NKMeans::AutoSelectHnswSettings(treeSettings, 0, msg)
                    : NKikimr::NKMeans::ValidateSettingsPartial(treeSettings, msg);
                if (!valid) {
                    return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter, msg};
                }
                if (NKikimr::NKMeans::NeedsVectorSettingsAutoSelect(treeSettings.settings())) {
                    return TCreateTableError{NKikimrScheme::EStatus::StatusPreconditionFailed,
                        "Cannot build vector index: table is empty and vector_type/vector_dimension were not specified"};
                }
                break;
            }
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance: {
                if (!ss->EnableFulltextIndex) {
                    return TCreateTableError{NKikimrScheme::EStatus::StatusPreconditionFailed, "Fulltext index support is disabled"};
                }
                TString msg;
                if (!NKikimr::NFulltext::ValidateSettings(indexDescription.GetFulltextIndexDescription().GetSettings(), msg)) {
                    return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter, msg};
                }
                break;
            }
            case NKikimrSchemeOp::EIndexTypeGlobalJson:
            case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact: {
                if (!ss->EnableJsonIndex) {
                    return TCreateTableError{NKikimrScheme::EStatus::StatusPreconditionFailed, "JSON index support is disabled"};
                }
                break;
            }
            default:
                return TCreateTableError{NKikimrScheme::EStatus::StatusPreconditionFailed, InvalidIndexType(indexDescription.GetType())};
        }

        bool uniformIndexTable = false;
        if (indexDescription.IndexImplTableDescriptionsSize()) {
            if (indexDescription.GetIndexImplTableDescriptions(0).HasUniformPartitionsCount()) {
                uniformIndexTable = true;
            }
        }

        TPath indexPath = baseTablePath.Child(indexName);
        {
            TString msg = "invalid table index name: ";
            if (!indexPath.IsValidLeafName(userToken, msg)) {
                return TCreateTableError{NKikimrScheme::EStatus::StatusSchemeError, msg};
            }
        }

        if (indexes.contains(indexName)) {
            TString msg = TStringBuilder() << "Can't create indexes with not unique names for table, for example: " << indexDescription.GetName();
            return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter, msg};
        }

        if (IsDeleteTtlEnabled(baseTableDescription.GetTTLSettings()) && !DoesIndexSupportTTL(indexType)) {
            auto msg = TStringBuilder() << "Table with " << indexType << " index doesn't support TTL";
            return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter, msg};
        }

        TTableColumns implTableColumns;
        NKikimrScheme::EStatus status;
        TString errStr;
        if (!CommonCheck(baseTableDescription, indexDescription, domainInfo->GetSchemeLimits(), uniformIndexTable, implTableColumns, status, errStr)) {
            return TCreateTableError{status, errStr};
        }

        indexes.emplace(indexName, std::move(implTableColumns));
    }

    THashSet<TString> sequences;
    for (auto& sequenceDescription : indexedTable.GetSequenceDescription()) {
        const auto& sequenceName = sequenceDescription.GetName();

        TPath sequencePath = baseTablePath.Child(sequenceName);
        {
            TString msg = "invalid sequence name: ";
            if (!sequencePath.IsValidLeafName(userToken, msg)) {
                return TCreateTableError{NKikimrScheme::EStatus::StatusSchemeError, msg};
            }
        }

        if (indexes.contains(sequenceName) || sequences.contains(sequenceName)) {
            TString msg = TStringBuilder() << "Can't create sequences with non-unique names for table, for example: " << sequenceName;
            return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter, msg};
        }

        TString errStr;
        if (!TSequenceInfo::ValidateCreate(sequenceDescription, errStr)) {
            return TCreateTableError{NKikimrScheme::EStatus::StatusSchemeError, errStr};
        }

        sequences.emplace(sequenceName);
    }

    THashSet<TString> keys;
    for (const TString& key : baseTableColumns.Keys) {
        keys.insert(key);
    }

    for (auto& column : baseTableDescription.GetColumns()) {
        if (column.GetNotNull()) {
            bool isPrimaryKey =  keys.contains(column.GetName());

            if (isPrimaryKey && !AppData()->FeatureFlags.GetEnableNotNullColumns()) {
                TString msg = TStringBuilder() << "It is not allowed to create not null pk: " << column.GetName();
                return TCreateTableError{NKikimrScheme::EStatus::StatusPreconditionFailed, msg};
            }

            if (!isPrimaryKey && !AppData()->FeatureFlags.GetEnableNotNullDataColumns()) {
                TString msg = TStringBuilder() << "It is not allowed to create not null data column: " << column.GetName();
                return TCreateTableError{NKikimrScheme::EStatus::StatusPreconditionFailed, msg};
            }
        }

        if (column.HasDefaultFromSequence()) {
            const TString& sequenceName = column.GetDefaultFromSequence();

            if (sequenceName.StartsWith('/')) {
                TString msg = TStringBuilder()
                    << "Using non-local sequences in tables not supported, e.g. column '"
                    << column.GetName() << "' using sequence '" << sequenceName << "'";
                return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter, msg};
            }

            if (!sequences.contains(sequenceName)) {
                TString msg = TStringBuilder()
                    << "Cannot specify default from an unknown sequence, e.g. column '"
                    << column.GetName() << "' using sequence '" << sequenceName << "'";
                return TCreateTableError{NKikimrScheme::EStatus::StatusInvalidParameter, msg};
            }
        }
    }

    {
        auto scheme = TransactionTemplate(tx.GetWorkingDir(), NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable);
        scheme.SetFailOnExist(tx.GetFailOnExist());
        scheme.SetAllowCreateInTempDir(tx.GetAllowCreateInTempDir());
        scheme.SetInternal(tx.GetInternal());

        scheme.MutableCreateTable()->CopyFrom(baseTableDescription);
        if (tx.HasAlterUserAttributes()) {
            scheme.MutableAlterUserAttributes()->CopyFrom(tx.GetAlterUserAttributes());
        }
        if (tx.HasModifyACL()) {
            scheme.MutableModifyACL()->CopyFrom(tx.GetModifyACL());
        }

        parts.push_back({std::move(scheme), std::move(sequences)});
    }

    for (auto& indexDescription: indexedTable.GetIndexDescription()) {
        if (isPhysicalBloom(indexDescription)) {
            continue;
        }
        {
            auto scheme = TransactionTemplate(
                tx.GetWorkingDir() + "/" + baseTableDescription.GetName(),
                NKikimrSchemeOp::EOperationType::ESchemeOpCreateTableIndex);
            scheme.SetFailOnExist(tx.GetFailOnExist());
            scheme.SetAllowCreateInTempDir(tx.GetAllowCreateInTempDir());
            scheme.SetInternal(tx.GetInternal());

            scheme.MutableCreateTableIndex()->CopyFrom(indexDescription);
            scheme.MutableCreateTableIndex()->SetType(GetIndexType(indexDescription));

            parts.push_back({std::move(scheme), {}});
        }

        if (TTableIndexInfo::IsLocalIndex(GetIndexType(indexDescription))) {
            // Local index (e.g. row-table prefix bloom filter) has no impl table
            continue;
        }

        auto createIndexImplTable = [&] (NKikimrSchemeOp::TTableDescription&& implTableDesc, const THashSet<TString>& localSequences = {}) {
            // Index impl tables inherit their base table's detailed metrics level.
            if (AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics() && baseTableDescription.HasDetailedMetricsSettings()) {
                *implTableDesc.MutableDetailedMetricsSettings() = baseTableDescription.GetDetailedMetricsSettings();
            }

            // A replicated base table keeps its impl tables read-only as well: they are replicated as
            // separate targets, so the destination must not write them on its own. Async indexes are
            // the exception: the destination maintains them from the base table changes.
            if (baseTableDescription.HasReplicationConfig()
                    && baseTableDescription.GetReplicationConfig().GetMode()
                        == NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY
                    && GetIndexType(indexDescription) != NKikimrSchemeOp::EIndexTypeGlobalAsync)
            {
                implTableDesc.MutableReplicationConfig()->CopyFrom(baseTableDescription.GetReplicationConfig());
            }

            auto scheme = TransactionTemplate(
                tx.GetWorkingDir() + "/" + baseTableDescription.GetName() + "/" + indexDescription.GetName(),
                NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable);
            scheme.SetFailOnExist(tx.GetFailOnExist());
            scheme.SetAllowCreateInTempDir(tx.GetAllowCreateInTempDir());
            scheme.SetInternal(tx.GetInternal());

            *scheme.MutableCreateTable() = std::move(implTableDesc);

            return TCreatePart{std::move(scheme), localSequences, /*IsIndexTable=*/true};
        };

        const auto& implTableColumns = indexes.at(indexDescription.GetName());
        const auto indexType = GetIndexType(indexDescription);

        switch (indexType) {
            case NKikimrSchemeOp::EIndexTypeGlobal:
            case NKikimrSchemeOp::EIndexTypeGlobalAsync:
            case NKikimrSchemeOp::EIndexTypeGlobalUnique: {
                NKikimrSchemeOp::TTableDescription userIndexDesc;
                if (indexDescription.IndexImplTableDescriptionsSize()) {
                    // This description provided by user to override partition policy
                    userIndexDesc = indexDescription.GetIndexImplTableDescriptions(0);
                }
                const auto uniqueKeySize = indexType == NKikimrSchemeOp::EIndexTypeGlobalUnique
                    ? indexDescription.GetKeyColumnNames().size() : 0;
                parts.push_back(createIndexImplTable(CalcImplTableDesc(baseTableDescription, implTableColumns, userIndexDesc, uniqueKeySize)));
                break;
            }
            case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
            case NKikimrSchemeOp::EIndexTypeGlobalHnsw: {
                const bool prefixVectorIndex = indexDescription.GetKeyColumnNames().size() > 1;
                NKikimrSchemeOp::TTableDescription userLevelDesc, userPostingDesc, userPrefixDesc;
                if (indexDescription.IndexImplTableDescriptionsSize() == 2 + prefixVectorIndex) {
                    // This description provided by user to override partition policy
                    userLevelDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NKMeans::LevelTablePosition);
                    userPostingDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NKMeans::PostingTablePosition);
                    if (prefixVectorIndex) {
                        userPrefixDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NKMeans::PrefixTablePosition);
                    }
                }
                THashSet<TString> indexDataColumns{indexDescription.GetDataColumnNames().begin(), indexDescription.GetDataColumnNames().end()};
                // HNSW ranks candidates using the posting-table embedding.
                if (GetIndexType(indexDescription) == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
                    const auto indexColumns = NTableIndex::ExtractInfo(indexDescription);
                    Y_ENSURE(!indexColumns.KeyColumns.empty());
                    indexDataColumns.insert(indexColumns.KeyColumns.back());
                }
                parts.push_back(createIndexImplTable(CalcVectorKmeansTreeLevelImplTableDesc(baseTableDescription.GetPartitionConfig(), userLevelDesc)));
                parts.push_back(createIndexImplTable(CalcVectorKmeansTreePostingImplTableDesc(baseTableDescription, baseTableDescription.GetPartitionConfig(), indexDataColumns, userPostingDesc)));
                if (prefixVectorIndex) {
                    const THashSet<TString> prefixColumns{indexDescription.GetKeyColumnNames().begin(), indexDescription.GetKeyColumnNames().end() - 1};
                    parts.push_back(createIndexImplTable(CalcVectorKmeansTreePrefixImplTableDesc(
                        prefixColumns, baseTableDescription, baseTableDescription.GetPartitionConfig(), implTableColumns, userPrefixDesc),
                        THashSet<TString>{NTableIndex::NKMeans::IdColumnSequence}));
                    // Create the sequence
                    auto outTx = TransactionTemplate(tx.GetWorkingDir() + "/" + baseTableDescription.GetName() + "/" +
                        indexDescription.GetName() + "/" + NTableIndex::NKMeans::PrefixTable,
                        NKikimrSchemeOp::EOperationType::ESchemeOpCreateSequence);
                    outTx.MutableSequence()->SetName(NTableIndex::NKMeans::IdColumnSequence);
                    outTx.MutableSequence()->SetMinValue(-0x7FFFFFFFFFFFFFFF);
                    outTx.MutableSequence()->SetMaxValue(-1);
                    outTx.MutableSequence()->SetStartValue(NTableIndex::NKMeans::SetPostingParentFlag(1));
                    outTx.MutableSequence()->SetRestart(true);
                    outTx.SetFailOnExist(tx.GetFailOnExist());
                    outTx.SetAllowCreateInTempDir(tx.GetAllowCreateInTempDir());
                    outTx.SetInternal(tx.GetInternal());
                    parts.push_back({std::move(outTx), {}});
                }
                break;
            }
            case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance: {
                NKikimrSchemeOp::TTableDescription userIndexDesc, docsTableDesc, dictTableDesc, statsTableDesc;
                if (indexType == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance) {
                    if (indexDescription.IndexImplTableDescriptionsSize() == 4) {
                        dictTableDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DictTablePosition);
                        docsTableDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DocsTablePosition);
                        statsTableDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NFulltext::StatsTablePosition);
                        userIndexDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NFulltext::PostingTablePosition);
                    }
                } else if (indexDescription.IndexImplTableDescriptionsSize() == 1) {
                    userIndexDesc = indexDescription.GetIndexImplTableDescriptions(0);
                }

                auto prefixColumns = NTableIndex::GetFulltextPrefixColumns(indexDescription.GetKeyColumnNames());
                parts.push_back(createIndexImplTable(CalcFulltextCompactImplTableDesc(
                    baseTableDescription, baseTableDescription.GetPartitionConfig(),
                    userIndexDesc, &indexDescription.GetFulltextIndexDescription(), indexType, prefixColumns, false),
                    THashSet<TString>{NTableIndex::NFulltext::GenSequence}));

                // Create the sequence
                auto outTx = TransactionTemplate(tx.GetWorkingDir() + "/" + baseTableDescription.GetName() + "/" +
                    indexDescription.GetName() + "/" + NTableIndex::ImplTable,
                    NKikimrSchemeOp::EOperationType::ESchemeOpCreateSequence);
                outTx.MutableSequence()->SetName(NTableIndex::NFulltext::GenSequence);
                outTx.MutableSequence()->SetStartValue(static_cast<i64>(Max<NTableIndex::NFulltext::TGen>() - 1));
                outTx.MutableSequence()->SetIncrement(-1);
                outTx.MutableSequence()->SetMaxValue(static_cast<i64>(Max<NTableIndex::NFulltext::TGen>() - 1));
                outTx.SetFailOnExist(tx.GetFailOnExist());
                outTx.SetAllowCreateInTempDir(tx.GetAllowCreateInTempDir());
                outTx.SetInternal(tx.GetInternal());
                parts.push_back({std::move(outTx), {}});

                if (indexType == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance) {
                    const THashSet<TString> indexDataColumns{indexDescription.GetDataColumnNames().begin(), indexDescription.GetDataColumnNames().end()};
                    parts.push_back(createIndexImplTable(CalcFulltextDocsImplTableDesc(baseTableDescription, baseTableDescription.GetPartitionConfig(), indexDataColumns, docsTableDesc)));
                    parts.push_back(createIndexImplTable(CalcFulltextStatsImplTableDesc(baseTableDescription, baseTableDescription.GetPartitionConfig(), statsTableDesc, prefixColumns)));
                }
                break;
            }
            case NKikimrSchemeOp::EIndexTypeGlobalJson:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain: {
                NKikimrSchemeOp::TTableDescription userIndexDesc;
                if (indexDescription.IndexImplTableDescriptionsSize() == 1) {
                    userIndexDesc = indexDescription.GetIndexImplTableDescriptions(0);
                }
                const THashSet<TString> indexDataColumns{indexDescription.GetDataColumnNames().begin(), indexDescription.GetDataColumnNames().end()};
                parts.push_back(createIndexImplTable(CalcFulltextImplTableDesc(baseTableDescription, baseTableDescription.GetPartitionConfig(),
                    indexDataColumns, userIndexDesc, indexDescription.GetFulltextIndexDescription(), indexType,
                    NTableIndex::GetFulltextPrefixColumns(indexDescription.GetKeyColumnNames()))));
                break;
            }
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance: {
                NKikimrSchemeOp::TTableDescription userIndexDesc, docsTableDesc, dictTableDesc, statsTableDesc;
                if (indexDescription.IndexImplTableDescriptionsSize() == 4) {
                    dictTableDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DictTablePosition);
                    docsTableDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NFulltext::DocsTablePosition);
                    statsTableDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NFulltext::StatsTablePosition);
                    userIndexDesc = indexDescription.GetIndexImplTableDescriptions(NTableIndex::NFulltext::PostingTablePosition);
                }
                const THashSet<TString> indexDataColumns{indexDescription.GetDataColumnNames().begin(), indexDescription.GetDataColumnNames().end()};
                auto prefixColumns = NTableIndex::GetFulltextPrefixColumns(indexDescription.GetKeyColumnNames());
                parts.push_back(createIndexImplTable(CalcFulltextImplTableDesc(baseTableDescription, baseTableDescription.GetPartitionConfig(),
                    indexDataColumns, userIndexDesc, indexDescription.GetFulltextIndexDescription(), indexType, prefixColumns)));
                parts.push_back(createIndexImplTable(CalcFulltextDocsImplTableDesc(baseTableDescription, baseTableDescription.GetPartitionConfig(), indexDataColumns, docsTableDesc)));
                parts.push_back(createIndexImplTable(CalcFulltextDictImplTableDesc(baseTableDescription, baseTableDescription.GetPartitionConfig(), dictTableDesc, indexDescription.GetFulltextIndexDescription())));
                parts.push_back(createIndexImplTable(CalcFulltextStatsImplTableDesc(baseTableDescription, baseTableDescription.GetPartitionConfig(), statsTableDesc, prefixColumns)));
                break;
            }
            default:
                Y_DEBUG_ABORT_S(NTableIndex::InvalidIndexType(indexDescription.GetType()));
                break;
        }
    }

    for (auto& sequenceDescription : indexedTable.GetSequenceDescription()) {
        auto scheme = TransactionTemplate(
            tx.GetWorkingDir() + "/" + baseTableDescription.GetName(),
            NKikimrSchemeOp::EOperationType::ESchemeOpCreateSequence);
        scheme.SetFailOnExist(tx.GetFailOnExist());
        scheme.SetAllowCreateInTempDir(tx.GetAllowCreateInTempDir());
        scheme.SetInternal(tx.GetInternal());

        *scheme.MutableSequence() = sequenceDescription;

        parts.push_back({std::move(scheme), {}});
    }

    if (pathsToDrop) {
        // Simulate the children of each new object in proposal order. The
        // replacement takes the placeholder's slot in the existing directory.
        THashMap<TString, ui64> children;
        const auto limit = domainInfo->GetSchemeLimits().MaxChildrenInDir;
        bool needsSequenceShard = domainInfo->GetSequenceShards().empty();
        ui64 tableShards = 0;
        for (const auto& part : parts) {
            // Index objects count as children but have a separate creation limit.
            const auto count = part.Tx.GetWorkingDir() == tx.GetWorkingDir()
                ? workingDir->GetAliveChildren() - workingDir->GetBackupChildren()
                : ++children[part.Tx.GetWorkingDir()];
            if (count > limit && !part.Tx.HasCreateTableIndex()) {
                return TCreateTableError{NKikimrScheme::StatusResourceExhausted,
                    TStringBuilder() << "children count limit exceeded, limit: " << limit
                        << ", parent: " << part.Tx.GetWorkingDir()};
            }
            if (part.Tx.HasCreateTable()) {
                tableShards += TTableInfo::ShardsToCreate(part.Tx.GetCreateTable());
            } else if (part.Tx.HasSequence() && needsSequenceShard) {
                // Internal CREATE TABLE bypasses shard quotas, CREATE SEQUENCE
                // checks them. DROP frees shards only on tablet deletion replies.
                auto checks = workingDir.Check();
                if (!checks.ShardsLimit(tableShards + 1)) {
                    return TCreateTableError{checks.GetStatus(), checks.GetError()};
                }
                needsSequenceShard = false;
            }
        }
    }

    return std::nullopt;
}

} // namespace

TVector<ISubOperation::TPtr> CreateIndexedTable(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context) {
    TVector<TCreatePart> parts;
    if (auto error = PrepareIndexedTable(context.SS, tx, context.UserToken.Get(), 0, parts)) {
        return {CreateReject(nextId, error->Status, error->Message)};
    }

    TVector<ISubOperation::TPtr> result;
    result.reserve(parts.size());
    for (const auto& part : parts) {
        const auto id = NextPartId(nextId, result);
        switch (part.Tx.GetOperationType()) {
            case NKikimrSchemeOp::ESchemeOpCreateTable:
                result.push_back(CreateNewTable(id, part.Tx, part.LocalSequences));
                break;
            case NKikimrSchemeOp::ESchemeOpCreateTableIndex:
                result.push_back(CreateNewTableIndex(id, part.Tx));
                break;
            case NKikimrSchemeOp::ESchemeOpCreateSequence:
                result.push_back(CreateNewSequence(id, part.Tx));
                break;
            default:
                Y_ABORT("Unexpected indexed table operation");
        }
    }
    return result;
}

bool ValidateReplicaImportTableSchema(TSchemeShard* ss, const TPath& destination, TTxTransaction tx, TString& error) {
    // Import submits a database-relative name. CREATE sees the resolved working directory and leaf.
    const auto parent = destination.Parent();
    tx.SetWorkingDir(parent.PathString());
    tx.MutableCreateIndexedTable()->MutableTableDescription()->SetName(destination.LeafName());

    // The replacement starts with an empty ACL, independent of the placeholder.
    auto checks = destination.Check();
    if (!checks.IsValidACLForCreate(tx.GetModifyACL().GetDiffACL())) {
        error = checks.GetError();
        return false;
    }

    // DROP frees the placeholder and its private objects before CREATE consumes the path quota.
    const auto pathsToDrop = destination.IsResolved() && !destination.IsDeleted() && destination.IsWaitingImportReplica()
        ? ss->ListSubTree(destination.Base()->PathId, TlsActivationContext->AsActorContext()).size() : 0;
    TVector<TCreatePart> parts;
    if (auto issue = PrepareIndexedTable(ss, std::move(tx), nullptr, pathsToDrop, parts)) {
        error = issue->Message;
        return false;
    }

    for (const auto& part : parts) {
        if (part.Tx.HasCreateTable()) {
            if (auto issue = NTableState::ValidateCreateTable(ss, parent, part.Tx, part.LocalSequences, part.IsIndexTable)) {
                error = issue->Message;
                return false;
            }
        } else if (part.Tx.HasCreateTableIndex() && !TTableIndexInfo::Create(part.Tx.GetCreateTableIndex(), error)) {
            return false;
        } else if (part.Tx.HasSequence() && !NTableState::PrepareSequenceDescription(part.Tx.GetSequence(), error)) {
            return false;
        }
    }
    return true;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
