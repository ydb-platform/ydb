#include "schemeshard_import_flow_proposals.h"
#include "schemeshard_import_helpers.h"

#include "index/index_utils.h"
#include "schemeshard_path_describer.h"
#include "schemeshard_xxport__helpers.h"

#include <algorithm>

#include <ydb/core/base/auth.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/persqueue/public/schema/schema_propose.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/protos/fs_settings.pb.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>
#include <ydb/core/ydb_convert/kesus_description.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/topic_description.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <google/protobuf/util/time_util.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::IMPORT

namespace NKikimr {
namespace NSchemeShard {

NKikimrCompaction::TCompactionPolicy GetIndexImplTableCompactionPolicy(
    const NKikimrSchemeOp::TPartitionConfig& basePartitionConfig)
{
    NKikimrCompaction::TCompactionPolicy result;
    if (basePartitionConfig.HasCompactionPolicy()) {
        result = basePartitionConfig.GetCompactionPolicy();
    } else if (basePartitionConfig.HasNamedCompactionPolicy() &&
        AppData()->DomainsInfo->NamedCompactionPolicies.contains(basePartitionConfig.GetNamedCompactionPolicy()))
    {
        AppData()->DomainsInfo->NamedCompactionPolicies.at(
            basePartitionConfig.GetNamedCompactionPolicy())->Serialize(result);
    } else {
        AppData()->DomainsInfo->GetDefaultUserTablePolicy()->Serialize(result);
    }
    return result;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateKesusPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TImportInfo& importInfo,
    ui32 itemIdx,
    TString& error
) {
    error.clear();
    const auto& item = importInfo.Items.at(itemIdx);
    Y_ABORT_UNLESS(item.Kesus);

    const TPath domainPath = TPath::Init(importInfo.DomainPathId, ss);
    std::pair<TString, TString> wdAndPath;
    if (!TrySplitPathByDb(item.DstPathName, domainPath.PathString(), wdAndPath, error)) {
        return nullptr;
    }

    auto propose = MakeModifySchemeTransaction(ss, txId, importInfo);
    auto& record = propose->Record;
    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateKesus);
    // Let the scheme operation create missing directories from the relative name.
    modifyScheme.SetWorkingDir(wdAndPath.first);
    modifyScheme.SetInternal(true);
    // Let the common import handler resume an already existing creation.
    modifyScheme.SetFailOnExist(false);
    FillKesusDescription(*modifyScheme.MutableKesus(), item.Kesus->node().config(), wdAndPath.second);
    modifyScheme.MutableKesus()->MutableConfig()->clear_path();

    FillOwner(record, item.Permissions);
    record.SetOwner(ChooseAppropriateOwner(record, AppData()));
    if (!FillACL(modifyScheme, item.Permissions, error)) {
        return nullptr;
    }
    return propose;
}

static bool FillDefaultValues(
    const NKikimr::NSchemeShard::TImportInfo::TItem& item,
    ::NKikimrSchemeOp::TIndexedTableCreationConfig& indexedTable,
    TString& error)
{
    for (const auto& column : item.Table->columns()) {
        switch (column.default_value_case()) {
            case Ydb::Table::ColumnMeta::kFromSequence: {
                const auto& fromSequence = column.from_sequence();
                Ydb::StatusIds::StatusCode status;
                auto* seqDesc = indexedTable.MutableSequenceDescription()->Add();
                if (!FillSequenceDescription(*seqDesc, fromSequence, status, error)) {
                    return false;
                }

                break;
            }
            case Ydb::Table::ColumnMeta::kFromLiteral:
                break;
            default:
                break;
        }
    }
    return true;
}

namespace {

// Returns true if the materialized impl tables of `indexDesc` from the backup can be restored into
// the index as it would be created in this database. Returns false (and fills `error`) when they
// cannot - for example when a backup of a compact fulltext index is restored with
// EnableCompactFulltextIndex off. Such an index must not be materialized.
bool CheckIndexMaterializationCompatible(
    const NKikimrSchemeOp::TTableDescription& baseTable,
    const NKikimrSchemeOp::TIndexCreationConfig& indexDesc,
    const TImportInfo::TItem& item,
    TString& error
) {
    THashMap<TString, NKikimrSchemeOp::TTableDescription> expected;
    for (auto& tbl: NTableIndex::CalcIndexImplTables(baseTable, indexDesc)) {
        expected[tbl.GetName()] = std::move(tbl);
    }

    const TString indexPrefix = TStringBuilder() << indexDesc.GetName() << "/";
    for (const auto& [metadata, scheme, tableMetadata, checksumIssue] : item.MaterializedIndexes) {
        if (!metadata.ImplTablePrefix.StartsWith(indexPrefix)) {
            continue;
        }

        const TString implTableName = metadata.ImplTablePrefix.substr(indexPrefix.size());
        auto expectedIt = expected.find(implTableName);
        if (expectedIt == expected.end()) {
            error = TStringBuilder() << "materialized index '" << indexDesc.GetName()
                << "' has an impl table '" << implTableName << "' unexpected in this database";
            return false;
        }

        NKikimrSchemeOp::TTableDescription backupDesc;
        Ydb::StatusIds::StatusCode status;
        TString parseError;
        if (!FillColumnDescription(backupDesc, scheme.columns(), status, error)) {
            error = TStringBuilder() << "cannot parse the materialized scheme of '" << metadata.ImplTablePrefix
                << "': " << parseError;
            return false;
        }
        backupDesc.MutableKeyColumnNames()->CopyFrom(scheme.primary_key());

        google::protobuf::util::MessageDifferencer diff;
        // TypeId is redundant with Type, and the backup scheme is parsed without it.
        diff.IgnoreField(NKikimrSchemeOp::TColumnDescription::descriptor()->FindFieldByName("TypeId"));
        if (!std::equal(
                backupDesc.GetColumns().begin(), backupDesc.GetColumns().end(),
                expectedIt->second.GetColumns().begin(), expectedIt->second.GetColumns().end(),
                [&](const auto& a, const auto& b) {
                    return diff.Compare(a, b);
                })
            || !std::equal(
                backupDesc.GetKeyColumnNames().begin(), backupDesc.GetKeyColumnNames().end(),
                expectedIt->second.GetKeyColumnNames().begin(),
                expectedIt->second.GetKeyColumnNames().end()))
        {
            error = TStringBuilder() << "materialized index '" << indexDesc.GetName()
                << "' has a scheme incompatible with this database";
            return false;
        }
    }

    return true;
}

} // namespace

static void StampAsyncReplicationFeeds(NKikimrSchemeOp::TTableReplicationConfig& config,
        const NBackup::TAsyncReplicationFeeds& feeds)
{
    if (!feeds) {
        return;
    }
    config.SetSnapshotFeedsKnown(true);
    for (const auto& feed : *feeds) {
        auto& out = *config.AddSnapshotReplicationFeeds();
        out.SetName(feed.Name);
        out.SetCreateStep(feed.CreateStep);
        out.SetCreateTxId(feed.CreateTxId);
    }
}

// Index implementation tables are created with their base table's replication config, so one stamp
// serves all of them: the table's own feeds plus every exported index's. Each feed name belongs to
// exactly one target, so a sibling's feed can never satisfy another target's check.
static void StampSnapshotProvenance(NKikimrSchemeOp::TTableReplicationConfig& config,
        const NBackup::TMetadata& metadata)
{
    config.ClearSnapshotSourceDatabase();
    config.ClearSnapshotReplicationFeeds();
    config.ClearSnapshotFeedsKnown();

    if (const auto& database = metadata.GetSourceDatabase()) {
        config.SetSnapshotSourceDatabase(database);
    }

    NBackup::TAsyncReplicationFeeds feeds = metadata.GetAsyncReplicationFeeds();
    if (feeds && metadata.GetIndexes()) {
        for (const auto& index : *metadata.GetIndexes()) {
            if (index.AsyncReplicationFeeds) {
                feeds->insert(feeds->end(), index.AsyncReplicationFeeds->begin(), index.AsyncReplicationFeeds->end());
            }
        }
    }
    StampAsyncReplicationFeeds(config, feeds);
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateTablePropose(
    TSchemeShard* ss,
    TTxId txId,
    const TImportInfo& importInfo,
    ui32 itemIdx,
    TString& error,
    TVector<TString>& indexesToBuild
) {
    Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
    const auto& item = importInfo.Items.at(itemIdx);
    Y_ABORT_UNLESS(item.Table);

    auto propose = MakeModifySchemeTransaction(ss, txId, importInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    const bool isColumnTable = item.Table->store_type() == Ydb::Table::STORE_TYPE_COLUMN;
    modifyScheme.SetOperationType(isColumnTable ? NKikimrSchemeOp::ESchemeOpCreateColumnTable : NKikimrSchemeOp::ESchemeOpCreateIndexedTable);
    modifyScheme.SetInternal(true);

    const TPath domainPath = TPath::Init(importInfo.DomainPathId, ss);
    if (item.ValidatedColumns) {
        if (!domainPath.IsResolved() || domainPath.IsDeleted() || domainPath.IsUnderDeleting()) {
            error = "Import destination database no longer exists";
            return nullptr;
        }
        if (!IsInLiveImportDatabase(ss, importInfo, item.DstPathName)) {
            error = "Import destination no longer belongs to the validated database";
            return nullptr;
        }
    }

    std::pair<TString, TString> wdAndPath;
    if (!TrySplitPathByDb(item.DstPathName, domainPath.PathString(), wdAndPath, error)) {
        return nullptr;
    }

    modifyScheme.SetWorkingDir(wdAndPath.first);

    if (isColumnTable) {
        auto& tableDesc = *modifyScheme.MutableCreateColumnTable();
        tableDesc.SetName(wdAndPath.second);
        tableDesc.SetIsRestore(true);

        Y_ABORT_UNLESS(ss->TableProfilesLoaded);
        Ydb::StatusIds::StatusCode status;
        if (!FillColumnTableDescription(modifyScheme, *item.Table, status, error,
                item.Metadata.GetSourceDatabase(), CanonizePath(ss->RootPathElements))) {
            return nullptr;
        }
    } else {
        auto& indexedTable = *modifyScheme.MutableCreateIndexedTable();
        auto& tableDesc = *indexedTable.MutableTableDescription();
        tableDesc.SetName(wdAndPath.second);
        tableDesc.SetIsRestore(true);

        Y_ABORT_UNLESS(ss->TableProfilesLoaded);
        Ydb::StatusIds::StatusCode status;
        if (!FillTableDescription(modifyScheme, *item.Table, ss->TableProfiles, status, error, true,
                item.ValidatedColumns.Get())) {
            return nullptr;
        }

        if (item.ValidatedColumns) {
            auto* applyIf = modifyScheme.AddApplyIf();
            applyIf->SetPathOwnerId(importInfo.DomainPathId.OwnerId);
            applyIf->SetPathId(importInfo.DomainPathId.LocalPathId);
        }

        const bool physicalBloomOnly = !AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject();
        if (!NeedToBuildIndexes(importInfo, itemIdx) && !FillIndexDescription(indexedTable, *item.Table,
                ss->EnableCompactFulltextIndex, status, error, physicalBloomOnly)) {
            return nullptr;
        }

        if (physicalBloomOnly) {
            RestoreRowTableBloomFilterSettings(tableDesc, *item.Table);
        }

        // Indexes whose materialized data in the backup does not fit the layout created in this
        // database (e.g. a compact fulltext index restored with EnableCompactFulltextIndex off) are
        // not created materialized here. Instead they are left out of the create request and built
        // from the restored table data afterwards (see PrepareNextBuildableIndex).
        if (indexedTable.IndexDescriptionSize()) {
            const auto& baseTable = indexedTable.GetTableDescription();

            // An index is materialized if the backup has impl tables for it. Before the impl-table
            // items are created this is known from the downloaded schemes; afterwards (and after a
            // restart) - from the already created impl-table child items.
            THashSet<TString> materializedIndexes;
            if (item.MaterializedIndexes.empty()) {
                const TString prefix = TStringBuilder() << item.DstPathName << "/";
                for (ui32 childIdx : item.ChildItems) {
                    if (childIdx >= importInfo.Items.size()) {
                        continue;
                    }
                    const TString& childPath = importInfo.Items[childIdx].DstPathName;
                    if (!childPath.StartsWith(prefix)) {
                        continue;
                    }
                    const auto start = prefix.size();
                    const auto end = childPath.find('/', start);
                    materializedIndexes.insert(childPath.substr(start, end == TString::npos ? end : end - start));
                }
            } else {
                for (const auto& [metadata, scheme, tableMetadata, checksumIssue] :
                     item.MaterializedIndexes)
                {
                    auto pos = metadata.ImplTablePrefix.find('/');
                    materializedIndexes.insert(pos == TStringBuf::npos ? metadata.ImplTablePrefix : metadata.ImplTablePrefix.substr(0, pos));
                }
            }

            std::vector<NKikimrSchemeOp::TIndexCreationConfig> compatible;
            compatible.reserve(indexedTable.IndexDescriptionSize());
            for (const auto& indexDesc : indexedTable.GetIndexDescription()) {
                TString indexError;
                bool ok = materializedIndexes.contains(indexDesc.GetName());
                if (ok && !item.MaterializedIndexes.empty()) {
                    ok = CheckIndexMaterializationCompatible(baseTable, indexDesc, item, indexError);
                }
                if (ok) {
                    compatible.push_back(indexDesc);
                } else {
                    indexesToBuild.push_back(indexDesc.GetName());
                    YDB_LOG_WARN("TImport: will build an index instead of restoring it",
                        {"index", indexDesc.GetName()},
                        {"reason", indexError},
                    );
                }
            }
            if (compatible.size() != static_cast<size_t>(indexedTable.IndexDescriptionSize())) {
                auto* descs = indexedTable.MutableIndexDescription();
                descs->Clear();
                for (auto& desc : compatible) {
                    *descs->Add() = desc;
                }
            }
        }

        if (item.ReplicationConfig) {
            auto config = *item.ReplicationConfig;
            config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTING);
            StampSnapshotProvenance(config, item.Metadata);
            *tableDesc.MutableReplicationConfig() = config;
            for (auto& index : *indexedTable.MutableIndexDescription()) {
                if (!NTableIndex::HasReplicatedImplTables(NTableIndex::GetIndexType(index))) {
                    continue;
                }

                for (auto& implTable : *index.MutableIndexImplTableDescriptions()) {
                    *implTable.MutableReplicationConfig() = config;
                }
            }
        }

        // The index data is imported in batches, so the gen==max segments of a token may be incomplete
        // for a while. A final compaction would re-split them in a new order that may then intersect
        // the segments imported later, breaking the max_id ordering the reader relies on. Keep the
        // imported layout until the import is finished (the import finalize resets the flag).
        bool hasCompactFulltextIndex = false;
        for (const auto& index : indexedTable.GetIndexDescription()) {
            hasCompactFulltextIndex = hasCompactFulltextIndex
                || NTableIndex::IsCompactFulltextIndex(NTableIndex::GetIndexType(index));
        }
        if (hasCompactFulltextIndex) {
            auto implPolicy = GetIndexImplTableCompactionPolicy(tableDesc.GetPartitionConfig());
            implPolicy.SetKeepEraseMarkers(true);

            for (auto& index : *indexedTable.MutableIndexDescription()) {
                if (!NTableIndex::IsCompactFulltextIndex(NTableIndex::GetIndexType(index))) {
                    continue;
                }

                for (auto& implTable : *index.MutableIndexImplTableDescriptions()) {
                    implTable.MutablePartitionConfig()->MutableCompactionPolicy()->CopyFrom(implPolicy);
                }
            }
        }

        if (!FillDefaultValues(item, indexedTable, error)) {
            return nullptr;
        }

        if (item.ValidatedColumns) {
            // Validate against the current DDL rules before replacing the replica placeholder.
            if (item.State == TImportInfo::EState::DropPlaceholder
                    && !ValidateReplicaImportTableSchema(ss, domainPath, TPath::Resolve(item.DstPathName, ss), indexedTable, error)) {
                return nullptr;
            }
            // Use the backup definitions, including indexes built after restoring the rows.
            for (const auto& index : item.Table->indexes()) {
                if (!NTableIndex::CheckIndexColumnExpressions(tableDesc, index.index_columns(), index.data_columns(), error)) {
                    return nullptr;
                }
            }
        }
    }

    if (importInfo.UserSID) {
        record.SetOwner(*importInfo.UserSID);
    }
    FillOwner(record, item.Permissions);

    record.SetOwner(ChooseAppropriateOwner(record, AppData()));

    if (!FillACL(modifyScheme, item.Permissions, error)) {
        return nullptr;
    }

    return propose;
}

template <typename TPath>
static auto GetDescription(TSchemeShard* ss, const TPath& path) {
    NKikimrSchemeOp::TDescribeOptions opts;
    opts.SetShowPrivateTable(true);
    return DescribePath(ss, TlsActivationContext->AsActorContext(), path, opts);
}

static NKikimrSchemeOp::TTableDescription GetTableDescription(TSchemeShard* ss, const TPathId& pathId) {
    auto desc = GetDescription(ss, pathId);
    auto record = desc->GetRecord();

    Y_ABORT_UNLESS(record.HasPathDescription());
    const auto& pathDesc = record.GetPathDescription();
    Y_ABORT_UNLESS(pathDesc.HasTable() || pathDesc.HasColumnTableDescription());

    if (pathDesc.HasColumnTableDescription()) {
        NKikimrSchemeOp::TTableDescription result;
        const auto& columnTable = pathDesc.GetColumnTableDescription();
        THashMap<TString, ui32> columnIds;
        for (const auto& column : columnTable.GetSchema().GetColumns()) {
            auto& dstColumn = *result.add_columns();
            dstColumn.set_name(column.GetName());
            dstColumn.set_type(column.GetType());
            dstColumn.set_typeid_(column.GetTypeId());
            dstColumn.set_id(column.GetId());
            columnIds[column.GetName()] = column.GetId();
        }

        result.MutableKeyColumnNames()->CopyFrom(columnTable.GetSchema().GetKeyColumnNames());
        for (const auto& keyColumnName : columnTable.GetSchema().GetKeyColumnNames()) {
            auto it = columnIds.find(keyColumnName);
            Y_ABORT_UNLESS(it != columnIds.end());
            result.AddKeyColumnIds(it->second);
        }

        result.MutablePartitionConfig()->MutablePartitioningPolicy()->SetMinPartitionsCount(columnTable.GetColumnShardCount());
        return result;
    }

    return record.GetPathDescription().GetTable();
}

static bool MatchesValidatedColumnDefault(
    const Ydb::Table::ColumnMeta& expected,
    const TTableInfo::TColumn& actual,
    const NKikimrSchemeOp::TDefaultExpressionColumnDescription* validated
) {
    const bool writable = expected.has_default_from_expression();
    if (!writable && !expected.has_generated_from_expression()) {
        if (validated || actual.DefaultKind == ETableColumnDefaultKind::FromExpression) {
            return false;
        }
        if (actual.DefaultKind == ETableColumnDefaultKind::FromLiteral) {
            return expected.has_from_literal() && actual.DefaultValue == expected.from_literal().SerializeAsString();
        }
        // CREATE converts a NULL literal to an empty default.
        return !expected.has_from_literal() || expected.from_literal().value().has_null_flag_value();
    }

    NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
    if (!validated || !actual.TryGetDefaultExpression(expression)) {
        return false;
    }

    const auto& text = writable ? expected.default_from_expression().expression()
                                : expected.generated_from_expression().expression();
    const bool stored = writable || expected.generated_from_expression().mode() == Ydb::Table::GeneratedExpression::MODE_STORED;
    // The archive uses the expression text version from the internal proto default.
    const ui32 version = NKikimrSchemeOp::TDefaultExpressionColumnDescription::default_instance().GetExprTextVersion();
    return expression.GetExprText() == text && expression.GetExprTextVersion() == version
        && expression.GetWritable() == writable && expression.GetStored() == stored
        && std::ranges::is_permutation(expression.GetDependencyColumnNames(), validated->GetDependencyColumnNames());
}

bool CheckValidatedImportTableSchema(TSchemeShard* ss, const TImportInfo::TItem& item,
        const TPath& path, TString& error) {
    Y_ABORT_UNLESS(item.Table && item.ValidatedColumns);
    if (!path.IsResolved() || path.IsDeleted() || path.IsUnderDeleting() || !path->IsTable()) {
        error = "Import destination table is no longer available";
        return false;
    }
    const auto* tableInfo = ss->Tables.FindPtr(path.Base()->PathId);
    if (!tableInfo) {
        error = "Import destination table is no longer available";
        return false;
    }
    const auto& actual = **tableInfo;
    const auto& expected = *item.Table;

    THashMap<TStringBuf, const TTableInfo::TColumn*> columns;
    for (const auto& [id, column] : actual.Columns) {
        if (!column.IsDropped()) {
            columns.emplace(column.Name, &column);
        }
    }
    if (columns.size() != static_cast<size_t>(expected.columns_size()) ||
            !std::ranges::equal(actual.KeyColumnIds, expected.primary_key(), [&](ui32 id, const auto& name) {
                return actual.Columns.at(id).Name == name;
            })) {
        error = "Import destination schema does not match the validated schema: columns or primary key differ";
        return false;
    }

    THashMap<TStringBuf, const NKikimrSchemeOp::TDefaultExpressionColumnDescription*> expressions;
    for (const auto& column : item.ValidatedColumns->GetColumns()) {
        expressions.emplace(column.GetName(), &column.GetDefaultFromExpression());
    }
    for (const auto& column : expected.columns()) {
        const auto it = columns.find(column.name());
        if (it == columns.end()) {
            error = TStringBuilder() << "Import destination schema does not match the validated schema: unexpected column '"
                << column.name() << "' in the backup";
            return false;
        }
        const auto& live = *it->second;
        columns.erase(it);

        NScheme::TTypeInfo type;
        TString typeMod;
        Ydb::StatusIds::StatusCode status;
        const bool notNull = column.has_not_null() ? column.not_null()
            : !column.type().has_optional_type() && !column.type().has_pg_type();
        if (!ExtractColumnTypeInfo(type, typeMod, column.type(), status, error)
                || live.PType != type || live.PTypeMod != typeMod || live.NotNull != notNull
                || (live.DefaultKind == ETableColumnDefaultKind::FromSequence) != column.has_from_sequence()
                || !MatchesValidatedColumnDefault(column, live, expressions.Value(column.name(), nullptr))) {
            error = TStringBuilder() << "Import destination schema does not match the validated schema for column '"
                << column.name() << "'";
            return false;
        }
    }
    return true;
}

static void PinRestoreTableSchema(TSchemeShard* ss, const TPathId& pathId,
        NKikimrSchemeOp::TModifyScheme& operation) {
    auto* applyIf = operation.AddApplyIf();
    applyIf->SetPathOwnerId(pathId.OwnerId);
    applyIf->SetPathId(pathId.LocalPathId);
    applyIf->SetCheckEntityVersion(true);
    applyIf->SetPathVersion(ss->Tables.at(pathId)->AlterVersion);
}

const TImportInfo::TItem* FindValidatedRestoreParent(const TImportInfo& importInfo, const TImportInfo::TItem& item) {
    if (item.ParentIdx == Max<ui32>()) {
        return nullptr;
    }
    const auto& parent = importInfo.Items.at(item.ParentIdx);
    return parent.ValidatedColumns ? &parent : nullptr;
}

bool CheckValidatedRestoreDestination(TSchemeShard* ss, const TImportInfo& importInfo,
        const TImportInfo::TItem& item, TString& error, NKikimrSchemeOp::TModifyScheme* operation) {
    const auto* validatedParent = FindValidatedRestoreParent(importInfo, item);
    if (!item.ValidatedColumns && !validatedParent) {
        return true;
    }

    const auto dstPath = TPath::Resolve(item.DstPathName, ss);
    if (!dstPath.IsResolved() || dstPath.IsDeleted() || dstPath.IsUnderDeleting()
            || dstPath->PathId != item.DstPathId || !ss->Tables.contains(item.DstPathId)) {
        error = "Import destination table is no longer available";
        return false;
    }
    if (!IsInLiveImportDatabase(ss, importInfo, item.DstPathName)) {
        error = "Import destination no longer belongs to the validated database";
        return false;
    }
    if (item.ValidatedColumns && !CheckValidatedImportTableSchema(ss, item, dstPath, error)) {
        return false;
    }
    if (validatedParent) {
        const auto parentPath = TPath::Resolve(validatedParent->DstPathName, ss);
        if (!parentPath.IsResolved() || parentPath->PathId != validatedParent->DstPathId) {
            error = "Import destination table is no longer available";
            return false;
        }
        if (!CheckValidatedImportTableSchema(ss, *validatedParent, parentPath, error)) {
            return false;
        }
    }

    // RESTORE checks these conditions before locking the path and starting any shard work.
    if (operation) {
        if (validatedParent) {
            PinRestoreTableSchema(ss, validatedParent->DstPathId, *operation);
        }
        PinRestoreTableSchema(ss, item.DstPathId, *operation);
    }
    return true;
}

static NKikimrSchemeOp::TTableDescription RebuildTableDescription(
    const NKikimrSchemeOp::TTableDescription& src,
    const Ydb::Table::CreateTableRequest& scheme
) {
    NKikimrSchemeOp::TTableDescription tableDesc;
    tableDesc.Clear();
    tableDesc.MutableKeyColumnNames()->CopyFrom(src.GetKeyColumnNames());
    tableDesc.MutableKeyColumnIds()->CopyFrom(src.GetKeyColumnIds());

    THashMap<TString, ui32> columnNameToIdx;
    for (ui32 i = 0; i < src.ColumnsSize(); ++i) {
        Y_ABORT_UNLESS(columnNameToIdx.emplace(src.GetColumns(i).GetName(), i).second);
    }

    for (const auto& column : scheme.columns()) {
        // The row conversion treats an unspecified generated mode as VIRTUAL.
        if (column.has_generated_from_expression()
                && column.generated_from_expression().mode() != Ydb::Table::GeneratedExpression::MODE_STORED) {
            continue;
        }

        auto it = columnNameToIdx.find(column.name());
        Y_ABORT_UNLESS(it != columnNameToIdx.end());

        Y_ABORT_UNLESS(it->second < src.ColumnsSize());
        tableDesc.AddColumns()->CopyFrom(src.GetColumns(it->second));
    }

    for (const auto& stat : scheme.statistics()) {
        FillMultiColumnStatistics(*tableDesc.AddMultiColumnStatistics(), stat);
    }

    return tableDesc;
}

template <typename TSettings>
void FillRestoreEncryptionSettings(
    NKikimrSchemeOp::TRestoreTask& task,
    const TSettings& settings,
    const TImportInfo::TItem& item)
{
    if (settings.has_encryption_settings()) {
        auto& taskEncryptionSettings = *task.MutableEncryptionSettings();
        *taskEncryptionSettings.MutableSymmetricKey() = settings.encryption_settings().symmetric_key();
        if (item.ExportItemIV) {
            taskEncryptionSettings.SetIV(item.ExportItemIV->GetBinaryString());
        }
    }
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> RestoreTableDataPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TImportInfo& importInfo,
    ui32 itemIdx,
    TString& error
) {
    Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
    const auto& item = importInfo.Items.at(itemIdx);
    Y_ABORT_UNLESS(item.Table);

    auto propose = MakeModifySchemeTransaction(ss, txId, importInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpRestore);
    modifyScheme.SetInternal(true);

    if (!CheckValidatedRestoreDestination(ss, importInfo, item, error, &modifyScheme)) {
        return nullptr;
    }
    const TPath dstPath = TPath::Init(item.DstPathId, ss);
    Y_ABORT_UNLESS(dstPath.IsResolved());

    modifyScheme.SetWorkingDir(dstPath.Parent().PathString());

    auto& task = *modifyScheme.MutableRestore();
    task.SetTableName(dstPath.LeafName());
    *task.MutableTableDescription() = RebuildTableDescription(GetTableDescription(ss, item.DstPathId), *item.Table);

    switch (importInfo.Kind) {
    case TImportInfo::EKind::S3:
        {
            auto settings = importInfo.GetS3Settings();
            FillRestoreEncryptionSettings(task, settings, item);
            task.SetNumberOfRetries(settings.number_of_retries());
            auto& restoreSettings = *task.MutableS3Settings();
            restoreSettings.SetEndpoint(settings.endpoint());
            restoreSettings.SetBucket(settings.bucket());
            restoreSettings.SetAccessKey(settings.access_key());
            restoreSettings.SetSecretKey(settings.secret_key());
            restoreSettings.SetObjectKeyPattern(importInfo.GetItemSrcPrefix(itemIdx));
            restoreSettings.SetUseVirtualAddressing(!settings.disable_virtual_addressing());

            switch (settings.scheme()) {
            case Ydb::Import::ImportFromS3Settings::HTTP:
                restoreSettings.SetScheme(NKikimrSchemeOp::TS3Settings::HTTP);
                break;
            case Ydb::Import::ImportFromS3Settings::HTTPS:
                restoreSettings.SetScheme(NKikimrSchemeOp::TS3Settings::HTTPS);
                break;
            default:
                Y_ABORT("Unknown scheme");
            }

            if (const auto region = settings.region()) {
                restoreSettings.SetRegion(region);
            }
        }
        break;

    case TImportInfo::EKind::FS:
        {
            auto settings = importInfo.GetFsSettings();
            FillRestoreEncryptionSettings(task, settings, item);
            task.SetNumberOfRetries(settings.number_of_retries());
            auto& restoreSettings = *task.MutableFSSettings();
            restoreSettings.SetBasePath(settings.base_path());
            restoreSettings.SetPath(importInfo.GetItemSrcPrefix(itemIdx));
        }
        break;
    }

    const auto* metadata = &item.Metadata;
    if (item.ParentIdx != Max<ui32>()) {
        Y_ABORT_UNLESS(item.ParentIdx < importInfo.Items.size());
        metadata = &importInfo.Items[item.ParentIdx].Metadata;
    }

    if (importInfo.ShouldValidateFileChecksum(*metadata)) {
        task.SetValidateChecksums(true);
    }

    if (importInfo.ShouldValidateTableChecksum()) {
        if (const auto& checksum = item.Metadata.GetTableChecksum(); checksum && !checksum->Error) {
            task.SetTableChecksumAlgorithm(checksum->Algorithm);
        }
    }

    return propose;
}

THolder<TEvSchemeShard::TEvCancelTx> CancelRestoreTableDataPropose(
    const TImportInfo& importInfo,
    TTxId restoreTxId
) {
    auto propose = MakeHolder<TEvSchemeShard::TEvCancelTx>();

    auto& record = propose->Record;
    record.SetTxId(importInfo.Id);
    record.SetTargetTxId(ui64(restoreTxId));

    return propose;
}

THolder<TEvIndexBuilder::TEvCreateRequest> BuildIndexPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TImportInfo& importInfo,
    ui32 itemIdx,
    const TString& uid
) {
    Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
    const auto& item = importInfo.Items.at(itemIdx);
    Y_ABORT_UNLESS(item.Table);

    NKikimrIndexBuilder::TIndexBuildSettings settings;

    const TPath dstPath = TPath::Init(item.DstPathId, ss);
    settings.set_source_path(dstPath.PathString());
    if (ss->MaxRestoreBuildIndexShardsInFlight) {
        settings.set_max_shards_in_flight(ss->MaxRestoreBuildIndexShardsInFlight);
    }

    Y_ABORT_UNLESS(item.NextIndexIdx < item.Table->indexes_size());
    settings.mutable_index()->CopyFrom(item.Table->indexes(item.NextIndexIdx));

    if (settings.mutable_index()->type_case() == Ydb::Table::TableIndex::TypeCase::TYPE_NOT_SET) {
        settings.mutable_index()->mutable_global_index();
    }

    const TPath domainPath = TPath::Init(importInfo.DomainPathId, ss);
    auto propose = MakeHolder<TEvIndexBuilder::TEvCreateRequest>(ui64(txId), domainPath.PathString(), std::move(settings));
    auto& request = propose->Record;
    (*request.MutableOperationParams()->mutable_labels())["uid"] = uid;
    request.SetInternal(true);

    return propose;
}

THolder<TEvIndexBuilder::TEvCancelRequest> CancelIndexBuildPropose(
    TSchemeShard* ss,
    const TImportInfo& importInfo,
    TTxId indexBuildId
) {
    const TPath domainPath = TPath::Init(importInfo.DomainPathId, ss);
    return MakeHolder<TEvIndexBuilder::TEvCancelRequest>(ui64(indexBuildId), domainPath.PathString(), ui64(indexBuildId));
}

static bool HasSavedTopicRanges(const Ydb::Topic::DescribeTopicResult& topic) {
    // A single partition covers the whole key space and has no explicit bounds.
    if (topic.partitions_size() == 1 && topic.partitioning_settings().min_active_partitions() == 1) {
        return true;
    }

    return AnyOf(topic.partitions(), [](const auto& partition) {
        return partition.has_key_range();
    });
}

static bool RestoreTopicPartitionBoundaries(
    const Ydb::Topic::DescribeTopicResult& topic,
    NKikimrSchemeOp::TCreateCdcStream& stream,
    TString& error)
{
    if (topic.partitions_size() != topic.partitioning_settings().min_active_partitions()) {
        error = "CDC topic partition count does not match min_active_partitions";
        return false;
    }

    TStringBuf previousEnd;
    for (int i = 0; i < topic.partitions_size(); ++i) {
        const auto& partition = topic.partitions(i);
        if (partition.partition_id() != i) {
            error = TStringBuilder() << "Unexpected CDC topic partition id " << partition.partition_id() << " at position " << i;
            return false;
        }

        const auto& range = partition.key_range();
        if (range.from_bound() != previousEnd) {
            error = TStringBuilder() << "Unexpected lower bound for CDC topic partition " << i;
            return false;
        }

        const bool last = i + 1 == topic.partitions_size();
        const bool unbounded = range.to_bound().empty();
        if (unbounded != last) {
            error = TStringBuilder() << "Invalid upper bound for CDC topic partition " << i;
            return false;
        }

        if (!last) {
            stream.AddTopicPartitionBoundaries(range.to_bound());
            previousEnd = range.to_bound();
        }
    }

    stream.SetTopicPartitions(topic.partitions_size());
    return true;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateChangefeedPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TImportInfo& importInfo,
    const TImportInfo::TItem& item,
    TString& error
) {
    Y_ABORT_UNLESS(item.NextChangefeedIdx < item.Changefeeds.GetChangefeeds().size());

    const auto& importChangefeedTopic = item.Changefeeds.GetChangefeeds()[item.NextChangefeedIdx];
    const auto& changefeed = importChangefeedTopic.GetChangefeed();
    const auto& topic = importChangefeedTopic.GetTopic();

    const TPath dstPath = TPath::Init(item.DstPathId, ss);
    if (!dstPath->IsTable()) {
        error = TStringBuilder() << "Cannot restore a changefeed on " << dstPath.PathString()
            << ": changefeeds require a row table";
        return nullptr;
    }

    auto propose = MakeModifySchemeTransaction(ss, txId, importInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateCdcStream);
    modifyScheme.SetInternal(true);
    auto& cdcStream = *modifyScheme.MutableCreateCdcStream();

    modifyScheme.SetWorkingDir(dstPath.Parent().PathString());
    cdcStream.SetTableName(dstPath.LeafName());

    auto& cdcStreamDescription = *cdcStream.MutableStreamDescription();
    Ydb::StatusIds::StatusCode status;
    if (!FillChangefeedDescription(cdcStreamDescription, changefeed, status, error)) {
        return nullptr;
    }

    if (topic.has_retention_period()) {
        cdcStream.SetRetentionPeriodSeconds(topic.retention_period().seconds());
    }

    if (topic.has_partitioning_settings()) {
        const auto& settings = topic.partitioning_settings();
        const bool topicAutoPartitioning = settings.has_auto_partitioning_settings()
            && settings.auto_partitioning_settings().strategy() != Ydb::Topic::AUTO_PARTITIONING_STRATEGY_DISABLED;
        const i64 minActivePartitions = settings.min_active_partitions();
        const bool staticJsonTopic = !topicAutoPartitioning
            && cdcStreamDescription.GetFormat() != NKikimrSchemeOp::ECdcStreamFormatProto;

        const auto& table = *ss->Tables.at(dstPath->PathId);
        Y_ABORT_UNLESS(!table.KeyColumnIds.empty());
        const auto keyType = table.Columns.at(table.KeyColumnIds.front()).PType.GetTypeId();

        if (staticJsonTopic && HasSavedTopicRanges(topic)) {
            if (!RestoreTopicPartitionBoundaries(topic, cdcStream, error)) {
                return nullptr;
            }
        } else if (EqualToOneOf(keyType, NScheme::NTypeIds::Uint32, NScheme::NTypeIds::Uint64)) {
            if (minActivePartitions < 0) {
                error = "minActivePartitions must be >= 0";
                return nullptr;
            }
            if (minActivePartitions > Max<ui32>()) {
                // Internal fields are uint32, a larger value would silently truncate.
                error = TStringBuilder() << "min_active_partitions must not exceed " << Max<ui32>();
                return nullptr;
            }
            cdcStream.SetTopicPartitions(std::max<i64>(minActivePartitions, 1));
        }

        if (settings.has_auto_partitioning_settings()) {
            cdcStream.SetTopicAutoPartitioning(topicAutoPartitioning);

            i64 maxActivePartitions = settings.max_active_partitions();
            if (maxActivePartitions < 0) {
                error = "maxActivePartitions must be >= 0";
                return nullptr;
            } else if (maxActivePartitions == 0) {
                // Unset max keeps the historical ceiling of 50, but never
                // below the requested min. The effective value is
                // materialized on the wire so older schemeshards keep
                // accepting the request during a rolling upgrade.
                maxActivePartitions = std::max<i64>(cdcStream.GetTopicPartitions(), 50);
            }
            if (maxActivePartitions > Max<ui32>()) {
                // Internal fields are uint32, a larger value would silently truncate.
                error = TStringBuilder() << "max_active_partitions must not exceed " << Max<ui32>();
                return nullptr;
            }
            cdcStream.SetMaxPartitionCount(maxActivePartitions);
        }
    }
    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateConsumersPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TImportInfo& importInfo,
    TImportInfo::TItem& item
) {
    using google::protobuf::util::TimeUtil;

    Y_ABORT_UNLESS(item.NextChangefeedIdx < item.Changefeeds.GetChangefeeds().size());

    const auto& importChangefeedTopic = item.Changefeeds.GetChangefeeds()[item.NextChangefeedIdx];
    const auto& topic = importChangefeedTopic.GetTopic();

    auto propose = MakeModifySchemeTransaction(ss, txId, importInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterPersQueueGroup);
    auto& pqGroup = *modifyScheme.MutableAlterPersQueueGroup();

    const TPath dstPath = TPath::Init(item.DstPathId, ss);
    const TString changefeedPath = dstPath.PathString() + "/" + importChangefeedTopic.GetChangefeed().name();
    modifyScheme.SetWorkingDir(changefeedPath);
    modifyScheme.SetInternal(true);

    pqGroup.SetName("streamImpl");

    auto describeSchemeResult = GetDescription(ss, changefeedPath + "/streamImpl");

    const auto& response = describeSchemeResult->GetRecord().GetPathDescription();
    item.StreamImplPathId = {response.GetSelf().GetSchemeshardId(), response.GetSelf().GetPathId()};
    pqGroup.CopyFrom(response.GetPersQueueGroup());

    pqGroup.ClearTotalGroupCount();
    pqGroup.MutablePQTabletConfig()->ClearPartitionKeySchema();

    auto* tabletConfig = pqGroup.MutablePQTabletConfig();
    const auto& pqConfig = AppData()->PQConfig;

    for (const auto& consumer : topic.consumers()) {
        auto& addedConsumer = *tabletConfig->AddConsumers();
        auto consumerName = NPersQueue::ConvertNewConsumerName(consumer.name(), pqConfig);
        addedConsumer.SetName(consumerName);
        if (consumer.important()) {
            addedConsumer.SetImportant(true);
        }

        addedConsumer.SetAvailabilityPeriodMs(TimeUtil::DurationToMilliseconds(consumer.availability_period()));
        if (consumer.has_shared_consumer_type()) {
            const auto& sharedConsumerType = consumer.shared_consumer_type();
            addedConsumer.SetType(::NKikimrPQ::TPQTabletConfig_EConsumerType::TPQTabletConfig_EConsumerType_CONSUMER_TYPE_MLP);
            addedConsumer.SetKeepMessageOrder(sharedConsumerType.keep_messages_order());
            addedConsumer.SetDefaultProcessingTimeoutSeconds(TimeUtil::DurationToSeconds(sharedConsumerType.default_processing_timeout()));
            addedConsumer.SetDefaultDelayMessageTimeMs(TimeUtil::DurationToMilliseconds(sharedConsumerType.receive_message_delay()));
            addedConsumer.SetDefaultReceiveMessageWaitTimeMs(TimeUtil::DurationToMilliseconds(sharedConsumerType.receive_message_wait_time()));
            const auto& deadLetterPolicy = sharedConsumerType.dead_letter_policy();

            if (sharedConsumerType.has_dead_letter_policy() && deadLetterPolicy.enabled()) {
                const auto& deadLetterPolicy = sharedConsumerType.dead_letter_policy();
                addedConsumer.SetDeadLetterPolicyEnabled(true);
                if (deadLetterPolicy.has_condition()) {
                    addedConsumer.SetMaxProcessingAttempts(deadLetterPolicy.condition().max_processing_attempts());
                }

                if (deadLetterPolicy.has_move_action()) {
                    addedConsumer.SetDeadLetterPolicy(::NKikimrPQ::TPQTabletConfig_EDeadLetterPolicy::TPQTabletConfig_EDeadLetterPolicy_DEAD_LETTER_POLICY_MOVE);
                    addedConsumer.SetDeadLetterQueue(deadLetterPolicy.move_action().dead_letter_queue());
                } else if (deadLetterPolicy.has_delete_action()) {
                    addedConsumer.SetDeadLetterPolicy(::NKikimrPQ::TPQTabletConfig_EDeadLetterPolicy::TPQTabletConfig_EDeadLetterPolicy_DEAD_LETTER_POLICY_DELETE);
                } else {
                    addedConsumer.SetDeadLetterPolicy(::NKikimrPQ::TPQTabletConfig_EDeadLetterPolicy::TPQTabletConfig_EDeadLetterPolicy_DEAD_LETTER_POLICY_UNSPECIFIED);
                }
            } else {
                addedConsumer.SetDeadLetterPolicyEnabled(false);
            }
        } else {
            addedConsumer.SetType(::NKikimrPQ::TPQTabletConfig_EConsumerType::TPQTabletConfig_EConsumerType_CONSUMER_TYPE_STREAMING);
        }
    }

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateTopicPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TImportInfo& importInfo,
    ui32 itemIdx,
    TString& error
) {
    Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
    const auto& item = importInfo.Items.at(itemIdx);
    Y_ABORT_UNLESS(item.Topic);

    const TPath domainPath = TPath::Init(importInfo.DomainPathId, ss);
    const TString database = domainPath.PathString();

    std::pair<TString, TString> wdAndPath;
    if (!TrySplitPathByDb(item.DstPathName, database, wdAndPath, error)) {
        return nullptr;
    }

    const auto& [workingDir, name] = wdAndPath;

    auto propose = MakeModifySchemeTransaction(ss, txId, importInfo);
    auto& record = propose->Record;
    auto& modifyScheme = *record.AddTransaction();

    if (auto result = NPQ::NSchema::ProposeCreateTopic(modifyScheme, *item.Topic, database, workingDir, name); !result) {
        error = std::move(result.GetErrorMessage());
        return nullptr;
    }

    return propose;
}

} // NSchemeShard
} // NKikimr
