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
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>
#include <ydb/core/tx/schemeshard/index/index_utils.h>
#include <ydb/core/ydb_convert/kesus_description.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/topic_description.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <google/protobuf/util/time_util.h>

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

bool FillRowTableIndexesForRestore(
    NKikimrSchemeOp::TIndexedTableCreationConfig& out, const Ydb::Table::CreateTableRequest& scheme,
    const NBackup::TMetadata& metadata, bool buildIndexes, bool enableCompactFulltext,
    Ydb::StatusIds::StatusCode& status, TString& error)
{
    if (!AnyOf(scheme.indexes(), [](const auto& index) { return index.has_local_bloom_filter_index(); })) {
        return buildIndexes || FillIndexDescription(out, scheme, enableCompactFulltext, status, error);
    }

    const bool named = AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject();
    const auto& anonymousPrefixes = metadata.GetAnonymousBloomPrefixes();
    THashMap<TStringBuf, ui32> nameCounts;
    THashSet<TStringBuf> schemeObjectNames;
    for (const auto& index : scheme.indexes()) {
        ++nameCounts[index.name()];
        if (!index.has_local_bloom_filter_index()) {
            schemeObjectNames.insert(index.name());
        }
    }
    if (named && !anonymousPrefixes) {
        for (const auto& column : scheme.columns()) {
            if (column.has_from_sequence()) {
                ++nameCounts[column.from_sequence().name()];
            }
        }
    }
    THashSet<ui32> bloomPrefixes;
    for (const auto& index : scheme.indexes()) {
        if (!index.has_local_bloom_filter_index()) {
            continue;
        }

        const ui32 length = index.index_columns_size();
        if (length == 0 || index.index_columns_size() > scheme.primary_key_size() ||
                !std::equal(index.index_columns().begin(), index.index_columns().end(), scheme.primary_key().begin())) {
            error = TStringBuilder() << "Local bloom index '" << index.name() << "' must cover a non-empty prefix of the primary key";
            return false;
        }
        if (!index.data_columns().empty()) {
            error = TStringBuilder() << "Data columns are not supported for local bloom index '" << index.name() << "'";
            return false;
        }
        const auto& bloom = index.local_bloom_filter_index();
        const double fpp = bloom.has_false_positive_probability() ? bloom.false_positive_probability() : NTable::DefaultBloomFilterFpp;
        if (!(fpp > 0.0 && fpp < 1.0)) {
            error = TStringBuilder() << "Local bloom index '" << index.name() << "': false_positive_probability must be in range (0, 1)";
            return false;
        }

        auto* prefix = out.MutableTableDescription()->MutablePartitionConfig()->AddByKeyFilterPrefixes();
        prefix->SetPrefixLength(length);
        prefix->SetFalsePositiveProbability(fpp);
        if (named) {
            if (index.name().empty() || !bloomPrefixes.insert(length).second) {
                error = "Local bloom indexes must have a name and distinct primary-key prefixes";
                return false;
            }

            // A legacy anonymous filter's synthesized name can also name a real index or sequence.
            const bool anonymousFilter = anonymousPrefixes
                ? anonymousPrefixes->contains(length)
                : nameCounts.at(index.name()) > 1 && index.name() == (TStringBuilder() << "idx_bloom_" << length);
            if (anonymousFilter) {
                continue;
            }
            if (!schemeObjectNames.insert(index.name()).second) {
                error = TStringBuilder() << "Conflicting index definitions for '" << index.name() << "'";
                return false;
            }
            auto* desc = out.AddIndexDescription();
            desc->SetName(index.name());
            desc->SetType(NKikimrSchemeOp::EIndexTypeLocalBloomFilter);
            desc->SetState(NKikimrSchemeOp::EIndexStateReady);
            desc->MutableKeyColumnNames()->CopyFrom(index.index_columns());
            desc->MutableBloomFilterDescription()->SetFalsePositiveProbability(fpp);
        }
    }
    if (buildIndexes) {
        return true;
    }
    return FillIndexDescription(out, scheme, enableCompactFulltext, status, error, [](const auto& index) {
        return !index.has_local_bloom_filter_index();
    });
}

using TImplTableSchemes = TVector<std::pair<TStringBuf, const Ydb::Table::CreateTableRequest*>>;

THashMap<TStringBuf, TImplTableSchemes> GetMaterializedIndexSchemes(const TImportInfo& importInfo, const TImportInfo::TItem& item) {
    THashMap<TStringBuf, TImplTableSchemes> schemes;
    const auto add = [&](TStringBuf path, const Ydb::Table::CreateTableRequest& scheme) {
        schemes[path.Before('/')].emplace_back(path.After('/'), &scheme);
    };
    if (!item.MaterializedIndexes.empty()) {
        for (const auto& [metadata, scheme] : item.MaterializedIndexes) {
            add(metadata.ImplTablePrefix, scheme);
        }
    } else {
        const TString prefix = TStringBuilder() << item.DstPathName << "/";
        for (ui32 idx : item.ChildItems) {
            const auto& child = importInfo.Items.at(idx);
            TStringBuf path(child.DstPathName);
            if (child.Table && path.SkipPrefix(prefix)) {
                add(path, *child.Table);
            }
        }
    }
    return schemes;
}

// Check the backed-up implementation tables against the destination layout and restore their sequence positions.
bool PrepareIndexMaterialization(
    const NKikimrSchemeOp::TTableDescription& baseTable,
    NKikimrSchemeOp::TIndexCreationConfig& indexDesc,
    const TImplTableSchemes& schemes,
    TString& error
) {
    THashMap<TString, NKikimrSchemeOp::TTableDescription> expected;
    for (auto& tbl: NTableIndex::CalcIndexImplTables(baseTable, indexDesc)) {
        expected[tbl.GetName()] = std::move(tbl);
    }

    for (const auto& [implTableName, scheme] : schemes) {
        auto expectedIt = expected.find(implTableName);
        if (expectedIt == expected.end()) {
            error = TStringBuilder() << "materialized index '" << indexDesc.GetName()
                << "' has an impl table '" << implTableName << "' unexpected in this database";
            return false;
        }

        NKikimrSchemeOp::TTableDescription backupDesc;
        Ydb::StatusIds::StatusCode status;
        TString parseError;
        if (!FillColumnDescription(backupDesc, scheme->columns(), status, parseError)) {
            error = TStringBuilder() << "cannot parse the materialized scheme of '" << indexDesc.GetName() << "/"
                << implTableName << "': " << parseError;
            return false;
        }
        backupDesc.MutableKeyColumnNames()->CopyFrom(scheme->primary_key());

        google::protobuf::util::MessageDifferencer diff;
        // TypeId is redundant with Type, and the backup scheme is parsed without it.
        diff.IgnoreField(NKikimrSchemeOp::TColumnDescription::descriptor()->FindFieldByName("TypeId"));
        const auto& expectedTable = expectedIt->second;
        if (!std::ranges::equal(backupDesc.GetColumns(), expectedTable.GetColumns(),
                [&](const auto& a, const auto& b) { return diff.Compare(a, b); })
                || !std::ranges::equal(backupDesc.GetKeyColumnNames(), expectedTable.GetKeyColumnNames())) {
            error = TStringBuilder() << "materialized index '" << indexDesc.GetName()
                << "' has a scheme incompatible with this database";
            return false;
        }
        // The layout comparison above also checked which columns use an index-owned sequence.
        // Transfer its cursor from the child scheme into the create request for that impl table.
        for (const auto& column : scheme->columns()) {
            if (!column.has_from_sequence()) {
                continue;
            }
            const auto& sequence = column.from_sequence();
            if (!sequence.set_val().has_next_value() || !sequence.set_val().has_next_used()) {
                error = TStringBuilder() << "Missing position of sequence '" << sequence.name()
                    << "' in materialized index '" << indexDesc.GetName() << "/" << implTableName << "'";
                return false;
            }
            int position = 0;
            if (implTableName == NTableIndex::NKMeans::PrefixTable) {
                position = NTableIndex::NKMeans::PrefixTablePosition;
            } else if (indexDesc.GetType() == NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance) {
                position = NTableIndex::NFulltext::PostingTablePosition;
            }
            auto* saved = indexDesc.MutableIndexImplTableDescriptions(position)->AddSequences();
            saved->SetName(sequence.name());
            saved->MutableSetVal()->SetNextValue(sequence.set_val().next_value());
            saved->MutableSetVal()->SetNextUsed(sequence.set_val().next_used());
        }
        expected.erase(expectedIt);
    }
    if (!expected.empty()) {
        error = TStringBuilder() << "materialized index '" << indexDesc.GetName()
            << "' is missing impl table '" << expected.begin()->first << "'";
        return false;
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
        if (!FillTableDescription(modifyScheme, *item.Table, ss->TableProfiles, status, error, true)) {
            return nullptr;
        }

        if (!FillRowTableIndexesForRestore(indexedTable, *item.Table, item.Metadata, NeedToBuildIndexes(importInfo, itemIdx),
                ss->EnableCompactFulltextIndex, status, error)) {
            return nullptr;
        }

        // Indexes whose materialized data in the backup does not fit the layout created in this
        // database (e.g. a compact fulltext index restored with EnableCompactFulltextIndex off) are
        // not created materialized here. Instead they are left out of the create request and built
        // from the restored table data afterwards (see PrepareNextBuildableIndex).
        if (indexedTable.IndexDescriptionSize()) {
            const auto& baseTable = indexedTable.GetTableDescription();

            // Recheck the persisted child schemes when proposing the actual create. The
            // destination layout can change after the getter validates the backup.
            const auto materializedIndexes = GetMaterializedIndexSchemes(importInfo, item);

            std::vector<NKikimrSchemeOp::TIndexCreationConfig> compatible;
            compatible.reserve(indexedTable.IndexDescriptionSize());
            for (auto& indexDesc : *indexedTable.MutableIndexDescription()) {
                if (indexDesc.GetType() == NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
                    // A named prefix filter belongs to the base table and has no materialized files.
                    compatible.push_back(indexDesc);
                    continue;
                }
                TString indexError;
                const auto* schemes = materializedIndexes.FindPtr(indexDesc.GetName());
                if (schemes && PrepareIndexMaterialization(baseTable, indexDesc, *schemes, indexError)) {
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

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CreateTablePropose(
    TSchemeShard* ss,
    TTxId txId,
    const TImportInfo& importInfo,
    ui32 itemIdx
) {
    TString unused;
    TVector<TString> unusedIndexesToBuild;
    return CreateTablePropose(ss, txId, importInfo, itemIdx, unused, unusedIndexesToBuild);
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
        auto it = columnNameToIdx.find(column.name());
        Y_ABORT_UNLESS(it != columnNameToIdx.end());

        Y_ABORT_UNLESS(it->second < src.ColumnsSize());
        tableDesc.MutableColumns()->Add()->CopyFrom(src.GetColumns(it->second));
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
    ui32 itemIdx
) {
    Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
    const auto& item = importInfo.Items.at(itemIdx);
    Y_ABORT_UNLESS(item.Table);

    auto propose = MakeModifySchemeTransaction(ss, txId, importInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpRestore);
    modifyScheme.SetInternal(true);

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

    if (!metadata->HasVersion() || metadata->GetVersion() > 0) {
        task.SetValidateChecksums(!importInfo.GetSkipChecksumValidation());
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

    auto propose = MakeModifySchemeTransaction(ss, txId, importInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateCdcStream);
    modifyScheme.SetInternal(true);
    auto& cdcStream = *modifyScheme.MutableCreateCdcStream();

    const TPath dstPath = TPath::Init(item.DstPathId, ss);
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

    auto tableDesc = GetTableDescription(ss, dstPath->PathId);
    Y_ABORT_UNLESS(!tableDesc.GetKeyColumnIds().empty());
    const auto& keyId = tableDesc.GetKeyColumnIds()[0];
    bool isPartitioningAvailable = false;

    // Explicit specification of the number of partitions when creating CDC
    // is possible only if the first component of the primary key
    // of the source table is Uint32 or Uint64
    for (const auto& column : tableDesc.GetColumns()) {
        if (column.GetId() == keyId) {
            isPartitioningAvailable = column.GetType() == "Uint32" || column.GetType() == "Uint64";
            break;
        }
    }

    if (topic.has_partitioning_settings()) {
        if (isPartitioningAvailable) {
            i64 minActivePartitions =
                topic.partitioning_settings().min_active_partitions();
            if (minActivePartitions < 0) {
                error = "minActivePartitions must be >= 0";
                return nullptr;
            } else if (minActivePartitions == 0) {
                minActivePartitions = 1;
            }
            if (minActivePartitions > Max<ui32>()) {
                // Internal fields are uint32, a larger value would silently truncate.
                error = TStringBuilder() << "min_active_partitions must not exceed " << Max<ui32>();
                return nullptr;
            }
            cdcStream.SetTopicPartitions(minActivePartitions);
        }

        if (topic.partitioning_settings().has_auto_partitioning_settings()) {
            auto& partitioningSettings = topic.partitioning_settings().auto_partitioning_settings();
            cdcStream.SetTopicAutoPartitioning(partitioningSettings.strategy() != ::Ydb::Topic::AutoPartitioningStrategy::AUTO_PARTITIONING_STRATEGY_DISABLED);

            i64 maxActivePartitions =
                topic.partitioning_settings().max_active_partitions();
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
