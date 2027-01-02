#include "schemeshard_export_flow_proposals.h"

#include "schemeshard_table_scheme_snapshot.h"
#include "schemeshard_path_describer.h"
#include "schemeshard_xxport__helpers.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/backup/common/index_metadata_scheme.h>
#include <ydb/core/backup/common/fields_wrappers.h>
#include <ydb/core/protos/data_format_settings.pb.h>
#include <ydb/core/protos/fs_settings.pb.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/ydb_convert/compression.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/public/api/protos/ydb_export.pb.h>

#include <util/generic/algorithm.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <algorithm>
#include <type_traits>

namespace NKikimr {
namespace NSchemeShard {

THolder<TEvSchemeShard::TEvModifySchemeTransaction> MkDirPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo
) {
    auto propose = MakeModifySchemeTransaction(ss, txId, exportInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpMkDir);
    modifyScheme.SetInternal(true);

    const TPath domainPath = TPath::Init(exportInfo.DomainPathId, ss);
    modifyScheme.SetWorkingDir(domainPath.PathString());

    auto& mkDir = *modifyScheme.MutableMkDir();
    mkDir.SetName(Sprintf("export-%" PRIu64, exportInfo.Id));

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> CopyTablesPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo
) {
    auto propose = MakeModifySchemeTransaction(ss, txId, exportInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables);
    modifyScheme.SetInternal(true);

    auto& copyTables = *modifyScheme.MutableCreateConsistentCopyTables()->MutableCopyTableDescriptions();
    copyTables.Reserve(exportInfo.Items.size());

    for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
        const auto& item = exportInfo.Items.at(itemIdx);
        if (!IsPathTypeTable(item)) {
            continue;
        }

        auto& desc = *copyTables.Add();
        desc.SetSrcPath(item.SourcePathName);
        item.SourcePathId.ToProto(desc.MutableExpectedSourcePathId());
        desc.SetDstPath(ExportItemPathName(ss, exportInfo, itemIdx));
        desc.SetOmitIndexes(!exportInfo.IncludeIndexData);
        desc.SetOmitFollowers(true);
        desc.SetIsBackup(true);
        desc.SetCaptureTableSchemeSnapshot(exportInfo.Kind == TExportInfo::EKind::S3 || exportInfo.Kind == TExportInfo::EKind::FS);
    }

    return propose;
}

static THolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder> DescribeExportTable(TSchemeShard* ss, const TPathId& pathId,
        bool returnSetVal = false) {
    NKikimrSchemeOp::TDescribeOptions opts;
    opts.SetReturnPartitioningInfo(false);
    opts.SetReturnPartitionConfig(true);
    opts.SetReturnBoundaries(true);
    opts.SetReturnIndexTableBoundaries(true);
    opts.SetShowPrivateTable(true);
    opts.SetReturnSetVal(returnSetVal);

    return DescribePath(ss, TlsActivationContext->AsActorContext(), pathId, opts);
}

static const NKikimrSchemeOp::TBackupTask* FindTableSchemeSnapshot(TSchemeShard* ss, const TPath& path) {
    if (!path.IsResolved() || path.IsDeleted()) {
        return nullptr;
    }

    if (!path->IsTable() && !path->IsColumnTable()) {
        return nullptr;
    }

    return ss->TableSchemeSnapshots.FindPtr(path.Base()->PathId);
}

static bool ValidateMaterializedIndexDescriptions(const NKikimrSchemeOp::TTableDescription& table, TString& error) {
    for (const auto& index : table.GetTableIndexes()) {
        if (index.GetType() == NKikimrSchemeOp::EIndexTypeInvalid) {
            error = TStringBuilder() << "Invalid type of index '" << index.GetName() << "' in table description";
            return false;
        }
        if (!NBackup::RequiresIndexRebuild(index.GetType()) && !HasCompleteIndexImplTableDescriptions(index, &error)) {
            return false;
        }
    }
    return true;
}

static TConclusion<TVector<NBackup::TIndexMetadata>> PrepareIndexExportMetadata(const NKikimrSchemeOp::TTableDescription& table, bool encrypted) {
    try {
        TString error;
        if (!ValidateMaterializedIndexDescriptions(table, error)) {
            return TConclusionStatus::Fail(error);
        }

        if (!encrypted) {
            // Plaintext exports use the impl table paths directly.
            return TVector<NBackup::TIndexMetadata>{};
        }

        Ydb::Table::CreateTableRequest scheme;
        NKikimrMiniKQL::TType mkqlKeyType;
        FillColumnDescription(scheme, mkqlKeyType, table);
        FillTableBoundary(scheme, table, mkqlKeyType);
        FillIndexDescription(scheme, table);

        const auto& featureFlags = AppData()->FeatureFlags;
        const ui32 changefeedsCount = featureFlags.GetEnableChangefeedsExport() ? table.CdcStreamsSize() : 0;
        return NBackup::MakeIndexesMetadata(NBackup::GetBackupIndexes(scheme), changefeedsCount + 1, encrypted);
    } catch (const yexception& e) {
        return TConclusionStatus::Fail(TStringBuilder() << "Cannot convert table description for index export: " << e.what());
    }
}

TConclusion<TVector<NBackup::TIndexMetadata>> PrepareIndexExportMetadata(TSchemeShard* ss, const TPathId& tablePathId, bool encrypted) {
    auto result = DescribeExportTable(ss, tablePathId);
    auto& table = *result->MutableRecord()->MutablePathDescription()->MutableTable();
    FilterExportIndexes(ss, tablePathId, table, /*includeIndexData=*/ true);
    return PrepareIndexExportMetadata(table, encrypted);
}

static const NKikimrSchemeOp::TIndexExportPrefixes* GetPersistedIndexExportPrefixes(const TExportInfo& exportInfo, ui32 itemIdx) {
    if (itemIdx >= exportInfo.ExportMetadata.SchemaMappingSize()) {
        return nullptr;
    }

    const auto& mapping = exportInfo.ExportMetadata.GetSchemaMapping(itemIdx);
    return mapping.HasIndexExportPrefixes() ? &mapping.GetIndexExportPrefixes() : nullptr;
}

static bool HasExportPrefix(const NKikimrSchemeOp::TIndexExportPrefixes& prefixes, TStringBuf implTablePrefix) {
    return AnyOf(prefixes.GetIndexes(), [&](const auto& entry) {
        return entry.GetImplTablePrefix() == implTablePrefix && !entry.GetExportPrefix().empty();
    });
}

static TString CheckTableIndexCopies(const TPath& copy, TStringBuf sourcePath, const NKikimrSchemeOp::TTableDescription& table,
        const THashSet<TStringBuf>* planned, const NKikimrSchemeOp::TIndexExportPrefixes* prefixes) {
    TString error;
    if (!ValidateMaterializedIndexDescriptions(table, error)) {
        return error;
    }

    const TString changed = TStringBuilder() << "Materialized indexes changed before copying " << sourcePath;
    size_t expectedCount = 0;

    for (const auto& index : table.GetTableIndexes()) {
        if (TTableIndexInfo::IsLocalIndex(index.GetType()) || NBackup::RequiresIndexRebuild(index.GetType())) {
            continue;
        }

        const TVector<TString> keys(index.GetKeyColumnNames().begin(), index.GetKeyColumnNames().end());
        for (const auto& implTable : NTableIndex::GetImplTables(index.GetType(), keys)) {
            ++expectedCount;
            const TString prefix = TStringBuilder() << index.GetName() << "/" << implTable;
            const auto implCopy = copy.Child(index.GetName()).Child(TString(implTable));
            if (!planned || !planned->contains(prefix) || !implCopy.IsResolved() || implCopy.IsDeleted()) {
                return TStringBuilder() << changed << ": missing export item or copy for " << prefix;
            }
            if (prefixes && !HasExportPrefix(*prefixes, prefix)) {
                return TStringBuilder() << changed << ": missing export prefix for " << prefix;
            }
        }
    }

    if (planned && planned->size() != expectedCount) {
        return changed;
    }
    return {};
}

static TString CheckLegacyTableIndexCopies(const TPath& copy, const TExportInfo& exportInfo, ui32 itemIdx,
        const NKikimrSchemeOp::TTableDescription& table) {
    // The index items are appended after the user items in parent order.
    const auto& items = exportInfo.Items;
    const auto indexItems = std::ranges::partition_point(items, [](const auto& item) {
        return item.ParentIdx == Max<ui32>();
    });
    const auto implItems = std::ranges::equal_range(indexItems, items.end(), itemIdx, {}, &TExportInfo::TItem::ParentIdx);
    THashSet<TStringBuf> planned;
    for (const auto& item : implItems) {
        planned.insert(item.SourcePathName);
    }

    try {
        return CheckTableIndexCopies(copy, items[itemIdx].SourcePathName, table, &planned,
            GetPersistedIndexExportPrefixes(exportInfo, itemIdx));
    } catch (const yexception& e) {
        return TStringBuilder() << "Cannot validate indexes in live source scheme: " << e.what();
    }
}

TString CheckMaterializedIndexCopies(TSchemeShard* ss, const TExportInfo& exportInfo) {
    if (!exportInfo.IncludeIndexData) {
        return {};
    }

    THashMap<ui32, THashSet<TStringBuf>> itemsByTable;
    for (const auto& item : exportInfo.Items) {
        if (item.ParentIdx != Max<ui32>()) {
            itemsByTable[item.ParentIdx].insert(item.SourcePathName);
        }
    }

    for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
        const auto& item = exportInfo.Items[itemIdx];
        if (item.SourcePathType != NKikimrSchemeOp::EPathTypeTable) {
            continue;
        }

        const auto copy = TPath::Resolve(ExportItemPathName(ss, exportInfo, itemIdx), ss);
        const auto* snapshot = FindTableSchemeSnapshot(ss, copy);
        if (!snapshot) {
            continue; // Older copies and exports over the snapshot budget use the live scheme.
        }

        const auto* planned = itemsByTable.FindPtr(itemIdx);
        const auto* prefixes = GetPersistedIndexExportPrefixes(exportInfo, itemIdx);
        try {
            if (auto error = CheckTableIndexCopies(copy, item.SourcePathName, snapshot->GetTable().GetTable(), planned, prefixes)) {
                return error;
            }
        } catch (const yexception& e) {
            return TStringBuilder() << "Cannot validate indexes in table scheme snapshot: " << e.what();
        }
    }

    return {};
}

static TConclusion<TString> ComputeIndexItemSuffix(TSchemeShard* ss, const TExportInfo& exportInfo, const TExportInfo::TItem& item,
        ui32 itemIdx, bool encrypted) {
    if (!encrypted) {
        return item.SourcePathName;
    }

    Y_ABORT_UNLESS(item.ParentIdx < exportInfo.Items.size());
    const TString unlistedPrefix = TStringBuilder() << "unlisted_" << itemIdx;

    if (const auto* prefixes = GetPersistedIndexExportPrefixes(exportInfo, item.ParentIdx)) {
        // Fixed by FillExportMetadata; DataShard lists the same prefixes in the table metadata.
        for (const auto& index : prefixes->GetIndexes()) {
            if (index.GetImplTablePrefix() == item.SourcePathName) {
                return index.GetExportPrefix();
            }
        }
        return unlistedPrefix;
    }

    // Older exports lack a persisted prefix mapping. Use the same description as the parent table's backup.
    const auto& parentItem = exportInfo.Items[item.ParentIdx];
    const auto parentCopy = TPath::Resolve(ExportItemPathName(ss, exportInfo, item.ParentIdx), ss);
    const auto* snapshot = FindTableSchemeSnapshot(ss, parentCopy);
    const auto parentPath = TPath::Init(parentItem.SourcePathId, ss);
    if (!snapshot && (!parentPath.IsResolved() || parentPath.IsDeleted())) {
        return unlistedPrefix;
    }

    const auto indexes = snapshot
        ? PrepareIndexExportMetadata(snapshot->GetTable().GetTable(), encrypted)
        : PrepareIndexExportMetadata(ss, parentPath.Base()->PathId, encrypted);
    if (!indexes) {
        return indexes.GetError();
    }

    for (const auto& index : indexes.GetResult()) {
        if (index.ImplTablePrefix == item.SourcePathName) {
            return index.ExportPrefix;
        }
    }

    // Upload to a unique prefix that is never referenced by the table metadata.
    return unlistedPrefix;
}

template <typename TSettings>
TConclusion<TString> ExportItemDestinationPrefix(
    TSchemeShard* ss,
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    const TSettings& exportSettings)
{
    const auto& item = exportInfo.Items.at(itemIdx);
    const bool isIndex = item.ParentIdx != Max<ui32>();
    const ui32 settingsItemIdx = isIndex ? item.ParentIdx : itemIdx;
    Y_ABORT_UNLESS(settingsItemIdx < (ui32)exportSettings.items().size());
    TString itemPath =
        NBackup::NFieldsWrappers::GetItemDestination(exportSettings.items(settingsItemIdx));
    if (isIndex) {
        if (!itemPath.empty() && itemPath.back() != '/') {
            itemPath += '/';
        }
        auto suffix = ComputeIndexItemSuffix(ss, exportInfo, item, itemIdx,
            exportSettings.has_encryption_settings());
        if (!suffix) {
            return suffix.GetError();
        }
        itemPath += suffix.GetResult();
    }
    return itemPath;
}

TMaybe<TBlockingExportBackup> RecoverActiveBackup(TSchemeShard* ss, TExportInfo& exportInfo, ui32 itemIdx, NIceDb::TNiceDb& db) {
    auto& item = exportInfo.Items.at(itemIdx);
    const bool hasCopyTxId = exportInfo.CopyTxId != InvalidTxId;
    if ((hasCopyTxId && exportInfo.Kind == TExportInfo::EKind::YT)
        || item.WaitTxId != InvalidTxId || item.ProposedBackupTxId != InvalidTxId
        || item.State != TExportInfo::EState::Transferring
        || (!IsPathTypeTable(item) && item.SourcePathType != NKikimrSchemeOp::EPathTypeTableIndex))
    {
        return Nothing();
    }

    const auto path = TPath::Resolve(ExportItemPathName(ss, exportInfo, itemIdx), ss);
    if (!path.IsResolved() || path.IsDeleted() || path->PathState != NKikimrSchemeOp::EPathStateBackup
        || (hasCopyTxId && path->CreateTxId != exportInfo.CopyTxId)
        || (item.BackupRetryPathId && path->PathId != item.BackupRetryPathId))
    {
        return Nothing();
    }

    const auto txId = path->LastTxId;
    const auto* tx = ss->FindTx(TOperationId(txId, FirstSubTxId));
    if (!tx || tx->TxType != TTxState::TxBackup || tx->TargetPathId != path->PathId) {
        return Nothing();
    }
    // A retry on a pinned copy saves its backup ID at acceptance. Without that ID,
    // an active transaction on the copy can only be used as a dependency.
    if (item.BackupRetryPathId) {
        return TBlockingExportBackup{txId, tx->TargetPathId};
    }

    const auto* backup = FindTableBackupSettings(ss, path->PathId);
    if (!backup) {
        return Nothing();
    }
    // Encoded/checksum backups already saved their ID at acceptance on legacy SchemeShards.
    if (exportInfo.ShouldComputeTableChecksum(itemIdx)
        || backup->GetComputeTableChecksum() || backup->HasCompression() || backup->HasEncryptionSettings())
    {
        return Nothing();
    }

    const auto route = ss->TxIdToExport.find(txId);
    if (route != ss->TxIdToExport.end()
        && (route->second.first != exportInfo.Id || route->second.second != itemIdx))
    {
        return Nothing();
    }

    // Planning removes the settings row before shard uploads finish. The remaining
    // transaction may belong to another backup on this copy, so only wait for its lock.
    const bool settingsMissing = !backup->HasTableName();
    if (settingsMissing) {
        const auto exportPath = TPath::Init(exportInfo.ExportPathId, ss);
        const bool isBackupCopy = item.SourcePathType == NKikimrSchemeOp::EPathTypeColumnTable
            ? path.IsReadOnlyColumnTable()
            : path.IsBackupTable();
        if ((tx->State != TTxState::ProposedWaitParts && tx->State != TTxState::Aborting)
            || !isBackupCopy || !exportPath.IsResolved() || exportPath.IsDeleted()
            || TPath::Resolve(exportPath.PathString(), ss) != exportPath)
        {
            return Nothing();
        }
    }

    bool matches = false;
    switch (exportInfo.Kind) {
    case TExportInfo::EKind::S3: {
        Ydb::Export::ExportToS3Settings settings;
        if ((!settingsMissing && !backup->HasS3Settings()) || !settings.ParseFromString(exportInfo.Settings)
            || !settings.compression().empty() || settings.has_encryption_settings())
        {
            return Nothing();
        }
        if (settingsMissing) {
            return TBlockingExportBackup{txId, tx->TargetPathId};
        }
        const auto prefix = ExportItemDestinationPrefix(ss, exportInfo, itemIdx, settings);
        if (!prefix) {
            return Nothing();
        }
        const auto& active = backup->GetS3Settings();
        matches = active.GetEndpoint() == settings.endpoint() && active.GetBucket() == settings.bucket()
            && active.GetObjectKeyPattern() == prefix.GetResult()
            && active.GetScheme() == (settings.scheme() == Ydb::Export::ExportToS3Settings::HTTP
                ? NKikimrSchemeOp::TS3Settings::HTTP : NKikimrSchemeOp::TS3Settings::HTTPS);
        break;
    }
    case TExportInfo::EKind::FS: {
        Ydb::Export::ExportToFsSettings settings;
        if ((!settingsMissing && !backup->HasFSSettings()) || !settings.ParseFromString(exportInfo.Settings)
            || !settings.compression().empty() || settings.has_encryption_settings())
        {
            return Nothing();
        }
        if (settingsMissing) {
            return TBlockingExportBackup{txId, tx->TargetPathId};
        }
        const auto prefix = ExportItemDestinationPrefix(ss, exportInfo, itemIdx, settings);
        if (!prefix) {
            return Nothing();
        }
        matches = backup->GetFSSettings().GetBasePath() == settings.base_path()
            && backup->GetFSSettings().GetPath() == prefix.GetResult();
        break;
    }
    case TExportInfo::EKind::YT: {
        Ydb::Export::ExportToYtSettings settings;
        if (!backup->HasYTSettings() || !settings.ParseFromString(exportInfo.Settings)
            || itemIdx >= static_cast<ui32>(settings.items_size()))
        {
            return Nothing();
        }
        const auto& active = backup->GetYTSettings();
        matches = active.GetHost() == settings.host() && active.GetPort() == settings.port()
            && active.GetTablePattern() == settings.items(itemIdx).destination_path();
        break;
    }
    }
    if (!matches) {
        return Nothing();
    }

    // A downgrade between copy and backup can leave only CopyTxId persisted.
    // It identifies the copy, but does not prove ownership of the active backup.
    if (hasCopyTxId) {
        return TBlockingExportBackup{txId, tx->TargetPathId};
    }

    // Legacy SchemeShards could accept an ordinary backup without saving its ID before a lost reply.
    item.WaitTxId = txId;
    ss->TxIdToExport[txId] = {exportInfo.Id, itemIdx};
    ss->PersistExportItemState(db, exportInfo, itemIdx);
    return Nothing();
}

template TConclusion<TString> ExportItemDestinationPrefix<Ydb::Export::ExportToS3Settings>(
    TSchemeShard* ss,
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    const Ydb::Export::ExportToS3Settings& exportSettings);

template TConclusion<TString> ExportItemDestinationPrefix<Ydb::Export::ExportToFsSettings>(
    TSchemeShard* ss,
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    const Ydb::Export::ExportToFsSettings& exportSettings);

NBackup::TEncryptionIV MakeExportIndexItemIV(const NBackup::TEncryptionIV& exportIV, ui32 itemIdx) {
    // Index impl-table items are appended after the user items, so their item
    // numbers continue the numbering of SchemaMapping items
    return NBackup::TEncryptionIV::Combine(exportIV, NBackup::EBackupFileType::Metadata, itemIdx + 1, 0);
}

TString GetExportItemIV(const TExportInfo& exportInfo, ui32 itemIdx) {
    const auto& item = exportInfo.Items.at(itemIdx);
    const ui32 mappingIdx = item.ParentIdx == Max<ui32>() ? itemIdx : item.ParentIdx;
    if (mappingIdx >= ui32(exportInfo.ExportMetadata.SchemaMappingSize())) {
        return {};
    }
    const auto& mapping = exportInfo.ExportMetadata.GetSchemaMapping(mappingIdx);
    if (item.ParentIdx == Max<ui32>()) {
        return mapping.GetIV();
    }

    // Index impl tables have no separate SchemaMapping entry. Their IVs are
    // stored on the parent table, both for the initial proposal and on restart.
    const auto& indexIVs = mapping.GetIndexIVs().GetIVs();
    if (const auto it = indexIVs.find(item.SourcePathName); it != indexIVs.end()) {
        return it->second;
    }

    // Exports created by older versions have no index IVs in the metadata.
    // Reconstruct the same IV on every retry, including after an upgrade.
    if (exportInfo.ExportMetadata.GetIV().size() != NBackup::TEncryptionIV::SIZE) {
        return {};
    }
    return MakeExportIndexItemIV(
        NBackup::TEncryptionIV::FromBinaryString(exportInfo.ExportMetadata.GetIV()), itemIdx).GetBinaryString();
}

template <typename TSettings>
TString FillEncryptionSettings(
    NKikimrSchemeOp::TBackupTask& task,
    const TSettings& settings,
    const TExportInfo& exportInfo,
    ui32 itemIdx)
{
    if (!settings.has_encryption_settings()) {
        return {};
    }
    if (!settings.encryption_settings().has_symmetric_key()) {
        return "missing symmetric encryption key in saved export settings";
    }
    const auto iv = GetExportItemIV(exportInfo, itemIdx);
    if (iv.empty()) {
        return "missing per-item encryption mapping in saved export metadata";
    }
    auto& encryption = *task.MutableEncryptionSettings();
    encryption.SetEncryptionAlgorithm(exportInfo.ExportMetadata.GetEncryptionAlgorithm());
    encryption.SetIV(iv);
    *encryption.MutableSymmetricKey() = settings.encryption_settings().symmetric_key();

    if (exportInfo.Items.at(itemIdx).ParentIdx == Max<ui32>()) {
        const auto& mapping = exportInfo.ExportMetadata.GetSchemaMapping(itemIdx);
        if (mapping.HasIndexExportPrefixes()) {
            *task.MutableIndexExportPrefixes() = mapping.GetIndexExportPrefixes();
        }
    }
    return {};
}

template <typename TSettings>
TString RestoreExportBackupEncoding(
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    NKikimrSchemeOp::TBackupTask& task)
{
    TSettings settings;
    if (!settings.ParseFromString(exportInfo.Settings)) {
        return "malformed saved export settings";
    }
    if (const auto& compression = settings.compression();
        compression && !FillCompression(*task.MutableCompression(), compression))
    {
        return "unsupported compression in saved export settings";
    }
    return FillEncryptionSettings(task, settings, exportInfo, itemIdx);
}

TString RestoreExportBackupEncoding(
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    NKikimrSchemeOp::TBackupTask& task)
{
    return task.HasS3Settings()
        ? RestoreExportBackupEncoding<Ydb::Export::ExportToS3Settings>(exportInfo, itemIdx, task)
        : RestoreExportBackupEncoding<Ydb::Export::ExportToFsSettings>(exportInfo, itemIdx, task);
}

static void FillSetValForSequences(NKikimrSchemeOp::TTableDescription& description,
        const google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TSequenceDescription>& copiedSequences) {
    THashMap<TString, NKikimrSchemeOp::TSequenceDescription::TSetVal> setValForSequences;

    for (const auto& sequenceDescription : copiedSequences) {
        if (sequenceDescription.HasSetVal()) {
            setValForSequences[sequenceDescription.GetName()] = sequenceDescription.GetSetVal();
        }
    }

    for (auto& sequenceDescription : *description.MutableSequences()) {
        auto it = setValForSequences.find(sequenceDescription.GetName());
        if (it != setValForSequences.end()) {
            *sequenceDescription.MutableSetVal() = it->second;
        }
    }
}

template <typename TSchema>
static bool HasSameTableLayout(const TSchema& source, const TSchema& copy) {
    const auto& sourceKey = source.GetKeyColumnNames();
    const auto& copyKey = copy.GetKeyColumnNames();
    if (source.ColumnsSize() != copy.ColumnsSize() || !std::equal(sourceKey.begin(), sourceKey.end(), copyKey.begin(), copyKey.end())) {
        return false;
    }

    using TColumn = std::decay_t<decltype(copy.GetColumns(0))>;
    THashMap<TStringBuf, const TColumn*> copiedColumns;
    copiedColumns.reserve(copy.ColumnsSize());
    for (const auto& column : copy.GetColumns()) {
        if (!copiedColumns.emplace(column.GetName(), &column).second) {
            return false;
        }
    }

    for (const auto& column : source.GetColumns()) {
        const auto it = copiedColumns.find(column.GetName());
        if (it == copiedColumns.end()) {
            return false;
        }

        const auto& copiedColumn = *it->second;
        if (column.GetId() != copiedColumn.GetId()
            || column.GetType() != copiedColumn.GetType()
            || column.GetTypeId() != copiedColumn.GetTypeId()
            || column.GetTypeInfo().SerializeAsString() != copiedColumn.GetTypeInfo().SerializeAsString()
            || column.GetNotNull() != copiedColumn.GetNotNull()) {
            return false;
        }
        copiedColumns.erase(it);
    }

    return copiedColumns.empty();
}

static bool ValidateChangefeedTopics(const NKikimrSchemeOp::TBackupTask& snapshot, TString& error) {
    const auto& streams = snapshot.GetTable().GetTable().GetCdcStreams();
    const auto& topics = snapshot.GetChangefeedUnderlyingTopics();
    if (streams.size() != topics.size()) {
        error = "Table scheme snapshot does not contain all changefeed topics";
        return false;
    }

    THashSet<TPathId> topicIds;
    for (int i = 0; i < streams.size(); ++i) {
        const auto& stream = streams.Get(i);
        const auto& topic = topics.Get(i);
        const auto& self = topic.GetSelf();
        const auto& group = topic.GetPersQueueGroup();

        if (!topic.HasPersQueueGroup() || !group.HasPathId() || group.GetPathId() != self.GetPathId()
            || !group.GetTotalGroupCount() || !group.GetPQTabletConfig().HasPartitionConfig()) {
            error = TStringBuilder() << "Table scheme snapshot contains incomplete changefeed topics: " << stream.GetName();
            return false;
        }

        const auto& streamId = stream.GetPathId();
        const TPathId topicId(self.GetSchemeshardId(), self.GetPathId());
        const TPathId topicParentId(topicId.OwnerId, self.GetParentPathId());

        // The stream and its private topic are created by the same SchemeShard.
        if (!streamId.HasOwnerId() || !streamId.HasLocalId() || !self.HasSchemeshardId() || !self.HasPathId() || !self.HasParentPathId()
            || !topicId || !topicParentId || self.GetPathType() != NKikimrSchemeOp::EPathTypePersQueueGroup
            || TPathId::FromProto(streamId) != topicParentId) {
            error = TStringBuilder() << "Table scheme snapshot contains mismatched changefeed topics: " << stream.GetName();
            return false;
        }
        if (!topicIds.insert(topicId).second) {
            error = TStringBuilder() << "Table scheme snapshot contains duplicate changefeed topics: " << topicId;
            return false;
        }
    }

    return true;
}

static bool PrepareRowTableDescription(TSchemeShard* ss, const TPathId& copyPathId, const NKikimrSchemeOp::TBackupTask* snapshot,
        NKikimrSchemeOp::TPathDescription& description, const char* layoutMismatchError, TString& error) {
    if (!description.HasTable() || !description.GetTable().ColumnsSize()) {
        error = "Table scheme snapshot does not contain a row table description";
        return false;
    }
    if (snapshot && !ValidateChangefeedTopics(*snapshot, error)) {
        return false;
    }

    const auto result = DescribeExportTable(ss, copyPathId, /*returnSetVal=*/ true);
    const auto& record = result->GetRecord();
    if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
        error = TStringBuilder() << "Cannot describe consistent copy: " << copyPathId << ", reason: " << record.GetReason();
        return false;
    }

    const auto& copiedPath = record.GetPathDescription();
    if (!copiedPath.HasTable()) {
        error = "Consistent copy does not contain a row table description";
        return false;
    }

    auto& table = *description.MutableTable();
    const auto& copiedTable = copiedPath.GetTable();
    if (layoutMismatchError && !HasSameTableLayout(table, copiedTable)) {
        error = layoutMismatchError;
        return false;
    }

    FillSetValForSequences(table, copiedTable.GetSequences());
    *table.MutableSplitBoundary() = copiedTable.GetSplitBoundary();
    *table.MutablePartitionConfig()->MutablePartitioningPolicy() = copiedTable.GetPartitionConfig().GetPartitioningPolicy();

    return true;
}

static bool ValidateColumnTableDescription(TSchemeShard* ss, const TPathId& copyPathId, const NKikimrSchemeOp::TPathDescription& description,
        const char* layoutMismatchError, TString& error) {
    if (!description.HasColumnTableDescription() || !description.GetColumnTableDescription().GetSchema().ColumnsSize()) {
        error = "Table scheme snapshot does not contain a column table description";
        return false;
    }
    if (!layoutMismatchError) {
        return true;
    }

    const auto result = DescribeExportTable(ss, copyPathId);
    const auto& copiedTable = result->GetRecord().GetPathDescription().GetColumnTableDescription();
    const auto& sourceSchema = description.GetColumnTableDescription().GetSchema();
    if (!copiedTable.HasSchema() || !HasSameTableLayout(sourceSchema, copiedTable.GetSchema())) {
        error = layoutMismatchError;
        return false;
    }

    return true;
}

static bool FillTableDescription(TSchemeShard* ss, NKikimrSchemeOp::TBackupTask& task, const TPath& sourcePath, const TPath& exportItemPath,
        const TExportInfo& exportInfo, ui32 itemIdx, TString& error) {
    error.clear();
    const bool isYt = exportInfo.Kind == TExportInfo::EKind::YT;
    const auto* snapshot = FindTableSchemeSnapshot(ss, exportItemPath);
    const bool hasCapturedSnapshot = snapshot != nullptr;

    NKikimrSchemeOp::TBackupTask legacySnapshot;
    if (!snapshot) {
        // Use the source scheme for older copies and exports over the snapshot budget.
        if (!sourcePath.IsResolved() || sourcePath.IsDeleted()) {
            if (isYt) {
                return true;
            }
            error = "Source table is not available and the table scheme snapshot is missing";
            return false;
        }
        const auto sourcePathId = sourcePath.Base()->PathId;
        if (isYt) {
            // YT exports the table data without uploading changefeed topics.
            auto source = DescribeExportTable(ss, sourcePathId);
            legacySnapshot.MutableTable()->Swap(source->MutableRecord()->MutablePathDescription());
        } else {
            YDB_LOG_WARN_COMP(NKikimrServices::EXPORT, "TExport: table scheme snapshot is missing, using live source scheme as legacy fallback",
                {"sourcePath", sourcePath.PathString()},
                {"exportItemPath", exportItemPath.PathString()},
            );

            const auto& ctx = TlsActivationContext->AsActorContext();
            if (!MakeTableSchemeSnapshot(ss, ctx, sourcePathId, exportInfo.IncludeIndexData, legacySnapshot, error)) {
                return false;
            }
        }
        snapshot = &legacySnapshot;
    }

    if (!exportItemPath.IsResolved() || exportItemPath.IsDeleted()) {
        error = "Export table path is not resolved";
        return false;
    }

    // YT keeps its legacy behavior without validating the copied table layout.
    const char* layoutMismatchError = nullptr;
    if (!isYt) {
        layoutMismatchError = hasCapturedSnapshot ? "Table scheme snapshot does not match the copied table layout"
                                                  : "Live source scheme does not match the copied table layout";
    }

    auto description = snapshot->GetTable();
    const auto copyPathId = exportItemPath.Base()->PathId;
    if (exportItemPath->IsTable()) {
        if (!PrepareRowTableDescription(ss, copyPathId, isYt ? nullptr : snapshot, description, layoutMismatchError, error)) {
            return false;
        }
    } else if (!ValidateColumnTableDescription(ss, copyPathId, description, layoutMismatchError, error)) {
        return false;
    }

    if (!isYt && !hasCapturedSnapshot && exportInfo.IncludeIndexData
        && exportInfo.Items[itemIdx].SourcePathType == NKikimrSchemeOp::EPathTypeTable)
    {
        error = CheckLegacyTableIndexCopies(exportItemPath, exportInfo, itemIdx, description.GetTable());
        if (error) {
            return false;
        }
    }

    task.MutableTable()->Swap(&description);
    task.MutableChangefeedUnderlyingTopics()->CopyFrom(snapshot->GetChangefeedUnderlyingTopics());
    return true;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> BackupPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo,
    ui32 itemIdx,
    TString& error
) {
    Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
    const auto& item = exportInfo.Items[itemIdx];

    auto propose = MakeModifySchemeTransaction(ss, txId, exportInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpBackup);
    modifyScheme.SetInternal(true);

    TPath parentPath = TPath::Init(exportInfo.ExportPathId, ss);
    TString tableName = ToString(itemIdx);
    if (item.ParentIdx != Max<ui32>()) {
        parentPath.Dive(ToString(item.ParentIdx));

        auto childParts = SplitPath(item.SourcePathName);
        Y_ABORT_UNLESS(!childParts.empty());
        tableName = std::move(childParts.back());
        childParts.pop_back();

        for (const auto& part : childParts) {
            parentPath.Dive(part);
        }
    }

    const auto copyPath = parentPath.Child(tableName);
    if (item.BackupRetryPathId
        && (!copyPath.IsResolved() || copyPath.IsDeleted() || copyPath->PathId != item.BackupRetryPathId)) {
        error = TStringBuilder() << "Export table copy changed: " << copyPath.PathString()
            << ", expected table id " << item.BackupRetryPathId;
        return nullptr;
    }
    if (exportInfo.CopyTxId != InvalidTxId
        && (!copyPath.IsResolved() || copyPath.IsDeleted() || copyPath->CreateTxId != exportInfo.CopyTxId)) {
        error = TStringBuilder() << "Export table copy changed: " << copyPath.PathString()
            << ", expected a table created by transaction " << exportInfo.CopyTxId;
        return nullptr;
    }

    modifyScheme.SetWorkingDir(parentPath.PathString());
    auto& task = *modifyScheme.MutableBackup();
    task.SetTableName(tableName);
    if (!FillTableDescription(ss, task, TPath::Init(item.SourcePathId, ss), copyPath, exportInfo, itemIdx, error)) {
        return nullptr;
    }
    if (copyPath.IsResolved() && !copyPath.IsDeleted()) {
        task.SetTableId(copyPath->PathId.LocalPathId);
    }

    if (exportInfo.Kind != TExportInfo::EKind::YT
        && exportInfo.IncludeIndexData
        && !ValidateMaterializedIndexDescriptions(task.GetTable().GetTable(), error)) {
        return nullptr;
    }

    task.SetNeedToBill(!exportInfo.UserSID || !ss->SystemBackupSIDs.contains(*exportInfo.UserSID));
    task.SetSnapshotStep(exportInfo.SnapshotStep);
    task.SetSnapshotTxId(exportInfo.SnapshotTxId);
    if (exportInfo.ShouldComputeTableChecksum(itemIdx)) {
        task.SetComputeTableChecksum(true);
    }

    switch (exportInfo.Kind) {
    case TExportInfo::EKind::YT:
        {
            Ydb::Export::ExportToYtSettings exportSettings;
            Y_ABORT_UNLESS(exportSettings.ParseFromString(exportInfo.Settings));

            task.SetNumberOfRetries(exportSettings.number_of_retries());
            auto& backupSettings = *task.MutableYTSettings();
            backupSettings.SetHost(exportSettings.host());
            backupSettings.SetPort(exportSettings.port());
            backupSettings.SetToken(exportSettings.token());
            backupSettings.SetUseTypeV3(exportSettings.use_type_v3());

            Y_ABORT_UNLESS(itemIdx < (ui32)exportSettings.items().size());
            backupSettings.SetTablePattern(exportSettings.items(itemIdx).destination_path());
        }
        break;

    case TExportInfo::EKind::S3:
        {
            Ydb::Export::ExportToS3Settings exportSettings;
            Y_ABORT_UNLESS(exportSettings.ParseFromString(exportInfo.Settings));

            task.SetNumberOfRetries(exportSettings.number_of_retries());
            auto& backupSettings = *task.MutableS3Settings();
            backupSettings.SetEndpoint(exportSettings.endpoint());
            backupSettings.SetBucket(exportSettings.bucket());
            backupSettings.SetAccessKey(exportSettings.access_key());
            backupSettings.SetSecretKey(exportSettings.secret_key());
            backupSettings.SetStorageClass(exportSettings.storage_class());
            backupSettings.SetUseVirtualAddressing(!exportSettings.disable_virtual_addressing());

            auto prefix = ExportItemDestinationPrefix(ss, exportInfo, itemIdx, exportSettings);
            if (!prefix) {
                error = prefix.GetErrorMessage();
                return nullptr;
            }
            backupSettings.SetObjectKeyPattern(prefix.GetResult());

            switch (exportSettings.scheme()) {
            case Ydb::Export::ExportToS3Settings::HTTP:
                backupSettings.SetScheme(NKikimrSchemeOp::TS3Settings::HTTP);
                break;
            case Ydb::Export::ExportToS3Settings::HTTPS:
                backupSettings.SetScheme(NKikimrSchemeOp::TS3Settings::HTTPS);
                break;
            default:
                Y_ABORT("Unknown scheme");
            }

            switch (exportSettings.format_case()) {
            case Ydb::Export::ExportToS3Settings::kParquet:
                {
                    auto parquet = backupSettings.MutableExportDataSettings()->MutableParquet();
                    if (exportSettings.parquet().row_group_size()) {
                        parquet->SetRowGroupSize(exportSettings.parquet().row_group_size());
                    }
                    break;
                }
            case Ydb::Export::ExportToS3Settings::kYdbDump:
            case Ydb::Export::ExportToS3Settings::FORMAT_NOT_SET:
                // YdbDump format - empty message
                backupSettings.MutableExportDataSettings()->MutableYdbDump();
                break;
            }

            if (const auto region = exportSettings.region()) {
                backupSettings.SetRegion(region);
            }

            if (const auto compression = exportSettings.compression()) {
                Y_ABORT_UNLESS(FillCompression(*task.MutableCompression(), compression));
            }

            task.SetEnableChecksums(exportInfo.EnableChecksums);
            task.SetEnablePermissions(exportInfo.EnablePermissions);

            if (error = FillEncryptionSettings(task, exportSettings, exportInfo, itemIdx); error) {
                return nullptr;
            }
        }
        break;
    case TExportInfo::EKind::FS:
        {
            Ydb::Export::ExportToFsSettings exportSettings;
            Y_ABORT_UNLESS(exportSettings.ParseFromString(exportInfo.Settings));

            task.SetNumberOfRetries(exportSettings.number_of_retries());
            auto& backupSettings = *task.MutableFSSettings();
            backupSettings.SetBasePath(exportSettings.base_path());
            auto prefix = ExportItemDestinationPrefix(ss, exportInfo, itemIdx, exportSettings);
            if (!prefix) {
                error = prefix.GetErrorMessage();
                return nullptr;
            }
            backupSettings.SetPath(prefix.GetResult());

            // TODO: Parquet format support for FS will be added after public API approval

            if (const auto compression = exportSettings.compression()) {
                Y_ABORT_UNLESS(FillCompression(*task.MutableCompression(), compression));
            }

            task.SetEnableChecksums(exportInfo.EnableChecksums);
            task.SetEnablePermissions(exportInfo.EnablePermissions);

            if (error = FillEncryptionSettings(task, exportSettings, exportInfo, itemIdx); error) {
                return nullptr;
            }
        }
        break;
    }

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> DropPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo,
    ui32 itemIdx
) {
    auto propose = MakeModifySchemeTransaction(ss, txId, exportInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
    modifyScheme.SetInternal(true);

    const TPath exportPath = TPath::Init(exportInfo.ExportPathId, ss);
    modifyScheme.SetWorkingDir(exportPath.PathString());

    auto& drop = *modifyScheme.MutableDrop();
    drop.SetName(ToString(itemIdx));

    return propose;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> DropPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo
) {
    auto propose = MakeModifySchemeTransaction(ss, txId, exportInfo);
    auto& record = propose->Record;

    auto& modifyScheme = *record.AddTransaction();
    modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpRmDir);
    modifyScheme.SetInternal(true);

    const TPath domainPath = TPath::Init(exportInfo.DomainPathId, ss);
    modifyScheme.SetWorkingDir(domainPath.PathString());

    auto& drop = *modifyScheme.MutableDrop();
    drop.SetName(Sprintf("export-%" PRIu64, exportInfo.Id));

    return propose;
}

THolder<TEvSchemeShard::TEvCancelTx> CancelPropose(
    const TExportInfo& exportInfo,
    TTxId backupTxId
) {
    auto propose = MakeHolder<TEvSchemeShard::TEvCancelTx>();

    auto& record = propose->Record;
    record.SetTxId(exportInfo.Id);
    record.SetTargetTxId(ui64(backupTxId));

    return propose;
}

TString ExportItemPathName(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx) {
    Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
    const auto& item = exportInfo.Items[itemIdx];

    const TPath exportPath = TPath::Init(exportInfo.ExportPathId, ss);
    if (item.ParentIdx == Max<ui32>()) {
        return TStringBuilder() << exportPath.PathString() << "/" << itemIdx;
    } else {
        return TStringBuilder() << exportPath.PathString() << "/" << item.ParentIdx << "/" << item.SourcePathName;
    }
}

void PrepareDropping(
        TSchemeShard* ss,
        TExportInfo& exportInfo,
        NIceDb::TNiceDb& db,
        TExportInfo::EState droppingState,
        std::function<void(ui64)> func)
{
    Y_ABORT_UNLESS(IsIn({TExportInfo::EState::AutoDropping, TExportInfo::EState::Dropping}, droppingState));

    exportInfo.WaitTxId = InvalidTxId;
    exportInfo.State = droppingState;
    ss->PersistExportState(db, exportInfo);

    for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
        auto& item = exportInfo.Items.at(itemIdx);

        item.WaitTxId = InvalidTxId;
        item.State = TExportInfo::EState::Dropped;
        const TPath itemPath = TPath::Resolve(ExportItemPathName(ss, exportInfo, itemIdx), ss);
        if (IsPathTypeTable(item) && itemPath.IsResolved() && !itemPath.IsDeleted()) {
            item.State = TExportInfo::EState::Dropping;
            if (exportInfo.State == TExportInfo::EState::AutoDropping) {
                func(itemIdx);
            }
        }

        ss->PersistExportItemState(db, exportInfo, itemIdx);
    }
}

void PrepareDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db) {
    PrepareDropping(ss, exportInfo, db, TExportInfo::EState::Dropping, [](ui64){});
}

} // NSchemeShard
} // NKikimr
