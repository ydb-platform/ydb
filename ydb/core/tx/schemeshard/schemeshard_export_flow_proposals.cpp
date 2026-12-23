#include "schemeshard_export_flow_proposals.h"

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

#include <util/string/builder.h>
#include <util/string/cast.h>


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
        desc.SetDstPath(ExportItemPathName(ss, exportInfo, itemIdx));
        desc.SetOmitIndexes(!exportInfo.IncludeIndexData);
        desc.SetOmitFollowers(true);
        desc.SetIsBackup(true);
    }

    return propose;
}

static NKikimrSchemeOp::TPathDescription GetDescription(TSchemeShard* ss, const TPathId& pathId) {
    NKikimrSchemeOp::TDescribeOptions opts;
    opts.SetReturnPartitioningInfo(false);
    opts.SetReturnPartitionConfig(true);
    opts.SetReturnBoundaries(true);
    opts.SetReturnIndexTableBoundaries(true);
    opts.SetShowPrivateTable(true);

    auto desc = DescribePath(ss, TlsActivationContext->AsActorContext(), pathId, opts);
    auto record = desc->GetRecord();

    return record.GetPathDescription();
}

static bool ValidateMaterializedIndexDescriptions(const NKikimrSchemeOp::TTableDescription& table, TString& error) {
    for (const auto& index : table.GetTableIndexes()) {
        if (!NBackup::RequiresIndexRebuild(index.GetType()) && !HasCompleteIndexImplTableDescriptions(index, &error)) {
            return false;
        }
    }
    return true;
}

TConclusion<TVector<NBackup::TIndexMetadata>> PrepareIndexExportMetadata(TSchemeShard* ss, const TPathId& tablePathId, bool encrypted) {
    const auto description = GetDescription(ss, tablePathId);
    const auto& table = description.GetTable();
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
    try {
        FillColumnDescription(scheme, mkqlKeyType, table);
        FillTableBoundary(scheme, table, mkqlKeyType);
        FillIndexDescription(scheme, table);
    } catch (const yexception& e) {
        return TConclusionStatus::Fail(TStringBuilder() << "Cannot convert table description for index export: " << e.what());
    }

    const auto& featureFlags = AppData()->FeatureFlags;
    const ui32 changefeedsCount = featureFlags.GetEnableChangefeedsExport() ? table.CdcStreamsSize() : 0;
    return NBackup::MakeIndexesMetadata(NBackup::GetBackupIndexes(scheme), changefeedsCount + 1, encrypted);
}

static TConclusion<TString> ComputeIndexItemSuffix(
    TSchemeShard* ss,
    const TExportInfo& exportInfo,
    const TExportInfo::TItem& item,
    ui32 itemIdx,
    bool encrypted)
{
    if (!encrypted) {
        return item.SourcePathName;
    }

    Y_ABORT_UNLESS(item.ParentIdx < exportInfo.Items.size());
    const TString unlistedPrefix = TStringBuilder() << "unlisted_" << itemIdx;

    if (item.ParentIdx < exportInfo.ExportMetadata.SchemaMappingSize()) {
        const auto& parentMapping = exportInfo.ExportMetadata.GetSchemaMapping(item.ParentIdx);
        if (parentMapping.HasIndexExportPrefixes()) {
            // Fixed by FillExportMetadata, DataShard lists the same prefixes in the table metadata
            for (const auto& index : parentMapping.GetIndexExportPrefixes().GetIndexes()) {
                if (index.GetImplTablePrefix() == item.SourcePathName) {
                    return index.GetExportPrefix();
                }
            }
            // Never referenced by the table metadata
            return unlistedPrefix;
        }
    }

    // Exports created by older versions: compute the prefix from the current scheme
    const auto& parentItem = exportInfo.Items[item.ParentIdx];
    auto parentPath = TPath::Init(parentItem.SourcePathId, ss);
    if (parentPath.IsResolved()) {
        const auto indexes = PrepareIndexExportMetadata(ss, parentPath.Base()->PathId, encrypted);
        if (!indexes) {
            return indexes.GetError();
        }
        for (const auto& index : indexes.GetResult()) {
            if (index.ImplTablePrefix == item.SourcePathName) {
                return index.ExportPrefix;
            }
        }
    }

    // Upload to a unique prefix that is never referenced by the table metadata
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

TTableInfo* FindExportBackupPublication(
    TSchemeShard* ss,
    const TExportInfo& exportInfo,
    ui32 itemIdx)
{
    if (!exportInfo.ShouldComputeTableChecksum(itemIdx)
        || exportInfo.Items.at(itemIdx).WaitTxId == InvalidTxId)
    {
        return nullptr;
    }
    const auto path = TPath::Resolve(ExportItemPathName(ss, exportInfo, itemIdx), ss);
    if (!path.IsResolved()) {
        return nullptr;
    }
    return ss->Tables.Value(path.Base()->PathId, nullptr).Get();
}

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

void FillSetValForSequences(TSchemeShard* ss, NKikimrSchemeOp::TTableDescription& description,
        const TPathId& exportItemPathId) {
    NKikimrSchemeOp::TDescribeOptions opts;
    opts.SetReturnSetVal(true);

    auto pathDescription = DescribePath(ss, TlsActivationContext->AsActorContext(), exportItemPathId, opts);
    auto tableDescription = pathDescription->GetRecord().GetPathDescription().GetTable();

    THashMap<TString, NKikimrSchemeOp::TSequenceDescription::TSetVal> setValForSequences;

    for (const auto& sequenceDescription : tableDescription.GetSequences()) {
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

void FillPartitioning(
    TSchemeShard* ss,
    NKikimrSchemeOp::TTableDescription& desc,
    const TPathId& exportItemPathId)
{
    auto copiedPath = GetDescription(ss, exportItemPathId);
    const auto& copiedTable = copiedPath.GetTable();

    *desc.MutableSplitBoundary() = copiedTable.GetSplitBoundary();
    *desc.MutablePartitionConfig()->MutablePartitioningPolicy() = copiedTable.GetPartitionConfig().GetPartitioningPolicy();
}

void FillTableDescription(
    TSchemeShard* ss,
    NKikimrSchemeOp::TBackupTask& task,
    const TPath& sourcePath,
    const TPath& exportItemPath)
{
    if (!sourcePath.IsResolved() || (!sourcePath->IsColumnTable() && !exportItemPath.IsResolved())) {
        return;
    }

    auto sourceDescription = GetDescription(ss, sourcePath.Base()->PathId);
    if (sourceDescription.HasTable()) {
        FillSetValForSequences(
            ss, *sourceDescription.MutableTable(), exportItemPath.Base()->PathId);
        FillPartitioning(ss, *sourceDescription.MutableTable(), exportItemPath.Base()->PathId);
        for (const auto& cdcStream : sourceDescription.GetTable().GetCdcStreams()) {
            auto cdcPathDesc =  GetDescription(ss, TPathId::FromProto(cdcStream.GetPathId()));
            for (const auto& child : cdcPathDesc.GetChildren()) {
                if (child.GetPathType() == NKikimrSchemeOp::EPathTypePersQueueGroup) {
                    *task.AddChangefeedUnderlyingTopics() =
                        GetDescription(ss, TPathId(child.GetSchemeshardId(), child.GetPathId()));
                }
            }
        }
    }

    task.MutableTable()->CopyFrom(sourceDescription);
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

    const TPath exportPath = TPath::Init(exportInfo.ExportPathId, ss);
    auto& task = *modifyScheme.MutableBackup();

    if (item.ParentIdx == Max<ui32>()) {
        modifyScheme.SetWorkingDir(exportPath.PathString());
        task.SetTableName(ToString(itemIdx));

        FillTableDescription(
            ss, task, TPath::Init(item.SourcePathId, ss), exportPath.Child(ToString(itemIdx)));
    } else {
        auto parentPath = exportPath.Child(ToString(item.ParentIdx));

        auto childParts = SplitPath(item.SourcePathName);
        Y_ABORT_UNLESS(!childParts.empty());

        auto childName = std::move(childParts.back());
        childParts.pop_back();

        for (const auto& part : childParts) {
            parentPath.Dive(part);
        }

        modifyScheme.SetWorkingDir(parentPath.PathString());
        task.SetTableName(childName);

        FillTableDescription(ss, task, TPath::Init(item.SourcePathId, ss), parentPath.Child(childName));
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

TPathId FindExportCopy(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx) {
    const auto dir = TPath::Init(exportInfo.ExportPathId, ss);
    if (!dir.IsResolved() || dir.IsDeleted() || !IsPathTypeTable(exportInfo.Items.at(itemIdx))) {
        return InvalidPathId;
    }
    const auto copy = dir.Child(ToString(itemIdx));
    if (!copy.IsResolved() || copy.IsDeleted()) {
        return InvalidPathId;
    }
    if (exportInfo.State == TExportInfo::EState::AutoDroppingCancelled
        && (!exportInfo.CopyTablesTxId || !*exportInfo.CopyTablesTxId || copy->CreateTxId != *exportInfo.CopyTablesTxId))
    {
        return InvalidPathId;
    }
    return copy->PathId;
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
    if (exportInfo.State == TExportInfo::EState::AutoDroppingCancelled) {
        const auto copyId = FindExportCopy(ss, exportInfo, itemIdx);
        if (!copyId) {
            return nullptr;
        }
        drop.SetId(copyId.LocalPathId);
    }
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
    if (exportInfo.State == TExportInfo::EState::AutoDroppingCancelled) {
        drop.SetId(exportInfo.ExportPathId.LocalPathId);
    }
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
    Y_ABORT_UNLESS(IsIn({
        TExportInfo::EState::AutoDropping,
        TExportInfo::EState::AutoDroppingCancelled,
        TExportInfo::EState::Dropping,
    }, droppingState));

    if (droppingState == TExportInfo::EState::AutoDroppingCancelled) {
        ss->TxIdToExport.erase(exportInfo.WaitTxId);
    }
    exportInfo.DropDirProposed = false;
    exportInfo.DropDirRetries = 0;
    exportInfo.PendingDropItems.clear();
    exportInfo.WaitTxId = InvalidTxId;
    exportInfo.State = droppingState;
    ss->PersistExportState(db, exportInfo);

    for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
        auto& item = exportInfo.Items.at(itemIdx);

        if (droppingState == TExportInfo::EState::AutoDroppingCancelled) {
            ss->TxIdToExport.erase(item.WaitTxId);
        }
        item.WaitTxId = InvalidTxId;
        item.DropRetries = 0;
        if (FindExportCopy(ss, exportInfo, itemIdx)) {
            item.State = TExportInfo::EState::Dropping;
            if (exportInfo.IsAutoDropping()) {
                func(itemIdx);
            }
        } else {
            item.State = TExportInfo::EState::Dropped;
        }

        ss->PersistExportItemState(db, exportInfo, itemIdx);
    }
}

void PrepareDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db) {
    PrepareDropping(ss, exportInfo, db, TExportInfo::EState::Dropping, [](ui64){});
}

void PersistExportPreparation(
    TSchemeShard* ss,
    NTabletFlatExecutor::TTransactionContext& txc,
    const NKikimrScheme::TEvModifySchemeTransaction& request,
    const NKikimrScheme::TEvModifySchemeTransactionResult& result)
{
    const auto type = request.GetTransaction(0).GetOperationType();
    if (type != NKikimrSchemeOp::ESchemeOpMkDir && type != NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables) {
        return;
    }
    const TTxId txId(request.GetTxId());
    const auto route = ss->TxIdToExport.find(txId);
    if (route == ss->TxIdToExport.end() || route->second.second != Max<ui32>()) {
        return;
    }
    const auto info = ss->Exports.Value(route->second.first, nullptr);
    if (!info) {
        return;
    }
    // Save enough to wait for the accepted operation if its reply is lost.
    // Never authorize cleanup of a directory found through AlreadyExists.
    NIceDb::TNiceDb db(txc.DB);
    if (type == NKikimrSchemeOp::ESchemeOpMkDir && result.HasPathId()) {
        const auto pathId = ss->MakeLocalId(TLocalPathId(result.GetPathId()));
        db.Table<Schema::Exports>().Key(info->Id).Update(
            NIceDb::TUpdate<Schema::Exports::ExportOwnerPathId>(pathId.OwnerId),
            NIceDb::TUpdate<Schema::Exports::ExportPathId>(pathId.LocalPathId),
            NIceDb::TUpdate<Schema::Exports::CopyTablesTxId>(InvalidTxId),
            NIceDb::TUpdate<Schema::Exports::WaitTxId>(txId));
        txc.DB.OnCommit([info, pathId, txId] {
            info->ExportPathId = pathId;
            info->CopyTablesTxId = InvalidTxId;
            info->WaitTxId = txId;
        });
    } else if (type == NKikimrSchemeOp::ESchemeOpCreateConsistentCopyTables && info->CopyTablesTxId) {
        db.Table<Schema::Exports>().Key(info->Id).Update(
            NIceDb::TUpdate<Schema::Exports::CopyTablesTxId>(txId),
            NIceDb::TUpdate<Schema::Exports::WaitTxId>(txId));
        txc.DB.OnCommit([info, txId] {
            info->CopyTablesTxId = txId;
            info->WaitTxId = txId;
        });
    }
}

bool IsCancelledExportDroppingEnabled() {
    return AppData()->FeatureFlags.GetEnableExportAutoDropping()
        && AppData()->FeatureFlags.GetEnableExportCancelledAutoDropping();
}

bool PrepareCancelledExportDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db) {
    if (!exportInfo.IsCancelled() || !IsCancelledExportDroppingEnabled()) {
        return false;
    }

    // No accepted MkDir was recorded for legacy exports or pre-existing directories.
    if (!exportInfo.CopyTablesTxId || !TPath::Init(exportInfo.ExportPathId, ss).Check().IsResolved().NotDeleted()) {
        return false;
    }

    exportInfo.EndTime = TInstant::Zero();
    PrepareDropping(ss, exportInfo, db, TExportInfo::EState::AutoDroppingCancelled, [](ui64) {});
    return true;
}

} // NSchemeShard
} // NKikimr
