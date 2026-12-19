#include "schemeshard_export_flow_proposals.h"

#include "schemeshard_path_describer.h"
#include "schemeshard_xxport__helpers.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/backup/common/fields_wrappers.h>
#include <ydb/core/protos/data_format_settings.pb.h>
#include <ydb/core/protos/fs_settings.pb.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/ydb_convert/compression.h>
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

static TString ComputeIndexItemSuffix(
    TSchemeShard* ss,
    const TExportInfo& exportInfo,
    const TExportInfo::TItem& item,
    bool encrypted)
{
    if (!encrypted) {
        return item.SourcePathName;
    }

    static constexpr int INVALID_IDX = 999;
    int idx = INVALID_IDX;
    bool found = false;

    Y_ABORT_UNLESS(item.ParentIdx < exportInfo.Items.size());
    const auto& parentItem = exportInfo.Items[item.ParentIdx];

    auto parentPath = TPath::Init(parentItem.SourcePathId, ss);
    TStringBuf indexName;
    TStringBuf implTableName;
    if (parentPath.IsResolved() && TStringBuf(item.SourcePathName).TrySplit('/', indexName, implTableName)) {
        const auto parentDescription = GetDescription(ss, parentPath.Base()->PathId);
        // Reserve all feed slots, including omitted feeds, just as the uploader
        // does when assigning index prefixes in the table metadata.
        idx = AppData()->FeatureFlags.GetEnableChangefeedsExport()
            ? parentDescription.GetTable().CdcStreamsSize() + 1 : 1;

        for (const auto& index : parentDescription.GetTable().GetTableIndexes()) {
            if (index.GetType() == NKikimrSchemeOp::EIndexTypeGlobalAsync) {
                continue;
            }
            const TVector<TString> indexColumns(index.GetKeyColumnNames().begin(), index.GetKeyColumnNames().end());

            const auto implTables = NTableIndex::GetImplTables(index.GetType(), indexColumns);
            if (index.GetName() != indexName) {
                idx += implTables.size();
                continue;
            }

            for (const auto& implTable : implTables) {
                if (implTable != implTableName) {
                    ++idx;
                    continue;
                }

                found = true;
                break;
            }

            if (found) {
                break;
            }
        }
    }

    std::stringstream ss2;
    ss2 << std::setfill('0') << std::setw(3) << std::right << (found ? idx : INVALID_IDX);
    return ss2.str();
}

template <typename TSettings>
<<<<<<< HEAD
TString ComputeIndexItemPath(
=======
TConclusion<TString> ExportItemDestinationPrefix(
>>>>>>> 946a930ba04 (KIKIMR-27634 Add table checksums for materialized indexes)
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
        itemPath += ComputeIndexItemSuffix(ss, exportInfo, item,
            exportSettings.has_encryption_settings());
    }
    return itemPath;
}

<<<<<<< HEAD
TString ExportItemDestinationPrefix(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx) {
    Ydb::Export::ExportToS3Settings settings;
    Y_ABORT_UNLESS(settings.ParseFromString(exportInfo.Settings));
    return ComputeIndexItemPath(ss, exportInfo.Items.at(itemIdx), itemIdx, exportInfo, settings);
}
=======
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
>>>>>>> 946a930ba04 (KIKIMR-27634 Add table checksums for materialized indexes)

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

<<<<<<< HEAD
=======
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

>>>>>>> 946a930ba04 (KIKIMR-27634 Add table checksums for materialized indexes)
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
    if (settings.has_encryption_settings()) {
        if (!settings.encryption_settings().has_symmetric_key()) {
            return "missing symmetric encryption key in saved export settings";
        }
        if (itemIdx >= ui32(exportInfo.ExportMetadata.SchemaMappingSize())
            || exportInfo.ExportMetadata.GetSchemaMapping(itemIdx).GetIV().empty())
        {
            return "missing per-item encryption mapping in saved export metadata";
        }
        auto& encryption = *task.MutableEncryptionSettings();
        encryption.SetEncryptionAlgorithm(exportInfo.ExportMetadata.GetEncryptionAlgorithm());
        encryption.SetIV(exportInfo.ExportMetadata.GetSchemaMapping(itemIdx).GetIV());
        *encryption.MutableSymmetricKey() = settings.encryption_settings().symmetric_key();
    }
    return {};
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

template <typename TSettings>
void FillEncryptionSettings(
    NKikimrSchemeOp::TBackupTask& task,
    const TSettings& exportSettings,
    const TExportInfo& exportInfo,
    ui32 itemIdx)
{
    if (exportSettings.has_encryption_settings()) {
        auto& encryptionSettings = *task.MutableEncryptionSettings();
        encryptionSettings.SetEncryptionAlgorithm(exportInfo.ExportMetadata.GetEncryptionAlgorithm());
        Y_ABORT_UNLESS(itemIdx < exportInfo.ExportMetadata.SchemaMappingSize());
        encryptionSettings.SetIV(exportInfo.ExportMetadata.GetSchemaMapping(itemIdx).GetIV());
        *encryptionSettings.MutableSymmetricKey() = exportSettings.encryption_settings().symmetric_key();
    }
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> BackupPropose(
    TSchemeShard* ss,
    TTxId txId,
    const TExportInfo& exportInfo,
    ui32 itemIdx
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

<<<<<<< HEAD
            backupSettings.SetObjectKeyPattern(ComputeIndexItemPath(ss, item, itemIdx, exportInfo, exportSettings));
=======
            auto prefix = ExportItemDestinationPrefix(ss, exportInfo, itemIdx, exportSettings);
            if (!prefix) {
                error = prefix.GetErrorMessage();
                return nullptr;
            }
            backupSettings.SetObjectKeyPattern(prefix.GetResult());
>>>>>>> 946a930ba04 (KIKIMR-27634 Add table checksums for materialized indexes)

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

            FillEncryptionSettings(task, exportSettings, exportInfo, itemIdx);
        }
        break;
    case TExportInfo::EKind::FS:
        {
            Ydb::Export::ExportToFsSettings exportSettings;
            Y_ABORT_UNLESS(exportSettings.ParseFromString(exportInfo.Settings));

            task.SetNumberOfRetries(exportSettings.number_of_retries());
            auto& backupSettings = *task.MutableFSSettings();
            backupSettings.SetBasePath(exportSettings.base_path());
<<<<<<< HEAD
            backupSettings.SetPath(ComputeIndexItemPath(ss, item, itemIdx, exportInfo, exportSettings));
=======
            auto prefix = ExportItemDestinationPrefix(ss, exportInfo, itemIdx, exportSettings);
            if (!prefix) {
                error = prefix.GetErrorMessage();
                return nullptr;
            }
            backupSettings.SetPath(prefix.GetResult());
>>>>>>> 946a930ba04 (KIKIMR-27634 Add table checksums for materialized indexes)
            
            // TODO: Parquet format support for FS will be added after public API approval

            if (const auto compression = exportSettings.compression()) {
                Y_ABORT_UNLESS(FillCompression(*task.MutableCompression(), compression));
            }

            task.SetEnableChecksums(exportInfo.EnableChecksums);
            task.SetEnablePermissions(exportInfo.EnablePermissions);

            FillEncryptionSettings(task, exportSettings, exportInfo, itemIdx);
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
