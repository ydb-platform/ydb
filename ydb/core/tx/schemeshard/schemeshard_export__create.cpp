#include "schemeshard_audit_log.h"
#include "schemeshard_export.h"
#include "schemeshard_export_flow_proposals.h"
#include "schemeshard_export_helpers.h"
#include "schemeshard_export_uploaders.h"
#include "schemeshard_impl.h"
#include "schemeshard_xxport__helpers.h"
#include "schemeshard_xxport__tx_base.h"

#include <ydb/core/backup/common/index_metadata_scheme.h>
#include <ydb/core/backup/common/omit_backup.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/tx/datashard/export_data_format.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/feature_flags.h>
#include <ydb/core/backup/common/fields_wrappers.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/base/path.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/ptr.h>
#include <util/generic/xrange.h>
#include <util/string/builder.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::EXPORT

namespace {

ui32 PopFront(TDeque<ui32>& pendingItems) {
    const ui32 itemIdx = pendingItems.front();
    pendingItems.pop_front();
    return itemIdx;
}

bool IsPathTypeTransferrable(const NKikimr::NSchemeShard::TExportInfo::TItem& item) {
    return item.SourcePathType == NKikimrSchemeOp::EPathTypeTable
        || item.SourcePathType == NKikimrSchemeOp::EPathTypeTableIndex
        || item.SourcePathType == NKikimrSchemeOp::EPathTypeColumnTable;
}

bool IsPathTypeSchemeObject(const NKikimr::NSchemeShard::TExportInfo::TItem& item) {
    switch (item.SourcePathType) {
    case NKikimrSchemeOp::EPathTypeView:
    case NKikimrSchemeOp::EPathTypePersQueueGroup:
    case NKikimrSchemeOp::EPathTypeKesus:
    case NKikimrSchemeOp::EPathTypeReplication:
    case NKikimrSchemeOp::EPathTypeTransfer:
    case NKikimrSchemeOp::EPathTypeExternalDataSource:
    case NKikimrSchemeOp::EPathTypeExternalTable:
    case NKikimrSchemeOp::EPathTypeSysView:
    case NKikimrSchemeOp::EPathTypeSecret:
        return true;
    default:
        return false;
    }
}

template <typename T>
concept HasIncludeIndexData = requires(const T& t) {
    { t.include_index_data() } -> std::same_as<bool>;
};

template <typename T>
concept HasEncryptionSettings = requires(const T& t) {
    { t.has_encryption_settings() } -> std::same_as<bool>;
};

}

namespace NKikimr {
namespace NSchemeShard {

using namespace NTabletFlatExecutor;
using namespace NBackup::NFieldsWrappers;
namespace {

TString GetExportObjectPath(TString sourcePath, const TString& sourceRoot) {
    if (sourcePath.StartsWith(sourceRoot + '/')) {
        sourcePath = sourcePath.substr(sourceRoot.size() + 1);
    }
    return NBackup::NormalizeItemPath(sourcePath);
}

template <typename TSettings>
bool ValidateExportSourcePaths(const TSettings& settings, const TString& databaseRoot, TString& issues) {
    if (GetCommonDestination(settings).empty()) {
        return true;
    }
    const TString sourceRoot = settings.source_path().empty()
        ? databaseRoot
        : CanonizePath(settings.source_path());
    THashMap<TString, TString> sourcesByObjectPath;
    for (const auto& item : settings.items()) {
        const TString sourcePath = CanonizePath(item.source_path());
        if (sourcePath == sourceRoot) {
            issues = TStringBuilder() << "Cannot export object " << sourceRoot.Quote()
                << " because its path equals the export source_path. "
                << "Set source_path to the object's parent directory and select the object in items.";
            return false;
        }
        const TString objectPath = GetExportObjectPath(sourcePath, sourceRoot);
        const auto [it, inserted] = sourcesByObjectPath.emplace(objectPath, sourcePath);
        if (!inserted) {
            issues = TStringBuilder() << "Cannot export objects " << it->second.Quote()
                << " and " << sourcePath.Quote() << " because both map to backup path " << objectPath.Quote()
                << ". Set source_path to a common parent directory of the objects.";
            return false;
        }
    }
    return true;
}

} // namespace

// Erases encryption key from settings, if settings type supports it
// Returns true if settings changed
template <class TSettings, class = decltype(std::declval<TSettings>().encryption_settings())> // Function for TSettings that have encryption_settings()
bool EraseEncryptionKeyFromSettingsProto(TString* serializedSettings) {
    TSettings settings;
    if (!settings.ParseFromString(*serializedSettings)) {
        return false;
    }
    if (settings.encryption_settings().has_symmetric_key()) {
        settings.mutable_encryption_settings()->clear_symmetric_key();
        return settings.SerializeToString(serializedSettings);
    }
    return false;
}

template <class TSettings>
bool EraseEncryptionKeyFromSettingsProto(...) {
    return false;
}

void TSchemeShard::EraseEncryptionKey(NIceDb::TNiceDb& db, TExportInfo& exportInfo) {
    bool erased = false;
    switch (exportInfo.Kind) {
    case TExportInfo::EKind::YT:
        erased = EraseEncryptionKeyFromSettingsProto<Ydb::Export::ExportToYtSettings>(&exportInfo.Settings);
        break;
    case TExportInfo::EKind::S3:
        erased = EraseEncryptionKeyFromSettingsProto<Ydb::Export::ExportToS3Settings>(&exportInfo.Settings);
        break;
    case TExportInfo::EKind::FS:
        erased = EraseEncryptionKeyFromSettingsProto<Ydb::Export::ExportToFsSettings>(&exportInfo.Settings);
        break;
    }
    if (erased) {
        PersistExportMetadata(db, exportInfo);
    }
}

struct TSchemeShard::TExport::TTxCreate: public TSchemeShard::TXxport::TTxBase {
    TEvExport::TEvCreateExportRequest::TPtr Request;
    bool Progress;

    explicit TTxCreate(TSelf* self, TEvExport::TEvCreateExportRequest::TPtr& ev)
        : TXxport::TTxBase(self)
        , Request(ev)
        , Progress(false)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_CREATE_EXPORT;
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext&) override {
        const auto& request = Request->Get()->Record;

        YDB_LOG_DEBUG("TExport::TTxCreate: DoExecute");
        YDB_LOG_TRACE("Message",
            {"message", request.ShortDebugString()},
        );

        auto response = MakeHolder<TEvExport::TEvCreateExportResponse>(request.GetTxId());

        const ui64 id = request.GetTxId();
        if (Self->Exports.contains(id)) {
            return Reply(
                std::move(response),
                Ydb::StatusIds::ALREADY_EXISTS,
                TStringBuilder() << "Export with id '" << id << "' already exists"
            );
        }

        const TString& uid = GetUid(request.GetRequest().GetOperationParams());
        if (uid) {
            if (auto it = Self->ExportsByUid.find(uid); it != Self->ExportsByUid.end()) {
                if (IsSameDomain(it->second, request.GetDatabaseName())) {
                    Self->FromXxportInfo(*response->Record.MutableResponse()->MutableEntry(), *it->second);
                    return Reply(std::move(response));
                } else {
                    return Reply(
                        std::move(response),
                        Ydb::StatusIds::ALREADY_EXISTS,
                        TStringBuilder() << "Export with uid '" << uid << "' already exists"
                    );
                }
            }
        }

        const TPath domainPath = TPath::Resolve(request.GetDatabaseName(), Self);
        if (domainPath.IsResolved() && Self->IsDatabaseFreezeBlocking(domainPath.Base()->PathId)) {
            return Reply(std::move(response), Ydb::StatusIds::PRECONDITION_FAILED, "Database is frozen for exports");
        }
        {
            TPath::TChecker checks = domainPath.Check();
            checks
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsCommonSensePath()
                .IsLikeDirectory();

            if (!checks) {
                return Reply(std::move(response), Ydb::StatusIds::BAD_REQUEST, checks.GetError());
            }

            if (!request.HasUserSID() || !Self->SystemBackupSIDs.contains(request.GetUserSID())) {
                checks.ExportsLimit();
            }

            if (!checks) {
                return Reply(std::move(response), Ydb::StatusIds::PRECONDITION_FAILED, checks.GetError());
            }
        }

        TExportInfo::TPtr exportInfo = nullptr;

        auto processExportSettings = [&]<typename TSettings>(const NKikimrExport::TCreateExportRequest& createExportRequest, TExportInfo::EKind kind, bool enableFeatureFlags) -> bool {
            TSettings settings;
            if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToS3Settings>) {
                settings = createExportRequest.GetExportToS3Settings();
                if (!settings.scheme()) {
                    settings.set_scheme(Ydb::Export::ExportToS3Settings::HTTPS);
                }
            } else if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToYtSettings>) {
                settings = createExportRequest.GetExportToYtSettings();
            } else {
                settings = createExportRequest.GetExportToFsSettings();
            }
            if constexpr (HasIncludeIndexData<TSettings>) {
                if (settings.include_index_data() && !AppData()->FeatureFlags.GetEnableIndexMaterialization()) {
                    return Reply(
                        std::move(response),
                        Ydb::StatusIds::PRECONDITION_FAILED,
                        "Index materialization is not enabled"
                    );
                }
            }
            if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToS3Settings>) {
                if (settings.format_case() == Ydb::Export::ExportToS3Settings::kParquet) {
                    if (!AppData()->FeatureFlags.GetEnableExportInParquet()) {
                        return Reply(
                            std::move(response),
                            Ydb::StatusIds::UNSUPPORTED,
                            "Parquet export to S3 is disabled by feature flag EnableExportInParquet"
                        );
                    }
                    if (settings.has_encryption_settings()) {
                        return Reply(
                            std::move(response),
                            Ydb::StatusIds::BAD_REQUEST,
                            "Encryption is not supported for Parquet export"
                        );
                    }
                }
            }
            if constexpr (!std::is_same_v<TSettings, Ydb::Export::ExportToYtSettings>) {
                TString issues;
                if (!ValidateExportSourcePaths(settings, CanonizePath(Self->RootPathElements), issues)) {
                    return Reply(std::move(response), Ydb::StatusIds::BAD_REQUEST, issues);
                }
            }
            exportInfo = new TExportInfo(id, uid, kind, settings, domainPath.Base()->PathId, request.GetPeerName());
            if constexpr (HasIncludeIndexData<TSettings>) {
                exportInfo->IncludeIndexData = settings.include_index_data();
            }
            if (enableFeatureFlags) {
                exportInfo->EnableBackupTableChecksum =
                    AppData()->FeatureFlags.GetEnableBackupTableChecksum();
                exportInfo->EnableChecksums = AppData()->FeatureFlags.GetEnableChecksumsExport();
                exportInfo->EnablePermissions = AppData()->FeatureFlags.GetEnablePermissionsExport();
            }
            TString explain;
            if (!FillItems(*exportInfo, settings, explain)) {
                return Reply(
                    std::move(response),
                    Ydb::StatusIds::BAD_REQUEST,
                    TStringBuilder() << "Failed item check: " << explain
                );
            }
            if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToS3Settings>
                    || std::is_same_v<TSettings, Ydb::Export::ExportToFsSettings>)
            {
                for (const auto& item : exportInfo->Items) {
                    const auto table = Self->Tables.find(item.SourcePathId);
                    if (table != Self->Tables.end()
                            && HasDataTieringSettings(table->second->PartitionConfig(), table->second->TTLSettings()))
                    {
                        return Reply(std::move(response), Ydb::StatusIds::UNSUPPORTED,
                            TStringBuilder() << "Cannot export table '" << item.SourcePathName
                                << "': exporting tables with data tiering settings is not supported");
                    }
                }
            }
            if (const auto* secret = FindIfPtr(exportInfo->Items, [](const auto& item) {
                return item.SourcePathType == NKikimrSchemeOp::EPathTypeSecret;
            })) {
                if (!exportInfo->EnablePermissions) {
                    return Reply(std::move(response), Ydb::StatusIds::PRECONDITION_FAILED,
                        TStringBuilder() << secret->SourcePathName << ": Secrets export requires EnablePermissionsExport");
                }
            }
            return false;
        };

        switch (request.GetRequest().GetSettingsCase()) {
        case NKikimrExport::TCreateExportRequest::kExportToYtSettings:
            if (processExportSettings.operator()<Ydb::Export::ExportToYtSettings>(request.GetRequest(), TExportInfo::EKind::YT, false)) {
                return true;
            }
            break;

        case NKikimrExport::TCreateExportRequest::kExportToS3Settings:
            if (processExportSettings.operator()<Ydb::Export::ExportToS3Settings>(request.GetRequest(), TExportInfo::EKind::S3, true)) {
                return true;
            }
            break;

        case NKikimrExport::TCreateExportRequest::kExportToFsSettings:
            if (!AppData()->FeatureFlags.GetEnableFsBackups()) {
                return Reply(std::move(response), Ydb::StatusIds::UNSUPPORTED, "The feature flag \"EnableFsBackups\" is disabled. The operation cannot be performed.");
            }
            if (processExportSettings.operator()<Ydb::Export::ExportToFsSettings>(request.GetRequest(), TExportInfo::EKind::FS, true)) {
                return true;
            }
            break;

        default:
            Y_DEBUG_ABORT("Unknown export kind");
        }

        Y_ABORT_UNLESS(exportInfo != nullptr);

        if (request.HasUserSID()) {
            exportInfo->UserSID = request.GetUserSID();
        }

        exportInfo->SanitizedToken = request.GetSanitizedToken();

        NIceDb::TNiceDb db(txc.DB);
        Self->PersistCreateExport(db, *exportInfo);

        exportInfo->State = TExportInfo::EState::CreateExportDir;
        exportInfo->StartTime = TAppData::TimeProvider->Now();
        Self->PersistExportState(db, *exportInfo);

        Self->AddExport(exportInfo);
        Self->FromXxportInfo(*response->Record.MutableResponse()->MutableEntry(), *exportInfo);

        Progress = true;
        return Reply(std::move(response));
    }

    void DoComplete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("TExport::TTxCreate: DoComplete");

        if (Progress) {
            const ui64 id = Request->Get()->Record.GetTxId();
            Self->Execute(Self->CreateTxProgressExport(id), ctx);
        }
    }

private:
    bool Reply(
        THolder<TEvExport::TEvCreateExportResponse> response,
        const Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS,
        const TString& errorMessage = TString()
    ) {
        YDB_LOG_DEBUG("TExport::TTxCreate: Reply",
            {"status", status},
            {"error", errorMessage},
        );
        YDB_LOG_TRACE("Message",
            {"message", response->Record.ShortDebugString()},
        );

        auto& exprt = *response->Record.MutableResponse()->MutableEntry();
        exprt.SetStatus(status);
        if (errorMessage) {
            AddIssue(exprt, errorMessage);
        }

        AuditLogExportStart(Request->Get()->Record, response->Record, Self);

        Send(Request->Sender, std::move(response), 0, Request->Cookie);

        return true;
    }

    TString GetCommonSourcePath(const Ydb::Export::ExportToS3Settings& settings) {
        return settings.source_path();
    }

    TString GetCommonSourcePath(const Ydb::Export::ExportToYtSettings&) {
        return {};
    }

    template <typename TSettings>
    bool FillItems(TExportInfo& exportInfo, const TSettings& settings, TString& explain) {
        TVector<TExportInfo::TItem> indexItems;

        exportInfo.Items.reserve(settings.items().size());
        for (ui32 itemIdx : xrange(settings.items().size())) {
            const auto& item = settings.items(itemIdx);
            const TPath path = TPath::Resolve(item.source_path(), Self);
            {
                TPath::TChecker checks = path.Check();
                checks
                    .IsResolved()
                    .NotDeleted()
                    .NotUnderDeleting()
                    .IsSupportedInExports()
                    .NotAsyncReplicaTable()
                    .FailOnRestrictedCreateInTempZone();

                if (!checks) {
                    explain = checks.GetError();
                    return false;
                }

                // The gRPC layer drops omitted paths it expanded itself; an
                // item that still arrives here was named explicitly.
                if (::NKikimr::NBackup::IsOmittedFromBackup(path.Base()->UserAttrs->Attrs)) {
                    explain = TStringBuilder() << "path '" << item.source_path()
                        << "' is marked with " << ::NKikimr::NBackup::OMIT_BACKUP_ATTRIBUTE << " and cannot be exported";
                    return false;
                }
            }

            if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToYtSettings>) {
                if (path.Base()->IsSecret()) {
                    explain = "Schema secret export to YT is not supported";
                    return false;
                }
                if (path.Base()->IsKesus()) {
                    explain = "Coordination node export to YT is not supported";
                    return false;
                }
            }

            exportInfo.Items.emplace_back(item.source_path(), path.Base()->PathId, path->PathType);
            exportInfo.PendingItems.push_back(exportInfo.Items.size() - 1);

            if (exportInfo.IncludeIndexData && path.Base()->IsTable()) {
                bool encrypted = false;
                if constexpr (HasEncryptionSettings<TSettings>) {
                    encrypted = settings.has_encryption_settings();
                }

                const auto indexes = PrepareIndexExportMetadata(Self, path.Base()->PathId, encrypted);
                if (!indexes) {
                    explain = indexes.GetErrorMessage();
                    return false;
                }

                // Encrypted index items must have a matching anonymized prefix in the table metadata.
                THashSet<TString> listedImplTables;
                for (const auto& index : indexes.GetResult()) {
                    listedImplTables.insert(index.ImplTablePrefix);
                }

                for (const auto& [childName, childPathId] : path.Base()->GetChildren()) {
                    auto childPath = path.Child(childName);
                    if (childPath.IsDeleted() || !childPath.IsTableIndex()) {
                        continue;
                    }
                    if (NBackup::RequiresIndexRebuild(Self->Indexes.at(childPathId)->Type)) {
                        continue;
                    }
                    for (const auto& [implTableName, implTablePathId] : childPath.Base()->GetChildren()) {
                        auto implTablePath = childPath.Child(implTableName);
                        if (implTablePath.IsDeleted() || NTableIndex::IsBuildImplTable(implTableName)) {
                            continue;
                        }
                        const auto implTableRelPath = JoinPath({childName, implTableName});
                        if (encrypted && !listedImplTables.contains(implTableRelPath)) {
                            continue;
                        }
                        indexItems.emplace_back(implTableRelPath, implTablePathId, childPath->PathType, itemIdx);
                    }
                }
            }
        }

        // Add materialized index items to the end
        exportInfo.Items.reserve(exportInfo.Items.size() + indexItems.size());
        for (auto& item : indexItems) {
            exportInfo.Items.push_back(std::move(item));
            exportInfo.PendingItems.push_back(exportInfo.Items.size() - 1);
        }

        return true;
    }

}; // TTxCreate

struct TSchemeShard::TExport::TTxProgress: public TSchemeShard::TXxport::TTxBase {
    using EState = TExportInfo::EState;
    using ESubState = TExportInfo::TItem::ESubState;

    static constexpr ui32 IssuesSizeLimit = 2 * 1024;
    static constexpr ui32 MaxDropResourceRetries = 3;

    ui64 Id;
    TEvTxAllocatorClient::TEvAllocateResult::TPtr AllocateResult = nullptr;
    TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr ModifyResult = nullptr;
    TEvPrivate::TEvExportSchemeUploadResult::TPtr SchemeUploadResult = nullptr;
    TEvPrivate::TEvExportUploadMetadataResult::TPtr UploadMetadataResult = nullptr;
    TEvPrivate::TEvExportCompletionUploadResult::TPtr CompletionUploadResult = nullptr;
    TTxId CompletedTxId = InvalidTxId;
    TMaybe<ui64> ExportToResume;

    explicit TTxProgress(TSelf* self, ui64 id)
        : TXxport::TTxBase(self)
        , Id(id)
    {
    }

    explicit TTxProgress(TSelf* self, TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev)
        : TXxport::TTxBase(self)
        , AllocateResult(ev)
    {
    }

    explicit TTxProgress(TSelf* self, TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev)
        : TXxport::TTxBase(self)
        , ModifyResult(ev)
    {
    }

    explicit TTxProgress(TSelf* self, TEvPrivate::TEvExportSchemeUploadResult::TPtr& ev)
        : TXxport::TTxBase(self)
        , SchemeUploadResult(ev)
    {
    }

    explicit TTxProgress(TSelf* self, TEvPrivate::TEvExportUploadMetadataResult::TPtr& ev)
        : TXxport::TTxBase(self)
        , UploadMetadataResult(ev)
    {
    }

    explicit TTxProgress(TSelf* self, TTxId completedTxId)
        : TXxport::TTxBase(self)
        , CompletedTxId(completedTxId)
    {
    }

    explicit TTxProgress(TSelf* self, TEvPrivate::TEvExportCompletionUploadResult::TPtr& ev)
        : TXxport::TTxBase(self)
        , CompletionUploadResult(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_EXPORT_PROGRESS;
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_DEBUG("TExport::TTxProgress: DoExecute");

        if (AllocateResult) {
            OnAllocateResult(txc);
        } else if (ModifyResult) {
            OnModifyResult(txc, ctx);
        } else if (SchemeUploadResult) {
            OnSchemeUploadResult(txc, ctx);
        } else if (UploadMetadataResult) {
            OnUploadMetadataResult(txc, ctx);
        } else if (CompletionUploadResult) {
            OnCompletionUploadResult(txc, ctx);
        } else if (CompletedTxId) {
            OnNotifyResult(txc, ctx);
        } else {
            Resume(txc, ctx);
        }

        return true;
    }

    void DoComplete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("TExport::TTxProgress: DoComplete");
        if (ExportToResume) {
            Self->Execute(Self->CreateTxProgressExport(*ExportToResume), ctx);
        }
    }

private:
    void MkDir(const TExportInfo& exportInfo, TTxId txId) {
        YDB_LOG_INFO("TExport::TTxProgress: MkDir propose",
            {"info", exportInfo.ToString()},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(exportInfo.WaitTxId == InvalidTxId);
        Self->TxIdToExport[txId] = {exportInfo.Id, Max<ui32>()};
        Send(Self->SelfId(), MkDirPropose(Self, txId, exportInfo));
    }

    void RecoverExportDir(const TExportInfo::TPtr& exportInfo, TTxId txId, NIceDb::TNiceDb& db) {
        const auto dir = TPath::Init(exportInfo->DomainPathId, Self).Child(ExportDirName(exportInfo->Id));
        // A replay can return Accepted without a path id, or AlreadyExists after MkDir committed.
        const bool exists = dir.Check().IsResolved().NotDeleted().NotUnderDeleting().IsDirectory() && dir->CreateTxId;
        const bool owned = exists && dir->CreateTxId == txId;
        bool legacy = false;
        if (exists && !owned && !exportInfo->MkDirTxId && ModifyResult) {
            // Only old records can resume from AlreadyExists. The directory
            // name alone does not establish ownership for automatic cleanup.
            const auto& record = ModifyResult->Get()->Record;
            legacy = (record.GetStatus() == NKikimrScheme::StatusAlreadyExists
                || record.GetStatus() == NKikimrScheme::StatusMultipleModifications)
                && dir->CreateTxId == TTxId(record.GetPathCreateTxId());
        }
        exportInfo->ExportPathId = owned || legacy ? dir->PathId : InvalidPathId;
        Self->PersistExportPathId(db, *exportInfo);
        if (owned || legacy) {
            if (owned) {
                exportInfo->MkDirTxId = txId;
            } else {
                Self->TxIdToExport.erase(txId);
                Self->TxIdToExport[dir->CreateTxId] = {exportInfo->Id, Max<ui32>()};
            }
            exportInfo->WaitTxId = dir->CreateTxId;
            Self->PersistExportState(db, *exportInfo);
            return SubscribeTx(*exportInfo);
        }

        Self->TxIdToExport.erase(txId);
        exportInfo->WaitTxId = InvalidTxId;
        if (exportInfo->Issue.empty() && ModifyResult) {
            const auto& reason = ModifyResult->Get()->Record.GetReason();
            exportInfo->Issue = reason.empty()
                ? TStringBuilder() << "Cannot verify ownership of export directory " << dir.PathString()
                : reason;
        }
        EndExport(exportInfo, EState::Cancelled, db);
    }

    void CopyTables(const TExportInfo& exportInfo, TTxId txId) {
        YDB_LOG_INFO("TExport::TTxProgress: CopyTables propose",
            {"info", exportInfo.ToString()},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(exportInfo.WaitTxId == InvalidTxId);
        Send(Self->SelfId(), CopyTablesPropose(Self, txId, exportInfo));
    }

    bool TransferData(TExportInfo& exportInfo, ui32 itemIdx, TTxId txId, TString& error) {
        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        auto& item = exportInfo.Items[itemIdx];

        auto propose = BackupPropose(Self, txId, exportInfo, itemIdx, error);
        if (!propose) {
            return false;
        }

        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TExport::TTxProgress: Backup propose",
            {"info", exportInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);
        Send(Self->SelfId(), std::move(propose));
        return true;
    }

    template <typename Func>
    auto DispatchByExportKind(Func&& func, TExportInfo& exportInfo) {
        switch (exportInfo.Kind) {
        case TExportInfo::EKind::YT:
            return func.template operator()<Ydb::Export::ExportToYtSettings>();
        case TExportInfo::EKind::S3:
            return func.template operator()<Ydb::Export::ExportToS3Settings>();
        case TExportInfo::EKind::FS:
            return func.template operator()<Ydb::Export::ExportToFsSettings>();
        default:
            Y_ABORT("Unknown export kind");
        }
    }

    bool RequiresSavedBackupTxId(TExportInfo& exportInfo, ui32 itemIdx) {
        if (exportInfo.ShouldComputeTableChecksum(itemIdx)) {
            return true;
        }
        return DispatchByExportKind([&]<typename TSettings>() {
            if constexpr (requires(const TSettings& settings) { settings.has_encryption_settings(); }) {
                TSettings settings;
                return !settings.ParseFromString(exportInfo.Settings)
                    || !settings.compression().empty()
                    || settings.has_encryption_settings();
            }
            return false;
        }, exportInfo);
    }

    bool FillExportMetadata(TExportInfo& exportInfo, ui64 metadataBudget, TString& issues) {
        return DispatchByExportKind([&]<typename TSettings>() {
            return FillExportMetadata<TSettings>(exportInfo, metadataBudget, issues);
        }, exportInfo);
    }

    void UploadSchemes(TExportInfo& exportInfo, const auto& itemIndices, const TActorContext& ctx) {
        if (itemIndices.begin() == itemIndices.end()) {
            return;
        }

        DispatchByExportKind([&]<typename TSettings>() {
            const auto settings = ParseSettings<TSettings>(exportInfo.Settings);
            for (ui32 itemIdx : itemIndices) {
                auto& item = exportInfo.Items.at(itemIdx);

                YDB_LOG_INFO("TExport::TTxProgress: UploadScheme",
                    {"info", exportInfo.ToString()},
                    {"item", item.ToString(itemIdx)},
                );

                Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);
                if constexpr (!std::is_same_v<TSettings, Ydb::Export::ExportToYtSettings>) {
                    if (IsPathTypeSchemeObject(item)) {
                        UploadScheme(exportInfo, itemIdx, settings, ctx);
                    }
                }
            }
        }, exportInfo);
    }

    bool UploadExportMetadata(TExportInfo& exportInfo, const TActorContext& ctx) {
        return DispatchByExportKind([&]<typename TSettings>() {
            return UploadExportMetadata<TSettings>(exportInfo, ctx);
        }, exportInfo);
    }

    template <typename TSettings>
    void UploadScheme(TExportInfo& exportInfo, ui32 itemIdx, const TSettings& exportSettings, const TActorContext& ctx) {
        auto& item = exportInfo.Items[itemIdx];
        const auto databaseRoot = CanonizePath(Self->RootPathElements);

        NBackup::TMetadata metadata;
        metadata.SetVersion(exportInfo.EnableChecksums ? 1 : 0);
        metadata.SetEnablePermissions(exportInfo.EnablePermissions);

        TMaybe<NBackup::TEncryptionIV> iv;
        if (exportSettings.has_encryption_settings()) {
            iv = NBackup::TEncryptionIV::FromBinaryString(exportInfo.ExportMetadata.GetSchemaMapping(itemIdx).GetIV());
        }

        if (item.SourcePathType == NKikimrSchemeOp::EPathTypeSecret) {
            // Audit each secret separately.
            AuditLogExportSecret(exportInfo, item.SourcePathName, Self);
        }

        item.SchemeUploader = ctx.Register(CreateSchemeUploader(
            Self->SelfId(), exportInfo.Id, itemIdx, item.SourcePathId,
            item.SourcePathType,
            exportSettings, databaseRoot, std::move(metadata),
            exportInfo.EnablePermissions, exportInfo.EnableChecksums,
            iv
        ));
        Self->RunningExportSchemeUploaders.emplace(item.SchemeUploader);
    }

    template <typename TSettings>
    bool FillExportMetadata(TExportInfo& exportInfo, ui64 metadataBudget, TString& issues) {
        TSettings exportSettings;
        Y_ABORT_UNLESS(exportSettings.ParseFromString(exportInfo.Settings));

        const TString& destination = GetCommonDestination(exportSettings);
        if (destination.empty()) { // No place to save backup metadata
            return true;
        }

        // Also validate operations persisted before this check was introduced.
        if (!ValidateExportSourcePaths(exportSettings, CanonizePath(Self->RootPathElements), issues)) {
            return false;
        }

        TString commonDestinationPrefix;

        // For FS, the concatenation of the base_path and the item path occurs in the DataShard
        if constexpr (!std::is_same_v<TSettings, Ydb::Export::ExportToFsSettings>) {
            commonDestinationPrefix = NBackup::NormalizeExportPrefix(destination);
        }

        NKikimrSchemeOp::TExportMetadata metadata;
        TMaybe<NBackup::TEncryptionIV> iv;
        if (exportSettings.has_encryption_settings()) {
            iv = NBackup::TEncryptionIV::Generate();
            metadata.SetIV(iv->GetBinaryString());
            metadata.SetEncryptionAlgorithm(NBackup::NormalizeEncryptionAlgorithmName(exportSettings.encryption_settings().encryption_algorithm()));
        }

        if (!exportSettings.compression().empty()) {
            metadata.SetCompressionAlgorithm(exportSettings.compression());
        }

        const TString sourcePathRoot = exportSettings.source_path().empty() ? CanonizePath(Self->RootPathElements) : CanonizePath(exportSettings.source_path());

        for (ui32 itemIndex = 1; itemIndex <= static_cast<ui32>(exportSettings.items_size()); ++itemIndex) {
            auto& exportItem = *exportSettings.mutable_items(itemIndex - 1);
            NKikimrSchemeOp::TExportMetadata::TSchemaMappingItem& schemaMappingItem = *metadata.AddSchemaMapping();

            const TString exportPath = GetExportObjectPath(CanonizePath(exportItem.source_path()), sourcePathRoot);
            schemaMappingItem.SetSourcePath(exportPath);

            TString destinationPrefix;
            if (!GetItemDestination(exportItem).empty()) {
                TString& itemPrefix = MutableItemDestination(exportItem);
                destinationPrefix = itemPrefix = NBackup::NormalizeItemPrefix(itemPrefix);
            } else {
                std::stringstream itemPrefix;
                if (exportSettings.has_encryption_settings()) {
                    // Anonymize object name in export
                    itemPrefix << std::setfill('0') << std::setw(3) << std::right << itemIndex;
                } else {
                    itemPrefix << exportPath;
                }
                destinationPrefix = itemPrefix.str();
            }
            schemaMappingItem.SetDestinationPrefix(destinationPrefix);
            if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToFsSettings>) {
                MutableItemDestination(exportItem) = destinationPrefix;
            } else {
                MutableItemDestination(exportItem) = TStringBuilder() << commonDestinationPrefix << '/' << destinationPrefix;
            }

            if (iv) {
                schemaMappingItem.SetIV(NBackup::TEncryptionIV::Combine(*iv, NBackup::EBackupFileType::Metadata, itemIndex, 0).GetBinaryString());
            }
        }
        if (iv && exportInfo.IncludeIndexData) {
            for (ui32 indexIdx : xrange(exportInfo.Items.size())) {
                const auto& indexItem = exportInfo.Items[indexIdx];
                if (indexItem.ParentIdx != Max<ui32>()) {
                    auto& parent = *metadata.MutableSchemaMapping(indexItem.ParentIdx);
                    (*parent.MutableIndexIVs()->MutableIVs())[indexItem.SourcePathName] =
                        MakeExportIndexItemIV(*iv, indexIdx).GetBinaryString();
                }
            }

            bool hasIndexItems = false;
            for (ui32 parentIdx : xrange(metadata.SchemaMappingSize())) {
                auto& mapping = *metadata.MutableSchemaMapping(parentIdx);
                if (!mapping.HasIndexIVs()) {
                    continue;
                }
                hasIndexItems = true;
                const auto& parentItem = exportInfo.Items.at(parentIdx);
                auto& prefixes = *mapping.MutableIndexExportPrefixes();
                const auto indexes = PrepareIndexExportMetadata(Self, parentItem.SourcePathId, true);
                if (!indexes) {
                    issues = indexes.GetErrorMessage();
                    return false;
                }
                for (const auto& index : indexes.GetResult()) {
                    if (mapping.GetIndexIVs().GetIVs().contains(index.ImplTablePrefix)) {
                        auto& entry = *prefixes.AddIndexes();
                        entry.SetImplTablePrefix(index.ImplTablePrefix);
                        entry.SetExportPrefix(index.ExportPrefix);
                    }
                }
            }
            if (hasIndexItems && metadata.ByteSizeLong() + exportSettings.ByteSizeLong() >= metadataBudget) {
                issues = "Encrypted index export metadata exceeds the maximum SchemeShard commit size";
                return false;
            }
        }
        if (!exportSettings.SerializeToString(&exportInfo.Settings)) {
            issues = "Failed to serialize settings";
            return false;
        }
        exportInfo.ExportMetadata.Swap(&metadata);
        return true;
    }

    template <>
    bool FillExportMetadata<Ydb::Export::ExportToYtSettings>(TExportInfo& exportInfo, ui64 metadataBudget, TString& issues) {
        Y_UNUSED(exportInfo, metadataBudget, issues);
        return true;
    }

    template <typename TSettings>
    bool UploadExportMetadata(TExportInfo& exportInfo, const TActorContext& ctx) { // returns true if we need to change state to UploadExportMetadata
        TSettings exportSettings;
        Y_ABORT_UNLESS(exportSettings.ParseFromString(exportInfo.Settings));

        if (GetCommonDestination(exportSettings).empty()) { // No place to save backup metadata
            return false;
        }

        exportInfo.ExportMetadataUploader = ctx.Register(
            CreateExportMetadataUploader(Self->SelfId(), exportInfo.Id, exportSettings, exportInfo.ExportMetadata, exportInfo.EnableChecksums));
        Self->RunningExportSchemeUploaders.emplace(exportInfo.ExportMetadataUploader);
        return true;
    }

    template <>
    bool UploadExportMetadata<Ydb::Export::ExportToYtSettings>(TExportInfo& exportInfo, const TActorContext& ctx) {
        Y_UNUSED(exportInfo);
        Y_UNUSED(ctx);
        return false;
    }

    bool CancelTransferring(TExportInfo& exportInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        const auto& item = exportInfo.Items.at(itemIdx);

        if (item.WaitTxId == InvalidTxId) {
            if (item.SubState == ESubState::Proposed) {
                exportInfo.State = EState::Cancellation;
            }

            return false;
        }

        exportInfo.State = EState::Cancellation;

        YDB_LOG_INFO("TExport::TTxProgress: cancel backup's tx",
            {"info", exportInfo.ToString()},
            {"item", item.ToString(itemIdx)},
        );

        Send(Self->SelfId(), CancelPropose(exportInfo, item.WaitTxId), 0, exportInfo.Id);
        return true;
    }

    void EndFailedDrop(const TExportInfo::TPtr& exportInfo, NIceDb::TNiceDb& db) {
        if (exportInfo->IsDropping()) {
            // Older in-flight Forget requests did not record the original outcome.
            exportInfo->State = exportInfo->StateBeforeForget == EState::Invalid
                ? EState::Cancelled : exportInfo->StateBeforeForget;
            Self->PersistExportState(db, *exportInfo);
            return SendNotificationsIfFinished(exportInfo);
        }

        if (exportInfo->Issue.empty()) {
            exportInfo->Issue = exportInfo->DropIssue;
        }
        EndExport(exportInfo, EState::Cancelled, db);
    }

    void FinishDropTable(const TExportInfo::TPtr& exportInfo, ui32 itemIdx, bool success, NIceDb::TNiceDb& db) {
        auto& item = exportInfo->Items.at(itemIdx);
        if (success) {
            item.State = EState::Dropped;
            item.WaitTxId = InvalidTxId;
            Self->PersistExportItemState(db, *exportInfo, itemIdx);
        } else {
            // Keep the durable state Dropping. Recovery retries the rejected proposal.
            item.SubState = ESubState::DropFailed;
        }

        if (AnyOf(exportInfo->Items, [](const auto& other) {
            return other.State == EState::Dropping && other.SubState != ESubState::DropFailed;
        })) {
            return;
        }
        if (exportInfo->AllItemsAreDropped()) {
            AllocateTxId(*exportInfo);
        } else {
            EndFailedDrop(exportInfo, db);
        }
    }

    void OnDropRejected(const TExportInfo::TPtr& exportInfo, ui32 itemIdx, const TString& reason, NIceDb::TNiceDb& db) {
        YDB_LOG_WARN("TExport::TTxProgress: cleanup failed",
            {"id", exportInfo->Id},
            {"itemIdx", itemIdx},
            {"reason", reason},
        );
        if (!exportInfo->IsDropping() && exportInfo->DropIssue.empty()) {
            exportInfo->DropIssue = reason;
        }
        if (itemIdx < exportInfo->Items.size()) {
            return FinishDropTable(exportInfo, itemIdx, false, db);
        }
        EndFailedDrop(exportInfo, db);
    }

    bool DropTable(const TExportInfo& exportInfo, ui32 itemIdx, TTxId txId) {
        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        const auto& item = exportInfo.Items.at(itemIdx);

        YDB_LOG_INFO("TExport::TTxProgress: Drop propose",
            {"info", exportInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);
        auto proposal = DropPropose(Self, txId, exportInfo, itemIdx);
        if (!proposal) {
            return false;
        }
        Send(Self->SelfId(), std::move(proposal));
        return true;
    }

    void DropDir(const TExportInfo& exportInfo, TTxId txId) {
        YDB_LOG_INFO("TExport::TTxProgress: Drop propose",
            {"info", exportInfo.ToString()},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(exportInfo.WaitTxId == InvalidTxId);
        Send(Self->SelfId(), DropPropose(Self, txId, exportInfo));
    }

    void AllocateTxId(const TExportInfo& exportInfo) {
        YDB_LOG_INFO("TExport::TTxProgress: Allocate txId",
            {"info", exportInfo.ToString()},
        );

        Y_ABORT_UNLESS(exportInfo.WaitTxId == InvalidTxId);
        Send(Self->TxAllocatorClient, new TEvTxAllocatorClient::TEvAllocate(), 0, exportInfo.Id);
    }

    void AllocateTxId(TExportInfo& exportInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        auto& item = exportInfo.Items.at(itemIdx);

        item.SubState = ESubState::AllocateTxId;

        YDB_LOG_INFO("TExport::TTxProgress: Allocate txId",
            {"info", exportInfo.ToString()},
            {"item", item.ToString(itemIdx)},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);
        Send(Self->TxAllocatorClient, new TEvTxAllocatorClient::TEvAllocate(), 0, exportInfo.Id);
    }

    void PrepareAutoDropping(TSchemeShard* ss, TExportInfo& exportInfo, NIceDb::TNiceDb& db) {
        bool isContinued = false;
        PrepareDropping(ss, exportInfo, db, TExportInfo::EState::AutoDropping, [&](ui64 itemIdx) {
            exportInfo.PendingDropItems.push_back(itemIdx);
            isContinued = true;
            AllocateTxId(exportInfo, itemIdx);
        });
        if (!isContinued) {
            AllocateTxId(exportInfo);
        }
    }

    void UploadCompletion(
        TExportInfo& exportInfo,
        ui32 itemIdx,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx,
        TStringBuf tableDigest = {})
    {
        const bool operationMarker = itemIdx == Max<ui32>();
        auto& uploader = operationMarker
            ? exportInfo.ExportMetadataUploader
            : exportInfo.Items.at(itemIdx).SchemeUploader;

        if (uploader) {
            return;
        }

        const auto actor = CreateCompletionUploader(exportInfo, itemIdx, tableDigest);
        if (!actor) {
            auto& item = exportInfo.Items.at(itemIdx);
            Self->TxIdToExport.erase(item.WaitTxId);
            item.WaitTxId = InvalidTxId;
            item.State = EState::Cancelled;
            item.Issue = actor.GetErrorMessage();
            Self->PersistExportItemState(db, exportInfo, itemIdx);
            CancelAndPersistExport(Self->Exports.at(exportInfo.Id), itemIdx, "invalid index description", db);
            return;
        }

        uploader = ctx.Register(actor.GetResult());
        Self->RunningExportSchemeUploaders.emplace(uploader);
        // Bootstrap waits for this event: no S3 request is issued before commit.
        Send(uploader, new TEvents::TEvWakeup());
    }

    void CompleteTransfer(const TExportInfo::TPtr& exportInfo, NIceDb::TNiceDb& db) {
        if (AppData()->FeatureFlags.GetEnableExportAutoDropping()) {
            PrepareAutoDropping(Self, *exportInfo, db);
        } else {
            EndExport(exportInfo, EState::Done, db);
        }
    }

    void MaybeFinishTransfer(const TExportInfo::TPtr& exportInfo, NIceDb::TNiceDb& db, const TActorContext& ctx) {
        if (!AllOf(exportInfo->Items, &TExportInfo::TItem::IsDone)) {
            return;
        }

        if (exportInfo->Kind == TExportInfo::EKind::S3) {
            UploadCompletion(*exportInfo, Max<ui32>(), db, ctx);
        } else {
            CompleteTransfer(exportInfo, db);
        }
    }

    struct TCompletionChecksum {
        TString Json;
        TMaybe<NBackup::TEncryptionIV> IV;
    };

    TCompletionChecksum BuildCompletionChecksum(
        const TExportInfo& exportInfo,
        ui32 itemIdx,
        TStringBuf tableDigest)
    {
        if (tableDigest.empty()) {
            return {};
        }

        const auto digest = NYql::NDigest::TState::Deserialize(tableDigest);
        TCompletionChecksum checksum;
        checksum.Json = NBackup::SerializeTableChecksumFile(ToTableChecksum(digest));
        if (const auto iv = GetExportItemIV(exportInfo, itemIdx); iv) {
            checksum.IV = NBackup::TEncryptionIV::FromBinaryString(iv);
        }
        return checksum;
    }

    TConclusion<NActors::IActor*> CreateCompletionUploader(
        const TExportInfo& exportInfo,
        ui32 itemIdx,
        TStringBuf tableDigest)
    {
        const auto [checksumJson, iv] = BuildCompletionChecksum(exportInfo, itemIdx, tableDigest);
        if (exportInfo.Kind == TExportInfo::EKind::FS) {
            Ydb::Export::ExportToFsSettings settings;
            Y_ABORT_UNLESS(settings.ParseFromString(exportInfo.Settings));
            const auto destination =
                ExportItemDestinationPrefix(Self, exportInfo, itemIdx, settings);
            if (!destination) {
                return destination.GetError();
            }
            const TString prefix = CanonizePath(
                TStringBuilder() << settings.base_path() << '/' << destination.GetResult());
            return CreateExportCompletionUploader(
                Self->SelfId(), exportInfo.Id, itemIdx, settings, prefix, checksumJson,
                exportInfo.EnableChecksums, iv);
        }

        Ydb::Export::ExportToS3Settings settings;
        Y_ABORT_UNLESS(settings.ParseFromString(exportInfo.Settings));
        const auto prefix = itemIdx == Max<ui32>()
            ? TConclusion<TString>(NBackup::GetExportCompletionPrefix(settings))
            : ExportItemDestinationPrefix(Self, exportInfo, itemIdx, settings);
        if (!prefix) {
            return prefix.GetError();
        }
        return CreateExportCompletionUploader(
            Self->SelfId(), exportInfo.Id, itemIdx, settings, prefix.GetResult(), checksumJson,
            exportInfo.EnableChecksums, iv);
    }

    void OnCompletionUploadResult(TTransactionContext& txc, const TActorContext& ctx) {
        const auto& result = *CompletionUploadResult->Get();
        auto exportInfo = Self->Exports.Value(result.ExportId, nullptr);
        if (!exportInfo || !exportInfo->IsWorking()) {
            return;
        }

        const bool operationMarker = result.ItemIdx == Max<ui32>();
        if (!operationMarker && result.ItemIdx >= exportInfo->Items.size()) {
            return;
        }

        auto& uploader = operationMarker
            ? exportInfo->ExportMetadataUploader
            : exportInfo->Items.at(result.ItemIdx).SchemeUploader;
        if (!uploader || uploader != CompletionUploadResult->Sender) {
            return;
        }

        Self->RunningExportSchemeUploaders.erase(std::exchange(uploader, {}));

        NIceDb::TNiceDb db(txc.DB);
        if (operationMarker) {
            if (!result.Success) {
                exportInfo->Issue = result.Error;
                EndExport(exportInfo, EState::Cancelled, db);
            } else {
                CompleteTransfer(exportInfo, db);
            }
            return;
        }

        auto& item = exportInfo->Items.at(result.ItemIdx);
        if (item.State != EState::Transferring) {
            return;
        }

        Self->TxIdToExport.erase(item.WaitTxId);
        item.WaitTxId = InvalidTxId;
        item.State = result.Success ? EState::Done : EState::Cancelled;
        item.Issue = result.Error;
        Self->PersistExportItemState(db, *exportInfo, result.ItemIdx);

        if (!result.Success) {
            CancelAndPersistExport(exportInfo, result.ItemIdx, "unsuccessful completion marker upload", db);
        } else {
            MaybeFinishTransfer(exportInfo, db, ctx);
        }
    }

    void SubscribeTx(TTxId txId) {
        Send(Self->SelfId(), new TEvSchemeShard::TEvNotifyTxCompletion(ui64(txId)));
    }

    void SubscribeTx(const TExportInfo& exportInfo) {
        YDB_LOG_INFO("TExport::TTxProgress: Wait for completion",
            {"info", exportInfo.ToString()},
        );

        Y_ABORT_UNLESS(exportInfo.WaitTxId != InvalidTxId);
        SubscribeTx(exportInfo.WaitTxId);
    }

    void SubscribeTx(TExportInfo& exportInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        auto& item = exportInfo.Items.at(itemIdx);

        item.SubState = ESubState::Subscribed;

        YDB_LOG_INFO("TExport::TTxProgress: Wait for completion",
            {"info", exportInfo.ToString()},
            {"item", item.ToString(itemIdx)},
        );

        Y_ABORT_UNLESS(item.WaitTxId != InvalidTxId);
        SubscribeTx(item.WaitTxId);
    }

    static TPathId ItemPathId(TSchemeShard* ss, const TExportInfo& exportInfo, ui32 itemIdx) {
        const TPath itemPath = TPath::Resolve(ExportItemPathName(ss, exportInfo, itemIdx), ss);

        if (!itemPath.IsResolved()) {
            return {};
        }

        return itemPath.Base()->PathId;
    }

    TTxId GetActiveCopyingTxId(const TExportInfo& exportInfo) {
        if (exportInfo.Items.size() < 1) {
            return InvalidTxId;
        }

        for (size_t i : xrange(exportInfo.Items.size())) {
            const auto& item = exportInfo.Items[i];

            if (!IsPathTypeTable(item)) {
                // only tables can be targets of the copy tables operation
                continue;
            }

            auto path = Self->PathsById.Value(item.SourcePathId, nullptr);
            if (!path || path->PathState != NKikimrSchemeOp::EPathStateCopying) {
                return InvalidTxId;
            }

            if (!ItemPathId(Self, exportInfo, i)) {
                return InvalidTxId;
            }

            return path->LastTxId;
        }
        return InvalidTxId;
    }

    TTxId GetActiveBackupTxId(const TExportInfo& exportInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        const auto& item = exportInfo.Items.at(itemIdx);

        Y_ABORT_UNLESS(item.State == EState::Transferring || exportInfo.State == EState::AutoDroppingCancelled);

        const auto itemPathId = ItemPathId(Self, exportInfo, itemIdx);
        if (!itemPathId) {
            return InvalidTxId;
        }

        if (!Self->PathsById.contains(itemPathId)) {
            return InvalidTxId;
        }

        auto path = Self->PathsById.at(itemPathId);
        if (path->PathState != NKikimrSchemeOp::EPathStateBackup) {
            return InvalidTxId;
        }

        return path->LastTxId;
    }

    void WaitForBackupsBeforeDrop(TExportInfo& exportInfo) {
        // CancelTx can be acknowledged before Backup releases the path. DropTable
        // also drops index impl tables, so route their completions to the parent.
        for (ui32 itemIdx : xrange(exportInfo.Items.size())) {
            const auto& item = exportInfo.Items[itemIdx];
            const ui32 tableIdx = item.ParentIdx == Max<ui32>() ? itemIdx : item.ParentIdx;
            auto& table = exportInfo.Items.at(tableIdx);
            if (table.State != EState::Dropping || table.WaitTxId != InvalidTxId) {
                continue;
            }

            const auto backupTxId = GetActiveBackupTxId(exportInfo, itemIdx);
            if (backupTxId != InvalidTxId) {
                ++table.PendingBackups;
                Self->TxIdToExport[backupTxId] = {exportInfo.Id, tableIdx};
                SubscribeTx(backupTxId);
            }
        }
    }

    void Cancel(TExportInfo& exportInfo, ui32 itemIdx, TStringBuf marker, NIceDb::TNiceDb& db) {
        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        const auto& item = exportInfo.Items.at(itemIdx);

        if (exportInfo.Issue.empty()) {
            exportInfo.Issue = item.Issue;
        }

        YDB_LOG_NOTICE(TStringBuilder() << "TExport::TTxProgress: " << marker << ", cancelling",
            {"info", exportInfo.ToString()},
            {"item", item.ToString(itemIdx)},
        );

        exportInfo.State = EState::Cancelled;

        if (auto metadataUploader = std::exchange(exportInfo.ExportMetadataUploader, {})) {
            Send(metadataUploader, new TEvents::TEvPoisonPill());
            Self->RunningExportSchemeUploaders.erase(metadataUploader);
        }

        for (ui32 i : xrange(exportInfo.Items.size())) {
            CancelExportItemPublication(db, exportInfo, i);
            if (i == itemIdx) {
                continue;
            }

            if (exportInfo.Items.at(i).State != EState::Transferring) {
                continue;
            }

            CancelTransferring(exportInfo, i);
        }

        if (exportInfo.State == EState::Cancelled) {
            exportInfo.EndTime = TAppData::TimeProvider->Now();
        }
    }

    void PersistExportStateAndNotify(const TExportInfo::TPtr& exportInfo, NIceDb::TNiceDb& db,
            bool allowAutoDropping = true)
    {
        if (allowAutoDropping && PrepareCancelledExportDropping(Self, *exportInfo, db)) {
            ExportToResume = exportInfo->Id;
        }
        Self->PersistExportState(db, *exportInfo);
        Self->EraseEncryptionKey(db, *exportInfo);
        SendNotificationsIfFinished(exportInfo);
    }

    void CancelAndPersistExport(const TExportInfo::TPtr& exportInfo, ui32 itemIdx, TStringBuf marker, NIceDb::TNiceDb& db) {
        Cancel(*exportInfo, itemIdx, marker, db);
        PersistExportStateAndNotify(exportInfo, db);
        if (exportInfo->IsFinished()) {
            AuditLogExportEnd(*exportInfo, Self);
        }
    }

    TMaybe<TString> GetIssues(
        const TExportInfo& exportInfo,
        TTxId backupTxId,
        ui32 itemIdx,
        TStringBuf* tableDigest)
    {
        Y_ABORT_UNLESS(itemIdx < exportInfo.Items.size());
        const auto& item = exportInfo.Items[itemIdx];

        auto itemPathId = ItemPathId(Self, exportInfo, itemIdx);
        if (item.SourcePathType == NKikimrSchemeOp::EPathTypeColumnTable) {
            if (!Self->ColumnTables.contains(itemPathId)) {
                return TStringBuilder() << "Cannot find table: " << itemPathId;
            }

            TColumnTableInfo::TPtr table = Self->ColumnTables.at(itemPathId).GetPtr();
            return GetIssues(table, itemPathId, backupTxId, tableDigest);
        }

        if (!Self->Tables.contains(itemPathId)) {
            return TStringBuilder() << "Cannot find table: " << itemPathId;
        }

        TTableInfo::TPtr table = Self->Tables.at(itemPathId);
        return GetIssues(table, itemPathId, backupTxId, tableDigest);
    }

    template <typename TTable>
    TMaybe<TString> GetIssues(
        const TTable& table,
        const TPathId& itemPathId,
        TTxId backupTxId,
        TStringBuf* tableDigest)
    {
        const auto* result = table->BackupHistory.FindPtr(backupTxId);
        if (!result) {
            return TStringBuilder() << "Cannot find backup: " << backupTxId << " for table: " << itemPathId;
        }

        if (result->TotalShardCount == result->SuccessShardCount) {
            if (tableDigest) {
                *tableDigest = result->TableDigest;
            }
            return Nothing();
        }

        TStringBuilder output;
        bool first = true;

        for (const auto& [shardId, status] : result->ShardStatuses) {
            if (status.Success) {
                continue;
            }

            if (output.size() > IssuesSizeLimit) {
                output << "... <truncated>";
                break;
            }

            if (!first) {
                output << ", ";
            }
            first = false;

            output << "shard: " << shardId << ", error: " << status.Error;
        }

        return output;
    }

    void Resume(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(Self->Exports.contains(Id));
        TExportInfo::TPtr exportInfo = Self->Exports.at(Id);

        YDB_LOG_DEBUG("TExport::TTxProgress: Resume",
            {"id", Id},
        );

        NIceDb::TNiceDb db(txc.DB);

        switch (exportInfo->State) {
        case EState::CreateExportDir:
            if (exportInfo->WaitTxId != InvalidTxId) {
                return SubscribeTx(*exportInfo);
            }
            if (exportInfo->MkDirTxId && *exportInfo->MkDirTxId != InvalidTxId) {
                return MkDir(*exportInfo, *exportInfo->MkDirTxId);
            }
            AllocateTxId(*exportInfo);
            break;
        case EState::CopyTables:
            if (exportInfo->WaitTxId != InvalidTxId) {
                SubscribeTx(*exportInfo);
            } else {
                AllocateTxId(*exportInfo);
            }
            break;

        case EState::UploadExportMetadata:
            Y_ABORT_UNLESS(UploadExportMetadata(*exportInfo, ctx));
            break;

        case EState::Transferring: {
            const bool allItemsDone = AllOf(exportInfo->Items, &TExportInfo::TItem::IsDone);
            if (exportInfo->Kind == TExportInfo::EKind::S3 && allItemsDone) {
                UploadCompletion(*exportInfo, Max<ui32>(), db, ctx);
                break;
            }
            TVector<ui32> schemeItems;
            TDeque<ui32> pendingTables;
            for (ui32 itemIdx : xrange(exportInfo->Items.size())) {
                const auto& item = exportInfo->Items.at(itemIdx);

                if (item.State == EState::Done || item.State == EState::Cancelled) {
                    continue;
                }

                if (item.WaitTxId == InvalidTxId) {
                    if (IsPathTypeTransferrable(item) && item.State <= EState::Transferring) {
                        pendingTables.emplace_back(itemIdx);
                    } else {
                        schemeItems.push_back(itemIdx);
                    }
                } else {
                    SubscribeTx(*exportInfo, itemIdx);
                }
            }
            UploadSchemes(*exportInfo, schemeItems, ctx);
            exportInfo->PendingItems = std::move(pendingTables);
            for (ui32 itemIdx : exportInfo->PendingItems) {
                AllocateTxId(*exportInfo, itemIdx);
            }
            break;
        }

        case EState::Cancellation:
            if (exportInfo->WaitTxId != InvalidTxId) {
                // Cancellation during mkdir/copy must wait for that transaction.
                // Its proposal result may have been lost on restart.
                if (exportInfo->ExportPathId == InvalidPathId) {
                    // On restart the accepted mkdir is already visible, even in read-only mode.
                    RecoverExportDir(exportInfo, exportInfo->WaitTxId, db);
                    break;
                }
                SubscribeTx(*exportInfo);
                break;
            }
            exportInfo->State = EState::Cancelled;
            // Older versions could accept Backup before saving its id. Wait for
            // such a backup even without cleanup, but never cancel an unknown id.
            for (ui32 itemIdx : xrange(exportInfo->Items.size())) {
                auto& item = exportInfo->Items.at(itemIdx);

                if (item.State != EState::Transferring) {
                    continue;
                }

                if (!CancelTransferring(*exportInfo, itemIdx)) {
                    if (const auto backupTxId = GetActiveBackupTxId(*exportInfo, itemIdx)) {
                        exportInfo->State = EState::Cancellation;
                        item.PendingBackups = 1;
                        Self->TxIdToExport[backupTxId] = {exportInfo->Id, itemIdx};
                        SubscribeTx(backupTxId);
                        continue;
                    }
                    item.State = EState::Cancelled;
                    Self->PersistExportItemState(db, *exportInfo, itemIdx);
                }
            }

            if (exportInfo->State == EState::Cancelled) {
                exportInfo->EndTime = TAppData::TimeProvider->Now();
            }

            PersistExportStateAndNotify(exportInfo, db);
            break;

        case EState::AutoDroppingCancelled:
        case EState::AutoDropping:
        case EState::Dropping:
            if (!exportInfo->AllItemsAreDropped()) {
                if (exportInfo->State == EState::AutoDroppingCancelled) {
                    WaitForBackupsBeforeDrop(*exportInfo);
                }
                for (ui32 itemIdx : xrange(exportInfo->Items.size())) {
                    const auto& item = exportInfo->Items.at(itemIdx);

                    if (!IsPathTypeTransferrable(item) || item.State != EState::Dropping || item.PendingBackups) {
                        continue;
                    }

                    if (item.WaitTxId == InvalidTxId) {
                        exportInfo->PendingDropItems.push_back(itemIdx);
                        AllocateTxId(*exportInfo, itemIdx);
                    } else {
                        SubscribeTx(*exportInfo, itemIdx);
                    }
                }
            } else {
                if (exportInfo->WaitTxId == InvalidTxId) {
                    AllocateTxId(*exportInfo);
                } else {
                    SubscribeTx(*exportInfo);
                }
            }
            break;

        default:
            break;
        }
    }

    void EndExport(TExportInfo::TPtr exportInfo, EState finalState, NIceDb::TNiceDb& db) {
        const bool allowAutoDropping = !exportInfo->IsAutoDropping();
        exportInfo->State = finalState;
        exportInfo->EndTime = TAppData::TimeProvider->Now();

        PersistExportStateAndNotify(exportInfo, db, allowAutoDropping);
        if (exportInfo->IsFinished()) {
            AuditLogExportEnd(*exportInfo, Self);
        }
    }

    void OnAllocateResult(TTransactionContext& txc) {
        Y_ABORT_UNLESS(AllocateResult);

        const auto txId = TTxId(AllocateResult->Get()->TxIds.front());
        const ui64 id = AllocateResult->Cookie;

        YDB_LOG_DEBUG("TExport::TTxProgress: OnAllocateResult",
            {"txId", txId},
            {"id", id},
        );

        if (!Self->Exports.contains(id)) {
            YDB_LOG_ERROR("TExport::TTxProgress: OnAllocateResult received unknown id",
                {"id", id},
            );
            return;
        }

        TExportInfo::TPtr exportInfo = Self->Exports.at(id);
        ui32 itemIdx = Max<ui32>();

        switch (exportInfo->State) {
        case EState::CreateExportDir: {
            if (exportInfo->MkDirTxId && *exportInfo->MkDirTxId != InvalidTxId) {
                return;
            }
            MkDir(*exportInfo, txId);
            return;
        }

        case EState::CopyTables:
            exportInfo->CopyTablesTxId = txId;
            CopyTables(*exportInfo, txId);
            break;

        case EState::Transferring:
            if (exportInfo->PendingItems.empty()) {
                return;
            }
            itemIdx = PopFront(exportInfo->PendingItems);
            if (IsPathTypeTransferrable(exportInfo->Items.at(itemIdx))) {
                TString error;
                if (!TransferData(*exportInfo, itemIdx, txId, error)) {
                    NIceDb::TNiceDb db(txc.DB);
                    auto& item = exportInfo->Items.at(itemIdx);
                    item.State = EState::Cancelled;
                    item.Issue = std::move(error);
                    Self->PersistExportItemState(db, *exportInfo, itemIdx);
                    CancelAndPersistExport(exportInfo, itemIdx, "cannot prepare backup proposal", db);
                    return;
                }
            } else {
                YDB_LOG_WARN("TExport::TTxProgress: OnAllocateResult allocated a needless txId for an item transferring",
                    {"id", id},
                    {"itemIdx", itemIdx},
                    {"type", exportInfo->Items.at(itemIdx).SourcePathType},
                );
                return;
            }
            break;

        case EState::AutoDroppingCancelled:
        case EState::AutoDropping:
        case EState::Dropping:
            if (exportInfo->PendingDropItems) {
                itemIdx = PopFront(exportInfo->PendingDropItems);
                if (!DropTable(*exportInfo, itemIdx, txId)) {
                    NIceDb::TNiceDb db(txc.DB);
                    return FinishDropTable(exportInfo, itemIdx, true, db);
                }
            } else if (exportInfo->AllItemsAreDropped() && exportInfo->WaitTxId == InvalidTxId && !exportInfo->DropDirProposed) {
                exportInfo->DropDirProposed = true;
                DropDir(*exportInfo, txId);
            } else {
                return;
            }
            break;

        default:
            return;
        }

        Y_ABORT_UNLESS(!Self->TxIdToExport.contains(txId));
        Self->TxIdToExport[txId] = {exportInfo->Id, itemIdx};
    }

    void OnModifyResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(ModifyResult);
        const auto& record = ModifyResult->Get()->Record;

        YDB_LOG_DEBUG("TExport::TTxProgress: OnModifyResult",
            {"txId", record.GetTxId()},
            {"status", record.GetStatus()},
        );
        YDB_LOG_TRACE("Message",
            {"message", record.ShortDebugString()},
        );

        auto txId = TTxId(record.GetTxId());
        if (!Self->TxIdToExport.contains(txId)) {
            YDB_LOG_ERROR("TExport::TTxProgress: OnModifyResult received unknown txId",
                {"txId", txId},
            );
            return;
        }

        ui64 id;
        ui32 itemIdx;
        std::tie(id, itemIdx) = Self->TxIdToExport.at(txId);
        if (!Self->Exports.contains(id)) {
            YDB_LOG_ERROR("TExport::TTxProgress: OnModifyResult received unknown id",
                {"id", id},
            );
            return;
        }

        TExportInfo::TPtr exportInfo = Self->Exports.at(id);
        NIceDb::TNiceDb db(txc.DB);

        // Cleanup subscribes only to Backup completion. Ignore delayed proposal replies.
        if (itemIdx < exportInfo->Items.size() && exportInfo->Items[itemIdx].PendingBackups) {
            return;
        }

        if (exportInfo->State == EState::CreateExportDir
            || (exportInfo->IsCancelling() && itemIdx == Max<ui32>() && exportInfo->ExportPathId == InvalidPathId))
        {
            return RecoverExportDir(exportInfo, txId, db);
        }

        if (record.GetStatus() != NKikimrScheme::StatusAccepted) {
            Self->TxIdToExport.erase(txId);
            txId = InvalidTxId;

            const auto status = record.GetStatus();
            const bool isMultipleMods = status == NKikimrScheme::StatusMultipleModifications;
            const bool isAlreadyExists = status == NKikimrScheme::StatusAlreadyExists;

            switch (exportInfo->State) {
            case EState::Cancellation:
                if (itemIdx < exportInfo->Items.size()) {
                    // A different backup may be holding the table. Only cancel our proposal.
                    const TTxId proposedTxId(record.GetTxId());
                    if (isMultipleMods && GetActiveBackupTxId(*exportInfo, itemIdx) == proposedTxId) {
                        txId = proposedTxId;
                    }
                    break;
                }
                [[fallthrough]];
            case EState::CopyTables:
                if (isMultipleMods || isAlreadyExists) {
                    if (record.GetPathCreateTxId()) {
                        txId = TTxId(record.GetPathCreateTxId());
                    } else {
                        txId = GetActiveCopyingTxId(*exportInfo);
                    }
                    // The source may be locked by a different export. Never take
                    // over its completion notification while cancelling ours.
                    if (exportInfo->IsCancelling() && txId != TTxId(record.GetTxId())) {
                        txId = InvalidTxId;
                    }
                }
                if (txId != exportInfo->CopyTablesTxId) {
                    // A legacy copy may have been accepted before the upgrade.
                    exportInfo->CopyTablesTxId = InvalidTxId;
                }
                break;

            case EState::Transferring:
                if (isMultipleMods) {
                    txId = GetActiveBackupTxId(*exportInfo, itemIdx);
                    if (RequiresSavedBackupTxId(*exportInfo, itemIdx)
                        && txId != exportInfo->Items.at(itemIdx).WaitTxId)
                    {
                        txId = InvalidTxId;
                    }
                }
                break;

            case EState::AutoDroppingCancelled:
            case EState::AutoDropping:
            case EState::Dropping: {
                // Lookup by id returns NameConflict if the path has already been
                // removed from PathsById. A non-empty directory must still fail.
                const bool isNotExist = status == NKikimrScheme::StatusPathDoesNotExist ||
                    (status == NKikimrScheme::StatusNameConflict && (itemIdx < exportInfo->Items.size()
                        ? !FindExportCopy(Self, *exportInfo, itemIdx)
                        : !Self->PathsById.contains(exportInfo->ExportPathId)));
                if (isMultipleMods || isNotExist || status == NKikimrScheme::StatusReadOnly
                    || status == NKikimrScheme::StatusResourceExhausted)
                {
                    if (record.GetPathDropTxId()) {
                        // We may need to wait for an earlier tx
                        txId = TTxId(record.GetPathDropTxId());
                    } else if (isNotExist) {
                        // Already dropped and fully forgotten
                        txId = TTxId(record.GetTxId());
                    } else {
                        if (status == NKikimrScheme::StatusResourceExhausted) {
                            // A cascading drop can exceed the limit even on an idle SchemeShard.
                            auto& retries = itemIdx < exportInfo->Items.size()
                                ? exportInfo->Items[itemIdx].DropRetries : exportInfo->DropDirRetries;
                            if (retries >= MaxDropResourceRetries) {
                                return OnDropRejected(exportInfo, itemIdx, record.GetReason(), db);
                            }
                            ++retries;
                        }
                        // We need to wait and retry the operation
                        txId = TTxId(record.GetTxId());
                        THolder<IEventBase> ev;

                        if (itemIdx < exportInfo->Items.size()) {
                            ev.Reset(DropPropose(Self, txId, *exportInfo, itemIdx).Release());
                            if (!ev) {
                                return FinishDropTable(exportInfo, itemIdx, true, db);
                            }
                        } else {
                            ev.Reset(DropPropose(Self, txId, *exportInfo).Release());
                        }

                        ctx.TActivationContext::Schedule(TDuration::Seconds(10),
                            new IEventHandle(Self->SelfId(), Self->SelfId(), ev.Release()));
                        Self->TxIdToExport[txId] = {exportInfo->Id, itemIdx};

                        return;
                    }
                } else {
                    return OnDropRejected(exportInfo, itemIdx, record.GetReason(), db);
                }
                break;
            }

            default:
                break;
            }

            if (txId == InvalidTxId) {
                if (exportInfo->State == EState::Cancellation && itemIdx == Max<ui32>()) {
                    exportInfo->WaitTxId = InvalidTxId;
                    return EndExport(exportInfo, EState::Cancelled, db);
                }
                if (itemIdx < exportInfo->Items.size()) {
                    auto& item = exportInfo->Items.at(itemIdx);

                    item.State = EState::Cancelled;
                    item.Issue = record.GetReason();
                    Self->PersistExportItemState(db, *exportInfo, itemIdx);

                    if (!exportInfo->IsInProgress()) {
                        return;
                    }

                    Cancel(*exportInfo, itemIdx, "unhappy propose", db);
                    Self->EraseEncryptionKey(db, *exportInfo);
                } else {
                    if (!exportInfo->IsInProgress()) {
                        return;
                    }

                    if (exportInfo->State == EState::CopyTables && isMultipleMods) {
                        bool sourcePathMissing = false;
                        for (const auto& item : exportInfo->Items) {
                            if (!Self->PathsById.contains(item.SourcePathId)) {
                                exportInfo->DependencyTxIds.clear();
                                sourcePathMissing = true;
                                break;
                            }

                            auto path = Self->PathsById.at(item.SourcePathId);
                            if (path->PathState != NKikimrSchemeOp::EPathStateNoChanges) {
                                exportInfo->DependencyTxIds.insert(path->LastTxId);
                                SubscribeTx(path->LastTxId);

                                Y_DEBUG_ABORT_UNLESS(itemIdx == Max<ui32>());
                                Self->TxIdToDependentExport[path->LastTxId].insert(exportInfo->Id);
                            }
                        }

                        if (!exportInfo->DependencyTxIds.empty()) {
                            return;
                        }

                        if (!sourcePathMissing) {
                            return AllocateTxId(*exportInfo);
                        }
                    }

                    exportInfo->Issue = record.GetReason();
                    exportInfo->State = EState::Cancelled;
                    exportInfo->EndTime = TAppData::TimeProvider->Now();
                    Self->EraseEncryptionKey(db, *exportInfo);
                }

                return PersistExportStateAndNotify(exportInfo, db);
            }

            Self->TxIdToExport[txId] = {exportInfo->Id, itemIdx};
        }

        switch (exportInfo->State) {
        case EState::CopyTables:
            exportInfo->WaitTxId = txId;
            Self->PersistExportState(db, *exportInfo);
            break;

        case EState::Transferring:
            Y_ABORT_UNLESS(itemIdx < exportInfo->Items.size());
            exportInfo->Items.at(itemIdx).WaitTxId = txId;
            Self->PersistExportItemState(db, *exportInfo, itemIdx);
            break;

        case EState::AutoDroppingCancelled:
        case EState::AutoDropping:
        case EState::Dropping:
            if (!exportInfo->AllItemsAreDropped()) {
                Y_ABORT_UNLESS(itemIdx < exportInfo->Items.size());
                exportInfo->Items.at(itemIdx).WaitTxId = txId;
                Self->PersistExportItemState(db, *exportInfo, itemIdx);
            } else {
                exportInfo->WaitTxId = txId;
                Self->PersistExportState(db, *exportInfo);
            }
            break;

        case EState::Cancellation:
            if (itemIdx < exportInfo->Items.size()) {
                exportInfo->Items.at(itemIdx).WaitTxId = txId;
                Self->PersistExportItemState(db, *exportInfo, itemIdx);

                CancelTransferring(*exportInfo, itemIdx);
                return;
            }
            exportInfo->WaitTxId = txId;
            Self->PersistExportState(db, *exportInfo);
            break;

        default:
            return; // no need to wait notification
        }

        YDB_LOG_INFO("TExport::TTxProgress: Wait for completion",
            {"info", exportInfo->ToString()},
            {"itemIdx", itemIdx},
            {"txId", txId},
        );
        SubscribeTx(txId);
    }

    void OnSchemeUploadResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(SchemeUploadResult);
        const auto& result = *SchemeUploadResult.Get()->Get();

        YDB_LOG_DEBUG("TExport::TTxProgress: OnSchemeUploadResult",
            {"id", result.ExportId},
            {"itemIdx", result.ItemIdx},
            {"success", result.Success},
            {"error", result.Error},
        );

        const auto exportId = result.ExportId;
        auto exportInfo = Self->Exports.Value(exportId, nullptr);
        if (!exportInfo) {
            YDB_LOG_ERROR("TExport::TTxProgress: OnSchemeUploadResult received unknown export id",
                {"id", exportId},
            );
            return;
        }

        ui32 itemIdx = result.ItemIdx;
        if (itemIdx >= exportInfo->Items.size()) {
            YDB_LOG_ERROR("TExport::TTxProgress: OnSchemeUploadResult item index out of range",
                {"id", exportId},
                {"itemIdx", itemIdx},
                {"itemsCount", exportInfo->Items.size()},
            );
            return;
        }

        NIceDb::TNiceDb db(txc.DB);

        auto& item = exportInfo->Items[itemIdx];
        if (!item.SchemeUploader || item.SchemeUploader != SchemeUploadResult->Sender) {
            return;
        }
        Self->RunningExportSchemeUploaders.erase(std::exchange(item.SchemeUploader, {}));

        if (!result.Success) {
            item.State = EState::Cancelled;
            item.Issue = result.Error;
            Self->PersistExportItemState(db, *exportInfo, itemIdx);

            if (!exportInfo->IsInProgress()) {
                return;
            }

            Cancel(*exportInfo, itemIdx, "unsuccessful scheme upload", db);

            return PersistExportStateAndNotify(exportInfo, db);
        }

        if (exportInfo->State == EState::Transferring) {
            item.State = EState::Done;
            Self->PersistExportItemState(db, *exportInfo, itemIdx);

            MaybeFinishTransfer(exportInfo, db, ctx);
        } else if (exportInfo->State == EState::Cancellation) {
            item.State = EState::Cancelled;
            Self->PersistExportItemState(db, *exportInfo, itemIdx);

            if (AllOf(exportInfo->Items, [](const TExportInfo::TItem& item) {
                // on cancellation we wait only for transferring items
                return item.State != EState::Transferring;
            })) {
                EndExport(exportInfo, EState::Cancelled, db);
            }
        }
    }

    void OnUploadMetadataResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(UploadMetadataResult);
        const auto& result = *UploadMetadataResult.Get()->Get();

        YDB_LOG_DEBUG("TExport::TTxProgress: OnUploadMetadataResult",
            {"id", result.ExportId},
            {"success", result.Success},
            {"error", result.Error},
        );

        const auto exportId = result.ExportId;
        auto exportInfo = Self->Exports.Value(exportId, nullptr);
        if (!exportInfo) {
            YDB_LOG_ERROR("TExport::TTxProgress: OnUploadMetadataResult received unknown export id",
                {"id", exportId},
            );
            return;
        }

        if (exportInfo->State != EState::UploadExportMetadata
            || exportInfo->ExportMetadataUploader != UploadMetadataResult->Sender) {
            return;
        }
        Self->RunningExportSchemeUploaders.erase(std::exchange(exportInfo->ExportMetadataUploader, {}));

        if (!exportInfo->IsInProgress()) {
            YDB_LOG_DEBUG("TExport::TTxProgress: IsInProgress",
                {"id", result.ExportId},
                {"success", result.Success},
                {"error", result.Error},
            );
            return;
        }

        NIceDb::TNiceDb db(txc.DB);

        if (!result.Success) {
            exportInfo->State = EState::Cancelled;
            exportInfo->EndTime = TAppData::TimeProvider->Now();
            exportInfo->Issue = result.Error;

            return PersistExportStateAndNotify(exportInfo, db);
        }

        Y_ABORT_UNLESS(exportInfo->State == EState::UploadExportMetadata);
        if (AnyOf(exportInfo->Items, &IsPathTypeTable)) {
            exportInfo->State = EState::CopyTables;
            AllocateTxId(*exportInfo);
        } else {
            // None of the items is a table.
            for (ui32 i : xrange(exportInfo->Items.size())) {
                exportInfo->Items[i].State = EState::Transferring;
                Self->PersistExportItemState(db, *exportInfo, i);
            }
            UploadSchemes(*exportInfo, xrange(exportInfo->Items.size()), ctx);

            exportInfo->State = EState::Transferring;
            exportInfo->PendingItems.clear();
        }

        Self->PersistExportState(db, *exportInfo);
    }

    void OnNotifyResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(CompletedTxId);
        YDB_LOG_DEBUG("TExport::TTxProgress: OnNotifyResult",
            {"txId", CompletedTxId},
        );

        const auto txId = CompletedTxId;
        if (!Self->TxIdToExport.contains(txId) && !Self->TxIdToDependentExport.contains(txId)) {
            YDB_LOG_ERROR("TExport::TTxProgress: OnNotifyResult received unknown txId",
                {"txId", txId},
            );
            return;
        }

        if (Self->TxIdToExport.contains(txId)) {
            ui64 id;
            ui32 itemIdx;
            std::tie(id, itemIdx) = Self->TxIdToExport.at(txId);

            OnNotifyResult(txId, id, itemIdx, txc, ctx);
            Self->TxIdToExport.erase(txId);
        }

        if (Self->TxIdToDependentExport.contains(txId)) {
            for (const auto id : Self->TxIdToDependentExport.at(txId)) {
                OnNotifyResult(txId, id, Max<ui32>(), txc, ctx);
            }

            Self->TxIdToDependentExport.erase(txId);
        }
    }

    void OnNotifyResult(TTxId txId, ui64 id, ui32 itemIdx, TTransactionContext& txc, const TActorContext& ctx) {
        YDB_LOG_DEBUG("TExport::TTxProgress: OnNotifyResult",
            {"txId", txId},
            {"id", id},
            {"itemIdx", itemIdx},
        );

        if (!Self->Exports.contains(id)) {
            YDB_LOG_ERROR("TExport::TTxProgress: OnNotifyResult received unknown id",
                {"id", id},
            );
            return;
        }

        TExportInfo::TPtr exportInfo = Self->Exports.at(id);
        NIceDb::TNiceDb db(txc.DB);

        if (exportInfo->DependencyTxIds.erase(txId)) {
            if (exportInfo->State == EState::CopyTables && exportInfo->DependencyTxIds.empty()) {
                AllocateTxId(*exportInfo);
            }
            return;
        }

        switch (exportInfo->State) {
        case EState::Cancellation:
            if (itemIdx == Max<ui32>() && exportInfo->WaitTxId == txId) {
                exportInfo->WaitTxId = InvalidTxId;
                EndExport(exportInfo, EState::Cancelled, db);
            } else if (itemIdx < exportInfo->Items.size() && exportInfo->Items[itemIdx].PendingBackups) {
                auto& item = exportInfo->Items[itemIdx];
                item.PendingBackups = 0;
                item.State = EState::Cancelled;
                Self->PersistExportItemState(db, *exportInfo, itemIdx);
                if (!AnyOf(exportInfo->Items, [](const auto& other) { return other.State == EState::Transferring; })) {
                    EndExport(exportInfo, EState::Cancelled, db);
                }
            }
            return;

        case EState::CreateExportDir: {
            exportInfo->WaitTxId = InvalidTxId;

            const bool supportExportFiltering = NBackup::IsExportFilteringEnabled(*AppData());
            // Leave the same 1 MiB margin as IsCommitRedoSizeOverLimit for the remaining writes.
            const ui64 limit = (ui64(Self->MaxCommitRedoMB) - 1) << 20;
            const ui64 metadataBudget = limit - Min<ui64>(limit, txc.DB.GetCommitRedoBytes());
            if (TString issues; supportExportFiltering && !FillExportMetadata(*exportInfo, metadataBudget, issues)) {
                exportInfo->State = EState::Cancelled;
                exportInfo->EndTime = TAppData::TimeProvider->Now();
                exportInfo->Issue = issues;
                Self->EraseEncryptionKey(db, *exportInfo);
                break;
            }

            if (supportExportFiltering && UploadExportMetadata(*exportInfo, ctx)) {
                exportInfo->State = EState::UploadExportMetadata;

                // Persist modified metadata and new settings
                Self->PersistExportMetadata(db, *exportInfo);
            } else if (AnyOf(exportInfo->Items, &IsPathTypeTable)) {
                exportInfo->State = EState::CopyTables;
                AllocateTxId(*exportInfo);
            } else {
                // None of the items is a table.
                for (ui32 i : xrange(exportInfo->Items.size())) {
                    exportInfo->Items[i].State = EState::Transferring;
                    Self->PersistExportItemState(db, *exportInfo, i);
                }
                UploadSchemes(*exportInfo, xrange(exportInfo->Items.size()), ctx);

                exportInfo->State = EState::Transferring;
                exportInfo->PendingItems.clear();
            }
            break;
        }

        case EState::CopyTables: {
            exportInfo->State = EState::Transferring;
            exportInfo->WaitTxId = InvalidTxId;
            TVector<ui32> schemeItems;
            TDeque<ui32> tables;
            for (ui32 itemIdx : xrange(exportInfo->Items.size())) {
                auto& item = exportInfo->Items[itemIdx];
                item.State = EState::Transferring;
                Self->PersistExportItemState(db, *exportInfo, itemIdx);

                if (IsPathTypeTransferrable(item)) {
                    tables.emplace_back(itemIdx);
                } else {
                    schemeItems.push_back(itemIdx);
                }
            }
            UploadSchemes(*exportInfo, schemeItems, ctx);
            exportInfo->PendingItems = std::move(tables);
            for (ui32 itemIdx : exportInfo->PendingItems) {
                AllocateTxId(*exportInfo, itemIdx);
            }
            break;
        }

        case EState::Transferring: {
            Y_ABORT_UNLESS(itemIdx < exportInfo->Items.size());
            auto& item = exportInfo->Items.at(itemIdx);

            if (item.State != EState::Transferring) {
                return;
            }

            const bool needsTableChecksum = exportInfo->ShouldComputeTableChecksum(itemIdx);
            const bool needsCompletionUpload =
                exportInfo->Kind == TExportInfo::EKind::S3 || needsTableChecksum;
            TStringBuf tableDigest;
            if (IsPathTypeTransferrable(item)) {
                const auto issue = item.Issue
                    ? TMaybe<TString>(item.Issue)
                    : GetIssues(
                          *exportInfo, txId, itemIdx, needsTableChecksum ? &tableDigest : nullptr);
                if (issue) {
                    item.State = needsCompletionUpload ? EState::Cancelled : EState::Done;
                    item.WaitTxId = InvalidTxId;
                    item.Issue = *issue;
                    Self->PersistExportItemState(db, *exportInfo, itemIdx);
                    CancelAndPersistExport(exportInfo, itemIdx, "issues during backing up", db);
                    return;
                }
            }

            if (needsTableChecksum && (item.WaitTxId != txId || tableDigest.empty())) {
                item.Issue = "table checksum result unavailable";
                item.State = EState::Cancelled;
                item.WaitTxId = InvalidTxId;
                Self->PersistExportItemState(db, *exportInfo, itemIdx);
                CancelAndPersistExport(exportInfo, itemIdx, "table checksum export failed", db);
                return;
            }

            if (needsCompletionUpload) {
                // Keep the durable backup tx id until the marker is acknowledged.
                // Recovery can recheck BackupHistory and safely repeat the PUT.
                UploadCompletion(*exportInfo, itemIdx, db, ctx, tableDigest);
                return;
            }

            item.State = EState::Done;
            item.WaitTxId = InvalidTxId;
            Self->PersistExportItemState(db, *exportInfo, itemIdx);
            MaybeFinishTransfer(exportInfo, db, ctx);
            return;
        }

        case EState::AutoDroppingCancelled:
        case EState::AutoDropping:
        case EState::Dropping:
            if (itemIdx < exportInfo->Items.size()) {
                auto& item = exportInfo->Items[itemIdx];
                if (item.PendingBackups) {
                    if (--item.PendingBackups == 0) {
                        exportInfo->PendingDropItems.push_back(itemIdx);
                        AllocateTxId(*exportInfo, itemIdx);
                    }
                    return;
                }
                if (item.State == EState::Dropping && item.WaitTxId == txId) {
                    FinishDropTable(exportInfo, itemIdx, true, db);
                }
                return;
            }
            if (txId != exportInfo->WaitTxId) {
                return;
            }
            SendNotificationsIfFinished(exportInfo, true); // for tests
            if (exportInfo->IsAutoDropping()) {
                return EndExport(exportInfo, exportInfo->State == EState::AutoDroppingCancelled
                    ? EState::Cancelled : EState::Done, db);
            }
            Self->PersistRemoveExport(db, *exportInfo);
            return;

        default:
            return SendNotificationsIfFinished(exportInfo);
        }

        if (exportInfo->IsCancelled()) {
            PersistExportStateAndNotify(exportInfo, db);
        } else {
            Self->PersistExportState(db, *exportInfo);
            SendNotificationsIfFinished(exportInfo);
        }

        if (exportInfo->IsFinished()) {
            AuditLogExportEnd(*exportInfo.Get(), Self);
        }
    }

}; // TTxProgress

ITransaction* TSchemeShard::CreateTxCreateExport(TEvExport::TEvCreateExportRequest::TPtr& ev) {
    return new TExport::TTxCreate(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressExport(ui64 id) {
    return new TExport::TTxProgress(this, id);
}

ITransaction* TSchemeShard::CreateTxProgressExport(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev) {
    return new TExport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressExport(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
    return new TExport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressExport(TEvPrivate::TEvExportSchemeUploadResult::TPtr& ev) {
    return new TExport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressExport(TEvPrivate::TEvExportUploadMetadataResult::TPtr& ev) {
    return new TExport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressExport(TEvPrivate::TEvExportCompletionUploadResult::TPtr& ev) {
    return new TExport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressExport(TTxId completedTxId) {
    return new TExport::TTxProgress(this, completedTxId);
}

} // NSchemeShard
} // NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
