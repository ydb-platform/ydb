#include "service_export.h"
#include "grpc_request_proxy.h"
#include "rpc_export_base.h"
#include "rpc_calls.h"
#include "rpc_operation_request_base.h"
#include "fs_path_validation.h"

#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/feature_flags.h>
#include <ydb/core/backup/common/omit_backup.h>
#include <ydb/core/backup/common/secrets.h>
#include <ydb/core/backup/regexp/regexp.h>
#include <ydb/core/base/path.h>
#include <ydb/core/tx/schemeshard/schemeshard_export.h>
#include <ydb/core/ydb_convert/compression.h>

#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/naming_conventions/scheme_object_names.h>

#include <util/folder/path.h>
#include <util/generic/ptr.h>
#include <util/string/builder.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_PROXY

namespace NKikimr {
namespace NGRpcService {

using namespace NActors;
using namespace NSchemeShard;
using namespace NKikimrIssues;
using namespace Ydb;

using TEvExportToYtRequest = TGrpcRequestOperationCall<Ydb::Export::ExportToYtRequest,
    Ydb::Export::ExportToYtResponse>;
using TEvExportToS3Request = TGrpcRequestOperationCall<Ydb::Export::ExportToS3Request,
    Ydb::Export::ExportToS3Response>;
using TEvExportToFsRequest = TGrpcRequestOperationCall<Ydb::Export::ExportToFsRequest,
    Ydb::Export::ExportToFsResponse>;

template<typename TEvRequest>
struct TExportTraits;

template<>
struct TExportTraits<TEvExportToS3Request> {
    using TSettings = Ydb::Export::ExportToS3Settings;
    using TItem = Ydb::Export::ExportToS3Settings::Item;

    static constexpr bool HasEncryption = true;
    static constexpr bool HasCompression = true;
    static constexpr bool HasSourcePath = true;

    static auto* GetSettings(NKikimrExport::TCreateExportRequest& req) {
        return req.MutableExportToS3Settings();
    }

    static auto& GetItems(const TSettings& settings) {
        return settings.items();
    }

    static const auto& GetSourcePath(const TSettings& settings) {
        return settings.source_path();
    }

    static const auto& GetDestination(const TSettings& settings) {
        return settings.destination_prefix();
    }

    static bool HasDestination(const TSettings& settings) {
        return !settings.destination_prefix().empty();
    }

    static const auto& GetDestination(const TItem& item) {
        return item.destination_prefix();
    }

    static void SetSourcePath(TSettings* settings, const TString& path) {
        settings->set_source_path(path);
    }

    static void SetDestination(TItem* item, const TString& dest) {
        item->set_destination_prefix(dest);
    }
};

template<>
struct TExportTraits<TEvExportToFsRequest> {
    using TSettings = Ydb::Export::ExportToFsSettings;
    using TItem = Ydb::Export::ExportToFsSettings::Item;

    static constexpr bool HasEncryption = true;
    static constexpr bool HasCompression = true;
    static constexpr bool HasSourcePath = true;

    static auto* GetSettings(NKikimrExport::TCreateExportRequest& req) {
        return req.MutableExportToFsSettings();
    }

    static auto& GetItems(const TSettings& settings) {
        return settings.items();
    }

    static const auto& GetSourcePath(const TSettings& settings) {
        return settings.source_path();
    }

    static const auto& GetDestination(const TSettings& settings) {
        return settings.base_path();
    }

    static bool HasDestination(const TSettings& settings) {
        return !settings.base_path().empty();
    }

    static const auto& GetDestination(const TItem& item) {
        return item.destination_path();
    }

    static void SetSourcePath(TSettings* settings, const TString& path) {
        settings->set_source_path(path);
    }

    static void SetDestination(TItem* item, const TString& dest) {
        item->set_destination_path(dest);
    }
};

template<>
struct TExportTraits<TEvExportToYtRequest> {
    using TSettings = Ydb::Export::ExportToYtSettings;
    using TItem = Ydb::Export::ExportToYtSettings::Item;

    static constexpr bool HasEncryption = false;
    static constexpr bool HasCompression = false;
    static constexpr bool HasSourcePath = false;

    static auto* GetSettings(NKikimrExport::TCreateExportRequest& req) {
        return req.MutableExportToYtSettings();
    }

    static auto& GetItems(const TSettings& settings) {
        return settings.items();
    }

    static const auto& GetDestination(const TItem& item) {
        return item.destination_path();
    }

    static void SetDestination(TItem* item, const TString& dest) {
        item->set_destination_path(dest);
    }
};

template <typename TDerived, typename TEvRequest>
class TExportRPC: public TRpcOperationRequestActor<TDerived, TEvRequest, true>, public TExportConv {
    using TTraits = TExportTraits<TEvRequest>;
    static constexpr bool IsS3Export = std::is_same_v<TEvRequest, TEvExportToS3Request>;
    static constexpr bool IsFsExport = std::is_same_v<TEvRequest, TEvExportToFsRequest>;

    struct TExportItemInfo {
        TString Destination;
        bool Resolved = false;
        Ydb::Scheme::Entry::Type ExpectedType = Ydb::Scheme::Entry::TYPE_UNSPECIFIED;
    };

    enum class EStage {
        ResolvePaths, // Resolve explicitly specified paths. Check that they are all supported in export
        ExpandDirectories, // Expand directories and subdirectories
        ResolveExpandedPaths, // Resolve expanded paths, ignore children that is not supported in export
        AllocateTxId,
    };

    TStringBuf GetLogPrefix() const override {
        return "[CreateExport]";
    }

    static bool IsAsyncReplica(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry) {
        const auto it = entry.Attributes.find("__async_replica");
        return it != entry.Attributes.end() && it->second == "true";
    }

    static constexpr bool DoesExportTypeSupportSecrets() {
        return IsS3Export || IsFsExport;
    }

    bool IsItemSupportedInExport(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry) const {
        if (NBackup::IsOmittedFromBackup(entry.Attributes)) {
            return false;
        }

        switch (entry.Kind) {
            case NSchemeCache::TSchemeCacheNavigate::KindPath: {
                if (!DirectoryExportEnabled || !entry.Self || entry.Self->Info.GetPathType() != NKikimrSchemeOp::EPathTypeDir) {
                    return false;
                }
                // Omit directory metadata below reserved names, but retain the
                // existing traversal of user tables under nested prefixes.
                return entry.Path.size() > DatabaseDepth
                    && std::none_of(entry.Path.begin() + DatabaseDepth, entry.Path.end(), NNaming::IsInternalName);
            }
            case NSchemeCache::TSchemeCacheNavigate::KindTable:
                return !IsAsyncReplica(entry);
            case NSchemeCache::TSchemeCacheNavigate::KindSecret:
                return ShouldExportSecrets;
            case NSchemeCache::TSchemeCacheNavigate::KindTopic:
                return true;
            case NSchemeCache::TSchemeCacheNavigate::KindKesus:
                return AppData()->Icb->BackupControls.S3Controls.EnableKesusExport.AtomicLoad()->Get();
            case NSchemeCache::TSchemeCacheNavigate::KindReplication:
                return AppData()->Icb->BackupControls.S3Controls.EnableAsyncReplicationExport.AtomicLoad()->Get();
            case NSchemeCache::TSchemeCacheNavigate::KindTransfer:
                return AppData()->Icb->BackupControls.S3Controls.EnableTransferExport.AtomicLoad()->Get();
            case NSchemeCache::TSchemeCacheNavigate::KindExternalDataSource:
                return AppData()->Icb->BackupControls.S3Controls.EnableExternalDataSourceExport.AtomicLoad()->Get();
            case NSchemeCache::TSchemeCacheNavigate::KindExternalTable:
                return AppData()->Icb->BackupControls.S3Controls.EnableExternalTableExport.AtomicLoad()->Get();
            case NSchemeCache::TSchemeCacheNavigate::KindSysView:
                return AppData()->Icb->BackupControls.S3Controls.EnableSysViewPermissionsExport.AtomicLoad()->Get();
            case NSchemeCache::TSchemeCacheNavigate::KindColumnTable:
                return AppData()->FeatureFlags.GetEnableColumnTablesBackup();
            case NSchemeCache::TSchemeCacheNavigate::KindView:
                return AppData()->FeatureFlags.GetEnableViewExport();
            default:
                return false;
        }
    }

    static bool IsLikeDirectory(NSchemeCache::TSchemeCacheNavigate::EKind kind) {
        return kind == NSchemeCache::TSchemeCacheNavigate::KindPath
            || kind == NSchemeCache::TSchemeCacheNavigate::KindSubdomain
            || kind == NSchemeCache::TSchemeCacheNavigate::KindExtSubdomain;
    }

    static bool IsDatabaseRoot(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry) {
        return entry.DomainInfo && entry.DomainDescription;
    }

    IEventBase* MakeRequest() override {
        const auto& request = *this->GetProtoRequest();

        auto ev = MakeHolder<TEvExport::TEvCreateExportRequest>();
        ev->Record.SetTxId(this->TxId);
        ev->Record.SetDatabaseName(this->GetDatabaseName());
        if (this->UserToken) {
            ev->Record.SetUserSID(this->UserToken->GetUserSID());
            ev->Record.SetSanitizedToken(this->UserToken->GetSanitizedToken());
        }
        ev->Record.SetPeerName(this->Request->GetPeerName());

        auto& createExport = *ev->Record.MutableRequest();
        *createExport.MutableOperationParams() = request.operation_params();

        auto* exportSettings = TTraits::GetSettings(createExport);
        *exportSettings = request.settings();

        if constexpr (TTraits::HasSourcePath) {
            TTraits::SetSourcePath(exportSettings, CommonSourcePath);
            exportSettings->set_explicit_items(ExplicitItems);
        }

        if constexpr (IsFsExport) {
            exportSettings->set_base_path(StripTrailingSlashes(exportSettings->base_path()));
        }

        exportSettings->clear_items();
        for (const auto& [sourcePath, info] : ExportItems) {
            auto* item = exportSettings->add_items();
            item->set_source_path(sourcePath);
            TTraits::SetDestination(item, info.Destination);
            if constexpr (IsS3Export || IsFsExport) {
                item->set_expected_type(info.ExpectedType);
            }
        }

        return ev.Release();
    }

    bool ExtractSpecifiedPaths(TVector<TString>& paths) {
        const auto& settings = this->GetProtoRequest()->settings();

        paths.reserve(settings.items_size() + 3);
        paths.emplace_back(this->GetDatabaseName()); // first entry is database
        paths.emplace_back(CommonSourcePath); // second entry is common source path
        TStringBuf sourceBase;
        if constexpr (TTraits::HasSourcePath) {
            sourceBase = TTraits::GetSourcePath(settings);
        }
        for (const auto& item : TTraits::GetItems(settings)) {
            TString fullPath = CanonizePath(this->Request->NormalizePath(item.source_path(), sourceBase));
            if (!AppData()->FeatureFlags.GetEnableRelativePaths()
                && !HasCommonSourcePathPrefix(fullPath) && fullPath != CommonSourcePath) {
                fullPath = CommonSourcePath + fullPath;
            }
            if ((ExplicitItems || fullPath != CommonSourcePath) && IsExcludedFromExport(fullPath)) {
                continue;
            }
            TExportItemInfo info{.Destination = TTraits::GetDestination(item)};
            if constexpr (IsS3Export || IsFsExport) {
                if (ExplicitItems) {
                    info.ExpectedType = item.expected_type();
                }
            }
            auto [it, inserted] = ExportItems.try_emplace(fullPath, info);
            if (!inserted) {
                if constexpr (IsS3Export || IsFsExport) {
                    const auto& existing = it->second;
                    if ((ExplicitItems || AppData()->FeatureFlags.GetEnableRelativePaths())
                        && existing.Destination == info.Destination && existing.ExpectedType == info.ExpectedType) {
                        continue;
                    }
                }
                this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR,
                    TStringBuilder() << "Duplicate export item source path: \"" << item.source_path() << "\"");
                return false;
            }
            paths.emplace_back(std::move(fullPath));
        }

        if constexpr (TTraits::HasSourcePath) {
            if (!ExplicitItems && settings.items_size() == 0) { // expand all source path by default
                paths.emplace_back(CommonSourcePath);
                ExportItems.insert({CommonSourcePath, TExportItemInfo{}});
            }
        }

        if (ExportItems.empty()) { // Excluded all items by regexp
            this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Nothing to export");
            return false;
        }

        return true;
    }

    void ResolvePaths(const TVector<TString>& paths, NSchemeCache::TSchemeCacheNavigate::EOp op = NSchemeCache::TSchemeCacheNavigate::OpPath) {
        Y_ABORT_UNLESS(!paths.empty());

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = this->GetDatabaseName();

        for (const auto& path : paths) {
            auto& entry = request->ResultSet.emplace_back();
            entry.Operation = op;
            entry.Path = NKikimr::SplitPath(path);
            if (entry.Path.empty()) {
                return this->Reply(StatusIds::SCHEME_ERROR, TIssuesIds::GENERIC_RESOLVE_ERROR, "Cannot resolve empty path");
            }
        }

        this->Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        this->Become(&TDerived::StateResolvePaths);
    }

    void NextStage() {
        if (Stage == EStage::ResolvePaths) {
            Stage = EStage::ExpandDirectories;
        }

        if (Stage == EStage::ExpandDirectories && DirectoryItems.empty()) {
            Stage = EStage::ResolveExpandedPaths;
        }

        if (Stage == EStage::ExpandDirectories) {
            TVector<TString> paths;
            for (const auto& [path, _] : DirectoryItems) {
                paths.emplace_back(path);
            }
            ResolvePaths(paths, NSchemeCache::TSchemeCacheNavigate::OpList);
            return;
        }
        if (Stage == EStage::ResolveExpandedPaths) {
            TVector<TString> paths;
            for (const auto& [path, info] : ExportItems) {
                if (!info.Resolved) {
                    paths.emplace_back(path);
                }
            }
            if (paths.empty()) {
                Stage = EStage::AllocateTxId;
            } else {
                ResolvePaths(paths, NSchemeCache::TSchemeCacheNavigate::OpPath);
                return;
            }
        }
        if (Stage == EStage::AllocateTxId) {
            if (ExportItems.empty()) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Nothing to export");
            }

            this->AllocateTxId();
            this->Become(&TDerived::StateWait);
            return;
        }
    }

    bool CheckSecretAccess(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry, const TString& path) {
        if (!ExportItems.contains(path) || !IsItemSupportedInExport(entry)) {
            return true;
        }

        if (!entry.SecurityObject
            || (!UserHasDbManagementAccess && !this->UserToken->IsExist(entry.SecurityObject->GetOwnerSID()))
        ) {
            this->Reply(StatusIds::UNAUTHORIZED, TIssuesIds::ACCESS_DENIED,
                TStringBuilder() << "Exporting secret " << path
                    << " requires ownership or both ydb.database.create and ydb.database.drop on the database root");
            return false;
        }

        return true;
    }

    bool CheckNonSecretAccess(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry, const TString& path, size_t index) {
        ui32 access = NACLib::SelectRow;
        if (Stage == EStage::ResolvePaths) {
            if (index == 0) { // database
                access = NACLib::GenericRead | NACLib::GenericWrite;
            } else if (index == 1) { // common source path, used only as a prefix
                return true;
            } else if (!IsLikeDirectory(entry.Kind) && !ExportItems.contains(path)) {
                // Objects omitted during resolution are not exported. Directories still need access checks.
                return true;
            }
        }

        return this->CheckAccess(path, entry.SecurityObject, access);
    }

    bool CheckExportAccess(const NSchemeCache::TSchemeCacheNavigate& request) {
        // The gRPC request check enforces the cluster's token requirement.
        if (!this->UserToken) {
            return true;
        }

        for (size_t i = 0; i < request.ResultSet.size(); ++i) {
            const auto& entry = request.ResultSet[i];
            const TString path = CanonizePath(entry.Path);
            const bool allowed = entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindSecret
                ? CheckSecretAccess(entry, path)
                : CheckNonSecretAccess(entry, path, i);
            if (!allowed) {
                return false;
            }
        }

        return true;
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& request = ev->Get()->Request;

        YDB_LOG_DEBUG("Handle TEvTxProxySchemeCache::TEvNavigateKeySetResult",
            {"logPrefix", GetLogPrefix()},
            {"selfId", this->SelfId()},
            {"txId", this->TxId},
            {"request", (request ? request->ToString(*AppData()->TypeRegistry) : "nullptr")});

        if (request->ResultSet.empty()) {
            return this->Reply(StatusIds::SCHEME_ERROR, TIssuesIds::GENERIC_RESOLVE_ERROR);
        }

        if (request->ErrorCount > 0) {
            for (const NSchemeCache::TSchemeCacheNavigate::TEntry& entry : request->ResultSet) {
                if (entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
                    continue;
                }

                StatusIds::StatusCode status;
                TIssuesIds::EIssueCode code;

                switch (entry.Status) {
                case NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied:
                    status = StatusIds::UNAUTHORIZED;
                    code = TIssuesIds::ACCESS_DENIED;
                    break;
                case NSchemeCache::TSchemeCacheNavigate::EStatus::RootUnknown:
                case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
                    status = StatusIds::SCHEME_ERROR;
                    code = TIssuesIds::PATH_NOT_EXIST;
                    break;
                case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
                case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError:
                    status = StatusIds::UNAVAILABLE;
                    code = TIssuesIds::RESOLVE_LOOKUP_ERROR;
                    break;
                default:
                    status = StatusIds::SCHEME_ERROR;
                    code = TIssuesIds::GENERIC_RESOLVE_ERROR;
                    break;
                }

                return this->Reply(status, code, TStringBuilder() << "Cannot resolve path"
                    << ": path# " << CanonizePath(entry.Path)
                    << ", status# " << entry.Status);
            }
        }

        if (Stage == EStage::ResolvePaths) {
            const auto& root = request->ResultSet.front();
            UserHasDbManagementAccess = this->UserToken && IsDatabaseRoot(root) && root.SecurityObject
                && root.SecurityObject->CheckAccess(NACLib::GenericManage, *this->UserToken);
            // All explicitly specified items must be supported in export
            for (size_t i = 2; i < request->ResultSet.size(); ++i) {
                const NSchemeCache::TSchemeCacheNavigate::TEntry& entry = request->ResultSet[i];
                TString path = CanonizePath(entry.Path);
                const auto it = ExportItems.find(path);
                if (it == ExportItems.end()) {
                    return this->Reply(StatusIds::INTERNAL_ERROR, TIssuesIds::UNEXPECTED, TStringBuilder() << "Item \""
                        << path << "\" not found in export items list");
                }
                it->second.Resolved = true;
                const NSchemeCache::TSchemeCacheNavigate::EKind kind = entry.Kind;
                const bool table = kind == NSchemeCache::TSchemeCacheNavigate::KindTable
                    || kind == NSchemeCache::TSchemeCacheNavigate::KindColumnTable;
                if (NBackup::IsOmittedFromBackup(entry.Attributes) || (ExplicitItems && table && IsAsyncReplica(entry))) {
                    // A client-side listing may include objects excluded by their attributes.
                    YDB_LOG_INFO("Skip item omitted from export",
                        {"logPrefix", GetLogPrefix()},
                        {"selfId", this->SelfId()},
                        {"txId", this->TxId},
                        {"path", path});
                    ExportItems.erase(it);
                    continue;
                }
                if (!ExplicitItems && IsLikeDirectory(kind)) {
                    DirectoryItems[path] = it->second;
                } else if (!ExplicitItems && path == CommonSourcePath && IsExcludedFromExport(path)) {
                    ExportItems.erase(it);
                    continue;
                }
                if constexpr (DoesExportTypeSupportSecrets()) {
                    if (kind == NSchemeCache::TSchemeCacheNavigate::KindSecret && this->GetProtoRequest()->settings().exclude_secrets()) {
                        ExportItems.erase(it);
                        continue;
                    }
                }
                if (!IsItemSupportedInExport(entry)) {
                    // A client listing can contain a directory below a reserved
                    // component. Classify it after rewriting path aliases and
                    // keep any explicitly selected tables below it.
                    const bool listedDirectory = ExplicitItems && it->second.ExpectedType == Ydb::Scheme::Entry::DIRECTORY
                        && kind == NSchemeCache::TSchemeCacheNavigate::KindPath && entry.Self
                        && entry.Self->Info.GetPathType() == NKikimrSchemeOp::EPathTypeDir;
                    if ((!ExplicitItems && IsLikeDirectory(kind)) || listedDirectory) {
                        ExportItems.erase(it);
                    } else {
                        return this->Reply(StatusIds::UNSUPPORTED, TIssuesIds::DEFAULT_ERROR, TStringBuilder() << "Item \""
                            << path << "\" is not supported in export");
                    }
                }
            }
        } else if (Stage == EStage::ExpandDirectories) {
            const TString canonizedDatabasePath = CanonizePath(this->GetDatabaseName());
            for (size_t i = 0; i < request->ResultSet.size(); ++i) {
                const NSchemeCache::TSchemeCacheNavigate::TEntry& entry = request->ResultSet[i];
                TString path = CanonizePath(request->ResultSet[i].Path);
                const auto it = DirectoryItems.find(path);
                if (it == DirectoryItems.end()) {
                    return this->Reply(StatusIds::INTERNAL_ERROR, TIssuesIds::UNEXPECTED, TStringBuilder() << "Item \""
                        << path << "\" not found in directories list");
                }
                if (!entry.ListNodeEntry) {
                    return this->Reply(StatusIds::INTERNAL_ERROR, TIssuesIds::UNEXPECTED, TStringBuilder() << "Directory \""
                        << path << "\" does not have list entry");
                }
                const bool isRoot = path == canonizedDatabasePath;
                auto directory = std::move(it->second);
                DirectoryItems.erase(it);
                if (NBackup::IsOmittedFromBackup(entry.Attributes)) {
                    ExportItems.erase(path);
                    continue;
                }
                if (IsItemSupportedInExport(entry) && !IsExcludedFromExport(path)) {
                    directory.Resolved = true;
                    ExportItems.try_emplace(path, directory);
                } else {
                    ExportItems.erase(path);
                }
                for (const NSchemeCache::TSchemeCacheNavigate::TListNodeEntry::TChild& child : entry.ListNodeEntry->Children) {
                    const NSchemeCache::TSchemeCacheNavigate::EKind kind = child.Kind;
                    if (isRoot && kind == NSchemeCache::TSchemeCacheNavigate::KindPath) {
                        // Skip children that we don't want to export
                        if (NNaming::IsInternalName(child.Name)) {
                            continue;
                        }
                    }
                    const TString childPath = CanonizePath(TStringBuilder() << path << "/" << child.Name);
                    TString destination;
                    if (directory.Destination) {
                        destination = TStringBuilder() << directory.Destination << "/" << child.Name;
                    }
                    TExportItemInfo childInfo{.Destination = std::move(destination)};
                    if (IsLikeDirectory(kind)) {
                        DirectoryItems.try_emplace(childPath, std::move(childInfo));
                    } else if (!IsExcludedFromExport(childPath)) {
                        ExportItems.try_emplace(childPath, std::move(childInfo));
                    }
                }
            }
        }

        if (!CheckExportAccess(*request)) {
            return;
        }

        for (const auto& entry : request->ResultSet) {
            TString path = CanonizePath(entry.Path);
            const auto it = ExportItems.find(path);
            if (it != ExportItems.end()) {
                if (!IsItemSupportedInExport(entry)) {
                    ExportItems.erase(it);
                    continue;
                }
                it->second.Resolved = true;
            }

            if (!entry.DomainInfo) {
                YDB_LOG_ERROR("Got empty domain info",
                    {"logPrefix", GetLogPrefix()},
                    {"selfId", this->SelfId()},
                    {"txId", this->TxId});
                return this->Reply(StatusIds::INTERNAL_ERROR, TIssuesIds::GENERIC_RESOLVE_ERROR);
            }

            if (!DomainInfo) {
                DomainInfo = entry.DomainInfo;
                continue;
            }

            if (DomainInfo->DomainKey != entry.DomainInfo->DomainKey) {
                return this->Reply(StatusIds::SCHEME_ERROR, TIssuesIds::DOMAIN_LOCALITY_ERROR,
                    TStringBuilder() << "Failed locality check"
                        << ": expected# " << DomainInfo->DomainKey
                        << ", actual# " << entry.DomainInfo->DomainKey);
            }
        }

        NextStage();
    }

    void Handle(TEvExport::TEvCreateExportResponse::TPtr& ev) {
        const auto& record = ev->Get()->Record.GetResponse();

        YDB_LOG_DEBUG("Handle TEvExport::TEvCreateExportResponse",
            {"logPrefix", GetLogPrefix()},
            {"selfId", this->SelfId()},
            {"txId", this->TxId},
            {"record", record.ShortDebugString()});

        this->Reply(TExportConv::ToOperation(record.GetEntry()));
    }

    void InitCommonSourcePath() {
        const auto& settings = this->GetProtoRequest()->settings();
        if constexpr (TTraits::HasSourcePath) {
            CommonSourcePath = CanonizePath(
                this->Request->NormalizePath(settings.source_path(), {}));
        }
        if (CommonSourcePath.empty()) {
            CommonSourcePath = CanonizePath(this->GetDatabaseName());
        }
    }

    bool ValidateEncryptionParameters() {
        const auto& settings = this->GetProtoRequest()->settings();
        try {
            NBackup::TEncryptionIV iv = NBackup::TEncryptionIV::Generate();
            NBackup::TEncryptionKey key(settings.encryption_settings().symmetric_key().key());
            NBackup::TEncryptedFileSerializer::EncryptFullFile(settings.encryption_settings().encryption_algorithm(), key, iv, {});
            return true;
        } catch (const std::exception& ex) {
            this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, TStringBuilder() << "Invalid encryption settings: " << ex.what());
            return false;
        }
    }

    bool HasCommonSourcePathPrefix(const TStringBuf path) const {
        return path.StartsWith(CommonSourcePath)
            && path.size() > CommonSourcePath.size()
            && path[CommonSourcePath.size()] == '/';
    }

    bool IsExcludedFromExport(const TString& exportPath) const {
        const char* path = exportPath.c_str();
        if (exportPath == CommonSourcePath) {
            path += CommonSourcePath.size(); // The source root has an empty relative path.
        } else if (HasCommonSourcePathPrefix(exportPath)) {
            path += CommonSourcePath.size() + 1; // prefix + /
        }
        for (const auto& regexp : ExcludeRegexps) {
            if (regexp.Match(path)) {
                return true;
            }
        }
        return false;
    }

public:
    explicit TExportRPC(IRequestOpCtx* request, bool explicitItems = false)
        : TRpcOperationRequestActor<TDerived, TEvRequest, true>(request)
        , ExplicitItems(explicitItems)
    {
    }

    void Bootstrap() {
        const auto& request = *this->GetProtoRequest();
        if (request.operation_params().has_forget_after() && request.operation_params().operation_mode() != Ydb::Operations::OperationParams::SYNC) {
            return this->Reply(StatusIds::UNSUPPORTED, TIssuesIds::DEFAULT_ERROR, "forget_after is not supported for this type of operation");
        }

        const auto& settings = request.settings();
        if constexpr (DoesExportTypeSupportSecrets()) {
            // Use the same decision for access checks and item selection throughout the request.
            ShouldExportSecrets = NBackup::ShouldExportSecrets(settings, *AppData());
        }
        InitCommonSourcePath();
        DirectoryExportEnabled = (IsS3Export || IsFsExport) && AppData()->FeatureFlags.GetEnableDirectoryExport();
        DatabaseDepth = NKikimr::SplitPath(this->GetDatabaseName()).size();
        if (ExplicitItems && !DirectoryExportEnabled) {
            return this->Reply(StatusIds::UNSUPPORTED, TIssuesIds::DEFAULT_ERROR, "Explicit item export is disabled");
        }
        if (ExplicitItems && settings.items().empty()) {
            return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Nothing to export");
        }

        if constexpr (TTraits::HasEncryption) {
            if (settings.has_encryption_settings()) { // Validate that it is possible to encrypt with these settings
                if (!NBackup::IsEncryptedExportEnabled(*AppData())) {
                    return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Export encryption is not supported in current configuration");
                }
                if (!TTraits::HasDestination(settings)) {
                    return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, TStringBuilder() << "No destination prefix specified for encrypted export");
                }

                if (!ValidateEncryptionParameters()) {
                    return;
                }
            }
        }

        try {
            ExcludeRegexps = NBackup::CombineRegexps(settings.exclude_regexps());
        } catch (const std::exception& ex) {
            return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, TStringBuilder() << "Invalid regexp: " << ex.what());
        }

        if constexpr (IsFsExport) {
            if (!TFsPath(settings.base_path()).IsAbsolute()) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR,
                    "base_path must be an absolute path");
            }

            TString error;
            if (!ValidateFsPath(settings.base_path(), "base_path", error)) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, error);
            }

            for (const auto& item : TTraits::GetItems(settings)) {
                if (!TTraits::GetDestination(item).empty()) {
                    const auto pathDesc = TStringBuilder() << "destination_path for item \"" << item.source_path() << "\"";
                    if (!ValidateFsPath(TTraits::GetDestination(item), pathDesc, error)) {
                        return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, error);
                    }
                }
            }
        }

        if constexpr (!TTraits::HasSourcePath) {
            if (settings.items().empty()) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Items are not set");
            }
        } else {
            const bool commonDestSpecified = TTraits::HasDestination(settings);
            if (!NBackup::IsExportFilteringEnabled(*AppData())) {
                // Check that no new fields are specified
                if constexpr (IsS3Export) {
                    if (commonDestSpecified) {
                        return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Destination prefix is not supported in current configuration");
                    }
                }
                if (!settings.source_path().empty()) {
                    return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "Source path is not supported in current configuration");
                }
                if constexpr (IsFsExport) {
                    if (settings.items().empty()) {
                        return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR,
                            "Exporting without explicitly specified items is not supported in current configuration");
                    }
                    for (const auto& item : settings.items()) {
                        if (TTraits::GetDestination(item).empty()) {
                            return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR,
                                TStringBuilder() << "destination_path must be specified for item \"" << item.source_path() << "\" in current configuration");
                        }
                    }
                }
            }
            if (settings.items().empty() && !commonDestSpecified) {
                return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, "No destination prefix nor items specified. Don't know where to export");
            }
            for (const auto& item : settings.items()) {
                if (TTraits::GetDestination(item).empty() && !commonDestSpecified) {
                    return this->Reply(StatusIds::BAD_REQUEST, TIssuesIds::DEFAULT_ERROR, TStringBuilder() << "No destination prefix or common destination prefix specified for item \"" << item.source_path() << "\"");
                }
            }
        }

        if constexpr (TTraits::HasCompression) {
            if (settings.compression()) {
                StatusIds::StatusCode status;
                TString error;
                if (!CheckCompression(settings.compression(), status, error)) {
                    return this->Reply(status, TIssuesIds::DEFAULT_ERROR, error);
                }
            }
        }

        TVector<TString> specifiedPaths;
        if (!ExtractSpecifiedPaths(specifiedPaths)) {
            return;
        }
        ResolvePaths(specifiedPaths);
    }

    STATEFN(StateResolvePaths) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
        }
    }

    STATEFN(StateWait) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExport::TEvCreateExportResponse, Handle);
        default:
            return this->StateBase(ev);
        }
    }

private:
    EStage Stage = EStage::ResolvePaths;
    NSchemeCache::TDomainInfo::TPtr DomainInfo;
    TString CommonSourcePath; // Canonized source path
    THashMap<TString, TExportItemInfo> ExportItems;
    THashMap<TString, TExportItemInfo> DirectoryItems;
    std::vector<TRegExMatch> ExcludeRegexps;
    const bool ExplicitItems;
    bool DirectoryExportEnabled = false;
    size_t DatabaseDepth = 0;
    bool ShouldExportSecrets = false;
    bool UserHasDbManagementAccess = false;
}; // TExportRPC

class TExportToYtRPC: public TExportRPC<TExportToYtRPC, TEvExportToYtRequest> {
public:
    using TExportRPC::TExportRPC;
};

class TExportToS3RPC: public TExportRPC<TExportToS3RPC, TEvExportToS3Request> {
public:
    using TExportRPC::TExportRPC;
};

class TExportToFsRPC: public TExportRPC<TExportToFsRPC, TEvExportToFsRequest> {
public:
    using TExportRPC::TExportRPC;
};

template <>
IActor* TEvExportToS3Request::CreateRpcActor(IRequestOpCtx* request) {
    return new TExportToS3RPC(request);
}

template <>
IActor* TEvExportToFsRequest::CreateRpcActor(IRequestOpCtx* request) {
    return new TExportToFsRPC(request);
}

void DoExportToYtRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TExportToYtRPC(p.release()));
}

void DoExportToS3Request(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TExportToS3RPC(p.release()));
}

void DoExportItemsToS3Request(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TExportToS3RPC(p.release(), true));
}

void DoExportToFsRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TExportToFsRPC(p.release()));
}

void DoExportItemsToFsRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TExportToFsRPC(p.release(), true));
}

} // namespace NGRpcService
} // namespace NKikimr
