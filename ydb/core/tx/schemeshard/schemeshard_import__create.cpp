#include "schemeshard_audit_log.h"
#include "schemeshard_impl.h"
#include "schemeshard_import.h"
#include "schemeshard_import_flow_proposals.h"
#include "schemeshard_import_getters.h"
#include "schemeshard_import_kesus_restorer.h"
#include "schemeshard_import_helpers.h"
#include "schemeshard_import_scheme_query_executor.h"
#include "schemeshard_xxport__helpers.h"
#include "schemeshard_xxport__tx_base.h"

#include <ydb/core/tx/schemeshard/sql_backup/sql_backup.h>

#include <ydb/core/base/auth.h>
#include <ydb/core/base/table_index.h>
#include <ydb/public/api/protos/ydb_import.pb.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>
#include <ydb/public/lib/ydb_cli/dump/util/compatibility/compatibility.h>

#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/schemeshard/schemeshard_path_describer.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <ydb/core/backup/common/feature_flags.h>

#include <yql/essentials/public/issue/yql_issue.h>

#include <algorithm>

#include <util/generic/algorithm.h>
#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/xrange.h>
#include <util/string/builder.h>

#include <memory>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::IMPORT

namespace NKikimr {
namespace NSchemeShard {

using namespace NTabletFlatExecutor;

void TSchemeShard::EraseEncryptionKey(NIceDb::TNiceDb& db, TImportInfo& importInfo) {
    if (importInfo.EraseEncryptionKey()) {
        PersistImportSettings(db, importInfo);
    }
}

namespace {

using TItem = TImportInfo::TItem;

bool CanReuseDirectory(const TPath& path, const TImportInfo& info) {
    if (!path.IsResolved() || path.IsDeleted() || path.IsUnderDeleting() || !path.IsCommonSensePath()) {
        return false;
    }
    // A selected directory can map to the database itself, including when
    // the CLI expands a physical prefix. Reuse never changes the database ACL.
    if (path->PathId == info.DomainPathId) {
        return true;
    }
    if (!path->IsDirectory() || path->IsDomainRoot() || path.GetPathIdForDomain() != info.DomainPathId) {
        return false;
    }
    std::pair<TString, TString> dst;
    TString error;
    return TrySplitImportDirectoryPath(path.PathString(), path.GetDomainPathString(), dst, error);
}
using EState = TImportInfo::EState;

template <typename T>
concept HasIndexPopulationMode = requires(const T& t) {
    { t.index_population_mode() } -> std::same_as<Ydb::Import::ImportFromS3Settings::IndexPopulationMode>;
};

bool PrepareNextBuildableIndex(TSchemeShard* ss, TItem& item) {
    if (!item.Table || !item.DstPathId) {
        return false;
    }

    const TPath tablePath = TPath::Init(item.DstPathId, ss);
    if (!tablePath.IsResolved()) {
        return false;
    }

    while (item.NextIndexIdx < item.Table->indexes_size()) {
        const auto& index = item.Table->indexes(item.NextIndexIdx);
        if (NTableIndex::IsLocalTableIndex(index.type_case())) {
            ++item.NextIndexIdx;
            continue;
        }

        const auto indexPath = tablePath.Child(index.name());
        if (indexPath.IsResolved() && !indexPath.IsDeleted()) {
            // Already materialized or built.
            ++item.NextIndexIdx;
            continue;
        }

        return true;
    }

    return false;
}

THashMap<EState, int> CountItemsByState(const TVector<TItem>& items) {
    THashMap<EState, int> counter;
    for (const auto& item : items) {
        counter[item.State]++;
    }
    return counter;
}

bool AllDone(const THashMap<EState, int>& stateCounts) {
    return AllOf(stateCounts, [](const auto& stateCount) { return stateCount.first == EState::Done; });
}

bool AllDoneOrWaiting(const THashMap<EState, int>& stateCounts) {
    return AllOf(stateCounts, [](const auto& stateCount) {
        return stateCount.first == EState::Done
            || stateCount.first == EState::Waiting;
    });
}

// the item is to be created by query, i.e. it is not a table
bool IsCreatedByQuery(const TItem& item) {
    return !item.CreationQuery.empty();
}

bool IsColumnTable(const TItem& item) {
    return item.Table && item.Table->store_type() == Ydb::Table::STORE_TYPE_COLUMN;
}

bool RewriteCreateQuery(
    TString& query,
    const TString& dbRestoreRoot,
    const TString& dbPath,
    NYql::TIssues& issues)
{
    if (const auto* provider = AppData()->SqlBackupProvider) {
        return provider->RewriteCreateQuery(query, dbRestoreRoot, dbPath, issues);
    }
    issues.AddIssue("SQL object import/export is not supported by this SchemeShard build");
    return false;
}

TString GetDatabase(TSchemeShard& ss) {
    return CanonizePath(ss.RootPathElements);
}

bool ShouldDelayObjectCreationOnError(
    NKikimrSchemeOp::EOperationType operationType,
    NKikimrScheme::EStatus status)
{
    switch (operationType) {
        case NKikimrSchemeOp::EOperationType::ESchemeOpCreateTransfer:
            return status == NKikimrScheme::StatusNotAvailable;
        case NKikimrSchemeOp::EOperationType::ESchemeOpCreateExternalTable:
        case NKikimrSchemeOp::EOperationType::ESchemeOpCreateColumnTable:
            return IsIn({
                NKikimrScheme::StatusPathDoesNotExist,
                NKikimrScheme::StatusSchemeError,
            }, status);
        default:
            return false;
    }
}

}

bool ValidateImportDstPath(const TString& dstPath, TSchemeShard* ss, TString& explain, bool allowDirectory) {
    const TPath path = TPath::Resolve(dstPath, ss);
    TPath::TChecker checks = path.Check();
    checks
        .IsAtLocalSchemeShard()
        .HasResolvedPrefix()
        .FailOnRestrictedCreateInTempZone();

    const bool existingDirectory = allowDirectory && AppData()->FeatureFlags.GetEnableDirectoryImport()
        && path.IsResolved() && !path.IsDeleted()
        && ((path->IsDirectory() && !path->IsSystemDirectory()) || path->IsDomainRoot());
    if (existingDirectory) {
        checks.NotUnderDeleting().IsCommonSensePath();
    } else if (path.IsResolved()) {
        if (!path.IsDeleted() && path.IsWaitingImportReplica()) {
            checks
                .NotUnderDeleting()
                .NotUnderOperation();
        } else if (path->IsSysView()) {
            checks
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting();
        } else {
            checks
                .IsResolved()
                .IsDeleted();
        }
    } else {
        checks
            .NotEmpty()
            .NotResolved();
    }

    if (checks && !existingDirectory) {
        checks
            //NOTE: using TSystemUsers::Metadata() here allows restoration of paths with system-reserved names/prefixes.
            // Reason is, that these names aren't being created anew but were legitimate elsewhere or
            // at some other point in time, blocking them now would create unnecessary problems.
            .IsValidLeafName(&NACLib::TSystemUsers::Metadata())
            .DepthLimit()
            .PathsLimit();

        if (path.Parent().IsResolved()) {
            checks.DirChildrenLimit();
        }
    }

    if (!checks) {
        explain = checks.GetError();
        return false;
    }
    return true;
}

struct TSchemeShard::TImport::TTxCreate: public TSchemeShard::TXxport::TTxBase {
    TEvImport::TEvCreateImportRequest::TPtr Request;
    bool Progress;

    explicit TTxCreate(TSelf* self, TEvImport::TEvCreateImportRequest::TPtr& ev)
        : TXxport::TTxBase(self)
        , Request(ev)
        , Progress(false)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_CREATE_IMPORT;
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext&) override {
        const auto& request = Request->Get()->Record;

        YDB_LOG_DEBUG("TImport::TTxCreate: DoExecute");
        YDB_LOG_TRACE("Message",
            {"message", request.ShortDebugString()},
        );

        auto response = MakeHolder<TEvImport::TEvCreateImportResponse>(request.GetTxId());

        const ui64 id = request.GetTxId();
        if (Self->Imports.contains(id)) {
            return Reply(
                std::move(response),
                Ydb::StatusIds::ALREADY_EXISTS,
                TStringBuilder() << "Import with id '" << id << "' already exists"
            );
        }

        const TString& uid = GetUid(request.GetRequest().GetOperationParams());
        if (uid) {
            if (auto it = Self->ImportsByUid.find(uid); it != Self->ImportsByUid.end()) {
                if (IsSameDomain(it->second, request.GetDatabaseName())) {
                    Self->FromXxportInfo(*response->Record.MutableResponse()->MutableEntry(), *it->second);
                    return Reply(std::move(response));
                } else {
                    return Reply(
                        std::move(response),
                        Ydb::StatusIds::ALREADY_EXISTS,
                        TStringBuilder() << "Import with uid '" << uid << "' already exists"
                    );
                }
            }
        }

        const TPath domainPath = TPath::Resolve(request.GetDatabaseName(), Self);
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
                checks.ImportsLimit();
            }

            if (!checks) {
                return Reply(std::move(response), Ydb::StatusIds::PRECONDITION_FAILED, checks.GetError());
            }
        }

        TImportInfo::TPtr importInfo = nullptr;
        TImportInfo::EState initialState = TImportInfo::EState::Waiting;

        auto validateIndexPopulationMode = [&]<typename TSettings>(const TSettings& settings) -> bool {
            if constexpr (HasIndexPopulationMode<TSettings>) {
                if (!AppData()->FeatureFlags.GetEnableIndexMaterialization()) {
                    switch (settings.index_population_mode()) {
                    case Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT:
                    case Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO:
                        return Reply(
                            std::move(response),
                            Ydb::StatusIds::PRECONDITION_FAILED,
                            "Index materialization is not enabled"
                        );
                    default:
                        break;
                    }
                }
            }
            return false;
        };

        switch (request.GetRequest().GetSettingsCase()) {
        case NKikimrImport::TCreateImportRequest::kImportFromS3Settings:
            {
                auto settings = request.GetRequest().GetImportFromS3Settings();
                if (!settings.scheme()) {
                    settings.set_scheme(Ydb::Import::ImportFromS3Settings::HTTPS);
                }

                if (!settings.source_prefix().empty() && NBackup::IsExportFilteringEnabled(*AppData())) {
                    initialState = TImportInfo::EState::DownloadExportMetadata;
                }

                if (validateIndexPopulationMode(settings)) {
                    return true;
                }

                importInfo = new TImportInfo(id, uid, TImportInfo::EKind::S3, settings, domainPath.Base()->PathId, request.GetPeerName());

                if (request.HasUserSID()) {
                    importInfo->UserSID = request.GetUserSID();
                }

                TString explain;
                if (!FillItems(*importInfo, settings, explain)) {
                    return Reply(std::move(response), Ydb::StatusIds::BAD_REQUEST, explain);
                }
            }
            break;

        case NKikimrImport::TCreateImportRequest::kImportFromFsSettings:
            {
                if (!AppData()->FeatureFlags.GetEnableFsBackups()) {
                    return Reply(std::move(response), Ydb::StatusIds::UNSUPPORTED, "The feature flag \"EnableFsBackups\" is disabled. The operation cannot be performed.");
                }

                if (NBackup::IsExportFilteringEnabled(*AppData())) {
                    initialState = TImportInfo::EState::DownloadExportMetadata;
                }

                const auto& settings = request.GetRequest().GetImportFromFsSettings();

                if (validateIndexPopulationMode(settings)) {
                    return true;
                }

                importInfo = new TImportInfo(id, uid, TImportInfo::EKind::FS, settings, domainPath.Base()->PathId, request.GetPeerName());

                if (request.HasUserSID()) {
                    importInfo->UserSID = request.GetUserSID();
                }

                TString explain;
                if (!FillItems(*importInfo, settings, explain)) {
                    return Reply(std::move(response), Ydb::StatusIds::BAD_REQUEST, explain);
                }
            }
            break;

        default:
            Y_DEBUG_ABORT("Unknown import kind");
        }

        Y_ABORT_UNLESS(importInfo != nullptr);

        importInfo->SanitizedToken = request.GetSanitizedToken();
        importInfo->CanRestoreRateLimiterMetering = request.GetCanRestoreRateLimiterMetering();

        NIceDb::TNiceDb db(txc.DB);
        importInfo->EnableBackupTableChecksum =
            AppData()->FeatureFlags.GetEnableBackupTableChecksum();
        Self->PersistCreateImport(db, *importInfo);

        importInfo->State = initialState;
        importInfo->StartTime = TAppData::TimeProvider->Now();
        Self->PersistImportState(db, *importInfo);

        Self->AddImport(importInfo);
        Self->FromXxportInfo(*response->Record.MutableResponse()->MutableEntry(), *importInfo);

        Progress = true;
        return Reply(std::move(response));
    }

    void DoComplete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("TImport::TTxCreate: DoComplete");

        if (Progress) {
            const ui64 id = Request->Get()->Record.GetTxId();
            Self->Execute(Self->CreateTxProgressImport(id), ctx);
        }
    }

private:
    bool Reply(
        THolder<TEvImport::TEvCreateImportResponse> response,
        const Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS,
        const TString& errorMessage = TString()
    ) {
        YDB_LOG_DEBUG("TImport::TTxCreate: Reply",
            {"status", status},
            {"error", errorMessage},
        );
        YDB_LOG_TRACE("Message",
            {"message", response->Record.ShortDebugString()},
        );

        auto& entry = *response->Record.MutableResponse()->MutableEntry();
        entry.SetStatus(status);
        if (errorMessage) {
            AddIssue(entry, errorMessage);
        }

        AuditLogImportStart(Request->Get()->Record, response->Record, Self);

        Send(Request->Sender, std::move(response), 0, Request->Cookie);

        return true;
    }

    // Common helper to validate destination path
    bool ValidateAndAddDestinationPath(const TString& dstPath, THashSet<TString>& dstPaths, TString& explain) {
        if (dstPath) {
            if (!dstPaths.insert(NBackup::NormalizeItemPath(dstPath)).second) {
                explain = TStringBuilder() << "Duplicate destination_path: " << dstPath;
                return false;
            }

            if (!ValidateImportDstPath(dstPath, Self, explain, true)) {
                return false;
            }
        }
        return true;
    }

    // S3-FS-specific FillItems
    template <typename TSettings>
    bool FillItems(TImportInfo& importInfo, const TSettings& settings, TString& explain) {
        THashSet<TString> dstPaths;

        if (!importInfo.CompileExcludeRegexps(explain)) {
            return false;
        }

        importInfo.Items.reserve(settings.items().size());
        for (ui32 itemIdx : xrange(settings.items().size())) {
            const TString& dstPath = settings.items(itemIdx).destination_path();

            if (!ValidateAndAddDestinationPath(dstPath, dstPaths, explain)) {
                return false;
            }

            if (!dstPath && importInfo.GetSource().empty()) {
                // Can not take path from schema mapping
                explain = "No common source prefix and item destination path set";
                return false;
            }

            if (!importInfo.IsExcludedFromImport(dstPath)) {
                auto& item = importInfo.Items.emplace_back(dstPath);
                item.SrcPrefix = NBackup::NormalizeExportPrefix(GetItemSource(settings, itemIdx));
                item.SrcPath = NBackup::NormalizeItemPath(GetItemSourcePathDb(settings, itemIdx));
            }
        }

        if (settings.items().size() && importInfo.Items.empty()) {
            explain = TStringBuilder() << "no items to import";
            return false;
        }

        return true;
    }

}; // TTxCreate

struct TSchemeShard::TImport::TTxProgress: public TSchemeShard::TXxport::TTxBase {
    using EState = TImportInfo::EState;
    using ESubState = TImportInfo::TItem::ESubState;

    static constexpr ui32 IssuesSizeLimit = 2 * 1024;

    ui64 Id;
    TMaybe<ui32> ItemIdx;
    TEvPrivate::TEvImportSchemeReady::TPtr SchemeResult = nullptr;
    TEvPrivate::TEvImportSchemaMappingReady::TPtr SchemaMappingResult = nullptr;
    TEvPrivate::TEvImportSchemeQueryResult::TPtr SchemeQueryResult = nullptr;
    TEvPrivate::TEvImportKesusResult::TPtr KesusResult = nullptr;
    TEvTxAllocatorClient::TEvAllocateResult::TPtr AllocateResult = nullptr;
    TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr ModifyResult = nullptr;
    TEvIndexBuilder::TEvCreateResponse::TPtr CreateIndexResult = nullptr;
    TTxId CompletedTxId = InvalidTxId;
    TVector<std::pair<ui64, ui32>> KesusRestorersToStart;

    explicit TTxProgress(TSelf* self, ui64 id, const TMaybe<ui32>& itemIdx)
        : TXxport::TTxBase(self)
        , Id(id)
        , ItemIdx(itemIdx)
    {
    }

    explicit TTxProgress(TSelf* self, TEvPrivate::TEvImportSchemeReady::TPtr& ev)
        : TXxport::TTxBase(self)
        , SchemeResult(ev)
    {
    }

    explicit TTxProgress(TSelf* self, TEvPrivate::TEvImportSchemaMappingReady::TPtr& ev)
        : TXxport::TTxBase(self)
        , Id(ev->Get()->ImportId)
        , SchemaMappingResult(ev)
    {
    }

    explicit TTxProgress(TSelf* self, TEvPrivate::TEvImportSchemeQueryResult::TPtr& ev)
        : TXxport::TTxBase(self)
        , SchemeQueryResult(ev)
    {
    }

    explicit TTxProgress(TSelf* self, TEvPrivate::TEvImportKesusResult::TPtr& ev)
        : TXxport::TTxBase(self)
        , KesusResult(ev)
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

    explicit TTxProgress(TSelf* self, TEvIndexBuilder::TEvCreateResponse::TPtr& ev)
        : TXxport::TTxBase(self)
        , CreateIndexResult(ev)
    {
    }

    explicit TTxProgress(TSelf* self, TTxId completedTxId)
        : TXxport::TTxBase(self)
        , CompletedTxId(completedTxId)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_IMPORT_PROGRESS;
    }

    bool DoExecute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_DEBUG("TImport::TTxProgress: DoExecute");

        if (SchemeResult) {
            OnSchemeResult(txc, ctx);
        } else if (SchemaMappingResult) {
            OnSchemaMappingResult(txc, ctx);
        } else if (SchemeQueryResult) {
            OnSchemeQueryPreparation(txc, ctx);
        } else if (KesusResult) {
            OnKesusResult(txc, ctx);
        } else if (AllocateResult) {
            OnAllocateResult(txc, ctx);
        } else if (ModifyResult) {
            OnModifyResult(txc, ctx);
        } else if (CreateIndexResult) {
            OnCreateIndexResult(txc, ctx);
        } else if (CompletedTxId) {
            OnNotifyResult(txc, ctx);
        } else {
            Resume(txc, ctx);
        }

        return true;
    }

    void DoComplete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("TImport::TTxProgress: DoComplete");
        // The helper may mutate Kesus immediately. Start only after its destination and
        // immutable input have been committed to SchemeShard's database.
        for (const auto& [id, itemIdx] : KesusRestorersToStart) {
            const auto it = Self->Imports.find(id);
            if (it == Self->Imports.end() || it->second->State != EState::Waiting) {
                continue;
            }
            auto& importInfo = *it->second;
            auto& item = importInfo.Items.at(itemIdx);
            if (item.State != EState::CreateSchemeObject || item.KesusRestorer) {
                continue;
            }
            const ui32 retries = std::visit([](const auto& settings) {
                return settings.number_of_retries();
            }, importInfo.Settings);
            item.KesusRestorer = ctx.Register(CreateKesusRestorer(
                Self->SelfId(), id, itemIdx, item.DstPathId,
                *item.Kesus, retries));
            Self->RunningImportKesusRestorers.emplace(item.KesusRestorer);
        }
    }

private:
    bool CreateKesus(TImportInfo& importInfo, ui32 itemIdx, TTxId txId, TString& error) {
        auto& item = importInfo.Items.at(itemIdx);
        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);
        item.SubState = ESubState::Proposed;
        auto propose = CreateKesusPropose(Self, txId, importInfo, itemIdx, error);
        if (!propose) {
            return false;
        }
        Send(Self->SelfId(), std::move(propose));
        return true;
    }

    void StartKesusRestore(NIceDb::TNiceDb& db, TImportInfo::TPtr importInfo, ui32 itemIdx) {
        auto& item = importInfo->Items.at(itemIdx);
        if (!item.Kesus || !item.Kesus->has_node()) {
            return CancelAndPersist(db, importInfo, itemIdx, "Missing persisted coordination node contents", "invalid Kesus import state");
        }
        item.WaitTxId = InvalidTxId;
        // No scheme transaction allocation is pending while the helper restores contents.
        item.SubState = ESubState::Proposed;
        Self->PersistImportItemState(db, *importInfo, itemIdx);
        if (!item.KesusRestorer) {
            KesusRestorersToStart.emplace_back(importInfo->Id, itemIdx);
        }
    }

    void OnKesusResult(TTransactionContext& txc, const TActorContext& ctx) {
        const auto& message = *KesusResult->Get();
        const auto it = Self->Imports.find(message.ImportId);
        if (it == Self->Imports.end() || it->second->State != EState::Waiting
            || message.ItemIdx >= it->second->Items.size())
        {
            return;
        }
        auto importInfo = it->second;
        auto& item = importInfo->Items.at(message.ItemIdx);
        if (item.State != EState::CreateSchemeObject || item.KesusRestorer != KesusResult->Sender) {
            return;
        }
        Self->RunningImportKesusRestorers.erase(std::exchange(item.KesusRestorer, {}));
        NIceDb::TNiceDb db(txc.DB);
        if (!message.Success) {
            return CancelAndPersist(db, importInfo, message.ItemIdx, message.Error, "cannot restore coordination node contents");
        }
        item.State = EState::Done;
        Self->PersistImportItemState(db, *importInfo, message.ItemIdx);
        const auto stateCounts = CountItemsByState(importInfo->Items);
        if (AllDone(stateCounts)) {
            importInfo->State = EState::Done;
            importInfo->EndTime = TAppData::TimeProvider->Now();
        } else if (AllDoneOrWaiting(stateCounts)) {
            RetrySchemeObjectsCreation(*importInfo, db, ctx);
        }
        Self->PersistImportState(db, *importInfo);
        SendNotificationsIfFinished(importInfo);
        if (importInfo->IsFinished()) {
            Self->EraseEncryptionKey(db, *importInfo);
            AuditLogImportEnd(*importInfo.Get(), Self);
        }
    }

    void ContinueAfterData(TImportInfo& info, ui32 idx) {
        auto& item = info.Items.at(idx);
        if (PrepareNextBuildableIndex(Self, item)) {
            item.State = EState::BuildIndexes;
            AllocateTxId(info, idx);
        } else if (
            item.NextChangefeedIdx < item.Changefeeds.changefeeds_size()
            && AppData()->FeatureFlags.GetEnableChangefeedsImport())
        {
            item.State = EState::CreateChangefeed;
            AllocateTxId(info, idx);
        } else {
            FinishImportItem(info, idx);
        }
    }

    void GetScheme(TImportInfo::TPtr importInfo, ui32 itemIdx, const TActorContext& ctx) {
        Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
        auto& item = importInfo->Items.at(itemIdx);
        importInfo->IndexDstPaths(Self);
        if (item.SchemeGetter) {
            return;
        }
        // A table targeting a directory used to fail before any other
        // destination was created. Validate all such targets first.
        if (!importInfo->PendingDirectoryChecks.empty() && !importInfo->PendingDirectoryChecks.contains(itemIdx)) {
            return;
        }
        if (item.DstParentIdx != Max<ui32>()) {
            const auto& parent = importInfo->Items.at(item.DstParentIdx);
            // A child creation may implicitly create its ancestors. Let a selected
            // directory install its owner, ACL and attributes first.
            if (parent.State == EState::GetScheme
                || (parent.Metadata.IsDirectory() && parent.State != EState::Done)) {
                return;
            }
        }

        YDB_LOG_INFO("TImport::TTxProgress: Get scheme",
            {"info", importInfo->ToString()},
            {"item", item.ToString(itemIdx)},
        );

        item.SchemeGetter = ctx.RegisterWithSameMailbox(CreateSchemeGetter(Self->SelfId(), importInfo, itemIdx, item.ExportItemIV));
        Self->RunningImportSchemeGetters.emplace(item.SchemeGetter);
    }

    void ResumePathChildren(TImportInfo::TPtr importInfo, ui32 itemIdx, TTransactionContext& txc, const TActorContext& ctx) {
        importInfo->IndexDstPaths(Self);
        for (ui32 child : importInfo->Items.at(itemIdx).DstChildren) {
            if (importInfo->Items[child].State == EState::GetScheme) {
                Resume(importInfo, child, txc, ctx);
            }
        }
    }

    void GetSchemaMapping(TImportInfo::TPtr importInfo, const TActorContext& ctx) {
        YDB_LOG_INFO("TImport::TTxProgress: Download schema mapping",
            {"info", importInfo->ToString()},
        );

        importInfo->SchemaMappingGetter = ctx.RegisterWithSameMailbox(CreateSchemaMappingGetter(Self->SelfId(), importInfo));
        Self->RunningImportSchemeGetters.emplace(importInfo->SchemaMappingGetter);
    }

    bool TryDropPlaceholder(TImportInfo& importInfo, ui32 itemIdx, TTxId txId, NIceDb::TNiceDb& db) {
        auto& item = importInfo.Items.at(itemIdx);
        Y_ABORT_UNLESS(item.ReplicationConfig);
        const auto path = TPath::Init(item.DstPathId, Self);
        if (!path.IsResolved() || path.IsDeleted()) {
            // The drop may have committed before its reply was persisted.
            item.State = EState::CreateSchemeObject;
            Self->PersistImportItemState(db, importInfo, itemIdx);
            return false;
        }

        auto propose = MakeModifySchemeTransaction(Self, txId, importInfo);
        auto& tx = *propose->Record.AddTransaction();
        tx.SetWorkingDir(path.Parent().PathString());
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropTable);
        tx.SetInternal(true);
        tx.MutableDrop()->SetName(path.LeafName());
        tx.MutableDrop()->SetId(item.DstPathId.LocalPathId);
        item.SubState = ESubState::Proposed;
        Send(Self->SelfId(), std::move(propose));
        return true;
    }

    // An index of such a type built from the restored data may differ from the source one
    // (clustering, fulltext segment compaction), so its impl table stays importing and the
    // replication refuses to attach it.
    static bool IsBuiltIndexType(NKikimrSchemeOp::EIndexType type) {
        switch (type) {
        case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
        case NKikimrSchemeOp::EIndexTypeGlobalHnsw:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
        case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
        case NKikimrSchemeOp::EIndexTypeGlobalJson:
        case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
            return true;
        default:
            return false;
        }
    }

    // Tables that are marked as imported together with the item's table. An impl table is marked
    // together with its whole index, and the index impl tables are marked by the base table item
    // only: an impl table alter creates a new index version, and the index schema version must match
    // every impl table version, so they are all altered in one transaction.
    TVector<TPathId> GetImportItemTablePaths(const TImportInfo& importInfo, ui32 itemIdx) const {
        const auto& item = importInfo.Items.at(itemIdx);
        if (!item.DstPathId) {
            return {};
        }
        const auto path = TPath::Init(item.DstPathId, Self);
        if (!path.IsResolved() || path.Parent().IsTableIndex()) {
            return {};
        }

        // An index restored from the dump was created together with its table, while one built from
        // the restored data was created by the builder in a separate transaction.
        const auto tableCreateTxId = path.Base()->CreateTxId;

        TVector<TPathId> result{item.DstPathId};
        for (const auto& [name, indexId] : path.Base()->GetChildren()) {
            const auto index = TPath::Init(indexId, Self);
            if (index.IsDeleted() || !index.IsTableIndex({}, false)) {
                continue;
            }
            const auto& indexInfo = Self->Indexes.at(index.Base()->PathId);
            if (!NTableIndex::HasReplicatedImplTables(indexInfo->Type)) {
                continue;
            }
            const bool builtInImport = index.Base()->CreateTxId != tableCreateTxId;
            if (IsBuiltIndexType(indexInfo->Type) && builtInImport) {
                // Its impl tables stay importing, so the replication refuses to attach the index.
                continue;
            }
            for (const auto& implTable : NTableIndex::GetImplTables(indexInfo->Type, indexInfo->IndexKeys)) {
                const auto impl = index.Child(TString{implTable});
                if (!impl.IsResolved() || impl.IsDeleted() || !Self->Tables.contains(impl.Base()->PathId)) {
                    continue;
                }
                if (Self->Tables.at(impl.Base()->PathId)->IsAsyncReplica()) {
                    result.push_back(impl.Base()->PathId);
                }
            }
        }

        return result;
    }

    // Impl tables whose KeepEraseMarkers flag was set by the import and has to be reset on finalize.
    // Impl tables of indexes built during the import are skipped: the builder manages the flag itself.
    TVector<TPathId> GetImportItemCompactFulltextImplTables(const TImportInfo& importInfo, ui32 itemIdx) const {
        TVector<TPathId> result;
        const auto& item = importInfo.Items.at(itemIdx);
        if (!item.DstPathId) {
            return result;
        }
        const auto path = TPath::Init(item.DstPathId, Self);
        if (!path.IsResolved() || path.Parent().IsTableIndex()) {
            return result;
        }

        const auto tableCreateTxId = path.Base()->CreateTxId;
        for (const auto& [name, indexId] : path.Base()->GetChildren()) {
            const auto index = TPath::Init(indexId, Self);
            if (index.IsDeleted() || !index.IsTableIndex({}, false)) {
                continue;
            }
            const auto it = Self->Indexes.find(index.Base()->PathId);
            if (it == Self->Indexes.end() || !NTableIndex::IsCompactFulltextIndex(it->second->Type)) {
                continue;
            }
            if (index.Base()->CreateTxId != tableCreateTxId) {
                // The index was built during the import instead of being restored
                continue;
            }
            for (const auto& implTable : NTableIndex::GetImplTables(it->second->Type, it->second->IndexKeys)) {
                const auto impl = index.Child(TString{implTable});
                if (!impl.IsResolved() || impl.IsDeleted() || !Self->Tables.contains(impl.Base()->PathId)) {
                    continue;
                }
                result.push_back(impl.Base()->PathId);
            }
        }
        return result;
    }

    // Impl tables of compact fulltext/JSON indexes are created with KeepEraseMarkers=true by the
    // import (see CreateTablePropose) to keep their gen==max segments intact while the data is
    // imported in batches.
    bool IsCompactFulltextImplTable(const TPathId& pathId) const {
        const auto path = TPath::Init(pathId, Self);
        if (!path.IsResolved() || !path.Parent().IsTableIndex()) {
            return false;
        }
        const auto it = Self->Indexes.find(path.Parent().Base()->PathId);
        return it != Self->Indexes.end() && NTableIndex::IsCompactFulltextIndex(it->second->Type);
    }

    // The pre-import KeepEraseMarkers value of an impl table: its base table's effective policy.
    TMaybe<bool> GetImplTableOriginalKeepEraseMarkers(const TPathId& pathId) const {
        const auto path = TPath::Init(pathId, Self);
        if (!path.IsResolved() || !path.Parent().IsTableIndex()) {
            return Nothing();
        }
        const auto baseTablePath = path.Parent().Parent();
        if (!baseTablePath.IsResolved() || !Self->Tables.contains(baseTablePath.Base()->PathId)) {
            return Nothing();
        }
        const auto& baseTable = Self->Tables.at(baseTablePath.Base()->PathId);
        return GetIndexImplTableCompactionPolicy(baseTable->TableDescription.GetPartitionConfig())
            .GetKeepEraseMarkers();
    }

    // Impl tables whose current temporary policy differs from the one inherited from the base table.
    TVector<TPathId> GetImportItemPolicyResetTables(const TImportInfo& importInfo, ui32 itemIdx) const {
        TVector<TPathId> result;
        for (const auto& pathId : GetImportItemCompactFulltextImplTables(importInfo, itemIdx)) {
            const auto& table = Self->Tables.at(pathId);
            const bool current = table->PartitionConfig().GetCompactionPolicy().GetKeepEraseMarkers();
            const auto original = GetImplTableOriginalKeepEraseMarkers(pathId);
            if (original && current != *original) {
                result.push_back(pathId);
            }
        }
        return result;
    }

    // Tables whose import finalization is still pending: replication destinations that are still
    // IMPORTING and impl tables whose temporary KeepEraseMarkers policy has to be restored.
    TVector<TPathId> GetImportItemTablesToFinalize(const TImportInfo& importInfo, ui32 itemIdx) const {
        TVector<TPathId> result;
        auto add = [&](const TPathId& pathId) {
            if (std::find(result.begin(), result.end(), pathId) == result.end()) {
                result.push_back(pathId);
            }
        };
        for (const auto& pathId : GetImportItemTablePaths(importInfo, itemIdx)) {
            if (Self->Tables.at(pathId)->ReplicationConfig().GetImportState() == NKikimrSchemeOp::TTableReplicationConfig::IMPORTING) {
                add(pathId);
            }
        }
        for (const auto& pathId : GetImportItemPolicyResetTables(importInfo, itemIdx)) {
            add(pathId);
        }
        return result;
    }

    bool HasImportPolicyResets(const TImportInfo& importInfo) const {
        for (ui32 itemIdx : xrange(importInfo.Items.size())) {
            if (!GetImportItemPolicyResetTables(importInfo, itemIdx).empty()) {
                return true;
            }
        }
        return false;
    }

    // Schedules alters restoring the temporary KeepEraseMarkers policy of a cancelled import.
    bool ScheduleCancellationResets(NIceDb::TNiceDb& db, TImportInfo& importInfo) {
        bool scheduled = false;
        for (ui32 itemIdx : xrange(importInfo.Items.size())) {
            auto& item = importInfo.Items.at(itemIdx);
            if (item.WaitTxId != InvalidTxId) {
                continue;
            }
            if (GetImportItemPolicyResetTables(importInfo, itemIdx).empty()) {
                continue;
            }
            item.State = EState::FinalizeImport;
            item.SubState = ESubState::AllocateTxId;
            Self->PersistImportItemState(db, importInfo, itemIdx);
            AllocateTxId(importInfo, itemIdx);
            scheduled = true;
        }
        return scheduled;
    }

    // Moves a cancelled import to the final Cancelled state once outstanding transfers have stopped
    // and temporary compaction policies are restored. Callers are responsible for notifications.
    bool TryFinishCancelledImport(NIceDb::TNiceDb& db, TImportInfo& importInfo) {
        if (importInfo.State != EState::Cancellation) {
            return false;
        }

        for (const auto& item : importInfo.Items) {
            if (item.State == EState::Done || item.State == EState::Cancelled) {
                continue;
            }
            if (item.State == EState::Transferring || item.State == EState::BuildIndexes) {
                if (item.WaitTxId != InvalidTxId || item.SubState == ESubState::Proposed) {
                    return false;
                }
            } else if (item.State == EState::FinalizeImport && item.WaitTxId != InvalidTxId) {
                // A policy-reset alter is in flight
                return false;
            }
        }

        if (ScheduleCancellationResets(db, importInfo)) {
            return false;
        }

        importInfo.State = EState::Cancelled;
        importInfo.EndTime = TAppData::TimeProvider->Now();
        Self->PersistImportState(db, importInfo);
        Self->EraseEncryptionKey(db, importInfo);
        return true;
    }

    static bool AreChildItemsDone(const TImportInfo& importInfo, const TImportInfo::TItem& item) {
        return AllOf(item.ChildItems, [&](ui32 childIdx) {
            return childIdx < importInfo.Items.size()
                && importInfo.Items.at(childIdx).State == EState::Done;
        });
    }

    void FinishFinalizeImport(TImportInfo& importInfo, ui32 itemIdx, NIceDb::TNiceDb& db) {
        auto& item = importInfo.Items.at(itemIdx);
        if (item.ReplicationConfig) {
            item.ReplicationConfig->SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
        }
        item.State = EState::Done;
        Self->PersistImportItemState(db, importInfo, itemIdx);
    }

    // A child item has been imported, so its base table may be ready to finalize now.
    void KickParentFinalize(TImportInfo& importInfo, ui32 itemIdx, NIceDb::TNiceDb& db) {
        for (ui32 parentIdx : xrange(importInfo.Items.size())) {
            const auto& parent = importInfo.Items.at(parentIdx);
            if (parentIdx == itemIdx || parent.State != EState::FinalizeImport
                || parent.WaitTxId != InvalidTxId
                || !AreChildItemsDone(importInfo, parent))
            {
                continue;
            }
            if (std::find(parent.ChildItems.begin(), parent.ChildItems.end(), itemIdx) != parent.ChildItems.end()) {
                if (GetImportItemTablesToFinalize(importInfo, parentIdx).empty()) {
                    // Everything is already marked and no temporary policy is left to reset
                    FinishFinalizeImport(importInfo, parentIdx, db);
                } else {
                    AllocateTxId(importInfo, parentIdx);
                }
            }
        }
    }

    // With cancelResetOnly, only the impl tables whose temporary KeepEraseMarkers policy has to be
    // restored are altered: a cancelled import must not mark replication destinations as imported.
    void FinalizeImport(TImportInfo& importInfo, ui32 itemIdx, TTxId txId, bool cancelResetOnly = false) {
        auto& item = importInfo.Items.at(itemIdx);
        auto propose = MakeModifySchemeTransaction(Self, txId, importInfo);
        const auto tables = cancelResetOnly
            ? GetImportItemPolicyResetTables(importInfo, itemIdx)
            : GetImportItemTablesToFinalize(importInfo, itemIdx);
        for (const auto& pathId : tables) {
            const auto& table = Self->Tables.at(pathId);
            auto& tx = *propose->Record.AddTransaction();
            tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterTable);
            tx.SetInternal(true);
            pathId.ToProto(tx.MutableAlterTable()->MutablePathId());
            auto& alterTable = *tx.MutableAlterTable();
            if (!cancelResetOnly && table->ReplicationConfig().GetImportState() == NKikimrSchemeOp::TTableReplicationConfig::IMPORTING) {
                auto& config = *alterTable.MutableReplicationConfig();
                config = table->ReplicationConfig();
                config.SetImportState(NKikimrSchemeOp::TTableReplicationConfig::IMPORTED);
            }
            if (IsCompactFulltextImplTable(pathId)) {
                // The index data import is over, so restore the KeepEraseMarkers value the impl table
                // would have without the temporary import override instead of forcing final compaction
                auto& policy = *alterTable.MutablePartitionConfig()->MutableCompactionPolicy();
                policy = table->PartitionConfig().GetCompactionPolicy();
                const auto original = GetImplTableOriginalKeepEraseMarkers(pathId);
                policy.SetKeepEraseMarkers(original ? *original : false);
            }
        }
        Y_ABORT_UNLESS(propose->Record.TransactionSize());
        item.SubState = ESubState::Proposed;
        Send(Self->SelfId(), std::move(propose));
    }

    void FinishImportItem(TImportInfo& importInfo, ui32 itemIdx) {
        auto& item = importInfo.Items.at(itemIdx);
        // An unspecified store type denotes a row table, just as in CreateTablePropose.
        const bool isRowTable = item.Table && item.Table->store_type() != Ydb::Table::STORE_TYPE_COLUMN;
        if (!isRowTable || TPath::Init(item.DstPathId, Self).Parent().IsTableIndex()) {
            item.State = EState::Done;
        }
        else if (!GetImportItemTablesToFinalize(importInfo, itemIdx).empty()) {
            item.State = EState::FinalizeImport;
            // The whole table is marked only when all its impl tables have been imported.
            if (AreChildItemsDone(importInfo, item)) {
                AllocateTxId(importInfo, itemIdx);
            }
        } else {
            item.State = EState::Done;
        }
    }

    bool ProposeTableOperation(TImportInfo& importInfo, ui32 itemIdx, TTxId txId, NIceDb::TNiceDb& db, TString& error) {
        auto& item = importInfo.Items.at(itemIdx);
        Y_ABORT_UNLESS(item.Table);
        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);

        // A previous version may have accepted the saved schema. Validate it before dropping a replica placeholder.
        TVector<TString> indexesToBuild;
        auto propose = CreateTablePropose(Self, txId, importInfo, itemIdx, error, indexesToBuild);
        if (!propose) {
            return false;
        }
        if (item.State == EState::DropPlaceholder && TryDropPlaceholder(importInfo, itemIdx, txId, db)) {
            return true;
        }

        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TImport::TTxProgress: CreateTable propose",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Send(Self->SelfId(), std::move(propose));
        return true;
    }

    void ProcessSysViewRestore(TTransactionContext& txc, TImportInfo::TPtr importInfo, ui32 itemIdx, const TActorContext& ctx) {
        Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
        auto& item = importInfo->Items.at(itemIdx);
        Y_ABORT_UNLESS(item.SysView);

        NIceDb::TNiceDb db(txc.DB);
        NYql::TIssues issues;

        YDB_LOG_INFO("TImport::TTxProgress: ProcessSysViewRestore",
            {"info", importInfo->ToString()},
            {"item", item.ToString(itemIdx)},
        );

        const auto ev = DescribePath(Self, ctx, item.DstPathName);
        const auto& describeResult = ev->GetRecord();
        const auto status = describeResult.GetStatus();

        if (status == NKikimrScheme::StatusPathDoesNotExist) {
            YDB_LOG_INFO("TImport::TTxProgress: ProcessSysViewRestore: system view does not exist",
                {"item", item.ToString(itemIdx)},
            );

            item.State = EState::Done;
            return;
        } else if (status == NKikimrScheme::StatusSuccess) {
            Ydb::Table::DescribeSystemViewResult describeSysViewResult;
            Ydb::StatusIds_StatusCode status;
            TString error;

            const auto& pathDescription = describeResult.GetPathDescription();
            if (!FillSysViewDescription(describeSysViewResult, pathDescription, status, error)) {
                YDB_LOG_INFO("TImport::TTxProgress: ProcessSysViewRestore: path is not a system view",
                    {"item", item.ToString(itemIdx)},
                );

                item.State = EState::Done;
                return;
            }

            const auto compatibilityStatus = NYdb::NDump::CheckSysViewCompatibility(*item.SysView, describeSysViewResult);
            if (!compatibilityStatus.IsSuccess()) {
                YDB_LOG_ERROR("TImport::TTxProgress: ProcessSysViewRestore: system view compatibility check failed",
                    {"item", item.ToString(itemIdx)},
                );

                return CancelAndPersist(db, importInfo, itemIdx, compatibilityStatus.GetIssues().ToString(),
                    "sysview compatibility check failed");
            } else {
                if (item.Permissions.Empty()) {
                    item.State = EState::Done;
                    return;
                } else {
                    YDB_LOG_INFO("TImport::TTxProgress: ProcessSysViewRestore: needs to restore ACL",
                        {"item", item.ToString(itemIdx)},
                    );

                    AllocateTxId(*importInfo, itemIdx);
                    return;
                }
            }
        } else {
            issues.AddIssue(TStringBuilder() << "can't get path'" << item.DstPathName << "' description");
            return CancelAndPersist(db, importInfo, itemIdx, issues.ToString(), "invalid describe path status");
        }
    }

    bool ReplaceSysViewACL(TImportInfo& importInfo, ui32 itemIdx, TTxId txId, TString& error) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);
        Y_ABORT_UNLESS(item.SysView);

        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TImport::TTxProgress: RestoreSysViewPermissions propose",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);

        auto path = TPath::Resolve(item.DstPathName, Self);
        Y_ABORT_UNLESS(path);

        // Only restore permissions, don't create the system view itself
        auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(txId), Self->TabletID());
        auto& record = propose->Record;

        auto& modifyScheme = *record.AddTransaction();
        modifyScheme.SetWorkingDir(path.Parent().PathString());
        modifyScheme.SetOperationType(NKikimrSchemeOp::ESchemeOpModifyACL);

        auto& op = *modifyScheme.MutableModifyACL();
        op.SetName(path.Base()->Name);

        if (!FillACL(modifyScheme, item.Permissions, error)) {
            return false;
        }

        if (AppData()->AlwaysSetSystemOwner || AppData()->FeatureFlags.GetEnableIdmPermissionsManagement()) {
            op.SetNewOwner(BUILTIN_ACL_METADATA);
        }

        Send(Self->SelfId(), std::move(propose));
        return true;
    }

    bool CreateTopic(TImportInfo& importInfo, ui32 itemIdx, TTxId txId, TString& error) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);

        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TImport::TTxProgress: CreateTopic propose",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);

        auto propose = CreateTopicPropose(Self, txId, importInfo, itemIdx, error);
        if (!propose) {
            return false;
        }

        Send(Self->SelfId(), std::move(propose));
        return true;
    }

    void ExecutePreparedQuery(TTransactionContext& txc, TImportInfo::TPtr importInfo, ui32 itemIdx, TTxId txId) {
        Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
        auto& item = importInfo->Items[itemIdx];

        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TImport::TTxProgress: ExecutePreparedQuery",
            {"info", importInfo->ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);

        auto propose = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(txId), Self->TabletID());
        auto& record = propose->Record;

        auto& modifyScheme = *record.AddTransaction();
        modifyScheme = *item.PreparedCreationQuery;
        modifyScheme.SetInternal(true);

        if (importInfo->UserSID) {
            record.SetOwner(*importInfo->UserSID);
        }
        FillOwner(record, item.Permissions);

        record.SetOwner(ChooseAppropriateOwner(record, AppData()));

        if (TString error; !FillACL(modifyScheme, item.Permissions, error)) {
            NIceDb::TNiceDb db(txc.DB);
            return CancelAndPersist(db, importInfo, itemIdx, error, "cannot parse permissions");
        }

        Send(Self->SelfId(), std::move(propose));
    }

    void DelayObjectCreation(
        TImportInfo::TPtr importInfo,
        ui32 itemIdx,
        NIceDb::TNiceDb& db,
        const TString& error,
        const TActorContext& ctx)
    {
        Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
        auto& item = importInfo->Items.at(itemIdx);

        YDB_LOG_DEBUG("TImport::TTxProgress: delay scheme object creation",
            {"id", importInfo->Id},
            {"itemIdx", itemIdx},
        );

        item.State = EState::Waiting;
        Self->PersistImportItemState(db, *importInfo, itemIdx);

        const auto stateCounts = CountItemsByState(importInfo->Items);
        if (AllDoneOrWaiting(stateCounts)) {
            if (stateCounts.at(EState::Waiting) == importInfo->WaitingSchemeObjects) {
                // No progress has been made since the last scheme object creation retry.
                return CancelAndPersist(db, importInfo, itemIdx, error, "scheme object creation failed, no progress");
            }
            RetrySchemeObjectsCreation(*importInfo, db, ctx);
        }
    }

    void RetrySchemeObjectsCreation(TImportInfo& importInfo, NIceDb::TNiceDb& db, const TActorContext& ctx) {
        const auto database = GetDatabase(*Self);
        TVector<ui32> retriedItems;
        for (ui32 itemIdx : xrange(importInfo.Items.size())) {
            auto& item = importInfo.Items[itemIdx];
            if (item.State != EState::Waiting || (!IsCreatedByQuery(item) && !IsColumnTable(item))) {
                continue;
            }
            if (item.PreparedCreationQuery || IsColumnTable(item)) {
                AllocateTxId(importInfo, itemIdx);
            } else {
                item.SchemeQueryExecutor = ctx.Register(CreateSchemeQueryExecutor(
                    Self->SelfId(), importInfo.Id, itemIdx, item.CreationQuery, database
                ));
                Self->RunningImportSchemeQueryExecutors.emplace(item.SchemeQueryExecutor);
            }

            item.State = EState::CreateSchemeObject;
            Self->PersistImportItemState(db, importInfo, itemIdx);

            retriedItems.emplace_back(itemIdx);
        }
        if (!retriedItems.empty()) {
            importInfo.WaitingSchemeObjects = std::ssize(retriedItems);
            YDB_LOG_DEBUG("TImport::TTxProgress: retry scheme object creation",
                {"id", importInfo.Id},
                {"retriedItems", JoinSeq(", ", retriedItems)},
            );
        }
    }

    void TransferData(TImportInfo& importInfo, ui32 itemIdx, TTxId txId) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);

        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TImport::TTxProgress: Restore propose",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);
        Send(Self->SelfId(), RestoreTableDataPropose(Self, txId, importInfo, itemIdx));
    }

    bool CancelTransferring(TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        const auto& item = importInfo.Items.at(itemIdx);

        if (item.WaitTxId == InvalidTxId) {
            if (item.SubState == ESubState::Proposed) {
                importInfo.State = EState::Cancellation;
            }

            return false;
        }

        importInfo.State = EState::Cancellation;

        YDB_LOG_INFO("TImport::TTxProgress: cancel restore's tx",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
        );

        Send(Self->SelfId(), CancelRestoreTableDataPropose(importInfo, item.WaitTxId), 0, importInfo.Id);
        return true;
    }

    void BuildIndex(TImportInfo& importInfo, ui32 itemIdx, TTxId txId) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);

        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TImport::TTxProgress: build index",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);
        Send(Self->SelfId(), BuildIndexPropose(Self, txId, importInfo, itemIdx, MakeIndexBuildUid(importInfo, itemIdx)));
    }

    bool CancelIndexBuilding(TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        const auto& item = importInfo.Items.at(itemIdx);

        if (item.WaitTxId == InvalidTxId) {
            if (item.SubState == ESubState::Proposed) {
                importInfo.State = EState::Cancellation;
            }

            return false;
        }

        importInfo.State = EState::Cancellation;

        YDB_LOG_INFO("TImport::TTxProgress: cancel index building",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
        );

        Send(Self->SelfId(), CancelIndexBuildPropose(Self, importInfo, item.WaitTxId), 0, importInfo.Id);
        return true;
    }

    bool CreateChangefeed(TImportInfo& importInfo, ui32 itemIdx, TTxId txId, TString& error) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);
        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TImport::TTxProgress: CreateChangefeed propose",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);

        auto propose = CreateChangefeedPropose(Self, txId, importInfo, item, error);
        if (!propose) {
            return false;
        }

        Send(Self->SelfId(), std::move(propose));
        return true;
    }

    void CreateConsumers(TImportInfo& importInfo, ui32 itemIdx, TTxId txId) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);
        item.SubState = ESubState::Proposed;

        YDB_LOG_INFO("TImport::TTxProgress: CreateConsumers propose",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
            {"txId", txId},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);

        Send(Self->SelfId(), CreateConsumersPropose(Self, txId, importInfo, item));
    }

    void AllocateTxId(TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);

        item.SubState = ESubState::AllocateTxId;

        YDB_LOG_INFO("TImport::TTxProgress: Allocate txId",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
        );

        Y_ABORT_UNLESS(item.WaitTxId == InvalidTxId);
        Send(Self->TxAllocatorClient, new TEvTxAllocatorClient::TEvAllocate(), 0, importInfo.Id);
    }

    void SubscribeTx(TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);

        item.SubState = ESubState::Subscribed;

        YDB_LOG_INFO("TImport::TTxProgress: Wait for completion",
            {"info", importInfo.ToString()},
            {"item", item.ToString(itemIdx)},
        );

        Y_ABORT_UNLESS(item.WaitTxId != InvalidTxId);
        Send(Self->SelfId(), new TEvSchemeShard::TEvNotifyTxCompletion(ui64(item.WaitTxId)));
    }

    TTxId GetActiveRestoreTxId(const TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        const auto& item = importInfo.Items.at(itemIdx);

        Y_ABORT_UNLESS(item.State == EState::Transferring);
        Y_ABORT_UNLESS(item.DstPathId);

        if (!Self->PathsById.contains(item.DstPathId)) {
            return InvalidTxId;
        }

        auto path = Self->PathsById.at(item.DstPathId);
        if (path->PathState != NKikimrSchemeOp::EPathStateRestore) {
            return InvalidTxId;
        }

        return path->LastTxId;
    }

    // The finalize alter may have been accepted before WaitTxId was persisted (or before a
    // SchemeShard reboot), so a table that still needs finalizing may be under that operation.
    // Reattach to it instead of proposing another alter, which would conflict with the original.
    TTxId GetActiveFinalizeTxId(const TImportInfo& importInfo, ui32 itemIdx, bool cancelResetOnly = false) const {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        Y_ABORT_UNLESS(importInfo.Items.at(itemIdx).State == EState::FinalizeImport);

        const auto tables = cancelResetOnly
            ? GetImportItemPolicyResetTables(importInfo, itemIdx)
            : GetImportItemTablesToFinalize(importInfo, itemIdx);
        for (const auto& pathId : tables) {
            const auto path = TPath::Init(pathId, Self);
            if (path.IsUnderOperation()) {
                return TTxId(path.Base()->LastTxId);
            }
        }

        return InvalidTxId;
    }

    TTxId GetActiveBuildIndexId(const TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        const auto& item = importInfo.Items.at(itemIdx);

        Y_ABORT_UNLESS(item.State == EState::BuildIndexes);

        const auto uid = MakeIndexBuildUid(importInfo, itemIdx);
        const auto* infoPtr = Self->IndexBuildsByUid.FindPtr(uid);
        if (!infoPtr) {
            return InvalidTxId;
        }

        return TTxId(ui64((*infoPtr)->Id));
    }

    TTxId GetActiveCreateChangefeedTxId(const TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        const auto& item = importInfo.Items.at(itemIdx);

        Y_ABORT_UNLESS(item.State == EState::CreateChangefeed);
        Y_ABORT_UNLESS(item.DstPathId);

        if (!Self->PathsById.contains(item.DstPathId)) {
            return InvalidTxId;
        }

        auto path = Self->PathsById.at(item.DstPathId);
        if (path->PathState != NKikimrSchemeOp::EPathStateAlter) {
            return InvalidTxId;
        }

        return path->LastTxId;
    }

    TTxId GetActiveCreateConsumerTxId(const TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        const auto& item = importInfo.Items.at(itemIdx);

        Y_ABORT_UNLESS(item.State == EState::CreateChangefeed);
        Y_ABORT_UNLESS(item.ChangefeedState == TImportInfo::TItem::EChangefeedState::CreateConsumers);
        Y_ABORT_UNLESS(item.StreamImplPathId);

        if (!Self->PathsById.contains(item.StreamImplPathId)) {
            return InvalidTxId;
        }

        auto path = Self->PathsById.at(item.StreamImplPathId);
        if (path->PathState != NKikimrSchemeOp::EPathStateAlter) {
            return InvalidTxId;
        }

        return path->LastTxId;
    }

    void KillChildActors(TImportInfo::TItem& item) {
        if (auto schemeGetter = std::exchange(item.SchemeGetter, {})) {
            Send(schemeGetter, new TEvents::TEvPoisonPill());
            Self->RunningImportSchemeGetters.erase(schemeGetter);
        }
        if (auto schemeQueryExecutor = std::exchange(item.SchemeQueryExecutor, {})) {
            Send(schemeQueryExecutor, new TEvents::TEvPoisonPill());
            Self->RunningImportSchemeQueryExecutors.erase(schemeQueryExecutor);
        }
        if (auto restorer = std::exchange(item.KesusRestorer, {})) {
            Send(restorer, new TEvents::TEvPoisonPill());
            Self->RunningImportKesusRestorers.erase(restorer);
        }
    }

    void Cancel(NIceDb::TNiceDb& db, TImportInfo& importInfo, ui32 itemIdx, TStringBuf marker) {
        const TItem* item = nullptr;
        if (itemIdx != ui32(-1)) {
            Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
            item = &importInfo.Items.at(itemIdx);
            if (importInfo.Issue.empty()) {
                importInfo.Issue = item->Issue;
            }
        }

        TStringBuilder itemLogStr;
        if (item) {
            itemLogStr << ", item# " << item->ToString(itemIdx);
        }
        YDB_LOG_NOTICE(TStringBuilder() << "TImport::TTxProgress: " << marker << ", cancelling",
            {"info", importInfo.ToString()},
            {"item", itemLogStr},
        );

        importInfo.State = EState::Cancelled;

        if (auto schemaMappingGetter = std::exchange(importInfo.SchemaMappingGetter, {})) {
            Send(schemaMappingGetter, new TEvents::TEvPoisonPill());
            Self->RunningImportSchemeGetters.erase(schemaMappingGetter);
        }

        for (ui32 i : xrange(importInfo.Items.size())) {
            auto& other = importInfo.Items[i];
            KillChildActors(other);
            if (i == itemIdx) {
                continue;
            }
            if (const auto issue = GetChecksumIssue(importInfo, other, other.WaitTxId)) {
                if (other.Issue) {
                    other.Issue += "\n";
                }
                other.Issue += issue;
                Self->PersistImportItemState(db, importInfo, i);
            }

            switch (other.State) {
            case EState::Transferring:
                CancelTransferring(importInfo, i);
                break;

            case EState::BuildIndexes:
                CancelIndexBuilding(importInfo, i);
                break;

            default:
                break;
            }
        }

        if (importInfo.State == EState::Cancelled && HasImportPolicyResets(importInfo)) {
            // The tables are left in place, so the temporary import policy must be restored
            // before the cancellation is reported as finished.
            importInfo.State = EState::Cancellation;
        }

        if (importInfo.State == EState::Cancellation) {
            TryFinishCancelledImport(db, importInfo);
        }

        if (importInfo.State == EState::Cancelled) {
            importInfo.EndTime = TAppData::TimeProvider->Now();
        }
    }

    void CancelAndPersist(
        NIceDb::TNiceDb& db,
        TImportInfo::TPtr importInfo,
        ui32 itemIdx,
        TStringBuf issue,
        TStringBuf marker)
    {
        if (itemIdx != ui32(-1)) {
            Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
            auto& item = importInfo->Items[itemIdx];

            item.Issue = issue;
            if (item.WaitTxId == InvalidTxId
                && item.SubState == ESubState::Proposed
                && (item.State == EState::Transferring || item.State == EState::BuildIndexes))
            {
                item.State = EState::Cancelled;
            }
            PersistImportItemState(db, *importInfo, itemIdx);

            if (importInfo->State != EState::Waiting) {
                // Let cancel finish instead of waiting if failure arrives after it
                if (importInfo->State == EState::Cancellation && TryFinishCancelledImport(db, *importInfo)) {
                    SendNotificationsIfFinished(importInfo);
                    if (importInfo->IsFinished()) {
                        AuditLogImportEnd(*importInfo.Get(), Self);
                    }
                }
                return;
            }
        } else if (issue) {
            importInfo->Issue = issue;
        }

        Cancel(db, *importInfo, itemIdx, marker);
        PersistImportState(db, *importInfo);
        EraseEncryptionKey(db, *importInfo);

        SendNotificationsIfFinished(importInfo);
    }

    const TTableInfo::TBackupRestoreResult* FindRestoreResult(
        const TItem& item,
        TTxId restoreTxId) const
    {
        if (!item.Table || restoreTxId == InvalidTxId) {
            return nullptr;
        }
        if (item.Table->store_type() == Ydb::Table::STORE_TYPE_COLUMN) {
            if (Self->ColumnTables.contains(item.DstPathId)) {
                const auto& history =
                    Self->ColumnTables.at(item.DstPathId).GetPtr()->RestoreHistory;
                const auto it = history.find(restoreTxId);
                return it == history.end() ? nullptr : &it->second;
            }
        } else if (const auto* table = Self->Tables.FindPtr(item.DstPathId)) {
            const auto& history = (*table)->RestoreHistory;
            const auto it = history.find(restoreTxId);
            return it == history.end() ? nullptr : &it->second;
        }
        return nullptr;
    }

    TString GetChecksumIssue(
        const TImportInfo& importInfo,
        const TItem& item,
        TTxId restoreTxId) const
    {
        const auto& expected = item.Metadata.GetTableChecksum();
        if (!importInfo.ShouldValidateTableChecksum() || !expected) {
            return {};
        }
        const auto* result = FindRestoreResult(item, restoreTxId);
        if (!result || result->SuccessShardCount != result->TotalShardCount) {
            return {};
        }

        TString issue;
        if (expected->Error) {
            issue = TStringBuilder() << "exported checksum unavailable: " << expected->ToString();
        } else {
            try {
                const auto actual =
                    ToTableChecksum(result->GetMergedTableDigest(expected->Algorithm, true));
                if (actual != *expected) {
                    issue = TStringBuilder()
                        << "table checksum mismatch (version " << NBackup::TTableChecksum::Version
                        << "): expected " << expected->ToString()
                        << "; actual " << actual.ToString();
                }
            } catch (const std::exception& e) {
                issue = TStringBuilder() << "table checksum validation failed: " << e.what();
            }
        }
        return issue ? TString(TStringBuilder() << item.DstPathName << ": " << issue) : TString();
    }

    TMaybe<TString> GetIssues(const TImportInfo::TItem& item, TTxId restoreTxId) {
        // A completed restore can be replayed after the destination was dropped or replaced
        const auto path = TPath::Resolve(item.DstPathName, Self);
        const bool columnTable = item.Table->store_type() == Ydb::Table::STORE_TYPE_COLUMN;
        const bool tableExists = columnTable ? Self->ColumnTables.contains(item.DstPathId)
                                             : Self->Tables.contains(item.DstPathId);
        if (!tableExists
            || !path.IsResolved()
            || path.IsDeleted()
            || path.IsUnderDeleting()
            || path.Base()->PathId != item.DstPathId)
        {
            return TStringBuilder()
                << item.DstPathName << ": destination table is no longer available";
        }
        const auto* result = FindRestoreResult(item, restoreTxId);
        if (!result) {
            return TStringBuilder()
                << "Restore result is no longer available for transaction " << restoreTxId;
        }

        if (result->TotalShardCount == result->SuccessShardCount) {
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

        if (!output.empty() && item.ParentIdx != Max<ui32>()) {
            return TStringBuilder() << item.DstPathName << ": " << output;
        }
        return output;
    }

    TMaybe<TString> GetIssues(TIndexBuildId indexBuildId) {
        const auto* indexInfoPtr = Self->IndexBuilds.FindPtr(indexBuildId);
        Y_ABORT_UNLESS(indexInfoPtr);
        const auto& indexInfo = *indexInfoPtr->get();

        if (indexInfo.IsDone()) {
            return Nothing();
        }

        return indexInfo.GetIssue();
    }

    TString GetIssues(const NKikimrIndexBuilder::TEvCreateResponse& proto) {
        TStringBuilder output;

        for (const auto& issue : proto.GetIssues()) {
            output << issue.message() << Endl;
        }

        return output;
    }

    void Resume(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(Self->Imports.contains(Id));
        TImportInfo::TPtr importInfo = Self->Imports.at(Id);

        YDB_LOG_DEBUG("TImport::TTxProgress: Resume",
            {"id", Id},
            {"itemIdx", ItemIdx},
        );

        switch (importInfo->State) {
            case EState::DownloadExportMetadata: {
                GetSchemaMapping(importInfo, ctx);
                break;
            }
            default: {
                if (ItemIdx) {
                    Resume(importInfo, *ItemIdx, txc, ctx);
                } else {
                    for (ui32 itemIdx : xrange(importInfo->Items.size())) {
                        Resume(importInfo, itemIdx, txc, ctx);
                    }
                }
                break;
            }
        }

        // An item resumed after a restart may be finished already (e.g. its finalization was
        // applied before the restart), so the import may be done without any notification.
        if (importInfo->State == EState::Waiting && AllDone(CountItemsByState(importInfo->Items))) {
            importInfo->State = EState::Done;
            importInfo->EndTime = TAppData::TimeProvider->Now();

            NIceDb::TNiceDb db(txc.DB);
            Self->PersistImportState(db, *importInfo);
            SendNotificationsIfFinished(importInfo);
        }

        if (importInfo->State == EState::Cancellation) {
            NIceDb::TNiceDb db(txc.DB);
            if (TryFinishCancelledImport(db, *importInfo)) {
                SendNotificationsIfFinished(importInfo);
                if (importInfo->IsFinished()) {
                    AuditLogImportEnd(*importInfo.Get(), Self);
                }
            }
        }
    }

    void Resume(TImportInfo::TPtr importInfo, ui32 itemIdx, TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
        auto& item = importInfo->Items.at(itemIdx);

        YDB_LOG_DEBUG("TImport::TTxProgress: Resume",
            {"info", importInfo->ToString()},
            {"item", item.ToString(itemIdx)},
        );

        NIceDb::TNiceDb db(txc.DB);

        switch (importInfo->State) {
            case EState::Waiting: {
                switch (item.State) {
                case EState::GetScheme:
                    if (!Self->TableProfilesLoaded) {
                        Self->WaitForTableProfiles(importInfo->Id, itemIdx);
                    } else {
                        GetScheme(importInfo, itemIdx, ctx);
                    }
                    break;

                case EState::CreateSchemeObject:
                    if (item.Kesus && item.WaitTxId == InvalidTxId && item.DstPathId) {
                        // Creation has completed. Reconcile contents using the saved
                        // identity, even if the previous helper's reply was lost.
                        StartKesusRestore(db, importInfo, itemIdx);
                        break;
                    }
                    [[fallthrough]];
                case EState::DropPlaceholder:
                case EState::Transferring:
                case EState::BuildIndexes:
                case EState::CreateChangefeed:
                case EState::FinalizeImport:
                    if (item.WaitTxId == InvalidTxId) {
                        if (item.State == EState::FinalizeImport) {
                            // The base table is finalized once all of its impl tables are imported and
                            // nothing is left to mark or to reset
                            if (!AreChildItemsDone(*importInfo, item)) {
                                break;
                            }
                            if (GetImportItemTablesToFinalize(*importInfo, itemIdx).empty()) {
                                FinishFinalizeImport(*importInfo, itemIdx, db);
                                break;
                            }
                            if (const auto activeTxId = GetActiveFinalizeTxId(*importInfo, itemIdx);
                                activeTxId != InvalidTxId)
                            {
                                // The alter outlived the restart or its acceptance reply: wait for
                                // the original operation instead of proposing a conflicting one
                                item.WaitTxId = activeTxId;
                                Self->TxIdToImport[activeTxId] = {importInfo->Id, itemIdx};
                                Self->PersistImportItemState(db, *importInfo, itemIdx);
                                SubscribeTx(*importInfo, itemIdx);
                                break;
                            }
                        }
                        if (!IsCreatedByQuery(item) || item.PreparedCreationQuery) {
                            AllocateTxId(*importInfo, itemIdx);
                        } else {
                            const auto database = GetDatabase(*Self);
                            item.SchemeQueryExecutor = ctx.Register(CreateSchemeQueryExecutor(
                                Self->SelfId(), importInfo->Id, itemIdx, item.CreationQuery, database
                            ));
                            Self->RunningImportSchemeQueryExecutors.emplace(item.SchemeQueryExecutor);
                        }
                    } else {
                        SubscribeTx(*importInfo, itemIdx);
                    }
                    break;

                default:
                    break;
                }
            }
            break;

            case EState::Cancellation: {
                TTxId txId = InvalidTxId;

                switch (item.State) {
                case EState::Transferring:
                    if (!CancelTransferring(*importInfo, itemIdx)) {
                        txId = GetActiveRestoreTxId(*importInfo, itemIdx);
                    }
                    break;

                case EState::BuildIndexes:
                    if (!CancelIndexBuilding(*importInfo, itemIdx)) {
                        txId = GetActiveBuildIndexId(*importInfo, itemIdx);
                    }
                    break;

                case EState::FinalizeImport:
                    // A cancelled import keeps the created tables; their temporary compaction
                    // policy must still be restored (or the pending alter waited for). The alter may
                    // have committed before its notification was processed, so reattach to the
                    // persisted transaction even when the policy already matches: otherwise the
                    // cancellation would wait for an id that nothing reports anymore.
                    if (item.WaitTxId != InvalidTxId) {
                        Self->TxIdToImport[item.WaitTxId] = {importInfo->Id, itemIdx};
                        SubscribeTx(*importInfo, itemIdx);
                    } else if (!GetImportItemPolicyResetTables(*importInfo, itemIdx).empty()) {
                        AllocateTxId(*importInfo, itemIdx);
                    }
                    break;

                default:
                    break;
                }

                if (txId != InvalidTxId) {
                    item.WaitTxId = txId;
                    Self->PersistImportItemState(db, *importInfo, itemIdx);

                    switch (item.State) {
                    case EState::Transferring:
                        CancelTransferring(*importInfo, itemIdx);
                        break;

                    case EState::BuildIndexes:
                        CancelIndexBuilding(*importInfo, itemIdx);
                        break;

                    default:
                        break;
                    }
                }
            }
            break;

        default:
            break;
        }
    }

    void OnSchemeResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(SchemeResult);

        const auto& msg = *SchemeResult->Get();

        YDB_LOG_DEBUG("TImport::TTxProgress: OnSchemeResult",
            {"id", msg.ImportId},
            {"itemIdx", msg.ItemIdx},
            {"success", msg.Success},
        );

        if (!Self->Imports.contains(msg.ImportId)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnSchemeResult received unknown id",
                {"id", msg.ImportId},
            );
            Self->RunningImportSchemeGetters.erase(SchemeResult->Sender);
            return;
        }

        TImportInfo::TPtr importInfo = Self->Imports.at(msg.ImportId);
        if (msg.ItemIdx >= importInfo->Items.size()) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnSchemeResult received unknown item",
                {"id", msg.ImportId},
                {"item", msg.ItemIdx},
            );
            Self->RunningImportSchemeGetters.erase(SchemeResult->Sender);
            return;
        }

        NIceDb::TNiceDb db(txc.DB);

        auto& item = importInfo->Items.at(msg.ItemIdx);
        Self->RunningImportSchemeGetters.erase(std::exchange(item.SchemeGetter, {}));

        if (importInfo->State == EState::Cancelled || importInfo->State == EState::Done) {
            // A late getter reply must not resurrect a finished import
            YDB_LOG_DEBUG("TImport::TTxProgress: OnSchemeResult dropped, import is finished",
                {"id", msg.ImportId},
                {"item", msg.ItemIdx},
            );
            return;
        }

        if (!msg.Success) {
            return CancelAndPersist(db, importInfo, msg.ItemIdx, msg.Error, "cannot get scheme");
        }

        const auto dst = TPath::Resolve(item.DstPathName, Self);
        const bool directory = item.Metadata.IsDirectory();
        if (directory) {
            if (!AppData()->FeatureFlags.GetEnableDirectoryImport()) {
                return CancelAndPersist(db, importInfo, msg.ItemIdx, "Directory import is disabled", "unsupported object type");
            }
            if (dst.IsResolved() && !dst.IsDeleted()) {
                if (!CanReuseDirectory(dst, *importInfo)) {
                    return CancelAndPersist(db, importInfo, msg.ItemIdx,
                        TStringBuilder() << "Expected a directory at " << item.DstPathName, "invalid destination");
                }
                // The database root can never be created by MkDir. Its own
                // attribute changes do not affect reuse of the existing path.
                if (dst->PathId == importInfo->DomainPathId || !dst.IsUnderOperation()) {
                    item.State = EState::Done;
                    UpdateItemDstPathId(db, *importInfo, msg.ItemIdx);
                }
            } else {
                TString error;
                if (!CreateDirectoryPropose(Self, TTxId(), *importInfo, msg.ItemIdx, error)) {
                    return CancelAndPersist(db, importInfo, msg.ItemIdx, error, "invalid directory backup");
                }
            }
        } else if (dst.IsResolved() && !dst.IsDeleted() && (dst->IsDirectory() || dst->IsDomainRoot())) {
            return CancelAndPersist(db, importInfo, msg.ItemIdx,
                TStringBuilder() << "Destination is an existing directory: " << item.DstPathName, "invalid destination");
        }

        if (IsCreatedByQuery(item)) {
            // Send the creation query to KQP to prepare.
            const auto database = GetDatabase(*Self);
            const TString source = TStringBuilder() << item.SrcPath;

            NYql::TIssues issues;
            if (!RewriteCreateQuery(item.CreationQuery, database, item.DstPathName, issues)) {
                issues.AddIssue(TStringBuilder() << "path: " << source);
                return CancelAndPersist(db, importInfo, msg.ItemIdx, issues.ToString(), "invalid creation query");
            }

            item.SchemeQueryExecutor = ctx.Register(CreateSchemeQueryExecutor(
                Self->SelfId(), msg.ImportId, msg.ItemIdx, item.CreationQuery, database
            ));
            Self->RunningImportSchemeQueryExecutors.emplace(item.SchemeQueryExecutor);
        } else if (item.Kesus) {
            if (!AppData()->Icb->BackupControls.S3Controls.EnableKesusImport.AtomicLoad()->Get()) {
                return CancelAndPersist(db, importInfo, msg.ItemIdx,
                    "The control \"EnableKesusImport\" is disabled. The operation cannot be performed.",
                    "coordination node import is disabled");
            }
            TString error;
            if (!item.Kesus->has_node() || !CreateKesusPropose(Self, TTxId(), *importInfo, msg.ItemIdx, error)) {
                return CancelAndPersist(db, importInfo, msg.ItemIdx,
                    error ? error : TString("Missing coordination node contents"), "invalid coordination node scheme");
            }

            // Include permissions and metadata in the size check, before sending
            // any creation requests. Reserve 1 MB, as in IsCommitRedoSizeOverLimit.
            Self->PersistImportItemScheme(db, *importInfo, msg.ItemIdx);
            const ui64 limitBytes = (ui64(Self->MaxCommitRedoMB) - 1) << 20;
            const ui64 commitRedoBytes = txc.DB.GetCommitRedoBytes();
            if (commitRedoBytes >= limitBytes) {
                txc.DB.RollbackChanges();
                return CancelAndPersist(db, importInfo, msg.ItemIdx,
                    TStringBuilder() << "Kesus backup exceeds the maximum commit size: "
                        << commitRedoBytes << " bytes, limit " << limitBytes << " bytes",
                    "coordination node backup is too large");
            }
        } else if (item.Table) {
            const auto path = TPath::Resolve(item.DstPathName, Self);
            if (path.IsResolved() && !path.IsDeleted()) {
                TString error;
                if (!ValidateImportDstPath(item.DstPathName, Self, error) || !path->IsTable()) {
                    return CancelAndPersist(db, importInfo, msg.ItemIdx, error, "invalid destination");
                }
                for (const auto& [id, other] : Self->Imports) {
                    if (id == importInfo->Id || other->IsFinished()) {
                        continue;
                    }
                    for (const auto& otherItem : other->Items) {
                        if (otherItem.ReplicationConfig && otherItem.DstPathName == item.DstPathName) {
                            return CancelAndPersist(db, importInfo, msg.ItemIdx,
                                "Another import owns the replica placeholder", "destination is busy");
                        }
                    }
                }
                if (item.Table->store_type() == Ydb::Table::STORE_TYPE_COLUMN) {
                    return CancelAndPersist(db, importInfo, msg.ItemIdx,
                        "A replica placeholder requires a row table backup", "invalid table scheme");
                }
                item.ReplicationConfig = Self->Tables.at(path.Base()->PathId)->ReplicationConfig();
                item.DstPathId = path.Base()->PathId;
                Self->PersistImportItemDstPathId(db, *importInfo, msg.ItemIdx);
            }

            const bool rowTableWithBloom = !IsColumnTable(item)
                && AnyOf(item.Table->indexes(), [](const auto& index) {
                    return index.has_local_bloom_filter_index();
                });

            // Older versions convert all indexes when creating the table unless
            // indexes are rebuilt later. With EnableLocalIndexAsSchemeObject enabled,
            // the regular import path already performs this conversion.
            const bool needsLegacyIndexConversion = !NeedToBuildIndexes(*importInfo, msg.ItemIdx)
                && !AppData()->FeatureFlags.GetEnableLocalIndexAsSchemeObject();

            TString error;
            // After a downgrade, an older SchemeShard must be able to convert
            // the saved indexes when resuming the import.
            if (rowTableWithBloom && needsLegacyIndexConversion) {
                NKikimrSchemeOp::TIndexedTableCreationConfig legacy;
                Ydb::StatusIds::StatusCode status;
                if (!FillIndexDescription(legacy, *item.Table, Self->EnableCompactFulltextIndex, status, error)) {
                    return CancelAndPersist(db, importInfo, msg.ItemIdx, error, "invalid table scheme");
                }
            }

            TVector<TString> indexesToBuild;
            if (!CreateTablePropose(Self, TTxId(), *importInfo, msg.ItemIdx, error, indexesToBuild)) {
                return CancelAndPersist(db, importInfo, msg.ItemIdx, error, "invalid table scheme");
            }

            if (!indexesToBuild.empty()) {
                THashSet<TString> warned;
                THashSet<TString> toBuild(indexesToBuild.begin(), indexesToBuild.end());
                for (auto it = item.MaterializedIndexes.begin(); it != item.MaterializedIndexes.end(); ) {
                    const auto& prefix = it->Index.ImplTablePrefix;
                    const auto pos = prefix.find('/');
                    const TString indexName = pos == TString::npos ? prefix : prefix.substr(0, pos);
                    if (toBuild.contains(indexName)) {
                        if (!warned.contains(indexName)) {
                            if (item.Issue) {
                                item.Issue += "\n";
                            }
                            item.Issue += TStringBuilder() << "index '" << indexName
                                << "' scheme is incompatible with the backup, so it will be built from the table data";
                            warned.insert(indexName);
                        }
                        it = item.MaterializedIndexes.erase(it);
                    } else {
                        it++;
                    }
                }
            }
            for (const auto& index : item.MaterializedIndexes) {
                if (index.ChecksumIssue) {
                    return CancelAndPersist(
                        db, importInfo, msg.ItemIdx, index.ChecksumIssue,
                        "cannot read index backup");
                }
            }
        }

        if (item.State != EState::Done && !IsCreatedByQuery(item)) {
            if (item.SysView) {
                ProcessSysViewRestore(txc, importInfo, msg.ItemIdx, ctx);
            } else {
                AllocateTxId(*importInfo, msg.ItemIdx);
            }
        }

        if (!item.Kesus) {
            Self->PersistImportItemScheme(db, *importInfo, msg.ItemIdx);
            if (directory && txc.DB.GetCommitRedoBytes() >= ((ui64(Self->MaxCommitRedoMB) - 1) << 20)) {
                txc.DB.RollbackChanges();
                return CancelAndPersist(db, importInfo, msg.ItemIdx, "Directory backup exceeds the maximum commit size",
                    "directory backup is too large");
            }
        }

        if (item.State != EState::Done) {
            item.State = item.ReplicationConfig ? EState::DropPlaceholder : EState::CreateSchemeObject;
        }

        const TString parentSrc = importInfo->GetItemSrcPrefix(msg.ItemIdx);
        const TString parentDst = item.DstPathName;
        auto materializedIndexes = std::move(item.MaterializedIndexes);
        if (!item.ChildItems.empty()) {
            // Children were already appended by a previous getter reply; do not
            // duplicate impl-table items (and their persisted schemes) on re-runs
            materializedIndexes.clear();
        }
        item.ChildItems.reserve(item.ChildItems.size() + materializedIndexes.size());
        importInfo->Items.reserve(importInfo->Items.size() + materializedIndexes.size());

        for (auto& [indexMetadata, scheme, metadata, checksumIssue] : materializedIndexes) {
            auto src = TStringBuilder() << parentSrc << "/" << indexMetadata.ExportPrefix;
            auto dst = TStringBuilder() << parentDst << "/" << indexMetadata.ImplTablePrefix;

            auto& childItem = importInfo->Items.emplace_back(std::move(dst));
            const ui32 childIdx = importInfo->Items.size() - 1;

            importInfo->Items.at(msg.ItemIdx).ChildItems.push_back(childIdx);

            childItem.SrcPrefix = std::move(src);
            childItem.State = EState::Waiting;
            childItem.ParentIdx = msg.ItemIdx;
            childItem.Table = std::move(scheme);
            childItem.ExportItemIV = indexMetadata.IV;
            childItem.Metadata = std::move(metadata);

            Self->PersistNewImportItem(db, *importInfo, childIdx);
            Self->PersistImportItemScheme(db, *importInfo, childIdx);
        }

        if (importInfo->PendingDirectoryChecks.erase(msg.ItemIdx) && importInfo->PendingDirectoryChecks.empty()) {
            // Release unrelated objects as well as children of reused directories.
            for (ui32 i : xrange(importInfo->Items.size())) {
                if (importInfo->Items[i].State == EState::GetScheme) {
                    Resume(importInfo, i, txc, ctx);
                }
            }
        } else if (!directory || importInfo->Items[msg.ItemIdx].State == EState::Done) {
            ResumePathChildren(importInfo, msg.ItemIdx, txc, ctx);
        }
        // A reused directory has no subsequent MkDir notification. Finishing
        // its getter may unblock objects waiting for all other imports.
        PersistImportProgressAndNotify(importInfo, msg.ItemIdx, db, ctx);
    }

    void OnSchemaMappingResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(SchemaMappingResult);

        const auto& msg = *SchemaMappingResult->Get();

        YDB_LOG_DEBUG("TImport::TTxProgress: OnSchemaMappingResult",
            {"id", msg.ImportId},
            {"success", msg.Success},
        );

        if (!Self->Imports.contains(msg.ImportId)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnSchemaMappingResult received unknown id",
                {"id", msg.ImportId},
            );
            Self->RunningImportSchemeGetters.erase(SchemaMappingResult->Sender);
            return;
        }

        TImportInfo::TPtr importInfo = Self->Imports.at(msg.ImportId);

        NIceDb::TNiceDb db(txc.DB);

        Self->RunningImportSchemeGetters.erase(std::exchange(importInfo->SchemaMappingGetter, {}));

        if (importInfo->State == EState::Cancelled || importInfo->State == EState::Done) {
            // A late schema-mapping reply must not resurrect a finished import
            YDB_LOG_DEBUG("TImport::TTxProgress: OnSchemaMappingResult dropped, import is finished",
                {"id", msg.ImportId},
            );
            return;
        }

        if (!msg.Success) {
            return CancelAndPersist(db, importInfo, -1,
                TStringBuilder() << "cannot get schema mapping: " << msg.Error, "cannot get schema mapping");
        }

        if (!importInfo->SchemaMapping->Items.empty()) {
            if (importInfo->GetEncryptedBackup() != importInfo->SchemaMapping->Items[0].IV.Defined()) {
                return CancelAndPersist(db, importInfo, -1,
                    importInfo->GetEncryptedBackup()
                        ? "encryption is requested, but the export is not encrypted"
                        : "the export is encrypted, but no encryption settings are specified",
                    "incorrect schema mapping");
            }
        }

        auto mapping = importInfo->ResolveItemsFromSchemaMapping(Self);
        if (!mapping.Success) {
            return CancelAndPersist(db, importInfo, -1, mapping.ErrorMessage, "invalid items in schema mapping");
        }

        PersistSchemaMappingImportFields(db, *importInfo, mapping.Items);
        // Reserve 1 MiB for the final state update and executor bookkeeping.
        const ui64 limitBytes = (ui64(Self->MaxCommitRedoMB) - 1) << 20;
        const ui64 redoBytes = txc.DB.GetCommitRedoBytes();
        if (redoBytes >= limitBytes && std::ranges::any_of(mapping.Items, &TItem::HasIndexMapping)) {
            txc.DB.RollbackChanges();
            return CancelAndPersist(db, importInfo, -1,
                TStringBuilder() << "Index IVs in the import schema mapping exceed the maximum SchemeShard commit size: "
                    << redoBytes << " bytes, limit " << limitBytes << " bytes",
                "index IV mapping is too large");
        }

        importInfo->Items = std::move(mapping.Items);
        importInfo->State = EState::Waiting;
        PersistImportState(db, *importInfo);
        Resume(txc, ctx);
    }

    void OnSchemeQueryPreparation(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(SchemeQueryResult);
        const auto& message = *SchemeQueryResult.Get()->Get();
        const TString error = std::holds_alternative<TString>(message.Result) ? std::get<TString>(message.Result) : "";

        YDB_LOG_DEBUG("TImport::TTxProgress: OnSchemeQueryPreparation",
            {"id", message.ImportId},
            {"itemIdx", message.ItemIdx},
            {"status", message.Status},
            {"error", error},
        );

        auto importInfo = Self->Imports.Value(message.ImportId, nullptr);
        if (!importInfo) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnSchemeQueryPreparation received unknown import id",
                {"id", message.ImportId},
            );
            Self->RunningImportSchemeQueryExecutors.erase(SchemeQueryResult->Sender);
            return;
        }
        if (message.ItemIdx >= importInfo->Items.size()) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnSchemeQueryPreparation item index out of range",
                {"id", message.ImportId},
                {"itemIdx", message.ItemIdx},
                {"itemsCount", importInfo->Items.size()},
            );
            Self->RunningImportSchemeQueryExecutors.erase(SchemeQueryResult->Sender);
            return;
        }

        NIceDb::TNiceDb db(txc.DB);

        auto& item = importInfo->Items[message.ItemIdx];
        Self->RunningImportSchemeQueryExecutors.erase(std::exchange(item.SchemeQueryExecutor, {}));

        if (importInfo->State == EState::Cancelled || importInfo->State == EState::Done) {
            // A late query-executor reply must not resurrect a finished import
            YDB_LOG_DEBUG("TImport::TTxProgress: OnSchemeQueryPreparation dropped, import is finished",
                {"id", message.ImportId},
                {"itemIdx", message.ItemIdx},
            );
            return;
        }

        if (message.Status == Ydb::StatusIds::SCHEME_ERROR) {
            // Scheme error happens when the creation query depends on other objects that are not yet imported.
            return DelayObjectCreation(importInfo, message.ItemIdx, db, error, ctx);
        }

        if (message.Status != Ydb::StatusIds::SUCCESS || !error.empty()) {
            return CancelAndPersist(db, importInfo, message.ItemIdx, error, "creation query failed");
        }

        if (item.State == EState::CreateSchemeObject) {
            item.PreparedCreationQuery = std::get<NKikimrSchemeOp::TModifyScheme>(message.Result);
            PersistImportItemPreparedCreationQuery(db, *importInfo, message.ItemIdx);
            if (item.PreparedCreationQuery->HasReplication()) {
                // In case async replication or transfer is created, it is essential to execute modify scheme
                // After all other objects, as they do not fail in case their dependencies are not imported yet
                return DelayObjectCreation(importInfo, message.ItemIdx, db, error, ctx);
            }
            AllocateTxId(*importInfo, message.ItemIdx);
        }
    }

    void OnAllocateResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(AllocateResult);

        const auto txId = TTxId(AllocateResult->Get()->TxIds.front());
        const ui64 id = AllocateResult->Cookie;

        YDB_LOG_DEBUG("TImport::TTxProgress: OnAllocateResult",
            {"txId", txId},
            {"id", id},
        );

        if (!Self->Imports.contains(id)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnAllocateResult received unknown id",
                {"id", id},
            );
            return;
        }

        TImportInfo::TPtr importInfo = Self->Imports.at(id);
        // A cancellation keeps the import in Cancellation while the temporary compaction policies
        // of the tables left in place are being restored.
        const bool cancelResetOnly = importInfo->State == EState::Cancellation;
        if (importInfo->State != EState::Waiting && !cancelResetOnly) {
            return;
        }

        TMaybe<ui32> itemIdx;
        for (ui32 i : xrange(importInfo->Items.size())) {
            auto& item = importInfo->Items.at(i);

            if (item.SubState != ESubState::AllocateTxId) {
                continue;
            }
            if (cancelResetOnly && item.State != EState::FinalizeImport) {
                continue;
            }

            switch (item.State) {
            case EState::DropPlaceholder:
            case EState::CreateSchemeObject:
                if (item.Metadata.IsDirectory()) {
                    TString error;
                    auto propose = CreateDirectoryPropose(Self, txId, *importInfo, i, error);
                    if (!propose) {
                        NIceDb::TNiceDb db(txc.DB);
                        return CancelAndPersist(db, importInfo, i, error, "invalid directory backup");
                    }
                    importInfo->Items[i].SubState = ESubState::Proposed;
                    Send(Self->SelfId(), std::move(propose));
                    itemIdx = i;
                    break;
                }
                if (item.Kesus) {
                    TString error;
                    if (!CreateKesus(*importInfo, i, txId, error)) {
                        NIceDb::TNiceDb db(txc.DB);
                        CancelAndPersist(db, importInfo, i, error, "invalid coordination node scheme");
                        return;
                    }
                    itemIdx = i;
                    break;
                }
                if (item.PreparedCreationQuery) {
                    ExecutePreparedQuery(txc, importInfo, i, txId);
                    itemIdx = i;
                    break;
                }
                if (item.Topic) {
                    TString error;
                    if (!CreateTopic(*importInfo, i, txId, error)) {
                        NIceDb::TNiceDb db(txc.DB);
                        CancelAndPersist(db, importInfo, i, error, "creation topic failed");
                    }
                    itemIdx = i;
                    break;
                }
                if (item.SysView) {
                    TString error;
                    if (!ReplaceSysViewACL(*importInfo, i, txId, error)) {
                        NIceDb::TNiceDb db(txc.DB);
                        CancelAndPersist(db, importInfo, i, error, "restore sysview permissions failed");
                        return;
                    }
                    itemIdx = i;
                    break;
                }
                if (IsCreatedByQuery(item)) {
                    // We only need a txId for modify scheme transactions.
                    // If an object’s CreationQuery has not been prepared yet, it does not need a txId at this point.
                    break;
                }
                if (!Self->TableProfilesLoaded) {
                    Self->WaitForTableProfiles(id, i);
                } else if (item.Table) {
                    NIceDb::TNiceDb db(txc.DB);
                    TString error;
                    if (!ProposeTableOperation(*importInfo, i, txId, db, error)) {
                        return CancelAndPersist(db, importInfo, i, error, "invalid table scheme");
                    }
                    itemIdx = i;
                }
                break;

            case EState::FinalizeImport: {
                const auto tables = cancelResetOnly
                    ? GetImportItemPolicyResetTables(*importInfo, i)
                    : GetImportItemTablesToFinalize(*importInfo, i);
                if (tables.empty()) {
                    if (cancelResetOnly) {
                        // A concurrent finalization already restored the policy
                        item.State = EState::Cancelled;
                        NIceDb::TNiceDb db(txc.DB);
                        Self->PersistImportItemState(db, *importInfo, i);
                        if (TryFinishCancelledImport(db, *importInfo)) {
                            SendNotificationsIfFinished(importInfo);
                            if (importInfo->IsFinished()) {
                                AuditLogImportEnd(*importInfo.Get(), Self);
                            }
                        }
                        return;
                    }
                    // The original alter may have committed after the allocating reply was sent but
                    // before it was processed here: there is nothing left to propose, so complete
                    // the finalization instead of building an empty transaction
                    Self->TxIdToImport[txId] = {importInfo->Id, i};
                    CompletedTxId = txId;
                    return OnNotifyResult(txc, ctx);
                }
                FinalizeImport(*importInfo, i, txId, cancelResetOnly);
                itemIdx = i;
                break;
            }

            case EState::Transferring:
                TransferData(*importInfo, i, txId);
                itemIdx = i;
                break;

            case EState::BuildIndexes:
                BuildIndex(*importInfo, i, txId);
                itemIdx = i;
                break;

            case EState::CreateChangefeed:
                if (item.ChangefeedState == TImportInfo::TItem::EChangefeedState::CreateChangefeed) {
                    TString error;
                    if (!CreateChangefeed(*importInfo, i, txId, error)) {
                        NIceDb::TNiceDb db(txc.DB);
                        CancelAndPersist(db, importInfo, i, error, "creation changefeed failed");
                    }
                } else {
                    CreateConsumers(*importInfo, i, txId);
                }
                itemIdx = i;
                break;

            default:
                break;
            }

            if (itemIdx) {
                break;
            }
        }

        if (!itemIdx) {
            if (cancelResetOnly) {
                // This allocation is the wake-up sent by the cancellation path: schedule the
                // policy restores and/or finish the cancellation.
                NIceDb::TNiceDb db(txc.DB);
                if (TryFinishCancelledImport(db, *importInfo)) {
                    SendNotificationsIfFinished(importInfo);
                    if (importInfo->IsFinished()) {
                        AuditLogImportEnd(*importInfo.Get(), Self);
                    }
                }
            }
            return;
        }

        Y_ABORT_UNLESS(!Self->TxIdToImport.contains(txId));
        Self->TxIdToImport[txId] = {importInfo->Id, *itemIdx};
    }

    void OnModifyResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(ModifyResult);
        const auto& record = ModifyResult->Get()->Record;

        YDB_LOG_DEBUG("TImport::TTxProgress: OnModifyResult",
            {"txId", record.GetTxId()},
            {"status", record.GetStatus()},
        );
        YDB_LOG_TRACE("Message",
            {"message", record.ShortDebugString()},
        );

        auto txId = TTxId(record.GetTxId());
        if (!Self->TxIdToImport.contains(txId)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnModifyResult received unknown txId",
                {"txId", txId},
            );
            return;
        }

        ui64 id;
        ui32 itemIdx;
        std::tie(id, itemIdx) = Self->TxIdToImport.at(txId);
        if (!Self->Imports.contains(id)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnModifyResult received unknown id",
                {"id", id},
            );
            Self->TxIdToImport.erase(txId);
            return;
        }

        TImportInfo::TPtr importInfo = Self->Imports.at(id);
        NIceDb::TNiceDb db(txc.DB);

        if (importInfo->State == EState::Cancelled || importInfo->State == EState::Done) {
            // A late propose result must not resurrect a finished import
            Self->TxIdToImport.erase(txId);
            return;
        }

        Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
        auto& item = importInfo->Items.at(itemIdx);

        if (IsCreatedByQuery(item)) {
            // As for created by query objects query must be compiled to execute
            Y_ABORT_UNLESS(item.PreparedCreationQuery);

            if (ShouldDelayObjectCreationOnError(item.PreparedCreationQuery->GetOperationType(), record.GetStatus())) {
                return DelayObjectCreation(importInfo, itemIdx, db, record.GetReason(), ctx);
            }
        }

        if (item.State == EState::CreateSchemeObject && IsColumnTable(item)
            && AppData()->FeatureFlags.GetEnableColumnTableImportDependencyRetry()) {
            if (ShouldDelayObjectCreationOnError(NKikimrSchemeOp::ESchemeOpCreateColumnTable, record.GetStatus())) {
                // The external data source referenced by a TTL tier may be restored later in this import.
                Self->TxIdToImport.erase(txId);
                return DelayObjectCreation(importInfo, itemIdx, db, record.GetReason(), ctx);
            }
        }

        if (item.State == EState::DropPlaceholder
                && (record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist
                    || record.GetStatus() == NKikimrScheme::StatusNameConflict)) {
            const auto path = TPath::Init(item.DstPathId, Self);
            if (!path.IsResolved() || path.IsDeleted()) {
                Self->TxIdToImport.erase(txId);
                item.WaitTxId = InvalidTxId;
                item.State = EState::CreateSchemeObject;
                Self->PersistImportItemState(db, *importInfo, itemIdx);
                AllocateTxId(*importInfo, itemIdx);
                return;
            }
        }

        if (item.State == EState::CreateSchemeObject && item.Metadata.IsDirectory()
            && IsIn({NKikimrScheme::StatusSuccess, NKikimrScheme::StatusAlreadyExists,
                NKikimrScheme::StatusMultipleModifications, NKikimrScheme::StatusAccepted}, record.GetStatus())) {
            const auto dst = TPath::Resolve(item.DstPathName, Self);
            const bool creatingParent = record.GetStatus() == NKikimrScheme::StatusMultipleModifications
                && !dst.IsResolved() && dst.FirstExistedParent().IsUnderCreating();
            const bool replaced = record.GetStatus() == NKikimrScheme::StatusAccepted && record.HasPathId()
                && dst.IsResolved() && dst->PathId.LocalPathId != record.GetPathId();
            if (replaced || (!creatingParent && !CanReuseDirectory(dst, *importInfo))) {
                Self->TxIdToImport.erase(txId);
                return CancelAndPersist(db, importInfo, itemIdx,
                    TStringBuilder() << "Expected a directory at " << item.DstPathName, "invalid destination");
            }
            if (!creatingParent && !dst.IsUnderOperation()) {
                CompletedTxId = txId;
                return OnNotifyResult(txc, ctx);
            }
            if (record.GetStatus() != NKikimrScheme::StatusAccepted) {
                if (item.WaitTxId != InvalidTxId) {
                    return SubscribeTx(*importInfo, itemIdx);
                }
                // Another operation owns this path. Keep its TxIdToImport entry
                // intact and retry the mkdir after the concurrent change.
                Self->TxIdToImport.erase(txId);
                item.SubState = ESubState::AllocateTxId;
                ctx.Schedule(TDuration::MilliSeconds(100), std::make_unique<IEventHandle>(Self->TxAllocatorClient, Self->SelfId(),
                    new TEvTxAllocatorClient::TEvAllocate(), 0, importInfo->Id));
                return;
            }
        }
        if (record.GetStatus() == NKikimrScheme::StatusSuccess
                && (item.State == EState::DropPlaceholder || item.State == EState::FinalizeImport
                    || (item.Kesus && item.State == EState::CreateSchemeObject))) {
            if (item.Kesus) {
                UpdateItemDstPathId(db, *importInfo, itemIdx);
            }
            CompletedTxId = txId;
            return OnNotifyResult(txc, ctx);
        }

        if (record.GetStatus() == NKikimrScheme::StatusSuccess) {
            Self->TxIdToImport.erase(txId);
            txId = InvalidTxId;
            item.State = EState::Done;
        } else if (record.GetStatus() != NKikimrScheme::StatusAccepted) {
            Self->TxIdToImport.erase(txId);
            txId = InvalidTxId;

            const bool cancelResetOnly = importInfo->State == EState::Cancellation;
            const bool conflict = IsIn({
                NKikimrScheme::StatusMultipleModifications, NKikimrScheme::StatusAlreadyExists
            }, record.GetStatus());
            if (conflict) {
                if (item.State == EState::FinalizeImport) {
                    const auto pending = cancelResetOnly
                        ? GetImportItemPolicyResetTables(*importInfo, itemIdx)
                        : GetImportItemTablesToFinalize(*importInfo, itemIdx);
                    if (pending.empty()) {
                        // The original alter committed while this redundant proposal was in
                        // flight: reuse normal completion instead of cancelling the import
                        CompletedTxId = TTxId(record.GetTxId());
                        Self->TxIdToImport[CompletedTxId] = {importInfo->Id, itemIdx};
                        return OnNotifyResult(txc, ctx);
                    }
                    // The acceptance reply may be lost across a SchemeShard restart, or one of the
                    // tables may still be under another operation (e.g. the restore of its data)
                    txId = GetActiveFinalizeTxId(*importInfo, itemIdx, cancelResetOnly);
                } else if (item.State == EState::DropPlaceholder && record.GetPathDropTxId()) {
                    txId = TTxId(record.GetPathDropTxId());
                } else if (record.GetPathCreateTxId()) {
                    txId = TTxId(record.GetPathCreateTxId());
                } else if (item.State == EState::CreateSchemeObject) {
                    // In case dependency object is being created
                    return DelayObjectCreation(importInfo, itemIdx, db, record.GetReason(), ctx);
                } else if (item.State == EState::Transferring) {
                    txId = GetActiveRestoreTxId(*importInfo, itemIdx);
                } else if (item.State == EState::CreateChangefeed) {
                    if (item.ChangefeedState == TImportInfo::TItem::EChangefeedState::CreateChangefeed) {
                        txId = GetActiveCreateChangefeedTxId(*importInfo, itemIdx);
                    } else {
                        txId = GetActiveCreateConsumerTxId(*importInfo, itemIdx);
                    }
                }
            }

            if (txId == InvalidTxId) {
                item.SubState = ESubState::AllocateTxId;

                if (cancelResetOnly && item.State == EState::FinalizeImport) {
                    if (conflict) {
                        // The operation that conflicted with the reset has just finished: retry
                        AllocateTxId(*importInfo, itemIdx);
                        return;
                    }
                    // The impl table cannot be altered anymore (e.g. it was dropped or the error is
                    // not transient): stop waiting for this reset and finish the cancellation
                    item.State = EState::Cancelled;
                    Self->PersistImportItemState(db, *importInfo, itemIdx);
                    if (TryFinishCancelledImport(db, *importInfo)) {
                        SendNotificationsIfFinished(importInfo);
                        if (importInfo->IsFinished()) {
                            AuditLogImportEnd(*importInfo.Get(), Self);
                        }
                    }
                    return;
                }

                if (record.GetStatus() == NKikimrScheme::StatusAlreadyExists && item.State == EState::CreateChangefeed) {
                    // Reuse normal completion so progress and the final IMPORTED
                    // transition are persisted even when a reply was lost.
                    CompletedTxId = TTxId(record.GetTxId());
                    Self->TxIdToImport[CompletedTxId] = {importInfo->Id, itemIdx};
                    return OnNotifyResult(txc, ctx);
                }

                return CancelAndPersist(db, importInfo, itemIdx, record.GetReason(), "unhappy propose");
            }

            const auto associatedItem = std::pair{ importInfo->Id, itemIdx };
            const auto [route, inserted] = Self->TxIdToImport.try_emplace(txId, associatedItem);
            if (!inserted && route->second != associatedItem) {
                return CancelAndPersist(
                    db, importInfo, itemIdx, "destination belongs to another import",
                    "create destination failed");
            }
        }

        item.WaitTxId = txId;
        Self->PersistImportItemState(db, *importInfo, itemIdx);

        if (importInfo->State != EState::Waiting
            && item.State == EState::Transferring)
        {
            CancelTransferring(*importInfo, itemIdx);
            return;
        }

        if (item.State == EState::Done || item.State == EState::CreateSchemeObject) {
            UpdateItemDstPathId(db, *importInfo, itemIdx);
            for (auto childIdx : item.ChildItems) {
                UpdateItemDstPathId(db, *importInfo, childIdx);
            }
        }

        if (txId != InvalidTxId) {
            SubscribeTx(*importInfo, itemIdx);
        }

        const auto stateCounts = CountItemsByState(importInfo->Items);
        if (AllDone(stateCounts)) {
            importInfo->State = EState::Done;
            importInfo->EndTime = TAppData::TimeProvider->Now();
        }

        if (importInfo->State == EState::Cancellation) {
            TryFinishCancelledImport(db, *importInfo);
        }

        Self->PersistImportState(db, *importInfo);

        SendNotificationsIfFinished(importInfo);

        if (importInfo->IsFinished()) {
            AuditLogImportEnd(*importInfo.Get(), Self);
        }
    }

    void UpdateItemDstPathId(NIceDb::TNiceDb& db, TImportInfo& importInfo, ui32 itemIdx) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        auto& item = importInfo.Items.at(itemIdx);

        auto path = TPath::Resolve(item.DstPathName, Self);
        Y_ABORT_UNLESS(path);

        item.DstPathId = path.Base()->PathId;
        Self->PersistImportItemDstPathId(db, importInfo, itemIdx);
    }

    void OnCreateIndexResult(TTransactionContext& txc, const TActorContext&) {
        Y_ABORT_UNLESS(CreateIndexResult);
        const auto& record = CreateIndexResult->Get()->Record;

        YDB_LOG_DEBUG("TImport::TTxProgress: OnCreateIndexResult",
            {"txId", record.GetTxId()},
            {"status", record.GetStatus()},
        );
        YDB_LOG_TRACE("Message",
            {"message", record.ShortDebugString()},
        );

        auto txId = TTxId(record.GetTxId());
        if (!Self->TxIdToImport.contains(txId)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnCreateIndexResult received unknown txId",
                {"txId", txId},
            );
            return;
        }

        ui64 id;
        ui32 itemIdx;
        std::tie(id, itemIdx) = Self->TxIdToImport.at(txId);
        if (!Self->Imports.contains(id)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnCreateIndexResult received unknown id",
                {"id", id},
            );
            Self->TxIdToImport.erase(txId);
            return;
        }

        TImportInfo::TPtr importInfo = Self->Imports.at(id);
        NIceDb::TNiceDb db(txc.DB);

        Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
        auto& item = importInfo->Items.at(itemIdx);

        if (record.GetStatus() != Ydb::StatusIds::SUCCESS) {
            Self->TxIdToImport.erase(txId);
            txId = InvalidTxId;

            if (record.GetStatus() == Ydb::StatusIds::ALREADY_EXISTS) {
                if (item.State == EState::BuildIndexes) {
                    txId = GetActiveBuildIndexId(*importInfo, itemIdx);
                }
            }

            if (txId == InvalidTxId) {
                item.SubState = ESubState::AllocateTxId;
                item.Issue = GetIssues(record);
                Self->PersistImportItemState(db, *importInfo, itemIdx);

                if (importInfo->State != EState::Waiting) {
                    if (importInfo->State == EState::Cancellation &&
                        TryFinishCancelledImport(db, *importInfo))
                    {
                        SendNotificationsIfFinished(importInfo);
                        if (importInfo->IsFinished()) {
                            AuditLogImportEnd(*importInfo.Get(), Self);
                        }
                    }
                    return;
                }

                Cancel(db, *importInfo, itemIdx, "unhappy propose");
                Self->PersistImportState(db, *importInfo);
                Self->EraseEncryptionKey(db, *importInfo);

                return SendNotificationsIfFinished(importInfo);
            }

            Self->TxIdToImport[txId] = {importInfo->Id, itemIdx};
        }

        item.WaitTxId = txId;
        Self->PersistImportItemState(db, *importInfo, itemIdx);

        if (importInfo->State != EState::Waiting) {
            Self->TxIdToImport.erase(txId);
            CancelIndexBuilding(*importInfo, itemIdx);
            return;
        }

        SubscribeTx(*importInfo, itemIdx);
    }

    void OnNotifyResult(TTransactionContext& txc, const TActorContext& ctx) {
        Y_ABORT_UNLESS(CompletedTxId);
        YDB_LOG_DEBUG("TImport::TTxProgress: OnNotifyResult",
            {"txId", CompletedTxId},
        );

        const auto txId = CompletedTxId;
        if (!Self->TxIdToImport.contains(txId)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnNotifyResult received unknown txId",
                {"txId", txId},
            );
            return;
        }

        ui64 id;
        ui32 itemIdx;
        std::tie(id, itemIdx) = Self->TxIdToImport.at(txId);
        if (!Self->Imports.contains(id)) {
            YDB_LOG_ERROR("TImport::TTxProgress: OnNotifyResult received unknown id",
                {"id", id},
            );
            Self->TxIdToImport.erase(txId);
            return;
        }

        TImportInfo::TPtr importInfo = Self->Imports.at(id);

        Self->TxIdToImport.erase(txId);

        NIceDb::TNiceDb db(txc.DB);

        if (importInfo->State == EState::Cancellation) {
            // The import is being cancelled; this notification belongs to a policy-reset alter
            Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
            auto& item = importInfo->Items.at(itemIdx);
            if (item.State != EState::FinalizeImport) {
                if (TryFinishCancelledImport(db, *importInfo)) {
                    SendNotificationsIfFinished(importInfo);
                    if (importInfo->IsFinished()) {
                        AuditLogImportEnd(*importInfo.Get(), Self);
                    }
                }
                return;
            }
            item.WaitTxId = InvalidTxId;
            Self->PersistImportItemState(db, *importInfo, itemIdx);
            if (!GetImportItemPolicyResetTables(*importInfo, itemIdx).empty()) {
                // Some impl tables still need the policy restored: retry the alter
                AllocateTxId(*importInfo, itemIdx);
                return;
            }
            item.State = EState::Cancelled;
            Self->PersistImportItemState(db, *importInfo, itemIdx);
            if (TryFinishCancelledImport(db, *importInfo)) {
                SendNotificationsIfFinished(importInfo);
                if (importInfo->IsFinished()) {
                    AuditLogImportEnd(*importInfo.Get(), Self);
                }
            }
            return;
        }

        if (importInfo->State != EState::Waiting) {
            return;
        }

        Y_ABORT_UNLESS(itemIdx < importInfo->Items.size());
        auto& item = importInfo->Items.at(itemIdx);

        item.WaitTxId = InvalidTxId;
        Self->PersistImportItemState(db, *importInfo, itemIdx);

        switch (item.State) {
        case EState::DropPlaceholder:
            item.State = EState::CreateSchemeObject;
            AllocateTxId(*importInfo, itemIdx);
            break;

        case EState::FinalizeImport:
            // Completion is decided by the same pending-work check as the proposal: the alter only
            // counts as applied when nothing is left IMPORTING and no temporary policy is left
            if (GetImportItemTablesToFinalize(*importInfo, itemIdx).empty()) {
                FinishFinalizeImport(*importInfo, itemIdx, db);
            } else {
                AllocateTxId(*importInfo, itemIdx);
            }
            break;

        case EState::CreateSchemeObject:
            if (item.Metadata.IsDirectory()) {
                const auto dst = TPath::Resolve(item.DstPathName, Self);
                if (!CanReuseDirectory(dst, *importInfo) || dst.IsUnderOperation()
                    || (item.DstPathId && dst->PathId != item.DstPathId)) {
                    return CancelAndPersist(db, importInfo, itemIdx,
                        TStringBuilder() << "Directory changed during import: " << item.DstPathName, "invalid destination");
                }
                UpdateItemDstPathId(db, *importInfo, itemIdx);
                item.State = EState::Done;
                ResumePathChildren(importInfo, itemIdx, txc, ctx);
                break;
            }
            if (item.Kesus) {
                StartKesusRestore(db, importInfo, itemIdx);
                return;
            }
            if (IsCreatedByQuery(item)) {
                item.State = EState::Done;
                break;
            } else if (item.Topic) {
                item.State = EState::Done;
                break;
            }
            if (item.Table) {
                for (auto childIdx : item.ChildItems) {
                    Y_ABORT_UNLESS(childIdx < importInfo->Items.size());
                    auto& childItem = importInfo->Items.at(childIdx);

                    childItem.State = EState::Transferring;
                    Self->PersistImportItemState(db, *importInfo, childIdx);
                    AllocateTxId(*importInfo, childIdx);
                }
            } else {
                Y_ABORT("Create Scheme Object: schema objects are empty");
            }
            item.State = EState::Transferring;
            AllocateTxId(*importInfo, itemIdx);
            break;

        case EState::Transferring:
            item.WaitTxId = txId;
            if (const auto issue = GetIssues(item, txId)) {
                item.WaitTxId = InvalidTxId;
                item.Issue = *issue;
                Cancel(db, *importInfo, itemIdx, "issues during restore " + *issue);
                Self->EraseEncryptionKey(db, *importInfo);
            } else {
                item.WaitTxId = InvalidTxId;
                if (const auto error = GetChecksumIssue(*importInfo, item, txId)) {
                    item.State = EState::Cancelled;
                    CancelAndPersist(db, importInfo, itemIdx, error, "checksum validation failed");
                    if (importInfo->IsFinished()) {
                        AuditLogImportEnd(*importInfo.Get(), Self);
                    }
                    return;
                }
                ContinueAfterData(*importInfo, itemIdx);
            }
            break;

        case EState::BuildIndexes:
            if (const auto issue = GetIssues(TIndexBuildId(ui64(txId)))) {
                if (item.ReplicationConfig) {
                    return CancelAndPersist(db, importInfo, itemIdx, *issue, "replica index build failed");
                }
                // One unsuccessful index build must not fail the whole import: skip that index
                // and continue with the remaining ones. Nothing has to be cleaned up here - a
                // rejected build rolls back everything it created on its own.
                YDB_LOG_WARN("TImport::TTxProgress: skipping an index that failed to build",
                    {"info", importInfo->ToString()},
                    {"item", item.ToString(itemIdx)},
                    {"issue", *issue},
                );
                if (item.Issue) {
                    item.Issue += "\n";
                }
                item.Issue += *issue;
            }
            if (item.Table) {
                ++item.NextIndexIdx;
            }
            if (PrepareNextBuildableIndex(Self, item)) {
                AllocateTxId(*importInfo, itemIdx);
            } else if (item.NextChangefeedIdx < item.Changefeeds.changefeeds_size() &&
                       AppData()->FeatureFlags.GetEnableChangefeedsImport()) {
                item.State = EState::CreateChangefeed;
                AllocateTxId(*importInfo, itemIdx);
            } else {
                FinishImportItem(*importInfo, itemIdx);
            }
            break;

        case EState::CreateChangefeed:
            if (item.ChangefeedState == TImportInfo::TItem::EChangefeedState::CreateChangefeed) {
                item.ChangefeedState = TImportInfo::TItem::EChangefeedState::CreateConsumers;
                AllocateTxId(*importInfo, itemIdx);
            } else if (++item.NextChangefeedIdx < item.Changefeeds.GetChangefeeds().size()) {
                item.ChangefeedState = TImportInfo::TItem::EChangefeedState::CreateChangefeed;
                AllocateTxId(*importInfo, itemIdx);
            } else {
                FinishImportItem(*importInfo, itemIdx);
            }
            break;

        default:
            return SendNotificationsIfFinished(importInfo);
        }

        PersistImportProgressAndNotify(importInfo, itemIdx, db, ctx);
    }

    void PersistImportProgressAndNotify(
        const TImportInfo::TPtr& importInfo,
        ui32 itemIdx,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx)
    {
        if (importInfo->Items.at(itemIdx).State == EState::Done) {
            // The base table is marked as imported only when all its impl tables are imported.
            KickParentFinalize(*importInfo, itemIdx, db);
        }

        const auto stateCounts = CountItemsByState(importInfo->Items);
        if (AllDone(stateCounts)) {
            importInfo->State = EState::Done;
            importInfo->EndTime = TAppData::TimeProvider->Now();
        } else if (AllDoneOrWaiting(stateCounts)) {
            RetrySchemeObjectsCreation(*importInfo, db, ctx);
        }

        Self->PersistImportItemState(db, *importInfo, itemIdx);
        Self->PersistImportState(db, *importInfo);

        SendNotificationsIfFinished(importInfo);

        if (importInfo->IsFinished()) {
            Self->EraseEncryptionKey(db, *importInfo);
            AuditLogImportEnd(*importInfo.Get(), Self);
        }
    }

}; // TTxProgress

ITransaction* TSchemeShard::CreateTxCreateImport(TEvImport::TEvCreateImportRequest::TPtr& ev) {
    return new TImport::TTxCreate(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressImport(ui64 id, const TMaybe<ui32>& itemIdx) {
    return new TImport::TTxProgress(this, id, itemIdx);
}

ITransaction* TSchemeShard::CreateTxProgressImport(TEvPrivate::TEvImportSchemeReady::TPtr& ev) {
    return new TImport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressImport(TEvPrivate::TEvImportSchemaMappingReady::TPtr& ev) {
    return new TImport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressImport(TEvPrivate::TEvImportSchemeQueryResult::TPtr& ev) {
    return new TImport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressImport(TEvPrivate::TEvImportKesusResult::TPtr& ev) {
    return new TImport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressImport(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev) {
    return new TImport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressImport(TEvSchemeShard::TEvModifySchemeTransactionResult::TPtr& ev) {
    return new TImport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressImport(TEvIndexBuilder::TEvCreateResponse::TPtr& ev) {
    return new TImport::TTxProgress(this, ev);
}

ITransaction* TSchemeShard::CreateTxProgressImport(TTxId completedTxId) {
    return new TImport::TTxProgress(this, completedTxId);
}

} // NSchemeShard
} // NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
