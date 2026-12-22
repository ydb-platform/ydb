#include "schemeshard_import_getters.h"

#include "schemeshard_import_helpers.h"
#include "schemeshard_private.h"
#include "schemeshard_xxport__helpers.h"

#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/fields_wrappers.h>
#include <ydb/core/backup/common/index_metadata_scheme.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/backup/common/omit_backup.h>
#include <ydb/core/backup/regexp/regexp.h>
#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/kesus/tablet/quoter_resource_tree.h>
#include <ydb/core/kesus/tablet/semaphore_limits.h>
#include <ydb/core/kqp/common/column_expression_validation/client.h>
#include <ydb/core/wrappers/retry_policy.h>
#include <ydb/core/wrappers/s3_storage_config.h>
#include <ydb/core/wrappers/s3_wrapper.h>
#include <ydb/core/ydb_convert/kesus_description.h>
#include <ydb/core/ydb_convert/table_description.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/backup/proto/proto.h>
#include <ydb/public/api/protos/ydb_coordination.pb.h>
#include <ydb/public/api/protos/ydb_import.pb.h>
#include <ydb/public/api/protos/ydb_rate_limiter.pb.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/hash_set.h>
#include <util/stream/file.h>
#include <util/system/fs.h>
#include <util/folder/path.h>
#include <util/string/subst.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::IMPORT

namespace NKikimr {
namespace NSchemeShard {

using namespace NWrappers;

using namespace Aws::Auth;
using namespace Aws::Client;
using namespace Aws::S3;
using namespace Aws;

static constexpr TDuration MaxDelay = TDuration::Minutes(10);

struct TGetterSettings {
    NWrappers::IExternalStorageConfig::TPtr ExternalStorageConfig;
    ui32 Retries;
    TMaybe<NBackup::TEncryptionKey> Key;
    TMaybe<NBackup::TEncryptionIV> IV;
    TStringBuf LogPrefix = "s3"sv;

    static TGetterSettings FromImportInfo(const TImportInfo::TPtr& importInfo, TMaybe<NBackup::TEncryptionIV> iv) {
        TGetterSettings settings;
        std::visit([&settings, &iv](const auto& s) {
            using TSettings = std::decay_t<decltype(s)>;
            settings.ExternalStorageConfig = NWrappers::IExternalStorageConfig::Construct(AppData()->AwsClientConfig, s);
            settings.Retries = s.number_of_retries();
            if (s.has_encryption_settings()) {
                settings.Key = NBackup::TEncryptionKey(s.encryption_settings().symmetric_key().key());
            }
            settings.IV = std::move(iv);
            settings.LogPrefix = NBackup::NFieldsWrappers::GetStorageName<TSettings>();
        }, importInfo->Settings);
        return settings;
    }

    static TGetterSettings FromRequest(const TEvImport::TEvListObjectsInS3ExportRequest::TPtr& ev) {
        TGetterSettings settings;
        settings.ExternalStorageConfig.reset(new NWrappers::NExternalStorage::TS3ExternalStorageConfig(
            AppData()->AwsClientConfig,
            ev->Get()->Record.settings()));
        settings.Retries = ev->Get()->Record.settings().number_of_retries();
        if (ev->Get()->Record.settings().has_encryption_settings()) {
            settings.Key = NBackup::TEncryptionKey(ev->Get()->Record.settings().encryption_settings().symmetric_key().key());
        }
        return settings;
    }
};

template <class TDerived>
class TGetterFromS3 : public TActorBootstrapped<TDerived> {
protected:
    explicit TGetterFromS3(TGetterSettings&& settings)
        : ExternalStorageConfig(std::move(settings.ExternalStorageConfig))
        , Key(std::move(settings.Key))
        , IV(std::move(settings.IV))
        , Retries(settings.Retries)
        , StoragePrefix(settings.LogPrefix)
    {
    }

    void HeadObject(const TString& key, bool autoAddEncSuffix = true) {
        CurrentRequestKey = GetKey(key, autoAddEncSuffix);
        auto request = Model::HeadObjectRequest()
            .WithKey(CurrentRequestKey);

        this->Send(Client, new TEvExternalStorage::TEvHeadObjectRequest(request));
    }

    void GetObject(const TString& key, const std::pair<ui64, ui64>& range, bool autoAddEncSuffix = true) {
        CurrentRequestKey = GetKey(key, autoAddEncSuffix);
        auto request = Model::GetObjectRequest()
            .WithKey(CurrentRequestKey)
            .WithRange(TStringBuilder() << "bytes=" << range.first << "-" << range.second);

        this->Send(Client, new TEvExternalStorage::TEvGetObjectRequest(request));
    }

    void GetObject(const TString& key, ui64 contentLength, bool autoAddEncSuffix = true) {
        GetObject(key, std::make_pair(0, contentLength - 1), autoAddEncSuffix);
    }

    void ListObjects(const TString& prefix) {
        auto request = Model::ListObjectsRequest()
            .WithPrefix(prefix);

        this->Send(Client, new TEvExternalStorage::TEvListObjectsRequest(request));
    }

    void Download(const TString& key, bool autoAddEncSuffix = true) {
        CreateClient();
        HeadObject(key, autoAddEncSuffix);
    }

    void CreateClient() {
        if (Client) {
            this->Send(Client, new TEvents::TEvPoisonPill());
        }
        Client = this->RegisterWithSameMailbox(CreateStorageWrapper(ExternalStorageConfig->ConstructStorageOperator()));
    }

    void PassAway() override {
        this->Send(Client, new TEvents::TEvPoisonPill());
        TActorBootstrapped<TDerived>::PassAway();
    }

    TString GetKey(TString key, bool autoAddEncSuffix = true) {
        if (autoAddEncSuffix && Key) {
            key += ".enc";
        }
        return key;
    }

    template <typename TResult>
    bool CheckResult(const TResult& result, const TStringBuf marker) {
        if (result.IsSuccess()) {
            return true;
        }

        YDB_LOG_ERROR("Error at '" << marker << "'",
            {"self", this->SelfId()},
            {"key", CurrentRequestKey},
            {"error", result},
        );
        MaybeRetry(result.GetError(), IsNoSuchKeyError(result));

        return false;
    }

    void MaybeRetry(const Aws::S3::S3Error& error, bool missingKey) {
        const auto shouldRetry = NWrappers::ShouldRetry(error);
        if (Attempt < Retries && shouldRetry) {
            Delay = Min(Delay * ++Attempt, MaxDelay);
            this->Schedule(Delay, new TEvents::TEvWakeup());
        } else {
            const TString message = TStringBuilder()
                << CurrentRequestKey << ": " << StoragePrefix << " error: " << error;
            if (missingKey && !shouldRetry) {
                ReplyInvalidBackup(message);
            } else {
                Reply(
                    shouldRetry ? Ydb::StatusIds::EXTERNAL_ERROR : Ydb::StatusIds::BAD_REQUEST,
                    message);
            }
        }
    }

    template <typename TResult>
    bool IsNoSuchKeyError(const TResult& result) {
        if (result.IsSuccess()) {
            return false;
        }
        const auto& err = result.GetError();
        if (err.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY) {
            return true;
        }
        if (err.GetErrorType() == Aws::S3::S3Errors::RESOURCE_NOT_FOUND) {
            return true;
        }
        if (err.GetExceptionName() == "NoSuchKey") {
            return true;
        }
        return false;
    }

    void ResetRetries() {
        Attempt = 0;
    }

    // If export is encrypted, decrypts and gets export IV,
    // else returns true
    bool MaybeDecryptAndSaveIV(const TString& content, TString& result) {
        if (Key) {
            try {
                auto [buffer, iv] = NBackup::TEncryptedFileDeserializer::DecryptFullFile(*Key, TBuffer(content.data(), content.size()));
                IV = iv;
                result.assign(buffer.Data(), buffer.Size());
                return true;
            } catch (const std::exception& ex) {
                Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << CurrentRequestKey << ": " << ex.what());
                return false;
            }
        }
        result = content;
        return true;
    }

    bool MaybeDecrypt(const TString& content, TString& result, NBackup::EBackupFileType fileType, ui32 shardNumber = 0) {
        return MaybeDecryptWithIV(content, result, fileType, IV, shardNumber);
    }

    bool MaybeDecryptWithIV(const TString& content, TString& result, NBackup::EBackupFileType fileType,
            const TMaybe<NBackup::TEncryptionIV>& itemIV, ui32 shardNumber = 0) {
        if (Key && itemIV) {
            try {
                NBackup::TEncryptionIV expectedIV = NBackup::TEncryptionIV::Combine(*itemIV, fileType, 0 /* backupItemNumber: already combined */, shardNumber);
                auto buffer = NBackup::TEncryptedFileDeserializer::DecryptFullFile(*Key, expectedIV, TBuffer(content.data(), content.size()));
                result.assign(buffer.Data(), buffer.Size());
                return true;
            } catch (const std::exception& ex) {
                ReplyInvalidBackup(TStringBuilder() << CurrentRequestKey << ": " << ex.what());
                return false;
            }
        }
        result = content;
        return true;
    }

    virtual void Reply(Ydb::StatusIds::StatusCode statusCode = Ydb::StatusIds::SUCCESS, const TString& error = TString()) = 0;

    virtual void ReplyInvalidBackup(const TString& error) {
        Reply(Ydb::StatusIds::BAD_REQUEST, error);
    }

    void HandleChecksum(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleChecksum TEvExternalStorage::TEvHeadObjectResponse",
            {"self", this->SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(NBackup::ChecksumKey(CurrentObjectKey), result.GetResult().GetContentLength(), false);
    }

    void HandleChecksum(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleChecksum TEvExternalStorage::TEvGetObjectResponse",
            {"self", this->SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString expectedChecksum = msg.Body.substr(0, msg.Body.find(' '));
        if (expectedChecksum != CurrentObjectChecksum) {
            return ReplyInvalidBackup(
                TStringBuilder()
                    << "Checksum mismatch for " << CurrentObjectKey
                    << " expected# " << expectedChecksum
                    << ", got# " << CurrentObjectChecksum);
        }

        ChecksumValidatedCallback();
    }

    void DownloadChecksum() {
        Download(NBackup::ChecksumKey(CurrentObjectKey), false);
    }

    void StartValidatingChecksum(const TString& key, const TString& object, std::function<void()> checksumValidatedCallback) {
        CurrentObjectKey = key;
        CurrentObjectChecksum = NBackup::ComputeChecksum(object);
        ChecksumValidatedCallback = checksumValidatedCallback;

        ResetRetries();
        DownloadChecksum();
        this->Become(&TGetterFromS3<TDerived>::StateDownloadChecksum);
    }

    STATEFN(StateDownloadChecksum) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleChecksum);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleChecksum);

            sFunc(TEvents::TEvWakeup, DownloadChecksum);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

protected:
    NWrappers::IExternalStorageConfig::TPtr ExternalStorageConfig;
    TActorId Client;
    TMaybe<NBackup::TEncryptionKey> Key;
    TMaybe<NBackup::TEncryptionIV> IV;

    const ui32 Retries;
    ui32 Attempt = 0;

    TDuration Delay = TDuration::Minutes(1);

    TString CurrentObjectChecksum;
    TString CurrentObjectKey;
    TString CurrentRequestKey;
    std::function<void()> ChecksumValidatedCallback;

    const TStringBuf StoragePrefix;
};

static bool IsCurrentSchemeGetter(const TImportInfo& importInfo, ui32 itemIdx, const TActorId& getter) {
    return importInfo.State == TImportInfo::EState::Waiting
        && importInfo.Items.at(itemIdx).SchemeGetter == getter;
}

// Runs on the SchemeShard mailbox so validation and import state changes are serialized.
class TImportColumnExpressionValidation : public TActorBootstrapped<TImportColumnExpressionValidation> {
    using TValidationClient = NKqp::TColumnExpressionValidationClient;

    struct TEvAttemptTimeout : TEventLocal<TEvAttemptTimeout, EventSpaceBegin(TEvents::ES_PRIVATE) + 1> {
        explicit TEvAttemptTimeout(ui64 cookie)
            : Cookie(cookie)
        {}

        const ui64 Cookie;
    };

    static constexpr auto ValidationTimeout = TDuration::Minutes(3);
    static constexpr auto RetryDelay = TDuration::Seconds(3);

public:
    struct TEvResult : TEventLocal<TEvResult, EventSpaceBegin(TEvents::ES_PRIVATE)> {
        TEvResult(Ydb::StatusIds::StatusCode status, TString error, NKikimrSchemeOp::TTableDescription columns)
            : Status(status)
            , Error(std::move(error))
            , Columns(std::move(columns))
        {}

        const Ydb::StatusIds::StatusCode Status;
        const TString Error;
        NKikimrSchemeOp::TTableDescription Columns;
    };

    TImportColumnExpressionValidation(TActorId replyTo, TImportInfo::TPtr importInfo, ui32 itemIdx,
        TString database, std::weak_ptr<TImportSchemeGetterContext> getterContext)
        : ReplyTo(replyTo)
        , ImportInfo(std::move(importInfo))
        , ItemIdx(itemIdx)
        , Database(std::move(database))
        , GetterContext(std::move(getterContext))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        StartAttempt();
    }

    void PassAway() override {
        Validation.Stop(TActivationContext::AsActorContext());
        if (auto context = GetterContext.lock()) {
            if (const auto next = context->ReleaseValidation(ValidationSlot)) {
                Send(next, new TEvents::TEvWakeup());
            }
        }
        TActorBootstrapped<TThis>::PassAway();
    }

private:
    std::shared_ptr<TImportSchemeGetterContext> CheckOwner() {
        auto context = GetterContext.lock();
        if (!context || !IsCurrentSchemeGetter(*ImportInfo, ItemIdx, ReplyTo)) {
            Finish(Ydb::StatusIds::CANCELLED);
            return {};
        }
        if (!context->CheckDatabase(ImportInfo->DomainPathId)) {
            Finish(Ydb::StatusIds::SCHEME_ERROR, "Import database no longer exists");
            return {};
        }
        return context;
    }

    void StartAttempt() {
        if (Validation.IsActive()) {
            return;
        }
        const auto context = CheckOwner();
        if (!context || !context->AcquireValidation(ValidationSlot, SelfId())) {
            return;
        }

        const auto& table = *ImportInfo->Items.at(ItemIdx).Table;
        NKikimrSchemeOp::TTableDescription schema;
        Ydb::StatusIds::StatusCode status;
        TString error;
        if (!FillColumnsForExpressionValidation(schema, table.columns(), status, error)) {
            return Finish(status, std::move(error));
        }

        const auto now = TActivationContext::Now();
        if (!Deadline) {
            Deadline = now + ValidationTimeout;
        }
        if (now >= Deadline) {
            return Finish(Ydb::StatusIds::TIMEOUT, "Column expression validation ran out of time");
        }

        const auto attemptDeadline = Min(Deadline, now + TDuration::Minutes(1));
        const auto cookie = ++AttemptCookie;
        Schedule(attemptDeadline - now, new TEvAttemptTimeout(cookie));

        using EMode = TValidationClient::ERouteMode;
        const auto mode = std::exchange(ForceBoardLookupOnRetry, false) ? EMode::BoardOnly : EMode::PreferLocal;
        const auto& ctx = TActivationContext::AsActorContext();
        HandleStep(ctx, Validation.Begin(ctx, {Database, attemptDeadline, cookie, mode}, schema));
    }

    void HandleAttemptTimeout(TEvAttemptTimeout::TPtr& ev) {
        const auto& ctx = TActivationContext::AsActorContext();
        HandleStep(ctx, Validation.OnTimeout(ctx, ev->Get()->Cookie));
    }

    void HandleStep(const TActorContext& ctx, TValidationClient::TStep step) {
        if (std::holds_alternative<TValidationClient::TReadyToSend>(step)) {
            if (!CheckOwner()) {
                return;
            }
            step = Validation.Dispatch(ctx);
        }

        if (auto* failure = std::get_if<TValidationClient::TFailure>(&step)) {
            if (!CheckOwner()) {
                return;
            }
            const auto error = failure->Kind == TValidationClient::EFailure::EmptyBoard
                ? TString("No KQP node found for import database") : failure->GetErrorMessage();
            if (!NKqp::IsRetryableColumnExpressionValidationStatus(failure->Status)) {
                return Finish(failure->Status, error);
            }
            if (TActivationContext::Now() + RetryDelay < Deadline) {
                ForceBoardLookupOnRetry = failure->IsLocalKqpUnavailable();
                Schedule(RetryDelay, new TEvents::TEvWakeup());
                return;
            }
            return Finish(failure->Status, TStringBuilder() << "Column expression validation ran out of time: " << error);
        }

        if (auto* success = std::get_if<TValidationClient::TSuccess>(&step)) {
            if (CheckOwner()) {
                Finish(Ydb::StatusIds::SUCCESS, {}, std::move(success->Columns));
            }
        }
    }

    STATEFN(StateWork) {
        const auto& ctx = TActivationContext::AsActorContext();
        auto step = Validation.Handle(ctx, *ev);
        if (!std::holds_alternative<TValidationClient::TNotHandled>(step)) {
            return HandleStep(ctx, std::move(step));
        }

        switch (ev->GetTypeRewrite()) {
            hFunc(TEvAttemptTimeout, HandleAttemptTimeout);
            sFunc(TEvents::TEvWakeup, StartAttempt);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    void Finish(Ydb::StatusIds::StatusCode status, TString error = {}, NKikimrSchemeOp::TTableDescription columns = {}) {
        Send(ReplyTo, new TEvResult(status, std::move(error), std::move(columns)));
        PassAway();
    }

    const TActorId ReplyTo;
    const TImportInfo::TPtr ImportInfo;
    const ui32 ItemIdx;
    const TString Database;
    const std::weak_ptr<TImportSchemeGetterContext> GetterContext;
    TImportSchemeGetterContext::TValidationSlot ValidationSlot;
    TValidationClient Validation;
    TInstant Deadline;
    ui64 AttemptCookie = 0;
    bool ForceBoardLookupOnRetry = false;
};

// Downloads scheme-related objects from backup storage.
class TSchemeGetter: public TGetterFromS3<TSchemeGetter> {
    static TString GetItemSource(const TImportInfo& importInfo, ui32 itemIdx) {
        TString srcPrefix = importInfo.GetItemSrcPrefix(itemIdx);

        // Absolute path in the prefix is possible if the backup with SchemaMapping
        if (importInfo.Kind == TImportInfo::EKind::FS) {
            if (!srcPrefix.empty() && srcPrefix[0] != '/') {
                srcPrefix = CanonizePath(TStringBuilder() << importInfo.GetFsSettings().base_path() << "/" << srcPrefix);
            } else if (srcPrefix.empty()) {
                srcPrefix = importInfo.GetFsSettings().base_path();
            }
        }

        return srcPrefix;
    }

    static TString SchemeKeyFromSettings(const TImportInfo& importInfo, ui32 itemIdx, TStringBuf filename) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        return TStringBuilder() << GetItemSource(importInfo, itemIdx) << '/' << filename;
    }

    TString IndexFileKey(const NBackup::TIndexMetadata& index, TStringBuf fileName) const {
        return TStringBuilder()
            << GetItemSource(*ImportInfo, ItemIdx)
            << '/'
            << index.ExportPrefix
            << '/'
            << fileName;
    }

    static TString ChangefeedDescriptionKeyFromSettings(const TImportInfo& importInfo, ui32 itemIdx, const TString& changefeedPrefix) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        return TStringBuilder() << GetItemSource(importInfo, itemIdx) << "/" << changefeedPrefix << "/changefeed_description.pb";
    }

    static TString TopicDescriptionKeyFromSettings(const TImportInfo& importInfo, ui32 itemIdx, const TString& changefeedPrefix) {
        Y_ABORT_UNLESS(itemIdx < importInfo.Items.size());
        return TStringBuilder() << GetItemSource(importInfo, itemIdx) << "/" << changefeedPrefix << "/topic_description.pb";
    }

    TString CurrentMaterializedIndexSchemeKey() const {
        Y_ABORT_UNLESS(IndexCheckedMaterializedIndexImplTable < IndexImplTablePrefixes.size());
        return IndexFileKey(
            IndexImplTablePrefixes[IndexCheckedMaterializedIndexImplTable], "scheme.pb");
    }

    TString CurrentTableFileKey(TStringBuf fileName) const {
        if (DownloadingIndexMetadataIdx) {
            const auto& indexes = ImportInfo->Items.at(ItemIdx).MaterializedIndexes;
            return IndexFileKey(indexes.at(*DownloadingIndexMetadataIdx).Index, fileName);
        }
        return SchemeKeyFromSettings(*ImportInfo, ItemIdx, fileName);
    }

    const TMaybe<NBackup::TEncryptionIV>& CurrentTableIV() const {
        if (DownloadingIndexMetadataIdx) {
            const auto& indexes = ImportInfo->Items.at(ItemIdx).MaterializedIndexes;
            return indexes.at(*DownloadingIndexMetadataIdx).Index.IV;
        }
        return IV;
    }

    NBackup::TMetadata& CurrentMetadata() {
        auto& item = ImportInfo->Items.at(ItemIdx);
        return DownloadingIndexMetadataIdx
            ? item.MaterializedIndexes.at(*DownloadingIndexMetadataIdx).Metadata
            : item.Metadata;
    }

    void ValidateFileAndContinue(
        const TString& key,
        const TString& content,
        std::function<void()> nextStep)
    {
        if (NeedValidateChecksums || ImportInfo->ShouldValidateFileChecksum(CurrentMetadata())) {
            StartValidatingChecksum(key, content, std::move(nextStep));
        } else {
            nextStep();
        }
    }

    TString CurrentChangefeedDescriptionKey() const {
        Y_ABORT_UNLESS(IndexDownloadedChangefeed < ChangefeedsPrefixes.size());
        return ChangefeedDescriptionKeyFromSettings(*ImportInfo, ItemIdx,
            ChangefeedsPrefixes[IndexDownloadedChangefeed]);
    }

    TString CurrentTopicDescriptionKey() const {
        Y_ABORT_UNLESS(IndexDownloadedChangefeed < ChangefeedsPrefixes.size());
        return TopicDescriptionKeyFromSettings(*ImportInfo, ItemIdx,
            ChangefeedsPrefixes[IndexDownloadedChangefeed]);
    }

    static bool IsView(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::CreateView().FileName);
    }

    static bool IsTable(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::TableScheme().FileName);
    }

    static bool IsTopic(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::CreateTopic().FileName);
    }

    static bool IsKesus(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::CreateCoordinationNode().FileName);
    }

    static bool IsReplication(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::CreateAsyncReplication().FileName);
    }

    static bool IsTransfer(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::CreateTransfer().FileName);
    }

    static bool IsExternalDataSource(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::CreateExternalDataSource().FileName);
    }

    static bool IsExternalTable(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::CreateExternalTable().FileName);
    }

    static bool IsSysView(TStringBuf schemeKey) {
        return schemeKey.EndsWith(NYdb::NDump::NFiles::SystemView().FileName);
    }

    static bool IsCreatedByQuery(TStringBuf schemeKey) {
        return IsView(schemeKey)
            || IsReplication(schemeKey)
            || IsTransfer(schemeKey)
            || IsExternalDataSource(schemeKey)
            || IsExternalTable(schemeKey);
    }

    static bool NoObjectFound(Aws::S3::S3Errors errorType) {
        return errorType == S3Errors::RESOURCE_NOT_FOUND || errorType == S3Errors::NO_SUCH_KEY;
    }

    void HandleMetadata(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleMetadata TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(CurrentTableFileKey("metadata.json"), result.GetResult().GetContentLength());
    }

    bool CheckAvailableInImport(NKikimrSchemeOp::EPathType pathType) {
        switch (pathType) {
            case NKikimrSchemeOp::EPathTypeView:
                return AppData()->FeatureFlags.GetEnableViewExport();
            case NKikimrSchemeOp::EPathTypeColumnTable:
                return AppData()->FeatureFlags.GetEnableColumnTablesBackup();
            case NKikimrSchemeOp::EPathTypeReplication:
                return AppData()->Icb->BackupControls.S3Controls.EnableAsyncReplicationImport.AtomicLoad()->Get();
            case NKikimrSchemeOp::EPathTypeTransfer:
                return AppData()->Icb->BackupControls.S3Controls.EnableTransferImport.AtomicLoad()->Get();
            case NKikimrSchemeOp::EPathTypeExternalDataSource:
                return AppData()->Icb->BackupControls.S3Controls.EnableExternalDataSourceImport.AtomicLoad()->Get();
            case NKikimrSchemeOp::EPathTypeExternalTable:
                return AppData()->Icb->BackupControls.S3Controls.EnableExternalTableImport.AtomicLoad()->Get();
            case NKikimrSchemeOp::EPathTypeSysView:
                return AppData()->Icb->BackupControls.S3Controls.EnableSysViewPermissionsImport.AtomicLoad()->Get();
            case NKikimrSchemeOp::EPathTypeKesus:
                return AppData()->Icb->BackupControls.S3Controls.EnableKesusImport.AtomicLoad()->Get();
            case NKikimrSchemeOp::EPathTypePersQueueGroup:
            case NKikimrSchemeOp::EPathTypeTable:
                return true;
            default:
                return false;
        }
    }

    void HeadNextScheme() {
        while (++SchemePropertiesIdx < GetXxportProperties().size()) {
            const auto& properties = GetXxportProperties()[SchemePropertiesIdx];
            YDB_LOG_DEBUG("HeadNextScheme",
                {"self", SelfId()},
                {"fileName", properties.FileName},
            );
            if (!CheckAvailableInImport(properties.PathType)) {
                YDB_LOG_DEBUG(TStringBuilder() << properties.FileName << " not available in imports");
                continue;
            }

            SchemeKey = SchemeKeyFromSettings(*ImportInfo, ItemIdx, properties.FileName);
            SchemeFileType = properties.FileType;
            return HeadObject(SchemeKey);
        }

        return Reply(Ydb::StatusIds::BAD_REQUEST,
            TStringBuilder() << SchemeKey << ": unsupported scheme object type");
    }

    void HandleScheme(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleScheme TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (NoObjectFound(result.GetError().GetErrorType())) {
            HeadNextScheme();
            return;
        }

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(SchemeKey, result.GetResult().GetContentLength());
    }

    void HandlePermissions(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandlePermissions TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (NoObjectFound(result.GetError().GetErrorType())) {
            Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
            auto& item = ImportInfo->Items.at(ItemIdx);
            if (!item.Metadata.HasEnablePermissions()) {
                return StartDownloadingAdditionalObjects(); // permissions are optional if we don't know if they were created during export
            } else {
                return Reply(Ydb::StatusIds::BAD_REQUEST,
                    TStringBuilder() << PermissionsKey << ": no permissions file found");
            }
            return;
        } else if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(PermissionsKey, result.GetResult().GetContentLength());
    }

    void HandleIndex(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleIndex TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        const bool canSkip = IndexPopulationMode != Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT;
        auto skipIndex = [&]() {
            Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
            auto& item = ImportInfo->Items.at(ItemIdx);
            const TString name(TStringBuf(IndexImplTablePrefixes.at(IndexCheckedMaterializedIndexImplTable).ImplTablePrefix).Before('/'));
            IndexesToRebuild.insert(name);
            EraseIf(item.MaterializedIndexes, [&](const auto& entry) {
                return TStringBuf(entry.Index.ImplTablePrefix).Before('/') == name;
            });
            DownloadMaterializedIndexes();
        };

        if (NoObjectFound(result.GetError().GetErrorType())) {
            if (canSkip) {
                return skipIndex();
            }
            return Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << CurrentMaterializedIndexSchemeKey()
                    << ": materialized index data is missing from the backup. IMPORT mode requires exported index data. "
                    << "Use BUILD or AUTO to rebuild indexes from table data, or export with include_index_data=true");
        } else if (!CheckResult(result, "HeadObject")) {
            return;
        }

        Y_ABORT_UNLESS(IndexCheckedMaterializedIndexImplTable < IndexImplTablePrefixes.size());
        if (Key && !IndexImplTablePrefixes[IndexCheckedMaterializedIndexImplTable].IV) {
            // Index data cannot be decrypted without its IV
            if (canSkip) {
                YDB_LOG_NOTICE("No index IV in schema mapping, index will be rebuilt",
                    {"self", SelfId()},
                    {"key", CurrentMaterializedIndexSchemeKey()},
                );
                return skipIndex();
            }
            return Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << CurrentMaterializedIndexSchemeKey() << ": no index IV in schema mapping");
        }

        GetObject(CurrentMaterializedIndexSchemeKey(), result.GetResult().GetContentLength());
    }

    void HandleChangefeed(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleChangefeed TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(CurrentChangefeedDescriptionKey(), result.GetResult().GetContentLength());
    }

    void HandleTopic(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleTopic TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(CurrentTopicDescriptionKey(), result.GetResult().GetContentLength());
    }

    void HandleMetadata(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleMetadata TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content;
        if (!MaybeDecryptWithIV(
                msg.Body, content, NBackup::EBackupFileType::Metadata, CurrentTableIV()))
        {
            return;
        }

        const TString key = CurrentTableFileKey("metadata.json");
        auto& metadata = CurrentMetadata();

        YDB_LOG_TRACE("Trying to parse metadata",
            {"self", SelfId()},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );
        try {
            metadata = NBackup::TMetadata::Deserialize(content);
        } catch (const std::exception& e) {
            return ReplyInvalidBackup(
                TStringBuilder() << key << ": failed to parse metadata: " << e.what());
        }

        const auto& checksumParseError = metadata.GetTableChecksumParseError();
        if (ImportInfo->ShouldValidateTableChecksum() && checksumParseError) {
            return ReplyInvalidBackup(
                TStringBuilder() << key << ": failed to parse metadata: " << checksumParseError);
        }

        if (!DownloadingIndexMetadataIdx) {
            NeedValidateChecksums = ImportInfo->ShouldValidateFileChecksum(metadata);
            if (metadata.HasEnablePermissions() && !metadata.GetEnablePermissions()) {
                NeedDownloadPermissions = false;
            }
        }

        auto nextStep = [this, downloadChecksum = metadata.IsTableChecksumEnabled()] {
            if (!DownloadingIndexMetadataIdx) {
                StartDownloadingScheme();
            } else if (downloadChecksum) {
                StartDownloadingTableChecksum();
            } else {
                ContinueAfterIndexMetadata();
            }
        };

        ValidateFileAndContinue(key, content, nextStep);
    }

    void HandleScheme(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleScheme TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content;
        if (!MaybeDecrypt(msg.Body, content, SchemeFileType)) {
            return;
        }

        Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
        auto& item = ImportInfo->Items.at(ItemIdx);

        YDB_LOG_TRACE("Trying to parse scheme",
            {"self", SelfId()},
            {"itemIdx", ItemIdx},
            {"schemeKey", SchemeKey},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        if (IsCreatedByQuery(SchemeKey)) {
            item.CreationQuery = content;
        } else if (IsKesus(SchemeKey)) {
            Ydb::Coordination::CreateNodeRequest request;
            if (!NYdb::NBackup::ParseProto(content, request)) {
                return Reply(Ydb::StatusIds::BAD_REQUEST,
                    TStringBuilder() << SchemeKey << ": cannot parse coordination node scheme");
            }
            request.clear_path();
            request.mutable_config()->clear_path();
            item.Kesus.ConstructInPlace();
            *item.Kesus->mutable_node() = std::move(request);
        } else if (IsTopic(SchemeKey)) {
            Ydb::Topic::CreateTopicRequest request;
            if (!NYdb::NBackup::ParseProto(content, request)) {
                return Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << SchemeKey << ": cannot parse topic scheme");
            }
            item.Topic = request;
        } else if (IsSysView(SchemeKey)) {
            Ydb::Table::DescribeSystemViewResult sysView;
            if (!NYdb::NBackup::ParseProto(content, sysView)) {
                return Reply(Ydb::StatusIds::BAD_REQUEST,
                    TStringBuilder() << SchemeKey << ": cannot parse system view description");
            }
            item.SysView = sysView;
        } else if (IsTable(SchemeKey)) {
            Ydb::Table::CreateTableRequest request;
            if (!NYdb::NBackup::ParseProto(content, request)) {
                return Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << SchemeKey << ": cannot parse scheme");
            }
            item.Table = request;
        } else {
            return Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << SchemeKey << ": unsupported scheme object type");
        }

        auto nextStep = [this]() {
            const auto& item = ImportInfo->Items.at(ItemIdx);
            if (item.ParentIdx == Max<ui32>()
                && item.Table
                && item.Table->store_type() != Ydb::Table::STORE_TYPE_COLUMN
                && ImportInfo->ShouldValidateTableChecksum()
                && item.Metadata.IsTableChecksumEnabled())
            {
                StartDownloadingTableChecksum();
            } else {
                ValidateColumnExpressions();
            }
        };

        ValidateFileAndContinue(SchemeKey, content, nextStep);
    }

    void DownloadTableChecksum() {
        if (TableChecksumSize) {
            GetObject(TableChecksumKey, *TableChecksumSize);
        } else {
            HeadObject(TableChecksumKey);
        }
    }

    void HandleTableChecksum(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        constexpr i64 MaxTableChecksumSize = 1024;

        const auto& result = ev->Get()->Result;
        if (IsNoSuchKeyError(result)
            && (!DownloadingIndexMetadataIdx || !NWrappers::ShouldRetry(result.GetError())))
        {
            return ReplyInvalidBackup(TableChecksumKey + ": missing table checksum file");
        }
        if (!CheckResult(result, "HeadObject")) {
            return;
        }
        const auto size = result.GetResult().GetContentLength();
        if (size <= 0) {
            return ReplyInvalidBackup(TableChecksumKey + ": empty table checksum file");
        }
        if (size > MaxTableChecksumSize) {
            return ReplyInvalidBackup(TableChecksumKey + ": table checksum file is too large");
        }
        TableChecksumSize = size;
        DownloadTableChecksum();
    }

    void HandleTableChecksum(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        if (!CheckResult(msg.Result, "GetObject")) {
            return;
        }
        TString content;
        if (!MaybeDecryptWithIV(
                msg.Body, content, NBackup::EBackupFileType::TableChecksum, CurrentTableIV()))
        {
            return;
        }
        auto& metadata = CurrentMetadata();
        try {
            metadata.SetTableChecksum(NBackup::ParseTableChecksumFile(content));
        } catch (const std::exception& e) {
            return ReplyInvalidBackup(TStringBuilder() << TableChecksumKey << ": " << e.what());
        }
        auto nextStep = [this] {
            if (DownloadingIndexMetadataIdx) {
                ContinueAfterIndexMetadata();
            } else {
                ValidateColumnExpressions();
            }
        };
        ValidateFileAndContinue(TableChecksumKey, content, nextStep);
    }

    void ValidateColumnExpressions() {
        if (!IsCurrentSchemeGetter(*ImportInfo, ItemIdx, SelfId())) {
            return;
        }
        const auto& table = ImportInfo->Items.at(ItemIdx).Table;
        if (!table || table->store_type() == Ydb::Table::STORE_TYPE_COLUMN || !HasColumnExpressions(table->columns())) {
            return DownloadSchemeDependencies();
        }
        Become(&TThis::StateValidateColumnExpressions);
        ColumnExpressionValidator = TActivationContext::AsActorContext().RegisterWithSameMailbox(
            new TImportColumnExpressionValidation(SelfId(), ImportInfo, ItemIdx, Database, GetterContext));
    }

    void HandleValidatedColumns(TImportColumnExpressionValidation::TEvResult::TPtr& ev) {
        if (ev->Sender != ColumnExpressionValidator) {
            return;
        }
        ColumnExpressionValidator = {};

        const auto context = GetterContext.lock();
        if (!context || !IsCurrentSchemeGetter(*ImportInfo, ItemIdx, SelfId())) {
            return PassAway();
        }
        if (!context->CheckDatabase(ImportInfo->DomainPathId)) {
            return Reply(Ydb::StatusIds::SCHEME_ERROR, "Import database no longer exists");
        }

        auto& result = *ev->Get();
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            return Reply(result.Status, result.Error);
        }
        ImportInfo->Items.at(ItemIdx).ValidatedTableColumns = std::move(result.Columns);
        DownloadSchemeDependencies();
    }

    void PassAway() override {
        if (ColumnExpressionValidator) {
            Send(ColumnExpressionValidator, new TEvents::TEvPoisonPill());
        }
        TGetterFromS3<TSchemeGetter>::PassAway();
    }

    void DownloadSchemeDependencies() {
        if (NeedDownloadPermissions) {
            StartDownloadingPermissions();
        } else {
            StartDownloadingAdditionalObjects();
        }
    }

    void HandlePermissions(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandlePermissions TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content;
        if (!MaybeDecrypt(msg.Body, content, NBackup::EBackupFileType::Permissions)) {
            return;
        }

        Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
        auto& item = ImportInfo->Items.at(ItemIdx);

        YDB_LOG_TRACE("Trying to parse permissions",
            {"self", SelfId()},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        Ydb::Scheme::ModifyPermissionsRequest permissions;
        if (!NYdb::NBackup::ParseProto(content, permissions)) {
            return Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << PermissionsKey << ": cannot parse permissions");
        }
        item.Permissions = std::move(permissions);

        auto nextStep = [this]() {
            StartDownloadingAdditionalObjects();
        };

        if (NeedValidateChecksums) {
            StartValidatingChecksum(PermissionsKey, content, nextStep);
        } else {
            nextStep();
        }
    }

    bool FailKesus(const TString& error, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::BAD_REQUEST) {
        Reply(status, TStringBuilder() << (KesusObjectKey.empty() ? MetadataKey : KesusObjectKey) << ": " << error);
        return false;
    }

    bool ValidateKesusMetadata() {
        const auto& metadata = ImportInfo->Items.at(ItemIdx).Metadata;
        if (!metadata.GetRateLimiterResources() || !metadata.GetSemaphores()) {
            return FailKesus("Coordination node metadata must contain rate_limiter_resources and semaphores lists");
        }
        for (const auto& resource : *metadata.GetRateLimiterResources()) {
            const TString& path = resource.ResourcePath;
            if (path.empty() || path != NKesus::CanonizeQuoterResourcePath(path)) {
                return FailKesus("Invalid or noncanonical resource path");
            }
        }
        return true;
    }

    void DownloadNextKesusObject() {
        const auto& item = ImportInfo->Items.at(ItemIdx);
        const auto& resources = *item.Metadata.GetRateLimiterResources();
        const auto& semaphores = *item.Metadata.GetSemaphores();
        if (!DownloadingSemaphores && KesusObjectIdx == resources.size()) {
            DownloadingSemaphores = true;
            KesusObjectIdx = 0;
        }
        if (DownloadingSemaphores && KesusObjectIdx == semaphores.size()) {
            return Reply();
        }
        const TString& prefix = DownloadingSemaphores
            ? semaphores.at(KesusObjectIdx).ExportPrefix : resources.at(KesusObjectIdx).ExportPrefix;
        KesusObjectKey = TStringBuilder() << GetItemSource(*ImportInfo, ItemIdx) << '/' << prefix << '/'
            << (DownloadingSemaphores ? "create_semaphore.pb" : NYdb::NDump::NFiles::CreateRateLimiter().FileName);
        ResetRetries();
        Become(&TThis::StateDownloadKesusObjects);
        DownloadKesusObject();
    }

    void HandleKesusObject(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        if (IsNoSuchKeyError(result)) {
            FailKesus(DownloadingSemaphores ? "no semaphore file found" : "no rate limiter resource file found");
            return;
        }
        if (!CheckResult(result, "HeadObject")) {
            return;
        }
        const auto length = result.GetResult().GetContentLength();
        if (length <= 0) {
            FailKesus("Coordination node file is empty");
            return;
        }
        GetObject(KesusObjectKey, length);
    }

    void HandleKesusObject(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        if (!CheckResult(msg.Result, "GetObject")) {
            return;
        }
        TString content;
        if (!MaybeDecrypt(msg.Body, content, DownloadingSemaphores
                ? NBackup::EBackupFileType::CoordinationNodeCreateSemaphore
                : NBackup::EBackupFileType::CoordinationNodeCreateRateLimiter, KesusObjectIdx)) {
            return;
        }
        if (content.empty()) {
            FailKesus("Coordination node file is empty");
            return;
        }

        NKikimrSchemeOp::TImportKesus part;
        const auto& metadata = ImportInfo->Items.at(ItemIdx).Metadata;
        if (DownloadingSemaphores) {
            auto& semaphore = *part.add_semaphores();
            if (!NYdb::NBackup::ParseProto(content, semaphore)) {
                FailKesus("cannot parse semaphore");
                return;
            }
            if (semaphore.name() != metadata.GetSemaphores()->at(KesusObjectIdx).Name) {
                FailKesus("Semaphore name differs from metadata");
                return;
            }
            if (!semaphore.limit() || semaphore.name().size() > NKesus::MaxSemaphoreNameSize
                || semaphore.data().size() > NKesus::MaxSemaphoreDataSize) {
                FailKesus("Invalid semaphore limit, name length or data size");
                return;
            }
            semaphore.clear_req_id();
        } else {
            Ydb::RateLimiter::CreateResourceRequest request;
            if (!NYdb::NBackup::ParseProto(content, request) || !request.has_resource()) {
                FailKesus("cannot parse rate limiter resource");
                return;
            }
            auto& resource = *request.mutable_resource();
            const auto& path = metadata.GetRateLimiterResources()->at(KesusObjectIdx).ResourcePath;
            if (!resource.resource_path().empty() && resource.resource_path() != path) {
                FailKesus("Resource path differs from metadata");
                return;
            }
            resource.set_resource_path(path);
            Ydb::StatusIds::StatusCode status;
            TString error;
            if (!ValidateRateLimiterResourceProperties(resource, ImportInfo->CanRestoreRateLimiterMetering, status, error)) {
                FailKesus(error, status);
                return;
            }
            *part.add_resources() = std::move(resource);
        }
        auto nextStep = [this, part = std::move(part)]() {
            ImportInfo->Items.at(ItemIdx).Kesus->MergeFrom(part);
            ++KesusObjectIdx;
            DownloadNextKesusObject();
        };
        if (NeedValidateChecksums) {
            // Validate the original text, before applying metadata paths or dropping unknown fields.
            StartValidatingChecksum(KesusObjectKey, content, std::move(nextStep));
        } else {
            nextStep();
        }
    }

    void HandleIndex(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleIndex TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        Y_ABORT_UNLESS(IndexCheckedMaterializedIndexImplTable < IndexImplTablePrefixes.size());
        const auto& indexImplTablePrefix = IndexImplTablePrefixes[IndexCheckedMaterializedIndexImplTable];

        TString content;
        if (!MaybeDecryptWithIV(msg.Body, content, NBackup::EBackupFileType::TableSchema, indexImplTablePrefix.IV)) {
            return;
        }

        Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
        auto& item = ImportInfo->Items.at(ItemIdx);

        YDB_LOG_TRACE("Trying to parse index",
            {"self", SelfId()},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        Ydb::Table::CreateTableRequest request;
        if (!NYdb::NBackup::ParseProto(content, request)) {
            return Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << CurrentMaterializedIndexSchemeKey() << ": cannot parse index");
        }

        item.MaterializedIndexes.push_back({ indexImplTablePrefix, std::move(request), {}, {} });

        auto nextStep = [this]() {
            ++IndexCheckedMaterializedIndexImplTable;
            Become(&TThis::StateCheckIndexes);
            DownloadMaterializedIndexes();
        };

        ValidateFileAndContinue(CurrentMaterializedIndexSchemeKey(), content, nextStep);
    }

    void HandleChangefeed(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleChangefeed TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content;
        if (!MaybeDecrypt(msg.Body, content, NBackup::EBackupFileType::TableChangefeed, IndexDownloadedChangefeed)) {
            return;
        }

        Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
        auto& item = ImportInfo->Items.at(ItemIdx);

        YDB_LOG_TRACE("Trying to parse changefeed",
            {"self", SelfId()},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        Ydb::Table::ChangefeedDescription changefeed;
        if (!NYdb::NBackup::ParseProto(content, changefeed)) {
            return Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << CurrentChangefeedDescriptionKey() << ": cannot parse changefeed");
        }

        *item.Changefeeds.MutableChangefeeds(IndexDownloadedChangefeed)->MutableChangefeed() = std::move(changefeed);

        auto nextStep = [this]() {
            Become(&TThis::StateDownloadTopics);
            HeadObject(CurrentTopicDescriptionKey());
        };

        if (NeedValidateChecksums) {
            StartValidatingChecksum(CurrentChangefeedDescriptionKey(), content, nextStep);
        } else {
            nextStep();
        }
    }

    void HandleTopic(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleTopic TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content;
        if (!MaybeDecrypt(msg.Body, content, NBackup::EBackupFileType::TableTopic, IndexDownloadedChangefeed)) {
            return;
        }

        Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
        auto& item = ImportInfo->Items.at(ItemIdx);

        YDB_LOG_TRACE("Trying to parse topic",
            {"self", SelfId()},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        Ydb::Topic::DescribeTopicResult topic;
        if (!NYdb::NBackup::ParseProto(content, topic)) {
            return Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << CurrentTopicDescriptionKey() << ": cannot parse topic");
        }
        *item.Changefeeds.MutableChangefeeds(IndexDownloadedChangefeed)->MutableTopic() = std::move(topic);

        auto nextStep = [this]() {
            if (++IndexDownloadedChangefeed >= ChangefeedsPrefixes.size()) {
                DropOmittedChangefeeds();
                Reply();
            } else {
                Become(&TThis::StateDownloadChangefeeds);
                HeadObject(CurrentChangefeedDescriptionKey());
            }
        };

        if (NeedValidateChecksums) {
            StartValidatingChecksum(CurrentTopicDescriptionKey(), content, nextStep);
        } else {
            nextStep();
        }
    }

    template <typename T>
    static void Resize(::google::protobuf::RepeatedPtrField<T>* repeatedField, ui64 size) {
        while (size--) repeatedField->Add();
    }

    // Older backups may contain streams created by async replication or incremental backup.
    void DropOmittedChangefeeds() {
        Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
        auto& changefeeds = *ImportInfo->Items.at(ItemIdx).Changefeeds.MutableChangefeeds();

        for (int i = 0; i < changefeeds.size();) {
            if (!::NKikimr::NBackup::IsChangefeedOmittedFromBackup(changefeeds.Get(i).GetChangefeed())) {
                ++i;
                continue;
            }

            YDB_LOG_INFO("Skip changefeed omitted from export",
                {"self", SelfId()},
                {"importId", ImportInfo->Id},
                {"itemIdx", ItemIdx},
                {"changefeed", changefeeds.Get(i).GetChangefeed().name()},
            );
            changefeeds.DeleteSubrange(i, 1);
        }
    }

    void HandleChangefeeds(TEvExternalStorage::TEvListObjectsResponse::TPtr& ev) {
        const auto& result = ev.Get()->Get()->Result;
        YDB_LOG_DEBUG("HandleChangefeeds TEvExternalStorage::TEvListObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "ListObjects")) {
            return;
        }

        const auto& objects = result.GetResult().GetContents();
        ChangefeedsPrefixes.clear();
        ChangefeedsPrefixes.reserve(objects.size());

        for (const auto& obj : objects) {
            const TFsPath path = obj.GetKey();
            if (path.GetName() == "changefeed_description.pb") {
                ChangefeedsPrefixes.push_back(path.Parent().GetName());
            }
        }

        DownloadChangefeedsData();
    }

    void Reply(Ydb::StatusIds::StatusCode statusCode = Ydb::StatusIds::SUCCESS, const TString& error = TString()) override {
        const bool success = (statusCode == Ydb::StatusIds::SUCCESS);
        YDB_LOG_INFO("Reply",
            {"self", SelfId()},
            {"success", success},
            {"error", error},
        );

        Send(ReplyTo, new TEvPrivate::TEvImportSchemeReady(ImportInfo->Id, ItemIdx, success, error));
        PassAway();
    }

    void ReplyInvalidBackup(const TString& error) override {
        if (DownloadingIndexMetadataIdx) {
            auto& indexes = ImportInfo->Items.at(ItemIdx).MaterializedIndexes;
            indexes.at(*DownloadingIndexMetadataIdx).ChecksumIssue = error;
            return ContinueAfterIndexMetadata();
        }

        Reply(Ydb::StatusIds::BAD_REQUEST, error);
    }

    void ListChangefeeds() {
        CreateClient();
        ListObjects(GetItemSource(*ImportInfo, ItemIdx) + "/");
    }

    void DownloadMetadata() {
        Download(CurrentTableFileKey("metadata.json"));
    }

    void DownloadScheme() {
        Download(SchemeKey);
    }

    void DownloadPermissions() {
        Download(PermissionsKey);
    }

    void DownloadKesusObject() {
        Download(KesusObjectKey);
    }

    static bool NeedToCheckMaterializedIndexes(Ydb::Import::ImportFromS3Settings::IndexPopulationMode mode) {
        switch (mode) {
        case Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT:
        case Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_AUTO:
            return true;
        default:
            return false;
        }
    }

    void CheckMaterializedIndexes() {
        Become(&TThis::StateCheckIndexes);

        Y_ABORT_UNLESS(ItemIdx < ImportInfo->Items.size());
        auto& item = ImportInfo->Items.at(ItemIdx);

        IndexImplTablePrefixes.clear();
        IndexCheckedMaterializedIndexImplTable = 0;
        item.MaterializedIndexes.clear();

        const auto backupIndexes = item.Table ? NBackup::GetBackupIndexes(*item.Table) : TVector<NBackup::TBackupIndex>{};
        IndexesToRebuild.clear();
        for (const auto& index : backupIndexes) {
            if (index.ImplTables.empty()) {
                IndexesToRebuild.insert(index.Name);
            }
        }

        const auto& prefixes = item.ExportIndexIVs.GetExportPrefixes();
        const auto& indexIVs = item.ExportIndexIVs.GetIVs();
        const bool strict = IndexPopulationMode == Ydb::Import::ImportFromS3Settings::INDEX_POPULATION_MODE_IMPORT;
        if (Key && item.Table && !prefixes.empty()) {
            // SchemeShard records the directories it actually exported. An older DataShard
            // can list a different full-text layout in metadata.json and renumber later indexes.
            THashSet<TStringBuf> mappedIndexes;
            for (const auto& [path, prefix] : prefixes) {
                mappedIndexes.insert(TStringBuf(path).Before('/'));
            }
            for (auto& index : NBackup::MakeIndexesMetadata(backupIndexes, 0, false)) {
                const auto it = prefixes.find(index.ImplTablePrefix);
                if (it != prefixes.end()) {
                    index.ExportPrefix = it->second;
                    IndexImplTablePrefixes.push_back(std::move(index));
                } else {
                    const auto name = TStringBuf(index.ImplTablePrefix).Before('/');
                    if (mappedIndexes.contains(name) || indexIVs.contains(index.ImplTablePrefix)) {
                        if (strict) {
                            return Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << "Missing index export prefix in schema mapping: " << index.ImplTablePrefix);
                        }
                        IndexesToRebuild.emplace(name);
                    }
                }
            }
        } else if (const auto& indexes = item.Metadata.GetIndexes()) {
            // Without a directory mapping, a layout mismatch can shift all encrypted prefixes.
            if (item.Table && (Key || strict)) {
                if (const auto issue = NBackup::GetIndexMetadataIssue(backupIndexes, *indexes)) {
                    if (strict) {
                        return Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << MetadataKey << ": " << issue);
                    }
                    return StartDownloadingChangefeeds();
                }
            }
            IndexImplTablePrefixes.assign(indexes->begin(), indexes->end());
        } else if (!Key) {
            IndexImplTablePrefixes = NBackup::MakeIndexesMetadata(backupIndexes, 0, false);
        } else {
            return Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << MetadataKey << ": no indexes described in table metadata");
        }

        for (auto& index : IndexImplTablePrefixes) {
            if (const auto it = indexIVs.find(index.ImplTablePrefix); it != indexIVs.end()) {
                index.IV = NBackup::TEncryptionIV::FromBinaryString(it->second);
            }
        }
        DownloadMaterializedIndexes();
    }

    void DownloadMaterializedIndexes() {
        while (IndexCheckedMaterializedIndexImplTable < IndexImplTablePrefixes.size()) {
            const auto& prefix = IndexImplTablePrefixes[IndexCheckedMaterializedIndexImplTable].ImplTablePrefix;
            if (!IndexesToRebuild.contains(prefix.substr(0, prefix.find('/')))) {
                break;
            }
            ++IndexCheckedMaterializedIndexImplTable;
        }
        if (IndexCheckedMaterializedIndexImplTable < IndexImplTablePrefixes.size()) {
            HeadObject(CurrentMaterializedIndexSchemeKey());
        } else if (
            ImportInfo->ShouldValidateTableChecksum()
            && !ImportInfo->Items.at(ItemIdx).MaterializedIndexes.empty())
        {
            // Let AUTO fall back to rebuilding when an index scheme is missing.
            DownloadingIndexMetadataIdx = 0;
            StartDownloadingMetadata();
        } else {
            StartDownloadingChangefeeds();
        }
    }

    void StartDownloadingMetadata() {
        ResetRetries();
        Become(&TThis::StateDownloadMetadata);
        DownloadMetadata();
    }

    void ContinueAfterIndexMetadata() {
        const auto& indexes = ImportInfo->Items.at(ItemIdx).MaterializedIndexes;
        if (++*DownloadingIndexMetadataIdx < indexes.size()) {
            StartDownloadingMetadata();
        } else {
            DownloadingIndexMetadataIdx.Clear();
            StartDownloadingChangefeeds();
        }
    }

    void DownloadChangefeeds() {
        Become(&TThis::StateDownloadChangefeeds);
        if (const auto& maybeChangefeeds = ImportInfo->Items[ItemIdx].Metadata.GetChangefeeds()) {
            ChangefeedsPrefixes.clear();
            ChangefeedsPrefixes.reserve(maybeChangefeeds->size());
            for (const auto& changefeed : *maybeChangefeeds) {
                ChangefeedsPrefixes.push_back(changefeed.ExportPrefix);
            }

            DownloadChangefeedsData();
        } else {
            if (!Key) { // not encrypted
                ListChangefeeds();
            } else {
                // We don't rely on S3 listing in case of encryption
                Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << MetadataKey << ": no changefeeds described in table metadata");
            }
        }
    }

    void DownloadChangefeedsData() {
        if (!ChangefeedsPrefixes.empty()) {
            auto& item = ImportInfo->Items.at(ItemIdx);
            Resize(item.Changefeeds.MutableChangefeeds(), ChangefeedsPrefixes.size());

            HeadObject(CurrentChangefeedDescriptionKey());
        } else {
            Reply();
        }
    }

    void StartDownloadingTableChecksum() {
        TableChecksumKey = CurrentTableFileKey(NBackup::TableChecksumFileName);
        TableChecksumSize.Clear();
        ResetRetries();
        Become(&TThis::StateDownloadTableChecksum);
        DownloadTableChecksum();
    }

    void StartDownloadingScheme() {
        ResetRetries();
        DownloadScheme();
        Become(&TThis::StateDownloadScheme);
    }

    void StartDownloadingPermissions() {
        ResetRetries();
        DownloadPermissions();
        Become(&TThis::StateDownloadPermissions);
    }

    void StartDownloadingAdditionalObjects() {
        if (auto& item = ImportInfo->Items.at(ItemIdx); item.Kesus) {
            if (!ValidateKesusMetadata()) {
                return;
            }
            DownloadNextKesusObject();
        } else {
            StartCheckingMaterializedIndexes();
        }
    }

    void StartCheckingMaterializedIndexes() {
        ResetRetries();
        if (NeedToCheckMaterializedIndexes(IndexPopulationMode)) {
            CheckMaterializedIndexes();
        } else {
            StartDownloadingChangefeeds();
        }
    }

    void StartDownloadingChangefeeds() {
        ResetRetries();
        DownloadChangefeeds();
    }

public:
    explicit TSchemeGetter(const TActorId& replyTo, TImportInfo::TPtr importInfo, ui32 itemIdx,
        TMaybe<NBackup::TEncryptionIV> iv, TString database, std::weak_ptr<TImportSchemeGetterContext> getterContext)
        : TGetterFromS3<TSchemeGetter>(TGetterSettings::FromImportInfo(importInfo, std::move(iv)))
        , ImportInfo(std::move(importInfo))
        , ReplyTo(replyTo)
        , ItemIdx(itemIdx)
        , Database(std::move(database))
        , GetterContext(std::move(getterContext))
        , MetadataKey(SchemeKeyFromSettings(*ImportInfo, itemIdx, "metadata.json"))
        , SchemeKey(SchemeKeyFromSettings(*ImportInfo, itemIdx, "scheme.pb"))
        , PermissionsKey(SchemeKeyFromSettings(*ImportInfo, itemIdx, "permissions.pb"))
        , IndexPopulationMode(ImportInfo->GetIndexPopulationMode())
        , NeedDownloadPermissions(!ImportInfo->GetNoAcl())
    {
    }

    void Bootstrap() {
        StartDownloadingMetadata();
    }

    STATEFN(StateDownloadMetadata) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleMetadata);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleMetadata);

            sFunc(TEvents::TEvWakeup, DownloadMetadata);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateDownloadScheme) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleScheme);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleScheme);

            sFunc(TEvents::TEvWakeup, DownloadScheme);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateDownloadTableChecksum) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleTableChecksum);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleTableChecksum);
            sFunc(TEvents::TEvWakeup, DownloadTableChecksum);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateDownloadPermissions) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandlePermissions);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandlePermissions);

            sFunc(TEvents::TEvWakeup, DownloadPermissions);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateValidateColumnExpressions) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TImportColumnExpressionValidation::TEvResult, HandleValidatedColumns);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateDownloadKesusObjects) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleKesusObject);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleKesusObject);

            sFunc(TEvents::TEvWakeup, DownloadKesusObject);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateCheckIndexes) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleIndex);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleIndex);

            sFunc(TEvents::TEvWakeup, CheckMaterializedIndexes);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateDownloadChangefeeds) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvListObjectsResponse, HandleChangefeeds);
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleChangefeed);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleChangefeed);

            sFunc(TEvents::TEvWakeup, DownloadChangefeeds);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateDownloadTopics) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleTopic);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleTopic);

            sFunc(TEvents::TEvWakeup, DownloadChangefeeds);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

private:
    TImportInfo::TPtr ImportInfo;
    const TActorId ReplyTo;
    const ui32 ItemIdx;
    const TString Database;
    const std::weak_ptr<TImportSchemeGetterContext> GetterContext;
    TActorId ColumnExpressionValidator;

    const TString MetadataKey;
    TString TableChecksumKey;
    TMaybe<ui64> TableChecksumSize;
    TString SchemeKey;
    NBackup::EBackupFileType SchemeFileType = NBackup::EBackupFileType::TableSchema;
    const TString PermissionsKey;
    TString KesusObjectKey;
    ui32 KesusObjectIdx = 0;
    bool DownloadingSemaphores = false;
    ui32 SchemePropertiesIdx = 0;

    TVector<TString> ChangefeedsPrefixes;
    ui64 IndexDownloadedChangefeed = 0;

    TVector<NBackup::TIndexMetadata> IndexImplTablePrefixes;
    THashSet<TString> IndexesToRebuild;
    ui64 IndexCheckedMaterializedIndexImplTable = 0;
    TMaybe<size_t> DownloadingIndexMetadataIdx;
    Ydb::Import::ImportFromS3Settings::IndexPopulationMode IndexPopulationMode;

    bool NeedDownloadPermissions = true;
    bool NeedValidateChecksums = true;

}; // TSchemeGetter

class TSchemaMappingGetter : public TGetterFromS3<TSchemaMappingGetter> {
    static TString MetadataKeyFromSettings(const TImportInfo& importInfo) {
        return TStringBuilder() << importInfo.GetSource() << "/metadata.json";
    }

    static TString SchemaMappingKeyFromSettings(const TImportInfo& importInfo) {
        return TStringBuilder() << importInfo.GetSource() << "/SchemaMapping/mapping.json";
    }

    static TString SchemaMappingMetadataKeyFromSettings(const TImportInfo& importInfo) {
        return TStringBuilder() << importInfo.GetSource() << "/SchemaMapping/metadata.json";
    }

    void HandleMetadata(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleMetadata TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(MetadataKey, result.GetResult().GetContentLength(), false);
    }

    void HandleSchemaMappingMetadata(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleSchemaMappingMetadata TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(SchemaMappingMetadataKey, result.GetResult().GetContentLength());
    }

    void HandleSchemaMapping(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleSchemaMapping TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(SchemaMappingKey, result.GetResult().GetContentLength());
    }

    void HandleMetadata(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleMetadata TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content = msg.Body;
        YDB_LOG_TRACE("Trying to parse metadata",
            {"self", SelfId()},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        if (!ProcessMetadata(content)) {
            return;
        }

        auto nextStep = [this]() {
            StartDownloadingSchemaMappingMetadata();
        };

        if (NeedValidateChecksums) {
            StartValidatingChecksum(MetadataKey, content, nextStep);
        } else {
            nextStep();
        }
    }

    void HandleSchemaMappingMetadata(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleSchemaMappingMetadata TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content;
        if (!MaybeDecryptAndSaveIV(msg.Body, content)) {
            return;
        }
        ImportInfo->ExportIV = IV;

        YDB_LOG_TRACE("Trying to parse schema mapping metadata",
            {"self", SelfId()},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        if (!ProcessSchemaMappingMetadata(content)) {
            return;
        }

        auto nextStep = [this]() {
            StartDownloadingSchemaMapping();
        };

        if (NeedValidateChecksums) {
            StartValidatingChecksum(SchemaMappingMetadataKey, content, nextStep);
        } else {
            nextStep();
        }
    }

    void HandleSchemaMapping(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleSchemaMapping TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content;
        if (!MaybeDecrypt(msg.Body, content, NBackup::EBackupFileType::SchemaMapping)) {
            return;
        }

        YDB_LOG_TRACE("Trying to parse scheme",
            {"self", SelfId()},
            {"schemaMappingKey", SchemaMappingKey},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        ImportInfo->SchemaMapping.ConstructInPlace();
        TString error;
        if (!ImportInfo->SchemaMapping->Deserialize(content, error)) {
            Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << SchemaMappingKey << ": " << error);
            return;
        }

        auto nextStep = [this]() {
            Reply();
        };

        if (NeedValidateChecksums) {
            StartValidatingChecksum(SchemaMappingKey, content, nextStep);
        } else {
            nextStep();
        }
    }

    void Reply(Ydb::StatusIds::StatusCode statusCode = Ydb::StatusIds::SUCCESS, const TString& error = TString()) override {
        const bool success = (statusCode == Ydb::StatusIds::SUCCESS);
        YDB_LOG_INFO("Reply",
            {"self", SelfId()},
            {"success", success},
            {"error", error},
        );

        Send(ReplyTo, new TEvPrivate::TEvImportSchemaMappingReady(ImportInfo->Id, success, error));
        PassAway();
    }

    void DownloadMetadata() {
        Download(MetadataKey, false);
    }

    void DownloadSchemaMappingMetadata() {
        Download(SchemaMappingMetadataKey);
    }

    void DownloadSchemaMapping() {
        Download(SchemaMappingKey);
    }

    void StartDownloadingSchemaMappingMetadata() {
        ResetRetries();
        DownloadSchemaMappingMetadata();
        Become(&TThis::StateDownloadSchemaMappingMetadata);
    }

    void StartDownloadingSchemaMapping() {
        ResetRetries();
        DownloadSchemaMapping();
        Become(&TThis::StateDownloadSchemaMapping);
    }

    bool ProcessMetadata(const TString& content) {
        NJson::TJsonValue json;
        if (!NJson::ReadJsonTree(content, &json)) {
            Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << MetadataKey << ": failed to parse metadata json");
            return false;
        }
        const NJson::TJsonValue& kind = json["kind"];
        if (kind.GetString() != "SimpleExportV0") {
            Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << MetadataKey << ": unknown kind of metadata json: " << kind.GetString());
            return false;
        }
        const NJson::TJsonValue& checksum = json["checksum"];
        if (!checksum.IsDefined()) {
            NeedValidateChecksums = false; // No checksums in export
        } else if (checksum.GetString() != "sha256") {
            Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << MetadataKey << ": unknown checksum type: " << checksum.GetString());
            return false;
        }
        return true;
    }

    bool ProcessSchemaMappingMetadata(const TString& content) {
        NJson::TJsonValue json;
        if (!NJson::ReadJsonTree(content, &json)) {
            Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << SchemaMappingMetadataKey << ": failed to parse schema mapping metadata json");
            return false;
        }
        const NJson::TJsonValue& kind = json["kind"];
        if (kind.GetString() != "SchemaMappingV0") {
            Reply(Ydb::StatusIds::BAD_REQUEST,
                TStringBuilder() << SchemaMappingMetadataKey << ": unknown kind of schema mapping metadata json: " << kind.GetString());
            return false;
        }
        return true;
    }

public:
    TSchemaMappingGetter(const TActorId& replyTo, TImportInfo::TPtr importInfo)
        : TGetterFromS3<TSchemaMappingGetter>(TGetterSettings::FromImportInfo(importInfo, Nothing()))
        , ImportInfo(std::move(importInfo))
        , ReplyTo(replyTo)
        , MetadataKey(MetadataKeyFromSettings(*ImportInfo))
        , SchemaMappingMetadataKey(SchemaMappingMetadataKeyFromSettings(*ImportInfo))
        , SchemaMappingKey(SchemaMappingKeyFromSettings(*ImportInfo))
    {
    }

    void Bootstrap() {
        DownloadMetadata();
        Become(&TThis::StateDownloadMetadata);
    }

    STATEFN(StateDownloadMetadata) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleMetadata);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleMetadata);

            sFunc(TEvents::TEvWakeup, DownloadMetadata);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateDownloadSchemaMappingMetadata) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleSchemaMappingMetadata);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleSchemaMappingMetadata);

            sFunc(TEvents::TEvWakeup, DownloadSchemaMappingMetadata);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateDownloadSchemaMapping) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleSchemaMapping);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleSchemaMapping);

            sFunc(TEvents::TEvWakeup, DownloadSchemaMapping);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

private:
    TImportInfo::TPtr ImportInfo;
    bool NeedValidateChecksums = true;
    const TActorId ReplyTo;
    const TString MetadataKey;
    const TString SchemaMappingMetadataKey;
    const TString SchemaMappingKey;
}; // TSchemaMappingGetter

class TListObjectsInS3ExportGetter : public TGetterFromS3<TListObjectsInS3ExportGetter> {
    class TPathFilter {
    public:
        void Build(const Ydb::Import::ListObjectsInS3ExportSettings& settings) {
            for (const auto& item : settings.items()) {
                TString path = NBackup::NormalizeItemPath(item.path());
                if (path) {
                    Paths.emplace(path);
                    PathPrefixes.emplace_back(path + "/");
                }
            }
        }

        bool Match(const TString& path) const {
            if (Paths.empty()) {
                return true;
            }

            if (Paths.contains(path)) {
                return true;
            }

            for (const TString& prefix : PathPrefixes) {
                if (path.StartsWith(prefix)) { // So this path is contained in a directory that is specified by user in request
                    return true;
                }
            }

            return false;
        }

    private:
        std::vector<TString> PathPrefixes;
        THashSet<TString> Paths;
    };
public:
    TListObjectsInS3ExportGetter(TEvImport::TEvListObjectsInS3ExportRequest::TPtr&& ev)
        : TGetterFromS3<TListObjectsInS3ExportGetter>(TGetterSettings::FromRequest(ev))
        , Request(std::move(ev))
    {
    }

    void Bootstrap() {
        if (ParseParameters()) {
            CreateClient();
            DownloadSchemaMapping();
        }
    }

    bool ParseParameters() {
        const auto& req = Request->Get()->Record;
        if (req.GetPageSize() < 0) {
            Reply(Ydb::StatusIds::BAD_REQUEST, "Page size should be greater than or equal to 0");
            return false;
        }
        PageSize = static_cast<size_t>(req.GetPageSize());
        if (req.GetPageToken()) {
            if (!TryFromString(req.GetPageToken(), StartPos)) {
                Reply(Ydb::StatusIds::BAD_REQUEST, "Failed to parse page token");
                return false;
            }
            if (req.GetPageSize() == 0) {
                Reply(Ydb::StatusIds::BAD_REQUEST, "Page size should be greater than 0");
                return false;
            }
        }
        const auto& settings = req.GetSettings();
        if (NBackup::NormalizeExportPrefix(settings.prefix()).empty()) {
            Reply(Ydb::StatusIds::BAD_REQUEST, "Empty S3 prefix specified");
            return false;
        }

        try {
            ExcludeRegexps = NBackup::CombineRegexps(settings.exclude_regexps());
        } catch (const std::exception& ex) {
            Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << "Invalid regexp: " << ex.what());
            return false;
        }
        return true;
    }

    void DownloadSchemaMapping() {
        ResetRetries();
        Download(GetSchemaMappingKey());
        Become(&TThis::StateDownloadSchemaMapping);
    }

    void HandleSchemaMapping(TEvExternalStorage::TEvHeadObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;

        YDB_LOG_DEBUG("HandleSchemaMapping TEvExternalStorage::TEvHeadObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (IsNoSuchKeyError(result)) {
            return ListObjectsInS3Prefix();
        }

        if (!CheckResult(result, "HeadObject")) {
            return;
        }

        GetObject(GetSchemaMappingKey(), result.GetResult().GetContentLength());
    }

    void HandleSchemaMapping(TEvExternalStorage::TEvGetObjectResponse::TPtr& ev) {
        const auto& msg = *ev->Get();
        const auto& result = msg.Result;

        YDB_LOG_DEBUG("HandleSchemaMapping TEvExternalStorage::TEvGetObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (IsNoSuchKeyError(result)) {
            return ListObjectsInS3Prefix();
        }

        if (!CheckResult(result, "GetObject")) {
            return;
        }

        TString content;
        if (!MaybeDecryptAndSaveIV(msg.Body, content)) {
            return;
        }

        YDB_LOG_TRACE("Trying to parse schema mapping",
            {"self", SelfId()},
            {"schemaMappingKey", GetSchemaMappingKey()},
            {"body", SubstGlobalCopy(content, "\n", "\\n")},
        );

        TString error;
        NBackup::TSchemaMapping schemaMapping;
        if (!schemaMapping.Deserialize(content, error)) {
            Reply(Ydb::StatusIds::BAD_REQUEST, TStringBuilder() << GetSchemaMappingKey() << ": " << error);
            return;
        }

        ProcessItemsAndReply(std::move(schemaMapping.Items));
    }

    void ListObjectsInS3Prefix() {
        ResetRetries();
        ListObjects(GetExportPrefix());
        Become(&TThis::StateListObjects);
    }

    void HandleListObjects(TEvExternalStorage::TEvListObjectsResponse::TPtr& ev) {
        const auto& result = ev.Get()->Get()->Result;
        YDB_LOG_DEBUG("HandleListObjects TEvExternalStorage::TEvListObjectResponse",
            {"self", SelfId()},
            {"result", result},
        );

        if (!CheckResult(result, "ListObjects")) {
            return;
        }

        const auto& objects = result.GetResult().GetContents();
        const TString prefix = GetExportPrefix();
        const TString suffix = TString("/metadata.json") + (Key ? ".enc" : "");
        std::vector<NBackup::TSchemaMapping::TItem> items;
        items.reserve(objects.size());
        for (const auto& obj : objects) {
            TStringBuf key(obj.GetKey());
            // Skip prefix
            // Prefix also may be added with the bucket name here, so cut bucket name also
            size_t prefixPos = key.find(prefix);
            if (prefixPos == TStringBuf::npos) {
                YDB_LOG_DEBUG(TStringBuilder() << "Unexpected key found: " << key);
                continue;
            }
            key = key.SubString(prefixPos + prefix.size(), TStringBuf::npos);

            // Every backup object has metadata.json.
            // Process only keys with metadata.json suffix.
            if (key.ChopSuffix(suffix)) {
                TString keyStr(key);
                items.emplace_back(NBackup::TSchemaMapping::TItem{
                    .ExportPrefix = keyStr,
                    .ObjectPath = keyStr,
                });
            }
        }

        ProcessItemsAndReply(std::move(items));
    }

    STATEFN(StateDownloadSchemaMapping) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvHeadObjectResponse, HandleSchemaMapping);
            hFunc(TEvExternalStorage::TEvGetObjectResponse, HandleSchemaMapping);

            sFunc(TEvents::TEvWakeup, DownloadSchemaMapping);
        }
    }

    STATEFN(StateListObjects) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvExternalStorage::TEvListObjectsResponse, HandleListObjects);

            sFunc(TEvents::TEvWakeup, ListObjectsInS3Prefix);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    void Reply(Ydb::StatusIds::StatusCode statusCode = Ydb::StatusIds::SUCCESS, const TString& error = TString()) override {
        YDB_LOG_INFO("Reply",
            {"self", SelfId()},
            {"status", static_cast<int>(statusCode)},
            {"error", error},
        );

        auto result = MakeHolder<TEvImport::TEvListObjectsInS3ExportResponse>();
        result->Record.set_status(statusCode);
        if (error) {
            result->Record.add_issues()->set_message(error);
        }
        if (statusCode == Ydb::StatusIds::SUCCESS) {
            result->Record.mutable_result()->Swap(&Result);
        }
        Send(Request->Sender, std::move(result));
        PassAway();
    }

    TString GetSchemaMappingKey() const {
        return TStringBuilder() << NBackup::NormalizeExportPrefix(Request->Get()->Record.GetSettings().prefix()) << "/SchemaMapping/mapping.json";
    }

    TString GetExportPrefix() const {
        return NBackup::NormalizeExportPrefix(Request->Get()->Record.GetSettings().prefix()) + "/";
    }

    void ProcessItemsAndReply(std::vector<NBackup::TSchemaMapping::TItem>&& items) {
        std::sort(items.begin(), items.end(), [](const NBackup::TSchemaMapping::TItem& i1, const NBackup::TSchemaMapping::TItem& i2) {
            return i1.ObjectPath < i2.ObjectPath;
        });

        PathFilter.Build(Request->Get()->Record.GetSettings());

        size_t pos = 0;
        for (const auto& item : items) {
            if (!PathFilter.Match(item.ObjectPath)) {
                continue;
            }

            if (IsExcludedFromListing(item.ObjectPath)) {
                continue;
            }

            if (PageSize && pos >= StartPos + PageSize) { // Calc only items that suit filters
                NextPos = pos;
                break;
            }

            if (pos >= StartPos) {
                auto* result = Result.add_items();
                result->set_path(item.ObjectPath);
                result->set_prefix(item.ExportPrefix);
            }

            ++pos;
        }
        if (NextPos) {
            Result.set_next_page_token(ToString(NextPos));
        }
        Reply();
    }

    bool IsExcludedFromListing(const TString& path) const {
        for (const auto& regexp : ExcludeRegexps) {
            if (regexp.Match(path.c_str())) {
                return true;
            }
        }
        return false;
    }

private:
    TEvImport::TEvListObjectsInS3ExportRequest::TPtr Request;
    Ydb::Import::ListObjectsInS3ExportResult Result;
    size_t StartPos = 0;
    size_t PageSize = 0;
    size_t NextPos = 0;
    TPathFilter PathFilter;
    std::vector<TRegExMatch> ExcludeRegexps;
};

class TFSHelper {
public:
    static TString GetFullPath(const TString& basePath, const TString& relativePath) {
        if (basePath.empty()) {
            return TStringBuilder() << "/" << relativePath;
        }
        return TFsPath(basePath) / relativePath;
    }

    static bool ReadFile(const TString& path, TString& content, TString& error) {
        try {
            if (!NFs::Exists(path)) {
                error = TStringBuilder() << "File does not exist: " << path;
                return false;
            }

            TFileInput file(path);
            content = file.ReadAll();
            return true;
        } catch (const std::exception& e) {
            error = TStringBuilder() << "Failed to read file " << path << ": " << e.what();
            return false;
        }
    }
};

IActor* CreateSchemeGetter(const TActorId& replyTo, TImportInfo::TPtr importInfo, ui32 itemIdx,
    TMaybe<NBackup::TEncryptionIV> iv, TString database, std::weak_ptr<TImportSchemeGetterContext> getterContext)
{
    return new TSchemeGetter(replyTo, std::move(importInfo), itemIdx, std::move(iv), std::move(database), std::move(getterContext));
}

IActor* CreateSchemaMappingGetter(const TActorId& replyTo, TImportInfo::TPtr importInfo) {
    return new TSchemaMappingGetter(replyTo, std::move(importInfo));
}

IActor* CreateListObjectsInS3ExportGetter(TEvImport::TEvListObjectsInS3ExportRequest::TPtr&& ev) {
    return new TListObjectsInS3ExportGetter(std::move(ev));
}

} // NSchemeShard
} // NKikimr

#undef YDB_LOG_THIS_FILE_COMPONENT
