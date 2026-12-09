#include "schemeshard_export_uploaders.h"

#include "schemeshard.h"
#include "schemeshard_xxport__helpers.h"

#include <ydb/public/api/protos/ydb_coordination.pb.h>
#include <ydb/public/api/protos/ydb_export.pb.h>
#include <ydb/public/api/protos/ydb_rate_limiter.pb.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>

#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/events.h>
#include <ydb/core/backup/common/workload_manager.h>
#include <ydb/library/query_actor/query_actor.h>
#include <ydb/core/backup/common/checksum.h>
#include <ydb/core/backup/common/encryption.h>
#include <ydb/core/backup/common/fields_wrappers.h>
#include <ydb/core/backup/common/metadata.h>
#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/kesus/tablet/events.h>
#include <ydb/core/protos/export.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/datashard/export_common.h>
#include <ydb/core/tx/schemeshard/schemeshard_export_helpers.h>
#include <ydb/core/tx/schemeshard/schemeshard_private.h>
#include <ydb/core/tx/schemeshard/schemeshard_scheme_builders.h>
#include <ydb/core/wrappers/abstract.h>
#include <ydb/core/wrappers/retry_policy.h>
#include <ydb/core/wrappers/s3_storage_config.h>
#include <ydb/core/wrappers/s3_wrapper.h>
#include <ydb/core/ydb_convert/kesus_description.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/backup/proto/proto.h>

#include <library/cpp/json/json_writer.h>

#include <util/string/cast.h>
#include <util/string/printf.h>

#include <algorithm>
#include <type_traits>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::EXPORT

namespace NKikimr::NSchemeShard {

namespace {

template <typename TSettings>
TString GetSchemeDestinationPrefix(const TSettings& settings, ui32 itemIdx) {
    if (itemIdx < ui32(settings.items_size())) {
        const TString itemDest = NBackup::NFieldsWrappers::GetItemDestination(settings.items(itemIdx));
        if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToFsSettings>) {
            return CanonizePath(TStringBuilder() << settings.base_path() << "/" << itemDest);
        }
        return itemDest;
    }
    return NBackup::NFieldsWrappers::GetCommonDestination(settings);
}

TMaybe<NBackup::TEncryptionIV> MakeSchemeFileIV(
    const TMaybe<NBackup::TEncryptionIV>& itemIV, NBackup::EBackupFileType fileType, ui32 fileIndex = 0)
{
    if (itemIV) {
        return NBackup::TEncryptionIV::Combine(*itemIV, fileType, 0 /* backupItemNumber: already combined */, fileIndex /* shardNumber */);
    }
    return Nothing();
}

} // anonymous namespace

template <class TDerived, class TSettings>
class TExportFilesUploader: public TActorBootstrapped<TDerived> {
protected:
    using TEvExternalStorage = NWrappers::TEvExternalStorage;
    using TPutObjectResult = Aws::Utils::Outcome<Aws::S3::Model::PutObjectResult, Aws::S3::S3Error>;

    struct TFileUpload {
        TString Path;
        TString Content;
        size_t Attempt = 0;
    };

protected:
    TExportFilesUploader(const TSettings& settings, const TString& destinationPrefix)
        : NumberOfRetries(settings.number_of_retries())
        , DestinationPrefix(destinationPrefix)
        , ExternalStorageConfig(NWrappers::IExternalStorageConfig::Construct(AppData()->AwsClientConfig, settings))
    {
        if (settings.has_encryption_settings()) {
            EncryptionAlgorithm = settings.encryption_settings().encryption_algorithm();
            Key = NBackup::TEncryptionKey(settings.encryption_settings().symmetric_key().key());
        }
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::EXPORT_UPLOADER_ACTOR;
    }

    TString GetObjectKey(TStringBuf path, bool addEncryptionSuffix = false) const {
        return TStringBuilder() << NBackup::NormalizeExportPrefix(DestinationPrefix) << '/' << path
            << (addEncryptionSuffix ? ".enc" : "");
    }

    // Adds a file to queue.
    // filePath is relative to DestinationPrefix
    // iv if file is needed to be encrypted
    bool AddFile(
        TString filePath,
        TString content,
        const TMaybe<NBackup::TEncryptionIV>& iv = Nothing())
    {
        if (iv) {
            if (!Key) {
                Fail(TStringBuilder() << GetObjectKey(filePath, true) << ": internal error: no encryption key");
                return false;
            }
            filePath += ".enc";
            try {
                TBuffer encContent = NBackup::TEncryptedFileSerializer::EncryptFullFile(
                    EncryptionAlgorithm,
                    *Key, *iv,
                    content);
                content.assign(encContent.Data(), encContent.Size());
            } catch (const std::exception& ex) {
                Fail(TStringBuilder() << GetObjectKey(filePath) << ": failed to encrypt: " << ex.what());
                return false;
            }
        }
        Files.emplace_back(TFileUpload{
            .Path = filePath,
            .Content = content
        });
        return true;
    }

    // Starting function for upload already added files
    void UploadFiles() {
        if (!StorageOperator) {
            StorageOperator = this->RegisterWithSameMailbox(
                NWrappers::CreateStorageWrapper(ExternalStorageConfig->ConstructStorageOperator())
            );
        }

        this->Become(&TExportFilesUploader::UploadStateFunc);

        ProcessQueue();
    }

    void ProcessQueue() {
        if (Files.empty()) {
            return Success();
        }

        const TFileUpload& upload = Files.front();

        auto request = Aws::S3::Model::PutObjectRequest().WithKey(GetObjectKey(upload.Path));

        this->Send(StorageOperator, new TEvExternalStorage::TEvPutObjectRequest(request, TString(upload.Content)));
    }

    void Handle(TEvExternalStorage::TEvPutObjectResponse::TPtr& ev) {
        const auto& result = ev->Get()->Result;
        TFileUpload& upload = Files.front();

        YDB_LOG_DEBUG("Put file response " << upload.Path,
            {"self", this->SelfId()},
            {"key", GetObjectKey(upload.Path)},
            {"result", result},
        );

        if (!result.IsSuccess()) {
            return RetryOrFinish(result.GetError(), upload);
        }

        Files.pop_front();
        ProcessQueue();
    }

    void RetryOrFinish(const Aws::S3::S3Error& error, TFileUpload& upload) {
        if (upload.Attempt < NumberOfRetries && NWrappers::ShouldRetry(error)) {
            Retry(upload);
        } else {
            Fail(TStringBuilder() << GetObjectKey(upload.Path) << ": " << LogPrefix() << " error: " << error.GetMessage());
        }
    }

    void Retry(TFileUpload& upload) {
        Delay = Min(Delay * ++upload.Attempt, MaxDelay);
        const TDuration random = TDuration::FromValue(TAppData::RandomProvider->GenRand64() % Delay.MicroSeconds());
        this->Schedule(Delay + random, new TEvents::TEvWakeup());
    }

    STATEFN(UploadStateFunc) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, ProcessQueue);
            sFunc(TEvents::TEvPoisonPill, PassAway);
            hFunc(TEvExternalStorage::TEvPutObjectResponse, Handle);
        }
    }

    void CheckWorkloadVersion(const TWorkloadVersion& workloadVersion, void (TDerived::*onMatch)()) {
        if (workloadVersion.Version.empty()) {
            return Fail("Missing workload version in encrypted export");
        }
        ExpectedVersion = workloadVersion.Version;
        OnVersionMatch = onMatch;
        this->Become(&TExportFilesUploader::WaitForVersion);
        this->Send(NWorkloadManager::MakeServiceId(this->SelfId().NodeId()), new NWorkloadManager::TEvGetVersion(workloadVersion.Database),
            IEventHandle::FlagTrackDelivery);
    }

    STATEFN(WaitForVersion) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NWorkloadManager::TEvGetVersionResponse, HandleVersion);
            case TEvents::TEvUndelivered::EventType:
                return Fail("Workload service is unavailable");
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    void HandleVersion(NWorkloadManager::TEvGetVersionResponse::TPtr& ev) {
        const auto& result = *ev->Get();
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            return Fail(result.Issues.ToOneLineString());
        }
        if (ExpectedVersion != result.Version) {
            return Fail("Workload version changed during encrypted export");
        }
        (static_cast<TDerived*>(this)->*OnVersionMatch)();
    }

    void Success() {
        OnFilesUploaded(true, {});
    }

    void Fail(const TString& error) {
        OnFilesUploaded(false, error);
    }

    virtual void OnFilesUploaded(bool success, const TString& error) = 0;

    void PassAway() override {
        this->Send(StorageOperator, new TEvents::TEvPoisonPill());
        IActor::PassAway();
    }

public:
    static constexpr TStringBuf LogPrefix() {
        return NBackup::NFieldsWrappers::GetStorageName<TSettings>();
    }

private:
    TString ExpectedVersion;
    void (TDerived::*OnVersionMatch)() = nullptr;
    const ui32 NumberOfRetries;
    TString DestinationPrefix;
    TString EncryptionAlgorithm;
    TMaybe<NBackup::TEncryptionKey> Key;
    NWrappers::IExternalStorageConfig::TPtr ExternalStorageConfig;
    TActorId StorageOperator;

    std::deque<TFileUpload> Files;

    TDuration Delay = TDuration::Minutes(1);
    static constexpr TDuration MaxDelay = TDuration::Minutes(10);
};

TString ExportCompletionContent(ui64 exportId) {
    NJson::TJsonValue content(NJson::JSON_MAP);
    content["version"] = 1;
    content["export_id"] = ToString(exportId);
    return NJson::WriteJson(content, false, true);
}

class TExportCompletionUploader: public TExportFilesUploader<TExportCompletionUploader, Ydb::Export::ExportToS3Settings> {
public:
    TExportCompletionUploader(
            TActorId schemeShard,
            ui64 exportId,
            ui32 itemIdx,
            const Ydb::Export::ExportToS3Settings& settings,
            const TString& destinationPrefix)
        : TExportFilesUploader(settings, destinationPrefix)
        , SchemeShard(schemeShard)
        , ExportId(exportId)
        , ItemIdx(itemIdx)
    {}

    void Bootstrap() {
        Become(&TExportCompletionUploader::StateWait);
    }

private:
    void Upload() {
        const TString fileName(ItemIdx == Max<ui32>() ? ExportCompleteFileName : ExportDataCompleteFileName);
        if (AddFile(fileName, ExportCompletionContent(ExportId))) {
            UploadFiles();
        }
    }

    void OnFilesUploaded(bool success, const TString& error) override {
        TString issue;
        if (!success) {
            issue = TStringBuilder() << "Data uploaded, but completion marker publication failed: " << error;
        }

        Send(SchemeShard, new TEvPrivate::TEvExportCompletionUploadResult(ExportId, ItemIdx, success, issue));
        PassAway();
    }

    STATEFN(StateWait) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, Upload);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    const TActorId SchemeShard;
    const ui64 ExportId;
    const ui32 ItemIdx;
};

IActor* CreateExportCompletionUploader(
    TActorId schemeShard,
    ui64 exportId,
    ui32 itemIdx,
    const Ydb::Export::ExportToS3Settings& settings,
    const TString& destinationPrefix)
{
    return new TExportCompletionUploader(schemeShard, exportId, itemIdx, settings, destinationPrefix);
}

class TKesusResourcesDescriber: public TActorBootstrapped<TKesusResourcesDescriber> {
public:
    enum class EKind {
        RateLimiterResources,
        Semaphores,
    };

    TKesusResourcesDescriber(TActorId owner, ui64 kesusTabletId, EKind kind = EKind::RateLimiterResources)
        : Owner(owner)
        , KesusTabletId(kesusTabletId)
        , Kind(kind)
    {}

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::EXPORT_UPLOADER_ACTOR;
    }

    void Bootstrap() {
        Deadline = Now() + TDuration::Minutes(1);
        Schedule(TDuration::Minutes(1), new TEvPrivate::TEvExportKesusTimeout());
        DescribeResources();
    }

private:
    void DescribeResources() {
        if (Now() >= Deadline) {
            return HandleTimeout();
        }

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = {.RetryLimitCount = 3};
        KesusPipe = Register(NTabletPipe::CreateClient(SelfId(), KesusTabletId, pipeConfig));

        Become(&TKesusResourcesDescriber::StateDescribeResources);
        if (Kind == EKind::Semaphores) {
            NTabletPipe::SendData(SelfId(), KesusPipe, new NKesus::TEvKesus::TEvDescribeSemaphores(), ++RequestCookie);
            return;
        }

        // An empty path/id filter with Recursive=true describes the entire resource tree
        // in one Kesus transaction, including children and their original properties.
        auto request = MakeHolder<NKesus::TEvKesus::TEvDescribeQuoterResources>();
        request->Record.SetRecursive(true);
        NTabletPipe::SendData(SelfId(), KesusPipe, request.Release(), ++RequestCookie);
    }

    void HandleResources(NKesus::TEvKesus::TEvDescribeQuoterResourcesResult::TPtr& ev) {
        // A response sent before a pipe failure may arrive after reconnection.
        if (Kind != EKind::RateLimiterResources || ev->Cookie != RequestCookie) {
            return;
        }
        ClosePipe();

        const auto& record = ev->Get()->Record;
        if (record.GetError().GetStatus() != Ydb::StatusIds::SUCCESS) {
            return Finish(false, {}, TStringBuilder() << "Cannot describe coordination node resources: "
                << record.GetError().ShortDebugString());
        }

        TVector<Ydb::RateLimiter::Resource> resources;
        resources.reserve(record.ResourcesSize());
        for (const auto& resource : record.GetResources()) {
            FillRateLimiterDescription(resources.emplace_back(), resource);
        }

        // A parent path is a proper prefix of its children, so it sorts before them.
        std::sort(resources.begin(), resources.end(), [](const auto& lhs, const auto& rhs) {
            return lhs.resource_path() < rhs.resource_path();
        });

        Finish(true, std::move(resources), {});
    }

    void HandleSemaphores(NKesus::TEvKesus::TEvDescribeSemaphoresResult::TPtr& ev) {
        if (Kind != EKind::Semaphores || ev->Cookie != RequestCookie) {
            return;
        }
        auto& record = ev->Get()->Record;
        if (record.GetError().GetStatus() != Ydb::StatusIds::SUCCESS) {
            return Finish(false, {}, TStringBuilder() << "Cannot describe coordination node semaphores: "
                << record.GetError().ShortDebugString());
        }
        auto result = MakeHolder<TEvPrivate::TEvKesusSemaphoresDescribeResult>();
        result->Success = true;
        result->Semaphores.reserve(record.SemaphoresSize());
        for (auto& semaphore : *record.MutableSemaphores()) {
            result->Semaphores.push_back(std::move(semaphore));
        }
        // The source is a hash map; use names for reproducible file numbering.
        std::sort(result->Semaphores.begin(), result->Semaphores.end(), [](const auto& lhs, const auto& rhs) {
            return lhs.GetName() < rhs.GetName();
        });
        Send(Owner, result.Release());
        PassAway();
    }

    void HandleConnected(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->ClientId == KesusPipe && ev->Get()->Status != NKikimrProto::OK) {
            if (ev->Get()->Dead) {
                return Finish(false, {}, "Coordination node tablet does not exist");
            }
            Retry("Failed to connect to coordination node");
        }
    }

    void HandleDestroyed(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
        if (ev->Get()->ClientId == KesusPipe) {
            Retry("Connection to coordination node was lost");
        }
    }

    void Retry(TStringBuf reason) {
        ClosePipe();
        const auto now = Now();
        if (now >= Deadline) {
            return HandleTimeout();
        }

        const auto delay = Min(RetryDelay, Deadline - now);
        YDB_LOG_WARN("Retry describing coordination node resources",
            {"self", SelfId()},
            {"kesusTabletId", KesusTabletId},
            {"reason", reason},
            {"delay", delay},
        );
        Become(&TKesusResourcesDescriber::StateWaitRetry);
        Schedule(delay, new TEvents::TEvWakeup());
        RetryDelay = Min(RetryDelay * 2, TDuration::Seconds(5));
    }

    void HandleTimeout() {
        Finish(false, {}, "Timed out waiting for coordination node resources");
    }

    void ClosePipe() {
        if (KesusPipe) {
            NTabletPipe::CloseClient(SelfId(), KesusPipe);
            KesusPipe = {};
        }
    }

    void PassAway() override {
        ClosePipe();
        IActor::PassAway();
    }

    void Finish(bool success, TVector<Ydb::RateLimiter::Resource> resources, TString error) {
        YDB_LOG_INFO("Finish describing coordination node resources",
            {"self", SelfId()},
            {"kesusTabletId", KesusTabletId},
            {"success", success},
            {"error", error},
        );
        if (Kind == EKind::Semaphores) {
            auto result = MakeHolder<TEvPrivate::TEvKesusSemaphoresDescribeResult>();
            result->Error = std::move(error);
            Send(Owner, result.Release());
        } else {
            Send(Owner, new TEvPrivate::TEvKesusResourcesDescribeResult(success, std::move(resources), std::move(error)));
        }
        PassAway();
    }

    STATEFN(StateDescribeResources) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKesus::TEvKesus::TEvDescribeQuoterResourcesResult, HandleResources);
            hFunc(NKesus::TEvKesus::TEvDescribeSemaphoresResult, HandleSemaphores);
            hFunc(TEvTabletPipe::TEvClientConnected, HandleConnected);
            hFunc(TEvTabletPipe::TEvClientDestroyed, HandleDestroyed);
            sFunc(TEvPrivate::TEvExportKesusTimeout, HandleTimeout);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateWaitRetry) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvWakeup, DescribeResources);
            sFunc(TEvPrivate::TEvExportKesusTimeout, HandleTimeout);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    const TActorId Owner;
    const ui64 KesusTabletId;
    TActorId KesusPipe;
    ui64 RequestCookie = 0;
    TInstant Deadline;
    TDuration RetryDelay = TDuration::MilliSeconds(100);
    const EKind Kind;
}; // TKesusResourcesDescriber

template <typename TSettings>
class TSchemeUploader: public TExportFilesUploader<TSchemeUploader<TSettings>, TSettings> {
    using TThis = TSchemeUploader;
    using TBase = TExportFilesUploader<TThis, TSettings>;

    void GetDescription() {
        this->Send(SchemeShard, new TEvSchemeShard::TEvDescribeScheme(SourcePathId));
        this->Become(&TThis::StateDescribe);
    }

    bool FillExportProperties(const NKikimrScheme::TEvDescribeSchemeResult& describeResult, TString& error) {
        PathType = GetPathType(describeResult);

        auto properties = PathTypeToXxportProperties(PathType);
        if (!properties) {
            error = TStringBuilder() << "unable to find file properties for " << PathType;
            return false;
        }

        FileName = properties->FileName;
        SchemeFileType = properties->FileType;
        return true;
    }

    bool BuildSchemeToUpload(const NKikimrScheme::TEvDescribeSchemeResult& describeResult, TString& error) {
        if (!FillExportProperties(describeResult, error)) {
            return false;
        }

        return BuildScheme(describeResult, Scheme, DatabaseRoot, error);
    }

    void HandleSchemeDescription(TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& describeResult = ev->Get()->GetRecord();

        YDB_LOG_DEBUG("HandleSchemeDescription",
            {"self", this->SelfId()},
            {"status", describeResult.GetStatus()},
        );

        if (describeResult.GetStatus() != TEvSchemeShard::EStatus::StatusSuccess) {
            return Finish(false, describeResult.GetReason());
        }

        TString error;
        if (!BuildSchemeToUpload(describeResult, error)) {
            return Finish(false, error);
        }

        if (auto permissions = NDataShard::GenYdbPermissions(describeResult.GetPathDescription())) {
            Y_ENSURE(NYdb::NBackup::PrintProto(permissions.GetRef(), Permissions));
        } else {
            return Finish(false, TStringBuilder() << this->GetObjectKey("permissions.pb", IV.Defined()) << ": cannot infer permissions");
        }

        if (PathType == NKikimrSchemeOp::EPathTypeKesus) {
            KesusTabletId = describeResult.GetPathDescription().GetKesus().GetKesusTabletId();
            if (!KesusTabletId) {
                return Finish(false, "Coordination node tablet id is missing");
            }

            ResourcesDescriber = this->Register(new TKesusResourcesDescriber(this->SelfId(), KesusTabletId));
            this->Become(&TThis::StateWaitResources);
        } else if (IV && PathType == NKikimrSchemeOp::EPathTypeResourcePool) {
            this->CheckWorkloadVersion(WorkloadVersion, &TThis::StartUploadFiles);
        } else {
            StartUploadFiles();
        }
    }

    void HandleResources(TEvPrivate::TEvKesusResourcesDescribeResult::TPtr& ev) {
        if (ev->Sender != ResourcesDescriber) {
            return;
        }
        ResourcesDescriber = {};

        if (!ev->Get()->Success) {
            return Finish(false, ev->Get()->Error);
        }

        KesusResources = std::move(ev->Get()->Resources);
        ResourcesDescriber = this->Register(new TKesusResourcesDescriber(
            this->SelfId(), KesusTabletId, TKesusResourcesDescriber::EKind::Semaphores));
        this->Become(&TThis::StateWaitSemaphores);
    }

    bool AddFileWithChecksum(const TString& name, const TString& content, NBackup::EBackupFileType fileType, ui32 fileIndex = 0) {
        return this->AddFile(name, content, MakeSchemeFileIV(IV, fileType, fileIndex))
            && (!EnableChecksums || this->AddFile(NBackup::ChecksumKey(name), NBackup::ComputeChecksum(content)));
    }

    void HandleSemaphores(TEvPrivate::TEvKesusSemaphoresDescribeResult::TPtr& ev) {
        if (ev->Sender != ResourcesDescriber) {
            return;
        }
        ResourcesDescriber = {};
        auto& result = *ev->Get();
        if (!result.Success) {
            return Finish(false, result.Error);
        }
        KesusSemaphores = std::move(result.Semaphores);
        StartUploadFiles();
    }

    void StartUploadFiles() {
        if (!Scheme) {
            return Finish(false, TStringBuilder() << this->GetObjectKey(FileName, IV.Defined()) << ": cannot infer scheme");
        }

        if (!AddFileWithChecksum(FileName, Scheme, SchemeFileType)) {
            return;
        }

        if (PathType == NKikimrSchemeOp::EPathTypeKesus) {
            std::vector<NBackup::TRateLimiterResourceMetadata> resources;
            resources.reserve(KesusResources.size());
            for (ui32 index = 0; index < KesusResources.size(); ++index) {
                const TString resourcePath = KesusResources[index].resource_path();
                const TString exportPrefix = Sprintf("rate_limiter_resources/%03u", index + 1);
                Ydb::RateLimiter::CreateResourceRequest request;
                *request.mutable_resource() = std::move(KesusResources[index]);
                // As in tools dump, paths are supplied by restore, not stored in the request.
                request.mutable_resource()->clear_resource_path();
                TString content;
                if (!NYdb::NBackup::PrintProto(request, content)) {
                    return Finish(false, "Cannot serialize coordination node resource");
                }
                if (!AddFileWithChecksum(exportPrefix + "/" + NYdb::NDump::NFiles::CreateRateLimiter().FileName,
                        content, NBackup::EBackupFileType::CoordinationNodeCreateRateLimiter, index))
                {
                    return;
                }
                resources.push_back({.ExportPrefix = exportPrefix, .ResourcePath = resourcePath});
            }
            // This list replaces the previous attempt's list, including when it is empty.
            Metadata.SetRateLimiterResources(std::move(resources));
            KesusResources.clear();

            std::vector<NBackup::TSemaphoreMetadata> semaphores;
            semaphores.reserve(KesusSemaphores.size());
            for (ui32 index = 0; index < KesusSemaphores.size(); ++index) {
                const auto& semaphore = KesusSemaphores[index];
                const TString prefix = Sprintf("semaphores/%03u", index + 1);
                Ydb::Coordination::SessionRequest::CreateSemaphore request;
                request.set_name(semaphore.GetName());
                request.set_limit(semaphore.GetLimit());
                request.set_data(semaphore.GetData());
                TString content;
                if (!NYdb::NBackup::PrintProto(request, content)) {
                    return Finish(false, "Cannot serialize coordination node semaphore");
                }
                if (!AddFileWithChecksum(prefix + "/create_semaphore.pb",
                        content, NBackup::EBackupFileType::CoordinationNodeCreateSemaphore, index))
                {
                    return;
                }
                semaphores.push_back({.ExportPrefix = prefix, .Name = semaphore.GetName()});
            }
            Metadata.SetSemaphores(std::move(semaphores));
            KesusSemaphores.clear();
        }

        if (EnablePermissions) {
            if (!Permissions) {
                return Finish(false, TStringBuilder() << this->GetObjectKey("permissions.pb", IV.Defined()) << ": cannot infer permissions");
            }

            if (!AddFileWithChecksum("permissions.pb", Permissions, NBackup::EBackupFileType::Permissions)) {
                return;
            }
        }

        // Publish the resource list only after all its files and checksums have been uploaded.
        if (!AddFileWithChecksum("metadata.json", Metadata.Serialize(), NBackup::EBackupFileType::Metadata)) {
            return;
        }

        if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToS3Settings>) {
            if (PathType == NKikimrSchemeOp::EPathTypeResourcePool &&
                !this->AddFile(TString(ExportDataCompleteFileName), ExportCompletionContent(ExportId))) {
                return;
            }
        }
        this->UploadFiles();
    }

    void PassAway() override {
        if (ResourcesDescriber) {
            this->Send(ResourcesDescriber, new TEvents::TEvPoisonPill());
            ResourcesDescriber = {};
        }
        TBase::PassAway();
    }

    void Finish(bool success = true, const TString& error = TString()) {
        YDB_LOG_INFO("Finish",
            {"self", this->SelfId()},
            {"success", success},
            {"error", error},
        );

        this->Send(SchemeShard, new TEvPrivate::TEvExportSchemeUploadResult(ExportId, ItemIdx, success, error));
        this->PassAway();
    }

    void OnFilesUploaded(bool success, const TString& error) override {
        Finish(success, error);
    }

public:
    TSchemeUploader(
        TActorId schemeShard,
        ui64 exportId,
        ui32 itemIdx,
        TPathId sourcePathId,
        const TSettings& settings,
        const TString& databaseRoot,
        NBackup::TMetadata metadata,
        bool enablePermissions,
        bool enableChecksums,
        const TMaybe<NBackup::TEncryptionIV>& iv, TWorkloadVersion workloadVersion
    )
        : TExportFilesUploader<TSchemeUploader, TSettings>(settings, GetSchemeDestinationPrefix(settings, itemIdx))
        , SchemeShard(schemeShard)
        , ExportId(exportId)
        , ItemIdx(itemIdx)
        , SourcePathId(sourcePathId)
        , IV(iv)
        , WorkloadVersion(std::move(workloadVersion))
        , DatabaseRoot(databaseRoot)
        , EnablePermissions(enablePermissions)
        , EnableChecksums(enableChecksums)
        , Metadata(std::move(metadata))
    {
    }

    void Bootstrap() {
        GetDescription();
    }

    STATEFN(StateDescribe) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeShard::TEvDescribeSchemeResult, HandleSchemeDescription);
            sFunc(TEvents::TEvPoisonPill, this->PassAway);
        }
    }

    STATEFN(StateWaitResources) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvKesusResourcesDescribeResult, HandleResources);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

    STATEFN(StateWaitSemaphores) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvKesusSemaphoresDescribeResult, HandleSemaphores);
            sFunc(TEvents::TEvPoisonPill, PassAway);
        }
    }

private:
    TActorId SchemeShard;

    ui64 ExportId;
    ui32 ItemIdx;
    TPathId SourcePathId;
    NKikimrSchemeOp::EPathType PathType;
    NBackup::EBackupFileType SchemeFileType;
    TString FileName;

    TMaybe<NBackup::TEncryptionIV> IV;

    const TWorkloadVersion WorkloadVersion;
    TString DatabaseRoot;
    TString Scheme;
    const bool EnablePermissions;
    const bool EnableChecksums;
    TString Permissions;
    NBackup::TMetadata Metadata;
    TActorId ResourcesDescriber;
    TVector<Ydb::RateLimiter::Resource> KesusResources;
    TVector<NKikimrKesus::TSemaphoreDescription> KesusSemaphores;
    ui64 KesusTabletId = 0;
}; // TSchemeUploader

struct TEvClassifierQueries : TEventLocal<TEvClassifierQueries, EventSpaceBegin(TEvents::ES_PRIVATE)> {
    THashMap<TString, TString> Queries;
    TString Error;
};

class TReadExportClassifiers : public TQueryBase {
public:
    TReadExportClassifiers(const TString& database, TVector<TString> names)
        : TQueryBase(NKikimrServices::EXPORT, {}, database, true, true)
        , Names(std::move(names))
    {}

private:
    void OnRunQuery() override {
        // Discovery has already authorized these names under the export user's identity.
        NYdb::TParamsBuilder params;
        auto& names = params.AddParam("$names").BeginList();
        for (const auto& name : Names) {
            names.AddListItem().Utf8(name);
        }
        names.EndList().Build();
        RunStreamQuery(R"(
            DECLARE $names AS List<Utf8>;
            SELECT * FROM `.sys/resource_pool_classifiers` WHERE Name IN $names;
        )", &params);
    }

    void OnStreamResult(NYdb::TResultSet&& rows) override {
        NBackup::BuildClassifierQueries(NYdb::TProtoAccessor::GetProto(rows), Result->Queries);
    }

    void OnQueryResult() override {
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        if (status != Ydb::StatusIds::SUCCESS) {
            Result->Error = TStringBuilder() << "Cannot read resource pool classifiers: " << issues.ToOneLineString();
        }
        Send(Owner, Result.Release());
    }

    TVector<TString> Names;
    THolder<TEvClassifierQueries> Result = MakeHolder<TEvClassifierQueries>();
};

template <typename TSettings>
class TExportMetadataUploader: public TExportFilesUploader<TExportMetadataUploader<TSettings>, TSettings> {
public:
    TExportMetadataUploader(
        TActorId schemeShard,
        ui64 exportId,
        const TSettings& settings,
        const NKikimrSchemeOp::TExportMetadata& exportMetadata,
        const TString& database, bool enableChecksums
    )
        : TExportFilesUploader<TExportMetadataUploader, TSettings>(settings, NBackup::NFieldsWrappers::GetCommonDestination(settings))
        , SchemeShard(schemeShard)
        , ExportId(exportId)
        , EnableChecksums(enableChecksums)
        , ExportMetadata(exportMetadata)
        , Database(database)
    {
    }

    void Bootstrap() {
        if (ExportMetadata.HasIV()) {
            IV = NBackup::TEncryptionIV::FromBinaryString(ExportMetadata.GetIV());
        }

        TVector<TString> names;
        for (const auto& classifier : ExportMetadata.GetClassifiers()) {
            names.push_back(classifier.GetName());
        }
        if (names.empty()) {
            StartUpload();
        } else {
            this->Become(&TExportMetadataUploader::WaitForClassifiers);
            this->Register(new TReadExportClassifiers(Database, std::move(names)));
        }
    }

private:
    STATEFN(WaitForClassifiers) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvClassifierQueries, HandleClassifiers);
            sFunc(TEvents::TEvPoisonPill, this->PassAway);
        }
    }

    void HandleClassifiers(TEvClassifierQueries::TPtr& ev) {
        if (ev->Get()->Error) {
            return this->Fail(ev->Get()->Error);
        }
        Queries = std::move(ev->Get()->Queries);
        if (IV) {
            this->CheckWorkloadVersion({Database, ExportMetadata.GetWorkloadVersion()}, &TExportMetadataUploader::StartUpload);
        } else {
            StartUpload();
        }
    }

    void StartUpload() {
        if (!AddClassifierFiles(Queries) || !AddBackupMetadata() || !AddSchemaMappingMetadata() || !AddSchemaMappingJson()) {
            return;
        }
        this->UploadFiles();
    }

    bool AddClassifierFiles(const THashMap<TString, TString>& queries) {
        for (const auto& classifier : ExportMetadata.GetClassifiers()) {
            const auto* sql = queries.FindPtr(classifier.GetName());
            if (!sql) {
                this->Fail(TStringBuilder() << "Classifier disappeared during export: " << classifier.GetName());
                return false;
            }
            const auto& mapping = ExportMetadata.GetSchemaMapping(classifier.GetMappingIndex());
            TMaybe<NBackup::TEncryptionIV> itemIV;
            if (mapping.HasIV()) {
                itemIV = NBackup::TEncryptionIV::FromBinaryString(mapping.GetIV());
            }
            const auto add = [&](TStringBuf name, const TString& content, NBackup::EBackupFileType type) {
                const TString path = TStringBuilder() << mapping.GetDestinationPrefix() << '/' << name;
                return this->AddFile(path, content, MakeSchemeFileIV(itemIV, type))
                    && (!EnableChecksums || this->AddFile(NBackup::ChecksumKey(path), NBackup::ComputeChecksum(content)));
            };
            NBackup::TMetadata metadata;
            metadata.SetVersion(EnableChecksums ? 1 : 0);
            metadata.SetEnablePermissions(false);
            if (!add(NYdb::NDump::NFiles::CreateResourcePoolClassifier().FileName, *sql, NBackup::EBackupFileType::WorkloadCreate)
                || !add("metadata.json", metadata.Serialize(), NBackup::EBackupFileType::Metadata)) {
                return false;
            }
            if constexpr (std::is_same_v<TSettings, Ydb::Export::ExportToS3Settings>) {
                const TString marker = TStringBuilder() << mapping.GetDestinationPrefix() << '/' << ExportDataCompleteFileName;
                if (!this->AddFile(marker, ExportCompletionContent(ExportId))) {
                    return false;
                }
            }
        }
        return true;
    }

    bool AddBackupMetadata() {
        TString content;
        TStringOutput ss(content);
        NJson::TJsonWriter writer(&ss, false);

        writer.OpenMap();
        writer.Write("kind", "SimpleExportV0");
        if (const TString& compression = ExportMetadata.GetCompressionAlgorithm()) {
            writer.Write("compression", compression);
        }
        if (const TString& encryption = ExportMetadata.GetEncryptionAlgorithm()) {
            writer.Write("encryption", encryption);
        }
        if (EnableChecksums) {
            writer.Write("checksum", "sha256");
        }
        writer.CloseMap();

        writer.Flush();
        ss.Flush();

        return this->AddFile("metadata.json", content)
            && (!EnableChecksums || this->AddFile(NBackup::ChecksumKey("metadata.json"), NBackup::ComputeChecksum(content)));
    }

    bool AddSchemaMappingMetadata() {
        TString content;
        TStringOutput ss(content);
        NJson::TJsonWriter writer(&ss, false);

        writer.OpenMap();
        writer.Write("kind", "SchemaMappingV0");
        writer.CloseMap();

        writer.Flush();
        ss.Flush();

        return this->AddFile("SchemaMapping/metadata.json", content, IV)
            && (!EnableChecksums || this->AddFile(NBackup::ChecksumKey("SchemaMapping/metadata.json"), NBackup::ComputeChecksum(content)));
    }

    bool AddSchemaMappingJson() {
        NBackup::TSchemaMapping schemaMapping;
        for (const auto& item : ExportMetadata.GetSchemaMapping()) {
            schemaMapping.Items.emplace_back(NBackup::TSchemaMapping::TItem{
                .ExportPrefix = item.GetDestinationPrefix(),
                .ObjectPath = item.GetSourcePath(),
                .IV = item.HasIV() ? TMaybe<NBackup::TEncryptionIV>(NBackup::TEncryptionIV::FromBinaryString(item.GetIV())) : Nothing()
            });
        }

        TMaybe<NBackup::TEncryptionIV> iv;
        if (IV) {
            iv = NBackup::TEncryptionIV::Combine(*IV, NBackup::EBackupFileType::SchemaMapping, 0, 0);
        }

        const TString content = schemaMapping.Serialize();
        return this->AddFile("SchemaMapping/mapping.json", content, iv)
            && (!EnableChecksums || this->AddFile(NBackup::ChecksumKey("SchemaMapping/mapping.json"), NBackup::ComputeChecksum(content)));
    }

    void OnFilesUploaded(bool success, const TString& error) override {
        YDB_LOG_INFO("Finish uploading export metadata",
            {"self", this->SelfId()},
            {"success", success},
            {"error", error},
        );

        this->Send(SchemeShard, new TEvPrivate::TEvExportUploadMetadataResult(ExportId, success, error));
        this->PassAway();
    }

private:
    TActorId SchemeShard;
    ui64 ExportId;
    bool EnableChecksums = false;

    THashMap<TString, TString> Queries;
    NKikimrSchemeOp::TExportMetadata ExportMetadata;
    TString Database;

    TMaybe<NBackup::TEncryptionIV> IV;
};

template <typename TSettings>
IActor* CreateSchemeUploader(TActorId schemeShard, ui64 exportId, ui32 itemIdx, TPathId sourcePathId,
    const TSettings& settings, const TString& databaseRoot, NBackup::TMetadata metadata,
    bool enablePermissions, bool enableChecksums, const TMaybe<NBackup::TEncryptionIV>& iv, TWorkloadVersion workloadVersion
) {
    return new TSchemeUploader(schemeShard, exportId, itemIdx, sourcePathId, settings, databaseRoot,
        std::move(metadata), enablePermissions, enableChecksums, iv, std::move(workloadVersion));
}

template <typename TSettings>
NActors::IActor* CreateExportMetadataUploader(NActors::TActorId schemeShard, ui64 exportId,
    const TSettings& settings, const NKikimrSchemeOp::TExportMetadata& exportMetadata,
    const TString& database, bool enableChecksums
) {
    return new TExportMetadataUploader(schemeShard, exportId, settings, exportMetadata, database, enableChecksums);
}

template IActor* CreateSchemeUploader<Ydb::Export::ExportToS3Settings>(
    TActorId schemeShard, ui64 exportId, ui32 itemIdx, TPathId sourcePathId,
    const Ydb::Export::ExportToS3Settings& settings, const TString& databaseRoot, NBackup::TMetadata metadata,
    bool enablePermissions, bool enableChecksums, const TMaybe<NBackup::TEncryptionIV>& iv, TWorkloadVersion workloadVersion
);

template IActor* CreateSchemeUploader<Ydb::Export::ExportToFsSettings>(
    TActorId schemeShard, ui64 exportId, ui32 itemIdx, TPathId sourcePathId,
    const Ydb::Export::ExportToFsSettings& settings, const TString& databaseRoot, NBackup::TMetadata metadata,
    bool enablePermissions, bool enableChecksums, const TMaybe<NBackup::TEncryptionIV>& iv, TWorkloadVersion workloadVersion
);

template NActors::IActor* CreateExportMetadataUploader<Ydb::Export::ExportToS3Settings>(
    NActors::TActorId schemeShard, ui64 exportId,
    const Ydb::Export::ExportToS3Settings& settings, const NKikimrSchemeOp::TExportMetadata& exportMetadata,
    const TString& database, bool enableChecksums
);

template NActors::IActor* CreateExportMetadataUploader<Ydb::Export::ExportToFsSettings>(
    NActors::TActorId schemeShard, ui64 exportId,
    const Ydb::Export::ExportToFsSettings& settings, const NKikimrSchemeOp::TExportMetadata& exportMetadata,
    const TString& database, bool enableChecksums
);

} // NKikimr::NSchemeShard

#undef YDB_LOG_THIS_FILE_COMPONENT
