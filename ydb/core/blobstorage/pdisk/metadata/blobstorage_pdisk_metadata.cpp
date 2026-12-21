#include "blobstorage_pdisk_metadata.h"
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_actorsystem_creator.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <google/protobuf/util/message_differencer.h>
#include <future>

namespace NKikimr {
namespace NPDisk {

namespace {
    constexpr ui32 kNodeIdForMetadata = 1;
    constexpr ui32 kPDiskIdForMetadata = 1;
    constexpr ui32 kMetaTimeoutSeconds = 10;
    constexpr ui32 kMetaWaitTimeoutSeconds = kMetaTimeoutSeconds + 1;

    struct TMetadataReadResult {
        NPDisk::EPDiskMetadataOutcome Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
        NKikimrBlobStorage::TPDiskMetadataRecord Metadata;
        TRcBuf Payload;
        TString Error;
    };

    static NPDisk::TMainKey GetEffectiveMainKey(const NPDisk::TMainKey& mainKey) {
        NPDisk::TMainKey result = mainKey;
        if (!result.IsInitialized || result.Keys.empty()) {
            result.Initialize();
        }
        return result;
    }

    static TIntrusivePtr<TPDiskConfig> MakeMetadataPDiskConfig(const TString& path, ui32 pdiskId, bool readOnly, TStringStream& details) {
        std::optional<NPDisk::TDriveData> driveData = NPDisk::GetDriveData(path, &details);
        const NPDisk::EDeviceType deviceType = driveData ? driveData->DeviceType : NPDisk::DEVICE_TYPE_ROT;
        const ui64 category = static_cast<ui64>(TPDiskCategory(deviceType, 0).GetRaw());

        auto cfg = MakeIntrusive<TPDiskConfig>(path, static_cast<ui64>(0), static_cast<ui32>(pdiskId), category);
        cfg->ReadOnly = readOnly;
        cfg->MetadataOnly = true;
        return cfg;
    }

    static NActors::TActorId RegisterPDiskActor(NActors::TActorSystem* sys,
                                               const TIntrusivePtr<TPDiskConfig>& cfg,
                                               const NPDisk::TMainKey& mainKey,
                                               const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters) {
        IActor* pdiskActorImpl = CreatePDisk(cfg, mainKey, counters);
        const NActors::TActorId pdiskActor = sys->Register(pdiskActorImpl);
        const NActors::TActorId pdiskActorId = MakeBlobStoragePDiskID(/*nodeId*/kNodeIdForMetadata, /*pdiskId*/kPDiskIdForMetadata);
        sys->RegisterLocalService(pdiskActorId, pdiskActor);
        return pdiskActorId;
    }

    template <typename TFut>
    static inline void WaitOrThrow(TFut& fut, int timeoutSeconds, const TString& details, const char* action) {
        if (fut.wait_for(std::chrono::seconds(timeoutSeconds)) != std::future_status::ready) {
            ythrow yexception()
                << "PDisk metadata " << action << " timeout after " << timeoutSeconds << "s\n"
                << "Details: " << details;
        }
    }

} // namespace

static TMetadataReadResult ReadMetadata(const TString& path, const NPDisk::TMainKey& mainKey) {
    TActorSystemCreator creator;
    auto* sys = creator.GetActorSystem();
    auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();

    TStringStream details;

    auto pdiskCfg = MakeMetadataPDiskConfig(path, kPDiskIdForMetadata, /*readOnly*/true, details);

    const NPDisk::TMainKey effectiveMainKey = GetEffectiveMainKey(mainKey);

    const NActors::TActorId pdiskActorId = RegisterPDiskActor(sys, pdiskCfg, effectiveMainKey, counters);

    class TMetadataReader : public NActors::TActorBootstrapped<TMetadataReader> {
        const NActors::TActorId PDiskActorId;
        TMetadataReadResult Result;
        std::promise<TMetadataReadResult> Done;
    public:
        explicit TMetadataReader(NActors::TActorId pdiskActorId)
            : PDiskActorId(pdiskActorId)
        {}

        std::future<TMetadataReadResult> GetFuture() {
            return Done.get_future();
        }

        void Bootstrap() {
            Send(PDiskActorId, new NPDisk::TEvReadMetadata());
            Become(&TThis::StateFunc, TDuration::Seconds(kMetaTimeoutSeconds), new TEvents::TEvWakeup);
        }

        void Handle(NPDisk::TEvReadMetadataResult::TPtr ev) {
            auto* msg = ev->Get();
            auto outcome = msg->Uncertain ? NPDisk::EPDiskMetadataOutcome::ERROR : msg->Outcome;
            switch (outcome) {
                case NPDisk::EPDiskMetadataOutcome::OK: {
                    Result.Payload = std::move(msg->Metadata);
                    TRope rope(Result.Payload);
                    TRopeStream stream(rope.begin(), rope.size());
                    if (!Result.Metadata.ParseFromZeroCopyStream(&stream)) {
                        Result.Error = "PARSE_FAILED";
                        outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
                    }
                    break;
                }
                case NPDisk::EPDiskMetadataOutcome::NO_METADATA:
                    break;
                case NPDisk::EPDiskMetadataOutcome::ERROR:
                    Result.Error = msg->Uncertain ? "cannot verify the latest metadata" : "ERROR";
                    break;
            }
            Result.Outcome = outcome;
            Done.set_value(std::move(Result));
            PassAway();
        }

        void HandleWakeup() {
            Result.Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
            Result.Error = "TIMEOUT";
            Done.set_value(std::move(Result));
            PassAway();
        }

        STRICT_STFUNC(StateFunc,
            hFunc(NPDisk::TEvReadMetadataResult, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleWakeup);
        )
    };

    auto* reader = new TMetadataReader(pdiskActorId);
    auto fut = reader->GetFuture();
    sys->Register(reader);

    WaitOrThrow(fut, kMetaWaitTimeoutSeconds, details.Str(), "read");
    TMetadataReadResult result = fut.get();
    switch (result.Outcome) {
        case NPDisk::EPDiskMetadataOutcome::OK:
        case NPDisk::EPDiskMetadataOutcome::NO_METADATA:
            return result;
        case NPDisk::EPDiskMetadataOutcome::ERROR:
            ythrow yexception()
                << "PDisk metadata read failed: " << (!result.Error.empty() ? result.Error : TString("ERROR")) << "\n"
                << "Details: " << details.Str();
    }
    Y_UNREACHABLE();
}

std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> ReadPDiskMetadata(
        const TString& path, const NPDisk::TMainKey& mainKey) {
    auto result = ReadMetadata(path, mainKey);
    if (result.Outcome == NPDisk::EPDiskMetadataOutcome::NO_METADATA) {
        return std::nullopt;
    }
    return std::move(result.Metadata);
}

static void StoreMetadata(const TString& path, const NKikimrBlobStorage::TPDiskMetadataRecord& record,
        const NPDisk::TMainKey& mainKey, std::optional<TRcBuf> expected) {
    TString data;
    if (!record.SerializeToString(&data)) {
        ythrow yexception() << "Failed to serialize PDisk metadata";
    }
    TActorSystemCreator creator;
    auto* sys = creator.GetActorSystem();
    auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();

    TStringStream details;

    auto pdiskCfg = MakeMetadataPDiskConfig(path, kPDiskIdForMetadata, /*readOnly*/false, details);

    const NActors::TActorId pdiskActorId = RegisterPDiskActor(sys, pdiskCfg, GetEffectiveMainKey(mainKey), counters);

    class TWriter : public NActors::TActorBootstrapped<TWriter> {
        const NActors::TActorId PDiskActorId;
        std::unique_ptr<NPDisk::TEvWriteMetadata> Request;
        std::promise<bool> Done;
    public:
        TWriter(NActors::TActorId pdiskActorId, std::unique_ptr<NPDisk::TEvWriteMetadata> request)
            : PDiskActorId(pdiskActorId)
            , Request(std::move(request))
        {}

        std::future<bool> GetFuture() {
            return Done.get_future();
        }

        void Bootstrap() {
            Send(PDiskActorId, Request.release());
            Become(&TThis::StateFunc, TDuration::Seconds(kMetaTimeoutSeconds), new TEvents::TEvWakeup);
        }

        void Handle(NPDisk::TEvWriteMetadataResult::TPtr ev) {
            bool ok = (ev->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            Done.set_value(ok);
            PassAway();
        }

        void HandleWakeup() {
            Done.set_value(false);
            PassAway();
        }

        STRICT_STFUNC(StateFunc,
            hFunc(NPDisk::TEvWriteMetadataResult, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleWakeup);
        )
    };

    auto request = std::make_unique<NPDisk::TEvWriteMetadata>(TRcBuf(std::move(data)), std::move(expected));
    auto* writer = new TWriter(pdiskActorId, std::move(request));
    auto fut = writer->GetFuture();
    sys->Register(writer);

    WaitOrThrow(fut, kMetaWaitTimeoutSeconds, details.Str(), "write");
    if (!fut.get()) {
        ythrow yexception()
            << "PDisk metadata write failed\n"
            << "Details: " << details.Str();
    }
}

void WritePDiskMetadata(const TString& path, const NKikimrBlobStorage::TPDiskMetadataRecord& record, const NPDisk::TMainKey& mainKey,
        bool committedConfigModified) {
    auto previous = ReadMetadata(path, mainKey);
    const auto& base = previous.Metadata.GetCommittedStorageConfig();
    if (NStorage::IsVotingConfig(base)) {
        if (google::protobuf::util::MessageDifferencer::Equals(previous.Metadata, record)) {
            return;
        }
        if (previous.Metadata.HasAcceptedBallot() || record.HasAcceptedBallot()) {
            ythrow yexception() << "Cannot repair a configuration with an accepted ballot";
        }
        if (!NStorage::IsValidConfigBallotRecord(previous.Metadata)) {
            ythrow yexception() << "Cannot repair invalid voting metadata on disk";
        }
        const auto& edited = record.GetCommittedStorageConfig();
        if (edited.GetFingerprint() != base.GetFingerprint() || edited.GetGeneration() != base.GetGeneration() + 1) {
            ythrow yexception() << "Expected the next generation with the current committed fingerprint";
        }
        // Only the root can decide the repair. Keep the published checkpoint and votes from this disk.
        auto* repair = previous.Metadata.MutableRepairConfig();
        *repair = edited;
        NStorage::SetStorageConfigParent(*repair, base);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(repair);
        if (auto error = NStorage::ValidateConfigRepair(base, *repair)) {
            ythrow yexception() << "Invalid configuration repair: " << *error;
        }
        return StoreMetadata(path, previous.Metadata, mainKey, std::move(previous.Payload));
    }

    if (NStorage::IsVotingConfig(record.GetCommittedStorageConfig())) {
        if (previous.Outcome != EPDiskMetadataOutcome::NO_METADATA || committedConfigModified
                || !NStorage::IsValidConfigBallotRecord(record) || record.HasRepairConfig()) {
            ythrow yexception() << "A repair requires the original voting checkpoint on disk";
        }
        return StoreMetadata(path, record, mainKey, std::move(previous.Payload));
    }

    NKikimrBlobStorage::TPDiskMetadataRecord adjustedRecord(record);
    if (adjustedRecord.HasCommittedStorageConfig() && (committedConfigModified || !NStorage::HasConfigBallot(adjustedRecord))) {
        auto* cfg = adjustedRecord.MutableCommittedStorageConfig();
        if (cfg->HasPrevConfig()) {
            cfg->MutablePrevConfig()->ClearPrevConfig();
        } else if (previous.Metadata.HasCommittedStorageConfig()) {
            NStorage::SetStorageConfigParent(*cfg, base);
        }
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(cfg);
    }
    StoreMetadata(path, adjustedRecord, mainKey, std::move(previous.Payload));
}

void CleanPDiskMetadata(const TString& path, const NPDisk::TMainKey& mainKey) {
    StoreMetadata(path, {}, mainKey, std::nullopt);
}

} // NPDisk
} // NKikimr
