#include "blobstorage_pdisk_metadata.h"
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_actorsystem_creator.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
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

std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> ReadPDiskMetadata(
        const TString& path, const NPDisk::TMainKey& mainKey) {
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
            Send(PDiskActorId, NActors::NewEvent<NPDisk::TEvReadMetadata>());
            Become(&TThis::StateFunc, TDuration::Seconds(kMetaTimeoutSeconds), NActors::NewEvent<TEvents::TEvWakeup>());
        }

        void Handle(NPDisk::TEvReadMetadataResult::TPtr ev) {
            auto* msg = ev->Get();
            auto outcome = msg->Uncertain ? NPDisk::EPDiskMetadataOutcome::ERROR : msg->Outcome;
            switch (outcome) {
                case NPDisk::EPDiskMetadataOutcome::OK: {
                    TRope rope(std::move(msg->Metadata));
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
            return std::move(result.Metadata);
        case NPDisk::EPDiskMetadataOutcome::NO_METADATA:
            return std::nullopt;
        case NPDisk::EPDiskMetadataOutcome::ERROR:
            ythrow yexception()
                << "PDisk metadata read failed: " << (!result.Error.empty() ? result.Error : TString("ERROR")) << "\n"
                << "Details: " << details.Str();
    }
    Y_UNREACHABLE();
}

void WritePDiskMetadata(const TString& path, const NKikimrBlobStorage::TPDiskMetadataRecord& record, const NPDisk::TMainKey& mainKey,
        bool committedConfigModified) {
    NKikimrBlobStorage::TPDiskMetadataRecord adjustedRecord(record);

    const NPDisk::TMainKey effectiveMainKey = GetEffectiveMainKey(mainKey);

    if (adjustedRecord.HasCommittedStorageConfig() && (committedConfigModified || !NStorage::HasConfigBallot(adjustedRecord))) {
        auto* cfg = adjustedRecord.MutableCommittedStorageConfig();
        if (cfg->HasPrevConfig()) {
            cfg->MutablePrevConfig()->ClearPrevConfig();
        } else {
            std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> previous;
            try {
                previous = ReadPDiskMetadata(path, effectiveMainKey);
            } catch (...) {
                previous.reset();
            }
            if (previous && previous->HasCommittedStorageConfig()) {
                NStorage::SetStorageConfigParent(*cfg, previous->GetCommittedStorageConfig());
            }
        }
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(cfg);
    }

    TActorSystemCreator creator;
    auto* sys = creator.GetActorSystem();
    auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();

    TStringStream details;

    auto pdiskCfg = MakeMetadataPDiskConfig(path, kPDiskIdForMetadata, /*readOnly*/false, details);

    const NActors::TActorId pdiskActorId = RegisterPDiskActor(sys, pdiskCfg, effectiveMainKey, counters);

    class TWriter : public NActors::TActorBootstrapped<TWriter> {
        const NActors::TActorId PDiskActorId;
        NKikimrBlobStorage::TPDiskMetadataRecord Record;
        std::promise<bool> Done;
    public:
        TWriter(NActors::TActorId pdiskActorId,
                NKikimrBlobStorage::TPDiskMetadataRecord record)
            : PDiskActorId(pdiskActorId)
            , Record(std::move(record))
        {}

        std::future<bool> GetFuture() {
            return Done.get_future();
        }

        void Bootstrap() {
            TString data;
            if (!Record.SerializeToString(&data)) {
                Done.set_value(false);
                PassAway();
                return;
            }
            Send(PDiskActorId, NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(std::move(data))));
            Become(&TThis::StateFunc, TDuration::Seconds(kMetaTimeoutSeconds), NActors::NewEvent<TEvents::TEvWakeup>());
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

    auto* writer = new TWriter(pdiskActorId, std::move(adjustedRecord));
    auto fut = writer->GetFuture();
    sys->Register(writer);

    WaitOrThrow(fut, kMetaWaitTimeoutSeconds, details.Str(), "write");
    if (!fut.get()) {
        ythrow yexception()
            << "PDisk metadata write failed\n"
            << "Details: " << details.Str();
    }
}

} // NPDisk
} // NKikimr
