#include "blobstorage_pdisk_metadata.h"
#include <ydb/core/blobstorage/nodewarden/distconf_quorum.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_impl.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_actorsystem_creator.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/yaml_config/yaml_config.h>
#include <ydb/library/yaml_config/yaml_config_parser.h>
#include <ydb/library/yaml_json/yaml_to_json.h>
#include <google/protobuf/util/message_differencer.h>
#include <util/string/hex.h>
#include <algorithm>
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
        std::optional<ui64> Guid;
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
            Send(PDiskActorId, NActors::NewEvent<NPDisk::TEvReadMetadata>());
            Become(&TThis::StateFunc, TDuration::Seconds(kMetaTimeoutSeconds), NActors::NewEvent<TEvents::TEvWakeup>());
        }

        void Handle(NPDisk::TEvReadMetadataResult::TPtr ev) {
            auto* msg = ev->Get();
            Result.Guid = msg->PDiskGuid;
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

    auto request = NActors::MakeEventUnique<NPDisk::TEvWriteMetadata>(TRcBuf(std::move(data)), std::move(expected));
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
    const auto voting = [](const auto& metadata) {
        return NStorage::IsVotingConfig(metadata.GetCommittedStorageConfig())
            || NStorage::IsVotingConfig(metadata.GetProposedStorageConfig());
    };
    if (voting(previous.Metadata) || voting(record)) {
        if (google::protobuf::util::MessageDifferencer::Equals(previous.Metadata, record)) {
            return;
        }
        ythrow yexception() << "Cannot overwrite voting metadata. Use --committed-yaml for offline recovery";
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

static void CheckRecoveryYaml(const TString& yaml, const NKikimrConfig::TAppConfig& appConfig,
        const NKikimrBlobStorage::TStorageConfig& base) {
    const auto check = [&](const NKikimrConfig::TAppConfig& app) {
        if (app.HasBridgeConfig()) {
            ythrow yexception() << "Cannot configure a bridge during recovery";
        }
        if (app.GetNameserviceConfig().GetClusterUUID() != base.GetClusterUUID()) {
            ythrow yexception() << "Cannot change the cluster UUID during recovery";
        }
        if (app.GetFeatureFlags().GetForceDistconfDisable()) {
            ythrow yexception() << "Cannot set force_distconf_disable during recovery";
        }
        const auto& policy = app.GetSelfManagementConfig();
        if (!policy.GetEnabled() || !policy.GetEnableDistconfCommitBarrier()) {
            ythrow yexception() << "Change the Distconf mode with a regular Replace";
        }
    };
    check(appConfig);
    auto doc = NFyaml::TDocument::Parse(yaml);
    doc.Resolve();
    if (doc.Root().Map().Has("selector_config")) {
        const auto model = NYamlConfig::ParseConfig(doc);
        for (const auto& selector : model.Selectors) {
            const auto fields = selector.Config.Map();
            if (fields.Has("hosts") || fields.Has("host_configs") || fields.Has("blob_storage_config")
                    || (fields.Has("nameservice_config") && fields.at("nameservice_config").Map().Has("node"))) {
                ythrow yexception() << "Recovery does not support storage layout overrides in selector_config";
            }
        }
        NYamlConfig::EnumerateDistinctProjections(doc,
            {"/feature_flags", "/self_management_config", "/nameservice_config", "/bridge_config"},
            [&](NFyaml::TNodeRef config) { check(NYamlConfig::YamlToProto(config, true, false)); });
    }
    NYamlConfig::ValidateConfig(doc, NYamlConfig::CreateDefaultConfigSwissKnife().get());
}

TString RecoverPDiskMetadata(const TString& path, const NKikimrBlobStorage::TPDiskMetadataRecord& source,
        const TMainKey& mainKey, const TString& yaml, bool dryRun) {
    using namespace NStorage;
    using TKeeper = TDistributedConfigKeeper;
    const auto& base = source.GetCommittedStorageConfig();
    if (!IsVotingConfig(base) || !IsValidConfigBallotRecord(source) || base.GetSelfAssemblyUUID().empty()) {
        ythrow yexception() << "Expected an unedited voting checkpoint";
    }
    const ui64 lastGeneration = Max(base.GetGeneration(), source.GetProposedStorageConfig().GetGeneration());
    if (lastGeneration >= Max<ui64>() - 1) {
        ythrow yexception() << "No generation available for recovery";
    }
    const ui64 generation = lastGeneration + 1;

    auto disk = ReadMetadata(path, mainKey);
    const auto& current = disk.Metadata.GetCommittedStorageConfig();
    const auto voters = GetConfigVoters(base);
    if (!IsVotingConfig(current) || !IsValidConfigBallotRecord(disk.Metadata)
            || !disk.Guid || !std::ranges::any_of(voters.GetDisks(), [&](const auto& voter) {
                return voter.GetGuid() == *disk.Guid;
            })) {
        ythrow yexception() << "Expected a formatted voter with readable voting metadata";
    }

    TString original;
    if (auto error = DecomposeConfig(base.GetConfigComposite(), &original, nullptr, nullptr)) {
        ythrow yexception() << "Cannot read the original YAML: " << *error;
    }
    auto yamlVersion = [](const auto& config) {
        TString text;
        if (auto error = DecomposeConfig(config.GetConfigComposite(), &text, nullptr, nullptr)) {
            ythrow yexception() << *error;
        }
        const auto version = NYamlConfig::GetMainMetadata(text).Version;
        if (!version) {
            ythrow yexception() << "Missing YAML version in voting metadata";
        }
        return *version;
    };
    const auto metadata = NYamlConfig::GetMainMetadata(yaml);
    const auto previous = NYamlConfig::GetMainMetadata(original);
    ui64 latest = previous.Version.value_or(0);
    if (source.HasAcceptedBallot() && source.GetProposedStorageConfig().HasConfigComposite()) {
        latest = Max(latest, yamlVersion(source.GetProposedStorageConfig()));
    }
    const auto main = NYaml::Yaml2Json(YAML::Load(yaml), true);
    NYaml::ValidateMetadata(main["metadata"]);
    if (main["metadata"]["kind"] != "MainConfig" || !main["config"].IsMap() || !metadata.Cluster
            || *metadata.Cluster != base.GetClusterUUID() || !previous.Version || !metadata.Version
            || latest >= Max<ui32>() - 1 || *metadata.Version != latest + 1) {
        ythrow yexception() << "Expected the next MainConfig YAML version for the same cluster";
    }
    NKikimrConfig::TAppConfig app, prior;
    NYaml::Parse(main, NYaml::GetJsonToProtoConfig(), app, true);
    CheckRecoveryYaml(yaml, app, base);
    NYaml::Parse(NYaml::Yaml2Json(YAML::Load(original), true), NYaml::GetJsonToProtoConfig(true), prior, true);

    NKikimrBlobStorage::TPDiskMetadataRecord recovered;
    auto& config = *recovered.MutableCommittedStorageConfig();
    config = base;
    TString reason;
    if (!DeriveStorageConfig(app, &config, &reason, &prior.GetDomainsConfig())) {
        ythrow yexception() << "Invalid recovery config: " << reason;
    }
    config.SetGeneration(generation);
    SetStorageConfigParent(config, base);
    const auto fetched = NYamlConfig::UpgradeMainConfigVersion(yaml);
    NFyaml::TDocument::Parse(fetched).Resolve();
    if (auto error = TKeeper::UpdateConfigComposite(config, yaml, fetched)) {
        ythrow yexception() << *error;
    }
    TKeeper::UpdateFingerprint(&config);
    if (auto error = ValidateConfigUpdate(base, config)) {
        ythrow yexception() << *error;
    }
    if (!IsVotingConfig(config) || !SameConfigVoters(voters, GetConfigVoters(config)) || !HasSameConfiguredDrives(base, config)
            || config.HasStateStorageConfig() != config.HasStateStorageBoardConfig()
            || config.HasStateStorageConfig() != config.HasSchemeBoardConfig()) {
        ythrow yexception() << "Recovery requires unchanged voting membership and drives, and complete State Storage settings";
    }
    const TString result = TStringBuilder() << (dryRun ? "Validated" : "Stored") << " generation " << generation
        << " fingerprint " << HexEncode(config.GetFingerprint()) << " voter " << *disk.Guid;
    if (disk.Metadata.HasPromisedBallot()) {
        *recovered.MutablePromisedBallot() = disk.Metadata.GetPromisedBallot();
    }
    if (google::protobuf::util::MessageDifferencer::Equals(disk.Metadata, recovered)) {
        return result;
    }

    const auto check = [&](const auto& old, bool checkYaml = true) {
        if (!IsVotingConfig(old) || old.GetSelfAssemblyUUID() != base.GetSelfAssemblyUUID()
                || old.GetClusterUUID() != base.GetClusterUUID() || !SameConfigVoters(voters, GetConfigVoters(old))
                || old.GetGeneration() >= generation) {
            ythrow yexception() << "Conflicting cluster, voter set or generation " << old.GetGeneration();
        }
        if (checkYaml && old.HasConfigComposite() && old.GetConfigComposite() != base.GetConfigComposite()
                && yamlVersion(old) >= *metadata.Version) {
            ythrow yexception() << "Recovery YAML must be newer than all previous versions";
        }
    };
    check(current);
    if (current.GetGeneration() > base.GetGeneration() || (current.GetGeneration() == base.GetGeneration()
            && current.GetFingerprint() != base.GetFingerprint())) {
        ythrow yexception() << "Use the latest common committed snapshot as the recovery base";
    }
    if (disk.Metadata.HasAcceptedBallot()) {
        const auto& accepted = disk.Metadata.GetProposedStorageConfig();
        const bool superseded = disk.Metadata.GetCommitPendingFingerprint().empty()
            && accepted.GetPrevConfig().GetGeneration() < base.GetGeneration();
        check(accepted, !superseded);
    }
    if (source.HasAcceptedBallot()) {
        check(source.GetProposedStorageConfig(), false);
    }
    if (!dryRun) {
        StoreMetadata(path, recovered, mainKey, std::move(disk.Payload));
    }
    return result;
}

void CleanPDiskMetadata(const TString& path, const NPDisk::TMainKey& mainKey) {
    StoreMetadata(path, {}, mainKey, std::nullopt);
}

} // NPDisk
} // NKikimr
