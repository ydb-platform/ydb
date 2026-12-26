#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/pdisk/mock/subsystem.h>

#include "node_warden_mock.h"
#include "ydb/core/blobstorage/dsproxy/dsproxy.h"

#include <ydb/core/driver_lib/version/version.h>
#include <ydb/core/base/blobstorage_common.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/retro_tracing_impl/distributed_collector/distributed_retro_collector.h>
#include <ydb/core/tablet/resource_broker.h>

#include <library/cpp/testing/unittest/registar.h>
#include <optional>
#include <ydb/library/actors/wilson/test_util/fake_wilson_uploader.h>
#include <ydb/library/actors/retro_tracing/collector/retro_collector.h>

static auto& Cconf = Cnull;

struct TEnvironmentSetup {
    std::unique_ptr<TTestActorSystem> Runtime;
    static constexpr ui32 DrivesPerNode = 5;
    const TString DomainName = "Root";
    const ui32 DomainId = 1;
    const ui64 TabletId = MakeBSControllerID();
    const ui32 GroupId = 0;
    const TString StoragePoolName = "test";
    const ui32 NumGroups = 1;
    TIntrusivePtr<NFake::TProxyDS> Group0 = MakeIntrusive<NFake::TProxyDS>();
    TPDiskMockStates PDiskMockStates;
    std::map<std::pair<ui32, TString>, std::shared_ptr<TPDiskMockState::TMetadata>> PDiskMetadataByPath;
    TVector<TActorId> PDiskActors;
    std::set<TActorId> CommencedReplication;
    std::unordered_map<ui32, TString> Cache;

    using TIcbControlKey = std::pair<ui32, TString>; // { nodeId, name }

    static const std::initializer_list<ui32> DebugLogComponents;
    std::unordered_map<TIcbControlKey, TControlWrapper> IcbControls;

    std::unordered_map<ui32, NWilson::TFakeWilsonUploader*> FakeWilsonUploaders;

    struct TSettings {
        const ui32 NodeCount = 9;
        const bool VDiskReplPausedAtStart = false;
        const TBlobStorageGroupType Erasure = TBlobStorageGroupType::ErasureNone;
        const TNodeWardenMockActor::TSetup::TPtr NodeWardenMockSetup = nullptr;
        const bool Encryption = false;
        const std::function<void(ui32, TNodeWardenConfig&)> ConfigPreprocessor = nullptr;
        const std::function<void(TTestActorSystem&)> PrepareRuntime = nullptr;
        const std::function<void(TVDiskConfig&)> VDiskConfigPreprocessor = nullptr;
        const ui32 ControllerNodeId = 1;
        const bool Cache = false;
        const ui32 NumDataCenters = 0;
        const std::function<TNodeLocation(ui32)> LocationGenerator = nullptr;
        const bool SetupHive = false;
        const bool SuppressCompatibilityCheck = false;
        const TFeatureFlags FeatureFlags = {};
        const NPDisk::EDeviceType DiskType = NPDisk::EDeviceType::DEVICE_TYPE_NVME;
        const ui64 BurstThresholdNs = 0;
        const ui32 MinHugeBlobInBytes = 0;
        const float DiskTimeAvailableScale = 1;
        const bool UseFakeConfigDispatcher = false;
        const float SlowDiskThreshold = 2;
        const float VDiskPredictedDelayMultiplier = 1;
        const bool UseActorSystemTimeInBSQueue = true;
        const ui32 MaxNumOfSlowDisks = 2;
        const ui32 ReplMaxQuantumBytes = 0;
        const ui32 ReplMaxDonorNotReadyCount = 0;
        const ui64 PDiskSize = 10_TB;
        const ui64 PDiskChunkSize = 0;
        const bool TrackSharedQuotaInPDiskMock = false;
        const bool ReportVDiskMetricsInPDiskMock = false;
        // Mock PDisks lay data chunks out in encrypted sectors and hand out the format context, as a real PDisk does.
        // Off: plain data chunks with whole-sector append blocks.
        const bool SectorFormatInPDiskMock = true;
        // VDiskControls.EnableVDiskSectorPreparation: VDisks build and open data sectors themselves.
        const bool EnableVDiskSectorPreparation = false;
        const bool SelfManagementConfig = false;
        const bool EnableDeepScrubbing = false;
        const ui32 NumPiles = 0;
        const bool AutomaticBootstrap = false;
        const std::function<TIntrusivePtr<TStateStorageInfo>(std::function<TActorId(ui32, ui32)>, ui32)> StateStorageInfoGenerator = nullptr;
        const bool EnablePhantomFlagStorage = false;
        const ui64 PhantomFlagStorageLimitPerVDiskBytes = 10'000'000; // 10_MB
        const ui64 VolatilePhantomFlagStorageBlobSizeLimitBytes = 1;
        const bool TinySyncLog = false;
        const TDuration MaxPutTimeoutDSProxy = TDuration::Seconds(60);
        const bool StartFakeWilsonCollectors = false;
        const bool EnableChunkKeeper = true;
        const bool EnablePersistentPhantomFlagStorage = false;
        const bool SetupResourceBroker = false;
        // Global blob_storage_config knob. Unset stays unset, so the flag alone leaves the size-class heap.
        const std::optional<ui32> VDiskHeapAllocatorNumLeadingDisks = std::nullopt;
        const std::optional<ui32> VDiskFreshLogoBlobBTreeNumLeadingDisks = std::nullopt;
        // number of nodes listed in the initial config of automatically bootstrapped cluster (all of them, if zero);
        // nodes not listed there are not started until the test adds them to the config, see ConfiguredNodeCount
        const ui32 InitialConfiguredNodeCount = 0;
    };

    const TSettings Settings;

    // number of first nodes listed in the config of automatically bootstrapped cluster; the test changes it when it
    // adds nodes to the cluster config, so that nodes started afterwards get the new startup config
    ui32 ConfiguredNodeCount = 0;

    class TFakeConfigDispatcher : public TActor<TFakeConfigDispatcher> {
        std::unordered_set<TActorId> Subscribers;

        struct TConfigDistributionTask {
            TActorId Sender;
            ui64 Cookie;
            std::unique_ptr<IEventBase> Response;
            THashSet<TActorId> RepliesPending;

            TConfigDistributionTask(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev)
                : Sender(ev->Sender)
                , Cookie(ev->Cookie)
                , Response(std::make_unique<NConsole::TEvConsole::TEvConfigNotificationResponse>(ev->Get()->Record))
            {}
        };

        std::map<std::tuple<TActorId, ui64>, std::shared_ptr<TConfigDistributionTask>> TasksPending;
        ui64 LastCookie = 0;

    public:
        TFakeConfigDispatcher()
            : TActor<TFakeConfigDispatcher>(&TFakeConfigDispatcher::StateWork)
        {
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(NConsole::TEvConfigsDispatcher::TEvGetConfigRequest, Handle)
                hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest, Handle)
                hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle)
                hFunc(NConsole::TEvConsole::TEvConfigNotificationResponse, Handle)
                hFunc(NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest, Handle)
                hFunc(TEvents::TEvUndelivered, Handle)
            }
        }

        void Handle(NConsole::TEvConfigsDispatcher::TEvGetConfigRequest::TPtr& ev) {
            // The fake dispatcher only distributes explicit test updates.
            auto response = std::make_unique<NConsole::TEvConfigsDispatcher::TEvGetConfigResponse>();
            response->Config = std::make_shared<NKikimrConfig::TAppConfig>();
            Send(ev->Sender, std::move(response), 0, ev->Cookie);
        }

        void Handle(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest::TPtr& ev) {
            const auto& items = ev->Get()->ConfigItemKinds;
            if (items.empty() || items.front() != NKikimrConsole::TConfigItem::BlobStorageConfigItem) {
                return;
            }
            Cconf << "@ subscribed " << ev->Sender << Endl;
            Subscribers.emplace(ev->Sender);
        }

        void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev) {
            auto task = std::make_shared<TConfigDistributionTask>(ev);
            const ui64 cookie = ++LastCookie;

            for (auto& id : Subscribers) {
                auto update = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
                update->Record.CopyFrom(ev->Get()->Record);
                Send(id, std::move(update), IEventHandle::FlagTrackDelivery, cookie);
                task->RepliesPending.insert(id);
                const auto [it, inserted] = TasksPending.emplace(std::make_tuple(id, cookie), task);
                Y_ABORT_UNLESS(inserted);
            }

            Cconf << "@ created task " << cookie << " for " << Subscribers.size() << " subscribers from " <<
                ev->Sender << " cookie " << ev->Cookie << Endl;
        }

        void Handle(TEvents::TEvUndelivered::TPtr& ev) {
            Cconf << "@ undelivered " << ev->Sender << " cookie " << ev->Cookie << Endl;
            const auto nh = TasksPending.extract(std::make_tuple(ev->Sender, ev->Cookie));
            Y_ABORT_UNLESS(nh);
            Finish(*nh.mapped(), ev->Sender);
        }

        void Finish(TConfigDistributionTask& task, TActorId sender) {
            Cconf << "@ finish from " << sender << " task " << task.Sender << " cookie " << task.Cookie << Endl;
            const size_t numErased = task.RepliesPending.erase(sender);
            Y_ABORT_UNLESS(numErased);
            if (task.RepliesPending.empty()) {
                Send(task.Sender, task.Response.release(), 0, task.Cookie);
            }
        }

        void Handle(NConsole::TEvConsole::TEvConfigNotificationResponse::TPtr& ev) {
            Cconf << "@ TEvConfigNotificationResponse from " << ev->Sender << " cookie " << ev->Cookie << Endl;
            const auto nh = TasksPending.extract(std::make_tuple(ev->Sender, ev->Cookie));
            Y_ABORT_UNLESS(nh);
            Finish(*nh.mapped(), ev->Sender);
        }

        void Handle(NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest::TPtr& ev) {
            Cconf << "@ TEvRemoveConfigSubscriptionRequest from " << ev->Sender << Endl;

            for (auto it = TasksPending.lower_bound(std::make_tuple(ev->Sender, 0)); it != TasksPending.end() &&
                    std::get<0>(it->first) == ev->Sender; it = TasksPending.erase(it)) {
                Finish(*it->second, ev->Sender);
            }

            const size_t numErased = Subscribers.erase(ev->Sender);
            Y_ABORT_UNLESS(numErased);
            Send(ev->Sender, NActors::NewEvent<NConsole::TEvConsole::TEvRemoveConfigSubscriptionResponse>());
        }
    };

    TEnvironmentSetup(bool vdiskReplPausedAtStart, TBlobStorageGroupType erasure = TBlobStorageGroupType::ErasureNone)
        : TEnvironmentSetup(TSettings{
            .VDiskReplPausedAtStart = vdiskReplPausedAtStart,
            .Erasure = erasure
        })
    {}

    TEnvironmentSetup(ui32 nodeCount, TNodeWardenMockActor::TSetup::TPtr nodeWardenMockSetup,
            TBlobStorageGroupType erasure = TBlobStorageGroupType::ErasureNone)
        : TEnvironmentSetup(TSettings{
            .NodeCount = nodeCount,
            .Erasure = erasure,
            .NodeWardenMockSetup = std::move(nodeWardenMockSetup),
        })
    {}

    TEnvironmentSetup(TSettings&& settings)
        : Settings(std::move(settings))
        , ConfiguredNodeCount(Settings.InitialConfiguredNodeCount ? Settings.InitialConfiguredNodeCount : Settings.NodeCount)
    {
        struct TSetupEnv { TSetupEnv() { TEnvironmentSetup::SetupEnv(); } };
        Singleton<TSetupEnv>();
        Initialize();
    }

    ~TEnvironmentSetup() {
        Cleanup();
    }

    static void SetupEnv() {
        ui64 seed = RandomNumber<ui64>();
        if (const TString& s = GetEnv("SEED", "")) {
            seed = FromString<ui64>(s);
        }
        SetRandomSeed(seed);
        TAppData::RandomProvider = CreateDeterministicRandomProvider(RandomNumber<ui64>());
        Cerr << "RandomSeed# " << seed << Endl;
    }

    TInstant Now() {
        return TAppData::TimeProvider->Now();
    }

    static TString GenerateRandomString(ui32 len, ui64 seed) {
        TString res = TString::Uninitialized(len);
        char *p = res.Detach();
        char *end = p + len;
        TReallyFastRng32 rng(seed);
        for (; p + sizeof(ui32) < end; p += sizeof(ui32)) {
            WriteUnaligned<ui32>(p, rng());
        }
        for (; p < end; ++p) {
            *p = rng();
        }
        return res;
    }

    TString GenerateRandomString(ui32 len) {
        return GenerateRandomString(len, RandomNumber<ui64>());
    }

    ui32 GetNumDataCenters() const {
        return Settings.NumDataCenters ? Settings.NumDataCenters :
            Settings.Erasure.GetErasure() == TBlobStorageGroupType::ErasureMirror3dc ? 3 : 1;
    }

    std::unique_ptr<TTestActorSystem> MakeRuntime() {
        TFeatureFlags featureFlags;
        featureFlags.SetSuppressCompatibilityCheck(Settings.SuppressCompatibilityCheck);

        auto domainsInfo = MakeIntrusive<TDomainsInfo>();
        auto domain = TDomainsInfo::TDomain::ConstructEmptyDomain(DomainName, DomainId);
        domainsInfo->AddDomain(domain.Get());
        if (Settings.SetupHive) {
            domainsInfo->AddHive(MakeDefaultHiveID());
        }

        auto res = std::make_unique<TTestActorSystem>(Settings.NodeCount, NLog::PRI_ERROR, domainsInfo, featureFlags);

        if (Settings.NumPiles) {
            auto& bridgeConfig = res->GetAppDataBridgeConfig();
            for (ui32 i = 0; i < Settings.NumPiles; ++i) {
                auto *pile = bridgeConfig.AddPiles();
                pile->SetName(TStringBuilder() << "pile_" << i + 1);
            }
        }

        return res;
    }

    void Initialize() {
        Runtime = MakeRuntime();
        Runtime->SetupNodeSubSystems = [this](ui32, TActorSystemSetup* setup) {
            setup->RegisterSubSystem<IPDiskSubsystem>(std::make_unique<TMockPDiskSubsystem>(&PDiskMockStates,
                [this](ui32 nodeId, ui32 pdiskId, const TPDiskConfig& cfg) {
                    const ui32 chunkSize = Settings.PDiskChunkSize
                        ? static_cast<ui32>(Settings.PDiskChunkSize) : cfg.ChunkSize;
                    const auto policy = Settings.TrackSharedQuotaInPDiskMock
                        ? TPDiskMockState::ESpaceColorPolicy::SharedQuota
                        : TPDiskMockState::ESpaceColorPolicy::None;
                    // Temporary and configured PDisk ids open the same physical metadata.
                    auto& metadata = PDiskMetadataByPath[{nodeId, cfg.Path}];
                    if (!metadata) {
                        metadata = std::make_shared<TPDiskMockState::TMetadata>();
                    }
                    auto state = MakeIntrusive<TPDiskMockState>(nodeId, pdiskId, cfg.PDiskGuid,
                        Settings.PDiskSize, chunkSize, cfg.ReadOnly, Settings.DiskType, policy, metadata,
                        Settings.SectorFormatInPDiskMock);
                    state->SetReportVDiskMetrics(Settings.ReportVDiskMetricsInPDiskMock);
                    return state;
                },
                [this](TActorId actorId) { PDiskActors.push_back(actorId); }));
        };
        TAppData::TimeProvider = TTestActorSystem::CreateTimeProvider();
        if (Settings.PrepareRuntime) {
            Settings.PrepareRuntime(*Runtime);
        }
        if (Settings.StateStorageInfoGenerator) {
            Runtime->StateStorageInfoGenerator = Settings.StateStorageInfoGenerator;
        }
        SetupLogging();
        Runtime->Start();

        if (Settings.LocationGenerator) {
            Runtime->SetupTabletRuntime(Settings.LocationGenerator, Settings.ControllerNodeId);
        } else {
            Runtime->SetupTabletRuntime(GetNumDataCenters(), Settings.ControllerNodeId);
        }
        SetupStaticStorage();
        SetupStorage();
        SetupTablet();
        for (ui32 nodeId : Runtime->GetNodes()) {
            if (IsNodeConfigured(nodeId)) {
                SetupTenantPool(nodeId);
            } else {
                Runtime->StopNode(nodeId); // node is not part of the cluster config yet
            }
        }
    }

    bool IsNodeConfigured(ui32 nodeId) const {
        return nodeId <= ConfiguredNodeCount;
    }

    void StopNode(ui32 nodeId) {
        Runtime->StopNode(nodeId);
    }

    void StartNode(ui32 nodeId) {
        Runtime->StartNode(nodeId);
        if (Settings.LocationGenerator) {
            Runtime->SetupTabletRuntime(Settings.LocationGenerator, Settings.ControllerNodeId, nodeId);
        } else {
            Runtime->SetupTabletRuntime(GetNumDataCenters(), Settings.ControllerNodeId, nodeId);
        }
        if (nodeId == Settings.ControllerNodeId) {
            SetupStaticStorage();
        }
        // node warden must be started before tablets as bootstrapper queries it for storage config in bridge mode
        SetupStorage(nodeId);
        if (nodeId == Settings.ControllerNodeId) {
            SetupTablet();
        }
        SetupTenantPool(nodeId);
    }

    void RestartNode(ui32 nodeId) {
        StopNode(nodeId);
        StartNode(nodeId);
    }

    void Cleanup() {
        Runtime->Stop();
        Runtime.reset();
    }

    template<typename TEvent>
    TAutoPtr<TEventHandle<TEvent>> WaitForEdgeActorEvent(const TActorId& actorId, bool termOnCapture = true,
            TInstant deadline = TInstant::Max()) {
        std::set<TActorId> ids{actorId};

        TActorId wakeup;
        if (deadline != TInstant::Max()) {
            wakeup = Runtime->AllocateEdgeActor(actorId.NodeId(), __FILE__, __LINE__);
            Runtime->Schedule(deadline, IEventHandle::Create(TEvents::TSystem::Wakeup, 0, wakeup, {}, nullptr, 0), nullptr,
                wakeup.NodeId());
            ids.insert(wakeup);
        }

        for (;;) {
            auto ev = Runtime->WaitForEdgeActorEvent(ids);
            if (ev->GetRecipientRewrite() == wakeup && ev->GetTypeRewrite() == TEvents::TSystem::Wakeup) {
                Runtime->DestroyActor(wakeup);
                return nullptr;
            } else if (ev->GetTypeRewrite() == TEvent::EventType) {
                TAutoPtr<TEventHandle<TEvent>> res = reinterpret_cast<TEventHandle<TEvent>*>(ev.release());
                if (termOnCapture) {
                    Runtime->DestroyActor(actorId);
                }
                if (wakeup) {
                    Runtime->DestroyActor(wakeup);
                }
                return res;
            }
        }
    }

    NKikimrBlobStorage::TConfigResponse Invoke(const NKikimrBlobStorage::TConfigRequest& request) {
        const TActorId self = Runtime->AllocateEdgeActor(Settings.ControllerNodeId, __FILE__, __LINE__);
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
        ev->Record.MutableRequest()->CopyFrom(request);
        Runtime->SendToPipe(TabletId, self, ev.release(), 0, TTestActorSystem::GetPipeConfigWithRetries());
        auto response = WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerConfigResponse>(self);
        return response->Get()->Record.GetResponse();
    }

    void SetupLogging() {
        Runtime->SetLogPriority(NKikimrServices::BS_HULLCOMP, NLog::PRI_NOTICE);
        Runtime->SetLogPriority(NKikimrServices::BS_VDISK_SCRUB, NLog::PRI_NOTICE);

        auto prio = NLog::PRI_ERROR;
        Runtime->SetLogPriority(NKikimrServices::TABLET_MAIN, prio);
        Runtime->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, prio);
        Runtime->SetLogPriority(NKikimrServices::PIPE_CLIENT, prio);
        Runtime->SetLogPriority(NKikimrServices::PIPE_SERVER, prio);
        Runtime->SetLogPriority(NKikimrServices::TABLET_RESOLVER, prio);
        Runtime->SetLogPriority(NKikimrServices::STATESTORAGE, prio);
        Runtime->SetLogPriority(NKikimrServices::BOOTSTRAPPER, prio);
        Runtime->SetLogPriority(NKikimrServices::BS_NODE, prio);

        for (const auto& comp : DebugLogComponents) {
            Runtime->SetLogPriority(comp, NLog::PRI_DEBUG);
        }

        // toggle the flag to enable logging of actor names and events
        bool printActorNamesAndEvents = false;
        if (printActorNamesAndEvents) {
            Runtime->SetOwnLogPriority(NActors::NLog::EPrio::Info);
        }

        // Runtime->SetLogPriority(NKikimrServices::BS_REQUEST_COST, NLog::PRI_TRACE);
    }

    void SetupStaticStorage() {
        if (Settings.SelfManagementConfig && Settings.AutomaticBootstrap && Settings.LocationGenerator) {
            return;
        }
        const TActorId proxyId = MakeBlobStorageProxyID(GroupId);
        for (const ui32 nodeId : Runtime->GetNodes()) {
            Runtime->RegisterService(proxyId, Runtime->Register(CreateBlobStorageGroupProxyMockActor(Group0), nodeId));
        }
    }

    void SetupStorage(ui32 targetNodeId = 0) {
        for (ui32 nodeId : Runtime->GetNodes()) {
            if (targetNodeId ? nodeId != targetNodeId : !IsNodeConfigured(nodeId)) {
                continue;
            }

            std::unique_ptr<IActor> warden;

            if (Settings.NodeWardenMockSetup) {
                warden.reset(new TNodeWardenMockActor(Settings.NodeWardenMockSetup));
            } else {
                auto config = MakeIntrusive<TNodeWardenConfig>();
                if (Settings.SelfManagementConfig) {
                    config->SelfManagementConfig = std::make_unique<NKikimrConfig::TSelfManagementConfig>();
                    config->SelfManagementConfig->SetEnabled(true);
                    if (Settings.AutomaticBootstrap) {
                        config->SelfManagementConfig->SetErasureSpecies(TBlobStorageGroupType::ErasureSpeciesName(Settings.Erasure.GetErasure()));
                        config->SelfManagementConfig->SetPDiskType(NKikimrBlobStorage::EPDiskType::NVME);
                        config->SelfManagementConfig->SetAutomaticBootstrap(true);
                    }
                    if (Settings.AutomaticBootstrap && Settings.LocationGenerator) {
                        auto *hostconf = config->BlobStorageConfig->AddDefineHostConfig();
                        hostconf->SetHostConfigId(1);
                        auto *drive = hostconf->AddDrive();
                        drive->SetPath("SectorMap:X:1000");
                        drive->SetType(NKikimrBlobStorage::EPDiskType::NVME);

                        auto *box = config->BlobStorageConfig->MutableDefineBox();
                        for (ui32 nodeId : Runtime->GetNodes()) {
                            if (!IsNodeConfigured(nodeId)) {
                                continue;
                            }
                            auto *node = config->NameserviceConfig->AddNode();
                            node->SetNodeId(nodeId);
                            node->SetHost(TStringBuilder() << "host_" << nodeId);
                            node->SetInterconnectHost(node->GetHost());
                            node->SetPort(19001);
                            Settings.LocationGenerator(nodeId).Serialize(node->MutableLocation(), false);
                            auto *host = box->AddHost();
                            host->SetEnforcedNodeId(nodeId);
                            host->SetHostConfigId(hostconf->GetHostConfigId());
                        }

                        auto makeHosts = [&] {
                            TStringBuilder res;
                            for (ui32 nodeId : Runtime->GetNodes()) {
                                if (!IsNodeConfigured(nodeId)) {
                                    continue;
                                }
                                NActorsInterconnect::TNodeLocation location;
                                Settings.LocationGenerator(nodeId).Serialize(&location, false);
                                res << "  - {host: host_" << nodeId << ", location: {data_center: " << location.GetDataCenter()
                                    << ", rack: " << location.GetRack() << ", unit: " << location.GetUnit();
                                if (location.HasBridgePileName()) {
                                    res << ", bridge_pile_name: " << location.GetBridgePileName();
                                }
                                res << "}}\n";
                            }
                            return res;
                        };

                        auto makeBridgeConfig = [&] {
                            TStringBuilder res;
                            if (Settings.NumPiles) {
                                // the test may change the set of piles, then nodes started after that get new one
                                res << "  bridge_config:\n";
                                if (Runtime->GetAppDataBridgeConfig().GetEnableNonUniformStorage()) {
                                    res << "    enable_non_uniform_storage: true\n";
                                }
                                if (Runtime->GetAppDataBridgeConfig().GetEnableLocalLeaseConfirmation()) {
                                    res << "    enable_local_lease_confirmation: true\n";
                                }
                                res << "    piles:\n";
                                for (const auto& pile : Runtime->GetAppDataBridgeConfig().GetPiles()) {
                                    res << "    - name: " << pile.GetName() << "\n";
                                }
                            }
                            return res;
                        };

                        config->StartupConfigYaml = TStringBuilder() <<
R"(
metadata:
  kind: MainConfig
  cluster: \"\"
  version: 0
config:
  erasure: )" << TBlobStorageGroupType::ErasureSpeciesName(Settings.Erasure.GetErasure()) << R"(
  default_disk_type: NVME
  self_management_config:
    enabled: true
    automatic_bootstrap: true
)" << makeBridgeConfig() << R"(  host_configs:
  - nvme:
    - SectorMap:X:1000
  hosts:
)" << makeHosts();
                    }
                }
                config->BlobStorageConfig->MutableServiceSet()->AddAvailabilityDomains(DomainId);
                config->VDiskReplPausedAtStart = Settings.VDiskReplPausedAtStart;
                if (Settings.ReplMaxQuantumBytes) {
                    config->ReplMaxQuantumBytes = Settings.ReplMaxQuantumBytes;
                }
                if (Settings.ReplMaxDonorNotReadyCount) {
                    config->ReplMaxDonorNotReadyCount = Settings.ReplMaxDonorNotReadyCount;
                }
                config->UseActorSystemTimeInBSQueue = Settings.UseActorSystemTimeInBSQueue;
                config->TinySyncLog = Settings.TinySyncLog;
                config->VDiskConfigPreprocessor = Settings.VDiskConfigPreprocessor;
                if (Settings.ConfigPreprocessor) {
                    Settings.ConfigPreprocessor(nodeId, *config);
                }
                if (Settings.Cache) {
                    class TAccessor : public ICacheAccessor {
                        TString& Data;

                    public:
                        TAccessor(TString& data) : Data(data) {}
                        TString Read() { return Data; }
                        void Update(std::function<TString(TString)> processor) { Data = processor(Data); }
                    };
                    config->CacheAccessor = std::make_unique<TAccessor>(Cache[nodeId]);
                }
                config->FeatureFlags = std::make_unique<NKikimrConfig::TFeatureFlags>(Settings.FeatureFlags);
                if (Settings.VDiskHeapAllocatorNumLeadingDisks) {
                    config->BlobStorageConfig->SetVDiskHeapAllocatorNumLeadingDisks(
                        *Settings.VDiskHeapAllocatorNumLeadingDisks);
                }
                if (Settings.VDiskFreshLogoBlobBTreeNumLeadingDisks) {
                    config->BlobStorageConfig->SetVDiskFreshLogoBlobBTreeNumLeadingDisks(
                        *Settings.VDiskFreshLogoBlobBTreeNumLeadingDisks);
                }

                // bridge config is taken from the runtime when the node starts, so the test may change it between
                // node restarts (this is what happens when the cluster is being converted into bridged one)
                if (const auto& bridgeConfig = Runtime->GetAppDataBridgeConfig(); bridgeConfig.PilesSize()) {
                    config->BridgeConfig = std::make_unique<NKikimrConfig::TBridgeConfig>(bridgeConfig);
                }

                TAppData* appData = Runtime->GetNode(nodeId)->AppData.get();
                appData->FeatureFlags.MergeFrom(Settings.FeatureFlags);

                auto& icb = *appData->Icb;
#define ADD_ICB_CONTROL(ICB_CONTROL_PATH, defaultVal, minVal, maxVal, currentValue) {       \
                    auto& icbControl = icb.ICB_CONTROL_PATH;                                \
                    TControlWrapper control(defaultVal, minVal, maxVal);                    \
                    TControlBoard::RegisterSharedControl(control, icbControl);              \
                    TIcbControlKey key{nodeId, #ICB_CONTROL_PATH};                          \
                    if (IcbControls.contains(key)) {                                        \
                        control = (i64)IcbControls[key];                                    \
                    } else {                                                                \
                        control = currentValue;                                             \
                    }                                                                       \
                    IcbControls[key] = std::move(control);                                  \
                }

                if (Settings.BurstThresholdNs) {
                    ADD_ICB_CONTROL(VDiskControls.BurstThresholdNsHDD, 200'000'000, 1, 1'000'000'000'000, Settings.BurstThresholdNs);
                    ADD_ICB_CONTROL(VDiskControls.BurstThresholdNsSSD, 50'000'000,  1, 1'000'000'000'000, Settings.BurstThresholdNs);
                    ADD_ICB_CONTROL(VDiskControls.BurstThresholdNsNVME, 32'000'000,  1, 1'000'000'000'000, Settings.BurstThresholdNs);
                }

                ADD_ICB_CONTROL(VDiskControls.DiskTimeAvailableScaleHDD, 1'000, 1, 1'000'000, std::round(Settings.DiskTimeAvailableScale * 1'000));
                ADD_ICB_CONTROL(VDiskControls.DiskTimeAvailableScaleSSD, 1'000, 1, 1'000'000, std::round(Settings.DiskTimeAvailableScale * 1'000));
                ADD_ICB_CONTROL(VDiskControls.DiskTimeAvailableScaleNVME, 1'000, 1, 1'000'000, std::round(Settings.DiskTimeAvailableScale * 1'000));

                ADD_ICB_CONTROL(DSProxyControls.SlowDiskThreshold, 2'000, 1, 1'000'000, std::round(Settings.SlowDiskThreshold * 1'000));
                ADD_ICB_CONTROL(DSProxyControls.SlowDiskThresholdHDD, 2'000, 1, 1'000'000, std::round(Settings.SlowDiskThreshold * 1'000));
                ADD_ICB_CONTROL(DSProxyControls.SlowDiskThresholdSSD, 2'000, 1, 1'000'000, std::round(Settings.SlowDiskThreshold * 1'000));
                ADD_ICB_CONTROL(DSProxyControls.PredictedDelayMultiplier, 1'000, 1, 1'000'000, std::round(Settings.VDiskPredictedDelayMultiplier * 1'000));
                ADD_ICB_CONTROL(DSProxyControls.PredictedDelayMultiplierHDD, 1'000, 1, 1'000'000, std::round(Settings.VDiskPredictedDelayMultiplier * 1'000));
                ADD_ICB_CONTROL(DSProxyControls.PredictedDelayMultiplierSSD, 1'000, 1, 1'000'000, std::round(Settings.VDiskPredictedDelayMultiplier * 1'000));
                ADD_ICB_CONTROL(DSProxyControls.MaxNumOfSlowDisks, 2, 1, 2, Settings.MaxNumOfSlowDisks);
                ADD_ICB_CONTROL(DSProxyControls.MaxNumOfSlowDisksHDD, 2, 1, 2, Settings.MaxNumOfSlowDisks);
                ADD_ICB_CONTROL(DSProxyControls.MaxNumOfSlowDisksSSD, 2, 1, 2, Settings.MaxNumOfSlowDisks);
                ADD_ICB_CONTROL(DSProxyControls.MaxPutTimeoutSeconds, 60, 1, 1'000'000, Settings.MaxPutTimeoutDSProxy.Seconds());
                ADD_ICB_CONTROL(DSProxyControls.DormantTimeoutMinutes, DefaultDormantTimeout.Minutes(), 0,
                    1'000'000, DefaultDormantTimeout.Minutes());
                ADD_ICB_CONTROL(DSProxyControls.EnableChecksumCalcAndValidationOnDsProxy, false, false, true, false);

                ADD_ICB_CONTROL(BlobDepotControls.MaxLoadedTrashRecords, 1'000'000, 1, 100'000'000, 1'000'000);

                ADD_ICB_CONTROL(RetroTracingControls.EnableStorageGeneration, false, false, true, false);
                ADD_ICB_CONTROL(RetroTracingControls.EnableStorageCollectionSlowRequests, false, false, true, false);
                ADD_ICB_CONTROL(DSProxyControls.LongRequestThresholdMs, 50'000, 1, 1'000'000'000, 50'000);

                ADD_ICB_CONTROL(VDiskControls.EnableDeepScrubbing, false, false, true, Settings.EnableDeepScrubbing);
                ADD_ICB_CONTROL(VDiskControls.HullCompThrottlerBytesRate, 0, 0, 10737418240, 0);
                ADD_ICB_CONTROL(VDiskControls.DefragThrottlerBytesRate, 0, 0, 10'000'000'000, 0);
                ADD_ICB_CONTROL(VDiskControls.MaxInProgressStartupDataSyncCount, 0, 0, 10'000, 0);
                ADD_ICB_CONTROL(VDiskControls.MaxInProgressStartupDataSyncPerPDiskCount, 0, 0, 10'000, 0);
                ADD_ICB_CONTROL(VDiskControls.MaxInProgressLocalRecoveryCount, 0, 0, 10'000, 0);
                ADD_ICB_CONTROL(VDiskControls.MaxInProgressLocalRecoveryPerPDiskCount, 0, 0, 10'000, 0);
                ADD_ICB_CONTROL(VDiskControls.MaxInProgressSyncCount, 0, 0, 1'000, 0);
                ADD_ICB_CONTROL(VDiskControls.MaxChunksToDefragInflight, 10, 1, 50, 10);
                ADD_ICB_CONTROL(VDiskControls.DefaultHugeGarbagePerMille, 300, 0, 1000, 300);
                ADD_ICB_CONTROL(PDiskControls.MaxActiveCompactionsPerPDisk, 0, 0, 1'000'000, 0);
                ADD_ICB_CONTROL(VDiskControls.GarbageThresholdToRunFullCompactionPerMille, 0, 0, 300, 0);
                ADD_ICB_CONTROL(VDiskControls.EnablePhantomFlagStorage, true, false, true, Settings.EnablePhantomFlagStorage);
                ADD_ICB_CONTROL(VDiskControls.EnablePersistentPhantomFlagStorage, false, false, true, Settings.EnablePersistentPhantomFlagStorage);
                ADD_ICB_CONTROL(VDiskControls.PhantomFlagStorageLimitPerVDiskBytes, 10'000'000, 0, 100'000'000'000, Settings.PhantomFlagStorageLimitPerVDiskBytes);
                ADD_ICB_CONTROL(VDiskControls.VolatilePhantomFlagStorageBlobSizeLimitBytes, 1'000'000, 1, 10'000'000, Settings.VolatilePhantomFlagStorageBlobSizeLimitBytes);
                ADD_ICB_CONTROL(VDiskControls.EnableChecksumReadValidationOnVDisk, false, false, true, false);
                ADD_ICB_CONTROL(VDiskControls.EnableChecksumWriteValidationOnVDisk, false, false, true, false);
                ADD_ICB_CONTROL(VDiskControls.EnableVDiskSectorPreparation, false, false, true,
                    Settings.EnableVDiskSectorPreparation);
                ADD_ICB_CONTROL(VDiskControls.EnableChunkKeeper, true, false, true, Settings.EnableChunkKeeper);
                ADD_ICB_CONTROL(VDiskControls.HullCompFreeSpaceThresholdPerMille, 2000, 0, 100'000, 2000);
                ADD_ICB_CONTROL(VDiskControls.HullCompEmergencyMaxSsts, 8, 0, 64, 8);
                ADD_ICB_CONTROL(VDiskControls.HullCompEmergencyChunkReserve, 1, 0, 64, 1);
                ADD_ICB_CONTROL(VDiskControls.HullCompEmergencyEnableAtColor, 15, 0, 60, 15);
                ADD_ICB_CONTROL(VDiskControls.EnableFreshSyncDataAppendix, 0, 0, 1, 0);
#undef ADD_ICB_CONTROL

                {
                    auto* type = config->BlobStorageConfig->MutableVDiskPerformanceSettings()->AddVDiskTypes();
                    type->SetPDiskType(PDiskTypeToPDiskType(Settings.DiskType));
                    if (Settings.MinHugeBlobInBytes) {
                        type->SetMinHugeBlobSizeInBytes(Settings.MinHugeBlobInBytes);
                    }
                }

                warden.reset(CreateBSNodeWarden(config));
            }

            const TActorId wardenId = Runtime->Register(warden.release(), nodeId);
            Runtime->RegisterService(MakeBlobStorageNodeWardenID(nodeId), wardenId);
            if (Settings.UseFakeConfigDispatcher) {
                Runtime->RegisterService(NConsole::MakeConfigsDispatcherID(nodeId), Runtime->Register(new TFakeConfigDispatcher(), nodeId));
            }
            if (Settings.StartFakeWilsonCollectors) {
                NWilson::TFakeWilsonUploader* fakeUploader = new NWilson::TFakeWilsonUploader;
                FakeWilsonUploaders[nodeId] = fakeUploader;
                Runtime->RegisterService(NWilson::MakeWilsonUploaderId(), Runtime->Register(fakeUploader, nodeId));
            }
            Runtime->RegisterService(NRetroTracing::MakeRetroCollectorId(),
                    Runtime->Register(CreateDistributedRetroCollector(), nodeId));
            if (Settings.SetupResourceBroker) {
                NKikimrResourceBroker::TResourceBrokerConfig brokerConfig = NResourceBroker::MakeDefaultConfig();
                Runtime->RegisterService(NResourceBroker::MakeResourceBrokerID(),
                    Runtime->Register(NResourceBroker::CreateResourceBrokerActor(
                        brokerConfig, MakeIntrusive<::NMonitoring::TDynamicCounters>()), nodeId));
            }
        }
    }

    void SetupTablet() {
        struct TTabletInfo {
            ui64 TabletId;
            TTabletTypes::EType Type;
            IActor* (*Create)(const TActorId&, TTabletStorageInfo*);
            ui32 NumChannels = 3;
        };
        std::vector<TTabletInfo> tablets{
            {MakeBSControllerID(), TTabletTypes::BSController, &CreateFlatBsController},
        };

        if (const ui64 tabletId = Runtime->GetDomainsInfo()->GetHive(); tabletId != TDomainsInfo::BadTabletId) {
            tablets.push_back(TTabletInfo{tabletId, TTabletTypes::Hive, &CreateDefaultHive});
        }

        for (const TTabletInfo& tablet : tablets) {
            Runtime->CreateTestBootstrapper(
                TTestActorSystem::CreateTestTabletInfo(tablet.TabletId, tablet.Type, Settings.Erasure.GetErasure(), GroupId, tablet.NumChannels),
                tablet.Create, Settings.ControllerNodeId);

            bool working = true;
            Runtime->Sim([&] { return working; }, [&](IEventHandle& event) { working = event.GetTypeRewrite() != TEvTablet::EvBoot; });
        }
    }

    // start services making node able to run tablets launched by Hive
    void SetupTenantPool(ui32 nodeId) {
        if (!Settings.SetupHive) {
            return;
        }

        auto localConfig = MakeIntrusive<TLocalConfig>();

        localConfig->TabletClassInfo[TTabletTypes::BlobDepot] = TLocalConfig::TTabletClassInfo(new TTabletSetupInfo(
            &NBlobDepot::CreateBlobDepot, TMailboxType::ReadAsFilled, Runtime->SYSTEM_POOL_ID, TMailboxType::ReadAsFilled,
            Runtime->SYSTEM_POOL_ID));

        localConfig->TabletClassInfo[TTabletTypes::NbsLoadTablet] = TLocalConfig::TTabletClassInfo(new TTabletSetupInfo(
            &NKikimr::NNbsDbgLike::CreateNbsDbgLikeLoadTablet, TMailboxType::ReadAsFilled, Runtime->SYSTEM_POOL_ID,
            TMailboxType::ReadAsFilled, Runtime->SYSTEM_POOL_ID));

        auto tenantPoolConfig = MakeIntrusive<TTenantPoolConfig>(localConfig);
        tenantPoolConfig->AddStaticSlot(DomainName);

        Runtime->RegisterService(MakeTenantPoolRootID(), Runtime->Register(CreateTenantPool(tenantPoolConfig), nodeId));
        Runtime->RegisterService(NSysView::MakeSysViewServiceID(nodeId),
            Runtime->Register(NSysView::CreateSysViewServiceForTests().Release(), nodeId));
        Runtime->Register(CreateTenantNodeEnumerationPublisher(), nodeId);
        Runtime->Register(CreateLabelsMaintainer({}), nodeId);
    }

    void CreateBoxAndPool(ui32 numDrivesPerNode = 0, ui32 numGroups = 0, ui32 numStorageNodes = 0,
            NKikimrBlobStorage::EPDiskType pdiskType = NKikimrBlobStorage::EPDiskType::ROT, const std::optional<NKikimrBlobStorage::TGroupGeometry>& geometry = std::nullopt) {
        NKikimrBlobStorage::TConfigRequest request;

        auto *cmd = request.AddCommand()->MutableDefineHostConfig();
        cmd->SetHostConfigId(1);
        for (ui32 j = 0; j < (numDrivesPerNode ? numDrivesPerNode : DrivesPerNode); ++j) {
            auto *drive = cmd->AddDrive();
            drive->SetPath(Sprintf("SectorMap:%" PRIu32 ":1000", j));
            drive->SetType(pdiskType);
        }

        cmd = request.AddCommand()->MutableDefineHostConfig();
        cmd->SetHostConfigId(2);

        auto *cmd1 = request.AddCommand()->MutableDefineBox();
        cmd1->SetBoxId(1);
        ui32 index = 0;
        for (ui32 nodeId : Runtime->GetNodes()) {
            auto *host = cmd1->AddHost();
            host->MutableKey()->SetNodeId(nodeId);
            host->SetHostConfigId(numStorageNodes == 0 || index < numStorageNodes ? 1 : 2);
            ++index;
        }

        auto *cmd2 = request.AddCommand()->MutableDefineStoragePool();
        cmd2->SetBoxId(1);
        cmd2->SetStoragePoolId(1);
        cmd2->SetName(StoragePoolName);
        cmd2->SetKind(StoragePoolName);
        cmd2->SetErasureSpecies(TBlobStorageGroupType::ErasureSpeciesName(Settings.Erasure.GetErasure()));
        cmd2->SetVDiskKind("Default");
        cmd2->SetNumGroups(numGroups ? numGroups : NumGroups);
        cmd2->AddPDiskFilter()->AddProperty()->SetType(pdiskType);
        if (Settings.Encryption) {
            cmd2->SetEncryptionMode(TBlobStorageGroupInfo::EEncryptionMode::EEM_ENC_V1);
        }

        if (geometry) {
            cmd2->MutableGeometry()->CopyFrom(*geometry);
        }

        auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    void CreatePool(ui32 numGroups = 0, NKikimrBlobStorage::EPDiskType pdiskType = NKikimrBlobStorage::EPDiskType::NVME) {
        NKikimrBlobStorage::TConfigRequest request;

        auto *cmd2 = request.AddCommand()->MutableDefineStoragePool();
        cmd2->SetBoxId(1);
        cmd2->SetStoragePoolId(1);
        cmd2->SetName(StoragePoolName);
        cmd2->SetKind(StoragePoolName);
        cmd2->SetErasureSpecies(TBlobStorageGroupType::ErasureSpeciesName(Settings.Erasure.GetErasure()));
        cmd2->SetVDiskKind("Default");
        cmd2->SetNumGroups(numGroups ? numGroups : NumGroups);
        cmd2->AddPDiskFilter()->AddProperty()->SetType(pdiskType);
        if (Settings.Encryption) {
            cmd2->SetEncryptionMode(TBlobStorageGroupInfo::EEncryptionMode::EEM_ENC_V1);
        }

        auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    void AlterBox(ui32 itemConfigGeneration, ui32 numDrivesPerNode = 0, ui32 numStorageNodes = 0,
        NKikimrBlobStorage::EPDiskType pdiskType = NKikimrBlobStorage::EPDiskType::ROT) {
        NKikimrBlobStorage::TConfigRequest request;

        auto *cmd = request.AddCommand()->MutableDefineHostConfig();
        cmd->SetHostConfigId(1);
        for (ui32 j = 0; j < (numDrivesPerNode ? numDrivesPerNode : DrivesPerNode); ++j) {
            auto *drive = cmd->AddDrive();
            drive->SetPath(Sprintf("SectorMap:%" PRIu32 ":1000", j));
            drive->SetType(pdiskType);
        }

        cmd->SetItemConfigGeneration(itemConfigGeneration);

        cmd = request.AddCommand()->MutableDefineHostConfig();
        cmd->SetHostConfigId(2);

        cmd->SetItemConfigGeneration(itemConfigGeneration);

        auto *cmd1 = request.AddCommand()->MutableDefineBox();
        cmd1->SetBoxId(1);
        ui32 index = 0;
        for (ui32 nodeId : Runtime->GetNodes()) {
            auto *host = cmd1->AddHost();
            host->MutableKey()->SetNodeId(nodeId);
            host->SetHostConfigId(numStorageNodes == 0 || index < numStorageNodes ? 1 : 2);
            ++index;
        }

        cmd1->SetItemConfigGeneration(itemConfigGeneration);

        auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    void CreatePoolInBox(ui32 boxId, ui32 poolId, TString poolName, ui32 defaultGroupSizeInUnits = 0) {
        NKikimrBlobStorage::TConfigRequest request;

        auto *cmd = request.AddCommand()->MutableDefineStoragePool();
        cmd->SetBoxId(boxId);
        cmd->SetStoragePoolId(poolId);
        cmd->SetName(poolName);
        cmd->SetKind(poolName);
        cmd->SetErasureSpecies(TBlobStorageGroupType::ErasureSpeciesName(Settings.Erasure.GetErasure()));
        cmd->SetVDiskKind("Default");
        cmd->SetNumGroups(1);
        cmd->SetDefaultGroupSizeInUnits(defaultGroupSizeInUnits);
        cmd->AddPDiskFilter()->AddProperty()->SetType(NKikimrBlobStorage::EPDiskType::ROT);
        if (Settings.Encryption) {
            cmd->SetEncryptionMode(TBlobStorageGroupInfo::EEncryptionMode::EEM_ENC_V1);
        }

        auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    std::vector<ui32> GetGroups() {
        const TActorId& edge = Runtime->AllocateEdgeActor(Settings.ControllerNodeId, __FILE__, __LINE__);
        auto ev = std::make_unique<TEvBlobStorage::TEvControllerSelectGroups>();
        auto& r = ev->Record;
        auto *params = r.AddGroupParameters();
        params->MutableStoragePoolSpecifier()->SetName(StoragePoolName);
        r.SetReturnAllMatchingGroups(true);
        Runtime->SendToPipe(TabletId, edge, ev.release(), 0, TTestActorSystem::GetPipeConfigWithRetries());
        auto response = WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerSelectGroupsResult>(edge);
        auto& rr = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(rr.MatchingGroupsSize(), 1);
        const auto& mg = rr.GetMatchingGroups(0);
        std::vector<ui32> res;
        for (const auto& group : mg.GetGroups()) {
            res.push_back(group.GetGroupID());
        }
        return res;
    }

    NKikimrBlobStorage::TBaseConfig FetchBaseConfig() {
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableQueryBaseConfig();
        auto response = Invoke(request);
        UNIT_ASSERT(response.GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
        return response.GetStatus(0).GetBaseConfig();
    }

    TIntrusivePtr<TBlobStorageGroupInfo> GetGroupInfo(ui32 groupId) {
        const auto& baseConfig = FetchBaseConfig();
        std::map<TActorId, TVDiskID> vslotToDiskMap;
        for (const auto& vslot : baseConfig.GetVSlot()) {
            const auto& l = vslot.GetVSlotId();
            vslotToDiskMap.emplace(MakeBlobStorageVDiskID(l.GetNodeId(), l.GetPDiskId(), l.GetVSlotId()),
                TVDiskID(TGroupId::FromProto(&vslot, &NKikimrBlobStorage::TBaseConfig_TVSlot::GetGroupId), vslot.GetGroupGeneration(), vslot.GetFailRealmIdx(),
                vslot.GetFailDomainIdx(), vslot.GetVDiskIdx()));
        }
        for (const auto& group : baseConfig.GetGroup()) {
            if (group.GetGroupId() == groupId) {
                std::map<TVDiskID, TActorId> vdisks;
                ui32 numFailRealms = 0;
                ui32 numFailDomainsPerFailRealm = 0;
                ui32 numVDisksPerFailDomain = 0;
                for (const auto& l : group.GetVSlotId()) {
                    const auto it = vslotToDiskMap.find(MakeBlobStorageVDiskID(l.GetNodeId(), l.GetPDiskId(), l.GetVSlotId()));
                    Y_ABORT_UNLESS(it != vslotToDiskMap.end());
                    const TVDiskID& vdiskId = it->second;
                    Y_ABORT_UNLESS(vdiskId.GroupID.GetRawId() == groupId);
                    Y_ABORT_UNLESS(vdiskId.GroupGeneration == group.GetGroupGeneration());
                    const bool inserted = vdisks.emplace(it->second, it->first).second;
                    Y_ABORT_UNLESS(inserted);
                    numFailRealms = Max<ui32>(numFailRealms, vdiskId.FailRealm + 1);
                    numFailDomainsPerFailRealm = Max<ui32>(numFailDomainsPerFailRealm, vdiskId.FailDomain + 1);
                    numVDisksPerFailDomain = Max<ui32>(numVDisksPerFailDomain, vdiskId.VDisk + 1);
                }
                Y_ABORT_UNLESS(numFailRealms * numFailDomainsPerFailRealm * numVDisksPerFailDomain == vdisks.size());
                TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType(
                    TBlobStorageGroupType::ErasureSpeciesByName(group.GetErasureSpecies())),
                    numFailRealms, numFailDomainsPerFailRealm, numVDisksPerFailDomain);
                TBlobStorageGroupInfo::TDynamicInfo dyn(TGroupId::FromProto(&group, &NKikimrBlobStorage::TBaseConfig::TGroup::GetGroupId), group.GetGroupGeneration());
                if (group.HasMirror3dcState()) {
                    dyn.Mirror3dcState.State = group.GetMirror3dcState();
                }
                auto& realmStates = dyn.Mirror3dcState.FailRealmStates;
                const auto numRealmStates = std::min<size_t>(group.FailRealmsSize(), realmStates.size());
                for (ui32 realm = 0; realm < numRealmStates; ++realm) {
                    realmStates[realm] = group.GetFailRealms(realm).GetState();
                }
                for (const auto& [vdiskId, vdiskActorId] : vdisks) {
                    dyn.PushBackActorId(vdiskActorId);
                }
                return new TBlobStorageGroupInfo(std::move(topology), std::move(dyn), "storage_pool", {}, NPDisk::DEVICE_TYPE_UNKNOWN, group.GetGroupSizeInUnits());
            }
        }
        return nullptr;
    }

    TActorId CreateQueueActor(const TVDiskID& vdiskId, NKikimrBlobStorage::EVDiskQueueId queueId, ui32 index, ui32 nodeId = 0) {
        TBSProxyContextPtr bspctx = MakeIntrusive<TBSProxyContext>(MakeIntrusive<::NMonitoring::TDynamicCounters>());
        auto flowRecord = MakeIntrusive<NBackpressure::TFlowRecord>();
        auto groupInfo = GetGroupInfo(vdiskId.GroupID.GetRawId());
        std::unique_ptr<IActor> actor(CreateVDiskBackpressureClient(groupInfo, vdiskId, queueId,
            MakeIntrusive<::NMonitoring::TDynamicCounters>(), bspctx,
            NBackpressure::TQueueClientId(NBackpressure::EQueueClientType::DSProxy, index), TStringBuilder()
            << "test# " << index, 0, false, TDuration::Seconds(60), flowRecord, NMonitoring::TCountableBase::EVisibility::Private));
        const ui32 chosenNodeId = nodeId ? nodeId : Settings.ControllerNodeId;
        const TActorId edge = Runtime->AllocateEdgeActor(chosenNodeId, __FILE__, __LINE__);
        const TActorId actorId = Runtime->Register(actor.release(), edge, {}, {}, chosenNodeId);
        const TInstant deadline = Runtime->GetClock() + TDuration::Minutes(1);
        for (;;) {
            auto ev = WaitForEdgeActorEvent<TEvProxyQueueState>(edge, false, deadline);
            if (!ev || ev->Get()->IsConnected) {
                Runtime->DestroyActor(edge);
                break;
            }
        }
        return actorId;
    }

    void WaitForVDiskRepl(const TActorId& actorId, const TVDiskID& vdiskId) {
        const ui32 nodeId = actorId.NodeId();
        const TActorId& edge = Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
        for (;;) {
            Runtime->Send(IEventHandle::Create(actorId, edge, new TEvBlobStorage::TEvVStatus(vdiskId),
                IEventHandle::FlagTrackDelivery), nodeId);
            auto r = Runtime->WaitForEdgeActorEvent({edge});
            if (auto *msg = r->CastAsLocal<TEvBlobStorage::TEvVStatusResult>(); msg && msg->Record.GetReplicated()) {
                Runtime->DestroyActor(edge);
                break;
            }
            Sim(TDuration::Seconds(5));
        }
    }

    void CompactVDisk(const TActorId& actorId, bool freshOnly = false) {
        const TActorId& edge = Runtime->AllocateEdgeActor(actorId.NodeId());
        for (;;) {
            // track delivery, so that a VDisk that is not running yet (e.g. right after a wipe) gets the request again
            Runtime->Send(IEventHandle::Create(actorId, edge, TEvCompactVDisk::Create(EHullDbType::LogoBlobs, freshOnly ?
                TEvCompactVDisk::EMode::FRESH_ONLY : TEvCompactVDisk::EMode::FULL), IEventHandle::FlagTrackDelivery),
                actorId.NodeId());
            auto res = Runtime->WaitForEdgeActorEvent({edge});
            if (res->GetTypeRewrite() == TEvents::TSystem::Undelivered) {
                Sim(TDuration::Seconds(5));
            } else {
                Y_ABORT_UNLESS(res->GetTypeRewrite() == TEvBlobStorage::EvCompactVDiskResult);
                Runtime->DestroyActor(edge);
                return;
            }
        }
    }

    void Sim(TDuration delta = TDuration::Zero()) {
        TInstant barrier = Runtime->GetClock() + delta;
        Runtime->Sim([&] { return Runtime->GetClock() <= barrier; });
    }

    // Stops the tablet and makes the resolver forget it, so that it starts anew. The time runs on for settlingTime then.
    void RebootTablet(ui64 tabletId, TDuration settlingTime = TDuration::Zero()) {
        const TActorId sender = Runtime->AllocateEdgeActor(Settings.ControllerNodeId, __FILE__, __LINE__);
        Runtime->Send(IEventHandle::Create(MakeTabletResolverID(), sender, NActors::NewEvent<TEvTabletResolver::TEvForward>(tabletId,
            IEventHandle::Create(TActorId(), sender, new TEvents::TEvPoison))),
            sender.NodeId());
        const auto res = WaitForEdgeActorEvent<TEvTabletResolver::TEvForwardResult>(sender, false);
        UNIT_ASSERT_VALUES_EQUAL_C(res->Get()->Status, NKikimrProto::OK, res->Get()->ToString());
        Sim(TDuration::Seconds(5));
        Runtime->Send(IEventHandle::Create(MakeTabletResolverID(), sender, NActors::NewEvent<TEvTabletResolver::TEvTabletProblem>(tabletId,
            TActorId())), sender.NodeId());
        if (settlingTime) {
            Sim(settlingTime);
        }
        Runtime->DestroyActor(sender);
    }

    TString Dump(const TActorId& vdiskActorId, const TVDiskID& vdiskId) {
        const TActorId& edge = Runtime->AllocateEdgeActor(vdiskActorId.NodeId(), __FILE__, __LINE__);
        Runtime->Send(IEventHandle::Create(vdiskActorId, edge, new TEvBlobStorage::TEvVDbStat(vdiskId,
            NKikimrBlobStorage::EDbStatAction::DumpDb, NKikimrBlobStorage::EDbStatType::StatLogoBlobs,
            true)), edge.NodeId());
        return WaitForEdgeActorEvent<TEvBlobStorage::TEvVDbStatResult>(edge)->Get()->Record.GetData();
    }

    void WithQueueId(const TVDiskID& vdiskId, NKikimrBlobStorage::EVDiskQueueId queue, std::function<void(TActorId)> action) {
        const TActorId& queueId = CreateQueueActor(vdiskId, queue, 1000);
        action(queueId);
        Runtime->Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, queueId, {}, nullptr, 0), queueId.NodeId());
    }

    void CheckBlob(const TActorId& vdiskActorId, const TVDiskID& vdiskId, const TLogoBlobID& blobId, const TString& part,
            NKikimrProto::EReplyStatus status = NKikimrProto::OK) {
        WithQueueId(vdiskId, NKikimrBlobStorage::EVDiskQueueId::GetFastRead, [&](TActorId queueId) {
            const TActorId& edge = Runtime->AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
            Runtime->Send(IEventHandle::Create(queueId, edge, TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(vdiskId,
                TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead, TEvBlobStorage::TEvVGet::EFlags::None,
                Nothing(), {{blobId, 1u, ui32(part.size() - 2)}}).release()), queueId.NodeId());
            auto r = WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge, false);
            {
                auto& record = r->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 1);
                const auto& res = record.GetResult(0);
                UNIT_ASSERT_VALUES_EQUAL_C(res.GetStatus(), status, Dump(vdiskActorId, vdiskId));
                if (status == NKikimrProto::OK) {
                    UNIT_ASSERT_VALUES_EQUAL(r->Get()->GetBlobData(res).ConvertToString(), part.substr(1, part.size() - 2));
                }
            }

            Runtime->Send(IEventHandle::Create(queueId, edge, TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery(vdiskId,
                TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead, TEvBlobStorage::TEvVGet::EFlags::None,
                Nothing(), {{blobId.FullID(), 0, 0}}).release()), queueId.NodeId());
            r = WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge);
            {
                auto& record = r->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 1);
                const auto& res = record.GetResult(0);
                UNIT_ASSERT(!r->Get()->HasBlob(res));
                UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(res.GetBlobID()), blobId.FullID());
                UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), status);
            }
        });
    }

    void PutBlob(const TVDiskID& vdiskId, const TLogoBlobID& blobId, const TString& part) {
        WithQueueId(vdiskId, NKikimrBlobStorage::EVDiskQueueId::PutTabletLog, [&](TActorId queueId) {
            const TActorId& edge = Runtime->AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
            Runtime->Send(IEventHandle::Create(queueId, edge, new TEvBlobStorage::TEvVPut(blobId, TRope(part), vdiskId, false, nullptr,
                TInstant::Max(), NKikimrBlobStorage::EPutHandleClass::TabletLog, false)), queueId.NodeId());
            auto r = WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge);

            auto& record = r->Get()->Record;
            Cerr << "*** PUT BLOB " << blobId << " TO " << vdiskId << " FINISHED WITH "
                << NKikimrProto::EReplyStatus_Name(record.GetStatus()) << " ***" << Endl;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
        });
    }

    void PutBlob(const ui32 groupId, const TLogoBlobID& blobId, const TString& part) {
        TActorId edge = Runtime->AllocateEdgeActor(Settings.ControllerNodeId);
        Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(blobId, part, TInstant::Max(),
                NKikimrBlobStorage::TabletLog, TEvBlobStorage::TEvPut::TacticMaxThroughput));
        });
        auto res = WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge);
        Y_ABORT_UNLESS(res->Get()->Status == NKikimrProto::OK);
    }

    void CommenceReplication() {
        for (ui32 groupId : GetGroups()) {
            auto info = GetGroupInfo(groupId);
            for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
                const TActorId& serviceId = info->GetActorId(i);
                if (!CommencedReplication.insert(serviceId).second) {
                    continue;
                }
                while (!Runtime->Send(IEventHandle::Create(TEvBlobStorage::EvCommenceRepl, 0, serviceId, {}, nullptr, 0), serviceId.NodeId())) {
                    Sim(TDuration::Seconds(1)); // VDisk may be not created yet
                }
                WaitForVDiskRepl(serviceId, info->GetVDiskId(i));
            }
        }
    }

    void WaitForSync(const TIntrusivePtr<TBlobStorageGroupInfo>& info, const TLogoBlobID& blobId) {
        std::map<TVDiskID, TActorId> queues;
        for (ui32 i = 0; i < info->GetTotalVDisksNum(); ++i) {
            const TVDiskID& vdiskId = info->GetVDiskId(i);
            queues.emplace(vdiskId, CreateQueueActor(vdiskId, NKikimrBlobStorage::EVDiskQueueId::GetFastRead, 1000));
        }
        for (;;) {
            ui32 numDone = 0;
            for (const auto& [vdiskId, queueId] : queues) {
                const ui32 nodeId = queueId.NodeId();
                const TActorId& edge = Runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
                Runtime->Send(IEventHandle::Create(queueId, edge, TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery(
                    vdiskId, TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead,
                    TEvBlobStorage::TEvVGet::EFlags::ShowInternals, {}, {blobId.FullID()}).release()), nodeId);
                auto ev = WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge);
                const auto& record = ev->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 1);
                const auto& result = record.GetResult(0);
                numDone += result.HasIngress();
            }
            Cerr << "numDone# " << numDone << Endl;
            if (numDone >= info->Type.BlobSubgroupSize()) {
                break;
            }
            Sim(TDuration::Seconds(10));
        }
        for (const auto& [vdiskId, queueId] : queues) {
            Runtime->Send(IEventHandle::Create(TEvents::TSystem::Poison, 0, queueId, {}, nullptr, 0), queueId.NodeId());
        }
    }

    void UpdateSettings(bool selfHeal, bool donorMode, bool groupLayoutSanitizer = false) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *cmd = request.AddCommand();
        auto *us = cmd->MutableUpdateSettings();
        us->AddEnableSelfHeal(selfHeal);
        us->AddEnableDonorMode(donorMode);
        us->AddEnableGroupLayoutSanitizer(groupLayoutSanitizer);
        auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    void EnableDonorMode() {
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableEnableDonorMode()->SetEnable(true);
        auto response = Invoke(request);
        UNIT_ASSERT(response.GetSuccess());
    }

    void FillVSlotId(ui32 nodeId, ui32 pdiskId, ui32 vslotId, NKikimrBlobStorage::TVSlotId* vslot) {
        vslot->SetNodeId(nodeId);
        vslot->SetPDiskId(pdiskId);
        vslot->SetVSlotId(vslotId);
    }

    void SetVDiskReadOnly(ui32 nodeId, ui32 pdiskId, ui32 vslotId, const TVDiskID& vdiskId, bool value) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *roCmd = request.AddCommand()->MutableSetVDiskReadOnly();
        FillVSlotId(nodeId, pdiskId, vslotId, roCmd->MutableVSlotId());
        VDiskIDFromVDiskID(vdiskId, roCmd->MutableVDiskId());
        roCmd->SetValue(value);
        Cerr << "Invoking SetVDiskReadOnly for vdisk " << vdiskId.ToString() << Endl;
        auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    void UpdateDriveStatus(ui32 nodeId, ui32 pdiskId, NKikimrBlobStorage::EDriveStatus status,
            NKikimrBlobStorage::EDecommitStatus decommitStatus, bool force = false) {
        NKikimrBlobStorage::TConfigRequest request;
        if (force) {
            request.SetIgnoreGroupFailModelChecks(true);
            request.SetIgnoreDegradedGroupsChecks(true);
            request.SetIgnoreDisintegratedGroupsChecks(true);
            request.SetIgnoreGroupSanityChecks(true);
            request.SetIgnoreGroupLayoutChecks(true);
        }
        auto *cmd = request.AddCommand();
        auto *ds = cmd->MutableUpdateDriveStatus();
        ds->MutableHostKey()->SetNodeId(nodeId);
        ds->SetPDiskId(pdiskId);
        ds->SetStatus(status);
        ds->SetDecommitStatus(decommitStatus);
        auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    void SetScrubPeriodicity(TDuration periodicity) {
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableSetScrubPeriodicity()->SetScrubPeriodicity(periodicity.Seconds());
        auto response = Invoke(request);
        UNIT_ASSERT(response.GetSuccess());
    }

    TActorId CreateRealDSProxy(ui32 groupId, ui32 nodeId) {
        auto realProxyActorId = MakeBlobStorageProxyID(groupId);
        auto& appData = *(Runtime->GetNode(nodeId)->AppData.get());
        TIntrusivePtr<NKikimr::TDsProxyNodeMon> nodeMon = new NKikimr::TDsProxyNodeMon(appData.Counters, true);
        TString name = Sprintf("%09" PRIu64, groupId);

        TDsProxyPerPoolCounters perPoolCounters(appData.Counters);
        TIntrusivePtr<TStoragePoolCounters> storagePoolCounters = perPoolCounters.GetPoolCounters("pool_name");
        TControlWrapper enablePutBatching(true, false, true);
        TControlWrapper enableVPatch(false, false, true);
        TControlWrapper enableChecksumCalcAndValidationOnDsProxy(false, false, true);
        TControlWrapper dormantTimeoutMinutes(DefaultDormantTimeout.Minutes(), 0, 1'000'000);
        if (auto it = IcbControls.find({nodeId, "DSProxyControls.EnableChecksumCalcAndValidationOnDsProxy"}); it != IcbControls.end()) {
            enableChecksumCalcAndValidationOnDsProxy = it->second;
        }
        if (auto it = IcbControls.find({nodeId, "DSProxyControls.DormantTimeoutMinutes"}); it != IcbControls.end()) {
            dormantTimeoutMinutes = it->second;
        }
        auto info = GetGroupInfo(groupId);
        IActor *dsproxy = CreateBlobStorageGroupProxyConfigured(TIntrusivePtr(info), nullptr, true, nodeMon,
            std::move(storagePoolCounters), TBlobStorageProxyParameters{
                    .Controls = TBlobStorageProxyControlWrappers{
                        .EnablePutBatching = enablePutBatching,
                        .EnableVPatch = enableVPatch,
                        .DormantTimeoutMinutes = dormantTimeoutMinutes,
                        .EnableChecksumCalcAndValidationOnDsProxy = enableChecksumCalcAndValidationOnDsProxy,
                    }
                }
            );
        TActorId actorId = Runtime->Register(dsproxy, nodeId);
        Runtime->RegisterService(realProxyActorId, actorId);
        return actorId;
    }

    void SettlePDisk(const TActorId& vdiskActorId) {
        ui32 nodeId, pdiskId;
        std::tie(nodeId, pdiskId, std::ignore) = DecomposeVDiskServiceId(vdiskActorId);
        for (const auto& status : {NKikimrBlobStorage::EDriveStatus::BROKEN, NKikimrBlobStorage::EDriveStatus::ACTIVE}) {
            for (;;) {
                NKikimrBlobStorage::TConfigRequest request;
                auto *cmd = request.AddCommand()->MutableUpdateDriveStatus();
                cmd->MutableHostKey()->SetNodeId(nodeId);
                cmd->SetPDiskId(pdiskId);
                cmd->SetStatus(status);
                auto response = Invoke(request);
                if (response.GetSuccess()) {
                    break;
                }
                UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
                Sim(TDuration::Seconds(5));
            }
        }
        Sim(TDuration::Seconds(15));
    }

    void Wipe(ui32 nodeId, ui32 pdiskId, ui32 vslotId, const TVDiskID& vdiskId) {
        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupFailModelChecks(true);
        request.SetIgnoreDegradedGroupsChecks(true);
        request.SetIgnoreDisintegratedGroupsChecks(true);
        auto *cmd = request.AddCommand();
        auto *wipe = cmd->MutableWipeVDisk();
        auto *vslot = wipe->MutableVSlotId();
        vslot->SetNodeId(nodeId);
        vslot->SetPDiskId(pdiskId);
        vslot->SetVSlotId(vslotId);
        VDiskIDFromVDiskID(vdiskId, wipe->MutableVDiskId());
        auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
    }

    void WaitForVDiskToGetRunning(const TVDiskID& vdiskId, TActorId actorId) {
        for (;;) {
            const TActorId& edge = Runtime->AllocateEdgeActor(actorId.NodeId(), __FILE__, __LINE__);
            auto ev = std::make_unique<TEvBlobStorage::TEvVStatus>(vdiskId);
            TString request = ev->ToString();
            Runtime->Send(IEventHandle::Create(actorId, edge, ev.release(), IEventHandle::FlagTrackDelivery), edge.NodeId());
            auto res = Runtime->WaitForEdgeActorEvent({edge});
            if (auto *msg = res->CastAsLocal<TEvBlobStorage::TEvVStatusResult>()) {
                const auto& record = msg->Record;
                if (record.GetStatus() == NKikimrProto::OK && record.GetJoinedGroup() && record.GetReplicated()) {
                    break;
                }
            } else if (auto *msg = res->CastAsLocal<TEvents::TEvUndelivered>()) {
                Y_ABORT_UNLESS(msg->SourceType == TEvBlobStorage::EvVStatus);
            } else {
                Y_ABORT();
            }

            // sleep for a while
            {
                const TActorId& edge = Runtime->AllocateEdgeActor(actorId.NodeId(), __FILE__, __LINE__);
                Runtime->Schedule(TDuration::Minutes(1), IEventHandle::Create(TEvents::TSystem::Wakeup, 0, edge, {}, nullptr, 0), nullptr, edge.NodeId());
                WaitForEdgeActorEvent<TEvents::TEvWakeup>(edge);
            }
        }
    }

    template<typename TResult, typename TFactory>
    std::unique_ptr<TResult> SyncQueryFactory(const TActorId& actorId, TFactory&& factory, bool checkUndelivered = true) {
        const TActorId& edge = Runtime->AllocateEdgeActor(actorId.NodeId(), __FILE__, __LINE__);
        for (;;) {
            std::unique_ptr<typename std::invoke_result_t<TFactory>::element_type> ev(factory());
            Runtime->Send(IEventHandle::Create(actorId, edge, ev.release(), IEventHandle::FlagTrackDelivery), edge.NodeId());
            auto res = Runtime->WaitForEdgeActorEvent({edge});
            if (res->CastAsLocal<TEvents::TEvUndelivered>()) {
                UNIT_ASSERT(checkUndelivered);
                Sim(TDuration::Seconds(5));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(res->Type, TResult::EventType);
                Runtime->DestroyActor(edge);
                return std::unique_ptr<TResult>(static_cast<TResult*>(res->ReleaseBase().Release()));
            }
        }
    }

    template<typename TResult, typename TQuery, typename... TArgs>
    std::unique_ptr<TResult> SyncQuery(const TActorId& actorId, TArgs&&... args) {
        return SyncQueryFactory<TResult>(actorId, [&] { return std::make_unique<TQuery>(args...); });
    }

    ui64 AggregateVDiskCountersBase(TString storagePool, ui32 nodesCount, ui32 groupSize, ui32 groupId,
            const std::vector<ui32>& pdiskLayout, const TString& subgroupName, const TString& subgroupValue,
            const TString& counter, const std::unordered_map<TString, TString>& labels = {}, const TString& service = "vdisks") {
        ui64 ctr = 0;
        for (ui32 nodeId = 1; nodeId <= nodesCount; ++nodeId) {
            auto* appData = Runtime->GetNode(nodeId)->AppData.get();
            auto serviceCounters = GetServiceCounters(appData->Counters, service);
            for (ui32 i = 0; i < groupSize; ++i) {
                auto group = serviceCounters;
                auto descend = [&](const TString& name, const TString& value) {
                    if (group) {
                        group = group->FindSubgroup(name, value);
                    }
                };
                descend("storagePool", storagePool);
                descend("group", Sprintf("%09" PRIu32, groupId));
                descend("orderNumber", Sprintf("%02" PRIu32, i));
                descend("pdisk", Sprintf("%09" PRIu32, pdiskLayout[i]));
                descend("media", "rot");
                descend(subgroupName, subgroupValue);
                for (const auto& [name, value] : labels) {
                    descend(name, value);
                }
                if (group) {
                    if (auto sensor = group->FindCounter(counter)) {
                        ctr += sensor->Val();
                    }
                }
            }
        }
        return ctr;
    }

    template <class TCallback>
    ui64 AggregateVDiskCountersWithCallback(TString storagePool, ui32 nodesCount, ui32 groupSize, ui32 groupId,
            const std::vector<ui32>& pdiskLayout, TCallback callback) {
        ui64 ctr = 0;

        for (ui32 nodeId = 1; nodeId <= nodesCount; ++nodeId) {
            auto* appData = Runtime->GetNode(nodeId)->AppData.get();
            for (ui32 i = 0; i < groupSize; ++i) {
                TStringStream ss;
                ss << LeftPad(i, 2, '0');
                TString orderNumber = ss.Str();
                ss.Clear();
                ss << LeftPad(pdiskLayout[i], 9, '0');
                TString pdisk = ss.Str();
                ctr += callback(GetServiceCounters(appData->Counters, "vdisks")->
                        GetSubgroup("storagePool", storagePool)->
                        GetSubgroup("group", std::to_string(groupId))->
                        GetSubgroup("orderNumber", orderNumber)->
                        GetSubgroup("pdisk", pdisk)->
                        GetSubgroup("media", "rot"));
            }
        }
        return ctr;
    }

    ui64 AggregateVDiskCounters(TString storagePool, ui32 nodesCount, ui32 groupSize, ui32 groupId,
        const std::vector<ui32>& pdiskLayout, TString subsystem, TString counter,
        std::unordered_map<TString, TString> labels = {}, const TString& service = "vdisks") {
        return AggregateVDiskCountersBase(storagePool, nodesCount, groupSize, groupId, pdiskLayout,
            "subsystem", subsystem, counter, labels, service);
    }

    ui64 AggregateVDiskCountersWithHandleClass(TString storagePool, ui32 nodesCount, ui32 groupSize, ui32 groupId,
        const std::vector<ui32>& pdiskLayout, TString handleclass, TString counter, std::unordered_map<TString, TString> labels = {}) {
        return AggregateVDiskCountersBase(storagePool, nodesCount, groupSize, groupId, pdiskLayout,
            "handleclass", handleclass, counter, labels);
    }

    void SetIcbControl(ui32 nodeId, TString controlName, ui64 value) {
        if (nodeId == 0) {
            for (nodeId = 1; nodeId <= Settings.NodeCount; ++nodeId) {
                auto it = IcbControls.find({nodeId, controlName});
                Y_ABORT_UNLESS(it != IcbControls.end());
                it->second = value;
            }
        } else {
            auto it = IcbControls.find({nodeId, controlName});
            Y_ABORT_UNLESS(it != IcbControls.end());
            it->second = value;
        }
    }

    void SetPDiskStatusFlags(ui32 nodeId, ui32 pdiskId, NKikimrBlobStorage::TPDiskSpaceColor::E color) {
        auto it = PDiskMockStates.find({nodeId, pdiskId});
        UNIT_ASSERT_C(it != PDiskMockStates.end(), "PDisk not found: nodeId# " << nodeId << " pdiskId# " << pdiskId);
        it->second->SetStatusFlags(color);
    }
};
