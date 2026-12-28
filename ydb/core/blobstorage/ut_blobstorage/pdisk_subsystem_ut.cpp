#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_format_context.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_sector_sealing.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_tools.h>
#include <ydb/library/pdisk_io/aio.h>
#include <ydb/library/testlib/helpers.h>

namespace {

    struct TSlowPDiskState {
        ui32 Starts = 0;
        ui32 CompletedStarts = 0;
        ui32 Stops = 0;
        ui32 Reads = 0;
        std::map<std::pair<ui32, TString>, TRcBuf> Metadata;
    };

    // Model a PDisk that cannot service metadata until its startup scan finishes.
    // Destroying this actor loses its pending startup, just as stopping the worker does.
    class TSlowMetadataPDisk : public TActorBootstrapped<TSlowMetadataPDisk> {
        TSlowPDiskState& State;
        const std::optional<ui64> Guid;
        TRcBuf& Metadata;
        const TActorId Backend;
        const bool Slow;
        bool Ready = false;
        std::vector<std::unique_ptr<IEventHandle>> Pending;

        void Reply(IEventHandle& ev) {
            if (ev.GetTypeRewrite() == NPDisk::TEvReadMetadata::EventType) {
                ++State.Reads;
                Send(ev.Sender, NActors::NewEvent<NPDisk::TEvReadMetadataResult>(TRcBuf(Metadata), Guid), 0, ev.Cookie);
            } else {
                Metadata = std::move(ev.Get<NPDisk::TEvWriteMetadata>()->Metadata);
                Send(ev.Sender, NActors::NewEvent<NPDisk::TEvWriteMetadataResult>(NPDisk::EPDiskMetadataOutcome::OK, Guid),
                    0, ev.Cookie);
            }
        }

        void HandleMetadata(TAutoPtr<IEventHandle>& ev) {
            if (Ready) {
                Reply(*ev);
            } else {
                Pending.emplace_back(ev.Release());
            }
        }

        void FinishStartup() {
            Ready = true;
            ++State.CompletedStarts;
            for (const auto& ev : Pending) {
                Reply(*ev);
            }
            Pending.clear();
        }

        void Stop(TAutoPtr<IEventHandle>& ev) {
            if (Slow) {
                ++State.Stops;
            }
            if (Backend) {
                Forward(ev, Backend);
            } else if (ev->Cookie) {
                Send(ev->Sender, NActors::NewEvent<TEvents::TEvPoisonTaken>(), 0, ev->Cookie);
            }
            PassAway();
        }

    public:
        TSlowMetadataPDisk(TSlowPDiskState& state, TRcBuf& metadata, std::optional<ui64> guid,
                TActorId backend, bool slow)
            : State(state)
            , Guid(guid)
            , Metadata(metadata)
            , Backend(backend)
            , Slow(slow)
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            if (Slow) {
                ++State.Starts;
                Schedule(TDuration::Seconds(90), NActors::NewEvent<TEvents::TEvWakeup>());
            } else {
                Ready = true;
            }
        }

        STFUNC(StateFunc) {
            switch (ev->GetTypeRewrite()) {
                fFunc(NPDisk::TEvReadMetadata::EventType, HandleMetadata);
                fFunc(NPDisk::TEvWriteMetadata::EventType, HandleMetadata);
                cFunc(TEvents::TSystem::Wakeup, FinishStartup);
                fFunc(TEvents::TSystem::Poison, Stop);
                default:
                    UNIT_ASSERT(Backend);
                    Forward(ev, Backend);
            }
        }
    };

    class TSlowPDiskSubsystem : public IPDiskSubsystem {
        TSlowPDiskState& State;
        std::unique_ptr<ISubSystem> Delegate;

    public:
        explicit TSlowPDiskSubsystem(TSlowPDiskState& state, std::unique_ptr<ISubSystem> delegate = {})
            : State(state)
            , Delegate(std::move(delegate))
        {}

        void Start(const TActorContext& ctx, ui32 pdiskId, const TIntrusivePtr<TPDiskConfig>& config,
                const NPDisk::TMainKey& mainKey, ui32 poolId, ui32 nodeId) override {
            TActorId backend;
            if (Delegate) {
                static_cast<IPDiskSubsystem&>(*Delegate).Start(ctx, pdiskId, config, mainKey, poolId, nodeId);
                backend = ctx.ActorSystem()->LookupLocalService(MakeBlobStoragePDiskID(nodeId, pdiskId));
            }
            const auto guid = Delegate ? (config->PDiskGuid ? std::make_optional(config->PDiskGuid) : std::nullopt)
                : std::optional<ui64>(42);
            const auto actor = ctx.Register(new TSlowMetadataPDisk(State, State.Metadata[{nodeId, config->Path}],
                guid, backend, config->MetadataOnly), TMailboxType::HTSwap, poolId);
            ctx.ActorSystem()->RegisterLocalService(MakeBlobStoragePDiskID(nodeId, pdiskId), actor);
        }
    };

    template<bool Write>
    void CheckSlowMetadataStartup() {
        TSlowPDiskState state;
        TEnvironmentSetup env({.NodeCount = 1, .PrepareRuntime = [&](TTestActorSystem& runtime) {
            runtime.SetupNodeSubSystems = [&](ui32, TActorSystemSetup* setup) {
                setup->RegisterSubSystem<IPDiskSubsystem>(std::make_unique<TSlowPDiskSubsystem>(state));
            };
        }});
        auto& runtime = env.Runtime;
        const ui32 nodeId = *runtime->GetNodes().begin();
        const auto edge = runtime->AllocateEdgeActor(nodeId);
        const auto warden = MakeBlobStorageNodeWardenID(nodeId);
        const TString path = "/mock/slow-starting-pdisk";
        constexpr ui64 cookie = 817;
        using TResult = std::conditional_t<Write, NStorage::TEvNodeWardenWriteMetadataResult,
            NStorage::TEvNodeWardenReadMetadataResult>;
        ui32 replies = 0;
        bool deliverReplies = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->Recipient == edge && ev->GetTypeRewrite() == TResult::EventType) {
                ++replies;
                return deliverReplies;
            }
            return true;
        };
        if constexpr (Write) {
            runtime->Send(IEventHandle::Create(warden, edge,
                NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, NKikimrBlobStorage::TPDiskMetadataRecord{}), 0, cookie), nodeId);
        } else {
            runtime->Send(IEventHandle::Create(warden, edge,
                NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path), 0, cookie), nodeId);
        }
        env.Sim(TDuration::Seconds(65));
        UNIT_ASSERT_VALUES_EQUAL(state.Starts, 1);
        UNIT_ASSERT_VALUES_EQUAL(state.CompletedStarts, 0);
        UNIT_ASSERT_VALUES_EQUAL_C(state.Stops, 0, "Metadata timeout destroyed a PDisk during startup");
        UNIT_ASSERT_VALUES_EQUAL(replies, 0);
        deliverReplies = true;
        auto response = env.WaitForEdgeActorEvent<TResult>(edge, false,
            runtime->GetClock() + TDuration::Seconds(30));
        UNIT_ASSERT_C(response, "The original startup did not finish");
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
        UNIT_ASSERT(response->Get()->Outcome == (Write ? NPDisk::EPDiskMetadataOutcome::OK
            : NPDisk::EPDiskMetadataOutcome::NO_METADATA));
        UNIT_ASSERT(response->Get()->Guid == 42);
        UNIT_ASSERT_VALUES_EQUAL(state.Starts, 1);
        UNIT_ASSERT_VALUES_EQUAL(state.CompletedStarts, 1);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(replies, 1);
        UNIT_ASSERT_VALUES_EQUAL(state.Stops, 0);
        env.Sim(TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(state.Stops, 1);
        runtime->FilterFunction = nullptr;
    }

    void CheckSlowBootstrap(bool bridge) {
        const ui32 nodeCount = bridge ? 2 : 1;
        TSlowPDiskState state;
        TEnvironmentSetup env({
            .NodeCount = nodeCount,
            .ConfigPreprocessor = [=](ui32, TNodeWardenConfig& config) {
                auto& sm = *config.SelfManagementConfig;
                sm.SetErasureSpecies("none");
                sm.SetPDiskType(NKikimrBlobStorage::EPDiskType::NVME);
                auto* hostConfig = config.BlobStorageConfig->AddDefineHostConfig();
                hostConfig->SetHostConfigId(1);
                auto* drive = hostConfig->AddDrive();
                drive->SetPath("/mock/slow-bootstrap-pdisk");
                drive->SetType(NKikimrBlobStorage::EPDiskType::NVME);
                for (ui32 nodeId = 1; nodeId <= nodeCount; ++nodeId) {
                    auto* node = config.NameserviceConfig->AddNode();
                    node->SetNodeId(nodeId);
                    node->SetHost(TStringBuilder() << "host_" << nodeId);
                    node->SetInterconnectHost(node->GetHost());
                    node->SetPort(19001);
                    auto* location = node->MutableLocation();
                    location->SetDataCenter("dc");
                    location->SetRack(TStringBuilder() << "rack_" << nodeId);
                    if (bridge) {
                        location->SetBridgePileName(TStringBuilder() << "pile_" << nodeId);
                    }
                    auto* host = config.BlobStorageConfig->MutableDefineBox()->AddHost();
                    host->SetEnforcedNodeId(nodeId);
                    host->SetHostConfigId(1);
                }
                config.StartupConfigYaml = "metadata: {kind: MainConfig, version: 0, cluster: ''}\nconfig: {}\n";
            },
            .PrepareRuntime = [&](TTestActorSystem& runtime) {
                auto configure = std::move(runtime.SetupNodeSubSystems);
                runtime.SetupNodeSubSystems = [&, configure = std::move(configure)](ui32 nodeId, TActorSystemSetup* setup) {
                    configure(nodeId, setup);
                    auto& subsystem = setup->SubSystems[TSubSystemRegistry::TItem<IPDiskSubsystem>::Index()];
                    setup->RegisterSubSystem<IPDiskSubsystem>(std::make_unique<TSlowPDiskSubsystem>(state,
                        std::move(subsystem)));
                };
            },
            .LocationGenerator = [=](ui32 nodeId) {
                NActorsInterconnect::TNodeLocation location;
                location.SetDataCenter("dc");
                location.SetRack(TStringBuilder() << "rack_" << nodeId);
                if (bridge) {
                    location.SetBridgePileName(TStringBuilder() << "pile_" << nodeId);
                }
                return TNodeLocation(location);
            },
            .SelfManagementConfig = true,
            .NumPiles = bridge ? 2u : 0u,
        });
        auto& runtime = env.Runtime;
        env.Sim(TDuration::Seconds(151));
        UNIT_ASSERT(state.Stops >= nodeCount);
        const ui32 initialReads = state.Reads;
        const auto edge = runtime->AllocateEdgeActor(1);
        const auto deadline = runtime->GetClock() + TDuration::Minutes(4);
        bool bootstrapped = false;
        ui32 failures = 0;
        while (!bootstrapped && runtime->GetClock() < deadline) {
            auto request = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
            request->Record.MutableBootstrapCluster()->SetSelfAssemblyUUID("slow-pdisk-bootstrap");
            runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(1), edge, request.release()), 1);
            auto response = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(edge, false, deadline);
            UNIT_ASSERT_C(response, "Bootstrap did not finish after the PDisk startup completed");
            bootstrapped = response->Get()->Record.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK;
            if (!bootstrapped) {
                ++failures;
                env.Sim(TDuration::Seconds(1));
            }
        }
        UNIT_ASSERT_C(bootstrapped, "Every collection restarted the slow temporary PDisk");
        UNIT_ASSERT(failures);
        UNIT_ASSERT_VALUES_EQUAL(state.Starts, 2 * nodeCount);
        UNIT_ASSERT_VALUES_EQUAL(state.CompletedStarts, 2 * nodeCount);
        UNIT_ASSERT_C(state.Reads > initialReads + nodeCount, "Bootstrap did not perform a fresh read after its reader expired");
        runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(1), edge,
            NActors::NewEvent<TEvNodeWardenQueryStorageConfig>(false)), 1);
        const auto config = env.WaitForEdgeActorEvent<TEvNodeWardenStorageConfig>(edge, false, deadline);
        UNIT_ASSERT(config);
        UNIT_ASSERT_VALUES_EQUAL(config->Get()->Config->GetGeneration(), 1);
        UNIT_ASSERT_VALUES_EQUAL(config->Get()->Config->GetSelfAssemblyUUID(), "slow-pdisk-bootstrap");
        for (const auto delay : {TDuration::Seconds(1), TDuration::Seconds(60)}) {
            env.Sim(delay);
            UNIT_ASSERT_VALUES_EQUAL(state.Stops, 2 * nodeCount);
            runtime->Send(IEventHandle::Create(MakeBlobStorageNodeWardenID(1), edge,
                NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>("/mock/slow-bootstrap-pdisk")), 1);
            const auto read = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(edge, false,
                runtime->GetClock() + TDuration::Seconds(1));
            UNIT_ASSERT_C(read, "The permanent PDisk did not remain available");
            UNIT_ASSERT(read->Get()->Guid);
            UNIT_ASSERT(read->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(read->Get()->Record.GetCommittedStorageConfig().GetGeneration(), 1);
            UNIT_ASSERT_VALUES_EQUAL(state.Starts, 2 * nodeCount);
        }
    }

    class TObservedRealPDiskSubsystem : public IPDiskSubsystem {
        std::unique_ptr<IPDiskSubsystem> Delegate = CreatePDiskSubsystem();
        const std::function<void(bool, TActorId)> OnStart;

    public:
        explicit TObservedRealPDiskSubsystem(std::function<void(bool, TActorId)> onStart)
            : OnStart(std::move(onStart))
        {}

        void Start(const TActorContext& ctx, ui32 pdiskId, const TIntrusivePtr<TPDiskConfig>& config,
                const NPDisk::TMainKey& mainKey, ui32 poolId, ui32 nodeId) override {
            Delegate->Start(ctx, pdiskId, config, mainKey, poolId, nodeId);
            OnStart(config->MetadataOnly,
                ctx.ActorSystem()->LookupLocalService(MakeBlobStoragePDiskID(nodeId, pdiskId)));
        }
    };

    struct TTemporaryPDiskPromotionFixture {
        static constexpr ui32 NodeId = 1;
        static constexpr ui32 PDiskId = 1;
        static constexpr ui64 Guid = 12345;
        const TString Path = "SectorMap:temporary-pdisk-promotion:32";
        std::shared_ptr<NPDisk::IIoContextFactory> IoFactory = std::make_shared<NPDisk::TIoContextFactoryOSS>();
        TIntrusivePtr<NPDisk::TSectorMap> SectorMap = MakeIntrusive<NPDisk::TSectorMap>(32ull << 30);
        TTestActorSystem Runtime{1, NLog::PRI_ERROR, MakeIntrusive<TDomainsInfo>()};
        TActorId Warden;
        TActorId Requester;
        TActorId TemporaryPDisk;
        TActorId PermanentPDisk;
        ui32 PermanentStarts = 0;

        TTemporaryPDiskPromotionFixture() {
            TFormatOptions options;
            options.SectorMap = SectorMap;
            FormatPDisk(Path, 0, 4096, 32u << 20, Guid, 1, 2, 3,
                NPDisk::YdbDefaultPDiskSequence, "", options);

            Runtime.SetupNodeSubSystems = [this](ui32, TActorSystemSetup* setup) {
                setup->RegisterSubSystem<IPDiskSubsystem>(std::make_unique<TObservedRealPDiskSubsystem>(
                    [this](bool temporary, TActorId actor) {
                        if (temporary) {
                            UNIT_ASSERT(!TemporaryPDisk);
                            TemporaryPDisk = actor;
                        } else {
                            ++PermanentStarts;
                            PermanentPDisk = actor;
                        }
                    }));
            };
            Runtime.Start();
            auto& appData = *Runtime.GetNode(NodeId)->AppData;
            appData.IoContextFactory = IoFactory.get();
            appData.DomainsInfo->AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("dom", 1).Release());
            appData.DynamicNameserviceConfig = new TDynamicNameserviceConfig();
            appData.DynamicNameserviceConfig->MaxStaticNodeId = 5000;

            auto config = MakeIntrusive<TNodeWardenConfig>();
            config->PDiskKey = {.Keys = {NPDisk::YdbDefaultPDiskSequence}, .IsInitialized = true};
            config->FeatureFlags->SetEnableSmallDiskOptimization(true);
            config->SectorMaps[Path] = SectorMap;
            Warden = Runtime.Register(CreateBSNodeWarden(config), NodeId);
            Runtime.RegisterService(MakeBlobStorageNodeWardenID(NodeId), Warden);
            Requester = Runtime.AllocateEdgeActor(NodeId);
            Barrier();
        }

        ~TTemporaryPDiskPromotionFixture() {
            Runtime.FilterFunction = {};
            Runtime.Stop();
        }

        void Barrier() {
            const auto edge = Runtime.AllocateEdgeActor(NodeId);
            Runtime.Send(IEventHandle::Create(Warden, edge, NActors::NewEvent<TEvNodeWardenQueryStorageConfig>(false)), NodeId);
            Runtime.WaitForEdgeActorEvent<TEvNodeWardenStorageConfig>(edge);
        }

        void Promote() {
            auto update = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(NKikimrProto::OK, NodeId);
            auto* pdisk = update->Record.MutableServiceSet()->AddPDisks();
            pdisk->SetNodeID(NodeId);
            pdisk->SetPDiskID(PDiskId);
            pdisk->SetPath(Path);
            pdisk->SetPDiskGuid(Guid);
            pdisk->SetPDiskCategory(TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
            pdisk->SetEntityStatus(NKikimrBlobStorage::CREATE);
            Runtime.Send(IEventHandle::Create(Warden, {}, update.release()), NodeId);
            Barrier();
        }

        void CheckPermanentMetadata() {
            Runtime.Sim([&] { return !PermanentPDisk; });
            UNIT_ASSERT_VALUES_EQUAL(PermanentStarts, 1);
            NKikimrBlobStorage::TPDiskMetadataRecord record;
            record.MutableCommittedStorageConfig()->SetGeneration(42);
            Runtime.Send(IEventHandle::Create(Warden, Requester,
                NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(Path, record), 0, 73), NodeId);
            auto written = Runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(Requester, false);
            UNIT_ASSERT(written->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT(written->Get()->Guid == Guid);
            UNIT_ASSERT_VALUES_EQUAL(written->Cookie, 73);
            Runtime.Send(IEventHandle::Create(Warden, Requester,
                NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(Path), 0, 74), NodeId);
            auto read = Runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(Requester, false);
            UNIT_ASSERT(read->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT(read->Get()->Guid == Guid);
            UNIT_ASSERT_VALUES_EQUAL(read->Get()->Record.SerializeAsString(), record.SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(read->Cookie, 74);
            UNIT_ASSERT_VALUES_EQUAL(PermanentStarts, 1);
        }
    };

    void CheckTemporaryPDiskPromotion(bool promoteBeforeCompletion, bool failStartup) {
        TTemporaryPDiskPromotionFixture fixture;
        auto& runtime = fixture.Runtime;
        std::unique_ptr<IEventHandle> heldRead;
        std::unique_ptr<IEventHandle> heldPoison;
        std::unique_ptr<IEventHandle> readResult;
        TActorId metadataRequester;
        bool holdRead = promoteBeforeCompletion;
        bool holdPoison = true;
        runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NPDisk::TEvReadMetadata::EventType
                    && ev->GetRecipientRewrite() == fixture.TemporaryPDisk) {
                metadataRequester = ev->Sender;
            }
            if (holdRead && ev->GetTypeRewrite() == NPDisk::TEvReadMetadataResult::EventType
                    && ev->GetRecipientRewrite() == metadataRequester) {
                UNIT_ASSERT(!heldRead);
                heldRead = std::move(ev);
                return false;
            }
            // Barriers and controlled Sim calls can run while this reply arrives.
            // Capture it here instead of delivering it to an unarmed edge actor.
            if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenReadMetadataResult::EventType
                    && ev->GetRecipientRewrite() == fixture.Requester && ev->Cookie == 71) {
                UNIT_ASSERT(!readResult);
                readResult = std::move(ev);
                return false;
            }
            if (holdPoison && ev->GetTypeRewrite() == TEvents::TSystem::Poison
                    && (ev->GetRecipientRewrite() == fixture.TemporaryPDisk
                        || ev->GetRecipientRewrite() == MakeBlobStoragePDiskID(fixture.NodeId, Max<ui32>()))) {
                UNIT_ASSERT(!heldPoison);
                heldPoison = std::move(ev);
                return false;
            }
            return true;
        };

        // A lock held by the test forces the real temporary PDisk into StateError.
        if (failStartup) {
            UNIT_ASSERT(fixture.SectorMap->Lock());
        }
        runtime.Send(IEventHandle::Create(fixture.Warden, fixture.Requester,
            NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(fixture.Path), 0, 71), fixture.NodeId);
        if (promoteBeforeCompletion) {
            runtime.Sim([&] { return !heldRead; });
            fixture.Promote();
            UNIT_ASSERT(!heldPoison);
            UNIT_ASSERT_VALUES_EQUAL(fixture.PermanentStarts, 0);
            holdRead = false;
            runtime.Send(heldRead.release(), fixture.NodeId);
        }
        if (!promoteBeforeCompletion && !failStartup) {
            // An idle successful temporary disk returns its read before promotion.
            runtime.Sim([&] { return !readResult; });
            fixture.Promote();
        }
        runtime.Sim([&] { return !heldPoison; });
        if (failStartup) {
            // The failed PDisk never acquired this lock. Only the test may release it.
            fixture.SectorMap->Unlock();
            fixture.Promote();
        }
        UNIT_ASSERT_C(heldPoison->Cookie, "Temporary PDisk shutdown must request an acknowledgment");
        UNIT_ASSERT_VALUES_EQUAL_C(fixture.PermanentStarts, 0,
            "The permanent PDisk started before the temporary actor released the device");
        UNIT_ASSERT(!fixture.PermanentPDisk);
        if (!failStartup) {
            UNIT_ASSERT_C(!fixture.SectorMap->Lock(), "The held temporary PDisk must still own the device lock");
        }
        if (promoteBeforeCompletion || failStartup) {
            UNIT_ASSERT_C(!readResult, "The final metadata reply must wait for temporary PDisk shutdown");
        }

        const auto closingRequester = runtime.AllocateEdgeActor(fixture.NodeId);
        runtime.Send(IEventHandle::Create(fixture.Warden, closingRequester,
            NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(fixture.Path), 0, 72), fixture.NodeId);
        const auto closingRead = runtime.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(closingRequester);
        UNIT_ASSERT(closingRead->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(closingRead->Cookie, 72);
        UNIT_ASSERT_VALUES_EQUAL(fixture.PermanentStarts, 0);

        holdPoison = false;
        runtime.Send(heldPoison.release(), fixture.NodeId);
        runtime.Sim([&] { return !readResult; });
        UNIT_ASSERT_VALUES_EQUAL(readResult->Cookie, 71);
        UNIT_ASSERT(readResult->Get<NStorage::TEvNodeWardenReadMetadataResult>()->Outcome
            == (failStartup ? NPDisk::EPDiskMetadataOutcome::ERROR
            : NPDisk::EPDiskMetadataOutcome::NO_METADATA));
        fixture.CheckPermanentMetadata();
        runtime.FilterFunction = {};
    }

} // namespace

Y_UNIT_TEST_SUITE(PDiskSubsystem) {

    Y_UNIT_TEST(SharedMockMetadataPreservesSnapshotIsolation) {
        TEnvironmentSetup env({.NodeCount = 1});
        auto& runtime = env.Runtime;
        const auto edge = runtime->AllocateEdgeActor(1);
        auto metadata = std::make_shared<TPDiskMockState::TMetadata>();
        auto original = MakeIntrusive<TPDiskMockState>(1u, 1u, 12345ull, 32ull << 30, 128u << 20,
            false, NPDisk::DEVICE_TYPE_NVME, TPDiskMockState::ESpaceColorPolicy::None, metadata);
        auto promoted = MakeIntrusive<TPDiskMockState>(1u, 2u, 67890ull, 32ull << 30, 128u << 20,
            false, NPDisk::DEVICE_TYPE_NVME, TPDiskMockState::ESpaceColorPolicy::None, metadata);
        const auto first = runtime->Register(CreatePDiskMockActor(original), 1);
        const auto second = runtime->Register(CreatePDiskMockActor(promoted), 1);
        auto write = [&](TActorId actor, TString data) {
            runtime->Send(IEventHandle::Create(actor, edge,
                NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(std::move(data)))), 1);
            const auto result = env.WaitForEdgeActorEvent<NPDisk::TEvWriteMetadataResult>(edge, false);
            UNIT_ASSERT(result->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        };
        auto check = [&](TActorId actor, ui64 guid, const TString& expected) {
            runtime->Send(IEventHandle::Create(actor, edge, NActors::NewEvent<NPDisk::TEvReadMetadata>()), 1);
            auto result = env.WaitForEdgeActorEvent<NPDisk::TEvReadMetadataResult>(edge, false);
            UNIT_ASSERT(result->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT(result->Get()->PDiskGuid == guid);
            UNIT_ASSERT_VALUES_EQUAL(TRope(std::move(result->Get()->Metadata)).ConvertToString(), expected);
        };
        write(first, "before promotion");
        const auto snapshot = runtime->Register(CreatePDiskMockActor(original->Snapshot()), 1);
        write(second, "after promotion");
        check(first, 12345, "after promotion");
        check(second, 67890, "after promotion");
        check(snapshot, 12345, "before promotion");
        write(snapshot, "snapshot only");
        check(first, 12345, "after promotion");
        check(second, 67890, "after promotion");
        check(snapshot, 12345, "snapshot only");
    }

    Y_UNIT_TEST(TemporaryPDiskPromotionWaitsForDeviceShutdown) {
        for (const bool promoteBeforeCompletion : {false, true}) {
            CheckTemporaryPDiskPromotion(promoteBeforeCompletion, false);
        }
        CheckTemporaryPDiskPromotion(false, true);
    }

    Y_UNIT_TEST(ReadMetadataPreservesSlowPDiskStartup) {
        CheckSlowMetadataStartup<false>();
    }

    Y_UNIT_TEST(WriteMetadataPreservesSlowPDiskStartup) {
        CheckSlowMetadataStartup<true>();
    }

    Y_UNIT_TEST(BootstrapPreservesSlowPDiskStartup) {
        CheckSlowBootstrap(false);
    }

    Y_UNIT_TEST(BridgeBootstrapPreservesSlowPDiskStartup) {
        CheckSlowBootstrap(true);
    }


    template<bool Write>
    void TestMetadataTimeout() {
        TEnvironmentSetup env({.NodeCount = 1});
        auto& runtime = env.Runtime;
        const ui32 nodeId = *runtime->GetNodes().begin();
        const auto edge = runtime->AllocateEdgeActor(nodeId);
        const auto warden = MakeBlobStorageNodeWardenID(nodeId);
        const TString path = "/mock/pdisk-metadata-timeout";
        constexpr ui64 cookie = 741;
        constexpr ui32 pdiskResultType = Write ? NPDisk::TEvWriteMetadataResult::EventType
                                              : NPDisk::TEvReadMetadataResult::EventType;
        constexpr ui32 resultType = Write ? NStorage::TEvNodeWardenWriteMetadataResult::EventType
                                         : NStorage::TEvNodeWardenReadMetadataResult::EventType;
        std::unique_ptr<IEventHandle> delayed;
        bool delayReply = true;
        ui32 replies = 0;
        bool deliverReplies = false;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (delayReply && event->GetTypeRewrite() == pdiskResultType) {
                UNIT_ASSERT(!delayed);
                delayed = std::move(event);
                return false;
            }
            if (event->GetTypeRewrite() == resultType && event->Recipient == edge) {
                ++replies;
                return deliverReplies;
            }
            return true;
        };
        NKikimrBlobStorage::TPDiskMetadataRecord record;
        record.MutableCommittedStorageConfig()->SetGeneration(42);
        if constexpr (Write) {
            runtime->Send(IEventHandle::Create(warden, edge,
                NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record), 0, cookie), nodeId);
        } else {
            runtime->Send(IEventHandle::Create(warden, edge,
                NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path), 0, cookie), nodeId);
        }
        using TResult = std::conditional_t<Write, NStorage::TEvNodeWardenWriteMetadataResult,
            NStorage::TEvNodeWardenReadMetadataResult>;
        env.Sim(TDuration::Seconds(65));
        UNIT_ASSERT(delayed);
        UNIT_ASSERT_VALUES_EQUAL_C(replies, 0, "A slow metadata operation must remain pending");

        using TPDiskResult = std::conditional_t<Write, NPDisk::TEvWriteMetadataResult,
            NPDisk::TEvReadMetadataResult>;
        const auto expectedGuid = delayed->Get<TPDiskResult>()->PDiskGuid;
        delayReply = false;
        runtime->Send(delayed.release(), nodeId);
        deliverReplies = true;
        auto response = env.WaitForEdgeActorEvent<TResult>(edge, false,
            runtime->GetClock() + TDuration::Seconds(5));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
        UNIT_ASSERT(response->Get()->Outcome == (Write ? NPDisk::EPDiskMetadataOutcome::OK
            : NPDisk::EPDiskMetadataOutcome::NO_METADATA));
        UNIT_ASSERT(response->Get()->Guid == expectedGuid);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(replies, 1);
        runtime->FilterFunction = nullptr;

        const size_t disksCreated = env.PDiskActors.size();
        record.MutableCommittedStorageConfig()->SetGeneration(43);
        runtime->Send(IEventHandle::Create(warden, edge,
            NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record)), nodeId);
        auto written = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(edge, false,
            runtime->GetClock() + TDuration::Seconds(5));
        UNIT_ASSERT(written);
        UNIT_ASSERT(written->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(env.PDiskActors.size(), disksCreated);
        runtime->Send(IEventHandle::Create(warden, edge, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), nodeId);
        auto read = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(edge, false,
            runtime->GetClock() + TDuration::Seconds(5));
        UNIT_ASSERT(read);
        UNIT_ASSERT(read->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(read->Get()->Record.SerializeAsString(), record.SerializeAsString());
    }

    Y_UNIT_TEST(ReadMetadataTimeoutWaitsForCompletion) {
        TestMetadataTimeout<false>();
    }

    Y_UNIT_TEST(WriteMetadataTimeoutWaitsForCompletion) {
        TestMetadataTimeout<true>();
    }

    Y_UNIT_TEST_TWIN(PrepareOnEmptyTemporaryPDisk, uncertain) {
        TEnvironmentSetup env({.NodeCount = 1});
        auto& runtime = env.Runtime;
        const auto edge = runtime->AllocateEdgeActor(1);
        const auto warden = MakeBlobStorageNodeWardenID(1);
        const TString path = "/mock/empty-voter";
        const auto readEmpty = [&] {
            runtime->Send(IEventHandle::Create(warden, edge, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
            const auto read = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(edge, false,
                runtime->GetClock() + TDuration::Seconds(1));
            UNIT_ASSERT(read);
            UNIT_ASSERT(read->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::NO_METADATA);
        };
        readEmpty();
        const size_t disksCreated = env.PDiskActors.size();
        if constexpr (uncertain) {
            const auto pdisk = env.PDiskActors.back();
            runtime->FilterFunction = [pdisk](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->Sender == pdisk && ev->GetTypeRewrite() == NPDisk::TEvReadMetadataResult::EventType) {
                    ev->Get<NPDisk::TEvReadMetadataResult>()->Uncertain = true;
                }
                return true;
            };
        }
        NKikimrBlobStorage::TConfigBallot ballot;
        ballot.SetRound(1);
        ActorIdToProto(edge, ballot.MutableRootId());
        runtime->Send(IEventHandle::Create(warden, edge, NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, ballot, std::nullopt)), 1);
        const auto vote = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(edge, false,
            runtime->GetClock() + TDuration::Seconds(1));
        UNIT_ASSERT(vote);
        UNIT_ASSERT(vote->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(vote->Get()->Rejected, !uncertain);
        UNIT_ASSERT(!vote->Get()->Record);
        runtime->FilterFunction = nullptr;
        readEmpty();
        UNIT_ASSERT_VALUES_EQUAL(env.PDiskActors.size(), disksCreated + uncertain);
    }

    Y_UNIT_TEST(MetadataFailureReleasesTemporaryPDisk) {
        for (const bool write : {false, true}) {
            for (const bool undelivered : {false, true}) {
                TEnvironmentSetup env({.NodeCount = 1});
                auto& runtime = env.Runtime;
                const auto edge = runtime->AllocateEdgeActor(1);
                const auto warden = MakeBlobStorageNodeWardenID(1);
                const TString path = "/mock/failed-metadata";
                bool fail = true;
                runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                    const ui32 type = write ? NPDisk::TEvWriteMetadataResult::EventType
                        : NPDisk::TEvReadMetadataResult::EventType;
                    if (fail && ev->GetTypeRewrite() == type) {
                        fail = false;
                        if (undelivered) {
                            ev = IEventHandle::CreateUnique(ev->Recipient, ev->Sender,
                                new TEvents::TEvUndelivered(write ? NPDisk::TEvWriteMetadata::EventType
                                    : NPDisk::TEvReadMetadata::EventType, TEvents::TEvUndelivered::ReasonActorUnknown));
                        } else if (write) {
                            ev->Get<NPDisk::TEvWriteMetadataResult>()->Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
                        } else {
                            ev->Get<NPDisk::TEvReadMetadataResult>()->Outcome = NPDisk::EPDiskMetadataOutcome::ERROR;
                        }
                    }
                    return true;
                };
                if (write) {
                    runtime->Send(IEventHandle::Create(warden, edge,
                        NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, NKikimrBlobStorage::TPDiskMetadataRecord{})), 1);
                    auto response = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(edge, false);
                    UNIT_ASSERT(response->Get()->Outcome == (undelivered ? NPDisk::EPDiskMetadataOutcome::OK
                        : NPDisk::EPDiskMetadataOutcome::ERROR));
                } else {
                    runtime->Send(IEventHandle::Create(warden, edge, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
                    auto response = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(edge, false);
                    UNIT_ASSERT(response->Get()->Outcome == (undelivered ? NPDisk::EPDiskMetadataOutcome::NO_METADATA
                        : NPDisk::EPDiskMetadataOutcome::ERROR));
                }
                runtime->FilterFunction = nullptr;
                runtime->Send(IEventHandle::Create(warden, edge, NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), 1);
                const auto read = env.WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(edge, false,
                    runtime->GetClock() + TDuration::Seconds(1));
                UNIT_ASSERT(read);
                UNIT_ASSERT(read->Get()->Outcome != NPDisk::EPDiskMetadataOutcome::ERROR);
                UNIT_ASSERT_VALUES_EQUAL(env.PDiskActors.size(), 2);
            }
        }
    }

    Y_UNIT_TEST(MetadataSurvivesNodeRestart) {
        ui32 registrations = 0;
        TEnvironmentSetup env({
            .NodeCount = 1,
            .PrepareRuntime = [&registrations](TTestActorSystem& runtime) {
                auto configure = std::move(runtime.SetupNodeSubSystems);
                runtime.SetupNodeSubSystems = [configure = std::move(configure), &registrations](
                        ui32 nodeId, TActorSystemSetup* setup) {
                    ++registrations;
                    configure(nodeId, setup);
                };
            },
        });
        UNIT_ASSERT_VALUES_EQUAL(registrations, 1);
        const ui32 nodeId = *env.Runtime->GetNodes().begin();
        const TString path = "/mock/pdisk-subsystem-metadata";
        const TActorId wardenId = MakeBlobStorageNodeWardenID(nodeId);
        NKikimrBlobStorage::TPDiskMetadataRecord record;
        record.MutableCommittedStorageConfig()->SetGeneration(42);

        auto edge = env.Runtime->AllocateEdgeActor(nodeId);
        env.Runtime->Send(IEventHandle::Create(wardenId, edge,
            NActors::NewEvent<NStorage::TEvNodeWardenWriteMetadata>(path, record)), nodeId);
        auto written = env.Runtime->WaitForEdgeActorEvent<NStorage::TEvNodeWardenWriteMetadataResult>(edge);
        UNIT_ASSERT(written->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);

        const auto states = env.PDiskMockStates;
        UNIT_ASSERT(!states.empty());
        env.RestartNode(nodeId);
        UNIT_ASSERT_VALUES_EQUAL(registrations, 2);

        edge = env.Runtime->AllocateEdgeActor(nodeId);
        env.Runtime->Send(IEventHandle::Create(wardenId, edge,
            NActors::NewEvent<NStorage::TEvNodeWardenReadMetadata>(path)), nodeId);
        auto read = env.Runtime->WaitForEdgeActorEvent<NStorage::TEvNodeWardenReadMetadataResult>(edge);
        UNIT_ASSERT(read->Get()->Outcome == NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(read->Get()->Record.SerializeAsString(), record.SerializeAsString());
        for (const auto& [key, state] : states) {
            UNIT_ASSERT(env.PDiskMockStates.at(key) == state);
        }
    }
}

Y_UNIT_TEST_SUITE(PDiskMockInterfaces) {

    // One mock PDisk and one owner of it, driven from an edge actor.
    struct TMockOwner {
        static constexpr ui64 Guid = 12345;

        TEnvironmentSetup Env{{.NodeCount = 1}};
        TPDiskMockState::TPtr State;
        TActorId PDisk;
        TActorId Edge;
        NPDisk::TOwner Owner = 0;
        const NPDisk::TOwnerRound OwnerRound = 1;
        ui32 AppendBlockSize = 0;
        NPDisk::TFormatContextPtr FormatContext;
        std::shared_ptr<const NPDisk::TChunkNonces> ChunkNonces;

        explicit TMockOwner(bool sectorFormat, TPDiskMockState::ESpaceColorPolicy policy = {})
            : State(MakeIntrusive<TPDiskMockState>(1u, 1u, Guid, 32ull << 30, 128u << 20, false, NPDisk::DEVICE_TYPE_NVME,
                policy, nullptr, sectorFormat))
        {
            PDisk = Env.Runtime->Register(CreatePDiskMockActor(State), 1);
            Edge = Env.Runtime->AllocateEdgeActor(1);
            Send(NActors::NewEvent<NPDisk::TEvYardInit>(OwnerRound, TVDiskID(TGroupId::FromValue(1), 1, 0, 0, 0), Guid, Edge));
            TAutoPtr<TEventHandle<NPDisk::TEvYardInitResult>> res = Wait<NPDisk::TEvYardInitResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            Owner = res->Get()->PDiskParams->Owner;
            AppendBlockSize = res->Get()->PDiskParams->AppendBlockSize;
            FormatContext = res->Get()->FormatContext;
            ChunkNonces = res->Get()->ChunkNonces;
        }

        void Send(IEventBase *ev) {
            Env.Runtime->Send(IEventHandle::Create(PDisk, Edge, ev), 1);
        }

        template<typename TEvent>
        TAutoPtr<TEventHandle<TEvent>> Wait() {
            return Env.WaitForEdgeActorEvent<TEvent>(Edge, false);
        }

        std::pair<TChunkIdx, ui64> Reserve() {
            Send(NActors::NewEvent<NPDisk::TEvChunkReserve>(Owner, OwnerRound, 1));
            TAutoPtr<TEventHandle<NPDisk::TEvChunkReserveResult>> res = Wait<NPDisk::TEvChunkReserveResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->ChunkIds.size(), 1);
            const ui64 nonce = res->Get()->ChunkNonces.empty() ? 0 : res->Get()->ChunkNonces.front();
            return {res->Get()->ChunkIds.front(), nonce};
        }

        ui32 GetFreeChunks() {
            Send(NActors::NewEvent<NPDisk::TEvCheckSpace>(Owner, OwnerRound));
            return Wait<NPDisk::TEvCheckSpaceResult>()->Get()->FreeChunks;
        }
    };

    Y_UNIT_TEST(ActiveSlotsExcludeSlainOwners) {
        TMockOwner mock(false);
        auto init = [&](ui32 group, ui64 round, ui32 size) {
            mock.Send(NActors::NewEvent<NPDisk::TEvYardInit>(round, TVDiskID(TGroupId::FromValue(group), 1, 0, 0, 0),
                TMockOwner::Guid, mock.Edge, TActorId(), Max<ui32>(), size));
            UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvYardInitResult>()->Get()->Status, NKikimrProto::OK);
        };
        init(1, 2, 2);
        UNIT_ASSERT_VALUES_EQUAL(mock.State->GetNumActiveSlots(), 2);
        mock.Send(NActors::NewEvent<NPDisk::TEvSlay>(TVDiskID(TGroupId::FromValue(1), 1, 0, 0, 0), 3, 1, 1));
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvSlayResult>()->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(mock.State->GetNumActiveSlots(), 0);
        init(2, 1, 3);
        UNIT_ASSERT_VALUES_EQUAL(mock.State->GetNumActiveSlots(), 3);
        init(1, 4, 4);
        UNIT_ASSERT_VALUES_EQUAL(mock.State->GetNumActiveSlots(), 7);
    }

    Y_UNIT_TEST(PlainMockHasNoFormatContext) {
        TMockOwner mock(false);
        UNIT_ASSERT(!mock.FormatContext);
        UNIT_ASSERT(!mock.ChunkNonces);
        UNIT_ASSERT_VALUES_EQUAL(mock.AppendBlockSize, 4096);
        const auto [chunkIdx, nonce] = mock.Reserve();
        UNIT_ASSERT(chunkIdx);
        UNIT_ASSERT_VALUES_EQUAL(nonce, 0); // no nonces for plain data chunks
    }

    Y_UNIT_TEST(ChunkNoncesSharedAcrossOwners) {
        TMockOwner first(true);
        first.Send(NActors::NewEvent<NPDisk::TEvYardInit>(first.OwnerRound, TVDiskID(TGroupId::FromValue(2), 1, 0, 0, 0),
            TMockOwner::Guid, first.Edge));
        const TAutoPtr<TEventHandle<NPDisk::TEvYardInitResult>> init = first.Wait<NPDisk::TEvYardInitResult>();
        UNIT_ASSERT_VALUES_EQUAL(init->Get()->Status, NKikimrProto::OK);
        const NPDisk::TOwner second = init->Get()->PDiskParams->Owner;
        UNIT_ASSERT(second != first.Owner);
        UNIT_ASSERT(first.ChunkNonces && first.ChunkNonces == init->Get()->ChunkNonces);
        TPDiskCtx reader(init->Get()->PDiskParams, first.PDisk, TString(), init->Get()->ChunkNonces);
        reader.FormatContext = init->Get()->FormatContext;
        reader.EnableSectorPreparation = TControlWrapper(0, 0, 1);

        const auto [idx, oldNonce] = first.Reserve();
        UNIT_ASSERT(oldNonce && reader.ChunkNonces->Get(idx) == oldNonce);
        first.Send(NActors::NewEvent<NPDisk::TEvChunkForget>(first.Owner, first.OwnerRound, TVector<NKikimr::TChunkIdx>{idx}));
        UNIT_ASSERT_VALUES_EQUAL(first.Wait<NPDisk::TEvChunkForgetResult>()->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(!reader.ChunkNonces->Get(idx));
        first.Send(NActors::NewEvent<NPDisk::TEvChunkReserve>(second, first.OwnerRound, 1));
        const TAutoPtr<TEventHandle<NPDisk::TEvChunkReserveResult>> reserve = first.Wait<NPDisk::TEvChunkReserveResult>();
        UNIT_ASSERT_VALUES_EQUAL(reserve->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(reserve->Get()->ChunkIds == TVector<TChunkIdx>{idx});
        const ui64 nextNonce = reader.ChunkNonces->Get(idx).value_or(0);
        UNIT_ASSERT(nextNonce && nextNonce != oldNonce);

        const TString payload = "new owner";
        std::unique_ptr<NPDisk::TEvChunkWrite> write = NActors::MakeEventUnique<NPDisk::TEvChunkWrite>(second,
            first.OwnerRound, idx, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(payload)), nullptr, true, 0);
        UNIT_ASSERT(!PrepareChunkWriteSectors(*write, reader));
        reader.EnableSectorPreparation = 1;
        UNIT_ASSERT(PrepareChunkWriteSectors(*write, reader));
        UNIT_ASSERT_VALUES_EQUAL(write->FirstSectorNonce, nextNonce);
        first.Send(write.release());
        UNIT_ASSERT_VALUES_EQUAL(first.Wait<NPDisk::TEvChunkWriteResult>()->Get()->Status, NKikimrProto::OK);
        first.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(second, first.OwnerRound, idx, 0, payload.size(), 0, nullptr));
        const TAutoPtr<TEventHandle<NPDisk::TEvChunkReadResult>> read = first.Wait<NPDisk::TEvChunkReadResult>();
        UNIT_ASSERT_VALUES_EQUAL(read->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(read->Get()->Data.IsReadable());
        const TRcBuf data = read->Get()->Data.ToString();
        UNIT_ASSERT_VALUES_EQUAL(TString(data.data(), data.size()), payload);
    }

    Y_UNIT_TEST(PreformattedSectorsAndRawSectorsRead) {
        TMockOwner mock(true);
        UNIT_ASSERT(mock.FormatContext);
        const NPDisk::TFormatContext& format = *mock.FormatContext;
        const ui32 payloadSize = format.GetSectorPayloadSize();
        const ui32 sectorSize = format.GetSectorSize();
        UNIT_ASSERT_VALUES_EQUAL(mock.AppendBlockSize, payloadSize);
        const std::pair<TChunkIdx, ui64> reserved = mock.Reserve(); // not a structured binding: the lambdas below capture these
        const TChunkIdx chunkIdx = reserved.first;
        const ui64 chunkNonce = reserved.second;
        UNIT_ASSERT(chunkNonce);

        // two sectors at sector 3, the second one half full
        const ui32 firstSector = 3;
        const TString payload = TString::Join(TString(payloadSize, 'a'), TString(payloadSize / 2, 'b'));
        auto sealed = [&](ui64 firstSectorNonce) {
            TRcBuf buf = TRcBuf::UninitializedPageAligned(2 * sectorSize);
            NPDisk::TFormatContext::TSealer sealer(mock.FormatContext, chunkIdx, chunkNonce, {});
            ui8 *data = reinterpret_cast<ui8*>(buf.GetDataMut());
            sealer.Seal(data, payload.data(), payloadSize, firstSector);
            sealer.Seal(data + sectorSize, payload.data() + payloadSize, payloadSize / 2, firstSector + 1);
            std::unique_ptr<NPDisk::TEvChunkWrite> ev = NActors::MakeEventUnique<NPDisk::TEvChunkWrite>(mock.Owner,
                mock.OwnerRound, chunkIdx,
                firstSector * payloadSize, new NPDisk::TEvChunkWrite::TRopeAlignedParts(TRope(std::move(buf)),
                2 * sectorSize), nullptr, true, 0);
            ev->PreformattedSectors = true;
            ev->FirstSectorNonce = firstSectorNonce;
            return ev.release();
        };

        // Both interfaces overwrite the padding of the last sector, but leave the next sector alone.
        const ui32 tail = firstSector * payloadSize + payload.size();
        const ui32 next = (firstSector + 2) * payloadSize;
        mock.State->SetCorruptedArea(chunkIdx, tail, next + 1, true);
        mock.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(mock.Owner, mock.OwnerRound, chunkIdx, firstSector * payloadSize,
            new NPDisk::TEvChunkWrite::TAlignedParts(TString(payload)), nullptr, true, 0));
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvChunkWriteResult>()->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(!mock.State->HasCorruptedArea(chunkIdx, tail, next));
        UNIT_ASSERT(mock.State->HasCorruptedArea(chunkIdx, next, next + 1));

        mock.State->SetCorruptedArea(chunkIdx, tail, next, true);
        mock.Send(sealed(chunkNonce + firstSector + 1));
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvChunkWriteResult>()->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(mock.State->HasCorruptedArea(chunkIdx, tail, next));
        mock.Send(sealed(chunkNonce + firstSector));
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvChunkWriteResult>()->Get()->Status, NKikimrProto::OK);

        UNIT_ASSERT(!mock.State->HasCorruptedArea(chunkIdx, tail, next));
        UNIT_ASSERT(mock.State->HasCorruptedArea(chunkIdx, next, next + 1));

        // an ordinary read gets the payload
        const ui32 offset = firstSector * payloadSize + 100;
        const ui32 size = payloadSize + 50;
        mock.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(mock.Owner, mock.OwnerRound, chunkIdx, offset, size, 0, nullptr));
        {
            TAutoPtr<TEventHandle<NPDisk::TEvChunkReadResult>> res = mock.Wait<NPDisk::TEvChunkReadResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT(!res->Get()->RawSectors);
            UNIT_ASSERT(res->Get()->Data.IsReadable());
            const TRcBuf data = res->Get()->Data.ToString();
            UNIT_ASSERT_VALUES_EQUAL(TString(data.data(), data.size()), payload.substr(100, size));
        }

        // a raw read gets the whole sectors, which open to the same payload; a sector never written does not open
        auto readRaw = [&](ui32 from, ui32 len) {
            std::unique_ptr<NPDisk::TEvChunkRead> ev = NActors::MakeEventUnique<NPDisk::TEvChunkRead>(mock.Owner,
                mock.OwnerRound, chunkIdx, from, len, 0, nullptr);
            ev->RawSectors = true;
            mock.Send(ev.release());
            TAutoPtr<TEventHandle<NPDisk::TEvChunkReadResult>> res = mock.Wait<NPDisk::TEvChunkReadResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT(res->Get()->RawSectors);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->ChunkNonce, chunkNonce);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Offset, from / payloadSize * sectorSize);
            return res;
        };
        {
            TAutoPtr<TEventHandle<NPDisk::TEvChunkReadResult>> res = readRaw(offset, size);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Data.Size(), 2 * sectorSize);
            ui8 *raw = res->Get()->Data.RawDataPtr(0, 2 * sectorSize);
            TString opened = TString::Uninitialized(2 * payloadSize);
            NPDisk::TFormatContext::TOpener opener(mock.FormatContext, chunkIdx, chunkNonce, {});
            for (ui32 i = 0; i < 2; ++i) {
                UNIT_ASSERT(opener.Open(reinterpret_cast<ui8*>(opened.Detach()) + i * payloadSize, raw + i * sectorSize,
                    firstSector + i, 0, payloadSize));
            }
            UNIT_ASSERT_VALUES_EQUAL(opened.substr(0, payload.size()), payload);
            UNIT_ASSERT_VALUES_EQUAL(opened.substr(payload.size()), TString(2 * payloadSize - payload.size(), '\0'));
        }
        {
            TAutoPtr<TEventHandle<NPDisk::TEvChunkReadResult>> res = readRaw(10 * payloadSize, payloadSize);
            TString opened = TString::Uninitialized(payloadSize);
            NPDisk::TFormatContext::TOpener opener(mock.FormatContext, chunkIdx, chunkNonce, {});
            UNIT_ASSERT(!opener.Open(reinterpret_cast<ui8*>(opened.Detach()),
                res->Get()->Data.RawDataPtr(0, sectorSize), 10, 0, payloadSize));
        }

        // the owner learns the nonces of its chunks again after a restart
        mock.Send(NActors::NewEvent<NPDisk::TEvLog>(mock.Owner, mock.OwnerRound, 0, NPDisk::TCommitRecord{.CommitChunks = {chunkIdx}},
            TRcBuf(TString("x")), TLsnSeg(1, 1), nullptr));
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvLogResult>()->Get()->Status, NKikimrProto::OK);
        mock.Send(NActors::NewEvent<NPDisk::TEvYardInit>(mock.OwnerRound + 1, TVDiskID(TGroupId::FromValue(1), 1, 0, 0, 0),
            TMockOwner::Guid, mock.Edge));
        TAutoPtr<TEventHandle<NPDisk::TEvYardInitResult>> init = mock.Wait<NPDisk::TEvYardInitResult>();
        UNIT_ASSERT_VALUES_EQUAL(init->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(init->Get()->OwnedChunks == TVector<TChunkIdx>{chunkIdx});
        UNIT_ASSERT_VALUES_EQUAL(init->Get()->ChunkNonces->Get(chunkIdx).value_or(0), chunkNonce);
    }

    // A sector whose hash was salted with blob id A checks out only when read with A, as on a real PDisk: the mock
    // must not reseal it with whatever blob id a read brings.
    Y_UNIT_TEST(SaltedSectorsNeedTheirBlobId) {
        TMockOwner mock(true);
        const std::pair<TChunkIdx, ui64> reserved = mock.Reserve();
        const TChunkIdx chunkIdx = reserved.first;
        const ui64 chunkNonce = reserved.second;
        const NPDisk::TFormatContextPtr format = mock.FormatContext;
        const ui32 payloadSize = format->GetSectorPayloadSize();
        const ui32 sectorSize = format->GetSectorSize();
        const TLogoBlobID a(1, 2, 3, 0, 100, 0, 1);
        const TLogoBlobID b(1, 2, 4, 0, 100, 0, 1);
        const TString payload(payloadSize, 'x');

        // sector 0: sealed by the owner with A; sector 1: written the ordinary way with A
        TRcBuf buf = TRcBuf::UninitializedPageAligned(sectorSize);
        NPDisk::TFormatContext::TSealer(format, chunkIdx, chunkNonce, a).Seal(
            reinterpret_cast<ui8*>(buf.GetDataMut()), payload.data(), payloadSize, 0);
        std::unique_ptr<NPDisk::TEvChunkWrite> sealed = NActors::MakeEventUnique<NPDisk::TEvChunkWrite>(mock.Owner,
            mock.OwnerRound, chunkIdx, 0,
            new NPDisk::TEvChunkWrite::TRopeAlignedParts(TRope(std::move(buf)), sectorSize), nullptr, true, 0);
        sealed->PreformattedSectors = true;
        sealed->FirstSectorNonce = chunkNonce;
        sealed->BlobId = a;
        mock.Send(sealed.release());
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvChunkWriteResult>()->Get()->Status, NKikimrProto::OK);
        std::unique_ptr<NPDisk::TEvChunkWrite> ordinary = NActors::MakeEventUnique<NPDisk::TEvChunkWrite>(mock.Owner,
            mock.OwnerRound, chunkIdx, payloadSize,
            new NPDisk::TEvChunkWrite::TAlignedParts(TString(payload)), nullptr, true, 0);
        ordinary->BlobId = a;
        mock.Send(ordinary.release());
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvChunkWriteResult>()->Get()->Status, NKikimrProto::OK);

        auto read = [&](const TLogoBlobID& blobId, bool raw) {
            std::unique_ptr<NPDisk::TEvChunkRead> ev = NActors::MakeEventUnique<NPDisk::TEvChunkRead>(mock.Owner,
                mock.OwnerRound, chunkIdx, 0, 2 * payloadSize, 0, nullptr);
            ev->BlobId = blobId;
            ev->RawSectors = raw;
            mock.Send(ev.release());
            TAutoPtr<TEventHandle<NPDisk::TEvChunkReadResult>> res = mock.Wait<NPDisk::TEvChunkReadResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->RawSectors, raw);
            return res;
        };
        for (const TLogoBlobID& blobId : {a, b, TLogoBlobID()}) {
            const bool match = blobId == a;
            UNIT_ASSERT_VALUES_EQUAL_C(read(blobId, false)->Get()->Data.IsReadable(0, 2 * payloadSize), match, blobId);

            TAutoPtr<TEventHandle<NPDisk::TEvChunkReadResult>> raw = read(blobId, true);
            ui8 *sectors = raw->Get()->Data.RawDataPtr(0, 2 * sectorSize);
            NPDisk::TFormatContext::TOpener opener(format, chunkIdx, chunkNonce, blobId);
            TString opened = TString::Uninitialized(payloadSize);
            for (ui32 i = 0; i < 2; ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(opener.Open(reinterpret_cast<ui8*>(opened.Detach()), sectors + i * sectorSize,
                    i, 0, payloadSize), match, blobId << " sector# " << i);
            }
        }
    }

    // A write that does not end on an append block is padded with zeroes, as PDisk does. With sectors a block is
    // 4064 bytes, so the 4096-byte writes common in PDisk tests take two blocks.
    Y_UNIT_TEST(UnalignedWriteSizeIsPadded) {
        for (const bool sectorFormat : {false, true}) {
            TMockOwner mock(sectorFormat);
            const ui32 block = mock.AppendBlockSize;
            const auto [chunkIdx, chunkNonce] = mock.Reserve();
            Y_UNUSED(chunkNonce);
            const TString data(4096 + 100, 'q');
            mock.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(mock.Owner, mock.OwnerRound, chunkIdx, 0,
                new NPDisk::TEvChunkWrite::TAlignedParts(TString(data)), nullptr, true, 0));
            UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvChunkWriteResult>()->Get()->Status, NKikimrProto::OK);

            const ui32 blocks = (data.size() + block - 1) / block;
            mock.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(mock.Owner, mock.OwnerRound, chunkIdx, 0, blocks * block, 0, nullptr));
            TAutoPtr<TEventHandle<NPDisk::TEvChunkReadResult>> res = mock.Wait<NPDisk::TEvChunkReadResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT(res->Get()->Data.IsReadable());
            const TRcBuf read = res->Get()->Data.ToString();
            UNIT_ASSERT(TString(read.data(), data.size()) == data);
            UNIT_ASSERT(TString(read.data() + data.size(), read.size() - data.size())
                == TString(read.size() - data.size(), '\0'));
        }
    }

    Y_UNIT_TEST(ChunkLockAndUnlock) {
        TMockOwner mock(false);
        const ui32 freeChunks = mock.GetFreeChunks();
        mock.Send(NActors::NewEvent<NPDisk::TEvChunkLock>(NPDisk::TEvChunkLock::LOG, 3, NKikimrBlobStorage::TPDiskSpaceColor::GREEN));
        {
            TAutoPtr<TEventHandle<NPDisk::TEvChunkLockResult>> res = mock.Wait<NPDisk::TEvChunkLockResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->LockedChunks.size(), 3);
        }
        UNIT_ASSERT_VALUES_EQUAL(mock.GetFreeChunks(), freeChunks - 3);
        mock.Send(NActors::NewEvent<NPDisk::TEvChunkUnlock>(NPDisk::TEvChunkLock::LOG));
        {
            TAutoPtr<TEventHandle<NPDisk::TEvChunkUnlockResult>> res = mock.Wait<NPDisk::TEvChunkUnlockResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->UnlockedChunks, 3);
        }
        UNIT_ASSERT_VALUES_EQUAL(mock.GetFreeChunks(), freeChunks);
    }

    Y_UNIT_TEST(ChunkLockByColor) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
        TMockOwner mock(false, TPDiskMockState::ESpaceColorPolicy::SharedQuota);
        auto lock = [&](TColor::E color) {
            mock.Send(NActors::NewEvent<NPDisk::TEvChunkLock>(NPDisk::TEvChunkLock::LOG, 0, color));
            auto res = mock.Wait<NPDisk::TEvChunkLockResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->AvailableChunksCount, mock.GetFreeChunks());
            return res->Get()->LockedChunks.size();
        };
        const ui32 free = mock.GetFreeChunks();
        UNIT_ASSERT_VALUES_EQUAL(lock(TColor::BLACK), 0);
        UNIT_ASSERT_VALUES_EQUAL(mock.GetFreeChunks(), free);
        const auto count = lock(TColor::CYAN);
        UNIT_ASSERT_GT(count, 0);
        UNIT_ASSERT_VALUES_EQUAL(mock.GetFreeChunks(), free - count);
        UNIT_ASSERT_VALUES_EQUAL(lock(TColor::CYAN), 0);
        UNIT_ASSERT_VALUES_EQUAL(mock.GetFreeChunks(), free - count);
    }

    Y_UNIT_TEST(AskForCutLog) {
        TMockOwner mock(false);
        mock.Send(NActors::NewEvent<NPDisk::TEvLog>(mock.Owner, mock.OwnerRound, 0, TRcBuf(TString("x")), TLsnSeg(5, 5), nullptr));
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvLogResult>()->Get()->Status, NKikimrProto::OK);
        mock.Send(NActors::NewEvent<NPDisk::TEvAskForCutLog>(mock.Owner, mock.OwnerRound));
        TAutoPtr<TEventHandle<NPDisk::TEvCutLog>> cut = mock.Wait<NPDisk::TEvCutLog>();
        UNIT_ASSERT_VALUES_EQUAL(cut->Get()->Owner, mock.Owner);
        UNIT_ASSERT_VALUES_EQUAL(cut->Get()->FreeUpToLsn, 6);
    }

    Y_UNIT_TEST(ReadOnlyPDiskRejectsLogWrites) {
        TMockOwner mock(false);
        const auto makeLog = [&](ui64 lsn, void* cookie) {
            return NActors::MakeEventUnique<NPDisk::TEvLog>(mock.Owner, mock.OwnerRound, 0, TRcBuf(TString("x")),
                TLsnSeg(lsn, lsn), cookie);
        };
        mock.Send(makeLog(1, nullptr).release());
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvLogResult>()->Get()->Status, NKikimrProto::OK);

        const auto restart = [&](bool readOnly) {
            const auto config = MakeIntrusive<TPDiskConfig>(TMockOwner::Guid, 1u, ui64{0});
            config->ReadOnly = readOnly;
            mock.Send(NActors::NewEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(1, NPDisk::TMainKey{}, true, config));
        };
        const auto expectRejectedLog = [&](ui64 lsn, void* cookie) {
            auto reply = mock.Wait<NPDisk::TEvLogResult>();
            const auto* result = reply->Get();
            UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::CORRUPTED);
            UNIT_ASSERT_VALUES_EQUAL(result->ErrorReason, "PDisk is in read-only mode");
            UNIT_ASSERT_VALUES_EQUAL(result->Results.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result->Results.front().Lsn, lsn);
            UNIT_ASSERT(result->Results.front().Cookie == cookie);
        };

        restart(true);
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<TEvBlobStorage::TEvNotifyWardenPDiskRestarted>()->Get()->Status, NKikimrProto::OK);

        char cookies[3] = {};
        mock.Send(makeLog(2, &cookies[0]).release());
        auto batch = NActors::MakeEventUnique<NPDisk::TEvMultiLog>();
        batch->AddLog(makeLog(3, &cookies[1]));
        batch->AddLog(makeLog(4, &cookies[2]));
        mock.Send(batch.release());
        for (ui64 index = 0; index < 3; ++index) {
            expectRejectedLog(index + 2, &cookies[index]);
        }

        mock.Send(NActors::NewEvent<NPDisk::TEvReadLog>(mock.Owner, mock.OwnerRound));
        auto reply = mock.Wait<NPDisk::TEvReadLogResult>();
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Results.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Results.front().Lsn, 1);

        // The restart can run before EvResume processes this queued write.
        mock.Send(makeLog(5, nullptr).release());
        restart(false);
        expectRejectedLog(5, nullptr);
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<TEvBlobStorage::TEvNotifyWardenPDiskRestarted>()->Get()->Status, NKikimrProto::OK);
        mock.Send(makeLog(5, nullptr).release());
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvLogResult>()->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST(ChangeExpectedSlotCount) {
        TMockOwner mock(false);
        mock.Send(NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 2));
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvChangeExpectedSlotCountResult>()->Get()->Status,
            NKikimrProto::OK);
        mock.Send(NActors::NewEvent<NPDisk::TEvCheckSpace>(mock.Owner, mock.OwnerRound));
        UNIT_ASSERT_VALUES_EQUAL(mock.Wait<NPDisk::TEvCheckSpaceResult>()->Get()->ExpectedSlotCount, 8);
    }
}
