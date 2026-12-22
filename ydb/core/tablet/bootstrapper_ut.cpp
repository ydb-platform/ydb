#include "bootstrapper.h"
#include "bootstrapper_impl.h"
#include <ydb/core/mind/bootstrapper/configured_tablet_bootstrapper.h>
#include <ydb/core/tablet/simple_tablet.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/bridge.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/protos/blobstorage_config.pb.h>
#include <array>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/config/init/init.h>
#include <ydb/library/actors/core/hfunc.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/testlib/actor_helpers.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(BootstrapperTest) {

    TIntrusivePtr<TTabletStorageInfo> CreateSimpleTabletStorageInfo(ui64 tabletId = TTestTxConfig::TxTablet0) {
        return CreateTestTabletInfo(tabletId, TTabletTypes::Dummy);
    }

    TIntrusivePtr<TTabletSetupInfo> CreateSimpleTabletSetupInfo() {
        return MakeIntrusive<TTabletSetupInfo>(
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            },
            TMailboxType::Simple,
            ui32(0),
            TMailboxType::Simple,
            ui32(0));
    }

    TActorId StartSimpleTablet(
            TTestActorRuntime& runtime,
            const TActorId& launcher = {},
            ui32 nodeIdx = 0,
            ui64 tabletId = TTestTxConfig::TxTablet0)
    {
        auto tabletInfo = CreateSimpleTabletStorageInfo(tabletId);
        auto setupInfo = CreateSimpleTabletSetupInfo();
        auto actor = runtime.Register(
            CreateTablet(launcher, tabletInfo.Get(), setupInfo.Get(), /* generation */ 0),
            nodeIdx);
        runtime.EnableScheduleForActor(actor);
        return actor;
    }

    std::vector<TActorId> StartSimpleTabletBootstrappers(
            TTestActorRuntime& runtime,
            const std::vector<ui32>& nodeIdxs,
            ui64 tabletId = TTestTxConfig::TxTablet0)
    {
        std::vector<TActorId> boots;
        auto tabletInfo = CreateSimpleTabletStorageInfo(tabletId);
        auto setupInfo = CreateSimpleTabletSetupInfo();
        auto bootInfo = MakeIntrusive<TBootstrapperInfo>(setupInfo.Get());
        for (ui32 nodeIdx : nodeIdxs) {
            bootInfo->Nodes.push_back(runtime.GetNodeId(nodeIdx));
        }
        THashMap<ui32, TActorId> started;
        for (ui32 nodeIdx : nodeIdxs) {
            if (started.contains(nodeIdx)) {
                // Start one bootstrapper per node
                boots.push_back(started.at(nodeIdx));
                continue;
            }
            boots.push_back(runtime.Register(CreateBootstrapper(tabletInfo.Get(), bootInfo.Get()), nodeIdx));
            runtime.EnableScheduleForActor(boots.back());
            // Make this bootstrapper discoverable by tablet id / node id
            runtime.RegisterService(
                MakeBootstrapperID(tabletId, runtime.GetNodeId(nodeIdx)),
                boots.back(),
                nodeIdx);
            started[nodeIdx] = boots.back();
        }
        return boots;
    }

    TActorId StartSimpleTabletBootstrapper(
            TTestActorRuntime& runtime,
            ui32 nodeIdx = 0,
            ui64 tabletId = TTestTxConfig::TxTablet0)
    {
        return StartSimpleTabletBootstrappers(runtime, {nodeIdx}, tabletId).at(0);
    }

    struct TBridgeBootstrapperCase {
        NKikimrBridge::TClusterState::EPileState PeerState = NKikimrBridge::TClusterState::DISCONNECTED;
        bool PeerKnown = true;
        bool WithStorageConfig = true;
        bool WithBridgeInfo = true;
        bool SuppressBridgeLogic = false;
        bool LookupHasLeader = true;
        bool WithOtherPrimaryBootstrappers = false;
        bool OnlyOneSurvivor = false;
        bool LateExcludedWatch = false;
        ui64 LookupGeneration = 2;
        ui64 LookupGuid = 22;
        bool ExpectReady = true;
    };

    void CheckBridgeBootstrapperRecovery(const TBridgeBootstrapperCase& c) {
        TTestBasicRuntime runtime(4);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NLog::PRI_DEBUG);

        // The survivor's StateStorage still advertises the old leader after
        // committing the pile disconnect, as observed in the RAM freeze run.
        auto oldLauncher = runtime.AllocateEdgeActor(0);
        auto oldLeader = StartSimpleTablet(runtime, oldLauncher, 0);
        auto initial = runtime.GrabEdgeEventRethrow<TEvTablet::TEvReady>(oldLauncher);
        ui32 oldGeneration = initial->Get()->Generation;

        auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
        config->MutableClusterState()->SetGeneration(2);
        config->MutableClusterState()->SetGuid(22);
        config->MutableClusterState()->AddPerPileState(c.PeerState);
        config->MutableClusterState()->AddPerPileState(NKikimrBridge::TClusterState::SYNCHRONIZED);
        TBridgePileId::FromPileIndex(1).CopyToProto(config->MutableClusterState(), &NKikimrBridge::TClusterState::SetPrimaryPile);
        TBridgePileId::FromPileIndex(1).CopyToProto(config->MutableClusterState(), &NKikimrBridge::TClusterState::SetPromotedPile);

        std::array<std::shared_ptr<TBridgeInfo>, 4> bridge;
        for (ui32 i = 1; i < 4; ++i) {
            runtime.GetAppData(i).BridgeModeEnabled = true;
            runtime.GetAppData(i).SuppressBridgeModeBootstrapperLogic = c.SuppressBridgeLogic;
            bridge[i] = std::make_shared<TBridgeInfo>();
            bridge[i]->Piles.resize(2);
            auto& excluded = bridge[i]->Piles[0];
            excluded.BridgePileId = TBridgePileId::FromPileIndex(0);
            excluded.State = c.PeerState;
            excluded.StaticNodeIds = {runtime.GetNodeId(0)};
            auto& primary = bridge[i]->Piles[1];
            primary.BridgePileId = TBridgePileId::FromPileIndex(1);
            primary.State = NKikimrBridge::TClusterState::SYNCHRONIZED;
            primary.IsPrimary = true;
            primary.StaticNodeIds = {runtime.GetNodeId(1), runtime.GetNodeId(2), runtime.GetNodeId(3)};
            bridge[i]->SelfNodePile = &primary;
            bridge[i]->PrimaryPile = &primary;
            if (c.PeerKnown) {
                bridge[i]->StaticNodeIdToPile.emplace(runtime.GetNodeId(0), &excluded);
            }
            for (ui32 j = 1; j < 4; ++j) {
                bridge[i]->StaticNodeIdToPile.emplace(runtime.GetNodeId(j), &primary);
            }
        }

        THashSet<TActorId> bootstrappers;
        auto configObserver = runtime.AddObserver<TEvNodeWardenQueryStorageConfig>(
            [&](TEvNodeWardenQueryStorageConfig::TPtr& ev) {
                if (!bootstrappers.contains(ev->Sender)) {
                    return;
                }
                ui32 index = ev->Sender.NodeId() - runtime.GetNodeId(0);
                runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                    NActors::NewEvent<TEvNodeWardenStorageConfig>(c.WithStorageConfig ? config : nullptr, true,
                        c.WithBridgeInfo ? bridge[index] : nullptr)), index);
                ev.Reset();
            });
        ui32 lookupCount = 0;
        auto lookupObserver = runtime.AddObserver<TEvStateStorage::TEvLookup>(
            [&](TEvStateStorage::TEvLookup::TPtr& ev) {
                if (!bootstrappers.contains(ev->Sender)) {
                    return;
                }
                ++lookupCount;
                auto reply = THolder<TEvStateStorage::TEvInfo>(NActors::NewEvent<TEvStateStorage::TEvInfo>(
                    c.LookupHasLeader ? NKikimrProto::OK : NKikimrProto::NODATA,
                    TTestTxConfig::TxTablet0, ev->Get()->Cookie,
                    c.LookupHasLeader ? oldLeader : TActorId{}, TActorId{},
                    oldGeneration, 0, false, 0, TEvStateStorage::TSignature{},
                    TVector<TEvStateStorage::TEvInfo::TFollowerInfo>{}));
                reply->ClusterStateGeneration = c.LookupGeneration;
                reply->ClusterStateGuid = c.LookupGuid;
                runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient, reply.Release(), 0, ev->Cookie),
                    ev->Sender.NodeId() - runtime.GetNodeId(0));
                ev.Reset();
            });

        // Model the unavailable pile by withholding responses. A successful
        // recovery must not need either old leader connect or watch completion.
        const auto excludedBootstrapper = runtime.AllocateEdgeActor(0);
        runtime.RegisterService(MakeBootstrapperID(TTestTxConfig::TxTablet0, runtime.GetNodeId(0)),
            excludedBootstrapper, 0);
        TActorId firstBootstrapper;
        TBlockEvents<TEvents::TEvUndelivered> blockedSurvivorResult(runtime,
            [&](const auto& ev) {
                return c.LateExcludedWatch && ev->Recipient == firstBootstrapper
                    && ev->Sender.NodeId() == runtime.GetNodeId(2)
                    && ev->Get()->SourceType == TEvBootstrapper::TEvWatch::EventType;
            });
        TBlockEvents<TEvTabletPipe::TEvConnect> blockedConnect(runtime,
            [&](const auto& ev) {
                return ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(0)
                    && ev->Get()->Record.GetTabletId() == TTestTxConfig::TxTablet0;
            });
        TBlockEvents<TEvBootstrapper::TEvWatch> blockedWatch(runtime,
            [&](const auto& ev) {
                return ev->GetRecipientRewrite().NodeId() == runtime.GetNodeId(0);
            });

        bool replacementReady = false;
        auto readyObserver = runtime.AddObserver<TEvTablet::TEvReady>(
            [&](TEvTablet::TEvReady::TPtr& ev) {
                if (ev->Get()->TabletID == TTestTxConfig::TxTablet0
                        && ev->Sender.NodeId() != runtime.GetNodeId(0)) {
                    UNIT_ASSERT_C(ev->Get()->Generation > oldGeneration, "replacement must fence the old generation");
                    replacementReady = true;
                }
            });

        auto storageInfo = CreateSimpleTabletStorageInfo();
        auto setup = CreateSimpleTabletSetupInfo();
        auto bootInfo = MakeIntrusive<TBootstrapperInfo>(setup.Get());
        bootInfo->Nodes = c.WithOtherPrimaryBootstrappers
            ? TVector<ui32>{runtime.GetNodeId(0), runtime.GetNodeId(1), runtime.GetNodeId(2), runtime.GetNodeId(3)}
            : TVector<ui32>{runtime.GetNodeId(1)};
        for (ui32 i = 1; i < (c.WithOtherPrimaryBootstrappers && !c.OnlyOneSurvivor ? 4 : 2); ++i) {
            auto actor = runtime.Register(CreateBootstrapper(storageInfo.Get(), bootInfo.Get()), i);
            if (!firstBootstrapper) {
                firstBootstrapper = actor;
            }
            bootstrappers.insert(actor);
            runtime.EnableScheduleForActor(actor);
            runtime.RegisterService(MakeBootstrapperID(TTestTxConfig::TxTablet0, runtime.GetNodeId(i)), actor, i);
        }

        // Less than the one-second interconnect pending-message deadline and
        // the three-second no-quorum OfflineDelay. The production timeout
        // values remain unchanged; blocked messages are never released.
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(lookupCount > 0, "bootstrapper must have processed a lookup before the outcome is checked");
        if (c.LateExcludedWatch) {
            // Hold the answer about another primary-pile peer so this round
            // is still in StateFree when the delayed excluded Watch arrives.
            UNIT_ASSERT_C(!blockedSurvivorResult.empty(), "the voting round must still have an outstanding peer");
            // A delayed request from the excluded peer must not make that
            // peer online for bootstrap quorum, even after it was classified
            // Disconnected when this round started. This seed leaves us the
            // winner if a buggy handler accepts the peer as Free.
            runtime.Send(IEventHandle::Create(firstBootstrapper,
                MakeBootstrapperID(TTestTxConfig::TxTablet0, runtime.GetNodeId(0)),
                new TEvBootstrapper::TEvWatch(TTestTxConfig::TxTablet0, Max<ui64>() - 1, 77)), 1);
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            blockedSurvivorResult.Stop().Unblock();
        }
        runtime.SimulateSleep(TDuration::MilliSeconds(400));
        UNIT_ASSERT_VALUES_EQUAL(replacementReady, c.ExpectReady);
        if (c.ExpectReady) {
            UNIT_ASSERT_VALUES_EQUAL(blockedConnect.size(), 0);
            UNIT_ASSERT_VALUES_EQUAL(blockedWatch.size(), 0);
            auto sender = runtime.AllocateEdgeActor(1);
            auto client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 1,
                NTabletPipe::TClientRetryPolicy::WithoutRetries());
            auto connected = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(connected->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT(connected->Get()->ServerId.NodeId() != runtime.GetNodeId(0));
            runtime.SendToPipe(client, sender, new TEvents::TEvPing, 1);
            UNIT_ASSERT(runtime.GrabEdgeEvent<TEvents::TEvPong>(sender));
        } else if (!c.OnlyOneSurvivor && c.LookupHasLeader) {
            UNIT_ASSERT_C(!blockedConnect.empty(), "unsafe shortcut must retain the existing leader connection path");
        } else if (!c.OnlyOneSurvivor) {
            UNIT_ASSERT_C(!blockedWatch.empty(), "unsafe shortcut must retain the existing peer watch path");
        }
    }

    Y_UNIT_TEST(BridgeDisconnectedOldLeaderDoesNotDelayRecovery) {
        CheckBridgeBootstrapperRecovery({});
    }

    Y_UNIT_TEST(BridgeInactiveOldLeaderDoesNotDelayRecovery) {
        CheckBridgeBootstrapperRecovery({.PeerState = NKikimrBridge::TClusterState::INACTIVE});
    }

    Y_UNIT_TEST(BridgeDisconnectedWatchPeersDoNotDelayRecovery) {
        CheckBridgeBootstrapperRecovery({.LookupHasLeader = false, .WithOtherPrimaryBootstrappers = true});
    }

    Y_UNIT_TEST(BridgeUnknownOldLeaderKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.PeerKnown = false, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeSynchronizedOldLeaderKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.PeerState = NKikimrBridge::TClusterState::SYNCHRONIZED, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeSuspendedOldLeaderKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.PeerState = NKikimrBridge::TClusterState::SUSPENDED, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeExcludedPeerKeepsOfflineDelay) {
        CheckBridgeBootstrapperRecovery({.LookupHasLeader = false, .WithOtherPrimaryBootstrappers = true,
            .OnlyOneSurvivor = true, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeLateExcludedWatchKeepsOfflineDelay) {
        CheckBridgeBootstrapperRecovery({.LookupHasLeader = false, .WithOtherPrimaryBootstrappers = true,
            .OnlyOneSurvivor = true, .LateExcludedWatch = true, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeNewerLookupKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.LookupGeneration = 3, .LookupGuid = 33, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeConflictingLookupKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.LookupGuid = 23, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeUnversionedLookupKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.LookupGeneration = 0, .LookupGuid = 0, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeMissingLookupGuidKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.LookupGuid = 0, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeOlderLookupKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.LookupGeneration = 1, .LookupGuid = 11, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeMissingStorageConfigKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.WithStorageConfig = false, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeMissingBridgeInfoKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.WithBridgeInfo = false, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeSuppressedLogicKeepsConnectionPath) {
        CheckBridgeBootstrapperRecovery({.SuppressBridgeLogic = true, .ExpectReady = false});
    }

    Y_UNIT_TEST(BridgeFallbackKeepsWatchPath) {
        const TBridgeBootstrapperCase cases[] = {
            {.LookupGeneration = 3, .LookupGuid = 33},
            {.LookupGeneration = 1, .LookupGuid = 11},
            {.LookupGuid = 23},
            {.LookupGeneration = 0, .LookupGuid = 0},
            {.LookupGuid = 0},
            {.WithStorageConfig = false},
            {.WithBridgeInfo = false},
            {.SuppressBridgeLogic = true},
            {.PeerKnown = false},
            {.PeerState = NKikimrBridge::TClusterState::SYNCHRONIZED},
            {.PeerState = NKikimrBridge::TClusterState::SUSPENDED},
        };
        for (auto c : cases) {
            c.LookupHasLeader = false;
            c.WithOtherPrimaryBootstrappers = true;
            c.ExpectReady = false;
            CheckBridgeBootstrapperRecovery(c);
        }
    }

    Y_UNIT_TEST(LoneBootstrapper) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        auto sender = runtime.AllocateEdgeActor();

        StartSimpleTabletBootstrapper(runtime);

        ui32 gen1;
        auto client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            gen1 = ev->Get()->Generation;
        }
        Cerr << "... stopping current instance" << Endl;
        runtime.SendToPipe(client, sender, new TEvents::TEvPoison);
        {
            Cerr << "... waiting for pipe to disconnect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(sender);
        }

        ui32 gen2;
        client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            gen2 = ev->Get()->Generation;
        }

        UNIT_ASSERT_C(gen1 < gen2, "Unexpected gen1# " << gen1 << " not before gen2# " << gen2);
    }

    Y_UNIT_TEST(RepeatedBootBSErrorsDelayNextBoot) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        auto sender = runtime.AllocateEdgeActor();

        const TActorId boot = StartSimpleTabletBootstrapper(runtime);

        // the first boots fail on the block, as when blob storage doesn't answer
        const ui32 numFailedBoots = 3;
        std::vector<TInstant> failedAt;
        std::vector<TDuration> nextBootAfter;
        auto blockResultObserver = runtime.AddObserver<TEvBlobStorage::TEvBlockResult>(
            [&](TEvBlobStorage::TEvBlockResult::TPtr& ev) {
                if (failedAt.size() < numFailedBoots) {
                    ev->Get()->Status = NKikimrProto::ERROR;
                }
            });
        auto deadObserver = runtime.AddObserver<TEvTablet::TEvTabletDead>(
            [&](TEvTablet::TEvTabletDead::TPtr& ev) {
                if (ev->GetRecipientRewrite() == boot) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Reason, TEvTablet::TEvTabletDead::ReasonBootBSError);
                    failedAt.push_back(runtime.GetCurrentTime());
                }
            });
        auto blockObserver = runtime.AddObserver<TEvBlobStorage::TEvBlock>(
            [&](TEvBlobStorage::TEvBlock::TPtr&) {
                if (nextBootAfter.size() < failedAt.size()) {
                    nextBootAfter.push_back(runtime.GetCurrentTime() - failedAt.back());
                }
            });

        auto client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
        }

        UNIT_ASSERT_VALUES_EQUAL(failedAt.size(), numFailedBoots);
        UNIT_ASSERT_VALUES_EQUAL(nextBootAfter.size(), numFailedBoots);
        // the sleep is from a half of WatchThreshold up to the whole of it
        const TDuration minSleep = TBootstrapperInfo(nullptr).WatchThreshold / 2;
        // the first failure may be a race with another generation, so the tablet boots again at once
        UNIT_ASSERT_C(nextBootAfter[0] < minSleep, "delay# " << nextBootAfter[0]);
        for (size_t i = 1; i < nextBootAfter.size(); ++i) {
            UNIT_ASSERT_C(nextBootAfter[i] >= minSleep, "i# " << i << " delay# " << nextBootAfter[i]);
        }
        Y_UNUSED(client);
    }

    Y_UNIT_TEST(KeepExistingTablet) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);

        auto launcher = runtime.AllocateEdgeActor(1);
        auto instance = StartSimpleTablet(runtime, launcher, 1);

        bool dead = false;
        auto deadObserver = runtime.AddObserver<TEvTablet::TEvTabletDead>(
            [&](TEvTablet::TEvTabletDead::TPtr& ev) {
                if (ev->Sender == instance) {
                    dead = true;
                }
            });

        auto sender = runtime.AllocateEdgeActor();

        ui32 gen1;
        auto client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            gen1 = ev->Get()->Generation;
        }

        StartSimpleTabletBootstrapper(runtime);

        Cerr << "... sleeping (original instance should be preserved)" << Endl;
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(!dead, "The original instance should be preserved");

        runtime.Send(IEventHandle::Create(instance, launcher, new TEvents::TEvPoison), 1);
        runtime.WaitFor("original instance to stop", [&]{ return dead; });

        ui32 gen2;
        client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            gen2 = ev->Get()->Generation;
        }

        UNIT_ASSERT_C(gen1 < gen2, "Unexpected gen1# " << gen1 << " not before gen2# " << gen2);
    }

    Y_UNIT_TEST(RestartUnavailableTablet) {
        TTestBasicRuntime runtime(3);
        SetupTabletServices(runtime);

        auto launcher = runtime.AllocateEdgeActor(1);
        auto instance = StartSimpleTablet(runtime, launcher, 1);
        Y_UNUSED(instance);

        auto sender = runtime.AllocateEdgeActor();

        ui32 gen1;
        auto client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->ServerId.NodeId(), runtime.GetNodeId(1));
            gen1 = ev->Get()->Generation;
        }

        TBlockEvents<TEvTabletPipe::TEvConnect> blockedConnect(runtime,
            [&](const auto& ev) {
                return ev->Get()->Record.GetTabletId() == TTestTxConfig::TxTablet0;
            });

        StartSimpleTabletBootstrapper(runtime, 2);

        runtime.WaitFor("blocked connect attempt", [&]{ return blockedConnect.size() >= 1; });
        blockedConnect.Stop();

        Cerr << "... disconnecting nodes 2 <-> 1" << Endl;
        runtime.DisconnectNodes(2, 1);

        {
            Cerr << "... waiting for pipe to disconnect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(sender);
        }

        ui32 gen2;
        client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->ServerId.NodeId(), runtime.GetNodeId(2));
            gen2 = ev->Get()->Generation;
        }

        UNIT_ASSERT_C(gen1 < gen2, "Unexpected gen1# " << gen1 << " not before gen2# " << gen2);
    }

    Y_UNIT_TEST(UnavailableStateStorage) {
        TTestBasicRuntime runtime(3);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        auto launcher = runtime.AllocateEdgeActor(1);
        auto instance = StartSimpleTablet(runtime, launcher, 1);

        bool dead = false;
        auto deadObserver = runtime.AddObserver<TEvTablet::TEvTabletDead>(
            [&](TEvTablet::TEvTabletDead::TPtr& ev) {
                if (ev->Sender == instance) {
                    dead = true;
                }
            });

        auto sender = runtime.AllocateEdgeActor();

        ui32 gen1;
        auto client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->ServerId.NodeId(), runtime.GetNodeId(1));
            gen1 = ev->Get()->Generation;
        }

        ui32 node2 = runtime.GetNodeId(2);
        TBlockEvents<TEvStateStorage::TEvReplicaLookup> blockedReplicaLookup(runtime,
            [&](const auto& ev) {
                // Block EvReplicaLookup requests from node 2 and disconnect every time
                if (ev->Sender.NodeId() == node2 && ev->Get()->Record.GetTabletID() == TTestTxConfig::TxTablet0) {
                    Cerr << "... disconnecting nodes 2 <-> 0 (" << ev->Get()->ToString() << " for " << ev->GetRecipientRewrite() << ")" << Endl;
                    runtime.DisconnectNodes(2, 0);
                    return true;
                }
                return false;
            });

        StartSimpleTabletBootstrapper(runtime, 2);
        runtime.WaitFor("multiple state storage lookup attempts", [&]{ return blockedReplicaLookup.size() >= 6; });

        UNIT_ASSERT_C(!dead, "The original instance should be preserved");

        Y_UNUSED(client);
        Y_UNUSED(gen1);
    }

    Y_UNIT_TEST(MultipleBootstrappers) {
        TTestBasicRuntime runtime(4);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        StartSimpleTabletBootstrappers(runtime, {1, 2, 3});

        Cerr << "... sleeping for 2 seconds" << Endl;
        runtime.SimulateSleep(TDuration::Seconds(2));

        auto sender = runtime.AllocateEdgeActor();

        ui32 gen1;
        ui32 initialNode;
        ui32 initialNodeIdx;
        auto client = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            gen1 = ev->Get()->Generation;
            initialNode = ev->Get()->ServerId.NodeId();
            initialNodeIdx = initialNode - runtime.GetNodeId(0);
        }

        Cerr << "... tablet initially started on node " << initialNode
            << " (idx " << initialNodeIdx << ")" << " in gen " << gen1 << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(gen1, 2u, "Expected tablet to start from gen 2");

        std::vector<ui32> otherNodeIdxs;
        for (ui32 nodeIdx : {1, 2, 3}) {
            if (nodeIdx != initialNodeIdx) {
                otherNodeIdxs.push_back(nodeIdx);
            }
        }

        Cerr << "... disconnecting other nodes" << Endl;
        for (ui32 nodeIdx : otherNodeIdxs) {
            runtime.DisconnectNodes(initialNodeIdx, nodeIdx);
        }

        Cerr << "... sleeping for 2 seconds (tablet expected to survive)" << Endl;
        runtime.SimulateSleep(TDuration::Seconds(2));

        {
            runtime.SendToPipe(client, sender, new TEvents::TEvPing);
            runtime.GrabEdgeEventRethrow<TEvents::TEvPong>(sender);
        }

        // Block new connect attempts to tablet at that node
        TBlockEvents<TEvTabletPipe::TEvConnect> blockConnect(runtime,
            [&](const auto& ev) {
                if (ev->GetRecipientRewrite().NodeId() == initialNode &&
                    ev->Get()->Record.GetTabletId() == TTestTxConfig::TxTablet0)
                {
                    ui32 otherNodeIdx = ev->Sender.NodeId() - runtime.GetNodeId(0);
                    Cerr << "... disconnecting nodes " << initialNodeIdx << " <-> " << otherNodeIdx
                        << " (tablet connect attempt)" << Endl;
                    runtime.DisconnectNodes(initialNodeIdx, otherNodeIdx);
                    return true;
                }
                return false;
            });

        Cerr << "... disconnecting other nodes (new tablet connections fail)" << Endl;
        for (ui32 nodeIdx : otherNodeIdxs) {
            runtime.DisconnectNodes(initialNodeIdx, nodeIdx);
        }

        Cerr << "... sleeping for 2 seconds (tablet expected to survive)" << Endl;
        runtime.SimulateSleep(TDuration::Seconds(2));

        {
            runtime.SendToPipe(client, sender, new TEvents::TEvPing);
            runtime.GrabEdgeEventRethrow<TEvents::TEvPong>(sender);
        }

        // Block watch messages towards tablet node, a new owner must be selected
        TBlockEvents<TEvBootstrapper::TEvWatch> blockWatch(runtime,
            [&](const auto& ev) {
                if (ev->GetRecipientRewrite().NodeId() == initialNode &&
                    ev->Get()->Record.GetTabletID() == TTestTxConfig::TxTablet0)
                {
                    ui32 otherNodeIdx = ev->Sender.NodeId() - runtime.GetNodeId(0);
                    Cerr << "... disconnecting nodes " << initialNodeIdx << " <-> " << otherNodeIdx
                        << " (bootstrap watch attempt)" << Endl;
                    runtime.DisconnectNodes(initialNodeIdx, otherNodeIdx);
                    return true;
                }
                return false;
            });

        Cerr << "... disconnect other nodes (new owner expected)" << Endl;
        for (ui32 nodeIdx : otherNodeIdxs) {
            runtime.DisconnectNodes(initialNodeIdx, nodeIdx);
        }

        Cerr << "... sleeping for 2 seconds (new tablet expected to start once)" << Endl;
        runtime.SimulateSleep(TDuration::Seconds(2));

        ui32 gen2;
        ui32 secondNode;
        ui32 secondNodeIdx;
        auto sender2 = runtime.AllocateEdgeActor();
        auto client2 = runtime.ConnectToPipe(TTestTxConfig::TxTablet0, sender2, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        {
            Cerr << "... waiting for pipe to connect" << Endl;
            auto ev = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(sender2);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            gen2 = ev->Get()->Generation;
            secondNode = ev->Get()->ServerId.NodeId();
            secondNodeIdx = secondNode - runtime.GetNodeId(0);
        }

        UNIT_ASSERT_C(secondNodeIdx != initialNodeIdx, "Tablet expected to move to a different node");
        UNIT_ASSERT_C(gen2 == gen1 + 1, "Tablet restarted with gen2# " << gen2 << " after gen1# " << gen1);

        runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(sender);
        Y_UNUSED(client2);
    }

    Y_UNIT_TEST(DuplicateNodes) {
        TTestBasicRuntime runtime(3);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        StartSimpleTabletBootstrappers(runtime, {1, 1, 2, 2});

        size_t boots = 0;
        auto observer = runtime.AddObserver<TEvTablet::TEvBoot>([&](auto&) {
            ++boots;
        });

        runtime.SimulateSleep(TDuration::Seconds(1));

        // Tablet must boot exactly once
        UNIT_ASSERT_VALUES_EQUAL(boots, 1u);
    }

} // Y_UNIT_TEST_SUITE(BootstrapperTest)

void FillDummyTabletChannels(NKikimrTabletBase::TTabletStorageInfo* info) {
    for (ui32 channel = 0; channel < 5; ++channel) {
        auto* channelInfo = info->AddChannels();
        channelInfo->SetChannel(channel);
        channelInfo->SetChannelType(TBlobStorageGroupType::ErasureNone);
        channelInfo->SetStoragePool("Storage Pool with id: 1");
        auto* history = channelInfo->AddHistory();
        history->SetFromGeneration(0);
        history->SetGroupID(0);
    }
}

void FillDummyTabletChannelsWithoutErasure(NKikimrTabletBase::TTabletStorageInfo* info) {
    for (ui32 channel = 0; channel < 5; ++channel) {
        auto* channelInfo = info->AddChannels();
        channelInfo->SetChannel(channel);
        auto* history = channelInfo->AddHistory();
        history->SetFromGeneration(0);
        history->SetGroupID(0);
    }
}

void SendConfigUpdate(TTestBasicRuntime& runtime,
                        const TVector<TActorId>& bootstrappers,
                        const NKikimrConfig::TBootstrap& config) {
    for (size_t i = 0; i < bootstrappers.size(); ++i) {
        auto nodeIdx = bootstrappers[i].NodeId() - runtime.GetNodeId(0);
        auto configDispatcher = runtime.AllocateEdgeActor(nodeIdx);
        auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        notification->Record.MutableConfig()->MutableBootstrapConfig()->CopyFrom(config);
        notification->Record.SetLocal(true);
        notification->Record.AddItemKinds((ui32)NKikimrConsole::TConfigItem::BootstrapConfigItem);

        runtime.Send(IEventHandle::Create(bootstrappers[i], configDispatcher, notification.Release(), nodeIdx, 1));

        auto responseEvent = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(configDispatcher);
        UNIT_ASSERT(responseEvent);
    }
}

constexpr ui64 BootstrapperTestTabletId0 = 72075186232723360ULL;
constexpr ui64 BootstrapperTestTabletId1 = 72075186232723361ULL;
constexpr ui32 BootstrapperControlsWakeupIntervalSeconds = 5;
constexpr ui32 BootstrapperControlsWaitTimeoutSeconds = 7;

void AddDummyTablet(
        NKikimrConfig::TBootstrap& bootstrapConfig,
        TTestBasicRuntime& runtime,
        ui64 tabletId,
        std::initializer_list<ui32> nodeIdxs)
{
    auto* tablet = bootstrapConfig.AddTablet();
    tablet->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
    tablet->MutableInfo()->SetTabletID(tabletId);
    tablet->SetAllowDynamicConfiguration(true);
    for (ui32 nodeIdx : nodeIdxs) {
        tablet->AddNode(runtime.GetNodeId(nodeIdx));
    }
    FillDummyTabletChannels(tablet->MutableInfo());
}

TActorId StartConfiguredBootstrapper(
        TTestBasicRuntime& runtime,
        const NKikimrConfig::TBootstrap& bootstrapConfig,
        ui32 nodeIdx)
{
    auto configuredBootstrapper = runtime.Register(CreateConfiguredTabletBootstrapper(bootstrapConfig), nodeIdx);
    runtime.EnableScheduleForActor(configuredBootstrapper);
    return configuredBootstrapper;
}

TVector<TActorId> StartConfiguredBootstrappers(
        TTestBasicRuntime& runtime,
        const NKikimrConfig::TBootstrap& bootstrapConfig,
        std::initializer_list<ui32> nodeIdxs)
{
    TVector<TActorId> configuredBootstrappers;
    configuredBootstrappers.reserve(nodeIdxs.size());
    for (ui32 nodeIdx : nodeIdxs) {
        configuredBootstrappers.push_back(StartConfiguredBootstrapper(runtime, bootstrapConfig, nodeIdx));
    }
    return configuredBootstrappers;
}

TString GetDisableBootstrapperControlName(ui64 tabletId)
{
    return "DisableBootstrapper_" + ToString(tabletId);
}

void ConnectAndExpectStatus(
        TTestBasicRuntime& runtime,
        ui64 tabletId,
        const TActorId& observer,
        ui32 nodeIdx,
        const NTabletPipe::TClientRetryPolicy& retryPolicy,
        NKikimrProto::EReplyStatus expectedStatus)
{
    auto pipe = runtime.ConnectToPipe(tabletId, observer, nodeIdx, retryPolicy);
    Y_UNUSED(pipe);
    auto connectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(observer);
    UNIT_ASSERT_VALUES_EQUAL(connectEvent->Get()->Status, expectedStatus);
}

void ConnectAndExpectOk(TTestBasicRuntime& runtime, ui64 tabletId, const TActorId& observer, ui32 nodeIdx)
{
    ConnectAndExpectStatus(runtime, tabletId, observer, nodeIdx, NTabletPipe::TClientRetryPolicy::WithRetries(), NKikimrProto::OK);
}

void ConnectAndExpectNotOk(TTestBasicRuntime& runtime, ui64 tabletId, const TActorId& observer, ui32 nodeIdx)
{
    auto pipe = runtime.ConnectToPipe(tabletId, observer, nodeIdx, NTabletPipe::TClientRetryPolicy::WithoutRetries());
    Y_UNUSED(pipe);
    auto connectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(observer);
    UNIT_ASSERT_VALUES_UNEQUAL(connectEvent->Get()->Status, NKikimrProto::OK);
}

Y_UNIT_TEST_SUITE(ConfiguredTabletBootstrapperTest) {

    Y_UNIT_TEST(BasicInitialization) {
        TTestBasicRuntime runtime(3);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        NKikimrConfig::TBootstrap bootstrapConfig;

        auto* tablet1 = bootstrapConfig.AddTablet();
        tablet1->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        tablet1->MutableInfo()->SetTabletID(72075186232723360ULL);
        tablet1->SetAllowDynamicConfiguration(true);
        tablet1->AddNode(runtime.GetNodeId(0));
        FillDummyTabletChannels(tablet1->MutableInfo());

        auto* tablet2 = bootstrapConfig.AddTablet();
        tablet2->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        tablet2->MutableInfo()->SetTabletID(72075186232723361ULL);
        tablet2->SetAllowDynamicConfiguration(true);
        tablet2->AddNode(runtime.GetNodeId(1));
        FillDummyTabletChannels(tablet2->MutableInfo());

        auto configuredBootstrapper = runtime.Register(
            CreateConfiguredTabletBootstrapper(bootstrapConfig), 0);
        Y_UNUSED(configuredBootstrapper);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        auto tabletObserver = runtime.AllocateEdgeActor(0);

        auto pipeClient = runtime.ConnectToPipe(72075186232723360ULL, tabletObserver, 0,
            NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(pipeClient);

        auto connectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(tabletObserver);
        UNIT_ASSERT_VALUES_EQUAL(connectEvent->Get()->Status, NKikimrProto::OK);

    }

    Y_UNIT_TEST(ConfigChangeHandling) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        NKikimrConfig::TBootstrap initialConfig;
        auto* tablet = initialConfig.AddTablet();
        tablet->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        tablet->MutableInfo()->SetTabletID(72075186232723360ULL);
        tablet->SetAllowDynamicConfiguration(true);
        tablet->AddNode(runtime.GetNodeId(0));
        FillDummyTabletChannels(tablet->MutableInfo());

        auto configuredBootstrapper = runtime.Register(
            CreateConfiguredTabletBootstrapper(initialConfig), 0);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        auto tabletObserver = runtime.AllocateEdgeActor(0);
        auto initialPipe = runtime.ConnectToPipe(72075186232723360ULL, tabletObserver, 0,
            NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(initialPipe);

        auto initialConnectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(tabletObserver);
        UNIT_ASSERT_VALUES_EQUAL(initialConnectEvent->Get()->Status, NKikimrProto::OK);

        NKikimrConfig::TBootstrap updatedConfig;
        auto* updatedTablet = updatedConfig.AddTablet();
        updatedTablet->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        updatedTablet->MutableInfo()->SetTabletID(72075186232723360ULL);
        updatedTablet->SetAllowDynamicConfiguration(true);
        updatedTablet->AddNode(runtime.GetNodeId(0));
        updatedTablet->AddNode(runtime.GetNodeId(1));
        FillDummyTabletChannels(updatedTablet->MutableInfo());

        auto configDispatcher = runtime.AllocateEdgeActor(0);
        auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        notification->Record.MutableConfig()->MutableBootstrapConfig()->CopyFrom(updatedConfig);
        notification->Record.SetLocal(true);
        notification->Record.AddItemKinds((ui32)NKikimrConsole::TConfigItem::BootstrapConfigItem);

        runtime.Send(IEventHandle::Create(configuredBootstrapper, configDispatcher, notification.Release(), 0, 1));

        auto responseEvent = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(configDispatcher);
        UNIT_ASSERT(responseEvent);
    }

    Y_UNIT_TEST(FillMissingChannelErasureFromStartupBootstrapConfig) {
        TTestBasicRuntime runtime(1);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);
        bool gotClientDestroyed = false;

        NKikimrConfig::TBootstrap initialConfig;
        AddDummyTablet(initialConfig, runtime, BootstrapperTestTabletId0, {0});

        auto configuredBootstrapper = StartConfiguredBootstrapper(runtime, initialConfig, 0);
        Y_UNUSED(configuredBootstrapper);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        auto clientDestroyedObserver = runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
            if (ev->Get()->TabletId == BootstrapperTestTabletId0) {
                gotClientDestroyed = true;
            }
        });
        Y_UNUSED(clientDestroyedObserver);

        auto initialObserver = runtime.AllocateEdgeActor(0);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, initialObserver, 0);

        NKikimrConfig::TBootstrap updatedConfig;
        auto* updatedTablet = updatedConfig.AddTablet();
        updatedTablet->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        updatedTablet->MutableInfo()->SetTabletID(BootstrapperTestTabletId0);
        updatedTablet->SetAllowDynamicConfiguration(true);
        updatedTablet->AddNode(runtime.GetNodeId(0));
        FillDummyTabletChannelsWithoutErasure(updatedTablet->MutableInfo());

        auto configDispatcher = runtime.AllocateEdgeActor(0);
        auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        notification->Record.MutableConfig()->MutableBootstrapConfig()->CopyFrom(updatedConfig);
        notification->Record.SetLocal(true);
        notification->Record.AddItemKinds((ui32)NKikimrConsole::TConfigItem::BootstrapConfigItem);

        runtime.Send(IEventHandle::Create(configuredBootstrapper, configDispatcher, notification.Release(), 0, 1));

        auto responseEvent = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(configDispatcher);
        UNIT_ASSERT(responseEvent);

        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        UNIT_ASSERT_C(!gotClientDestroyed, "Normalized bootstrap config update must not restart tablet");

        auto observerAfterUpdate = runtime.AllocateEdgeActor(0);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, observerAfterUpdate, 0);
    }

    Y_UNIT_TEST(SkipInvalidTabletUpdateWithIncompleteChannels) {
        TTestBasicRuntime runtime(1);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);
        bool gotClientDestroyed = false;

        NKikimrConfig::TBootstrap initialConfig;
        AddDummyTablet(initialConfig, runtime, BootstrapperTestTabletId0, {0});

        auto configuredBootstrapper = StartConfiguredBootstrapper(runtime, initialConfig, 0);
        Y_UNUSED(configuredBootstrapper);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        auto clientDestroyedObserver = runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
            if (ev->Get()->TabletId == BootstrapperTestTabletId0) {
                gotClientDestroyed = true;
            }
        });
        Y_UNUSED(clientDestroyedObserver);

        auto initialObserver = runtime.AllocateEdgeActor(0);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, initialObserver, 0);

        NKikimrConfig::TBootstrap updatedConfig;
        AddDummyTablet(updatedConfig, runtime, BootstrapperTestTabletId0, {0});

        auto* invalidTablet = updatedConfig.AddTablet();
        invalidTablet->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        invalidTablet->MutableInfo()->SetTabletID(BootstrapperTestTabletId1);
        invalidTablet->SetAllowDynamicConfiguration(true);
        invalidTablet->AddNode(runtime.GetNodeId(0));
        FillDummyTabletChannelsWithoutErasure(invalidTablet->MutableInfo());

        auto configDispatcher = runtime.AllocateEdgeActor(0);
        auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        notification->Record.MutableConfig()->MutableBootstrapConfig()->CopyFrom(updatedConfig);
        notification->Record.SetLocal(true);
        notification->Record.AddItemKinds((ui32)NKikimrConsole::TConfigItem::BootstrapConfigItem);

        runtime.Send(IEventHandle::Create(configuredBootstrapper, configDispatcher, notification.Release(), 0, 1));

        auto responseEvent = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(configDispatcher);
        UNIT_ASSERT(responseEvent);

        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        UNIT_ASSERT_C(!gotClientDestroyed, "Invalid tablet update must not restart existing tablet");

        auto observerAfterUpdate = runtime.AllocateEdgeActor(0);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, observerAfterUpdate, 0);

        auto invalidTabletObserver = runtime.AllocateEdgeActor(0);
        ConnectAndExpectNotOk(runtime, BootstrapperTestTabletId1, invalidTabletObserver, 0);
    }

    Y_UNIT_TEST(NodeListChange) {
        TTestBasicRuntime runtime(3);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        // initial config: tablet allowed only on node 0
        NKikimrConfig::TBootstrap initialConfig;
        auto* tablet = initialConfig.AddTablet();
        tablet->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        tablet->MutableInfo()->SetTabletID(72075186232723360ULL);
        tablet->SetAllowDynamicConfiguration(true);
        tablet->AddNode(runtime.GetNodeId(0));
        FillDummyTabletChannels(tablet->MutableInfo());

        // create configured bootstrappers on all nodes
        auto configuredBootstrapper0 = runtime.Register(CreateConfiguredTabletBootstrapper(initialConfig), 0);
        Y_UNUSED(configuredBootstrapper0);
        auto configuredBootstrapper1 = runtime.Register(CreateConfiguredTabletBootstrapper(initialConfig), 1);
        Y_UNUSED(configuredBootstrapper1);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // verify tablet is available on node 0
        auto tabletObserver = runtime.AllocateEdgeActor(0);
        auto initialPipe = runtime.ConnectToPipe(72075186232723360ULL, tabletObserver, 0,
            NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(initialPipe);

        auto initialConnectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(tabletObserver);
        UNIT_ASSERT_VALUES_EQUAL(initialConnectEvent->Get()->Status, NKikimrProto::OK);

        // updated config: tablet allowed only on node 1
        NKikimrConfig::TBootstrap updatedConfig;
        auto* updatedTablet = updatedConfig.AddTablet();
        updatedTablet->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        updatedTablet->MutableInfo()->SetTabletID(72075186232723360ULL);
        updatedTablet->SetAllowDynamicConfiguration(true);
        updatedTablet->AddNode(runtime.GetNodeId(1)); // Only node 1
        FillDummyTabletChannels(updatedTablet->MutableInfo());

        // send config change notification directly to configured bootstrappers
        // send to configured bootstrapper on node 0
        {
            auto configDispatcher = runtime.AllocateEdgeActor(0);
            auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            notification->Record.MutableConfig()->MutableBootstrapConfig()->CopyFrom(updatedConfig);
            notification->Record.SetLocal(true);
            notification->Record.AddItemKinds((ui32)NKikimrConsole::TConfigItem::BootstrapConfigItem);

            runtime.Send(IEventHandle::Create(configuredBootstrapper0, configDispatcher, notification.Release(), 0, 1));

            auto responseEvent = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(configDispatcher);
            UNIT_ASSERT(responseEvent);
        }

        // send to configured bootstrapper on node 1
        {
            auto configDispatcher = runtime.AllocateEdgeActor(1);
            auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            notification->Record.MutableConfig()->MutableBootstrapConfig()->CopyFrom(updatedConfig);
            notification->Record.SetLocal(true);
            notification->Record.AddItemKinds((ui32)NKikimrConsole::TConfigItem::BootstrapConfigItem);

            runtime.Send(IEventHandle::Create(configuredBootstrapper1, configDispatcher, notification.Release(), 1, 1));

            auto responseEvent = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(configDispatcher);
            UNIT_ASSERT(responseEvent);
        }

        // tablet should disappear from node 0
        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(tabletObserver);

        // tablet should appear on node 1
        auto node1Observer = runtime.AllocateEdgeActor(1);
        auto node1Pipe = runtime.ConnectToPipe(72075186232723360ULL, node1Observer, 1,
            NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(node1Pipe);

        runtime.SimulateSleep(TDuration::MilliSeconds(200));

        auto node1ConnectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(node1Observer);
        UNIT_ASSERT_VALUES_EQUAL(node1ConnectEvent->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST(ComplexConfigChanges) {
        TTestBasicRuntime runtime(4);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        // initial config: tablet only on node 0
        NKikimrConfig::TBootstrap initialConfig;
        auto* tablet = initialConfig.AddTablet();
        tablet->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        tablet->MutableInfo()->SetTabletID(72075186232723361ULL);
        tablet->SetAllowDynamicConfiguration(true);
        tablet->AddNode(runtime.GetNodeId(0));
        FillDummyTabletChannels(tablet->MutableInfo());

        // create configured bootstrappers on all nodes
        auto configuredBootstrapper0 = runtime.Register(
            CreateConfiguredTabletBootstrapper(initialConfig), 0);
        auto configuredBootstrapper1 = runtime.Register(
            CreateConfiguredTabletBootstrapper(initialConfig), 1);
        auto configuredBootstrapper2 = runtime.Register(
            CreateConfiguredTabletBootstrapper(initialConfig), 2);
        auto configuredBootstrapper3 = runtime.Register(
            CreateConfiguredTabletBootstrapper(initialConfig), 3);
        Y_UNUSED(configuredBootstrapper0);
        Y_UNUSED(configuredBootstrapper1);
        Y_UNUSED(configuredBootstrapper2);
        Y_UNUSED(configuredBootstrapper3);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // phase 1: tablet starts on node 0
        auto tabletObserver0 = runtime.AllocateEdgeActor(0);
        auto pipe0 = runtime.ConnectToPipe(72075186232723361ULL, tabletObserver0, 0,
            NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(pipe0);

        auto connectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(tabletObserver0);
        UNIT_ASSERT_VALUES_EQUAL(connectEvent->Get()->Status, NKikimrProto::OK);

        // phase 2: expand to [0,1] - tablet should stay on node 0
        NKikimrConfig::TBootstrap config2;
        auto* tablet2 = config2.AddTablet();
        tablet2->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        tablet2->MutableInfo()->SetTabletID(72075186232723361ULL);
        tablet2->SetAllowDynamicConfiguration(true);
        tablet2->AddNode(runtime.GetNodeId(0));
        tablet2->AddNode(runtime.GetNodeId(1));
        FillDummyTabletChannels(tablet2->MutableInfo());

        SendConfigUpdate(runtime, {configuredBootstrapper0, configuredBootstrapper1}, config2);

        // tablet should still be available on node 0
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // phase 3: change to [1] - tablet migrates to node 1
        NKikimrConfig::TBootstrap config3;
        auto* tablet3 = config3.AddTablet();
        tablet3->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        tablet3->MutableInfo()->SetTabletID(72075186232723361ULL);
        tablet3->SetAllowDynamicConfiguration(true);
        tablet3->AddNode(runtime.GetNodeId(1));
        FillDummyTabletChannels(tablet3->MutableInfo());

        SendConfigUpdate(runtime, {configuredBootstrapper0, configuredBootstrapper1}, config3);

        // tablet disappears from node 0
        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(tabletObserver0);

        // tablet appears on node 1
        auto node1Observer = runtime.AllocateEdgeActor(1);
        auto node1Pipe = runtime.ConnectToPipe(72075186232723361ULL, node1Observer, 1,
            NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(node1Pipe);

        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        auto node1ConnectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(node1Observer);
        UNIT_ASSERT_VALUES_EQUAL(node1ConnectEvent->Get()->Status, NKikimrProto::OK);

        // phase 4: change to [3] - tablet migrates to node 3
        NKikimrConfig::TBootstrap config4;
        auto* tablet4 = config4.AddTablet();
        tablet4->SetType(NKikimrConfig::TBootstrap::TX_DUMMY);
        tablet4->MutableInfo()->SetTabletID(72075186232723361ULL);
        tablet4->SetAllowDynamicConfiguration(true);
        tablet4->AddNode(runtime.GetNodeId(3));
        FillDummyTabletChannels(tablet4->MutableInfo());

        SendConfigUpdate(runtime, {configuredBootstrapper1, configuredBootstrapper3}, config4);

        // tablet disappears from node 1
        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(node1Observer);

        // tablet appears on node 3
        auto node3Observer = runtime.AllocateEdgeActor(3);
        auto node3Pipe = runtime.ConnectToPipe(72075186232723361ULL, node3Observer, 3,
            NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(node3Pipe);

        runtime.SimulateSleep(TDuration::MilliSeconds(200));
        auto node3ConnectEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(node3Observer);
        UNIT_ASSERT_VALUES_EQUAL(node3ConnectEvent->Get()->Status, NKikimrProto::OK);
    }

} // Y_UNIT_TEST_SUITE(ConfiguredTabletBootstrapperTest)

Y_UNIT_TEST_SUITE(BootstrapperControlsTest) {

    Y_UNIT_TEST(IcbDisableLocalBootstrappers) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);
        bool gotClientDestroyed0 = false;
        bool gotClientConnected0 = false;
        bool watchReconnect0 = false;

        // tablet 0 lives on node 0, tablet 1 on node 1
        NKikimrConfig::TBootstrap bootstrapConfig;
        AddDummyTablet(bootstrapConfig, runtime, BootstrapperTestTabletId0, {0});
        AddDummyTablet(bootstrapConfig, runtime, BootstrapperTestTabletId1, {1});
        auto configuredBootstrappers = StartConfiguredBootstrappers(runtime, bootstrapConfig, {0, 1});
        Y_UNUSED(configuredBootstrappers);

        auto clientDestroyedObserver = runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
            if (ev->Get()->TabletId == BootstrapperTestTabletId0) {
                gotClientDestroyed0 = true;
            }
        });
        Y_UNUSED(clientDestroyedObserver);

        auto clientConnectedObserver = runtime.AddObserver<TEvTabletPipe::TEvClientConnected>([&](TEvTabletPipe::TEvClientConnected::TPtr& ev) {
            if (watchReconnect0 && ev->Get()->TabletId == BootstrapperTestTabletId0 && ev->Get()->Status == NKikimrProto::OK) {
                gotClientConnected0 = true;
            }
        });
        Y_UNUSED(clientConnectedObserver);

        Cerr << "Waiting for bootstrapper to start" << Endl;

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        auto observer0 = runtime.AllocateEdgeActor(0);
        Cerr << "Connecting to tablet 0" << Endl;
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, observer0, 0);

        Cerr << "Connecting to tablet 1" << Endl;
        auto observer1 = runtime.AllocateEdgeActor(1);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId1, observer1, 1);

        // disable local bootstrappers on node 0
        auto& icb0 = runtime.GetAppData(0).Icb;
        TControlBoard::SetValue(true, icb0->BootstrapperControls.DisableLocalBootstrappers);

        runtime.WaitFor("tablet 0 pipe to disconnect after ICB disable", [&] {
            return gotClientDestroyed0;
        }, TDuration::Seconds(BootstrapperControlsWaitTimeoutSeconds));

        UNIT_ASSERT_C(gotClientDestroyed0, "Tablet 0 pipe did not disconnect after ICB disable");

        auto destroyedEvent0 = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(observer0);
        Y_UNUSED(destroyedEvent0);
        Cerr << "Receive client destroyed" << Endl;

        auto observer1Check = runtime.AllocateEdgeActor(1);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId1, observer1Check, 1);

        // enable them back and wait for restart
        TControlBoard::SetValue(false, icb0->BootstrapperControls.DisableLocalBootstrappers);
        watchReconnect0 = true;
        gotClientConnected0 = false;

        auto pipe0New = runtime.ConnectToPipe(BootstrapperTestTabletId0, observer0, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(pipe0New);

        runtime.WaitFor("tablet 0 to restart after ICB re-enable", [&] {
            return gotClientConnected0;
        }, TDuration::Seconds(BootstrapperControlsWaitTimeoutSeconds));

        auto connectEvent0New = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(observer0);
        UNIT_ASSERT_VALUES_EQUAL(connectEvent0New->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST(DcbDisableSpecificTablet) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);
        bool gotDestroyed0 = false;

        // both tablets are local to node 0
        NKikimrConfig::TBootstrap bootstrapConfig;
        AddDummyTablet(bootstrapConfig, runtime, BootstrapperTestTabletId0, {0});
        AddDummyTablet(bootstrapConfig, runtime, BootstrapperTestTabletId1, {0});
        auto configuredBootstrapper = StartConfiguredBootstrapper(runtime, bootstrapConfig, 0);
        Y_UNUSED(configuredBootstrapper);

        auto clientDestroyedObserver = runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
            if (ev->Get()->TabletId == BootstrapperTestTabletId0) {
                gotDestroyed0 = true;
            }
        });
        Y_UNUSED(clientDestroyedObserver);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        auto observer0 = runtime.AllocateEdgeActor(0);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, observer0, 0);

        auto observer1 = runtime.AllocateEdgeActor(0);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId1, observer1, 0);

        // disable only tablet 0 via dcb
        auto& dcb = runtime.GetAppData(0).Dcb;
        TString controlName = GetDisableBootstrapperControlName(BootstrapperTestTabletId0);
        TAtomic prevValue;
        dcb->SetValue(controlName, static_cast<TAtomic>(1), prevValue);

        runtime.WaitFor("tablet 0 pipe disconnect after DCB disable", [&] {
            return gotDestroyed0;
        }, TDuration::Seconds(BootstrapperControlsWaitTimeoutSeconds));

        auto destroyedEvent0 = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(observer0);
        Y_UNUSED(destroyedEvent0);

        auto observer1Check = runtime.AllocateEdgeActor(0);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId1, observer1Check, 0);

        // re-enable tablet 0 and wait for reconnect via fresh pipe
        dcb->SetValue(controlName, static_cast<TAtomic>(0), prevValue);

        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, observer0, 0);
    }

    Y_UNIT_TEST(DcbControlPriority) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);
        bool gotDestroyed = false;

        // single local tablet controlled by both dcb and icb
        NKikimrConfig::TBootstrap bootstrapConfig;
        AddDummyTablet(bootstrapConfig, runtime, BootstrapperTestTabletId0, {0});
        auto configuredBootstrapper = StartConfiguredBootstrapper(runtime, bootstrapConfig, 0);
        Y_UNUSED(configuredBootstrapper);

        auto clientDestroyedObserver = runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
            if (ev->Get()->TabletId == BootstrapperTestTabletId0) {
                gotDestroyed = true;
            }
        });
        Y_UNUSED(clientDestroyedObserver);

        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        auto observer = runtime.AllocateEdgeActor(0);
        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, observer, 0);

        auto& dcb = runtime.GetAppData(0).Dcb;
        TString controlName = GetDisableBootstrapperControlName(BootstrapperTestTabletId0);
        TAtomic prevValue;
        dcb->SetValue(controlName, static_cast<TAtomic>(1), prevValue);

        runtime.WaitFor("tablet disconnect after DCB disable in priority test", [&] {
            return gotDestroyed;
        }, TDuration::Seconds(BootstrapperControlsWaitTimeoutSeconds));

        auto destroyedEvent = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientDestroyed>(observer);
        Y_UNUSED(destroyedEvent);

        // icb should keep tablet disabled after dcb is cleared
        auto& icb = runtime.GetAppData(0).Icb;
        TControlBoard::SetValue(true, icb->BootstrapperControls.DisableLocalBootstrappers);

        runtime.SimulateSleep(TDuration::Seconds(BootstrapperControlsWakeupIntervalSeconds + 1));

        dcb->SetValue(controlName, static_cast<TAtomic>(0), prevValue);

        runtime.SimulateSleep(TDuration::Seconds(BootstrapperControlsWakeupIntervalSeconds + 1));

        auto observerCheck = runtime.AllocateEdgeActor(0);
        ConnectAndExpectNotOk(runtime, BootstrapperTestTabletId0, observerCheck, 0);

        // once icb is cleared the tablet may start again
        TControlBoard::SetValue(false, icb->BootstrapperControls.DisableLocalBootstrappers);

        runtime.SimulateSleep(TDuration::Seconds(BootstrapperControlsWakeupIntervalSeconds + 1));

        auto pipeNew = runtime.ConnectToPipe(BootstrapperTestTabletId0, observer, 0, NTabletPipe::TClientRetryPolicy::WithRetries());
        Y_UNUSED(pipeNew);
        auto connectEventNew = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(observer);
        UNIT_ASSERT_VALUES_EQUAL(connectEventNew->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST(IcbDisabledBeforeBootstrapperStart) {
        TTestBasicRuntime runtime(1);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        // icb is set before bootstrapper startup
        auto& icb = runtime.GetAppData(0).Icb;
        TControlBoard::SetValue(true, icb->BootstrapperControls.DisableLocalBootstrappers);

        NKikimrConfig::TBootstrap bootstrapConfig;
        AddDummyTablet(bootstrapConfig, runtime, BootstrapperTestTabletId0, {0});

        auto configuredBootstrapper = StartConfiguredBootstrapper(runtime, bootstrapConfig, 0);
        Y_UNUSED(configuredBootstrapper);

        runtime.SimulateSleep(TDuration::Seconds(BootstrapperControlsWakeupIntervalSeconds + 1));

        auto observer = runtime.AllocateEdgeActor(0);
        ConnectAndExpectNotOk(runtime, BootstrapperTestTabletId0, observer, 0);

        // clearing icb should allow startup
        TControlBoard::SetValue(false, icb->BootstrapperControls.DisableLocalBootstrappers);

        runtime.SimulateSleep(TDuration::Seconds(BootstrapperControlsWakeupIntervalSeconds + 1));

        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, observer, 0);
    }

    Y_UNIT_TEST(DcbDisabledBeforeBootstrapperStart) {
        TTestBasicRuntime runtime(1);
        SetupTabletServices(runtime);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, NActors::NLog::PRI_DEBUG);

        // dcb is preconfigured before bootstrapper startup
        auto& dcb = runtime.GetAppData(0).Dcb;
        TString controlName = GetDisableBootstrapperControlName(BootstrapperTestTabletId0);
        TControlWrapper preconfiguredControl(1);
        UNIT_ASSERT(dcb->RegisterLocalControl(preconfiguredControl, controlName));

        NKikimrConfig::TBootstrap bootstrapConfig;
        AddDummyTablet(bootstrapConfig, runtime, BootstrapperTestTabletId0, {0});

        auto configuredBootstrapper = StartConfiguredBootstrapper(runtime, bootstrapConfig, 0);
        Y_UNUSED(configuredBootstrapper);

        runtime.SimulateSleep(TDuration::Seconds(BootstrapperControlsWakeupIntervalSeconds + 1));

        auto observer = runtime.AllocateEdgeActor(0);
        ConnectAndExpectNotOk(runtime, BootstrapperTestTabletId0, observer, 0);

        // clearing dcb should allow startup
        TAtomic prevValue;
        dcb->SetValue(controlName, static_cast<TAtomic>(0), prevValue);

        runtime.SimulateSleep(TDuration::Seconds(BootstrapperControlsWakeupIntervalSeconds + 1));

        ConnectAndExpectOk(runtime, BootstrapperTestTabletId0, observer, 0);
    }

} // Y_UNIT_TEST_SUITE(BootstrapperControlsTest)

} // namespace NKikimr
