#include "bridge_common.h"
#include "bridge_pile_ops.h"

#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/core/blobstorage/nodewarden/node_warden.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/protos/bridge_storage.pb.h>
#include <ydb/core/sys_view/common/events.h>

#include <map>
#include <set>
#include <tuple>

#include <util/system/type_name.h>

using NBridgeTest::GetBridgedLocation;
using NBridgeTest::QueryStorageConfig;
using NBridgeTest::SwitchBridgePileState;

// a missing reply fails the test at the place it was expected at, rather than by the timeout of the whole test
template<typename TEvent>
TAutoPtr<TEventHandle<TEvent>> WaitReply(TEnvironmentSetup& env, const TActorId& edge, const TString& what) {
    auto ev = env.WaitForEdgeActorEvent<TEvent>(edge, false, env.Runtime->GetClock() + TDuration::Minutes(1));
    UNIT_ASSERT_C(ev, "no reply: " << what);
    return ev;
}

Y_UNIT_TEST_SUITE(BridgeRejoin) {
    Y_UNIT_TEST(PileRestartsBeforeStage2CommitIsStored) {
        using namespace NBridgeTest;
        using TState = NKikimrBridge::TClusterState;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = CreatePoolAndGetGroup(env);
        TDataChecker checker(env);
        checker.Write(groupId);
        SwitchPileState(env, 1, TState::DISCONNECTED);
        checker.Write(groupId);

        bool holdCommit = true;
        bool restarted = false;
        std::set<ui32> blockedNodes;
        std::set<ui32> recoveredProposals;
        std::optional<NKikimrBlobStorage::TStorageConfig> lastCommittedConfig;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (nodeId < 9 || nodeId > 16) {
                return true;
            }
            if (holdCommit && ev->GetTypeRewrite() == NStorage::TEvNodeWardenWriteMetadata::EventType) {
                const auto& record = ev->Get<NStorage::TEvNodeWardenWriteMetadata>()->Record;
                if (record.HasCommittedStorageConfig() && record.HasProposedStorageConfig()
                        && record.GetCommittedStorageConfig().GetClusterState().GetPerPileState(1) == TState::NOT_SYNCHRONIZED_1
                        && record.GetProposedStorageConfig().GetClusterState().GetPerPileState(1) == TState::NOT_SYNCHRONIZED_2) {
                    lastCommittedConfig = record.GetCommittedStorageConfig();
                }
                if (record.HasCommittedStorageConfig() && record.GetCommittedStorageConfig()
                        .GetClusterState().GetPerPileState(1) == TState::NOT_SYNCHRONIZED_2) {
                    blockedNodes.insert(nodeId);
                    return false;
                }
            }
            if (restarted && ev->GetTypeRewrite() == NStorage::TEvNodeWardenReadMetadataResult::EventType) {
                const auto& record = ev->Get<NStorage::TEvNodeWardenReadMetadataResult>()->Record;
                if (record.HasCommittedStorageConfig() && record.HasProposedStorageConfig()
                        && record.GetCommittedStorageConfig().GetClusterState().GetPerPileState(1) == TState::NOT_SYNCHRONIZED_1
                        && record.GetProposedStorageConfig().GetClusterState().GetPerPileState(1) == TState::NOT_SYNCHRONIZED_2) {
                    recoveredProposals.insert(nodeId);
                }
            }
            return true;
        };
        SwitchPileState(env, 1, TState::NOT_SYNCHRONIZED_1);
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(30);
        while (blockedNodes.size() != 8 && env.Runtime->GetClock() < deadline) {
            env.Sim(TDuration::MilliSeconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL_C(blockedNodes.size(), 8, "not all nodes reached the stage-2 commit write");
        for (ui32 nodeId = 9; nodeId <= 16; ++nodeId) {
            env.StopNode(nodeId);
        }

        UNIT_ASSERT(lastCommittedConfig);
        const TActorId connectionChecker = env.Runtime->Register(CreateDistconfBridgeConnectionCheckerActor(
            TBridgePileId::FromPileIndex(0), "pile_1"), 1);
        const TActorId edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        auto checkConnection = [&](const NKikimrBlobStorage::TStorageConfig& peerConfig) {
            NKikimrBlobStorage::TConnectivityPayload payload;
            TBridgePileId::FromPileIndex(1).CopyToProto(&payload,
                &NKikimrBlobStorage::TConnectivityPayload::SetBridgePileId);
            payload.SetBridgePileName("pile_2");
            payload.SetPileListChangeCapable(true);
            payload.SetBridgeFeatureLevel(NStorage::BridgeFeatureLevel);
            payload.MutableStorageConfig()->CopyFrom(peerConfig);
            THashMap<TString, TString> params;
            UNIT_ASSERT(payload.SerializeToString(&params["distconf"]));
            env.Runtime->Send(IEventHandle::New(connectionChecker, edge,
                NActors::NewEvent<TEvInterconnect::TEvCheckIncomingConnection>(9, std::move(params))), 1);
            return WaitReply<TEvInterconnect::TEvCheckIncomingConnectionResult>(env, edge, "bridge handshake after a pile crash");
        };
        const auto response = checkConnection(*lastCommittedConfig);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->ErrorReason.value_or(TString()), "peer cluster state is obsolete");
        bool sentConfig = false;
        for (const auto& [key, value] : response->Get()->ParamsToSend) {
            NKikimrBlobStorage::TConnectivityPayload reply;
            UNIT_ASSERT(reply.ParseFromString(value));
            sentConfig |= reply.HasStorageConfig()
                && reply.GetStorageConfig().GetClusterState().GetPerPileState(1) == TState::NOT_SYNCHRONIZED_2;
        }
        UNIT_ASSERT_C(sentConfig, "the returning pile did not receive the current configuration");

        auto diverged = *lastCommittedConfig;
        diverged.MutableClusterState()->SetGuid(diverged.GetClusterState().GetGuid() + 1);
        NStorage::TDistributedConfigKeeper::UpdateFingerprint(&diverged);
        const auto rejected = checkConnection(diverged);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->ErrorReason.value_or(TString()), "cluster state history has been diverged");

        holdCommit = false;
        restarted = true;
        for (ui32 nodeId = 9; nodeId <= 16; ++nodeId) {
            env.StartNode(nodeId);
        }
        WaitForPileState(env, 1, TState::SYNCHRONIZED);
        UNIT_ASSERT_C(!recoveredProposals.empty(), "restart did not exercise a stored proposal without its commit");
        checker.CheckAll();
        checker.Write(groupId);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(TwoDisconnectedPilesRecoverData) {
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        env.CreatePool();
        const ui32 groupId = env.GetGroups().front();
        auto& runtime = env.Runtime;
        ui32 configErrors = 0;
        bool holdSyncers = false;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldSyncers;
        THashSet<TGroupId> heldTargets;
        std::optional<TGroupId> injectErrorTarget;
        runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRootResult::EventType) {
                const auto& record = event->Get<NStorage::TEvNodeConfigInvokeOnRootResult>()->Record;
                if (record.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                    // A tight retry loop can prevent simulated timeouts from firing.
                    UNIT_ASSERT_C(++configErrors < 1000, record.DebugString());
                }
            }
            if (holdSyncers && event->GetTypeRewrite() == NStorage::TEvNodeWardenNotifySyncerFinished::EventType &&
                    event->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->BridgeProxyGroupId.GetRawId() == groupId) {
                // Keep sync stages from advancing, so the counters can be checked mid-sync.
                heldTargets.insert(event->Get<NStorage::TEvNodeWardenNotifySyncerFinished>()->TargetGroupId);
                heldSyncers.emplace_back(nodeId, std::move(event));
                return false;
            }
            if (injectErrorTarget && event->GetTypeRewrite() == TEvBlobStorage::TEvControllerUpdateSyncerState::EventType) {
                // NodeWarden reports only its current syncer, so BSC accepts this error
                for (auto& syncer : *event->Get<TEvBlobStorage::TEvControllerUpdateSyncerState>()->Record.MutableSyncers()) {
                    if (syncer.GetTargetGroupId() == injectErrorTarget->GetRawId() && syncer.GetFinished() &&
                            !syncer.HasErrorReason()) {
                        syncer.SetErrorReason("injected by test");
                        injectErrorTarget.reset();
                    }
                }
            }
            return true;
        };
        const auto sender = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        auto groupRequest = std::make_unique<TEvBlobStorage::TEvControllerGetGroup>();
        groupRequest->Record.AddGroupIDs(groupId);
        runtime->SendToPipe(env.TabletId, sender, groupRequest.release(), Max<ui64>(),
            TTestActorSystem::GetPipeConfigWithRetries());
        auto groupResponse = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(sender, false,
            runtime->GetClock() + TDuration::Seconds(30));
        UNIT_ASSERT_C(groupResponse, "Timed out waiting for bridge group configuration");
        std::vector<TGroupId> pileGroups;
        for (const auto& group : groupResponse->Get()->Record.GetServiceSet().GetGroups()) {
            if (group.GetGroupID() == groupId) {
                for (const auto& pile : group.GetBridgeGroupState().GetPile()) {
                    pileGroups.push_back(TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId));
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL_C(pileGroups.size(), 3, groupResponse->Get()->Record.DebugString());

        std::vector<std::pair<TLogoBlobID, TString>> blobs;
        auto put = [&](TString data) {
            const TLogoBlobID id(100500, 1, blobs.size() + 1, 0, data.size(), 0);
            runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data,
                    runtime->GetClock() + TDuration::Seconds(30)));
            });
            auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false,
                runtime->GetClock() + TDuration::Seconds(30));
            UNIT_ASSERT_C(response, "Timed out waiting for Put");
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, NKikimrProto::OK);
            blobs.emplace_back(id, std::move(data));
        };
        auto checkData = [&](ui32 readGroupId, ui32 nodeId, bool rejoined = true) {
            runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), sender,
                new TEvNodeWardenQueryGroupInfo(readGroupId)), 1);
            auto info = env.WaitForEdgeActorEvent<TEvNodeWardenGroupInfo>(sender, false,
                runtime->GetClock() + TDuration::Seconds(30));
            UNIT_ASSERT_C(info, "Timed out waiting for the pile group configuration");
            UNIT_ASSERT_C(info->Get()->Record.HasGroup(), info->Get()->Record.DebugString());
            const auto generation = info->Get()->Record.GetGroup().GetGroupGeneration();
            for (const auto& [id, data] : blobs) {
                runtime->WrapInActorContext(sender, [&] {
                    auto *request = NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0,
                        runtime->GetClock() + TDuration::Seconds(30), NKikimrBlobStorage::FastRead);
                    request->ForceGroupGeneration = generation;
                    SendToBSProxy(sender, readGroupId, request);
                });
                auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, false,
                    runtime->GetClock() + TDuration::Seconds(30));
                UNIT_ASSERT_C(response, "Timed out waiting for Get");
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->ResponseSz, 1);
                if (rejoined || id.Step() <= 2) {
                    UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Status, NKikimrProto::OK);
                    UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Buffer.ConvertToString(), data);
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Status, NKikimrProto::NODATA);
                }
            }
        };
        auto pileCounters = [&](const TString& pile) {
            const auto counters = GetServiceCounters(runtime->GetNode(env.Settings.ControllerNodeId)->AppData->Counters,
                "bridge")->GetSubgroup("subsystem", "bsc")->FindSubgroup("pile", pile);
            UNIT_ASSERT_C(counters, pile);
            return counters;
        };
        auto poolCounters = [&](const TString& pile, const TString& pool) {
            auto counters = pileCounters(pile)->FindSubgroup("database", pool);
            counters = counters ? counters->FindSubgroup("storagePool", pool) : nullptr;
            UNIT_ASSERT_C(counters, pile << ' ' << pool);
            return counters;
        };
        auto groupsInStage = [](const auto& counters, const TString& stage) {
            return counters->GetSubgroup("stage", stage)->GetCounter("GroupsInStage")->Val();
        };
        auto pileInState = [&](const TString& pile, const TString& state) {
            return pileCounters(pile)->GetSubgroup("state", state)->GetCounter("PileInState")->Val();
        };
        const std::array<TString, 2> rejoiningPiles{"pile_2", "pile_3"};

        put("before disconnect");
        put(TString(128_KB, 'a'));
        SwitchBridgePileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        SwitchBridgePileState(env, 2, NKikimrBridge::TClusterState::DISCONNECTED);
        // The root's acknowledgement can precede propagation to the local bridge proxy.
        runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(1), sender,
            NActors::NewEvent<TEvNodeWardenQueryStorageConfig>(true)), 1);
        const auto disconnectDeadline = runtime->GetClock() + TDuration::Seconds(30);
        for (;;) {
            auto response = env.WaitForEdgeActorEvent<TEvNodeWardenStorageConfig>(sender, false, disconnectDeadline);
            UNIT_ASSERT_C(response, "Timed out waiting for the local disconnected state");
            const auto& state = response->Get()->Config->GetClusterState();
            if (state.GetPerPileState(1) == NKikimrBridge::TClusterState::DISCONNECTED &&
                    state.GetPerPileState(2) == NKikimrBridge::TClusterState::DISCONNECTED) {
                break;
            }
        }
        runtime->Send(IEventHandle::New(TEvents::TSystem::Unsubscribe, 0,
            MakeBlobStorageNodeWardenID(1), sender, nullptr, 0), 1);
        put("while two piles are disconnected");
        put(TString(128_KB, 'b'));
        checkData(pileGroups[0].GetRawId(), 1);
        for (size_t i = 1; i < pileGroups.size(); ++i) {
            checkData(pileGroups[i].GetRawId(), 1 + 8 * i, false);
        }

        holdSyncers = true;
        SwitchBridgePileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        SwitchBridgePileState(env, 2, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        const auto holdDeadline = runtime->GetClock() + TDuration::Minutes(1);
        while (!heldTargets.contains(pileGroups[1]) || !heldTargets.contains(pileGroups[2])) {
            UNIT_ASSERT_C(runtime->GetClock() < holdDeadline, "Syncers of the rejoining piles did not finish a stage");
            env.Sim(TDuration::Seconds(1));
        }
        env.Sim(TDuration::Seconds(6)); // BSC refreshes the counters every 5 s
        const auto numGroups = groupsInStage(poolCounters("pile_1", env.StoragePoolName), "SYNCED");
        UNIT_ASSERT_VALUES_EQUAL(numGroups, 1);
        const auto logicalGroups = GetServiceCounters(runtime->GetNode(env.Settings.ControllerNodeId)->AppData->Counters,
            "bridge")->GetSubgroup("subsystem", "bsc")->GetSubgroup("database", env.StoragePoolName)
            ->GetSubgroup("storagePool", env.StoragePoolName)->FindCounter("LogicalGroupsAssigned");
        UNIT_ASSERT(logicalGroups);
        UNIT_ASSERT_VALUES_EQUAL(logicalGroups->Val(), 1);
        for (const auto& pile : rejoiningPiles) {
            const auto counters = poolCounters(pile, env.StoragePoolName);
            UNIT_ASSERT_GT(groupsInStage(counters, "BLOCKS"), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("SyncersRunning")->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(pileCounters(pile)->GetCounter("UnsyncedBSC")->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(pileInState(pile, "NOT_SYNCHRONIZED_2"), 1);
        }
        // Sample the held stage, including incomplete reports; do not wait for REPLICATING to disappear.
        std::array<ui32, 2> maxReplicating = {};
        const auto vslotDeadline = runtime->GetClock() + TDuration::Seconds(30);
        for (;;) {
            runtime->SendToPipe(env.TabletId, sender, new NSysView::TEvSysView::TEvGetVSlotsRequest(),
                Max<ui64>(), TTestActorSystem::GetPipeConfigWithRetries());
            auto response = env.WaitForEdgeActorEvent<NSysView::TEvSysView::TEvGetVSlotsResponse>(sender, false,
                vslotDeadline);
            UNIT_ASSERT_C(response, "Timed out waiting for rejoining VSlot reports");
            bool complete = true;
            for (size_t i = 1; i < pileGroups.size(); ++i) {
                std::set<std::tuple<ui32, ui32, ui32>> slots;
                std::map<TString, ui32> statuses;
                ui32 missingStatus = 0;
                for (const auto& entry : response->Get()->Record.GetEntries()) {
                    const auto& info = entry.GetInfo();
                    if (info.GetGroupId() != pileGroups[i].GetRawId()) {
                        continue;
                    }
                    UNIT_ASSERT_C(info.HasFailRealm() && info.HasFailDomain() && info.HasVDisk(), entry.DebugString());
                    UNIT_ASSERT_C(slots.emplace(info.GetFailRealm(), info.GetFailDomain(), info.GetVDisk()).second,
                        "Duplicate rejoining VDisk: " << entry.DebugString());
                    if (!info.HasStatusV2() || info.GetStatusV2().empty()) {
                        ++missingStatus;
                    } else {
                        const auto& status = info.GetStatusV2();
                        UNIT_ASSERT_C(status == "READY" || status == "INIT_PENDING" || status == "REPLICATING",
                            "Unexpected status in healthy rejoin: " << entry.DebugString());
                        ++statuses[status];
                    }
                }
                UNIT_ASSERT_C(slots.size() <= 8, "Too many slots for rejoining part " << pileGroups[i]);
                complete &= slots.size() == 8 && missingStatus == 0;
                const ui32 replicating = statuses["REPLICATING"];
                maxReplicating[i - 1] = Max(maxReplicating[i - 1], replicating);
                Cerr << "Held stage-2 part " << pileGroups[i] << " at " << runtime->GetClock()
                    << ": slots=" << slots.size() << "/8 missing_status=" << missingStatus;
                for (const auto& [status, count] : statuses) {
                    Cerr << ' ' << status << '=' << count;
                }
                Cerr << " replication_alone_makes_selfcheck_red=" << (replicating > 2) << Endl;
            }
            if (complete) {
                break;
            }
            UNIT_ASSERT_C(runtime->GetClock() < vslotDeadline, "Incomplete rejoining VSlot status coverage");
            env.Sim(TDuration::Seconds(1));
        }
        holdSyncers = false;
        // Fail the next stage of one target: SyncErrors must count it, and BSC must restart the stage.
        injectErrorTarget = pileGroups[1];
        for (auto& [nodeId, event] : heldSyncers) {
            runtime->Send(event.release(), nodeId);
        }
        heldSyncers.clear();

        const auto deadline = runtime->GetClock() + TDuration::Minutes(5);
        for (;;) {
            auto config = QueryStorageConfig(env, 1, runtime->GetClock() + TDuration::Seconds(30));
            const auto& state = config.GetClusterState();
            if (state.GetPerPileState(1) == NKikimrBridge::TClusterState::SYNCHRONIZED &&
                    state.GetPerPileState(2) == NKikimrBridge::TClusterState::SYNCHRONIZED) {
                UNIT_ASSERT_VALUES_EQUAL(config.GetClusterStateDetails().PileSyncStateSize(), 0);
                break;
            }
            UNIT_ASSERT_C(runtime->GetClock() < deadline, config.GetClusterStateDetails().DebugString()
                + state.DebugString());
            env.Sim(TDuration::Seconds(1));
        }
        env.Sim(TDuration::Seconds(6));
        UNIT_ASSERT_VALUES_EQUAL(logicalGroups->Val(), 0);
        for (const auto& pile : rejoiningPiles) {
            const auto counters = poolCounters(pile, env.StoragePoolName);
            UNIT_ASSERT_VALUES_EQUAL(groupsInStage(counters, "SYNCED"), numGroups);
            UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("SyncersRunning")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("SyncBytesDone")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("SyncBytesTotal")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(pileCounters(pile)->GetCounter("UnsyncedBSC")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(pileInState(pile, "SYNCHRONIZED"), 1);
            UNIT_ASSERT_GT(groupsInStage(poolCounters(pile, "static"), "SYNCED"), 0);
        }
        // Other errors come from generation races of the two rejoining piles, so only the injected one is certain.
        UNIT_ASSERT_C(!injectErrorTarget, "No stage finished after the error injection was armed");
        UNIT_ASSERT_GE(poolCounters("pile_2", env.StoragePoolName)->GetCounter("SyncErrors", true)->Val(), 1);
        // Read the underlying groups directly: the bridge proxy must not mask missing copies.
        for (size_t i = 0; i < pileGroups.size(); ++i) {
            checkData(pileGroups[i].GetRawId(), 1 + 8 * i);
        }
        for (size_t i = 0; i < maxReplicating.size(); ++i) {
            UNIT_ASSERT_C(maxReplicating[i] <= 2, "Healthy stage-2 rejoin produced " << maxReplicating[i]
                << " REPLICATING VDisks in part " << pileGroups[i + 1]
                << "; SelfCheck would report RED for this block-4-2 part");
        }
    }


    // the syncer failing at once is started again after a while only, rather than over and over in a loop of BSC and
    // NodeWarden; once the reason is gone, the pile gets synced
    Y_UNIT_TEST(FailingSyncerRestartedWithBackoff) {
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        const ui32 groupId = NBridgeTest::CreatePoolAndGetGroup(env);
        const auto pileGroups = NBridgeTest::GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);
        const ui32 targetGroupId = pileGroups[1];
        auto groupMetrics = [&](const TString& phase) {
            Cerr << "*** querying fault metrics " << phase << Endl;
            const auto info = NBridgeTest::QueryGroupSystemView(env, targetGroupId);
            UNIT_ASSERT_C(info.HasBridgeSyncStatus(), phase);
            Cerr << "*** fault metrics " << phase << " at " << env.Runtime->GetClock()
                << " stage=" << info.GetBridgeSyncStage()
                << " running=" << info.GetBridgeSyncRunning()
                << " bytes_per_second=" << info.GetBridgeSyncCopyBytesPerSecond()
                << " last_progress=" << (info.HasBridgeSyncLastProgressTimestamp()
                    ? ToString(info.GetBridgeSyncLastProgressTimestamp()) : "unknown")
                << " error_count=" << info.GetBridgeSyncErrorCount()
                << " last_error_at=" << info.GetBridgeSyncLastErrorTimestamp()
                << " last_error=" << info.GetBridgeSyncLastError() << Endl;
            return info;
        };
        UNIT_ASSERT(groupMetrics("initial").GetBridgeSyncStatus() == NKikimrBridge::SYNCED);
        NBridgeTest::TDataChecker checker(env);
        checker.Write(groupId);
        NBridgeTest::SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10));
        UNIT_ASSERT(groupMetrics("disconnected").GetBridgeSyncStatus() == NKikimrBridge::UNKNOWN);
        checker.Write(groupId);

        // every assimilation the syncers make fails, and so do the syncers
        bool failing = true;
        THashMap<TGroupId, ui32> failures; // by target group
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (failing && ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult && ev->HasEvent()) {
                if (IActor *actor = env.Runtime->GetActor(ev->GetRecipientRewrite()); actor &&
                        TypeName(*actor).Contains("TSyncerActor")) {
                    ev->Get<TEvBlobStorage::TEvAssimilateResult>()->Status = NKikimrProto::ERROR;
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenNotifySyncerFinished && ev->HasEvent()) {
                if (const auto *msg = ev->Get<NStorage::TEvNodeWardenNotifySyncerFinished>(); msg->ErrorReason) {
                    ++failures[msg->TargetGroupId];
                }
            }
            return true;
        };
        NBridgeTest::SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(!failures.empty());
        for (const auto& [targetGroupId, num] : failures) {
            // the backoff from 100 ms to 30 s allows about ten attempts a minute
            UNIT_ASSERT_C(num <= 15, "TargetGroupId# " << targetGroupId << " failures# " << num);
        }
        auto failed = groupMetrics("failing");
        NBridgeTest::WaitUntil(env, [&] {
            if (failed.GetBridgeSyncRunning()) {
                failed = groupMetrics("waiting for retry backoff");
            }
            return !failed.GetBridgeSyncRunning();
        }, "failed syncer waiting for retry");
        UNIT_ASSERT(failed.GetBridgeSyncStatus() == NKikimrBridge::PENDING);
        UNIT_ASSERT_VALUES_EQUAL(failed.GetBridgeSyncStage(), "BLOCKS");
        UNIT_ASSERT(failed.GetBridgeSyncLastError().Contains("TEvAssimilate failed"));
        UNIT_ASSERT_GT(failed.GetBridgeSyncErrorCount(), 0);
        UNIT_ASSERT_GT(failed.GetBridgeSyncLastErrorTimestamp(), 0);
        UNIT_ASSERT(!failed.HasBridgeSyncLastProgressTimestamp());
        UNIT_ASSERT_VALUES_EQUAL(failed.GetBridgeSyncCopyBytesPerSecond(), 0);

        env.Sim(TDuration::Seconds(30));
        const auto retried = groupMetrics("retrying");
        UNIT_ASSERT_GT(retried.GetBridgeSyncErrorCount(), failed.GetBridgeSyncErrorCount());
        UNIT_ASSERT_GT(retried.GetBridgeSyncLastErrorTimestamp(), failed.GetBridgeSyncLastErrorTimestamp());
        UNIT_ASSERT(!retried.HasBridgeSyncLastProgressTimestamp());
        UNIT_ASSERT_VALUES_EQUAL(retried.GetBridgeSyncCopyBytesPerSecond(), 0);

        failing = false;
        NBridgeTest::WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        const auto recovered = groupMetrics("recovered");
        UNIT_ASSERT(recovered.GetBridgeSyncStatus() == NKikimrBridge::SYNCED);
        UNIT_ASSERT_VALUES_EQUAL(recovered.GetBridgeSyncStage(), "SYNCED");
        UNIT_ASSERT(recovered.GetBridgeSyncLastError().empty());
        UNIT_ASSERT_VALUES_EQUAL(recovered.GetBridgeSyncErrorCount(), 0);
        UNIT_ASSERT(recovered.HasBridgeSyncLastProgressTimestamp());
        UNIT_ASSERT_GT(recovered.GetBridgeSyncLastProgressTimestamp(), retried.GetBridgeSyncLastErrorTimestamp());
        env.Runtime->FilterFunction = {};
        checker.CheckAll();
        NBridgeTest::CheckPileData(env, checker, 1, 9);
    }

    // BSC tells how much is left to copy into the pile getting back: before the data stage, from the scan of the
    // stage before it, which is kept over BSC restarts; then from the scan of the data stage itself; and the copy
    // rate once the data has been copied
    Y_UNIT_TEST(RemainingBytesToCopy) {
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        auto& runtime = env.Runtime;
        const ui32 groupId = NBridgeTest::CreatePoolAndGetGroup(env);
        const auto pileGroups = NBridgeTest::GetPileGroups(env, groupId);
        UNIT_ASSERT_VALUES_EQUAL(pileGroups.size(), 2);
        const TGroupId target = TGroupId::FromValue(pileGroups[1]);
        constexpr ui64 tabletId = 100500;

        auto mark = [&](const TString& what) {
            Cerr << "*** " << runtime->GetClock() << ' ' << what << Endl;
        };

        const auto sender = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        ui32 step = 0;
        auto put = [&](ui32 size) {
            const TLogoBlobID id(tabletId, 1, ++step, 0, size, 0);
            runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, groupId, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, TString(size, 'x'), TInstant::Max()));
            });
            const auto res = WaitReply<TEvBlobStorage::TEvPutResult>(env, sender, TStringBuilder() << "put " << id);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            return id;
        };
        const TLogoBlobID checkedId = put(1000);
        put(100_KB);
        mark("disconnecting");
        NBridgeTest::SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        NBridgeTest::WaitForPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        env.Sim(TDuration::Seconds(10)); // let the bridge proxy learn the state
        mark("writing while disconnected");
        ui64 expected = 0;
        for (ui32 size : {ui32(200_KB), 3000u}) {
            expected += put(size).BlobSize();
        }
        const TLogoBlobID keptId = put(10_KB); // it is going to get a Keep flag in the target before its data
        expected += keptId.BlobSize();

        auto targetStage = [&] {
            const auto info = NBridgeTest::GetGroupInfo(env, groupId);
            return std::make_tuple(info.GetBridgeGroupState().GetPile(1).GetStage(), info.GetGroupGeneration());
        };
        auto groupSysView = [&] {
            const auto info = NBridgeTest::QueryGroupSystemView(env, target.GetRawId());
            mark(TStringBuilder() << "metrics stage=" << info.GetBridgeSyncStage()
                << " remaining=" << (info.HasBridgeSyncRemainingBytes() ? ToString(info.GetBridgeSyncRemainingBytes()) : "unknown")
                << " complete=" << info.GetBridgeSyncRemainingBytesComplete()
                << " bytes_per_second=" << info.GetBridgeSyncCopyBytesPerSecond()
                << " running=" << info.GetBridgeSyncRunning()
                << " last_progress_us=" << info.GetBridgeSyncLastProgressTimestamp());
            return info;
        };
        auto poolCounter = [&](const TString& name) {
            env.Sim(TDuration::Seconds(6)); // BSC refreshes the counters every 5 s
            auto counters = GetServiceCounters(runtime->GetNode(env.Settings.ControllerNodeId)->AppData->Counters,
                "bridge")->GetSubgroup("subsystem", "bsc")->FindSubgroup("pile", "pile_2");
            counters = counters ? counters->FindSubgroup("database", env.StoragePoolName) : nullptr;
            counters = counters ? counters->FindSubgroup("storagePool", env.StoragePoolName) : nullptr;
            UNIT_ASSERT(counters);
            return counters->GetCounter(name, name == "SyncBytesCopied")->Val();
        };
        auto checkRemaining = [&](ui64 bytes) {
            const auto info = groupSysView();
            UNIT_ASSERT(info.HasBridgeSyncStatus());
            UNIT_ASSERT(info.GetBridgeSyncStatus() == NKikimrBridge::SYNCING);
            UNIT_ASSERT_VALUES_EQUAL(info.GetBridgeSyncStage(), "WRITE_KEEP_BARRIER_DONOTKEEP_DATA");
            UNIT_ASSERT_C(info.HasBridgeSyncRemainingBytes(), info.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(info.GetBridgeSyncRemainingBytes(), bytes);
            UNIT_ASSERT(info.GetBridgeSyncRemainingBytesComplete());
            UNIT_ASSERT_VALUES_EQUAL(poolCounter("SyncBytesRemaining"), bytes);
            UNIT_ASSERT_VALUES_EQUAL(poolCounter("SyncGroupsNotEstimated"), 0);
            return info;
        };
        auto databaseMetrics = [&](bool complete = true) {
            NKikimrBridge::TStorageQuery query;
            query.SetView(NKikimrBridge::TStorageQuery::DATABASES);
            query.SetGroupByStoragePool(true);
            query.SetStoragePool(env.StoragePoolName);
            query.SetPileName("pile_2");
            query.SetIncludeSyncMetrics(true);
            const auto report = NBridgeTest::QueryStorageDiagnostics(env, query);
            UNIT_ASSERT_C(report.GetStatus() == Ydb::StatusIds::SUCCESS, report.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(report.GetDatabases().databases_size(), 1);
            const auto& row = report.GetDatabases().databases(0);
            UNIT_ASSERT_VALUES_EQUAL(row.pile_name(), "pile_2");
            UNIT_ASSERT_VALUES_EQUAL(row.storage_pools_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(row.storage_pools(0).name(), env.StoragePoolName);
            UNIT_ASSERT_VALUES_EQUAL(row.groups().syncing(), 1);
            UNIT_ASSERT(row.has_remaining_bytes());
            UNIT_ASSERT(row.has_remaining_bytes_complete());
            UNIT_ASSERT_VALUES_EQUAL(row.remaining_bytes_complete(), complete);
            UNIT_ASSERT(row.has_copy_bytes_per_second());
            return row;
        };

        // syncers of the target finishing their stages successfully are held, so that stages advance one at a time;
        // the syncer of the data stage can't read the target, so the estimate is all BSC has; the data copied is held
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldFinishes;
        const TActorId targetProxyId = MakeBlobStorageProxyID(target);
        bool holdAssimilation = false;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldAssimilation;
        bool holdTargetCheck = false;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldTargetChecks;
        bool holdPuts = true;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> heldPuts;
        std::optional<NKikimrBlobStorage::TEvControllerUpdateSyncerState::TSyncer> lastTargetProgress;
        TActorId progressSender;
        TActorId progressRecipient;
        THashSet<const IEventHandle*> released; // the events released pass the filter once more
        auto filter = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (released.erase(ev.get())) {
                return true;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerUpdateSyncerState) {
                // Remote reports may still be serialized; Get() loads the typed protobuf event.
                for (const auto& progress : ev->Get<TEvBlobStorage::TEvControllerUpdateSyncerState>()->Record.GetSyncers()) {
                    if (progress.GetTargetGroupId() == target.GetRawId() && !progress.GetFinished()) {
                        if (!lastTargetProgress || lastTargetProgress->GetBridgeProxyGroupGeneration() !=
                                progress.GetBridgeProxyGroupGeneration()) {
                            lastTargetProgress = progress;
                        } else {
                            lastTargetProgress->MergeFrom(progress);
                        }
                        progressSender = ev->Sender;
                        progressRecipient = ev->GetRecipientRewrite();
                    }
                }
            } else if (!ev->HasEvent()) {
                return true;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvNodeWardenNotifySyncerFinished) {
                if (const auto *msg = ev->Get<NStorage::TEvNodeWardenNotifySyncerFinished>();
                        msg->TargetGroupId == target && !msg->ErrorReason) {
                    heldFinishes.emplace_back(nodeId, std::move(ev));
                    return false;
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilate && holdAssimilation &&
                    ev->Recipient == targetProxyId) {
                heldAssimilation.emplace_back(nodeId, std::move(ev));
                return false;
            } else if (holdTargetCheck && ev->GetTypeRewrite() == TEvBlobStorage::EvAssimilateResult) {
                for (auto& blob : ev->Get<TEvBlobStorage::TEvAssimilateResult>()->Blobs) {
                    if (blob.Id == checkedId) {
                        blob.Complete = false; // the syncer checks only such blobs
                    }
                }
            } else if (holdTargetCheck && ev->GetTypeRewrite() == TEvBlobStorage::EvGetResult) {
                auto* msg = ev->Get<TEvBlobStorage::TEvGetResult>();
                if (msg->GroupId == target.GetRawId() && msg->Status == NKikimrProto::OK) {
                    for (ui32 i = 0; i < msg->ResponseSz; ++i) {
                        auto& result = msg->Responses[i];
                        if (result.Id == checkedId && result.Status == NKikimrProto::OK) {
                            result.Status = NKikimrProto::NODATA;
                            heldTargetChecks.emplace_back(nodeId, std::move(ev));
                            return false;
                        }
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvPut && holdPuts) {
                if (const auto *msg = ev->Get<TEvBlobStorage::TEvPut>();
                        msg->WriteSource == TWriteSource::SyncerMergePut && msg->Id.TabletID() == tabletId) {
                    heldPuts.emplace_back(nodeId, std::move(ev));
                    return false;
                }
            }
            return true;
        };
        runtime->FilterFunction = filter;
        auto releaseOne = [&](auto& item) {
            auto& [nodeId, ev] = item;
            released.insert(ev.get());
            runtime->Send(ev.release(), nodeId);
        };
        auto release = [&](auto& held) {
            for (auto& item : std::exchange(held, {})) {
                releaseOne(item);
            }
        };

        mark("rejoining");
        NBridgeTest::SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        bool keepIssued = false;
        for (;;) {
            NBridgeTest::WaitUntil(env, [&] { return !heldFinishes.empty(); }, "a stage of the target finished",
                TDuration::Seconds(1), 120);
            const auto [stage, generation] = targetStage();
            mark(TStringBuilder() << "stage finished " << NKikimrBridge::TGroupState::EStage_Name(stage)
                << " generation " << generation);
            if (stage == NKikimrBridge::TGroupState::WRITE_KEEP) {
                // the target gets the Keep flag now, while the data stays in the source only: the scan of the next
                // stage finds a record of the blob in the target, but with no data in it
                runtime->WrapInActorContext(sender, [&] {
                    SendToBSProxy(sender, groupId, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(tabletId, 1, 1, 0, false, 0, 0,
                        new TVector<TLogoBlobID>(1, keptId), nullptr, TInstant::Max(), false));
                });
                const auto res = WaitReply<TEvBlobStorage::TEvCollectGarbageResult>(env, sender, "keep");
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);

                // blobs only, nothing of blocks and barriers
                auto *request = NActors::NewEvent<TEvBlobStorage::TEvAssimilate>(ui64(0), std::make_tuple(ui64(0), ui8(0)),
                    std::nullopt, true, true);
                request->ForceGroupGeneration = NBridgeTest::GetNodeGroupGeneration(env, target.GetRawId(), 9);
                const TActorId edge = runtime->AllocateEdgeActor(9, __FILE__, __LINE__);
                runtime->WrapInActorContext(edge, [&] {
                    SendToBSProxy(edge, target.GetRawId(), request);
                });
                const auto assimilatedEv = WaitReply<TEvBlobStorage::TEvAssimilateResult>(env, edge,
                    "assimilation of the target");
                const auto *assimilated = assimilatedEv->Get();
                UNIT_ASSERT_VALUES_EQUAL(assimilated->Status, NKikimrProto::OK);
                std::map<TLogoBlobID, bool> hasData;
                for (const auto& blob : assimilated->Blobs) {
                    hasData.emplace(blob.Id, blob.HasData);
                }
                UNIT_ASSERT_VALUES_EQUAL(hasData.size(), 3); // the two blobs written before the pile went away
                UNIT_ASSERT(hasData.contains(keptId));
                for (const auto& [id, data] : hasData) {
                    UNIT_ASSERT_VALUES_EQUAL_C(data, id != keptId, id);
                }
                keepIssued = true;
            } else if (stage == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP) {
                holdAssimilation = true;
                release(heldFinishes);
                break;
            }
            release(heldFinishes);
        }
        UNIT_ASSERT(keepIssued);
        mark("waiting for the data stage");
        NBridgeTest::WaitUntil(env, [&] {
            return std::get<0>(targetStage()) == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA;
        }, "the data stage", TDuration::Seconds(1), 60);

        // the syncer of the data stage hasn't scanned anything, so this is the estimate from the scan of the previous
        // stage
        NBridgeTest::WaitUntil(env, [&] { return !heldAssimilation.empty(); }, "the syncer of the data stage",
            TDuration::Seconds(1), 60);
        mark("checking the estimate");
        const auto beforeRestart = checkRemaining(expected);
        UNIT_ASSERT(beforeRestart.HasBridgeSyncLastProgressTimestamp());
        const ui64 stageProgress = beforeRestart.GetBridgeSyncLastProgressTimestamp();
        env.Sim(TDuration::Seconds(20));
        UNIT_ASSERT_VALUES_EQUAL(checkRemaining(expected).GetBridgeSyncLastProgressTimestamp(), stageProgress);
        mark("restarting BSC");
        env.RebootTablet(env.TabletId);
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT(!checkRemaining(expected).HasBridgeSyncLastProgressTimestamp());
        UNIT_ASSERT(heldPuts.empty());

        // the syncer of the data stage finds the same with its own scan
        mark("scanning");
        holdAssimilation = false;
        holdTargetCheck = true;
        release(heldAssimilation);
        NBridgeTest::WaitUntil(env, [&] {
            return !heldTargetChecks.empty() && lastTargetProgress && lastTargetProgress->GetBlobsTotal() >= step;
        }, "target check after the blob index scan", TDuration::Seconds(1), 120);
        auto sendProgress = [&](const auto& progress) {
            auto update = std::make_unique<TEvBlobStorage::TEvControllerUpdateSyncerState>();
            update->Record.AddSyncers()->CopyFrom(progress);
            runtime->Send(IEventHandle::New(progressRecipient, progressSender, update.release()),
                env.Settings.ControllerNodeId);
        };
        const auto initial = *lastTargetProgress;
        auto partial = initial;
        partial.SetBytesToCopy(expected / 2);
        sendProgress(partial);
        const auto scanning = databaseMetrics(false);
        UNIT_ASSERT_VALUES_EQUAL(scanning.remaining_bytes(), expected / 2);
        UNIT_ASSERT_VALUES_EQUAL(scanning.copy_estimate().remaining_bytes(), expected);
        partial.SetBytesToCopy(expected + 1);
        sendProgress(partial);
        UNIT_ASSERT_VALUES_EQUAL(databaseMetrics(false).copy_estimate().remaining_bytes(), expected + 1);
        sendProgress(initial);
        UNIT_ASSERT_VALUES_EQUAL(databaseMetrics(false).remaining_bytes(), expected);
        holdTargetCheck = false;
        expected += checkedId.BlobSize();
        release(heldTargetChecks);
        NBridgeTest::WaitUntil(env, [&] { return heldPuts.size() == 4; }, "copies of the missing blobs",
            TDuration::Seconds(1), 120);
        env.Sim(TDuration::Seconds(11)); // NodeWarden reports the progress every 10 s
        const auto scanned = checkRemaining(expected);
        UNIT_ASSERT_VALUES_EQUAL(scanned.GetBridgeSyncCopyBytesPerSecond(), 0);
        const auto scannedDatabase = databaseMetrics();
        UNIT_ASSERT_VALUES_EQUAL(scannedDatabase.remaining_bytes(), expected);
        UNIT_ASSERT_VALUES_EQUAL(scannedDatabase.copy_estimate().remaining_bytes(), expected);
        UNIT_ASSERT_VALUES_EQUAL(scannedDatabase.copy_bytes_per_second(), 0);
        UNIT_ASSERT_VALUES_EQUAL(scannedDatabase.copy_estimate().nodes_size(), 1);
        const auto& assigned = scannedDatabase.copy_estimate().nodes().begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(assigned.remaining_bytes(), expected);
        UNIT_ASSERT_VALUES_EQUAL(assigned.bytes_per_second(), 0);
        UNIT_ASSERT(scanned.HasBridgeSyncLastProgressTimestamp());
        const ui64 scanProgress = scanned.GetBridgeSyncLastProgressTimestamp();
        UNIT_ASSERT_GT(scanProgress, stageProgress);

        UNIT_ASSERT(lastTargetProgress);
        UNIT_ASSERT_GT(lastTargetProgress->GetScannedItems(), 0);
        const auto scanReport = *lastTargetProgress;
        env.Sim(TDuration::Seconds(11));
        sendProgress(scanReport);
        UNIT_ASSERT_VALUES_EQUAL(checkRemaining(expected).GetBridgeSyncLastProgressTimestamp(), scanProgress);
        auto regressed = scanReport;
        regressed.SetScannedItems(0);
        regressed.SetBytesDone(0);
        regressed.SetBlobsDone(0);
        regressed.SetBytesCopied(0);
        sendProgress(regressed);
        UNIT_ASSERT_VALUES_EQUAL(checkRemaining(expected).GetBridgeSyncLastProgressTimestamp(), scanProgress);
        sendProgress(scanReport);
        UNIT_ASSERT_VALUES_EQUAL(checkRemaining(expected).GetBridgeSyncLastProgressTimestamp(), scanProgress);

        for (ui32 i = 0; i < 2; ++i) {
            auto put = std::move(heldPuts.back());
            heldPuts.pop_back();
            releaseOne(put);
            env.Sim(TDuration::Seconds(11));
        }
        env.Sim(TDuration::Seconds(5)); // BSC samples rates every 5 s
        const auto copying = databaseMetrics();
        UNIT_ASSERT_VALUES_EQUAL(copying.copy_estimate().nodes_size(), 1);
        const auto& node = copying.copy_estimate().nodes().begin()->second;
        UNIT_ASSERT_GT(node.bytes_per_second(), 0);
        UNIT_ASSERT_GT(node.remaining_bytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(node.remaining_bytes(), copying.remaining_bytes());

        // the data has been copied, but the stage hasn't finished yet
        mark("copying");
        holdPuts = false;
        release(heldPuts);
        NBridgeTest::WaitUntil(env, [&] { return !heldFinishes.empty(); }, "the data stage finished",
            TDuration::Seconds(1), 60);
        env.Sim(TDuration::Seconds(11)); // NodeWarden reports the progress every 10 s
        const auto info = checkRemaining(0);
        UNIT_ASSERT_GT(info.GetBridgeSyncLastProgressTimestamp(), scanProgress);
        UNIT_ASSERT_GT(info.GetBridgeSyncCopyBytesPerSecond(), 0);
        UNIT_ASSERT_LE(info.GetBridgeSyncCopyBytesPerSecond(), expected);
        const auto poolRate = poolCounter("SyncBytesPerSecond");
        UNIT_ASSERT_GT(poolRate, 0);
        const auto copiedDatabase = databaseMetrics();
        UNIT_ASSERT_VALUES_EQUAL(copiedDatabase.remaining_bytes(), 0);
        UNIT_ASSERT_VALUES_EQUAL(copiedDatabase.copy_bytes_per_second(), poolRate);
        UNIT_ASSERT_VALUES_EQUAL(poolCounter("SyncBytesCopied"), expected);

        mark("waiting without new progress");
        env.Sim(TDuration::Seconds(75)); // let the one-minute copy-rate window expire
        const auto idle = checkRemaining(0);
        UNIT_ASSERT_VALUES_EQUAL(idle.GetBridgeSyncCopyBytesPerSecond(), 0);
        UNIT_ASSERT_VALUES_EQUAL(idle.GetBridgeSyncLastProgressTimestamp(), info.GetBridgeSyncLastProgressTimestamp());

        mark("restarting without new copies");
        env.RebootTablet(env.TabletId);
        env.Sim(TDuration::Seconds(15));
        const auto replayed = checkRemaining(0);
        UNIT_ASSERT_VALUES_EQUAL(replayed.GetBridgeSyncCopyBytesPerSecond(), 0);
        UNIT_ASSERT(!replayed.HasBridgeSyncLastProgressTimestamp());
        UNIT_ASSERT_VALUES_EQUAL(poolCounter("SyncBytesCopied"), 0);

        mark("finishing");
        runtime->FilterFunction = {};
        release(heldFinishes);
        NBridgeTest::WaitForPileState(env, 1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        const auto synced = groupSysView();
        UNIT_ASSERT(synced.GetBridgeSyncStatus() == NKikimrBridge::SYNCED);
        UNIT_ASSERT_VALUES_EQUAL(synced.GetBridgeSyncStage(), "SYNCED");
        const ui64 finishedProgress = synced.GetBridgeSyncLastProgressTimestamp();
        UNIT_ASSERT_GT(finishedProgress, info.GetBridgeSyncLastProgressTimestamp());
        UNIT_ASSERT(!synced.HasBridgeSyncRemainingBytes());
        UNIT_ASSERT_VALUES_EQUAL(poolCounter("SyncBytesRemaining"), 0);
        UNIT_ASSERT_VALUES_EQUAL(poolCounter("SyncGroupsNotEstimated"), 0);

        mark("restarting after synchronization");
        env.RebootTablet(env.TabletId);
        env.Sim(TDuration::Seconds(15));
        UNIT_ASSERT(!groupSysView().HasBridgeSyncLastProgressTimestamp());

        mark("starting a new round");
        holdAssimilation = true;
        runtime->FilterFunction = filter;
        NBridgeTest::SwitchPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        NBridgeTest::WaitForPileState(env, 1, NKikimrBridge::TClusterState::DISCONNECTED);
        NBridgeTest::SwitchPileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        NBridgeTest::WaitUntil(env, [&] { return !heldAssimilation.empty(); }, "a new round's syncer",
            TDuration::Seconds(1), 120);
        UNIT_ASSERT(!groupSysView().HasBridgeSyncLastProgressTimestamp());
        runtime->FilterFunction = {};
    }

}
