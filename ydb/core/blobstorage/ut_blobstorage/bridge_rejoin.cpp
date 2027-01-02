#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <util/system/type_name.h>

namespace {

TNodeLocation GetRejoinLocation(ui32 nodeId) {
    NActorsInterconnect::TNodeLocation location;
    location.SetBridgePileName(TStringBuilder() << "pile_" << (nodeId - 1) / 8 + 1);
    location.SetDataCenter("my_dc");
    location.SetRack(TStringBuilder() << "rack_" << nodeId);
    location.SetUnit(TStringBuilder() << "unit_" << nodeId);
    return TNodeLocation(location);
}

} // namespace

Y_UNIT_TEST_SUITE(BridgeRejoin) {
    enum class EDelay { None, Notify, Commit };

    static void CheckRejoin(EDelay delay) {
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetRejoinLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        env.CreatePool();
        const ui32 groupId = env.GetGroups().front();
        auto& runtime = env.Runtime;
        ui32 configErrors = 0;
        TActorId controller;
        ui64 cookie = 0;
        ui32 heldNode = 0;
        std::unique_ptr<IEventHandle> held;
        bool released = false;
        runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& event) {
            if (delay != EDelay::None && !controller &&
                    event->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType) {
                const auto& record = event->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record;
                const auto& notify = record.GetNotifyBridgeSyncFinished();
                const auto& group = record.GetUpdateBridgeGroupInfo().GetBridgeGroupInfo().GetBridgeGroupState();
                const bool match = delay == EDelay::Notify
                    ? record.HasNotifyBridgeSyncFinished() && notify.GetBSC()
                    : record.HasUpdateBridgeGroupInfo() && group.PileSize() > 1 &&
                        group.GetPile(1).GetStage() == NKikimrBridge::TGroupState::SYNCED;
                if (match) {
                    auto* actor = runtime->GetActor(event->Sender);
                    if (actor && TypeName(*actor).Contains("TBlobStorageController")) {
                        controller = event->Sender;
                        cookie = event->Cookie;
                    }
                }
            }
            if (event->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRootResult::EventType) {
                const auto& record = event->Get<NStorage::TEvNodeConfigInvokeOnRootResult>()->Record;
                if (controller && !released && event->GetRecipientRewrite() == controller && event->Cookie == cookie) {
                    if (record.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                        heldNode = nodeId;
                        held = std::move(event);
                        return false;
                    }
                    controller = {};
                }
                if (record.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                    // A tight retry loop can prevent simulated timeouts from firing.
                    UNIT_ASSERT_C(++configErrors < 1000, record.DebugString());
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

        auto invoke = [&](std::unique_ptr<NStorage::TEvNodeConfigInvokeOnRoot> request, bool requireSuccess = true) {
            runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(1), sender, request.release()), 1);
            auto response = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(sender, false,
                runtime->GetClock() + TDuration::Seconds(30));
            UNIT_ASSERT_C(response, "Timed out waiting for a bridge configuration command");
            UNIT_ASSERT_C(!requireSuccess || response->Get()->Record.GetStatus() ==
                NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK, response->Get()->Record.DebugString());
            return response->Get()->Record;
        };
        auto query = [&] {
            auto request = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
            request->Record.MutableQueryConfig();
            return invoke(std::move(request)).GetQueryConfig().GetConfig();
        };
        auto change = [&](ui32 index, NKikimrBridge::TClusterState::EPileState state) {
            const auto deadline = runtime->GetClock() + TDuration::Seconds(30);
            for (;;) {
                auto config = query();
                auto request = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
                auto *next = request->Record.MutableSwitchBridgeClusterState()->MutableNewClusterState();
                next->CopyFrom(config.GetClusterState());
                next->SetPerPileState(index, state);
                next->SetGeneration(next->GetGeneration() + 1);
                auto response = invoke(std::move(request), false);
                if (response.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK) {
                    break;
                }
                // Synchronization can advance another pile between QueryConfig and the command.
                const auto current = query().GetClusterState();
                UNIT_ASSERT_C(current.GetGeneration() > config.GetClusterState().GetGeneration() &&
                    runtime->GetClock() < deadline, response.DebugString());
            }
        };

        std::vector<std::pair<TLogoBlobID, TString>> blobs;
        auto put = [&](TString data) {
            const TLogoBlobID id(100500, 1, blobs.size() + 1, 0, data.size(), 0);
            runtime->WrapInActorContext(sender, [&] {
                SendToBSProxy(sender, groupId, new TEvBlobStorage::TEvPut(id, data,
                    runtime->GetClock() + TDuration::Seconds(30)));
            });
            auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(sender, false,
                runtime->GetClock() + TDuration::Seconds(30));
            UNIT_ASSERT_C(response, "Timed out waiting for Put");
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, NKikimrProto::OK);
            blobs.emplace_back(id, std::move(data));
        };
        auto checkData = [&](ui32 readGroupId, ui32 nodeId, bool rejoined = true) {
            runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(nodeId), sender,
                new TEvNodeWardenQueryGroupInfo(readGroupId)), 1);
            auto info = env.WaitForEdgeActorEvent<TEvNodeWardenGroupInfo>(sender, false,
                runtime->GetClock() + TDuration::Seconds(30));
            UNIT_ASSERT_C(info, "Timed out waiting for the pile group configuration");
            UNIT_ASSERT_C(info->Get()->Record.HasGroup(), info->Get()->Record.DebugString());
            const auto generation = info->Get()->Record.GetGroup().GetGroupGeneration();
            for (const auto& [id, data] : blobs) {
                runtime->WrapInActorContext(sender, [&] {
                    auto *request = new TEvBlobStorage::TEvGet(id, 0, 0,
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

        put("before disconnect");
        put(TString(128_KB, 'a'));
        change(1, NKikimrBridge::TClusterState::DISCONNECTED);
        change(2, NKikimrBridge::TClusterState::DISCONNECTED);
        // The root's acknowledgement can precede propagation to the local bridge proxy.
        runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(1), sender,
            new TEvNodeWardenQueryStorageConfig(true)), 1);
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
        runtime->Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0,
            MakeBlobStorageNodeWardenID(1), sender, nullptr, 0), 1);
        put("while two piles are disconnected");
        put(TString(128_KB, 'b'));
        checkData(pileGroups[0].GetRawId(), 1);
        for (size_t i = 1; i < pileGroups.size(); ++i) {
            checkData(pileGroups[i].GetRawId(), 1 + 8 * i, false);
        }

        change(1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        if (delay != EDelay::None) {
            const auto waitDeadline = runtime->GetClock() + TDuration::Minutes(3);
            while (!held && runtime->GetClock() < waitDeadline) {
                env.Sim(TDuration::MilliSeconds(50));
            }
            UNIT_ASSERT_C(held, "Did not intercept the controller's reply");
            if (delay == EDelay::Commit) {
                // Recreate the target before delivering the previous attempt's OK.
                change(1, NKikimrBridge::TClusterState::DISCONNECTED);
                env.Sim(TDuration::Seconds(1));
                change(1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
            }
        }
        change(2, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        if (held) {
            // Let the controller observe the new configuration while the reply is delayed.
            env.Sim(TDuration::Seconds(10));
            released = true;
            runtime->Send(held.release(), heldNode);
        }
        const auto deadline = runtime->GetClock() + TDuration::Minutes(5);
        for (;;) {
            auto config = query();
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
        // Read the underlying groups directly: the bridge proxy must not mask missing copies.
        for (size_t i = 0; i < pileGroups.size(); ++i) {
            checkData(pileGroups[i].GetRawId(), 1 + 8 * i);
        }
        runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(TwoDisconnectedPilesRecoverData) {
        CheckRejoin(EDelay::None);
    }

    Y_UNIT_TEST(RejoinWhileSyncNotificationIsPending) {
        CheckRejoin(EDelay::Notify);
    }

    Y_UNIT_TEST(RejoinWithPreviousCommitReplyPending) {
        CheckRejoin(EDelay::Commit);
    }

}
