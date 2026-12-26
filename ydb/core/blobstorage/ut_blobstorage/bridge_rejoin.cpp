#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>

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
    void RunRejoin(bool delayRetry) {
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
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRootResult::EventType) {
                const auto& record = event->Get<NStorage::TEvNodeConfigInvokeOnRootResult>()->Record;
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

        if (delayRetry) {
            using TResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
            TActorId controller;
            ui64 cookie = 0;
            ui32 proxy = 0;
            bool lostReply = false;
            bool replay = false;
            bool rejected = false;
            std::unique_ptr<IEventHandle> retry;
            std::unique_ptr<IEventHandle> next;
            runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRoot::EventType) {
                    const auto& record = event->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record;
                    if (!record.HasUpdateBridgeGroupInfo()) {
                        return true;
                    }
                    const auto& cmd = record.GetUpdateBridgeGroupInfo();
                    const auto& state = cmd.GetBridgeGroupInfo().GetBridgeGroupState();
                    if (!cookie && state.PileSize() > 1 && state.GetPile(1).GetStage() == NKikimrBridge::TGroupState::SYNCED) {
                        controller = event->Sender;
                        cookie = event->Cookie;
                        proxy = cmd.GetGroupId();
                    } else if (lostReply && !replay && event->Sender == controller && cmd.GetGroupId() == proxy) {
                        if (event->Cookie == cookie) {
                            retry = std::move(event);
                        } else {
                            next = std::move(event);
                        }
                        return false;
                    }
                } else if (event->GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRootResult::EventType &&
                        cookie && event->Recipient == controller && event->Cookie == cookie) {
                    auto& result = event->Get<NStorage::TEvNodeConfigInvokeOnRootResult>()->Record;
                    if (!lostReply && result.GetStatus() == TResult::ERROR) {
                        cookie = 0;
                    } else if (!lostReply && result.GetStatus() == TResult::OK) {
                        // The root has applied SYNCED, but the controller will retry this command.
                        result.SetStatus(TResult::RACE);
                        lostReply = true;
                    } else if (replay && result.GetStatus() == TResult::ERROR) {
                        rejected = true;
                    }
                }
                return true;
            };
            auto waitFor = [&](auto ready, const char* step) {
                const auto deadline = runtime->GetClock() + TDuration::Minutes(5);
                while (!ready()) {
                    UNIT_ASSERT_C(runtime->GetClock() < deadline, step);
                    env.Sim(TDuration::MilliSeconds(100));
                }
            };
            auto synced = [&] {
                return query().GetClusterState().GetPerPileState(1) == NKikimrBridge::TClusterState::SYNCHRONIZED;
            };
            auto rejoin = [&] {
                change(1, NKikimrBridge::TClusterState::DISCONNECTED);
                change(1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
            };
            rejoin();
            waitFor([&] { return retry && synced(); }, "Waiting for retry after lost acknowledgement");
            rejoin();
            waitFor([&] { return next != nullptr; }, "Waiting for a new commit for the same target");
            // Deliver the stale failure while the replacement syncer has its own commit in flight.
            replay = true;
            runtime->Send(retry.release(), controller.NodeId());
            waitFor([&] { return rejected; }, "Waiting for rejection of the old generation");
            runtime->Send(next.release(), controller.NodeId());
            waitFor(synced, "The replacement syncer must complete");
            runtime->FilterFunction = {};
            return;
        }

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
        change(2, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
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
    }

    Y_UNIT_TEST(TwoDisconnectedPilesRecoverData) {
        RunRejoin(false);
    }

    Y_UNIT_TEST(LateFailureAfterSyncerRecreation) {
        RunRejoin(true);
    }
}
