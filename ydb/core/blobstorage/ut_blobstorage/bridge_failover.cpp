#include "bridge_common.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/tablet/tablet_setup.h>
#include <ydb/core/tablet_flat/test/libs/exec/leases.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/library/testlib/helpers.h>

using namespace NBridgeTest;

namespace {

void TestTwoFailedPiles(bool primarySurvives, bool atomic, bool pileLocalGetBlock = false) {
    TEnvironmentSetup env{{
        .NodeCount = 24,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .PrepareRuntime = [pileLocalGetBlock](TTestActorSystem& runtime) {
            runtime.GetAppDataBridgeConfig().SetEnablePileLocalGetBlock(pileLocalGetBlock);
        },
        .LocationGenerator = GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = 3,
        .AutomaticBootstrap = true,
    }};
    env.CreatePool();
    const ui32 groupId = env.GetGroups().front();
    auto& runtime = env.Runtime;
    const auto initialSender = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
    auto initialRequest = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
    initialRequest->Record.MutableQueryConfig();
    runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(1), initialSender, initialRequest.release()), 1);
    auto initial = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(initialSender, false,
        runtime->GetClock() + TDuration::Seconds(30));
    UNIT_ASSERT(initial);
    UNIT_ASSERT_C(initial->Get()->Record.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
        initial->Get()->Record.DebugString());
    const auto& initialConfig = initial->Get()->Record.GetQueryConfig().GetConfig();
    const auto& state = initialConfig.GetClusterState();
    const ui32 oldPrimary = TBridgePileId::FromProto(&state,
        &NKikimrBridge::TClusterState::GetPrimaryPile).GetPileIndex();
    UNIT_ASSERT_VALUES_EQUAL(oldPrimary, 0);
    const ui32 survivor = primarySurvives ? oldPrimary : (oldPrimary + 1) % 3;
    const ui32 nodeId = survivor * 8 + 1;
    const auto sender = runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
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
    put("before failure");
    put(TString(128_KB, 'a'));

    const auto propagationDeadline = runtime->GetClock() + TDuration::Seconds(30);
    for (ui32 id = survivor * 8 + 1; id <= (survivor + 1) * 8; ++id) {
        const auto edge = runtime->AllocateEdgeActor(id, __FILE__, __LINE__);
        runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(id), edge,
            new TEvNodeWardenQueryStorageConfig(true)), id);
        for (;;) {
            auto local = env.WaitForEdgeActorEvent<TEvNodeWardenStorageConfig>(edge, false, propagationDeadline);
            UNIT_ASSERT_C(local && local->Get()->Config, "Timed out waiting for initial configuration on node " << id);
            if (local->Get()->Config->GetClusterState().GetGeneration() >= state.GetGeneration()) {
                break;
            }
        }
        runtime->Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0,
            MakeBlobStorageNodeWardenID(id), edge, nullptr, 0), id);
    }

    // The test bootstrapper retries failed boots without a delay. Pause those
    // retries while distconf converges, then release them after failover.
    std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> pendingDeaths;
    runtime->FilterFunction = [&](ui32 destination, std::unique_ptr<IEventHandle>& event) {
        if (event->GetTypeRewrite() == TEvTablet::TEvTabletDead::EventType &&
                event->Get<TEvTablet::TEvTabletDead>()->TabletID == env.TabletId) {
            pendingDeaths.emplace_back(destination, std::move(event));
            return false;
        }
        return true;
    };

    // Lose both piles before issuing any state-changing command.
    for (ui32 id = 1; id <= 24; ++id) {
        if ((id - 1) / 8 != survivor) {
            env.StopNode(id);
        }
    }

    auto next = state;
    next.SetGeneration(state.GetGeneration() + 1);
    TBridgePileId::FromPileIndex(survivor).CopyToProto(&next, &NKikimrBridge::TClusterState::SetPrimaryPile);
    TBridgePileId::FromPileIndex(survivor).CopyToProto(&next, &NKikimrBridge::TClusterState::SetPromotedPile);
    // For the sequential control, disconnect the old primary first if it died.
    const ui32 firstFailed = primarySurvives ? (survivor + 1) % 3 : oldPrimary;
    for (ui32 i = 0; i != 3; ++i) {
        if (i != survivor && (atomic || i == firstFailed)) {
            next.SetPerPileState(i, NKikimrBridge::TClusterState::DISCONNECTED);
        }
    }
    // A surviving node may still be rebinding after losing its distconf parent.
    // Retry while its connected component is being collected, with a bounded deadline.
    NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult result;
    const auto failoverDeadline = runtime->GetClock() + TDuration::Minutes(2);
    for (;;) {
        auto request = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
        request->Record.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(next);
        runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(nodeId), sender, request.release()), nodeId);
        auto response = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(sender, false,
            runtime->GetClock() + TDuration::Seconds(30));
        UNIT_ASSERT_C(response, "Timed out waiting for emergency failover");
        result = response->Get()->Record;
        if ((!atomic && result.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::NO_QUORUM) ||
                result.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK ||
                (result.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::NO_QUORUM &&
                 result.GetStatus() != NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::RACE) ||
                runtime->GetClock() >= failoverDeadline) {
            break;
        }
        env.Sim(TDuration::MilliSeconds(10));
    }
    if (!atomic) {
        UNIT_ASSERT_C(result.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::NO_QUORUM,
            result.DebugString());
        return;
    }
    UNIT_ASSERT_C(result.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
        result.DebugString());

    runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(nodeId), sender,
        new TEvNodeWardenQueryStorageConfig(true)), nodeId);
    const auto deadline = runtime->GetClock() + TDuration::Seconds(30);
    for (;;) {
        auto local = env.WaitForEdgeActorEvent<TEvNodeWardenStorageConfig>(sender, false, deadline);
        UNIT_ASSERT_C(local && local->Get()->Config, "Timed out waiting for local failover configuration");
        const auto& current = local->Get()->Config->GetClusterState();
        if (current.GetGeneration() >= next.GetGeneration() &&
                current.GetPrimaryPile() == next.GetPrimaryPile() &&
                current.GetPromotedPile() == next.GetPromotedPile() &&
                current.GetPerPileState(0) == next.GetPerPileState(0) &&
                current.GetPerPileState(1) == next.GetPerPileState(1) &&
                current.GetPerPileState(2) == next.GetPerPileState(2)) {
            if (pileLocalGetBlock) {
                TSet<size_t> pending;
                for (const auto& sync : local->Get()->Config->GetClusterStateDetails().GetPileSyncState()) {
                    if (const auto toRetire = sync.GetLocalGetBlockEpochToRetire()) {
                        const auto pile = TBridgePileId::FromProto(&sync, &NKikimrBridge::TClusterStateDetails::TPileSyncState::GetBridgePileId);
                        UNIT_ASSERT_VALUES_EQUAL(toRetire, NBridge::GetLocalGetBlockEpoch(initialConfig, pile));
                        pending.insert(pile.GetPileIndex());
                    }
                }
                for (size_t i = 0; i < state.PerPileStateSize(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(pending.contains(i), i != survivor);
                }
            }
            break;
        }
    }
    runtime->Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0,
        MakeBlobStorageNodeWardenID(nodeId), sender, nullptr, 0), nodeId);
    runtime->FilterFunction = {};
    for (auto& [destination, event] : pendingDeaths) {
        runtime->Send(event.release(), destination);
    }
    if (!primarySurvives) {
        // The fixture has a pinned test bootstrapper rather than Hive placement.
        // Restart the lost BSC on the new primary after the configuration is committed.
        runtime->CreateTestBootstrapper(TTestActorSystem::CreateTestTabletInfo(env.TabletId,
            TTabletTypes::BSController, env.Settings.Erasure.GetErasure(), env.GroupId, 3),
            &CreateFlatBsController, nodeId);
    }
    put("after failure");
    put(TString(128_KB, 'b'));
    for (const auto& [id, data] : blobs) {
        runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(sender, groupId, new TEvBlobStorage::TEvGet(id, 0, 0,
                runtime->GetClock() + TDuration::Seconds(30), NKikimrBlobStorage::FastRead));
        });
        auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(sender, false,
            runtime->GetClock() + TDuration::Seconds(30));
        UNIT_ASSERT_C(response, "Timed out waiting for Get after failover");
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Responses[0].Buffer.ConvertToString(), data);
    }
    if (pileLocalGetBlock) {
        for (ui32 i = 0; i < state.PerPileStateSize(); ++i) {
            if (i == survivor) {
                continue;
            }
            const auto pile = TBridgePileId::FromPileIndex(i);
            SwitchBridgePileState(env, i, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1, nodeId);
            for (ui32 id = i * 8 + 1; id <= (i + 1) * 8; ++id) {
                if (id == 1) {
                    // Its BSC now runs on the survivor.
                    runtime->StartNode(id);
                    runtime->SetupTabletRuntime(GetBridgedLocation, env.Settings.ControllerNodeId, id);
                    env.SetupStorage(id);
                    env.SetupTenantPool(id);
                } else {
                    env.StartNode(id);
                }
            }
            WaitUntil(env, [&] {
                return QueryStorageConfig(env, nodeId).GetClusterState().GetPerPileState(i) ==
                    NKikimrBridge::TClusterState::SYNCHRONIZED;
            }, "isolated pile rejoined");
            const auto *part = NBridge::FindPileFencePart(initialConfig, pile);
            UNIT_ASSERT(part);
            const auto fence = QueryPileGroup<TEvBlobStorage::TEvGetBlockResult>(env, part->GetGroupId(), i * 8 + 1,
                new TEvBlobStorage::TEvGetBlock(BridgePileFenceTabletId, runtime->GetClock() + TDuration::Seconds(30)));
            const ui32 oldEpoch = NBridge::GetLocalGetBlockEpoch(initialConfig, pile);
            UNIT_ASSERT_VALUES_EQUAL(fence->Status, NKikimrProto::OK);
            UNIT_ASSERT(fence->BlockedGeneration >= oldEpoch);
            UNIT_ASSERT(NBridge::GetLocalGetBlockEpoch(QueryStorageConfig(env, nodeId), pile) > oldEpoch);
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(BridgeFailover) {
    Y_UNIT_TEST(TwoFailedPilesPrimarySurvives) { TestTwoFailedPiles(true, true); }
    Y_UNIT_TEST(TwoFailedPilesPrimaryLost) { TestTwoFailedPiles(false, true); }
    Y_UNIT_TEST(TwoFailedPilesPrimaryLostWithLocalLeases) { TestTwoFailedPiles(false, true, true); }
    Y_UNIT_TEST(SequentialPrimarySurvives) { TestTwoFailedPiles(true, false); }
    Y_UNIT_TEST(SequentialPrimaryLost) { TestTwoFailedPiles(false, false); }

    Y_UNIT_TEST_TWIN(LiveLeaderCannotServeItsOldValueAfterRejoin, primaryOnly) {
        using namespace NTabletFlatExecutor::NTest;
        using TState = NKikimrBridge::TClusterState;
        using TResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .PrepareRuntime = [=](TTestActorSystem& runtime) {
                runtime.GetAppDataBridgeConfig().SetEnablePrimaryLocalGetBlock(primaryOnly);
                runtime.GetAppDataBridgeConfig().SetEnablePileLocalGetBlock(!primaryOnly);
            },
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 2,
            .AutomaticBootstrap = true,
        }};
        auto& runtime = *env.Runtime;
        const auto initial = QueryStorageConfig(env);
        auto state = initial.GetClusterState();
        auto switchPrimary = [&](ui32 slot) {
            TBridgePileId::FromPileIndex(slot).CopyToProto(&state, &TState::SetPrimaryPile);
            state.SetPromotedPile(state.GetPrimaryPile());
            state.SetGeneration(state.GetGeneration() + 1);
            return InvokeDistconf(env, [&](auto& request) {
                *request.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
            });
        };
        const auto promoted = switchPrimary(1);
        UNIT_ASSERT_EQUAL_C(promoted.GetStatus(), TResult::OK, promoted.DebugString());
        env.Sim(TDuration::Seconds(2));
        state = QueryStorageConfig(env).GetClusterState();

        // Both leaders use the normal tablet boot, executor and channel-0 log on static group zero.
        const ui64 tabletId = MakeTabletID(false, 0x8ffffe);
        auto info = TIntrusivePtr<TTabletStorageInfo>(TTestActorSystem::CreateTestTabletInfo(
            tabletId, TTabletTypes::Dummy, env.Settings.Erasure.GetErasure(), 0, 3));
        auto setup = MakeIntrusive<TTabletSetupInfo>([](const TActorId& tablet, TTabletStorageInfo *info) {
            return new TLeasesTablet(tablet, info, true);
        }, TMailboxType::Simple, 0u, TMailboxType::Simple, 0u);
        auto deadline = [&] { return runtime.GetClock() + TDuration::Seconds(30); };
        const auto oldClient = runtime.AllocateEdgeActor(9, __FILE__, __LINE__);
        const auto newClient = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        TActorId oldUserTablet;
        auto boot = [&](TActorId client) {
            const auto leader = runtime.Register(CreateTablet(client, info.Get(), setup.Get(), 0), client.NodeId());
            const auto ready = env.WaitForEdgeActorEvent<TEvTablet::TEvReady>(client, false, deadline());
            UNIT_ASSERT_C(ready, "tablet did not finish boot on node " << client.NodeId());
            if (client == oldClient) {
                oldUserTablet = ready->Get()->UserTabletActor;
            }
            auto options = TTestActorSystem::GetPipeConfigWithRetries();
            options.ForceLocal = true;
            const auto pipe = runtime.Register(NTabletPipe::CreateClient(client, tabletId, options), client.NodeId());
            return std::pair{leader, pipe};
        };
        auto send = [&](TActorId client, TActorId pipe, IEventBase *event) {
            runtime.WrapInActorContext(client, [&] { NTabletPipe::SendData(client, pipe, event); });
        };
        auto write = [&](TActorId client, TActorId pipe, ui64 value) {
            send(client, pipe, new TEvLeasesTablet::TEvWrite(1, value));
            UNIT_ASSERT(env.WaitForEdgeActorEvent<TEvLeasesTablet::TEvWriteAck>(client, false, deadline()));
        };
        const auto [oldLeader, oldPipe] = boot(oldClient);
        write(oldClient, oldPipe, 11);
        send(oldClient, oldPipe, new TEvLeasesTablet::TEvRead(1));
        const auto before = env.WaitForEdgeActorEvent<TEvLeasesTablet::TEvReadResult>(oldClient, false, deadline());
        UNIT_ASSERT(before);
        UNIT_ASSERT_VALUES_EQUAL(before->Get()->Value, 11);

        TActorId executor;
        TFilterChain chain(env);
        bool readDelivered = false;
        const char *oldTabletDeathReason = "no tablet death notification";
        chain.Add([&](ui32, auto& ev) {
            if (ev->GetTypeRewrite() == TEvLeasesTablet::EvRead && ev->GetRecipientRewrite() == oldUserTablet) {
                readDelivered = true;
            }
            if (ev->Recipient == oldClient && ev->GetTypeRewrite() == TEvTablet::EvTabletDead) {
                oldTabletDeathReason = TEvTablet::TEvTabletDead::Str(ev->template Get<TEvTablet::TEvTabletDead>()->Reason);
                return false;
            }
            if (ev->Recipient == oldClient && ev->GetTypeRewrite() == TEvTabletPipe::EvClientDestroyed) {
                return false;
            }
            if (ev->GetTypeRewrite() == TEvTablet::EvConfirmLeaderResult && ev->Sender == oldLeader) {
                executor = ev->Recipient;
            }
            // The pipe can deliver its first read before the demotion or lease-drop notice arrives.
            const auto type = ev->GetTypeRewrite();
            if (ev->GetRecipientRewrite() == oldLeader && (type == TEvTablet::EvDemoted ||
                    type == TEvStateStorage::EvReplicaLeaderDemoted)) {
                return false;
            }
            return type != TEvTablet::EvDropLease || ev->GetRecipientRewrite() != executor;
        });
        WaitUntil(env, [&] { return bool(executor); }, "first idle lease confirmation", TDuration::MilliSeconds(10), 200);
        // Delay the next idle timer until the replacement leader has committed. No client calls the old tablet.
        auto& idle = chain.AddHold([&](IEventHandle& ev) { return !ev.Sender && ev.GetRecipientRewrite() == executor; });
        for (ui32 node = 9; node <= 16; ++node) {
            const auto local = runtime.AllocateEdgeActor(node, __FILE__, __LINE__);
            runtime.WrapInActorContext(local, [&] {
                for (ui32 peer = 1; peer <= 8; ++peer) {
                    TActivationContext::Send(new IEventHandle(TEvInterconnect::EvDisconnect, 0,
                        TActivationContext::InterconnectProxy(peer), {}, nullptr, 0));
                }
            });
        }
        env.Sim(TDuration::Seconds(3));
        state.SetPerPileState(1, TState::DISCONNECTED);
        const auto failover = switchPrimary(0);
        UNIT_ASSERT_EQUAL_C(failover.GetStatus(), TResult::OK, failover.DebugString());
        const auto [newLeader, newPipe] = boot(newClient);
        UNIT_ASSERT(newLeader != oldLeader);
        write(newClient, newPipe, 22);
        SwitchBridgePileState(env, 1, TState::NOT_SYNCHRONIZED_1);
        bool gotLocalConfirmation = false;
        auto& delayedReply = chain.AddHold([&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() == TEvTablet::EvConfirmLeaderResult && ev.Sender == oldLeader) {
                UNIT_ASSERT_VALUES_EQUAL(ev.Get<TEvTablet::TEvConfirmLeaderResult>()->Status, NKikimrProto::OK);
                gotLocalConfirmation = true;
                return primaryOnly; // also exercise a confirmation delivered after its lease has expired
            }
            return false;
        });
        UNIT_ASSERT(idle.HasHeld());
        idle.Release();
        WaitUntil(env, [&] { return gotLocalConfirmation; }, "isolated leader renewed after the write",
            TDuration::MilliSeconds(1), 2000);
        auto& renewals = chain.AddHold([&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvTablet::EvConfirmLeader && ev.Recipient == oldLeader;
        });

        const auto admission = runtime.AllocateEdgeActor(9, __FILE__, __LINE__);
        runtime.Send(new IEventHandle(MakeBlobStorageNodeWardenID(9), admission, new TEvNodeWardenQueryStorageConfig(true)), 9);
        TSet<TActorId> fenceWriters;
        std::optional<TInstant> retired, admitted;
        chain.Add([&](ui32, auto& ev) {
            if (ev->Recipient == admission && ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType) {
                const auto& config = ev->template Get<TEvNodeWardenStorageConfig>()->Config;
                if (config && config->GetClusterState().GetGeneration() > state.GetGeneration() &&
                        NBridge::PileStateTraits(config->GetClusterState().GetPerPileState(1)).RequiresConfigQuorum && !admitted) {
                    admitted = runtime.GetClock();
                }
                return false;
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvBlock &&
                    ev->template Get<TEvBlobStorage::TEvBlock>()->TabletId == BridgePileFenceTabletId) {
                fenceWriters.insert(ev->Sender);
            }
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvBlockResult && fenceWriters.contains(ev->Recipient) &&
                    ev->template Get<TEvBlobStorage::TEvBlockResult>()->Status == NKikimrProto::OK) {
                retired = runtime.GetClock();
            }
            return true;
        });
        for (ui32 node = 9; node <= 16; ++node) {
            for (ui32 peer = 1; peer <= 8; ++peer) {
                runtime.ReconnectNodes(node, peer);
            }
        }
        const auto until = deadline();
        runtime.Sim([&] { return !admitted && runtime.GetClock() < until; });
        UNIT_ASSERT_C(admitted, "returning node did not admit traffic");
        UNIT_ASSERT(retired);
        UNIT_ASSERT_C(runtime.GetActor(executor), oldTabletDeathReason);
        send(oldClient, oldPipe, new TEvLeasesTablet::TEvRead(1));
        const auto readDeadline = runtime.GetClock() + TDuration::Seconds(2);
        runtime.Sim([&] { return !readDelivered && runtime.GetClock() < readDeadline; });
        UNIT_ASSERT_C(readDelivered, "the first read did not reach the live former tablet");
        // A pre-retirement reply arriving while this read is pending must not confirm it.
        delayedReply.Release();
        renewals.Release();
        const auto read = env.WaitForEdgeActorEvent<TEvLeasesTablet::TEvReadResult>(oldClient, false, readDeadline);
        UNIT_ASSERT_C(!read || read->Get()->Value == 22, "the old pipe served a stale read after admission");
        send(newClient, newPipe, new TEvLeasesTablet::TEvRead(1));
        const auto retry = env.WaitForEdgeActorEvent<TEvLeasesTablet::TEvReadResult>(newClient, false, deadline());
        UNIT_ASSERT(retry);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->Value, 22);
        UNIT_ASSERT(*admitted - *retired >= NBridge::MaxLocalReadLease * 2);
    }

    Y_UNIT_TEST(RejectsUnsafeMultiPileTransitions) {
        TEnvironmentSetup env{{
            .NodeCount = 24,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .LocationGenerator = GetBridgedLocation,
            .SelfManagementConfig = true,
            .NumPiles = 3,
            .AutomaticBootstrap = true,
        }};
        auto& runtime = env.Runtime;
        const auto sender = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        auto invoke = [&](std::unique_ptr<NStorage::TEvNodeConfigInvokeOnRoot> request) {
            runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(1), sender, request.release()), 1);
            auto response = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(sender, false,
                runtime->GetClock() + TDuration::Seconds(30));
            UNIT_ASSERT_C(response, "Timed out waiting for configuration command");
            return response->Get()->Record;
        };
        auto query = [&] {
            auto request = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
            request->Record.MutableQueryConfig();
            auto response = invoke(std::move(request));
            UNIT_ASSERT_C(response.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                response.DebugString());
            return response.GetQueryConfig().GetConfig().GetClusterState();
        };
        auto change = [&](NKikimrBridge::TClusterState next) {
            next.SetGeneration(next.GetGeneration() + 1);
            auto request = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
            request->Record.MutableSwitchBridgeClusterState()->MutableNewClusterState()->CopyFrom(next);
            return invoke(std::move(request));
        };
        auto reject = [&](const NKikimrBridge::TClusterState& next, const TString& reason) {
            const auto before = query();
            auto response = change(next);
            UNIT_ASSERT_C(response.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::ERROR,
                response.DebugString());
            UNIT_ASSERT_C(response.GetErrorReason().Contains(reason), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(query().SerializeAsString(), before.SerializeAsString());
        };
        const auto initial = query();
        auto next = initial;
        next.SetPerPileState(1, NKikimrBridge::TClusterState::SUSPENDED);
        next.SetPerPileState(2, NKikimrBridge::TClusterState::SUSPENDED);
        reject(next, "Too many state changes");
        next.SetPerPileState(2, NKikimrBridge::TClusterState::DISCONNECTED);
        reject(next, "Too many state changes");
        next.SetPerPileState(0, NKikimrBridge::TClusterState::DISCONNECTED);
        next.SetPerPileState(1, NKikimrBridge::TClusterState::DISCONNECTED);
        reject(next, "Incorrect primary pile state");

        // Keep the rejoining pile unsynchronized while trying to promote it.
        runtime->FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& event) {
            return event->GetTypeRewrite() != NStorage::TEvNodeConfigInvokeOnRoot::EventType ||
                !event->Get<NStorage::TEvNodeConfigInvokeOnRoot>()->Record.HasNotifyBridgeSyncFinished();
        };
        next = initial;
        next.SetPerPileState(1, NKikimrBridge::TClusterState::DISCONNECTED);
        auto response = change(next);
        UNIT_ASSERT_C(response.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            response.DebugString());
        next = query();
        next.SetPerPileState(1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        response = change(next);
        UNIT_ASSERT_C(response.GetStatus() == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            response.DebugString());
        next = query();
        UNIT_ASSERT(next.GetPerPileState(1) != NKikimrBridge::TClusterState::SYNCHRONIZED);
        TBridgePileId::FromPileIndex(1).CopyToProto(&next, &NKikimrBridge::TClusterState::SetPrimaryPile);
        TBridgePileId::FromPileIndex(1).CopyToProto(&next, &NKikimrBridge::TClusterState::SetPromotedPile);
        next.SetPerPileState(0, NKikimrBridge::TClusterState::DISCONNECTED);
        next.SetPerPileState(2, NKikimrBridge::TClusterState::DISCONNECTED);
        reject(next, "Incorrect primary pile state");
        // The public API represents PRIMARY as SYNCHRONIZED plus a primary id.
        // A request must not be able to forge the missing synchronization this way.
        next.SetPerPileState(1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        reject(next, "Can't switch to SYNCHRONIZED directly");
    }
}
