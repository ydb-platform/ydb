#include "bridge_config_yaml.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/tablet/tablet_setup.h>
#include <ydb/core/tablet_flat/test/libs/exec/leases.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/nodewarden/distconf_quorum.h>
#include <ydb/library/testlib/helpers.h>

using namespace NBridgeTest;

namespace {

using TInvokeResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;

TEnvironmentSetup::TSettings ThreePileSettings(ui32 nodesPerPile = 8) {
    return {
        .NodeCount = 3 * nodesPerPile,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .LocationGenerator = [nodesPerPile](ui32 nodeId) {
            NActorsInterconnect::TNodeLocation location;
            GetBridgedLocation(nodeId).Serialize(&location, false);
            location.SetBridgePileName(TStringBuilder() << "pile_" << (nodeId - 1) / nodesPerPile + 1);
            return TNodeLocation(location);
        },
        .SelfManagementConfig = true,
        .NumPiles = 3,
        .AutomaticBootstrap = true,
    };
}

void EnableVoting(TEnvironmentSetup& env) {
    env.Sim(TDuration::Seconds(30));
    const auto response = ReplaceMainConfig(env, [](YAML::Node& config) {
        config["self_management_config"]["enable_distconf_commit_barrier"] = true;
    });
    UNIT_ASSERT_EQUAL_C(response.GetStatus(), TInvokeResult::OK, response.DebugString());
}

TInvokeResult QueryVotingConfig(TEnvironmentSetup& env, ui32 nodeId = 1) {
    TInvokeResult result;
    const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(30);
    WaitUntil(env, [&] {
        result = InvokeDistconf(env, [](auto& record) { record.MutableQueryConfig()->SetRequireFresh(true); },
            nodeId, deadline);
        return result.GetStatus() != TInvokeResult::RACE && result.GetStatus() != TInvokeResult::NO_QUORUM;
    }, "root with a prepared ballot", TDuration::MilliSeconds(100), 300, [&] { return result.DebugString(); });
    UNIT_ASSERT_EQUAL_C(result.GetStatus(), TInvokeResult::OK, result.DebugString());
    UNIT_ASSERT(result.HasScepter() && result.GetQueryConfig().GetFresh() && result.GetQueryConfig().HasBallot());
    UNIT_ASSERT(NStorage::IsVotingConfig(result.GetQueryConfig().GetConfig()));
    return result;
}

void TestTwoFailedPiles(bool primarySurvives, bool atomic, bool voting = false) {
    TEnvironmentSetup env(ThreePileSettings());
    env.CreatePool();
    const ui32 groupId = env.GetGroups().front();
    auto& runtime = env.Runtime;
    if (voting) {
        EnableVoting(env);
    }
    const auto initial = voting ? QueryVotingConfig(env) : InvokeDistconf(env, [](auto& record) {
        record.MutableQueryConfig();
    }, 1, runtime->GetClock() + TDuration::Seconds(30));
    UNIT_ASSERT_EQUAL_C(initial.GetStatus(), TInvokeResult::OK, initial.DebugString());
    const auto& config = initial.GetQueryConfig().GetConfig();
    const auto& state = config.GetClusterState();
    const ui32 oldPrimary = TBridgePileId::FromProto(&state,
        &NKikimrBridge::TClusterState::GetPrimaryPile).GetPileIndex();
    UNIT_ASSERT_VALUES_EQUAL(oldPrimary, 0);
    ui32 survivor = primarySurvives ? oldPrimary : 1;
    if (voting && !primarySurvives && (initial.GetScepter().GetNodeId() - 1) / 8 == survivor) {
        survivor = 2; // lose both the primary and the root
    }
    const ui32 nodeId = survivor * 8 + 1;
    const auto sender = runtime->AllocateEdgeActor(nodeId, __FILE__, __LINE__);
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
    put("before failure");
    put(TString(128_KB, 'a'));

    const auto propagationDeadline = runtime->GetClock() + TDuration::Seconds(30);
    for (ui32 id = survivor * 8 + 1; id <= (survivor + 1) * 8; ++id) {
        const auto edge = runtime->AllocateEdgeActor(id, __FILE__, __LINE__);
        runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(id), edge,
            NActors::NewEvent<TEvNodeWardenQueryStorageConfig>(true)), id);
        for (;;) {
            auto local = env.WaitForEdgeActorEvent<TEvNodeWardenStorageConfig>(edge, false, propagationDeadline);
            UNIT_ASSERT_C(local && local->Get()->Config, "Timed out waiting for initial configuration on node " << id);
            if (local->Get()->Config->GetGeneration() >= config.GetGeneration()) {
                break;
            }
        }
        runtime->Send(IEventHandle::New(TEvents::TSystem::Unsubscribe, 0,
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
        auto* command = request->Record.MutableSwitchBridgeClusterState();
        *command->MutableNewClusterState() = next;
        if (voting) {
            command->SetExpectedGeneration(state.GetGeneration());
        }
        runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), sender, request.release()), nodeId);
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

    runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(nodeId), sender,
        NActors::NewEvent<TEvNodeWardenQueryStorageConfig>(true)), nodeId);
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
            break;
        }
    }
    runtime->Send(IEventHandle::New(TEvents::TSystem::Unsubscribe, 0,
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
    if (voting) {
        const auto current = QueryVotingConfig(env, nodeId);
        UNIT_ASSERT_VALUES_EQUAL((current.GetScepter().GetNodeId() - 1) / 8, survivor);
        if (!primarySurvives) {
            UNIT_ASSERT_UNEQUAL(current.GetScepter().GetNodeId(), initial.GetScepter().GetNodeId());
        }
        UNIT_ASSERT_VALUES_EQUAL(NStorage::GetConfigVoters(current.GetQueryConfig().GetConfig()).DisksSize(), 8);
    }
    for (const auto& [id, data] : blobs) {
        runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(sender, groupId, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0,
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
}

} // namespace

Y_UNIT_TEST_SUITE(BridgeFailover) {
    Y_UNIT_TEST(TwoFailedPilesPrimarySurvives) { TestTwoFailedPiles(true, true); }
    Y_UNIT_TEST(TwoFailedPilesPrimaryLost) { TestTwoFailedPiles(false, true); }
    Y_UNIT_TEST(SequentialPrimarySurvives) { TestTwoFailedPiles(true, false); }
    Y_UNIT_TEST(SequentialPrimaryLost) { TestTwoFailedPiles(false, false); }
    Y_UNIT_TEST(VotingTwoFailedPilesPrimarySurvives) { TestTwoFailedPiles(true, true, true); }
    Y_UNIT_TEST(VotingTwoFailedPilesPrimaryLost) { TestTwoFailedPiles(false, true, true); }
    Y_UNIT_TEST(VotingSequentialPrimaryLost) { TestTwoFailedPiles(false, false, true); }

    Y_UNIT_TEST(VotingOneFailedPileAndRejoin) {
        using TState = NKikimrBridge::TClusterState;
        TEnvironmentSetup env(ThreePileSettings());
        env.CreatePool();
        EnableVoting(env);
        const ui32 group = env.GetGroups().front();
        const auto initial = QueryVotingConfig(env).GetQueryConfig().GetConfig().GetClusterState();
        TDataChecker checker(env);
        checker.Write(group);
        for (ui32 node = 17; node <= 24; ++node) {
            env.StopNode(node);
        }
        env.Sim(TDuration::Seconds(10));
        SwitchBridgePileState(env, 2, TState::DISCONNECTED);
        const auto surviving = QueryVotingConfig(env, 9).GetQueryConfig().GetConfig();
        UNIT_ASSERT_VALUES_EQUAL(surviving.GetClusterState().GetGeneration(), initial.GetGeneration() + 1);
        UNIT_ASSERT_EQUAL(surviving.GetClusterState().GetPerPileState(2), TState::DISCONNECTED);
        UNIT_ASSERT_VALUES_EQUAL(NStorage::GetConfigVoters(surviving).DisksSize(), 16);
        checker.Write(group, 9);

        for (ui32 node = 17; node <= 24; ++node) {
            env.StartNode(node);
        }
        SwitchBridgePileState(env, 2, TState::NOT_SYNCHRONIZED_1);
        WaitForPileState(env, 2, TState::SYNCHRONIZED);
        const auto rejoined = QueryVotingConfig(env, 17).GetQueryConfig().GetConfig();
        UNIT_ASSERT_VALUES_EQUAL(NStorage::GetConfigVoters(rejoined).DisksSize(), 24);
        const auto advance = InvokeDistconf(env, [](auto& record) { record.MutableAdvanceGeneration(); }, 17);
        UNIT_ASSERT_EQUAL_C(advance.GetStatus(), TInvokeResult::OK, advance.DebugString());
        UNIT_ASSERT(QueryVotingConfig(env).GetQueryConfig().GetConfig().GetGeneration() > rejoined.GetGeneration());
        checker.Write(group, 17);
        checker.CheckAll();
    }

    Y_UNIT_TEST(VotingReassignOneStaticDisk) {
        TEnvironmentSetup env(ThreePileSettings(9));
        env.CreatePool();
        EnableVoting(env);
        env.Sim(TDuration::Seconds(30));
        const auto initial = QueryVotingConfig(env).GetQueryConfig().GetConfig();
        const auto& vdisk = initial.GetBlobStorageConfig().GetServiceSet().GetVDisks(0);
        const auto response = InvokeDistconf(env, [&](auto& record) {
            *record.MutableReassignGroupDisk()->MutableVDiskId() = vdisk.GetVDiskID();
        });
        UNIT_ASSERT_EQUAL_C(response.GetStatus(), TInvokeResult::OK, response.DebugString());
        const auto& move = response.GetReassignGroupDisk();
        UNIT_ASSERT_VALUES_EQUAL(move.GetSourceSlotId().GetNodeId(), vdisk.GetVDiskLocation().GetNodeID());
        const auto voters = NStorage::GetConfigVoters(QueryVotingConfig(env).GetQueryConfig().GetConfig());
        UNIT_ASSERT_VALUES_EQUAL(voters.DisksSize(), 24);
        auto isVoter = [&](ui32 nodeId) {
            return std::ranges::any_of(voters.GetDisks(), [&](const auto& disk) {
                return disk.GetNodeId().GetNodeId() == nodeId;
            });
        };
        UNIT_ASSERT(!isVoter(move.GetSourceSlotId().GetNodeId()));
        UNIT_ASSERT(isVoter(move.GetTargetSlotId().GetNodeId()));
    }

    // the leader cut off with its pile, which keeps running, can't confirm its lease locally once the pile lease runs out with
    // no beat confirmed, so it can't serve the value it has written before the failover
    Y_UNIT_TEST(IsolatedLeaderCannotServeItsOldValue) {
        using namespace NTabletFlatExecutor::NTest;
        using TState = NKikimrBridge::TClusterState;
        using TResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
        TEnvironmentSetup env{{
            .NodeCount = 16,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
            .PrepareRuntime = [](TTestActorSystem& runtime) {
                runtime.GetAppDataBridgeConfig().SetEnableLocalLeaseConfirmation(true);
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
            send(client, pipe, NActors::NewEvent<TEvLeasesTablet::TEvWrite>(1, value));
            UNIT_ASSERT(env.WaitForEdgeActorEvent<TEvLeasesTablet::TEvWriteAck>(client, false, deadline()));
        };
        const auto [oldLeader, oldPipe] = boot(oldClient);
        write(oldClient, oldPipe, 11);
        send(oldClient, oldPipe, NActors::NewEvent<TEvLeasesTablet::TEvRead>(1));
        const auto before = env.WaitForEdgeActorEvent<TEvLeasesTablet::TEvReadResult>(oldClient, false, deadline());
        UNIT_ASSERT(before);
        UNIT_ASSERT_VALUES_EQUAL(before->Get()->Value, 11);

        const auto parts = GetPileGroups(env, 0);
        TActorId executor;
        TFilterChain chain(env);
        TBlockReads reads(chain, tabletId);
        bool readDelivered = false;
        chain.Add([&](ui32, auto& ev) {
            if (ev->GetTypeRewrite() == TEvLeasesTablet::EvRead && ev->GetRecipientRewrite() == oldUserTablet) {
                readDelivered = true;
            }
            if (ev->Recipient == oldClient && ev->GetTypeRewrite() == TEvTablet::EvTabletDead) {
                return false;
            }
            if ((ev->Recipient == oldClient || ev->Recipient == newClient) && ev->GetTypeRewrite() == TEvLocal::EvTabletMetrics) {
                return false; // the leaders run for a while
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
        UNIT_ASSERT_VALUES_EQUAL(reads.Tablet, TSet<ui32>{parts.at(1)});
        UNIT_ASSERT_VALUES_EQUAL(reads.GroupFence, reads.Tablet);
        // Delay the next idle timer until the replacement leader has committed. No client calls the old tablet.
        auto& idle = chain.AddHold([&](IEventHandle& ev) { return !ev.Sender && ev.GetRecipientRewrite() == executor; });
        for (ui32 node = 9; node <= 16; ++node) {
            const auto local = runtime.AllocateEdgeActor(node, __FILE__, __LINE__);
            runtime.WrapInActorContext(local, [&] {
                for (ui32 peer = 1; peer <= 8; ++peer) {
                    TActivationContext::Send(IEventHandle::New(TEvInterconnect::EvDisconnect, 0,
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
        bool gotConfirmation = false;
        chain.Add([&](ui32, auto& ev) {
            if (ev->GetTypeRewrite() == TEvTablet::EvConfirmLeaderResult && ev->Sender == oldLeader &&
                    ev->template Get<TEvTablet::TEvConfirmLeaderResult>()->Status == NKikimrProto::OK) {
                gotConfirmation = true;
            }
            return true;
        });
        UNIT_ASSERT(idle.HasHeld());
        idle.Release();
        send(oldClient, oldPipe, NActors::NewEvent<TEvLeasesTablet::TEvRead>(1));
        const auto readDeadline = runtime.GetClock() + TDuration::Seconds(10);
        runtime.Sim([&] { return !readDelivered && runtime.GetClock() < readDeadline; });
        UNIT_ASSERT_C(readDelivered, "the read did not reach the isolated leader");
        const auto read = env.WaitForEdgeActorEvent<TEvLeasesTablet::TEvReadResult>(oldClient, false, readDeadline);
        UNIT_ASSERT_C(!read || read->Get()->Value == 22, "the isolated leader served a stale read");
        UNIT_ASSERT_C(!gotConfirmation, "the isolated leader confirmed its lease after the failover");

        for (ui32 node = 9; node <= 16; ++node) {
            for (ui32 peer = 1; peer <= 8; ++peer) {
                runtime.ReconnectNodes(node, peer);
            }
        }
        SwitchBridgePileState(env, 1, TState::NOT_SYNCHRONIZED_1);
        WaitUntil(env, [&] { return GetPileState(env, 1) == TState::SYNCHRONIZED; }, "pile rejoined");

        // The replacement leader renews its lease locally on the first read after being idle.
        reads.Clear();
        send(newClient, newPipe, NActors::NewEvent<TEvLeasesTablet::TEvRead>(1));
        const auto retry = env.WaitForEdgeActorEvent<TEvLeasesTablet::TEvReadResult>(newClient, false, deadline());
        UNIT_ASSERT(retry);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get()->Value, 22);
        UNIT_ASSERT_VALUES_EQUAL(reads.Tablet, TSet<ui32>{parts.at(0)});
        UNIT_ASSERT_VALUES_EQUAL(reads.GroupFence, reads.Tablet);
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
            runtime->Send(IEventHandle::New(MakeBlobStorageNodeWardenID(1), sender, request.release()), 1);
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
