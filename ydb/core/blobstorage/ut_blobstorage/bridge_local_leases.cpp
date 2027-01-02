#include "bridge_config_yaml.h"

#include <ydb/core/base/tabletid.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/library/testlib/helpers.h>

#include <util/system/type_name.h>

namespace {

using namespace NBridgeTest;
using TState = NKikimrBridge::TClusterState;
using TGetBlock = TEvBlobStorage::TEvGetBlock;
using TGetBlockResult = TEvBlobStorage::TEvGetBlockResult;
using TInvokeResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
constexpr ui64 TabletId = 100500;

TEnvironmentSetup::TSettings MakeSettings(bool enabled = true, ui32 piles = 3) {
    return {
        .NodeCount = piles * 8,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .PrepareRuntime = [enabled](TTestActorSystem& runtime) {
            runtime.GetAppDataBridgeConfig().SetEnableLocalLeaseConfirmation(enabled);
            runtime.GetAppDataBridgeConfig().SetEnableNonUniformStorage(true);
        },
        .LocationGenerator = GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = piles,
        .AutomaticBootstrap = true,
    };
}

ui32 NodeOfPile(ui32 pileIndex) {
    return pileIndex * 8 + 1;
}

std::unique_ptr<TGetBlockResult> ReadBlock(TEnvironmentSetup& env, ui32 groupId, ui32 node, TDuration lease) {
    const auto edge = env.Runtime->AllocateEdgeActor(node, __FILE__, __LINE__);
    env.Runtime->WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, groupId, new TGetBlock(TabletId, env.Runtime->GetClock() + TDuration::Seconds(10), lease), 41);
    });
    auto response = env.WaitForEdgeActorEvent<TGetBlockResult>(edge);
    UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 41);
    return std::unique_ptr<TGetBlockResult>(response->Release().Release());
}

void Block(TEnvironmentSetup& env, ui32 groupId, ui32 node, ui32 generation) {
    const auto edge = env.Runtime->AllocateEdgeActor(node, __FILE__, __LINE__);
    env.Runtime->WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, groupId, NActors::NewEvent<TEvBlobStorage::TEvBlock>(TabletId, generation, TInstant::Max()));
    });
    const auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge);
    UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
}

ui32 GetEpoch(const NKikimrBlobStorage::TStorageConfig& config, ui32 pileIndex) {
    const auto *grant = NBridge::GetLocalLeaseGrant(config, TBridgePileId::FromPileIndex(pileIndex));
    return grant ? grant->GetEpoch() : 0;
}

} // namespace

Y_UNIT_TEST_SUITE(BridgeLocalLeases) {
    Y_UNIT_TEST(VotingFailoverAndRejoin) {
        TEnvironmentSetup env(MakeSettings(true, 2));
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        const auto response = ReplaceMainConfig(env, [](YAML::Node& config) {
            config["self_management_config"]["enable_distconf_commit_barrier"] = true;
        });
        UNIT_ASSERT_EQUAL_C(response.GetStatus(), TInvokeResult::OK, response.DebugString());
        const auto initial = QueryStorageConfig(env);
        UNIT_ASSERT(NStorage::IsVotingConfig(initial));
        UNIT_ASSERT(GetEpoch(initial, 1));
        Block(env, group, 1, 10);
        for (ui32 node = 9; node <= 16; ++node) {
            env.StopNode(node);
        }
        env.Sim(TDuration::Seconds(10));
        SwitchBridgePileState(env, 1, TState::DISCONNECTED);
        auto invoke = [&](ui32 pile, auto fill) {
            TInvokeResult result;
            WaitUntil(env, [&] {
                result = InvokeDistconf(env, fill, NodeOfPile(pile));
                return result.GetStatus() != TInvokeResult::RACE && result.GetStatus() != TInvokeResult::NO_QUORUM;
            }, "root in surviving pile", TDuration::MilliSeconds(100), 300, [&] { return result.DebugString(); });
            UNIT_ASSERT_EQUAL_C(result.GetStatus(), TInvokeResult::OK, result.DebugString());
            return result;
        };
        auto checkSurvivor = [&](ui32 pile) {
            const auto result = invoke(pile, [](auto& record) { record.MutableQueryConfig()->SetRequireFresh(true); });
            UNIT_ASSERT(result.HasScepter() && result.GetQueryConfig().GetFresh());
            const auto& config = result.GetQueryConfig().GetConfig();
            const auto& state = config.GetClusterState();
            UNIT_ASSERT_VALUES_EQUAL(TBridgePileId::FromProto(&state, &TState::GetPrimaryPile).GetPileIndex(), pile);
            UNIT_ASSERT_EQUAL(state.GetPerPileState(1 - pile), TState::DISCONNECTED);
            UNIT_ASSERT(!GetEpoch(config, 1 - pile));
            UNIT_ASSERT(GetEpoch(config, pile));
        };
        checkSurvivor(0);
        Block(env, group, 1, 11);
        for (ui32 node = 9; node <= 16; ++node) {
            env.StartNode(node);
        }
        SwitchBridgePileState(env, 1, TState::NOT_SYNCHRONIZED_1);
        WaitForPileState(env, 1, TState::SYNCHRONIZED);
        const auto rejoined = QueryStorageConfig(env);
        UNIT_ASSERT(NStorage::IsVotingConfig(rejoined));
        UNIT_ASSERT(GetEpoch(rejoined, 1) > GetEpoch(initial, 1));
        TFilterChain chain(env);
        TBlockReads reads(chain, TabletId);
        WaitUntil(env, [&] {
            reads.Clear();
            const auto response = ReadBlock(env, group, NodeOfPile(1), NBridge::MaxLocalLease);
            return response->Status == NKikimrProto::OK && response->BlockedGeneration == 11
                && reads.Tablet == TSet<ui32>{parts[1]} && reads.GroupFence == TSet<ui32>{parts[1]};
        }, "local confirmation after voting rejoin", TDuration::Seconds(1), 60);

        for (ui32 node = 1; node <= 8; ++node) {
            env.StopNode(node);
        }
        auto next = rejoined.GetClusterState();
        next.SetGeneration(next.GetGeneration() + 1);
        next.SetPerPileState(0, TState::DISCONNECTED);
        TBridgePileId::FromPileIndex(1).CopyToProto(&next, &TState::SetPrimaryPile);
        next.SetPromotedPile(next.GetPrimaryPile());
        invoke(1, [&](auto& record) { *record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = next; });
        checkSurvivor(1);
    }

    // the lease of the leader is confirmed by the block in the local part of the group and its fence while the node holds
    // the lease of its pile; requests without a short enough lease go to every pile
    Y_UNIT_TEST(ConfirmsLeaseInLocalPile) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 3);
        TFilterChain chain(env);
        TBlockReads reads(chain, TabletId);
        auto check = [&](ui32 pile, TDuration lease, ui32 expected, bool local) {
            reads.Clear();
            const auto response = ReadBlock(env, group, NodeOfPile(pile), lease);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Status, NKikimrProto::OK, response->ToString());
            UNIT_ASSERT_VALUES_EQUAL(response->BlockedGeneration, expected);
            UNIT_ASSERT_VALUES_EQUAL(reads.Tablet, local ? TSet<ui32>{parts[pile]} : TSet<ui32>(parts.begin(), parts.end()));
            UNIT_ASSERT_VALUES_EQUAL(reads.GroupFence, local ? TSet<ui32>{parts[pile]} : TSet<ui32>{});
        };
        for (ui32 pile = 0; pile < 3; ++pile) {
            check(pile, NBridge::MaxLocalLease, 0, true);
        }
        Block(env, group, 1, 10);
        // the block that has reached only one pile is seen only by the requests going there
        const auto partial = QueryPileGroup<TEvBlobStorage::TEvBlockResult>(env, parts[2], NodeOfPile(2),
            NActors::NewEvent<TEvBlobStorage::TEvBlock>(TabletId, 11, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(partial->Status, NKikimrProto::OK);
        for (ui32 pile = 0; pile < 3; ++pile) {
            check(pile, NBridge::MaxLocalLease, pile == 2 ? 11 : 10, true);
            check(pile, {}, 11, false);
            check(pile, NBridge::MaxLocalLease + TDuration::MicroSeconds(1), 11, false);
        }

        // A fenced local part sends the confirmation back through every pile, even if its own tablet block is older.
        const auto fence = QueryPileGroup<TEvBlobStorage::TEvBlockResult>(env, parts[1], NodeOfPile(1),
            NActors::NewEvent<TEvBlobStorage::TEvBlock>(BridgeGroupFenceTabletId, GetGroupInfo(env, group).GetGroupGeneration(), TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(fence->Status, NKikimrProto::OK);
        reads.Clear();
        const auto result = ReadBlock(env, group, NodeOfPile(1), NBridge::MaxLocalLease);
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->BlockedGeneration, 11);
        UNIT_ASSERT_VALUES_EQUAL(reads.Tablet, TSet<ui32>(parts.begin(), parts.end()));
        UNIT_ASSERT_VALUES_EQUAL(reads.GroupFence, TSet<ui32>{parts[1]});
    }

    // enabling starts a cluster state, and the grants trust only the group states BSC makes for it knowing the grants
    // (no part stops getting blocks unfenced then), so BSC renews them; disabling stops local confirmations at once
    Y_UNIT_TEST(EnableRefreshesGroupsAndDisableStops) {
        TEnvironmentSetup env(MakeSettings(false));
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        const ui32 generation = GetGroupInfo(env, group).GetGroupGeneration();
        TFilterChain chain(env);
        TBlockReads reads(chain, TabletId);
        auto setEnabled = [&](bool enabled) {
            const auto response = ReplaceMainConfig(env, [&](YAML::Node& config) {
                config["bridge_config"]["enable_local_lease_confirmation"] = enabled;
            });
            UNIT_ASSERT_EQUAL_C(response.GetStatus(), TInvokeResult::OK, response.DebugString());
        };
        auto local = [&] {
            reads.Clear();
            UNIT_ASSERT_VALUES_EQUAL(ReadBlock(env, group, NodeOfPile(1), NBridge::MaxLocalLease)->Status, NKikimrProto::OK);
            return reads.Tablet == TSet<ui32>{parts[1]};
        };
        UNIT_ASSERT(!local());
        const ui64 clusterStateGeneration = QueryStorageConfig(env).GetClusterState().GetGeneration();
        UNIT_ASSERT_VALUES_EQUAL(GetGroupInfo(env, group).GetBridgeGroupState().GetClusterStateGeneration(),
            clusterStateGeneration);

        setEnabled(true);
        const auto config = QueryStorageConfig(env);
        UNIT_ASSERT(GetEpoch(config, 1));
        UNIT_ASSERT_VALUES_EQUAL(config.GetClusterState().GetGeneration(), clusterStateGeneration + 1);
        const auto *grant = NBridge::GetLocalLeaseGrant(config, TBridgePileId::FromPileIndex(1));
        UNIT_ASSERT_VALUES_EQUAL(grant->GetMinGroupClusterStateGeneration(), clusterStateGeneration + 1);
        WaitUntil(env, local, "local confirmation", TDuration::Seconds(1), 60);
        const auto info = GetGroupInfo(env, group);
        UNIT_ASSERT(generation < info.GetGroupGeneration());
        UNIT_ASSERT(config.GetClusterState().GetGeneration() <= info.GetBridgeGroupState().GetClusterStateGeneration());

        setEnabled(false);
        UNIT_ASSERT(!GetEpoch(QueryStorageConfig(env), 1));
        UNIT_ASSERT(!local());
        UNIT_ASSERT_VALUES_EQUAL(GetGroupInfo(env, group).GetGroupGeneration(), info.GetGroupGeneration());
    }

    Y_UNIT_TEST_TWIN(EnableWithOfflineStaticNode, partitioned) {
        TEnvironmentSetup env(MakeExpandableSettings());
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);
        const ui32 node = NodeOfPile(1);
        if (partitioned) {
            const auto edge = env.Runtime->AllocateEdgeActor(node, __FILE__, __LINE__);
            env.Runtime->WrapInActorContext(edge, [&] {
                for (ui32 peer = 1; peer <= env.ConfiguredNodeCount; ++peer) {
                    if (peer != node) {
                        TActivationContext::Send(IEventHandle::New(TEvInterconnect::EvDisconnect, 0,
                            TActivationContext::InterconnectProxy(peer), {}, nullptr, 0));
                    }
                }
            });
        } else {
            env.StopNode(node);
        }
        env.Sim(TDuration::Seconds(10));

        // Enabling local leases together with another feature must still satisfy that feature's requirements.
        auto response = ReplaceMainConfig(env, [](YAML::Node& config) {
            config["bridge_config"]["enable_non_uniform_storage"] = true;
            config["bridge_config"]["enable_local_lease_confirmation"] = true;
        });
        UNIT_ASSERT_EQUAL_C(response.GetStatus(), TInvokeResult::ERROR, response.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorReason(), "Some static nodes did not report their BridgeConfig");

        response = ReplaceMainConfig(env, [](YAML::Node& config) {
            config["bridge_config"]["enable_local_lease_confirmation"] = true;
        });
        UNIT_ASSERT_EQUAL_C(response.GetStatus(), TInvokeResult::OK, response.DebugString());
        UNIT_ASSERT(GetEpoch(QueryStorageConfig(env), 1));

        if (partitioned) {
            for (ui32 peer = 1; peer <= env.ConfiguredNodeCount; ++peer) {
                if (peer != node) {
                    env.Runtime->ReconnectNodes(node, peer);
                }
            }
        } else {
            env.StartNode(node);
        }
        TFilterChain chain(env);
        TBlockReads reads(chain, TabletId);
        WaitUntil(env, [&] {
            reads.Clear();
            const auto block = ReadBlock(env, group, node, NBridge::MaxLocalLease);
            return block->Status == NKikimrProto::OK && reads.Tablet == TSet<ui32>{parts[1]} &&
                reads.GroupFence == TSet<ui32>{parts[1]};
        }, "local confirmation on the returning node", TDuration::Seconds(1), 60);
    }

    Y_UNIT_TEST_TWIN(EnableRequiresEveryConnectedNode, missingReport) {
        TEnvironmentSetup env(MakeSettings(false));
        env.Sim(TDuration::Seconds(30));
        bool intercepted = false;
        TFilterChain chain(env);
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (!intercepted && ev->InterconnectSession && ev->GetTypeRewrite() == NStorage::TEvNodeConfigGather::EventType) {
                auto& record = ev->Get<NStorage::TEvNodeConfigGather>()->Record;
                if (record.HasCollectBridgeCapability()) {
                    intercepted = true;
                    if (missingReport) {
                        return false;
                    }
                    record.MutableCollectBridgeCapability()->MutableFeatureLevels(0)->SetLevel(
                        NStorage::BridgeFeatureLevelBackupPile);
                }
            }
            return true;
        });
        const auto response = ReplaceMainConfig(env, [](YAML::Node& config) {
            config["bridge_config"]["enable_local_lease_confirmation"] = true;
        });
        UNIT_ASSERT(intercepted);
        UNIT_ASSERT_EQUAL_C(response.GetStatus(), TInvokeResult::ERROR, response.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorReason(), missingReport
            ? "Some static nodes did not report their BridgeConfig" : "version not supporting the bridge features");
        UNIT_ASSERT(!GetEpoch(QueryStorageConfig(env), 1));
    }

    // changing the primary pile keeps every grant; the pile taken down stops getting its lease extended, and the cluster
    // state is published once the lease has run out, so that the proxy there knowing nothing of it can't confirm the lease
    // of the leader; the pile gets the new grant when back
    Y_UNIT_TEST_TWIN(TakedownWaitsOutPileLease, hotStandby) {
        const auto departed = hotStandby ? TState::HOT_STANDBY : TState::SUSPENDED;
        TEnvironmentSetup env(MakeSettings());
        constexpr ui32 group = 0;
        env.Sim(TDuration::Seconds(30));
        Block(env, group, 1, 9);
        UNIT_ASSERT_VALUES_EQUAL(ReadBlock(env, group, NodeOfPile(1), NBridge::MaxLocalLease)->BlockedGeneration, 9);
        const auto parts = GetPileGroups(env, group);
        const auto initial = QueryStorageConfig(env);
        const ui32 oldEpoch = GetEpoch(initial, 1);
        UNIT_ASSERT(oldEpoch);
        const auto stale = env.Runtime->GetNode(NodeOfPile(1))->ActorSystem->LookupLocalService(MakeBlobStorageProxyID(group));
        bool keepStaleProxy = true;
        std::optional<TInstant> published;
        TFilterChain chain(env);
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (keepStaleProxy && ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType && ev->GetRecipientRewrite() == stale) {
                return false; // the proxy in the pile being taken down keeps the original config
            }
            if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenWriteMetadata::EventType && !published) {
                const auto& committed = ev->Get<NStorage::TEvNodeWardenWriteMetadata>()->Record.GetCommittedStorageConfig();
                if (committed.GetClusterState().GetPerPileState(1) == departed) {
                    published = env.Runtime->GetClock();
                }
            }
            return true;
        });

        auto state = initial.GetClusterState();
        TBridgePileId::FromPileIndex(2).CopyToProto(&state, &TState::SetPrimaryPile);
        state.SetPromotedPile(state.GetPrimaryPile());
        state.SetGeneration(state.GetGeneration() + 1);
        const auto promoted = InvokeDistconf(env, [&](auto& record) {
            *record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
        });
        UNIT_ASSERT_EQUAL_C(promoted.GetStatus(), TInvokeResult::OK, promoted.GetErrorReason());
        const auto afterPromotion = QueryStorageConfig(env);
        for (ui32 i = 0; i < 3; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(GetEpoch(afterPromotion, i), GetEpoch(initial, i));
        }

        state = afterPromotion.GetClusterState();
        state.SetPerPileState(1, departed);
        state.SetGeneration(state.GetGeneration() + 1);
        const TInstant start = env.Runtime->GetClock();
        const auto result = InvokeDistconf(env, [&](auto& record) {
            *record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
        });
        UNIT_ASSERT_EQUAL_C(result.GetStatus(), TInvokeResult::OK, result.GetErrorReason());
        UNIT_ASSERT(published);
        // the last beat extending the lease may have been made one period before the start
        UNIT_ASSERT_C(NBridge::PileLeaseDuration - NBridge::PileLeaseBeatPeriod <= *published - start, *published - start);
        UNIT_ASSERT(!GetEpoch(QueryStorageConfig(env), 1));

        // the block made with the pile out of data quorum is still seen by the proxy there
        Block(env, group, 1, 10);
        const auto old = QueryPileGroup<TGetBlockResult>(env, parts[1], NodeOfPile(1), new TGetBlock(TabletId, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(old->Status, NKikimrProto::OK);
        if (!hotStandby) {
            UNIT_ASSERT_VALUES_EQUAL(old->BlockedGeneration, 9);
        }
        const auto read = ReadBlock(env, group, NodeOfPile(1), NBridge::MaxLocalLease);
        UNIT_ASSERT_C(read->Status != NKikimrProto::OK || read->BlockedGeneration >= 10, read->ToString());
        keepStaleProxy = false;

        SwitchBridgePileState(env, 1, TState::NOT_SYNCHRONIZED_1);
        WaitUntil(env, [&] { return GetPileState(env, 1) == TState::SYNCHRONIZED; }, "pile rejoined");
        const auto rejoined = QueryStorageConfig(env);
        UNIT_ASSERT(oldEpoch < GetEpoch(rejoined, 1));
        for (const ui32 i : {0, 2}) {
            UNIT_ASSERT_VALUES_EQUAL(GetEpoch(rejoined, i), GetEpoch(initial, i));
        }
        TBlockReads reads(chain, TabletId);
        WaitUntil(env, [&] {
            reads.Clear();
            const auto read = ReadBlock(env, group, NodeOfPile(1), NBridge::MaxLocalLease);
            UNIT_ASSERT_VALUES_EQUAL(read->BlockedGeneration, 10);
            return reads.Tablet == TSet<ui32>{parts[1]};
        }, "local confirmation in the pile back", TDuration::MilliSeconds(100), 100);
        // the other piles have kept their grants and go on confirming leases locally
        for (const ui32 i : {0, 2}) {
            reads.Clear();
            const auto read = ReadBlock(env, group, NodeOfPile(i), NBridge::MaxLocalLease);
            UNIT_ASSERT_VALUES_EQUAL(read->BlockedGeneration, 10);
            UNIT_ASSERT_VALUES_EQUAL(reads.Tablet, TSet<ui32>{parts[i]});
        }
    }

    // the takedown waiting out the lease of the pile yields to the failover queued meanwhile, even when the end of the wait
    // comes before the notification of the failover
    Y_UNIT_TEST(LeaseWaitYieldsToQueuedFailover) {
        TEnvironmentSetup env(MakeSettings());
        env.Sim(TDuration::Seconds(30));
        TFilterChain chain(env);
        // the operation gets the start of its execution, then the end of the wait, both as events without sender and body
        THashSet<TActorId> started;
        std::optional<TActorId> waiting;
        auto& held = chain.AddHold([&](IEventHandle& ev) {
            const TActorId recipient = ev.GetRecipientRewrite();
            if (waiting) {
                return recipient == *waiting; // the notification of the failover too
            } else if (ev.Sender || ev.HasEvent() || ev.HasBuffer()) {
                return false;
            }
            IActor *actor = env.Runtime->GetActor(recipient);
            if (!actor || !TypeName(*actor).Contains("TInvokeRequestHandlerActor") || started.insert(recipient).second) {
                return false;
            }
            waiting = recipient;
            return true;
        });
        const auto initial = QueryStorageConfig(env).GetClusterState();
        auto switchTo = [&](ui32 pileIndex, TState::EPileState pileState) {
            auto state = initial;
            state.SetPerPileState(pileIndex, pileState);
            state.SetGeneration(state.GetGeneration() + 1);
            return SendDistconf(env, [&](auto& record) {
                *record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
            });
        };
        const auto takedown = switchTo(1, TState::SUSPENDED);
        WaitUntil(env, [&] { return held.HasHeld(); }, "pile lease waited out", TDuration::MilliSeconds(10), 1000);
        const auto failover = switchTo(2, TState::DISCONNECTED);
        env.Sim(TDuration::Seconds(1));
        held.Release();

        const auto result = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(takedown);
        const auto& record = result->Get()->Record;
        UNIT_ASSERT_EQUAL_C(record.GetStatus(), TInvokeResult::RACE, record.GetErrorReason());
        UNIT_ASSERT_STRING_CONTAINS(record.GetErrorReason(), "interrupted by bridge failover");
        const auto done = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(failover);
        UNIT_ASSERT_EQUAL_C(done->Get()->Record.GetStatus(), TInvokeResult::OK, done->Get()->Record.GetErrorReason());
        UNIT_ASSERT_EQUAL(GetPileState(env, 1), TState::SYNCHRONIZED);
        // the takedown has stopped extending the lease of the pile only while it has been running
        TBlockReads reads(chain, TabletId);
        const auto parts = GetPileGroups(env, 0);
        WaitUntil(env, [&] {
            reads.Clear();
            UNIT_ASSERT_VALUES_EQUAL(ReadBlock(env, 0, NodeOfPile(1), NBridge::MaxLocalLease)->Status, NKikimrProto::OK);
            return reads.Tablet == TSet<ui32>{parts[1]};
        }, "local confirmation in the pile kept", TDuration::MilliSeconds(100), 100);
    }

    // the root holding the takedown at the gate goes away; the next root finds the proposal persisted, extends the grant
    // it retires no more, and applies it only once the leases from the beats confirmed before may have run out, as the
    // takedown could have got no further
    Y_UNIT_TEST(RecoveredTakedownWaitsOutPileLease) {
        TEnvironmentSetup env(MakeSettings());
        env.Sim(TDuration::Seconds(30));
        const auto query = InvokeDistconf(env, [](auto& record) { record.MutableQueryConfig(); });
        UNIT_ASSERT_C(query.GetStatus() == TInvokeResult::OK && query.HasScepter(), query.DebugString());
        const ui32 root = query.GetScepter().GetNodeId();
        const ui32 nodeId = root == 1 ? 2 : 1;
        const auto& initial = query.GetQueryConfig().GetConfig();
        UNIT_ASSERT(GetEpoch(initial, 1));
        TFilterChain chain(env);
        bool inflate = true;
        bool held = false;
        std::optional<TInstant> found;
        std::optional<TInstant> applied;
        NKikimrBlobStorage::TStorageConfig config; // the one applied
        ui32 beatsWaiting = 0; // the ones made while the root waits
        ui32 beatsExtending = 0; // of them, extending the grant of the pile
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            using TPropose = NKikimrBlobStorage::TEvNodeConfigGather::TProposeStorageConfig;
            using TGrant = NKikimrBlobStorage::TEvNodeConfigBeat::TGrant;
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvNodeConfigBeat) {
                if (found && !applied && *found + NBridge::PileLeaseBeatPeriod < env.Runtime->GetClock()) {
                    ++beatsWaiting;
                    for (const auto& grant : ev->Get<NStorage::TEvNodeConfigBeat>()->Record.GetGrants()) {
                        if (TBridgePileId::FromProto(&grant, &TGrant::GetBridgePileId) == TBridgePileId::FromPileIndex(1)) {
                            ++beatsExtending;
                        }
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvNodeConfigGather) {
                auto& record = ev->Get<NStorage::TEvNodeConfigGather>()->Record;
                if (inflate && record.HasProposeStorageConfig()) {
                    for (auto& status : *record.MutableProposeStorageConfig()->MutableStatus()) {
                        if (status.GetStatus() == TPropose::ACCEPTED && !status.GetCommit()) {
                            // as the node having restarted lately reports, but longer, so that the gate holds it
                            status.AddPileLeaseHorizons()->SetRemainingUs(TDuration::Minutes(1).MicroSeconds());
                            held = true;
                        }
                    }
                } else if (!found && record.HasCollectConfigs()) {
                    for (const auto& item : record.GetCollectConfigs().GetProposedConfigs()) {
                        if (item.GetConfig().GetGeneration() > initial.GetGeneration()) {
                            found = env.Runtime->GetClock();
                        }
                    }
                }
            } else if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenWriteMetadata::EventType && !applied) {
                const auto& committed = ev->Get<NStorage::TEvNodeWardenWriteMetadata>()->Record.GetCommittedStorageConfig();
                if (committed.GetClusterState().GetPerPileState(1) == TState::SUSPENDED) {
                    applied = env.Runtime->GetClock();
                    config = committed;
                }
            }
            return true;
        });

        auto state = initial.GetClusterState();
        state.SetPerPileState(1, TState::SUSPENDED);
        state.SetGeneration(state.GetGeneration() + 1);
        const auto takedown = SendDistconf(env, [&](auto& record) {
            *record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
        }, nodeId);
        // RestartNode can dispatch the reply before the edge actor starts waiting.
        auto& takedownReply = chain.AddHold([takedown](IEventHandle& ev) {
            return ev.GetTypeRewrite() == NStorage::TEvNodeConfigInvokeOnRootResult::EventType
                && ev.GetRecipientRewrite() == takedown;
        });
        WaitUntil(env, [&] { return held; }, "takedown held at the gate", TDuration::MilliSeconds(10), 1000);
        env.Sim(TDuration::MilliSeconds(100));
        inflate = false;
        UNIT_ASSERT(!found && !applied);

        env.RestartNode(root);
        takedownReply.Release();
        env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(takedown); // whatever the outcome
        WaitUntil(env, [&] { return applied.has_value(); }, "recovered takedown applied", TDuration::MilliSeconds(100), 600);
        UNIT_ASSERT(found);
        UNIT_ASSERT_C(NBridge::PileLeaseDuration <= *applied - *found, *applied - *found);
        UNIT_ASSERT(beatsWaiting);
        UNIT_ASSERT_VALUES_EQUAL(beatsExtending, 0);
        UNIT_ASSERT(!GetEpoch(config, 1));
        UNIT_ASSERT(GetEpoch(config, 0));
    }

    // the node getting no confirmations of beats stops confirming leases locally once its pile lease runs out, while the
    // other nodes go on, and resumes when they come again
    Y_UNIT_TEST(NodeWithoutConfirmedBeatsStopsLocalConfirmation) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        TFilterChain chain(env);
        TBlockReads reads(chain, TabletId);
        THashSet<ui32> beaten; // the root gets no beats
        THashSet<ui32> relaying; // the root and the nodes relaying the beats to their children
        ui32 cutNode = 0;
        bool strip = true;
        chain.Add([&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvNodeConfigBeat) {
                beaten.insert(nodeId);
                relaying.insert(ev->Sender.NodeId());
                if (strip && nodeId == cutNode) {
                    ev->Get<NStorage::TEvNodeConfigBeat>()->Record.ClearConfirmation();
                }
            }
            return true;
        });
        env.Sim(TDuration::Seconds(1));
        // a leaf of the binding tree, so that the nodes the one cut off would relay the beats to don't get cut off too
        for (ui32 node = NodeOfPile(0); node < NodeOfPile(3) && !cutNode; ++node) {
            if (beaten.contains(node) && !relaying.contains(node)) {
                cutNode = node;
            }
        }
        UNIT_ASSERT(cutNode);
        auto local = [&](ui32 node) {
            reads.Clear();
            const auto response = ReadBlock(env, group, node, NBridge::MaxLocalLease);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Status, NKikimrProto::OK, response->ToString());
            return reads.Tablet.size() == 1;
        };
        env.Sim(NBridge::PileLeaseDuration);
        UNIT_ASSERT(!local(cutNode));
        for (ui32 pile = 0; pile < 3; ++pile) {
            bool any = false;
            for (ui32 node = NodeOfPile(pile); node < NodeOfPile(pile + 1) && !any; ++node) {
                any = node != cutNode && local(node);
            }
            UNIT_ASSERT_C(any, pile);
        }
        strip = false;
        WaitUntil(env, [&] { return local(cutNode); }, "local confirmation resumed", TDuration::MilliSeconds(100), 100);
    }

    // A pending confirmation gets one response even when the local part never replies.
    Y_UNIT_TEST_TWIN(InterruptedLocalConfirmation, stopProxy) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        const ui32 node = NodeOfPile(1);
        const auto edge = env.Runtime->AllocateEdgeActor(node, __FILE__, __LINE__);
        TFilterChain chain(env);
        TBlockReads reads(chain, TabletId);
        auto& fence = chain.AddHold([](IEventHandle& ev) {
            return ev.GetTypeRewrite() == TEvBlobStorage::EvGetBlockResult &&
                ev.Get<TGetBlockResult>()->TabletId == BridgeGroupFenceTabletId;
        });
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, group, new TGetBlock(TabletId, TInstant::Max(), NBridge::MaxLocalLease));
        });
        fence.WaitForHeld();
        UNIT_ASSERT_VALUES_EQUAL(reads.Tablet, TSet<ui32>{parts[1]});
        reads.Clear();
        if (stopProxy) {
            const auto proxy = env.Runtime->GetNode(node)->ActorSystem->LookupLocalService(MakeBlobStorageProxyID(group));
            env.Runtime->Send(IEventHandle::New(TEvents::TSystem::Poison, 0, proxy, {}, nullptr, 0), node);
        } else {
            // The proxy can reply while the test is still waiting for Distconf.
            auto& reply = chain.AddHold([&](IEventHandle& ev) { return ev.Recipient == edge; });
            SwitchBridgePileState(env, 1, TState::SUSPENDED);
            reply.Release();
        }
        const auto response = env.WaitForEdgeActorEvent<TGetBlockResult>(edge, false,
            env.Runtime->GetClock() + TDuration::Seconds(10));
        UNIT_ASSERT(response);
        if (stopProxy) {
            UNIT_ASSERT_VALUES_UNEQUAL(response->Get()->Status, NKikimrProto::OK);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(reads.Tablet, (TSet<ui32>{parts[0], parts[2]}));
        }
        fence.Release();
        const auto late = env.WaitForEdgeActorEvent<TGetBlockResult>(edge, false,
            env.Runtime->GetClock() + TDuration::Seconds(5));
        UNIT_ASSERT(!late);
    }

    // the part of a group stops getting blocks once the pool keeps only another pile; the group fence goes to every part
    // before that, and the parts made when the pool gets bridged again are trusted at once
    Y_UNIT_TEST(PoolConversionFencesGroupFirst) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        auto changeMode = [&](bool bridged) {
            NKikimrBlobStorage::TConfigRequest request;
            auto *cmd = request.AddCommand()->MutableChangeStoragePoolBridgeMode();
            cmd->SetBoxId(1);
            cmd->SetStoragePoolId(1);
            cmd->SetItemConfigGeneration(ReadStoragePool(env, 1).GetItemConfigGeneration());
            cmd->SetBridgeMode(bridged);
            if (!bridged) {
                cmd->SetRetainPileName("pile_3");
            }
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        };
        TSet<ui32> fenced;
        TFilterChain chain(env);
        auto& fence = HoldGroupFence(chain, fenced, parts[1]);
        changeMode(false);
        fence.WaitForHeld();
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(GetPileGroups(env, group) == parts);
        UNIT_ASSERT_VALUES_EQUAL(fenced, TSet<ui32>(parts.begin(), parts.end()));
        fence.Release();
        WaitUntil(env, [&] {
            const auto info = GetGroupInfo(env, group);
            const auto& state = info.GetBridgeGroupState();
            return !state.GetAuthorityPileId() && NBridge::GetAuthorityPileId(state) == TBridgePileId::FromPileIndex(2);
        }, "pool retained the third pile");

        Block(env, group, NodeOfPile(2), 10);
        changeMode(true);
        WaitUntil(env, [&] { return !NBridge::GetAuthorityPileId(GetGroupInfo(env, group).GetBridgeGroupState()); },
            "all parts synchronized");
        const ui32 localPart = GetPileGroups(env, group).at(1);
        TBlockReads reads(chain, TabletId);
        const auto result = ReadBlock(env, group, NodeOfPile(1), NBridge::MaxLocalLease);
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->BlockedGeneration, 10);
        UNIT_ASSERT_VALUES_EQUAL(reads.Tablet, TSet<ui32>{localPart});
    }
}
