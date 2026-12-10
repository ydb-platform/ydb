#include "bridge_config_yaml.h"

#include <ydb/core/base/tabletid.h>
#include <ydb/library/testlib/helpers.h>

namespace {

using namespace NBridgeTest;
using TGetBlock = TEvBlobStorage::TEvGetBlock;
using TGetBlockResult = TEvBlobStorage::TEvGetBlockResult;
constexpr ui64 TabletId = 100500;

TEnvironmentSetup::TSettings MakeSettings(bool allPiles = true) {
    return {
        .NodeCount = 24,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .PrepareRuntime = [allPiles](TTestActorSystem& runtime) {
            runtime.GetAppDataBridgeConfig().SetEnablePrimaryLocalGetBlock(!allPiles);
            runtime.GetAppDataBridgeConfig().SetEnablePileLocalGetBlock(allPiles);
            runtime.GetAppDataBridgeConfig().SetEnableNonUniformStorage(true);
        },
        .LocationGenerator = GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = 3,
        .AutomaticBootstrap = true,
    };
}

std::unique_ptr<TGetBlockResult> ReadBlock(TEnvironmentSetup& env, ui32 groupId, ui32 node, TDuration duration) {
    const auto edge = env.Runtime->AllocateEdgeActor(node, __FILE__, __LINE__);
    env.Runtime->WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, groupId, new TGetBlock(TabletId, env.Runtime->GetClock() + TDuration::Seconds(10), duration), 41);
    });
    auto response = env.WaitForEdgeActorEvent<TGetBlockResult>(edge);
    UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 41);
    return std::unique_ptr<TGetBlockResult>(response->Release().Release());
}

void Block(TEnvironmentSetup& env, ui32 groupId, ui32 node, ui32 generation) {
    const auto edge = env.Runtime->AllocateEdgeActor(node, __FILE__, __LINE__);
    env.Runtime->WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, groupId, new TEvBlobStorage::TEvBlock(TabletId, generation, TInstant::Max()));
    });
    const auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge);
    UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
}

Y_UNIT_TEST_SUITE(BridgeLocalGetBlock) {
    Y_UNIT_TEST_TWIN(LeaderConfirmationUsesGrantedLocalQuorums, allPiles) {
        TEnvironmentSetup env(MakeSettings(allPiles));
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        const auto witnesses = GetPileGroups(env, 0);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 3);

        TSet<ui32> data, role;
        bool legacyReplies = false;
        TFilterChain chain(env);
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGetBlock) {
                const auto& r = ev->Get<TEvBlobStorage::TEvVGetBlock>()->Record;
                if (r.GetTabletId() == TabletId || r.GetTabletId() == BridgePileFenceTabletId) {
                    (r.GetTabletId() == TabletId ? data : role).insert(r.GetVDiskID().GetGroupID());
                }
            } else if (legacyReplies && ev->GetTypeRewrite() == TEvBlobStorage::EvVGetBlockResult) {
                ev->Get<TEvBlobStorage::TEvVGetBlockResult>()->Record.ClearBridgeGroupFence();
            }
            return true;
        });
        auto check = [&](ui32 pile, TDuration duration, ui32 expected, bool local, bool expectRole) {
            data.clear();
            role.clear();
            const auto response = ReadBlock(env, group, pile * 8 + 1, duration);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Status, NKikimrProto::OK, response->ToString());
            UNIT_ASSERT_VALUES_EQUAL(response->BlockedGeneration, expected);
            UNIT_ASSERT_VALUES_EQUAL(data, local ? TSet<ui32>{parts[pile]} : TSet<ui32>(parts.begin(), parts.end()));
            UNIT_ASSERT_VALUES_EQUAL(role, expectRole ? TSet<ui32>{witnesses[pile]} : TSet<ui32>{});
        };
        for (ui32 pile = 0; pile < 3; ++pile) {
            const bool local = allPiles || pile == 0;
            check(pile, NBridge::MaxLocalReadLease, 0, local, local); // an actual NODATA quorum on first use
        }
        Block(env, group, 17, 10);
        // A Block that reached only one pile can still raise the maximum observed by an ordinary GetBlock.
        const auto partial = QueryPileGroup<TEvBlobStorage::TEvBlockResult>(env, parts[2], 17,
            new TEvBlobStorage::TEvBlock(TabletId, 11, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(partial->Status, NKikimrProto::OK);
        for (ui32 pile = 0; pile < 3; ++pile) {
            const bool local = allPiles || pile == 0;
            check(pile, NBridge::MaxLocalReadLease, local && pile != 2 ? 10 : 11, local, local);
            check(pile, {}, 11, false, false);
            check(pile, NBridge::MaxLocalReadLease + TDuration::MicroSeconds(1), 11, false, false);
        }
        legacyReplies = true;
        check(allPiles ? 1 : 0, NBridge::MaxLocalReadLease, 11, false, true);
    }

    Y_UNIT_TEST_TWIN(AssimilationPreservesExplicitTabletBlocksAndVersions, reverse) {
        TEnvironmentSetup env{{.NodeCount = 1, .Erasure = TBlobStorageGroupType::ErasureNone}};
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Seconds(30));
        const ui32 group = env.GetGroups().front();
        const auto edge = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        auto block = [&](TEvBlobStorage::TEvBlock *request) {
            env.Runtime->WrapInActorContext(edge, [&] { SendToBSProxy(edge, group, request); });
            const auto response = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, NKikimrProto::OK, response->Get()->ToString());
        };
        std::map<ui64, ui32> expected;
        for (ui64 id : {MakeTabletID(false, 0x8ffffe), MakeTabletID(false, 0x8fffff)}) {
            block(new TEvBlobStorage::TEvBlock(id, 17, TInstant::Max(), TWriteSource::BlockBlobStorage, 3));
            expected.emplace(id, 17);
            expected.emplace(~id, 3);
        }
        for (ui64 id : {BridgePileFenceTabletId, BridgeGroupFenceTabletId}) {
            block(new TEvBlobStorage::TEvBlock(id, 42, TInstant::Max(), TWriteSource::BridgeLocalGetBlockFence));
        }
        env.Runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, group, new TEvBlobStorage::TEvAssimilate({}, {}, {}, true, reverse));
        });
        const auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvAssimilateResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        std::map<ui64, ui32> blocks;
        for (const auto& entry : result->Get()->Blocks) {
            blocks.emplace(entry.TabletId, entry.BlockedGeneration);
        }
        UNIT_ASSERT_EQUAL(blocks, expected);
    }

    Y_UNIT_TEST_TWIN(DisablingLocalConfirmationWaitsForEveryWitness, interrupt) {
        TEnvironmentSetup env(MakeSettings());
        const auto initial = QueryStorageConfig(env);
        const auto parts = GetPileGroups(env, 0);
        const auto yaml = MakeNextMainConfigYaml(env, [](YAML::Node& config) {
            config["bridge_config"]["enable_pile_local_get_block"] = false;
        });
        bool published = false;
        TFilterChain chain(env);
        auto& lastFence = chain.AddHold([&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() != TEvBlobStorage::EvVBlock) {
                return false;
            }
            const auto& record = ev.Get<TEvBlobStorage::TEvVBlock>()->Record;
            return record.GetTabletId() == BridgePileFenceTabletId && record.GetVDiskID().GetGroupID() == parts.at(2);
        });
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenWriteMetadata::EventType) {
                const auto& config = ev->Get<NStorage::TEvNodeWardenWriteMetadata>()->Record.GetCommittedStorageConfig();
                published |= config.GetGeneration() > initial.GetGeneration() && !config.GetClusterStateDetails().HasLocalGetBlock();
            }
            return true;
        });
        const auto edge = SendDistconf(env, [&](auto& record) {
            auto *cmd = record.MutableReplaceStorageConfig();
            cmd->SetYAML(yaml);
            cmd->SetSkipConsoleValidation(true);
        });
        lastFence.WaitForHeld();
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(!published);
        if (interrupt) {
            const auto failover = SendDistconf(env, [&](auto& record) {
                auto *next = record.MutableSwitchBridgeClusterState()->MutableNewClusterState();
                *next = initial.GetClusterState();
                next->SetGeneration(next->GetGeneration() + 1);
                next->SetPerPileState(2, NKikimrBridge::TClusterState::DISCONNECTED);
            });
            const auto until = env.Runtime->GetClock() + TDuration::Seconds(2);
            const auto interrupted = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(edge, true, until);
            UNIT_ASSERT(interrupted);
            UNIT_ASSERT_EQUAL_C(interrupted->Get()->Record.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::RACE,
                interrupted->Get()->Record.DebugString());
            lastFence.Release();
            const auto result = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(failover);
            UNIT_ASSERT_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
                result->Get()->Record.DebugString());
            return;
        }
        lastFence.Release();
        const auto response = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(edge);
        UNIT_ASSERT_EQUAL_C(response->Get()->Record.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            response->Get()->Record.GetErrorReason());
        UNIT_ASSERT(!QueryStorageConfig(env).GetClusterStateDetails().HasLocalGetBlock());
        for (size_t i = 0; i < parts.size(); ++i) {
            const auto fence = QueryPileGroup<TGetBlockResult>(env, parts[i], i * 8 + 1,
                new TGetBlock(BridgePileFenceTabletId, TInstant::Max()));
            const ui32 epoch = NBridge::GetLocalGetBlockEpoch(initial, TBridgePileId::FromPileIndex(i));
            UNIT_ASSERT(epoch);
            UNIT_ASSERT_VALUES_EQUAL(fence->Status, NKikimrProto::OK);
            UNIT_ASSERT(fence->BlockedGeneration >= epoch);
        }
    }

    Y_UNIT_TEST(PoolCanRetainAnotherPileAndGrantLocalConfirmationsAgain) {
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
        TSet<ui32> fencedParts;
        TFilterChain chain(env);
        auto& lastFence = chain.AddHold([&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() == TEvBlobStorage::EvVBlock) {
                const auto& record = ev.Get<TEvBlobStorage::TEvVBlock>()->Record;
                if (record.GetTabletId() == BridgeGroupFenceTabletId) {
                    const ui32 part = record.GetVDiskID().GetGroupID();
                    fencedParts.insert(part);
                    return part == parts.at(1);
                }
            }
            return false;
        });
        changeMode(false);
        lastFence.WaitForHeld();
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(GetPileGroups(env, group) == parts);
        UNIT_ASSERT_VALUES_EQUAL(fencedParts, TSet<ui32>(parts.begin(), parts.end()));
        lastFence.Release();
        const auto retained = TBridgePileId::FromPileIndex(2);
        WaitUntil(env, [&] {
            const auto info = GetGroupInfo(env, group);
            const auto& state = info.GetBridgeGroupState();
            return !state.GetAuthorityPileId() && NBridge::GetAuthorityPileId(state) == retained;
        }, "pool retained the third pile");
        Block(env, group, 17, 10);
        changeMode(true);
        WaitUntil(env, [&] {
            const auto info = GetGroupInfo(env, group);
            return !NBridge::GetAuthorityPileId(info.GetBridgeGroupState());
        }, "all parts synchronized");
        const ui32 localPart = GetPileGroups(env, group).at(1);
        bool sawLocalProof = false;
        chain.Add([&](ui32, auto& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGetBlock) {
                const auto& record = ev->template Get<TEvBlobStorage::TEvVGetBlock>()->Record;
                if (record.GetTabletId() == TabletId) {
                    UNIT_ASSERT_VALUES_EQUAL(record.GetVDiskID().GetGroupID(), localPart);
                    UNIT_ASSERT(record.GetReadBridgeGroupFence());
                    sawLocalProof = true;
                }
            }
            return true;
        });
        const auto result = ReadBlock(env, group, 9, NBridge::MaxLocalReadLease);
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->BlockedGeneration, 10);
        UNIT_ASSERT(sawLocalProof);
    }

    Y_UNIT_TEST(RejoinRestartsTheLeaseWaitAfterRootLoss) {
        using TState = NKikimrBridge::TClusterState;
        TEnvironmentSetup env(MakeSettings());
        const auto initial = QueryStorageConfig(env);
        const auto pile = TBridgePileId::FromPileIndex(2);
        const auto epoch = NBridge::GetLocalGetBlockEpoch(initial, pile);
        UNIT_ASSERT(epoch);
        SwitchBridgePileState(env, 2, TState::DISCONNECTED);
        TFilterChain chain(env);
        TActorId writer;
        std::optional<TInstant> retired, admitted;
        chain.Add([&](ui32, auto& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvBlock) {
                const auto *block = ev->template Get<TEvBlobStorage::TEvBlock>();
                if (block->TabletId == BridgePileFenceTabletId && block->Generation == epoch) {
                    writer = ev->Sender;
                }
            } else if (writer && ev->Recipient == writer && ev->GetTypeRewrite() == TEvBlobStorage::EvBlockResult &&
                    ev->template Get<TEvBlobStorage::TEvBlockResult>()->Status == NKikimrProto::OK) {
                retired = env.Runtime->GetClock();
            } else if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenWriteMetadata::EventType) {
                const auto& cfg = ev->template Get<NStorage::TEvNodeWardenWriteMetadata>()->Record.GetCommittedStorageConfig();
                if (cfg.HasClusterState() && NBridge::GetPileState(cfg.GetClusterState(), pile) == TState::NOT_SYNCHRONIZED_2 && !admitted) {
                    admitted = env.Runtime->GetClock();
                }
            }
            return true;
        });
        SwitchBridgePileState(env, 2, TState::NOT_SYNCHRONIZED_1);
        WaitUntil(env, [&] { return retired.has_value(); }, "first retirement quorum", TDuration::MilliSeconds(20), 3000);
        const auto first = writer;
        UNIT_ASSERT(!admitted);
        writer = {};
        retired.reset();
        env.RestartNode(first.NodeId());
        WaitUntil(env, [&] { return admitted.has_value(); }, "rejoin after root loss", TDuration::MilliSeconds(100), 1200);
        UNIT_ASSERT(writer && first != writer);
        UNIT_ASSERT(retired && *admitted - *retired >= NBridge::MaxLocalReadLease * 2);
    }

    Y_UNIT_TEST(PrimaryPromotionFencesTheStalePrimaryProxy) {
        TEnvironmentSetup env(MakeSettings(false));
        Block(env, 0, 1, 10);
        const auto initial = QueryStorageConfig(env);
        const auto parts = GetPileGroups(env, 0);
        const auto oldPrimary = TBridgePileId::FromPileIndex(0);
        const ui32 epoch = NBridge::GetLocalGetBlockEpoch(initial, oldPrimary);
        UNIT_ASSERT(epoch);
        const auto stale = env.Runtime->GetNode(1)->ActorSystem->LookupLocalService(MakeBlobStorageProxyID(0));
        TFilterChain chain(env);
        chain.Add([&](ui32, auto& ev) {
            return ev->GetTypeRewrite() != TEvNodeWardenStorageConfig::EventType || ev->GetRecipientRewrite() != stale;
        });
        auto state = initial.GetClusterState();
        TBridgePileId::FromPileIndex(1).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPrimaryPile);
        state.SetPromotedPile(state.GetPrimaryPile());
        state.SetGeneration(state.GetGeneration() + 1);
        const auto promoted = InvokeDistconf(env, [&](auto& cmd) {
            *cmd.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
        });
        UNIT_ASSERT_EQUAL_C(promoted.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK, promoted.DebugString());
        const auto fence = QueryPileGroup<TGetBlockResult>(env, parts.front(), 1, new TGetBlock(BridgePileFenceTabletId, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(fence->Status, NKikimrProto::OK);
        UNIT_ASSERT(fence->BlockedGeneration >= epoch);
        // Only a cross-pile retry can see this higher block on the third part.
        const auto partial = QueryPileGroup<TEvBlobStorage::TEvBlockResult>(env, parts.back(), 17,
            new TEvBlobStorage::TEvBlock(TabletId, 11, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(partial->Status, NKikimrProto::OK);
        bool readOldFence = false;
        chain.Add([&](ui32, auto& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGetBlock) {
                const auto& record = ev->template Get<TEvBlobStorage::TEvVGetBlock>()->Record;
                readOldFence |= record.GetTabletId() == BridgePileFenceTabletId && record.GetVDiskID().GetGroupID() == parts.front();
            }
            return true;
        });
        const auto result = ReadBlock(env, 0, 1, NBridge::MaxLocalReadLease);
        UNIT_ASSERT(readOldFence);
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->BlockedGeneration, 11);
    }

    Y_UNIT_TEST_TWIN(PromotionKeepsGrantsAndDepartureRetiresOnlyTheLeavingPile, hotStandby) {
        const auto departed = hotStandby ? NKikimrBridge::TClusterState::HOT_STANDBY : NKikimrBridge::TClusterState::SUSPENDED;
        TEnvironmentSetup env(MakeSettings());
        constexpr ui32 group = 0;
        env.Sim(TDuration::Seconds(30));
        Block(env, group, 1, 9);
        UNIT_ASSERT_VALUES_EQUAL(ReadBlock(env, group, 9, NBridge::MaxLocalReadLease)->BlockedGeneration, 9);
        const auto parts = GetPileGroups(env, group);
        const auto initial = QueryStorageConfig(env);
        const auto pile = TBridgePileId::FromPileIndex(1);
        const ui32 oldEpoch = NBridge::GetLocalGetBlockEpoch(initial, pile);
        UNIT_ASSERT(oldEpoch);
        const auto stale = env.Runtime->GetNode(9)->ActorSystem->LookupLocalService(MakeBlobStorageProxyID(group));
        bool suspending = false, published = false;
        bool keepStaleProxy = true;
        TFilterChain chain(env);
        auto& retirement = chain.AddHold([&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() == TEvBlobStorage::EvVBlock) {
                const auto& record = ev.Get<TEvBlobStorage::TEvVBlock>()->Record;
                if (record.GetTabletId() == BridgePileFenceTabletId) {
                    UNIT_ASSERT_C(suspending, "changing PRIMARY alone must preserve every grant");
                    UNIT_ASSERT_VALUES_EQUAL(record.GetVDiskID().GetGroupID(), parts.at(1));
                    return true;
                }
            }
            return false;
        });
        chain.Add([&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (keepStaleProxy && ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType && ev->GetRecipientRewrite() == stale) {
                return false; // keep this proxy in pile B on its original config
            }
            if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenWriteMetadata::EventType) {
                const auto& committed = ev->Get<NStorage::TEvNodeWardenWriteMetadata>()->Record.GetCommittedStorageConfig();
                published |= NBridge::GetPileState(committed.GetClusterState(), pile) == departed;
            }
            return true;
        });
        auto state = initial.GetClusterState();
        TBridgePileId::FromPileIndex(2).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPrimaryPile);
        state.SetPromotedPile(state.GetPrimaryPile());
        state.SetGeneration(state.GetGeneration() + 1);
        const auto promoted = InvokeDistconf(env, [&](auto& record) {
            *record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
        });
        UNIT_ASSERT_EQUAL_C(promoted.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK, promoted.GetErrorReason());
        const auto afterPromotion = QueryStorageConfig(env);
        for (size_t i = 0; i < parts.size(); ++i) {
            const auto id = TBridgePileId::FromPileIndex(i);
            UNIT_ASSERT_VALUES_EQUAL(NBridge::GetLocalGetBlockEpoch(afterPromotion, id), NBridge::GetLocalGetBlockEpoch(initial, id));
        }

        suspending = true;
        state = afterPromotion.GetClusterState();
        state.SetPerPileState(1, departed);
        state.SetGeneration(state.GetGeneration() + 1);
        const auto command = SendDistconf(env, [&](auto& record) {
            *record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
        });
        retirement.WaitForHeld();
        env.Sim(TDuration::MilliSeconds(500));
        UNIT_ASSERT(!published);
        retirement.Release();
        const auto suspended = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(command);
        UNIT_ASSERT_EQUAL_C(suspended->Get()->Record.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            suspended->Get()->Record.GetErrorReason());
        UNIT_ASSERT_VALUES_EQUAL(NBridge::GetLocalGetBlockEpoch(QueryStorageConfig(env), pile), 0);

        ui32 restarted = 0;
        for (const auto& disk : initial.GetBlobStorageConfig().GetServiceSet().GetVDisks()) {
            if (disk.GetVDiskID().GetGroupID() == parts.at(1)) {
                const auto& loc = disk.GetVDiskLocation();
                env.Runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(loc.GetNodeID()), {},
                    new TEvBlobStorage::TEvAskRestartVDisk(loc.GetPDiskID(), VDiskIDFromVDiskID(disk.GetVDiskID()))), loc.GetNodeID());
                ++restarted;
            }
        }
        UNIT_ASSERT(restarted);
        env.Sim(TDuration::Seconds(30));
        const auto retired = QueryPileGroup<TGetBlockResult>(env, parts.at(1), 9,
            new TGetBlock(BridgePileFenceTabletId, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(retired->Status, NKikimrProto::OK);
        UNIT_ASSERT(retired->BlockedGeneration >= oldEpoch);

        Block(env, group, 17, 10);
        const auto old = QueryPileGroup<TGetBlockResult>(env, parts.at(1), 9, new TGetBlock(TabletId, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(old->Status, NKikimrProto::OK);
        if (!hotStandby) {
            UNIT_ASSERT_VALUES_EQUAL(old->BlockedGeneration, 9); // a suspended pile misses the new Block
        }
        const auto result = ReadBlock(env, group, 9, NBridge::MaxLocalReadLease);
        UNIT_ASSERT_C(result->Status != NKikimrProto::OK || result->BlockedGeneration >= 10, result->ToString());
        keepStaleProxy = false;

        SwitchBridgePileState(env, 1, NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        WaitUntil(env, [&] {
            return GetPileState(env, 1) == NKikimrBridge::TClusterState::SYNCHRONIZED;
        }, "pile B rejoined");
        const auto rejoined = QueryStorageConfig(env);
        UNIT_ASSERT(NBridge::GetLocalGetBlockEpoch(rejoined, pile) > oldEpoch);
        for (const size_t i : {0, 2}) {
            const auto id = TBridgePileId::FromPileIndex(i);
            UNIT_ASSERT_VALUES_EQUAL(NBridge::GetLocalGetBlockEpoch(rejoined, id), NBridge::GetLocalGetBlockEpoch(initial, id));
        }
        UNIT_ASSERT_VALUES_EQUAL(ReadBlock(env, group, 9, NBridge::MaxLocalReadLease)->BlockedGeneration, 10);
    }
}

} // namespace
