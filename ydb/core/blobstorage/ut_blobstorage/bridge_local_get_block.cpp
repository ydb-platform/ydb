#include "bridge_common.h"

#include <ydb/core/base/tabletid.h>

namespace {

using namespace NBridgeTest;
using TGetBlock = TEvBlobStorage::TEvGetBlock;
using TGetBlockResult = TEvBlobStorage::TEvGetBlockResult;
constexpr ui64 TabletId = 100500;

TEnvironmentSetup::TSettings MakeSettings() {
    return {
        .NodeCount = 24,
        .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        .PrepareRuntime = [](TTestActorSystem& runtime) {
            runtime.GetAppDataBridgeConfig().SetEnablePrimaryLocalGetBlock(true);
            runtime.GetAppDataBridgeConfig().SetEnableNonUniformStorage(true);
        },
        .LocationGenerator = GetBridgedLocation,
        .SelfManagementConfig = true,
        .NumPiles = 3,
        .AutomaticBootstrap = true,
    };
}

std::unique_ptr<TGetBlockResult> ReadBlock(TEnvironmentSetup& env, ui32 groupId, ui32 node, bool confirm) {
    const auto edge = env.Runtime->AllocateEdgeActor(node, __FILE__, __LINE__);
    env.Runtime->WrapInActorContext(edge, [&] {
        SendToBSProxy(edge, groupId, new TGetBlock(TabletId, env.Runtime->GetClock() + TDuration::Seconds(10), confirm), 41);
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
    Y_UNIT_TEST(OnlyPrimaryLeaderConfirmationUsesLocalQuorums) {
        TEnvironmentSetup env(MakeSettings());
        const ui32 group = CreatePoolAndGetGroup(env);
        const auto parts = GetPileGroups(env, group);
        const auto witness = GetPileGroups(env, 0).at(0);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 3);

        TSet<ui32> data, role;
        bool legacyReplies = false;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGetBlock) {
                const auto& r = ev->Get<TEvBlobStorage::TEvVGetBlock>()->Record;
                if (r.GetTabletId() == TabletId || r.GetTabletId() == BridgePrimaryFenceTabletId) {
                    (r.GetTabletId() == TabletId ? data : role).insert(r.GetVDiskID().GetGroupID());
                }
            } else if (legacyReplies && ev->GetTypeRewrite() == TEvBlobStorage::EvVGetBlockResult) {
                ev->Get<TEvBlobStorage::TEvVGetBlockResult>()->Record.ClearBridgeGroupFence();
            }
            return true;
        };
        auto check = [&](ui32 node, bool confirm, ui32 expected, bool local, bool expectRole) {
            data.clear();
            role.clear();
            const auto response = ReadBlock(env, group, node, confirm);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Status, NKikimrProto::OK, response->ToString());
            UNIT_ASSERT_VALUES_EQUAL(response->BlockedGeneration, expected);
            UNIT_ASSERT_VALUES_EQUAL(data, local ? TSet<ui32>{parts[0]} : TSet<ui32>(parts.begin(), parts.end()));
            UNIT_ASSERT_VALUES_EQUAL(role, expectRole ? TSet<ui32>{witness} : TSet<ui32>{});
        };
        check(1, true, 0, true, true); // an actual NODATA quorum on first use
        Block(env, group, 17, 10);
        check(1, true, 10, true, true);
        // A Block that reached only one pile can still raise the maximum observed by an ordinary GetBlock.
        const auto partial = QueryPileGroup<TEvBlobStorage::TEvBlockResult>(env, parts[2], 17,
            new TEvBlobStorage::TEvBlock(TabletId, 11, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(partial->Status, NKikimrProto::OK);
        check(1, false, 11, false, false);
        check(17, true, 11, false, false);
        legacyReplies = true;
        check(1, true, 11, false, true);
        env.Runtime->FilterFunction = {};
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
        TActorId controller;
        ui64 cookie = 0;
        TEventHold ack(env, [&](IEventHandle& ev) {
            if (ev.GetTypeRewrite() == TEvBlobStorage::EvBlock && ev.Get<TEvBlobStorage::TEvBlock>()->TabletId == BridgeGroupFenceTabletId) {
                controller = ev.Sender;
                cookie = ev.Cookie;
            }
            return controller && ev.GetTypeRewrite() == TEvBlobStorage::EvBlockResult && ev.GetRecipientRewrite() == controller && ev.Cookie == cookie;
        });
        env.Runtime->FilterFunction = [&](ui32 node, auto& ev) { return ack.Filter(node, ev); };
        changeMode(false);
        ack.WaitForHeld();
        env.Sim(TDuration::Minutes(1));
        UNIT_ASSERT(GetPileGroups(env, group) == parts);
        ack.Release();
        env.Runtime->FilterFunction = {};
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
        const ui32 primary = GetPileGroups(env, group).front();
        bool sawLocalProof = false;
        env.Runtime->FilterFunction = [&](ui32, auto& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGetBlock) {
                const auto& record = ev->template Get<TEvBlobStorage::TEvVGetBlock>()->Record;
                if (record.GetTabletId() == TabletId) {
                    UNIT_ASSERT_VALUES_EQUAL(record.GetVDiskID().GetGroupID(), primary);
                    UNIT_ASSERT(record.GetReadBridgeGroupFence());
                    sawLocalProof = true;
                }
            }
            return true;
        };
        const auto result = ReadBlock(env, group, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->BlockedGeneration, 10);
        UNIT_ASSERT(sawLocalProof);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(OldPrimaryCannotRenewAfterPromotionAndSuspension) {
        TEnvironmentSetup env(MakeSettings());
        constexpr ui32 group = 0;
        env.Sim(TDuration::Seconds(30));
        Block(env, group, 1, 9);
        UNIT_ASSERT_VALUES_EQUAL(ReadBlock(env, group, 1, true)->BlockedGeneration, 9);
        const auto parts = GetPileGroups(env, group);
        const auto stale = env.Runtime->GetNode(1)->ActorSystem->LookupLocalService(MakeBlobStorageProxyID(group));
        const auto command = env.Runtime->AllocateEdgeActor(9, __FILE__, __LINE__);
        std::unique_ptr<IEventHandle> fence;
        ui32 fenceNode = 0;
        bool hold = true, published = false;
        const auto initial = QueryStorageConfig(env);
        auto state = initial.GetClusterState();
        TBridgePileId::FromPileIndex(2).CopyToProto(&state, &NKikimrBridge::TClusterState::SetPrimaryPile);
        state.SetPromotedPile(state.GetPrimaryPile());
        state.SetGeneration(state.GetGeneration() + 1);
        env.Runtime->FilterFunction = [&](ui32 node, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType && ev->GetRecipientRewrite() == stale) {
                return false; // only this bridge proxy retains the old primary
            }
            if (hold && ev->GetTypeRewrite() == TEvBlobStorage::EvBlock && ev->Get<TEvBlobStorage::TEvBlock>()->TabletId == BridgePrimaryFenceTabletId) {
                UNIT_ASSERT(!fence);
                fence = std::move(ev);
                fenceNode = node;
                return false;
            }
            if (ev->GetTypeRewrite() == NStorage::TEvNodeWardenWriteMetadata::EventType) {
                const auto& committed = ev->Get<NStorage::TEvNodeWardenWriteMetadata>()->Record.GetCommittedStorageConfig();
                published |= committed.HasClusterState() && committed.GetClusterState().GetPrimaryPile() == state.GetPrimaryPile();
            }
            return true;
        };
        auto req = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
        *req->Record.MutableSwitchBridgeClusterState()->MutableNewClusterState() = state;
        env.Runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(9), command, req.release()), 9);
        WaitUntil(env, [&] { return bool(fence); }, "old primary retirement");
        env.Sim(TDuration::MilliSeconds(500));
        UNIT_ASSERT(!published);
        hold = false;
        env.Runtime->Send(fence.release(), fenceNode);
        const auto promoted = env.WaitForEdgeActorEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(command);
        UNIT_ASSERT_EQUAL_C(promoted->Get()->Record.GetStatus(), NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK,
            promoted->Get()->Record.GetErrorReason());

        ui32 restarted = 0;
        for (const auto& disk : initial.GetBlobStorageConfig().GetServiceSet().GetVDisks()) {
            if (disk.GetVDiskID().GetGroupID() == parts.at(0)) {
                const auto& loc = disk.GetVDiskLocation();
                env.Runtime->Send(new IEventHandle(MakeBlobStorageNodeWardenID(loc.GetNodeID()), {},
                    new TEvBlobStorage::TEvAskRestartVDisk(loc.GetPDiskID(), VDiskIDFromVDiskID(disk.GetVDiskID()))), loc.GetNodeID());
                ++restarted;
            }
        }
        UNIT_ASSERT(restarted);
        env.Sim(TDuration::Seconds(30));
        const auto retired = QueryPileGroup<TGetBlockResult>(env, parts.at(0), 1,
            new TGetBlock(BridgePrimaryFenceTabletId, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(retired->Status, NKikimrProto::OK);
        UNIT_ASSERT(retired->BlockedGeneration >= initial.GetClusterStateDetails().GetPrimaryLocalGetBlockEpoch());

        SwitchPileState(env, 0, NKikimrBridge::TClusterState::SUSPENDED);
        env.Sim(TDuration::Seconds(5));
        Block(env, group, 17, 10);
        const auto old = QueryPileGroup<TGetBlockResult>(env, parts.at(0), 1, new TGetBlock(TabletId, TInstant::Max()));
        UNIT_ASSERT_VALUES_EQUAL(old->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(old->BlockedGeneration, 9);
        const auto result = ReadBlock(env, group, 1, true);
        UNIT_ASSERT_C(result->Status != NKikimrProto::OK || result->BlockedGeneration >= 10, result->ToString());
        env.Runtime->FilterFunction = {};
    }
}

} // namespace
