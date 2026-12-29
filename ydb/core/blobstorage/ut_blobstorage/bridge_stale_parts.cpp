#include <ydb/core/base/bridge.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(BridgeStaleParts) {
    using NKikimrBridge::TClusterState;
    using NKikimrBridge::TGroupState;

    Y_UNIT_TEST(ReturningPileIsNotTrusted) {
        TBridgeInfo bridge;
        bridge.Piles.resize(3);
        TGroupState group;
        for (size_t i = 0; i < bridge.Piles.size(); ++i) {
            bridge.Piles[i].BridgePileId = TBridgePileId::FromPileIndex(i);
            bridge.Piles[i].State = TClusterState::NOT_SYNCHRONIZED_2;
            group.AddPile()->SetStage(TGroupState::SYNCED);
        }
        group.MutablePile(2)->SetStage(TGroupState::BLOCKS);
        bridge.Piles[1].State = TClusterState::SYNCHRONIZED;

        // Pile 0 still reports the previous sync. Only pile 1 can supply the missing writes to pile 2.
        UNIT_ASSERT(NBridge::PileStateTraits(bridge.Piles[0].State).RequiresDataQuorum);
        UNIT_ASSERT(!NBridge::IsGroupPileTrusted(bridge.Piles[0], group));
        UNIT_ASSERT(NBridge::IsGroupPileTrusted(bridge.Piles[1], group));
        UNIT_ASSERT(NBridge::FindSyncSource(bridge, group) == &group.GetPile(1));

        bridge.PrimaryPile = &bridge.Piles[1];
        group.MutablePile(1)->SetStage(TGroupState::BLOCKS);
        UNIT_ASSERT(!NBridge::FindSyncSource(bridge, group));
        bridge.Piles[0].State = TClusterState::SYNCHRONIZED;
        UNIT_ASSERT(NBridge::FindSyncSource(bridge, group) == &group.GetPile(0));
        group.MutablePile(1)->SetStage(TGroupState::SYNCED);
        UNIT_ASSERT(NBridge::FindSyncSource(bridge, group) == &group.GetPile(1));
    }

    Y_UNIT_TEST(GroupCreatedWhilePileOut) {
        TBridgeInfo::TPile pile;
        pile.BridgePileId = TBridgePileId::FromPileIndex(1);
        NKikimrBridge::TClusterStateDetails details;
        auto *sync = details.AddPileSyncState();
        pile.BridgePileId.CopyToProto(sync, &NKikimrBridge::TClusterStateDetails::TPileSyncState::SetBridgePileId);
        sync->SetBecameUnsyncedGeneration(42);

        for (auto state : {TClusterState::DISCONNECTED, TClusterState::SUSPENDED, TClusterState::NOT_SYNCHRONIZED_1}) {
            pile.State = state;
            TGroupState::TPile part;
            NBridge::InitGroupPile(pile, details, part);
            UNIT_ASSERT_VALUES_EQUAL(part.GetStage(), TGroupState::BLOCKS);
            UNIT_ASSERT_VALUES_EQUAL(part.GetBecameUnsyncedGeneration(), 42);
        }
        for (auto state : {TClusterState::NOT_SYNCHRONIZED_2, TClusterState::SYNCHRONIZED}) {
            pile.State = state;
            TGroupState::TPile part;
            NBridge::InitGroupPile(pile, details, part);
            UNIT_ASSERT_VALUES_EQUAL(part.GetStage(), TGroupState::SYNCED);
        }
    }
}

} // NKikimr
