#include "bridge_sync.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NBsController {

Y_UNIT_TEST_SUITE(BridgeSync) {
    Y_UNIT_TEST(WaitForSynchronizedSyncSource) {
        using TCluster = NKikimrBridge::TClusterState;
        using TGroup = NKikimrBridge::TGroupState;
        TGroup group;
        TBridgeInfo bridge;
        for (auto state : {TCluster::NOT_SYNCHRONIZED_1, TCluster::SYNCHRONIZED, TCluster::NOT_SYNCHRONIZED_2}) {
            bridge.Piles.emplace_back().State = state;
            auto* pile = group.AddPile();
            pile->SetGroupId(group.PileSize());
            pile->SetStage(TGroup::SYNCED);
        }
        group.MutablePile(1)->SetStage(TGroup::BLOCKS);
        UNIT_ASSERT(!FindBridgeSyncSource(group, bridge));
        group.MutablePile(1)->SetStage(TGroup::SYNCED);
        auto source = FindBridgeSyncSource(group, bridge);
        UNIT_ASSERT(source);
        UNIT_ASSERT_VALUES_EQUAL(source->GetRawId(), 2);
    }

    Y_UNIT_TEST(NewBridgeGroupRequiresCurrentClusterState) {
        NKikimrBridge::TClusterState cluster;
        cluster.SetGeneration(8);
        cluster.AddPerPileState(NKikimrBridge::TClusterState::SYNCHRONIZED);
        cluster.AddPerPileState(NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        NKikimrBridge::TGroupState group;
        group.AddPile()->SetStage(NKikimrBridge::TGroupState::SYNCED);
        group.AddPile()->SetStage(NKikimrBridge::TGroupState::SYNCED);
        FenceBridgeGroup(group, cluster);
        UNIT_ASSERT_VALUES_EQUAL(group.GetClusterStateGeneration(), 8);
        cluster.SetGeneration(7);
        FenceBridgeGroup(group, cluster);
        UNIT_ASSERT_VALUES_EQUAL(group.GetClusterStateGeneration(), 8);
    }

    Y_UNIT_TEST(ResumeUnsyncedPileAfterControllerLoad) {
        NKikimrBridge::TClusterStateDetails details;
        auto *pile = details.AddPileSyncState();
        pile->SetBecameUnsyncedGeneration(8);
        pile->SetUnsyncedBSC(true);
        UNIT_ASSERT(!NeedsBridgeSyncCheck(details, 8, 8));
        UNIT_ASSERT(NeedsBridgeSyncCheck(details, 8, std::nullopt));
        UNIT_ASSERT(NeedsBridgeSyncCheck(details, 8, 7));
        pile->SetUnsyncedBSC(false);
        UNIT_ASSERT(!NeedsBridgeSyncCheck(details, 8, std::nullopt));
    }

    Y_UNIT_TEST(ReplanRejectedStaticBridgeStage) {
        TBridgeStageCommit commit;
        const auto now = NActors::TMonotonic::Seconds(10);
        commit.Generation = 4;
        UNIT_ASSERT(commit.Finish(4, false, now));
        UNIT_ASSERT(!commit.Generation);
        UNIT_ASSERT(commit.RetryAfter > now);
        UNIT_ASSERT(commit.RetryAfter <= now + TDuration::Seconds(5));
        commit.Generation = 5;
        UNIT_ASSERT(!commit.Finish(4, true, now));
        UNIT_ASSERT(commit.Generation == 5);
        UNIT_ASSERT(commit.Finish(5, true, now + TDuration::Seconds(5)));
        UNIT_ASSERT(!commit.Generation);
    }
}

} // namespace NKikimr::NBsController
