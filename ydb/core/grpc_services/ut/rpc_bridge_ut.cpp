#include <ydb/core/grpc_services/rpc_bridge_base.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NGRpcService {

Y_UNIT_TEST_SUITE(BridgePileUpdates) {
    Y_UNIT_TEST(FailoverPreservesSyncPhase) {
        using TState = NKikimrBridge::TClusterState;
        using TPublic = Ydb::Bridge::PileState;
        TState state;
        state.AddPerPileState(TState::SYNCHRONIZED);
        state.AddPerPileState(TState::NOT_SYNCHRONIZED_2);
        state.AddPerPileState(TState::SYNCHRONIZED);

        const THashMap<TBridgePileId, TPublic::State> updates = {
            {TBridgePileId::FromPileIndex(0), TPublic::DISCONNECTED},
            {TBridgePileId::FromPileIndex(2), TPublic::PRIMARY},
        };
        UNIT_ASSERT(ApplyBridgePileUpdates(state, updates));
        UNIT_ASSERT(state.GetPerPileState(0) == TState::DISCONNECTED);
        UNIT_ASSERT(state.GetPerPileState(1) == TState::NOT_SYNCHRONIZED_2);
        UNIT_ASSERT(state.GetPerPileState(2) == TState::SYNCHRONIZED);
    }
}

} // namespace NKikimr::NGRpcService
