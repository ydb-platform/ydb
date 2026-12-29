#include "hive.h"

namespace NKikimr::NHive {

struct TBridgePileInfo {
    TBridgePileId Id;
    NKikimrBridge::TClusterState::EPileState State = NKikimrBridge::TClusterState::DISCONNECTED;
    bool IsPrimary = false;
    bool IsPromoted = false;
    bool Drain = false;
    THiveDrain* DrainActor = nullptr;
    bool DrainRetry = false;
    bool DrainRetryScheduled = false;
    // The replacement can still be starting after a drain timeout or Hive restart.
    std::unordered_set<TTabletId> MovingLeaders;
    TVector<TActorId> DrainInitiators; // Currently always empty

    TBridgePileInfo(const TBridgeInfo::TPile& wardenPileInfo)
        : Id(wardenPileInfo.BridgePileId)
        , State(wardenPileInfo.State)
        , IsPrimary(wardenPileInfo.IsPrimary)
        , IsPromoted(wardenPileInfo.IsBeingPromoted)
    {
    }

    TBridgePileInfo(TBridgePileId id) : Id(id) {}

    bool operator==(const TBridgePileInfo& other) {
        return Id == other.Id
            && State == other.State
            && IsPrimary == other.IsPrimary
            && IsPromoted == other.IsPromoted;
    }

    ui32 GetId() const {
        return Id.GetLocalDb();
    }
};
} // namespace NKikimr::NHive
