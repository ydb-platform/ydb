#pragma once

#include <ydb/library/actors/core/actor.h>

#include <atomic>
#include <memory>

namespace NKikimr::NColumnShard::NOverload {

enum class EResourcesStatus {
    Ok,
    WritesInFlyLimitReached,
    WritesSizeInFlyLimitReached
};

class TOverloadManagerServiceOperator {
private:
<<<<<<< HEAD
    using TSelf = TOverloadManagerServiceOperator;

    static TPositiveControlInteger WritesInFlight;
    static TPositiveControlInteger WritesSizeInFlight;
    static std::atomic<EResourcesStatus> ResourcesStatus;
    static inline const double WritesInFlightSoftLimitCoefficient = 0.9;
    static inline const double WritesInFlightSizeSoftLimitCoefficient = 0.9;

=======
    static std::atomic<bool> CompactionOverloaded;

    static void ReleaseResourcesAndNotify(ui64 writesCount, ui64 writesSize, bool forceNotification);

>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
public:
    static NActors::TActorId MakeServiceId();
    static std::unique_ptr<NActors::IActor> CreateService(TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup);

    static ui64 GetShardWritesInFlyLimit();
    static ui64 GetShardWritesSizeInFlyLimit();

<<<<<<< HEAD
    static ui64 GetShardWritesInFly() {
        return WritesInFlight.Val();
    };

    static ui64 GetShardWritesSizeInFly() {
        return WritesSizeInFlight.Val();
    }

    static void NotifyIfResourcesAvailable(bool force);
=======
    static ui64 GetShardWritesInFly();
    static ui64 GetShardWritesSizeInFly();
    static bool IsWriteSideOverloaded();

    static bool IsCompactionOverloaded() {
        return CompactionOverloaded.load();
    }

    // Called from OM actor only when the set of compaction-overloaded tablets becomes empty/non-empty.
    static void SetCompactionOverloaded(bool overloaded);

    static void NotifyIfResourcesAvailable();
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))

    static EResourcesStatus RequestResources(ui64 writesCount, ui64 writesSize);
    static void ReleaseResources(ui64 writesCount, ui64 writesSize);
};

}   // namespace NKikimr::NColumnShard::NOverload
