#pragma once

#include "events.h"
#include "portion_queue.h"

#include <ydb/core/tx/columnshard/common/blob.h>

#include <util/generic/hash_set.h>

#include <deque>
#include <optional>

namespace NKikimr::NOlap {
class TColumnEngineChanges;
}

namespace NKikimr::NColumnShard {

class TColumnShard;

class TMoveDataCoordinator {
private:
    // On restart Hive resends the request; session progress is not persisted.
    struct TRequest {
        TActorId Sender;
        THashSet<ui32> Groups;
    };

    enum class EPhase {
        ProcessingPortions,
        WaitingForWriteIndexComplete,
        ReadyToCheckDeletes,
        WaitingForGC,
        BlobsCollected,
    };

    struct TRequestState {
        TRequest Request;
        EPhase Phase = EPhase::ProcessingPortions;
        THashSet<NOlap::TUnifiedBlobId> PendingBlobDeletes;
        TPortionQueue Portions;
        TActorId ScanActor;
        size_t Pending = 0;
        bool VacuumCompleted = false;
    };

    TColumnShard* Self;
    std::deque<TRequest> Requests;
    std::optional<TRequestState> State;
    bool AllPortionsLoaded = false;
    bool PokeScheduled = false;

    void TryStartNextRequest(const TActorContext& ctx);
    void StartScan(const TActorContext& ctx);
    enum class ECompletionBlocker {
        None,
        Vacuum,
        Portions,
        SharedBlobs,
        PendingBlobDeletes,
    };

    ECompletionBlocker GetCompletionBlocker() const;
    void ReportProgress(ECompletionBlocker blocker);
    void FinishMigration(const TActorContext& ctx);
    bool HasPendingPortions() const;
    void OnPortionErased(ui64 portionId, NOlap::TColumnEngineChanges& cleanup);
    void OnCleanupWriteIndexComplete(const TActorContext& ctx);
    void StartWaitingForGC();
    void StartPortionRewrites();
    void RunMigrationStep(const TActorContext& ctx);

public:
    explicit TMoveDataCoordinator(TColumnShard* self)
        : Self(self)
    {
    }

    static TMoveDataCoordinator& Get(TColumnShard& shard);

    bool IsActive() const {
        return State.has_value();
    }

    void AcceptRequest(const TActorId& sender, THashSet<ui32> requested, const TActorContext& ctx);
    void OnAllPortionsLoaded(const TActorContext& ctx);
    void Stop(const TActorContext& ctx);
    void OnGCTaskFinished(const TActorContext& ctx);
    void OnVacuumCompleted(const TActorContext& ctx);
    void RequestStep(const TActorContext& ctx);
    void OnPoke(const TActorContext& ctx);
    void OnBatch(TEvMoveData::TEvBatch::TPtr& ev, const TActorContext& ctx);
};

}   // namespace NKikimr::NColumnShard
