#pragma once

#include "events.h"
#include "portion_queue.h"

#include <util/generic/hash_set.h>

#include <deque>

namespace NKikimr::NColumnShard {

class TColumnShard;

class TMoveDataCoordinator {
private:
    // On restart Hive resends the request; session progress is not persisted.
    struct TRequest {
        TActorId Sender;
        THashSet<ui32> Groups;
    };

    TColumnShard* Self;
    std::deque<TRequest> Requests;
    TPortionQueue Portions;
    bool AllPortionsLoaded = false;
    bool ScanRequired = false;
    bool VacuumCompleted = false;
    TActorId ScanActor;
    size_t Pending = 0;
    bool PokeScheduled = false;

    void StartRequest(const TActorContext& ctx);
    void StartScan(const TActorContext& ctx);
    enum class ECompletionBlocker {
        None,
        Vacuum,
        Portions,
        SharedBlobs,
    };

    ECompletionBlocker GetCompletionBlocker() const;
    void ReportProgress(ECompletionBlocker blocker);
    void FinishMigration(const TActorContext& ctx);
    void StartPortionRewrites();
    void RunMigrationStep(const TActorContext& ctx);

public:
    explicit TMoveDataCoordinator(TColumnShard* self)
        : Self(self)
    {
    }

    bool IsActive() const {
        return !Requests.empty();
    }

    void AcceptRequest(const TActorId& sender, THashSet<ui32> requested, const TActorContext& ctx);
    void OnAllPortionsLoaded(const TActorContext& ctx);
    void OnPortionCommitted(ui64 id, bool removed);
    void StopScan(const TActorContext& ctx);
    void OnVacuumCompleted(const TActorContext& ctx);
    void RequestStep(const TActorContext& ctx);
    void OnPoke(const TActorContext& ctx);
    void OnBatch(TEvMoveData::TEvBatch::TPtr& ev, const TActorContext& ctx);
};

}   // namespace NKikimr::NColumnShard
