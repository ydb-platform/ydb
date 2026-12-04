#pragma once

#include "events.h"
#include "portion_queue.h"

#include <ydb/core/tx/columnshard/maintenance/cut_history/intervals/intervals.h>

#include <util/generic/hash_set.h>

#include <deque>
#include <optional>

namespace NKikimr::NColumnShard {

class TColumnShard;

class TMoveDataCoordinator {
private:
    // On restart Hive resends the request; session progress is not persisted.
    struct TRequest {
        TActorId Sender;
        THashSet<ui32> Groups;
    };

    struct TRequestState {
        TRequestState(TRequest&& request, const TTabletStorageInfo& info);

        TRequest Request;
        NFindEmptyHistoryIntervals::THistoryIntervals TargetIntervals;
        TPortionQueue Portions;
        TActorId ScanActor;
        size_t Pending = 0;
        bool VacuumCompleted = false;
        bool DeleteCheckInFlight = false;
        bool WaitingForGC = false;
    };

    class TTxCheckDeletes;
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
    void StartPortionRewrites();
    void RunMigrationStep(const TActorContext& ctx);

public:
    explicit TMoveDataCoordinator(TColumnShard* self)
        : Self(self)
    {
    }

    bool IsActive() const {
        return State.has_value();
    }

    void AcceptRequest(const TActorId& sender, THashSet<ui32> requested, const TActorContext& ctx);
    void OnAllPortionsLoaded(const TActorContext& ctx);
    void Stop(const TActorContext& ctx);
    void OnGcDeletesCommitted(const TActorContext& ctx);
    void OnVacuumCompleted(const TActorContext& ctx);
    void RequestStep(const TActorContext& ctx);
    void OnPoke(const TActorContext& ctx);
    void OnBatch(TEvMoveData::TEvBatch::TPtr& ev, const TActorContext& ctx);
};

}   // namespace NKikimr::NColumnShard
