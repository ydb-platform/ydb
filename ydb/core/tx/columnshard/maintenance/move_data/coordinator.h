#pragma once

#include "events.h"
#include "portion_queue.h"

#include <ydb/core/protos/tablet.pb.h>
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
        Started,
        ProcessingPortions,
        WaitingForGC,
        WaitingForLocalDbVacuum,
        Finished,
    };

    struct TRequestState {
        TRequest Request;
        EPhase Phase = EPhase::Started;
        THashSet<NOlap::TUnifiedBlobId> PendingBlobDeletes;
        TPortionQueue Portions;
        THashSet<TString> InFlightRewrites;
        TActorId ScanActor;
        // A portion stays in the count while the scan retries its missing accessor.
        size_t UnfinishedScanPortionsCount = 0;
        bool LocalDbVacuumCompleted = false;
    };

    TColumnShard* Self;
    std::deque<TRequest> Requests;
    std::optional<TRequestState> State;
    bool AllPortionsLoaded = false;

    void TryStartNextRequest(const TActorContext& ctx);
    void StartScan(const TActorContext& ctx);

    void CheckPendingBlobDeletes(const TActorContext& ctx);
    void CollectPendingBlobDeletes();
    void ReportProgress();
    void ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::EStatus status, const TActorContext& ctx);
    void UnsubscribeFromChanges();
    void OnChangesFinished(const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx);
    void TryTransitFromProcessingPortions(const TActorContext& ctx);
    void TryFinishAfterLocalDbVacuum(const TActorContext& ctx);
    void TryStartPortionRewrites();
    bool FinishIfYellowStop(const TActorContext& ctx);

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
    void OnShardWakeup();
    void OnLocalDbVacuumCompleted(const TActorContext& ctx);
    void OnCheckLocalDbVacuumCompletion(const TActorContext& ctx);
    void OnBatch(TEvMoveData::TEvBatch::TPtr& ev, const TActorContext& ctx);
};

}   // namespace NKikimr::NColumnShard
