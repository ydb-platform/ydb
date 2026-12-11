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
        Inited,
        Started,
        ProcessingPortions,
        WaitingForSharedBlobs,
        WaitingForGC,
        WaitingForVacuum,
        Finished,
    };

    struct TRequestState {
        TRequest Request;
        EPhase Phase = EPhase::Inited;
        THashSet<NOlap::TUnifiedBlobId> PendingBlobDeletes;
        TPortionQueue Portions;
        THashSet<TString> RewriteTaskIds;
        TActorId ScanActor;
        size_t UnclassifiedPortionCount = 0;
        bool VacuumCompleted = false;
    };

    TColumnShard* Self;
    std::deque<TRequest> Requests;
    std::optional<TRequestState> State;
    bool AllPortionsLoaded = false;
    ui64 RequestId = 0;

    void TryStartNextRequest(const TActorContext& ctx);
    void StartScan(const TActorContext& ctx);

    bool HasSharedBlobs() const;
    bool ShouldCollectPendingBlobDeletes() const;
    void CollectPendingBlobDeletes();
    void ReportProgress();
    void ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::EStatus status, const TActorContext& ctx);
    void UnsubscribeFromChanges();
    void OnChangesFinished(const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx);
    void TryTransitFromProcessingPortions(const TActorContext& ctx);
    void TryFinishAfterVacuum(const TActorContext& ctx);
    void TryStartPortionRewrites(const TActorContext& ctx);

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
    void OnWriteIndexOutOfSpace(const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx);
    void OnVacuumCompleted(const TActorContext& ctx);
    void OnRetryPortionRewrites(const TEvMoveData::TEvRetryPortionRewrites& retry, const TActorContext& ctx);
    void OnCheckVacuumCompletion(const TActorContext& ctx);
    void TryTransitFromWaitingForSharedBlobs(const TActorContext& ctx);
    void OnBatch(TEvMoveData::TEvBatch::TPtr& ev, const TActorContext& ctx);
};

}   // namespace NKikimr::NColumnShard
