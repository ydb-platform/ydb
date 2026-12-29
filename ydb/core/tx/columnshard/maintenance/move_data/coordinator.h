#pragma once

#include "events.h"
#include "portion_queue.h"

#include <ydb/core/protos/tablet.pb.h>
#include <ydb/core/tx/columnshard/common/blob.h>

#include <ydb/library/actors/core/monotonic.h>

#include <library/cpp/lwtrace/shuttle.h>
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
        ui64 Id = 0;
        TActorId Sender;
        THashSet<ui32> Groups;
        TMonotonic QueuedAt = TMonotonic::Now();
        NLWTrace::TOrbit Orbit = {};
    };

    enum class EPhase {
        Started,
        ProcessingPortions,
        WaitingForGC,
        WaitingForLocalDbVacuum,
    };

    struct TRequestState {
        TRequest Request;
        EPhase Phase = EPhase::Started;
        THashSet<NOlap::TUnifiedBlobId> PendingBlobDeletes;
        TPortionQueue Portions;
        THashSet<TString> InFlightRewrites;
        TActorId ScanActor;
        bool RetryOnWakeup = false;
        bool LocalDbVacuumCompleted = false;
    };

    TColumnShard* Self;
    ui64 LastRequestId = 0;
    std::deque<TRequest> Requests;
    std::optional<TRequestState> State;
    bool AllPortionsLoaded = false;
    bool MediatorTimeReady = false;

    void TryStartNextRequest(const TActorContext& ctx);
    void StartScan(const TActorContext& ctx);

    void TransitToWaitingForGC(const TActorContext& ctx);
    void CollectPendingBlobDeletes();
    void OnGCTaskFinished(const TActorContext& ctx);
    void TraceRequest(const char* event);
    void TraceProgress(const char* phase);
    void ReportProgress();
    void ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::EStatus status, const TActorContext& ctx);
    void UnsubscribeFromChanges();
    void OnChangesFinished(const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx);
    void TryTransitFromProcessingPortions(const TActorContext& ctx);
    void TransitToWaitingForLocalDbVacuum(const TActorContext& ctx);
    void TryStartPortionRewrites();
    bool FinishIfYellowStop(const TActorContext& ctx);

public:
    explicit TMoveDataCoordinator(TColumnShard* self)
        : Self(self)
    {
    }

    void AcceptRequest(const TActorId& sender, THashSet<ui32> requested, const TActorContext& ctx);
    void OnMediatorTimeReady(const TActorContext& ctx);
    void OnAllPortionsLoaded(const TActorContext& ctx);
    void Stop(const TActorContext& ctx);
    void OnShardWakeup();
    void OnLocalDbVacuumCompleted(const TActorContext& ctx);
    void OnCheckLocalDbVacuumCompletion(const TActorContext& ctx);
    void OnBatch(TEvMoveData::TEvBatch::TPtr& ev, const TActorContext& ctx);
};

}   // namespace NKikimr::NColumnShard
