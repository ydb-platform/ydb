#include "coordinator.h"
#include "scan.h"

#include <ydb/core/tx/columnshard/blobs_action/abstract/storages_manager.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/changes/cleanup_portions.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/storage/actualizer/move/move.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/tracing/move_data_probes.h>

#include <ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>

#include <vector>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

LWTRACE_USING(YDB_CS_MOVE_DATA);

void TMoveDataCoordinator::TraceRequest(const char* event) {
    auto& request = State->Request;
    LWTRACK(
        MoveDataEvent, request.Orbit, Self->TabletID(), Self->Generation(), request.Id, TString(event), TMonotonic::Now() - request.QueuedAt);
}

void TMoveDataCoordinator::TraceProgress(const char* phase) {
    LWTRACK(MoveDataProgress, State->Request.Orbit, Self->TabletID(), Self->Generation(), State->Request.Id, TString(phase), !!State->ScanActor,
        State->Portions.GetTrackedCount(), State->Portions.GetWaitingForCommitCount(), State->Portions.GetRewriteCandidateCount(),
        State->InFlightRewrites.size(), State->RetryOnWakeup, State->PendingBlobDeletes.size(), State->LocalDbVacuumCompleted);
}

void TMoveDataCoordinator::OnChangesFinished(const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx) {
    const auto* ttl = dynamic_cast<const NOlap::TTTLColumnEngineChanges*>(&changes);
    const auto* cleanup = dynamic_cast<const NOlap::TCleanupPortionsColumnEngineChanges*>(&changes);
    if (!ttl && !cleanup) {
        return;
    }

    YDB_LOG_ENSURE(State->Phase == EPhase::ProcessingPortions);
    if (FinishIfYellowStop(ctx)) {
        return;
    }
    if (ttl) {
        const bool ownRewrite = State->InFlightRewrites.erase(ttl->GetTaskIdentifier());
        if (ownRewrite) {
            LWTRACK(MoveDataRewrite, State->Request.Orbit, Self->TabletID(), Self->Generation(), State->Request.Id,
                TString(ttl->IsAborted() ? "Aborted" : "Published"), ttl->GetAbortedReason(), ttl->GetTaskIdentifier(),
                ttl->GetPortionsToAccess().size());
        }
        if (ttl->IsAborted()) {
            if (ownRewrite) {
                for (const auto& portion : ttl->GetPortionsToAccess()) {
                    if (Self->TablesManager.HasTable(portion->GetPathId())) {
                        State->Portions.OnRewriteAborted(portion->GetPortionId());
                        State->RetryOnWakeup = true;
                    } else {
                        State->Portions.OnPortionRetired(portion->GetPortionId());
                    }
                }
            }
        } else {
            for (const auto& [address, _] : ttl->GetPortionsToRemove().GetPortions()) {
                State->Portions.OnPortionRetired(address.GetPortionId());
            }
        }

        if (ownRewrite && State->InFlightRewrites.empty()) {
            TryStartPortionRewrites();
        }
    } else if (cleanup && !cleanup->IsAborted()) {
        for (const auto& portion : cleanup->GetPortionsToDrop()) {
            State->Portions.OnPortionErased(portion->GetPortionId());
        }
    }
    TryTransitFromProcessingPortions(ctx);
}

void TMoveDataCoordinator::TryTransitFromProcessingPortions(const TActorContext& ctx) {
    YDB_LOG_ENSURE(State->Phase == EPhase::ProcessingPortions);
    Self->Counters.GetCSCounters().SetMoveDataPortionsWaitingForCommit(State->Portions.GetWaitingForCommitCount());
    if (State->ScanActor || !State->InFlightRewrites.empty() || !State->Portions.Empty()) {
        ReportProgress();
        return;
    }
    UnsubscribeFromChanges();
    TransitToWaitingForGC(ctx);
}

void TMoveDataCoordinator::TransitToWaitingForGC(const TActorContext& ctx) {
    if (!State->Request.Groups.empty()) {
        CollectPendingBlobDeletes();
        if (!State->PendingBlobDeletes.empty()) {
            State->Phase = EPhase::WaitingForGC;
            Self->GetStoragesManager()->GetDefaultOperator()->SetOnGCTaskFinished([this] {
                OnGCTaskFinished(Self->ActorContext());
            });
            ReportProgress();
            return;
        }
    }
    TransitToWaitingForLocalDbVacuum(ctx);
}

void TMoveDataCoordinator::CollectPendingBlobDeletes() {
    const auto collect = [this](const NOlap::TUnifiedBlobId& blob) {
        const bool ownedByShard = blob.GetLogoBlobId().TabletID() == Self->TabletID();
        if (ownedByShard && State->Request.Groups.contains(blob.GetDsGroup())) {
            State->PendingBlobDeletes.insert(blob);
        }
    };
    const auto storage = Self->GetStoragesManager()->GetDefaultOperator();
    for (const auto& [blob, _] : storage->GetBlobsToDelete()) {
        collect(blob);
    }
    // GC extracts deletes from the queues before committing their removal.
    for (auto it = storage->GetInFlightDirectDeletes().GetIterator(); it.IsValid(); ++it) {
        collect(it.GetBlobId());
    }
}

void TMoveDataCoordinator::OnGCTaskFinished(const TActorContext& ctx) {
    YDB_LOG_ENSURE(State && State->Phase == EPhase::WaitingForGC);
    auto storage = Self->GetStoragesManager()->GetDefaultOperator();
    EraseNodesIf(State->PendingBlobDeletes, [&](const auto& blob) {
        return !storage->HasPendingDelete(blob);
    });
    TraceProgress("WaitingForGC");
    if (State->PendingBlobDeletes.empty()) {
        storage->SetOnGCTaskFinished({});
        TransitToWaitingForLocalDbVacuum(ctx);
    }
}

void TMoveDataCoordinator::AcceptRequest(const TActorId& sender, THashSet<ui32> requested, const TActorContext& ctx) {
    Requests.push_back({ ++LastRequestId, sender, std::move(requested) });
    auto& request = Requests.back();
    LWTRACK(MoveDataQueued, request.Orbit, Self->TabletID(), Self->Generation(), request.Id, request.Groups.size(), Requests.size(),
        AllPortionsLoaded, MediatorTimeReady);
    if (!State) {
        TryStartNextRequest(ctx);
    }
}

void TMoveDataCoordinator::TryStartNextRequest(const TActorContext& ctx) {
    YDB_LOG_ENSURE(!State);
    if (!AllPortionsLoaded || !MediatorTimeReady || Requests.empty()) {
        return;
    }
    State.emplace();
    State->Request = std::move(Requests.front());
    Requests.pop_front();
    TraceRequest("Started");
    Self->Counters.GetCSCounters().OnMoveDataStarted();
    Self->Executor()->StartMoveDataVacuumFromOwner(State->Request.Groups);
    if (State->Request.Groups.empty() || !Self->HasIndex()) {
        TransitToWaitingForGC(ctx);
        return;
    }
    State->Phase = EPhase::ProcessingPortions;
    StartScan(ctx);
    TraceProgress("ProcessingPortions");
    TryTransitFromProcessingPortions(ctx);
}

void TMoveDataCoordinator::OnMediatorTimeReady(const TActorContext& ctx) {
    MediatorTimeReady = true;
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::OnAllPortionsLoaded(const TActorContext& ctx) {
    AllPortionsLoaded = true;
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::UnsubscribeFromChanges() {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    index.SetOnChangesFinished({});
    index.SetOnPortionAdded({});
}

void TMoveDataCoordinator::Stop(const TActorContext& ctx) {
    if (!State) {
        return;
    }
    if (State->Phase == EPhase::WaitingForGC) {
        Self->GetStoragesManager()->GetDefaultOperator()->SetOnGCTaskFinished({});
        return;
    }
    if (State->Phase != EPhase::ProcessingPortions) {
        return;
    }
    UnsubscribeFromChanges();
    if (State->ScanActor) {
        ctx.Send(State->ScanActor, new TEvents::TEvPoisonPill());
        State->ScanActor = {};
    }
}

void TMoveDataCoordinator::StartScan(const TActorContext& ctx) {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    index.SetOnChangesFinished([this](const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx) {
        OnChangesFinished(changes, ctx);
    });

    // A prepared write enters the main index on commit or abort.
    index.SetOnPortionAdded([this](ui64 portionId) {
        if (FinishIfYellowStop(Self->ActorContext())) {
            return;
        }
        auto& portions = State->Portions;
        if (portions.OnPortionAdded(portionId)) {
            TraceProgress("ProcessingPortions");
            Self->Counters.GetCSCounters().SetMoveDataPortionsWaitingForCommit(portions.GetWaitingForCommitCount());
        }
    });
    std::vector<TMoveDataScanPortion> portions;
    const auto append = [&](const auto& source) {
        for (const auto& [_, portion] : source) {
            const auto schema = portion->GetSchema(index.GetVersionedIndex());
            if (portion->HasBlobsInBlobStorage(schema->GetIndexInfo())) {
                portions.push_back({ portion->GetPathId(), portion->GetPortionId(), portion->PredictAccessorsMemory(schema) });
            }
        }
    };
    for (const auto& [_, granule] : index.GetTables()) {
        append(granule->GetPortions());
        append(granule->GetInsertedPortions());
    }
    if (!portions.empty()) {
        State->ScanActor = ctx.Register(CreateMoveDataScan(Self->SelfId(), std::move(portions), State->Request.Groups,
                                            NYDBTest::TControllers::GetColumnShardController()->GetMetadataRequestSoftMemoryLimit()),
            TMailboxType::HTSwap, AppDataVerified().BatchPoolId);
    }
}

void TMoveDataCoordinator::OnBatch(TEvMoveData::TEvBatch::TPtr& ev, const TActorContext& ctx) {
    if (!State || ev->Sender != State->ScanActor) {
        return;
    }
    const auto& batch = *ev->Get();
    const auto& index = Self->GetIndexAs<NOlap::TColumnEngineForLogs>();
    for (const auto& item : batch.Matches) {
        const auto granule = index.GetGranuleOptional(item.PathId);
        const auto portion = granule ? granule->GetPortionOptional(item.PortionId, false) : nullptr;
        if (portion) {
            State->Portions.Add(portion, granule->HasInsertedPortion(item.PortionId));
            if (granule->IsDropped()) {
                State->Portions.OnPortionRetired(item.PortionId);
            }
        }
    }
    Self->Counters.GetCSCounters().OnMoveDataUnmatchedPortions(batch.NoMatchedGroups);
    if (batch.Finished) {
        State->ScanActor = {};
    }
    if (State->InFlightRewrites.empty()) {
        TryStartPortionRewrites();
    }
    TryTransitFromProcessingPortions(ctx);
}

void TMoveDataCoordinator::OnShardWakeup() {
    if (!State || State->Phase != EPhase::ProcessingPortions) {
        return;
    }
    if (!State->InFlightRewrites.empty()) {
        return;
    }
    if (State->ScanActor && !State->RetryOnWakeup) {
        return;
    }
    if (State->Portions.HasRewriteCandidates()) {
        TraceRequest("Retry");
        State->RetryOnWakeup = false;
        TryStartPortionRewrites();
        TraceProgress("ProcessingPortions");
    }
}

void TMoveDataCoordinator::OnLocalDbVacuumCompleted(const TActorContext& ctx) {
    // Yellow-stop can release the request before the executor finishes its vacuum.
    if (!State) {
        return;
    }
    State->LocalDbVacuumCompleted = true;
    TraceRequest("VacuumCompleted");
    if (State->Phase == EPhase::WaitingForLocalDbVacuum) {
        // Finish outside the executor callback before starting the next queued request.
        ctx.Send(Self->SelfId(), new TEvMoveData::TEvCheckLocalDbVacuumCompletion());
    }
}

void TMoveDataCoordinator::TransitToWaitingForLocalDbVacuum(const TActorContext& ctx) {
    const bool finishingGC = State->Phase == EPhase::WaitingForGC;
    State->Phase = EPhase::WaitingForLocalDbVacuum;
    if (!State->LocalDbVacuumCompleted) {
        ReportProgress();
        return;
    }
    TraceProgress("WaitingForLocalDbVacuum");
    // A queued request must not observe the completing GC action as still in progress.
    if (finishingGC && !Requests.empty()) {
        ctx.Send(Self->SelfId(), new TEvMoveData::TEvCheckLocalDbVacuumCompletion());
        return;
    }
    OnCheckLocalDbVacuumCompletion(ctx);
}

void TMoveDataCoordinator::OnCheckLocalDbVacuumCompletion(const TActorContext& ctx) {
    YDB_LOG_ENSURE(State && State->LocalDbVacuumCompleted);
    YDB_LOG_ENSURE(State->Phase == EPhase::WaitingForLocalDbVacuum);
    Self->Counters.GetCSCounters().OnMoveDataCompletionChecked();
    YDB_LOG_INFO("MoveData gate passed", {"tabletId", Self->TabletID()});

    ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::Success, ctx);
}

void TMoveDataCoordinator::ReportProgress() {
    const auto& counters = Self->Counters.GetCSCounters();
    counters.OnMoveDataCompletionChecked();
    switch (State->Phase) {
        case EPhase::Started:
            YDB_LOG_ENSURE(false);
            break;
        case EPhase::WaitingForGC:
            TraceProgress("WaitingForGC");
            YDB_LOG_DEBUG("MoveData gate waits for GC", {"tabletId", Self->TabletID()});
            break;
        case EPhase::WaitingForLocalDbVacuum:
            TraceProgress("WaitingForLocalDbVacuum");
            counters.OnMoveDataWaitingForLocalDbVacuum();
            break;
        case EPhase::ProcessingPortions:
            TraceProgress("ProcessingPortions");
            counters.OnMoveDataProcessingPortions();
            break;
    }
}

bool TMoveDataCoordinator::FinishIfYellowStop(const TActorContext& ctx) {
    if (!Self->IsAnyChannelYellowStop()) {
        return false;
    }
    Stop(ctx);
    ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::NotEnoughSpace, ctx);
    return true;
}

void TMoveDataCoordinator::ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::EStatus status, const TActorContext& ctx) {
    TraceRequest(status == NKikimrTabletBase::TEvMoveDataResponse::Success ? "Success" : "NotEnoughSpace");
    ctx.Send(State->Request.Sender, new TEvTablet::TEvMoveDataResponse(Self->TabletID(), status));
    Self->Counters.GetCSCounters().OnMoveDataFinished();
    State.reset();
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::TryStartPortionRewrites() {
    // A failed task must not be resubmitted by another completion or scan batch in the same round.
    if (State->RetryOnWakeup) {
        return;
    }
    if (!NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::MoveData)) {
        return;
    }
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    auto portions = State->Portions.NextBatch(MaxMoveDataPortionsPerBatch);
    EraseIf(portions, [this](const auto& portion) {
        if (Self->TablesManager.HasTable(portion->GetPathId())) {
            return false;
        }
        State->Portions.OnPortionRetired(portion->GetPortionId());
        return true;
    });
    if (portions.empty()) {
        return;
    }
    const ui64 memoryUsageLimit = AppDataVerified().ColumnShardConfig.GetTieringsMemoryLimit();
    auto context = index.CreateActualizationContext(Self->DataLocksManager, memoryUsageLimit);
    auto rewrites = NOlap::NActualizer::TMoveDataActualizer::BuildTasks(context, portions, index.GetVersionedIndex());
    if (rewrites.empty()) {
        return;
    }
    for (const auto& task : rewrites) {
        LWTRACK(MoveDataRewrite, State->Request.Orbit, Self->TabletID(), Self->Generation(), State->Request.Id, TString("Scheduled"), TString(),
            task->GetTaskIdentifier(), task->GetPortionsToAccess().size());
        YDB_LOG_ENSURE(State->InFlightRewrites.insert(task->GetTaskIdentifier()).second);
        for (const auto& portion : task->GetPortionsToAccess()) {
            State->Portions.OnRewriteStarted(portion->GetPortionId());
        }
    }
    Self->StartTtlChanges(std::move(rewrites));
}

}   // namespace NKikimr::NColumnShard
