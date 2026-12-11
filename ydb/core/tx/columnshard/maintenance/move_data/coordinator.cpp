#include "coordinator.h"
#include "scan.h"

#include <ydb/core/tx/columnshard/blobs_action/abstract/storages_manager.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/changes/cleanup_portions.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/storage/actualizer/move/move.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#include <ydb/library/actors/core/log.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

TMoveDataCoordinator& TMoveDataCoordinator::Get(TColumnShard& shard) {
    return *shard.MoveDataCoordinator;
}

void TMoveDataCoordinator::OnChangesFinished(const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx) {
    YDB_LOG_VERIFY(State->Phase == EPhase::ProcessingPortions);
    if (const auto* ttl = dynamic_cast<const NOlap::TTTLColumnEngineChanges*>(&changes)) {
        State->RewriteTaskIds.erase(changes.GetTaskIdentifier());
        if (changes.IsAborted()) {
            TryStartPortionRewrites(ctx);
            return;
        }
        for (const auto& [address, _] : ttl->GetPortionsToRemove().GetPortions()) {
            const ui64 id = address.GetPortionId();
            State->Portions.OnRetired(id);
        }
        TryStartPortionRewrites(ctx);
        TryTransitFromProcessingPortions(ctx);
    } else if (const auto* cleanup = dynamic_cast<const NOlap::TCleanupPortionsColumnEngineChanges*>(&changes)) {
        if (changes.IsAborted()) {
            return;
        }
        for (const auto& portion : cleanup->GetPortionsToDrop()) {
            const ui64 id = portion->GetPortionId();
            State->Portions.OnErased(id);
        }
        TryTransitFromProcessingPortions(ctx);
    }
}

void TMoveDataCoordinator::TryTransitFromProcessingPortions(const TActorContext& ctx) {
    YDB_LOG_VERIFY(State->Phase == EPhase::ProcessingPortions);
    if (State->UnclassifiedPortionCount || !State->Portions.Empty()) {
        ReportProgress();
        return;
    }
    UnsubscribeFromChanges();
    State->Phase = EPhase::WaitingForSharedBlobs;
    TryTransitFromWaitingForSharedBlobs(ctx);
}

void TMoveDataCoordinator::TryTransitFromWaitingForSharedBlobs(const TActorContext& ctx) {
    YDB_LOG_VERIFY(State->Phase == EPhase::WaitingForSharedBlobs);
    if (HasSharedBlobs()) {
        static constexpr auto SharedBlobsRetryDelay = TDuration::Seconds(5);
        ctx.Schedule(SharedBlobsRetryDelay, new TEvMoveData::TEvRecheckSharedBlobs());
        ReportProgress();
        return;
    }
    if (ShouldCollectPendingBlobDeletes()) {
        CollectPendingBlobDeletes();
        // A running task has already extracted its deletes from the manager.
        if (!State->PendingBlobDeletes.empty() || Self->GetStoragesManager()->GetDefaultOperator()->IsGCInProgress()) {
            State->Phase = EPhase::WaitingForGC;
            ReportProgress();
            return;
        }
    }
    State->Phase = EPhase::WaitingForVacuum;
    TryFinishAfterVacuum(ctx);
}

bool TMoveDataCoordinator::ShouldCollectPendingBlobDeletes() const {
    return !State->Request.Groups.empty();
}

void TMoveDataCoordinator::CollectPendingBlobDeletes() {
    const auto& storage = Self->GetStoragesManager()->GetDefaultOperator();
    for (const auto& [blob, _] : storage->GetBlobsToDelete()) {
        if (blob.GetLogoBlobId().TabletID() == Self->TabletID() && State->Request.Groups.contains(blob.GetDsGroup())) {
            State->PendingBlobDeletes.insert(blob);
        }
    }
}

void TMoveDataCoordinator::OnGCTaskFinished(const TActorContext& ctx) {
    if (!State || State->Phase != EPhase::WaitingForGC) {
        return;
    }
    if (!State->PendingBlobDeletes.empty()) {
        const auto remaining = Self->GetStoragesManager()->GetDefaultOperator()->GetBlobsToDelete();
        EraseNodesIf(State->PendingBlobDeletes, [&](const auto& blob) {
            return !remaining.Find(blob);
        });
    }
    if (State->PendingBlobDeletes.empty()) {
        State->Phase = EPhase::WaitingForVacuum;
        ctx.Send(Self->SelfId(), new TEvMoveData::TEvCheckVacuumCompletion());
    }
}

void TMoveDataCoordinator::AcceptRequest(const TActorId& sender, THashSet<ui32> requested, const TActorContext& ctx) {
    Requests.push_back({ sender, std::move(requested) });
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::TryStartNextRequest(const TActorContext& ctx) {
    if (!AllPortionsLoaded || Requests.empty() || State) {
        return;
    }
    ++RequestId;
    State.emplace();
    State->Request = std::move(Requests.front());
    Requests.pop_front();
    State->Phase = EPhase::Started;
    Self->Counters.GetCSCounters().OnMoveDataStarted();
    Self->Executor()->StartMoveDataVacuumFromOwner();
    State->Phase = EPhase::ProcessingPortions;
    if (Self->HasIndex() && !State->Request.Groups.empty()) {
        StartScan(ctx);
    }
    TryTransitFromProcessingPortions(ctx);
}

void TMoveDataCoordinator::OnAllPortionsLoaded(const TActorContext& ctx) {
    AllPortionsLoaded = true;
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::UnsubscribeFromChanges() {
    if (Self->HasIndex() && !State->Request.Groups.empty()) {
        auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
        index.SetOnChangesFinished({});
        index.SetOnInsertedPortionResolved({});
    }
}

void TMoveDataCoordinator::Stop(const TActorContext& ctx) {
    if (State && State->Phase == EPhase::ProcessingPortions) {
        UnsubscribeFromChanges();
    }
    if (State && State->ScanActor) {
        ctx.Send(State->ScanActor, new TEvents::TEvPoisonPill());
        State->ScanActor = {};
    }
}

void TMoveDataCoordinator::StartScan(const TActorContext& ctx) {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    index.SetOnChangesFinished([this](const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx) {
        OnChangesFinished(changes, ctx);
    });
    index.SetOnInsertedPortionResolved([this](ui64 portionId) {
        if (State->Portions.OnInsertedPortionResolved(portionId)) {
            TryStartPortionRewrites(Self->ActorContext());
        }
    });
    std::vector<TMoveDataScanPortion> portions;
    const auto append = [&](const auto& source) {
        for (const auto& [_, portion] : source) {
            const auto schema = portion->GetSchema(index.GetVersionedIndex());
            if (portion->HasBlobsInBlobStorage(schema->GetIndexInfo())) {
                portions.push_back({ portion->GetPathId(), portion->GetPortionId(), portion->PredictAccessorsMemory(schema), portion });
            }
        }
    };
    for (const auto& [_, granule] : index.GetTables()) {
        append(granule->GetPortions());
        append(granule->GetInsertedPortions());
    }
    State->UnclassifiedPortionCount = portions.size();
    if (State->UnclassifiedPortionCount) {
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
    auto next = std::make_unique<TEvMoveData::TEvContinue>();
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    const auto visit = [&](const TMoveDataScanPortion& item, bool missing) {
        const auto granule = index.GetGranuleOptional(item.PathId);
        const auto portion = granule ? granule->GetPortionOptional(item.PortionId, false) : nullptr;
        if (!portion) {
            return;
        }
        if (missing) {
            next->Retry.push_back(item);
            return;
        }

        const bool inserted = granule->HasInsertedPortion(item.PortionId);
        State->Portions.Add(portion, inserted);
    };
    for (const auto& item : batch.Matches) {
        visit(item, false);
    }
    for (const auto& item : batch.Missing) {
        visit(item, true);
    }
    const size_t missingWithoutRetry = batch.Missing.size() - next->Retry.size();
    const size_t classified = batch.Expired + batch.Matches.size() + batch.Rejected + missingWithoutRetry;
    YDB_LOG_VERIFY(State->UnclassifiedPortionCount >= classified);
    State->UnclassifiedPortionCount -= classified;
    Self->Counters.GetCSCounters().OnMoveDataPortionsRejected(batch.Rejected);
    ctx.Send(State->ScanActor, next.release());
    if (!State->UnclassifiedPortionCount) {
        State->ScanActor = {};
    }
    TryStartPortionRewrites(ctx);
    TryTransitFromProcessingPortions(ctx);
}

void TMoveDataCoordinator::OnRetryPortionRewrites(const TEvMoveData::TEvRetryPortionRewrites& retry, const TActorContext& ctx) {
    if (State && State->Phase == EPhase::ProcessingPortions && retry.RequestId == RequestId &&
        State->Portions.RequeueForRetry(retry.PortionIds)) {
        TryStartPortionRewrites(ctx);
    }
}

void TMoveDataCoordinator::OnVacuumCompleted(const TActorContext& ctx) {
    State->VacuumCompleted = true;
    if (State->Phase == EPhase::WaitingForVacuum || State->Phase == EPhase::Finished) {
        // The executor clears its vacuum flag after this callback returns.
        ctx.Send(Self->SelfId(), new TEvMoveData::TEvCheckVacuumCompletion());
    }
}

void TMoveDataCoordinator::OnCheckVacuumCompletion(const TActorContext& ctx) {
    if (State && State->Phase == EPhase::Finished && State->VacuumCompleted) {
        State.reset();
        TryStartNextRequest(ctx);
    } else if (State && State->Phase == EPhase::WaitingForVacuum) {
        TryFinishAfterVacuum(ctx);
    }
}

bool TMoveDataCoordinator::HasSharedBlobs() const {
    const auto& sharedBlobs = Self->GetStoragesManager()->GetDefaultOperator()->GetSharedBlobs();
    YDB_LOG_VERIFY(sharedBlobs);
    return sharedBlobs->HasBlobsForGroups(State->Request.Groups);
}

void TMoveDataCoordinator::TryFinishAfterVacuum(const TActorContext& ctx) {
    YDB_LOG_VERIFY(State->Phase == EPhase::WaitingForVacuum);
    if (!State->VacuumCompleted) {
        ReportProgress();
        return;
    }
    if (HasSharedBlobs()) {
        State->Phase = EPhase::WaitingForSharedBlobs;
        TryTransitFromWaitingForSharedBlobs(ctx);
        return;
    }
    YDB_LOG_INFO("MoveData gate passed", {"tabletId", Self->TabletID()});
    ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::Success, ctx);
}

void TMoveDataCoordinator::ReportProgress() {
    Self->Counters.GetCSCounters().OnMoveDataGateChecked();
    switch (State->Phase) {
        case EPhase::Inited:
        case EPhase::Started:
            YDB_LOG_VERIFY(false);
            break;
        case EPhase::Finished:
            break;
        case EPhase::WaitingForGC:
            YDB_LOG_DEBUG("MoveData gate waits for GC", {"tabletId", Self->TabletID()});
            break;
        case EPhase::WaitingForVacuum:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByVacuum();
            break;
        case EPhase::ProcessingPortions:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByPortions();
            if (const auto count = State->Portions.GetWritesAwaitingResolution()) {
                YDB_LOG_INFO("MoveData gate waits for write resolution", {"tabletId", Self->TabletID()}, {"writesAwaitingResolution", count});
            }
            break;
        case EPhase::WaitingForSharedBlobs:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByShared();
            YDB_LOG_INFO("MoveData gate waits for shared blobs", {"tabletId", Self->TabletID()});
            break;
    }
}

void TMoveDataCoordinator::OnWriteIndexOutOfSpace(const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx) {
    if (State && State->Phase == EPhase::ProcessingPortions && State->RewriteTaskIds.contains(changes.GetTaskIdentifier())) {
        Stop(ctx);
        ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::NotEnoughSpace, ctx);
    }
}

void TMoveDataCoordinator::ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::EStatus status, const TActorContext& ctx) {
    State->Phase = EPhase::Finished;
    if (status == NKikimrTabletBase::TEvMoveDataResponse::Success) {
        ReportProgress();
    }
    ctx.Send(State->Request.Sender, new TEvTablet::TEvMoveDataResponse(Self->TabletID(), status));
    Self->Counters.GetCSCounters().OnMoveDataFinished();
    if (State->VacuumCompleted) {
        State.reset();
        TryStartNextRequest(ctx);
    }
}

void TMoveDataCoordinator::TryStartPortionRewrites(const TActorContext& ctx) {
    if (!State->Portions.HasRewriteCandidates() ||
        !NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::MoveData)) {
        return;
    }
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    auto portions = State->Portions.NextBatch(MaxMoveDataPortionsPerBatch);
    if (portions.empty()) {
        return;
    }
    auto tasks = index.CreateActualizationContext(Self->DataLocksManager, AppDataVerified().ColumnShardConfig.GetTieringsMemoryLimit());
    auto result = NOlap::NActualizer::TMoveDataActualizer::BuildTasks(tasks, portions, index.GetVersionedIndex());
    if (!result.LockedPortionIds.empty()) {
        State->Portions.DeferLocked(result.LockedPortionIds);
        static constexpr auto RewriteRetryDelay = TDuration::Seconds(5);
        ctx.Schedule(RewriteRetryDelay, new TEvMoveData::TEvRetryPortionRewrites(RequestId, std::move(result.LockedPortionIds)));
    }
    if (!result.Tasks.empty()) {
        for (const auto& task : result.Tasks) {
            State->RewriteTaskIds.insert(task->GetTaskIdentifier());
        }
        Self->StartTtlChanges(std::move(result.Tasks));
    }
}

}   // namespace NKikimr::NColumnShard
