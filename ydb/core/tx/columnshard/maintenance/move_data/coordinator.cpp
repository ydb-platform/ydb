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

#include <vector>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

TMoveDataCoordinator& TMoveDataCoordinator::Get(TColumnShard& shard) {
    return *shard.MoveDataCoordinator;
}

void TMoveDataCoordinator::OnChangesFinished(const NOlap::TColumnEngineChanges& changes, const TActorContext& ctx) {
    const auto* ttl = dynamic_cast<const NOlap::TTTLColumnEngineChanges*>(&changes);
    const auto* cleanup = dynamic_cast<const NOlap::TCleanupPortionsColumnEngineChanges*>(&changes);
    if (!ttl && !cleanup) {
        return;
    }

    YDB_LOG_VERIFY(State->Phase == EPhase::ProcessingPortions);
    if (FinishIfYellowStop(ctx)) {
        return;
    }
    if (ttl) {
        const bool ownRewrite = State->InFlightRewrites.erase(ttl->GetTaskIdentifier());
        if (!ttl->IsAborted()) {
            for (const auto& [address, _] : ttl->GetPortionsToRemove().GetPortions()) {
                State->Portions.OnPortionRetired(address.GetPortionId());
            }
        } else if (ownRewrite) {
            for (const auto& portion : ttl->GetPortionsToAccess()) {
                State->Portions.OnRewriteAborted(portion->GetPortionId());
            }
        }
        if (ownRewrite) {
            TryStartPortionRewrites();
        }
    } else if (!cleanup->IsAborted()) {
        for (const auto& portion : cleanup->GetPortionsToDrop()) {
            State->Portions.OnPortionErased(portion->GetPortionId());
        }
    }
    TryTransitFromProcessingPortions(ctx);
}

void TMoveDataCoordinator::TryTransitFromProcessingPortions(const TActorContext& ctx) {
    YDB_LOG_VERIFY(State->Phase == EPhase::ProcessingPortions);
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
        // A running task has already extracted its deletes from the manager.
        if (!State->PendingBlobDeletes.empty() || Self->GetStoragesManager()->GetDefaultOperator()->IsGCInProgress()) {
            State->Phase = EPhase::WaitingForGC;
            ReportProgress();
            return;
        }
    }
    TransitToWaitingForLocalDbVacuum(ctx);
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
        TransitToWaitingForLocalDbVacuum(ctx);
    }
}

void TMoveDataCoordinator::AcceptRequest(const TActorId& sender, THashSet<ui32> requested, const TActorContext& ctx) {
    Requests.push_back({ sender, std::move(requested) });
    if (AllPortionsLoaded && !State) {
        TryStartNextRequest(ctx);
    }
}

void TMoveDataCoordinator::TryStartNextRequest(const TActorContext& ctx) {
    YDB_LOG_ENSURE(!State);
    if (Requests.empty()) {
        return;
    }
    State.emplace();
    State->Request = std::move(Requests.front());
    Requests.pop_front();
    Self->Counters.GetCSCounters().OnMoveDataStarted();
    Self->Executor()->StartMoveDataVacuumFromOwner();
    if (State->Request.Groups.empty() || !Self->HasIndex()) {
        TransitToWaitingForGC(ctx);
        return;
    }
    State->Phase = EPhase::ProcessingPortions;
    StartScan(ctx);
    TryTransitFromProcessingPortions(ctx);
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
    if (!State || State->Phase != EPhase::ProcessingPortions) {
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
        if (!FinishIfYellowStop(Self->ActorContext())) {
            State->Portions.OnPortionAdded(portionId);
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
        }
    }
    Self->Counters.GetCSCounters().OnMoveDataPortionsWithoutMatchingGroups(batch.NoMatchedGroups);
    ctx.Send(State->ScanActor, new TEvMoveData::TEvContinue());
    if (batch.Finished) {
        State->ScanActor = {};
    }
    TryStartPortionRewrites();
    TryTransitFromProcessingPortions(ctx);
}

void TMoveDataCoordinator::OnShardWakeup() {
    if (!State || State->Phase != EPhase::ProcessingPortions) {
        return;
    }
    if (!State->ScanActor && State->Portions.OnlyRewriteCandidatesRemain()) {
        TryStartPortionRewrites();
    }
}

void TMoveDataCoordinator::OnLocalDbVacuumCompleted(const TActorContext& ctx) {
    // Yellow-stop can release the request before the executor finishes its vacuum.
    if (!State) {
        return;
    }
    State->LocalDbVacuumCompleted = true;
    if (State->Phase == EPhase::WaitingForLocalDbVacuum) {
        // The executor clears its vacuum flag after this callback returns.
        ctx.Send(Self->SelfId(), new TEvMoveData::TEvCheckLocalDbVacuumCompletion());
    }
}

void TMoveDataCoordinator::TransitToWaitingForLocalDbVacuum(const TActorContext& ctx) {
    State->Phase = EPhase::WaitingForLocalDbVacuum;
    if (State->LocalDbVacuumCompleted) {
        // The GC action marks itself finished after this callback returns.
        ctx.Send(Self->SelfId(), new TEvMoveData::TEvCheckLocalDbVacuumCompletion());
    } else {
        ReportProgress();
    }
}

void TMoveDataCoordinator::OnCheckLocalDbVacuumCompletion(const TActorContext& ctx) {
    YDB_LOG_ENSURE(State && State->LocalDbVacuumCompleted);
    YDB_LOG_ENSURE(State->Phase == EPhase::WaitingForLocalDbVacuum);
    Self->Counters.GetCSCounters().OnMoveDataCompletionChecked();
    YDB_LOG_INFO("MoveData gate passed", {"tabletId", Self->TabletID()});
    ReplyAndFinish(NKikimrTabletBase::TEvMoveDataResponse::Success, ctx);
}

void TMoveDataCoordinator::ReportProgress() {
    Self->Counters.GetCSCounters().OnMoveDataCompletionChecked();
    switch (State->Phase) {
        case EPhase::Started:
            YDB_LOG_VERIFY(false);
            break;
        case EPhase::WaitingForGC:
            YDB_LOG_DEBUG("MoveData gate waits for GC", {"tabletId", Self->TabletID()});
            break;
        case EPhase::WaitingForLocalDbVacuum:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByVacuum();
            break;
        case EPhase::ProcessingPortions:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByPortions();
            if (const auto count = State->Portions.GetWaitingForCommitCount()) {
                YDB_LOG_INFO("MoveData gate waits for write resolution", {"tabletId", Self->TabletID()}, {"writesAwaitingResolution", count});
            }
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
    ctx.Send(State->Request.Sender, new TEvTablet::TEvMoveDataResponse(Self->TabletID(), status));
    Self->Counters.GetCSCounters().OnMoveDataFinished();
    State.reset();
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::TryStartPortionRewrites() {
    if (!State->InFlightRewrites.empty() ||
        !NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::MoveData)) {
        return;
    }
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    auto portions = State->Portions.NextBatch(MaxMoveDataPortionsPerBatch);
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
        YDB_LOG_VERIFY(State->InFlightRewrites.insert(task->GetTaskIdentifier()).second);
        for (const auto& portion : task->GetPortionsToAccess()) {
            State->Portions.OnRewriteStarted(portion->GetPortionId());
        }
    }
    Self->StartTtlChanges(std::move(rewrites));
}

}   // namespace NKikimr::NColumnShard
