#include "coordinator.h"
#include "scan.h"

#include <ydb/core/tx/columnshard/blobs_action/abstract/storages_manager.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/storage/actualizer/move/move.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

void TMoveDataCoordinator::AcceptRequest(const TActorId& sender, THashSet<ui32> requested, const TActorContext& ctx) {
    Requests.push_back({ sender, std::move(requested) });
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::TryStartNextRequest(const TActorContext& ctx) {
    if (!AllPortionsLoaded || Requests.empty() || RequestRunning) {
        return;
    }
    RequestRunning = true;
    VacuumCompleted = false;
    Self->Counters.GetCSCounters().OnMoveDataStarted();
    Self->Executor()->StartMoveDataVacuumFromOwner();
    if (Self->HasIndex() && !Requests.front().Groups.empty()) {
        StartScan(ctx);
    }
    RequestStep(ctx);
}

void TMoveDataCoordinator::OnAllPortionsLoaded(const TActorContext& ctx) {
    AllPortionsLoaded = true;
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::Stop(const TActorContext& ctx) {
    if (IsActive() && Self->HasIndex() && !Requests.front().Groups.empty()) {
        Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().SetPortionErasedCallback({});
    }
    if (ScanActor) {
        ctx.Send(ScanActor, new TEvents::TEvPoisonPill());
        ScanActor = {};
    }
}

void TMoveDataCoordinator::StartScan(const TActorContext& ctx) {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    index.SetPortionErasedCallback([this](ui64 portionId) {
        if (Portions.Remove(portionId)) {
            RequestStep(Self->ActorContext());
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
    Pending = portions.size();
    if (Pending) {
        ScanActor = ctx.Register(CreateMoveDataScan(Self->SelfId(), std::move(portions), Requests.front().Groups,
                                     NYDBTest::TControllers::GetColumnShardController()->GetMetadataRequestSoftMemoryLimit()),
            TMailboxType::HTSwap, AppDataVerified().BatchPoolId);
    }
}

void TMoveDataCoordinator::OnBatch(TEvMoveData::TEvBatch::TPtr& ev, const TActorContext& ctx) {
    if (ev->Sender != ScanActor) {
        return;
    }
    const auto& batch = *ev->Get();
    auto next = std::make_unique<TEvMoveData::TEvContinue>();
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    const auto visit = [&](const TMoveDataScanPortion& item, bool missing) {
        const auto granule = index.GetGranuleOptional(item.PathId);
        const auto portion = granule ? granule->GetPortionOptional(item.PortionId, false) : nullptr;
        const bool inserted = granule && granule->HasInsertedPortion(item.PortionId);
        if (portion) {
            if (missing) {
                next->Retry.push_back(item);
            } else {
                Portions.Add(portion, !inserted);
            }
        }
    };
    for (const auto& item : batch.Matches) {
        visit(item, false);
    }
    for (const auto& item : batch.Missing) {
        visit(item, true);
    }
    const size_t missingWithoutRetry = batch.Missing.size() - next->Retry.size();
    const size_t classified = batch.Expired + batch.Matches.size() + batch.Rejected + missingWithoutRetry;
    AFL_VERIFY(Pending >= classified);
    Pending -= classified;
    Self->Counters.GetCSCounters().OnMoveDataPortionsRejected(batch.Rejected);
    ctx.Send(ScanActor, next.release());
    if (!Pending) {
        ScanActor = {};
    }
    RequestStep(ctx);
}

void TMoveDataCoordinator::RequestStep(const TActorContext& ctx) {
    if (IsActive() && !PokeScheduled) {
        PokeScheduled = true;
        ctx.Send(Self->SelfId(), new TEvMoveData::TEvPoke());
    }
}

void TMoveDataCoordinator::OnVacuumCompleted(const TActorContext& ctx) {
    VacuumCompleted = true;
    RequestStep(ctx);
}

TMoveDataCoordinator::ECompletionBlocker TMoveDataCoordinator::GetCompletionBlocker() const {
    if (!VacuumCompleted) {
        return ECompletionBlocker::Vacuum;
    }
    if (Pending || Portions.ReadyCount() || Portions.UncommittedCount()) {
        return ECompletionBlocker::Portions;
    }
    const auto& sharedBlobs = Self->GetStoragesManager()->GetDefaultOperator()->GetSharedBlobs();
    AFL_VERIFY(sharedBlobs);
    if (sharedBlobs->HasBlobsForGroups(Requests.front().Groups)) {
        return ECompletionBlocker::SharedBlobs;
    }
    return ECompletionBlocker::None;
}

void TMoveDataCoordinator::ReportProgress(ECompletionBlocker blocker) {
    Self->Counters.GetCSCounters().OnMoveDataGateChecked();
    Self->Counters.GetCSCounters().OnMoveDataQueues(
        Pending, Portions.ReadyCount() - Portions.StartedCount(), Portions.StartedCount(), Portions.UncommittedCount());
    switch (blocker) {
        case ECompletionBlocker::None:
            break;
        case ECompletionBlocker::Vacuum:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByVacuum();
            break;
        case ECompletionBlocker::Portions:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByPortions();
            if (Portions.UncommittedCount()) {
                YDB_LOG_INFO("MoveData gate waits for uncommitted writes", {"tabletId", Self->TabletID()}, {"uncommitted", Portions.UncommittedCount()});
            }
            break;
        case ECompletionBlocker::SharedBlobs:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByShared();
            YDB_LOG_INFO("MoveData gate waits for shared blobs", {"tabletId", Self->TabletID()});
            break;
    }
}

void TMoveDataCoordinator::FinishMigration(const TActorContext& ctx) {
    YDB_LOG_INFO("MoveData gate passed", {"tabletId", Self->TabletID()});

    ctx.Send(Requests.front().Sender, new TEvTablet::TEvMoveDataResponse(Self->TabletID(), NKikimrTabletBase::TEvMoveDataResponse::Success));
    Self->Counters.GetCSCounters().OnMoveDataFinished();
    Stop(ctx);
    Requests.pop_front();
    RequestRunning = false;
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::StartPortionRewrites() {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    auto batch = Portions.NextBatch(MaxMoveDataPortionsPerBatch, [&](const NOlap::TPortionInfo& portion) {
        const auto granule = index.GetGranuleOptional(portion.GetPathId());
        return granule && granule->HasInsertedPortion(portion.GetPortionId());
    });
    if (batch.empty() || !index.IsActualizationStarted() ||
        !NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::MoveData)) {
        return;
    }
    auto tasks = index.CreateActualizationContext(Self->DataLocksManager, AppDataVerified().ColumnShardConfig.GetTieringsMemoryLimit());
    auto changes = NOlap::NActualizer::TMoveDataActualizer::BuildTasks(tasks, batch, index.GetVersionedIndex());
    for (const auto& change : changes) {
        for (const auto& portion : change->GetPortionsToAccess()) {
            Portions.MarkStarted(portion->GetPortionId());
        }
    }
    if (!changes.empty()) {
        Self->StartTtlChanges(std::move(changes));
    }
}

void TMoveDataCoordinator::RunMigrationStep(const TActorContext& ctx) {
    if (Portions.ReadyCount() || Portions.UncommittedCount()) {
        StartPortionRewrites();
    }
    const auto blocker = GetCompletionBlocker();
    ReportProgress(blocker);
    if (blocker == ECompletionBlocker::None) {
        FinishMigration(ctx);
    }
}

void TMoveDataCoordinator::OnPoke(const TActorContext& ctx) {
    PokeScheduled = false;
    RunMigrationStep(ctx);
}

}   // namespace NKikimr::NColumnShard
