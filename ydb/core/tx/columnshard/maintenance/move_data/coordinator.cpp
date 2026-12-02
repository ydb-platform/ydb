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
    if (Requests.size() == 1) {
        StartRequest(ctx);
    }
}

void TMoveDataCoordinator::StartRequest(const TActorContext& ctx) {
    ScanRequired = Self->HasIndex() && !Requests.front().Groups.empty();
    VacuumCompleted = false;
    Self->Counters.GetCSCounters().OnMoveDataStarted();
    Self->Executor()->StartMoveDataVacuumFromOwner();
    RequestStep(ctx);
}

void TMoveDataCoordinator::OnAllPortionsLoaded(const TActorContext& ctx) {
    AllPortionsLoaded = true;
    RequestStep(ctx);
}

void TMoveDataCoordinator::OnPortionCommitted(ui64 id, bool removed) {
    Portions.OnPortionCommitted(id, removed);
}

void TMoveDataCoordinator::StopScan(const TActorContext& ctx) {
    if (ScanActor) {
        ctx.Send(ScanActor, new TEvents::TEvPoisonPill());
        ScanActor = {};
    }
}

void TMoveDataCoordinator::StartScan(const TActorContext& ctx) {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    std::vector<TMoveDataScanPortion> portions;
    const auto append = [&](const auto& source, bool committed) {
        for (const auto& [_, portion] : source) {
            if (committed && portion->HasRemoveSnapshot()) {
                continue;
            }
            const auto schema = portion->GetSchema(index.GetVersionedIndex());
            if (portion->HasBlobsInBlobStorage(schema->GetIndexInfo())) {
                portions.push_back({ portion->GetPathId(), portion->GetPortionId(), portion->PredictAccessorsMemory(schema), portion });
            }
        }
    };
    for (const auto& [_, granule] : index.GetTables()) {
        append(granule->GetPortions(), true);
        append(granule->GetInsertedPortions(), false);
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
        if (portion && (inserted || !portion->HasRemoveSnapshot())) {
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
    const size_t classified = batch.Expired + batch.Matches.size() + batch.Rejected + batch.Missing.size() - next->Retry.size();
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

    // Removal snapshots are durable. Cleanup can resume after Hive restarts the tablet.
    ctx.Send(Requests.front().Sender, new TEvTablet::TEvMoveDataResponse(Self->TabletID(), NKikimrTabletBase::TEvMoveDataResponse::Success));
    Self->Counters.GetCSCounters().OnMoveDataFinished();
    Requests.pop_front();
    if (IsActive()) {
        StartRequest(ctx);
    }
}

void TMoveDataCoordinator::StartPortionRewrites() {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    if (!index.IsActualizationStarted() ||
        !NYDBTest::TControllers::GetColumnShardController()->IsBackgroundEnabled(NYDBTest::ICSController::EBackground::MoveData)) {
        return;
    }
    auto tasks = index.CreateActualizationContext(Self->DataLocksManager, AppDataVerified().ColumnShardConfig.GetTieringsMemoryLimit());
    NOlap::NActualizer::TMoveDataActualizer::BuildTasks(tasks, Portions.NextBatch(1024), index.GetVersionedIndex());
    std::vector<std::shared_ptr<NOlap::TTTLColumnEngineChanges>> changes;
    for (const auto& [_, group] : tasks.GetTasks()) {
        for (const auto& task : group) {
            const auto& change = task.GetTask();
            for (const auto& portion : change->GetPortionsToAccess()) {
                Portions.MarkStarted(portion->GetPortionId());
            }
            changes.push_back(change);
        }
    }
    if (!changes.empty()) {
        Self->StartTtlChanges(std::move(changes));
    }
}

void TMoveDataCoordinator::RunMigrationStep(const TActorContext& ctx) {
    if (!IsActive()) {
        return;
    }
    if (ScanRequired) {
        if (!AllPortionsLoaded) {
            return;
        }
        ScanRequired = false;
        StartScan(ctx);
    }
    if (Portions.ReadyCount()) {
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
