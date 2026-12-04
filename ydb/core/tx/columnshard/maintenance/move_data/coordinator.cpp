#include "coordinator.h"
#include "scan.h"

#include <ydb/core/tx/columnshard/blobs_action/abstract/storages_manager.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/engines/storage/actualizer/move/move.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/maintenance/cut_history/intervals/persisted_blobs.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NColumnShard {

class TMoveDataCoordinator::TTxCheckDeletes: public TTransactionBase<TColumnShard> {
    TMoveDataCoordinator& Owner;
    enum class EStage {
        BlobsToDelete,
        BlobsToDeleteWT,
        FoundTargetDelete,
    };

    EStage Stage = EStage::BlobsToDelete;

public:
    explicit TTxCheckDeletes(TMoveDataCoordinator& owner)
        : TBase(owner.Self)
        , Owner(owner)
    {
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        TBlobGroupSelector selector(Self->Info());
        const auto visit = [&](const TLogoBlobID& id) {
            if (Owner.State->TargetIntervals.Contains(id)) {
                Stage = EStage::FoundTargetDelete;
                return false;
            }
            return true;
        };
        using NFindEmptyHistoryIntervals::VisitPersistedBlobs;
        if (Stage == EStage::BlobsToDelete) {
            if (!VisitPersistedBlobs<Schema::BlobsToDelete>(db, selector, visit)) {
                return false;
            }
            if (Stage != EStage::FoundTargetDelete) {
                // New deletes also enter BlobsToDeleteWT, so retries can skip the exhausted legacy table.
                Stage = EStage::BlobsToDeleteWT;
            }
        }
        if (Stage == EStage::BlobsToDeleteWT && !VisitPersistedBlobs<Schema::BlobsToDeleteWT>(db, selector, visit)) {
            return false;
        }
        if (Stage == EStage::FoundTargetDelete) {
            Owner.State->DeleteCheckInFlight = false;
            Owner.State->WaitingForGC = true;
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Stage == EStage::FoundTargetDelete) {
            return;
        }
        Owner.State->DeleteCheckInFlight = false;
        if (Owner.GetCompletionBlocker() == ECompletionBlocker::None) {
            Owner.FinishMigration(ctx);
        }
    }
};

namespace {

NFindEmptyHistoryIntervals::THistoryIntervals CollectTargetIntervals(const TTabletStorageInfo& info, const THashSet<ui32>& groups) {
    using NFindEmptyHistoryIntervals::THistoryIntervals;
    auto intervals = THistoryIntervals::Collect(info, FirstDataChannel, Max<ui32>());
    std::erase_if(intervals, [&](const auto& entry) {
        return !groups.contains(entry.second.Group);
    });
    return THistoryIntervals(info.TabletID, std::move(intervals));
}

}   // namespace

TMoveDataCoordinator::TRequestState::TRequestState(TRequest&& request, const TTabletStorageInfo& info)
    : Request(std::move(request))
    , TargetIntervals(CollectTargetIntervals(info, Request.Groups))
{
}

void TMoveDataCoordinator::OnGcDeletesCommitted(const TActorContext& ctx) {
    if (State && State->WaitingForGC) {
        State->WaitingForGC = false;
        RequestStep(ctx);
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
    State.emplace(std::move(Requests.front()), *Self->Info());
    Requests.pop_front();
    Self->Counters.GetCSCounters().OnMoveDataStarted();
    Self->Executor()->StartMoveDataVacuumFromOwner();
    if (Self->HasIndex() && !State->Request.Groups.empty()) {
        StartScan(ctx);
    }
    RequestStep(ctx);
}

void TMoveDataCoordinator::OnAllPortionsLoaded(const TActorContext& ctx) {
    AllPortionsLoaded = true;
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::Stop(const TActorContext& ctx) {
    if (IsActive() && Self->HasIndex() && !State->Request.Groups.empty()) {
        Self->MutableIndexAs<NOlap::TColumnEngineForLogs>().SetPortionErasedCallback({});
    }
    if (State && State->ScanActor) {
        ctx.Send(State->ScanActor, new TEvents::TEvPoisonPill());
        State->ScanActor = {};
    }
}

void TMoveDataCoordinator::StartScan(const TActorContext& ctx) {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    index.SetPortionErasedCallback([this](ui64 portionId) {
        if (State->Portions.Remove(portionId)) {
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
    State->Pending = portions.size();
    if (State->Pending) {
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
        const bool inserted = granule && granule->HasInsertedPortion(item.PortionId);
        if (portion) {
            if (missing) {
                next->Retry.push_back(item);
            } else {
                State->Portions.Add(portion, !inserted);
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
    AFL_VERIFY(State->Pending >= classified);
    State->Pending -= classified;
    Self->Counters.GetCSCounters().OnMoveDataPortionsRejected(batch.Rejected);
    ctx.Send(State->ScanActor, next.release());
    if (!State->Pending) {
        State->ScanActor = {};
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
    State->VacuumCompleted = true;
    RequestStep(ctx);
}

TMoveDataCoordinator::ECompletionBlocker TMoveDataCoordinator::GetCompletionBlocker() const {
    if (!State->VacuumCompleted) {
        return ECompletionBlocker::Vacuum;
    }
    if (State->Pending || State->Portions.ReadyCount() || State->Portions.UncommittedCount()) {
        return ECompletionBlocker::Portions;
    }
    const auto& sharedBlobs = Self->GetStoragesManager()->GetDefaultOperator()->GetSharedBlobs();
    AFL_VERIFY(sharedBlobs);
    if (sharedBlobs->HasBlobsForGroups(State->Request.Groups)) {
        return ECompletionBlocker::SharedBlobs;
    }
    if (State->WaitingForGC) {
        return ECompletionBlocker::PendingBlobDeletes;
    }
    return ECompletionBlocker::None;
}

void TMoveDataCoordinator::ReportProgress(ECompletionBlocker blocker) {
    Self->Counters.GetCSCounters().OnMoveDataGateChecked();
    Self->Counters.GetCSCounters().OnMoveDataQueues(State->Pending, State->Portions.ReadyCount() - State->Portions.StartedCount(),
        State->Portions.StartedCount(), State->Portions.UncommittedCount());
    switch (blocker) {
        case ECompletionBlocker::None:
            break;
        case ECompletionBlocker::PendingBlobDeletes:
            YDB_LOG_DEBUG("MoveData gate waits for blob deletions", {"tabletId", Self->TabletID()});
            break;
        case ECompletionBlocker::Vacuum:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByVacuum();
            break;
        case ECompletionBlocker::Portions:
            Self->Counters.GetCSCounters().OnMoveDataGateBlockedByPortions();
            if (State->Portions.UncommittedCount()) {
                YDB_LOG_INFO("MoveData gate waits for uncommitted writes", {"tabletId", Self->TabletID()}, {"uncommitted", State->Portions.UncommittedCount()});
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

    ctx.Send(State->Request.Sender, new TEvTablet::TEvMoveDataResponse(Self->TabletID(), NKikimrTabletBase::TEvMoveDataResponse::Success));
    Self->Counters.GetCSCounters().OnMoveDataFinished();
    Stop(ctx);
    State.reset();
    TryStartNextRequest(ctx);
}

void TMoveDataCoordinator::StartPortionRewrites() {
    auto& index = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    auto batch = State->Portions.NextBatch(MaxMoveDataPortionsPerBatch, [&](const NOlap::TPortionInfo& portion) {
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
            State->Portions.MarkStarted(portion->GetPortionId());
        }
    }
    if (!changes.empty()) {
        Self->StartTtlChanges(std::move(changes));
    }
}

void TMoveDataCoordinator::RunMigrationStep(const TActorContext& ctx) {
    if (State->Portions.ReadyCount() || State->Portions.UncommittedCount()) {
        StartPortionRewrites();
    }
    const auto blocker = GetCompletionBlocker();
    ReportProgress(blocker);
    if (blocker != ECompletionBlocker::None) {
        return;
    }
    if (State->TargetIntervals.Empty()) {
        FinishMigration(ctx);
    } else if (!State->DeleteCheckInFlight) {
        State->DeleteCheckInFlight = true;
        Self->Execute(new TTxCheckDeletes(*this), ctx);
    }
}

void TMoveDataCoordinator::OnPoke(const TActorContext& ctx) {
    PokeScheduled = false;
    if (State) {
        RunMigrationStep(ctx);
    }
}

}   // namespace NKikimr::NColumnShard
