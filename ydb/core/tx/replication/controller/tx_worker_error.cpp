#include "controller_impl.h"

#include <ydb/core/base/path.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

std::optional<std::pair<TString, TString>> ResolveTablePaths(const TReplication::ITarget& target) {
    switch (target.GetKind()) {
    case TReplication::ETargetKind::Table:
        return std::make_pair(CanonizePath(target.GetSrcPath()), CanonizePath(target.GetDstPath()));
    case TReplication::ETargetKind::IndexTable:
        return std::make_pair(
            CanonizePath(TString(ExtractParent(target.GetSrcIndexPath()))),
            CanonizePath(TString(ExtractParent(TString(ExtractParent(target.GetDstPath()))))));
    default:
        return std::nullopt;
    }
}

TVector<TWorkerId> CollectIndexedTableWorkers(const TReplication& replication, const TReplication::ITarget& failed) {
    TVector<TWorkerId> workers;
    const auto table = ResolveTablePaths(failed);
    if (!table) {
        return workers;
    }

    bool indexed = false;
    for (const auto* target : replication.GetTargets()) {
        if (ResolveTablePaths(*target) != table) {
            continue;
        }
        indexed |= target->GetKind() == TReplication::ETargetKind::IndexTable;
        for (const auto wid : target->GetWorkers()) {
            workers.emplace_back(replication.GetId(), target->GetId(), wid);
        }
    }

    if (!indexed) {
        workers.clear();
    }
    return workers;
}

}

class TController::TTxWorkerError: public TTxBase {
    const TWorkerId WorkerId;
    const TString Error;
    const bool SourceOffsetMismatch;
    const TMaybe<ui64> SourceCommittedOffset;
    TMaybe<ui32> RestartWorkerNode;
    bool StopWorkers = false;
    bool RemoveStoppedWorker = false;
    bool HoldWorker = false;
    static constexpr TDuration HeldRecheckDelay = TDuration::Seconds(5);
    bool StopReplicationWorkers = false;
    bool TargetFailed = false;

public:
    explicit TTxWorkerError(TController* self, const TWorkerId& id, const TString& error, bool sourceOffsetMismatch, TMaybe<ui64> sourceCommittedOffset)
        : TTxBase("TxWorkerError", self)
        , WorkerId(id)
        , Error(error)
        , SourceOffsetMismatch(sourceOffsetMismatch)
        , SourceCommittedOffset(sourceCommittedOffset)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_WORKER_ERROR;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"workerId", WorkerId},
            {"error", Error});

        auto replication = Self->Find(WorkerId.ReplicationId());
        if (!replication) {
            YDB_LOG_WARN_CTX(ctx, "Unknown replication",
                {"rid", WorkerId.ReplicationId()});
            return true;
        }

        if (Self->ReplicationsWithSourceOffsetMismatch.contains(WorkerId.ReplicationId())
            || replication->GetState() == TReplication::EState::Removing)
        {
            YDB_LOG_WARN_CTX(ctx, "Replication is being removed",
                {"rid", WorkerId.ReplicationId()});
            return true;
        }

        auto* target = replication->FindTarget(WorkerId.TargetId());
        if (!target) {
            YDB_LOG_WARN_CTX(ctx, "Unknown target",
                {"rid", WorkerId.ReplicationId()},
                {"tid", WorkerId.TargetId()});
            return true;
        }

        if (target->GetDstState() == TReplication::EDstState::Removing) {
            return true;
        }

        const auto build = Self->IndexBuilds.find({WorkerId.ReplicationId(), WorkerId.TargetId()});
        if (build != Self->IndexBuilds.end() && Self->IsCancelledIndexBuild(build->second)) {
            // Removal may not have reached RemoveQueue when this error was
            // received. Check the durable build phase when the transaction runs.
            RemoveStoppedWorker = true;
            return true;
        }

        if (SourceOffsetMismatch && Self->TracksSourceOffsets(WorkerId)) {
            const auto* savedOffset = Self->ProcessedSourceOffsets.FindPtr(WorkerId);
            if (!savedOffset || (SourceCommittedOffset && *SourceCommittedOffset <= savedOffset->NextOffset)) {
                if (const auto* worker = Self->Workers.FindPtr(WorkerId); worker && worker->HasSession()) {
                    RestartWorkerNode = worker->GetSession();
                }
                return true;
            }
            NIceDb::TNiceDb db(txc.DB);
            replication->SetState(TReplication::EState::Error, TStringBuilder() << Error << " Worker " << WorkerId << ".");
            Self->ReplicationsWithSourceOffsetMismatch.insert(WorkerId.ReplicationId());
            db.Table<Schema::Replications>().Key(WorkerId.ReplicationId()).Update(
                NIceDb::TUpdate<Schema::Replications::State>(replication->GetState()),
                NIceDb::TUpdate<Schema::Replications::Issue>(replication->GetIssue()),
                NIceDb::TUpdate<Schema::Replications::SourceOffsetMismatch>(true));
            YDB_LOG_ERROR_CTX(ctx, "Destination source offset mismatch", {"worker", WorkerId}, {"issue", replication->GetIssue()});
            StopWorkers = true;
            return true;
        }

        if (auto* object = Self->FindSchemaObject(*replication, *target);
            replication->GetDesiredState() != TReplication::EState::Done
            && (object ? object->State == ESchemaObjectState::Active : Self->AwaitsAdoption(*replication, *target)))
        {
            // The source table may be gone: a round decides before anything fails.
            YDB_LOG_NOTICE_CTX(ctx, "Worker error held for a schema sync round",
                {"rid", WorkerId.ReplicationId()},
                {"tid", WorkerId.TargetId()},
                {"srcPath", object ? object->SrcPath : target->GetSrcPath()},
                {"error", Error});
            if (!replication->IsTargetHeld(target->GetId())) {
                replication->HoldTarget(target->GetId(), Error);
                NIceDb::TNiceDb db(txc.DB);
                db.Table<Schema::Targets>().Key(WorkerId.ReplicationId(), WorkerId.TargetId())
                    .Update<Schema::Targets::HeldError>(Error);
            }
            replication->RequestSchemaRound();
            HoldWorker = true;
            return true;
        }

        YDB_LOG_ERROR_CTX(ctx, "Worker error",
            {"rid", WorkerId.ReplicationId()},
            {"tid", WorkerId.TargetId()},
            {"error", Error});

        StopReplicationWorkers = replication->GetConfig().HasTransferSpecific();
        TargetFailed = true;
        target->SetDstState(TReplication::EDstState::Error);
        target->SetIssue(Error);

        Self->SetReplicationError(*replication, *target);

        NIceDb::TNiceDb db(txc.DB);
        db.Table<Schema::Replications>().Key(WorkerId.ReplicationId()).Update(
            NIceDb::TUpdate<Schema::Replications::State>(replication->GetState()),
            NIceDb::TUpdate<Schema::Replications::Issue>(replication->GetIssue())
        );
        db.Table<Schema::Targets>().Key(WorkerId.ReplicationId(), WorkerId.TargetId()).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
            NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue())
        );

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (HoldWorker) {
            Self->BootQueue.erase(WorkerId);
            if (auto worker = Self->Workers.find(WorkerId); worker != Self->Workers.end() && worker->second.HasSession()) {
                if (auto session = Self->Sessions.find(worker->second.GetSession()); session != Self->Sessions.end()) {
                    session->second.DetachWorker(WorkerId);
                }
                worker->second.ClearSession();
            }
            if (auto replication = Self->Find(WorkerId.ReplicationId())) {
                replication->Progress(ctx);
                if (replication->ScheduleHeldRecheck()) {
                    ctx.Schedule(HeldRecheckDelay, new TEvPrivate::TEvRunSchemaSyncRound(WorkerId.ReplicationId(), true));
                }
            }
            return;
        }

        if (RestartWorkerNode && Self->HasWorkerSession(WorkerId, *RestartWorkerNode)) {
            Self->StopQueue.emplace(WorkerId, *RestartWorkerNode);
            Self->ScheduleProcessQueues();
            return;
        }
        if (StopWorkers) {
            Self->StopWorkersForMismatch(WorkerId.ReplicationId(), ctx);
            return;
        }

        if (StopReplicationWorkers) {
            // The error is durable before stopping the remaining partitions.
            // IsValidWorker also rejects late/recovered starts in this state.
            for (auto& [id, worker] : Self->Workers) {
                if (id.ReplicationId() != WorkerId.ReplicationId()) {
                    continue;
                }
                Self->BootQueue.erase(id);
                if (!worker.HasSession()) {
                    continue;
                }
                if (id == WorkerId) {
                    // This worker has already stopped; no acknowledgement will follow.
                    const auto session = Self->Sessions.find(worker.GetSession());
                    if (session != Self->Sessions.end()) {
                        session->second.DetachWorker(id);
                    }
                    worker.ClearSession();
                } else {
                    Self->StopQueue.emplace(id, worker.GetSession());
                }
            }
            Self->ScheduleProcessQueues();
        }

        if (TargetFailed) {
            Self->StopIndexedTableWorkers({WorkerId.ReplicationId(), WorkerId.TargetId()});
            Self->UpdateSchemaSyncCounters(WorkerId.ReplicationId());
        }

        if (RemoveStoppedWorker) {
            const auto worker = Self->Workers.find(WorkerId);
            if (worker != Self->Workers.end() && worker->second.HasSession()) {
                const auto session = Self->Sessions.find(worker->second.GetSession());
                if (session != Self->Sessions.end()) {
                    session->second.DetachWorker(WorkerId);
                }

                worker->second.ClearSession();
            }

            // STATUS_STOPPED already confirms that the cancelled writer has
            // exited; do not wait for another stop acknowledgement.
            Self->RemoveQueue.insert(WorkerId);
            Self->RemoveWorker(WorkerId, ctx);
        }
    }

}; // TTxWorkerError

void TController::RunTxWorkerError(const TWorkerId& id, const TString& error, const TActorContext& ctx, bool sourceOffsetMismatch, TMaybe<ui64> sourceCommittedOffset) {
    Execute(new TTxWorkerError(this, id, error, sourceOffsetMismatch, sourceCommittedOffset), ctx);
}

void TController::StopIndexedTableWorkers(const std::pair<ui64, ui64>& key) {
    const auto replication = Find(key.first);
    const auto* target = replication ? replication->FindTarget(key.second) : nullptr;
<<<<<<< HEAD
    if (!target || replication->GetConfig().GetConsistencySettings().HasGlobal()) {
=======
    if (!target || !replication->HasIndexTableTargets()
        || replication->GetConfig().GetConsistencySettings().HasGlobal())
    {
>>>>>>> be0de52ea21 (fix replication : stop an indexed ROW table when one of its targets fails (#62666))
        return;
    }

    if (replication->GetState() == TReplication::EState::Error
        && !TargetsWithStoppedIndexedTable.insert(key).second)
    {
        return;
    }

    for (const auto& id : CollectIndexedTableWorkers(*replication, *target)) {
        const auto* worker = Workers.FindPtr(id);
        if (StoppingWorkers.contains(id) || !worker || !worker->HasSession()) {
            continue;
        }
        StopQueue.emplace(id, worker->GetSession());
    }
    ScheduleProcessQueues();
}

}
