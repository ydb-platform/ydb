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
    const NKikimrReplication::TEvWorkerStatus::EReason Reason;
    const NKikimrReplication::TEvWorkerStatus::EErrorKind ErrorKind;
    TReplication::TPtr AuthenticationFailure;
    const TString CredentialInstanceId;
    const TMaybe<ui64> SourceCommittedOffset;
    TMaybe<ui32> RestartWorkerNode;
    bool StopWorkers = false;
    bool RemoveStoppedWorker = false;
    bool HoldWorker = false;
    static constexpr TDuration HeldRecheckDelay = TDuration::Seconds(5);
    bool StopReplicationWorkers = false;
    bool TargetFailed = false;

public:
    explicit TTxWorkerError(TController* self, const TWorkerId& id, const NKikimrReplication::TEvWorkerStatus& status)
        : TTxBase("TxWorkerError", self)
        , WorkerId(id)
        , Error(status.GetErrorDescription())
        , Reason(status.GetReason())
        , ErrorKind(status.GetErrorKind())
        , CredentialInstanceId(status.GetCredentialInstanceId())
        , SourceCommittedOffset(status.HasSourceCommittedOffset() ? TMaybe<ui64>(status.GetSourceCommittedOffset()) : Nothing())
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

        const bool authentication = Reason == NKikimrReplication::TEvWorkerStatus::REASON_ERROR
            && ErrorKind == NKikimrReplication::TEvWorkerStatus::ERROR_KIND_SOURCE_AUTHENTICATION;
        if (authentication && !replication->AreCredentialsSame(CredentialInstanceId)) {
            // An ALTER can run between event acceptance and this transaction.
            // Retire the assigned worker without attributing its old failure to
            // the new credentials, even when the service has already erased it.
            if (const auto* worker = Self->Workers.FindPtr(WorkerId); worker && worker->HasSession()) {
                RestartWorkerNode = worker->GetSession();
            }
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

        if (Reason == NKikimrReplication::TEvWorkerStatus::REASON_SOURCE_OFFSET_MISMATCH && Self->TracksSourceOffsets(WorkerId)) {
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
            PersistReplicationState(db, *replication,
                NIceDb::TUpdate<Schema::Replications::SourceOffsetMismatch>(true));
            YDB_LOG_ERROR_CTX(ctx, "Destination source offset mismatch", {"worker", WorkerId}, {"issue", replication->GetIssue()});
            StopWorkers = true;
            return true;
        }

        // The first failure owns recovery. Each affected ROW table still needs
        // its own sibling stops, even when another table already started refresh.
        if (authentication && replication->GetAuthenticationErrorTargetId()) {
            TargetFailed = true;
            return true;
        }

        const bool recover = authentication && replication->CanRecoverAuthenticationError()
            && target->GetDstState() == TReplication::EDstState::Ready;
        if (auto* object = Self->FindSchemaObject(*replication, *target);
            !recover && replication->GetDesiredState() != TReplication::EState::Done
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
        if (recover) {
            replication->SetAuthenticationError(replication->GetSecretRevision(), target->GetId());
            AuthenticationFailure = replication;
        }

        NIceDb::TNiceDb db(txc.DB);
        PersistReplicationState(db, *replication);
        db.Table<Schema::Targets>().Key(WorkerId.ReplicationId(), WorkerId.TargetId()).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
            NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue())
        );

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (AuthenticationFailure) {
            AuthenticationFailure->Progress(ctx);
        }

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
                    ctx.Schedule(HeldRecheckDelay, NActors::NewEvent<TEvPrivate::TEvRunSchemaSyncRound>(WorkerId.ReplicationId(), true, true));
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

void TController::RunTxWorkerError(const TWorkerId& id, const NKikimrReplication::TEvWorkerStatus& status,
        const TActorContext& ctx) {
    Execute(new TTxWorkerError(this, id, status), ctx);
}

void TController::ResetStoppedIndexedTables(ui64 rid) {
    EraseNodesIf(TargetsWithStoppedIndexedTable, [rid](const auto& key) {
        return key.first == rid;
    });
}

void TController::StopIndexedTableWorkers(const std::pair<ui64, ui64>& key) {
    const auto replication = Find(key.first);
    const auto* target = replication ? replication->FindTarget(key.second) : nullptr;
    if (!target || !replication->HasIndexTableTargets()
        || replication->GetConfig().GetConsistencySettings().HasGlobal())
    {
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
