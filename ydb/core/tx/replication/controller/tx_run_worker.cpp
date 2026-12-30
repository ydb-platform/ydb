#include "controller_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

void SaveCompletedSplitMergeWorker(NIceDb::TNiceDb& db, const TWorkerId& parent) {
    using Schema = TControllerSchema;
    db.Table<Schema::CompletedSplitMergeWorkers>().Key(parent.ReplicationId(), parent.TargetId(), parent.WorkerId()).Update();
}

void DeleteCompletedSplitMergeWorkers(NIceDb::TNiceDb& db, const TVector<TWorkerId>& parents) {
    using Schema = TControllerSchema;
    for (const auto& parent : parents) {
        db.Table<Schema::CompletedSplitMergeWorkers>().Key(parent.ReplicationId(), parent.TargetId(), parent.WorkerId()).Delete();
    }
}

}

class TController::TTxRunWorker: public TTxBase {
    TEvService::TEvRunWorker::TPtr Event;
    TWorkerId Id;
    bool Register = false;

public:
    TTxRunWorker(TController* self, TEvService::TEvRunWorker::TPtr& ev)
        : TTxBase("TxRunWorker", self)
        , Event(ev)
        , Id(0, 0, 0)
    {}

    TTxType GetTxType() const override {
        return TXTYPE_RUN_WORKER;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto& record = Event->Get()->Record;
        Id = TWorkerId::Parse(record.GetWorker());
        if (!Self->IsValidWorker(Id)) {
            auto* target = Self->FindTarget(Id);
            if (target && !Self->CanRunTargetWorkers(Id.ReplicationId(), Id.TargetId())) {
                target->MarkWorkerRunRejected();
            }
            return true;
        }

        // A zero heartbeat means "registered but has not reported a heartbeat" and
        // is intentionally ignored by the heartbeat quorum on recovery.
        // RunWorker is repeated (registrar on start, resent DataEnd), keep the existing heartbeat.
        NIceDb::TNiceDb db(txc.DB);
        auto row = db.Table<Schema::Workers>().Key(Id.ReplicationId(), Id.TargetId(), Id.WorkerId()).Select();
        if (!row.IsReady()) {
            return false;
        }
        if (!row.IsValid()) {
            db.Table<Schema::Workers>().Key(Id.ReplicationId(), Id.TargetId(), Id.WorkerId()).Update(
                NIceDb::TUpdate<Schema::Workers::HeartbeatVersionStep>(0),
                NIceDb::TUpdate<Schema::Workers::HeartbeatVersionTxId>(0));
        }
        Register = true;
        return true;
    }

    void Complete(const TActorContext&) override {
        if (!Register) {
            return;
        }

        auto* worker = Self->GetOrCreateWorker(Id);

        if (!worker->HasSession()) {
            Self->BootQueue.insert(Id);
        }

        Self->ScheduleProcessQueues();
    }
};

void TController::Handle(TEvService::TEvRunWorker::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    RunTxRunWorker(ev, ctx);
}

void TController::RunTxRunWorker(TEvService::TEvRunWorker::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxRunWorker(this, ev), ctx);
}

class TController::TTxRemoveWorker: public TTxBase {
    const TWorkerId Id;
    bool Remove = false;
    bool Collected = false;

public:
    TTxRemoveWorker(TController* self, const TWorkerId& id)
        : TTxBase("TxRemoveWorker", self)
        , Id(id)
    {}

    TTxType GetTxType() const override {
        return TXTYPE_REMOVE_WORKER;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        if (!Self->RemoveQueue.contains(Id)) {
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        if (Self->SplitMergeTransitions.IsParentRemovalRequested(Id)) {
            SaveCompletedSplitMergeWorker(db, Id);
            Collected = Self->EraseSchemaBarrierWorker(Id, db, ctx);
        } else {
            // Once any worker leaves, the persisted worker set is no longer
            // complete. Keep schema reports blocked until
            // the next registration pass recreates it.
            db.Table<Schema::Targets>().Key(Id.ReplicationId(), Id.TargetId()).Update(
                NIceDb::TUpdate<Schema::Targets::WorkerSetComplete>(false));
            DeleteCompletedSplitMergeWorkers(db,
                Self->SplitMergeTransitions.ClearTarget(Id.ReplicationId(), Id.TargetId()));
        }
        db.Table<Schema::Workers>().Key(Id.ReplicationId(), Id.TargetId(), Id.WorkerId()).Delete();
        Remove = true;
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Collected) {
            Self->StartCollectedSchemaBarrier(std::make_pair(Id.ReplicationId(), Id.TargetId()), ctx);
        }

        if (!Remove || !Self->RemoveQueue.contains(Id)) {
            return;
        }

        Self->RemoveQueue.erase(Id);
        const bool parentRemovalRequested = Self->SplitMergeTransitions.IsParentRemovalRequested(Id);
        if (parentRemovalRequested) {
            Self->SplitMergeTransitions.CompleteTransition(Id);
        } else {
            Self->CompleteWorkerSets.erase(std::make_pair(Id.ReplicationId(), Id.TargetId()));
        }

        const auto worker = Self->Workers.find(Id);
        if (worker != Self->Workers.end() && worker->second.HasHeartbeat()) {
            const auto heartbeat = worker->second.GetHeartbeat();
            auto workers = Self->WorkersByHeartbeat.find(heartbeat);
            if (workers != Self->WorkersByHeartbeat.end()) {
                workers->second.erase(Id);
                if (workers->second.empty()) {
                    Self->WorkersByHeartbeat.erase(workers);
                }
            }
        }

        Self->WorkersWithHeartbeat.erase(Id);
        Self->PendingHeartbeats.erase(Id);
        if (worker != Self->Workers.end() && worker->second.HasSession()) {
            const auto session = Self->Sessions.find(worker->second.GetSession());
            if (session != Self->Sessions.end()) {
                session->second.DetachWorker(Id);
            }
        }

        Self->LagExpiryQueue.Remove(Id);
        Self->StoppingWorkers.erase(Id);
        Self->Workers.erase(Id);
        Self->TabletCounters->Simple()[COUNTER_WORKERS] = Self->Workers.size();
        Self->TabletCounters->Simple()[COUNTER_WORKERS_WITH_HEARTBEAT] = Self->WorkersWithHeartbeat.size();
        Self->TabletCounters->Simple()[COUNTER_WORKERS_PENDING_HEARTBEAT] = Self->PendingHeartbeats.size();

        if (parentRemovalRequested) {
            Self->RemoveParentsWithReadyChildren(ctx);
            Self->RunTxHeartbeat(ctx);
        }

        const auto replication = Self->Find(Id.ReplicationId());
        if (!replication) {
            return;
        }

        auto* target = replication->FindTarget(Id.TargetId());
        if (!target) {
            return;
        }

        target->RemoveWorker(Id.WorkerId());
        target->Progress(ctx);
        Self->RunTxIndexBuild(ctx);
    }
};

void TController::RunTxRemoveWorker(const TWorkerId& id, const TActorContext& ctx) {
    Execute(new TTxRemoveWorker(this, id), ctx);
}

class TController::TTxCompleteWorkerSet: public TTxBase {
    TEvPrivate::TEvCompleteWorkerSet::TPtr Event;
    bool Accepted = false;
    bool RestartRegistration = false;

public:
    TTxCompleteWorkerSet(TController* self, TEvPrivate::TEvCompleteWorkerSet::TPtr& ev)
        : TTxBase("TxCompleteWorkerSet", self)
        , Event(ev)
    {}

    TTxType GetTxType() const override {
        return TXTYPE_COMPLETE_WORKER_SET;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        const auto key = std::make_pair(Event->Get()->ReplicationId, Event->Get()->TargetId);
        const auto replication = Self->Find(key.first);
        if (!replication || !replication->FindTarget(key.second)) {
            // A late registrar completion must not recreate a removed target.
            return true;
        }
        auto* target = replication->FindTarget(key.second);
        if (!target->IsExpectedWorkerRegistrar(Event->Sender)) {
            YDB_LOG_DEBUG_CTX(ctx, "Ignore obsolete worker registrar",
                {"rid", key.first},
                {"tid", key.second},
                {"sender", Event->Sender});
            return true;
        }
        const bool canRunWorkers = Self->CanRunTargetWorkers(key.first, key.second);
        if (!canRunWorkers || target->IsWorkerRunRejected()) {
            target->ResetWorkerRegistar();
            RestartRegistration = canRunWorkers;
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        if (const auto step = Event->Get()->StreamCreationStep;
            step && target->GetKind() == TReplication::ETargetKind::IndexTable
            && !replication->GetConfig().GetConsistencySettings().HasGlobal())
        {
            replication->SetIndexStreamCreationStep(key.second, step);
            db.Table<Schema::SrcStreams>().Key(key.first, key.second).Update<Schema::SrcStreams::CreationStep>(step);
        }
        db.Table<Schema::Targets>().Key(key.first, key.second).Update(
            NIceDb::TUpdate<Schema::Targets::WorkerSetComplete>(true));
        Accepted = true;
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        if (Accepted) {
            Self->CompleteWorkerSets.insert({Event->Get()->ReplicationId, Event->Get()->TargetId});
        }

        if (!RestartRegistration) {
            return;
        }

        YDB_LOG_NOTICE_CTX(ctx, "Restart worker registration instead of completing the worker set",
            {"rid", Event->Get()->ReplicationId},
            {"tid", Event->Get()->TargetId});
        const auto replication = Self->Find(Event->Get()->ReplicationId);
        auto* target = replication ? replication->FindTarget(Event->Get()->TargetId) : nullptr;
        if (target) {
            target->Progress(ctx);
        }
    }
};

void TController::Handle(TEvPrivate::TEvCompleteWorkerSet::TPtr& ev, const TActorContext& ctx) {
    RunTxCompleteWorkerSet(ev, ctx);
}

void TController::RunTxCompleteWorkerSet(TEvPrivate::TEvCompleteWorkerSet::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxCompleteWorkerSet(this, ev), ctx);
}

}
