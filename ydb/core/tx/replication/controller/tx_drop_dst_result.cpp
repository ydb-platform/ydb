#include "controller_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

void DeleteCompletedSplitMergeWorkers(NIceDb::TNiceDb& db, const TVector<TWorkerId>& parents) {
    using Schema = TControllerSchema;
    for (const auto& parent : parents) {
        db.Table<Schema::CompletedSplitMergeWorkers>().Key(parent.ReplicationId(), parent.TargetId(), parent.WorkerId()).Delete();
    }
}

}

class TController::TTxDropDstResult: public TTxBase {
    TEvPrivate::TEvDropDstResult::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxDropDstResult(TController* self, TEvPrivate::TEvDropDstResult::TPtr& ev)
        : TTxBase("TxDropDstResult", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_DROP_DST_RESULT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", Ev->Get()->ToString()});

        const auto rid = Ev->Get()->ReplicationId;
        const auto tid = Ev->Get()->TargetId;

        Replication = Self->Find(rid);
        if (!Replication) {
            YDB_LOG_WARN_CTX(ctx, "Unknown replication",
                {"rid", rid});
            return true;
        }

        auto* target = Replication->FindTarget(tid);
        if (!target) {
            YDB_LOG_WARN_CTX(ctx, "Unknown target",
                {"rid", rid},
                {"tid", tid});
            return true;
        }

        if (target->GetDstState() != TReplication::EDstState::Removing) {
            YDB_LOG_WARN_CTX(ctx, "Dst state mismatch",
                {"rid", rid},
                {"tid", tid},
                {"state", target->GetDstState()});
            return true;
        }

        if (Ev->Get()->IsSuccess()) {
            YDB_LOG_NOTICE_CTX(ctx, "Target dst dropped",
                {"rid", rid},
                {"tid", tid});
        } else {
            YDB_LOG_ERROR_CTX(ctx, "Drop dst error",
                {"rid", rid},
                {"tid", tid},
                {"status", NKikimrScheme::EStatus_Name(Ev->Get()->Status)},
                {"error", Ev->Get()->Error});
        }

        NIceDb::TNiceDb db(txc.DB);
        if (target->GetKind() == TReplication::ETargetKind::Topic && !Ev->Get()->IsSuccess()) {
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(TStringBuilder() << "Drop dst error: "
                << NKikimrScheme::EStatus_Name(Ev->Get()->Status) << ", " << Ev->Get()->Error);
            Self->SetReplicationError(*Replication, *target);
            db.Table<Schema::Targets>().Key(rid, tid).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
            db.Table<Schema::Replications>().Key(rid).Update(
                NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
                NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue()));
            return true;
        }
        if (target->GetKind() == TReplication::ETargetKind::Topic
            && target->GetStreamState() != TReplication::EStreamState::Removed)
        {
            target->SetDstState(TReplication::EDstState::Done);
            db.Table<Schema::Targets>().Key(rid, tid).Update<Schema::Targets::DstState>(target->GetDstState());
        } else {
            Self->RemoveTarget(db, *Replication, tid);
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Replication) {
            Replication->Progress(ctx);
        }
        Self->ProgressChecksumsAndAlters(ctx);
    }

}; // TTxDropDstResult

void TController::RunTxDropDstResult(TEvPrivate::TEvDropDstResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDropDstResult(this, ev), ctx);
}

void TController::RemoveTarget(NIceDb::TNiceDb& db, TReplication& replication, ui64 targetId) {
    const auto rid = replication.GetId();
    DeleteProcessedSourceOffsets(rid, targetId, db);
    DeleteCompletedSplitMergeWorkers(db, SplitMergeTransitions.ClearTarget(rid, targetId));
    db.Table<Schema::Targets>().Key(rid, targetId).Delete();
    db.Table<Schema::SrcStreams>().Key(rid, targetId).Delete();
    for (const auto wid : replication.FindTarget(targetId)->GetWorkers()) {
        db.Table<Schema::Workers>().Key(rid, targetId, wid).Delete();
    }
    const auto key = std::make_pair(rid, targetId);
    if (auto it = SchemaBarriers.find(key); it != SchemaBarriers.end()) {
        for (const auto& worker : it->second.ExpectedWorkers) {
            db.Table<Schema::SchemaBarrierWorkers>().Key(rid, targetId, worker.WorkerId()).Delete();
        }
        StopSchemaChangeTargetFlush(key);
        SchemaBarriers.erase(it);
    }
    CompleteWorkerSets.erase(key);
    if (auto it = ChecksumStates.find(key); it != ChecksumStates.end()) {
        const auto& checksums = it->second;
        for (const auto& [version, _] : checksums.Attempts) {
            db.Table<Schema::ChecksumResults>().Key(rid, targetId, version.Step, version.TxId).Delete();
        }
        for (const auto& [version, _] : checksums.Results) {
            if (!checksums.Attempts.contains(version)) {
                db.Table<Schema::ChecksumResults>().Key(rid, targetId, version.Step, version.TxId).Delete();
            }
        }
        ChecksumStates.erase(it);
    }
    IndexBuilds.erase({rid, targetId});
    for (auto it = IndexBuildProgress.begin(); it != IndexBuildProgress.end();) {
        if (it->first.ReplicationId() == rid && it->first.TargetId() == targetId) {
            db.Table<Schema::IndexBuildWorkers>().Key(rid, targetId, it->first.WorkerId()).Delete();
            IndexBuildProgress.erase(it++);
        } else {
            ++it;
        }
    }
    replication.RemoveTarget(targetId);
}

}
