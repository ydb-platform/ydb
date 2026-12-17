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
<<<<<<< HEAD
=======
    auto* removed = replication.FindTarget(targetId);
    // Members are rows of this target only; nothing else erases them once it is gone.
    EraseSchemaBarrier(db, {rid, targetId});
    TargetsWithDeferredSchemaReport.erase({rid, targetId});
    const auto* removedObject = FindSchemaObject(replication, *removed);
    if (removedObject && removedObject->TargetId == targetId && replication.GetState() != TReplication::EState::Removing
        && HasIndexTargets(replication, *removed))
    {
        // Index targets find their object through this target: park it until they are gone.
        removed->SetDstPathId({});
        removed->SetDstState(TReplication::EDstState::Done);
        removed->SetStreamState(TReplication::EStreamState::Removed);
        db.Table<Schema::Targets>().Key(rid, targetId).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(removed->GetDstState()),
            NIceDb::TUpdate<Schema::Targets::DstPathOwnerId>(InvalidOwnerId),
            NIceDb::TUpdate<Schema::Targets::DstPathLocalId>(InvalidLocalPathId));
        db.Table<Schema::SrcStreams>().Key(rid, targetId).Update<Schema::SrcStreams::State>(removed->GetStreamState());
        return;
    }
    const auto* base = removedObject ? replication.FindBaseTableTarget(*removed) : nullptr;
    const ui64 parkedBaseId = base && IsParkedTable(*base) ? base->GetId() : 0;

>>>>>>> cacfa41c52a (fix replication : cancel index builds on DONE past barriers of other tables (#63027))
    DeleteProcessedSourceOffsets(rid, targetId, db);
    DeleteCompletedSplitMergeWorkers(db, SplitMergeTransitions.ClearTarget(rid, targetId));
    EraseSchemaBarrier(db, {rid, targetId});
    db.Table<Schema::Targets>().Key(rid, targetId).Delete();
    db.Table<Schema::SrcStreams>().Key(rid, targetId).Delete();
    for (const auto wid : replication.FindTarget(targetId)->GetWorkers()) {
        db.Table<Schema::Workers>().Key(rid, targetId, wid).Delete();
    }

    const auto key = std::make_pair(rid, targetId);
    CompleteWorkerSets.erase(key);
    if (auto it = ChecksumStates.find(key); it != ChecksumStates.end()) {
        it->second.Remove(key, db);
        ChecksumStates.erase(it);
    }

    if (const auto build = IndexBuilds.find({rid, targetId}); build != IndexBuilds.end()) {
        for (const auto& assigned : build->second.GetAssignments()) {
            WriteTxIdToCommitBackoff.erase(assigned.GetWriteTxId());
        }
        IndexBuilds.erase(build);
    }
    if (const auto actor = IndexReadyActors.find(key); actor != IndexReadyActors.end()) {
        Send(actor->second, new TEvents::TEvPoison());
        IndexReadyActors.erase(actor);
    }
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
