#include "controller_impl.h"

#include <util/generic/algorithm.h>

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
        auto* object = Self->FindSchemaObject(*Replication, *target);
        // A replication DROP removes the target whatever happened to its destination, as without schema sync.
        if (!Ev->Get()->IsSuccess() && Replication->GetState() != TReplication::EState::Removing && object) {
            // The destination may still be there: keep the target, and with it the path, for a later round to retry.
            if (object->State != ESchemaObjectState::Active) {
                DelaySchemaObjectRemoval(*object, ctx.Now());
                PersistSchemaObject(db, rid, *object);
            }
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(TStringBuilder() << "Drop dst error: "
                << NKikimrScheme::EStatus_Name(Ev->Get()->Status) << ", " << Ev->Get()->Error);
            db.Table<Schema::Targets>().Key(rid, tid).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
            if (Replication->GetDesiredState() == TReplication::EState::Done) {
                // No round runs under DONE: fail it rather than finish with the destination left; a DONE retry retries.
                Self->SetReplicationError(*Replication, *target);
                db.Table<Schema::Replications>().Key(rid).Update(
                    NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
                    NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue()));
            }
            return true;
        }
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
        // The backoff stays while another target of the object (its table or an index) has a failed or retried removal.
        if (object && object->RemovalRetryDelay && Ev->Get()->IsSuccess()
            && !AnyOf(Self->CollectSchemaObjectTargets(*Replication, *object), [&](ui64 id) {
                const auto* other = Replication->FindTarget(id);
                return id != tid && other && (IsFailedTargetRemoval(*other)
                    || other->GetDstState() == TReplication::EDstState::Removing
                    || other->GetStreamState() == TReplication::EStreamState::Removing);
            }))
        {
            object->RemovalRetryDelay = {};
            object->RemovalRetryAfter = {};
            object->RemovalAttemptDelayed = false;
            PersistSchemaObject(db, rid, *object);
        }
        if (target->GetKind() == TReplication::ETargetKind::Topic
            && target->GetStreamState() != TReplication::EStreamState::Removed)
        {
            // The destination is gone: a later removal must only drop the consumer.
            target->SetDstState(TReplication::EDstState::Done);
            target->SetDstPathId({});
            db.Table<Schema::Targets>().Key(rid, tid).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::DstPathOwnerId>(InvalidOwnerId),
                NIceDb::TUpdate<Schema::Targets::DstPathLocalId>(InvalidLocalPathId));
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
<<<<<<< HEAD
        Self->ProgressChecksumsAndAlters(ctx);
=======
        Self->MaybeResumeDeferredAlter(Ev->Get()->ReplicationId, ctx);
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
    }

}; // TTxDropDstResult

void TController::RunTxDropDstResult(TEvPrivate::TEvDropDstResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDropDstResult(this, ev), ctx);
}

void TController::RemoveTarget(NIceDb::TNiceDb& db, TReplication& replication, ui64 targetId) {
    const auto rid = replication.GetId();
<<<<<<< HEAD
    TargetsWithDeferredSchemaReport.erase({rid, targetId});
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

>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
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
        // Without a GLOBAL replication nothing commits the write txs of a join left by an older controller.
        if (build->second.GetPhase() == NKikimrReplication::TIndexBuildState::JOINING
            && !AnyOf(Replications, [](const auto& item) { return item.second->GetConfig().GetConsistencySettings().HasGlobal(); }))
        {
            GlobalWriteTxs.DropIndexJoin(TRowVersion::FromProto(build->second.GetJoinVersion()), CommittingTxId);
            SaveGlobalWriteTxs(db);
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
    if (auto* object = FindSchemaObject(replication, *replication.FindTarget(targetId)); object && object->TargetId == targetId) {
        object->TargetId = 0;
        object->NotReplicatedIndexes.clear();
        object->RemovalRetryAfter = {};
        object->RemovalRetryDelay = {};
        object->RemovalAttemptDelayed = false;
        replication.GetSchemaSync().Identified.erase(targetId);
        if (object->State == ESchemaObjectState::Dropping) {
            EraseSchemaObject(db, rid, object->Id);
            replication.GetSchemaSync().Objects.erase(object->Id);
            // A re-created table waits for this destination path.
            replication.RequestSchemaRound();
        } else {
            PersistSchemaObject(db, rid, *object);
            if (object->State == ESchemaObjectState::Blocked) {
                // Walks skipped it while it cleaned up and may have taken in a drop of its source.
                replication.RequestSchemaRound();
            }
        }
    }
    replication.RemoveTarget(targetId);

    if (parkedBaseId && !HasIndexTargets(replication, *replication.FindTarget(parkedBaseId))) {
        RemoveTarget(db, replication, parkedBaseId);
    }
}

}
