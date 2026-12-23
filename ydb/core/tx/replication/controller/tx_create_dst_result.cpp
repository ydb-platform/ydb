#include "controller_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxCreateDstResult: public TTxBase {
    TEvPrivate::TEvCreateDstResult::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxCreateDstResult(TController* self, TEvPrivate::TEvCreateDstResult::TPtr& ev)
        : TTxBase("TxCreateDstResult", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_CREATE_DST_RESULT;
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

        // Ignore results from a creator replaced by ALTER/DONE/DROP.
        if (!target->IsExpectedDstCreator(Ev->Sender)) {
            YDB_LOG_DEBUG_CTX(ctx, "Ignore obsolete destination creator",
                {"rid", rid},
                {"tid", tid},
                {"sender", Ev->Sender});
            Replication.Reset();
            return true;
        }

        const auto dstState = target->GetDstState();
        const bool expectsResult = dstState == TReplication::EDstState::Creating
            || dstState == TReplication::EDstState::Alter;
        if (!expectsResult) {
            YDB_LOG_WARN_CTX(ctx, "Dst state mismatch",
                {"rid", rid},
                {"tid", tid},
                {"state", dstState});
            return true;
        }

        if (Ev->Get()->IsSuccess()) {
            const bool wasAltering = dstState == TReplication::EDstState::Alter;
            target->SetDstPathId(Ev->Get()->DstPathId);
<<<<<<< HEAD
<<<<<<< HEAD
            if (target->GetKind() == TReplication::ETargetKind::Table) {
                NIceDb::TNiceDb db(txc.DB);
                Self->SaveNotReplicatedIndexes(db, rid, *target, Ev->Get()->NotReplicatedIndexes, ctx);
            }
            if (Self->ShouldPauseTargetsUntilDone(*Replication)) {
                target->SetDstState(TReplication::EDstState::Paused);
            } else if (target->GetKind() == TReplication::ETargetKind::Topic) {
=======
            if (auto* object = target->GetKind() == TReplication::ETargetKind::Table ? Self->FindSchemaObject(*Replication, *target) : nullptr;
                object && SetNotReplicatedIndexes(*object, Ev->Get()->NotReplicatedIndexes))
            {
=======
            if (target->GetKind() == TReplication::ETargetKind::Table) {
>>>>>>> 0b89e5f954d (fix replication : warn about source indexes the destination does not replicate (#63001))
                NIceDb::TNiceDb db(txc.DB);
                if (auto* object = Self->FindSchemaObject(*Replication, *target);
                    object && SetNotReplicatedIndexes(*object, Ev->Get()->NotReplicatedIndexes))
                {
                    PersistSchemaObject(db, rid, *object);
                }
                Self->SaveNotReplicatedIndexes(db, rid, *target, SrcPaths(Ev->Get()->NotReplicatedIndexes), ctx);
            }
<<<<<<< HEAD
            if (target->GetKind() == TReplication::ETargetKind::Topic) {
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
=======
            if (Self->ShouldPauseTargetsUntilDone(*Replication)) {
                target->SetDstState(TReplication::EDstState::Paused);
            } else if (target->GetKind() == TReplication::ETargetKind::Topic) {
>>>>>>> e288c947a85 (fix datashard : defer async index changes until GLOBAL replication commit (3/3: stop replication) (#63931))
                // Topics always go through ALTER after creation.
                target->SetDstState(TReplication::EDstState::Alter);
            } else if (Replication->GetDesiredState() == TReplication::EState::Done) {
                target->SetDstState(TReplication::EDstState::Alter);
            } else if (Ev->Get()->WaitingImport) {
                if (Replication->GetDesiredState() == TReplication::EState::Paused) {
                    target->SetDstState(TReplication::EDstState::WaitingImport);
                } else {
                    // STANDBY may arrive before placeholder creation completes.
                    target->SetDstPathId({});
                    target->SetDstState(TReplication::EDstState::Alter);
                }
            } else {
                // Other attachments can keep the replication Ready while PAUSE
                // is pending. Do not let this newly attached target start workers.
                target->SetDstState(Replication->GetDesiredState() == TReplication::EState::Paused
                    ? TReplication::EDstState::Paused
                    : TReplication::EDstState::Ready);
                const bool deferred = IsSchemaSync(Replication->GetConfig()) && Self->DeferredAlters.contains(rid);
                if (wasAltering && !deferred && Replication->CheckAlterDone()) {
                    Replication->SetState(Replication->GetDesiredState());
                }
            }

            // A destination success says nothing about the source: while the stream is failed,
            // its issue is still the live one and PAUSE never resets it.
            if (target->GetStreamState() != TReplication::EStreamState::Error) {
                target->SetIssue({});
            }

            YDB_LOG_NOTICE_CTX(ctx, "Target dst created",
                {"rid", rid},
                {"tid", tid},
                {"pathId", Ev->Get()->DstPathId});
        } else {
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(TStringBuilder() << "Create dst error"
                << ": " << NKikimrScheme::EStatus_Name(Ev->Get()->Status)
                << ", " << Ev->Get()->Error);

            if (auto* object = Self->FindSchemaObject(*Replication, *target)) {
                // A failed join stays with its row; the next round tries again.
                NIceDb::TNiceDb db(txc.DB);
                if (const auto& own = Ev->Get()->DstPathId; own && !target->GetDstPathId()) {
                    // Ours by its mark (a create committed before a restart): dropped with the target, never left behind.
                    target->SetDstPathId(own);
                    db.Table<Schema::Targets>().Key(rid, tid).Update(
                        NIceDb::TUpdate<Schema::Targets::DstPathOwnerId>(own.OwnerId),
                        NIceDb::TUpdate<Schema::Targets::DstPathLocalId>(own.LocalPathId));
                }
                db.Table<Schema::Targets>().Key(rid, tid).Update(
                    NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                    NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
                Self->BlockSchemaObject(db, *Replication, object->Id, target->GetIssue(), ctx.Now());
                YDB_LOG_ERROR_CTX(ctx, "Create dst error, schema object blocked",
                    {"rid", rid}, {"tid", tid}, {"srcPath", object->SrcPath}, {"error", Ev->Get()->Error});
                // This target may have been the last one a PAUSE or resume waited for.
                const auto desired = Replication->GetDesiredState();
                if (dstState == TReplication::EDstState::Alter && Replication->GetState() != desired
                    && (desired == TReplication::EState::Ready || desired == TReplication::EState::Paused)
                    && !Self->DeferredAlters.contains(rid) && Replication->CheckAlterDone())
                {
                    Replication->SetState(desired);
                    db.Table<Schema::Replications>().Key(rid).Update(
                        NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()));
                }
                return true;
            }

            Self->SetReplicationError(*Replication, *target);

            YDB_LOG_ERROR_CTX(ctx, "Create dst error",
                {"rid", rid},
                {"tid", tid},
                {"status", NKikimrScheme::EStatus_Name(Ev->Get()->Status)},
                {"error", Ev->Get()->Error});
        }

        NIceDb::TNiceDb db(txc.DB);
        db.Table<Schema::Replications>().Key(rid).Update(
            NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
            NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue())
        );
        db.Table<Schema::Targets>().Key(rid, tid).Update(
            NIceDb::TUpdate<Schema::Targets::DstPathOwnerId>(target->GetDstPathId().OwnerId),
            NIceDb::TUpdate<Schema::Targets::DstPathLocalId>(target->GetDstPathId().LocalPathId),
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
            NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue())
        );
        Self->ResumeSchemaObjectRemoval(db, *Replication, *target, ctx.Now());

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Replication) {
            Replication->Progress(ctx);
        }
    }

}; // TTxCreateDstResult

void TController::RunTxCreateDstResult(TEvPrivate::TEvCreateDstResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxCreateDstResult(this, ev), ctx);
}

}
