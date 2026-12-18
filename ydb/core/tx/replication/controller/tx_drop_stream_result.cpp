#include "controller_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxDropStreamResult: public TTxBase {
    TEvPrivate::TEvDropStreamResult::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxDropStreamResult(TController* self, TEvPrivate::TEvDropStreamResult::TPtr& ev)
        : TTxBase("TxDropStreamResult", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_DROP_STREAM_RESULT;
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

        if (target->GetStreamState() != TReplication::EStreamState::Removing
            && !(target->GetStreamState() == TReplication::EStreamState::Removed
                && Replication->GetState() == TReplication::EState::Removing))
        {
            YDB_LOG_WARN_CTX(ctx, "Stream state mismatch",
                {"rid", rid},
                {"tid", tid},
                {"state", target->GetStreamState()});
            return true;
        }

        if (Ev->Get()->IsSuccess()) {
            YDB_LOG_NOTICE_CTX(ctx, "Stream dropped",
                {"rid", rid},
                {"tid", tid});
        } else {
            const auto& status = Ev->Get()->Status;
            YDB_LOG_ERROR_CTX(ctx, "Drop stream error",
                {"rid", rid},
                {"tid", tid},
                {"srcPath", target->GetSrcPath()},
                {"stream", target->GetStreamName()},
                {"status", status.GetStatus()},
                {"issue", status.GetIssues().ToOneLineString()});
        }

        if (!Ev->Get()->IsSuccess() && Replication->GetState() == TReplication::EState::Removing) {
            // Ordinary DROP must keep the target until source cleanup is confirmed.
            // FORCE already marks source cleanup as abandoned.
            target->Shutdown(ctx);
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        // A catalog-driven removal may join the same source table again: keep a stream that failed to drop
        // for a later round, unless DONE without a source connection gives up on the source.
        const bool abandoned = Replication->GetDesiredState() == TReplication::EState::Done
            && Ev->Get()->Status.GetStatus() == NYdb::EStatus::CLIENT_CANCELLED;
        auto* object = Self->FindSchemaObject(*Replication, *target);
        if (!Ev->Get()->IsSuccess() && !abandoned && object) {
            if (object->State != ESchemaObjectState::Active) {
                DelaySchemaObjectRemoval(*object, ctx.Now());
                PersistSchemaObject(db, rid, *object);
            }
            target->SetStreamState(TReplication::EStreamState::Error);
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(TStringBuilder() << "Drop stream error: " << Ev->Get()->Status.GetStatus()
                << ", " << Ev->Get()->Status.GetIssues().ToOneLineString());
            db.Table<Schema::SrcStreams>().Key(rid, tid).Update<Schema::SrcStreams::State>(target->GetStreamState());
            db.Table<Schema::Targets>().Key(rid, tid).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
            if (Replication->GetDesiredState() == TReplication::EState::Done) {
                // No round runs under DONE: fail it rather than finish with the stream left; a DONE retry retries.
                Self->SetReplicationError(*Replication, *target);
                db.Table<Schema::Replications>().Key(rid).Update(
                    NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
                    NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue()));
            }
            return true;
        }

        // A failed drop of our destination keeps the target for a retry; only the stream is done.
        const bool keepForDstRetry = target->GetDstState() == TReplication::EDstState::Error && target->GetDstPathId()
            && Replication->GetState() != TReplication::EState::Removing && object;
        if (target->GetDstState() == TReplication::EDstState::Removing || keepForDstRetry) {
            Self->DeleteProcessedSourceOffsets(rid, tid, db);
            target->SetStreamState(TReplication::EStreamState::Removed);
            db.Table<Schema::SrcStreams>().Key(rid, tid).Update<Schema::SrcStreams::State>(target->GetStreamState());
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
        Self->MaybeResumeDeferredAlter(Ev->Get()->ReplicationId, ctx);
    }

}; // TTxDropStreamResult

void TController::RunTxDropStreamResult(TEvPrivate::TEvDropStreamResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDropStreamResult(this, ev), ctx);
}

}
