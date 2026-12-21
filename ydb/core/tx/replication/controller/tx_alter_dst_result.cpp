#include "controller_impl.h"
#include "target_table.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxAlterDstResult: public TTxBase {
    TEvPrivate::TEvAlterDstResult::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxAlterDstResult(TController* self, TEvPrivate::TEvAlterDstResult::TPtr& ev)
        : TTxBase("TxAlterDstResult", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ALTER_DST_RESULT;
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

        // ALTER replaces the actor even when the destination remains in Alter.
        // Its predecessor's result describes the previous desired state.
        if (!target->IsExpectedDstAlterer(Ev->Sender)) {
            YDB_LOG_DEBUG_CTX(ctx, "Ignore obsolete destination alterer",
                {"rid", rid},
                {"tid", tid},
                {"sender", Ev->Sender});
            Replication.Reset();
            return true;
        }

        if (target->GetDstState() != TReplication::EDstState::Alter) {
            YDB_LOG_WARN_CTX(ctx, "Dst state mismatch",
                {"rid", rid},
                {"tid", tid},
                {"state", target->GetDstState()});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        if (Ev->Get()->IsSuccess()) {
            if (const auto indexType = Ev->Get()->IndexType; indexType && target->GetKind() == TReplication::ETargetKind::IndexTable) {
                static_cast<TTargetIndexTable*>(target)->SetIndexTableType(*indexType);
                db.Table<Schema::Targets>().Key(rid, tid).Update(
                    NIceDb::TUpdate<Schema::Targets::RowIdIndex>(target->GetConfig()->IsRowIdIndex()),
                    NIceDb::TUpdate<Schema::Targets::FulltextOrJsonIndex>(target->GetConfig()->IsFulltextOrJsonIndex())
                );
            }
            const bool removing = Replication->GetState() == TReplication::EState::Removing;
            if (removing) {
                target->SetDstState(TReplication::EDstState::Done);
            } else {
                target->SetDstState(NextState(Replication->GetDesiredState()));
            }
            target->UpdateConfig(Replication->GetConfig());

            // A destination success says nothing about the source: while the stream is failed,
            // its issue is still the live one and PAUSE never resets it.
            if (target->GetStreamState() != TReplication::EStreamState::Error) {
                target->SetIssue({});
            }

            YDB_LOG_NOTICE_CTX(ctx, "Target dst altered",
                {"rid", rid},
                {"tid", tid});

            // A deferred schema-sync alter completes only through TTxResumeDeferredAlter.
            const bool deferred = IsSchemaSync(Replication->GetConfig()) && Self->DeferredAlters.contains(rid);
            if (!removing && !deferred && Replication->CheckAlterDone()) {
                YDB_LOG_NOTICE_CTX(ctx, "Replication altered",
                    {"rid", rid},
                    {"state", Replication->GetDesiredState()});
                Replication->SetState(Replication->GetDesiredState());
            }
        } else {
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(TStringBuilder() << "Alter dst error"
                << ": " << NKikimrScheme::EStatus_Name(Ev->Get()->Status)
                << ", " << Ev->Get()->Error);

            const auto desired = Replication->GetDesiredState();
            // A failed PAUSE detach leaves the topic mirror running: the replication is not paused.
            const bool replicationEnding = desired == TReplication::EState::Done
                || desired == TReplication::EState::Paused
                || Replication->GetState() == TReplication::EState::Removing;
            TSchemaObject* object = nullptr;
            if (!replicationEnding && !FailsReplicationOnObjectError()) {
                object = Self->FindSchemaObject(*Replication, *target);
            }
            if (object) {
                // Only this object fails: schema-sync rounds go on.
                object->Issue = target->GetIssue();
                NIceDb::TNiceDb db(txc.DB);
                PersistSchemaObject(db, rid, *object);
                // This target may have been the last one a resume waited for.
                if (Replication->GetState() != desired && desired == TReplication::EState::Ready
                    && !Self->DeferredAlters.contains(rid) && Replication->CheckAlterDone())
                {
                    Replication->SetState(desired);
                }
            } else {
                Self->SetReplicationError(*Replication, *target);
            }

            YDB_LOG_ERROR_CTX(ctx, "Alter dst error",
                {"rid", rid},
                {"tid", tid},
                {"status", NKikimrScheme::EStatus_Name(Ev->Get()->Status)},
                {"error", Ev->Get()->Error});
        }

        Self->EraseSchemaSyncOnDone(db, *Replication);
        db.Table<Schema::Replications>().Key(rid).Update(
            NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
            NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue())
        );
        db.Table<Schema::Targets>().Key(rid, tid).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
            NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue())
        );

        // Completing a paused replication can leave its base target waiting
        // for index targets to detach. Resume it after each dependency finishes.
        if (Replication->GetState() != TReplication::EState::Ready
            && Replication->GetState() != TReplication::EState::Removing
            && !(Replication->GetState() == TReplication::EState::Paused
                && Replication->GetDesiredState() == TReplication::EState::Done))
        {
            Replication.Reset();
        }

        return true;
    }

    TReplication::EDstState NextState(TReplication::EState state) {
        switch (state) {
        case TReplication::EState::Done:
            return TReplication::EDstState::Done;
        case TReplication::EState::Ready:
            return TReplication::EDstState::Ready;
        case TReplication::EState::Error:
            return TReplication::EDstState::Error;
        case TReplication::EState::Removing:
            return TReplication::EDstState::Removing;
        case TReplication::EState::Paused:
            return TReplication::EDstState::Paused;
        }
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Replication) {
            Replication->Progress(ctx);
        } else {
            Self->UpdateSchemaSyncCounters(Ev->Get()->ReplicationId);
        }
    }

}; // TTxAlterDstResult

void TController::RunTxAlterDstResult(TEvPrivate::TEvAlterDstResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxAlterDstResult(this, ev), ctx);
}

}

