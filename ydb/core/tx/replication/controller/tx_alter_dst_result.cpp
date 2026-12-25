#include "controller_impl.h"
#include "target_cdc.h"

#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>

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

        if (target->GetDstState() != TReplication::EDstState::Alter
            && target->GetDstState() != TReplication::EDstState::PreparingCdc)
        {
            YDB_LOG_WARN_CTX(ctx, "Dst state mismatch",
                {"rid", rid},
                {"tid", tid},
                {"state", target->GetDstState()});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        if (Ev->Get()->IsSuccess()) {
            const bool removing = Replication->GetState() == TReplication::EState::Removing;
            if (auto* cdc = TTargetCdcTopic::Cast(target); cdc
                && (removing || Replication->GetDesiredState() == TReplication::EState::Done))
            {
                if (!cdc->OnDstAltered(ctx)) {
                    Replication.Reset();
                    return true;
                }
                db.Table<Schema::Targets>().Key(rid, tid).Update(
                    NIceDb::TUpdate<Schema::Targets::CdcState>(cdc->GetCdc().SerializeAsString()));
            } else if (removing) {
                target->SetDstState(TReplication::EDstState::Done);
            } else if (target->GetDstState() == TReplication::EDstState::PreparingCdc
                && Replication->GetDesiredState() == TReplication::EState::Done)
            {
                // A deferred FORCE DONE can overlap setup. Detach still has to wait for the mirrors.
                target->Shutdown(ctx);
                target->SetDstState(TReplication::EDstState::Alter);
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

            if (target->GetDstState() == TReplication::EDstState::Done) {
                for (auto* child : Replication->GetCdcChildren(tid)) {
                    if (child->FinishPrepared()) {
                        db.Table<Schema::Targets>().Key(rid, child->GetId()).Update(
                            NIceDb::TUpdate<Schema::Targets::DstState>(child->GetDstState()),
                            NIceDb::TUpdate<Schema::Targets::CdcState>(child->GetCdc().SerializeAsString()));
                    }
                }
            }

            // A deferred schema-sync alter completes only through TTxResumeDeferredAlter.
            const bool deferred = (IsSchemaSync(Replication->GetConfig()) && Self->DeferredAlters.contains(rid))
                || Self->ShouldPauseTargetsUntilDone(*Replication);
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
                if (TTargetCdcTopic::Cast(target)) {
                    FailWaitingTable(db, object->TargetId, target->GetIssue());
                }

                // Only this object fails: schema-sync rounds go on.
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

        const auto desiredState = Replication->GetDesiredState();
        const bool progressCdcParent = TTargetCdcTopic::Cast(target) && Ev->Get()->IsSuccess()
            && (desiredState == TReplication::EState::Ready || desiredState == TReplication::EState::Done);
        if (!progressCdcParent && Replication->GetState() != TReplication::EState::Ready
            && Replication->GetState() != TReplication::EState::Removing)
        {
            Replication.Reset();
        }

        return true;
    }

    void FailWaitingTable(NIceDb::TNiceDb& db, ui64 tableId, const TString& issue) {
        auto* table = Replication->FindTarget(tableId);
        if (!table || table->GetDstState() != TReplication::EDstState::Alter) {
            return;
        }

        // Resume waits for all mirrors before starting the table workers.
        table->SetDstState(TReplication::EDstState::Error);
        table->SetIssue(issue);
        db.Table<Schema::Targets>().Key(Replication->GetId(), tableId).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(table->GetDstState()),
            NIceDb::TUpdate<Schema::Targets::Issue>(table->GetIssue()));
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

