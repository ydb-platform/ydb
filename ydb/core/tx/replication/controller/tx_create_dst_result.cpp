#include "controller_impl.h"
#include "target_cdc.h"

#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>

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

        NIceDb::TNiceDb db(txc.DB);
        const auto streamState = target->GetStreamState();
        auto* cdc = TTargetCdcTopic::Cast(target);
        if (Ev->Get()->IsSuccess() && cdc) {
            if (dstState != TReplication::EDstState::Creating) {
                Replication.Reset();
                return true;
            }

            const auto& result = *Ev->Get();
            if (result.CdcPrepared) {
                cdc->SaveCreateIntent(*result.CdcPrepared);
            } else {
                Y_ABORT_UNLESS(result.DstPathId && result.CdcStreamPathId);
                cdc->CompleteCreate(result.DstPathId, result.CdcStreamPathId);
            }

            cdc->Shutdown(ctx);
            db.Table<Schema::Targets>().Key(rid, tid).Update(
                NIceDb::TUpdate<Schema::Targets::CdcState>(cdc->GetCdc().SerializeAsString()));
        } else if (Ev->Get()->IsSuccess()) {
            const bool wasAltering = dstState == TReplication::EDstState::Alter;
            target->SetDstPathId(Ev->Get()->DstPathId);
            if (target->GetKind() == TReplication::ETargetKind::Table) {
                if (auto* object = Self->FindSchemaObject(*Replication, *target);
                    object && SetNotReplicatedIndexes(*object, Ev->Get()->NotReplicatedIndexes))
                {
                    PersistSchemaObject(db, rid, *object);
                }
                Self->SaveNotReplicatedIndexes(db, rid, *target, SrcPaths(Ev->Get()->NotReplicatedIndexes), ctx);
            }
            if (Self->ShouldPauseTargetsUntilDone(*Replication)) {
                target->SetDstState(TReplication::EDstState::Paused);
            } else if (target->GetKind() == TReplication::ETargetKind::Topic) {
                // Topics always go through ALTER after creation.
                target->SetDstState(TReplication::EDstState::Alter);
            } else if (Replication->GetDesiredState() == TReplication::EState::Done) {
                target->SetDstState(TReplication::EDstState::Alter);
            } else if (Ev->Get()->PreparingCdc && Replication->GetDesiredState() != TReplication::EState::Paused) {
                target->SetDstState(TReplication::EDstState::PreparingCdc);
            } else if (Ev->Get()->WaitingImport) {
                if (Replication->GetDesiredState() == TReplication::EState::Paused) {
                    target->SetDstState(TReplication::EDstState::WaitingImport);
                } else {
                    // STANDBY may arrive before placeholder creation completes.
                    target->SetDstPathId({});
                    target->SetDstState(TReplication::EDstState::Alter);
                }
            } else if (wasAltering && Replication->GetDesiredState() == TReplication::EState::Ready
                && !Replication->GetCdcChildren(tid).empty())
            {
                // Keep STANDBY pending until the restored table's mirrors are attached.
                target->SetDstState(TReplication::EDstState::Alter);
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

            YDB_LOG_NOTICE_CTX(ctx, "Target dst created",
                {"rid", rid},
                {"tid", tid},
                {"pathId", Ev->Get()->DstPathId});
        } else if (cdc && cdc->HandleCreateFailure(Ev->Get()->CdcFailure, ctx)) {
            if (Ev->Get()->CdcFailure == ECdcCreateFailure::SourceRemoved) {
                // A new feed may already use the same path. Do not send DROP CONSUMER to it.
                Self->RemoveTarget(db, *Replication, tid);
                return true;
            }

            if (target->GetStreamState() != streamState) {
                db.Table<Schema::SrcStreams>().Key(rid, tid).Update<Schema::SrcStreams::State>(target->GetStreamState());
            }
            db.Table<Schema::Targets>().Key(rid, tid).Update(
                NIceDb::TUpdate<Schema::Targets::CdcState>(cdc->GetCdc().SerializeAsString()));
        } else {
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(TStringBuilder() << "Create dst error"
                << ": " << NKikimrScheme::EStatus_Name(Ev->Get()->Status)
                << ", " << Ev->Get()->Error);

            if (auto* object = Self->FindSchemaObject(*Replication, *target)) {
                // A failed join stays with its row; the next round tries again.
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

        // A reserved CDC CREATE is still pending. A source failure has its own live issue.
        if (target->GetDstState() != TReplication::EDstState::Creating
            && target->GetDstState() != TReplication::EDstState::Error
            && target->GetStreamState() != TReplication::EStreamState::Error)
        {
            target->SetIssue({});
        }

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
