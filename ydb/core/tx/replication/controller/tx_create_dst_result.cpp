#include "controller_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxCreateDstResult: public TTxBase {
    TEvPrivate::TEvCreateDstResult::TPtr Ev;
    TReplication::TPtr Replication;

    void AddBootstrapIndexTargets(NIceDb::TNiceDb& db) {
        const auto& targets = Ev->Get()->BootstrapIndexTargets;
        if (targets.empty()) {
            return;
        }

        THashSet<TString> existingPaths;
        for (const auto* target : Replication->GetTargets()) {
            if (target->GetKind() == TReplication::ETargetKind::IndexTable) {
                existingPaths.insert(target->GetDstPath());
            }
        }

        const auto rid = Replication->GetId();
        for (const auto& config : targets) {
            if (!existingPaths.insert(config->GetDstPath()).second) {
                continue;
            }
            const auto tid = Replication->AddTarget(TReplication::ETargetKind::IndexTable, config);
            db.Table<Schema::Targets>().Key(rid, tid).Update(
                NIceDb::TUpdate<Schema::Targets::Kind>(TReplication::ETargetKind::IndexTable),
                NIceDb::TUpdate<Schema::Targets::SrcPath>(config->GetSrcPath()),
                NIceDb::TUpdate<Schema::Targets::SrcIsImpl>(config->GetSrcIsImpl()),
                NIceDb::TUpdate<Schema::Targets::DstPath>(config->GetDstPath()));
        }
        db.Table<Schema::Replications>().Key(rid).Update<Schema::Replications::NextTargetId>(Replication->GetNextTargetId());
    }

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
        if (Ev->Get()->IsSuccess()) {
            AddBootstrapIndexTargets(db);
            target->SetIssue({});
            const bool wasAltering = dstState == TReplication::EDstState::Alter;
            target->SetDstPathId(Ev->Get()->DstPathId);
            if (target->GetKind() == TReplication::ETargetKind::Topic) {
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
                if (wasAltering && Replication->CheckAlterDone()) {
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

            Self->SetReplicationError(*Replication, *target);

            YDB_LOG_ERROR_CTX(ctx, "Create dst error",
                {"rid", rid},
                {"tid", tid},
                {"status", NKikimrScheme::EStatus_Name(Ev->Get()->Status)},
                {"error", Ev->Get()->Error});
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

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Replication) {
            Replication->Progress(ctx);
            Self->RunTxIndexBuild(ctx);
        }
    }

}; // TTxCreateDstResult

void TController::RunTxCreateDstResult(TEvPrivate::TEvCreateDstResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxCreateDstResult(this, ev), ctx);
}

}
