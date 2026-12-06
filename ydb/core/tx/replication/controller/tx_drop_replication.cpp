#include "controller_impl.h"
#include "target_cdc.h"

#include <util/generic/hash_set.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxDropReplication: public TTxBase {
    TEvController::TEvDropReplication::TPtr PubEv;
    TEvPrivate::TEvDropReplication::TPtr PrivEv;
    THolder<IEventHandle> Result; // TEvController::TEvDropReplicationResult
    TReplication::TPtr Replication;
    TVector<std::pair<ui64, ui64>> AlterersToStop;

public:
    explicit TTxDropReplication(TController* self, TEvController::TEvDropReplication::TPtr& ev)
        : TTxBase("TxDropReplication", self)
        , PubEv(ev)
    {
    }

    explicit TTxDropReplication(TController* self, TEvPrivate::TEvDropReplication::TPtr& ev)
        : TTxBase("TxDropReplication", self)
        , PrivEv(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_DROP_REPLICATION;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        if (PubEv) {
            return ExecutePub(txc, ctx);
        } else if (PrivEv) {
            return ExecutePriv(txc, ctx);
        } else {
            Y_ABORT("unreachable");
        }
    }

    bool ExecutePub(TTransactionContext& txc, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", PubEv->Get()->ToString()});

        const auto& record = PubEv->Get()->Record;
        const auto pathId = TPathId::FromProto(record.GetPathId());
        const auto& opId = record.GetOperationId();
        Replication = Self->Find(pathId);

        if (!Replication) {
            YDB_LOG_WARN_CTX(ctx, "Cannot drop unknown replication",
                {"pathId", pathId});

            auto ev = MakeHolder<TEvController::TEvDropReplicationResult>();
            ev->Record.MutableOperationId()->CopyFrom(record.GetOperationId());
            ev->Record.SetOrigin(Self->TabletID());
            ev->Record.SetStatus(NKikimrReplication::TEvDropReplicationResult::NOT_FOUND);
            Result = MakeHolder<IEventHandle>(PubEv->Sender, ctx.SelfID, ev.Release());

            return true;
        }

        if (Replication->GetState() == TReplication::EState::Removing) {
            if (record.GetSourceCleanup() == NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON) {
                NIceDb::TNiceDb db(txc.DB);
                // An older controller may have admitted this FORCE as ordinary DROP.
                for (auto* target : Replication->GetTargets()) {
                    if (target->GetStreamState() != TReplication::EStreamState::Removed) {
                        target->SetStreamState(TReplication::EStreamState::Removed);
                        db.Table<Schema::SrcStreams>().Key(Replication->GetId(), target->GetId()).Update(
                            NIceDb::TUpdate<Schema::SrcStreams::State>(target->GetStreamState()));
                    }
                }
            }
            Replication->SetDropOp(PubEv->Sender, std::make_pair(opId.GetTxId(), opId.GetPartId()));
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);

        Self->DeferredAlters.erase(Replication->GetId());
        for (auto it = Self->SchemaBarriers.begin(); it != Self->SchemaBarriers.end();) {
            if (it->first.first != Replication->GetId()) {
                ++it;
                continue;
            }
            const auto key = it->first;
            for (const auto& workerId : it->second.ExpectedWorkers) {
                db.Table<Schema::SchemaBarrierWorkers>()
                    .Key(workerId.ReplicationId(), workerId.TargetId(), workerId.WorkerId()).Delete();
            }
            Self->StopSchemaChangeTargetFlush(key);
            if (Self->SchemaChangeDstAlterers.contains(key)) {
                AlterersToStop.push_back(key);
            }
            if (Replication->FindTarget(key.second)) {
                db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(0),
                    NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(TString()),
                    NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0),
                    NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(TString()));
            }
            it = Self->SchemaBarriers.erase(it);
        }

        Replication->SetState(TReplication::EState::Removing);
        db.Table<Schema::Replications>().Key(Replication->GetId()).Update(
            NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
            NIceDb::TUpdate<Schema::Replications::DeferredAlter>(false)
        );

        THashSet<ui64> cdcParents;
        if (!record.GetCascade()) {
            for (const auto* target : Replication->GetTargets()) {
                if (const auto* child = TTargetCdc::Cast(target)) {
                    cdcParents.insert(child->GetCdc().GetParentTargetId());
                }
            }
        }

        for (ui64 tid = 0; tid < Replication->GetNextTargetId(); ++tid) {
            auto* target = Replication->FindTarget(tid);
            if (!target) {
                continue;
            }

            Self->CompleteWorkerSets.erase({Replication->GetId(), tid});
            db.Table<Schema::Targets>().Key(Replication->GetId(), tid).Update(
                NIceDb::TUpdate<Schema::Targets::WorkerSetComplete>(false));

            auto* child = TTargetCdc::Cast(target);
            const bool initializingCdc = child && child->GetCdc().HasSourceStream() && !target->GetDstPathId();
            const bool admittedBirth = initializingCdc && child->GetCdc().HasInitialCreateTxId();
            const bool finishBirth = admittedBirth && !record.GetCascade();
            const bool abandonSource = record.GetSourceCleanup() == NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON;
            const bool finishSourceCreate = initializingCdc && !admittedBirth && !abandonSource
                && !target->GetStreamName().empty() && target->GetStreamState() == TReplication::EStreamState::Creating;
            if (!finishSourceCreate && !(finishBirth && target->GetDstState() == TReplication::EDstState::Creating)) {
                target->Shutdown(ctx);
            }

            if (abandonSource || (initializingCdc && target->GetStreamName().empty())) {
                target->SetStreamState(TReplication::EStreamState::Removed);
            } else if (!finishSourceCreate) {
                target->SetStreamState(TReplication::EStreamState::Removing);
            }
            db.Table<Schema::SrcStreams>().Key(Replication->GetId(), tid).Update(
                NIceDb::TUpdate<Schema::SrcStreams::State>(target->GetStreamState())
            );

            if (initializingCdc) {
                // Direct DROP reconciles any admitted CREATE before releasing the child.
                // CASCADE removes the owned table, which fences later child creation.
                target->SetDstState(finishBirth ? TReplication::EDstState::Creating : TReplication::EDstState::Done);
            } else if (!record.GetCascade() && child) {
                using TCdc = NKikimrReplicationController::TCdcTarget;
                auto& state = child->GetCdc();
                if (state.GetPhase() == TCdc::FINISHED) {
                    continue;
                }
                if (state.GetPhase() == TCdc::PREPARED) {
                    state.SetPhase(TCdc::FINISHED);
                    target->SetDstState(TReplication::EDstState::Done);
                } else {
                    state.SetPhase(TCdc::STOPPING);
                    target->SetDstState(TReplication::EDstState::Alter);
                }
                db.Table<Schema::Targets>().Key(Replication->GetId(), tid).Update(
                    NIceDb::TUpdate<Schema::Targets::Cdc>(state.SerializeAsString()));
            } else if (cdcParents.contains(tid) || (record.GetCascade() && child)) {
                // Direct DROP keeps the parent read-only. CASCADE drops its CDC children with the parent.
                target->SetDstState(TReplication::EDstState::Done);
            } else if (target->GetKind() == TReplication::ETargetKind::Topic
                    && (!record.GetCascade() || IsSwitchover(Replication->GetConfig()))) {
                target->SetDstState(TReplication::EDstState::Alter);
            } else if (record.GetCascade()) {
                target->SetDstState(TReplication::EDstState::Removing);
            } else {
                continue;
            }
            db.Table<Schema::Targets>().Key(Replication->GetId(), tid).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()));
        }

        YDB_LOG_NOTICE_CTX(ctx, "Drop replication",
            {"rid", Replication->GetId()},
            {"pathId", pathId});

        Replication->SetDropOp(PubEv->Sender, std::make_pair(opId.GetTxId(), opId.GetPartId()));
        return true;
    }

    bool ExecutePriv(TTransactionContext& txc, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", PrivEv->Get()->ToString()});

        const auto rid = PrivEv->Get()->ReplicationId;
        Replication = Self->Find(rid);

        if (!Replication) {
            YDB_LOG_WARN_CTX(ctx, "Cannot drop unknown replication",
                {"rid", rid});
            return true;
        }

        if (Replication->GetState() != TReplication::EState::Removing) {
            YDB_LOG_WARN_CTX(ctx, "Replication state mismatch",
                {"rid", rid},
                {"state", Replication->GetState()});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        db.Table<Schema::Replications>().Key(rid).Delete();

        if (const auto& op = Replication->GetDropOp()) {
            auto ev = MakeHolder<TEvController::TEvDropReplicationResult>();
            ev->Record.MutableOperationId()->SetTxId(op->OperationId.first);
            ev->Record.MutableOperationId()->SetPartId(op->OperationId.second);
            ev->Record.SetOrigin(Self->TabletID());
            ev->Record.SetStatus(NKikimrReplication::TEvDropReplicationResult::SUCCESS);
            Result = MakeHolder<IEventHandle>(op->Sender, ctx.SelfID, ev.Release());
        }

        Replication->Shutdown(ctx);
        Self->Remove(rid);
        Replication.Reset();

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        for (const auto& key : AlterersToStop) {
            Self->StopSchemaChangeDstAlter(key, ctx);
        }

        if (Result) {
            ctx.Send(Result.Release());
        }

        if (Replication) {
            Replication->Progress(ctx);
        }
    }

}; // TTxDropReplication

void TController::RunTxDropReplication(TEvController::TEvDropReplication::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDropReplication(this, ev), ctx);
}

void TController::RunTxDropReplication(TEvPrivate::TEvDropReplication::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDropReplication(this, ev), ctx);
}

}
