#include "controller_impl.h"
#include "secret_resolver.h"

namespace NKikimr::NReplication::NController {

class TController::TTxRefreshCredentials: public TTxBase {
    TEvPrivate::TEvRefreshCredentials::TPtr Event;
    TReplication::TPtr Replication;

public:
    TTxRefreshCredentials(TController* self, TEvPrivate::TEvRefreshCredentials::TPtr& ev)
        : TTxBase("TxRefreshCredentials", self)
        , Event(ev)
    {}

    TTxType GetTxType() const override {
        return TXTYPE_REFRESH_CREDENTIALS;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        const auto& result = *Event->Get();
        auto replication = Self->Find(result.ReplicationId);
        if (!replication || !replication->IsExpectedSecretRefresh(Event->Sender)
            || !GetSecretRefreshDelay(replication->GetAuthenticationErrorRevision(), result.Revision)
            || Self->ReplicationsWithSourceOffsetMismatch.contains(result.ReplicationId))
        {
            return true;
        }

        // The probe verified the candidate on the source. Keep each unrelated target's own error.
        Replication = replication;
        Replication->ResetCredentials(ctx);
        Replication->UpdateSecret(result.Value, result.Revision, Self->AllocateCredentialInstanceId());

        NIceDb::TNiceDb db(txc.DB);
        for (auto* target : Replication->GetTargets()) {
            target->Shutdown(ctx);
            const auto tid = target->GetId();
            const bool failedTarget = tid == Replication->GetAuthenticationErrorTargetId();
            if ((!failedTarget && !result.MissingIndexStreams.contains(tid))
                || target->GetStreamState() != TReplication::EStreamState::Ready
                || Self->IsSchemaSyncRemoval(*Replication, *target))
            {
                continue;
            }

            // A schema-sync alter can leave its error on the object while other targets keep running.
            if (const auto* object = Self->FindSchemaObject(*Replication, *target);
                object && !object->Issue.empty() && object->Issue == target->GetIssue())
            {
                continue;
            }

            if (result.MissingIndexStreams.contains(tid)
                && (failedTarget || target->GetDstState() != TReplication::EDstState::Error))
            {
                Replication->MarkMissingIndexStream(tid);
                // Until DROP is proven the stream remains logically required by this ROW table.
                if (result.MissingIndexStreams.at(tid) == EIndexRecovery::AwaitCdc) {
                    target->SetStreamState(TReplication::EStreamState::Removed);
                }
                // Keep pending destination setup. SetDstState fences its eventual Ready transition.
                if (target->GetDstState() == TReplication::EDstState::Ready) {
                    target->SetDstState(TReplication::EDstState::Error);
                }
                target->SetIssue("Source index changefeed is missing");
                db.Table<Schema::SrcStreams>().Key(result.ReplicationId, tid).Update(
                    NIceDb::TUpdate<Schema::SrcStreams::State>(target->GetStreamState()),
                    NIceDb::TUpdate<Schema::SrcStreams::MissingIndexStream>(true));
            } else if (failedTarget && target->GetDstState() == TReplication::EDstState::Error) {
                target->SetDstState(TReplication::EDstState::Ready);
                target->SetIssue({});
            } else {
                continue;
            }

            db.Table<Schema::Targets>().Key(result.ReplicationId, tid).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
        }

        Self->ResetStoppedIndexedTables(Replication->GetId());
        Replication->SetState(TReplication::EState::Ready);
        PersistReplicationState(db, *Replication);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!Replication) {
            return;
        }

        // No checkpoint, schema barrier or GLOBAL commit state is reset. Stop
        // old credential incarnations before the usual boot queue replaces them.
        for (const auto& [id, worker] : Self->Workers) {
            if (id.ReplicationId() != Replication->GetId()) {
                continue;
            }

            if (worker.HasSession()) {
                Self->StopQueue.emplace(id, worker.GetSession());
            } else {
                Self->BootQueue.insert(id);
            }
        }

        Self->UpdateSchemaSyncCounters(Replication->GetId());
        Replication->Progress(ctx);
        Self->ScheduleProcessQueues();
    }
};

void TController::Handle(TEvPrivate::TEvRefreshCredentials::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxRefreshCredentials(this, ev), ctx);
}

}
