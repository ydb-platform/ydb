#include "controller_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

// The import replaced the placeholders; a drop or a retry must find what is there now.
void UpdateDestinations(TReplication& replication, const TVector<std::pair<ui64, TPathId>>& destinations,
        NIceDb::TNiceDb& db)
{
    for (const auto& [tid, pathId] : destinations) {
        auto* target = replication.FindTarget(tid);
        if (!target || target->GetDstPathId() == pathId) {
            continue;
        }
        if (!target->GetDstPathId() && replication.GetState() != TReplication::EState::Removing) {
            continue; // resolved by the destination creator on attachment
        }
        target->SetDstPathId(pathId);
        db.Table<TControllerSchema::Targets>().Key(replication.GetId(), tid).Update(
            NIceDb::TUpdate<TControllerSchema::Targets::DstPathOwnerId>(pathId.OwnerId),
            NIceDb::TUpdate<TControllerSchema::Targets::DstPathLocalId>(pathId.LocalPathId));
    }
}

} // anonymous namespace

// Persists what the current bootstrapper reports; the bootstrapper never writes the local database.
class TController::TTxBootstrapProgress: public TTxBase {
    TEvPrivate::TEvBootstrapProgress::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxBootstrapProgress(TController* self, TEvPrivate::TEvBootstrapProgress::TPtr& ev)
        : TTxBase("TxBootstrapProgress", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ALTER_REPLICATION;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", Ev->Get()->ToString()});

        const auto& msg = *Ev->Get();
        Replication = Self->Find(msg.ReplicationId);
        if (!Replication) {
            YDB_LOG_WARN_CTX(ctx, "Unknown replication",
                {"rid", msg.ReplicationId});
            return true;
        }

        if (!Replication->IsAutoImport() || Replication->GetBootstrapper() != Ev->Sender) {
            YDB_LOG_NOTICE_CTX(ctx, "Ignore a stale bootstrap event",
                {"rid", msg.ReplicationId},
                {"sender", Ev->Sender});
            Replication.Reset();
            return true;
        }

        Replication->ResetBootstrapper(ctx);
        NIceDb::TNiceDb db(txc.DB);
        auto& bootstrap = Replication->MutableBootstrap();

        if (msg.Error) {
            UpdateDestinations(*Replication, msg.Destinations, db);
            if (msg.Released && !bootstrap.Released) {
                bootstrap.Released = true;
                db.Table<Schema::Replications>().Key(Replication->GetId()).Update(
                    NIceDb::TUpdate<Schema::Replications::BootstrapReleased>(true));
            }
            if (Replication->GetState() != TReplication::EState::Paused
                || Replication->GetDesiredState() != TReplication::EState::Paused)
            {
                YDB_LOG_NOTICE_CTX(ctx, "Ignore a bootstrap failure outside the bootstrap",
                    {"rid", msg.ReplicationId},
                    {"error", msg.Error});
                return true;
            }

            // DesiredState stays Paused, so a config-only ALTER retries it.
            Replication->SetState(TReplication::EState::Error, msg.Error);
            db.Table<Schema::Replications>().Key(Replication->GetId()).Update(
                NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
                NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue())
            );
            return true;
        }

        if ((msg.ExportId && msg.ExportId != bootstrap.ExportId) || (msg.ImportId && msg.ImportId != bootstrap.ImportId)) {
            bootstrap.Released = false;
        }
        bootstrap.Phase = Max(bootstrap.Phase, msg.Phase);
        if (msg.Prefix) {
            bootstrap.Prefix = msg.Prefix;
        }
        if (msg.ExportId) {
            bootstrap.ExportId = msg.ExportId;
        }
        if (msg.ImportId) {
            bootstrap.ImportId = msg.ImportId;
        }
        if (msg.Released) {
            bootstrap.Released = true;
        }
        if (msg.ImportOwner) {
            bootstrap.ImportOwner = msg.ImportOwner;
            db.Table<Schema::Replications>().Key(Replication->GetId()).Update(
                NIceDb::TUpdate<Schema::Replications::BootstrapImportOwner>(*msg.ImportOwner));
        }

        db.Table<Schema::Replications>().Key(Replication->GetId()).Update(
            NIceDb::TUpdate<Schema::Replications::BootstrapPhase>(bootstrap.Phase),
            NIceDb::TUpdate<Schema::Replications::BootstrapPrefix>(bootstrap.Prefix),
            NIceDb::TUpdate<Schema::Replications::BootstrapExportId>(bootstrap.ExportId),
            NIceDb::TUpdate<Schema::Replications::BootstrapImportId>(bootstrap.ImportId),
            NIceDb::TUpdate<Schema::Replications::BootstrapReleased>(bootstrap.Released)
        );

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Replication) {
            Replication->Progress(ctx);
        }
    }

}; // TTxBootstrapProgress

void TController::RunTxBootstrapProgress(TEvPrivate::TEvBootstrapProgress::TPtr& ev,
        const TActorContext& ctx)
{
    Execute(new TTxBootstrapProgress(this, ev), ctx);
}

// Persists that the operations a release was started for are gone, so a restart does not owe them again.
class TController::TTxBootstrapReleased: public TTxBase {
    TEvPrivate::TEvBootstrapReleased::TPtr Ev;
    TReplication::TPtr Replication;

public:
    explicit TTxBootstrapReleased(TController* self, TEvPrivate::TEvBootstrapReleased::TPtr& ev)
        : TTxBase("TxBootstrapReleased", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ALTER_REPLICATION;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", Ev->Get()->ToString()});

        const auto& msg = *Ev->Get();
        Replication = Self->Find(msg.ReplicationId);
        if (!Replication || Replication->GetBootstrapReleaser() != Ev->Sender) {
            Replication.Reset();
            return true;
        }

        Replication->ResetBootstrapReleaser();
        NIceDb::TNiceDb db(txc.DB);
        UpdateDestinations(*Replication, msg.Destinations, db);
        if (msg.Error) {
            // An unresolved import may still write the destinations, so their removal waits for another release.
            YDB_LOG_WARN_CTX(ctx, "Bootstrap operations were not fully released",
                {"rid", msg.ReplicationId},
                {"error", msg.Error});
        }

        auto& bootstrap = Replication->MutableBootstrap();
        if (!bootstrap.ApplyRelease(msg.ExportId, msg.ImportId, bool(msg.Error))) {
            return true;
        }

        db.Table<Schema::Replications>().Key(Replication->GetId()).Update(
            NIceDb::TUpdate<Schema::Replications::BootstrapExportId>(bootstrap.ExportId),
            NIceDb::TUpdate<Schema::Replications::BootstrapImportId>(bootstrap.ImportId),
            NIceDb::TUpdate<Schema::Replications::BootstrapReleased>(bootstrap.Released)
        );
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Replication) {
            Replication->Progress(ctx);
        }
    }

}; // TTxBootstrapReleased

void TController::RunTxBootstrapReleased(TEvPrivate::TEvBootstrapReleased::TPtr& ev,
        const TActorContext& ctx)
{
    Execute(new TTxBootstrapReleased(this, ev), ctx);
}

}
