#include "controller_impl.h"

#include <ydb/core/base/appdata.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxCreateReplication: public TTxBase {
    TEvController::TEvCreateReplication::TPtr Ev;
    THolder<TEvController::TEvCreateReplicationResult> Result;
    TReplication::TPtr Replication;

public:
    explicit TTxCreateReplication(TController* self, TEvController::TEvCreateReplication::TPtr& ev)
        : TTxBase("TxCreateReplication", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_CREATE_REPLICATION;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", Ev->Get()->ToString()});

        auto& record = Ev->Get()->Record;
        Result = MakeHolder<TEvController::TEvCreateReplicationResult>();
        Result->Record.MutableOperationId()->CopyFrom(record.GetOperationId());
        Result->Record.SetOrigin(Self->TabletID());

        const auto pathId = TPathId::FromProto(record.GetPathId());
        if (Self->Find(pathId)) {
            YDB_LOG_WARN_CTX(ctx, "Replication already exists",
                {"pathId", pathId});

            Result->Record.SetStatus(NKikimrReplication::TEvCreateReplicationResult::ALREADY_EXISTS);
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);

        const auto rid = Self->SysParams.AllocateReplicationId(db);
        YDB_LOG_NOTICE_CTX(ctx, "Add replication",
            {"rid", rid},
            {"pathId", pathId});

        auto& config = *record.MutableConfig();
        const auto& flags = AppData(ctx)->FeatureFlags;
        const bool fixedTargets = config.HasSpecific() && !IsSchemaSync(config);
        const bool cdcEnabled = flags.GetEnableCdcReplication()
            && flags.GetEnableTopicReplication()
            && flags.GetEnableAsyncReplicationTableOwnership();

        const bool importCdc = config.GetBootstrap() == NKikimrReplication::TReplicationConfig::BOOTSTRAP_MODE_IMPORT
            && flags.GetEnableChangefeedsImport();

        const bool initialLoad = config.GetInitialScan() || importCdc;
        const auto& source = config.GetSrcConnectionParams();
        const bool supportsMirroring = !source.HasStaticCredentials()
            && !source.HasIamCredentials()
            && !source.HasCaCert();
        config.SetReplicateChangefeeds(fixedTargets
            && cdcEnabled
            && supportsMirroring
            && initialLoad);

        const auto initialState = InitialReplicationState(config);

        db.Table<Schema::Replications>().Key(rid).Update(
            NIceDb::TUpdate<Schema::Replications::PathOwnerId>(pathId.OwnerId),
            NIceDb::TUpdate<Schema::Replications::PathLocalId>(pathId.LocalPathId),
            NIceDb::TUpdate<Schema::Replications::Config>(config.SerializeAsString()),
            NIceDb::TUpdate<Schema::Replications::Database>(record.GetDatabase()),
            NIceDb::TUpdate<Schema::Replications::State>(initialState),
            NIceDb::TUpdate<Schema::Replications::DesiredState>(initialState),
            NIceDb::TUpdate<Schema::Replications::FirstCommitProposed>(false)
        );
        if (IsSchemaSync(record.GetConfig())) {
            PersistSchemaSyncState(db, rid, TSchemaSyncState());
        }
        if (record.HasLocation()) {
            config.MutableLocation()->CopyFrom(record.GetLocation());
        }
        Replication = Self->Add(rid, pathId, std::move(config), std::move(record.GetDatabase()));
        if (initialState == TReplication::EState::Paused) {
            Replication->SetState(initialState);
            Replication->SetDesiredState(initialState);
        }

        Result->Record.SetStatus(NKikimrReplication::TEvCreateReplicationResult::SUCCESS);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Result) {
            ctx.Send(Ev->Sender, Result.Release(), 0, Ev->Cookie);
        }

        if (Replication) {
            const auto& tenant = Replication->GetDatabase();
            Y_ABORT_UNLESS(tenant);
            if (!Self->NodesManager.HasTenant(tenant)) {
                YDB_LOG_INFO_CTX(ctx, "Discover tenant nodes",
                    {"tenant", tenant});
                Self->NodesManager.DiscoverNodes(tenant, Self->DiscoveryCache, ctx);
            }

            Replication->Progress(ctx);
        }
    }

}; // TTxCreateReplication

void TController::RunTxCreateReplication(TEvController::TEvCreateReplication::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxCreateReplication(this, ev), ctx);
}

}
