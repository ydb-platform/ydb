#include "console_tenants_manager.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_TENANTS

namespace NKikimr::NConsole {

class TTenantsManager::TTxUpdateTenantState : public TTransactionBase<TTenantsManager> {
public:
    TTxUpdateTenantState(TTenantsManager *self,
                         TTenant::TPtr tenant,
                         TTenant::EState state,
                         TActorId worker)
        : TBase(self)
        , Tenant(tenant)
        , State(state)
        , Worker(worker)
    {
    }

    bool Execute(TTransactionContext &txc, const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxUpdateTenantState execute",
            {"tenantPath", Tenant->Path},
            {"state", State});

        if (Tenant != Self->GetTenant(Tenant->Path)) {
            return true;
        }

        // Pool shrinking may finish after a queued removal has started.
        // Neither entering nor leaving REMOVING_GROUPS may revive the tenant.
        if (State == TTenant::REMOVING_GROUPS && !Tenant->IsConfiguring() && !Tenant->IsRunning()) {
            return true;
        }
        if (State == TTenant::RUNNING && Tenant->State != TTenant::REMOVING_GROUPS) {
            return true;
        }

        if (Tenant->State == State)
            return true;

        Self->DbUpdateTenantState(Tenant, State, txc, ctx);
        Update = true;

        return true;
    }

    void Complete(const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxUpdateTenantState complete",
            {"tenantPath", Tenant->Path});

        if (Update) {
            if (Tenant->Worker == Worker)
                Tenant->Worker = TActorId();
            Self->ChangeTenantState(Tenant, State, ctx);
            Self->ProcessTenantActions(Tenant, ctx);
        }

        Self->TxProcessor->TxCompleted(this, ctx);
    }

private:
    TTenant::TPtr Tenant;
    TTenant::EState State;
    TActorId Worker;
    bool Update = false;
};

ITransaction *TTenantsManager::CreateTxUpdateTenantState(TTenant::TPtr tenant,
                                                         TTenant::EState state,
                                                         TActorId worker)
{
    return new TTxUpdateTenantState(this, tenant, state, worker);
}

} // namespace NKikimr::NConsole
