#include "console_tenants_manager.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_TENANTS

namespace NKikimr::NConsole {

using namespace NOperationId;

class TTenantsManager::TTxRemoveComputationalUnits : public TTransactionBase<TTenantsManager> {
public:
    TTxRemoveComputationalUnits(TTenant::TPtr tenant, TActorId worker, TTenantsManager *self)
        : TBase(self)
        , Tenant(tenant)
        , Worker(worker)
    {
    }

    bool Execute(TTransactionContext &txc, const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());

        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveComputationalUnits Execute",
            {"tenantPath", Tenant->Path});

        // Events can be duplicated while an earlier transaction is committing.
        if (Tenant != Self->GetTenant(Tenant->Path)
            || Tenant->State != TTenant::REMOVING_SUBDOMAIN
            || Tenant->Worker != Worker)
        {
            return true;
        }

        Self->DbUpdateTenantState(Tenant, TTenant::REMOVING_UNITS, txc, ctx);
        Self->DbRemoveComputationalUnits(Tenant, txc, ctx);
        Update = true;

        return true;
    }

    void Complete(const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveComputationalUnits Complete",
            {"tenantPath", Tenant->Path});

        if (!Update) {
            Self->TxProcessor->TxCompleted(this, ctx);
            return;
        }

        Self->SlotStats.DeallocateSlots(Tenant->Slots);
        Self->Counters.RemoveUnits(Tenant->ComputationalUnits);
        for (auto &pr : Tenant->RegisteredComputationalUnits)
            Self->Counters.Dec(pr.second.Kind, COUNTER_REGISTERED_UNITS);

        Tenant->State = TTenant::REMOVING_UNITS;
        Tenant->RemoveComputationalUnits();

        Self->ProcessTenantActions(Tenant, ctx);

        Self->TxProcessor->TxCompleted(this, ctx);
    }

private:
    TTenant::TPtr Tenant;
    TActorId Worker;
    bool Update = false;
};

ITransaction *TTenantsManager::CreateTxRemoveComputationalUnits(TTenant::TPtr tenant, TActorId worker)
{
    return new TTxRemoveComputationalUnits(tenant, worker, this);
}

} // namespace NKikimr::NConsole
