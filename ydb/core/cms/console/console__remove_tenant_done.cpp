#include "console_tenants_manager.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_TENANTS

namespace NKikimr::NConsole {

using namespace NOperationId;

class TTenantsManager::TTxRemoveTenantDone : public TTransactionBase<TTenantsManager> {
public:
    TTxRemoveTenantDone(TTenant::TPtr tenant, TTenantsManager *self)
        : TBase(self)
        , Tenant(tenant)
    {
    }

    bool Execute(TTransactionContext &txc, const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        Y_ABORT_UNLESS(Tenant->State == TTenant::REMOVING_POOLS);

        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveTenantDone execute",
            {"tenantPath", Tenant->Path},
            {"txId", Tenant->TxId});

        Self->DbRemoveComputationalUnits(Tenant, txc, ctx);
        Self->DbRemoveTenantAndPools(Tenant, txc, ctx);
        Self->DbUpdateRemovedTenant(Tenant, Ydb::StatusIds::SUCCESS, txc, ctx);
        RemovedOperations = Self->DbPruneDatabaseReadOnlyOperations(Tenant->DomainId, 0, txc);

        return true;
    }

    void Complete(const TActorContext &executorCtx) override
    {
        auto ctx = executorCtx.MakeFor(Self->SelfId());
        YDB_LOG_DEBUG_CTX(ctx, "TTxRemoveTenantDone complete");

        Self->SendTenantNotifications(Tenant, TTenant::REMOVE, Ydb::StatusIds::SUCCESS, ctx);
        Self->Counters.Inc(Ydb::StatusIds::SUCCESS, COUNTER_REMOVE_RESPONSES);

        Self->RemoveTenant(Tenant);
        Self->RemoveDatabaseReadOnlyOperations(RemovedOperations);

        Self->TxProcessor->TxCompleted(this, ctx);
    }

private:
    TTenant::TPtr Tenant;
    TVector<ui64> RemovedOperations;
};

ITransaction *TTenantsManager::CreateTxRemoveTenantDone(TTenant::TPtr tenant)
{
    return new TTxRemoveTenantDone(tenant, this);
}

} // namespace NKikimr::NConsole
