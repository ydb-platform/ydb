#include "coordinator_impl.h"

namespace NKikimr {
namespace NFlatTxCoordinator {

struct TTxCoordinator::TTxSchema : public TTransactionBase<TTxCoordinator> {
    TTxSchema(TSelf *coordinator)
        : TBase(coordinator)
    {}

    TTxType GetTxType() const override { return TXTYPE_INIT; }

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        NIceDb::TNiceDb(txc.DB).Materialize<Schema>();

        // Batch concurrent commits, but flush by sending an event to ourselves
        // instead of waiting for a timer on the transaction planning path.
        const auto& executor = txc.DB.GetScheme().Executor;
        if (!executor.AllowLogBatching || executor.LogFlushPeriod != TDuration::Zero()) {
            txc.DB.Alter().SetExecutorAllowLogBatching(true)
                .SetExecutorLogFlushPeriod(TDuration::Zero());
        }
        return true;
    }

    void Complete(const TActorContext &ctx) override {
        Self->Execute(Self->CreateTxUpgrade(), ctx);
    }
};

ITransaction* TTxCoordinator::CreateTxSchema() {
    return new TTxSchema(this);
}

}
}
