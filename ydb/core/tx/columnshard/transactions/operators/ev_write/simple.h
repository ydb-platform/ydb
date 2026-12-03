#pragma once

#include "abstract.h"

#include <ydb/core/tx/columnshard/columnshard_impl.h>

namespace NKikimr::NColumnShard {

class TEvWriteSimpleCommitTransactionOperator: public TBaseEvWriteTransactionOperator,
                                               public TMonitoringObjectsCounter<TEvWriteSimpleCommitTransactionOperator> {
private:
    using TBase = TBaseEvWriteTransactionOperator;
    bool TxBroken = false;

    virtual bool DoParseImpl(TColumnShard& /*owner*/, const NKikimrTxColumnShard::TCommitWriteTxBody& /*commitTxBody*/) override {
        return true;
    }

    static inline auto Registrator = TFactory::TRegistrator<TEvWriteSimpleCommitTransactionOperator>(NKikimrTxColumnShard::TX_KIND_COMMIT_WRITE);

public:
    using TBase::TBase;

    bool ProgressOnExecute(TColumnShard& owner, const NOlap::TSnapshot& version, NTabletFlatExecutor::TTransactionContext& txc) override {
        // Keep the decision stable between Execute and Complete even if the lock changes.
        TxBroken = owner.GetOperationsManager().GetLockVerified(GetLockId()).IsBroken();
        return TBase::ProgressOnExecute(owner, version, txc);
    }

    bool IsTxBroken() const override {
        return TxBroken;
    }

    virtual TString DoGetOpType() const override {
        return "EvWriteSimple";
    }

    virtual TString DoDebugString() const override {
        return "EV_WRITE_SIMPLE";
    }
};

}   // namespace NKikimr::NColumnShard
