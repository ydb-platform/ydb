#pragma once
#include "defs.h"
#include <ydb/core/tablet_flat/base/flat_row_eggs.h>
#include "flat_update_op.h"

#include <util/generic/ptr.h>

namespace NKikimr::NTable {

    class ITableObserver : public TThrRefBase {
    public:
        // Called once per point read (Select or SelectRowVersion), including misses.
        virtual void OnPointLookup() {}

        /**
         * Called when a new update is applied to the table
         */
        virtual void OnUpdate(
            ERowOp rop,
            TArrayRef<const TRawTypeValue> key,
            TArrayRef<const TUpdateOp> ops,
            TRowVersion rowVersion) = 0;

        /**
         * Called when an uncommitted update is applied to the table
         */
        virtual void OnUpdateTx(
            ERowOp rop,
            TArrayRef<const TRawTypeValue> key,
            TArrayRef<const TUpdateOp> ops,
            ui64 txId) = 0;

        /**
         * Called when a new lock is added to the table
         */
        virtual void OnLockRowTx(
            ELockMode mode,
            TArrayRef<const TRawTypeValue> key,
            ui64 txId) = 0;
    };

} // namespace NKikimr::NTable
