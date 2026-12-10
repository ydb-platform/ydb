#include <ydb/core/protos/datashard_config.pb.h>

#include "datashard_active_transaction.h"
#include "datashard_direct_erase.h"
#include "datashard_distributed_erase.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"
#include "erase_rows_condition.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/io_formats/cell_maker/cell_maker.h>

#include <util/generic/bitmap.h>
#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

class TCheckDistributedEraseTxUnit : public TExecutionUnit {
public:
    TCheckDistributedEraseTxUnit(TDataShard& self, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::CheckDistributedEraseTx, false, self, pipeline)
    {
    }

    bool IsReadyToExecute(TOperation::TPtr) const override {
        return true;
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext&, const TActorContext& ctx) override {
        Y_ENSURE(op->IsDistributedEraseTx());
        Y_ENSURE(!op->IsAborted());

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        if (CheckRejectDataTx(op, ctx)) {
            op->Abort(EExecutionUnitKind::FinishPropose);
            return EExecutionStatus::Executed;
        }

        const auto& eraseTx = tx->GetDistributedEraseTx();

        auto buildUnsuccessfulResult = [&](
                const TString& reason,
                NKikimrTxDataShard::TEvProposeTransactionResult::EStatus status = NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST,
                NKikimrTxDataShard::TError::EKind kind = NKikimrTxDataShard::TError::BAD_ARGUMENT) {

            BuildResult(op, status)->AddError(kind, reason);
            op->Abort(EExecutionUnitKind::FinishPropose);
            return EExecutionStatus::Executed;
        };

        // Writes are only produced by the fulltext/JSON TTL feature.
        if (eraseTx->HasWrites() && !AppData(ctx)->FeatureFlags.GetEnableFulltextIndexTtl()) {
            return buildUnsuccessfulResult("Distributed writes are disabled by feature flag");
        }

        if (!eraseTx->HasEraseRequest()) {
            return buildUnsuccessfulResult("Distributed erase tx has no table request");
        }

        const auto& request = eraseTx->GetRequest();
        const ui64 tableId = request.GetTableId();

        // Validate the table and its schema even when there are no keys to erase:
        // rows to write belong to the same table and are serialized with its schema.
        NKikimrTxDataShard::TEvEraseRowsResponse::EStatus status;
        TString error;
        if (!TDirectTxErase::CheckRequest(&DataShard, request, status, error)) {
            return buildUnsuccessfulResult(error);
        }

        const TUserTable& tableInfo = *DataShard.GetUserTables().at(tableId);
        const bool hasErase = request.KeyColumnsSize() > 0;
        const auto& vectorPostingKeys = eraseTx->GetBody().GetVectorPostingKeys();

        const size_t count = (size_t)eraseTx->HasDependents() + (size_t)eraseTx->HasDependencies();
        if (count > 1) {
            return buildUnsuccessfulResult("Distributed erase tx can only have dependents or dependencies, not both");
        }

        if (request.HasVectorExpiration() && !eraseTx->HasDependencies() && !request.HasVectorScanBoundary()) {
            return buildUnsuccessfulResult("Vector erase requires a scan boundary");
        }

        if (!vectorPostingKeys.empty()) {
            if (hasErase || eraseTx->HasWrites() || eraseTx->GetDependencies().size() != 1
                || !request.HasVectorExpiration()
                || !eraseTx->GetDependencies().Get(0).GetPresentRows().empty()
                || eraseTx->GetDependencies().Get(0).MainRowIndexesSize())
            {
                return buildUnsuccessfulResult("Invalid vector posting erase");
            }
            if (request.KeyColumnIdsSize() != tableInfo.KeyColumnTypes.size()
                || tableInfo.KeyColumnTypes.empty()
                || tableInfo.KeyColumnTypes.front().GetTypeId() != NScheme::NTypeIds::Uint64)
            {
                return buildUnsuccessfulResult("Invalid vector posting key schema");
            }
            for (const auto& group : vectorPostingKeys) {
                TSerializedCellVec key;
                if (!group.HasMainRowIndex() || !group.ParentsSize()
                    || !TSerializedCellVec::TryParse(group.GetMainKey(), key)
                    || key.GetCells().size() + 1 != tableInfo.KeyColumnTypes.size())
                {
                    return buildUnsuccessfulResult("Invalid vector posting key group");
                }
            }
        }

        if (hasErase) {
            THolder<IEraseRowsCondition> condition(CreateEraseRowsCondition(request));
            if (!condition) {
                return buildUnsuccessfulResult("Unsupported condition");
            }

            for (const auto& dependency : eraseTx->GetDependencies()) {
                auto presentRows = DeserializeBitMap<TDynBitMap>(dependency.GetPresentRows());
                if (request.KeyColumnsSize() != presentRows.Count()) {
                    return buildUnsuccessfulResult(TStringBuilder() << "Present rows count mismatch"
                        << ": got " << presentRows.Count()
                        << ", expected " << request.KeyColumnsSize()
                    );
                }

                if (dependency.MainRowIndexesSize()
                    && dependency.MainRowIndexesSize() != request.KeyColumnsSize())
                {
                    return buildUnsuccessfulResult(TStringBuilder() << "Key row indexes count mismatch"
                        << ": got " << dependency.MainRowIndexesSize()
                        << ", expected " << request.KeyColumnsSize()
                    );
                }
            }

            for (const auto columnId : eraseTx->GetIndexColumnIds()) {
                if (tableInfo.Columns.contains(columnId)) {
                    continue;
                }

                return buildUnsuccessfulResult(TStringBuilder() << "Unknown index column id " << columnId);
            }

            for (const auto& serializedCells : eraseTx->GetIndexColumns()) {
                TSerializedCellVec indexCells;
                if (!TSerializedCellVec::TryParse(serializedCells, indexCells)) {
                    return buildUnsuccessfulResult("Cannot parse index column value");
                }

                if (indexCells.GetCells().size() != static_cast<ui32>(eraseTx->GetIndexColumnIds().size())) {
                    return buildUnsuccessfulResult(TStringBuilder() << "Cell count doesn't match row scheme"
                        << ": got " << indexCells.GetCells().size()
                        << ", expected " << eraseTx->GetIndexColumnIds().size());
                }
            }
        }

        if (!hasErase && !eraseTx->HasWrites() && vectorPostingKeys.empty()) {
            return buildUnsuccessfulResult("Distributed erase tx has neither rows to erase nor rows to write");
        }

        if (eraseTx->HasDependents() && !hasErase) {
            return buildUnsuccessfulResult("Distributed erase tx with dependents must erase the main table");
        }

        if (eraseTx->HasWrites() && !eraseTx->HasDependencies()) {
            // Only index table transactions may write rows: they are confirmed by
            // the main table transaction, which never writes rows itself.
            return buildUnsuccessfulResult("Distributed erase tx with writes must have dependencies");
        }

        for (const auto columnId : eraseTx->GetWriteColumnIds()) {
            if (!tableInfo.Columns.contains(columnId)) {
                return buildUnsuccessfulResult(TStringBuilder() << "Unknown value column id " << columnId
                    << ": tableId# " << tableId);
            }
        }

        bool hasIncrement = false;
        bool hasOtherOperations = false;

        for (const auto& row : eraseTx->GetWrites()) {
            if (row.GetOperation() == NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_INCREMENT) {
                hasIncrement = true;
            } else {
                hasOtherOperations = true;
            }

            TSerializedCellVec keyCells;
            if (!TSerializedCellVec::TryParse(row.GetKeyColumns(), keyCells)
                || keyCells.GetCells().size() != tableInfo.KeyColumnTypes.size())
            {
                return buildUnsuccessfulResult(TStringBuilder() << "Cannot parse write key"
                    << ": tableId# " << tableId);
            }

            TSerializedCellVec valueCells;
            if (!TSerializedCellVec::TryParse(row.GetValueColumns(), valueCells)
                || valueCells.GetCells().size() != static_cast<ui32>(eraseTx->GetWriteColumnIds().size()))
            {
                return buildUnsuccessfulResult(TStringBuilder() << "Cannot parse write value"
                    << ": tableId# " << tableId);
            }

            if (row.GetOperation() == NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_ERASE
                && valueCells.GetCells().size() != 0)
            {
                return buildUnsuccessfulResult(TStringBuilder() << "Distributed erase operation must not have values"
                    << ": tableId# " << tableId);
            }

            if (row.GetOperation() == NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_SEGMENT) {
                if (row.RowIndexesSize() == 0) {
                    return buildUnsuccessfulResult(TStringBuilder() << "Distributed write segment has no row indexes"
                        << ": tableId# " << tableId);
                }
            }

            if (row.GetOperation() == NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_INCREMENT) {
                const auto& writeColumnIds = eraseTx->GetWriteColumnIds();
                for (int vi = 0; vi < writeColumnIds.size(); ++vi) {
                    const ui32 columnId = writeColumnIds.Get(vi);
                    const auto* column = tableInfo.Columns.FindPtr(columnId);
                    Y_ENSURE(column);

                    if (!NFormats::CanAddCells(column->Type.GetTypeId())) {
                        return buildUnsuccessfulResult(TStringBuilder() << "Cannot increment column"
                            << ": tableId# " << tableId
                            << ", columnId# " << columnId);
                    }

                    if (valueCells.GetCells()[vi].IsNull()) {
                        return buildUnsuccessfulResult(TStringBuilder() << "Cannot increment by NULL"
                            << ": tableId# " << tableId
                            << ", columnId# " << columnId);
                    }
                }
            }
        }

        if (hasIncrement && hasOtherOperations) {
            return buildUnsuccessfulResult(TStringBuilder() << "Distributed erase tx must not mix increments with other operations"
                << ": tableId# " << tableId);
        }

        if (!Pipeline.AssignPlanInterval(op)) {
            const TString err = TStringBuilder() << "Can't propose"
                << " tx " << op->GetTxId()
                << " at blocked shard " << DataShard.TabletID();

            YDB_LOG_NOTICE_CTX(ctx, "TCheckDistributedEraseTxUnit::Execute: cannot propose tx at blocked shard",
                {"errorMessage", err});
            return buildUnsuccessfulResult(
                err,
                NKikimrTxDataShard::TEvProposeTransactionResult::ERROR,
                NKikimrTxDataShard::TError::SHARD_IS_BLOCKED
            );
        }

        BuildResult(op)->SetPrepared(op->GetMinStep(), op->GetMaxStep(), op->GetReceivedAt());

        YDB_LOG_DEBUG_CTX(ctx, "TCheckDistributedEraseTxUnit::Execute: prepared transaction",
            {"opKind", op->GetKind()},
            {"txId", op->GetTxId()},
            {"tabletId", DataShard.TabletID()});
        return EExecutionStatus::Executed;
    }

    void Complete(TOperation::TPtr, const TActorContext&) override {
    }
};

THolder<TExecutionUnit> CreateCheckDistributedEraseTxUnit(TDataShard& self, TPipeline& pipeline) {
    return THolder(new TCheckDistributedEraseTxUnit(self, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr
