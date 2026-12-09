#include "change_collector.h"
#include "datashard_active_transaction.h"
#include "datashard_distributed_erase.h"
#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "datashard_user_db.h"
#include "execution_unit_ctors.h"
#include "setup_sys_locks.h"
#include "datashard_locks_db.h"

#include <ydb/core/base/fulltext.h>
#include <ydb/core/io_formats/cell_maker/cell_maker.h>
#include <ydb/library/aclib/user_context.h>

#include <util/generic/bitmap.h>
#include <util/generic/xrange.h>

#include <iterator>

namespace NKikimr {
namespace NDataShard {

class TExecuteDistributedEraseTxUnit : public TExecutionUnit {
    using IChangeCollector = NMiniKQL::IChangeCollector;
    using TChanges = TVector<IDataShardChangeCollector::TChange>;
    using TVectorPostingKeys = google::protobuf::RepeatedPtrField<NKikimrTxDataShard::TDistributedEraseTransaction::TVectorPostingKeys>;

public:
    TExecuteDistributedEraseTxUnit(TDataShard& self, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::ExecuteDistributedEraseTx, true, self, pipeline)
    {
    }

    bool IsReadyToExecute(TOperation::TPtr op) const override {
        if (DataShard.IsStopping()) {
            // Avoid doing any new work when datashard is stopping
            return false;
        }

        return !op->HasRuntimeConflicts();
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        Y_ENSURE(op->IsDistributedEraseTx());

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        TDataShardLocksDb locksDb(DataShard, txc);
        TSetupSysLocks guardLocks(op, DataShard, &locksDb);

        const auto& eraseTx = tx->GetDistributedEraseTx();
        auto mvccVersion = DataShard.GetMvccVersion(op.Get());

        const auto& request = eraseTx->GetRequest();
        const auto& vectorPostingKeys = eraseTx->GetBody().GetVectorPostingKeys();

        // Both the main table and its synchronous index tables may have CDC streams.
        NMiniKQL::TEngineHostCounters engineHostCounters;
        TDataShardUserDb userDb(DataShard, txc.DB, op->GetGlobalTxId(), mvccVersion, engineHostCounters, TAppData::TimeProvider->Now());
        TDataShardChangeGroupProvider groupProvider(DataShard, txc.DB, /* distributed tx group */ 0);
        THolder<IDataShardChangeCollector> changeCollector{CreateChangeCollector(DataShard, userDb, groupProvider, txc.DB, request.GetTableId())};

        if (!eraseTx->HasDependencies()) {
            // Main table transaction. It may have no dependents at all when the
            // expired rows don't map to any index table keys (e.g. rows with
            // NULL vectors for a vector index), in which case it still erases
            // all confirmed rows. It never writes rows itself.
            TDynBitMap presentRows;
            presentRows.Set(0, request.KeyColumnsSize());

            if (!ExecuteErase(txc, request, presentRows, eraseTx->GetConfirmedRows(), nullptr, vectorPostingKeys,
                    mvccVersion, op->GetGlobalTxId(), &userDb, &groupProvider, changeCollector.Get()))
            {
                return EExecutionStatus::Restart;
            }
        } else {
            THashMap<ui64, TDynBitMap> presentRows;
            THashMap<ui64, TVector<ui32>> mainRowIndexes;
            for (const auto& dependency : eraseTx->GetDependencies()) {
                Y_ENSURE(!presentRows.contains(dependency.GetShardId()));
                presentRows.emplace(dependency.GetShardId(), DeserializeBitMap<TDynBitMap>(dependency.GetPresentRows()));

                if (dependency.MainRowIndexesSize()) {
                    const auto& indexes = dependency.GetMainRowIndexes();
                    mainRowIndexes.emplace(dependency.GetShardId(), TVector<ui32>(indexes.begin(), indexes.end()));
                }
            }

            for (const auto& [_, readSets] : op->InReadSets()) {
                for (const auto& rs : readSets) {
                    NKikimrTxDataShard::TDistributedEraseRS body;
                    Y_ENSURE(body.ParseFromArray(rs.Body.data(), rs.Body.size()));
                    Y_ENSURE(presentRows.contains(rs.Origin));

                    auto confirmedRows = DeserializeBitMap<TDynBitMap>(body.GetConfirmedRows());
                    const TVector<ui32>* rowIndexes = mainRowIndexes.FindPtr(rs.Origin);
                    if (!Execute(txc, request, eraseTx->GetWrites(), eraseTx->GetWriteColumnIds(),
                            presentRows.at(rs.Origin), confirmedRows, rowIndexes, vectorPostingKeys, mvccVersion,
                            op->GetGlobalTxId(), &userDb, &groupProvider, changeCollector.Get()))
                    {
                        return EExecutionStatus::Restart;
                    }
                }
            }
        }

        if (!userDb.GetVolatileReadDependencies().empty()) {
            for (ui64 txId : userDb.GetVolatileReadDependencies()) {
                op->AddVolatileDependency(txId);
                bool ok = DataShard.GetVolatileTxManager().AttachBlockedOperation(txId, op->GetTxId());
                Y_ENSURE(ok, "Unexpected failure to attach " << *op << " to volatile tx " << txId);
            }

            if (txc.DB.HasChanges()) {
                txc.DB.RollbackChanges();
            }
            return EExecutionStatus::Continue;
        }

        if (Pipeline.AddLockDependencies(op, guardLocks)) {
            if (txc.DB.HasChanges()) {
                txc.DB.RollbackChanges();
            }
            return EExecutionStatus::Continue;
        }

        if (changeCollector) {
            op->ChangeRecords() = std::move(changeCollector->GetCollected());
        }

        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        DataShard.SysLocksTable().ApplyLocks();
        DataShard.SubscribeNewLocks(ctx);
        Pipeline.AddCommittingOp(op);

        return EExecutionStatus::ExecutedNoMoreRestarts;
    }

    bool Execute(TTransactionContext& txc,
            const NKikimrTxDataShard::TEvEraseRowsRequest& request,
            const google::protobuf::RepeatedPtrField<NKikimrTxDataShard::TDistributedWriteRow>& writes,
            const google::protobuf::RepeatedField<ui32>& writeColumnIds,
            const TDynBitMap& presentRows, const TDynBitMap& confirmedRows,
            const TVector<ui32>* mainRowIndexes, const TVectorPostingKeys& vectorPostingKeys, const TRowVersion& mvccVersion,
            ui64 globalTxId,
            TDataShardUserDb* userDb,
            TDataShardChangeGroupProvider* groupProvider,
            IDataShardChangeCollector* changeCollector)
    {
        if ((request.KeyColumnsSize() || !vectorPostingKeys.empty()) &&
            !ExecuteErase(txc, request, presentRows, confirmedRows, mainRowIndexes, vectorPostingKeys, mvccVersion,
                globalTxId, userDb, groupProvider, changeCollector)) {
            return false;
        }

        if (!writes.empty()) {
            if (!ExecuteWrites(txc, request, writes, writeColumnIds, confirmedRows, mvccVersion, globalTxId,
                    userDb, groupProvider, changeCollector)) {
                return false;
            }
        }

        return true;
    }

    bool ExecuteErase(TTransactionContext& txc, const NKikimrTxDataShard::TEvEraseRowsRequest& request,
            const TDynBitMap& presentRows, const TDynBitMap& confirmedRows,
            const TVector<ui32>* mainRowIndexes, const TVectorPostingKeys& vectorPostingKeys, const TRowVersion& mvccVersion,
            ui64 globalTxId,
            TDataShardUserDb* userDb,
            TDataShardChangeGroupProvider* groupProvider,
            IDataShardChangeCollector* changeCollector)
    {
        const ui64 tableId = request.GetTableId();
        const TTableId fullTableId(DataShard.GetPathOwnerId(), tableId);

        Y_ENSURE(DataShard.GetUserTables().contains(tableId));
        const TUserTable& tableInfo = *DataShard.GetUserTables().at(tableId);

        const bool breakWriteConflicts = DataShard.SysLocksTable().HasWriteLocks(fullTableId);
        bool checkVolatileDependencies = bool(DataShard.GetVolatileTxManager().GetTxMap());

        absl::flat_hash_set<ui64> volatileDependencies;
        bool volatileOrdered = false;

        bool pageFault = false;
        bool commitAdded = false;
        auto eraseKey = [&](TConstArrayRef<TCell> keyCells) {
            Y_ENSURE(keyCells.size() == tableInfo.KeyColumnTypes.size());

            TVector<TRawTypeValue> key;
            for (size_t ki : xrange(tableInfo.KeyColumnTypes.size())) {
                const NScheme::TTypeId vtype = tableInfo.KeyColumnTypes[ki].GetTypeId();
                const TCell& cell = keyCells[ki];
                key.emplace_back(TRawTypeValue(cell.AsRef(), vtype));
            }

            TConstArrayRef<TCell> uniqueKey = GetUniqueIndexKey(keyCells, tableInfo.UniqueIndexKeySize);

            if (breakWriteConflicts || checkVolatileDependencies) {
                if (!DataShard.BreakWriteConflicts(txc.DB, fullTableId, uniqueKey, volatileDependencies)) {
                    if (breakWriteConflicts) {
                        pageFault = true;
                    } else if (checkVolatileDependencies) {
                        checkVolatileDependencies = false;
                        volatileDependencies.clear();
                        volatileOrdered = true;
                    }
                }
            }

            if (changeCollector) {
                auto userCtx = NACLib::TUserContextBuilder().WithUserSID(BUILTIN_ACL_CDC_TTL).Build();

                if (!volatileDependencies.empty() || volatileOrdered) {
                    if (!changeCollector->OnUpdateTx(fullTableId, tableInfo.LocalTid, NTable::ERowOp::Erase, key, {}, globalTxId, userCtx)) {
                        pageFault = true;
                    }
                } else {
                    if (!changeCollector->OnUpdate(fullTableId, tableInfo.LocalTid, NTable::ERowOp::Erase, key, {}, mvccVersion, userCtx)) {
                        pageFault = true;
                    }
                }
            }

            if (pageFault) {
                return;
            }

            DataShard.SysLocksTable().BreakLocks(fullTableId, uniqueKey);

            if (!volatileDependencies.empty() || volatileOrdered) {
                txc.DB.UpdateTx(tableInfo.LocalTid, NTable::ERowOp::Erase, key, {}, globalTxId);
                DataShard.GetConflictsCache().GetTableCache(tableInfo.LocalTid).AddUncommittedWrite(keyCells, globalTxId, txc.DB);
                if (!commitAdded && userDb) {
                    // Make sure we see our own changes on further iterations
                    userDb->AddCommitTxId(fullTableId, globalTxId);
                    commitAdded = true;
                }
            } else {
                txc.DB.Update(tableInfo.LocalTid, NTable::ERowOp::Erase, key, {}, mvccVersion);
                DataShard.GetConflictsCache().GetTableCache(tableInfo.LocalTid).RemoveUncommittedWrites(keyCells, txc.DB);
            }
        };

        size_t row = 0;
        Y_FOR_EACH_BIT(i, presentRows) {
            const ui32 mainRow = mainRowIndexes ? mainRowIndexes->at(row) : static_cast<ui32>(i);
            const auto& serializedKey = request.GetKeyColumns(row++);
            if (confirmedRows.Test(mainRow)) {
                TSerializedCellVec keyCells;
                Y_ENSURE(TSerializedCellVec::TryParse(serializedKey, keyCells));
                eraseKey(keyCells.GetCells());
            }
        }

        for (const auto& group : vectorPostingKeys) {
            if (!confirmedRows.Test(group.GetMainRowIndex())) {
                continue;
            }
            TSerializedCellVec mainKey;
            Y_ENSURE(TSerializedCellVec::TryParse(group.GetMainKey(), mainKey));
            TVector<TCell> keyCells(1);
            keyCells.insert(keyCells.end(), mainKey.GetCells().begin(), mainKey.GetCells().end());
            for (const ui64 parent : group.GetParents()) {
                keyCells[0] = TCell::Make(parent);
                eraseKey(keyCells);
            }
        }

        if (pageFault) {
            if (changeCollector) {
                changeCollector->OnRestart();
            }
            return false;
        }

        if (!volatileDependencies.empty() || volatileOrdered) {
            DataShard.GetVolatileTxManager().PersistAddVolatileTx(
                globalTxId,
                mvccVersion,
                /* commitTxIds */ { globalTxId },
                volatileDependencies,
                /* participants */ { },
                groupProvider ? groupProvider->GetCurrentChangeGroup() : std::nullopt,
                volatileOrdered,
                /* arbiter */ false,
                /* disable expectations */ false,
                txc);
            // Note: transaction is already committed, no additional waiting needed
        }

        return true;
    }

    bool ExecuteWrites(TTransactionContext& txc, const NKikimrTxDataShard::TEvEraseRowsRequest& request,
            const google::protobuf::RepeatedPtrField<NKikimrTxDataShard::TDistributedWriteRow>& writes,
            const google::protobuf::RepeatedField<ui32>& writeColumnIds,
            const TDynBitMap& confirmedRows, const TRowVersion& mvccVersion, ui64 globalTxId,
            TDataShardUserDb* userDb,
            TDataShardChangeGroupProvider* groupProvider,
            IDataShardChangeCollector* changeCollector)
    {
        if (writes.empty()) {
            return true;
        }

        const ui64 tableId = request.GetTableId();
        const TTableId fullTableId(DataShard.GetPathOwnerId(), tableId);

        Y_ENSURE(DataShard.GetUserTables().contains(tableId));
        const TUserTable& tableInfo = *DataShard.GetUserTables().at(tableId);

        const bool breakWriteConflicts = DataShard.SysLocksTable().HasWriteLocks(fullTableId);
        bool checkVolatileDependencies = bool(DataShard.GetVolatileTxManager().GetTxMap());

        absl::flat_hash_set<ui64> volatileDependencies;
        bool volatileOrdered = false;
        bool pageFault = false;
        bool commitAdded = false;

        TVector<NTable::TTag> valueTags(Reserve(writeColumnIds.size()));
        TVector<NScheme::TTypeInfo> valueTypes(Reserve(writeColumnIds.size()));
        for (const auto columnId : writeColumnIds) {
            const auto* column = tableInfo.Columns.FindPtr(columnId);
            Y_ENSURE(column, "Unknown value column id " << columnId);
            valueTags.push_back(columnId);
            valueTypes.push_back(column->Type);
        }

        const auto userCtx = NACLib::TUserContextBuilder().WithUserSID(BUILTIN_ACL_CDC_TTL).Build();

        // Increments are read-modify-write operations, so several confirmed rows
        // may target the same key (e.g. stats rows of many expired documents).
        // Aggregate them first and do a single read-modify-write per key.
        const bool incrementBatch = !writes.empty()
            && writes.Get(0).GetOperation() == NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_INCREMENT;

        TVector<NKikimrTxDataShard::TDistributedWriteRow> aggregated;
        if (incrementBatch) {
            THashMap<TString, size_t> keyToIndex;

            for (const auto& row : writes) {
                if (!confirmedRows.Test(row.GetRowIndex())) {
                    continue;
                }

                TSerializedCellVec valueCells;
                Y_ENSURE(TSerializedCellVec::TryParse(row.GetValueColumns(), valueCells));
                Y_ENSURE(valueCells.GetCells().size() == valueTags.size());

                auto [it, inserted] = keyToIndex.emplace(row.GetKeyColumns(), aggregated.size());
                if (inserted) {
                    auto& agg = aggregated.emplace_back();
                    agg.SetRowIndex(row.GetRowIndex());
                    agg.SetOperation(NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_INCREMENT);
                    agg.SetKeyColumns(row.GetKeyColumns());
                    agg.SetValueColumns(row.GetValueColumns());
                    continue;
                }

                auto& agg = aggregated[it->second];
                TSerializedCellVec aggregatedCells;
                Y_ENSURE(TSerializedCellVec::TryParse(agg.GetValueColumns(), aggregatedCells));
                Y_ENSURE(aggregatedCells.GetCells().size() == valueTags.size());

                TVector<TCell> merged(Reserve(aggregatedCells.GetCells().size()));
                for (size_t vi = 0; vi < aggregatedCells.GetCells().size(); ++vi) {
                    TCell sum;
                    NFormats::AddTwoCells(sum, aggregatedCells.GetCells()[vi],
                        valueCells.GetCells()[vi], valueTypes[vi].GetTypeId());
                    merged.push_back(sum);
                }
                agg.SetValueColumns(TSerializedCellVec::Serialize(merged));
            }
        }

        auto getRow = [&](int index) -> const NKikimrTxDataShard::TDistributedWriteRow& {
            return incrementBatch ? aggregated.at(index) : writes.Get(index);
        };
        const int rowCount = incrementBatch ? static_cast<int>(aggregated.size()) : writes.size();

        for (int rowIdx = 0; rowIdx < rowCount; ++rowIdx) {
            const auto& row = getRow(rowIdx);
            const bool segment = row.GetOperation() == NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_SEGMENT;
            if (!segment && !confirmedRows.Test(row.GetRowIndex())) {
                continue;
            }

            TSerializedCellVec keyCells;
            Y_ENSURE(TSerializedCellVec::TryParse(row.GetKeyColumns(), keyCells));
            Y_ENSURE(keyCells.GetCells().size() == tableInfo.KeyColumnTypes.size());

            TVector<TRawTypeValue> key(Reserve(keyCells.GetCells().size()));
            for (size_t ki : xrange(tableInfo.KeyColumnTypes.size())) {
                const NScheme::TTypeId vtype = tableInfo.KeyColumnTypes[ki].GetTypeId();
                key.emplace_back(TRawTypeValue(keyCells.GetCells()[ki].AsRef(), vtype));
            }

            NTable::ERowOp rowOp = NTable::ERowOp::Upsert;
            TVector<NTable::TUpdateOp> ops;
            // Update ops reference cell data, so both the parsed values and the
            // computed increments must stay alive until the database update below.
            TSerializedCellVec valueCells;
            TVector<TCell> incrementCells;

            if (row.GetOperation() == NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_ERASE) {
                rowOp = NTable::ERowOp::Erase;
            } else {
                Y_ENSURE(TSerializedCellVec::TryParse(row.GetValueColumns(), valueCells));
                Y_ENSURE(valueCells.GetCells().size() == valueTags.size());

                if (segment) {
                    const bool withFreq = tableInfo.SpecialTableType
                        == NKikimrSchemeOp::ESpecialTableType::ESpecialTableTypeFulltextCompactRelevance;
                    const bool sign = IsSignedDocIdType(tableInfo.KeyColumnTypes.back().GetTypeId());
                    if (!FilterCompactSegment(row, confirmedRows, withFreq, sign, valueCells)) {
                        continue;
                    }
                }

                const bool increment = (row.GetOperation() == NKikimrTxDataShard::TDistributedWriteRow::ROW_OP_UPSERT_INCREMENT);

                NTable::TRowState rowState;
                bool haveCurrentRow = false;
                if (increment) {
                    incrementCells.resize(valueTags.size());
                    rowState.Init(valueTags.size());
                    switch (userDb->SelectRow(fullTableId, key, valueTags, rowState)) {
                        case NTable::EReady::Page:
                            pageFault = true;
                            continue;
                        case NTable::EReady::Gone:
                            break;
                        case NTable::EReady::Data:
                            haveCurrentRow = true;
                            break;
                    }
                }

                ops.reserve(valueTags.size());
                for (size_t vi : xrange(valueTags.size())) {
                    const TCell* cell = &valueCells.GetCells()[vi];
                    if (increment && haveCurrentRow) {
                        const TCell& current = rowState.Get(vi);
                        if (!current.IsNull()) {
                            NFormats::AddTwoCells(incrementCells[vi], current, *cell, valueTypes[vi].GetTypeId());
                            cell = &incrementCells[vi];
                        }
                    }

                    ops.emplace_back(NTable::TUpdateOp(valueTags[vi], NTable::ECellOp::Set,
                        TRawTypeValue(cell->AsRef(), valueTypes[vi].GetTypeId())));
                }
            }

            TConstArrayRef<TCell> uniqueKey = GetUniqueIndexKey(keyCells.GetCells(), tableInfo.UniqueIndexKeySize);

            if (breakWriteConflicts || checkVolatileDependencies) {
                if (!DataShard.BreakWriteConflicts(txc.DB, fullTableId, uniqueKey, volatileDependencies)) {
                    if (breakWriteConflicts) {
                        pageFault = true;
                    } else if (checkVolatileDependencies) {
                        checkVolatileDependencies = false;
                        volatileDependencies.clear();
                        volatileOrdered = true;
                    }
                }
            }

            if (changeCollector) {
                if (!volatileDependencies.empty() || volatileOrdered) {
                    if (!changeCollector->OnUpdateTx(fullTableId, tableInfo.LocalTid, rowOp, key, ops, globalTxId, userCtx)) {
                        pageFault = true;
                    }
                } else {
                    if (!changeCollector->OnUpdate(fullTableId, tableInfo.LocalTid, rowOp, key, ops, mvccVersion, userCtx)) {
                        pageFault = true;
                    }
                }
            }

            if (pageFault) {
                continue;
            }

            DataShard.SysLocksTable().BreakLocks(fullTableId, uniqueKey);

            if (!volatileDependencies.empty() || volatileOrdered) {
                txc.DB.UpdateTx(tableInfo.LocalTid, rowOp, key, ops, globalTxId);
                DataShard.GetConflictsCache().GetTableCache(tableInfo.LocalTid).AddUncommittedWrite(keyCells.GetCells(), globalTxId, txc.DB);
                if (!commitAdded) {
                    // Make sure we see our own changes on further iterations
                    userDb->AddCommitTxId(fullTableId, globalTxId);
                    commitAdded = true;
                }
            } else {
                txc.DB.Update(tableInfo.LocalTid, rowOp, key, ops, mvccVersion);
                DataShard.GetConflictsCache().GetTableCache(tableInfo.LocalTid).RemoveUncommittedWrites(keyCells.GetCells(), txc.DB);
            }
        }

        if (pageFault) {
            if (changeCollector) {
                changeCollector->OnRestart();
            }
            return false;
        }

        if (!volatileDependencies.empty() || volatileOrdered) {
            DataShard.GetVolatileTxManager().PersistAddVolatileTx(
                globalTxId,
                mvccVersion,
                /* commitTxIds */ { globalTxId },
                volatileDependencies,
                /* participants */ { },
                groupProvider->GetCurrentChangeGroup(),
                volatileOrdered,
                /* arbiter */ false,
                /* disable expectations */ false,
                txc);
            // Note: transaction is already committed, no additional waiting needed
        }

        DataShard.GetUserTables().at(tableId)->Stats.UpdateTime = TAppData::TimeProvider->Now();
        return true;
    }

    void Complete(TOperation::TPtr, const TActorContext&) override {
    }
};

THolder<TExecutionUnit> CreateExecuteDistributedEraseTxUnit(TDataShard& self, TPipeline& pipeline) {
    return THolder(new TExecuteDistributedEraseTxUnit(self, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr
