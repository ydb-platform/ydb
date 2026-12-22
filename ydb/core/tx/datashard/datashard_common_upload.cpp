#include "change_collector.h"
#include "datashard_common_upload.h"
#include "datashard_user_db.h"

#include <ydb/library/aclib/user_context.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NDataShard {

TString CheckUploadKeySizeLimit(TConstArrayRef<TCell> keys) {
    ui64 keyBytes = 0;
    for (const auto& key : keys) {
        keyBytes += key.Size();
    }
    if (keyBytes > NLimits::MaxWriteKeySize) {
        return TStringBuilder() << "Row key size of " << keyBytes
            << " bytes is larger than the allowed threshold " << NLimits::MaxWriteKeySize;
    }
    return {};
}

TString CheckUploadValueSizeLimit(TConstArrayRef<TCell> values) {
    for (const auto& value : values) {
        if (value.Size() > NLimits::MaxWriteValueSize) {
            return TStringBuilder() << "Row cell size of " << value.Size()
                << " bytes is larger than the allowed threshold " << NLimits::MaxWriteValueSize;
        }
    }
    return {};
}

template <typename TEvRequest, typename TEvResponse>
TCommonUploadOps<TEvRequest, TEvResponse>::TCommonUploadOps(typename TEvRequest::TPtr& ev, bool breakLocks, bool collectChanges)
    : Ev(ev)
    , BreakLocks(breakLocks)
    , CollectChanges(collectChanges)
{
}

template <typename TEvRequest, typename TEvResponse>
bool TCommonUploadOps<TEvRequest, TEvResponse>::Execute(TDataShard* self, TTransactionContext& txc,
        const TRowVersion& mvccVersion, ui64 globalTxId,
        absl::flat_hash_set<ui64>* volatileReadDependencies,
        std::optional<TIndexBuildUploadTarget> indexBuildUploadTarget)
{
    const auto& record = Ev->Get()->Record;
    Result = MakeHolder<TEvResponse>(self->TabletID());

    if (self->IsUserTableWriteBlocked()) {
        SetError(NKikimrTxDataShard::TError::WRONG_SHARD_STATE, "Database or table is frozen for writes");
        return true;
    }

    TInstant deadline = TInstant::MilliSeconds(record.GetCancelDeadlineMs());
    if (deadline && deadline < AppData()->TimeProvider->Now()) {
        SetError(NKikimrTxDataShard::TError::EXECUTION_CANCELLED, "Deadline exceeded");
        return true;
    }

    const ui64 tableId = record.GetTableId();
    const TTableId fullTableId(self->GetPathOwnerId(), tableId);
    const ui64 localTableId = self->GetLocalTableId(fullTableId);
    if (localTableId == 0) {
        SetError(NKikimrTxDataShard::TError::SCHEME_ERROR, Sprintf("Unknown table id %" PRIu64, tableId));
        return true;
    }
    const ui64 shadowTableId = self->GetShadowTableId(fullTableId);

    const TUserTable& tableInfo = *self->GetUserTables().at(tableId); /// ... find
    Y_ENSURE(tableInfo.LocalTid == localTableId);
    Y_ENSURE(tableInfo.ShadowTid == shadowTableId);

    const auto* rows = &record.GetRows();
    ui64 newUploadGeneration = 0;
    if constexpr (std::is_same_v<TEvRequest, TEvDataShard::TEvUploadRowsRequest>) {
        const auto* fence = record.HasIndexBuildUploadFence() ? &record.GetIndexBuildUploadFence() : nullptr;
        if (record.HasFencedRows()) {
            const auto& fenced = record.GetFencedRows();
            if (fence || !rows->empty() || !fenced.GetFence().GetGeneration() ||
                    !fenced.GetFence().HasTargetTableId() ||
                    TPathId::FromProto(fenced.GetFence().GetTargetTableId()) != fullTableId.PathId) {
                SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, "Invalid fenced index build upload");
                return true;
            }
            fence = &fenced.GetFence();
            rows = &fenced.GetRows();
        }
        if (fence) {
            using TSchema = TDataShard::Schema;
            NIceDb::TNiceDb db(txc.DB);
            ui64 uploadGeneration = 0;
            if (!self->SysGetUi64(db, TSchema::Sys_IndexBuildUploadGeneration, uploadGeneration)) {
                return false;
            }
            if (fence->GetSchemeShardId() != self->GetCurrentSchemeShardId() || fence->GetGeneration() < uploadGeneration) {
                SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, "Stale index build upload");
                return true;
            }
            newUploadGeneration = fence->GetGeneration() > uploadGeneration ? fence->GetGeneration() : 0;
        }
    }

    // Check schemas
    if (record.GetRowScheme().KeyColumnIdsSize() != tableInfo.KeyColumnIds.size()) {
        SetError(NKikimrTxDataShard::TError::SCHEME_ERROR,
            Sprintf("Key column count mismatch: got %" PRIu64 ", expected %" PRIu64,
                record.GetRowScheme().KeyColumnIdsSize(), tableInfo.KeyColumnIds.size()));
        return true;
    }

    if (record.GetSchemaVersion() && tableInfo.GetTableSchemaVersion() &&
        record.GetSchemaVersion() != tableInfo.GetTableSchemaVersion())
    {
        SetError(NKikimrTxDataShard::TError::SCHEME_CHANGED, TStringBuilder()
            << "Schema version mismatch"
            << ": requested " << record.GetSchemaVersion()
            << ", expected " << tableInfo.GetTableSchemaVersion()
            << ". Retry request with an updated schema.");
        return true;
    }

    for (size_t i = 0; i < tableInfo.KeyColumnIds.size(); ++i) {
        if (record.GetRowScheme().GetKeyColumnIds(i) != tableInfo.KeyColumnIds[i]) {
            SetError(NKikimrTxDataShard::TError::SCHEME_ERROR, Sprintf("Key column schema at position %" PRISZT, i));
            return true;
        }
    }

    const bool upsertIfExists = record.GetUpsertIfExists();
    const bool writeToTableShadow = record.GetWriteToTableShadow();
    const bool fillIfUnset = record.HasFillIfUnset();

    if (fillIfUnset && (!upsertIfExists || !record.GetDisableChangeCollection() || writeToTableShadow
        || record.GetRowScheme().ValueColumnIdsSize() != 1)) {
        SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, "Invalid conditional column upload");
        return true;
    }

    if (fillIfUnset) {
        const auto& target = record.GetFillIfUnset();
        const ui32 columnId = target.GetColumnId();
        const ui64 buildIndexId = target.GetBuildIndexId();
        const auto* column = tableInfo.Columns.FindPtr(columnId);
        if (!columnId || record.GetRowScheme().GetValueColumnIds(0) != columnId
            || !column || !column->MatchesActiveBuild(buildIndexId))
        {
            SetError(NKikimrTxDataShard::TError::SCHEME_CHANGED, "Generated-column build is no longer active for this column");
            return true;
        }
    }

    const ui32 writeTableId = writeToTableShadow && shadowTableId ? shadowTableId : localTableId;

    if (!fillIfUnset && writeTableId == localTableId) {
        const auto& valueIds = record.GetRowScheme().GetValueColumnIds();
        const bool fillsOrdinaryDefaults = upsertIfExists && !valueIds.empty()
            && AllOf(valueIds, [&](ui32 id) {
                const auto* column = tableInfo.Columns.FindPtr(id);
                return column && column->IsBuildInProgress && !column->IsStoredGenerated && !column->BuildIndexId;
            });
        if (!fillsOrdinaryDefaults && AnyOf(tableInfo.Columns, [&](const auto& entry) {
            const auto& [id, column] = entry;
            if (column.IsStoredExpression && column.IsBuildInProgress) {
                return true;
            }
            return column.IsStoredGenerated && !IsIn(valueIds, id);
        })) {
            // A raw upload does not evaluate column expressions. Old imports may
            // omit the schema version, so enforce this against the live table.
            SetError(NKikimrTxDataShard::TError::SCHEME_ERROR,
                "Upload requires a ready table and values for all STORED generated columns");
            return true;
        }
    }

    if constexpr (std::is_same_v<TEvRequest, TEvDataShard::TEvUploadRowsRequest>) {
        if (record.HasFencedRows()) {
            // A legacy replacement may write without advancing the stored fence.
            // Require a fresh owner lookup if the table changed while checking it
            // or while this upload was waiting on other operations.
            if (!indexBuildUploadTarget || indexBuildUploadTarget->TableId != writeTableId
                    || indexBuildUploadTarget->Head != txc.DB.Head(writeTableId)) {
                SetError(NKikimrTxDataShard::TError::WRONG_SHARD_STATE, "Index upload target changed during fence validation");
                return true;
            }
        }
    }

    const bool breakWriteConflicts = BreakLocks && (
        self->SysLocksTable().HasWriteLocks(fullTableId) ||
        self->GetVolatileTxManager().GetTxMap());

    NMiniKQL::TEngineHostCounters engineHostCounters;
    TDataShardUserDb userDb(*self, txc.DB, globalTxId, mvccVersion, engineHostCounters, TAppData::TimeProvider->Now());
    TDataShardChangeGroupProvider groupProvider(*self, txc.DB);

    if (CollectChanges) {
        ChangeCollector.Reset(CreateChangeCollector(*self, userDb, groupProvider, txc.DB, tableInfo));
    }

    // Prepare (id, Type) vector for value columns
    TVector<NTable::TTag> tagsForSelect;
    struct TUploadColumn {
        ui32 Id;
        NScheme::TTypeInfo Type;
        std::optional<size_t> ReadPosition;
    };
    TVector<TUploadColumn> valueCols;
    for (const auto& colId : record.GetRowScheme().GetValueColumnIds()) {
        auto* col = tableInfo.Columns.FindPtr(colId);
        if (!col) {
            SetError(NKikimrTxDataShard::TError::SCHEME_ERROR, Sprintf("Missing column with id=%" PRIu32, colId));
            return true;
        }
        std::optional<size_t> readPosition;
        // Literal DEFAULT backfills can include several columns. Preserve values
        // computed by concurrent inserts or replaces into expression columns.
        if (fillIfUnset || (upsertIfExists && record.GetDisableChangeCollection() && !writeToTableShadow
            && col->IsBuildInProgress && col->IsStoredExpression))
        {
            readPosition = tagsForSelect.size();
            tagsForSelect.push_back(colId);
        }
        valueCols.push_back({colId, col->Type, readPosition});
    }

    TVector<TRawTypeValue> key;
    TVector<NTable::TUpdateOp> value;

    TSerializedCellVec keyCells;
    TSerializedCellVec valueCells;

    bool pageFault = false;
    bool commitAdded = false;
    using EBlobPayloads = NTable::TRowState::EBlobPayloads;
    NTable::TRowState rowState(tagsForSelect.size(), tagsForSelect.empty() ? EBlobPayloads::Load : EBlobPayloads::Skip);

    absl::flat_hash_set<ui64> volatileDependencies;

    ui64 bytes = 0;
    for (const auto& r : *rows) {
        // TODO: use safe parsing!
        keyCells.Parse(r.GetKeyColumns());
        valueCells.Parse(r.GetValueColumns());

        bytes += keyCells.GetBuffer().size() + valueCells.GetBuffer().size();

        if (keyCells.GetCells().size() != tableInfo.KeyColumnTypes.size() ||
            valueCells.GetCells().size() != valueCols.size())
        {
            SetError(NKikimrTxDataShard::TError::SCHEME_ERROR, TStringBuilder() << "Cell count doesn't match row scheme"
                    << ": got keys " << keyCells.GetCells().size() << ", values " << valueCells.GetCells().size()
                    << "; expected keys " << tableInfo.KeyColumnTypes.size() << ", values " << valueCols.size());
            return true;
        }

        if (auto error = CheckUploadKeySizeLimit(keyCells.GetCells())) {
            SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, error);
            return true;
        }

        key.clear();
        size_t ki = 0;
        for (const auto& kt : tableInfo.KeyColumnTypes) {
            const TCell& c = keyCells.GetCells()[ki];
            key.emplace_back(TRawTypeValue(c.AsRef(), kt.GetTypeId()));
            ++ki;
        }

        if (upsertIfExists) {
            auto ready = userDb.SelectRow(fullTableId, key, tagsForSelect, rowState);
            if (ready == NTable::EReady::Page) {
                pageFault = true;
            }

            if (pageFault) {
                continue;
            }

            if (rowState == NTable::ERowOp::Erase || rowState == NTable::ERowOp::Absent) {
                // in upsert if exists mode we must be sure that we insert only existing rows.
                continue;
            }
        }

        value.clear();
        for (size_t i = 0; i < valueCols.size(); ++i) {
            const auto& column = valueCols[i];
            // An explicit NULL is an already written value.
            if (column.ReadPosition && rowState.GetCellOp(*column.ReadPosition) != NTable::ECellOp::Empty) {
                continue;
            }
            value.emplace_back(column.Id, NTable::ECellOp::Set,
                TRawTypeValue(valueCells.GetCells()[i].AsRef(), column.Type.GetTypeId()));
        }
        if (value.empty() && !tagsForSelect.empty()) {
            continue;
        }

        if (auto error = CheckUploadValueSizeLimit(valueCells.GetCells())) {
            SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, error);
            return true;
        }

        if (!writeToTableShadow) {
            // note, that for upsertIfExists mode we must break locks, because otherwise we can
            // produce inconsistency.
            if (BreakLocks) {
                TConstArrayRef<TCell> uniqueKey = GetUniqueIndexKey(keyCells.GetCells(), tableInfo.UniqueIndexKeySize);

                if (breakWriteConflicts) {
                    if (!self->BreakWriteConflicts(txc.DB, fullTableId, uniqueKey, volatileDependencies)) {
                        pageFault = true;
                    }
                }

                if (!pageFault) {
                    self->SysLocksTable().BreakLocks(fullTableId, uniqueKey);
                }
            }

            if (ChangeCollector) {
                Y_ENSURE(CollectChanges);

                auto userCtx = NACLib::TUserContextBuilder()
                    .DeserializeFromEventHandle(*Ev.Get())
                    .Build();
                if (!volatileDependencies.empty()) {
                    if (!globalTxId) {
                        throw TNeedGlobalTxId();
                    }

                    if (!ChangeCollector->OnUpdateTx(fullTableId, writeTableId, NTable::ERowOp::Upsert, key, value, globalTxId, userCtx)) {
                        pageFault = true;
                    }
                } else {
                    if (!ChangeCollector->OnUpdate(fullTableId, writeTableId, NTable::ERowOp::Upsert, key, value, mvccVersion, userCtx)) {
                        pageFault = true;
                    }
                }
            }

            if (pageFault) {
                continue;
            }
        }

        if (!volatileDependencies.empty()) {
            if (!globalTxId) {
                throw TNeedGlobalTxId();
            }
            txc.DB.UpdateTx(writeTableId, NTable::ERowOp::Upsert, key, value, globalTxId);
            self->UpdateHnswIndex(writeTableId, NTable::ERowOp::Upsert, keyCells.GetCells(), value, txc.DB, mvccVersion, globalTxId);
            self->GetConflictsCache().GetTableCache(writeTableId).AddUncommittedWrite(keyCells.GetCells(), globalTxId, txc.DB);
            if (!commitAdded) {
                // Make sure we see our own changes on further iterations
                userDb.AddCommitTxId(fullTableId, globalTxId);
                commitAdded = true;
            }
        } else {
            txc.DB.Update(writeTableId, NTable::ERowOp::Upsert, key, value, mvccVersion);
            self->UpdateHnswIndex(writeTableId, NTable::ERowOp::Upsert, keyCells.GetCells(), value, txc.DB, mvccVersion);
            self->GetConflictsCache().GetTableCache(writeTableId).RemoveUncommittedWrites(keyCells.GetCells(), txc.DB);
        }
    }

    if (volatileReadDependencies && !userDb.GetVolatileReadDependencies().empty()) {
        *volatileReadDependencies = std::move(userDb.GetVolatileReadDependencies());
        txc.Reschedule();
        pageFault = true;
    }

    if (pageFault) {
        if (ChangeCollector) {
            ChangeCollector->OnRestart();
        }

        return false;
    }

    if (!volatileDependencies.empty()) {
        self->GetVolatileTxManager().PersistAddVolatileTx(
            globalTxId,
            mvccVersion,
            /* commitTxIds */ { globalTxId },
            volatileDependencies,
            /* participants */ { },
            groupProvider.GetCurrentChangeGroup(),
            /* ordered */ false,
            /* arbiter */ false,
            /* disable expectations */ false,
            txc);
        // Note: transaction is already committed, no additional waiting needed
    }

    if (newUploadGeneration) {
        // The replacement uploads the same border rows before moving on to catch-up.
        // Publish its generation atomically with the writes on each destination.
        using TSchema = TDataShard::Schema;
        NIceDb::TNiceDb db(txc.DB);
        db.Table<TSchema::Sys>().Key(TSchema::Sys_IndexBuildUploadGeneration).Update<TSchema::Sys::Uint64>(newUploadGeneration);
    }

    if constexpr (std::is_same_v<TEvRequest, TEvDataShard::TEvUploadRowsRequest>) {
        if (record.HasFencedRows()) {
            Result->Record.SetFencedRowsApplied(true);
        }
    }

    self->IncCounter(COUNTER_UPLOAD_ROWS, rows->size());
    self->IncCounter(COUNTER_UPLOAD_ROWS_BYTES, bytes);

    tableInfo.Stats.UpdateTime = TAppData::TimeProvider->Now();
    return true;
}

template <typename TEvRequest, typename TEvResponse>
void TCommonUploadOps<TEvRequest, TEvResponse>::GetResult(TDataShard* self, TActorId& target, THolder<IEventBase>& event, ui64& cookie) {
    Y_ENSURE(Result);

    if (Result->Record.GetStatus() == NKikimrTxDataShard::TError::OK) {
        self->IncCounter(COUNTER_BULK_UPSERT_SUCCESS);
    } else {
        self->IncCounter(COUNTER_BULK_UPSERT_ERROR);
    }

    target = Ev->Sender;
    event = std::move(Result);
    cookie = 0;
}

template <typename TEvRequest, typename TEvResponse>
const TEvRequest* TCommonUploadOps<TEvRequest, TEvResponse>::GetRequest() const {
    return Ev->Get();
}

template <typename TEvRequest, typename TEvResponse>
TEvResponse* TCommonUploadOps<TEvRequest, TEvResponse>::GetResult() {
    Y_ENSURE(Result);
    return Result.Get();
}

template <typename TEvRequest, typename TEvResponse>
TVector<IDataShardChangeCollector::TChange> TCommonUploadOps<TEvRequest, TEvResponse>::GetCollectedChanges() const {
    if (!ChangeCollector) {
        return {};
    }

    auto changes = std::move(ChangeCollector->GetCollected());
    return changes;
}

template <typename TEvRequest, typename TEvResponse>
void TCommonUploadOps<TEvRequest, TEvResponse>::SetError(ui32 status, const TString& descr) {
    Result->Record.SetStatus(status);
    Result->Record.SetErrorDescription(descr);
}

template class TCommonUploadOps<TEvDataShard::TEvUploadRowsRequest, TEvDataShard::TEvUploadRowsResponse>;
template class TCommonUploadOps<TEvDataShard::TEvS3UploadRowsRequest, TEvDataShard::TEvS3UploadRowsResponse>;

}
