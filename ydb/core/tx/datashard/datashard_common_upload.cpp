#include "change_collector.h"
#include "datashard_common_upload.h"
#include "datashard_user_db.h"

#include <ydb/core/scheme/scheme_types_defs.h>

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

namespace {

bool OnlyBuildingOrdinaryColumns(const TUserTable& table, const google::protobuf::RepeatedField<ui32>& columnIds) {
    if (columnIds.empty()) {
        return false;
    }

    for (const auto id : columnIds) {
        const auto* column = table.Columns.FindPtr(id);
        if (!column || !column->IsBuildInProgress || column->IsStoredGenerated) {
            return false;
        }
    }

    return true;
}

bool AllStoredColumnsProvided(const TUserTable& table, const google::protobuf::RepeatedField<ui32>& columnIds) {
    for (const auto& [id, column] : table.Columns) {
        if (column.IsStoredGenerated && !IsIn(columnIds, id)) {
            return false;
        }
    }

    return true;
}

} // namespace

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

    if (record.GetRequireNoActiveColumnBuild()) {
        const auto buildingColumn = FindIf(tableInfo.Columns.begin(), tableInfo.Columns.end(), [](const auto& item) {
            return item.second.IsBuildInProgress;
        });
        if (buildingColumn != tableInfo.Columns.end()) {
            SetError(NKikimrTxDataShard::TError::SCHEME_ERROR,
                TStringBuilder() << "ImportData is unavailable while column " << buildingColumn->second.Name << " is being built");
            return true;
        }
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

    const auto& valueIds = record.GetRowScheme().GetValueColumnIds();
    const auto& fillTarget = record.GetFillIfUnset();
    const bool groupedFill = fillIfUnset && !fillTarget.HasColumnId() && valueIds.size() >= 2;

    if (fillIfUnset && (!upsertIfExists || !record.GetDisableChangeCollection() || writeToTableShadow
        || (!groupedFill && valueIds.size() != 1))) {
        SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, "Invalid conditional column upload");
        return true;
    }

    if (fillIfUnset) {
        const ui64 buildIndexId = fillTarget.GetBuildIndexId();
        const ui32 columnId = fillTarget.GetColumnId();
        const auto* column = tableInfo.Columns.FindPtr(columnId);
        const bool matchesTarget = groupedFill
            ? tableInfo.MatchesGeneratedColumnBuild(valueIds, buildIndexId)
            : columnId && valueIds.Get(0) == columnId && column && column->MatchesActiveBuild(buildIndexId)
                && (!column->IsStoredGenerated || tableInfo.MatchesGeneratedColumnBuild(valueIds, buildIndexId));
        if (!matchesTarget) {
            SetError(NKikimrTxDataShard::TError::SCHEME_CHANGED, "Generated-column build is no longer active for these columns");
            return true;
        }
    }

    const ui32 writeTableId = writeToTableShadow && shadowTableId ? shadowTableId : localTableId;

    if (!fillIfUnset && writeTableId == localTableId) {
        const bool defaultBackfill = upsertIfExists && OnlyBuildingOrdinaryColumns(tableInfo, valueIds);
        if (!defaultBackfill && !AllStoredColumnsProvided(tableInfo, valueIds)) {
            // A raw upload does not evaluate generated expressions. Raw imports may
            // omit the schema version, so enforce this against the live table.
            SetError(NKikimrTxDataShard::TError::SCHEME_ERROR,
                "Upload requires values for all STORED generated columns");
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
    TVector<std::pair<ui32, NScheme::TTypeInfo>> valueCols;
    for (const auto& colId : record.GetRowScheme().GetValueColumnIds()) {
        auto* col = tableInfo.Columns.FindPtr(colId);
        if (!col) {
            SetError(NKikimrTxDataShard::TError::SCHEME_ERROR, Sprintf("Missing column with id=%" PRIu32, colId));
            return true;
        }
        valueCols.emplace_back(colId, col->Type);
        if (fillIfUnset) {
            tagsForSelect.push_back(colId);
        }
    }

    if (groupedFill) {
        // Validate the entire batch before making any edits. An error reply
        // commits this transaction, including any earlier writes.
        TVector<TCell> keys;
        TVector<TCell> values;
        const auto validCell = [&](const TCell& cell, ui32 id) {
            const auto& column = tableInfo.Columns.at(id);
            return !(cell.IsNull() && column.NotNull) && !NScheme::HasUnexpectedValueSize(cell, column.Type);
        };
        for (const auto& row : *rows) {
            if (!TSerializedCellVec::TryParseCells(row.GetKeyColumns(), keys)
                || !TSerializedCellVec::TryParseCells(row.GetValueColumns(), values)
                || keys.size() != tableInfo.KeyColumnIds.size() || values.size() != static_cast<size_t>(valueIds.size())
                || TSerializedCellVec::SerializedSize(keys) != row.GetKeyColumns().size()
                || TSerializedCellVec::SerializedSize(values) != row.GetValueColumns().size()
                || CheckUploadKeySizeLimit(keys) || CheckUploadValueSizeLimit(values))
            {
                SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, "Invalid row in conditional column upload");
                return true;
            }

            if (!std::equal(keys.begin(), keys.end(), tableInfo.KeyColumnIds.begin(), validCell)
                || !std::equal(values.begin(), values.end(), valueIds.begin(), validCell))
            {
                SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, "Invalid cell in conditional column upload");
                return true;
            }
        }
    }

    TVector<TRawTypeValue> key;
    TVector<NTable::TUpdateOp> value;

    TSerializedCellVec keyCells;
    TSerializedCellVec valueCells;

    bool pageFault = false;
    bool commitAdded = false;
    using EBlobPayloads = NTable::TRowState::EBlobPayloads;
    NTable::TRowState rowState(tagsForSelect.size(), fillIfUnset ? EBlobPayloads::Skip : EBlobPayloads::Load);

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
            if (fillIfUnset && !groupedFill && rowState.GetCellOp(0) != NTable::ECellOp::Empty) {
                // An explicit NULL counts as a value already written.
                continue;
            }
        }

        if (auto error = CheckUploadValueSizeLimit(valueCells.GetCells())) {
            SetError(NKikimrTxDataShard::TError::BAD_ARGUMENT, error);
            return true;
        }

        value.clear();
        for (size_t vi = 0; vi < valueCols.size(); ++vi) {
            if (fillIfUnset && rowState.GetCellOp(vi) != NTable::ECellOp::Empty) {
                continue;
            }
            const auto& [id, type] = valueCols[vi];
            value.emplace_back(id, NTable::ECellOp::Set, TRawTypeValue(valueCells.GetCells()[vi].AsRef(), type.GetTypeId()));
        }
        if (fillIfUnset && value.empty()) {
            continue;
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
