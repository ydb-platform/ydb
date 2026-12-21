#include "change_collector_cdc_stream.h"
#include "datashard_impl.h"
#include "datashard_user_db.h"

#include <ydb/core/change_exchange/binary_cdc.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/library/aclib/user_context.h>

namespace NKikimr {
namespace NDataShard {

using namespace NMiniKQL;
using namespace NTable;

namespace {

    auto MakeKeyCells(TArrayRef<const TRawTypeValue> key) {
        TVector<TCell> result(Reserve(key.size()));

        for (TPos pos = 0; pos < key.size(); ++pos) {
            result.emplace_back(key.at(pos).AsRef());
        }

        return result;
    }

    auto MakeUpdates(TArrayRef<const TCell> cells, TArrayRef<const TTag> tags, TArrayRef<const NScheme::TTypeInfo> types) {
        TVector<TUpdateOp> result(Reserve(cells.size()));

        Y_ENSURE(cells.size() == tags.size());
        Y_ENSURE(cells.size() == types.size());

        for (TPos pos = 0; pos < cells.size(); ++pos) {
            result.emplace_back(tags.at(pos), ECellOp::Set, TRawTypeValue(cells.at(pos).AsRef(), types.at(pos).GetTypeId()));
        }

        return result;
    }

    auto MakeTagToPos(TArrayRef<const TTag> tags) {
        THashMap<TTag, TPos> result;

        for (TPos pos = 0; pos < tags.size(); ++pos) {
            result.emplace(tags.at(pos), pos);
        }

        return result;
    }

    auto MappedUpdates(TArrayRef<const TUpdateOp> updates) {
        THashMap<TTag, TUpdateOp> result;

        for (const auto& op : updates) {
            result.emplace(op.Tag, op);
        }

        return result;
    }

    const TRowState* NullIfErased(const TRowState* state) {
        switch (state->GetRowState()) {
        case ERowOp::Upsert:
        case ERowOp::Reset:
            return state;
        case ERowOp::Absent:
        case ERowOp::Erase:
            return nullptr;
        default:
            Y_ENSURE(false, "Unexpected row op: " << static_cast<int>(state->GetRowState()));
        }
    }

    struct TVersionContext {
        IBaseChangeCollectorSink& Sink;
        IBaseChangeCollectorSink::TVersionState SavedState;

        TVersionContext(IBaseChangeCollectorSink& sink, const TRowVersion& replace)
            : Sink(sink)
            , SavedState(sink.GetVersionState())
        {
            Sink.SetVersionState({
                .WriteVersion = replace,
                .WriteTxId = 0,
            });
        }

        ~TVersionContext() {
            Sink.SetVersionState(SavedState);
        }
    };

} // anonymous

void TCdcStreamChangeCollector::OnRestart() {
    TBaseChangeCollector::OnRestart();
    CachedValueSchema.Clear();
    CachedNeedToReadKeys.Clear();
}

const TCdcStreamChangeCollector::TValueSchema& TCdcStreamChangeCollector::GetValueSchema(const TUserTable::TCPtr& table) {
    if (!CachedValueSchema || CachedValueSchema->Table != table || CachedValueSchema->Version != table->GetTableSchemaVersion()) {
        auto& schema = CachedValueSchema.ConstructInPlace();
        // Column changes replace TUserTable. Keep it alive to identify the schema,
        // and also check its version to handle schema version resets.
        schema.Table = table;
        schema.Version = table->GetTableSchemaVersion();
        const auto valueCount = table->Columns.size() - table->KeyColumnIds.size();
        schema.Tags.reserve(valueCount);
        schema.Types.reserve(valueCount);
        for (const auto& [tag, column] : table->Columns) {
            schema.HasBuildInProgressColumns |= column.IsBuildInProgress;
            if (!column.IsKey && !column.IsBuildInProgress) {
                schema.Tags.push_back(tag);
                schema.Types.push_back(column.Type);
            }
        }
    }

    return *CachedValueSchema;
}

bool TCdcStreamChangeCollector::NeedToReadKeys() const {
    if (CachedNeedToReadKeys) {
        return *CachedNeedToReadKeys;
    }

    bool value = false;
    for (const auto& [_, tableInfo] : Self->GetUserTables()) {
        for (const auto& [pathId, streamInfo] : tableInfo->CdcStreams) {
            if (streamInfo.State == NKikimrSchemeOp::ECdcStreamStateDisabled) {
                continue;
            }

            // Initial scans read the snapshot regardless of the stream mode.
            if (streamInfo.State == NKikimrSchemeOp::ECdcStreamStateScan &&
                Self->GetCdcStreamScanManager().Has(pathId))
            {
                value = true;
            }

            switch (streamInfo.Mode) {
            case NKikimrSchemeOp::ECdcStreamModeKeysOnly:
            case NKikimrSchemeOp::ECdcStreamModeUpdate:
                break;
            case NKikimrSchemeOp::ECdcStreamModeNewImage:
            case NKikimrSchemeOp::ECdcStreamModeOldImage:
            case NKikimrSchemeOp::ECdcStreamModeNewAndOldImages:
                value = true;
                break;
            default:
                Y_ENSURE(false, "Invalid stream mode: " << static_cast<ui32>(streamInfo.Mode));
            }
        }
    }

    CachedNeedToReadKeys = value;
    return *CachedNeedToReadKeys;
}

bool TCdcStreamChangeCollector::NeedHistoricalPrecharge(const TTableId& tableId, TArrayRef<const TRawTypeValue> key) const {
    const auto& userTable = *Self->GetUserTables().at(tableId.PathId.LocalPathId);
    Y_ENSURE(key.size() == userTable.KeyColumnTypes.size());
    TMaybe<TVector<TCell>> keyCells;

    // Only initial CDC snapshot reads beyond the persisted scan progress
    // need historical precharge.
    for (const auto& [pathId, stream] : userTable.CdcStreams) {
        if (stream.State != NKikimrSchemeOp::ECdcStreamStateScan) {
            continue;
        }
        if (const auto* info = Self->GetCdcStreamScanManager().Get(pathId)) {
            if (!info->LastKey) {
                return true;
            }
            const auto& lastKeyCells = info->LastKey->GetCells();
            if (!keyCells) {
                keyCells = MakeKeyCells(key);
            }
            Y_ENSURE(keyCells->size() == lastKeyCells.size());
            if (CompareTypedCellVectors(keyCells->data(), lastKeyCells.data(),
                    userTable.KeyColumnTypes.data(), key.size()) > 0)
            {
                return true;
            }
        }
    }

    return false;
}

bool TCdcStreamChangeCollector::Collect(const TTableId& tableId, ERowOp rop,
        TArrayRef<const TRawTypeValue> key, TArrayRef<const TUpdateOp> updates, TIntrusivePtr<NACLib::TUserContext> userCtx)
{
    Y_ENSURE(Self->IsUserTable(tableId), "Unknown table: " << tableId);

    auto userTable = Self->GetUserTables().at(tableId.PathId.LocalPathId);
    const auto& keyTags = userTable->KeyColumnIds;
    const auto& keyTypes = userTable->KeyColumnTypes;
    TMaybe<TVector<TCell>> keyCells;

    Y_ENSURE(key.size() == keyTags.size(), "Count doesn't match"
        << ": key# " << key.size()
        << ", tags# " << keyTags.size());

    switch (rop) {
    case ERowOp::Upsert:
    case ERowOp::Erase:
    case ERowOp::Reset:
        break;
    default:
        Y_ENSURE(false, "Unsupported row op: " << static_cast<ui8>(rop));
    }

    for (const auto& [pathId, stream] : userTable->CdcStreams) {
        TMaybe<TRowState> initialState;
        TMaybe<TRowVersion> snapshotVersion;

        switch (stream.State) {
        case NKikimrSchemeOp::ECdcStreamStateDisabled:
            continue; // do not generate change record at all
        case NKikimrSchemeOp::ECdcStreamStateScan:
            if (const auto* info = Self->GetCdcStreamScanManager().Get(pathId)) {
                if (info->LastKey) {
                    const auto& lastKeyCells = info->LastKey->GetCells();
                    if (!keyCells) {
                        keyCells = MakeKeyCells(key);
                    }

                    Y_ENSURE(keyCells->size() == lastKeyCells.size());
                    Y_ENSURE(keyCells->size() == keyTypes.size());

                    if (CompareTypedCellVectors(keyCells->data(), lastKeyCells.data(), keyTypes.data(), keyCells->size()) <= 0) {
                        // This prefix is already covered by persisted scan progress.
                        // Only the ordinary change record below is needed.
                        break;
                    }
                }

                snapshotVersion = info->SnapshotVersion;

                TSelectStats stats;
                const auto stateAtSnapshot = GetState(tableId, key, GetValueSchema(userTable).Tags, stats, info->SnapshotVersion);
                if (!stateAtSnapshot) {
                    return false;
                }

                const auto state = stateAtSnapshot->GetRowState();
                const bool presentInSnapshot = (state == ERowOp::Upsert || state == ERowOp::Reset);

                if (presentInSnapshot && !stats.InvisibleRowSkips) {
                    initialState = stateAtSnapshot;
                }
            } else {
                // nop, scan is completed
            }
            break;
        default:
            break;
        }

        if (initialState) {
            Y_ENSURE(snapshotVersion.Defined());
            TVersionContext ctx(Sink, *snapshotVersion);
            const auto& valueSchema = GetValueSchema(userTable);
            const auto& valueTags = valueSchema.Tags;
            const auto& valueTypes = valueSchema.Types;

            switch (stream.Mode) {
            case NKikimrSchemeOp::ECdcStreamModeKeysOnly:
                Persist(tableId, pathId, ERowOp::Upsert, key, keyTags, {}, userCtx);
                break;
            case NKikimrSchemeOp::ECdcStreamModeUpdate:
                Persist(tableId, pathId, ERowOp::Upsert, key, keyTags, MakeUpdates(**initialState, valueTags, valueTypes), userCtx);
                break;
            case NKikimrSchemeOp::ECdcStreamModeRestoreIncrBackup: {
                Y_ENSURE(false, "Invariant violation: source table must be locked before restore.");
                break;
            }
            case NKikimrSchemeOp::ECdcStreamModeNewImage:
            case NKikimrSchemeOp::ECdcStreamModeNewAndOldImages:
                Persist(tableId, pathId, ERowOp::Upsert, key, keyTags, nullptr, &*initialState, valueTags, userCtx);
                break;
            case NKikimrSchemeOp::ECdcStreamModeOldImage:
                Persist(tableId, pathId, ERowOp::Upsert, key, keyTags, &*initialState, nullptr, valueTags, userCtx);
                break;
            default:
                Y_ENSURE(false, "Invalid stream mode: " << static_cast<ui32>(stream.Mode));
            }
        }

        switch (stream.Mode) {
        case NKikimrSchemeOp::ECdcStreamModeKeysOnly:
            Persist(tableId, pathId, rop, key, keyTags, {}, userCtx);
            break;
        case NKikimrSchemeOp::ECdcStreamModeUpdate:
            Persist(tableId, pathId, rop, key, keyTags, updates, userCtx);
            break;
        case NKikimrSchemeOp::ECdcStreamModeRestoreIncrBackup:
            Y_ENSURE(false, "Invariant violation: source table must be locked before restore.");
        case NKikimrSchemeOp::ECdcStreamModeNewImage:
        case NKikimrSchemeOp::ECdcStreamModeOldImage:
        case NKikimrSchemeOp::ECdcStreamModeNewAndOldImages: {
            const auto& valueTags = GetValueSchema(userTable).Tags;
            if (const auto oldState = GetState(tableId, key, valueTags)) {
                if (stream.Mode == NKikimrSchemeOp::ECdcStreamModeOldImage) {
                    Persist(tableId, pathId, rop, key, keyTags, NullIfErased(&*oldState), nullptr, valueTags, userCtx);
                } else {
                    const auto newState = PatchState(*oldState, rop, MakeTagToPos(valueTags), MappedUpdates(updates));
                    if (stream.Mode == NKikimrSchemeOp::ECdcStreamModeNewImage) {
                        Persist(tableId, pathId, rop, key, keyTags, nullptr, NullIfErased(&newState), valueTags, userCtx);
                    } else {
                        Persist(tableId, pathId, rop, key, keyTags, NullIfErased(&*oldState), NullIfErased(&newState), valueTags, userCtx);
                    }
                }
            } else {
                return false;
            }
            break;
        }
        default:
            Y_ENSURE(false, "Invalid stream mode: " << static_cast<ui32>(stream.Mode));
        }
    }

    return true;
}

TMaybe<TRowState> TCdcStreamChangeCollector::GetState(const TTableId& tableId, TArrayRef<const TRawTypeValue> key,
        TArrayRef<const TTag> valueTags, TSelectStats& stats, const TMaybe<TRowVersion>& snapshot)
{
    TRowState row;
    const auto ready = UserDb.SelectRow(tableId, key, valueTags, row, stats, snapshot);

    if (ready == EReady::Page) {
        return Nothing();
    }

    return row;
}

TMaybe<TRowState> TCdcStreamChangeCollector::GetState(const TTableId& tableId, TArrayRef<const TRawTypeValue> key,
        TArrayRef<const TTag> valueTags, const TMaybe<TRowVersion>& snapshot)
{
    TSelectStats stats;
    return GetState(tableId, key, valueTags, stats, snapshot);
}

TRowState TCdcStreamChangeCollector::PatchState(const TRowState& oldState, ERowOp rop,
        const THashMap<TTag, TPos>& tagToPos, const THashMap<TTag, TUpdateOp>& updates)
{
    TRowState newState;

    newState.Init(tagToPos.size());
    newState.Touch(rop);

    switch (rop) {
    case ERowOp::Upsert:
    case ERowOp::Reset:
        for (const auto [tag, pos] : tagToPos) {
            auto it = updates.find(tag);
            if (it != updates.end()) {
                newState.Set(pos, it->second.Op, it->second.AsCell());
            } else if (rop == ERowOp::Upsert) {
                // Copy value from the old state, this also handles schema default values
                newState.Set(pos, ECellOp::Set, oldState.Get(pos));
            } else {
                // FIXME: reset fills columns with schema defaults, which are currently always null
                newState.Set(pos, ECellOp::Null, TCell());
            }
        }
        break;
    case ERowOp::Erase:
        break;
    default:
        Y_ENSURE(false, "unreachable");
    }

    Y_ENSURE(newState.IsFinalized());
    return newState;
}

void TCdcStreamChangeCollector::Persist(const TTableId& tableId, const TPathId& pathId, ERowOp rop,
        TArrayRef<const TRawTypeValue> key, TArrayRef<const TTag> keyTags, TArrayRef<const TUpdateOp> updates,
        TIntrusivePtr<NACLib::TUserContext> userCtx)
{
    NKikimrChangeExchange::TDataChange body;
    const auto table = Self->GetUserTables().at(tableId.PathId.LocalPathId);

    if (!updates.empty() && GetValueSchema(table).HasBuildInProgressColumns) {
        SerializeUpdates(body, rop, key, keyTags, updates, [&](TTag tag) {
            return !table->Columns.at(tag).IsBuildInProgress;
        });
    } else {
        SerializeUpdates(body, rop, key, keyTags, updates);
    }

    if (table->CdcStreams.at(pathId).Format == NKikimrSchemeOp::ECdcStreamFormatBinary) {
        body.SetBinaryChecksum(NBinaryCdc::RowChecksum(table->GetCdcLayout(), body));
    }
    Sink.AddChange(tableId, pathId, TChangeRecord::EKind::CdcDataChange, body, userCtx);
}

void TCdcStreamChangeCollector::Persist(const TTableId& tableId, const TPathId& pathId, ERowOp rop,
        TArrayRef<const TRawTypeValue> key, TArrayRef<const TTag> keyTags,
        const TRowState* oldState, const TRowState* newState, TArrayRef<const TTag> valueTags,
        TIntrusivePtr<NACLib::TUserContext> userCtx)
{
    NKikimrChangeExchange::TDataChange body;
    SerializeImages(body, rop, key, keyTags, oldState, newState, valueTags);
    const auto table = Self->GetUserTables().at(tableId.PathId.LocalPathId);
    if (table->CdcStreams.at(pathId).Format == NKikimrSchemeOp::ECdcStreamFormatBinary) {
        body.SetBinaryChecksum(NBinaryCdc::RowChecksum(table->GetCdcLayout(), body));
    }
    Sink.AddChange(tableId, pathId, TChangeRecord::EKind::CdcDataChange, body, userCtx);
}

} // NDataShard
} // NKikimr
