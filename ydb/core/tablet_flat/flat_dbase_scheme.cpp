#include "flat_dbase_scheme.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/scheme/protos/type_info.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>

#include <util/generic/set.h>

namespace NKikimr {
namespace NTable {

bool TScheme::TTableInfo::UsesTiering() const {
    if (SpecialTableType == NKikimrSchemeOp::ESpecialTableType::ESpecialTableTypeFulltextCompact
            || SpecialTableType == NKikimrSchemeOp::ESpecialTableType::ESpecialTableTypeFulltextCompactRelevance) {
        return false;
    }
    if (TieringPolicy) {
        return true;
    }
    for (const auto& generation : CompactionPolicy->Generations) {
        if (generation.TierId.value_or(0) != 0) {
            return true;
        }
    }
    return false;
}

TAutoPtr<TSchemeChanges> TScheme::GetSnapshot() const {
    TAlter delta;

    for (const auto& itTable : Tables) {
        const auto table = itTable.first;

        delta.AddTable(itTable.second.Name, table);

        for(const auto& it : itTable.second.Rooms) {
            auto &room = it.second;

            TSet<ui32> blobs;
            for (auto blob : room.Blobs) {
                blobs.insert(blob);
            }
            delta.SetRoom(table, it.first, room.Main, blobs, room.Outer);
        }

        for(const auto& it : itTable.second.Families) {
            auto &family = it.second;

            delta.AddFamily(table, it.first, family.Room, family.IsNamedTier);
            delta.SetFamilyCompression(table, it.first, family.Codec, family.CodecLevel);
            delta.SetFamilyCacheMode(table, it.first, family.CacheMode);
            delta.SetFamilyCache(table, it.first, family.Cache);
            delta.SetFamilyBlobs(table, it.first, family.Small, family.Large);
            if (family.IsNamedTier && (!family.KeyIndexInDescriptor || !family.GroupIndexesInDescriptor)) {
                delta.SetFamilyIndexPlacement(table, it.first, family.KeyIndexInDescriptor, family.GroupIndexesInDescriptor);
            }
        }

        for(const auto& it : itTable.second.Columns) {
            const auto& col = it.second;
            switch (col.PType.GetTypeId()) {
            case NScheme::NTypeIds::Pg: {
                NKikimrProto::TTypeInfo typeInfo;
                NScheme::ProtoFromTypeInfo(col.PType, col.PTypeMod, typeInfo);
                delta.AddColumnWithTypeInfo(table, col.Name, it.first, col.PType.GetTypeId(), typeInfo, col.NotNull, col.IsSensitive, col.Null, col.SetNotNullInProgress);
                break;
            }
            case NScheme::NTypeIds::Decimal: {
                NKikimrProto::TTypeInfo typeInfo;
                NScheme::ProtoFromTypeInfo(col.PType, {}, typeInfo);
                delta.AddColumnWithTypeInfo(table, col.Name, it.first, col.PType.GetTypeId(), typeInfo, col.NotNull, col.IsSensitive, col.Null, col.SetNotNullInProgress);
                break;
            }
            default: {
                delta.AddColumn(table, col.Name, it.first, col.PType.GetTypeId(), col.NotNull, col.IsSensitive, col.Null, col.SetNotNullInProgress);
                break;
            }
            }

            delta.AddColumnToFamily(table, it.first, col.Family);
        }

        for(ui32 columnId : itTable.second.KeyColumns)
            delta.AddColumnToKey(table, columnId);

        delta.SetCompactionPolicy(table, *itTable.second.CompactionPolicy);

        delta.SetEraseCache(
                table,
                itTable.second.EraseCacheEnabled,
                itTable.second.EraseCacheMinRows,
                itTable.second.EraseCacheMaxBytes);

        // For backward compatibility: if full-key bloom filter is enabled,
        // also set legacy ByKeyFilter=true so older versions understand it
        ui32 keyCount = itTable.second.KeyColumns.size();
        bool hasFullKeyBloom = std::any_of(
            itTable.second.ByKeyFilterPrefixes.begin(),
            itTable.second.ByKeyFilterPrefixes.end(),
            [keyCount](const auto& p) { return p.PrefixLength == keyCount; }
        );

        if (hasFullKeyBloom) {
            delta.SetByKeyFilter(table, true);
        }

        // N.B. must be last for compatibility with older versions :(
        delta.SetByKeyFilterPrefixes(table, itTable.second.ByKeyFilterPrefixes);
        delta.SetColdBorrow(table, itTable.second.ColdBorrow);

        if (itTable.second.SpecialTableType != 0) {
            delta.SetSpecialTableType(table, itTable.second.SpecialTableType);
        }

        // The policy refers to families and to a column
        if (itTable.second.TieringPolicy) {
            delta.SetTieringPolicy(table, *itTable.second.TieringPolicy);
        }
    }

    delta.SetRedo(Redo.Annex);
    delta.SetExecutorCacheSize(Executor.CacheSize);
    delta.SetExecutorAllowLogBatching(Executor.AllowLogBatching);
    delta.SetExecutorLogFlushPeriod(Executor.LogFlushPeriod);
    delta.SetExecutorResourceProfile(Executor.ResourceProfile);
    delta.SetExecutorFastLogPolicy(Executor.LogFastTactic);
    return delta.Flush();
}


TAlter& TAlter::Merge(const TSchemeChanges &log)
{
    Y_ENSURE(&Log != &log, "Cannot merge changes onto itself");

    int added = log.DeltaSize();
    if (added > 0) {
        auto* dst = Log.MutableDelta();
        dst->Reserve(Log.DeltaSize() + added);
        for (const auto& delta : log.GetDelta()) {
            *dst->Add() = delta;
            ApplyLastRecord();
        }
    }

    return *this;
}

TAlter& TAlter::AddTable(const TString& name, ui32 id)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::AddTable);
    delta.SetTableName(name);
    delta.SetTableId(id);

    return ApplyLastRecord();
}

TAlter& TAlter::DropTable(ui32 id)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::DropTable);
    delta.SetTableId(id);

    return ApplyLastRecord();
}

TAlter& TAlter::AddColumn(ui32 table, const TString& name, ui32 id, ui32 type, bool notNull, bool isSensitive, TCell null, bool setNotNullInProgress)
{
    Y_ENSURE(!NScheme::NTypeIds::IsParametrizedType(type));
    return AddColumnWithTypeInfo(table, name, id, type, {}, notNull, isSensitive, null, setNotNullInProgress);
}

TAlter& TAlter::AddColumnWithTypeInfo(ui32 table, const TString& name, ui32 id, ui32 type,
        const std::optional<NKikimrProto::TTypeInfo>& typeInfoProto, bool notNull, bool isSensitive, TCell null, bool setNotNullInProgress)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::AddColumn);
    delta.SetColumnName(name);
    delta.SetTableId(table);
    delta.SetColumnId(id);
    delta.SetColumnType(type);
    delta.SetNotNull(notNull);
    delta.SetIsSensitive(isSensitive);
    delta.SetSetNotNullInProgress(setNotNullInProgress);

    if (!null.IsNull())
        delta.SetDefault(null.Data(), null.Size());

    Y_ENSURE((bool)typeInfoProto == NScheme::NTypeIds::IsParametrizedType(type));
    if (typeInfoProto) {
        *delta.MutableColumnTypeInfo() = *typeInfoProto;
    }

    return ApplyLastRecord();
}

TAlter& TAlter::DropColumn(ui32 table, ui32 id)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::DropColumn);
    delta.SetTableId(table);
    delta.SetColumnId(id);

    return ApplyLastRecord();
}

TAlter& TAlter::AddColumnToFamily(ui32 table, ui32 column, ui32 family)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::AddColumnToFamily);
    delta.SetTableId(table);
    delta.SetColumnId(column);
    delta.SetFamilyId(family);

    return ApplyLastRecord();
}

TAlter& TAlter::AddFamily(ui32 table, ui32 family, ui32 room, bool isNamedTier)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::AddFamily);
    delta.SetTableId(table);
    delta.SetFamilyId(family);
    delta.SetRoomId(room);
    if (isNamedTier) {
        delta.SetIsNamedTier(true);
    }

    return ApplyLastRecord();
}

TAlter& TAlter::AddColumnToKey(ui32 table, ui32 column)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::AddColumnToKey);
    delta.SetTableId(table);
    delta.SetColumnId(column);

    return ApplyLastRecord();
}

TAlter& TAlter::SetFamilyCompression(ui32 table, ui32 family, ECodec codec, ui32 codecLevel) {
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetFamily);
    delta.SetTableId(table);
    delta.SetFamilyId(family);
    delta.SetCodec(ui32(codec));
    if (codecLevel != 1) {
        delta.SetCodecLevel(codecLevel);
    }

    return ApplyLastRecord();
}

TAlter& TAlter::SetFamilyCacheMode(ui32 table, ui32 family, ECacheMode cacheMode) {
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetFamily);
    delta.SetTableId(table);
    delta.SetFamilyId(family);
    delta.SetCacheMode(ui32(cacheMode));

    return ApplyLastRecord();
}

TAlter& TAlter::SetFamilyCache(ui32 table, ui32 family, ECache cache) {
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetFamily);
    delta.SetTableId(table);
    delta.SetFamilyId(family);
    delta.SetInMemory(cache == ECache::Ever);
    delta.SetCache(ui32(cache));

    return ApplyLastRecord();
}

TAlter& TAlter::SetFamily(ui32 table, ui32 family, ECache cache, ECodec codec) { // legacy
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetFamily);
    delta.SetTableId(table);
    delta.SetFamilyId(family);
    delta.SetInMemory(cache == ECache::Ever);
    delta.SetCodec(ui32(codec));
    delta.SetCache(ui32(cache));

    return ApplyLastRecord();
}

TAlter& TAlter::SetFamilyBlobs(ui32 table, ui32 family, ui32 small, ui32 large)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetFamily);
    delta.SetTableId(table);
    delta.SetFamilyId(family);
    delta.SetSmall(small);
    delta.SetLarge(large);

    return ApplyLastRecord();
}

TAlter& TAlter::SetFamilyIndexPlacement(ui32 table, ui32 family, bool keyIndexInDescriptor, bool groupIndexesInDescriptor)
{
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetFamily);
    delta.SetTableId(table);
    delta.SetFamilyId(family);
    delta.SetKeyIndexInDescriptor(keyIndexInDescriptor);
    delta.SetGroupIndexesInDescriptor(groupIndexesInDescriptor);

    return ApplyLastRecord();
}

TAlter& TAlter::DropFamily(ui32 table, ui32 family)
{
    // A SetTable record instead of a new delta type: older versions ignore it and keep the family
    TAlterRecord& delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetTable);
    delta.SetTableId(table);
    delta.AddDropFamilies(family);

    return ApplyLastRecord();
}

TAlter& TAlter::SetRoom(ui32 table, ui32 room, ui32 main, const TSet<ui32>& blobs, ui32 outer)
{
    Y_ENSURE(!blobs.empty(), "Room must have at least one external blob channel");

    auto *delta = Log.AddDelta();

    delta->SetDeltaType(TAlterRecord::SetRoom);
    delta->SetTableId(table);
    delta->SetRoomId(room);
    delta->SetMain(main);
    delta->SetBlobs(*blobs.begin());
    for (auto blob : blobs) {
        delta->AddExternalBlobs(blob);
    }
    delta->SetOuter(outer);

    return ApplyLastRecord();
}

TAlter& TAlter::SetRedo(ui32 annex)
{
    auto *delta = Log.AddDelta();

    delta->SetDeltaType(TAlterRecord::SetRedo);
    delta->SetAnnex(annex);

    return ApplyLastRecord();
}

TAlter& TAlter::SetExecutorCacheSize(ui64 cacheSize)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::UpdateExecutorInfo);
    delta.SetExecutorCacheSize(cacheSize);

    return ApplyLastRecord();
}

TAlter& TAlter::SetExecutorFastLogPolicy(bool allow)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::UpdateExecutorInfo);
    delta.SetExecutorLogFastCommitTactic(allow);

    return ApplyLastRecord();
}

TAlter& TAlter::SetExecutorAllowLogBatching(bool allow)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::UpdateExecutorInfo);
    delta.SetExecutorAllowLogBatching(allow);

    return ApplyLastRecord();
}

TAlter& TAlter::SetExecutorLogFlushPeriod(TDuration flushPeriod)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::UpdateExecutorInfo);
    delta.SetExecutorLogFlushPeriod(flushPeriod.MicroSeconds());

    return ApplyLastRecord();
}

TAlter& TAlter::SetExecutorLimitInFlyTx(ui32 limitTxInFly)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::UpdateExecutorInfo);
    delta.SetExecutorLimitInFlyTx(limitTxInFly);

    return ApplyLastRecord();
}

TAlter& TAlter::SetExecutorResourceProfile(const TString &name)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::UpdateExecutorInfo);
    delta.SetExecutorResourceProfile(name);

    return ApplyLastRecord();
}

TAlter& TAlter::SetCompactionPolicy(ui32 tableId, const TCompactionPolicy& newPolicy)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetCompactionPolicy);
    delta.SetTableId(tableId);
    newPolicy.Serialize(*delta.MutableCompactionPolicy());

    return ApplyLastRecord();
}

TAlter& TAlter::SetByKeyFilter(ui32 tableId, bool enabled)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetTable);
    delta.SetTableId(tableId);
    delta.SetByKeyFilter(enabled ? 1 : 0);

    return ApplyLastRecord();
}

TAlter& TAlter::SetByKeyFilterPrefixes(ui32 tableId, const TVector<TScheme::TTableInfo::TByKeyFilterPrefix>& prefixes)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetTable);
    delta.SetTableId(tableId);
    if (prefixes.empty()) {
        // Sentinel: a single entry with PrefixLength=0 means "clear all prefix bloom filters"
        auto* entry = delta.AddByKeyFilterPrefixes();
        entry->SetPrefixLength(0);
    } else {
        for (const auto& p : prefixes) {
            Y_ENSURE(p.PrefixLength > 0, "Prefix length must be positive");
            auto* entry = delta.AddByKeyFilterPrefixes();
            entry->SetPrefixLength(p.PrefixLength);
            entry->SetFalsePositiveProbability(p.FalsePositiveProbability);
        }
    }

    return ApplyLastRecord();
}

TAlter& TAlter::SetColdBorrow(ui32 tableId, bool enabled)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetTable);
    delta.SetTableId(tableId);
    delta.SetColdBorrow(enabled);

    return ApplyLastRecord();
}

TAlter& TAlter::SetEraseCache(ui32 tableId, bool enabled, ui32 minRows, ui32 maxBytes)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetTable);
    delta.SetTableId(tableId);
    delta.SetEraseCacheEnabled(enabled ? 1 : 0);
    if (enabled) {
        delta.SetEraseCacheMinRows(minRows);
        delta.SetEraseCacheMaxBytes(maxBytes);
    }

    return ApplyLastRecord();
}

TAlter& TAlter::SetSpecialTableType(ui32 tableId, ui32 type)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetTable);
    delta.SetTableId(tableId);
    delta.SetSpecialTableType(type);

    return ApplyLastRecord();
}

TAlter& TAlter::SetTieringPolicy(ui32 tableId, const TTieringPolicy& policy)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetTable);
    delta.SetTableId(tableId);
    TieringPolicyToProto(policy, *delta.MutableTieringPolicy());

    return ApplyLastRecord();
}

TAlter& TAlter::ResetTieringPolicy(ui32 tableId)
{
    TAlterRecord &delta = *Log.AddDelta();
    delta.SetDeltaType(TAlterRecord::SetTable);
    delta.SetTableId(tableId);
    delta.SetResetTieringPolicy(true);

    return ApplyLastRecord();
}

TAlter& TAlter::SetRewrite()
{
    Log.SetRewrite(true);
    return *this;
}

TAlter::operator bool() const noexcept
{
    return Log.DeltaSize() > 0;
}

TAutoPtr<TSchemeChanges> TAlter::Flush()
{
    TAutoPtr<TSchemeChanges> log(new TSchemeChanges);
    log->Swap(&Log);
    return log;
}

TAlter& TAlter::ApplyLastRecord()
{
    if (Sink) {
        int deltasCount = Log.DeltaSize();
        Y_ENSURE(deltasCount > 0);

        if (!Sink->ApplyAlterRecord(Log.GetDelta(deltasCount - 1))) {
            Log.MutableDelta()->RemoveLast();
        }
    }

    return *this;
}

}
}
