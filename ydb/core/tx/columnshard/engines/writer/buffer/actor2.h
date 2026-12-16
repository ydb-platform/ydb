#pragma once
#include "events.h"

#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/engines/writer/indexed_blob_constructor.h>
#include <ydb/core/tx/columnshard/operations/slice_builder/pack_builder.h>
#include <ydb/core/tx/columnshard/operations/write.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/struct_log/log_stack.h>

#include <util/digest/numeric.h>
#include <util/generic/string_hash.h>

namespace NKikimr::NOlap::NWritingPortions {

class TAggregationId {
private:
    const TInternalPathId PathId;
    const ui64 SchemaVersion;
    const NEvWrite::EModificationType ModificationType;
    const bool IsBulk;

public:
    TAggregationId(const TInternalPathId pathId, const ui64 schemaVersion, const NEvWrite::EModificationType mType, bool isBulk)
        : PathId(pathId)
        , SchemaVersion(schemaVersion)
        , ModificationType(mType)
        , IsBulk(isBulk)
    {
    }

    bool operator==(const TAggregationId& item) const {
        return PathId == item.PathId && SchemaVersion == item.SchemaVersion && ModificationType == item.ModificationType &&
               IsBulk == item.IsBulk;
    }

    explicit operator size_t() const {
        return CombineHashes<ui64>(
            CombineHashes<ui64>(CombineHashes<ui64>(PathId.GetRawValue(), SchemaVersion), (ui64)ModificationType), ui64(IsBulk));
    }
};

class TWriteAggregation {
private:
    const TInternalPathId PathId;
    const NEvWrite::EModificationType ModificationType;
    std::vector<TWriteUnit> Units;
    NOlap::TWritingContext Context;
    ui64 SumSize = 0;

public:
    TWriteAggregation(const NOlap::TWritingContext& context, const TInternalPathId pathId, const NEvWrite::EModificationType modificationType)
        : PathId(pathId)
        , ModificationType(modificationType)
        , Context(context)
    {
    }

    void MergeContext(const NOlap::TWritingContext& newContext) {
        Context.MergeFrom(newContext);
    }

    void AddUnit(TWriteUnit&& unit) {
        SumSize += unit.GetData()->GetSize();
        Units.emplace_back(std::move(unit));
    }

    ui64 GetSumSize() const {
        return SumSize;
    }

    void Flush(const ui64 tabletId);
};

class TActor: public TActorBootstrapped<TActor> {
private:
    THashMap<TAggregationId, TWriteAggregation> Aggregations;
    const ui64 TabletId;
    NActors::TActorId ParentActorId;
    std::optional<TDuration> FlushDuration;
    bool FlushScheduled = false;
    ui64 SumSize = 0;
    void Flush();
    void ScheduleFlush();

public:
    TActor(ui64 tabletId, const TActorId& parent);
    ~TActor() = default;

    void Handle(TEvAddInsertedDataToBuffer::TPtr& ev);
    void Handle(TEvFlushBuffer::TPtr& ev);
    void Bootstrap();

    STFUNC(StateWait) {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD,
            {"tabletId", TabletId},
            {"parent", ParentActorId});
        switch (ev->GetTypeRewrite()) {
            cFunc(NActors::TEvents::TEvPoison::EventType, PassAway);
            hFunc(TEvAddInsertedDataToBuffer, Handle);
            hFunc(TEvFlushBuffer, Handle);
            default:
                YDB_LOG_VERIFY(false);
        }
    }
};

}   // namespace NKikimr::NOlap::NWritingPortions
