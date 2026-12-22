#include "key_range_partition_key.h"

#include <ydb/core/scheme/scheme_borders.h>
#include <ydb/core/scheme/scheme_types_defs.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>

namespace NKikimr::NPQ {

namespace {

constexpr size_t MaxPartitionKeySize = 1_KB;

bool IsUnbounded(const TMaybe<TSerializedCellVec>& bound) {
    return !bound || bound->GetCells().empty();
}

bool IsAllNull(TConstArrayRef<TCell> cells) {
    return AllOf(cells, [](const TCell& cell) { return cell.IsNull(); });
}

}

TKeyRangePartitionKey::TKeyRangePartitionKey(TIntrusiveConstPtr<TData> data)
    : Data(std::move(data))
{
}

std::optional<TKeyRangePartitionKey> TKeyRangePartitionKey::Parse(const TString& key, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    TSerializedCellVec cells;
    if (key.empty() || key.size() > MaxPartitionKeySize || !TSerializedCellVec::TryParse(key, cells)
        || cells.GetCells().size() != keyTypes.size())
    {
        return std::nullopt;
    }
    for (size_t i = 0; i < keyTypes.size(); ++i) {
        const TCell& cell = cells.GetCells()[i];
        if (NScheme::HasUnexpectedValueSize(cell, keyTypes[i])) {
            return std::nullopt;
        }
        if (!cell.IsNull() && keyTypes[i].GetTypeId() == NScheme::NTypeIds::Pg
            && NPg::PgNativeBinaryValidate(cell.AsBuf(), keyTypes[i].GetPgTypeDesc()))
        {
            return std::nullopt;
        }
    }
    auto data = MakeIntrusive<TData>();
    data->Key = std::move(cells);
    data->KeyTypes = keyTypes;
    return TKeyRangePartitionKey(std::move(data));
}

TConstArrayRef<TCell> TKeyRangePartitionKey::GetCells() const {
    return Data ? Data->Key.GetCells() : TConstArrayRef<TCell>();
}

TString TKeyRangePartitionKey::GetBuffer() const {
    return Data ? Data->Key.GetBuffer() : TString();
}

int TKeyRangePartitionKey::Compare(TConstArrayRef<TCell> bound) const {
    Y_DEBUG_ABORT_UNLESS(Data);
    return ComparePrefixBorders(Data->KeyTypes,
        Data->Key.GetCells(), PrefixModeLeftBorderInclusive,
        bound, PrefixModeLeftBorderInclusive);
}

bool TKeyRangePartitionKey::IsInside(const TPartitionKeyRange& range) const {
    return (IsUnbounded(range.FromBound) || Compare(range.FromBound->GetCells()) >= 0)
        && (IsUnbounded(range.ToBound) || Compare(range.ToBound->GetCells()) < 0);
}

bool TKeyRangePartitionKey::IsStrictlyInside(const TPartitionKeyRange& range) const {
    return (IsUnbounded(range.FromBound) ? !IsAllNull(GetCells()) : Compare(range.FromBound->GetCells()) > 0)
        && (IsUnbounded(range.ToBound) || Compare(range.ToBound->GetCells()) < 0);
}

}
