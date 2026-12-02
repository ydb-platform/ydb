#include "key_range_partition_key.h"

#include <ydb/core/scheme/scheme_borders.h>
#include <ydb/core/scheme/scheme_types_defs.h>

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

std::optional<TKeyRangePartitionKey> TKeyRangePartitionKey::Parse(const TString& key, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    TSerializedCellVec cells;
    if (key.empty() || key.size() > MaxPartitionKeySize || !TSerializedCellVec::TryParse(key, cells)
        || cells.GetCells().size() != keyTypes.size())
    {
        return std::nullopt;
    }
    for (size_t i = 0; i < keyTypes.size(); ++i) {
        if (NScheme::HasUnexpectedValueSize(cells.GetCells()[i], keyTypes[i])) {
            return std::nullopt;
        }
    }
    return TKeyRangePartitionKey{std::move(cells), keyTypes};
}

int TKeyRangePartitionKey::Compare(const TSerializedCellVec& bound) const {
    return ComparePrefixBorders(KeyTypes,
        Key.GetCells(), PrefixModeLeftBorderInclusive,
        bound.GetCells(), PrefixModeLeftBorderInclusive);
}

bool TKeyRangePartitionKey::IsInside(const TPartitionKeyRange& range) const {
    return (IsUnbounded(range.FromBound) || Compare(*range.FromBound) >= 0)
        && (IsUnbounded(range.ToBound) || Compare(*range.ToBound) < 0);
}

bool TKeyRangePartitionKey::IsStrictlyInside(const TPartitionKeyRange& range) const {
    return (IsUnbounded(range.FromBound) ? !IsAllNull(Key.GetCells()) : Compare(*range.FromBound) > 0)
        && (IsUnbounded(range.ToBound) || Compare(*range.ToBound) < 0);
}

}
