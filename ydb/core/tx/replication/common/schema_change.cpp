#include "schema_change.h"

#include <ydb/core/protos/replication.pb.h>

#include <util/generic/algorithm.h>

#include <tuple>

namespace NKikimr::NReplication {

// Older readers discarded index metadata. Its absence says nothing about
// indexes; when both snapshots provide it, compare it along with the schema.
bool IsSameSchemaChange(const NKikimrReplication::TSchemaChange& lhs,
        const NKikimrReplication::TSchemaChange& rhs)
{
    if (lhs.HasIndexes() == rhs.HasIndexes()) {
        return lhs.SerializeAsString() == rhs.SerializeAsString();
    }

    auto left = lhs;
    auto right = rhs;
    left.ClearIndexes();
    right.ClearIndexes();
    return left.SerializeAsString() == right.SerializeAsString();
}

namespace {

template <typename... TLists>
auto AsSets(const TLists&... lists) {
    return std::make_tuple(THashSet<TString>(lists.begin(), lists.end())...);
}

bool CheckValidInput(const THashSet<TString>& onColumns, const THashSet<TString>& coverColumns,
        const NKikimrReplication::TSchemaChange::TIndex& index)
{
    return onColumns.size() == index.IndexColumnsSize()
        && coverColumns.size() == index.DataColumnsSize();
}

bool IsSecondaryIndex(TStringBuf type) {
    return type == "GlobalSync" || type == "GlobalAsync" || type == "GlobalUnique";
}

bool Intersects(const THashSet<TString>& lhs, const THashSet<TString>& rhs) {
    return AnyOf(lhs, [&](const auto& name) { return rhs.contains(name); });
}

bool IsSubset(const THashSet<TString>& subset, const THashSet<TString>& set) {
    return AllOf(subset, [&](const auto& name) { return set.contains(name); });
}

}

bool IsValidIndexColumns(const NKikimrReplication::TSchemaChange::TIndex& index,
        const THashSet<TString>& tableColumns, const THashSet<TString>& tablePrimaryKeyColumns)
{
    const auto [onColumns, coverColumns] = AsSets(index.GetIndexColumns(), index.GetDataColumns());
    if (!CheckValidInput(onColumns, coverColumns, index)) {
        return false;
    }

    if (IsSecondaryIndex(index.GetType()) && Intersects(onColumns, coverColumns)) {
        return false;
    }
    if (Intersects(coverColumns, tablePrimaryKeyColumns)) {
        return false;
    }
    return IsSubset(onColumns, tableColumns) && IsSubset(coverColumns, tableColumns);
}

}
