#include "schema_change.h"

#include <ydb/core/protos/replication.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/generic/algorithm.h>

#include <tuple>

namespace NKikimr::NReplication {

bool HasFulltextIndexMetadata(const NKikimrReplication::TSchemaChange& schema) {
    for (const auto& index : schema.GetIndexes().GetItems()) {
        if (index.HasFulltextSettings() || index.HasUseRowIdAsDocId()) {
            return true;
        }
    }
    return false;
}

void ClearFulltextIndexMetadata(NKikimrReplication::TSchemaChange& schema) {
    if (schema.HasIndexes()) {
        for (auto& index : *schema.MutableIndexes()->MutableItems()) {
            index.ClearFulltextSettings();
            index.ClearUseRowIdAsDocId();
        }
    }
}

// Call only after comparing the two reports. Their index entries then match in order.
bool MergeSchemaIndexMetadata(NKikimrReplication::TSchemaChange& into,
        const NKikimrReplication::TSchemaChange& from)
{
    if (!from.HasIndexes()) {
        return false;
    }
    if (!into.HasIndexes()) {
        into.MutableIndexes()->CopyFrom(from.GetIndexes());
        return true;
    }

    bool changed = false;
    for (ui32 i = 0; i < from.GetIndexes().ItemsSize(); ++i) {
        const auto& incoming = from.GetIndexes().GetItems(i);
        auto& index = *into.MutableIndexes()->MutableItems(i);
        if (incoming.HasFulltextSettings() && !index.HasFulltextSettings()) {
            index.MutableFulltextSettings()->CopyFrom(incoming.GetFulltextSettings());
            changed = true;
        }
        if (incoming.HasUseRowIdAsDocId() && !index.HasUseRowIdAsDocId()) {
            index.SetUseRowIdAsDocId(incoming.GetUseRowIdAsDocId());
            changed = true;
        }
    }
    return changed;
}

bool IsSameSchemaChange(const NKikimrReplication::TSchemaChange& lhs,
        const NKikimrReplication::TSchemaChange& rhs)
{
    if (lhs.SerializeAsString() == rhs.SerializeAsString()) {
        return true;
    }

    auto left = lhs;
    auto right = rhs;
    if (left.HasIndexes() != right.HasIndexes()) {
        left.ClearIndexes();
        right.ClearIndexes();
    } else if (left.GetIndexes().ItemsSize() == right.GetIndexes().ItemsSize()) {
        for (ui32 i = 0; i < left.GetIndexes().ItemsSize(); ++i) {
            auto* leftIndex = left.MutableIndexes()->MutableItems(i);
            auto* rightIndex = right.MutableIndexes()->MutableItems(i);
            if (!leftIndex->HasFulltextSettings() || !rightIndex->HasFulltextSettings()) {
                leftIndex->ClearFulltextSettings();
                rightIndex->ClearFulltextSettings();
            }
            if (!leftIndex->HasUseRowIdAsDocId() || !rightIndex->HasUseRowIdAsDocId()) {
                leftIndex->ClearUseRowIdAsDocId();
                rightIndex->ClearUseRowIdAsDocId();
            }
        }
    }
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
