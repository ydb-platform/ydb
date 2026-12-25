#include "schema_change.h"
#include "family_settings.h"

#include <contrib/libs/zstd/include/zstd.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <ydb/core/protos/replication.pb.h>

#include <util/generic/algorithm.h>

#include <tuple>

namespace NKikimr::NReplication {

using TFamily = NKikimrReplication::TSchemaChange::TFamily;

bool IsValidSchemaChange(const NKikimrReplication::TSchemaChange& schema, bool binary) {
    if (!schema.HasVersion() || !schema.GetSourceSchemaVersion()) {
        return false;
    }

    if (!schema.ColumnsSize() || !schema.PrimaryKeyColumnNamesSize()) {
        return false;
    }

    THashSet<TString> families;
    if (schema.FamiliesSize()) {
        for (const auto& family : schema.GetFamilies()) {
            if (!family.GetName() || !families.insert(family.GetName()).second) {
                return false;
            }

            if (!IsValidCompression(family.GetCompression()) || !IsValidCacheMode(family.GetCacheMode())) {
                return false;
            }

            if (family.HasCompressionLevel()) {
                if (family.GetCompression() != TFamily::COMPRESSION_ZSTD) {
                    return false;
                }
                if (family.GetCompressionLevel() > static_cast<ui32>(ZSTD_maxCLevel())) {
                    return false;
                }
            }

            if (family.HasMedia() && family.GetMedia().empty()) {
                return false;
            }
        }

        if (!families.contains(DefaultFamilyName)) {
            return false;
        }
    }

    if (binary && (!schema.HasIndexes() || families.empty())) {
        return false;
    }

    THashSet<ui32> ids;
    THashSet<TString> columns;
    for (const auto& column : schema.GetColumns()) {
        if (column.HasId() != binary || column.HasNotNull() != binary) {
            return false;
        }
        if (column.HasId() && (!column.GetId() || column.GetId() >= TKeyDesc::EColumnIdSystemStart
                || !ids.insert(column.GetId()).second)) {
            return false;
        }
        if (!column.GetName() || !column.GetType() || !columns.insert(column.GetName()).second) {
            return false;
        }

        if (schema.FamiliesSize() && !families.contains(column.GetFamily())) {
            return false;
        }

        if (!schema.FamiliesSize() && column.HasFamily()) {
            return false;
        }
    }

    THashSet<TString> keys;
    for (const auto& key : schema.GetPrimaryKeyColumnNames()) {
        if (!columns.contains(key) || (!keys.insert(key).second && binary)) {
            return false;
        }
    }

    THashSet<TString> indexes;
    for (const auto& index : schema.GetIndexes().GetItems()) {
        if (!index.GetName() || !index.GetType() || !index.IndexColumnsSize() || !indexes.insert(index.GetName()).second) {
            return false;
        }

        if (!IsValidIndexColumns(index, columns, keys)) {
            return false;
        }
    }

    return true;
}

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
