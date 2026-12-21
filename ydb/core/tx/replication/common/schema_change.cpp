#include "schema_change.h"
#include "family_settings.h"

#include <contrib/libs/zstd/include/zstd.h>
#include <util/generic/hash_set.h>

#include <ydb/core/protos/replication.pb.h>

namespace NKikimr::NReplication {

using TFamily = NKikimrReplication::TSchemaChange::TFamily;

TColumnSchema GetSourceColumns(const NKikimrReplication::TSchemaChange& schema) {
    TColumnSchema result;
    result.Version = schema.GetSourceSchemaVersion();
    result.PrimaryKey.assign(schema.GetPrimaryKeyColumnNames().begin(), schema.GetPrimaryKeyColumnNames().end());
    result.Columns.reserve(schema.ColumnsSize());
    for (const auto& column : schema.GetColumns()) {
        result.Columns.push_back({column.GetSourceId(), column.GetName(), column.GetType()});
    }
    return result;
}

bool IsValidSchemaChange(const NKikimrReplication::TSchemaChange& schema) {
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

    THashSet<ui32> tags;
    THashSet<TString> columns;
    for (const auto& column : schema.GetColumns()) {
        if (!column.GetName() || !column.GetType() || !columns.insert(column.GetName()).second) {
            return false;
        }

        if (column.HasSourceId() && (!column.GetSourceId() || !tags.insert(column.GetSourceId()).second)) {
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
        if (!columns.contains(key) || !keys.insert(key).second) {
            return false;
        }
    }

    THashSet<TString> indexes;
    for (const auto& index : schema.GetIndexes().GetItems()) {
        if (!index.GetName() || !index.GetType() || !index.IndexColumnsSize() || !indexes.insert(index.GetName()).second) {
            return false;
        }

        THashSet<TString> indexColumns;
        for (const auto& name : index.GetIndexColumns()) {
            if (!columns.contains(name) || !indexColumns.insert(name).second) {
                return false;
            }
        }
        for (const auto& name : index.GetDataColumns()) {
            if (!columns.contains(name) || !indexColumns.insert(name).second) {
                return false;
            }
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


}
