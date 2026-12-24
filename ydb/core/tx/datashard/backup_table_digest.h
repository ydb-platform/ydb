#pragma once

#include <ydb/core/base/table_index.h>
#include <ydb/core/scheme/table_digest/table_digest.h>
#include <ydb/library/yql/providers/pq/common/pq_meta_fields.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NDataShard {

// Match CHECKSUM TABLE's logical projection while retaining the full backup row
inline bool IsExcludedFromBackupDigest(TStringBuf name) {
    if (name == NTableIndex::NFulltext::RowIdColumn) {
        return false;
    }
    if (name.StartsWith("_yql_") || name.StartsWith(NTableIndex::NFulltext::RowIdColumn)) {
        return true;
    }
    static const auto prefixes = NYql::GetAllowedYdbSysColumns(true);
    return AnyOf(prefixes, [name](const auto& prefix) {
        return name.StartsWith(prefix);
    });
}

template <typename TGetColumn>
std::unique_ptr<NTableDigest::TAccumulator> MakeBackupDataDigest(
    const TVector<ui32>& columnIds,
    TGetColumn&& getColumn,
    NYql::NDigest::EAlgorithm algorithm = NYql::NDigest::EAlgorithm::CityHash64)
{
    TVector<NTableDigest::TColumn> columns;
    columns.reserve(columnIds.size());
    for (ui32 id : columnIds) {
        const auto& column = getColumn(id);
        columns.push_back(
            { column.Name, column.Type, !column.NotNull, IsExcludedFromBackupDigest(column.Name) });
    }
    return std::make_unique<NTableDigest::TAccumulator>(std::move(columns), algorithm);
}

} // namespace NKikimr::NDataShard
