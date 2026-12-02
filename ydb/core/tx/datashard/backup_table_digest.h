#pragma once

#include <ydb/core/base/table_index.h>
#include <ydb/core/scheme/table_digest/table_digest.h>
#include <ydb/library/yql/providers/pq/common/pq_meta_fields.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NDataShard {

// Match CHECKSUM TABLE's logical projection while retaining the full backup row
inline bool IsExcludedFromBackupDigest(TStringBuf name) {
    if (name.StartsWith("_yql_") || name.StartsWith(NTableIndex::NFulltext::RowIdColumn)) {
        return true;
    }
    static const auto prefixes = NYql::GetAllowedYdbSysColumns(true);
    return AnyOf(prefixes, [name](const auto& prefix) {
        return name.StartsWith(prefix);
    });
}

} // namespace NKikimr::NDataShard
