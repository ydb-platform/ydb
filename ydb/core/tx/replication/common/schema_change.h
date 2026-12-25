#pragma once

#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/system/types.h>

namespace NKikimrReplication {
    class TSchemaChange;
    class TSchemaChange_TIndex;
}

namespace NKikimr::NReplication {

bool IsValidSchemaChange(const NKikimrReplication::TSchemaChange& schema, bool binary);
bool IsSameSchemaChange(const NKikimrReplication::TSchemaChange& lhs,
    const NKikimrReplication::TSchemaChange& rhs);

bool IsValidIndexColumns(const NKikimrReplication::TSchemaChange_TIndex& index,
    const THashSet<TString>& tableColumns, const THashSet<TString>& tablePrimaryKeyColumns);

}
