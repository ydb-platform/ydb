#pragma once

#include <util/generic/hash_set.h>
#include <util/generic/string.h>
#include <util/system/types.h>

namespace NKikimrReplication {
    class TSchemaChange;
    class TSchemaChange_TIndex;
}

namespace NKikimr::NReplication {

bool IsValidSchemaChange(const NKikimrReplication::TSchemaChange& schema);
// A worker may replay the barrier after the destination DDL committed.
bool MatchesSchemaTransition(const NKikimrReplication::TSchemaChange& schema, ui64 currentLayout);
bool IsSameSchemaChange(const NKikimrReplication::TSchemaChange& lhs,
    const NKikimrReplication::TSchemaChange& rhs);

bool IsValidIndexColumns(const NKikimrReplication::TSchemaChange_TIndex& index,
    const THashSet<TString>& tableColumns, const THashSet<TString>& tablePrimaryKeyColumns);

}
