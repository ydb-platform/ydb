#pragma once

#include <util/generic/hash_set.h>
#include <util/generic/string.h>

namespace NKikimrReplication {
    class TSchemaChange;
    class TSchemaChange_TIndex;
}

namespace NKikimr::NReplication {

bool HasFulltextIndexMetadata(const NKikimrReplication::TSchemaChange& schema);
void ClearFulltextIndexMetadata(NKikimrReplication::TSchemaChange& schema);
bool MergeSchemaIndexMetadata(NKikimrReplication::TSchemaChange& into,
    const NKikimrReplication::TSchemaChange& from);

bool IsSameSchemaChange(const NKikimrReplication::TSchemaChange& lhs,
    const NKikimrReplication::TSchemaChange& rhs);

bool IsValidIndexColumns(const NKikimrReplication::TSchemaChange_TIndex& index,
    const THashSet<TString>& tableColumns, const THashSet<TString>& tablePrimaryKeyColumns);

}
