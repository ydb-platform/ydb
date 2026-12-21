#pragma once

#include <util/system/types.h>

namespace NKikimrReplication {
    class TSchemaChange;
}

namespace NKikimr::NReplication {

bool IsValidSchemaChange(const NKikimrReplication::TSchemaChange& schema);
// A worker may replay the barrier after the destination DDL committed.
bool MatchesSchemaTransition(const NKikimrReplication::TSchemaChange& schema, ui64 currentLayout);
bool IsSameSchemaChange(const NKikimrReplication::TSchemaChange& lhs,
    const NKikimrReplication::TSchemaChange& rhs);

}
