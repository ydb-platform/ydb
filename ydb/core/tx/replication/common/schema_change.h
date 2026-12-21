#pragma once

#include "column_mapping/column_mapping.h"

namespace NKikimrReplication {
    class TSchemaChange;
}

namespace NKikimr::NReplication {

TColumnSchema GetSourceColumns(const NKikimrReplication::TSchemaChange& schema);

bool IsValidSchemaChange(const NKikimrReplication::TSchemaChange& schema);

bool IsSameSchemaChange(const NKikimrReplication::TSchemaChange& lhs,
    const NKikimrReplication::TSchemaChange& rhs);

}
