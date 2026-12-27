#pragma once

#include "public.h"

#include <yt/yt/client/complex_types/check_type_compatibility.h>

namespace NYT::NTableClient {

////////////////////////////////////////////////////////////////////////////////

struct TTableSchemaCompatibilityOptions
{
    NComplexTypes::TTypeCompatibilityOptions TypeCompatibilityOptions;

    bool IgnoreSortOrder = false;
    bool ForbidExtraComputedColumns = true;
    bool IgnoreStableNamesDifference = false;
    bool AllowTimestampColumns = false;
    bool AllowKeyColumnAppend = false;
};

// Validates that values from table with inputSchema also match outputSchema.
//
// Result pair contains following elements:
//   1. Level of compatibility of the given schemas.
//   2. If schemas are fully compatible error is empty otherwise it contains description
//      of incompatibility.
std::pair<ESchemaCompatibility, TError> CheckTableSchemaCompatibility(
    const TTableSchema& inputSchema,
    const TTableSchema& outputSchema,
    TTableSchemaCompatibilityOptions options);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
