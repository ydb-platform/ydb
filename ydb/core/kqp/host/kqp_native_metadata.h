#pragma once

#include "new_parser/kqp_name_resolver.h"

namespace NYql {
class TKikimrTableDescription;
struct TKikimrTableMetadata;
}

namespace NKikimr::NKqp {

// Copy a loaded provider schema into the immutable native catalog. Recognizing
// an object does not imply support for its provider read or view expansion.
NNewYql::TTableMetadataPtr MakeNativeTableMetadata(
    const NYql::TKikimrTableDescription& table, bool withSystemColumns);

bool IsSameNativeTableMetadata(const NNewYql::TTableMetadata& snapshot,
    const NYql::TKikimrTableMetadata& metadata);

} // namespace NKikimr::NKqp
