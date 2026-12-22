#pragma once

#include <util/stream/fwd.h>

namespace NYql {
struct TKikimrTableMetadata;
}

namespace NKikimr::NKqp {

// A path-independent schema signature for one table. Index tables are described separately.
// Discard the partial signature if the schema is ineligible for plan reuse.
bool TryAppendTableSignature(IOutputStream& out, const NYql::TKikimrTableMetadata& meta);

} // namespace NKikimr::NKqp
