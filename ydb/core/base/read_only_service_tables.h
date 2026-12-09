#pragma once

#include <util/generic/strbuf.h>

namespace NKikimr {

// Exact registrations, relative to the metadata root. Ownership by the
// non-public Metadata principal is checked separately by SchemeShard.
// WM tables have a separate check of their fixed paths and schemas.
inline bool IsReadOnlyServiceTablePath(TStringBuf path) {
    return path == "kafka_consumer_groups" || path == "kafka_consumer_members"
        || path == "kafka_transactional_producers" || path == "initialization/migrations";
}

inline bool IsReadOnlyServiceDirectory(TStringBuf path) {
    return path.empty() || path == "initialization" || path == "workload_manager" || path == "workload_manager/pools";
}

} // namespace NKikimr
