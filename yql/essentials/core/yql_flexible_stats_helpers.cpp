#include "yql_flexible_stats_helpers.h"

#include <util/system/types.h>

namespace NYql::NFlexibleStats {

void InitBlockStats(NYT::TNode& stats) {
    auto& unsupported = stats["BlockStats"]["unsupported"];
    for (const auto* key : {"callables", "types"}) {
        auto& counters = unsupported[key];
        if (counters.IsUndefined()) {
            counters = NYT::TNode::CreateMap();
        }
    }
}

void ResetBlockStats(NYT::TNode& stats) {
    if (stats.HasKey("BlockStats")) {
        stats["BlockStats"]["unsupported"].Clear();
        InitBlockStats(stats);
    }
}

void IncrementUnsupportedBlockStatsCounter(NYT::TNode& stats, TStringBuf category, TStringBuf name) {
    auto& count = stats["BlockStats"]["unsupported"][category][name];
    count = count.IsUndefined() ? ui64{1} : count.AsUint64() + 1;
}

} // namespace NYql::NFlexibleStats
