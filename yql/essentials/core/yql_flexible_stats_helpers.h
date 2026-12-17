#pragma once

#include <library/cpp/yson/node/node.h>

#include <util/generic/strbuf.h>

namespace NYql::NFlexibleStats {

void InitBlockStats(NYT::TNode& stats);
void ResetBlockStats(NYT::TNode& stats);
void IncrementUnsupportedBlockStatsCounter(NYT::TNode& stats, TStringBuf category, TStringBuf name);

} // namespace NYql::NFlexibleStats
