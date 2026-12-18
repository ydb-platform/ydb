#pragma once

#include <library/cpp/yson/node/node.h>

#include <util/generic/maybe.h>
#include <util/generic/strbuf.h>

namespace NYql::NFlexibleStats {

void InitBlockStats(NYT::TNode& stats);
void ResetBlockStats(NYT::TNode& stats);
void ResetSimulationBlockStats(NYT::TNode& stats);
void PreserveBlockStats(NYT::TNode& stats, TMaybe<NYT::TNode>& saved);
void InitBlockStatsForSimulation(NYT::TNode& stats);
void SaveSimulationBlockStats(NYT::TNode& stats);
void RestoreBlockStats(NYT::TNode& stats, TMaybe<NYT::TNode>& saved);
void IncrementUnsupportedBlockStatsCounter(NYT::TNode& stats, TStringBuf category, TStringBuf name);
void RecordBlockSimulationStatus(NYT::TNode& stats, bool success, TStringBuf reason = {});

} // namespace NYql::NFlexibleStats
