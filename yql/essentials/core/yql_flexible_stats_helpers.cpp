#include "yql_flexible_stats_helpers.h"

#include <util/system/types.h>

#include <utility>

namespace NYql::NFlexibleStats {

void InitBlockStats(NYT::TNode& stats) {
    auto& unsupported = stats["BlockStats"]["Unsupported"];
    for (const auto* key : {"Callables", "Types"}) {
        auto& counters = unsupported[key];
        if (counters.IsUndefined()) {
            counters = NYT::TNode::CreateMap();
        }
    }
}

void ResetBlockStats(NYT::TNode& stats) {
    if (stats.HasKey("BlockStats")) {
        stats["BlockStats"]["Unsupported"].Clear();
        InitBlockStats(stats);
    }
}

void ResetSimulationBlockStats(NYT::TNode& stats) {
    // The fallback may skip simulation, so only a new simulation should recreate this key.
    stats.AsMap().erase("SimulateUseBlocks");
}

void PreserveBlockStats(NYT::TNode& stats, TMaybe<NYT::TNode>& saved) {
    if (stats.HasKey("BlockStats")) {
        saved = std::exchange(stats["BlockStats"], {});
    } else {
        saved.Clear();
    }
}

void InitBlockStatsForSimulation(NYT::TNode& stats) {
    // Continue counting from previous simulations, leaving Status and Reason in SimulateUseBlocks.
    stats["BlockStats"] = std::exchange(stats["SimulateUseBlocks"]["BlockStats"], NYT::TNode::CreateMap());
    InitBlockStats(stats);
}

void SaveSimulationBlockStats(NYT::TNode& stats) {
    stats["SimulateUseBlocks"]["BlockStats"] = std::move(stats["BlockStats"]);
}

void RestoreBlockStats(NYT::TNode& stats, TMaybe<NYT::TNode>& saved) {
    if (saved) {
        stats["BlockStats"] = std::move(*saved);
        saved.Clear();
    } else {
        stats.AsMap().erase("BlockStats");
    }
}

void IncrementUnsupportedBlockStatsCounter(NYT::TNode& stats, TStringBuf category, TStringBuf name) {
    auto& count = stats["BlockStats"]["Unsupported"][category][name];
    count = count.IsUndefined() ? ui64{1} : count.AsUint64() + 1;
}

void RecordBlockSimulationStatus(NYT::TNode& stats, bool success, TStringBuf reason) {
    auto& simulation = stats["SimulateUseBlocks"];
    if (!success || !simulation.HasKey("Status")) {
        simulation["Status"] = success ? "success" : "fail";
    }
    // A pass can fail without throwing. Keep the first exception even if it comes in a later pass.
    if (!reason.empty() && !simulation.HasKey("Reason")) {
        simulation["Reason"] = reason;
    }
}

} // namespace NYql::NFlexibleStats
