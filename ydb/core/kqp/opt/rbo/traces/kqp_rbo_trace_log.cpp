#include "kqp_rbo_trace_log.h"
#include "kqp_rbo_trace.h"

#include <algorithm>
#include <charconv>
#include <cstring>
#include <util/generic/hash_set.h>
#include <string_view>
#include <utility>

namespace NKikimr::NKqp {

TRBOTraceLog::TRBOTraceLog() = default;
TRBOTraceLog::~TRBOTraceLog() = default;

TTraceBuildState TRBOTraceLog::BuildState(const TInfoUnitRegistry& registry) {
    return TTraceBuildState(OperatorIds, registry, this);
}

void TRBOTraceLog::Configure(TSubmitCallback submit, bool forceTypes) {
    ForceTypes_ = forceTypes;
    OperatorIds.clear();
    PartitioningDecisions.clear();
    PostBuildEnrichers.clear();
    CurrentStage.clear();
    PlanSeries.clear();
    LastPlanKey.clear();
    CurrentTile = nullptr;
    SubmitTraceTile = std::move(submit);
    QueryText_.reset();
}

bool TRBOTraceLog::NeedToLog() const {
    return static_cast<bool>(SubmitTraceTile);
}

void TRBOTraceLog::SetQueryText(std::optional<std::string> queryText) {
    QueryText_ = std::move(queryText);
}

const std::optional<std::string>& TRBOTraceLog::QueryText() const {
    return QueryText_;
}

void TRBOTraceLog::SetStage(std::string name) {
    CurrentStage = std::move(name);
}

optimizer_trace::Tile* TRBOTraceLog::CurrentRuleTile() {
    return CurrentTile;
}

void TRBOTraceLog::SetCurrentRuleTile(optimizer_trace::Tile* tile) {
    if (tile) {
        ClearPostBuildEnrichers();
    }
    CurrentTile = tile;
}

void TRBOTraceLog::AddPostBuildEnricher(TPostBuildEnricher enricher) {
    PostBuildEnrichers.push_back(std::move(enricher));
}

void TRBOTraceLog::ApplyPostBuildEnrichers(optimizer_trace::Tile& tile, const TTraceBuildState& state) {
    for (const auto& enricher : PostBuildEnrichers) {
        enricher(tile, state);
    }
}

void TRBOTraceLog::ClearPostBuildEnrichers() {
    PostBuildEnrichers.clear();
}

// A Map preserves partitioning, but does not store which keys satisfied
// the requirement. Capture the chosen order while the planner still has it.
// Subsequent rewrites can change the input metadata or remove this edge.
void TRBOTraceLog::RecordReuse(TStageEdgeId edge, std::span<const ui32> keys) {
    PartitioningDecisions[edge] = {TPartitioning::EOrigin::Reuse, {keys.begin(), keys.end()}};
}

void TRBOTraceLog::RecordHashChoice(TStageEdgeId edge, bool matchColumnShard) {
    using EOrigin = TPartitioning::EOrigin;
    PartitioningDecisions[edge] = {matchColumnShard ? EOrigin::ColumnShard : EOrigin::Default, {}};
}

const TRBOTraceLog::TPartitioning* TRBOTraceLog::Partitioning(TStageEdgeId edge) const {
    return PartitioningDecisions.FindPtr(edge);
}

void TRBOTraceLog::StartPlan(size_t rootIndex) {
    // Each root owns its own registry, stage edges and optimization history.
    PartitioningDecisions.clear();
    PlanSeries = rootIndex ? "RBO " + std::to_string(rootIndex + 1) : "RBO";
    LastPlanKey.clear();
}

namespace {

// A global pass has no "rule fired" signal. Keep one exact comparison key
// from the previous snapshot, ignoring estimates and inferred metadata.
// Use the same ID spellings as the viewer: each tile has a fresh nonce and
// may assign different dictionary slots to the very same column.
std::string PlanKey(const optimizer_trace::Tile& tile) {
    static const auto decisions = [] {
        const auto fields = MakeHtmlTraceMetadata({}).comparisonFields.value();
        return THashSet<std::string>(fields.begin(), fields.end());
    }();
    const auto& names = tile.bindings;
    auto write = [&](std::string& key, std::string_view text) {
        const auto offset = key.size();
        key.resize(offset + sizeof(size_t));
        while (names) {
            const auto marker = text.find(names->prefix);
            if (marker == text.npos) break;
            key.append(text.substr(0, marker));
            text.remove_prefix(marker + names->prefix.size());
            size_t index = 0;
            const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), index);
            if (error != std::errc{} || end == text.data() + text.size() || *end != ';' || index >= names->rows.size()) {
                // Leave an incomplete token for the writer to validate.
                key += names->prefix;
                break;
            }
            key += names->rows[index][1];
            text.remove_prefix(end - text.data() + 1);
        }
        key.append(text);
        const size_t size = key.size() - offset - sizeof(size_t);
        std::memcpy(key.data() + offset, &size, sizeof(size));
    };
    std::string key;
    auto append = [&](std::string_view text) { write(key, text); };
    auto visit = [&](auto&& self, const optimizer_trace::Node& node) -> void {
        if (node.referenceId) {
            append("ref");
            append(*node.referenceId);
            return;
        }
        append(node.id);
        append(node.op);
        append(node.label);
        for (const auto& field : node.fields) {
            if (decisions.contains(field.key)) {
                append(field.key);
                if (field.members.empty() || !names) {
                    append(field.value);
                } else {
                    // Compare the same comma-separated ID spelling as the
                    // viewer, independent of dictionary order in this tile.
                    std::string ids;
                    for (const auto slot : field.members) {
                        if (!ids.empty()) ids += ", ";
                        ids += names->rows.at(slot)[1];
                    }
                    append(ids);
                }
            }
        }
        append({});
        append(std::to_string(node.children.size()));
        for (const auto& child : node.children) self(self, child);
    };
    visit(visit, std::get<optimizer_trace::Node>(tile.body));
    if (!tile.info) return key;

    // A global pass can regroup operators or rewire a stage without
    // changing the operator tree. Each operator belongs to one stage.
    // Use its smallest member as a stable endpoint, not the stage number.
    // Sort complete records, retaining parallel edges and binding order.
    for (const auto& tab : tile.info->tabs) {
        for (const auto& widget : tab.widgets) {
            const auto* diagram = std::get_if<optimizer_trace::GraphWidget>(&widget.body);
            if (!diagram || diagram->graph.comparisonKey != "Stages") continue;
            const auto& graph = diagram->graph;
            THashMap<std::string, std::string_view> endpoints;
            std::vector<std::string> records;
            records.reserve(graph.nodes.size() + graph.edges.size());
            for (const auto& stage : graph.nodes) {
                std::vector<std::string_view> members;
                for (const auto& target : stage.targets) members.push_back(target.nodeId);
                if (members.empty() && stage.primaryTarget) members.push_back(stage.primaryTarget->nodeId);
                std::sort(members.begin(), members.end());
                endpoints.emplace(stage.id, members.empty() ? std::string_view(stage.id) : members.front());
                auto& row = records.emplace_back();
                write(row, "stage");
                write(row, stage.text);
                for (auto id : members) write(row, id);
            }
            for (const auto& edge : graph.edges) {
                auto& row = records.emplace_back();
                write(row, "edge");
                write(row, endpoints.at(edge.from));
                write(row, endpoints.at(edge.to));
                write(row, edge.label);
                write(row, edge.text);
                for (const auto& target : edge.targets) write(row, target.nodeId);
                if (edge.targets.empty() && edge.primaryTarget) write(row, edge.primaryTarget->nodeId);
            }
            std::sort(records.begin(), records.end());
            for (const auto& record : records) append(record);
        }
    }
    return key;
}

} // anonymous namespace

void TRBOTraceLog::SubmitPlan(optimizer_trace::Tile tile, bool onlyIfChanged) {
    auto key = PlanKey(tile);
    if (onlyIfChanged && LastPlanKey == key) return;
    LastPlanKey = std::move(key);
    tile.series = PlanSeries;
    Submit(std::move(tile));
}

void TRBOTraceLog::Submit(optimizer_trace::Tile tile) {
    if (SubmitTraceTile && !SubmitTraceTile(CurrentStage, std::move(tile))) {
        Configure({});
    }
}

} // namespace NKikimr::NKqp
