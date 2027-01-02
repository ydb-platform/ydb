#include "kqp_rbo_trace_log.h"
#include "kqp_rbo_trace.h"

#include <algorithm>
#include <charconv>
#include <cstring>
#include <util/generic/hash_set.h>
#include <yql/essentials/utils/log/log.h>
#include <string_view>
#include <utility>

namespace NKikimr::NKqp {

struct TRBOTraceLog::TSession {
    TSubmitCallback Submit;
    bool ForceTypes = false;
    std::string QueryText;
    std::string Stage;
    std::string Series;
    std::string LastPlanKey;
    TTraceOperatorIds OperatorIds;
    THashMap<TStageEdgeId, TPartitioning> Partitioning;
    std::optional<optimizer_trace::Tile> Rule;
    std::vector<TPostBuildEnricher> Enrichers;
};

TRBOTraceLog::TRBOTraceLog() = default;
TRBOTraceLog::~TRBOTraceLog() = default;

void TRBOTraceLog::Configure(TSubmitCallback submit, bool forceTypes) {
    Active.reset();
    if (submit) {
        Active = std::make_unique<TSession>();
        Active->Submit = std::move(submit);
        Active->ForceTypes = forceTypes;
    }
}

void TRBOTraceLog::CaptureFailed() {
    // Diagnostic exceptions can include SQL or literal values. Do not copy
    // them into ordinary server logs.
    Active.reset();
    YQL_CLOG(WARN, CoreDq) << "Stopped recording RBO trace while formatting a snapshot";
}

bool TRBOTraceLog::ForceTypes() const {
    return Active && Active->ForceTypes;
}

void TRBOTraceLog::SetQueryText(std::string queryText) {
    if (Active) Active->QueryText = std::move(queryText);
}

std::string TRBOTraceLog::TakeQueryText() {
    return Active ? std::exchange(Active->QueryText, {}) : std::string{};
}

void TRBOTraceLog::SetStage(TStringBuf name) {
    if (Active) Active->Stage.assign(name.data(), name.size());
}

TTraceBuildState TRBOTraceLog::BuildState(const TInfoUnitRegistry& registry) {
    Y_ENSURE(Active, "Creating a trace snapshot without an active writer");
    return TTraceBuildState(Active->OperatorIds, registry, this);
}

void TRBOTraceLog::BeginRule(TStringBuf title) {
    Capture([&] {
        Active->Rule = optimizer_trace::Tile::text(std::string(title.data(), title.size()), {});
    });
}

void TRBOTraceLog::EndRule() {
    if (!Active) return;
    Active->Rule.reset();
    Active->Enrichers.clear();
}

optimizer_trace::Tile* TRBOTraceLog::CurrentRuleTile() {
    return Active && Active->Rule ? &*Active->Rule : nullptr;
}

void TRBOTraceLog::AddPostBuildEnricher(TPostBuildEnricher enricher) {
    if (CurrentRuleTile()) Active->Enrichers.push_back(std::move(enricher));
}

void TRBOTraceLog::ApplyPostBuildEnrichers(optimizer_trace::Tile& tile, TTraceBuildState& state) {
    for (const auto& enricher : Active->Enrichers) {
        enricher(tile, state);
    }
}

void TRBOTraceLog::RecordReuse(TStageEdgeId edge, std::span<const ui32> keys) {
    Capture([&] {
        Active->Partitioning[edge] = {TPartitioning::EOrigin::Reuse, {keys.begin(), keys.end()}};
    });
}

void TRBOTraceLog::RecordHashChoice(TStageEdgeId edge, bool matchColumnShard) {
    Capture([&] {
        using EOrigin = TPartitioning::EOrigin;
        Active->Partitioning[edge] = {matchColumnShard ? EOrigin::ColumnShard : EOrigin::Default, {}};
    });
}

const TRBOTraceLog::TPartitioning* TRBOTraceLog::Partitioning(TStageEdgeId edge) const {
    return Active ? Active->Partitioning.FindPtr(edge) : nullptr;
}

void TRBOTraceLog::StartPlan(size_t rootIndex) {
    if (!Active) return;
    // Each root owns its own registry, stage edges and optimization history.
    Active->OperatorIds.Visible.clear();
    Active->Partitioning.clear();
    Active->Series = rootIndex ? "RBO " + std::to_string(rootIndex + 1) : "RBO";
    Active->LastPlanKey.clear();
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
    if (!Active) return;
    auto key = PlanKey(tile);
    if (onlyIfChanged && Active->LastPlanKey == key) return;
    Active->LastPlanKey = std::move(key);
    tile.series = Active->Series;
    Submit(std::move(tile));
}

void TRBOTraceLog::Submit(optimizer_trace::Tile tile) {
    Capture([&] {
        if (!Active->Submit(Active->Stage, std::move(tile))) Active.reset();
    });
}

} // namespace NKikimr::NKqp
