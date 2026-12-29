#include "kqp_cbo_trace.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_cbo_latency_predictor.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_join_hypergraph.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_cbo.h>
#include <ydb/core/kqp/opt/rbo/traces/kqp_rbo_trace.h>

#include <library/cpp/iterator/zip.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

#include <algorithm>
#include <cstdint>
#include <vector>

namespace NKikimr::NKqp {

namespace {

using TTraceTargets = std::vector<optimizer_trace::Target>;
using TRelationTargetMap = THashMap<TString, TTraceTargets>;

void AppendUniqueTargets(TTraceTargets& dst, const TTraceTargets& src) {
    for (const auto& target : src) {
        const bool exists = std::any_of(dst.begin(), dst.end(), [&](const optimizer_trace::Target& current) {
            return current.kind == target.kind && current.nodeId == target.nodeId;
        });
        if (!exists) {
            dst.push_back(target);
        }
    }
}

struct TCboTargets {
    TTraceTargets All;
    TRelationTargetMap ByRelation;
    THashMap<TString, std::string> DerivedNames;
};

TCboTargets BuildCboTargets(const TTraceBuildState& state, const TVector<TCBOLeaf>& leaves) {
    // The optimizer assigns a unique relation name even to repeated reads
    // of one table. Resolve it before shortening any labels for display.
    TCboTargets targets;
    for (const auto& leaf : leaves) {
        // A non-read boundary of a CBO island has a synthetic relation
        // identifier. Name the operation in the compact drawing, keeping
        // the complete optimizer identity in the tooltip and link map.
        if (leaf.SourceTableName.empty() && leaf.Op && leaf.RelationName.StartsWith("_kqp_rbo_cbo_leaf_")) {
            const std::string kind = leaf.Op->Kind == EOperator::Aggregate ? "Agg" : ToStdString(leaf.Op->GetExplainName());
            targets.DerivedNames.emplace(leaf.RelationName, kind + " " + std::to_string(targets.DerivedNames.size() + 1));
        }
        if (const auto it = state.OperatorTargets.find(leaf.Op.Get()); it != state.OperatorTargets.end()) {
            targets.ByRelation.emplace(leaf.RelationName, it->second);
            AppendUniqueTargets(targets.All, it->second);
        }
    }
    return targets;
}

void AppendRelationTargets(
    TTraceTargets& dst,
    const TRelationTargetMap& relationTargets,
    const TString& relationName)
{
    if (const auto it = relationTargets.find(relationName); it != relationTargets.end()) {
        AppendUniqueTargets(dst, it->second);
    }
}

std::string StripGraphPath(const TString& value) {
    const auto lastSlash = value.rfind('/');
    if (lastSlash == TString::npos) {
        return ToStdString(value);
    }
    return ToStdString(value.substr(lastSlash + 1));
}

template <typename TNodeSet>
std::vector<TString> BuildHypergraphRelationNames(const TJoinHypergraph<TNodeSet>& hypergraph) {
    const auto& nodes = hypergraph.GetNodes();
    std::vector<TString> labels;
    labels.reserve(nodes.size());

    for (size_t nodeId = 0; nodeId < nodes.size(); ++nodeId) {
        if (nodes[nodeId].RelationOptimizerNode) {
            const auto nodeLabels = nodes[nodeId].RelationOptimizerNode->Labels();
            if (!nodeLabels.empty()) {
                labels.push_back(nodeLabels.front());
                continue;
            }
        }

        labels.emplace_back();
    }

    return labels;
}

template <typename TNodeSet>
std::string BuildHypergraphEdgeNote(const typename TJoinHypergraph<TNodeSet>::TEdge& edge,
                                    const TInfoUnitRegistry& registry) {
    std::vector<std::string> lines;
    for (const auto& [left, right] : Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
        lines.push_back(ToStdString(FormatInfoUnit(GetCBOColumnId(left), registry) + " = " +
                                    FormatInfoUnit(GetCBOColumnId(right), registry)));
    }
    if (!edge.IsCommutative) lines.emplace_back("Fixed input order");
    if (edge.LeftAny) lines.emplace_back("ANY left");
    if (edge.RightAny) lines.emplace_back("ANY right");
    return JoinStrings(lines, "\n");
}

template <typename TNodeSet>
std::optional<optimizer_trace::Widget> BuildHypergraphWidget(
    const TJoinHypergraph<TNodeSet>& hypergraph,
    const TCboTargets& targetsByInput, const TInfoUnitRegistry& registry)
{
    const auto relationNames = BuildHypergraphRelationNames(hypergraph);

    optimizer_trace::HypergraphWidget diagram;
    // Keep relation identity independent of its short display name. A side is a
    // set of relations, including any required only by an outer-join constraint.
    for (size_t i = 0; i < relationNames.size(); ++i) {
        const auto& name = relationNames[i];
        const auto id = "rel-" + std::to_string(i);
        const auto* derived = targetsByInput.DerivedNames.FindPtr(name);
        auto& node = diagram.nodes.emplace_back(id, derived ? *derived : name.empty() ? id : StripGraphPath(name));
        if (node.title != ToStdString(name)) node.text = ToStdString(name);
        AppendRelationTargets(node.targets, targetsByInput.ByRelation, name);
        if (!node.targets.empty()) node.primaryTarget = node.targets.front();
    }

    for (const auto& edge : hypergraph.GetEdges()) {
        if (edge.IsReversed) continue;
        auto& link = diagram.edges.emplace_back();
        link.id = "hyperedge-" + std::to_string(diagram.edges.size() - 1);
        link.label = ToStdString(ConvertToJoinString(edge.JoinKind));
        link.text = BuildHypergraphEdgeNote<TNodeSet>(edge, registry);
        auto addSide = [&](const TNodeSet& members, std::vector<std::string>& side) {
            for (size_t i = 0; i < diagram.nodes.size(); ++i) {
                if (!members[i]) continue;
                side.push_back(diagram.nodes[i].id);
                AppendUniqueTargets(link.targets, diagram.nodes[i].targets);
            }
        };
        addSide(edge.Left, link.left);
        addSide(edge.Right, link.right);
        if (!link.targets.empty()) link.primaryTarget = link.targets.front();
    }

    if (!CanDisplayTraceGraph(diagram.nodes.size(), diagram.edges.size())) return std::nullopt;
    return optimizer_trace::Widget(std::move(diagram));
}

std::string FormatSearchOutcome(TJoinSearchTrace::EOutcome outcome) {
    using EOutcome = TJoinSearchTrace::EOutcome;
    switch (outcome) {
        case EOutcome::NotStarted: return "Not started";
        case EOutcome::TooManyRelations: return "Skipped (too many relations)";
        case EOutcome::OverBudget: return "Skipped (prediction exceeded budget)";
        case EOutcome::Fallback: return "Fell back to original join order";
        case EOutcome::Completed: return "Completed";
    }
    Y_UNREACHABLE();
}

optimizer_trace::Widget BuildHypergraphInfo(
    const TJoinSearchTrace& search, const TCboTargets& targets, const TInfoUnitRegistry& registry)
{
    return std::visit([&](const auto& graph) -> optimizer_trace::Widget {
        if (!graph) {
            return optimizer_trace::Widget(optimizer_trace::WarningWidget{
                .title = "Join search", .message = FormatSearchOutcome(search.Outcome)});
        }
        if (auto widget = BuildHypergraphWidget(*graph, targets, registry)) return std::move(*widget);
        return optimizer_trace::Widget(optimizer_trace::TextWidget{"Join hypergraph", ToStdString(graph->String()), false});
    }, search.Hypergraph);
}

template <typename THints>
void AddHintWidget(
    std::vector<optimizer_trace::Widget>& widgets,
    const char* title,
    const THints& hints)
{
    if (hints.empty()) {
        return;
    }

    TStringBuilder content;
    for (size_t i = 0; i < hints.size(); ++i) {
        if (i) {
            content << "\n";
        }
        content << hints[i].StringRepr;
    }
    widgets.emplace_back(optimizer_trace::TextWidget{title, std::string(content.c_str()), false});
}

void AddOptimizerHintsInfo(std::vector<optimizer_trace::Widget>& widgets, const TOptimizerHints& hints) {
    AddHintWidget(widgets, "Join algorithm hints", hints.JoinAlgoHints->Hints);
    AddHintWidget(widgets, "Join order hints", hints.JoinOrderHints->Hints);
    AddHintWidget(widgets, "Cardinality hints", hints.CardinalityHints->Hints);
    AddHintWidget(widgets, "Bytes hints", hints.BytesHints->Hints);
}

// An explicit empty request means reuse. A missing request leaves that
// decision to physical planning, so do not draw an edge for it.
optimizer_trace::Graph BuildShuffleInputs(const IOperator& result, const TVector<TCBOLeaf>& leaves,
                                         const TTraceBuildState& state) {
    using namespace optimizer_trace;
    Graph graph;
    graph.layout = {GraphLayout::Direction::LeftToRight, 56, 18};
    THashSet<const IOperator*> visited;
    // A leaf may itself be the result of a different CBO run.
    for (const auto& leaf : leaves) visited.insert(leaf.Op.Get());
    auto addOperator = [&](const IOperator& op, const std::string& id, const std::string& title) {
        auto& node = graph.nodes.emplace_back(id, title);
        if (const auto* targets = state.OperatorTargets.FindPtr(&op); targets && !targets->empty()) {
            node.primaryTarget = Target::node(targets->front().nodeId);
        }
        return node.primaryTarget;
    };
    auto visit = [&](auto&& self, const IOperator& op) -> void {
        if (!visited.insert(&op).second) return;
        if (op.Kind == EOperator::Join) {
            const auto& join = CastOperator<TOpJoin>(op);
            if (join.HasShuffleRequests()) {
                const auto id = "join-" + std::to_string(graph.nodes.size());
                const auto target = addOperator(join, id, ToStdString(join.JoinKind) + " join");
                for (size_t side = 0; side < 2; ++side) {
                    const auto& request = side ? join.RightShuffleBy : join.LeftShuffleBy;
                    if (!request) continue;
                    const auto& input = *join.GetChild(side);
                    const auto sourceId = id + (side ? "-right" : "-left");
                    const auto source = addOperator(input, sourceId,
                        (side ? "Right · " : "Left · ") + ToStdString(input.GetExplainName()));
                    const auto keys = FormatInfoUnits(request->Items(), state.Registry);
                    auto& edge = graph.edges.emplace_back(sourceId + "-request", sourceId, id,
                        keys.empty() ? "Reuse partitioning" : "Shuffle " + ToStdString(keys));
                    if (source && target) {
                        edge.primaryTarget = *source;
                        edge.targets = {*source, *target};
                    }
                }
            }
        }
        for (const auto* child : op.GetChildren()) self(self, *child);
    };
    visit(visit, result);
    return graph;
}

// The optimizer's column table splits on the first dot. The RBO ID is
// the last component, so the intermediate components belong to the alias.
// Resolve targets from the full alias before applying a display spelling.
struct TShuffleColumn {
    std::string Label;
    std::string Source;
    TTraceTargets Targets;
};

TShuffleColumn ShuffleColumn(const TJoinColumn& column, const TCboTargets& targets,
                             const TInfoUnitRegistry& registry) {
    auto alias = column.RelName;
    TStringBuf attribute = column.AttributeName;
    if (const auto dot = attribute.rfind('.'); dot != TStringBuf::npos) {
        alias += ".";
        alias += attribute.substr(0, dot);
        attribute.Skip(dot + 1);
    }
    TInfoUnitId id;
    TShuffleColumn result;
    result.Label = TryFromString(attribute, id) && id < registry.Size()
        ? ToStdString(FormatInfoUnit(id, registry)) : std::string(attribute);
    const auto* name = targets.DerivedNames.FindPtr(alias);
    result.Source = name ? *name : StripGraphPath(alias);
    AppendRelationTargets(result.Targets, targets.ByRelation, alias);
    return result;
}

using TShuffleView = TOrderingsStateMachine::TDebugView;

void AddOrderingEdges(optimizer_trace::Graph& graph, const auto& edges, const std::string& prefix,
                      const TShuffleView& view, const std::vector<TShuffleColumn>& columns) {
    for (const auto& edge : edges) {
        auto& link = graph.edges.emplace_back(prefix + "edge-" + std::to_string(graph.edges.size()),
            prefix + std::to_string(edge.SrcNodeIdx), prefix + std::to_string(edge.DstNodeIdx));
        if (edge.FdIdx < 0) {
            link.label = "ε";
            continue;
        }
        if (static_cast<size_t>(edge.FdIdx) >= view.ProcessedFDs->size()) {
            link.label = "FD " + std::to_string(edge.FdIdx);
            continue;
        }
        const auto& dependency = view.ProcessedFDs->at(edge.FdIdx);
        auto column = [&](size_t i) {
            if (i >= columns.size()) return std::to_string(i);
            const auto& key = columns[i];
            AppendUniqueTargets(link.targets, key.Targets);
            return key.Label;
        };
        std::vector<std::string> left;
        for (const auto i : dependency.AntecedentItems) left.push_back(column(i));
        link.label = left.empty() ? "∅" : JoinStrings(left);
        link.label += dependency.Type == TFunctionalDependency::EEquivalence ? " = " : " → ";
        link.label += column(dependency.ConsequentItem);
        if (dependency.AlwaysActive) link.text = "Always active";
        if (!link.targets.empty()) link.primaryTarget = link.targets.front();
    }
}

optimizer_trace::Graph BuildOrderingGraph(const TShuffleView& view, const std::vector<TShuffleColumn>& columns) {
    optimizer_trace::Graph graph;
    graph.layout = {optimizer_trace::GraphLayout::Direction::LeftToRight, 56, 18};
    for (const auto& order : view.NFSMNodes) {
        auto& node = graph.nodes.emplace_back("nfsm-" + std::to_string(graph.nodes.size()));
        std::vector<std::string> keys, sources;
        for (size_t i = 0; i < order.Ordering.Items.size(); ++i) {
            const auto index = order.Ordering.Items[i];
            if (index >= columns.size()) {
                keys.push_back(std::to_string(index));
                continue;
            }
            const auto& column = columns[index];
            auto label = column.Label;
            if (i < order.Ordering.Directions.size()) {
                using EDirection = TOrdering::TItem::EDirection;
                const auto direction = order.Ordering.Directions[i];
                if (direction == EDirection::EAscending) label += " ASC";
                if (direction == EDirection::EDescending) label += " DESC";
            }
            keys.push_back(std::move(label));
            if (!column.Source.empty() && std::find(sources.begin(), sources.end(), column.Source) == sources.end()) {
                sources.push_back(column.Source);
            }
            AppendUniqueTargets(node.targets, column.Targets);
        }
        node.title = keys.empty() ? "∅" : JoinStrings(keys);
        node.text = order.IsInteresting ? "Interesting order" : "Intermediate order";
        if (order.InterestingOrderingIdx >= 0) node.text += " " + std::to_string(order.InterestingOrderingIdx);
        if (!sources.empty()) node.text += " · " + JoinStrings(sources);
        if (!node.targets.empty()) node.primaryTarget = node.targets.front();
    }
    AddOrderingEdges(graph, view.NFSMEdges, "nfsm-", view, columns);
    return graph;
}

optimizer_trace::Graph BuildStateGraph(const TShuffleView& view, const std::vector<TShuffleColumn>& columns,
                                        const optimizer_trace::Graph& orders) {
    optimizer_trace::Graph graph;
    graph.layout = orders.layout;
    for (size_t i = 0; i < view.DFSMNodes.size(); ++i) {
        auto& node = graph.nodes.emplace_back("dfsm-" + std::to_string(i), "State " + std::to_string(i));
        std::vector<std::string> lines;
        for (size_t j = 0; j < view.InitStates.size(); ++j) {
            if (view.InitStates[j].StateIdx == i) lines.push_back("Initial order " + std::to_string(j));
        }
        // A state represents a set of orderings. Show their keys directly
        // instead of requiring a second diagram to decode a list of IDs.
        for (const auto index : view.DFSMNodes[i].NFSMNodes) {
            if (index >= orders.nodes.size()) continue;
            const auto& order = orders.nodes[index];
            if (lines.size() < 8) lines.push_back(order.title);
            else if (lines.size() == 8) lines.emplace_back("…");
            AppendUniqueTargets(node.targets, order.targets);
        }
        node.text = JoinStrings(lines, "\n");
        if (!node.targets.empty()) node.primaryTarget = node.targets.front();
    }
    AddOrderingEdges(graph, view.DFSMEdges, "dfsm-", view, columns);
    return graph;
}

optimizer_trace::Widget ShuffleDiagram(optimizer_trace::Graph graph) {
    using namespace optimizer_trace;
    if (CanDisplayTraceGraph(graph.nodes.size(), graph.edges.size())) {
        return Widget(GraphWidget{"", std::move(graph), true, true});
    }
    // Preserve orders and transitions for oversized state machines without
    // asking the browser to lay them out or exceeding the tile budget.
    std::string text;
    constexpr size_t limit = 128 * 1024;
    auto append = [&](const std::string& line) {
        if (text.size() + line.size() + 1 > limit) {
            text += "…";
            return false;
        }
        text += line;
        text += '\n';
        return true;
    };
    for (const auto& node : graph.nodes) {
        auto line = node.id + "  " + node.title;
        if (!node.text.empty()) line += "  " + node.text;
        if (!append(line)) return Widget(TextWidget{"", std::move(text), false});
    }
    for (const auto& edge : graph.edges) {
        if (!append(edge.from + " → " + edge.to + "  " + edge.label)) break;
    }
    return Widget(TextWidget{"", std::move(text), false});
}

void SetTabTargets(optimizer_trace::InfoTab& tab, const TTraceTargets& targets) {
    if (!targets.empty()) {
        tab.targets = targets;
        tab.primaryTarget = targets.front();
    }
}

void AddShuffleInfo(optimizer_trace::Tile& rule, const TCboRunTrace& run, const TVector<TCBOLeaf>& leaves,
                    const TCboTargets& targets, const TTraceBuildState& state,
                    const TSimpleSharedPtr<TOrderingsStateMachine>& fsm) {
    using namespace optimizer_trace;
    std::vector<SwitcherOption> options;
    auto add = [&](const std::string& title, Graph graph) {
        if (graph.nodes.empty()) return;
        options.emplace_back(title).widgets.push_back(ShuffleDiagram(std::move(graph)));
    };
    if (run.Result) add("Inputs", BuildShuffleInputs(*run.Result, leaves, state));
    if (fsm) {
        const auto view = fsm->DebugView();
        if (view.Storage && view.ProcessedFDs) {
            std::vector<TShuffleColumn> columns;
            for (const auto& column : view.Storage->GetColumns()) {
                columns.push_back(ShuffleColumn(column, targets, state.Registry));
            }
            auto orders = BuildOrderingGraph(view, columns);
            add("DFSM", BuildStateGraph(view, columns, orders));
            add("NFSM", std::move(orders));
        }
    }
    if (options.empty()) return;
    auto& tab = TraceTab(rule, "Shuffles");
    SetTabTargets(tab, targets.All);
    if (options.size() == 1) {
        tab.widgets.push_back(std::move(options.front().widgets.front()));
    } else {
        auto first = std::move(options.front());
        options.erase(options.begin());
        tab.widgets.emplace_back(SwitcherWidget{"Partitioning", std::move(first), std::move(options)});
    }
}

optimizer_trace::Widget BuildSearchSummary(const TCboRunTrace& run, const TCBOSettings& settings) {
    const auto& search = run.Search;
    optimizer_trace::TableWidget summary{.title = "Join search"};
    auto& rows = summary.rows;
    rows.emplace_back("Outcome", FormatSearchOutcome(search.Outcome));
    if (!search.Algorithm.empty()) rows.emplace_back("Algorithm", search.Algorithm);
    if (search.PredictedTimeNs) rows.emplace_back("Predicted", FormatTime(*search.PredictedTimeNs));
    if (run.RuntimeNs) rows.emplace_back("Elapsed", FormatTime(*run.RuntimeNs));
    if (search.Outcome == TJoinSearchTrace::EOutcome::OverBudget) {
        rows.emplace_back("Budget", FormatTime(settings.CBOTimeout * 1'000'000ULL));
    }
    if (settings.CBOHardTimeout != UINT32_MAX) {
        rows.emplace_back("Hard timeout", FormatTime(settings.CBOHardTimeout * 1'000'000ULL));
    }
    return optimizer_trace::Widget(std::move(summary));
}

} // anonymous namespace

void AddCboWarning(TRBOContext& ctx, const TString& message) {
    if (auto* tile = ctx.TraceLog.CurrentRuleTile()) {
        TraceTab(*tile, "Joins").widgets.emplace_back(
            optimizer_trace::WarningWidget{.title = "CBO did not run", .message = ToStdString(message)});
    }
}

std::shared_ptr<TCboRunTrace> AddCboRunTrace(
    TRBOContext& ctx,
    const TVector<TCBOLeaf>& leaves,
    const TCBOSettings& settings,
    const TOptimizerHints& hints,
    const TSimpleSharedPtr<TOrderingsStateMachine>& shuffleFsm)
{
    auto* tile = ctx.TraceLog.CurrentRuleTile();
    if (!tile) return {};

    auto run = std::make_shared<TCboRunTrace>();
    // Keep this tab first, but build its widgets only once, after search and
    // after the rebuilt plan has supplied the operator targets.
    TraceTab(*tile, "Joins");
    ctx.TraceLog.AddPostBuildEnricher([
        leaves,
        settings,
        hints,
        shuffleFsm,
        run
    ](optimizer_trace::Tile& rule, const TTraceBuildState& state) {
        const auto targets = BuildCboTargets(state, leaves);
        auto& joins = TraceTab(rule, "Joins");
        SetTabTargets(joins, targets.All);
        joins.widgets.push_back(BuildHypergraphInfo(run->Search, targets, state.Registry));

        auto& search = TraceTab(rule, "Search");
        SetTabTargets(search, targets.All);
        search.widgets.push_back(BuildSearchSummary(*run, settings));
        AddOptimizerHintsInfo(search.widgets, hints);

        AddShuffleInfo(rule, *run, leaves, targets, state, shuffleFsm);
    });

    return run;
}

} // namespace NKikimr::NKqp
