#include "../explain/kqp_explain_context.h"
#include "../explain/kqp_explain_format.h"
#include "../explain/kqp_read_ranges_explain.h"
#include "kqp_rbo_trace.h"
#include "kqp_rbo_yql_ast_trace.h"

#include <yql/essentials/ast/yql_type_string.h>

#include <algorithm>
#include <charconv>
#include <optional>

#include <util/digest/city.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/vector.h>

namespace NKikimr::NKqp {
namespace {

TString FormatSortElements(const TSortIUs& columns, const TInfoUnitRegistry& registry) {
    TStringBuilder result;
    TStringBuf separator;
    for (const auto& [id, order] : columns.Items()) {
        result << separator << FormatInfoUnit(id, registry) << (order.Ascending ? " asc " : " desc ")
               << (order.NullsFirst ? "nulls first" : "nulls last");
        separator = ", ";
    }
    return result;
}

std::string FormatEstimate(double value) {
    char buffer[48];
    const auto [end, error] = std::to_chars(buffer, buffer + sizeof(buffer), value, std::chars_format::general, 6);
    return error == std::errc{} ? std::string(buffer, end) : std::string();
}

// Keep the ordered summary searchable for every field. The output schema
// is the single place for inspecting types, including on wide plans.
template <class TRange>
void AddInfoUnitField(optimizer_trace::Node& node, const char* key,
                      const TRange& units, TTraceBuildState& state) {
    if (units.begin() == units.end()) return;
    auto& field = node.fields.emplace_back(key);
    field.describeMembers = false;
    if constexpr (requires { units.Size(); }) field.members.reserve(units.Size());
    else field.members.reserve(units.size());
    for (const auto id : units) field.members.push_back(state.BindName(id).Slot);
}

std::string FormatStatisticsType(EStatisticsType type) {
    switch (type) {
        case NKikimr::NKqp::BaseTable: return "BaseTable";
        case NKikimr::NKqp::FilteredFactTable: return "FilteredFactTable";
        case NKikimr::NKqp::ManyManyJoin: return "ManyManyJoin";
        case NKikimr::NKqp::Constant: return "Constant";
        default: return "Unknown";
    }
}

std::string FormatStorageType(EStorageType storageType) {
    switch (storageType) {
        case NKikimr::NKqp::RowStorage: return "Row";
        case NKikimr::NKqp::ColumnStorage: return "Column";
        case NKikimr::NKqp::NA: return "N/A";
        default: return "Unknown";
    }
}

std::string FormatStorageType(NYql::EStorageType storageType) {
    switch (storageType) {
        case NYql::RowStorage: return "Row";
        case NYql::ColumnStorage: return "Column";
        case NYql::NA: return "N/A";
        default: return "Unknown";
    }
}

std::string FormatLogicalCardinality(ELogicalCardinality cardinality) {
    switch (cardinality) {
        case ZeroOrMore: return "ZeroOrMore";
        case Zero: return "Zero";
        case ZeroOrOne: return "ZeroOrOne";
        case One: return "One";
        case OneOrMore: return "OneOrMore";
    }
    return "Unknown";
}

std::string FormatOrderEnforcerAction(EOrderEnforcerAction action) {
    switch (action) {
        case REQUIRE: return "REQUIRE";
        case MAINTAIN: return "MAINTAIN";
    }
    return "Unknown";
}

std::string FormatOrderEnforcerReason(EOrderEnforcerReason reason) {
    switch (reason) {
        case USER: return "USER";
        case INTERNAL: return "INTERNAL";
    }
    return "Unknown";
}

std::vector<std::pair<std::string, std::string>> BuildOrderEnforcerRows(const TOrderEnforcer& enforcer, const TInfoUnitRegistry& registry) {
    std::vector<std::pair<std::string, std::string>> rows = {
        {"Action", FormatOrderEnforcerAction(enforcer.Action)},
        {"Reason", FormatOrderEnforcerReason(enforcer.Reason)}
    };
    if (!enforcer.SortElements.Items().empty()) {
        rows.emplace_back("Sort", ToStdString(FormatSortElements(enforcer.SortElements, registry)));
    }
    return rows;
}

optimizer_trace::Widget BuildColumnValueTable(
    const std::string& title,
    const std::vector<std::pair<std::string, std::string>>& rows)
{
    return optimizer_trace::Widget(optimizer_trace::TableWidget{title, rows, false, true});
}

std::string FormatOrderEnforcer(const TOrderEnforcer& enforcer, const TInfoUnitRegistry& registry) {
    std::vector<std::string> parts = {
        FormatOrderEnforcerAction(enforcer.Action)
    };
    if (!enforcer.SortElements.Items().empty()) {
        parts.push_back(ToStdString(FormatSortElements(enforcer.SortElements, registry)));
    }
    return JoinStrings(parts);
}

void AddShuffleDecisionField(optimizer_trace::Node& node, const char* key,
                             const std::optional<TOrderedIUs<>>& shuffleBy,
                             TTraceBuildState& state) {
    if (!shuffleBy) return;
    if (shuffleBy->Items().empty()) node.fields.emplace_back(key, "reuse partitioning");
    else AddInfoUnitField(node, key, shuffleBy->Items(), state);
}

std::string FormatSubplanType(ESubplanType type) {
    switch (type) {
        case EXPR: return "EXPR";
        case IN_SUBPLAN: return "IN_SUBPLAN";
        case EXISTS: return "EXISTS";
    }
    return "Unknown";
}

std::string FormatLineageSource(const TColumnLineageEntry& entry) {
    return ToStdString(TStringBuilder()
        << "/" << entry.GetRawAlias()
        << "#" << entry.Relation
        << "/" << entry.ColumnName);
}

// A column commonly passes through several operators in one snapshot.
// Keep its origin and current type together. Outer joins can change a type
// even when the column id is unchanged. Nothing is cached across rewrites.
class TPlanFormatter {
    struct TColumn {
        TString Member;
        size_t Slot = 0;
        std::string Origin;
        const TStructExprType* Row = nullptr;
        const TTypeAnnotationNode* Type = nullptr;
    };

public:
    explicit TPlanFormatter(bool enableCompilerOptimizations)
        : Explain(enableCompilerOptimizations)
    {}

    void AddOutputColumns(optimizer_trace::Node& node, const TUnorderedIUs& units,
                          const TPlanProps& props, const IOperator& op, TTraceBuildState& state) {
        if (units.Empty()) return;
        const TStructExprType* row = nullptr;
        if (op.Type && op.Type->GetKind() == ETypeAnnotationKind::List) {
            const auto* item = op.Type->Cast<TListExprType>()->GetItemType();
            if (item && item->GetKind() == ETypeAnnotationKind::Struct) row = item->Cast<TStructExprType>();
        }

        // Inspect each input schema once, even on a wide projection.
        TUnorderedIUs inputs;
        for (auto* child : op.GetChildren()) inputs.UnionWith(child->GetOutputIUs());
        auto& members = node.fields.emplace_back("OutputColumns").members;
        members.reserve(units.Size());
        auto& names = *state.Bindings;
        for (const auto id : units) {
            auto [it, inserted] = Columns.try_emplace(id);
            auto& column = it->second;
            if (inserted) {
                column.Member = ::ToString(id);
                column.Slot = state.BindName(id).Slot;
                if (const auto* entry = props.ColumnLineage.Find(id)) column.Origin = FormatLineageSource(*entry);
            }
            const auto* type = row == column.Row ? column.Type : row ? row->FindItemType(column.Member) : nullptr;
            column.Row = row;
            if (inserted || column.Type != type) {
                if (!inserted) {
                    // Preserve the type already recorded on a different operator.
                    names.rows.push_back(names.rows[column.Slot]);
                    column.Slot = names.rows.size() - 1;
                    names.descriptions.emplace_back();
                }
                column.Type = type;
                auto& description = names.descriptions[column.Slot];
                if (type) description = TypeName(type);
                if (!column.Origin.empty()) {
                    if (type) description += " · ";
                    description += column.Origin;
                }
            }
            // The first operator to produce an IU defines it. A pass-through,
            // including an outer join changing nullability, is still a use.
            if (!inputs.Contains(id)) {
                state.Define(id, node.id, type ? TypeName(type) : std::string{});
            }
            members.push_back(column.Slot);
        }
    }

    TExplainContext Explain;

private:
    const std::string& TypeName(const TTypeAnnotationNode* type) {
        auto [it, inserted] = Types.try_emplace(type);
        if (inserted) it->second = ToStdString(FormatType(type));
        return it->second;
    }

    THashMap<const TTypeAnnotationNode*, std::string> Types;
    THashMap<TInfoUnitId, TColumn> Columns;
};

std::vector<const TStageEdge*> CollectStageEdges(const TStageGraph& graph) {
    std::vector<const TStageEdge*> edges(graph.Edges().begin(), graph.Edges().end());
    std::sort(edges.begin(), edges.end(), [](const TStageEdge* lhs, const TStageEdge* rhs) {
        return std::tuple(lhs->Producer().Id(), lhs->Consumer().Id(), lhs->Id())
            < std::tuple(rhs->Producer().Id(), rhs->Consumer().Id(), rhs->Id());
    });
    return edges;
}

std::string StageMode(const TStage& stage) {
    std::vector<std::string> details;
    if (stage.IsSource()) details.push_back(FormatStorageType(stage.StorageType()));
    if (stage.IsSingleKeyRead()) details.emplace_back("single key");
    if (stage.IsFusedRead()) details.emplace_back("fused read");
    if (stage.IsSink()) details.emplace_back("sink");
    return JoinStrings(details, " · ");
}

struct TConnectionDisplay {
    std::string Details;
    std::string Hash;
    std::string HashNote;
    std::string Tooltip() const {
        if (Hash.empty()) return Details;
        return Details.empty() ? Hash : Details + " · " + Hash;
    }
};

// The edge owns the final physical decisions. Never recover them by
// walking stages in allocation order or guessing from output statistics.
TConnectionDisplay DescribeConnection(const TStageEdge& edge, const TTraceBuildState& state) {
    const auto& connection = edge.Connection();
    const auto& registry = state.Registry;
    TConnectionDisplay result;
    using EOrigin = TRBOTraceLog::TPartitioning::EOrigin;
    const auto* choice = state.Log ? state.Log->Partitioning(edge.Id()) : nullptr;
    std::vector<std::string> details;
    if (edge.Producer().OutputCount() > 1 || edge.OutputIndex() != 0) {
        details.emplace_back("output " + std::to_string(edge.OutputIndex()));
    }
    if (const auto* shuffle = dynamic_cast<const TShuffleConnection*>(&connection)) {
        if (!shuffle->Keys.Items().empty()) details.push_back(ToStdString(FormatInfoUnits(shuffle->Keys.Items(), registry)));
        if (shuffle->UseSpilling) details.emplace_back("spill");
        if (shuffle->HashFuncType) {
            result.Hash = ToStdString(::ToString(*shuffle->HashFuncType));
            if (choice && choice->Origin == EOrigin::ColumnShard) result.HashNote = "Matches ColumnShard partitioning";
            if (choice && choice->Origin == EOrigin::Default) result.HashNote = "Default shuffle hash";
        }
    } else if (const auto* streams = dynamic_cast<const TUnionAllConnection*>(&connection)) {
        if (streams->IsParallel()) details.emplace_back("parallel");
    } else if (const auto* lookup = dynamic_cast<const TStreamLookupConnection*>(&connection)) {
        if (lookup->MaterializeKeys) details.emplace_back("materialize keys");
    } else if (const auto* merge = dynamic_cast<const TMergeConnection*>(&connection)) {
        if (!merge->Order.Items().empty()) details.push_back(ToStdString(FormatSortElements(merge->Order, registry)));
    } else if (choice && choice->Origin == EOrigin::Reuse && dynamic_cast<const TMapConnection*>(&connection)) {
        details.push_back(choice->Keys.empty() ? "reuse" : "reuse " + ToStdString(FormatInfoUnits(choice->Keys, registry)));
    }
    result.Details = JoinStrings(details, " · ");
    return result;
}

optimizer_trace::Widget BuildStageGraphWidget(const TStageGraph& graph, const TTraceBuildState& state) {
    optimizer_trace::Graph stageGraph;
    stageGraph.comparisonKey = "Stages";
    stageGraph.layout = {optimizer_trace::GraphLayout::Direction::LeftToRight, 36, 14};

    for (const auto* stage : graph.Stages()) {
        const auto stageId = stage->Id();
        auto& graphNode = stageGraph.nodes.emplace_back(std::to_string(stageId), "S" + std::to_string(stageId));
        // Display numbers are local to a compilation. The description
        // and the bound operators are the comparable part of a stage.
        graphNode.text = StageMode(*stage);
        if (const auto* sources = state.StageSources.FindPtr(stageId)) {
            if (!graphNode.text.empty()) graphNode.text += " · ";
            graphNode.text += JoinStrings(*sources);
        }

        const auto targetIt = state.StageTargets.find(stageId);
        if (targetIt != state.StageTargets.end() && !targetIt->second.empty()) {
            graphNode.targets = targetIt->second;
            graphNode.primaryTarget = targetIt->second.front();
        }
    }

    for (const auto* edge : CollectStageEdges(graph)) {
        auto& graphEdge = stageGraph.edges.emplace_back();
        graphEdge.from = std::to_string(edge->Producer().Id());
        graphEdge.to = std::to_string(edge->Consumer().Id());
        graphEdge.id = graphEdge.from + "-" + graphEdge.to + "-" + std::to_string(static_cast<ui32>(edge->Id()));
        graphEdge.label = ToStdString(edge->Connection().Type);
        if (const auto* binding = state.Exchanges.FindPtr(edge->Id())) {
            graphEdge.text = binding->Text;
            graphEdge.targets = binding->Targets;
            graphEdge.primaryTarget = graphEdge.targets.front();
        } else {
            graphEdge.text = DescribeConnection(*edge, state).Tooltip();
        }
    }

    return optimizer_trace::Widget(optimizer_trace::GraphWidget{"", std::move(stageGraph), false, true});
}

} // anonymous namespace

optimizer_trace::InfoTab& TraceTab(optimizer_trace::Tile& tile, const std::string& title) {
    auto& panel = tile.info ? *tile.info : tile.info.emplace();
    for (auto& tab : panel.tabs) {
        if (tab.title == title) {
            return tab;
        }
    }
    return panel.tabs.emplace_back(title);
}

void AddPlanWidgets(optimizer_trace::Tile& tile, const TOpRoot& root, const TTraceBuildState& state) {
    const auto& graph = root.PlanProps.StageGraph;
    if (graph.Stages().size() > 1 && CanDisplayTraceGraph(graph.Stages().size(), graph.Edges().size())) {
        TraceTab(tile, "Stages").widgets.push_back(BuildStageGraphWidget(graph, state));
    }
}

namespace {

// Snapshot labels are also comparison inputs. Keep predicates, conditions
// and projection bindings in the label even if the inspector is closed.
TString FormatReadLabel(TOpRead& read, const TInfoUnitRegistry& registry, TExplainContext& explain) {
    TStringBuilder label;
    label << "Read ";
    if (read.TableCallable) {
        const auto path = NYql::NNodes::TKqpTable(read.TableCallable).Path().StringValue();
        const auto slash = path.rfind('/');
        const auto table = slash == TString::npos ? path : path.substr(slash + 1);
        label << (path.StartsWith("/Root/") ? path.substr(6) : path);
        if (!read.Alias.empty() && read.Alias != table) label << " AS " << NExplain::QuoteIdentifier(read.Alias);
    } else {
        label << read.Alias;
    }
    if (read.HasRanges()) {
        const auto& range = *read.RangeInfo;
        const auto description = NOpt::DescribeReadRanges(range.LiteralRange, range.ComputeNode,
            range.KeyColumns, range.ExpectedMaxRanges, &explain);
        if (description.Ranges) {
            label << " RANGE " << (description.Ranges->empty() ? TString("∅") : JoinSeq(", ", *description.Ranges));
        } else if (description.Expression) {
            label << " RANGE " << *description.Expression;
        }
    }
    if (read.OriginalPredicate && !read.HasRanges()) {
        label << " WHERE " << explain.FormatExpression(*read.OriginalPredicate, registry, TExplainContext::EExpressionUse::Predicate);
    }
    if (read.OlapFilterLambda) {
        const auto computed = read.GetComputedColumns();
        if (!computed.Empty()) label << " COMPUTE " << FormatInfoUnits(computed, registry);
    }
    if (read.SortDir != ESortDir::None) {
        label << (read.SortDir == ESortDir::Asc ? " ASC" : " DESC");
    } else if (read.RequireSortedRead) {
        label << " SORTED";
    }
    if (read.Limit) label << " LIMIT " << explain.FormatScalar(read.Limit);
    if (!read.GetSourceColumns().Empty()) label << " [" << FormatInfoUnits(read.GetSourceColumns(), registry) << "]";
    return label;
}

TString JoinAlgorithmLabel(const TOpJoin& join) {
    if (!join.Props.JoinAlgo || *join.Props.JoinAlgo == EJoinAlgoType::Undefined) {
        return {};
    }
    // Stage assignment chooses the implementation after the strategy.
    if (!join.Props.UseBlockHashJoin.has_value()) {
        return GetJoinAlgoName(*join.Props.JoinAlgo);
    }
    // BuildPhysicalOp handles row-oriented cross joins before the ordinary
    // hash join builder. The algorithm enum alone would say Grace here.
    if (join.JoinKind == "Cross" && !*join.Props.UseBlockHashJoin) {
        return "FlatMap";
    }
    return GetExplainJoinAlgoName(join.Props);
}

// Only the overview uses the abbreviated notation. Keep the table, join
// kind, implementation and any pushed predicate available in the full label.
TString GraphOverviewLabel(IOperator& op) {
    if (op.Kind == EOperator::Source) {
        const auto& read = CastOperator<TOpRead>(op);
        TString table = read.Alias;
        if (table.empty() && read.TableCallable) {
            const auto path = NYql::NNodes::TKqpTable(read.TableCallable).Path().StringValue();
            const auto slash = path.rfind('/');
            table = slash == TString::npos ? path : path.substr(slash + 1);
        }
        // Preserve the distinguishing alias on narrow overview cards.
        if (table.size() > 10) {
            return table;
        }
        if (!table.empty()) {
            return TStringBuilder() << "Read " << table;
        }
    }
    if (op.Kind != EOperator::Join) {
        return {};
    }
    const auto& join = CastOperator<TOpJoin>(op);
    TString kind;
    if (join.JoinKind == "Inner") {
        kind = "⋈";
    } else if (join.JoinKind == "Left") {
        kind = "⟕";
    } else if (join.JoinKind == "Right") {
        kind = "⟖";
    } else if (join.JoinKind == "Full") {
        kind = "⟗";
    } else if (join.JoinKind == "Cross") {
        kind = "×";
    } else {
        kind = join.JoinKind;
    }
    const auto algorithm = JoinAlgorithmLabel(join);
    if (!algorithm.empty()) {
        return TStringBuilder() << kind << " " << algorithm;
    }
    if (kind == join.JoinKind) {
        return TStringBuilder() << kind << " join";
    }
    return TStringBuilder() << kind << " " << join.JoinKind;
}

TString FormatJoinLabel(const TOpJoin& join, const TInfoUnitRegistry& registry, TExplainContext& explain) {
    TStringBuilder label;
    label << join.JoinKind << "Join";
    const auto algorithm = JoinAlgorithmLabel(join);
    if (!algorithm.empty()) {
        label << " (" << algorithm << ")";
    }
    TStringBuf separator = " ";
    const auto appendKeys = [&](const TJoinIUs& keys) {
        for (const auto& [left, right, equalNulls] : keys.Items()) {
            label << separator << FormatInfoUnit(left, registry) << (equalNulls ? " IS NOT DISTINCT FROM " : " = ")
                  << FormatInfoUnit(right, registry);
            separator = " AND ";
        }
    };
    appendKeys(join.JoinKeys);
    for (const auto& filter : join.JoinFilters) {
        label << separator << explain.FormatExpression(filter, registry, TExplainContext::EExpressionUse::Predicate);
        separator = " AND ";
    }
    if (join.MarkOutput) {
        label << " MARK " << FormatInfoUnit(*join.MarkOutput, registry);
        separator = " ON ";
        appendKeys(join.MarkKeys);
    }
    return label;
}

TString ColumnAssignments(const TOrderedIUs<TString>& columns, const TInfoUnitRegistry& registry) {
    TStringBuilder result;
    TStringBuf separator;
    for (const auto& [id, column] : columns.Items()) {
        result << separator << NExplain::QuoteIdentifier(column) << " = " << FormatInfoUnit(id, registry);
        separator = ", ";
    }
    return result;
}

TString FormatLookupLabel(const TOpTableLookup& lookup, const TInfoUnitRegistry& registry, TExplainContext& explain) {
    TStringBuilder label;
    label << lookup.GetExplainName() << ' ' << NYql::NNodes::TKqpTable(lookup.Table).Path().StringValue();
    if (lookup.IsJoin()) label << " (" << lookup.JoinKind << ")";
    label << " ON " << ColumnAssignments(lookup.LookupKeys, registry);
    if (lookup.Prefix) {
        label << " PREFIX [" << JoinSeq(", ", lookup.Prefix->Columns) << "]";
        if (!lookup.Prefix->Equalities.Items().empty()) label << " AND " << ColumnAssignments(lookup.Prefix->Equalities, registry);
    }
    for (const auto& [left, right, equalNulls] : lookup.ResidualJoinKeys.Items()) {
        label << " AND " << FormatInfoUnit(left, registry) << (equalNulls ? " IS NOT DISTINCT FROM " : " = ")
              << FormatInfoUnit(right, registry);
    }
    if (lookup.FetchedRowFilter) {
        label << " WHERE " << explain.FormatExpression(*lookup.FetchedRowFilter, registry, TExplainContext::EExpressionUse::Predicate);
    }
    return label << " [" << FormatInfoUnits(lookup.GetColumns(), registry) << "]";
}

TString FormatPlanLabel(IOperator& op, TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext& explain) {
    TStringBuilder label;
    const auto phase = [&](EOpPhase value) {
        if (value != EOpPhase::Undefined) label << " (" << ToStringPhase(value) << ")";
    };
    switch (op.Kind) {
        case EOperator::Source:
            return FormatReadLabel(CastOperator<TOpRead>(op), registry, explain);
        case EOperator::TableLookup:
            return FormatLookupLabel(CastOperator<TOpTableLookup>(op), registry, explain);
        case EOperator::UnionAll:
            return CastOperator<TOpUnionAll>(op).Ordered ? "UnionAll (ordered)" : "UnionAll";
        case EOperator::TableEffect: {
            const auto& effect = CastOperator<TOpTableEffect>(op);
            label << effect.GetExplainName() << " " << NYql::NNodes::TKqpTable(effect.Table).Path().StringValue();
            switch (effect.EffectType) {
                case EEffectType::InsertRowsIndex:
                case EEffectType::UpdateRowsIndex:
                case EEffectType::UpsertRowsIndex:
                case EEffectType::DeleteRowsIndex:
                    label << " (indexed)";
                    break;
                default:
                    break;
            }
            if (effect.Options.IsBatch.value_or(false)) label << " BATCH";
            if (effect.Options.OnConflict) label << " ON CONFLICT " << *effect.Options.OnConflict;
            return label;
        }
        case EOperator::Filter:
            return label << "Filter " << explain.FormatExpression(CastOperator<TOpFilter>(op).GetFilterExpression(),
                registry, TExplainContext::EExpressionUse::Predicate);
        case EOperator::Map: {
            const auto& elements = CastOperator<TOpMap>(op).GetMapElements();
            if (elements.Keys().Empty()) {
                return "Map [pass-through]";
            }
            label << "Map";
            TStringBuf separator = " ";
            for (const auto id : elements.Keys()) {
                label << separator << FormatInfoUnit(id, registry) << " := "
                      << explain.FormatExpression(elements.Find(id)->GetExpression(), registry);
                separator = ", ";
            }
            return label;
        }
        case EOperator::Join:
            return FormatJoinLabel(CastOperator<TOpJoin>(op), registry, explain);
        case EOperator::CBOTree: {
            label << "CBOTree";
            TStringBuf separator = " ";
            for (const auto& part : CastOperator<TOpCBOTree>(op).TreeNodes) {
                label << separator << FormatPlanLabel(*part, ctx, registry, explain);
                separator = " · ";
            }
            return label;
        }
        case EOperator::Sort: {
            const auto& sort = CastOperator<TOpSort>(op);
            label << sort.GetExplainName();
            TStringBuf separator = " ";
            for (const auto& [id, order] : sort.GetSortElements().Items()) {
                label << separator << FormatInfoUnit(id, registry) << (order.Ascending ? " ASC" : " DESC");
                if (order.NullsFirst != order.Ascending) label << (order.NullsFirst ? " NULLS FIRST" : " NULLS LAST");
                separator = ", ";
            }
            if (sort.LimitCond) label << " LIMIT " << explain.FormatExpression(*sort.LimitCond, registry);
            phase(sort.GetSortPhase());
            return label;
        }
        case EOperator::Limit: {
            const auto& limit = CastOperator<TOpLimit>(op);
            label << "Limit " << explain.FormatExpression(limit.LimitCond, registry);
            if (const auto offset = limit.GetOffsetCond()) label << " OFFSET " << explain.FormatExpression(*offset, registry);
            phase(limit.GetLimitPhase());
            return label;
        }
        case EOperator::Aggregate: {
            const auto& agg = CastOperator<TOpAggregate>(op);
            label << (agg.IsDistinctAll() ? "Distinct" : "Aggregate");
            phase(agg.GetAggregationPhase());
            if (agg.IsPushedToOlap()) label << " (OLAP)";
            const auto& keys = agg.GetKeyColumns().Items();
            if (!keys.empty()) label << " BY " << FormatInfoUnits(keys, registry);
            const auto& traits = agg.GetAggregationTraits();
            TStringBuf separator = keys.empty() ? " " : " · ";
            for (const auto id : traits.Keys()) {
                const auto& expr = *traits.Find(id);
                label << separator << FormatInfoUnit(id, registry) << " := ";
                if (expr.Unwrap) label << "Unwrap(";
                label << expr.AggFunction << "(" << (expr.Distinct ? "DISTINCT " : "") << FormatInfoUnit(expr.Input, registry) << ")";
                if (expr.Unwrap) label << ")";
                separator = ", ";
            }
            return label;
        }
        default:
            return op.ToString(ctx, registry, &explain);
    }
}

// Keep abbreviated EXPLAIN labels readable. Compare the underlying YQL as
// well when the printer elides a list, a literal or a subtree (fN(...)).
bool HasPreview(std::string_view text) {
    if (text.find("...") != text.npos || text.find("…") != text.npos) return true;
    for (auto pos = text.find('f'); pos != text.npos; pos = text.find('f', pos + 1)) {
        const auto end = text.find_first_not_of("0123456789", pos + 1);
        if (end != text.npos && end > pos + 1 && text[end] == '(') return true;
    }
    return false;
}

void AddProgram(optimizer_trace::Node& node, const char* key, const TString& program) {
    if (program.empty()) return;
    if (program.size() <= 256 * 1024) {
        node.fields.emplace_back(key, ToStdString(program));
    } else {
        // A very large literal must not exhaust the writer's per-string
        // budget and cause the entire snapshot to disappear.
        node.fields.emplace_back(key, std::to_string(program.size()) + " bytes · fingerprint "
            + std::to_string(CityHash64(program.data(), program.size())));
    }
}

void AddExecutionDetails(optimizer_trace::Node& node, IOperator& op, TExprContext& ctx, TTraceBuildState& state) {
    const auto& registry = state.Registry;
    if (HasPreview(node.label)) {
        TStringBuilder program;
        if (op.Kind == EOperator::Source) {
            const auto& read = CastOperator<TOpRead>(op);
            if (read.HasRanges()) {
                const auto& range = *read.RangeInfo;
                const auto& expr = range.LiteralRange ? range.LiteralRange : range.ComputeNode;
                if (expr) program << PrintRBOExpression(expr, ctx);
            } else if (read.OriginalPredicate) {
                program << PrintRBOExpression(read.OriginalPredicate->Node, ctx);
            }
            if (read.Limit) program << '\n' << PrintRBOExpression(read.Limit, ctx);
        } else {
            for (const auto& expression : op.GetExpressions()) {
                if (!program.empty()) program << '\n';
                program << PrintRBOExpression(expression.get().Node, ctx);
            }
        }
        AddProgram(node, "Program", program);
    }

    if (op.Props.Algorithm) {
        node.fields.emplace_back("Algorithm", ToStdString(*op.Props.Algorithm));
    }

    if (op.Props.JoinAlgo && *op.Props.JoinAlgo != EJoinAlgoType::Undefined) {
        auto strategy = GetJoinAlgoName(*op.Props.JoinAlgo);
        // AssignStages overrides the strategy for these two join shapes
        // regardless of the enum used to pick the physical implementation.
        if (op.Kind == EOperator::Join && op.Props.UseBlockHashJoin.has_value()) {
            const auto& join = CastOperator<TOpJoin>(op);
            if (join.JoinKind == "Cross") {
                strategy = "Broadcast";
            } else if (join.JoinKind == "Full" && join.JoinKeys.Items().empty()) {
                strategy = "Single task";
            }
        }
        node.fields.emplace_back("JoinAlgo", ToStdString(strategy));
    }

    if (op.Kind == EOperator::Join) {
        const auto& join = CastOperator<TOpJoin>(op);
        // Keep the CBO request separate from what was actually installed on
        // the input. An empty request is meaningful, unlike an absent one.
        AddShuffleDecisionField(node, "LeftShuffleBy", join.LeftShuffleBy, state);
        AddShuffleDecisionField(node, "RightShuffleBy", join.RightShuffleBy, state);
        if (op.Props.UseBlockHashJoin) {
            node.fields.emplace_back("JoinImplementation", ToStdString(JoinAlgorithmLabel(join)));
        }
    } else if (op.Kind == EOperator::Source) {
        const auto& read = CastOperator<TOpRead>(op);
        if (read.ForcePrimary || !read.ForceIndex.empty()) {
            node.fields.emplace_back("IndexHint", read.ForcePrimary ? "primary" : ToStdString(read.ForceIndex));
        }
        if (read.StorageType == NYql::ColumnStorage) node.fields.emplace_back("ReadMode", "column scan");
        if (read.RequireSortedRead) node.fields.emplace_back("InputOrder", "sorted read");
        if (read.OlapFilterLambda) {
            AddProgram(node, "OlapProgram", PrintRBOExpression(read.OlapFilterLambda, ctx));
        }
    } else if (op.Kind == EOperator::TableLookup) {
        const auto& lookup = CastOperator<TOpTableLookup>(op);
        if (lookup.AllowNullKeys) node.fields.emplace_back("LookupNullKeys", "allow");
        if (lookup.KeysFromInputLookup) node.fields.emplace_back("LookupInput", "previous lookup");
        if (lookup.Strategy == ELookupStrategy::LookupRowsWithMaterializedKeys) {
            node.fields.emplace_back("LookupStrategy", "materialize keys");
        }
        if (lookup.Prefix && lookup.Prefix->Points) {
            AddProgram(node, "LookupPoints", PrintRBOExpression(lookup.Prefix->Points, ctx));
        }
    } else if (op.Kind == EOperator::UnionAll) {
        const auto& columns = CastOperator<TOpUnionAll>(op).GetColumns();
        TStringBuilder mapping;
        TStringBuf separator;
        for (const auto id : columns.Keys()) {
            mapping << separator << FormatInfoUnit(id, registry) << " ← " << FormatInfoUnits(columns.Find(id)->Inputs, registry);
            separator = " · ";
        }
        if (!mapping.empty()) node.fields.emplace_back("Bindings", ToStdString(mapping));
    } else if (op.Kind == EOperator::DependentJoin) {
        const auto& join = CastOperator<TOpDependentJoin>(op);
        if (!join.DomainColumns.Keys().Empty()) {
            TStringBuilder mapping;
            TStringBuf separator;
            for (const auto id : join.Dependencies) {
                mapping << separator << FormatInfoUnit(id, registry) << " ← " << FormatInfoUnit(join.GetDomainColumn(id), registry);
                separator = ", ";
            }
            node.fields.emplace_back("Bindings", ToStdString(mapping));
        }
    } else if (op.Kind == EOperator::Limit) {
        node.fields.emplace_back("InputOrder", CastOperator<TOpLimit>(op).OrderedInput ? "preserve" : "any");
    } else if (op.Kind == EOperator::Sort) {
        if (CastOperator<TOpSort>(op).InputOrdered) node.fields.emplace_back("InputOrder", "ordered per task");
    } else if (op.Kind == EOperator::Replicate) {
        const auto mode = CastOperator<TOpReplicate>(op).GetReplicate().Mode;
        switch (mode) {
            case TReplicate::EMode::Channels:
                node.fields.emplace_back("Replication", "channels");
                break;
            case TReplicate::EMode::MaterializeInput:
                node.fields.emplace_back("Replication", "materialize input");
                break;
            case TReplicate::EMode::CollectOutputs:
                node.fields.emplace_back("Replication", "collect outputs");
                break;
        }
    } else if (op.Kind == EOperator::Window) {
        const auto& order = CastOperator<TOpWindow>(op).GetSortElements();
        if (!order.Items().empty()) node.fields.emplace_back("WindowOrder", ToStdString(FormatSortElements(order, registry)));
    } else if (op.Kind == EOperator::Sequencer) {
        const auto& sequence = CastOperator<TOpSequencer>(op);
        node.fields.emplace_back("Destination", ToStdString(TString(NYql::NNodes::TKqpTable(sequence.Table).Path().StringValue())));
        node.fields.emplace_back("Bindings", ToStdString(ColumnAssignments(sequence.GetInputColumns(), registry)));
        if (!sequence.GetGeneratedColumns().Items().empty()) {
            node.fields.emplace_back("GeneratedColumns", ToStdString(ColumnAssignments(sequence.GetGeneratedColumns(), registry)));
        }
    } else if (op.Kind == EOperator::TableEffect) {
        const auto& options = CastOperator<TOpTableEffect>(op).Options;
        node.fields.emplace_back("Bindings", ToStdString(ColumnAssignments(options.Columns, registry)));
        if (!options.ReturningColumns.Items().empty()) {
            node.fields.emplace_back("Returning", ToStdString(ColumnAssignments(options.ReturningColumns, registry)));
        }
        AddInfoUnitField(node, "Defaults", options.DefaultColumns, state);
        if (options.Settings && !options.Settings->empty()) {
            TStringBuilder settings;
            for (const auto& setting : *options.Settings) settings << PrintRBOExpression(setting, ctx) << '\n';
            AddProgram(node, "WriteSettings", settings);
        }
    }

    if (op.Props.OrderEnforcer) {
        node.fields.emplace_back("OrderEnforcer", FormatOrderEnforcer(*op.Props.OrderEnforcer, registry))
            .details.push_back(BuildColumnValueTable("Order enforcer", BuildOrderEnforcerRows(*op.Props.OrderEnforcer, registry)));
    }
}

optimizer_trace::Node BuildPlanNode(
    IOperator* op,
    TExprContext& ctx,
    TPlanProps& planProps,
    ui32 opts,
    TTraceBuildState& state,
    TPlanFormatter& formatter)
{
    const auto& registry = planProps.InfoUnitRegistry;
    const auto it = state.OperatorIds.try_emplace(TIntrusivePtr<IOperator>(op), state.OperatorIds.size() + 1).first;
    const auto id = "op-" + std::to_string(it->second);
    auto [binding, inserted] = state.OperatorTargets.try_emplace(op);
    if (!inserted) return optimizer_trace::Node::ref(id);
    // A CBO relation may be a whole subquery. Point to its boundary
    // operator, so hovering it leaves the inputs below it undisturbed.
    binding->second.push_back(optimizer_trace::Target::node(id));
    if (op->Props.StageId) {
        state.StageTargets[*op->Props.StageId].push_back(optimizer_trace::Target::node(id));
    }
    optimizer_trace::Node node{.id = id, .op = ToStdString(op->GetExplainName()), .label = ToStdString(FormatPlanLabel(*op, ctx, registry, formatter.Explain))};
    node.color = NYqlAstTrace::OperatorColorFor(node.op);
    node.overviewLabel = ToStdString(GraphOverviewLabel(*op));

    const auto& outputIUs = op->GetOutputIUs();
    node.fields.reserve(12);
    formatter.AddOutputColumns(node, outputIUs, planProps, *op, state);

    if (op->Props.StageId) {
        node.fields.emplace_back("Stage", std::to_string(*op->Props.StageId));
        if (op->Kind == EOperator::Source) {
            if (!node.overviewLabel.empty()) state.StageSources[*op->Props.StageId].push_back(node.overviewLabel);
            const auto& stage = planProps.GetStage(*op);
            if (stage.IsSource()) node.fields.emplace_back("SourceStage", StageMode(stage));
        } else if (op->Kind == EOperator::TableEffect) {
            const auto& stage = planProps.GetStage(*op);
            if (stage.IsSink()) AddProgram(node, "SinkSettings", PrintRBOExpression(stage.SinkSettings(), ctx));
        }
    }

    AddExecutionDetails(node, *op, ctx, state);

    if ((opts & (EPrintPlanOptions::PrintBasicMetadata | EPrintPlanOptions::PrintFullMetadata))
        && op->Props.Metadata.has_value()) {
        const auto& meta = *op->Props.Metadata;

        if (meta.StorageType != EStorageType::NA) {
            node.fields.emplace_back("Storage", FormatStorageType(meta.StorageType));
        }

        AddInfoUnitField(node, "KeyColumns", meta.KeyColumns.Items(), state);

        if (meta.ShuffledByColumns) {
            if (meta.ShuffledByColumns->Items().empty()) {
                node.fields.emplace_back("ShuffledBy", "unpartitioned");
            } else {
                AddInfoUnitField(node, "ShuffledBy", meta.ShuffledByColumns->Items(), state);
            }
        }

        if (meta.Type != BaseTable) {
            node.fields.emplace_back("Type", FormatStatisticsType(meta.Type));
        }
        if (meta.LogicalCard != ZeroOrMore) {
            node.fields.emplace_back("LogicalCard", FormatLogicalCardinality(meta.LogicalCard));
        }
    }

    if (op->Props.Analysis.LiveOut) {
        AddInfoUnitField(node, "LiveOut", *op->Props.Analysis.LiveOut, state);
    }

    AddInfoUnitField(node, "UsedIUs", op->GetUsedIUs(planProps), state);

    if ((opts & (EPrintPlanOptions::PrintBasicStatistics | EPrintPlanOptions::PrintFullStatistics))
        && op->Props.Statistics.has_value()) {
        const auto& stats = *op->Props.Statistics;
        node.fields.emplace_back("ERows", FormatEstimate(stats.ERows));
        node.fields.emplace_back("EBytes", FormatEstimate(stats.EBytes));
        node.fields.emplace_back("Selectivity", FormatEstimate(stats.Selectivity));
    }

    if (op->Props.Cost && *op->Props.Cost > 0) {
        node.fields.emplace_back("Cost", FormatEstimate(*op->Props.Cost));
    }

    const auto children = op->GetChildren();
    node.children.reserve(children.size());
    std::vector<std::string> exchanges, hashes, hashNotes;
    for (size_t i = 0; i < children.size(); ++i) {
        node.children.push_back(BuildPlanNode(children[i], ctx, planProps, opts, state, formatter));
        // A stage pair may have parallel connections. Only the bound input
        // identifies the operators on either side of this exchange.
        if (i < op->Props.StageInputEdges.size() && op->Props.StageInputEdges[i]) {
            if (const auto* edge = planProps.GetStageInputEdge(*op, i)) {
                const auto display = DescribeConnection(*edge, state);
                auto exchange = ToStdString(edge->Connection().Type);
                if (!display.Details.empty()) exchange += " · " + display.Details;
                const bool join = op->Kind == EOperator::Join && children.size() == 2;
                if (join) {
                    node.fields.emplace_back(i == 0 ? "LeftExchange" : "RightExchange", std::move(exchange));
                    if (!display.Hash.empty()) {
                        node.fields.emplace_back(i == 0 ? "LeftHash" : "RightHash", display.Hash).note = display.HashNote;
                    }
                } else {
                    const auto prefix = children.size() > 1 ? std::to_string(i + 1) + ": " : std::string{};
                    exchanges.push_back(prefix + exchange);
                    if (!display.Hash.empty()) hashes.push_back(prefix + display.Hash);
                    if (!display.HashNote.empty()) hashNotes.push_back(prefix + display.HashNote);
                }
                const auto& child = node.children.back();
                auto& binding = state.Exchanges[edge->Id()];
                binding.Text = display.Tooltip();
                if (const auto* lookup = dynamic_cast<const TStreamLookupConnection*>(&edge->Connection())) {
                    if (lookup->Settings) {
                        auto settings = PrintRBOExpression(lookup->Settings, ctx);
                        AddProgram(node, "LookupSettings", settings);
                        if (!binding.Text.empty()) binding.Text += " · ";
                        binding.Text += ToStdString(settings);
                    }
                }
                auto& targets = binding.Targets;
                targets.push_back(optimizer_trace::Target::node(child.referenceId.value_or(child.id)));
                targets.push_back(optimizer_trace::Target::node(id));
            }
        }
    }
    if (!exchanges.empty()) node.fields.emplace_back("Exchanges", JoinStrings(exchanges, " · "));
    if (!hashes.empty()) node.fields.emplace_back("HashFunction", JoinStrings(hashes, " · ")).note = JoinStrings(hashNotes, " · ");
    if (op->Kind == EOperator::Join && node.children.size() == 2) {
        node.inputLabels = {"Left", "Right"};
    }
    return node;
}

} // anonymous namespace

optimizer_trace::Node BuildPlanNodeFromRoot(TOpRoot& root, TExprContext& ctx, ui32 opts, TTraceBuildState& state,
                                             bool enableCompilerOptimizations) {
    TPlanFormatter formatter(enableCompilerOptimizations);
    const auto& registry = root.PlanProps.InfoUnitRegistry;
    const auto& subplans = root.PlanProps.Subplans;
    if (subplans.Empty()) {
        return BuildPlanNode(root.GetInput().Get(), ctx, root.PlanProps, opts, state, formatter);
    }
    optimizer_trace::Node container{.id = "plan", .op = "Plan", .label = "Plan"};
    for (const auto& [iu, subplan] : subplans) {
        const std::string subplanId = "subplan-" + ToStdString(::ToString(iu));
        optimizer_trace::Node sub(subplanId, "Subplan", "Subplan [" + ToStdString(FormatInfoUnit(iu, registry)) + "]");
        state.BindName(iu);
        state.Define(iu, subplanId);
        sub.fields.emplace_back("SubplanType", FormatSubplanType(subplan.Type));
        AddInfoUnitField(sub, "SubplanTuple", subplan.Tuple.Items(), state);
        AddInfoUnitField(sub, "SubplanDependentIUs", subplan.DependentIUs, state);
        sub.children.push_back(BuildPlanNode(subplan.Plan.Get(), ctx, root.PlanProps, opts, state, formatter));
        container.children.push_back(std::move(sub));
    }
    container.children.push_back(BuildPlanNode(root.GetInput().Get(), ctx, root.PlanProps, opts, state, formatter));
    return container;
}

optimizer_trace::TraceMetadata MakeHtmlTraceMetadata(std::string title) {
    optimizer_trace::TraceMetadata trace;
    trace.title = std::move(title);
    trace.fieldDefinitions = {
        {"OutputColumns", "Output columns"},
        {"SubplanType", "Subplan type"},
        {"SubplanTuple", "Subplan tuple"},
        {"SubplanDependentIUs", "Subplan deps"},
        {"Stage", "Stage"},
        {"StageGuid", "Stage GUID"},
        {"LogicalStageId", "Logical stage"},
        {"Algorithm", "Algorithm"},
        {"JoinAlgo", "Join strategy"},
        {"JoinImplementation", "Implementation"},
        {"LeftShuffleBy", "Shuffle left by"},
        {"RightShuffleBy", "Shuffle right by"},
        {"IndexHint", "Index hint"},
        {"LookupNullKeys", "Null keys"},
        {"LookupInput", "Lookup keys"},
        {"LookupStrategy", "Lookup strategy"},
        {"LookupPoints", "Lookup points"},
        {"BlockEngine", "Block engine"},
        {"Replication", "Replication"},
        {"InputOrder", "Input order"},
        {"ReadMode", "Read mode"},
        {"OlapProgram", "OLAP program"},
        {"Program", "Full expression"},
        {"WindowOrder", "Window order"},
        {"Bindings", "Bindings"},
        {"Destination", "Destination"},
        {"Returning", "Returning"},
        {"Defaults", "Defaults"},
        {"WriteSettings", "Write settings"},
        {"Exchanges", "Exchange"},
        {"LeftExchange", "Left exchange"},
        {"RightExchange", "Right exchange"},
        {"HashFunction", "Hash", true},
        {"LeftHash", "Left hash", true},
        {"RightHash", "Right hash", true},
        {"UseSpilling", "Spilling"},
        {"ChannelFormat", "Channel"},
        {"SourceStage", "Source stage"},
        {"SinkSettings", "Sink settings"},
        {"LookupSettings", "Lookup settings"},
        {"GeneratedColumns", "Generated columns"},
        {"OrderEnforcer", "Order"},
        {"Storage", "Storage"},
        {"KeyColumns", "Key columns"},
        {"ShuffledBy", "Shuffled by"},
        {"Type", "Type"},
        {"LogicalCard", "Cardinality"},
        {"LiveOut", "Live out"},
        {"UsedIUs", "Used columns"},
        {"ERows", "Est. rows"},
        {"EBytes", "Est. bytes"},
        {"Selectivity", "Selectivity"},
        {"Cost", "Cost"}
    };
    // Operators, ordered inputs and expressions are compared structurally.
    // These decisions can change execution without changing an operator's
    // label. Exclude inferred properties, estimates, costs and stage numbers.
    trace.comparisonFields = {
        "SubplanType", "SubplanTuple", "SubplanDependentIUs", "Algorithm", "JoinAlgo",
        "JoinImplementation", "LeftShuffleBy", "RightShuffleBy", "OrderEnforcer",
        "Exchanges", "LeftExchange", "RightExchange", "HashFunction", "LeftHash", "RightHash",
        "UseSpilling", "ChannelFormat", "SourceStage", "SinkSettings", "LookupSettings", "GeneratedColumns",
        "IndexHint", "LookupNullKeys", "LookupInput", "LookupStrategy", "LookupPoints",
        "BlockEngine", "Replication", "InputOrder", "ReadMode", "OlapProgram", "Program",
        "WindowOrder", "Bindings", "Destination",
        "Returning", "Defaults", "WriteSettings"
    };
    trace.pinnedFields = {"ERows", "EBytes"};
    return trace;
}

} // namespace NKikimr::NKqp
