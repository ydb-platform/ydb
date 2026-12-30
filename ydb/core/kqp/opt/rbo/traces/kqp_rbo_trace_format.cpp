#include "kqp_rbo_trace_format.h"
#include "kqp_rbo_trace.h"
#include "kqp_rbo_trace_columns.h"
#include "../explain/kqp_explain_context.h"
#include "../explain/kqp_explain_format.h"
#include "../explain/kqp_read_ranges_explain.h"

#include <util/string/vector.h>

namespace NKikimr::NKqp {

std::string ToStdString(const TString& value) {
    return std::string(value.data(), value.size());
}

TString FormatInfoUnit(TInfoUnitId unit, TTraceBuildState& state) {
    return state.Bindings->prefix.empty() ? state.Registry.GetDebugName(unit) : state.BindName(unit).Token;
}

std::string JoinStrings(const std::vector<std::string>& items, const char* delimiter) {
    std::string text;
    for (size_t i = 0; i < items.size(); ++i) {
        if (i) text += delimiter;
        text += items[i];
    }
    return text;
}

namespace NTraceLabel {

// Snapshot labels are also comparison inputs. Keep predicates, conditions
// and projection bindings in the label even if the inspector is closed.
static TString FormatReadLabel(const TOpRead& read, TTraceBuildState& state, TExplainContext& explain) {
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
        label << " WHERE " << explain.FormatExpression(*read.OriginalPredicate, state.Registry, TExplainContext::EExpressionUse::Predicate);
    }
    if (read.OlapFilterLambda) {
        const auto computed = read.GetComputedColumns();
        if (!computed.Empty()) label << " COMPUTE " << FormatInfoUnits(computed, state);
    }
    if (read.SortDir != ESortDir::None) {
        label << (read.SortDir == ESortDir::Asc ? " ASC" : " DESC");
    } else if (read.RequireSortedRead) {
        label << " SORTED";
    }
    if (read.Limit) label << " LIMIT " << explain.FormatScalar(read.Limit);
    if (!read.GetSourceColumns().Empty()) label << " [" << FormatInfoUnits(read.GetSourceColumns(), state) << "]";
    return label;
}

TString JoinAlgorithm(const TOpJoin& join) {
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
TString Overview(const IOperator& op) {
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
    const auto algorithm = JoinAlgorithm(join);
    if (!algorithm.empty()) {
        return TStringBuilder() << kind << " " << algorithm;
    }
    if (kind == join.JoinKind) {
        return TStringBuilder() << kind << " join";
    }
    return TStringBuilder() << kind << " " << join.JoinKind;
}

static TString FormatJoinLabel(const TOpJoin& join, TTraceBuildState& state, TExplainContext& explain) {
    TStringBuilder label;
    label << join.JoinKind << "Join";
    const auto algorithm = JoinAlgorithm(join);
    if (!algorithm.empty()) {
        label << " (" << algorithm << ")";
    }
    TStringBuf separator = " ";
    const auto appendKeys = [&](const TJoinIUs& keys) {
        for (const auto& [left, right, equalNulls] : keys.Items()) {
            label << separator << FormatInfoUnit(left, state) << (equalNulls ? " IS NOT DISTINCT FROM " : " = ")
                  << FormatInfoUnit(right, state);
            separator = " AND ";
        }
    };
    appendKeys(join.JoinKeys);
    for (const auto& filter : join.JoinFilters) {
        label << separator << explain.FormatExpression(filter, state.Registry, TExplainContext::EExpressionUse::Predicate);
        separator = " AND ";
    }
    if (join.MarkOutput) {
        label << " MARK " << FormatInfoUnit(*join.MarkOutput, state);
        separator = " ON ";
        appendKeys(join.MarkKeys);
    }
    return label;
}

TString ColumnAssignments(const TOrderedIUs<TString>& columns, TTraceBuildState& state) {
    TStringBuilder result;
    TStringBuf separator;
    for (const auto& [id, column] : columns.Items()) {
        result << separator << NExplain::QuoteIdentifier(column) << " = " << FormatInfoUnit(id, state);
        separator = ", ";
    }
    return result;
}

static TString FormatLookupLabel(const TOpTableLookup& lookup, TTraceBuildState& state, TExplainContext& explain) {
    TStringBuilder label;
    label << lookup.GetExplainName() << ' ' << NYql::NNodes::TKqpTable(lookup.Table).Path().StringValue();
    if (lookup.IsJoin()) label << " (" << lookup.JoinKind << ")";
    label << " ON " << ColumnAssignments(lookup.LookupKeys, state);
    if (lookup.Prefix) {
        label << " PREFIX [" << JoinSeq(", ", lookup.Prefix->Columns) << "]";
        if (!lookup.Prefix->Equalities.Items().empty()) label << " AND " << ColumnAssignments(lookup.Prefix->Equalities, state);
    }
    for (const auto& [left, right, equalNulls] : lookup.ResidualJoinKeys.Items()) {
        label << " AND " << FormatInfoUnit(left, state) << (equalNulls ? " IS NOT DISTINCT FROM " : " = ")
              << FormatInfoUnit(right, state);
    }
    if (lookup.FetchedRowFilter) {
        label << " WHERE " << explain.FormatExpression(*lookup.FetchedRowFilter, state.Registry, TExplainContext::EExpressionUse::Predicate);
    }
    return label << " [" << FormatInfoUnits(lookup.GetColumns(), state) << "]";
}

TString Plan(const IOperator& op, TTraceBuildState& state, TExplainContext& explain, TTraceColumns& schema) {
    TStringBuilder label;
    const auto phase = [&](EOpPhase value) {
        if (value != EOpPhase::Undefined) label << " (" << ToStringPhase(value) << ")";
    };
    switch (op.Kind) {
        case EOperator::Source:
            return FormatReadLabel(CastOperator<TOpRead>(op), state, explain);
        case EOperator::TableLookup:
            return FormatLookupLabel(CastOperator<TOpTableLookup>(op), state, explain);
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
                state.Registry, TExplainContext::EExpressionUse::Predicate);
        case EOperator::Map: {
            const auto& elements = CastOperator<TOpMap>(op).GetMapElements();
            if (elements.Keys().Empty()) {
                return "Map [pass-through]";
            }
            label << "Map";
            TStringBuf separator = " ";
            for (const auto id : elements.Keys()) {
                label << separator << FormatInfoUnit(id, state) << " := "
                      << explain.FormatExpression(elements.Find(id)->GetExpression(), state.Registry);
                separator = ", ";
            }
            return label;
        }
        case EOperator::Join:
            return FormatJoinLabel(CastOperator<TOpJoin>(op), state, explain);
        case EOperator::CBOTree: {
            label << "CBOTree";
            TStringBuf separator = " ";
            for (const auto& part : CastOperator<TOpCBOTree>(op).TreeNodes) {
                label << separator << Plan(*part, state, explain, schema);
                separator = " · ";
            }
            return label;
        }
        case EOperator::Sort: {
            const auto& sort = CastOperator<TOpSort>(op);
            label << sort.GetExplainName();
            TStringBuf separator = " ";
            for (const auto& [id, order] : sort.GetSortElements().Items()) {
                label << separator << FormatInfoUnit(id, state) << (order.Ascending ? " ASC" : " DESC");
                if (order.NullsFirst != order.Ascending) label << (order.NullsFirst ? " NULLS FIRST" : " NULLS LAST");
                separator = ", ";
            }
            if (sort.LimitCond) label << " LIMIT " << explain.FormatExpression(*sort.LimitCond, state.Registry);
            phase(sort.GetSortPhase());
            return label;
        }
        case EOperator::Limit: {
            const auto& limit = CastOperator<TOpLimit>(op);
            label << "Limit " << explain.FormatExpression(limit.LimitCond, state.Registry);
            if (const auto offset = limit.GetOffsetCond()) label << " OFFSET " << explain.FormatExpression(*offset, state.Registry);
            phase(limit.GetLimitPhase());
            return label;
        }
        case EOperator::Aggregate: {
            const auto& agg = CastOperator<TOpAggregate>(op);
            label << (agg.IsDistinctAll() ? "Distinct" : "Aggregate");
            phase(agg.GetAggregationPhase());
            if (agg.IsPushedToOlap()) label << " (OLAP)";
            const auto& keys = agg.GetKeyColumns().Items();
            if (!keys.empty()) label << " BY " << FormatInfoUnits(keys, state);
            const auto& traits = agg.GetAggregationTraits();
            TStringBuf separator = keys.empty() ? " " : " · ";
            for (const auto id : traits.Keys()) {
                const auto& expr = *traits.Find(id);
                label << separator << FormatInfoUnit(id, state) << " := ";
                if (expr.Unwrap) label << "Unwrap(";
                label << expr.AggFunction << "(" << (expr.Distinct ? "DISTINCT " : "") << FormatInfoUnit(expr.Input, state) << ")";
                if (expr.Unwrap) label << ")";
                separator = ", ";
            }
            return label;
        }
        case EOperator::Root:
        case EOperator::EmptySource:
            return op.GetExplainName();
        case EOperator::Replicate: {
            const auto& output = CastOperator<TOpReplicate>(op);
            label << "Replicate #" << output.GetIndex();
            if (output.IsPrimary()) return label << " (identity)";
            label << " {";
            TStringBuf separator;
            for (const auto input : schema.Outputs(*output.GetInput())) {
                if (const auto* bound = output.GetKnownRebindings().Find(input)) {
                    label << separator << FormatInfoUnit(input, state) << " -> " << FormatInfoUnit(*bound, state);
                    separator = ", ";
                }
            }
            return label << "}";
        }
        case EOperator::AddDependencies: {
            const auto& dependencies = CastOperator<TOpAddDependencies>(op).GetDependencies();
            label << "Correlated [";
            TStringBuf separator;
            for (const auto local : dependencies.Keys()) {
                label << separator << FormatInfoUnit(local, state) << " <- outer " << FormatInfoUnit(dependencies.Find(local)->Outer, state);
                separator = ", ";
            }
            return label << "]";
        }
        case EOperator::DependentJoin:
            return label << "DependentJoin, Domain: [" << FormatInfoUnits(CastOperator<TOpDependentJoin>(op).Dependencies, state) << "]";
        case EOperator::IndexLookupJoin: {
            const auto& join = CastOperator<TOpIndexLookupJoin>(op);
            label << "IndexLookupJoin, Kind: " << join.JoinKind << " [";
            TStringBuf separator;
            for (const auto& [left, right, equalNulls] : join.JoinKeys.Items()) {
                label << separator << FormatInfoUnit(left, state) << (equalNulls ? " IS NOT DISTINCT FROM " : " = ") << FormatInfoUnit(right, state);
                separator = ", ";
            }
            return label << "]";
        }
        case EOperator::Sequencer: {
            label << "Sequencer [";
            TStringBuf separator;
            for (const auto& [id, name] : CastOperator<TOpSequencer>(op).GetGeneratedColumns().Items()) {
                label << separator << FormatInfoUnit(id, state) << " := " << name;
                separator = ", ";
            }
            return label << "]";
        }
        case EOperator::GroupingSets: {
            const auto& group = CastOperator<TOpGroupingSets>(op);
            label << "GroupingSets [";
            TStringBuf separator;
            for (const auto& set : group.GetGroupingSets()) {
                label << separator << "(" << FormatInfoUnits(set, state) << ")";
                separator = ", ";
            }
            label << "] Columns [";
            separator = {};
            for (const auto id : group.GetColumns().Keys()) {
                label << separator << FormatInfoUnit(id, state) << " <- " << FormatInfoUnit(*group.GetColumns().Find(id), state);
                separator = ", ";
            }
            for (const auto& [id, key] : group.GetGroupingIndicators().Items()) {
                label << separator << FormatInfoUnit(id, state) << " <- GROUPING(" << FormatInfoUnit(key, state) << ")";
                separator = ", ";
            }
            return label << "]";
        }
        case EOperator::Window: {
            const auto& window = CastOperator<TOpWindow>(op);
            label << "Window [";
            TStringBuf separator;
            const auto& functions = window.GetWindowFuncs();
            for (const auto id : functions.Keys()) {
                const auto& fn = *functions.Find(id);
                label << separator << FormatInfoUnit(id, state) << ": " << fn.Function << "(" << FormatInfoUnits(fn.Arguments.Items(), state) << ")";
                separator = ", ";
            }
            label << "]";
            const auto& partition = window.GetPartitionKeys().Items();
            if (!partition.empty()) label << " PartitionBy: [" << FormatInfoUnits(partition, state) << "]";
            if (!window.GetSortElements().Items().empty()) {
                label << " OrderBy: [";
                separator = {};
                for (const auto& [id, order] : window.GetSortElements().Items()) {
                    label << separator << FormatInfoUnit(id, state) << (order.Ascending ? " asc" : " desc");
                    separator = ", ";
                }
                label << "]";
            }
            const auto& frame = window.GetFrame();
            const auto bound = [&](EWindowFrameBound kind, auto value) {
                label << ToStringWindowFrameBound(kind);
                if (kind == EWindowFrameBound::Preceding || kind == EWindowFrameBound::Following) label << " " << value;
            };
            label << " Frame: " << ToStringWindowFrameType(frame.Type) << "[";
            bound(frame.BeginKind, frame.BeginValue);
            label << ", ";
            bound(frame.EndKind, frame.EndValue);
            return label << "]";
        }
    }
    Y_UNREACHABLE();
}

} // namespace NTraceLabel

} // namespace NKikimr::NKqp
