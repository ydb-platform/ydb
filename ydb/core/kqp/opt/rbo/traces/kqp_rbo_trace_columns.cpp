#include "kqp_rbo_trace_columns.h"
#include "../kqp_rbo_utils.h"

namespace NKikimr::NKqp {

const TUnorderedIUs& TTraceColumns::Outputs(const IOperator& op) {
    if (const auto* cached = Schemas.FindPtr(&op)) return *cached;
    return Schemas.emplace(&op, Project(op)).first->second;
}

TUnorderedIUs TTraceColumns::Project(const IOperator& op) {
    auto input = [&](size_t i = 0) -> const TUnorderedIUs& { return Outputs(*op.GetChild(i)); };
    TUnorderedIUs result;
    switch (op.Kind) {
        case EOperator::Source:
            return CastOperator<TOpRead>(op).GetColumns();
        case EOperator::EmptySource:
            return CastOperator<TOpEmptySource>(op).GetColumns();
        case EOperator::Root:
            return CastOperator<TOpRoot>(op).GetColumns().Unordered();
        case EOperator::TableEffect:
            return CastOperator<TOpTableEffect>(op).Options.ReturningColumns.Unordered();
        case EOperator::UnionAll:
            return CastOperator<TOpUnionAll>(op).GetColumns().Keys();
        case EOperator::CBOTree:
            return Outputs(*CastOperator<TOpCBOTree>(op).TreeRoot);
        case EOperator::Filter:
        case EOperator::Sort:
        case EOperator::Limit:
            return input();
        case EOperator::Replicate: {
            const auto& output = CastOperator<TOpReplicate>(op);
            if (output.IsPrimary()) return input();
            for (const auto id : input()) {
                if (const auto* bound = output.GetKnownRebindings().Find(id)) result.Add(*bound);
            }
            break;
        }
        case EOperator::Map:
            result = input();
            result.UnionWith(CastOperator<TOpMap>(op).GetMapElements().Keys());
            break;
        case EOperator::AddDependencies:
            result = input();
            result.UnionWith(CastOperator<TOpAddDependencies>(op).GetDependencies().Keys());
            break;
        case EOperator::Join: {
            const auto& join = CastOperator<TOpJoin>(op);
            if (JoinOutputsLeft(join.JoinKind)) result = input(0);
            if (JoinOutputsRight(join.JoinKind)) result.UnionWith(input(1));
            if (join.MarkOutput) result.Add(*join.MarkOutput);
            break;
        }
        case EOperator::DependentJoin:
            result = input(0);
            result.UnionWith(input(1));
            break;
        case EOperator::Aggregate: {
            const auto& agg = CastOperator<TOpAggregate>(op);
            result = agg.GetAggregationTraits().Keys();
            if (!agg.IsDistinctAll()) result.UnionWith(agg.GetKeyColumns().Unordered());
            break;
        }
        case EOperator::GroupingSets: {
            const auto& group = CastOperator<TOpGroupingSets>(op);
            result = group.GetColumns().Keys();
            result.UnionWith(group.GetGroupingIndicators().Keys());
            break;
        }
        case EOperator::Window:
            result = input();
            result.UnionWith(CastOperator<TOpWindow>(op).GetWindowFuncs().Keys());
            break;
        case EOperator::TableLookup: {
            const auto& lookup = CastOperator<TOpTableLookup>(op);
            result = lookup.GetColumns();
            if (lookup.IsJoin()) result.UnionWith(input());
            break;
        }
        case EOperator::IndexLookupJoin: {
            const auto& lookup = CastOperator<TOpIndexLookupJoin>(op);
            return JoinOutputsRight(lookup.JoinKind) ? input() : Outputs(*lookup.GetTableLookup().GetInput());
        }
        case EOperator::Sequencer: {
            const auto& sequence = CastOperator<TOpSequencer>(op);
            result = sequence.GetInputColumns().Unordered();
            result.UnionWith(sequence.GetGeneratedColumns().Unordered());
            break;
        }
    }
    return result;
}

TUnorderedIUs TTraceColumns::UsedBy(const IOperator& op, TPlanProps& props) {
    TUnorderedIUs result;
    switch (op.Kind) {
        case EOperator::Map:
        case EOperator::Filter:
        case EOperator::Limit:
            break;
        case EOperator::Join: {
            const auto& join = CastOperator<TOpJoin>(op);
            result = join.JoinKeys.Left();
            result.UnionWith(join.JoinKeys.Right());
            result.UnionWith(join.MarkKeys.Left());
            result.UnionWith(join.MarkKeys.Right());
            break;
        }
        case EOperator::Sort:
            result = CastOperator<TOpSort>(op).GetSortElements().Unordered();
            break;
        case EOperator::Aggregate: {
            const auto& agg = CastOperator<TOpAggregate>(op);
            return agg.IsDistinctAll() ? TUnorderedIUs{} : agg.GetAggregationTraits().MappedIUs();
        }
        case EOperator::TableLookup: {
            const auto& lookup = CastOperator<TOpTableLookup>(op);
            result = lookup.LookupKeys.Unordered();
            if (lookup.Prefix) result.UnionWith(lookup.Prefix->Equalities.Unordered());
            return result;
        }
        case EOperator::Window: {
            const auto& window = CastOperator<TOpWindow>(op);
            result = window.GetWindowFuncs().MappedIUs();
            result.UnionWith(window.GetPartitionKeys().Unordered());
            result.UnionWith(window.GetSortElements().Unordered());
            return result;
        }
        case EOperator::Sequencer:
            return CastOperator<TOpSequencer>(op).GetInputColumns().Unordered();
        case EOperator::TableEffect: {
            const auto& options = CastOperator<TOpTableEffect>(op).Options;
            result = options.Columns.Unordered();
            result.UnionWith(options.DefaultColumns);
            return result;
        }
        default:
            return {};
    }
    // Binding and resolving an expression normally changes its PlanProps
    // pointer and caches. Keep both local to this inspection.
    for (const auto& reference : op.GetExpressions()) {
        auto expr = reference.get();
        expr.BindPlanProps(&props);
        result.UnionWith(expr.GetInputIUs(false, true));
    }
    return result;
}

} // namespace NKikimr::NKqp
