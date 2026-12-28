#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>

#include <limits>

namespace NKikimr::NKqp {
namespace {

bool CanDropInput(TOpLimit& limit, TPlanProps& props) {
    const auto hasEffects = [](const TExprNode::TPtr& node) { return node->HasSideEffects(); };
    for (const auto& item : IterateSubtreeWithSubplans(&limit, props)) {
        const auto& op = *item.Current;
        if (op.Kind == EOperator::TableEffect || op.Kind == EOperator::Sequencer) {
            return false;
        }
        if (op.Kind == EOperator::EmptySource) {
            const auto& input = CastOperator<TOpEmptySource>(op).Input;
            if (input && FindNode(input, hasEffects)) {
                return false;
            }
        }
        // Include the offset and any effects inside a newly rebuilt lambda.
        for (const auto& expr : op.GetExpressions()) {
            if (FindNode(expr.get().Node, hasEffects)) {
                return false;
            }
        }
    }
    return true;
}

} // namespace

bool TEliminateZeroLimitRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    if (input->Kind != EOperator::Limit) {
        return false;
    }

    // The physical peephole folds Skip(UINT64_MAX) to EmptyIterator, which cannot supply a wide flow.
    const auto& limit = CastOperator<TOpLimit>(*input);
    const auto offset = limit.GetOffsetCond();
    return limit.LimitCond.GetUnsignedLiteral() == 0 ||
        (offset && offset->GetUnsignedLiteral() == std::numeric_limits<ui64>::max());
}

bool TEliminateZeroLimitRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& rboCtx, TPlanProps& props) {
    if (!QuickMatch(input)) {
        return false;
    }
    auto& limit = CastOperator<TOpLimit>(*input);
    if (!CanDropInput(limit, props)) {
        return false;
    }

    auto& ctx = rboCtx.ExprCtx;
    // EmptySource looks fields up by name. Number them within this list so
    // duplicate labels and frontend-specific IU numbers do not affect its type.
    TVector<const TItemExprType*> fields;
    TUnorderedIUs columns;
    TSubstitutions replacements;
    for (const auto id : GetLiveOut(&limit)) {
        const auto name = ctx.GetIndexAsString(fields.size());
        fields.push_back(ctx.MakeType<TItemExprType>(name, limit.GetIUType(id, ctx)));
        const auto source = props.InfoUnitRegistry.Add(TInfoUnit("", TString(name)));
        columns.Add(source);
        replacements.Add(id, source);
    }

    // Even a zero-column result needs an explicit list. A bare EmptySource
    // produces one empty struct, which would be visible to COUNT(*).
    const auto* type = ctx.MakeType<TListExprType>(ctx.MakeType<TStructExprType>(fields));
    auto rows = ctx.NewCallable(limit.Pos, "List", {ExpandType(limit.Pos, *type, ctx)});

    // The primary Replicate output shares IDs with its producer. Defining those
    // IDs again here would redirect other outputs during global copy elimination.
    RebindConsumers(limit, replacements, props.Subplans);
    input = MakeIntrusive<TOpEmptySource>(limit.Pos, std::move(rows), std::move(columns));

    // The replacement can remove captures. Inlining uses the remaining
    // dependencies before the next global pruning pass.
    for (const auto& [id, subplan] : props.Subplans) {
        if (!subplan.DependentIUs.Empty()) {
            props.Subplans.RefreshDependencies(id);
        }
    }
    return true;
}

} // namespace NKikimr::NKqp
