#include "kqp_rules_include.h"
#include <ydb/core/kqp/opt/rbo/kqp_expression.h>

#include <yql/essentials/core/yql_opt_utils.h>

namespace NKikimr::NKqp {
namespace {

bool IsInnerOrCross(const TOpJoin& join) {
    return join.JoinKind == "Inner" || join.JoinKind == "Cross";
}

// Reordering changes which pairs evaluate the expression. A subplan or
// correlated reference also depends on inputs outside this join.
bool CanMovePredicate(const TExpression& predicate, const TUnorderedIUs& inputs, NYql::TUdfDeterminism& udfs) {
    return predicate.GetRawInputIUs().IsSubsetOf(inputs) && !predicate.Node->HasSideEffects() &&
        IsRepeatable(predicate.Node, udfs) && NYql::IsStrict(predicate.Node);
}

bool CanPackJoin(TOpJoin& join, NYql::TUdfDeterminism& udfs) {
    if (join.IsMarkJoin()) {
        return false;
    }
    // Outer, semi and anti joins use the entire ON condition to decide
    // matches. Inlining their filters can require a unique input key.
    return join.JoinFilters.empty() || (IsInnerOrCross(join) && AllOf(join.JoinFilters, [&](const TExpression& predicate) {
        return CanMovePredicate(predicate, join.GetOutputIUs(), udfs);
    }));
}

bool CanPackFilter(const TOpFilter& filter, NYql::TUdfDeterminism& udfs) {
    const auto& root = CastOperator<TOpCBOTree>(*filter.GetInput()).TreeRoot;
    if (filter.PartiallyPushedDown || root->Kind != EOperator::Join) {
        return false;
    }
    auto& join = CastOperator<TOpJoin>(*root);
    const auto& predicate = filter.GetFilterExpression();
    const auto& ids = predicate.GetRawInputIUs();
    // WHERE and ON are interchangeable at an inner join. A WHERE above
    // a LEFT JOIN may reject rows which ON would preserve.
    return IsInnerOrCross(join) && ids.HasAny(join.GetLeftInput()->GetOutputIUs()) &&
        ids.HasAny(join.GetRightInput()->GetOutputIUs()) && CanMovePredicate(predicate, join.GetOutputIUs(), udfs);
}

} // anonymous namespace

bool TBuildCBOTreeRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Join ||
        (input->Kind == EOperator::Filter && input->GetChild(0)->Kind == EOperator::CBOTree);
}

TIntrusivePtr<IOperator> TBuildCBOTreeRule::SimpleMatchAndApply(
    const TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props)
{
    const bool pack = input->Kind == EOperator::Join
        ? CanPackJoin(CastOperator<TOpJoin>(*input), ctx.UdfDeterminism)
        : CanPackFilter(CastOperator<TOpFilter>(*input), ctx.UdfDeterminism);
    if (!pack) {
        return input;
    }

    // Rules visit children first. Concatenating the packed inputs and
    // appending the parent preserves postorder.
    TVector<TIntrusivePtr<IOperator>> nodes;
    TVector<TExpression> lifted;
    const bool inner = input->Kind == EOperator::Join && IsInnerOrCross(CastOperator<TOpJoin>(*input));
    for (size_t i = 0; i < input->GetChildCount(); ++i) {
        auto child = input->GetChild(i);
        // (A LEFT JOIN B WHERE B.id IS NULL) JOIN C can still join A
        // with C first. Keep the filter above the result of the LEFT JOIN.
        if (inner && child->Kind == EOperator::Filter) {
            const auto& filter = CastOperator<TOpFilter>(*child);
            if (filter.GetInput()->Kind == EOperator::CBOTree && !filter.PartiallyPushedDown &&
                CanMovePredicate(filter.GetFilterExpression(), filter.GetInput()->GetOutputIUs(), ctx.UdfDeterminism)) {
                lifted.push_back(filter.GetFilterExpression());
                child = filter.GetInput();
            }
        }
        if (child->Kind == EOperator::CBOTree) {
            const auto tree = CastOperator<TOpCBOTree>(child);
            nodes.insert(nodes.end(), tree->TreeNodes.begin(), tree->TreeNodes.end());
            input->SetChild(i, tree->TreeRoot);
        }
    }
    nodes.push_back(input);
    auto result = MakeIntrusive<TOpCBOTree>(input, std::move(nodes), input->Pos);
    if (!lifted.empty()) {
        return MakeIntrusive<TOpFilter>(result, input->Pos, MakeConjunction(lifted, props.PgSyntax));
    }
    return result;
}

} // namespace NKikimr::NKqp
