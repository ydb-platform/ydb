#include "kqp_rules_include.h"
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

namespace NKikimr::NKqp {

namespace {

// Preserve the requested hash order. A column can participate in comparisons
// at different types, so rebind each pair before TJoinIUs sorts the new IDs.
void RebindShuffleKeys(TOpJoin& join, const TJoinIUs::TPairs& converted) {
    auto& left = join.Props.LeftShuffleBy;
    auto& right = join.Props.RightShuffleBy;
    if (!left || !right) {
        return;
    }
    const auto& original = join.JoinKeys.Items();
    const auto& lhs = left->Items();
    const auto& rhs = right->Items();
    for (size_t i = 0; i < Max(lhs.size(), rhs.size()); ++i) {
        const auto it = std::ranges::find_if(original, [&](const TJoinKey& key) {
            return (lhs.empty() || (i < lhs.size() && lhs[i] == key.first)) &&
                   (rhs.empty() || (i < rhs.size() && rhs[i] == key.second));
        });
        if (it == original.end()) {
            // The request no longer names a join predicate. Use all key pairs.
            left.reset();
            right.reset();
            return;
        }
        const auto& key = converted[it - original.begin()];
        if (!lhs.empty()) {
            left->ReplaceAt(i, key.first);
        }
        if (!rhs.empty()) {
            right->ReplaceAt(i, key.second);
        }
    }
}

} // anonymous namespace

bool TMaterializeJoinKeyCastsRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Join && !CastOperator<TOpJoin>(input)->JoinKeys.Items().empty()
        && input->Props.JoinAlgo != EJoinAlgoType::MapJoin;
}

bool TMaterializeJoinKeyCastsRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    auto& join = CastOperator<TOpJoin>(*input);
    if (!join.Props.JoinAlgo && ctx.KqpCtx.Config->GetHashJoinMode() == NYql::NDq::EHashJoinMode::Map) {
        return false;
    }

    // Only the comparison gets a new ID. Projections and later joins can
    // still reference the original value and its original distribution.
    auto& exprCtx = ctx.ExprCtx;
    auto castKey = [&](TMapIUs& casts, TInfoUnitId id, const TTypeAnnotationNode* type, const TTypeAnnotationNode* target) {
        if (IsSameAnnotation(RemoveOptionality(*type), RemoveOptionality(*target))) {
            return id;
        }
        const auto value = MakeColumnAccess(id, join.Pos, &exprCtx, &props);
        auto cast = exprCtx.NewCallable(join.Pos, "StrictCast", {value.GetExpressionBody(), ExpandType(join.Pos, *target, exprCtx)});
        const auto result = props.InfoUnitRegistry.AddGenerated("join_key_cast");
        casts.Add(result, TExpression(cast, &exprCtx, &props));
        return result;
    };

    TMapIUs leftCasts, rightCasts;
    auto keys = join.JoinKeys.Items();
    for (auto& key : keys) {
        const auto [left, right, common] = GetJoinKeyTypes(join, key, exprCtx, ctx.TypeCtx);
        key.first = castKey(leftCasts, key.first, left, common);
        key.second = castKey(rightCasts, key.second, right, common);
    }
    if (leftCasts.Keys().Empty() && rightCasts.Keys().Empty()) {
        return false;
    }

    if (!leftCasts.Keys().Empty()) {
        join.SetLeftInput(MakeIntrusive<TOpMap>(join.GetLeftInput(), join.Pos, std::move(leftCasts)));
    }
    if (!rightCasts.Keys().Empty()) {
        join.SetRightInput(MakeIntrusive<TOpMap>(join.GetRightInput(), join.Pos, std::move(rightCasts)));
    }
    RebindShuffleKeys(join, keys);
    join.JoinKeys = TJoinIUs(std::move(keys));
    return true;
}

} // namespace NKikimr::NKqp
