#include "kqp_rules_include.h"
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

namespace NKikimr::NKqp {

namespace {

bool ReusesInput(const TOpJoin& join) {
    const auto& left = join.Props.LeftShuffleBy;
    const auto& right = join.Props.RightShuffleBy;
    return (left && left->Items().empty()) || (right && right->Items().empty());
}

// The inherited hash must match the opposite shuffle in order. CBO may
// have inferred equivalences across casts, so compare the actual IDs.
bool CanReuseShuffle(const TOpJoin& join) {
    const auto& left = join.Props.LeftShuffleBy;
    const auto& right = join.Props.RightShuffleBy;
    if (!left || !right) {
        return false;
    }
    const bool reuseLeft = left->Items().empty();
    const auto& metadata = (reuseLeft ? join.GetLeftInput() : join.GetRightInput())->Props.Metadata;
    if (!metadata) {
        return false;
    }
    const auto& lhs = (reuseLeft ? metadata->ShuffledByColumns : *left).Items();
    const auto& rhs = (reuseLeft ? *right : metadata->ShuffledByColumns).Items();
    if (lhs.empty() || lhs.size() != rhs.size()) {
        return false;
    }
    for (size_t i = 0; i < lhs.size(); ++i) {
        if (!std::ranges::any_of(join.JoinKeys.Items(), [&](const TJoinKey& key) {
            return lhs[i] == key.first && rhs[i] == key.second;
        })) {
            return false;
        }
    }
    return true;
}

void RecheckShuffle(TOpJoin& join) {
    if (!ReusesInput(join) || CanReuseShuffle(join)) {
        return;
    }
    auto& left = join.Props.LeftShuffleBy.emplace();
    auto& right = join.Props.RightShuffleBy.emplace();
    for (const auto& key : join.JoinKeys.Items()) {
        left.Append(key.first);
        right.Append(key.second);
    }
}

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

// A broadcast preserves the input hash, but its equalities can still affect
// CBO's choice of keys for a later shuffle join.
bool MaterializeJoinKeyCasts(TOpJoin& join, TRBOContext& ctx, TPlanProps& props) {
    if (join.Props.JoinAlgo == EJoinAlgoType::MapJoin ||
        (!join.Props.JoinAlgo && ctx.KqpCtx.Config->GetHashJoinMode() == NYql::NDq::EHashJoinMode::Map)) {
        return std::ranges::any_of(join.JoinKeys.Items(), [&](const TJoinKey& key) {
            const auto [left, right, common] = GetJoinKeyTypes(join, key, ctx.ExprCtx, ctx.TypeCtx);
            return !IsSameAnnotation(RemoveOptionality(*left), RemoveOptionality(*right));
        });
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
        Y_ENSURE(common, "No common types for join keys.");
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

} // anonymous namespace

void TMaterializeJoinKeyCastsStage::RunStage(TOpRoot& root, TRBOContext& ctx) {
    // Visit the original typed inputs bottom up. Inserting a Map keeps its
    // input alive and only adds keys consumed by the immediate join.
    THashSet<const IOperator*> affected;
    bool needsRecheck = false;
    for (const auto& item : root.SnapshotTraversal()) {
        auto& op = *item.Current;
        bool hasMixedKeys = !affected.empty() && std::ranges::any_of(op.GetChildren(), [&](const auto* child) {
            return affected.contains(child);
        });
        if (op.Kind == EOperator::Join) {
            auto& join = CastOperator<TOpJoin>(op);
            hasMixedKeys |= MaterializeJoinKeyCasts(join, ctx, root.PlanProps);
            needsRecheck |= hasMixedKeys && ReusesInput(join);
        }
        if (hasMixedKeys) {
            affected.insert(&op);
        }
    }

    if (!needsRecheck) {
        return;
    }

    // Finalize each decision before deriving its output distribution. An
    // ancestor must see the repaired hash, even through intervening Maps.
    root.RecomputeOutputIUsSubtree();
    root.PlanProps.ColumnLineage.Clear();
    for (const auto& item : root) {
        auto& op = *item.Current;
        if (op.Kind == EOperator::Join && affected.contains(&op)) {
            RecheckShuffle(CastOperator<TOpJoin>(op));
        }
        op.ComputeMetadata(ctx, root.PlanProps);
    }
}

} // namespace NKikimr::NKqp
