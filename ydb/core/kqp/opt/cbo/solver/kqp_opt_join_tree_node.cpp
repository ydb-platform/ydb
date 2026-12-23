#include "kqp_opt_join_tree_node.h"

#include <yql/essentials/ast/yql_expr.h>

namespace NKikimr::NKqp {

namespace {

const NYql::TTypeAnnotationNode* GetKeyType(const TRelOptimizerNode& relation, const TJoinColumn& column) {
    const auto* row = NYql::GetSeqItemType(relation.InputType.value_or(nullptr));
    if (!row || row->GetKind() != NYql::ETypeAnnotationKind::Struct) {
        return nullptr;
    }
    return row->Cast<NYql::TStructExprType>()->FindItemType(column.AttributeName);
}

} // namespace

bool HaveSameKeyType(const TRelOptimizerNode& left, const TJoinColumn& lhs,
                     const TRelOptimizerNode& right, const TJoinColumn& rhs) {
    // Only synthetic graphs without input expressions may assume compatible types.
    if (!left.InputType && !right.InputType) {
        return true;
    }
    const auto* leftType = GetKeyType(left, lhs);
    const auto* rightType = GetKeyType(right, rhs);
    // Ordinary equality already excludes nulls.
    return leftType && rightType && IsSameAnnotation(RemoveOptionality(*leftType), RemoveOptionality(*rightType));
}

std::shared_ptr<TJoinOptimizerNodeInternal> MakeJoinInternal(
    TOptimizerStatistics&& stats,
    std::shared_ptr<IBaseOptimizerNode> left,
    std::shared_ptr<IBaseOptimizerNode> right,
    const TVector<TJoinColumn>& leftJoinKeys,
    const TVector<TJoinColumn>& rightJoinKeys,
    EJoinKind joinKind,
    EJoinAlgoType joinAlgo,
    bool leftAny,
    bool rightAny,
    const std::optional<TOrderingsStateMachine::TLogicalOrderings>& logicalOrderings
) {
    auto res = std::make_shared<TJoinOptimizerNodeInternal>(left, right, leftJoinKeys, rightJoinKeys, joinKind, joinAlgo, leftAny, rightAny);
    res->Stats = std::move(stats);
    if (logicalOrderings.has_value()) {
        res->Stats.LogicalOrderings = logicalOrderings.value();
    }
    return res;
}

std::shared_ptr<TJoinOptimizerNode> ConvertFromInternal(
    const std::shared_ptr<IBaseOptimizerNode>& internal,
    bool enableShuffleElimination,
    const TFDStorage* fdStorage
) {
    Y_ENSURE(internal->Kind == EOptimizerNodeKind::JoinNodeType);

    if (dynamic_cast<TJoinOptimizerNode*>(internal.get()) != nullptr) {
        return std::static_pointer_cast<TJoinOptimizerNode>(internal);
    }

    auto join = std::static_pointer_cast<TJoinOptimizerNodeInternal>(internal);

    auto left = join->LeftArg;
    auto right = join->RightArg;

    if (left->Kind == EOptimizerNodeKind::JoinNodeType) {
        left = ConvertFromInternal(left, enableShuffleElimination, fdStorage);
    }
    if (right->Kind == EOptimizerNodeKind::JoinNodeType) {
        right = ConvertFromInternal(right, enableShuffleElimination, fdStorage);
    }

    auto newJoin = std::make_shared<TJoinOptimizerNode>(
        left, right, join->LeftJoinKeys, join->RightJoinKeys,
        join->JoinType, join->JoinAlgo, join->LeftAny, join->RightAny
    );
    newJoin->Stats = std::move(join->Stats);
    newJoin->StatsBeforeFilter = std::move(join->StatsBeforeFilter);

    auto pickShuffleBy = [&](std::int64_t orderingIdx, const TVector<TJoinColumn>& joinKeys) -> TVector<TJoinColumn> {
        if (orderingIdx == TJoinOptimizerNodeInternal::DontShuffle) {
            return {}; // SE — do not shuffle.
        }

        if (join->JoinAlgo != EJoinAlgoType::GraceJoin && join->JoinAlgo != EJoinAlgoType::ReverseBlockJoin) {
            return {};
        }

        if (orderingIdx == TJoinOptimizerNodeInternal::NoOrdering || !enableShuffleElimination) {
            return joinKeys;
        }

        if (orderingIdx >= 0 && fdStorage) {
            return fdStorage->GetInterestingOrderingsColumnNamesByIdx(orderingIdx);
        }

        return joinKeys;
    };

    newJoin->ShuffleLeftSideBy = pickShuffleBy(join->ShuffleLeftSideByOrderingIdx, join->LeftJoinKeys);
    newJoin->ShuffleRightSideBy = pickShuffleBy(join->ShuffleRightSideByOrderingIdx, join->RightJoinKeys);

    return newJoin;
}

} // namespace NKikimr::NKqp
