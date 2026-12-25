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

std::shared_ptr<TJoinOptimizerNode> TJoinOptimizerNodeInternal::Materialize(
    const std::shared_ptr<IBaseOptimizerNode>& left,
    const std::shared_ptr<IBaseOptimizerNode>& right,
    const TFDStorage* orderings
) {
    auto join = std::make_shared<TJoinOptimizerNode>(
        left, right, LeftJoinKeys, RightJoinKeys, JoinType, Implementation.Algo, LeftAny, RightAny
    );
    join->Stats = std::move(Stats);
    join->Preparation = Implementation.Preparation;
    join->StatsBeforeFilter = std::move(StatsBeforeFilter);

    auto shuffleBy = [&](i64 key, const TVector<TJoinColumn>& joinKeys) -> TVector<TJoinColumn> {
        if (key == DontShuffle || (Implementation.Algo != EJoinAlgoType::GraceJoin && Implementation.Algo != EJoinAlgoType::ReverseBlockJoin)) {
            return {};
        }
        if (key == NoOrdering || !orderings) {
            return joinKeys;
        }
        return orderings->GetInterestingOrderingsColumnNamesByIdx(key);
    };

    join->ShuffleLeftSideBy = shuffleBy(ShuffleLeftSideByOrderingIdx, LeftJoinKeys);
    join->ShuffleRightSideBy = shuffleBy(ShuffleRightSideByOrderingIdx, RightJoinKeys);
    return join;
}

} // namespace NKikimr::NKqp
