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

void TJoinOptimizerNodeInternal::Print(std::stringstream& stream, int ntabs) {
    const std::string indent(3 * ntabs, ' ');
    stream << indent << ToString(JoinType) << "," << ToString(Implementation.Algo);
    if (Implementation.Preparation != EJoinPreparation::None) {
        stream << "," << ToString(Implementation.Preparation);
    }
    stream << "\n";
    if (Exchange) {
        stream << indent << "  Shuffle edge " << Exchange->Edge << " (left=" << Exchange->Left
               << ", right=" << Exchange->Right << ")\n";
    }
    LeftArg->Print(stream, ntabs + 1);
    RightArg->Print(stream, ntabs + 1);
}

} // namespace NKikimr::NKqp
