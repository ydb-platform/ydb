#pragma once

#include "kqp_operator.h"

namespace NYql {
class TRowUdfChecks;
}

namespace NKikimr::NKqp {

// Without a UDF classifier, all UDF calls are treated as non-repeatable.
bool IsRepeatable(const TExprNode::TPtr& expression, NYql::TRowUdfChecks* udfs = nullptr);
// Checks whether this operator can be copied and evaluated separately.
// Does not check inputs or referenced subplans.
bool CanDuplicateOperator(const IOperator& op, NYql::TRowUdfChecks* udfs = nullptr);
// Checks the entire graph that Copy(props) clones, including called subplans.
bool CanDuplicateSubtree(const IOperator& root, const TSubplans& subplans, NYql::TRowUdfChecks* udfs = nullptr,
    size_t maxOperators = 1000);

} // namespace NKikimr::NKqp
