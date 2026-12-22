#pragma once

#include "kqp_operator.h"

namespace NKikimr::NKqp {

// Checks that evaluating the expression more than once gives the same result (no non-deterministic or UDF calls).
bool IsRepeatable(const TExprNode::TPtr& expression);
// Checks whether this operator can be copied and evaluated separately.
// Does not check inputs or referenced subplans.
bool CanDuplicateOperator(const IOperator& op);
// Checks the entire graph that Copy(props) clones, including called subplans.
bool CanDuplicateSubtree(const IOperator& root, const TSubplans& subplans, size_t maxOperators = 1000);

} // namespace NKikimr::NKqp
