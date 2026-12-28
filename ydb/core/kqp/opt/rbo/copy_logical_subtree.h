#pragma once

#include "kqp_operator.h"

namespace NKikimr::NKqp {

// Checks whether this operator can be copied and evaluated separately.
// Does not check inputs or referenced subplans.
bool CanDuplicateOperator(const IOperator& op, NYql::TUdfDeterminism& udfs);
// Checks the entire graph that Copy(props) clones, including called subplans.
bool CanDuplicateSubtree(const IOperator& root, const TSubplans& subplans, NYql::TUdfDeterminism& udfs,
    size_t maxOperators = 1000);

} // namespace NKikimr::NKqp
