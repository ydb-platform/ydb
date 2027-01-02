#pragma once

#include "../kqp_operator.h"

namespace NKikimr::NKqp {

// An observer can run between a rewrite and the next property pass. Cached
// outputs may be stale, and asking the optimizer for fresh ones may allocate
// IDs. Project only the bindings that already exist in this snapshot.
class TTraceColumns {
public:
    const TUnorderedIUs& Outputs(const IOperator& op);
    static TUnorderedIUs UsedBy(const IOperator& op, TPlanProps& props);

private:
    TUnorderedIUs Project(const IOperator& op);
    THashMap<const IOperator*, TUnorderedIUs> Schemas;
};

} // namespace NKikimr::NKqp
