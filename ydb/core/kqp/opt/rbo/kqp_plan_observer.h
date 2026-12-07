#pragma once

#include <util/generic/ptr.h>
#include <util/generic/vector.h>

namespace NKikimr::NKqp {

class TOpRoot;
class TRBOContext;

// Optional, query-local instrumentation. Called synchronously after every root
// has passed PlanConverter, before statistics or optimization. Implementations
// must not retain operators/context or rewrite the plan. Materializing derived
// type annotations for a snapshot is allowed. No callback on a cache hit or
// fallback before conversion; consumers must account for missing captures.
class IRBOPlanObserver {
public:
    virtual ~IRBOPlanObserver() = default;
    virtual void OnPlanConverted(const TVector<TIntrusivePtr<TOpRoot>>& roots, TRBOContext& ctx) noexcept = 0;
};

} // namespace NKikimr::NKqp
