#pragma once

#include <ydb/core/kqp/opt/rbo/kqp_plan_observer.h>
#include <library/cpp/json/json_value.h>

#include <mutex>

namespace NKikimr::NKqp {

class TTranslatedPlanCapture final : public IRBOPlanObserver {
public:
    void OnPlanConverted(const TVector<TIntrusivePtr<TOpRoot>>& roots, TRBOContext& ctx) noexcept override;
    NJson::TJsonValue GetBundles() const;

private:
    mutable std::mutex Mutex;
    NJson::TJsonValue Bundles{NJson::JSON_ARRAY};
};

struct TPlanComparison {
    ui32 ComparedRoots = 0;
    NJson::TJsonValue Gaps{NJson::JSON_ARRAY};
    TString Mismatch;
};

// Compare semantic snapshots structurally, normalizing explicitly unordered
// collections. Preserve ordered arrays, root/result identity, IU/node IDs,
// column names, exact literals and operator topology.
// Missing/unsupported captures never count as a successful comparison.
TPlanComparison CompareTranslatedPlans(const NJson::TJsonValue& legacy, const NJson::TJsonValue& candidate);

} // namespace NKikimr::NKqp
