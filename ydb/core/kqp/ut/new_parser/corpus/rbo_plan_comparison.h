#pragma once

#include <ydb/core/kqp/opt/rbo/kqp_plan_observer.h>
#include <ydb/core/kqp/opt/rbo/protos/kqp_rbo_snapshot.pb.h>
#include <library/cpp/json/json_value.h>

#include <mutex>
#include <optional>

namespace NKikimr::NKqp {

struct TCapturedPlan {
    std::optional<NKikimrKqpRbo::TPlanRoot> Snapshot;
    TString Error;
};

class TPreCboPlanCapture final : public IRBOPlanObserver {
public:
    void OnFrontendSelected(bool native, TStringBuf fallbackReason = {}) noexcept override;
    TString GetFrontend() const;
    TString GetFallbackReason() const;
    void OnPlanSerialized(const NKikimrKqpRbo::TPlanRoot& plan) noexcept override;
    void OnPlanSerializationFailed(TStringBuf error) noexcept override;
    TVector<TCapturedPlan> GetPlans() const;

private:
    mutable std::mutex Mutex;
    TVector<TCapturedPlan> Plans;
    TString Frontend = "unknown";
    TString FallbackReason;
};

struct TPlanComparison {
    ui32 ComparedRoots = 0;
    NJson::TJsonValue Gaps{NJson::JSON_ARRAY};
    TString Mismatch;
};

// Compare SerializePlanRoot graphs modulo source positions and allocation IDs.
// Preserve source columns, bindings, types, expressions, output order and effects.
// Missing or failed captures never count as a successful comparison.
// Unequal capture counts are coverage gaps; roots cannot be paired reliably.
TPlanComparison ComparePreCboPlans(const TVector<TCapturedPlan>& legacy, const TVector<TCapturedPlan>& candidate);

// Protobuf text is included only for diagnostics, outside the comparison path.
NJson::TJsonValue DescribePreCboPlans(const TVector<TCapturedPlan>& plans);

} // namespace NKikimr::NKqp
