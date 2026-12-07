#include "rbo_plan_comparison.h"

#include <google/protobuf/util/message_differencer.h>
#include <util/string/builder.h>

namespace NKikimr::NKqp {
namespace {

bool HasSnapshot(const TCapturedPlan& plan) {
    return plan.Error.empty() && plan.Snapshot && plan.Snapshot->OperatorsSize()
        && plan.Snapshot->HasInput() && plan.Snapshot->HasExpressions();
}

TString CaptureStatus(const TCapturedPlan& plan) {
    if (!plan.Error.empty()) {
        return plan.Error;
    }
    return HasSnapshot(plan) ? "supported" : "missing or empty protobuf snapshot";
}

} // namespace

void TPreCboPlanCapture::OnPlanSerialized(const NKikimrKqpRbo::TPlanRoot& plan) noexcept {
    std::lock_guard guard(Mutex);
    Plans.push_back({plan, {}});
}

void TPreCboPlanCapture::OnPlanSerializationFailed(TStringBuf error) noexcept {
    std::lock_guard guard(Mutex);
    Plans.push_back({std::nullopt, TString(error)});
}

TVector<TCapturedPlan> TPreCboPlanCapture::GetPlans() const {
    std::lock_guard guard(Mutex);
    return Plans;
}

TPlanComparison ComparePreCboPlans(const TVector<TCapturedPlan>& legacy, const TVector<TCapturedPlan>& candidate) {
    TPlanComparison result;
    if (legacy.size() != candidate.size()) {
        result.Mismatch = "Different numbers of pre-CBO root captures";
        return result;
    }
    if (legacy.empty()) {
        result.Gaps.AppendValue("Neither pipeline reached the pre-CBO cache checkpoint (frontend/optimizer fallback)");
    }
    for (size_t r = 0; r < legacy.size(); ++r) {
        const auto& left = legacy[r];
        const auto& right = candidate[r];
        const TString location = TStringBuilder() << "Root " << r;
        if (!HasSnapshot(left) || !HasSnapshot(right)) {
            NJson::TJsonValue gap(NJson::JSON_MAP);
            gap["location"] = location;
            gap["legacy"] = CaptureStatus(left);
            gap["candidate"] = CaptureStatus(right);
            result.Gaps.AppendValue(std::move(gap));
            continue;
        }
        if (left.Snapshot->SerializeAsString() != right.Snapshot->SerializeAsString()) {
            TString differences;
            google::protobuf::util::MessageDifferencer differencer;
            differencer.ReportDifferencesToString(&differences);
            differencer.Compare(*left.Snapshot, *right.Snapshot);
            result.Mismatch = location + ": different protobuf plans\n" + differences;
            return result;
        }
        ++result.ComparedRoots;
    }
    return result;
}

NJson::TJsonValue DescribePreCboPlans(const TVector<TCapturedPlan>& plans) {
    NJson::TJsonValue result(NJson::JSON_ARRAY);
    for (const auto& plan : plans) {
        NJson::TJsonValue entry(NJson::JSON_MAP);
        if (plan.Snapshot) {
            entry["protobuf"] = plan.Snapshot->DebugString();
        }
        if (!HasSnapshot(plan)) {
            entry["unsupported"] = CaptureStatus(plan);
        }
        result.AppendValue(std::move(entry));
    }
    return result;
}

} // namespace NKikimr::NKqp
