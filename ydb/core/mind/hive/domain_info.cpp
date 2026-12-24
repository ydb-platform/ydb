#include "domain_info.h"
#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

namespace {

constexpr double EPS = 0.001;
constexpr double PERCENT_EPS = 0.01; // 1%

template <typename TIt>
ui32 CalculateRecommendedNodes(TIt windowBegin, TIt windowEnd, size_t readyNodes, double target) {
    double maxOnWindow = *std::max_element(windowBegin, windowEnd);
    double ratio = maxOnWindow / target;

    double recommendedNodes = readyNodes * ratio;
    if (recommendedNodes - std::floor(recommendedNodes) < EPS) {
        return std::floor(recommendedNodes);
    }

    return std::ceil(recommendedNodes);
}

} // anonymous

ENodeSelectionPolicy TDomainInfo::GetNodeSelectionPolicy() const {
    if (ServerlessComputeResourcesMode.Empty()) {
        return ENodeSelectionPolicy::Default;
    }

    switch (*ServerlessComputeResourcesMode) {
        case NKikimrSubDomains::EServerlessComputeResourcesModeExclusive:
            return ENodeSelectionPolicy::PreferObjectDomain;
        case NKikimrSubDomains::EServerlessComputeResourcesModeShared:
            return ENodeSelectionPolicy::Default;
        default:
            return ENodeSelectionPolicy::Default;
    }
}

TScaleRecommenderPolicy::TScaleRecommenderPolicy(ui64 hiveId, bool dryRun)
    : HiveId(hiveId)
    , DryRun(dryRun)
{}

TString TScaleRecommenderPolicy::GetLogPrefix() const {
    TStringBuilder logPrefix = TStringBuilder() << "HIVE#" << HiveId << " ";
    if (DryRun) {
        logPrefix << "[DryRun] ";
    }
    return logPrefix;
}

TTargetTrackingPolicy::TTargetTrackingPolicy(double target, const std::deque<double>& usageHistory, ui64 hiveId, bool dryRun)
    : TScaleRecommenderPolicy(hiveId, dryRun)
    , TargetUsage(target)
    , UsageHistory(usageHistory)
{}

TString TTargetTrackingPolicy::GetLogPrefix() const {
    return TStringBuilder() << TScaleRecommenderPolicy::GetLogPrefix() << "[TargetTracking] ";
}

std::optional<ui32> TTargetTrackingPolicy::MakeScaleRecommendation(ui32 readyNodesCount, const NKikimrConfig::THiveConfig& config) const {
    std::optional<ui32> recommendedNodes;

    if (UsageHistory.size() >= config.GetScaleInWindowSize()) {
        auto scaleInWindowBegin = UsageHistory.end() - config.GetScaleInWindowSize();
        auto scaleInWindowEnd = UsageHistory.end();
        double usageBottomThreshold = TargetUsage - config.GetTargetTrackingCPUMargin();

        YDB_LOG_TRACE("[MSR] Scale-in window below threshold",
            {"logPrefix", GetLogPrefix()},
            {"scaleInWindow", JoinRange(", ", scaleInWindowBegin, scaleInWindowEnd)},
            {"threshold", usageBottomThreshold});
        bool needScaleIn = std::all_of(
            scaleInWindowBegin,
            scaleInWindowEnd,
            [usageBottomThreshold](double value){ return value <= usageBottomThreshold - PERCENT_EPS; }
        );

        if (needScaleIn) {
            recommendedNodes = CalculateRecommendedNodes(
                scaleInWindowBegin,
                scaleInWindowEnd,
                readyNodesCount,
                TargetUsage
            );
            YDB_LOG_TRACE("[MSR] Scale-in recommended",
                {"logPrefix", GetLogPrefix()},
                {"recommendedNodes", recommendedNodes});
        }
    } else {
        YDB_LOG_TRACE("[MSR] Not enough history for scale-in",
            {"logPrefix", GetLogPrefix()});
    }

    if (UsageHistory.size() >= config.GetScaleOutWindowSize()) {
        auto scaleOutWindowBegin = UsageHistory.end() - config.GetScaleOutWindowSize();
        auto scaleOutWindowEnd = UsageHistory.end();

        YDB_LOG_TRACE("[MSR] Scale-out window above target",
            {"logPrefix", GetLogPrefix()},
            {"scaleOutWindow", JoinRange(", ", scaleOutWindowBegin, scaleOutWindowEnd)},
            {"target", TargetUsage});
        bool needScaleOut = std::all_of(
            scaleOutWindowBegin,
            scaleOutWindowEnd,
            [this](double value){ return value >= TargetUsage + PERCENT_EPS; }
        );

        if (needScaleOut) {
            recommendedNodes = CalculateRecommendedNodes(
                scaleOutWindowBegin,
                scaleOutWindowEnd,
                readyNodesCount,
                TargetUsage
            );
            YDB_LOG_TRACE("[MSR] Scale-out recommended",
                {"logPrefix", GetLogPrefix()},
                {"recommendedNodes", recommendedNodes});
        }
    } else {
        YDB_LOG_TRACE("[MSR] Not enough history for scale-out",
            {"logPrefix", GetLogPrefix()});
    }

    return recommendedNodes ? std::max(*recommendedNodes, 1u) : recommendedNodes;
}

void TDomainInfo::SetScaleRecommenderPolicies(const NKikimrHive::TScaleRecommenderPolicies& policies) {
    using enum NKikimrHive::TScaleRecommenderPolicies_TScaleRecommenderPolicy::PolicyCase;
    using enum NKikimrHive::TScaleRecommenderPolicies_TScaleRecommenderPolicy_TTargetTrackingPolicy::TargetCase;

    ScaleRecommenderPolicies.clear();
    for (const auto& policy : policies.GetPolicies()) {
        switch (policy.GetPolicyCase()) {
            case kTargetTrackingPolicy: {
                const auto& targetTracking = policy.GetTargetTrackingPolicy();
                switch (targetTracking.GetTargetCase()) {
                    case kAverageCpuUtilizationPercent: {
                        ui32 target = targetTracking.GetAverageCpuUtilizationPercent();
                        auto convertedPolicy = std::make_shared<TTargetTrackingPolicy>(target / 100., AvgCpuUsageHistory, HiveId);
                        ScaleRecommenderPolicies.push_back(convertedPolicy);
                        break;
                    }
                    case TARGET_NOT_SET:
                        break;
                }
                break;
            }
            case POLICY_NOT_SET:
                break;
        }
    }
}

TActorId TDomainInfo::GetPipeToHive(THive* self) {
    if (!HivePipeClient) {
        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = {.RetryLimitCount = 13};
        HivePipeClient = self->Register(NTabletPipe::CreateClient(self->SelfId(), HiveId, pipeConfig));
    }
    return HivePipeClient;
}

void TDomainInfo::ClosePipeToHive(const TActorId& actorId) {
    NTabletPipe::CloseAndForgetClient(TActorIdentity(actorId), HivePipeClient);
}

bool TDomainInfo::AddShrinkingPool(const TString& pool) {
    auto it = std::find(ShrinkingStoragePools.begin(), ShrinkingStoragePools.end(), pool);
    if (it == ShrinkingStoragePools.end()) {
        ShrinkingStoragePools.push_back(pool);
        return true;
    } else {
        return false;
    }
}

TString TDomainInfo::ShrinkingPoolsString() const {
    return JoinStrings(ShrinkingStoragePools, ";");
}

void TDomainInfo::ParseShrinkingPools(const TString& active, const TString& paused) {
    ShrinkingStoragePools = SplitString(active, ";");
    PausedShrinkingStoragePools = SplitString(paused, ";");
}

} // NHive
} // NKikimr
