#pragma once

#include "hive.h"

namespace NKikimr {
namespace NHive {

struct TScaleRecommendation {
    ui64 Nodes = 0;
    TInstant Timestamp;
};

enum class ENodeSelectionPolicy : ui32 {
    Default,
    PreferObjectDomain,
};

class TScaleRecommenderPolicy {
public:
    TScaleRecommenderPolicy(ui64 hiveId, bool dryRun);
    virtual ~TScaleRecommenderPolicy() = default;
    virtual std::optional<ui32> MakeScaleRecommendation(ui32 readyNodes, const NKikimrConfig::THiveConfig& config) const = 0;

    virtual TString GetLogPrefix() const;
private:
    ui64 HiveId;
    bool DryRun;
};

class TTargetTrackingPolicy : public TScaleRecommenderPolicy {
public:
    TTargetTrackingPolicy(double target, const std::deque<double>& usageHistory, ui64 hiveId = 0, bool dryRun = false);
    std::optional<ui32> MakeScaleRecommendation(ui32 readyNodesCount, const NKikimrConfig::THiveConfig& config) const override;

    virtual TString GetLogPrefix() const override;
private:
    double TargetUsage;
    const std::deque<double>& UsageHistory;
};

struct TDomainInfo {
    TString Path;
    TTabletId HiveId = 0;
    TMaybeServerlessComputeResourcesMode ServerlessComputeResourcesMode;
    bool Stopped = false;

    ui64 TabletsTotal = 0;
    ui64 TabletsAlive = 0;
    ui64 TabletsAliveInObjectDomain = 0;
    
    std::deque<double> AvgCpuUsageHistory;
    TMaybeFail<TScaleRecommendation> LastScaleRecommendation;
    TVector<std::shared_ptr<TScaleRecommenderPolicy>> ScaleRecommenderPolicies;
    TVector<TString> ShrinkingStoragePools;
    TVector<TString> PausedShrinkingStoragePools;

    TActorId HivePipeClient;

    void SetScaleRecommenderPolicies(const NKikimrHive::TScaleRecommenderPolicies& policies);

    ENodeSelectionPolicy GetNodeSelectionPolicy() const;

    TActorId GetPipeToHive(THive* self);

    void ClosePipeToHive(const TActorId& actorId);

    bool AddShrinkingPool(const TString& pool);

    TString ShrinkingPoolsString() const;

    void ParseShrinkingPools(const TString& active, const TString& paused);
};

} // NHive
} // NKikimr
