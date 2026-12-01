#pragma once

#include "schemeshard__operation_part.h"

namespace NKikimr::NSchemeShard {

inline bool CheckMaxTiers(const NKikimrSubDomains::TSchemeLimits& requested, const TSchemeLimits& current, TString& error) {
    if (requested.HasMaxTiers() && requested.GetMaxTiers() != current.MaxTiers) {
        error = TStringBuilder() << "MaxTiers cannot be changed from " << current.MaxTiers << " to " << requested.GetMaxTiers();
        return false;
    }
    return true;
}

inline bool CheckStoragePoolsInQuotas(
    const Ydb::Cms::DatabaseQuotas& quotas,
    const TVector<TStoragePool>& pools,
    const TString& path,
    TString& error
) {
    TVector<TString> quotedKinds;
    quotedKinds.reserve(quotas.storage_quotas_size());
    for (const auto& storageQuota : quotas.storage_quotas()) {
        quotedKinds.emplace_back(storageQuota.unit_kind());
    }
    Sort(quotedKinds);
    if (const auto equalKinds = AdjacentFind(quotedKinds);
        equalKinds != quotedKinds.end()
    ) {
        error = TStringBuilder()
            << "Malformed subdomain request: storage kinds in DatabaseQuotas must be unique, but "
            << *equalKinds << " appears twice in the quotas definition of the " << path << " subdomain.";
        return false;
    }

    TVector<TString> existingKinds;
    existingKinds.reserve(pools.size());
    for (const auto& pool : pools) {
        existingKinds.emplace_back(pool.GetKind());
    }
    Sort(existingKinds);
    TVector<TString> unknownKinds;
    SetDifference(quotedKinds.begin(), quotedKinds.end(),
                  existingKinds.begin(), existingKinds.end(),
                  std::back_inserter(unknownKinds)
    );
    if (!unknownKinds.empty()) {
        error = TStringBuilder()
            << "Malformed subdomain request: cannot set storage quotas of the following kinds: " << JoinSeq(", ", unknownKinds)
            << ", because no storage pool in the subdomain " << path << " has the specified kinds. "
            << "Existing storage kinds are: " << JoinSeq(", ", existingKinds);
        return false;
    }
    return true;
}

// Validates the database-wide default detailed metrics level
// (TABLES_METRICS_LEVEL) coming in with a (ext)subdomain create/alter request.
// MetricsLevelUnspecified is accepted: at the database level it means "no
// default", so it is also how an existing default is cleared.
inline bool CheckTablesMetricsLevel(ETablesMetricsLevel level, bool isRootDomain, TString& error) {
    if (!AppData()->FeatureFlags.GetEnableDataShardDetailedMetrics()) {
        error = "Detailed metrics are disabled (EnableDataShardDetailedMetrics feature flag is off)";
        return false;
    }

    if (isRootDomain) {
        error = "TABLES_METRICS_LEVEL cannot be set on the root database";
        return false;
    }

    switch (level) {
    case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelUnspecified:
    case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled:
    case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable:
    case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition:
        return true;
    default:
        error = TStringBuilder() << "Unknown TABLES_METRICS_LEVEL: " << static_cast<ui32>(level);
        return false;
    }
}

namespace NSubDomainState {

class TConfigureParts: public TSubOperationState {
private:
    TOperationId OperationId;

    virtual const char* Name() const override final { return "TConfigureParts"; }

public:
    TConfigureParts(TOperationId id);

    bool ProgressState(TOperationContext& context) override;
    bool HandleReply(TEvSchemeShard::TEvInitTenantSchemeShardResult__HandlePtr& ev, TOperationContext& context) override;
    bool HandleReply(TEvSubDomain::TEvConfigureStatus__HandlePtr& ev, TOperationContext& context) override;
};

class TPropose: public TSubOperationState {
private:
    const TOperationId OperationId;

    virtual const char* Name() const override final { return "TPropose"; }

public:
    TPropose(TOperationId id);

    bool ProgressState(TOperationContext& context) override;
    bool HandleReply(TEvPrivate::TEvOperationPlan__HandlePtr& ev, TOperationContext& context) override;
};

} // namespace NSubDomainState

} // namespace NKikimr::NSchemeShard
