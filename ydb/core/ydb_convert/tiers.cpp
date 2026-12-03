#include "tiers.h"

namespace NKikimr {

bool ApplyCreateTableTierSettings(
        const Ydb::Table::CreateTableRequest& request,
        NKikimrSchemeOp::TPartitionConfig* partitionConfig,
        Ydb::StatusIds::StatusCode* code,
        TString* error)
{
    TTierManager tiers(partitionConfig);
    for (const auto& settings : request.tiers()) {
        if (!tiers.ApplyTierSettings(settings, code, error)) {
            return false;
        }
    }

    const NKikimrSchemeOp::TTierDescription* defaultTier = nullptr;
    for (const auto& tier : partitionConfig->GetTiers()) {
        if (tier.GetName() == "default") {
            defaultTier = &tier;
            break;
        }
    }
    if (!defaultTier) {
        return true;
    }

    // The remaining family settings are inherited from the profile, so they
    // must not look like conflicting explicit settings to SchemeShard.
    for (auto& family : *partitionConfig->MutableColumnFamilies()) {
        const bool isDefault = family.HasId() ? family.GetId() == 0
            : family.GetName().empty() || family.GetName() == "default";
        if (!isDefault) {
            continue;
        }
        if (defaultTier->HasCodec()) {
            family.ClearColumnCodec();
        }
        if (defaultTier->HasCodecLevel()
            || (defaultTier->HasCodec() && defaultTier->GetCodec() != NKikimrSchemeOp::ColumnCodecZSTD)) {
            family.ClearColumnCodecLevel();
        }
        if (defaultTier->HasCacheMode()) {
            family.ClearColumnCacheMode();
        }
        if (defaultTier->HasStorageConfig()
            && family.HasStorageConfig() && family.GetStorageConfig().HasData()) {
            auto* data = family.MutableStorageConfig()->MutableData();
            if (defaultTier->GetStorageConfig().HasPreferredPoolKind()) {
                data->ClearPreferredPoolKind();
            }
            if (defaultTier->GetStorageConfig().HasAllowOtherKinds()) {
                data->ClearAllowOtherKinds();
            }
        }
    }
    return true;
}

} // namespace NKikimr
