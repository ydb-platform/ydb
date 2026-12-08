#include "tiers.h"

#include <util/generic/hash_set.h>

namespace NKikimr {

bool ApplyCreateTableTierSettings(
        const Ydb::Table::CreateTableRequest& request,
        NKikimrSchemeOp::TPartitionConfig* partitionConfig,
        Ydb::StatusIds::StatusCode* code,
        TString* error)
{
    TTierManager tiers(partitionConfig);
    THashSet<TStringBuf> tierNames;
    for (const auto& settings : request.tiers()) {
        if (!tierNames.emplace(settings.name()).second) {
            *code = Ydb::StatusIds::BAD_REQUEST;
            *error = TStringBuilder() << "Tier " << settings.name() << " specified more than once";
            return false;
        }
        if (!tiers.ApplyTierSettings(settings, code, error)) {
            return false;
        }
    }

    const NKikimrSchemeOp::TFamilyDescription* defaultTier = nullptr;
    for (const auto& tier : partitionConfig->GetTiers()) {
        if (tier.GetFamily().GetName() == "default") {
            defaultTier = &tier.GetFamily();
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
        if (defaultTier->HasColumnCodec()) {
            family.ClearColumnCodec();
        }
        if (defaultTier->HasColumnCodecLevel()
            || (defaultTier->HasColumnCodec() && defaultTier->GetColumnCodec() != NKikimrSchemeOp::ColumnCodecZSTD)) {
            family.ClearColumnCodecLevel();
        }
        if (defaultTier->HasColumnCacheMode()) {
            family.ClearColumnCacheMode();
        }
        if (defaultTier->HasKeyIndexInDescriptor()) {
            family.ClearKeyIndexInDescriptor();
        }
        if (defaultTier->HasGroupIndexesInDescriptor()) {
            family.ClearGroupIndexesInDescriptor();
        }
        if (defaultTier->GetStorageConfig().HasData()
            && family.HasStorageConfig() && family.GetStorageConfig().HasData()) {
            auto* data = family.MutableStorageConfig()->MutableData();
            if (defaultTier->GetStorageConfig().GetData().HasPreferredPoolKind()) {
                data->ClearPreferredPoolKind();
            }
            if (defaultTier->GetStorageConfig().GetData().HasAllowOtherKinds()) {
                data->ClearAllowOtherKinds();
            }
        }
    }
    return true;
}

} // namespace NKikimr
