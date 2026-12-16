#pragma once

#include "column_families.h"

#include <util/generic/hash.h>

namespace NKikimr {

    class TTierManager {
    public:
        TTierManager(NKikimrSchemeOp::TPartitionConfig* partitionConfig)
            : PartitionConfig(partitionConfig)
        { }

        NKikimrSchemeOp::TFamilyDescription* MutableNamedTier(const TString& name) {
            Modified = true;

            if (NamedTierIndex.empty() && PartitionConfig->TiersSize() > 0) {
                for (size_t index = 0; index < PartitionConfig->TiersSize(); ++index) {
                    const auto& family = PartitionConfig->GetTiers(index).GetFamily();
                    if (family.HasName()) {
                        NamedTierIndex.emplace(family.GetName(), index);
                    }
                }
            }

            auto it = NamedTierIndex.find(name);
            if (it != NamedTierIndex.end()) {
                return PartitionConfig->MutableTiers(it->second)->MutableFamily();
            }

            NamedTierIndex.emplace(name, PartitionConfig->TiersSize());
            auto* family = PartitionConfig->AddTiers()->MutableFamily();
            family->SetName(name);
            return family;
        }

        bool ApplyTierSettings(
                const Ydb::Table::Tier& tierSettings,
                Ydb::StatusIds::StatusCode* code,
                TString* error)
        {
            if (tierSettings.name().empty()) {
                *code = Ydb::StatusIds::BAD_REQUEST;
                *error = "Missing tier name";
                return false;
            }

            auto* tier = MutableNamedTier(tierSettings.name());

            if (tierSettings.has_data()) {
                auto* dst = tier->MutableStorageConfig();
                NPrivate::ApplyStoragePoolSettings(tierSettings.data(), dst->MutableData());
                // Named tiers use DATA for both page collections and external blobs.
                if (tierSettings.name() != "default") {
                    NPrivate::ApplyStoragePoolSettings(tierSettings.data(), dst->MutableExternal());
                }
            }

            if (tierSettings.has_key_index_in_descriptor()) {
                tier->SetKeyIndexInDescriptor(tierSettings.key_index_in_descriptor());
            }
            if (tierSettings.has_group_indexes_in_descriptor()) {
                tier->SetGroupIndexesInDescriptor(tierSettings.group_indexes_in_descriptor());
            }

            if (!NPrivate::ApplyFamilyCompressionSettings(tierSettings, tier, "tier", code, error)) {
                return false;
            }
            // A later codec change can clear the level. Only inherited levels may be discarded.
            if (tierSettings.has_compression_level()) {
                ExplicitCompressionLevels[tierSettings.name()] = tierSettings.compression_level();
            }

            return NPrivate::ApplyFamilyCacheModeSettings(tierSettings, tier, "tier", code, error);
        }

        bool FinalizeCompressionLevels(Ydb::StatusIds::StatusCode* code, TString* error);

    public:
        NKikimrSchemeOp::TPartitionConfig* const PartitionConfig;
        bool Modified = false;

    private:
        THashMap<TString, size_t> NamedTierIndex;
        THashMap<TString, i32> ExplicitCompressionLevels;
    };

    // Apply after the table profile and before explicit column family settings.
    // TIER default overrides profile defaults, while SchemeShard must still see
    // conflicting explicit FAMILY default and TIER default settings separately.
    bool ApplyCreateTableTierSettings(
        const Ydb::Table::CreateTableRequest& request,
        NKikimrSchemeOp::TPartitionConfig* partitionConfig,
        Ydb::StatusIds::StatusCode* code,
        TString* error);

} // namespace NKikimr
