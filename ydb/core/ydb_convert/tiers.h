#pragma once

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>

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
                auto applyDataSettings = [&](NKikimrSchemeOp::TStorageSettings* storage) {
                    storage->SetPreferredPoolKind(tierSettings.data().media());
                    storage->SetAllowOtherKinds(false);
                };
                applyDataSettings(dst->MutableData());
                // Named tiers use DATA for both page collections and external blobs.
                if (tierSettings.name() != "default") {
                    applyDataSettings(dst->MutableExternal());
                }
            }

            switch (tierSettings.compression()) {
                case Ydb::Table::Tier::COMPRESSION_UNSPECIFIED:
                    break;
                case Ydb::Table::Tier::COMPRESSION_NONE:
                    tier->SetColumnCodec(NKikimrSchemeOp::ColumnCodecPlain);
                    tier->ClearColumnCodecLevel();
                    break;
                case Ydb::Table::Tier::COMPRESSION_LZ4:
                    tier->SetColumnCodec(NKikimrSchemeOp::ColumnCodecLZ4);
                    tier->ClearColumnCodecLevel();
                    break;
                case Ydb::Table::Tier::COMPRESSION_ZSTD:
                    tier->SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
                    break;
                default:
                    *code = Ydb::StatusIds::BAD_REQUEST;
                    *error = TStringBuilder()
                        << "Unsupported compression value "
                        << (ui32)tierSettings.compression()
                        << " in tier '" << tierSettings.name() << "'";
                    return false;
            }

            if (tierSettings.has_compression_level()) {
                tier->SetColumnCodecLevel(tierSettings.compression_level());
            }

            switch (tierSettings.cache_mode()) {
                case Ydb::Table::Tier::CACHE_MODE_UNSPECIFIED:
                    break;
                case Ydb::Table::Tier::CACHE_MODE_REGULAR:
                    if (!AppData()->FeatureFlags.GetEnableTableCacheModes()) {
                        *code = Ydb::StatusIds::BAD_REQUEST;
                        *error = "Setting cache_mode is not allowed";
                        return false;
                    }
                    tier->SetColumnCacheMode(NKikimrSchemeOp::ColumnCacheModeRegular);
                    break;
                case Ydb::Table::Tier::CACHE_MODE_IN_MEMORY:
                    if (!AppData()->FeatureFlags.GetEnableTableCacheModes()) {
                        *code = Ydb::StatusIds::BAD_REQUEST;
                        *error = "Setting cache_mode is not allowed";
                        return false;
                    }
                    tier->SetColumnCacheMode(NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
                    break;
                default:
                    *code = Ydb::StatusIds::BAD_REQUEST;
                    *error = TStringBuilder()
                        << "Unsupported cache mode value "
                        << (ui32)tierSettings.cache_mode()
                        << " in tier '" << tierSettings.name() << "'";
                    return false;
            }

            return true;
        }

    public:
        NKikimrSchemeOp::TPartitionConfig* const PartitionConfig;
        bool Modified = false;

    private:
        THashMap<TString, size_t> NamedTierIndex;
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
