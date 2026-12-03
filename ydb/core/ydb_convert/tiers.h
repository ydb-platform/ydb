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

        NKikimrSchemeOp::TTierDescription* MutableNamedTier(const TString& name) {
            Modified = true;

            if (NamedTierIndex.empty() && PartitionConfig->TiersSize() > 0) {
                for (size_t index = 0; index < PartitionConfig->TiersSize(); ++index) {
                    const auto& tier = PartitionConfig->GetTiers(index);
                    if (tier.HasName()) {
                        NamedTierIndex.emplace(tier.GetName(), index);
                    }
                }
            }

            auto it = NamedTierIndex.find(name);
            if (it != NamedTierIndex.end()) {
                return PartitionConfig->MutableTiers(it->second);
            }

            NamedTierIndex.emplace(name, PartitionConfig->TiersSize());
            auto* tier = PartitionConfig->AddTiers();
            tier->SetName(name);
            return tier;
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
                dst->SetPreferredPoolKind(tierSettings.data().media());
                dst->SetAllowOtherKinds(false);
            }

            switch (tierSettings.compression()) {
                case Ydb::Table::Tier::COMPRESSION_UNSPECIFIED:
                    break;
                case Ydb::Table::Tier::COMPRESSION_NONE:
                    tier->SetCodec(NKikimrSchemeOp::ColumnCodecPlain);
                    tier->ClearCodecLevel();
                    break;
                case Ydb::Table::Tier::COMPRESSION_LZ4:
                    tier->SetCodec(NKikimrSchemeOp::ColumnCodecLZ4);
                    tier->ClearCodecLevel();
                    break;
                case Ydb::Table::Tier::COMPRESSION_ZSTD:
                    tier->SetCodec(NKikimrSchemeOp::ColumnCodecZSTD);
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
                tier->SetCodecLevel(tierSettings.compression_level());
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
                    tier->SetCacheMode(NKikimrSchemeOp::ColumnCacheModeRegular);
                    break;
                case Ydb::Table::Tier::CACHE_MODE_IN_MEMORY:
                    if (!AppData()->FeatureFlags.GetEnableTableCacheModes()) {
                        *code = Ydb::StatusIds::BAD_REQUEST;
                        *error = "Setting cache_mode is not allowed";
                        return false;
                    }
                    tier->SetCacheMode(NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory);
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
